package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.AccessContext;
import com.sayonora.warp.core.BackendExecutor;
import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.ColumnInfo;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.RoutingBackendExecutor;
import com.sayonora.warp.core.SessionCacheContext;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import java.sql.SQLException;
import java.sql.Types;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * What the result cache must never get wrong: who may share an entry, what may be cached at all, which
 * writes invalidate what, and when (transactions). The backend is a counting fake, so every assertion is
 * "did this read reach the backend" -- a stale or leaked answer shows up as a call that did not happen.
 */
class CacheCorrectnessTest {

    private static WarpCluster cluster;
    private static final AtomicInteger SEQ = new AtomicInteger();

    @BeforeAll
    static void start() {
        cluster = WarpCluster.startSingleNodeForCacheOnly();
    }

    @AfterAll
    static void stop() {
        if (cluster != null) {
            cluster.shutdown();
        }
    }

    /** A table name no other test uses, so tests share the Ignite caches without sharing entries. */
    private static String table(String base) {
        return base + SEQ.incrementAndGet();
    }

    private static CacheStage stage(String... tables) {
        return new CacheStage(cluster, List.of(tables), 30_000);
    }

    private static Statement stmt(String sql, AccessContext access, SourceDialect dialect, List<Object> binds) {
        return new Statement("t", dialect, sql, binds, null, null, access);
    }

    private static Statement read(String sql) {
        return stmt(sql, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of());
    }

    private static Statement write(String sql) {
        return stmt(sql, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of());
    }

    private static ExecutionResult rows(Object v) {
        return ExecutionResult.ofQuery(List.of(new ColumnInfo("v", Types.VARCHAR, 0, 0, 0, false)), List.of(List.of(v)));
    }

    private static ExecutionResult noRows() {
        return ExecutionResult.ofQuery(List.of(new ColumnInfo("v", Types.VARCHAR, 0, 0, 0, false)), List.of());
    }

    /** Counts how many statements actually reached the "backend". */
    private static final class Backend {
        final AtomicInteger calls = new AtomicInteger();

        ExecutionResult read(Statement s) {
            calls.incrementAndGet();
            return rows("v" + calls.get());
        }

        ExecutionResult update(Statement s) {
            calls.incrementAndGet();
            return ExecutionResult.ofUpdate(1);
        }
    }

    // ---------------------------------------------------------------- who may share an entry

    @Test
    void differentUsersNeverShareAResult() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        AccessContext alice = new AccessContext("alice", Set.of(), Map.of());
        AccessContext bob = new AccessContext("bob", Set.of(), Map.of());

        stage.handle(stmt(sql, alice, SourceDialect.POSTGRES, List.of()), b::read);
        stage.handle(stmt(sql, bob, SourceDialect.POSTGRES, List.of()), b::read);
        assertEquals(2, b.calls.get(), "bob must not be served alice's rows: the backend's GRANTs/RLS may differ");

        stage.handle(stmt(sql, alice, SourceDialect.POSTGRES, List.of()), b::read);
        assertEquals(2, b.calls.get(), "the same user does share their own entry");
    }

    @Test
    void sameUserDifferentRolesDoNotShare() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        stage.handle(stmt(sql, new AccessContext("u", Set.of("admin"), Map.of()), SourceDialect.POSTGRES, List.of()), b::read);
        stage.handle(stmt(sql, new AccessContext("u", Set.of("viewer"), Map.of()), SourceDialect.POSTGRES, List.of()), b::read);
        assertEquals(2, b.calls.get());
    }

    @Test
    void sharingAcrossUsersCanBeSwitchedOnButAttributesStillSeparate() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        stage.setShareAcrossUsers(true);
        Backend b = new Backend();
        String sql = "select v from " + t;
        stage.handle(stmt(sql, new AccessContext("alice", Set.of(), Map.of("region", "eu")), SourceDialect.POSTGRES, List.of()), b::read);
        stage.handle(stmt(sql, new AccessContext("bob", Set.of(), Map.of("region", "eu")), SourceDialect.POSTGRES, List.of()), b::read);
        assertEquals(1, b.calls.get(), "with sharing on, same attributes share");
        stage.handle(stmt(sql, new AccessContext("carol", Set.of(), Map.of("region", "us")), SourceDialect.POSTGRES, List.of()), b::read);
        assertEquals(2, b.calls.get(), "a different attribute (e.g. a row-filter value) must never share");
    }

    @Test
    void theKeyDoesNotDependOnMapIterationOrder() {
        Map<String, String> a = new LinkedHashMap<>();
        a.put("x", "1");
        a.put("y", "2");
        Map<String, String> bb = new LinkedHashMap<>();
        bb.put("y", "2");
        bb.put("x", "1");
        Statement s1 = stmt("select 1", new AccessContext("u", Set.of("r1", "r2"), a), SourceDialect.POSTGRES, List.of());
        Statement s2 = stmt("select 1", new AccessContext("u", Set.of("r2", "r1"), bb), SourceDialect.POSTGRES, List.of());
        assertEquals(CacheStage.cacheKey(s1, "g", false, false), CacheStage.cacheKey(s2, "g", false, false),
                "two nodes must compute the same key for the same user");
    }

    @Test
    void theSameSqlOnADifferentPhysicalBackendNeverCollides() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext postgresSession = new SessionCacheContext();
        SessionCacheContext oracleSession = new SessionCacheContext();
        oracleSession.setKeyScope("oracle");

        stage.handle(read(sql).withSessionCache(postgresSession), b::read);
        stage.handle(read(sql).withSessionCache(oracleSession), b::read);
        assertEquals(2, b.calls.get(), "orawire bridge reports every statement as target 'default'; the session says which backend");
        stage.handle(read(sql).withSessionCache(oracleSession), b::read);
        assertEquals(2, b.calls.get());
    }

    @Test
    void theSameSqlFromADifferentDialectDoesNotShare() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.ORACLE, List.of()), b::read);
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of()), b::read);
        assertEquals(2, b.calls.get(), "an Oracle-emulated session and a plain Postgres one can disagree on the same text");
    }

    @Test
    void sharingAcrossProtocolsCanBeSwitchedOn() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        stage.setShareAcrossProtocols(true);
        Backend b = new Backend();
        String sql = "select v from " + t;
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.ORACLE, List.of()), b::read);
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.MYSQL, List.of()), b::read);
        assertEquals(1, b.calls.get(), "with sharing on, one protocol fills the cache for another");
        // ...but never across backends, whatever the protocol.
        SessionCacheContext oracleBackend = new SessionCacheContext();
        oracleBackend.setKeyScope("oracle");
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.ORACLE, List.of()).withSessionCache(oracleBackend), b::read);
        assertEquals(2, b.calls.get());
    }

    @Test
    void bindValuesAreTypedInTheKey() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t + " where flag = ?";
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of(1)), b::read);
        stage.handle(stmt(sql, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of("1")), b::read);
        assertEquals(2, b.calls.get());
    }

    // ---------------------------------------------------------------- what may be cached at all

    @Test
    void readsThatAreNotPlainReadsAreNeverCached() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        String[] unsafe = {
            "select v from " + t + " for update",
            "select v from " + t + " for share",
            "select v into newtab from " + t,
            "select nextval('seq') from " + t,
            "select v, random() from " + t,
            "select v from " + t + "; select 2",
            "with x as (update " + t + " set v = 1 returning v) select * from x",
        };
        for (String sql : unsafe) {
            Backend b = new Backend();
            stage.handle(read(sql), b::read);
            stage.handle(read(sql), b::read);
            assertEquals(2, b.calls.get(), "must not be cached: " + sql);
        }
        assertTrue(stage.stats().snapshot().bypassByReason().stream()
                .anyMatch(r -> r.reason().equals(CacheStats.BYPASS_NOT_CACHEABLE)), "the reason is reported, not silent");
    }

    @Test
    void aTableThatMerelyLooksLikeAFunctionPrefixIsStillCached() throws Exception {
        String t = table("sp_orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        stage.handle(read(sql), b::read);
        stage.handle(read(sql), b::read);
        assertEquals(1, b.calls.get(), "sp_orders is a table, not the sp_ procedure family");
    }

    // ---------------------------------------------------------------- which writes invalidate what

    @Test
    void aWriteToAnyTableOfACachedJoinInvalidatesIt() throws Exception {
        String orders = table("orders");
        String customers = table("customers");
        CacheStage stage = stage(orders, customers);
        Backend b = new Backend();
        String join = "select o.v from " + customers + " c join " + orders + " o on o.cid = c.id";
        stage.handle(read(join), b::read);
        stage.handle(read(join), b::read);
        assertEquals(1, b.calls.get());

        stage.handle(write("update " + orders + " set v = 2"), b::update);
        stage.handle(read(join), b::read);
        assertEquals(3, b.calls.get(), "the join is first-FROM customers, but changed when orders did");
    }

    @Test
    void everyKindOfWriteInvalidates() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        String[] writes = {
            "insert into " + t + " values (1)",
            "update " + t + " set v = 1",
            "delete from " + t,
            "merge into " + t + " using src on (1=1) when matched then update set v = 1",
            "replace into " + t + " values (1)",
            "truncate " + t,
            "truncate table " + t,
            "update \"" + t.toUpperCase() + "\" set v = 1",
            "update public." + t + " set v = 1",
            "with moved as (delete from " + t + " returning v) insert into archive select v from moved",
            "alter table " + t + " add column w int",
            "drop table " + t,
            "/* hint */ UPDATE " + t + " SET v = 1",
            "insert into other values (1); update " + t + " set v = 1",
        };
        String sql = "select v from " + t;
        for (String w : writes) {
            stage.invalidateEverything("start of case");
            Backend b = new Backend();
            stage.handle(read(sql), b::read);
            stage.handle(read(sql), b::read);
            assertEquals(1, b.calls.get(), "warm: " + w);
            stage.handle(write(w), b::update);
            int before = b.calls.get();
            stage.handle(read(sql), b::read);
            assertEquals(before + 1, b.calls.get(), "must invalidate: " + w);
        }
    }

    @Test
    void aStoredProcedureCallInvalidatesEverything() throws Exception {
        String a = table("orders");
        String c = table("customers");
        CacheStage stage = stage(a, c);
        Backend b = new Backend();
        stage.handle(read("select v from " + a), b::read);
        stage.handle(read("select v from " + c), b::read);
        for (String call : new String[] {"call close_month()", "exec close_month", "begin close_month; end;", "do $$ begin perform 1; end $$"}) {
            stage.handle(read("select v from " + a), b::read);
            stage.handle(read("select v from " + c), b::read);
            int warm = b.calls.get();
            stage.handle(write(call), b::update);
            stage.handle(read("select v from " + a), b::read);
            stage.handle(read("select v from " + c), b::read);
            assertEquals(warm + 3, b.calls.get(), "an opaque call may have changed any table: " + call);
        }
    }

    @Test
    void beginTransactionIsNotAProcedureCall() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        stage.handle(read("select v from " + t), b::read);
        stage.handle(write("begin transaction"), b::update);
        stage.handle(write("begin"), b::update);
        stage.handle(read("select v from " + t), b::read);
        assertEquals(3, b.calls.get(), "two BEGINs ran on the backend; the read after them is still a hit");
    }

    @Test
    void aFailedInsertDoesNotEmptyTheCacheButAFailedCallStillDoes() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        stage.handle(read(sql), b::read);

        assertThrows(SQLException.class, () -> stage.handle(write("insert into " + t + " values (1)"), s -> {
            throw new SQLException("duplicate key");
        }));
        stage.handle(read(sql), b::read);
        assertEquals(1, b.calls.get(), "a duplicate-key error changed nothing");

        assertThrows(SQLException.class, () -> stage.handle(write("call half_done()"), s -> {
            throw new SQLException("failed on line 40");
        }));
        stage.handle(read(sql), b::read);
        assertEquals(2, b.calls.get(), "a procedure that failed may have run half its body");
    }

    // ---------------------------------------------------------------- transactions

    @Test
    void aWriteInsideATransactionInvalidatesOnlyWhenItCommits() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext writer = new SessionCacheContext();
        SessionCacheContext other = new SessionCacheContext();
        stage.handle(read(sql).withSessionCache(other), b::read);

        writer.begin();
        stage.handle(write("update " + t + " set v = 2").withSessionCache(writer), b::update);
        stage.handle(read(sql).withSessionCache(other), b::read);
        assertEquals(2, b.calls.get(), "uncommitted: nobody else can see it, so their cached copy is still right");

        writer.commit();
        stage.handle(read(sql).withSessionCache(other), b::read);
        assertEquals(3, b.calls.get(), "committed: the next read goes to the backend (1 = first read, 2 = the update, 3 = this read)");
    }

    @Test
    void aRolledBackWriteLeavesTheCacheAlone() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext writer = new SessionCacheContext();
        stage.handle(read(sql), b::read);

        writer.begin();
        stage.handle(write("update " + t + " set v = 2").withSessionCache(writer), b::update);
        writer.rollback();
        stage.handle(read(sql), b::read);
        assertEquals(2, b.calls.get(), "1 read + 1 update; the read after the rollback is a hit");
        assertEquals(0, stage.stats().snapshot().invalidationEvents());
    }

    @Test
    void readsInsideATransactionNeitherUseNorFillTheCache() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext session = new SessionCacheContext();
        stage.handle(read(sql), b::read);

        session.begin();
        stage.handle(read(sql).withSessionCache(session), b::read);
        stage.handle(read(sql).withSessionCache(session), b::read);
        assertEquals(3, b.calls.get(), "inside a transaction every read goes to the backend");
        assertTrue(stage.stats().snapshot().bypassByReason().stream()
                .anyMatch(r -> r.reason().equals(CacheStats.BYPASS_IN_TRANSACTION)));
    }

    @Test
    void readsInsideATransactionMayBeServedWhenEnabledButAreNeverStored() throws Exception {
        String t = table("orders");
        String u = table("orders");
        CacheStage stage = stage(t, u);
        stage.setReadsInTransactions(true);
        Backend b = new Backend();
        SessionCacheContext session = new SessionCacheContext();
        stage.handle(read("select v from " + t), b::read);

        session.begin();
        stage.handle(read("select v from " + t).withSessionCache(session), b::read);
        assertEquals(1, b.calls.get(), "served from the cache an outside read filled");

        stage.handle(read("select v from " + u).withSessionCache(session), b::read);
        stage.handle(read("select v from " + u).withSessionCache(session), b::read);
        assertEquals(3, b.calls.get(), "what a transaction reads is never stored for others");
        session.rollback();
        stage.handle(read("select v from " + u), b::read);
        assertEquals(4, b.calls.get());
    }

    @Test
    void aSessionSeesItsOwnUncommittedWriteInsteadOfTheCache() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        // Oracle-style: autocommit is off for the whole session, a write opens the transaction.
        SessionCacheContext session = new SessionCacheContext();
        session.setImplicitTransactions(true);
        SessionCacheContext other = new SessionCacheContext();

        stage.handle(read(sql).withSessionCache(session), b::read);
        stage.handle(read(sql).withSessionCache(session), b::read);
        assertEquals(1, b.calls.get(), "no write yet: reads are cached as normal");

        stage.handle(write("update " + t + " set v = 2").withSessionCache(session), b::update);
        stage.handle(read(sql).withSessionCache(session), b::read);
        stage.handle(read(sql).withSessionCache(session), b::read);
        assertEquals(4, b.calls.get(), "the writer must read its own change from the backend, every time, until it commits");
        stage.handle(read(sql).withSessionCache(other), b::read);
        assertEquals(4, b.calls.get(), "while everyone else still gets the old, committed, cached answer");

        session.commit();
        stage.handle(read(sql).withSessionCache(session), b::read);
        assertEquals(5, b.calls.get(), "after COMMIT the cache was invalidated and refills");
        stage.handle(read(sql).withSessionCache(session), b::read);
        assertEquals(5, b.calls.get());
    }

    @Test
    void ddlIsAnImplicitCommitSoItAppliesNowAndTakesEarlierWritesWithIt() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext session = new SessionCacheContext();
        session.setImplicitTransactions(true);
        stage.handle(read(sql), b::read);

        stage.handle(write("update " + t + " set v = 2").withSessionCache(session), b::update);
        stage.handle(write("create index i on " + t + " (v)").withSessionCache(session), b::update);
        stage.handle(read(sql), b::read);
        assertEquals(4, b.calls.get(), "DDL committed the update; the cache is already invalid");

        session.rollback();
        assertTrue(!session.hasPendingWrites(), "nothing left to discard: it was committed by the DDL");
    }

    @Test
    void ddlInATransactionThatIsNotAnImplicitCommitIsInvalidatedAgainAtCommit() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext session = new SessionCacheContext();

        // Postgres and SQL Server: DDL is part of the transaction. A reader between the DDL and the COMMIT
        // still sees, and re-caches, the old rows.
        session.begin();
        stage.handle(write("update " + t + " set v = 2").withSessionCache(session), b::update);
        stage.handle(write("create temp table scratch (n int)").withSessionCache(session), b::update);
        stage.handle(read(sql), b::read);
        session.commit();
        stage.handle(read(sql), b::read);
        assertEquals(4, b.calls.get(), "what was re-cached before the COMMIT must be gone after it");
    }

    @Test
    void aProcedureCallInATransactionInvalidatesAtOnceAndAgainHoweverItEnds() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;
        SessionCacheContext session = new SessionCacheContext();
        session.setImplicitTransactions(true);
        stage.handle(read(sql), b::read);

        // The procedure may have committed inside itself (routine in Oracle PL/SQL): others must see that now,
        // and a ROLLBACK afterwards cannot take it back.
        stage.handle(write("call recalc()").withSessionCache(session), b::update);
        stage.handle(read(sql), b::read);
        assertEquals(3, b.calls.get(), "invalidated at once, without waiting for a COMMIT that may never be sent");

        session.rollback();
        stage.handle(read(sql), b::read);
        assertEquals(4, b.calls.get(), "and again at the end, ROLLBACK included");
    }

    @Test
    void aReadThatStartedBeforeACommitCannotLeaveAStaleEntryBehind() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        Backend b = new Backend();
        String sql = "select v from " + t;

        // The reader asked the backend (and got the OLD row) just before the write committed and
        // invalidated; it stores its answer only afterwards.
        stage.handle(read(sql), s -> {
            ExecutionResult old = rows("old");
            try {
                stage.handle(write("update " + t + " set v = 'new'"), b::update);
            } catch (SQLException e) {
                throw new AssertionError(e);
            }
            return old;
        });

        ExecutionResult after = stage.handle(read(sql), s -> {
            b.calls.incrementAndGet();
            return rows("new");
        });
        assertEquals("new", after.rows().get(0).get(0), "the stale 'old' entry must be unreachable, not merely scheduled to expire");
    }

    // ---------------------------------------------------------------- the primary-key tier

    private static CacheStage pkStage(String table) {
        CacheStage stage = new CacheStage(cluster, List.of(), 30_000);
        stage.setPrimaryKeyCatalog(Map.of(table, List.of("id")));
        return stage;
    }

    private static Statement pkRead(String table, int id, String columns, AccessContext access) {
        return stmt("select " + columns + " from " + table + " where id = ?", access, SourceDialect.POSTGRES, List.of(id));
    }

    @Test
    void anInsertClearsACachedMissingRow() throws Exception {
        String t = table("orders");
        CacheStage stage = pkStage(t);
        AtomicInteger calls = new AtomicInteger();
        Statement lookup = pkRead(t, 7, "v", AccessContext.ANONYMOUS);

        ExecutionResult first = stage.handle(lookup, s -> { calls.incrementAndGet(); return noRows(); });
        assertEquals(0, first.rows().size());
        stage.handle(lookup, s -> { calls.incrementAndGet(); return noRows(); });
        assertEquals(1, calls.get(), "the absence is cached");

        stage.handle(write("insert into " + t + " (id, v) values (7, 'x')"), s -> ExecutionResult.ofUpdate(1));
        ExecutionResult after = stage.handle(lookup, s -> { calls.incrementAndGet(); return rows("x"); });
        assertEquals("x", after.rows().get(0).get(0), "row 7 exists now; a cached 'not found' would be wrong");
    }

    @Test
    void anUpdateThatIsNotByPrimaryKeyClearsEveryCachedRow() throws Exception {
        String t = table("orders");
        CacheStage stage = pkStage(t);
        AtomicInteger calls = new AtomicInteger();
        for (int id = 1; id <= 2; id++) {
            stage.handle(pkRead(t, id, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("old"); });
        }
        assertEquals(2, calls.get());

        stage.handle(write("update " + t + " set v = 'bulk' where status = 'open'"), s -> ExecutionResult.ofUpdate(2));
        for (int id = 1; id <= 2; id++) {
            stage.handle(pkRead(t, id, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("bulk"); });
        }
        assertEquals(4, calls.get(), "which rows a non-key UPDATE touched is unknown, so none can be trusted");
    }

    @Test
    void aPointWriteDropsEveryVariantOfThatRowAndNoOtherRow() throws Exception {
        String t = table("orders");
        CacheStage stage = pkStage(t);
        AtomicInteger calls = new AtomicInteger();
        AccessContext alice = new AccessContext("alice", Set.of(), Map.of());
        // Same row, three readers: a different column list (a masked view) and a different user.
        stage.handle(pkRead(t, 1, "v", alice), s -> { calls.incrementAndGet(); return rows("full"); });
        stage.handle(pkRead(t, 1, "'***'", alice), s -> { calls.incrementAndGet(); return rows("***"); });
        stage.handle(pkRead(t, 1, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("full"); });
        stage.handle(pkRead(t, 2, "v", alice), s -> { calls.incrementAndGet(); return rows("other row"); });
        assertEquals(4, calls.get(), "a masked read, an unmasked read and another user's read never collide");

        // ...and each is served from cache afterwards, still unmixed.
        assertEquals("***", stage.handle(pkRead(t, 1, "'***'", alice), s -> { throw new SQLException("miss"); }).rows().get(0).get(0));
        assertEquals("full", stage.handle(pkRead(t, 1, "v", alice), s -> { throw new SQLException("miss"); }).rows().get(0).get(0));

        stage.handle(stmt("update " + t + " set v = ? where id = ?", AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of("changed", 1)),
                s -> ExecutionResult.ofUpdate(1));
        for (Statement again : List.of(pkRead(t, 1, "v", alice), pkRead(t, 1, "'***'", alice), pkRead(t, 1, "v", AccessContext.ANONYMOUS))) {
            AtomicInteger hit = new AtomicInteger();
            stage.handle(again, s -> { hit.incrementAndGet(); return rows("fresh"); });
            assertEquals(1, hit.get(), "every variant of row 1 must have been dropped");
        }
        assertEquals("other row", stage.handle(pkRead(t, 2, "v", alice), s -> { throw new SQLException("row 2 must stay cached"); })
                .rows().get(0).get(0));
    }

    @Test
    void aPointWriteInsideATransactionStaysPreciseAtCommit() throws Exception {
        String t = table("orders");
        CacheStage stage = pkStage(t);
        AtomicInteger calls = new AtomicInteger();
        stage.handle(pkRead(t, 1, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("a"); });
        stage.handle(pkRead(t, 2, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("b"); });

        SessionCacheContext tx = new SessionCacheContext();
        tx.begin();
        stage.handle(stmt("update " + t + " set v = ? where id = ?", AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of("x", 1))
                .withSessionCache(tx), s -> ExecutionResult.ofUpdate(1));
        assertEquals("a", stage.handle(pkRead(t, 1, "v", AccessContext.ANONYMOUS), s -> { throw new SQLException("still cached"); })
                .rows().get(0).get(0), "others still see the committed value until COMMIT");
        tx.commit();

        stage.handle(pkRead(t, 1, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("x"); });
        assertEquals(3, calls.get(), "row 1 refetched after commit");
        stage.handle(pkRead(t, 2, "v", AccessContext.ANONYMOUS), s -> { throw new SQLException("row 2 untouched"); });
    }

    @Test
    void anExactKeyWriteBehindAnotherStatementDoesNotNarrowThatOne() throws Exception {
        String first = table("orders");
        String second = table("items");
        CacheStage stage = new CacheStage(cluster, List.of(), 30_000);
        stage.setPrimaryKeyCatalog(Map.of(first, List.of("id"), second, List.of("id")));
        AtomicInteger calls = new AtomicInteger();
        stage.handle(pkRead(first, 2, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("old"); });

        stage.handle(stmt("update " + first + " set v = 'all'; update " + second + " set v = ? where id = ?", AccessContext.ANONYMOUS,
                SourceDialect.POSTGRES, List.of("x", 1)), s -> ExecutionResult.ofUpdate(1));
        stage.handle(pkRead(first, 2, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("all"); });
        assertEquals(2, calls.get(), "the first statement changed every row, whatever the last one's WHERE says");
    }

    @Test
    void aPointWriteBehindACommentIsStillAPointWrite() throws Exception {
        String t = table("orders");
        CacheStage stage = pkStage(t);
        AtomicInteger calls = new AtomicInteger();
        stage.handle(pkRead(t, 1, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("a"); });
        stage.handle(pkRead(t, 2, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("b"); });

        stage.handle(stmt("/* app: billing */ update " + t + " set v = ? where id = ? -- by key", AccessContext.ANONYMOUS,
                SourceDialect.POSTGRES, List.of("x", 1)), s -> ExecutionResult.ofUpdate(1));
        stage.handle(pkRead(t, 1, "v", AccessContext.ANONYMOUS), s -> { calls.incrementAndGet(); return rows("x"); });
        assertEquals(3, calls.get(), "row 1 refetched");
        stage.handle(pkRead(t, 2, "v", AccessContext.ANONYMOUS), s -> { throw new SQLException("row 2 untouched"); });
    }

    @Test
    void aSessionSeesItsOwnUncommittedChangeToADocumentRowItDidNotQualify() throws Exception {
        String collection = table("people");
        RowCache documents = RowCache.create(cluster, null);
        documents.addDocumentTable("test", collection);
        CacheStage stage = stage(table("unrelated"));
        stage.setRowCache(documents);
        AtomicInteger calls = new AtomicInteger();
        BackendExecutor counted = s -> { calls.incrementAndGet(); return rows("{}"); };
        String lookup = "select doc from test." + collection + " where id = ?";
        Statement mine = stmt(lookup, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of("k"));
        Statement otherRow = stmt(lookup, AccessContext.ANONYMOUS, SourceDialect.POSTGRES, List.of("k2"));
        SessionCacheContext session = new SessionCacheContext();
        session.setImplicitTransactions(true);

        stage.handle(mine, counted::execute);
        stage.handle(mine, counted::execute);
        stage.handle(otherRow, counted::execute);
        assertEquals(2, calls.get());

        stage.handle(stmt("update " + collection + " set doc = ? where id = ?", AccessContext.ANONYMOUS, SourceDialect.POSTGRES,
                List.of("{}", "k")).withSessionCache(session), s -> ExecutionResult.ofUpdate(1));
        stage.handle(mine.withSessionCache(session), counted::execute);
        assertEquals(3, calls.get(), "the writer reads its own change from the backend");
        stage.handle(mine, counted::execute);
        assertEquals(3, calls.get(), "others keep the committed row, and the uncommitted one was not cached over it");

        session.commit();
        stage.handle(mine, counted::execute);
        assertEquals(4, calls.get(), "after COMMIT the row is gone");
        stage.handle(otherRow, counted::execute);
        assertEquals(4, calls.get(), "and only that row: the WHERE named it");
    }

    // ---------------------------------------------------------------- wiring

    @Test
    void routingKeepsTheSessionContext() {
        SessionCacheContext ctx = new SessionCacheContext();
        Statement s = read("select 1").withSessionCache(ctx);
        assertSame(ctx, s.withRouting("w", "pg1").sessionCache(), "RouterStage re-routes statements; the session must survive that");
        assertSame(ctx, s.withSqlText("select 2").sessionCache());
        assertSame(ctx, s.withAccessContext(AccessContext.ANONYMOUS).sessionCache());
    }

    @Test
    void transactionBoundariesOfTheSessionExecutorReachTheCache() throws Exception {
        String t = table("orders");
        CacheStage stage = stage(t);
        AtomicInteger backendCalls = new AtomicInteger();
        BackendExecutor backend = s -> {
            backendCalls.incrementAndGet();
            return s.sqlText().startsWith("update") ? ExecutionResult.ofUpdate(1) : rows("v");
        };
        BackendRegistry registry = BackendRegistry.fromConfig(null, null, null, null, new LinkedHashMap<>());
        RoutingBackendExecutor executor = new RoutingBackendExecutor(registry, backend);
        StatementPipeline session = new StatementPipeline(List.of(stage), executor);
        StatementPipeline otherSession = new StatementPipeline(List.of(stage), new RoutingBackendExecutor(registry, backend));
        String sql = "select v from " + t;

        otherSession.execute(read(sql));
        otherSession.execute(read(sql));
        assertEquals(1, backendCalls.get());

        executor.beginTransaction();
        session.execute(write("update " + t + " set v = 2"));
        otherSession.execute(read(sql));
        assertEquals(2, backendCalls.get(), "BEGIN + UPDATE: the other session's entry is untouched");
        executor.endTransaction(false);
        otherSession.execute(read(sql));
        assertEquals(2, backendCalls.get(), "ROLLBACK: still a hit");

        executor.beginTransaction();
        session.execute(write("update " + t + " set v = 3"));
        executor.endTransaction(true);
        otherSession.execute(read(sql));
        assertEquals(4, backendCalls.get(), "COMMIT: the entry is gone (3 = update, 4 = refill)");
    }
}
