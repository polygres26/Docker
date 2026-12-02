package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.CacheDirective;
import com.sayonora.warp.core.ColumnInfo;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.PipelineStage;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Invalidation the application or operator declares: {@code warp_invalidate(...)}, {@code warp:invalidate}
 * comments and {@code WARP_CACHE_PROCEDURE_TABLES}. The backend is a fake that records what reaches it, so
 * "was this read served from cache" is "did it reach the backend".
 */
class CacheDeclaredInvalidationTest {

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

    /** Two cached tables, a stage with an optional procedure map, and a recording backend. */
    private static final class Fixture {
        final String orders = "d_orders" + SEQ.incrementAndGet();
        final String items = "d_items" + SEQ.incrementAndGet();
        final CacheStage cache = new CacheStage(cluster, List.of(orders, items), 30_000);
        final List<String> backend = new ArrayList<>();
        boolean failNext;

        Fixture map(String spec) {
            cache.setProcedureTables(ProcedureTables.parse(spec));
            return this;
        }

        StatementPipeline session(PipelineStage... between) {
            List<PipelineStage> stages = new ArrayList<>();
            stages.add(new CacheDirectiveStage(cache));
            stages.addAll(List.of(between));
            stages.add(cache);
            return new StatementPipeline(stages, s -> {
                backend.add(s.sqlText());
                if (failNext) {
                    failNext = false;
                    throw new SQLException("boom");
                }
                return s.sqlText().regionMatches(true, 0, "select", 0, 6)
                        ? ExecutionResult.ofQuery(List.of(new ColumnInfo("v", Types.VARCHAR, 0, 0, 0, false)),
                                List.of(List.of("v" + backend.size())))
                        : ExecutionResult.ofUpdate(1);
            });
        }

        /** Whether reading the table now is answered without the backend. Leaves it cached either way. */
        boolean cached(StatementPipeline session, String table) throws SQLException {
            int before = backend.size();
            run(session, "select v from " + table);
            return backend.size() == before;
        }

        void warm(StatementPipeline session) throws SQLException {
            cached(session, orders);
            cached(session, items);
            assertTrue(cached(session, orders));
            assertTrue(cached(session, items));
        }
    }

    private static ExecutionResult run(StatementPipeline session, String sql, Object... binds) throws SQLException {
        return session.execute(Statement.of(SourceDialect.POSTGRES, sql, List.of(binds)));
    }

    // ---------------------------------------------------------------- the comment

    @Test
    void aHintNarrowsAProcedureCallToTheTablesItNames() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline s = f.session();
        f.warm(s);
        run(s, "CALL bump() /* warp:invalidate(" + f.orders + ") */");
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));
    }

    @Test
    void aHintSurvivesALaterStageRewritingTheStatement() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline s = f.session((statement, next) ->
                next.proceed(statement.withSqlText(statement.sqlText().replaceAll("/\\*.*?\\*/", ""))));
        f.warm(s);
        run(s, "CALL bump() /* warp:invalidate(" + f.orders + ") */");
        assertFalse(f.backend.get(f.backend.size() - 1).contains("warp"));
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));
    }

    @Test
    void aHintedCallThatFailsStillInvalidates() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline s = f.session();
        f.warm(s);
        f.failNext = true;
        assertThrows(SQLException.class, () -> run(s, "CALL bump() /* warp:invalidate(" + f.orders + ") */"));
        assertFalse(f.cached(s, f.orders));
    }

    @Test
    void aHintOnAWriteAddsWhatATriggerChanges() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline s = f.session();
        f.warm(s);
        run(s, "insert into " + f.orders + " values (1) /* warp:invalidate(" + f.items + ") */");
        assertFalse(f.cached(s, f.orders));
        assertFalse(f.cached(s, f.items));
    }

    @Test
    void aHintNamingTheWrittenTableDropsEveryRowOfItNotJustTheOneWritten() throws Exception {
        Fixture f = new Fixture();
        f.cache.setPrimaryKeyCatalog(Map.of(f.orders, List.of("id")));
        StatementPipeline s = f.session();
        String byId = "select v from " + f.orders + " where id = ?";
        run(s, byId, 1);
        run(s, byId, 2);
        run(s, "update " + f.orders + " set v = 1 where id = ?", 1);
        int before = f.backend.size();
        run(s, byId, 2);
        assertEquals(before, f.backend.size(), "without a hint, only the written row goes");

        run(s, "update " + f.orders + " set v = 1 where id = ? /* warp:invalidate(" + f.orders + ") */", 1);
        before = f.backend.size();
        run(s, byId, 2);
        assertEquals(before + 1, f.backend.size(), "the hint says a trigger may have changed other rows");
    }

    // ---------------------------------------------------------------- the procedure map

    @Test
    void mappedUnmappedAndHarmlessCalls() throws Exception {
        Fixture f = new Fixture();
        f.map("bump=" + f.orders + "; log_it=none");
        StatementPipeline s = f.session();

        f.warm(s);
        run(s, "CALL bump(1)");
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));

        f.warm(s);
        run(s, "CALL log_it()");
        assertTrue(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));

        f.warm(s);
        run(s, "CALL somebody_elses()");
        assertFalse(f.cached(s, f.orders));
        assertFalse(f.cached(s, f.items));
    }

    @Test
    void aMappedFunctionInASelectInvalidatesAndIsNeverServedFromCache() throws Exception {
        Fixture f = new Fixture();
        f.map("bump_fn=" + f.orders);
        StatementPipeline s = f.session();
        f.warm(s);
        int before = f.backend.size();
        run(s, "select bump_fn()");
        run(s, "select bump_fn()");
        assertEquals(before + 2, f.backend.size(), "the function has to run every time");
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));

        run(s, "select bump_fn(id) from " + f.items);
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items), "reading items through the function does not change items");
    }

    @Test
    void aCallAFrontEndRewroteIntoASelectIsStillACall() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline s = f.session();
        Statement rewritten = Statement.of(SourceDialect.SQL_SERVER, "SELECT * FROM bump(?)", List.of(1))
                .withCacheDirective(CacheDirective.forProcedureCall("dbo.bump"));
        f.warm(s);
        s.execute(rewritten);
        assertFalse(f.cached(s, f.orders), "nothing is known about bump: it may have written anything");
        assertFalse(f.cached(s, f.items));

        f.map("bump=" + f.orders);
        f.warm(s);
        s.execute(rewritten);
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));
    }

    // ---------------------------------------------------------------- warp_invalidate

    @Test
    void warpInvalidateIsAnsweredByWarpAndTakesEffectAtOnceInAutocommit() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline s = f.session();
        f.warm(s);
        int before = f.backend.size();
        ExecutionResult result = run(s, "SELECT warp_invalidate('public." + f.orders + "', 'not_cached')");
        assertEquals(before, f.backend.size(), "the backend has no such function");
        assertTrue(result.isQuery());
        assertEquals(List.of("warp_invalidate"), result.columnNames());
        assertEquals(1, result.rows().get(0).get(0), "how many of the named tables are cached ones");
        assertFalse(f.cached(s, f.orders));
        assertTrue(f.cached(s, f.items));

        assertFalse(run(s, "CALL warp_invalidate(?)", f.items).isQuery());
        assertFalse(f.cached(s, f.items));

        f.warm(s);
        assertEquals(2, run(s, "SELECT warp_invalidate('*')").rows().get(0).get(0));
        assertFalse(f.cached(s, f.orders));
        assertFalse(f.cached(s, f.items));
    }

    @Test
    void inATransactionItTakesEffectAtCommit() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline writer = f.session();
        StatementPipeline reader = f.session();
        f.warm(reader);
        writer.sessionCache().begin();
        run(writer, "SELECT warp_invalidate('" + f.orders + "')");
        assertTrue(f.cached(reader, f.orders), "nothing is committed yet");
        assertFalse(f.cached(writer, f.orders), "but this session has said it changed the table, so it must look");
        writer.sessionCache().commit();
        assertFalse(f.cached(reader, f.orders));
        assertTrue(f.cached(reader, f.items));
    }

    @Test
    void onRollbackItIsForgotten() throws Exception {
        Fixture f = new Fixture();
        StatementPipeline writer = f.session();
        StatementPipeline reader = f.session();
        f.warm(reader);
        writer.sessionCache().begin();
        run(writer, "CALL warp_invalidate('*')");
        writer.sessionCache().rollback();
        assertTrue(f.cached(reader, f.orders));
        assertTrue(f.cached(reader, f.items));
    }

    @Test
    void withoutACacheItStillAnswers() throws Exception {
        List<String> backend = new ArrayList<>();
        StatementPipeline s = new StatementPipeline(List.of(new CacheDirectiveStage(null)), statement -> {
            backend.add(statement.sqlText());
            return ExecutionResult.ofUpdate(0);
        });
        assertEquals(0, run(s, "SELECT warp_invalidate('orders')").rows().get(0).get(0));
        assertTrue(backend.isEmpty());
        run(s, "CALL p() /* warp:invalidate(orders) */");
        assertEquals(1, backend.size());
    }

    // ---------------------------------------------------------------- calls made outside the pipeline

    @Test
    void aCallTheFrontEndRunsItselfIsStillSeenByTheCache() throws Exception {
        Fixture f = new Fixture();
        f.map("bump=" + f.orders);
        StatementPipeline reader = f.session();
        StatementPipeline writer = f.session((statement, next) -> {
            if (statement.sqlText().startsWith("BEGIN")) {
                throw new AssertionError("only the cache stages see a call run outside the pipeline");
            }
            return next.proceed(statement);
        });
        writer.sessionCache().setImplicitTransactions(true);
        f.warm(reader);
        AtomicInteger ran = new AtomicInteger();
        writer.executeExternally(Statement.of(SourceDialect.ORACLE, "BEGIN bump(:1); END;", List.of(1)), ran::incrementAndGet);
        assertEquals(1, ran.get());
        assertFalse(f.cached(reader, f.orders), "at once: the procedure may have committed itself");
        assertTrue(f.cached(reader, f.items));
        writer.sessionCache().commit();
        assertFalse(f.cached(reader, f.orders), "and again at COMMIT");
    }
}
