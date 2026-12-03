package com.sayonora.warp.cluster;

import com.sayonora.warp.core.CacheDirective;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.ExternalCallAware;
import com.sayonora.warp.core.PipelineChain;
import com.sayonora.warp.core.SessionCacheContext;
import com.sayonora.warp.core.Statement;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.io.Serializable;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.MutableEntry;
import org.apache.ignite.IgniteCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class CacheStage implements ExternalCallAware {

    private static final Logger log = LoggerFactory.getLogger(CacheStage.class);

    // The table a write statement names first, with the optional quotes real drivers and ORMs put around it.
    // Used for the session's read-your-writes check and for labels; which cached tables a statement affects
    // is decided by mention (see mentionedTables, and planSharedRows for the shared rows), not by this.
    private static final Pattern WRITE_TARGET = Pattern.compile(
            "^\\s*(?:insert\\s+(?:ignore\\s+)?into|update(?:\\s+only)?|delete\\s+from|merge\\s+into|replace\\s+into"
                    + "|upsert\\s+into|create\\s+table(?:\\s+if\\s+not\\s+exists)?|alter\\s+table(?:\\s+only)?"
                    + "|drop\\s+table(?:\\s+if\\s+exists)?|truncate(?:\\s+table)?)\\s+"
                    + "(\"?[A-Za-z_][\\w$]*\"?)(?:\\.(\"?[A-Za-z_][\\w$]*\"?))?",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern FROM_TARGET = Pattern.compile(
            "\\bfrom\\s+\"?([A-Za-z_][\\w$]*)\"?(?:\\.\"?([A-Za-z_][\\w$]*)\"?)?", Pattern.CASE_INSENSITIVE);

    // Deliberately narrow, deliberately regex-based (same style as everything else in this
    // class): a single-table, primary-key-EQUALITY SELECT against a dynamowire-backed table's
    // own fixed physical shape (pk_value, sk_value, item -- see PgItemStore's own DDL). Anything
    // that isn't exactly this shape -- a join, an extra predicate, a range, a projection other
    // than the bare "item" column -- falls straight through to the existing table-pattern result
    // cache below, completely unaffected. This is the SQL-side half of the shared row cache: see
    // RowCache's own javadoc for why dynamowire's GetItem and this SELECT shape can share one
    // cache entry for the same row.
    private static final Pattern ROW_LOOKUP_NO_SK = Pattern.compile(
            "^\\s*select\\s+item\\s+from\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?)\\s+where\\s+pk_value\\s*=\\s*\\?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern ROW_LOOKUP_WITH_SK = Pattern.compile(
            "^\\s*select\\s+item\\s+from\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?)\\s+where\\s+pk_value\\s*=\\s*\\?\\s+and\\s+sk_value\\s*=\\s*\\?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);
    // Same shape, write side -- an UPDATE/DELETE whose WHERE clause is exactly this table's
    // primary key (nothing else) unambiguously touches at most one row, so it's always safe to
    // invalidate that one row-cache entry by its exact key rather than falling back to this
    // stage's existing whole-table invalidation below (which still runs too, for the ordinary
    // result cache). A write with any OTHER predicate shape is left alone here -- this only ever
    // narrows what gets invalidated, never widens it, so getting the match wrong just means a
    // stale row-cache entry sits until its TTL, not a correctness bug.
    private static final Pattern ROW_WRITE = Pattern.compile(
            "^\\s*(?:update\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?)\\s+set\\s+.+?"
                    + "|delete\\s+from\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?))"
                    + "\\s+where\\s+pk_value\\s*=\\s*\\?(\\s+and\\s+sk_value\\s*=\\s*\\?)?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    // mongowire's own fixed physical shape is simpler than dynamowire's -- always exactly one key
    // column ("id", holding the Mongo Extended-JSON form of _id) and one value column ("doc", the
    // whole document as jsonb -- see PostgresDocumentStore's own DDL). No sort-key equivalent
    // exists for Mongo documents, so unlike the dynamowire patterns above there's only ever one
    // shape each for lookup and write.
    //
    // Unlike dynamowire's physical names (always a bare lowercase identifier), PostgresDocumentStore
    // ALWAYS double-quotes both the schema and the table ("db"."collection", case-preserving) --
    // see its own qualifiedTable()/quoteIdent() -- so each identifier part here may be quoted, and the
    // group keeps the quotes: CacheSql#identifier needs them to tell "userProfiles" from userProfiles.
    private static final String MONGO_IDENT = "(\"[A-Za-z_][\\w$]*\"|[A-Za-z_][\\w$]*)";
    private static final Pattern MONGO_ROW_LOOKUP = Pattern.compile(
            "^\\s*select\\s+doc\\s+from\\s+" + MONGO_IDENT + "\\." + MONGO_IDENT
                    + "\\s+where\\s+id\\s*=\\s*\\?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);
    // The schema is optional on the write side: a session with a search_path leaves it out.
    private static final Pattern MONGO_ROW_WRITE = Pattern.compile(
            "^\\s*(?:update\\s+(?:only\\s+)?(?:" + MONGO_IDENT + "\\.)?" + MONGO_IDENT + "\\s+set\\s+.+?"
                    + "|delete\\s+from\\s+(?:only\\s+)?(?:" + MONGO_IDENT + "\\.)?" + MONGO_IDENT + ")"
                    + "\\s+where\\s+id\\s*=\\s*\\?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    /** {@code null} return means "not a known dynamowire-backed table", keyed by the PHYSICAL
     * table name a SQL statement actually contains. Non-null means "yes, and here's whether it
     * has a sort key" -- needed to tell a genuine single-row lookup (every key column pinned)
     * from one that could still match more than one row (only the partition key pinned on a
     * table that also has a sort key). */
    @FunctionalInterface
    public interface RowTableLookup {
        Boolean hasSortKey(String physicalTable);
    }

    // Generic point-lookup/point-write SQL shape, used only when a table has a REAL discovered
    // primary key (PrimaryKeyCatalog) -- unlike ROW_LOOKUP_*/ROW_WRITE above (dynamowire/mongowire's
    // own fixed physical column names), this has to accept ANY WHERE clause shape and then verify
    // structurally (in Java, see matchesExactPkPredicate below) that it's a pure conjunction of
    // equality predicates covering EXACTLY the table's real PK columns -- a regex alone can't
    // express "these N columns, any order, nothing else" for an arbitrary column-name set.
    private static final Pattern GENERIC_SELECT = Pattern.compile(
            "^\\s*select\\s+.+?\\s+from\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?)\\s+where\\s+(.+?)\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    private static final Pattern GENERIC_WRITE = Pattern.compile(
            "^\\s*(?:update\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?)\\s+set\\s+.+?"
                    + "|delete\\s+from\\s+([A-Za-z_][\\w$]*(?:\\.[A-Za-z_][\\w$]*)?))"
                    + "\\s+where\\s+(.+?)\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    // One conjunct: "col = ?", allowing an optional table-alias/schema qualifier before the column
    // (e.g. "o.id = ?") since a real generated UPDATE/SELECT sometimes qualifies WHERE columns even
    // against a single table -- the qualifier itself is discarded, only the bare column name feeds
    // into the PK-column-set comparison.
    private static final Pattern EQUALITY_CONJUNCT = Pattern.compile(
            "(?:[A-Za-z_][\\w$]*\\.)?([A-Za-z_][\\w$]*)\\s*=\\s*\\?");

    private final WarpCluster cluster;
    private final CacheGenerations generations;

    // The tables a SELECT must mention to be cached at all (WARP_CACHE_TABLES, as written), each with the
    // bare name its entries are indexed and invalidated under.
    private volatile List<TablePattern> readPatterns = List.of();
    // Every table whose cached data a write could make stale: the configured ones plus every table with a
    // discovered primary key. A statement "mentions" a table when its name appears in the text.
    private volatile List<TablePattern> mentionPatterns = List.of();
    private volatile List<String> cacheTableNames = List.of();
    private volatile long ttlMillis;

    private record TablePattern(String bare, Pattern pattern) {
    }

    // Deliberately byte[], not a typed IgniteCache<String, ExecutionResult> -- tried that (to
    // skip the manual serialize/deserialize below and let Ignite's own marshaller handle it) in
    // pursuit of a sub-0.3ms cache-hit target, and it crashed real requests: Ignite's reflective
    // marshaller path throws "can't get field offset on a record class" for ExecutionResult
    // specifically because it's a Java record, not a plain class. Caught live, reverted. A safe
    // version of that idea would need either a non-record DTO or a custom Ignite Binary type
    // registration -- not attempted here given the correctness risk of hand-rolling encoding for
    // arbitrary JDBC row values (Object cells can be nearly any JDBC type) under time pressure.
    private volatile IgniteCache<String, byte[]> resultCache;

    // Housekeeping only: which result-cache keys exist per table, so an invalidation can free them at
    // once instead of leaving them to expire. Correctness does NOT depend on it -- the generation token in
    // every key (see CacheGenerations) is what makes an invalidated entry unreachable.
    private volatile IgniteCache<String, java.util.Set<String>> keysByTable;

    // Set post-construction by Main -- the shared com.sayonora.warp.core.SqlMetricsCollector
    // doesn't exist yet when CacheStage is built (it needs the cache cluster up first). Nullable:
    // a cache hit still works fine with no metrics collector attached, it just leaves the "cache
    // hit" timing row unrecorded, same as before this feature existed.
    private volatile com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;

    // Both nullable, and set post-construction by Main (which builds CacheStage before either exists) --
    // the same set-after-the-fact pattern sqlMetrics above uses. rowCache being null disables the
    // SQL-side row-cache fast path entirely. Which tables are mongowire's the row cache knows itself;
    // rowTableLookup being null means dynamowire's table shape is never recognized.
    private volatile RowCache rowCache;
    private volatile RowTableLookup rowTableLookup;

    // The generic (any-backend, any-table, any-PK-column-name) point-lookup/point-write cache --
    // see PrimaryKeyCatalog's own javadoc for scope and the "first backend wins" simplification.
    // One entry per ROW (backend + table + primary-key values + the table's generation token), holding
    // every variant of the SELECT that was asked for it (different column lists, different users): a
    // point write has to remove them all, and it knows only the row, not who read it or how.
    private volatile Map<String, List<String>> primaryKeysByTable = Map.of();
    private volatile IgniteCache<String, HashMap<String, byte[]>> pkRowCache;

    // Off by default: two users with different GRANTs, row-level security or masking must not be
    // handed each other's cached rows, and Warp cannot see what the backend would have allowed.
    // Turn on only when every user is known to see the same data.
    private volatile boolean shareAcrossUsers;
    // Off by default: an Oracle-, MySQL- or SQL Server-emulating session runs with the backend's emulation layer
    // switched on, so identical text can mean something different there than for a plain Postgres client.
    // Turn on when the queries are plain SQL, to let one protocol fill the cache for another.
    private volatile boolean shareAcrossProtocols;
    // Off by default: a transaction can see data nobody else may (its own uncommitted writes), and under
    // REPEATABLE READ its snapshot is older than the cache. When on, a read inside a transaction may be
    // ANSWERED from the cache (never stored), unless it touches a table this session has written.
    private volatile boolean readsInTransactions;

    // What stored procedures and functions write, as the operator declared it (WARP_CACHE_PROCEDURE_TABLES).
    private volatile ProcedureTables procedureTables = ProcedureTables.parse(null);

    private final CacheStats stats = new CacheStats();

    public CacheStats stats() {
        return stats;
    }

    /** See {@link #shareAcrossUsers}. {@code WARP_CACHE_SHARE_ACROSS_USERS}. */
    public void setShareAcrossUsers(boolean shareAcrossUsers) {
        this.shareAcrossUsers = shareAcrossUsers;
    }

    /** See {@link #shareAcrossProtocols}. {@code WARP_CACHE_SHARE_ACROSS_PROTOCOLS}. */
    public void setShareAcrossProtocols(boolean shareAcrossProtocols) {
        this.shareAcrossProtocols = shareAcrossProtocols;
    }

    /** See {@link #readsInTransactions}. {@code WARP_CACHE_READS_IN_TRANSACTIONS}. */
    public void setReadsInTransactions(boolean readsInTransactions) {
        this.readsInTransactions = readsInTransactions;
    }

    public void setProcedureTables(ProcedureTables procedureTables) {
        this.procedureTables = procedureTables;
    }

    /** Live shape of the cache tiers for the admin API. Entry counts are cluster-wide primary entries. */
    public record Info(List<String> tablePatterns, long ttlMillis, long resultEntries, long pkEntries,
            long indexedTables, boolean rowCacheAttached, long rowEntries) {
    }

    public Info info() {
        List<String> patterns = cacheTableNames;
        RowCache rc = this.rowCache;
        return new Info(patterns, ttlMillis, resultCache.size(org.apache.ignite.cache.CachePeekMode.PRIMARY),
                pkRowCache.size(org.apache.ignite.cache.CachePeekMode.PRIMARY),
                keysByTable.size(org.apache.ignite.cache.CachePeekMode.PRIMARY),
                rc != null, rc == null ? 0 : rc.size());
    }

    /** Operator-triggered invalidation of every tier this stage owns (result, primary-key row and shared row caches). */
    public void invalidateEverything(String reason) {
        clearAll(reason);
        pkRowCache.clear();
        RowCache rc = this.rowCache;
        if (rc != null) {
            rc.clearAll(reason);
        }
    }

    public CacheStage(WarpCluster cluster, List<String> cacheTablePatterns, long ttlMillis) {
        this.cluster = cluster;
        this.generations = new CacheGenerations(cluster);
        this.cacheTableNames = cacheTablePatterns.stream().map(String::trim).toList();
        this.ttlMillis = ttlMillis;
        this.resultCache = cluster.getOrCreateCache(cacheName(ttlMillis), ttlMillis);
        this.keysByTable = cluster.getOrCreateCache("warp-query-cache-index", 0);
        this.pkRowCache = cluster.getOrCreateCache(pkCacheName(ttlMillis), ttlMillis);
        rebuildPatterns();
    }

    /** Called once from {@code Main} after {@link PrimaryKeyCatalog#discover} runs (needs
     * {@code BackendRegistry} to exist first), and again on a config reload that changes {@code
     * WARP_CACHE_TABLES}. An empty/absent entry for a table just means the generic PK fast path
     * doesn't apply to it -- existing table-level caching/invalidation is unaffected either way. */
    public void setPrimaryKeyCatalog(Map<String, List<String>> primaryKeysByTable) {
        this.primaryKeysByTable = primaryKeysByTable == null ? Map.of() : Map.copyOf(primaryKeysByTable);
        rebuildPatterns();
    }

    private void rebuildPatterns() {
        List<TablePattern> read = new ArrayList<>();
        Set<String> bare = new LinkedHashSet<>();
        for (String name : cacheTableNames) {
            String trimmed = name.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            String b = bareTableName(normalizeTable(trimmed));
            read.add(new TablePattern(b, Pattern.compile("\\b" + Pattern.quote(trimmed) + "\\b", Pattern.CASE_INSENSITIVE)));
            bare.add(b);
        }
        bare.addAll(primaryKeysByTable.keySet());
        List<TablePattern> mention = new ArrayList<>();
        for (String b : bare) {
            mention.add(new TablePattern(b, Pattern.compile("\\b" + Pattern.quote(b) + "\\b", Pattern.CASE_INSENSITIVE)));
        }
        this.readPatterns = List.copyOf(read);
        this.mentionPatterns = List.copyOf(mention);
    }

    private static String cacheName(long ttlMillis) {
        return "warp-query-cache-ttl" + ttlMillis;
    }

    // Not the name the earlier byte[]-per-key version used: a node on the old code in the same cluster
    // would otherwise read these entries as the wrong type.
    private static String pkCacheName(long ttlMillis) {
        return "warp-generic-pk-rows-ttl" + ttlMillis;
    }

    public static CacheStage fromConfig(WarpCluster cluster, String cacheTablesSpec, String ttlMillisSpec) {
        List<String> tables = new ArrayList<>();
        if (cacheTablesSpec != null && !cacheTablesSpec.isBlank()) {
            for (String entry : cacheTablesSpec.split(",")) {
                String trimmed = entry.trim();
                if (!trimmed.isEmpty()) {
                    tables.add(trimmed);
                }
            }
        }
        long ttl = ttlMillisSpec == null || ttlMillisSpec.isBlank() ? 30_000 : Long.parseLong(ttlMillisSpec);
        return new CacheStage(cluster, tables, ttl);
    }

    public static CacheStage fromConfigOrNull(WarpCluster cluster, String cacheTablesSpec, String ttlMillisSpec) {
        if (!cluster.enabled() || cacheTablesSpec == null || cacheTablesSpec.isBlank()) {
            return null;
        }
        return fromConfig(cluster, cacheTablesSpec, ttlMillisSpec);
    }

    public void reconfigure(String cacheTablesSpec, String ttlMillisSpec) {
        List<String> tables = new ArrayList<>();
        if (cacheTablesSpec != null && !cacheTablesSpec.isBlank()) {
            for (String entry : cacheTablesSpec.split(",")) {
                String trimmed = entry.trim();
                if (!trimmed.isEmpty()) {
                    tables.add(trimmed);
                }
            }
        }
        long newTtl = ttlMillisSpec == null || ttlMillisSpec.isBlank() ? 30_000 : Long.parseLong(ttlMillisSpec);
        this.cacheTableNames = tables.stream().map(String::trim).toList();
        rebuildPatterns();
        if (newTtl != this.ttlMillis) {
            this.resultCache = cluster.getOrCreateCache(cacheName(newTtl), newTtl);
            this.pkRowCache = cluster.getOrCreateCache(pkCacheName(newTtl), newTtl);
            this.ttlMillis = newTtl;
            log.info("cache: TTL changed to {}ms, now serving from a fresh (empty) cache instance", newTtl);
        }
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        CacheSql.Analysis analysis = CacheSql.analyze(statement.sqlText(), statement.sourceDialect());
        Writes writes = writesOf(statement, analysis.kind());
        if (writes != null) {
            return handleWrite(statement, next, writes);
        }
        return analysis.kind() == CacheSql.Kind.READ
                ? handleRead(statement, next, analysis.cacheable())
                : next.proceed(statement);
    }

    // ------------------------------------------------------------------------------------------
    // reads
    // ------------------------------------------------------------------------------------------

    private ExecutionResult handleRead(Statement statement, PipelineChain next, boolean cacheable) throws SQLException {
        String sql = statement.sqlText();
        if (!cacheable) {
            // A locking read, SELECT INTO, a volatile function, more than one statement: never stored, never served.
            stats.bypass(CacheStats.BYPASS_NOT_CACHEABLE, extractFromTarget(sql));
            return next.proceed(statement);
        }
        SessionCacheContext session = statement.sessionCache();
        boolean lookupOnly = false;
        if (session != null) {
            if (session.privateBackendState()) {
                // The session's connection has state of its own: its answer is not another session's, nor theirs its.
                stats.bypass(CacheStats.BYPASS_SESSION_STATE, extractFromTarget(sql));
                return next.proceed(statement);
            }
            if (session.hasPendingWrites() && session.pendingTouches(tablesOfRead(sql))) {
                // This session has changed one of these tables and not committed: it has to see that,
                // and nobody else may be handed it.
                stats.bypass(CacheStats.BYPASS_PENDING_WRITE, extractFromTarget(sql));
                return next.proceed(statement);
            }
            if (session.inTransaction()) {
                if (!readsInTransactions) {
                    stats.bypass(CacheStats.BYPASS_IN_TRANSACTION, extractFromTarget(sql));
                    return next.proceed(statement);
                }
                lookupOnly = true;
            }
        }
        // The two single-row caches are keyed by physical table name alone (no backend), so a
        // connection routed to one backend/set (backendScope != null) must never read or fill
        // them: a same-named table on another backend would answer with the wrong backend's row.
        // The result cache below keys on the routed backend and stays on.
        if (statement.backendScope() == null) {
            ExecutionResult rowResult = tryRowCacheLookup(statement, next, lookupOnly);
            if (rowResult != null) {
                return rowResult;
            }
            ExecutionResult genericPkResult = tryGenericPkLookup(statement, next, lookupOnly);
            if (genericPkResult != null) {
                return genericPkResult;
            }
        }
        List<String> indexed = matchedCacheTables(sql);
        if (!indexed.isEmpty()) {
            return handleCacheableSelect(statement, next, indexed, lookupOnly);
        }
        // Reached only when NONE of the three cache tiers even attempted this SELECT -- until
        // this counter existed, this was a completely silent fallthrough with no record at all
        // of why. See CacheStats.BYPASS_* for the two real, distinguishable reasons: no tables
        // configured at all (an empty WARP_CACHE_TABLES, or CacheStage never constructed --
        // this branch only runs when it was), versus tables ARE configured but this statement's
        // own table isn't one of them.
        stats.bypass(cacheTableNames.isEmpty() ? CacheStats.BYPASS_NOT_CONFIGURED : CacheStats.BYPASS_TABLE_NOT_CACHED,
                extractFromTarget(sql));
        return next.proceed(statement);
    }

    private ExecutionResult handleCacheableSelect(Statement statement, PipelineChain next, List<String> indexed,
            boolean lookupOnly) throws SQLException {
        // The generation tokens are read BEFORE the backend is asked, and the entry is stored under the
        // key they produced. A write that commits (and bumps a token) while this read is in flight
        // therefore makes this entry unreachable instead of leaving a stale one for the TTL.
        String key = cacheKey(statement, generations.resultKey(indexed), shareAcrossUsers, shareAcrossProtocols);
        long start = System.nanoTime();
        byte[] cachedBytes = resultCache.get(key);
        if (cachedBytes != null) {
            long elapsedNanos = System.nanoTime() - start;
            stats.hit(CacheStats.TIER_RESULT, extractFromTarget(statement.sqlText()));
            log.debug("cache hit: {}", key);
            if (sqlMetrics != null) {
                sqlMetrics.recordRttOutcome(com.sayonora.warp.core.SqlMetricsCollector.protocolName(statement.sourceDialect()),
                        com.sayonora.warp.core.SqlMetricsCollector.OUTCOME_CACHE_HIT, elapsedNanos);
            }
            return deserialize(cachedBytes);
        }
        stats.miss(CacheStats.TIER_RESULT, extractFromTarget(statement.sqlText()));
        ExecutionResult result = next.proceed(statement);
        if (lookupOnly) {
            return result;
        }
        byte[] serialized = serialize(result);
        // Synchronous, deliberately -- an earlier version of this fix made this putAsync
        // (fire-and-forget), reasoning the client already has its answer and doesn't need to wait
        // for the Ignite write. Reverted: it broke real, already-encoded correctness guarantees --
        // CacheStageGenericPkTest's own back-to-back "populate, then immediately read the same
        // key" assertions (see e.g. compositePkOrderIndependentInWhereClause) started failing
        // because the very next call could race ahead of the async put and see a miss instead of
        // the hit that call, and the codebase at large, assumes is guaranteed once this method has
        // returned. See docs/RTT_BASELINE_2026.md for the measured cost of keeping this
        // synchronous (small in the JIT-warm steady state; the multi-millisecond numbers this
        // session originally measured were dominated by one-time JVM/Ignite classloading and JIT
        // warm-up on a table's first-ever access, not a fixable per-request cost).
        resultCache.put(key, serialized);
        for (String table : indexed) {
            keysByTable.invoke(table, new AddKeyEntryProcessor(key));
        }
        return result;
    }

    /**
     * Everything that decides whether two statements may share a result: who is asking (unless sharing
     * across users is on), what they may see (roles, attributes), which backend answers, the dialect
     * they were written in, the SQL, the typed bind values, and the generation tokens of the tables read.
     */
    static String cacheKey(Statement statement, String generationKey, boolean shareAcrossUsers,
            boolean shareAcrossProtocols) {
        StringBuilder sb = new StringBuilder(statement.sqlText().length() + 96);
        sb.append("v2|").append(generationKey).append('|')
                .append(statement.tenantId()).append('|')
                .append(statement.targetBackend()).append('|')
                .append(backendIdentity(statement)).append('|')
                .append(shareAcrossProtocols ? "*" : statement.sourceDialect()).append('|')
                .append(statement.sqlText()).append('|')
                .append(bindsKey(statement.bindParams()));
        var access = statement.accessContext();
        if (!access.isAnonymous()) {
            // A sorted copy: Map.copyOf/Set.copyOf iterate in an order that differs per JVM, which would
            // give every node in a cluster a different key for the same user.
            if (!shareAcrossUsers) {
                sb.append("|user=").append(access.userId()).append("|roles=").append(new java.util.TreeSet<>(access.roles()));
            }
            sb.append("|attrs=").append(new TreeMap<>(access.attributes()));
        }
        return sb.toString();
    }

    /** Which physical backend a statement runs on: the router's choice, the session's own scope, and any
     * identity the front end supplied because the target alone is ambiguous (orawire's bridge mode). */
    private static String backendIdentity(Statement statement) {
        StringBuilder sb = new StringBuilder();
        var session = statement.sessionCache();
        if (session != null && !session.keyScope().isEmpty()) {
            sb.append(session.keyScope());
        }
        var scope = statement.backendScope();
        if (scope != null) {
            sb.append("|scope=").append(scope.label()).append(new java.util.TreeSet<>(scope.allowedBackends()))
                    .append('>').append(scope.defaultBackend());
        }
        return sb.toString();
    }

    private static String bindsKey(List<Object> binds) {
        if (binds == null || binds.isEmpty()) {
            return "[]";
        }
        StringBuilder sb = new StringBuilder("[");
        for (Object b : binds) {
            if (b == null) {
                sb.append("null");
            } else if (b instanceof byte[] bytes) {
                sb.append("bytes:").append(java.util.Base64.getEncoder().encodeToString(bytes));
            } else {
                // The type too: 1 and '1' are not the same bind to every backend.
                sb.append(b.getClass().getSimpleName()).append(':').append(b);
            }
            sb.append(',');
        }
        return sb.append(']').toString();
    }

    /** Called once from {@code Main} right after the shared collector is constructed. */
    public void setSqlMetrics(com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        this.sqlMetrics = sqlMetrics;
    }

    /** Called once from {@code Main} right after RowCache is constructed: with it SQL reads of mongowire collections
     * and dynamowire tables share rows, and SQL writes remove them. */
    public void setRowCache(RowCache rowCache) {
        this.rowCache = rowCache;
    }

    /** Called once from {@code Main} right after dynamowire's PgItemStore exists, wiring up the
     * SQL-side half of the shared cross-protocol row cache for dynamowire-backed tables. */
    public void setDynamoRowTableLookup(RowTableLookup rowTableLookup) {
        this.rowTableLookup = rowTableLookup;
    }

    /** @return {@code null} if {@code sql} isn't the exact single-table/primary-key-equality
     *      SELECT shape either protocol's fast path recognizes, or if the target table isn't a
     *      known row-cacheable table -- either way, the caller falls through to this stage's
     *      original behavior untouched. Otherwise fully handles the statement (cache hit, or a
     *      real execution that then populates the row cache) and returns the result directly. */
    private ExecutionResult tryRowCacheLookup(Statement statement, PipelineChain next, boolean lookupOnly) throws SQLException {
        if (rowCache == null) {
            return null;
        }
        String sql = statement.sqlText();
        List<Object> binds = statement.bindParams();

        if (rowTableLookup != null) {
            Matcher withSk = ROW_LOOKUP_WITH_SK.matcher(sql);
            Matcher noSk = ROW_LOOKUP_NO_SK.matcher(sql);
            String table = null;
            String pk = null;
            String sk = null;
            if (withSk.matches()) {
                table = normalizeTable(withSk.group(1));
                Boolean hasSk = rowTableLookup.hasSortKey(table);
                if (hasSk != null && hasSk && binds != null && binds.size() >= 2) {
                    pk = String.valueOf(binds.get(0));
                    sk = String.valueOf(binds.get(1));
                } else {
                    table = null;
                }
            } else if (noSk.matches()) {
                table = normalizeTable(noSk.group(1));
                Boolean hasSk = rowTableLookup.hasSortKey(table);
                // hasSk == true here means the table's real key is (pk, sk) together -- a WHERE
                // clause pinning only pk_value could still match more than one row, so this is
                // NOT a safe point lookup even though it's syntactically the same shape as one.
                if (hasSk != null && !hasSk && binds != null && !binds.isEmpty()) {
                    pk = String.valueOf(binds.get(0));
                } else {
                    table = null;
                }
            }
            if (table != null) {
                return lookupOrExecuteAndCache(RowCache.key(table, pk, sk), "item", statement, next, lookupOnly);
            }
        }

        // Which tables are mongowire collections is something the row cache itself knows, for the whole cluster.
        Matcher m = MONGO_ROW_LOOKUP.matcher(sql);
        if (m.matches()) {
            String database = CacheSql.identifier(m.group(1));
            String collection = CacheSql.identifier(m.group(2));
            if (rowCache.isDocumentTable(RowCache.documentTable(database, collection)) && binds != null && !binds.isEmpty()) {
                String key = RowCache.documentKey(database, collection, String.valueOf(binds.get(0)));
                return lookupOrExecuteAndCache(key, "doc", statement, next, lookupOnly);
            }
        }

        return null;
    }

    /** Shared by both protocols' row-cache fast paths: a cache hit returns immediately (recorded
     * as a real {@code cache_hit} RTT outcome under the CALLING statement's own protocol -- e.g.
     * a pgwire SELECT hitting a row dynamowire populated shows up as a pgwire hit, not a
     * dynamowire one); a miss executes for real and populates the cache from the single returned
     * column's value, whatever that value's shape is for this table (dynamowire's typed item
     * JSON, mongowire's document JSON) -- this method doesn't need to know or care which. */
    private ExecutionResult lookupOrExecuteAndCache(String key, String valueColumnName, Statement statement,
            PipelineChain next, boolean lookupOnly) throws SQLException {
        long start = System.nanoTime();
        String cached = rowCache.get(key);
        if (cached != null) {
            if (sqlMetrics != null) {
                sqlMetrics.recordRttOutcome(
                        com.sayonora.warp.core.SqlMetricsCollector.protocolName(statement.sourceDialect()),
                        com.sayonora.warp.core.SqlMetricsCollector.OUTCOME_CACHE_HIT, System.nanoTime() - start);
            }
            stats.rowServed();
            log.debug("row cache hit: {}", key);
            com.sayonora.warp.core.ColumnInfo column =
                    new com.sayonora.warp.core.ColumnInfo(valueColumnName, java.sql.Types.VARCHAR, 0, 0, 0, false);
            return ExecutionResult.ofQuery(List.of(column), List.of(List.of(cached)));
        }
        ExecutionResult result = next.proceed(statement);
        if (!lookupOnly && result.isQuery() && result.rows().size() == 1) {
            List<Object> row = result.rows().get(0);
            if (!row.isEmpty() && row.get(0) != null) {
                rowCache.put(key, row.get(0).toString());
            }
        }
        return result;
    }

    /**
     * The generic (any backend, any table, any PK column names) counterpart of {@link
     * #tryRowCacheLookup} -- reached only for a table {@link PrimaryKeyCatalog} found a real 1..
     * {@link PrimaryKeyCatalog#MAX_PK_COLUMNS}-column primary key for. Covers ordinary tables
     * written through orawire/mywire/mssqlwire's translated-mode or same-dialect-native-pinned
     * pipeline path against ANY backend (Oracle, MySQL, SQL Server, or Postgres) -- exactly the
     * two deployment shapes this was built for: {@code driver -> Warp (translated/native-pinned)
     * -> a same-dialect backend}, and {@code driver -> Warp (translated) -> a Postgres backend}.
     * Deliberately does NOT cover orawire's OWN true native mode ({@code NativeSessionRelay}),
     * which bypasses SQL parsing -- and therefore every cache layer, not just this one -- entirely;
     * see {@code Main}'s own comment on that and {@link PrimaryKeyCatalog}'s class javadoc.
     *
     * @return {@code null} if {@code sql} isn't a single-table SELECT whose WHERE clause is EXACTLY
     *      a conjunction of equality predicates covering every one of the table's real PK columns
     *      (and nothing else) -- the caller falls through to this stage's existing behavior
     *      untouched, same contract as {@link #tryRowCacheLookup}.
     */
    private ExecutionResult tryGenericPkLookup(Statement statement, PipelineChain next, boolean lookupOnly) throws SQLException {
        if (primaryKeysByTable.isEmpty()) {
            return null;
        }
        String sql = statement.sqlText();
        Matcher m = GENERIC_SELECT.matcher(sql);
        if (!m.matches()) {
            return null;
        }
        String table = normalizeTable(m.group(1));
        List<String> pkColumns = primaryKeysByTable.get(bareTableName(table));
        if (pkColumns == null) {
            return null;
        }
        List<Integer> localPositions = exactPkBindPositions(m.group(2), pkColumns);
        if (localPositions == null) {
            return null;
        }
        List<Object> binds = statement.bindParams();
        // A SELECT's only binds are the ones in its own WHERE clause (the column list can't carry
        // placeholders in a well-formed SELECT), so the WHERE clause's local bind numbering IS the
        // statement's global bind numbering here -- unlike the write side below, no offset needed.
        if (binds == null || binds.size() < pkColumns.size()) {
            return null;
        }
        String rowKey = pkRowKey(statement, table, pkColumns, localPositions, binds);
        return lookupOrExecuteAndCacheGeneric(rowKey, variantKey(statement), statement, next, lookupOnly);
    }

    private ExecutionResult lookupOrExecuteAndCacheGeneric(String rowKey, String variant, Statement statement,
            PipelineChain next, boolean lookupOnly) throws SQLException {
        long start = System.nanoTime();
        HashMap<String, byte[]> variants = pkRowCache.get(rowKey);
        byte[] cached = variants == null ? null : variants.get(variant);
        if (cached != null) {
            stats.hit(CacheStats.TIER_PK, extractFromTarget(statement.sqlText()));
            if (sqlMetrics != null) {
                sqlMetrics.recordRttOutcome(com.sayonora.warp.core.SqlMetricsCollector.protocolName(statement.sourceDialect()),
                        com.sayonora.warp.core.SqlMetricsCollector.OUTCOME_CACHE_HIT, System.nanoTime() - start);
            }
            log.debug("generic pk cache hit: {}", rowKey);
            return deserialize(cached);
        }
        stats.miss(CacheStats.TIER_PK, extractFromTarget(statement.sqlText()));
        ExecutionResult result = next.proceed(statement);
        // A real primary-key-equality WHERE clause covering every PK column can match at most one
        // row by definition -- if the backend somehow returned more (or the "PK" this catalog
        // found isn't actually unique, e.g. a stale/incorrect discovery), don't cache it: better a
        // cache miss forever than caching a result under a key that could collide with a different
        // row later.
        if (!lookupOnly && result.isQuery() && result.rows().size() <= 1) {
            // Synchronous -- see handleCacheableSelect's own comment on why an async populate here
            // was reverted (breaks the immediate "populate, then read the same key" guarantee
            // CacheStageGenericPkTest already encodes).
            pkRowCache.invoke(rowKey, new AddVariantProcessor(variant, serialize(result)));
        }
        return result;
    }

    /** One row of one table on one backend, as of the table's current generation. Deliberately free of
     * user, tenant, SQL text and schema: a point write only knows the row, and must reach every variant, whether it
     * or the read left the schema to the search_path. */
    private String pkRowKey(Statement statement, String table, List<String> pkColumns, List<Integer> localPositions,
            List<Object> whereLocalBinds) {
        StringBuilder sb = new StringBuilder("pk2|").append(generations.pkKey(bareTableName(table)))
                .append('|').append(statement.targetBackend()).append('|').append(backendIdentity(statement))
                .append('|').append(bareTableName(table));
        for (int i = 0; i < pkColumns.size(); i++) {
            sb.append('|').append(pkColumns.get(i)).append('=').append(whereLocalBinds.get(localPositions.get(i)));
        }
        return sb.toString();
    }

    /** What distinguishes one reader's answer for a row from another's: tenant, dialect, who is asking, the exact SQL (column list, aliases). */
    private String variantKey(Statement statement) {
        StringBuilder sb = new StringBuilder();
        sb.append(statement.tenantId()).append('|').append(shareAcrossProtocols ? "*" : statement.sourceDialect()).append('|');
        var access = statement.accessContext();
        if (!access.isAnonymous()) {
            if (!shareAcrossUsers) {
                sb.append("user=").append(access.userId()).append("|roles=").append(new java.util.TreeSet<>(access.roles())).append('|');
            }
            sb.append("attrs=").append(new TreeMap<>(access.attributes())).append('|');
        }
        return sb.append(statement.sqlText()).toString();
    }

    /**
     * Parses a WHERE clause and verifies it is EXACTLY a conjunction of {@code column = ?}
     * predicates (optionally alias/schema-qualified, e.g. {@code o.id = ?}) whose column set is
     * PRECISELY {@code pkColumns} -- no more (an extra predicate could narrow to a different,
     * non-representable subset), no fewer (a partial PK match isn't guaranteed unique), no other
     * shape (no {@code OR}, no {@code <}/{@code LIKE}/{@code IN}/etc.). A regex alone can't express
     * "these specific N columns, in any order, and nothing else" for an arbitrary column-name set,
     * so this splits on top-level {@code AND} and matches each piece individually in Java.
     *
     * @return for each of {@code pkColumns} (in that list's catalog order), which 0-based position
     *      in the WHERE clause's OWN local bind sequence (left to right as {@code ?} appears in the
     *      clause) holds that column's value -- or {@code null} if the clause doesn't have exactly
     *      this shape
     */
    static List<Integer> exactPkBindPositions(String whereClause, List<String> pkColumns) {
        if (whereClause == null || whereClause.toLowerCase(Locale.ROOT).contains(" or ")) {
            return null;
        }
        String[] parts = whereClause.trim().split("(?i)\\s+and\\s+");
        if (parts.length != pkColumns.size()) {
            return null;
        }
        List<String> foundColumnsInOrder = new ArrayList<>(parts.length);
        for (String part : parts) {
            Matcher cm = EQUALITY_CONJUNCT.matcher(part.trim());
            // matches() (not find()) anchors to the WHOLE trimmed piece -- "col = ? extra" or a
            // non-equality predicate simply doesn't match, correctly rejecting the whole clause.
            if (!cm.matches()) {
                return null;
            }
            foundColumnsInOrder.add(cm.group(1).toLowerCase(Locale.ROOT));
        }
        Set<String> pkLower = new HashSet<>();
        for (String c : pkColumns) {
            pkLower.add(c.toLowerCase(Locale.ROOT));
        }
        Set<String> foundSet = new HashSet<>(foundColumnsInOrder);
        if (!foundSet.equals(pkLower) || foundColumnsInOrder.size() != pkColumns.size()) {
            return null;
        }
        List<Integer> positions = new ArrayList<>(pkColumns.size());
        for (String pkCol : pkColumns) {
            positions.add(foundColumnsInOrder.indexOf(pkCol.toLowerCase(Locale.ROOT)));
        }
        return positions;
    }

    // ------------------------------------------------------------------------------------------
    // writes
    // ------------------------------------------------------------------------------------------

    /**
     * What a statement changes, as far as can be told from its text and from what the client and the
     * operator declared about it.
     *
     * @param kind WRITE or DDL: the tables the text names, plus {@code declared}. OPAQUE: {@code declared}
     *      is the whole list, unless {@code everything}
     */
    private record Writes(CacheSql.Kind kind, boolean everything, Set<String> declared) {
        static final Writes ANYTHING = new Writes(CacheSql.Kind.OPAQUE, true, Set.of());
    }

    /** @return {@code null} for a statement that changes nothing */
    private Writes writesOf(Statement statement, CacheSql.Kind kind) {
        CacheDirective directive = statement.cacheDirective();
        // A front end may have turned a procedure call into a SELECT; it says so here.
        String procedure = directive == null ? null : directive.procedureCall();
        boolean hinted = directive != null && directive.hinted();
        boolean opaque = kind == CacheSql.Kind.OPAQUE || procedure != null;
        boolean namesTables = kind == CacheSql.Kind.WRITE || kind == CacheSql.Kind.DDL;
        ProcedureTables routines = this.procedureTables;
        if (!opaque && !hinted && !routines.mightMention(statement.sqlText())) {
            return namesTables ? new Writes(kind, false, Set.of()) : null;
        }
        String code = ProcedureTables.code(statement.sqlText(), statement.sourceDialect());
        ProcedureTables.Effect declared = routines.functionsMentioned(code);
        if (hinted) {
            declared = declared.plus(new ProcedureTables.Effect(directive.tables(), directive.everything()));
        }
        if (opaque) {
            ProcedureTables.Effect covered = procedure != null ? routines.forCall(procedure) : routines.coverCalls(code);
            // A stored procedure, an anonymous block, or text that could not be read: unless somebody has
            // said what it writes, it may have written anything.
            if (code == null || (covered == null && !hinted)) {
                return Writes.ANYTHING;
            }
            if (covered != null) {
                declared = declared.plus(covered);
            }
            if (declared.everything()) {
                return Writes.ANYTHING;
            }
            Set<String> tables = new LinkedHashSet<>(declared.tables());
            tables.addAll(mentionedTables(code));
            return new Writes(CacheSql.Kind.OPAQUE, false, tables);
        }
        if (declared.everything()) {
            return Writes.ANYTHING;
        }
        if (namesTables) {
            return new Writes(kind, false, declared.tables());
        }
        // A SELECT (or anything else) that is declared to write: never cached, and invalidates what was declared.
        return declared.tables().isEmpty() ? null : new Writes(CacheSql.Kind.OPAQUE, false, declared.tables());
    }

    /**
     * {@code warp_invalidate(...)}: the client says these tables have changed. In a transaction it takes
     * effect at COMMIT and is forgotten on ROLLBACK; outside one, at once.
     *
     * @return how many of the named tables Warp caches
     */
    int declareInvalidation(Statement statement, Set<String> tables, boolean everything) {
        WritePlan plan = new WritePlan();
        int cached = 0;
        if (everything) {
            plan.everything = true;
            cached = cacheTableNames.size();
        } else {
            addDeclared(plan, tables);
            plan.touched.addAll(plan.tables);
            Set<String> known = new HashSet<>();
            for (TablePattern tp : mentionPatterns) {
                known.add(tp.bare());
            }
            for (String table : plan.tables) {
                if (known.contains(table) || plan.rowCached.contains(table)) {
                    cached++;
                } else {
                    log.warn("warp_invalidate named '{}', which Warp does not cache (see WARP_CACHE_TABLES)", table);
                }
            }
        }
        SessionCacheContext session = statement.sessionCache();
        if (session != null && session.deferWrites()) {
            session.recordPendingWrite(plan.touched, plan.everything, () -> plan.apply("warp_invalidate at commit"));
        } else {
            plan.apply("warp_invalidate");
        }
        return cached;
    }

    /** Every cached trace of each table goes: its query results, primary-key rows and shared rows. */
    private void addDeclared(WritePlan plan, Set<String> tables) {
        for (String table : tables) {
            String normalized = normalizeTable(table);
            String bare = bareTableName(normalized);
            plan.tables.add(bare);
            plan.pkPrecise.remove(bare);
            List<String> rows = declaredRowTables(normalized);
            if (!rows.isEmpty()) {
                plan.rowCacheTables.addAll(rows);
                plan.rowCached.add(bare);
            }
        }
    }

    /**
     * The shared-row tables a declared name stands for. Such a name carries no reliable case, and without a schema it
     * stands for the collection of that name in every database.
     */
    private List<String> declaredRowTables(String normalized) {
        RowCache rows = this.rowCache;
        if (rows == null) {
            return List.of();
        }
        int dot = normalized.indexOf('.');
        if (dot > 0) {
            String key = rowCacheKeyFor(normalized.substring(0, dot), normalized.substring(dot + 1));
            return key == null ? List.of() : List.of(key);
        }
        String dynamo = rowCacheKeyFor(null, normalized);
        return dynamo != null ? List.of(dynamo) : rows.documentTablesNamed(normalized);
    }

    private ExecutionResult handleWrite(Statement statement, PipelineChain next, Writes writes) throws SQLException {
        ExecutionResult result;
        try {
            result = next.proceed(statement);
        } catch (SQLException | RuntimeException e) {
            // A failed statement normally changed nothing, so it invalidates nothing (a duplicate-key
            // INSERT must not empty the cache). A failed CALL is different: it may have run half its body.
            if (writes.kind() == CacheSql.Kind.OPAQUE) {
                finishWrite(statement, writes);
            }
            throw e;
        }
        finishWrite(statement, writes);
        return result;
    }

    private void finishWrite(Statement statement, Writes writes) {
        WritePlan plan = planFor(statement, writes);
        SessionCacheContext session = statement.sessionCache();
        if (session == null || !session.deferWrites()) {
            plan.apply("write through Warp");
            return;
        }
        // Not final until COMMIT, and not real at all after ROLLBACK. Nobody else can see it yet, so
        // their cached copies are still right; it is applied (or dropped) when the transaction ends.
        session.recordPendingWrite(plan.touched, plan.everything, () -> plan.apply("commit through Warp"));
        if (writes.kind() == CacheSql.Kind.DDL || writes.kind() == CacheSql.Kind.OPAQUE) {
            session.possiblyCommitted("DDL or a procedure call");
        }
    }

    /** What one write invalidates, worked out once and applied now or at COMMIT. */
    private final class WritePlan {
        /** Cached tables whose query results (and, unless in {@link #pkPrecise}, primary-key rows) must go. */
        final Set<String> tables = new LinkedHashSet<>();
        /** Every table the statement names, cached or not, for the session's read-your-writes check. */
        final Set<String> touched = new LinkedHashSet<>();
        /** The tables among {@link #tables} that a declaration found shared rows for. */
        final Set<String> rowCached = new HashSet<>();
        /** Tables whose primary-key tier is handled by removing exact rows ({@link #pkRowKeys}) instead of bumping. */
        final Set<String> pkPrecise = new HashSet<>();
        final List<String> pkRowKeys = new ArrayList<>();
        final List<String> rowCacheKeys = new ArrayList<>();
        final Set<String> rowCacheTables = new LinkedHashSet<>();
        boolean everything;

        void apply(String source) {
            if (everything) {
                invalidateEverything(source);
                return;
            }
            for (String table : tables) {
                generations.bumpResult(table);
                if (!pkPrecise.contains(table)) {
                    generations.bumpPk(table);
                }
                int removed = invalidateIndexEntry(table);
                stats.tableInvalidated(table, removed, source);
                if (removed > 0) {
                    log.debug("cache invalidation: table={} removed {} entries ({})", table, removed, source);
                }
            }
            if (!pkRowKeys.isEmpty()) {
                pkRowCache.removeAll(new HashSet<>(pkRowKeys));
            }
            RowCache rc = rowCache;
            if (rc != null) {
                for (String key : rowCacheKeys) {
                    rc.invalidate(key);
                }
                for (String table : rowCacheTables) {
                    rc.invalidateTable(table);
                }
            }
        }
    }

    private WritePlan planFor(Statement statement, Writes writes) {
        WritePlan plan = new WritePlan();
        if (writes.kind() == CacheSql.Kind.OPAQUE) {
            plan.everything = writes.everything();
            addDeclared(plan, writes.declared());
            plan.touched.addAll(plan.tables);
            return plan;
        }
        String sql = statement.sqlText();
        // Comments and literals out, names as written; null when the text cannot be read that way.
        String code = CacheSql.code(sql, CacheSql.backslashEscapes(statement.sourceDialect()));
        // Only such a text, and only one statement of it, can be trusted to change just the row its WHERE names.
        String single = code != null && CacheSql.isSingleStatement(code) ? code : null;
        plan.tables.addAll(mentionedTables(sql));
        String target = extractWriteTarget(code == null ? sql : code);
        if (target != null) {
            plan.touched.add(bareTableName(normalizeTable(target)));
        }
        PkPointWrite pk = single == null ? null : genericPointWrite(statement, single);
        if (pk != null) {
            plan.pkRowKeys.add(pk.rowKey());
            plan.pkPrecise.add(pk.table());
            plan.tables.add(pk.table());
        }
        planSharedRows(plan, statement, single, code == null ? sql : code);
        addDeclared(plan, writes.declared());
        plan.touched.addAll(plan.tables);
        return plan;
    }

    /**
     * What a write means for the rows dynamowire and mongowire share with SQL. An UPDATE/DELETE whose WHERE clause
     * pins every key column of such a table removes just that row. Any other write clears the rows of every such table
     * it may have written -- narrowing only ever happens when the row is certain.
     *
     * @param single the statement without comments and literals if it is one readable statement, else {@code null}
     * @param text the same however many statements there are, or the raw text if it cannot be read
     */
    private void planSharedRows(WritePlan plan, Statement statement, String single, String text) {
        RowCache rows = this.rowCache;
        if (rows == null) {
            return;
        }
        if (single != null && planExactRow(plan, rows, single, statement.bindParams())) {
            return;
        }
        for (CacheSql.TableName name : CacheSql.tableNames(text)) {
            List<String> written = new ArrayList<>();
            if (dynamoHasSortKey(name.table()) != null) {
                written.add(name.table());
            } else if (name.schema() != null) {
                String table = RowCache.documentTable(name.schema(), name.table());
                if (rows.isDocumentTable(table)) {
                    written.add(table);
                }
            } else {
                written.addAll(documentTablesSpelled(rows, name.table()));
            }
            if (!written.isEmpty()) {
                plan.rowCacheTables.addAll(written);
                plan.touched.add(normalizeTable(name.table()));
            }
        }
    }

    /** @return whether {@code single} is a point write of one shared row, which is then in the plan */
    private boolean planExactRow(WritePlan plan, RowCache rows, String single, List<Object> binds) {
        if (binds == null) {
            return false;
        }
        Matcher dynamo = ROW_WRITE.matcher(single);
        if (dynamo.matches()) {
            String table = bareTableName(normalizeTable(dynamo.group(1) != null ? dynamo.group(1) : dynamo.group(2)));
            Boolean hasSk = dynamoHasSortKey(table);
            boolean suppliedSk = dynamo.group(3) != null;
            int needed = suppliedSk ? 2 : 1;
            // Table has a sort key but this write only pinned the partition key (or vice versa) -- can't safely
            // name one exact row, so hasSk must agree with what the WHERE clause actually supplied.
            if (hasSk != null && hasSk == suppliedSk && binds.size() >= needed) {
                // pk_value = ? [AND sk_value = ?] is pinned at the very end of the matched SQL by ROW_WRITE's own
                // anchor ($), so its bind(s) are always the LAST one or two elements of bindParams -- NOT
                // necessarily index 0/1. An UPDATE's own SET clause can (and typically does) bind earlier values
                // first, e.g. "UPDATE t SET item = ? WHERE pk_value = ?" has bindParams = [newItemJson, pk].
                String pk = String.valueOf(binds.get(binds.size() - needed));
                String sk = suppliedSk ? String.valueOf(binds.get(binds.size() - 1)) : null;
                plan.rowCacheKeys.add(RowCache.key(table, pk, sk));
                plan.touched.add(table);
                return true;
            }
        }
        Matcher mongo = MONGO_ROW_WRITE.matcher(single);
        if (mongo.matches() && !binds.isEmpty()) {
            int first = mongo.group(2) != null ? 1 : 3;
            String database = mongo.group(first) == null ? null : CacheSql.identifier(mongo.group(first));
            String collection = CacheSql.identifier(mongo.group(first + 1));
            List<String> written;
            if (database == null) {
                written = documentTablesSpelled(rows, collection);
            } else {
                String table = RowCache.documentTable(database, collection);
                written = rows.isDocumentTable(table) ? List.of(table) : List.of();
            }
            if (!written.isEmpty()) {
                String id = String.valueOf(binds.get(binds.size() - 1));
                for (String table : written) {
                    plan.rowCacheKeys.add(RowCache.key(table, id, null));
                }
                plan.touched.add(normalizeTable(collection));
                return true;
            }
        }
        return false;
    }

    /** @return {@code null} when {@code physicalTable} is not a dynamowire table */
    private Boolean dynamoHasSortKey(String physicalTable) {
        RowTableLookup lookup = this.rowTableLookup;
        return lookup == null ? null : lookup.hasSortKey(physicalTable);
    }

    /** The collections an unqualified, resolved table name can mean: that exact name, in any database (the search_path is not known here). */
    private static List<String> documentTablesSpelled(RowCache rows, String collection) {
        return rows.documentTablesNamed(collection).stream().filter(t -> t.endsWith("." + collection)).toList();
    }

    private record PkPointWrite(String table, String rowKey) {
    }

    /** As the row-cache shortcut above, for the generic PK tier: an UPDATE/DELETE by exact primary key removes that one row. */
    private PkPointWrite genericPointWrite(Statement statement, String single) {
        if (primaryKeysByTable.isEmpty()) {
            return null;
        }
        Matcher m = GENERIC_WRITE.matcher(single);
        if (!m.matches()) {
            return null;
        }
        String table = normalizeTable(m.group(1) != null ? m.group(1) : m.group(2));
        List<String> pkColumns = primaryKeysByTable.get(bareTableName(table));
        if (pkColumns == null) {
            return null;
        }
        List<Integer> localPositions = exactPkBindPositions(m.group(3), pkColumns);
        if (localPositions == null) {
            return null;
        }
        List<Object> binds = statement.bindParams();
        if (binds == null) {
            return null;
        }
        // Unlike the SELECT side, an UPDATE's SET clause can (and typically does) bind values
        // BEFORE the WHERE clause's own binds -- same reasoning ROW_WRITE's own comment above
        // already documents. The WHERE clause's own N binds are therefore always the LAST N
        // elements of bindParams, whatever N (the PK's real column count) turns out to be, not
        // necessarily indices 0..N-1.
        int whereBindCount = pkColumns.size();
        if (binds.size() < whereBindCount) {
            return null;
        }
        List<Object> whereBinds = binds.subList(binds.size() - whereBindCount, binds.size());
        return new PkPointWrite(bareTableName(table), pkRowKey(statement, table, pkColumns, localPositions, whereBinds));
    }

    // ------------------------------------------------------------------------------------------
    // invalidation entry points (also used by the store protocols, the admin API and the change-feed listener)
    // ------------------------------------------------------------------------------------------

    /**
     * A store protocol (mongowire, dynamowire) committed a write to {@code table} without going through the pipeline:
     * the SQL results and primary-key rows cached over it go, as after a SQL write that names it. The shared rows are
     * the protocol's own to remove.
     */
    public void storeWrote(String table) {
        Set<String> cached = mentionedTables(table);
        if (cached.isEmpty()) {
            return;
        }
        WritePlan plan = new WritePlan();
        plan.tables.addAll(cached);
        plan.apply("write through a store protocol");
    }

    /**
     * Invalidates every cached result and primary-key row of one table, wherever the change came from.
     * {@code orders} and {@code public.orders} are the same table here: entries are indexed and keyed by
     * the bare name, so a schema qualifier on either side makes no difference. Over-invalidating costs
     * one backend round trip; under-invalidating serves a stale row.
     *
     * @param schema the table's schema, or {@code null} when the caller only knows the bare name
     */
    public void invalidateTable(String schema, String table) {
        invalidateTable(schema, table, "external write (NOTIFY)");
    }

    /** As {@link #invalidateTable(String, String)}, recording {@code source} in the invalidation activity feed. */
    public void invalidateTable(String schema, String table, String source) {
        if (table == null || table.isBlank()) {
            return;
        }
        WritePlan plan = new WritePlan();
        plan.tables.add(bareTableName(normalizeTable(table)));
        plan.apply(source);
    }

    /**
     * Drops EVERY result-cache entry and the whole {@code keysByTable} index -- the blunt tool
     * {@link CacheInvalidationListener} reaches for on every LISTEN (re)connect, because NOTIFY is
     * not durable: any write committed while the LISTEN connection was down produced a
     * notification nobody received, and there's no way to know which tables it touched. {@code
     * reason} is logged so an operator can tell a startup clear from a reconnect-after-outage one.
     */
    public void clearAll(String reason) {
        // The token first: an entry stored by a read that is in flight right now lands under the old one.
        generations.bumpAll();
        IgniteCache<String, byte[]> results = this.resultCache;
        IgniteCache<String, java.util.Set<String>> index = this.keysByTable;
        int before = results.size();
        results.clear();
        index.clear();
        stats.cleared(before, reason);
        log.info("cache invalidation: cleared the whole result cache ({} entries) -- {}", before, reason);
    }

    private int invalidateIndexEntry(String normalized) {
        // Read the volatile fields once per call, not once per stage lifetime -- reconfigure()
        // swaps resultCache for a fresh instance on a TTL change, and a listener thread calling
        // in here concurrently must see the instance the read path is currently using.
        IgniteCache<String, byte[]> results = this.resultCache;
        IgniteCache<String, java.util.Set<String>> index = this.keysByTable;
        java.util.Set<String> keys = index.get(normalized);
        if (keys == null || keys.isEmpty()) {
            return 0;
        }
        results.removeAll(new HashSet<>(keys));
        index.remove(normalized);
        return keys.size();
    }

    /**
     * The {@link RowCache} physical-table key prefix for a Postgres {@code (schema, table)} pair,
     * as decided by dynamowire's table lookup and the row cache's own record of mongowire's
     * collections -- or {@code null} when neither claims the table (no row-cache entries can exist
     * for it, so a listener has nothing to invalidate there). dynamowire keys by the BARE
     * {@code dynamo_item_*} name (see {@code OperationHandlers#cacheKeyFor}); mongowire keys by
     * {@link RowCache#documentTable}, which is the pair as given. A pair that matches a collection
     * only ignoring case is claimed too, since declared names arrive in lower case;
     * {@link RowCache#invalidateTable} ignores case to match.
     */
    public String rowCacheKeyFor(String schema, String table) {
        if (table == null) {
            return null;
        }
        if (dynamoHasSortKey(normalizeTable(table)) != null) {
            return normalizeTable(table);
        }
        RowCache rows = this.rowCache;
        if (rows == null || schema == null) {
            return null;
        }
        String document = RowCache.documentTable(schema, table);
        return rows.documentTablesNamed(table).stream().anyMatch(document::equalsIgnoreCase) ? document : null;
    }

    // ------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------

    private static byte[] serialize(ExecutionResult result) {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream(); ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(result);
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("failed to serialize cache entry", e);
        }
    }

    private static ExecutionResult deserialize(byte[] bytes) {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            return (ExecutionResult) in.readObject();
        } catch (IOException | ClassNotFoundException e) {
            throw new UncheckedIOException("failed to deserialize cache entry", new IOException(e));
        }
    }

    /** The configured cache tables this SELECT names -- what its entry is indexed under. Empty means "not cached". */
    private List<String> matchedCacheTables(String sql) {
        List<String> matched = null;
        for (TablePattern tp : readPatterns) {
            if (tp.pattern().matcher(sql).find()) {
                if (matched == null) {
                    matched = new ArrayList<>(2);
                }
                if (!matched.contains(tp.bare())) {
                    matched.add(tp.bare());
                }
            }
        }
        return matched == null ? List.of() : matched;
    }

    /** Every table a write could have made stale cached data for that this statement names. */
    private Set<String> mentionedTables(String sql) {
        Set<String> out = new LinkedHashSet<>();
        for (TablePattern tp : mentionPatterns) {
            if (tp.pattern().matcher(sql).find()) {
                out.add(tp.bare());
            }
        }
        return out;
    }

    private Set<String> tablesOfRead(String sql) {
        Set<String> tables = mentionedTables(sql);
        String from = extractFromTarget(sql);
        if (from != null) {
            tables.add(bareTableName(normalizeTable(from)));
        }
        return tables;
    }

    /** {@code table} here may be {@code "schema.table"} (whatever the SQL's FROM/UPDATE/DELETE
     * target literally was) or a bare name -- {@link PrimaryKeyCatalog} keys its map by bare table
     * name only (see its own javadoc on that simplification), so this strips any schema prefix
     * before the map lookup. */
    private static String bareTableName(String normalizedTable) {
        int dot = normalizedTable.indexOf('.');
        return dot > 0 ? normalizedTable.substring(dot + 1) : normalizedTable;
    }

    /** Lower-cases a table name the way the result and primary-key tiers index it, and as dynamowire names
     * its tables. Not for mongowire's rows, whose keys keep case ({@link RowCache#documentTable}). */
    public static String normalizeTable(String table) {
        return table.toLowerCase(java.util.Locale.ROOT);
    }

    /** The table a write names, as written minus its quotes. */
    static String extractWriteTarget(String sql) {
        Matcher m = WRITE_TARGET.matcher(sql);
        if (!m.find()) {
            return null;
        }
        String name = m.group(2) == null ? m.group(1) : m.group(1) + "." + m.group(2);
        return name.replace("\"", "");
    }

    static String extractFromTarget(String sql) {
        Matcher m = FROM_TARGET.matcher(sql);
        if (!m.find()) {
            return null;
        }
        return m.group(2) == null ? m.group(1) : m.group(1) + "." + m.group(2);
    }

    /**
     * A plain lambda passed to {@link IgniteCache#invoke} is NOT usable here -- {@code
     * javax.cache.processor.EntryProcessor} does not extend {@link Serializable}, but Ignite still
     * marshals the processor to execute it as a job even for a single-node/local invoke (this is
     * NOT bypassed the way a plain get()/put() pair would be). A raw lambda throws at runtime
     * (caught live: every {@code recordKeyForTable} call crashed its connection with "server closed
     * the connection unexpectedly" the moment this stage was exercised through a real deployed
     * Warp process -- a `CacheStageGenericPkTest` JUnit test using {@code
     * WarpCluster.startSingleNodeForCacheOnly()} did not catch this, for reasons not fully
     * root-caused here, but confirmed live via `tests/python/test_cache_rtt.py` against a real
     * subprocess). A named class implementing {@link Serializable} is required.
     */
    private static final class AddKeyEntryProcessor
            implements EntryProcessor<String, Set<String>, Void>, Serializable {
        private final String cacheKey;

        AddKeyEntryProcessor(String cacheKey) {
            this.cacheKey = cacheKey;
        }

        @Override
        public Void process(MutableEntry<String, Set<String>> entry, Object... args) {
            Set<String> existing = entry.getValue();
            Set<String> keys = existing == null ? new HashSet<>() : new HashSet<>(existing);
            keys.add(cacheKey);
            entry.setValue(keys);
            return null;
        }
    }

    /** As {@link AddKeyEntryProcessor}: adds one reader's variant of a row's answer without losing the others'. */
    private static final class AddVariantProcessor
            implements EntryProcessor<String, HashMap<String, byte[]>, Void>, Serializable {
        private final String variant;
        private final byte[] result;

        AddVariantProcessor(String variant, byte[] result) {
            this.variant = variant;
            this.result = result;
        }

        @Override
        public Void process(MutableEntry<String, HashMap<String, byte[]>> entry, Object... args) {
            HashMap<String, byte[]> existing = entry.getValue();
            HashMap<String, byte[]> variants = existing == null ? new HashMap<>() : new HashMap<>(existing);
            variants.put(variant, result);
            entry.setValue(variants);
            return null;
        }
    }
}
