package com.sayonora.warp.core;

import com.sayonora.warp.core.access.PhysicalSessionState;
import com.sayonora.warp.xa.XaBackendFactory;
import com.sayonora.warp.xa.XaRecoveryLog;
import com.sayonora.warp.xa.XaTransaction;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RoutingBackendExecutor implements BackendExecutor {

    private static final Logger log = LoggerFactory.getLogger(RoutingBackendExecutor.class);

    public static final String SCATTER_ALL = "*scatter-all*";

    private final BackendRegistry registry;
    private final BackendExecutor defaultExecutor;
    private final XaRecoveryLog recoveryLog;
    private final List<RouterStage.ShardRule> shardRules;
    private final List<RouterStage.TableShardRule> tableShardRules;
    // Set via withFederationSupport, not a constructor param -- same "orthogonal, set once after
    // construction" reasoning as RouterStage's own matching pair; both nullable, meaning "not
    // configured" (ShardJoinExecutor degrades to Calcite's default Statistics.UNKNOWN / no plan
    // history recorded), never an error.
    private StatisticsStore statisticsStore;
    private SqlPlanStore planStore;

    // The registered backend name that {@code defaultExecutor} (the caller-supplied, already-open
    // connection) IS. "default" for every wire session (the Postgres default target); the MCP
    // gateway sets it to whatever it opened its connection against (a DATABASE-scope backend name,
    // or MCP_NATIVE_DEFAULT_NAME) so a statement pinned to that name runs on the supplied
    // connection instead of opening a second, pooled one -- see withDefaultExecutorBackendName.
    private String defaultExecutorBackendName = BackendRegistry.DEFAULT_BACKEND_NAME;

    // A backend the owning wire session keeps its own connection to (mywire / mssqlwire native mode), or null.
    private NativeBackendSession sessionBackend;

    private Map<String, Connection> transactionConnections;

    private Map<String, String> cursorTargets;

    private XaTransaction xaTransaction;

    private boolean transactionFailed;

    // ---- savepoints of the open transaction (see the savepoint methods) -----------------------
    private SavepointStack savepoints;
    private Map<String, SourceDialect> branchDialects;
    private boolean rollbackOnly;

    // ---- read-replica routing (see ReplicaRouter) ----------------------------------------
    // Wall-clock millis of this session's most recent statement that was not a plain replica-safe
    // read; reads inside the read-your-writes window after it stay on the primary.
    private long lastNonReadMillis = Long.MIN_VALUE / 2;
    // Per-session log positions of this session's writes (read-your-writes); null unless WARP_READ_YOUR_WRITES=true.
    private final SessionWriteTokens writeTokens = SessionWriteTokens.enabledByEnv() ? new SessionWriteTokens(SessionWriteTokens.ENGINE) : null;
    // Whether this session holds state that lives on its own backend connection (SET values, temp
    // tables, an open cursor...). null means "unknown": the supplied-connection (default) path then
    // never goes to a replica, because a fresh replica connection would not carry that state.
    private java.util.function.BooleanSupplier sessionHasState;
    private static final long READ_AFTER_WRITE_WINDOW_MILLIS = longEnv("WARP_READ_AFTER_WRITE_WINDOW_MS", 2000);

    private static long longEnv(String name, long fallback) {
        try {
            String v = System.getenv(name);
            return v == null || v.isBlank() ? fallback : Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    /** Fluent. Tells the executor how to ask the owning wire session whether it currently holds
     * connection-bound state. Without it, reads on the session's own supplied connection are never
     * routed to a replica (reads to an explicitly routed target are unaffected: those already use a
     * fresh connection per statement). */
    public RoutingBackendExecutor withSessionStatePredicate(java.util.function.BooleanSupplier hasState) {
        this.sessionHasState = hasState;
        return this;
    }

    private static final Pattern DECLARE_CURSOR = Pattern.compile("(?i)^\\s*DECLARE\\s+(\\w+)\\s+CURSOR\\b");
    private static final Pattern FETCH_OR_CLOSE_CURSOR =
            Pattern.compile("(?i)^\\s*(?:FETCH\\b.*\\b(?:FROM|IN)\\s+(\\w+)|CLOSE\\s+(\\w+))\\s*;?\\s*$");

    public RoutingBackendExecutor(BackendRegistry registry, BackendExecutor defaultExecutor) {
        this(registry, defaultExecutor, null);
    }

    /** {@code recoveryLog} is nullable -- see {@link XaTransaction}'s matching constructor; every
     * production caller (Main) supplies one so a coordinator crash mid-commit is recoverable, but
     * tests that don't need real crash recovery can omit it. */
    public RoutingBackendExecutor(BackendRegistry registry, BackendExecutor defaultExecutor, XaRecoveryLog recoveryLog) {
        this(registry, defaultExecutor, recoveryLog, List.of());
    }

    /** {@code shardRules} is the configured shard schema list (see {@link RouterStage#shardRulesIn})
     * -- empty means {@link #executeScatterGather} never attempts {@link ShardJoinExecutor}'s
     * cross-shard JOIN path, same "absent means the feature doesn't exist" shape used elsewhere in
     * this codebase, not an error. */
    public RoutingBackendExecutor(BackendRegistry registry, BackendExecutor defaultExecutor, XaRecoveryLog recoveryLog,
            List<RouterStage.ShardRule> shardRules) {
        this(registry, defaultExecutor, recoveryLog, shardRules, List.of());
    }

    /** As the other constructor, plus {@code tableShardRules} (see {@link RouterStage#tableShardRulesIn})
     * -- lets {@link #executeScatterGather} resolve THIS statement's own real shard set from its
     * matched table's own {@link RouterStage.TableShardRule} (via {@link
     * ShardingStrategy#allBackends}) instead of unconditionally using {@code registry.shardGroup()},
     * which is the one, project-wide shard list {@code WARP_SHARD_BACKENDS} configures -- a
     * real, declaratively-sharded table's own shard set can be a different subset (or even a
     * disjoint list) of backends. Empty means "no declaratively-sharded tables configured", the
     * same "absent means the feature doesn't exist" shape {@code shardRules} already has. */
    public RoutingBackendExecutor(BackendRegistry registry, BackendExecutor defaultExecutor, XaRecoveryLog recoveryLog,
            List<RouterStage.ShardRule> shardRules, List<RouterStage.TableShardRule> tableShardRules) {
        this.registry = registry;
        this.defaultExecutor = defaultExecutor;
        this.recoveryLog = recoveryLog;
        this.shardRules = List.copyOf(shardRules);
        this.tableShardRules = tableShardRules; // not copied: RouterStage hands out a live view so a long-lived session follows a reconfigure
    }

    /** Fluent, so a call site can chain it right onto the constructor -- see
     * {@link RouterStage#statisticsStoreIn}/{@link RouterStage#planStoreIn} for where the shared
     * instances come from. Either or both may be {@code null} (not configured). */
    public RoutingBackendExecutor withFederationSupport(StatisticsStore statisticsStore, SqlPlanStore planStore) {
        this.statisticsStore = statisticsStore;
        this.planStore = planStore;
        return this;
    }

    /** Fluent. Names the registered backend {@code defaultExecutor}'s connection actually belongs
     * to (default {@link BackendRegistry#DEFAULT_BACKEND_NAME}, i.e. unchanged behavior for every
     * existing caller). A statement whose target equals this name is executed on
     * {@code defaultExecutor} exactly as a null/"default" target is -- the generalisation of the
     * old hardcoded "default"-means-supplied-connection special case in {@link #execute}. */
    public RoutingBackendExecutor withDefaultExecutorBackendName(String backendName) {
        this.defaultExecutorBackendName = backendName == null || backendName.isBlank()
                ? BackendRegistry.DEFAULT_BACKEND_NAME : backendName;
        return this;
    }

    /** Statements for {@code session}'s backend run on that session's own connection, which is where its transaction is. */
    void attachSessionBackend(NativeBackendSession session) {
        this.sessionBackend = session;
    }

    public boolean inTransaction() {
        return transactionConnections != null;
    }

    /** True if the open transaction has work on a routed backend, which only {@link #endTransaction} commits. */
    public boolean hasTransactionBranches() {
        return transactionConnections != null && !transactionConnections.isEmpty();
    }

    public void markTransactionFailed() {
        if (transactionConnections != null) {
            transactionFailed = true;
        }
    }

    /** Wired by {@link StatementPipeline}: tells the result cache where this session's transactions begin and end. */
    void attachSessionCache(SessionCacheContext context) {
        this.sessionCache = context;
    }

    private volatile SessionCacheContext sessionCache;

    /** Null until a {@link StatementPipeline} has wired one. */
    SessionCacheContext sessionCache() {
        return sessionCache;
    }

    public void beginTransaction() {
        // an Oracle front end's cache context holds writes back all the time already, and reads outside a transaction
        // of the client's own are not "inside" one
        if (sessionCache != null && !sessionCache.implicitTransactions()) {
            sessionCache.begin();
        }
        transactionConnections = new LinkedHashMap<>();
        cursorTargets = new LinkedHashMap<>();
        xaTransaction = new XaTransaction(recoveryLog);
        transactionFailed = false;
        savepoints = new SavepointStack();
        branchDialects = new LinkedHashMap<>();
        rollbackOnly = false;
    }

    public void endTransaction(boolean commit) throws SQLException {
        if (transactionConnections == null) {
            return;
        }
        boolean actuallyCommit = commit && !transactionFailed;
        if (commit && transactionFailed) {
            log.warn("xa: client sent COMMIT but a statement failed earlier in this transaction -- rolling back all branches instead (same as real Postgres implicitly rolling back a COMMIT after an error)");
        }
        SQLException firstFailure = null;
        try {
            if (actuallyCommit) {
                xaTransaction.commit();
            } else {
                xaTransaction.rollback();
            }
        } catch (SQLException e) {
            firstFailure = e;
        }
        if (sessionCache != null) {
            // A rollback means nothing was written. A COMMIT that threw may have applied on some
            // branches, so it counts as committed: invalidating too much only costs a cache miss.
            if (actuallyCommit) {
                sessionCache.commit();
            } else {
                sessionCache.rollback();
            }
        }
        if (writeTokens != null && actuallyCommit && firstFailure == null) {
            for (String name : transactionConnections.keySet()) {
                recordWriteToken(name);
            }
            if (sessionBackend != null) {
                recordWriteToken(sessionBackend.backendName());
            }
        }
        for (Connection connection : transactionConnections.values()) {
            try {
                connection.close();
            } catch (SQLException ignoredOnCleanup) {
                
            }
        }
        transactionConnections = null;
        cursorTargets = null;
        xaTransaction = null;
        savepoints = null;
        branchDialects = null;
        rollbackOnly = false;
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    @Override
    public ExecutionResult execute(Statement statement) throws SQLException {
        ExecutionResult result = executeStatement(statement);
        if (writeTokens != null && transactionConnections == null && !registry.allReplicaSpecs().isEmpty()
                && !StatementClassifier.isReplicaSafeRead(statement.sqlText())) {
            String target = statement.targetBackend();
            if (SCATTER_ALL.equals(target)) {
                for (String name : registry.allReplicaSpecs().keySet()) {
                    recordWriteToken(name);
                }
            } else {
                recordWriteToken(target == null ? defaultExecutorBackendName : target);
            }
        }
        return result;
    }

    /** Remembers where the primary's log stands now, after a write by this session (read-your-writes). */
    private void recordWriteToken(String backendName) {
        if (registry.replicaSpecsOf(backendName).isEmpty()) {
            return;
        }
        BackendTarget primary = registry.resolveForRouting(backendName);
        if (primary != null) {
            writeTokens.recordWrite(backendName, primary);
        }
    }

    private ExecutionResult executeStatement(Statement statement) throws SQLException {
        // Conservatively treat anything that is not provably a plain read as a (potential) write
        // BEFORE running it: if it fails, the next read staying on the primary is merely cautious.
        // Skipped entirely when no replica is configured anywhere (the common case) to keep this
        // path free of regex work.
        if (!registry.allReplicaSpecs().isEmpty() && !StatementClassifier.isReplicaSafeRead(statement.sqlText())) {
            lastNonReadMillis = System.currentTimeMillis();
            WriteFence fence = registry.writeFence();
            if (fence != null) {
                fence.check();
            }
        }
        String targetName = statement.targetBackend();
        if (targetName == null && transactionConnections != null) {
            targetName = cursorTargets.get(cursorNameReferenced(statement.sqlText()));
        }
        // A statement with no target that reached here under a SET-scoped connection (RouterStage
        // not in the chain): the set's own default, not the caller-supplied default connection.
        if (targetName == null && statement.backendScope() != null && statement.backendScope().defaultBackend() != null) {
            targetName = statement.backendScope().defaultBackend();
        }
        // Terminal BackendScope enforcement, before anything else -- defense in depth behind
        // RouterStage's own early check, and the ONLY check covering a cursor-derived target
        // (above) that RouterStage never saw. A null target means the caller-supplied default
        // connection, which is defaultExecutorBackendName. SCATTER_ALL's members are each
        // checked inside executeScatterGather/scatterAcross. No-op when the scope is null.
        if (statement.backendScope() != null && !SCATTER_ALL.equals(targetName)) {
            BackendScope.check(statement.backendScope(), targetName == null ? defaultExecutorBackendName : targetName);
        }

        if (sessionBackend != null && sessionBackend.backendName().equals(targetName)
                && (transactionConnections == null || sessionBackend.inTransaction())) {
            if (transactionConnections == null && !sessionBackend.hasSessionState()) {
                // a read nothing on the session's connection bears on may go where any other routed read goes
                if (READ_ROUTING_ENABLED
                        && SqlMetricsCollector.classify(statement.sqlText()) == SqlMetricsCollector.StatementKind.READ) {
                    BackendTarget own = registry.resolveForRouting(targetName);
                    if (own != null) {
                        return executeOnFreshConnection(own, statement);
                    }
                }
                ExecutionResult viaReplica = tryReplicaRead(targetName, statement, false);
                if (viaReplica != null) {
                    return viaReplica;
                }
            }
            return sessionBackend.execute(statement);
        }
        if (targetName == null || registry.isEmpty() || BackendRegistry.DEFAULT_BACKEND_NAME.equals(targetName)
                || defaultExecutorBackendName.equals(targetName)) {
            // The common case -- no WARP_ROUTER_* rule matched -- normally always uses
            // defaultExecutor, a connection borrowed once for the whole client session. That's
            // correct and cheapest for the vast majority of statements, but it structurally can't
            // read-route: the same connection serves every statement in the session regardless of
            // read/write. When read routing is enabled, route an eligible read through the fresh-
            // connection-per-statement path instead (same eligibility rule as the explicit-target
            // path below: autocommit, READ-classified, and only when a default target actually
            // exists to route against).
            if (READ_ROUTING_ENABLED && transactionConnections == null && !registry.isEmpty()
                    && SqlMetricsCollector.classify(statement.sqlText()) == SqlMetricsCollector.StatementKind.READ) {
                // defaultExecutorBackendName (== "default" for every wire session, so unchanged
                // there) -- a read routed off the supplied connection must land on the SAME
                // backend that connection belongs to, never unconditionally on Postgres.
                BackendTarget defaultTarget = registry.resolveForRouting(defaultExecutorBackendName);
                if (defaultTarget != null) {
                    return executeOnFreshConnection(defaultTarget, statement, true);
                }
            }
            if (transactionConnections == null && !registry.isEmpty()) {
                ExecutionResult viaReplica = tryReplicaRead(defaultExecutorBackendName, statement, true);
                if (viaReplica != null) {
                    return viaReplica;
                }
            }
            return defaultExecutor.execute(statement);
        }
        if (SCATTER_ALL.equals(targetName)) {
            return executeScatterGather(statement);
        }
        BackendTarget target = registry.resolveForRouting(targetName);
        if (target == null) {
            throw ErrorCatalog.sqlException("ERR_ROUTER_UNKNOWN_BACKEND", targetName);
        }
        // Real bug, found live: a MongoDB backend has no JDBC driver at all -- letting this reach
        // BackendConnectionPools/HikariCP threw a raw "No suitable driver" RuntimeException that
        // PgWireSessionHandler treats as fatal to the whole session (not a normal, in-band SQL
        // error), silently disconnecting the client instead of returning a clear error. A Mongo
        // backend today only participates via SchemaFederationStage's own two-schema SELECT JOIN
        // path (see that class's own javadoc) -- a real, clear, caught error here instead.
        // Same for DynamoDB -- both are federation-only connector backends (see
        // BackendTarget#isFederationOnlyConnector); direct single-backend routing to either is out
        // of scope, so the error points the client at the federated path instead.
        if (target.isFederationOnlyConnector()) {
            throw ErrorCatalog.sqlException(BackendTarget.routingUnsupportedErrorKey(target.dialect()), targetName);
        }
        if (transactionConnections == null) {
            return executeOnFreshConnection(target, statement);
        }
        rememberCursorTarget(statement.sqlText(), targetName);
        return executeOnTransactionConnection(target, statement);
    }

    private static String cursorNameReferenced(String sql) {
        Matcher matcher = FETCH_OR_CLOSE_CURSOR.matcher(sql);
        if (!matcher.matches()) {
            return null;
        }
        return matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
    }

    private void rememberCursorTarget(String sql, String targetName) {
        Matcher matcher = DECLARE_CURSOR.matcher(sql);
        if (matcher.find()) {
            cursorTargets.put(matcher.group(1), targetName);
        }
    }

    private ExecutionResult executeScatterGather(Statement statement) throws SQLException {
        // The verb, the tables and the joins are read from the text with its comments blanked
        String code = SqlKeywords.blankComments(statement.sqlText(), statement.sourceDialect());
        String verb = SqlKeywords.leading(code, statement.sourceDialect());
        if (verb.equals("UPDATE") || verb.equals("DELETE") || verb.equals("INSERT")) {
            return scatterWrite(statement);
        }
        if (!verb.equals("SELECT")) {
            throw ErrorCatalog.sqlException("ERR_SCATTER_ONLY_SELECT", statement.sqlText());
        }

        // Real, declarative per-table sharding (WARP_TABLE_SHARDS) takes priority when it
        // matches: this table's own declared shard set (from its own ShardingStrategy) is what
        // gets scattered/joined across, NOT necessarily the same registry.shardGroup() every OTHER
        // table shares -- a table declared with its own backend list can be a disjoint subset.
        // Falls straight through, unchanged, to the schema-qualified ShardRule/registry.shardGroup()
        // path below when no table-shard rule matches this statement at all.
        List<RouterStage.TableShardRule> matchedTableRules = matchedTableShardRules(code);
        if (!matchedTableRules.isEmpty()) {
            List<String> tableShardNames = unionOfAllBackends(matchedTableRules);
            checkScope(statement, tableShardNames);
            List<RouterStage.TableShardRule> joinRules =
                    ShardJoinExecutor.matchedTableShardRules(matchedTableRules, code);
            if (!joinRules.isEmpty()) {
                java.util.Set<String> tableNames = new java.util.LinkedHashSet<>();
                for (RouterStage.TableShardRule rule : joinRules) {
                    tableNames.add(rule.tableName());
                }
                return ShardJoinExecutor.executeByTableNames(registry, tableShardNames, tableNames, "public",
                        statement, statisticsStore, planStore);
            }
            return scatterAcross(tableShardNames, statement);
        }

        List<String> shardNames = registry.shardGroup();
        if (shardNames.isEmpty()) {
            throw ErrorCatalog.sqlException("ERR_SCATTER_NOT_CONFIGURED");
        }
        checkScope(statement, shardNames);

        // A genuine cross-shard JOIN (two shard-qualified tables, each independently horizontally
        // partitioned across shardNames -- a row's match may live on a DIFFERENT physical shard,
        // not just a different row on the same one) needs real federation, not scatter-gather: the
        // plain-append/aggregate-merge paths below both send the query text unmodified to every
        // shard and combine each shard's own LOCAL join result -- silently wrong the moment a
        // matching row pair spans two shards, since it's never found on either shard alone. Checked
        // before the aggregate-merge/plain-append dispatch below, not instead of it -- a query with
        // no JOIN (the overwhelming common case) is completely unaffected.
        String matchedSchema = ShardJoinExecutor.matchedShardSchema(shardRules, code);
        if (matchedSchema != null) {
            return ShardJoinExecutor.execute(registry, shardNames, matchedSchema, statement, statisticsStore, planStore);
        }
        // Real bug fixed here, found live building the Oracle/MySQL/SQL Server cross-dialect
        // sharding tests: the schema qualifier a client types to trigger this whole ShardRule
        // match (e.g. "public.orders") used to be forwarded to EVERY shard's own connection
        // completely unmodified -- fine for a Postgres shard (where "public" really is the
        // default schema), but a real ERROR: Unknown database 'public' against a real MySQL shard
        // (MySQL read it as a database name) and impossible against a real Oracle shard at all
        // (PUBLIC is a reserved system role name there, not something a real schema/user can be
        // named). The qualifier's only real job is triggering this routing match -- once that's
        // decided, nothing downstream needs it in the literal SQL text, on ANY shard's dialect
        // (even Postgres: an unqualified reference already resolves to "public" via the default
        // search_path). Stripped here, once, for every registered ShardRule's own schema pattern,
        // rather than threading dialect-awareness through DialectTranslationStage (which this
        // scatter path bypasses entirely -- see executeOnFreshConnection's own javadoc).
        return scatterAcross(shardNames, statement.withSqlText(stripShardSchemaQualifiers(statement.sqlText())));
    }

    private static void checkScope(Statement statement, List<String> backendNames) throws SQLException {
        if (statement.backendScope() == null) {
            return;
        }
        for (String name : backendNames) {
            BackendScope.check(statement.backendScope(), name);
        }
    }

    private String stripShardSchemaQualifiers(String sql) {
        String result = sql;
        for (RouterStage.ShardRule rule : shardRules) {
            result = rule.schemaPattern().matcher(result).replaceAll("");
        }
        return result;
    }

    /** @return every configured {@link RouterStage.TableShardRule} whose bare table name is
     *     actually referenced in {@code sql} -- regardless of whether it's a JOIN or a plain
     *     scatter, unlike {@link ShardJoinExecutor#matchedTableShardRules}, which additionally
     *     requires a JOIN keyword. */
    /**
     * A write to a declaratively sharded table that has to run on several shards: an UPDATE or DELETE that cannot be proven to touch
     * one shard (it runs on every shard's primary) or a multi-row INSERT whose rows belong to different shards (it is cut into one
     * INSERT per owning shard). Affected-row counts are added up.
     *
     * <p>The shards are separate databases, so atomicity comes from two-phase commit: each shard gets an XA branch, the statement runs
     * on all of them, and only if every shard accepted it are the branches prepared and committed ({@link XaTransaction}, with the
     * durable recovery log, so a crash between prepare and commit is finished on the next start). Any failure rolls every shard back.
     * Inside a client transaction the branches are the transaction's own, so the client's COMMIT or ROLLBACK decides all of them.
     */
    private ExecutionResult scatterWrite(Statement statement) throws SQLException {
        RouterStage.TableShardRule rule = null;
        String code = SqlKeywords.blankComments(statement.sqlText(), statement.sourceDialect());
        for (RouterStage.TableShardRule candidate : matchedTableShardRules(code)) {
            boolean applies = WriteShardKey.analyze(code, candidate.tableName(), candidate.column(), statement.bindParams())
                    instanceof WriteShardKey.NotApplicable ? InsertShardKey.analyze(statement.sqlText(), candidate.tableName(),
                            candidate.column(), statement.bindParams(), statement.sourceDialect()) instanceof InsertShardKey.Routed : true;
            if (applies) {
                rule = candidate;
            }
        }
        if (rule == null) {
            throw ErrorCatalog.sqlException("ERR_SCATTER_ONLY_SELECT", statement.sqlText());
        }
        Map<String, Statement> perShard = new LinkedHashMap<>();
        if (InsertShardKey.analyze(statement.sqlText(), rule.tableName(), rule.column(), statement.bindParams(), statement.sourceDialect())
                instanceof InsertShardKey.Routed routed) {
            perShard.putAll(splitInsert(statement, rule, routed));
        } else {
            for (String shardName : ShardingStrategy.allBackends(rule.strategy())) {
                perShard.put(shardName, statement);
            }
        }
        checkScope(statement, new ArrayList<>(perShard.keySet()));
        Map<BackendTarget, Statement> work = new LinkedHashMap<>();
        for (Map.Entry<String, Statement> e : perShard.entrySet()) {
            BackendTarget target = registry.resolveForRouting(e.getKey());
            if (target == null) {
                throw ErrorCatalog.sqlException("ERR_SHARD_UNKNOWN_BACKEND", e.getKey());
            }
            work.put(target, e.getValue());
        }
        long total = 0;
        if (transactionConnections != null) {
            int written = 0;
            try {
                for (Map.Entry<BackendTarget, Statement> e : work.entrySet()) {
                    total += executeOnTransactionConnection(e.getKey(), e.getValue()).updateCount();
                    written++;
                }
            } catch (SQLException | RuntimeException failure) {
                if (written > 0) {
                    transactionFailed = true; // part of the statement is in the transaction, which so must not commit
                }
                throw failure;
            }
            return ExecutionResult.ofUpdate(total);
        }
        boolean required = "required".equalsIgnoreCase(System.getenv("WARP_SHARD_WRITE_2PC"));
        try {
            return writeWithTwoPhaseCommit(work);
        } catch (TwoPhaseCommitUnavailable unavailable) {
            if (required) {
                throw ErrorCatalog.sqlException("ERR_SHARD_WRITE_2PC_REQUIRED", rule.tableName(), unavailable.getMessage());
            }
            if (WARNED_NO_2PC.add(rule.tableName())) {
                log.warn("shard write: the shards of '{}' do not support two-phase commit ({}); multi-shard writes are rolled back "
                        + "together if any shard rejects the statement, but a failure while committing can leave some shards committed. "
                        + "Set WARP_SHARD_WRITE_2PC=required to refuse instead. GET /api/sharding/2pc says what each shard needs",
                        rule.tableName(), unavailable.getMessage());
            }
            return writeCommitLast(work, rule.tableName());
        }
    }

    private static final java.util.Set<String> WARNED_NO_2PC = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** The shards cannot take part in two-phase commit (XA not installed, prepared transactions disabled, ...). */
    private static final class TwoPhaseCommitUnavailable extends Exception {
        TwoPhaseCommitUnavailable(String message) {
            super(message);
        }
    }

    private static boolean xaFailure(SQLException e) {
        String m = e.getMessage();
        return m != null && (m.startsWith("xa start failed") || m.startsWith("xa end failed") || m.startsWith("xa prepare failed"));
    }

    /** One XA branch per shard; run, then prepare and commit them together. Any failure before the commit decision rolls everything back. */
    private ExecutionResult writeWithTwoPhaseCommit(Map<BackendTarget, Statement> work) throws SQLException, TwoPhaseCommitUnavailable {
        XaTransaction xa = new XaTransaction(recoveryLog);
        List<Connection> opened = new ArrayList<>();
        long total = 0;
        try {
            for (Map.Entry<BackendTarget, Statement> e : work.entrySet()) {
                XaBackendFactory.XaBranch branch;
                try {
                    branch = XaBackendFactory.open(e.getKey());
                    opened.add(branch.connection());
                    xa.addBranch(e.getKey(), branch.resource());
                } catch (SQLException setup) {
                    throw new TwoPhaseCommitUnavailable(setup.getMessage());
                }
                total += new JdbcBackendExecutor(branch.connection()).execute(e.getValue()).updateCount();
            }
        } catch (SQLException | RuntimeException | TwoPhaseCommitUnavailable failure) {
            try {
                xa.rollback();
            } catch (SQLException | RuntimeException rollbackFailure) {
                log.warn("shard write: rollback after a failure also failed: {}", rollbackFailure.toString());
            }
            closeAll(opened);
            throw failure;
        }
        try {
            xa.commit();
        } catch (SQLException e) {
            if (xaFailure(e)) {
                // prepare failed on some shard: XaTransaction already rolled every branch back, so the write can be run again another way
                throw new TwoPhaseCommitUnavailable(e.getMessage());
            }
            throw e;
        } finally {
            closeAll(opened);
        }
        return ExecutionResult.ofUpdate(total);
    }

    /**
     * Without two-phase commit: run the statement on every shard inside an open local transaction, roll all of them back if any shard
     * rejects it, and only then commit them one after another. The remaining risk is a failure during that last loop.
     */
    private ExecutionResult writeCommitLast(Map<BackendTarget, Statement> work, String table) throws SQLException {
        List<Connection> opened = new ArrayList<>();
        long total = 0;
        try {
            for (Map.Entry<BackendTarget, Statement> e : work.entrySet()) {
                Connection c = e.getKey().openManualCommit();
                opened.add(c);
                total += new JdbcBackendExecutor(c).execute(e.getValue()).updateCount();
            }
        } catch (SQLException | RuntimeException failure) {
            for (Connection c : opened) {
                try {
                    c.rollback();
                } catch (SQLException ignored) {
                    // the connection is closed next
                }
            }
            closeAll(opened);
            throw failure;
        }
        int committed = 0;
        List<BackendTarget> targets = new ArrayList<>(work.keySet());
        try {
            for (Connection c : opened) {
                c.commit();
                committed++;
            }
        } catch (SQLException e) {
            for (int i = committed; i < opened.size(); i++) {
                try {
                    opened.get(i).rollback();
                } catch (SQLException ignored) {
                    // best effort
                }
            }
            if (committed == 0) {
                throw e;
            }
            throw ErrorCatalog.sqlException("ERR_SHARD_WRITE_PARTIAL", committed, opened.size(), table, targets.get(committed).name(), e.getMessage());
        } finally {
            closeAll(opened);
        }
        return ExecutionResult.ofUpdate(total);
    }

    private static void closeAll(List<Connection> connections) {
        for (Connection c : connections) {
            try {
                c.close();
            } catch (SQLException ignored) {
                // closing after the outcome is decided
            }
        }
    }

    /** One INSERT per owning shard, rows in their original order, each with exactly its own bind values. */
    static Map<String, Statement> splitInsert(Statement statement, RouterStage.TableShardRule rule,
            InsertShardKey.Routed routed) throws SQLException {
        InsertShardKey.Split split = routed.split();
        if (split == null) {
            throw ErrorCatalog.sqlException("ERR_SHARD_INSERT_UNROUTABLE", rule.tableName(), rule.column(),
                    "the rows belong to different shards and this statement cannot be cut apart");
        }
        Map<String, List<Integer>> rowsByShard = new LinkedHashMap<>();
        for (int i = 0; i < routed.keyValues().size(); i++) {
            String owner = rule.strategy().resolve(routed.keyValues().get(i));
            if (owner == null) {
                throw ErrorCatalog.sqlException("ERR_SHARD_INSERT_UNROUTABLE", rule.tableName(), rule.column(),
                        "no shard owns the value " + routed.keyValues().get(i));
            }
            rowsByShard.computeIfAbsent(owner, k -> new ArrayList<>()).add(i);
        }
        Map<String, Statement> out = new LinkedHashMap<>();
        for (Map.Entry<String, List<Integer>> e : rowsByShard.entrySet()) {
            StringBuilder sql = new StringBuilder(split.prefix());
            List<Object> binds = new ArrayList<>();
            boolean first = true;
            for (int row : e.getValue()) {
                sql.append(first ? " " : ", ").append(split.rows().get(row));
                first = false;
                for (int b = 0; b < split.bindCount().get(row); b++) {
                    binds.add(statement.bindParams().get(split.bindStart().get(row) + b));
                }
            }
            sql.append(split.suffix());
            out.put(e.getKey(), statement.withSqlAndBinds(sql.toString(), statement.bindParams() == null ? null : binds));
        }
        return out;
    }

    private List<RouterStage.TableShardRule> matchedTableShardRules(String sql) {
        List<RouterStage.TableShardRule> matched = new ArrayList<>();
        for (RouterStage.TableShardRule rule : tableShardRules) {
            if (rule.tablePattern().matcher(sql).find()) {
                matched.add(rule);
            }
        }
        return matched;
    }

    private static List<String> unionOfAllBackends(List<RouterStage.TableShardRule> rules) {
        java.util.LinkedHashSet<String> all = new java.util.LinkedHashSet<>();
        for (RouterStage.TableShardRule rule : rules) {
            all.addAll(ShardingStrategy.allBackends(rule.strategy()));
        }
        return List.copyOf(all);
    }

    /** The real, existing aggregate-merge/plain-append scatter-gather logic -- extracted so both
     * the schema-qualified {@link RouterStage.ShardRule} path (its own {@code registry.shardGroup()})
     * and the declarative {@link RouterStage.TableShardRule} path (its own matched table's shard
     * set) can share it unchanged; neither the ORDER BY/LIMIT rewriting nor the aggregate-vs-plain
     * dispatch below cares which path produced {@code shardNames}. */
    private ExecutionResult scatterAcross(List<String> shardNames, Statement statement) throws SQLException {
        // Every shard is checked against the statement's BackendScope before ANY shard connection
        // is opened -- both executeScatterGather entry paths call this too, so a ShardJoinExecutor
        // dispatch (which never reaches here) is covered as well. No-op when the scope is null.
        checkScope(statement, shardNames);

        // Real bug fixed here, flagged by a competitive comparison against ShardingSphere: this
        // used to always append raw per-shard rows unchanged, which is correct for a plain SELECT
        // but silently wrong for an aggregate -- COUNT(*)/SUM/AVG/MIN/MAX each need real
        // cross-shard combination, not concatenation. ScatterGatherAggregateMerge.plan() returns
        // null for anything that doesn't need merging (no aggregate present), so the plain-append
        // path below is unchanged for every query shape it was already correct for.
        //
        // A second, related bug fixed here (same audit, follow-up finding): whichever path below
        // runs, the client's own ORDER BY/LIMIT/OFFSET used to be sent to EVERY shard unmodified
        // and the per-shard results just concatenated -- each shard locally sorted/truncated its
        // own rows, so e.g. a 3-shard "... ORDER BY x LIMIT 10" could return up to 30 rows, in
        // shard-arrival order, not the correct globally-ordered top 10. ScatterGatherOrderLimit
        // strips those clauses from what's sent to each shard (so every shard returns its full,
        // unsorted/untruncated matching set) and applies them once, centrally, after gathering --
        // see its class doc for why no partial per-shard LIMIT pushdown is attempted here.
        ScatterGatherOrderLimit.Parsed orderLimit = ScatterGatherOrderLimit.parse(statement.sqlText(), statement.sourceDialect());
        String coreSql = orderLimit.withoutOrderLimitOffset();

        ScatterGatherAggregateMerge.Plan plan = ScatterGatherAggregateMerge.plan(coreSql, statement.sourceDialect());
        ExecutionResult merged;
        if (plan != null) {
            Map<List<Object>, Object[]> accumulators = new LinkedHashMap<>();
            for (String shardName : shardNames) {
                BackendTarget target = registry.resolveForRouting(shardName);
                if (target == null) {
                    throw ErrorCatalog.sqlException("ERR_SHARD_UNKNOWN_BACKEND", shardName);
                }
                Statement rewritten = statement.withSqlText(plan.rewrittenSql());
                ExecutionResult shardResult = executeOnFreshConnection(target, rewritten);
                ScatterGatherAggregateMerge.mergeShardResult(plan, shardResult, accumulators);
            }
            merged = ScatterGatherAggregateMerge.buildResult(plan, accumulators);
        } else {
            List<ColumnInfo> columns = null;
            List<List<Object>> mergedRows = new ArrayList<>();
            Statement coreStatement = statement.withSqlText(coreSql);
            for (String shardName : shardNames) {
                BackendTarget target = registry.resolveForRouting(shardName);
                if (target == null) {
                    throw ErrorCatalog.sqlException("ERR_SHARD_UNKNOWN_BACKEND", shardName);
                }
                ExecutionResult result = executeOnFreshConnection(target, coreStatement);
                if (columns == null) {
                    columns = result.columns();
                }
                mergedRows.addAll(result.rows());
            }
            merged = ExecutionResult.ofQuery(columns, mergedRows);
        }
        return ScatterGatherOrderLimit.applyOrderAndLimit(merged, orderLimit.spec());
    }

    // Opt-in (default off): reading from a standby means reading data that may be behind the
    // primary by however long replication lag currently is -- a real correctness tradeoff, not
    // a free win, so this must never be silently on. Off by default matches every other
    // behavior-changing toggle in this codebase (e.g. WARP_DYNAMOWIRE_CACHE_ENABLED's
    // sibling pattern), except inverted: here the safer default (always read the primary) is
    // the one that ships without an explicit opt-in.
    private static final boolean READ_ROUTING_ENABLED =
            "true".equalsIgnoreCase(System.getenv("WARP_READ_ROUTING_ENABLED"));

    private ExecutionResult executeOnFreshConnection(BackendTarget target, Statement statement) throws SQLException {
        return executeOnFreshConnection(target, statement, false);
    }

    /** {@code sessionBound}: the statement belongs to a session that also has a supplied connection, so a
     * replica read must first pass the session-state check (see {@link #tryReplicaRead}). */
    private ExecutionResult executeOnFreshConnection(BackendTarget target, Statement statement, boolean sessionBound)
            throws SQLException {
        // Only single, autocommit, read-classified statements are eligible -- this method is
        // only ever called when transactionConnections == null (see execute()), so "not inside a
        // transaction" is already guaranteed by the caller; the remaining condition is purely
        // "would sending this to a standby be safe", which for a WRITE or an unclassifiable
        // statement it is not.
        ExecutionResult viaReplica = tryReplicaRead(target.name(), statement, sessionBound);
        if (viaReplica != null) {
            return viaReplica;
        }
        boolean preferStandby = READ_ROUTING_ENABLED
                && SqlMetricsCollector.classify(statement.sqlText()) == SqlMetricsCollector.StatementKind.READ;
        try (Connection connection = preferStandby ? target.openPreferringStandby() : target.open()) {
            return new JdbcBackendExecutor(connection).execute(statement);
        }
    }

    /**
     * Runs {@code statement} on a lag-eligible read replica of {@code primaryName} and returns its
     * result, or returns {@code null} to mean "use the primary" -- for every reason a replica must
     * not (or could not) serve it. Never throws for a replica-side problem: any SQLException from
     * the replica is retried on the primary (a failing read is idempotent, and only the primary may
     * decide that e.g. a table really does not exist), and a connect/read-only failure also
     * quarantines that replica for a while.
     *
     * @param needsSessionStateCheck true on the supplied-connection path, where the session's
     *     connection-bound state would be lost on a replica connection
     */
    private ExecutionResult tryReplicaRead(String primaryName, Statement statement, boolean needsSessionStateCheck) {
        ReplicaRouter router = registry.replicaRouter();
        if (!ReplicaRouter.enabledByEnv() || !router.hasReplicas(primaryName)) {
            return null;
        }
        if (!StatementClassifier.isReplicaSafeRead(statement.sqlText())) {
            router.record(primaryName, ReplicaRouter.Reason.NOT_READ_SAFE);
            return null;
        }
        if (needsSessionStateCheck && (sessionHasState == null || sessionHasState.getAsBoolean()
                // a real per-user identity means the supplied connection carries that user's role / RLS
                // settings, which a fresh replica connection would not have
                || (statement.accessContext() != null && !statement.accessContext().isAnonymous()))) {
            router.record(primaryName, ReplicaRouter.Reason.SESSION_STATE);
            return null;
        }
        boolean withinWindow = System.currentTimeMillis() - lastNonReadMillis < READ_AFTER_WRITE_WINDOW_MILLIS;
        if (writeTokens == null && withinWindow) {
            router.record(primaryName, ReplicaRouter.Reason.RECENT_WRITE);
            return null;
        }
        ReplicaRouter.Replica replica = router.pick(primaryName);
        if (replica == null) {
            return null;
        }
        if (writeTokens != null) {
            // read-your-writes: the replica must hold this session's last write; with no usable position the old time window decides
            SessionWriteTokens.Verdict verdict = writeTokens.check(primaryName, registry.resolveForRouting(primaryName), replica.target());
            if (verdict == SessionWriteTokens.Verdict.BEHIND) {
                router.retract(replica);
                return null;
            }
            if (verdict != SessionWriteTokens.Verdict.SAFE && withinWindow) {
                router.retract(replica);
                router.record(primaryName, ReplicaRouter.Reason.RECENT_WRITE);
                return null;
            }
        }
        try (Connection connection = replica.target().open()) {
            return new JdbcBackendExecutor(connection).execute(statement);
        } catch (SQLException | RuntimeException e) {
            String state = e instanceof SQLException se ? se.getSQLState() : null;
            // 08xxx connection exception; 25006 read-only transaction (Postgres), 57P01-03 server
            // shutdown/crash; anything else is retried on the primary without penalising the replica.
            if (state == null || state.startsWith("08") || "25006".equals(state) || state.startsWith("57P")
                    || e instanceof RuntimeException) {
                router.quarantine(replica, state == null ? e.toString() : "SQLSTATE " + state);
            }
            router.record(primaryName, ReplicaRouter.Reason.REPLICA_RETRIED_ON_PRIMARY);
            log.debug("replica routing: read on {} failed ({}), retrying on the primary", replica.id(), e.toString());
            return null;
        }
    }

    private ExecutionResult executeOnTransactionConnection(BackendTarget target, Statement statement) throws SQLException {
        if (sessionBackend != null && sessionBackend.backendName().equals(target.name()) && sessionBackend.inTransaction()) {
            return sessionBackend.execute(statement); // a shard that is the session's own backend
        }
        Connection connection = transactionConnections.get(target.name());
        if (connection == null) {
            connection = xaTransaction.enlist(target);
            transactionConnections.put(target.name(), connection);
            branchDialects.put(target.name(), target.dialect());
            try {
                // a backend joining late gets the live savepoints, so that a rollback to one of them undoes its work too
                for (SavepointStack.Savepoint savepoint : savepoints.live()) {
                    SavepointStack.run(connection, SavepointStack.establishSql(target.dialect(), savepoint.backendName()));
                }
            } catch (SQLException e) {
                transactionFailed = true;
                throw e;
            }
        }
        try {
            return new JdbcBackendExecutor(connection).execute(statement);
        } catch (SQLException e) {

            transactionFailed = true;
            throw e;
        }
    }

    // ---- savepoints --------------------------------------------------------------------------
    // Each one acts on the session's own connection ("own": null when this transaction holds none) and on every routed
    // branch. "ownSql" is the statement to send to "own": the client's own text where the backend shares the client's
    // naming rules, null to use Warp's backend-side name. None of these ends the transaction, so nothing that hangs off
    // endTransaction may be triggered here.

    /** True between {@link #beginTransaction} and {@link #endTransaction} if there is a savepoint to go back to. */
    public boolean hasSavepoints() {
        return savepoints != null && !savepoints.isEmpty();
    }

    /** SAVEPOINT. See {@link SavepointStack#add} for {@code replaceSameName}. */
    public void savepoint(String key, boolean replaceSameName, Connection own, String ownSql) throws SQLException {
        requireTransaction();
        String name = savepoints.nextBackendName();
        if (own != null) {
            SavepointStack.run(own, ownSql != null ? ownSql : SavepointStack.establishSql(null, name));
        }
        for (Map.Entry<String, Connection> branch : transactionConnections.entrySet()) {
            SavepointStack.run(branch.getValue(), SavepointStack.establishSql(branchDialects.get(branch.getKey()), name));
        }
        savepoints.add(new SavepointStack.Savepoint(key, name, transactionFailed), replaceSameName);
    }

    /** ROLLBACK TO SAVEPOINT. @return false, having changed nothing, if there is no savepoint called {@code key} */
    public boolean rollbackToSavepoint(String key, Connection own, String ownSql) throws SQLException {
        requireTransaction();
        SavepointStack.Savepoint savepoint = savepoints.find(key);
        if (savepoint == null && (own == null || ownSql == null)) {
            return false;
        }
        if (own != null) {
            // With the client's own text the backend decides: it may know a savepoint Warp does not (one made inside a
            // multi-statement string)
            SavepointStack.run(own, ownSql != null ? ownSql : SavepointStack.rollbackSql(null, savepoint.backendName()));
            PhysicalSessionState.invalidate(own); // settings applied after the savepoint are rolled back with it
        }
        if (savepoint == null) {
            if (!transactionConnections.isEmpty()) {
                rollbackOnly = true;
                transactionFailed = true;
                throw new SQLException("savepoint \"" + key + "\" is unknown on the other backends of this transaction; "
                        + "it can only be rolled back as a whole", "3B001");
            }
            transactionFailed = false;
            return true;
        }
        try {
            for (Map.Entry<String, Connection> branch : transactionConnections.entrySet()) {
                SavepointStack.run(branch.getValue(),
                        SavepointStack.rollbackSql(branchDialects.get(branch.getKey()), savepoint.backendName()));
            }
        } catch (SQLException e) {
            // some backends are back at the savepoint and some are not: committing would keep half of the undone work
            rollbackOnly = true;
            transactionFailed = true;
            throw e;
        }
        savepoints.rolledBackTo(savepoint);
        transactionFailed = rollbackOnly || savepoint.transactionFailed();
        return true;
    }

    /** RELEASE SAVEPOINT. @return false, having changed nothing, if there is no savepoint called {@code key} */
    public boolean releaseSavepoint(String key, Connection own, String ownSql) throws SQLException {
        requireTransaction();
        SavepointStack.Savepoint savepoint = savepoints.find(key);
        if (savepoint == null && (own == null || ownSql == null)) {
            return false;
        }
        if (own != null) {
            SavepointStack.run(own, ownSql != null ? ownSql : SavepointStack.releaseSql(null, savepoint.backendName()));
        }
        if (savepoint == null) {
            return true;
        }
        for (Map.Entry<String, Connection> branch : transactionConnections.entrySet()) {
            String sql = SavepointStack.releaseSql(branchDialects.get(branch.getKey()), savepoint.backendName());
            if (sql != null) {
                SavepointStack.run(branch.getValue(), sql);
            }
        }
        savepoints.released(savepoint);
        return true;
    }

    /** True if routed backends (anything but the session's own connection) take part in the open transaction. */
    public boolean hasRoutedBranches() {
        return transactionConnections != null && !transactionConnections.isEmpty();
    }

    /** True if a statement failed in the open transaction. */
    public boolean transactionFailed() {
        return transactionConnections != null && transactionFailed;
    }

    /** True once a rollback to a savepoint reached some backends and not others: the session must not commit anything,
     * its own connection included. */
    public boolean mustRollBack() {
        return rollbackOnly;
    }

    /** What a front end reports for a COMMIT that {@link #mustRollBack} turned into a rollback. */
    public static SQLException rolledBackInsteadOfCommitted() {
        return new SQLException("the transaction was rolled back instead of committed: an earlier rollback to a savepoint "
                + "did not reach every backend", "40000");
    }

    private void requireTransaction() throws SQLException {
        if (transactionConnections == null) {
            throw new SQLException("there is no transaction in progress", "25P01");
        }
    }
}
