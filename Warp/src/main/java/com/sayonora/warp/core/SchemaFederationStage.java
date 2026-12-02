package com.sayonora.warp.core;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.sql.DataSource;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.adapter.enumerable.EnumerableRules;
import org.apache.calcite.adapter.jdbc.JdbcConvention;
import org.apache.calcite.adapter.jdbc.JdbcRules;
import org.apache.calcite.adapter.jdbc.JdbcSchema;
import org.apache.calcite.jdbc.CalciteConnection;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.sql.SqlDialect;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.Programs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Real cross-backend {@code JOIN} execution for Warp's OWN vertical/functional sharding --
 * {@link RouterStage.SchemaRule}/{@link RouterStage.PredicateRule} already route a whole table's
 * worth of traffic to a single named backend by schema prefix (e.g. every {@code orders_db.orders}
 * query goes to backend {@code "orders"}, every {@code customers_db.customers} query goes to
 * backend {@code "customers"}). Nothing before this stage ever handled a query that references TWO
 * different such backends in one statement -- {@code RouterStage.resolveBackend} only ever returns
 * ONE target name, so a real {@code orders_db.orders JOIN customers_db.customers} query would
 * previously have picked whichever rule matched first and sent the WHOLE query (both table
 * references) to that one backend alone, failing outright once it tried to resolve a table that
 * backend doesn't have.
 *
 * <p>This is Warp's own analog of the sibling Omnigate project's {@code FederationStage} --
 * genuinely the SAME problem shape (heterogeneous placement: each backend holds a different,
 * complete table, not a row-partitioned slice of the same one), unlike {@link ShardJoinExecutor}'s
 * homogeneous-shard UNION-per-table problem, which needs no such reconciliation: each backend named
 * in a matching {@link RouterStage.SchemaRule} is mounted directly as its own Calcite schema, and
 * Calcite's real planner does the join, pushing predicates/columns down into each backend's own
 * {@code JdbcConvention} -- not a row-pull-and-join-in-Java.
 *
 * <p>Runs BEFORE {@link RouterStage} in the pipeline (see {@code Main}'s stage assembly) --
 * federating across backends has to happen before routing ever narrows a statement down to one
 * target. A statement referencing 0 or 1 configured schema-rule backends is untouched here and
 * falls straight through to {@link RouterStage}'s own single-backend routing, unchanged.
 *
 * <p><b>Real row-count statistics, real plan history, both optional</b> -- see {@link
 * ShardJoinExecutor}'s own matching javadoc section for the full reasoning (shared verbatim by both
 * classes): when {@code statisticsStore} is non-null, every mounted backend's tables are wrapped in
 * {@link StatisticsAwareSchema}; when {@code planStore} is non-null, a real {@code EXPLAIN PLAN FOR}
 * plus timing/row-count/success is captured into {@link SqlPlanStore}, ported from the sibling
 * Omnigate project's own {@code FederationStage}.
 *
 * <p><b>Real semi-join pushdown</b> for exactly 2 federated backends -- see {@link
 * ShardJoinExecutor}'s own matching javadoc section and {@link SemiJoinPushdown}'s own javadoc for
 * the full mechanism, shared by both classes.
 *
 * <p><b>Access rules</b>: the firewall and {@code AccessControlStage}'s row-filter/column-mask rewriting
 * run earlier in the pipeline, so nothing may call this class around them. A mount whose dialect has a
 * native RLS/VPD initializer is also given the caller's session context.
 *
 * <p><b>Deliberately narrow scope, still</b>: a fresh Calcite connection built per statement (no
 * connection cache), and no schema auto-discovery of its own -- every
 * backend mounts exactly the one schema its own {@link RouterStage.SchemaRule} names. A federated
 * backend can now be Postgres OR Oracle (real cross-engine JOIN federation, e.g. a Postgres
 * {@code customers} table joined against an Oracle {@code orders} table, the same shape Omnigate's
 * own cross-dialect Oracle+Postgres federation proved out) -- see {@link BackendDriverRegistry}
 * for the currently-supported engine list; an unrecognized URL prefix is a real, clear error, not
 * a silent misconnection. A federated backend can also be a non-JDBC DynamoDB or MongoDB connector
 * ({@code dynamodb://}/{@code mongodb://} WARP_BACKENDS entries, see {@code
 * com.sayonora.warp.core.connector}) -- mounted as a plain full-scan Calcite schema instead of a
 * {@code JdbcSchema}, so the JOIN and every filter run in Calcite, not in the source.
 */
public final class SchemaFederationStage implements PipelineStage {

    private static final Logger log = LoggerFactory.getLogger(SchemaFederationStage.class);

    private final List<RouterStage.SchemaRule> schemaRules;
    private final BackendRegistry backendRegistry;
    private final StatisticsStore statisticsStore;
    private final SqlPlanStore planStore;
    // Real native RLS/VPD session-context propagation into a federated backend connection -- empty
    // by default (every existing constructor/caller), so zero behavior change for a deployment that
    // hasn't configured WARP_ACCESS_NATIVE_RLS_DIALECTS. Keyed by dialect, not by mount/schema name,
    // since one operator-declared initializer (e.g. the Postgres one) applies to EVERY Postgres
    // mount in a federated query, not just one. See com.sayonora.warp.core.access's own classes for
    // what "native RLS" means here (real SET/set_config/DBMS_SESSION.SET_CONTEXT calls against the
    // real backend's own session, letting the BACKEND's own CREATE POLICY/DBMS_RLS engine enforce
    // row security -- as opposed to AccessControlStage's SQL-rewrite fallback, which stays wired in
    // upstream of this stage regardless and applies to every backend whether or not it also has a
    // native initializer configured; the two compose, neither replaces the other).
    private final Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers;

    public SchemaFederationStage(List<RouterStage.SchemaRule> schemaRules, BackendRegistry backendRegistry) {
        this(schemaRules, backendRegistry, null, null);
    }

    public SchemaFederationStage(List<RouterStage.SchemaRule> schemaRules, BackendRegistry backendRegistry,
            StatisticsStore statisticsStore, SqlPlanStore planStore) {
        this(schemaRules, backendRegistry, statisticsStore, planStore, Map.of());
    }

    public SchemaFederationStage(List<RouterStage.SchemaRule> schemaRules, BackendRegistry backendRegistry,
            StatisticsStore statisticsStore, SqlPlanStore planStore,
            Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers) {
        this.schemaRules = List.copyOf(schemaRules);
        this.backendRegistry = backendRegistry;
        this.statisticsStore = statisticsStore;
        this.planStore = planStore;
        this.nativeRlsInitializers = nativeRlsInitializers == null ? Map.of() : Map.copyOf(nativeRlsInitializers);
    }

    /** {@code null} when fewer than 2 schema rules exist -- federation across a single named
     * backend is meaningless, so there's nothing for this stage to ever do (same "absent means the
     * feature doesn't exist" shape as {@code CacheStage.fromConfigOrNull}); {@code Main} skips
     * adding it entirely in that case. {@code statisticsStore}/{@code planStore} may themselves be
     * {@code null} (neither configured). */
    public static SchemaFederationStage fromConfigOrNull(RouterStage routerStage, BackendRegistry backendRegistry,
            StatisticsStore statisticsStore, SqlPlanStore planStore) {
        return fromConfigOrNull(routerStage, backendRegistry, statisticsStore, planStore, Map.of());
    }

    /** As the other {@code fromConfigOrNull}, plus {@code nativeRlsInitializers} (see this class's
     * own field javadoc) -- {@code Main} wires this from {@code WARP_ACCESS_NATIVE_RLS_DIALECTS}. */
    public static SchemaFederationStage fromConfigOrNull(RouterStage routerStage, BackendRegistry backendRegistry,
            StatisticsStore statisticsStore, SqlPlanStore planStore,
            Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers) {
        if (routerStage.schemaRules().size() < 2) {
            return null;
        }
        return new SchemaFederationStage(routerStage.schemaRules(), backendRegistry, statisticsStore, planStore,
                nativeRlsInitializers);
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        String sql = SqlKeywords.blankComments(statement.sqlText(), statement.sourceDialect());
        if (!"SELECT".equals(SqlKeywords.leading(sql, statement.sourceDialect()))) {
            return next.proceed(statement);
        }
        // Keyed by schema NAME, not backend name -- a query's own SQL text references the schema
        // it was written against (e.g. "orders_db.orders"), which is what has to be mounted at
        // that exact name in the federated Calcite connection below; the backend name is only an
        // internal routing detail. Real bug, found live: mounting by backend name instead threw a
        // real Calcite "Object 'orders_db' not found" error the moment two schema rules routed
        // through DIFFERENT-looking names (schema "orders_db" -> backend "orders").
        java.util.Map<String, String> referencedSchemas = new java.util.TreeMap<>();
        for (RouterStage.SchemaRule rule : schemaRules) {
            if (rule.schemaPattern().matcher(sql).find()) {
                referencedSchemas.put(rule.schemaName(), rule.backendName());
            }
        }
        if (referencedSchemas.size() < 2) {
            return next.proceed(statement);
        }
        // A federated execution never reaches RouterStage/RoutingBackendExecutor's own scope
        // checks -- it opens every referenced backend right here -- so each mount is checked
        // against the statement's BackendScope before any connection is opened. Guarded on the
        // scope (not on targetBackend) so pinned-but-unscoped statements (mywire dual-port) are
        // untouched. No-op when the scope is null (every wire frontend).
        if (statement.backendScope() != null) {
            for (String backendName : referencedSchemas.values()) {
                BackendScope.check(statement.backendScope(), backendName);
            }
        }
        log.info("schema federation: statement references {} schema(s) {} -- executing via a federated "
                + "Calcite connection instead of routing to one", referencedSchemas.size(), referencedSchemas.keySet());
        return execute(referencedSchemas, statement);
    }

    /** {@code schemaName} (the mount alias a client's SQL text actually references, e.g. {@code
     * "orders_db"} in {@code orders_db.orders}) and {@code realSchemaName} (the schema that alias
     * actually resolves to inside the real backend, e.g. {@code "public"}) are two independent
     * things this class's original {@code RouterStage.SchemaRule}-driven path derives one from the
     * other via {@link BackendDriverRegistry#realCatalogSchemaName} (identity for Postgres,
     * uppercased for Oracle) -- correct for a config-declared rule, where the operator picks a
     * mount alias meant to equal the real schema name. {@link #executeWithMounts} decouples them,
     * for a caller (MCP's own schema-auto-discovery path, see {@code BackendCatalogDiscovery}) that
     * discovers a table's real backend/schema at query time rather than from a pre-declared rule,
     * and wants to mount it under a stable alias (the backend's own name) regardless of what its
     * real schema happens to be called. */
    public record BackendMount(String backendName, String realSchemaName) {
    }

    /** Real entry point for a discovered (not config-declared) set of backend/schema mounts -- see
     * {@link BackendMount}'s own javadoc for why this is a separate method rather than a variant
     * derivation inside {@link #execute}. Delegates to the exact same Calcite planning/execution
     * core {@link #execute} uses (that method is now a thin adapter over this one), so a discovered
     * federation gets the identical real cross-backend JOIN planning a config-declared one does --
     * semi-join pushdown and plan-history capture included when {@code statisticsStore}/{@code
     * planStore} are configured, same as {@link #execute}. */
    public ExecutionResult executeWithMounts(Map<String, BackendMount> mounts, Statement statement) throws SQLException {
        String sql = stripTrailingSemicolon(SqlKeywords.blankComments(statement.sqlText(), statement.sourceDialect()));
        String originalSql = stripTrailingSemicolon(statement.sqlText());
        // unquotedCasing only matters to a statement with bind parameters, which Calcite parses itself (see below)
        Connection calciteConnection = DriverManager.getConnection(
                "jdbc:calcite:caseSensitive=false;unquotedCasing=UNCHANGED");
        List<Connection> statsConnections = new ArrayList<>();
        Map<String, Connection> schemaToStatsConnection = new java.util.LinkedHashMap<>();
        Map<String, String> schemaNameToBackendName = new java.util.LinkedHashMap<>();
        // DynamoDB/Mongo connector schemas mounted for this one statement -- each owns a real
        // client (HTTP pool / Mongo connection pool), closed in the finally below.
        List<AutoCloseable> connectorSchemas = new ArrayList<>();
        try {
            CalciteConnection cc = calciteConnection.unwrap(CalciteConnection.class);
            SchemaPlus rootSchema = cc.getRootSchema();
            List<RelOptRule> rules = new ArrayList<>(EnumerableRules.rules());
            // Real, found-live gap: EnumerableRules.rules() alone can't plan ANY GROUP BY with an
            // AVG over a federated join -- EnumerableAggregateRule doesn't decompose AVG into
            // SUM/COUNT itself, and without this rule available the planner has no path at all
            // ("Missing conversion is LogicalAggregate[convention: NONE -> ENUMERABLE]"), failing
            // outright rather than falling back. Pre-existing gap, not specific to the parallel
            // join engine's own aggregation support -- this fixes the sequential path too.
            rules.add(org.apache.calcite.rel.rules.CoreRules.AGGREGATE_REDUCE_FUNCTIONS);
            Map<String, LeafScanProfiler.MountedBackend> mountToBackend = new java.util.LinkedHashMap<>();
            Map<String, SqlDialect> mountDialects = new java.util.LinkedHashMap<>();
            SqlDialect dialect = null;
            boolean nativeRls = false;
            for (Map.Entry<String, BackendMount> entry : mounts.entrySet()) {
                String schemaName = entry.getKey();
                String backendName = entry.getValue().backendName();
                String realSchemaName = entry.getValue().realSchemaName();
                schemaNameToBackendName.put(schemaName, backendName);
                BackendTarget target = backendRegistry.resolveForRouting(backendName);
                if (target == null) {
                    throw ErrorCatalog.sqlException("ERR_ROUTER_UNKNOWN_BACKEND", backendName);
                }
                // Non-JDBC connector backend (DynamoDB/MongoDB): none of the JDBC path below
                // applies -- no driver class, no JdbcSchema/DataSource, no JdbcConvention/JdbcRules
                // (a plain ScannableTable plans via the EnumerableRules already registered above).
                // Native RLS/VPD is skipped silently: it's a JDBC session-context mechanism with no
                // equivalent here; AccessControlStage's SQL-rewrite enforcement upstream still
                // applies to these tables like any other. Not wrapped in StatisticsAwareSchema
                // either -- that class needs a live JDBC connection and a pg_class lookup. Also left
                // out of mountToBackend/mountDialects on purpose: the parallel join planner and
                // LeafScanProfiler only understand JDBC leaves, and a missing entry makes both
                // decline cleanly (sequential Calcite execution) rather than misfire.
                if (target.isFederationOnlyConnector()) {
                    org.apache.calcite.schema.Schema connectorSchema = mountConnector(target, backendName);
                    connectorSchemas.add((AutoCloseable) connectorSchema);
                    rootSchema.add(schemaName, connectorSchema);
                    continue;
                }
                mountToBackend.put(schemaName, new LeafScanProfiler.MountedBackend(target, backendName));
                String driverClassName = BackendDriverRegistry.driverClassNameFor(target.jdbcUrl());
                if (driverClassName == null) {
                    throw ErrorCatalog.sqlException("ERR_UNSUPPORTED_BACKEND_ENGINE", backendName, target.jdbcUrl());
                }
                DataSource rawDataSource = JdbcSchema.dataSource(
                        target.jdbcUrl(), driverClassName, target.user(), target.password());
                // Wrap with the dialect-appropriate native RLS/VPD initializer, if one is
                // configured for this mount's backend dialect -- a plain closure over `statement`
                // (already a method parameter for this whole loop), not a ThreadLocal: Calcite
                // calls DataSource#getConnection() arbitrarily deep inside planning/execution, with
                // no direct parameter path back here, but the closure needs no thread-safety story
                // since it only ever reads the one Statement this federated execution is for.
                com.sayonora.warp.core.access.NativeRlsSessionInitializer rlsInitializer =
                        nativeRlsInitializers.get(target.dialect());
                nativeRls |= rlsInitializer != null;
                DataSource dataSource = rlsInitializer == null ? rawDataSource
                        : new com.sayonora.warp.core.access.NativeRlsAwareDataSource(
                                rawDataSource, rlsInitializer, statement::accessContext);
                dialect = JdbcSchema.createDialect(rawDataSource);
                mountDialects.put(schemaName, dialect);
                org.apache.calcite.linq4j.tree.Expression expression =
                        org.apache.calcite.schema.Schemas.subSchemaExpression(rootSchema, schemaName, JdbcSchema.class);
                JdbcConvention convention = JdbcConvention.of(dialect, expression, schemaName);
                JdbcSchema jdbcSchema = new JdbcSchema(dataSource, dialect, convention, null, realSchemaName);
                if (statisticsStore != null) {
                    Connection statsConnection = target.open();
                    // Same initializer, applied directly to this plain Connection (not through the
                    // DataSource wrapper above, since target.open() bypasses JdbcSchema.dataSource
                    // entirely) -- without this, the planner's own row-count statistics for an
                    // RLS/VPD-governed table would reflect the UNFILTERED row count regardless of
                    // which caller's query is being planned, a real plan-quality gap (not a security
                    // hole -- the actual query result is still correctly filtered by the DataSource
                    // wrap above) that neither this stage nor the sibling project it was ported from
                    // addressed before now.
                    AccessContext statsContext = statement.accessContext();
                    if (rlsInitializer != null && statsContext != null
                            && (!statsContext.isAnonymous() || rlsInitializer.runEvenWhenAnonymous())) {
                        rlsInitializer.initialize(statsConnection, statsContext);
                    }
                    statsConnections.add(statsConnection);
                    schemaToStatsConnection.put(schemaName, statsConnection);
                    rootSchema.add(schemaName, new StatisticsAwareSchema(
                            jdbcSchema, statsConnection, schemaName, backendName + "." + schemaName, statisticsStore));
                } else {
                    rootSchema.add(schemaName, jdbcSchema);
                }
                rules.addAll(JdbcRules.rules(convention));
            }

            if (statisticsStore != null && mounts.size() == 2) {
                sql = applySemiJoinPushdown(sql, schemaNameToBackendName, schemaToStatsConnection, statisticsStore, calciteConnection);
            }

            // A plan prepared from a RelNode (below) has no parameters at all in Calcite, so a statement with
            // bind parameters -- a client's own, or the ones AccessControlStage's row filter adds -- is prepared
            // from its text instead. The values stay parameters all the way to the backends, never SQL text.
            if (!statement.bindParams().isEmpty()) {
                return executeWithBinds(calciteConnection, sql, originalSql, statement,
                        String.join(",", schemaNameToBackendName.values()));
            }

            FrameworkConfig config = Frameworks.newConfigBuilder()
                    .defaultSchema(rootSchema)
                    .parserConfig(org.apache.calcite.sql.parser.SqlParser.config()
                            .withCaseSensitive(false)
                            .withUnquotedCasing(org.apache.calcite.avatica.util.Casing.UNCHANGED))
                    .programs(Programs.ofRules(rules))
                    .build();
            Planner planner = Frameworks.getPlanner(config);
            RelNode optimized;
            try {
                SqlNode parsed = planner.parse(sql);
                SqlNode validated = planner.validate(parsed);
                RelRoot relRoot = planner.rel(validated);
                optimized = planner.transform(0,
                        relRoot.rel.getTraitSet().replace(EnumerableConvention.INSTANCE), relRoot.rel);
            } catch (Exception e) {
                throw ErrorCatalog.sqlExceptionWithCause("ERR_SHARD_JOIN_PLAN_FAILED", e, originalSql, e.getMessage());
            }
            String backendsLabel = String.join(",", schemaNameToBackendName.values());
            String planText = planStore == null ? null : capturePlanTextOrNull(calciteConnection, sql, backendsLabel);
            // dialect stays null when every mount is a connector (no JDBC leaf to profile at all).
            List<SqlPlanStore.LeafScanMetric> leafScans = planStore == null || dialect == null ? List.of()
                    : LeafScanProfiler.measure(optimized, dialect, mountToBackend, !statement.bindParams().isEmpty());

            // Phase 0 of the Warp-native parallel execution engine (see the "jazzy-wishing-balloon"
            // design plan): opt-in, flag-gated, and only ever attempted for the narrow shape
            // ParallelJoinPlanner actually validates (a single two-backend INNER equi-join with no
            // bind parameters) -- any other shape (or the flag being off) falls straight through to
            // the unchanged sequential RelRunner path below, so this is purely additive.
            // The parallel engine reads its leaves over connections of its own, which no native RLS/VPD
            // initializer has set up, so a mount that has one keeps the statement on the sequential path.
            boolean parallel = parallelJoinEnabled() && !nativeRls;
            if (mounts.size() == 2 && parallel) {
                ParallelJoinPlanner.Plan parallelPlan = ParallelJoinPlanner.tryPlan(
                        optimized, mountDialects, mountToBackend, !statement.bindParams().isEmpty(), statisticsStore);
                if (parallelPlan != null) {
                    long parallelStartNanos = System.nanoTime();
                    int partitionCount = ParallelJoinExecutor.partitionCountFor(parallelPlan);
                    try {
                        ExecutionResult result = ParallelJoinExecutor.execute(parallelPlan, partitionCount);
                        log.info("schema federation: executed via the parallel join engine ({} partition(s)) instead "
                                + "of Calcite's own sequential join execution", partitionCount);
                        if (planStore != null) {
                            planStore.record(backendsLabel, originalSql, planText,
                                    elapsedMillisSince(parallelStartNanos), result.rows().size(), true, null, leafScans);
                        }
                        return result;
                    } catch (SQLException e) {
                        log.warn("schema federation: parallel join engine failed -- falling back to the sequential "
                                + "path for this query ({})", e.toString());
                    }
                }
            } else if (mounts.size() >= 3 && parallel) {
                // Star-topology (hub + independent spokes) extension, ported from the sibling
                // a prior internal reference implementation -- tried FIRST, since it's provably at least as good as the
                // linear chain for the shape it handles (see ParallelJoinPlanner's own star-topology
                // section header): every spoke's hash table builds CONCURRENTLY instead of the chain's
                // sequential re-materialization. Any non-star tree falls through to null here, and
                // tryChainPlan below handles it exactly as before.
                ParallelJoinPlanner.StarPlan starPlan = ParallelJoinPlanner.tryStarPlan(
                        optimized, mountDialects, mountToBackend, !statement.bindParams().isEmpty());
                if (starPlan != null) {
                    long starStartNanos = System.nanoTime();
                    try {
                        ExecutionResult result = StarJoinExecutor.execute(starPlan);
                        log.info("schema federation: executed via the parallel join engine (star topology, {} "
                                + "spoke(s)) instead of Calcite's own sequential join execution", starPlan.spokes().size());
                        if (planStore != null) {
                            planStore.record(backendsLabel, originalSql, planText,
                                    elapsedMillisSince(starStartNanos), result.rows().size(), true, null, leafScans);
                        }
                        return result;
                    } catch (SQLException e) {
                        log.warn("schema federation: parallel join engine (star) failed -- falling back to the "
                                + "sequential path for this query ({})", e.toString());
                    }
                }
                // N-way (left-deep chain) extension of the same design -- only the confirmed
                // left-deep join-tree shape is handled; anything else (right-deep/bushy, and any
                // non-star shape the block above already declined) falls back to the sequential path
                // exactly like every other real narrowing in this engine.
                ParallelJoinPlanner.ChainPlan chainPlan = ParallelJoinPlanner.tryChainPlan(
                        optimized, mountDialects, mountToBackend, !statement.bindParams().isEmpty(), statisticsStore);
                if (chainPlan != null) {
                    long parallelStartNanos = System.nanoTime();
                    int partitionCount = ParallelJoinExecutor.partitionCountFor(chainPlan.firstStepPlan());
                    try {
                        ExecutionResult result = ChainedJoinExecutor.execute(chainPlan, partitionCount);
                        log.info("schema federation: executed via the parallel join engine ({} partition(s), {}-way "
                                + "chain) instead of Calcite's own sequential join execution",
                                partitionCount, chainPlan.extensionSteps().size() + 2);
                        if (planStore != null) {
                            planStore.record(backendsLabel, originalSql, planText,
                                    elapsedMillisSince(parallelStartNanos), result.rows().size(), true, null, leafScans);
                        }
                        return result;
                    } catch (SQLException e) {
                        log.warn("schema federation: parallel join engine (chain) failed -- falling back to the "
                                + "sequential path for this query ({})", e.toString());
                    }
                }
            }

            long startNanos = System.nanoTime();
            try (PreparedStatement ps = calciteConnection.unwrap(org.apache.calcite.tools.RelRunner.class)
                    .prepareStatement(optimized)) {
                ExecutionResult result = JdbcBackendExecutor.executeOnPreparedStatement(ps, statement.bindParams());
                if (planStore != null) {
                    long rowCount = result.isQuery() ? result.rows().size() : result.updateCount();
                    planStore.record(backendsLabel, originalSql, planText, elapsedMillisSince(startNanos), rowCount, true, null, leafScans);
                }
                return result;
            } catch (SQLException e) {
                if (planStore != null) {
                    planStore.record(backendsLabel, originalSql, planText, elapsedMillisSince(startNanos), 0, false, e.getMessage(), leafScans);
                }
                throw e;
            }
        } finally {
            for (AutoCloseable connectorSchema : connectorSchemas) {
                try {
                    connectorSchema.close();
                } catch (Exception ignoredOnCleanup) {
                    // best-effort, same as the stats connections below
                }
            }
            for (Connection statsConnection : statsConnections) {
                try {
                    statsConnection.close();
                } catch (SQLException ignoredOnCleanup) {
                    // best-effort -- doesn't affect the real query, which already ran (or failed) above
                }
            }
            calciteConnection.close();
        }
    }

    private ExecutionResult executeWithBinds(Connection calciteConnection, String sql, String originalSql,
            Statement statement, String backendsLabel) throws SQLException {
        String planText = planStore == null ? null : capturePlanTextOrNull(calciteConnection, sql, backendsLabel);
        long startNanos = System.nanoTime();
        try {
            PreparedStatement prepared;
            try {
                prepared = calciteConnection.prepareStatement(sql);
            } catch (SQLException e) {
                // Calcite's own message only repeats the statement; the reason is at the bottom of the cause chain
                Throwable reason = e;
                while (reason.getCause() != null) {
                    reason = reason.getCause();
                }
                throw ErrorCatalog.sqlExceptionWithCause("ERR_SHARD_JOIN_PLAN_FAILED", e, originalSql, reason.getMessage());
            }
            try (PreparedStatement ps = prepared) {
                ExecutionResult result = JdbcBackendExecutor.executeOnPreparedStatement(ps, statement.bindParams());
                if (planStore != null) {
                    long rowCount = result.isQuery() ? result.rows().size() : result.updateCount();
                    planStore.record(backendsLabel, originalSql, planText, elapsedMillisSince(startNanos), rowCount, true,
                            null, List.of());
                }
                return result;
            }
        } catch (SQLException e) {
            if (planStore != null) {
                planStore.record(backendsLabel, originalSql, planText, elapsedMillisSince(startNanos), 0, false,
                        e.getMessage(), List.of());
            }
            throw e;
        }
    }

    /** Builds the DynamoDB/Mongo schema for one connector mount directly (no Calcite model-file/
     * reflection indirection) from the target's parsed {@link BackendTarget#connectorOperand()}.
     * Secrets are resolved inside the factory on every call. A config problem (no {@code table.*}
     * entries, no Mongo database) surfaces as a normal, in-band SQL error naming the backend. */
    private static org.apache.calcite.schema.Schema mountConnector(BackendTarget target, String backendName)
            throws SQLException {
        Map<String, Object> operand = target.connectorOperand() != null ? target.connectorOperand()
                : com.sayonora.warp.core.connector.ConnectorOperands.parse(target.jdbcUrl(), target.user(), target.password());
        try {
            return switch (target.dialect()) {
                case DYNAMODB -> com.sayonora.warp.core.connector.dynamodb.DynamoSchemaFactory.createSchema(operand);
                case MONGODB -> com.sayonora.warp.core.connector.mongo.MongoSchemaFactory.createSchema(operand);
                case S3 -> com.sayonora.warp.core.connector.s3.S3SchemaFactory.createSchema(operand);
                case KAFKA -> com.sayonora.warp.core.connector.kafka.KafkaSchemaFactory.createSchema(operand);
                case CASSANDRA -> com.sayonora.warp.core.connector.cassandra.CassandraSchemaFactory.createSchema(operand);
                case SPLUNK -> com.sayonora.warp.core.connector.splunk.SplunkSchemaFactory.createSchema(operand);
                default -> throw new IllegalStateException("not a connector dialect: " + target.dialect());
            };
        } catch (RuntimeException e) {
            throw ErrorCatalog.sqlExceptionWithCause("ERR_CONNECTOR_MOUNT_FAILED", e, backendName,
                    target.dialect(), e.getMessage());
        }
    }

    /** Thin adapter over {@link #executeWithMounts}: derives each mount's real schema name from its
     * mount alias via {@link BackendDriverRegistry#realCatalogSchemaName} -- correct for a real,
     * operator-declared {@code RouterStage.SchemaRule}, where the mount alias (the name a client's
     * SQL actually references) is meant to equal the real schema name it resolves to. */
    private ExecutionResult execute(Map<String, String> schemaNameToBackendName, Statement statement) throws SQLException {
        Map<String, BackendMount> mounts = new java.util.LinkedHashMap<>();
        for (Map.Entry<String, String> entry : schemaNameToBackendName.entrySet()) {
            String schemaName = entry.getKey();
            String backendName = entry.getValue();
            BackendTarget target = backendRegistry.resolveForRouting(backendName);
            String realSchemaName = target == null ? schemaName
                    : BackendDriverRegistry.realCatalogSchemaName(target.jdbcUrl(), schemaName);
            mounts.put(schemaName, new BackendMount(backendName, realSchemaName));
        }
        return executeWithMounts(mounts, statement);
    }

    private static long elapsedMillisSince(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    /** As {@link ShardJoinExecutor}'s own matching method -- see its javadoc for the full reasoning.
     * This class's own version has no per-table UNION source to build (each mounted backend already
     * IS the real source), so every candidate reference's own SQL source is just itself -- the
     * identity mapping {@link SemiJoinPushdown#detectEqui} still needs to resolve the {@code ON}
     * clause. Collects EVERY distinct {@code schema.table} reference across the two federated
     * schemas (not just one per schema) -- {@link SemiJoinPushdown#detectEqui} itself requires
     * exactly 2 total candidates, so a query touching more than one table per schema safely bails
     * out to no pushdown, same as any other ambiguous case. */
    private static String applySemiJoinPushdown(String sql, Map<String, String> schemaNameToBackendName,
            Map<String, Connection> schemaToStatsConnection, StatisticsStore statisticsStore, Connection calciteConnection) {
        Map<String, String> refToSource = new java.util.LinkedHashMap<>();
        Map<String, Long> refToRowCount = new java.util.LinkedHashMap<>();
        for (Map.Entry<String, String> entry : schemaNameToBackendName.entrySet()) {
            String schemaName = entry.getKey();
            String backendName = entry.getValue();
            Connection statsConnection = schemaToStatsConnection.get(schemaName);
            Pattern tableRef = Pattern.compile("\\b" + Pattern.quote(schemaName) + "\\.(\\w+)", Pattern.CASE_INSENSITIVE);
            Matcher m = tableRef.matcher(sql);
            while (m.find()) {
                String table = m.group(1);
                String ref = schemaName + "." + table;
                // "SELECT * FROM ref", not the bare ref -- SemiJoinPushdown always wraps a
                // candidate's own source as "FROM (<source>)", which needs a real query expression
                // on the inside, not a bare table name (real bug, found live: a plain "(schema.table)"
                // isn't a valid derived table -- Calcite's own parser rejects it outright).
                refToSource.put(ref, "SELECT * FROM " + ref);
                Long rowCount = statsConnection == null ? null
                        : statisticsStore.rowCount(statsConnection, backendName + "." + schemaName + "." + table, schemaName, table);
                refToRowCount.put(ref, rowCount);
            }
        }
        SemiJoinPushdown.Equi equi = SemiJoinPushdown.detectEqui(sql, refToSource);
        if (equi == null) {
            return sql;
        }
        Long leftCount = refToRowCount.get(equi.leftRef());
        Long rightCount = refToRowCount.get(equi.rightRef());
        if (leftCount == null || rightCount == null) {
            log.debug("schema federation: semi-join pushdown skipped -- no real row-count estimate for both "
                    + "\"{}\" and \"{}\"", equi.leftRef(), equi.rightRef());
            return sql;
        }
        boolean leftIsBuild = leftCount <= rightCount;
        String buildRef = leftIsBuild ? equi.leftRef() : equi.rightRef();
        String buildCol = leftIsBuild ? equi.leftColumn() : equi.rightColumn();
        String probeRef = leftIsBuild ? equi.rightRef() : equi.leftRef();
        String probeCol = leftIsBuild ? equi.rightColumn() : equi.leftColumn();
        try {
            List<Object> keys = SemiJoinPushdown.collectDistinctKeys(calciteConnection, refToSource.get(buildRef),
                    buildCol, SemiJoinPushdown.maxKeysFromEnvOrDefault());
            if (keys == null) {
                return sql;
            }
            String filtered = SemiJoinPushdown.buildFilteredSource(refToSource.get(probeRef), probeCol, keys);
            log.info("schema federation: semi-join pushdown -- build side \"{}\" ({} distinct key(s) from ~{} "
                    + "estimated row(s)) filters probe side \"{}\" (~{} estimated row(s)) before its own join",
                    buildRef, keys.size(), leftIsBuild ? leftCount : rightCount, probeRef,
                    leftIsBuild ? rightCount : leftCount);
            return SemiJoinPushdown.substituteRef(sql, probeRef, filtered);
        } catch (SQLException e) {
            log.warn("schema federation: semi-join pushdown's own build-side key collection failed -- skipping, "
                    + "real query is unaffected ({})", e.toString());
            return sql;
        }
    }

    /** As {@link ShardJoinExecutor}'s own matching method -- see its javadoc. */
    private static String capturePlanTextOrNull(Connection calciteConnection, String sql, String backendsLabel) {
        try (java.sql.Statement explainStatement = calciteConnection.createStatement();
                java.sql.ResultSet rs = explainStatement.executeQuery("EXPLAIN PLAN FOR " + sql)) {
            StringBuilder plan = new StringBuilder();
            while (rs.next()) {
                if (plan.length() > 0) {
                    plan.append('\n');
                }
                plan.append(rs.getString(1));
            }
            return plan.toString();
        } catch (SQLException e) {
            log.warn("schema federation: EXPLAIN PLAN FOR failed for backends {} -- plan history will show no "
                    + "plan text for this entry, real query is unaffected ({})", backendsLabel, e.toString());
            return null;
        }
    }

    private static String stripTrailingSemicolon(String sql) {
        String trimmed = sql.stripTrailing();
        return trimmed.endsWith(";") ? trimmed.substring(0, trimmed.length() - 1) : sql;
    }

    /** {@code WARP_PARALLEL_JOIN_ENABLED} -- opt-in, default off, per the parallel execution
     * engine's own design plan ("not default on day one"). */
    private static boolean parallelJoinEnabled() {
        String raw = System.getenv("WARP_PARALLEL_JOIN_ENABLED");
        return raw != null && (raw.equalsIgnoreCase("true") || raw.equals("1"));
    }
}
