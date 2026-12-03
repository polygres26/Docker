package com.sayonora.warp.core;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RouterStage implements PipelineStage {

    private static final Logger log = LoggerFactory.getLogger(RouterStage.class);

    /** @param schemaName the raw configured schema name (e.g. {@code "orders_db"}), kept alongside
     *     the already-compiled {@link #schemaPattern()} for the same reason {@link ShardRule} now
     *     does -- {@link SchemaFederationStage} needs the literal string to mount a Calcite schema
     *     under the exact name a client's query itself references, not the (potentially
     *     differently-named) backend the rule routes to. */
    public record SchemaRule(String schemaName, Pattern schemaPattern, String backendName) {
    }

    public record PredicateRule(int bindIndex, String expectedValue, String backendName) {
    }

    public record ValueShardRule(int bindIndex, ShardingStrategy strategy) {
    }

    /** Same sharding-value routing as {@link ValueShardRule}, but for a client that sent the
     * sharding value as a plain SQL literal (e.g. {@code WHERE tenant_id = 42} from psql,
     * simple-query mode, or any client/ORM not using bind parameters) instead of a bind
     * parameter. {@link ValueShardRule} indexes {@code statement.bindParams()}, which is empty
     * for a literal -- that statement fell through to the default backend silently, a real
     * correctness gap (wrong shard, no error) flagged by a fresh competitive-comparison audit
     * against ShardingSphere, which extracts sharding values from literals via real SQL parsing.
     * This is the regex-based equivalent, matching {@link SchemaRule}/{@link ShardRule}'s existing
     * (also regex-on-raw-SQL, not a real parser) scope in this class -- see
     * {@link ValueShardLiteralMatcher} for exactly what it can and can't find. */
    public record ValueShardColumnRule(String columnName, ShardingStrategy strategy) {
    }

    /** @param schemaName the raw configured schema name (e.g. {@code "shard"}), kept alongside the
     *     already-compiled {@link #schemaPattern()} -- {@link ShardJoinExecutor} needs the literal
     *     string itself (to mount a Calcite view under that exact name and to find every distinct
     *     {@code schemaName.table} reference in the query), which a compiled {@link Pattern} can't
     *     hand back out. */
    public record ShardRule(String schemaName, Pattern schemaPattern) {
    }

    /** Real, declarative per-table horizontal partitioning ({@code WARP_TABLE_SHARDS}) --
     * unlike {@link ShardRule} (which needs a client to type a schema-qualifier prefix like {@code
     * "public."} in every query just to opt a statement into scatter-gather), this matches the
     * table's own bare name directly (real word-boundary regex, no qualifier needed at all) and
     * knows its own real partition strategy, so a query that supplies the partition column's real
     * value routes straight to the ONE shard that owns it -- no scatter, no merge -- while a query
     * that doesn't (a full-table aggregate, or a JOIN) transparently falls back to scatter-gather
     * (or a real federated JOIN, see {@link ShardJoinExecutor}) across exactly this table's own
     * declared shard set, not necessarily the same as any OTHER table's.
     *
     * @param tableName the bare table name as configured (e.g. {@code "orders"}), kept alongside
     *     {@link #tablePattern()} for the same reason {@link ShardRule#schemaName()} is -- callers
     *     that need the literal string back (log messages, {@link RoutingBackendExecutor}'s own
     *     per-table shard-set lookup) can't get it back out of a compiled {@link Pattern}.
     * @param column the partition column name, matched against a real SQL literal via {@link
     *     ValueShardLiteralMatcher} -- a client that bound the value as a parameter instead of a
     *     literal isn't detected here (same real, disclosed limitation {@link
     *     ValueShardColumnRule} already has for the identical reason: no real SQL parser binding
     *     bind-parameter positions back to column names), and just falls through to the scatter/
     *     join fallback instead of the single-shard fast path -- correct, just not the fastest
     *     path available for that one case.
     * @param strategy the real partition strategy (hash/consistent/list/range/date) -- {@link
     *     ShardingStrategy#resolve} for the single-shard fast path, {@link
     *     ShardingStrategy#allBackends} for the scatter/join fallback's own shard set. */
    public record TableShardRule(String tableName, Pattern tablePattern, String column, ShardingStrategy strategy) {
    }

    private volatile List<SchemaRule> schemaRules;
    private volatile List<PredicateRule> predicateRules;
    private volatile List<ValueShardRule> valueShardRules;
    private volatile List<ValueShardColumnRule> valueShardColumnRules;
    private volatile List<ShardRule> shardRules;
    private volatile List<TableShardRule> tableShardRules;

    // Set once, after construction (see setFederationSupport) -- not threaded through RouterStage's
    // own many constructor overloads (every existing caller/test would need updating for something
    // orthogonal to routing itself). Shared by reference with ShardJoinExecutor/SchemaFederationStage
    // so every federated query -- regardless of which of the two problem shapes it hits -- reads and
    // writes the SAME StatisticsStore/SqlPlanStore, not one per stage.
    private volatile StatisticsStore statisticsStore;
    private volatile SqlPlanStore planStore;
    private volatile java.util.Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer>
            nativeRlsInitializers = java.util.Map.of();

    private final BackendRegistry backendRegistry;

    /** Called once from {@code Main} right after both are constructed -- see this field pair's own
     * comment for why they're not threaded through a constructor instead. */
    public void setFederationSupport(StatisticsStore statisticsStore, SqlPlanStore planStore) {
        this.statisticsStore = statisticsStore;
        this.planStore = planStore;
    }

    /** Same "find the one instance of this stage in the shared pipeline stage list" convention as
     * {@link #shardRulesIn}/{@link StatsCollectorStage#findIn} -- {@code null} if absent, or if
     * present but {@link #setFederationSupport} was never called (statistics collection not
     * configured). */
    public static StatisticsStore statisticsStoreIn(List<PipelineStage> stages) {
        for (PipelineStage stage : stages) {
            if (stage instanceof RouterStage router) {
                return router.statisticsStore;
            }
        }
        return null;
    }

    /** The native RLS/VPD initializers for federated mounts, for a federation stage built per statement. */
    public void setNativeRlsInitializers(
            java.util.Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> initializers) {
        this.nativeRlsInitializers = java.util.Map.copyOf(initializers);
    }

    /** As {@link #statisticsStoreIn}, for {@link #setNativeRlsInitializers}; empty when there are none. */
    public static java.util.Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer>
            nativeRlsInitializersIn(List<PipelineStage> stages) {
        for (PipelineStage stage : stages) {
            if (stage instanceof RouterStage router) {
                return router.nativeRlsInitializers;
            }
        }
        return java.util.Map.of();
    }

    /** As {@link #statisticsStoreIn}, for the plan-history store. */
    public static SqlPlanStore planStoreIn(List<PipelineStage> stages) {
        for (PipelineStage stage : stages) {
            if (stage instanceof RouterStage router) {
                return router.planStore;
            }
        }
        return null;
    }

    public RouterStage() {
        this(List.of(), List.of(), List.of(), List.of(), List.of(), null);
    }

    public RouterStage(List<SchemaRule> schemaRules, List<PredicateRule> predicateRules, List<ShardRule> shardRules) {
        this(schemaRules, predicateRules, List.of(), List.of(), shardRules, null);
    }

    public RouterStage(List<SchemaRule> schemaRules, List<PredicateRule> predicateRules,
            List<ValueShardRule> valueShardRules, List<ShardRule> shardRules) {
        this(schemaRules, predicateRules, valueShardRules, List.of(), shardRules, null);
    }

    public RouterStage(List<SchemaRule> schemaRules, List<PredicateRule> predicateRules,
            List<ValueShardRule> valueShardRules, List<ValueShardColumnRule> valueShardColumnRules,
            List<ShardRule> shardRules, BackendRegistry backendRegistry) {
        this(schemaRules, predicateRules, valueShardRules, valueShardColumnRules, shardRules, List.of(), backendRegistry);
    }

    public RouterStage(List<SchemaRule> schemaRules, List<PredicateRule> predicateRules,
            List<ValueShardRule> valueShardRules, List<ValueShardColumnRule> valueShardColumnRules,
            List<ShardRule> shardRules, List<TableShardRule> tableShardRules, BackendRegistry backendRegistry) {
        this.schemaRules = List.copyOf(schemaRules);
        this.predicateRules = List.copyOf(predicateRules);
        this.valueShardRules = List.copyOf(valueShardRules);
        this.valueShardColumnRules = List.copyOf(valueShardColumnRules);
        this.shardRules = List.copyOf(shardRules);
        this.tableShardRules = List.copyOf(tableShardRules);
        this.backendRegistry = backendRegistry;
    }

    public List<SchemaRule> schemaRules() {
        return schemaRules;
    }

    public List<PredicateRule> predicateRules() {
        return predicateRules;
    }

    public List<ValueShardRule> valueShardRules() {
        return valueShardRules;
    }

    public List<ValueShardColumnRule> valueShardColumnRules() {
        return valueShardColumnRules;
    }

    public List<ShardRule> shardRules() {
        return shardRules;
    }

    /** A live view: a holder of this list (a session's executor) sees the rules of the latest {@link #reconfigure}, not those at its creation. */
    private final List<TableShardRule> liveTableShardRules = new java.util.AbstractList<>() {
        @Override
        public TableShardRule get(int index) {
            return tableShardRules.get(index);
        }

        @Override
        public int size() {
            return tableShardRules.size();
        }

        @Override
        public java.util.Iterator<TableShardRule> iterator() {
            return tableShardRules.iterator();
        }
    };

    public List<TableShardRule> tableShardRules() {
        return liveTableShardRules;
    }

    /** Union of every {@code WARP_TABLE_SHARDS} rule's own {@code ShardingStrategy} backend list --
     * for {@link BackendCatalogDiscovery#resolveUnambiguous}'s {@code extraShardedBackendNames}
     * parameter: a declarative table-shard rule's backends are never required to also be members
     * of the global {@code shardGroup()}, so schema auto-discovery needs this union to recognize
     * them as implicitly sharded too (see that method's own javadoc for why this matters). */
    public static java.util.Set<String> tableShardBackendNames(List<TableShardRule> rules) {
        java.util.Set<String> names = new java.util.LinkedHashSet<>();
        for (TableShardRule rule : rules) {
            names.addAll(ShardingStrategy.groupMembers(rule.strategy()));
        }
        return names;
    }

    /** Same "find the one instance of this stage in the shared pipeline stage list" convention as
     * {@link StatsCollectorStage#findIn} -- lets a session handler that only has {@code sharedStages}
     * (not a direct {@link RouterStage} reference) build a {@link RoutingBackendExecutor} that knows
     * the configured shard schema names, without threading a new constructor parameter through every
     * caller. Returns {@code List.of()} (not {@code null}) when no {@link RouterStage} is present, so
     * every caller can pass the result straight through without a null check. */
    public static List<ShardRule> shardRulesIn(List<PipelineStage> stages) {
        for (PipelineStage stage : stages) {
            if (stage instanceof RouterStage router) {
                return router.shardRules();
            }
        }
        return List.of();
    }

    /** As {@link #shardRulesIn}, for {@link SchemaRule}s -- the heterogeneous "each backend holds a
     * different, complete table" federation mechanism {@link SchemaFederationStage} uses, distinct
     * from {@link ShardRule}'s homogeneous "same table, row-partitioned across backends" one. */
    public static List<SchemaRule> schemaRulesIn(List<PipelineStage> stages) {
        for (PipelineStage stage : stages) {
            if (stage instanceof RouterStage router) {
                return router.schemaRules();
            }
        }
        return List.of();
    }

    /** As {@link #shardRulesIn}, for {@link TableShardRule}s. */
    public static List<TableShardRule> tableShardRulesIn(List<PipelineStage> stages) {
        for (PipelineStage stage : stages) {
            if (stage instanceof RouterStage router) {
                return router.tableShardRules();
            }
        }
        return List.of();
    }

    public static RouterStage fromConfig(String schemaSpec, String predicateSpec, String shardTablesSpec) {
        return fromConfig(schemaSpec, predicateSpec, null, shardTablesSpec, null);
    }

    public static RouterStage fromConfig(String schemaSpec, String predicateSpec, String valueShardSpec, String shardTablesSpec) {
        return fromConfig(schemaSpec, predicateSpec, valueShardSpec, shardTablesSpec, null);
    }

    public static RouterStage fromConfig(String schemaSpec, String predicateSpec, String valueShardSpec,
            String shardTablesSpec, BackendRegistry backendRegistry) {
        return fromConfig(schemaSpec, predicateSpec, valueShardSpec, shardTablesSpec, null, backendRegistry);
    }

    /** As the other {@code fromConfig} overload, plus {@code tableShardSpec}
     * ({@code WARP_TABLE_SHARDS}) -- real, declarative per-table horizontal partitioning, see
     * {@link TableShardRule}'s own javadoc. Format: {@code table:strategy:column:params}, entries
     * {@code |}-delimited (matching {@code valueShardSpec}'s own convention -- {@code strategy}'s
     * own {@code params} may itself use {@code ;}, e.g. a range/date strategy's own boundary list,
     * so a DIFFERENT delimiter has to separate whole table entries). {@code strategy} is anything
     * {@link ShardingStrategy#fromConfig} accepts (hash/consistent/list/range/date). Example:
     * {@code orders:hash:customer_id:shard1,shard2,shard3}. */
    public static RouterStage fromConfig(String schemaSpec, String predicateSpec, String valueShardSpec,
            String shardTablesSpec, String tableShardSpec, BackendRegistry backendRegistry) {
        List<SchemaRule> schemaRules = new ArrayList<>();
        if (schemaSpec != null && !schemaSpec.isBlank()) {
            for (String entry : schemaSpec.split(",")) {
                String[] parts = entry.split(":", 2);
                if (parts.length == 2) {
                    schemaRules.add(new SchemaRule(parts[0].trim(),
                            Pattern.compile("\\b" + Pattern.quote(parts[0].trim()) + "\\.", Pattern.CASE_INSENSITIVE),
                            parts[1].trim()));
                }
            }
        }
        List<PredicateRule> predicateRules = new ArrayList<>();
        if (predicateSpec != null && !predicateSpec.isBlank()) {
            for (String entry : predicateSpec.split(",")) {
                String[] parts = entry.split(":", 3);
                if (parts.length == 3) {
                    predicateRules.add(new PredicateRule(Integer.parseInt(parts[0].trim()), parts[1].trim(), parts[2].trim()));
                }
            }
        }
        List<ValueShardRule> valueShardRules = new ArrayList<>();
        List<ValueShardColumnRule> valueShardColumnRules = new ArrayList<>();
        if (valueShardSpec != null && !valueShardSpec.isBlank()) {
            for (String rule : valueShardSpec.split("\\|")) {
                String[] parts = rule.split(":", 3);
                if (parts.length != 3) {
                    continue;
                }
                String key = parts[0].trim();
                ShardingStrategy strategy = ShardingStrategy.fromConfig(parts[1].trim(),
                        expandBackendSets(parts[1].trim(), parts[2].trim(), backendRegistry));
                // A purely-numeric first field is (unchanged, back-compat) a bind-parameter index.
                // Anything else is a column name -- routes a client that sent the sharding value
                // as a plain SQL literal instead of a bind parameter (see ValueShardColumnRule's
                // javadoc for why that case previously fell through to the wrong backend silently).
                if (key.matches("\\d+")) {
                    valueShardRules.add(new ValueShardRule(Integer.parseInt(key), strategy));
                } else {
                    valueShardColumnRules.add(new ValueShardColumnRule(key, strategy));
                }
            }
        }
        List<ShardRule> shardRules = new ArrayList<>();
        if (shardTablesSpec != null && !shardTablesSpec.isBlank()) {
            for (String entry : shardTablesSpec.split(",")) {
                String schema = entry.trim();
                if (!schema.isEmpty()) {
                    shardRules.add(new ShardRule(schema,
                            Pattern.compile("\\b" + Pattern.quote(schema) + "\\.", Pattern.CASE_INSENSITIVE)));
                }
            }
        }
        List<TableShardRule> tableShardRules = new ArrayList<>();
        if (tableShardSpec != null && !tableShardSpec.isBlank()) {
            for (String entry : tableShardSpec.split("\\|")) {
                String[] parts = entry.split(":", 4);
                if (parts.length != 4) {
                    continue;
                }
                String table = parts[0].trim();
                if (table.isEmpty()) {
                    continue;
                }
                String strategyType = parts[1].trim();
                String params = expandBackendSets(strategyType, parts[3].trim(), backendRegistry);
                ShardingStrategy strategy = ShardingStrategy.fromConfig(strategyType, params);
                tableShardRules.add(new TableShardRule(table,
                        Pattern.compile("\\b" + Pattern.quote(table) + "\\b", Pattern.CASE_INSENSITIVE),
                        parts[2].trim(), strategy));
            }
        }
        return new RouterStage(schemaRules, predicateRules, valueShardRules, valueShardColumnRules, shardRules,
                tableShardRules, backendRegistry);
    }

    /**
     * Lets a {@code WARP_TABLE_SHARDS} entry's backend list name a {@link BackendRegistry}
     * backend SET (see {@code BackendRegistry#backendSets}) instead of, or alongside,
     * individual backend names -- each comma-separated token is expanded if it matches a known
     * set name (a set may itself mix engines: a Postgres, an Oracle, a MySQL, a SQL Server,
     * and a MongoDB backend together), left as-is (a plain backend name) otherwise, then
     * de-duplicated. Scoped to {@code hash}/{@code consistent} only -- those are the two
     * strategies where the whole params field IS a flat backend list; {@code list}/{@code range}/
     * {@code date} each name exactly one backend per value/range entry, so "the whole field is a
     * set" doesn't apply there. A null registry (unit tests that build a {@link RouterStage}
     * without one) or one with no sets configured leaves {@code paramsSpec} untouched.
     */
    private static String expandBackendSets(String strategyType, String paramsSpec, BackendRegistry backendRegistry) {
        if (backendRegistry == null
                || !("hash".equalsIgnoreCase(strategyType) || "consistent".equalsIgnoreCase(strategyType))) {
            return paramsSpec;
        }
        Map<String, List<String>> sets = backendRegistry.backendSets();
        if (sets.isEmpty()) {
            return paramsSpec;
        }
        java.util.LinkedHashSet<String> expanded = new java.util.LinkedHashSet<>();
        for (String token : paramsSpec.split(",")) {
            String name = token.trim();
            if (name.isEmpty()) {
                continue;
            }
            List<String> members = sets.get(name);
            if (members != null) {
                expanded.addAll(members);
            } else {
                expanded.add(name);
            }
        }
        return String.join(",", expanded);
    }

    // Writes to a slot-sharded table admitted by ReshardGate while this thread routes a statement; released when the statement finishes.
    private static final ThreadLocal<java.util.List<AutoCloseable>> ADMISSIONS = ThreadLocal.withInitial(ArrayList::new);

    private static void releaseAdmissions() {
        java.util.List<AutoCloseable> held = ADMISSIONS.get();
        for (AutoCloseable c : held) {
            try {
                c.close();
            } catch (Exception ignored) {
                // a counter decrement cannot meaningfully fail
            }
        }
        held.clear();
    }

    /** Admits a write to a slot-sharded table through the reshard gate; {@code keyValues} null means the slots cannot be told. */
    private TableShardRule admitWrite(TableShardRule rule, java.util.Collection<String> keyValues) throws SQLException {
        if (!(rule.strategy() instanceof ShardingStrategy.SlotStrategy slotted)) {
            return rule;
        }
        java.util.Collection<Integer> slots = null;
        if (keyValues != null) {
            slots = new ArrayList<>();
            for (String k : keyValues) {
                slots.add(slotted.slotOf(k));
            }
        }
        ADMISSIONS.get().add(ReshardGate.INSTANCE.admitWrite(rule.tableName(), slots));
        // the statement may have waited through a switch of the slot map: route it by the map in force NOW, not the one it started with
        for (TableShardRule current : tableShardRules) {
            if (current.tableName().equals(rule.tableName())) {
                return current;
            }
        }
        return rule;
    }

    public void reconfigure(String schemaSpec, String predicateSpec, String valueShardSpec, String shardTablesSpec) {
        reconfigure(schemaSpec, predicateSpec, valueShardSpec, shardTablesSpec, null);
    }

    public void reconfigure(String schemaSpec, String predicateSpec, String valueShardSpec, String shardTablesSpec,
            String tableShardSpec) {
        // Passes this.backendRegistry (not null) so a table-shard rule's "backends" field can
        // still resolve a WARP_BACKEND_SETS set name -- see #expandBackendSets. The
        // registry reference itself is never replaced by this call; only the rule lists below are.
        RouterStage fresh = fromConfig(schemaSpec, predicateSpec, valueShardSpec, shardTablesSpec, tableShardSpec,
                this.backendRegistry);
        this.schemaRules = fresh.schemaRules;
        this.predicateRules = fresh.predicateRules;
        this.valueShardRules = fresh.valueShardRules;
        this.valueShardColumnRules = fresh.valueShardColumnRules;
        this.shardRules = fresh.shardRules;
        this.tableShardRules = fresh.tableShardRules;
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        try {
            return route(statement, next);
        } finally {
            releaseAdmissions();
        }
    }

    private ExecutionResult route(Statement statement, PipelineChain next) throws SQLException {
        String workloadClass = "default".equals(statement.workloadClass())
                ? classifyWorkload(statement.sqlText())
                : statement.workloadClass();
        String targetBackend = statement.targetBackend() != null ? statement.targetBackend() : resolveBackend(statement);
        // Early BackendScope enforcement (see BackendScope's own javadoc): a concrete target the
        // caller's scope doesn't permit is refused HERE, before QosControlStage spends an
        // admission token, before DialectTranslationStage/Rollup/Cache do any work. SCATTER_ALL
        // is deliberately not checked here -- its real shard set is only known inside
        // RoutingBackendExecutor#executeScatterGather, which checks every member itself. A null
        // resolution (no rule matched, no unambiguous default) means "the caller-supplied
        // default connection", checked as DEFAULT_BACKEND_NAME. No-op when scope is null.
        if (statement.backendScope() != null && !RoutingBackendExecutor.SCATTER_ALL.equals(targetBackend)) {
            BackendScope.check(statement.backendScope(), targetBackend);
        }
        return next.proceed(statement.withRouting(workloadClass, targetBackend));
    }

    private String resolveBackend(Statement statement) throws SQLException {
        // Every rule below that reads the text reads it with the comments blanked: what a comment says is not the verb, a table, a
        // predicate or a bind placeholder.
        String sql = SqlKeywords.blankComments(statement.sqlText(), statement.sourceDialect());
        boolean select = "SELECT".equals(SqlKeywords.leading(sql, statement.sourceDialect()));
        for (SchemaRule rule : schemaRules) {
            if (rule.schemaPattern().matcher(sql).find()) {
                log.debug("router: schema rule matched -> backend={}", rule.backendName());
                return rule.backendName();
            }
        }
        for (PredicateRule rule : predicateRules) {
            List<Object> binds = statement.bindParams();
            if (rule.bindIndex() < binds.size()
                    && rule.expectedValue().equals(String.valueOf(binds.get(rule.bindIndex())))) {
                log.debug("router: predicate rule matched (bind[{}]={}) -> backend={}",
                        rule.bindIndex(), rule.expectedValue(), rule.backendName());
                return rule.backendName();
            }
        }
        for (ValueShardRule rule : valueShardRules) {
            List<Object> binds = statement.bindParams();
            if (rule.bindIndex() < binds.size()) {
                Object bindValue = binds.get(rule.bindIndex());
                if (bindValue != null) {
                    String backend = rule.strategy().resolve(String.valueOf(bindValue));
                    if (backend != null) {
                        log.debug("router: value-shard rule matched (bind[{}]={}) -> backend={}",
                                rule.bindIndex(), bindValue, backend);
                        return backend;
                    }
                }
            }
        }
        // Covers the case ValueShardRule can't: a client that sent the sharding value as a plain
        // SQL literal (WHERE tenant_id = 42) rather than a bind parameter -- bindParams() is empty
        // for that statement, so the loop above never even runs. Always tried, not just when
        // bindParams() is empty, since a client can mix bind params for some columns with literals
        // for others in the same statement.
        for (ValueShardColumnRule rule : valueShardColumnRules) {
            String literal = ValueShardLiteralMatcher.findLiteralValue(sql, rule.columnName());
            // An operator names THIS rule type by column, not bind index, precisely to avoid having
            // to know a client's bind ordinal up front -- which means it should work for a
            // prepared-statement client too, not only the literal-sending one the class javadoc
            // originally called out. See findBindValue's own javadoc for the real gap this closes.
            String value = literal != null ? literal
                    : ValueShardLiteralMatcher.findBindValue(sql, rule.columnName(), statement.bindParams());
            if (value != null) {
                String backend = rule.strategy().resolve(value);
                if (backend != null) {
                    log.debug("router: value-shard rule matched ({}={}, viaBind={}) -> backend={}",
                            rule.columnName(), value, literal == null, backend);
                    return backend;
                }
            }
        }
        // Real, declarative per-table sharding (WARP_TABLE_SHARDS) -- unlike ShardRule below,
        // needs no schema-qualifier prefix in the query at all: the table's own bare name is
        // matched directly. A literal value for the table's own declared partition column routes
        // straight to the ONE shard that owns it; anything else (no such predicate -- a full-table
        // aggregate or a JOIN) falls through to the scatter-gather/federated-join path exactly like
        // ShardRule's own scatter trigger, except RoutingBackendExecutor resolves the shard SET for
        // this specific table from its own TableShardRule (ShardingStrategy#allBackends), not
        // necessarily the same set every other table shares.
        for (TableShardRule rule : tableShardRules) {
            if (!rule.tablePattern().matcher(sql).find()) {
                continue;
            }
            // An INSERT carries its shard key in the VALUES list, not in a predicate, so the predicate matcher below never sees it and the
            // statement used to fall through to the default backend: the row landed on a node that is not (or not only) a shard and no
            // keyed read ever found it again. Route it by its key, or refuse it with the reason.
            InsertShardKey.Result insert = InsertShardKey.analyze(statement.sqlText(), rule.tableName(), rule.column(), statement.bindParams(),
                    statement.sourceDialect());
            if (insert instanceof InsertShardKey.Routed routed) {
                rule = admitWrite(rule, routed.keyValues());
                java.util.Set<String> owners = new java.util.LinkedHashSet<>();
                for (String key : routed.keyValues()) {
                    String owner = rule.strategy().resolve(key);
                    if (owner == null) {
                        throw ErrorCatalog.sqlException("ERR_SHARD_INSERT_UNROUTABLE", rule.tableName(), rule.column(),
                                "no shard owns the value " + key);
                    }
                    owners.add(owner);
                }
                if (owners.size() == 1) {
                    String owner = owners.iterator().next();
                    log.debug("router: INSERT into sharded table {} ({}) routed to {}", rule.tableName(), rule.column(), owner);
                    return owner;
                }
                if (routed.split() != null) {
                    log.debug("router: INSERT into sharded table {} spans {} shards -> split per shard", rule.tableName(), owners.size());
                    return RoutingBackendExecutor.SCATTER_ALL;
                }
                throw ErrorCatalog.sqlException("ERR_SHARD_INSERT_SPANS_SHARDS", rule.tableName(), owners.size(), String.join(", ", owners));
            }
            if (insert instanceof InsertShardKey.Unroutable unroutable) {
                throw ErrorCatalog.sqlException("ERR_SHARD_INSERT_UNROUTABLE", rule.tableName(), rule.column(), unroutable.reason());
            }
            // UPDATE / DELETE: a plain conjunction with key = value goes to the one shard that owns it; anything that cannot be proven to
            // touch one shard runs on all of them (RoutingBackendExecutor#executeScatterGather); assigning the key itself is refused.
            WriteShardKey.Result write = WriteShardKey.analyze(sql, rule.tableName(), rule.column(), statement.bindParams());
            if (!(write instanceof WriteShardKey.NotApplicable)) {
                refuseCrossShardWriteReads(sql, rule);
            }
            if (write instanceof WriteShardKey.Keyed keyed) {
                rule = admitWrite(rule, java.util.List.of(keyed.keyValue()));
                String owner = rule.strategy().resolve(keyed.keyValue());
                return owner != null ? owner : RoutingBackendExecutor.SCATTER_ALL;
            }
            if (write instanceof WriteShardKey.Broadcast || write instanceof WriteShardKey.KeyChange) {
                rule = admitWrite(rule, null);
            }
            if (write instanceof WriteShardKey.Broadcast) {
                log.debug("router: write to sharded table {} without a usable {} predicate -> every shard", rule.tableName(), rule.column());
                return RoutingBackendExecutor.SCATTER_ALL;
            }
            if (write instanceof WriteShardKey.KeyChange change) {
                throw ErrorCatalog.sqlException("ERR_SHARD_KEY_UPDATE", rule.tableName(), change.column());
            }
            String literal = ValueShardLiteralMatcher.findLiteralValue(sql, rule.column());
            // Real prepared-statement traffic (JDBC PreparedStatement, psycopg2 parameterized
            // queries, any ORM) sends the shard key as a bind parameter, not a literal -- see
            // findBindValue's own javadoc for the gap this closes. Tried only when no literal
            // matched, so a client that DOES inline the value keeps taking the (marginally
            // cheaper, no bind-list scan) literal path unchanged.
            String shardValue = literal != null ? literal
                    : ValueShardLiteralMatcher.findBindValue(sql, rule.column(), statement.bindParams());
            if (shardValue != null) {
                String backend = rule.strategy().resolve(shardValue);
                if (backend != null) {
                    log.debug("router: table-shard rule matched (table={}, {}={}, viaBind={}) -> single-shard backend={}",
                            rule.tableName(), rule.column(), shardValue, literal == null, backend);
                    return backend;
                }
            }
            if (select) {
                if (rule.strategy() instanceof ShardingStrategy.SlotStrategy) {
                    ADMISSIONS.get().add(ReshardGate.INSTANCE.admitScatterRead(rule.tableName()));
                }
                log.debug("router: table-shard rule matched (table={}) with no routable {} value -> scatter-gather "
                        + "across this table's own shard set", rule.tableName(), rule.column());
                return RoutingBackendExecutor.SCATTER_ALL;
            }
        }
        if (select) {
            for (ShardRule rule : shardRules) {
                if (rule.schemaPattern().matcher(sql).find()) {
                    log.debug("router: shard rule matched -> scatter-gather");
                    return RoutingBackendExecutor.SCATTER_ALL;
                }
            }
        }
        return resolveUnambiguousDefault(statement);
    }

    /**
     * An UPDATE or DELETE runs on each shard on its own, so everything it reads (a join, {@code FROM}/{@code USING}, a subquery) is read
     * from that one shard. That is wrong when it reads another sharded table, or the same one a second time, because the rows it needs may
     * sit on a different shard. Other tables are assumed to be present in full on every shard (reference data), as they always had to be.
     */
    private void refuseCrossShardWriteReads(String sql, TableShardRule rule) throws SQLException {
        for (TableShardRule other : tableShardRules) {
            if (other != rule && relationMentions(sql, other.tableName()) > 0) {
                throw ErrorCatalog.sqlException("ERR_SHARD_WRITE_READS_SHARDED", rule.tableName(), other.tableName());
            }
        }
        // the write's own target is one mention; a second one is a self-join or a subquery over the same table
        if (relationMentions(sql, rule.tableName()) > 1) {
            throw ErrorCatalog.sqlException("ERR_SHARD_WRITE_READS_SHARDED", rule.tableName(), rule.tableName());
        }
    }

    /** How many times {@code table} appears where a relation is named: after UPDATE, FROM, JOIN, USING or a comma in a FROM list. */
    private static int relationMentions(String sql, String table) {
        String bare = table.contains(".") ? table.substring(table.lastIndexOf('.') + 1) : table;
        java.util.regex.Matcher m = Pattern.compile("(?i)(?:\\b(?:FROM|JOIN|USING|UPDATE)|,)\\s+(?:[\\w$]+\\.)*[\"`\\[]?"
                + Pattern.quote(bare) + "\\b").matcher(sql);
        int n = 0;
        while (m.find()) {
            n++;
        }
        return n;
    }

    /** No rule matched -- fall back in two steps, neither of which needs the caller (a protocol's
     * session handler) to pre-pin anything, so a configured router rule always takes precedence
     * over either fallback:
     * <ol>
     * <li>If this statement's {@link Statement#sourceDialect()} has a reserved native-mode default
     * name ({@link BackendRegistry#MYSQL_NATIVE_DEFAULT_NAME}/{@code MSSQL_NATIVE_DEFAULT_NAME}/
     * {@code ORACLE_NATIVE_DEFAULT_NAME}) AND that exact name is registered, use it. Matched BY
     * RESERVED NAME, not "the sole backend of a matching dialect" -- deliberately: an operator can
     * separately register OTHER real Oracle/MySQL/SQL Server backends under arbitrary names via
     * {@code WARP_BACKENDS} purely for router-rule-driven sharding (reachable via pgwire with
     * dialect translation, per {@code ShardingAcrossBackendEnginesIntegrationTest}), while a
     * DIFFERENT protocol still runs in its own default/translating mode -- matching on dialect
     * alone would make an unrelated same-dialect shard look identical to that protocol's own
     * would-be native default and silently hijack its untranslated routing with no rule and no
     * operator intent behind it. See {@link BackendRegistry}'s own javadoc on these constants.</li>
     * <li>Otherwise, fall back to the registered {@link BackendRegistry#DEFAULT_BACKEND_NAME}
     * target if one exists -- the same Postgres backend every dialect has always translated into
     * by default.</li>
     * </ol> */
    private String resolveUnambiguousDefault(Statement statement) {
        // Connect-time routing to a backend SET: the fallback is the set's own default backend
        // (see BackendScope#defaultBackend), never the global "default" when that isn't a member.
        if (statement.backendScope() != null && statement.backendScope().defaultBackend() != null) {
            return statement.backendScope().defaultBackend();
        }
        if (backendRegistry == null) {
            return null;
        }
        String reservedName = switch (statement.sourceDialect()) {
            case MYSQL -> BackendRegistry.MYSQL_NATIVE_DEFAULT_NAME;
            case SQL_SERVER -> BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME;
            case ORACLE -> BackendRegistry.ORACLE_NATIVE_DEFAULT_NAME;
            default -> null;
        };
        if (reservedName != null) {
            BackendTarget reserved = backendRegistry.get(reservedName);
            if (reserved != null) {
                log.debug("router: no rule matched, falling back to this protocol's own native-mode default '{}'",
                        reserved.name());
                return reserved.name();
            }
        }
        BackendTarget defaultTarget = backendRegistry.get(BackendRegistry.DEFAULT_BACKEND_NAME);
        if (defaultTarget != null) {
            log.debug("router: no rule matched (and no native-mode default registered) -- falling back to '{}'",
                    defaultTarget.name());
            return defaultTarget.name();
        }
        return null;
    }

    private static String classifyWorkload(String sql) {
        return switch (firstWord(sql)) {
            case "SELECT" -> "query";
            case "INSERT", "UPDATE", "DELETE", "MERGE" -> "write";
            case "COMMIT", "ROLLBACK" -> "txn";
            case "CREATE", "ALTER", "DROP", "TRUNCATE" -> "ddl";
            default -> "other";
        };
    }

    private static String firstWord(String sql) {
        String trimmed = sql.strip();
        int end = 0;
        while (end < trimmed.length() && !Character.isWhitespace(trimmed.charAt(end))) {
            end++;
        }
        return trimmed.substring(0, end).toUpperCase(Locale.ROOT);
    }
}
