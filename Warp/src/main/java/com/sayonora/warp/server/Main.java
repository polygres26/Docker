package com.sayonora.warp.server;

import com.sayonora.warp.capture.WorkloadCaptureStage;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.cluster.CacheStage;
import com.sayonora.warp.cluster.WarpCluster;
import com.sayonora.warp.config.ConfigStore;
import com.sayonora.warp.config.WarpConfig;
import com.sayonora.warp.config.TranslationCacheStore;
import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.BackendTarget;
import com.sayonora.warp.core.DialectTranslationStage;
import com.sayonora.warp.core.FirewallStage;
import com.sayonora.warp.core.PipelineStage;
import com.sayonora.warp.core.QosControlStage;
import com.sayonora.warp.core.RollupStage;
import com.sayonora.warp.core.RouterStage;
import com.sayonora.warp.core.SchemaFederationStage;
import com.sayonora.warp.core.StatsCollectorStage;
import com.sayonora.warp.dynamowire.DynamoWireServer;
import com.sayonora.warp.grpc.WarpGrpcServer;
import com.sayonora.warp.http.admin.MetricsServer;
import com.sayonora.warp.mongowire.MongoWireSessionHandler;
import com.sayonora.warp.mssqlwire.session.MssqlWireSessionHandler;
import com.sayonora.warp.mywire.MySqlWireSessionHandler;
import com.sayonora.warp.orawire.session.SessionHandler;
import com.sayonora.warp.pgwire.PgBackendPool;
import com.sayonora.warp.pgwire.PgWireSessionHandler;
import com.sayonora.warp.rollup.RollupConfig;
import com.sayonora.warp.rollup.RollupDefinition;
import com.sayonora.warp.rollup.RollupRefreshJob;
import com.sayonora.warp.rollup.RollupStore;
import com.sayonora.warp.telemetry.WarpTelemetry;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class Main {

    private static final Logger log = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        ServerOptions options = ServerOptions.parse(args);

        // a malformed encryption key, or a missing one under WARP_REQUIRE_ENCRYPTION_KEY=true, stops Warp here, before it writes a secret
        com.sayonora.warp.secrets.FieldCipher.validateAtStartup();
        ConfigStore configStore = new ConfigStore(options);
        configStore.ensureSchema();
        com.sayonora.warp.config.NodeRegistry.ensureSchema(options);

        // License-tier instance cap -- checked here, before ANYTHING else starts (no config
        // bootstrap, no backend registry, no accept loop), since a Developer-tier install already
        // at its instance cap should refuse to come up at all, not partially start and then reject
        // connections. Counts every OTHER currently-live instance via the same warp_nodes
        // table NodeRegistry.start() will begin heartbeating into further down -- this instance's
        // own row doesn't exist yet, so +1 for itself is exact, not an estimate.
        com.sayonora.warp.license.License license = com.sayonora.warp.license.License.current();
        if (license.tier() == com.sayonora.warp.license.LicenseTier.DEVELOPER) {
            int liveElsewhere = com.sayonora.warp.config.NodeRegistry.countLive(options);
            int max = license.maxInstances();
            if (liveElsewhere + 1 > max) {
                log.error("license: refusing to start -- Developer edition is capped at {} Warp "
                        + "instance(s), and {} are already live (this would be number {}). Stop one of "
                        + "the running instances, or set WARP_LICENSE_KEY to an Enterprise license, "
                        + "which has no instance limit. See the Pricing section of the docs.",
                        max, liveElsewhere, liveElsewhere + 1);
                System.exit(1);
                return;
            }
            log.info("license: Developer edition -- {} of {} instance slot(s) now in use, capped at "
                    + "{} concurrent connections/instance and {} Postgres backend(s). Free forever; "
                    + "not licensed for commercial production use. See the Pricing section of the docs.",
                    liveElsewhere + 1, max, license.maxConnectionsPerInstance(), license.maxBackends());
        } else {
            log.info("license: Enterprise edition verified for '{}'{} -- no Developer-tier limits apply",
                    license.licensedTo(), license.expiresAt() == null ? " (perpetual)" : " (expires " + license.expiresAt() + ")");
        }
        // Built-in ACME (Let's Encrypt): must run before any HTTPS listener resolves its TLS material. Never throws;
        // a bad configuration logs "ACME is NOT enabled: <reason>" and Warp continues.
        com.sayonora.warp.tls.acme.AcmeService.start(options, System.getenv());
        ConfigStore.Version initialVersion = configStore.readLatest().orElse(null);
        if (initialVersion == null) {
            
            WarpConfig bootstrapDefault = WarpConfig.fromEnvDefaults();
            long version = configStore.write(bootstrapDefault);
            initialVersion = new ConfigStore.Version(version, bootstrapDefault, java.time.Instant.now());
            log.info("config: warp_config was empty -- published version {} from today's env-var defaults", version);
        } else {
            log.info("config: starting from warp_config version {} (created {})",
                    initialVersion.version(), initialVersion.createdAt());
        }
        java.util.concurrent.atomic.AtomicReference<ConfigStore.Version> currentConfigVersion =
                new java.util.concurrent.atomic.AtomicReference<>(initialVersion);
        WarpConfig config = initialVersion.payload();

        BackendTarget defaultBackendTarget = new BackendTarget(BackendRegistry.DEFAULT_BACKEND_NAME,
                "jdbc:postgresql://" + options.pgHost() + ":" + options.pgPort() + "/" + options.pgDatabase(),
                options.pgUser(), options.pgPassword(), options);

        // Native-backend-mode targets: one named BackendTarget per protocol actually running in
        // native mode, so the shared pipeline (FirewallStage/QosControlStage/RouterStage/
        // CacheStage -- all dialect-agnostic already) can run against these statements instead of
        // the previous JdbcBackendExecutor-direct bypass. DialectTranslationStage already no-ops
        // when a Statement's sourceDialect equals its resolved BackendTarget's dialect() (sniffed
        // from the jdbc:mysql:/jdbc:sqlserver: URL prefix below), which is exactly the same-dialect
        // case each protocol's own native-mode session handler pins its statements to (see
        // MySqlWireSessionHandler/MssqlWireSessionHandler). orawire's own native mode isn't wired
        // in here yet -- it still bypasses SQL parsing entirely via NativeSessionRelay, a separate,
        // larger lift tracked on its own.
        // Deliberately the 4-arg BackendTarget constructor (no failoverOptions) -- passing
        // `options` as failoverOptions (as defaultBackendTarget above does) makes BackendTarget#
        // borrow() short-circuit straight to PgConnections.open(failoverOptions), ignoring this
        // target's own jdbcUrl/user/password entirely and reconnecting to POSTGRES regardless.
        // Confirmed live as a real bug while building this: with failoverOptions set, every native-
        // mode query silently ran against Postgres and failed with a Postgres "relation does not
        // exist" mapped through DialectErrorMessages into a SQL-Server-flavored "Invalid object
        // name" -- misleadingly looking like a real SQL Server response while never having reached
        // the real backend at all. These targets have no failover backend of their own; a plain
        // pooled connection via BackendConnectionPools (the same path MssqlBackendConnections/
        // MySqlBackendConnections already used) is exactly right.
        Map<String, BackendTarget> nativeBackendTargets = new LinkedHashMap<>();
        if (options.mywireNativeBackend()) {
            nativeBackendTargets.put(BackendRegistry.MYSQL_NATIVE_DEFAULT_NAME, new BackendTarget(
                    BackendRegistry.MYSQL_NATIVE_DEFAULT_NAME,
                    com.sayonora.warp.mywire.MySqlBackendConnections.jdbcUrl(options),
                    options.mysqlUser(), options.mysqlPassword()));
        }
        if (options.mssqlwireNativeBackend()) {
            nativeBackendTargets.put(BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME, new BackendTarget(
                    BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME,
                    com.sayonora.warp.mssqlwire.MssqlBackendConnections.jdbcUrl(options),
                    options.mssqlUser(), options.mssqlPassword()));
        }
        // Dual-port mode's OWN target, under a DIFFERENT reserved name than the block above --
        // see BackendRegistry#MYSQL_NATIVE_DUAL_PORT_NAME/MSSQL_NATIVE_DUAL_PORT_NAME's own
        // javadoc for why: registering it under the SAME name RouterStage's dialect-based fallback
        // already treats as "this protocol's own native default" would make that fallback
        // ambiguously hijack the TRANSLATED listener's OWN statements too (both listeners' sessions
        // build the identical SourceDialect-tagged Statement) -- a real bug, found live, that
        // silently misrouted an ordinary translated-mode CREATE TABLE straight to the real native
        // backend instead of Postgres. Registered independent of the global toggle above --
        // dual-port mode is opt-in via its own port var, unrelated to WARP_MYWIRE_BACKEND/
        // WARP_MSSQLWIRE_BACKEND.
        if (options.mywireNativeListenPort() != 0) {
            nativeBackendTargets.put(BackendRegistry.MYSQL_NATIVE_DUAL_PORT_NAME, new BackendTarget(
                    BackendRegistry.MYSQL_NATIVE_DUAL_PORT_NAME,
                    com.sayonora.warp.mywire.MySqlBackendConnections.jdbcUrl(options),
                    options.mysqlUser(), options.mysqlPassword()));
        }
        if (options.mssqlwireNativeListenPort() != 0) {
            nativeBackendTargets.put(BackendRegistry.MSSQL_NATIVE_DUAL_PORT_NAME, new BackendTarget(
                    BackendRegistry.MSSQL_NATIVE_DUAL_PORT_NAME,
                    com.sayonora.warp.mssqlwire.MssqlBackendConnections.jdbcUrl(options),
                    options.mssqlUser(), options.mssqlPassword()));
        }
        // The MCP gateway's own native-backend-mode target (WARP_MCP_BACKEND=oracle|mysql|
        // sqlserver) -- see BackendRegistry#MCP_NATIVE_DEFAULT_NAME's javadoc. The URL comes from
        // the SAME jdbcUrl(...) helper WarpMcpServer#openBackendConnection opens through, so the
        // registered target and the directly-opened connection share one HikariCP pool
        // (BackendConnectionPools.poolKeyFor is url+user) and can never drift apart.
        switch (options.mcpBackendMode()) {
            case ORACLE -> nativeBackendTargets.put(BackendRegistry.MCP_NATIVE_DEFAULT_NAME, new BackendTarget(
                    BackendRegistry.MCP_NATIVE_DEFAULT_NAME,
                    com.sayonora.warp.mcp.OracleJdbcConnections.jdbcUrl(options),
                    options.oracleUser(), options.oraclePassword()));
            case MYSQL -> nativeBackendTargets.put(BackendRegistry.MCP_NATIVE_DEFAULT_NAME, new BackendTarget(
                    BackendRegistry.MCP_NATIVE_DEFAULT_NAME,
                    com.sayonora.warp.mywire.MySqlBackendConnections.jdbcUrl(options),
                    options.mysqlUser(), options.mysqlPassword()));
            case SQLSERVER -> nativeBackendTargets.put(BackendRegistry.MCP_NATIVE_DEFAULT_NAME, new BackendTarget(
                    BackendRegistry.MCP_NATIVE_DEFAULT_NAME,
                    com.sayonora.warp.mssqlwire.MssqlBackendConnections.jdbcUrl(options),
                    options.mssqlUser(), options.mssqlPassword()));
            case POSTGRES -> {
                // nothing registered: MCP runs unpinned against the default Postgres target
            }
        }
        BackendRegistry backendRegistry = BackendRegistry.fromConfig(
                config.backends(), config.shardBackends(), config.backendSets(), config.backendGroups(),
                defaultBackendTarget, nativeBackendTargets);
        backendRegistry.applyDescriptions(config.backendDescriptions(), config.backendGroupDescriptions());
        backendRegistry.applyStoreConfig(config.backendStores(), config.backendSetNames());
        backendRegistry.applyStoreFrontendSets(config.storeFrontendSets());
        backendRegistry.connectionRouter().load(config.connectionRoutes());
        // schema of every store enabled on a Postgres backend, before any frontend starts serving
        com.sayonora.warp.core.StoreBootstrap.ensureAll(backendRegistry);
        logSchemaDiscoveryConflicts(backendRegistry);
        // Lag sampling for read replicas configured on any backend (5th WARP_BACKENDS field); a no-op
        // loop when none are configured, and disabled by WARP_REPLICA_LAG_CHECK_SECONDS=0.
        backendRegistry.replicaRouter().start();
        // Reader endpoints for the raw-byte relay modes, which cannot route per statement: a port whose connections go to a replica.
        for (Object[] relay : new Object[][] {{"oracle", "WARP_ORACLE_RELAY", 1521}, {"mysql", "WARP_MYWIRE_RELAY", 3306},
                {"mssql", "WARP_MSSQLWIRE_RELAY", 1433}}) {
            String readPort = System.getenv(relay[1] + "_READ_PORT");
            String readBackend = System.getenv(relay[1] + "_BACKEND");
            if (readPort == null || readPort.isBlank()) {
                continue;
            }
            try {
                if (readBackend == null || readBackend.isBlank()) {
                    throw new IllegalArgumentException(relay[1] + "_BACKEND must name the backend whose replicas serve the reader port");
                }
                new com.sayonora.warp.core.RelayReaderEndpoint((String) relay[0], Integer.parseInt(readPort.trim()), readBackend.trim(),
                        backendRegistry, (Integer) relay[2], !"refuse".equalsIgnoreCase(System.getenv("WARP_RELAY_READER_FALLBACK"))).start();
            } catch (Exception e) {
                log.error("relay reader endpoint for {} not started: {}", relay[0], e.toString());
            }
        }

        // Closes the gap flagged by a competitive comparison against ShardingSphere: a coordinator
        // crash between an XA transaction's commit decision and every branch actually applying it
        // used to leave that branch prepared (holding locks) at its backend forever. Run before any
        // client connection is accepted, not lazily on first use -- an in-doubt branch has already
        // been holding locks since before this restart, so there's no reason to wait.
        com.sayonora.warp.xa.XaRecoveryLog xaRecoveryLog = new com.sayonora.warp.xa.XaRecoveryLog(options);
        xaRecoveryLog.ensureSchema();
        com.sayonora.warp.xa.XaRecovery.recover(xaRecoveryLog, backendRegistry);

        // Unplanned-failure half of the switchover design (see BackendHealthChecker's javadoc);
        // WARP_BACKEND_HEALTH_CHECK_SECONDS=0 (or a negative value) opts out entirely --
        // there's no forced-on default for something that adds a background connection attempt
        // against every configured backend on a timer.
        long healthCheckSeconds = parseLongEnv("WARP_BACKEND_HEALTH_CHECK_SECONDS", 15);
        if (healthCheckSeconds > 0 && !backendRegistry.isEmpty()) {
            // "Acceptable data loss" for an unplanned failover -- see BackendHealthChecker's
            // javadoc on maxAcceptableFailoverLagSeconds. Unset (null) means no lag check at all,
            // same behavior as before this existed.
            String maxLagRaw = System.getenv("WARP_FAILOVER_MAX_LAG_SECONDS");
            Double maxLagSeconds = (maxLagRaw == null || maxLagRaw.isBlank()) ? null : Double.valueOf(maxLagRaw);
            new com.sayonora.warp.core.BackendHealthChecker(backendRegistry, healthCheckSeconds, maxLagSeconds).start();
        }

        WarpTelemetry telemetry = WarpTelemetry.fromEnv();
        if (telemetry != null) {
            log.info("OTel export enabled (WARP_OTEL_ENDPOINT); set WARP_OTEL_ENDPOINT=disabled to turn off");
        }
        // Admin-persisted overrides (PATCH /api/observability) apply on top of whatever env-var
        // state was just resolved above -- an admin's prior "pause OTLP export"/"disable
        // Prometheus scrape" choice survives a restart, same as every other warp_config field.
        com.sayonora.warp.telemetry.ObservabilityToggles.apply(
                config.otlpExportOverride(), config.prometheusScrapeOverride());

        String qosRate = config.qosRatePerSec();
        String qosBurst = config.qosBurst();
        String qosMaxWait = config.qosMaxWaitMs();
        String qosClassLimits = config.qosClassLimits();
        String qosPoolWaitThreshold = config.qosPoolWaitThreshold();
        QosControlStage qosStage = QosControlStage.fromConfig(
                qosRate, qosBurst, qosMaxWait, qosClassLimits, qosPoolWaitThreshold, telemetry);
        log.info("QoS admission control: rate={}/s burst={} maxWaitMs={} (from warp_config version {}; "
                        + "production-shaped starting point: rate=200 burst=400)",
                qosRate, qosBurst, qosMaxWait == null ? "0" : qosMaxWait, initialVersion.version());

        WarpCluster cluster = WarpCluster.fromEnv();
        String cacheTables = config.cacheTables();
        String cacheTtlMs = config.cacheTtlMs();

        boolean dynamoCacheEnabled = !"false".equalsIgnoreCase(
                System.getenv().getOrDefault("WARP_DYNAMOWIRE_CACHE_ENABLED", "true"));
        String dynamoCacheTtlMs = System.getenv("WARP_DYNAMOWIRE_CACHE_TTL_MS");
        boolean mongoCacheEnabled = !"false".equalsIgnoreCase(
                System.getenv().getOrDefault("WARP_MONGOWIRE_CACHE_ENABLED", "true"));
        String mongoCacheTtlMs = System.getenv("WARP_MONGOWIRE_CACHE_TTL_MS");

        boolean needsLocalIgniteForKvCache = dynamoCacheEnabled || mongoCacheEnabled
                || (cacheTables != null && !cacheTables.isBlank());
        WarpCluster cacheCluster = cluster.enabled() ? cluster
                : (needsLocalIgniteForKvCache ? startLocalCacheCluster() : cluster);
        // Parsed whether or not the cache is on: a setting that cannot be read should be reported now,
        // not the day somebody turns caching on.
        com.sayonora.warp.cluster.ProcedureTables procedureTables = com.sayonora.warp.cluster.ProcedureTables
                .parse(System.getenv("WARP_CACHE_PROCEDURE_TABLES"));
        CacheStage cacheStage = CacheStage.fromConfigOrNull(cacheCluster, cacheTables, cacheTtlMs);
        if (cacheStage != null) {
            cacheStage.setProcedureTables(procedureTables);
            // Both default to off: see CacheStage's own comments on why each is the safe setting.
            cacheStage.setShareAcrossUsers("true".equalsIgnoreCase(System.getenv("WARP_CACHE_SHARE_ACROSS_USERS")));
            cacheStage.setShareAcrossProtocols("true".equalsIgnoreCase(System.getenv("WARP_CACHE_SHARE_ACROSS_PROTOCOLS")));
            cacheStage.setReadsInTransactions("true".equalsIgnoreCase(System.getenv("WARP_CACHE_READS_IN_TRANSACTIONS")));
            log.info("result cache enabled: tables=[{}] ttlMs={}", cacheTables,
                    cacheTtlMs == null ? "30000" : cacheTtlMs);
        } else {
            log.info("result cache disabled (set WARP_CACHE_TABLES to enable)");
        }
        if (cacheStage != null) {
            // Real, any-column-name primary-key row-cache precision for ORDINARY tables -- the
            // generalization of dynamowire/mongowire's own fixed-shape row cache to any table any
            // backend serves through the shared pipeline (translated mode against any backend, or
            // a same-dialect native-pinned target -- see PrimaryKeyCatalog's own javadoc for the
            // one architectural exception, orawire's true native NativeSessionRelay bypass, which
            // this can never reach). Runs once here (startup) and again on a config reload that
            // changes WARP_CACHE_TABLES (see the reload callback below) -- real JDBC metadata
            // queries against every registered backend, so it never runs per-request.
            java.util.Map<String, java.util.List<String>> primaryKeys =
                    com.sayonora.warp.cluster.PrimaryKeyCatalog.discover(backendRegistry,
                            java.util.Arrays.asList((cacheTables == null ? "" : cacheTables).split(",")));
            cacheStage.setPrimaryKeyCatalog(primaryKeys);
            log.info("generic primary-key row cache: {} of the cached table(s) have a discoverable real PK: {}",
                    primaryKeys.size(), primaryKeys.keySet());
        }

        // One shared, cross-protocol RowCache (see its own javadoc) for BOTH dynamowire's GetItem
        // and mongowire's exact-_id find -- previously two separate cache instances (DynamoCache/
        // MongoCache), each invisible to the other and to SQL. Now a single Ignite cache region:
        // dynamowire's PutItem/GetItem, mongowire's insertOne/find, and CacheStage's own SQL-side
        // row-cache fast path (wired below, once each protocol's own table-lookup exists) all
        // read/write the exact same entries for the same underlying row.
        //
        // Only one TTL now, not two: WARP_DYNAMOWIRE_CACHE_TTL_MS wins when set (falling back
        // to WARP_MONGOWIRE_CACHE_TTL_MS if only that one is), since they'd otherwise disagree
        // about the TTL of entries in the one cache region they share -- a real, disclosed
        // narrowing versus the old two-independent-TTLs behavior, not a silent one.
        com.sayonora.warp.cluster.RowCache rowCache = (dynamoCacheEnabled || mongoCacheEnabled)
                ? com.sayonora.warp.cluster.RowCache.create(cacheCluster,
                        dynamoCacheTtlMs != null ? dynamoCacheTtlMs : mongoCacheTtlMs)
                : null;
        log.info("dynamowire GetItem cache: {} (WARP_DYNAMOWIRE_CACHE_ENABLED, default on; "
                        + "exact-key GetItem only, not Query/Scan; shared with a matching SQL "
                        + "SELECT-by-primary-key via pgwire/mywire/mssqlwire/orawire, and with "
                        + "mongowire's own exact-_id find on the same underlying table) ttlMs={}",
                dynamoCacheEnabled ? "enabled" : "disabled", dynamoCacheTtlMs == null ? "30000" : dynamoCacheTtlMs);
        com.sayonora.warp.cluster.RowCache dynamoCache = dynamoCacheEnabled ? rowCache : null;

        log.info("mongowire find cache: {} (WARP_MONGOWIRE_CACHE_ENABLED, default on; "
                        + "exact-_id find only, not filtered find; shared with a matching SQL "
                        + "SELECT-by-id via pgwire/mywire/mssqlwire/orawire, and with dynamowire's "
                        + "own GetItem on the same underlying table) ttlMs={}",
                mongoCacheEnabled ? "enabled" : "disabled", mongoCacheTtlMs == null ? "30000" : mongoCacheTtlMs);
        com.sayonora.warp.cluster.RowCache mongoCache = mongoCacheEnabled ? rowCache : null;

        String rollupYaml = config.rollupDefinitionsYaml();
        if (rollupYaml == null || rollupYaml.isBlank()) {
            String rollupDefinitionsFile = System.getenv("WARP_ROLLUP_DEFINITIONS_FILE");
            if (rollupDefinitionsFile != null && !rollupDefinitionsFile.isBlank()) {
                rollupYaml = Files.readString(Path.of(rollupDefinitionsFile));
            }
        }
        List<RollupDefinition> initialRollupDefinitions = RollupConfig.parse(rollupYaml);
        RollupStore rollupStore = new RollupStore(initialRollupDefinitions);
        RollupRefreshJob rollupRefreshJob = new RollupRefreshJob(backendRegistry, rollupStore);
        
        for (RollupDefinition def : initialRollupDefinitions) {
            try {
                rollupRefreshJob.refreshNow(def);
                log.info("rollup: \"{}\" materialized at startup (table {})", def.name(), def.rollupTableName());
            } catch (Exception e) {
                log.warn("rollup: startup materialization failed for \"{}\", it will stay stale until its "
                        + "next scheduled refresh ({})", def.name(), e.toString());
            }
        }
        rollupRefreshJob.scheduleAll();
        RollupStage rollupStage = new RollupStage(rollupStore, backendRegistry);
        log.info("rollup acceleration: {} definition(s) from warp_config version {}",
                initialRollupDefinitions.size(), initialVersion.version());

        // One SqlMetricsCollector for the whole process -- shared with DynamoWireServer and the
        // mongowire session loop below (see StatsCollectorStage's javadoc for why those two feed
        // it directly at their own dispatch point instead of going through this stage's handle()
        // like the SQL wire protocols do) so the traffic dashboard and every metrics export path
        // reflect all six wire protocols, not just the four that share the pipeline.
        com.sayonora.warp.core.SqlMetricsCollector sqlMetrics = new com.sayonora.warp.core.SqlMetricsCollector();
        // A/B routing (real cloud vs local emulation) for the AWS-family frontends; hot-reloaded from the control plane
        com.sayonora.warp.ab.AbRouting.init(options, sqlMetrics);
        if (cacheStage != null) {
            cacheStage.setSqlMetrics(sqlMetrics);
        }
        StatsCollectorStage statsStage = new StatsCollectorStage(telemetry, sqlMetrics);
        if (telemetry != null) {
            telemetry.attachSqlMetrics(statsStage::sqlMetricsSnapshot);
        }

        List<PipelineStage> stages = new ArrayList<>();

        // Constructed here (before MetricsServer, which reads it for GET /api/audit, and before
        // AccessControlStage below, which records row-filter/column-mask decisions into it) so the
        // same instance is shared with every session handler that records into it -- pgwire/
        // mssqlwire's DB_LOGIN_SUCCEEDED/DB_LOGIN_FAILED events included. Without
        // WARP_AUDIT_LOG_FILE/WARP_AUDIT_LOG_DB configured, events still land in the in-memory ring
        // (readable via /api/audit) but aren't durable across a restart.
        com.sayonora.warp.audit.AuditLog auditLog = com.sayonora.warp.audit.AuditLog.fromEnv();

        // Follow-mode failover for backends with read replicas: repoints a backend at the node that
        // the database's own HA tooling has made writable. A no-op loop when no backend has replicas
        // (and WARP_FAILOVER_PROBE_SECONDS=0 turns it off). See FailoverMonitor's javadoc.
        com.sayonora.warp.core.FailoverMonitor failoverMonitor = new com.sayonora.warp.core.FailoverMonitor(
                backendRegistry, new com.sayonora.warp.config.BackendFailoverPersister(configStore, backendRegistry),
                auditLog);
        java.util.concurrent.atomic.AtomicReference<com.sayonora.warp.core.FailoverCoordination> coordinationRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        try {
            com.sayonora.warp.config.PgFailoverCoordination failoverCoordination =
                    new com.sayonora.warp.config.PgFailoverCoordination(options);
            failoverCoordination.ensureSchema();
            coordinationRef.set(failoverCoordination);
            failoverMonitor.withPromoteHooks(com.sayonora.warp.core.FailoverMonitor.defaultHooks(failoverCoordination));
        } catch (Exception e) {
            log.warn("failover: promote mode unavailable (could not prepare the lease tables in the config "
                    + "database: {}) -- backends set to promote will be monitored but never promoted", e.toString());
        }
        // Before it freezes a node as a "stale second writer", an instance confirms against the shared config that its own idea of the
        // primary is current (another instance may have just switched the backend and this one not have reloaded yet).
        failoverMonitor.withPrimaryView(backend -> configStore.readLatest().map(com.sayonora.warp.config.ConfigStore.Version::payload)
                .map(c -> {
                    var b = com.sayonora.warp.core.BackendSetModel.from(c, null).backend(backend);
                    return b == null ? null : b.url();
                }).orElse(null));
        backendRegistry.setFailoverMonitor(failoverMonitor);
        com.sayonora.warp.core.WriteFence writeFence = com.sayonora.warp.core.WriteFence.fromEnv(
                new com.sayonora.warp.core.WriteFence.Source() {
                    public long latestVersion() throws Exception {
                        return configStore.latestVersion();
                    }

                    public long appliedVersion() {
                        return configStore.appliedVersion();
                    }

                    public void catchUp() {
                        configStore.catchUpNow();
                    }
                });
        if (writeFence != null) {
            backendRegistry.setWriteFence(writeFence);
            writeFence.start();
            log.info("write fence on: writes are refused unless this instance has applied the newest config version");
        }
        failoverMonitor.start();

        com.sayonora.warp.config.FirewallRuleStore firewallRuleStore = new com.sayonora.warp.config.FirewallRuleStore(options);
        firewallRuleStore.ensureSchema();
        List<FirewallStage.Rule> initialFirewallRules;
        try {
            initialFirewallRules = firewallRuleStore.readRules();
        } catch (Exception e) {
            log.warn("firewall: failed to read initial rules from warp_firewall_rules, starting with zero "
                    + "rules (default ALLOW) until the next successful read: {}", e.getMessage());
            initialFirewallRules = List.of();
        }
        FirewallStage firewallStage = new FirewallStage(initialFirewallRules);
        firewallRuleStore.listen(firewallStage::reloadRules);
        log.info("firewall: {} rule(s) loaded from warp_firewall_rules", initialFirewallRules.size());
        stages.add(firewallStage);
        // warp_invalidate(...) and warp:invalidate comments, read from the statement as the client sent
        // it -- before anything can rewrite it.
        stages.add(new com.sayonora.warp.cluster.CacheDirectiveStage(cacheStage));

        // Row-filter/column-masking SQL rewrite -- real, tested engine (AccessPolicy/
        // AccessControlStage), previously wired up only in integration tests with no config/admin/UI
        // authoring surface. Placed right after the firewall (allow/deny is decided first) and,
        // critically, BEFORE cacheStage below: a row filter or column mask changes the SQL text, so
        // it must be part of what gets cached under -- two callers with different AccessContexts
        // must never share one cache entry for the same nominal query.
        com.sayonora.warp.core.access.AccessPolicy initialAccessPolicy;
        try {
            initialAccessPolicy = config.accessPolicy() == null || config.accessPolicy().isBlank()
                    ? com.sayonora.warp.core.access.AccessPolicy.EMPTY
                    : com.sayonora.warp.core.access.AccessPolicyYamlConfig.parse(config.accessPolicy());
        } catch (IllegalArgumentException e) {
            log.warn("access-control: warp_config's accessPolicy failed to parse ({}) -- starting with "
                    + "no policy (fail-open on config, not fail-closed on queries) until a valid "
                    + "PUT /api/config accessPolicy lands", e.getMessage());
            initialAccessPolicy = com.sayonora.warp.core.access.AccessPolicy.EMPTY;
        }
        com.sayonora.warp.core.AccessControlStage accessControlStage =
                new com.sayonora.warp.core.AccessControlStage(initialAccessPolicy, auditLog);
        log.info("access control: {} column grant(s), {} row filter(s) loaded",
                initialAccessPolicy.columnGrants().size(), initialAccessPolicy.rowFilters().size());
        stages.add(accessControlStage);

        boolean captureEnabled = "true".equalsIgnoreCase(
                System.getenv().getOrDefault("WARP_CAPTURE_ENABLED", "false"));
        int captureBufferSize = parseIntEnv("WARP_CAPTURE_BUFFER_SIZE", 20_000);
        com.sayonora.warp.capture.WorkloadCaptureBuffer captureBuffer = captureEnabled
                ? new com.sayonora.warp.capture.WorkloadCaptureBuffer(java.util.UUID.randomUUID().toString(), captureBufferSize)
                : null;
        if (captureBuffer != null) {
            stages.add(new WorkloadCaptureStage(captureBuffer));
        }
        log.info("workload capture: {} (set WARP_CAPTURE_ENABLED=true to record every statement, in "
                + "arrival order, to an in-memory ring buffer of {} entries, readable via GET /api/capture "
                + "and merged across every live instance by WorkloadReplayer)",
                captureEnabled ? "enabled" : "disabled", captureBufferSize);

        RouterStage routerStage = RouterStage.fromConfig(
                config.routerSchemaRules(),
                config.routerPredicateRules(),
                config.routerValueShardRules(),
                config.routerShardTables(),
                config.routerTableShards(),
                backendRegistry);
        log.info("router: {} schema rule(s), {} predicate rule(s), {} value-shard rule(s) "
                        + "({} bind-param-indexed, {} literal-column), {} shard-table rule(s), "
                        + "{} declarative table-shard rule(s)",
                routerStage.schemaRules().size(), routerStage.predicateRules().size(),
                routerStage.valueShardRules().size() + routerStage.valueShardColumnRules().size(),
                routerStage.valueShardRules().size(), routerStage.valueShardColumnRules().size(),
                routerStage.shardRules().size(), routerStage.tableShardRules().size());
        // Real row-count statistics + plan history for BOTH federation stages (ShardJoinExecutor,
        // reached later via RoutingBackendExecutor, and schemaFederationStage right below) -- one
        // shared StatisticsStore/SqlPlanStore instance for the whole process, set onto routerStage
        // (always present) so RouterStage.statisticsStoreIn/planStoreIn can hand the same instances
        // to every protocol's own RoutingBackendExecutor. See StatisticsStore/SqlPlanStore/
        // StatisticsScheduler's own javadoc for why each is scoped the way it is.
        // `cluster` (real multi-instance clustering only, WARP_CLUSTER_ENABLED=true) -- not
        // `cacheCluster`, which also activates for the default single-node cache-only Ignite grid:
        // a "unified view across instances" only has meaning with genuine cross-instance clustering.
        long federationStatsTtlMillis = com.sayonora.warp.core.StatisticsStore.ttlFromEnvOrDefaultPublic();
        com.sayonora.warp.core.StatisticsStore federationStatisticsStore =
                new com.sayonora.warp.core.StatisticsStore(cluster, federationStatsTtlMillis);
        com.sayonora.warp.core.SqlPlanStore federationPlanStore =
                com.sayonora.warp.core.SqlPlanStore.fromConfig(System.getenv("WARP_FEDERATION_PLAN_HISTORY"), cluster);
        routerStage.setFederationSupport(federationStatisticsStore, federationPlanStore);
        com.sayonora.warp.core.StatisticsScheduler statisticsScheduler = com.sayonora.warp.core.StatisticsScheduler
                .startIfConfigured(backendRegistry, routerStage.shardRules(), routerStage.schemaRules(), federationStatisticsStore);
        log.info("federation plan history: {} (set WARP_FEDERATION_PLAN_HISTORY=<capacity> to enable, "
                + "0/unset disables; statistics collection: {})",
                federationPlanStore == null ? "disabled" : "enabled",
                statisticsScheduler == null ? "on-demand only (set WARP_STATS_REFRESH_INTERVAL_MINUTES for a background refresh)"
                        : "background refresh enabled");

        // Real native RLS/VPD session-context propagation into federated backend connections --
        // WARP_ACCESS_NATIVE_RLS_DIALECTS is a comma list (not that reference implementation's single
        // boolean this was ported from), since Warp's own federation already spans 3+ simultaneous
        // backend dialects in one statement (the star/chain parallel-join engine), unlike the
        // single-boolean design's implicit 2-dialect assumption. Empty/unset means every existing
        // deployment sees zero behavior change -- SchemaFederationStage/SchemaAutoDiscoveryStage's
        // own nativeRlsInitializers map defaults to empty regardless of this.
        Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers =
                new java.util.LinkedHashMap<>();
        String nativeRlsDialectsSpec = System.getenv("WARP_ACCESS_NATIVE_RLS_DIALECTS");
        if (nativeRlsDialectsSpec != null && !nativeRlsDialectsSpec.isBlank()) {
            for (String entry : nativeRlsDialectsSpec.split(",")) {
                switch (entry.trim().toLowerCase(java.util.Locale.ROOT)) {
                    case "postgres" -> nativeRlsInitializers.put(SourceDialect.POSTGRES,
                            new com.sayonora.warp.core.access.PostgresRlsSessionInitializer());
                    case "oracle" -> nativeRlsInitializers.put(SourceDialect.ORACLE,
                            new com.sayonora.warp.core.access.OracleVpdSessionInitializer());
                    case "" -> { }
                    default -> log.warn("WARP_ACCESS_NATIVE_RLS_DIALECTS: unknown dialect \"{}\" -- "
                            + "only \"postgres\"/\"oracle\" have a native session-context initializer "
                            + "today, ignoring", entry.trim());
                }
            }
        }
        routerStage.setNativeRlsInitializers(nativeRlsInitializers);
        if (!nativeRlsInitializers.isEmpty()) {
            log.info("native RLS/VPD: enabled for federated mounts on dialect(s) {} -- a mounted "
                    + "backend's real CREATE POLICY/DBMS_RLS now sees the calling AccessContext's own "
                    + "session context, on top of (not instead of) AccessControlStage's SQL-rewrite fallback",
                    nativeRlsInitializers.keySet());
        }

        // Before routerStage, not after -- see SchemaFederationStage's own javadoc: a statement
        // that references two different WARP_ROUTER_SCHEMA_RULES-routed backends has to be
        // federated BEFORE RouterStage.resolveBackend ever narrows it down to just one of them.
        SchemaFederationStage schemaFederationStage = SchemaFederationStage.fromConfigOrNull(
                routerStage, backendRegistry, federationStatisticsStore, federationPlanStore, nativeRlsInitializers);
        if (schemaFederationStage != null) {
            stages.add(schemaFederationStage);
            log.info("schema federation: enabled ({} schema rule(s) -- a query referencing 2+ of their backends "
                    + "in one statement is federated via Calcite instead of routed to a single one)",
                    routerStage.schemaRules().size());
        }
        // Same slot, same reasoning as schemaFederationStage above -- but for a statement with NO
        // schema-rule qualification at all, resolved instead by live (TTL-cached) catalog
        // discovery. See SchemaAutoDiscoveryStage's own javadoc: this is what makes a real
        // Postgres/Oracle/MySQL/SQL Server client's plain, unqualified cross-backend query
        // federate transparently, not just an MCP agent's.
        com.sayonora.warp.core.SchemaAutoDiscoveryStage schemaAutoDiscoveryStage =
                com.sayonora.warp.core.SchemaAutoDiscoveryStage.fromRegistryOrNull(backendRegistry, routerStage,
                        nativeRlsInitializers);
        if (schemaAutoDiscoveryStage != null) {
            stages.add(schemaAutoDiscoveryStage);
            log.info("schema auto-discovery: enabled ({} backend(s) registered -- a query referencing "
                    + "2+ of them by plain, unqualified table name is federated via Calcite too, no "
                    + "WARP_ROUTER_SCHEMA_RULES needed)", backendRegistry.all().size());
        }
        stages.add(routerStage);
        stages.add(qosStage);
        TranslationCacheStore translationCacheStore = new TranslationCacheStore(options);
        translationCacheStore.ensureSchema();
        com.sayonora.warp.core.TranslationLlmClient initialLlmClient = com.sayonora.warp.core.TranslationLlmClient
                .fromConfig(config.llmProvider(), config.llmApiKey(), config.llmBaseUrl(), config.llmModel());
        DialectTranslationStage dialectTranslationStage = new DialectTranslationStage(
                backendRegistry, new com.sayonora.warp.core.TranslationCache(), initialLlmClient, translationCacheStore);
        log.info("dialect translation LLM fallback: provider={} ({})", config.llmProvider() == null ? "(env/default)" : config.llmProvider(),
                initialLlmClient == null ? "disabled" : "enabled");
        stages.add(dialectTranslationStage);
        stages.add(rollupStage);
        if (cacheStage != null) {
            stages.add(cacheStage);
        }
        stages.add(statsStage);
        // Last, deliberately -- see QueryRepairStage's own javadoc for why it needs to wrap only
        // the terminal executor call, nothing else in the pipeline. Shares the same LLM client/
        // config surface dialectTranslationStage does; off by default, unlike translation.
        boolean queryRepairEnabled = "true".equalsIgnoreCase(System.getenv(com.sayonora.warp.core.QueryRepairStage.ENABLED_ENV));
        com.sayonora.warp.core.QueryRepairStage queryRepairStage =
                new com.sayonora.warp.core.QueryRepairStage(queryRepairEnabled, initialLlmClient);
        log.info("query repair (LLM self-healing on real backend SQL errors): {} (set {}=true to enable; "
                        + "uses the same LLM provider config as dialect translation)",
                queryRepairEnabled ? "enabled" : "disabled", com.sayonora.warp.core.QueryRepairStage.ENABLED_ENV);
        stages.add(queryRepairStage);
        List<PipelineStage> pipelineStages = List.copyOf(stages);

        // Deterministic detection (a real per-protocol rate vs. its own EMA baseline), optional
        // LLM narration -- see AnomalyDetectionScheduler's own javadoc. Reads dialectTranslationStage's
        // llmClient() fresh every cycle (a Supplier, not a captured reference) so a later
        // PUT /api/llm-config change is picked up without restarting this scheduler too.
        com.sayonora.warp.core.AnomalyDetectionScheduler anomalyScheduler = com.sayonora.warp.core.AnomalyDetectionScheduler
                .startIfConfigured(statsStage, dialectTranslationStage::llmClient);
        log.info("anomaly detection: {} (set WARP_ANOMALY_SCAN_INTERVAL_MINUTES=<minutes> to enable; "
                + "LLM narration is optional on top of that and uses the same LLM provider config)",
                anomalyScheduler == null ? "disabled" : "enabled");

        PgBackendPool backendPool = new PgBackendPool(options);

        com.sayonora.warp.acl.ClientAcl clientAcl = com.sayonora.warp.acl.ClientAcl.parse(config.aclRules());
        com.sayonora.warp.acl.ConnectionGate connectionGate = com.sayonora.warp.acl.ConnectionGate.create(
                clientAcl, "true".equalsIgnoreCase(config.aclPpv2Enabled()),
                com.sayonora.warp.acl.ConnectionGate.parseTrustedProxies(config.aclTrustedProxies()));

        com.sayonora.warp.http.auth.AccessContextResolver oauth = com.sayonora.warp.http.auth.AccessContextResolver.create(
                config.oauthIssuer(), config.oauthAudience(), config.oauthUserIdClaim(), config.oauthRolesClaim());

        int metricsPort = parseIntEnv("WARP_METRICS_PORT", 19090);
        // WARP_ADMIN_WEB_DIR: path to the built Warp/web SPA (its `dist/`). Opt-in, same
        // pattern as advisor's SAYONORA_DMS_WEB_DIR -- unset means API-only.
        String adminWebDir = System.getenv("WARP_ADMIN_WEB_DIR");
        // Constructed here (before both MetricsServer and the MCP server below, whichever order
        // they end up in) so both share the exact same instance -- MetricsServer reads it,
        // WarpMcpServer writes to it, from its single tools/call dispatch point.
        com.sayonora.warp.mcp.McpMetricsCollector mcpMetrics = new com.sayonora.warp.mcp.McpMetricsCollector();

        MetricsServer metricsServer = new MetricsServer(metricsPort, statsStage, qosStage, currentConfigVersion::get,
                connectionGate, oauth, firewallRuleStore, configStore, backendRegistry, dialectTranslationStage,
                adminWebDir, options, mcpMetrics, captureBuffer, auditLog, xaRecoveryLog, federationPlanStore);
        metricsServer.setQueryRepairStage(queryRepairStage);
        // The hold on moving slots is cluster-wide when the control plane can carry it: every instance follows the gate rows it writes.
        com.sayonora.warp.config.PgReshardCoordination reshardCoordination = null;
        try {
            String selfId = com.sayonora.warp.config.NodeRegistry.plannedNodeId(metricsPort).toString();
            reshardCoordination = new com.sayonora.warp.config.PgReshardCoordination(options, () -> selfId);
            reshardCoordination.ensureSchema();
            // before the config listener exists the store's own applied version is still 0, but this process started from the latest version
            reshardCoordination.start(com.sayonora.warp.core.ReshardGate.INSTANCE,
                    () -> Math.max(configStore.appliedVersion(), currentConfigVersion.get().version()), configStore::catchUpNow);
        } catch (Exception e) {
            log.warn("rebalancing: the cluster-wide hold is unavailable ({}); a rebalance will need a single live Warp instance", e.toString());
            reshardCoordination = null;
        }
        com.sayonora.warp.core.SlotRebalancer slotRebalancer = new com.sayonora.warp.core.SlotRebalancer(backendRegistry, routerStage::tableShardRules,
                new com.sayonora.warp.core.SlotRebalancer.SpecStore() {
                    public String tableShards() {
                        try {
                            return configStore.readLatest().map(v -> v.payload().routerTableShards()).orElse(config.routerTableShards());
                        } catch (java.sql.SQLException e) {
                            throw new IllegalStateException("cannot read the config: " + e.getMessage(), e);
                        }
                    }

                    public long apply(String newTableShards) throws Exception {
                        WarpConfig[] next = new WarpConfig[1];
                        long version = configStore.update(latest -> next[0] = latest.withRouterTableShards(newTableShards)).orElseThrow();
                        routerStage.reconfigure(next[0].routerSchemaRules(), next[0].routerPredicateRules(), next[0].routerValueShardRules(),
                                next[0].routerShardTables(), next[0].routerTableShards());
                        return version;
                    }
                }, () -> {
                    try {
                        var c = coordinationRef.get();
                        if (c == null) {
                            throw new IllegalStateException("the failover coordination tables are not available, so live Warp instances cannot be counted");
                        }
                        return c.liveInstances();
                    } catch (RuntimeException e) {
                        throw e;
                    } catch (Exception e) {
                        throw new IllegalStateException("cannot count live Warp instances: " + e.getMessage(), e);
                    }
                }, reshardCoordination);
        metricsServer.setSlotRebalancer(slotRebalancer);
        com.sayonora.warp.core.TwoPhaseReadiness twoPhase = new com.sayonora.warp.core.TwoPhaseReadiness(backendRegistry, routerStage::tableShardRules);
        metricsServer.setTwoPhaseReadiness(twoPhase);
        Thread twoPhaseCheck = new Thread(() -> {
            try {
                twoPhase.checkAndLog();
            } catch (RuntimeException e) {
                log.warn("two-phase commit readiness check failed: {}", e.toString());
            }
        }, "warp-2pc-readiness");
        twoPhaseCheck.setDaemon(true);
        twoPhaseCheck.start();
        long twoPhaseRecheckSeconds = Long.parseLong(System.getenv().getOrDefault("WARP_2PC_RECHECK_SECONDS", "60"));
        if (twoPhaseRecheckSeconds > 0) {
            // follows config changes (a shard added to a table) and fixed settings without a restart of Warp; logs only transitions
            java.util.concurrent.ScheduledExecutorService twoPhaseRecheck = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "warp-2pc-recheck");
                t.setDaemon(true);
                return t;
            });
            twoPhaseRecheck.scheduleWithFixedDelay(() -> {
                try {
                    twoPhase.recheck();
                } catch (RuntimeException e) {
                    log.warn("two-phase commit readiness recheck failed: {}", e.toString());
                }
            }, twoPhaseRecheckSeconds, twoPhaseRecheckSeconds, java.util.concurrent.TimeUnit.SECONDS);
        }
        if (reshardCoordination != null) {
            // a move whose mover crashed leaves copies on the wrong shard: the first instance to notice its lapsed hold cleans up
            java.util.concurrent.ScheduledExecutorService recovery = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "warp-reshard-recovery");
                t.setDaemon(true);
                return t;
            });
            recovery.scheduleWithFixedDelay(() -> {
                try {
                    slotRebalancer.recoverAbandoned();
                } catch (Exception e) {
                    log.warn("rebalance recovery pass failed: {}", e.toString());
                }
            }, 10, 10, java.util.concurrent.TimeUnit.SECONDS);
        }
        if ("true".equalsIgnoreCase(System.getenv("WARP_AUTO_REBALANCE"))) {
            try {
                com.sayonora.warp.core.AutoBalancer autoBalancer = new com.sayonora.warp.core.AutoBalancer(slotRebalancer, ttl -> {
                    var c = coordinationRef.get();
                    return c != null && c.tryAcquireLease("auto-balancer", ttl).isPresent();
                }, com.sayonora.warp.core.AutoBalancer.Settings.fromEnv(System.getenv()));
                metricsServer.setAutoBalancer(autoBalancer);
                autoBalancer.start();
            } catch (RuntimeException e) {
                log.error("auto-rebalance not started: {}", e.toString());
            }
        }
        metricsServer.setAnomalyScheduler(anomalyScheduler);
        {
            var insights = metricsServer.insights();
            insights.setCacheStage(cacheStage);
            insights.setAuditLog(auditLog);
            insights.setClusterSize(cacheCluster::clusterSize);
            insights.setTranslationCache(dialectTranslationStage::translationCache);
            final CacheStage historyCacheStage = cacheStage;
            com.sayonora.warp.core.MetricsHistory metricsHistory = new com.sayonora.warp.core.MetricsHistory(360, 10_000,
                    com.sayonora.warp.core.MetricsHistory.standardSource(statsStage, qosStage, () -> {
                        java.util.Map<String, Long> m = new java.util.LinkedHashMap<>();
                        if (historyCacheStage != null) {
                            var snap = historyCacheStage.stats().snapshot();
                            m.put("cacheHits", snap.resultHits() + snap.pkHits() + com.sayonora.warp.cluster.RowCache.hitCount());
                            m.put("cacheMisses", snap.resultMisses() + snap.pkMisses() + com.sayonora.warp.cluster.RowCache.missCount());
                            m.put("cacheServed", historyCacheStage.stats().servedFromCache());
                        }
                        return m;
                    }));
            insights.setHistory(metricsHistory);
            metricsHistory.start();
        }
        metricsServer.start();

        // Phase 1a of the parallel execution engine's node-to-node peer service (see the
        // "jazzy-wishing-balloon" design plan) -- opt-in, off by default, matching
        // WARP_CLUSTER_ENABLED's own "absent means the feature doesn't exist" shape. Started
        // BEFORE NodeRegistry so its real port (0 when disabled) can be heartbeated immediately,
        // rather than every instance advertising 0 until a second heartbeat cycle.
        com.sayonora.warp.grpc.WarpPeerGrpcServer peerGrpcServer = com.sayonora.warp.grpc.WarpPeerGrpcServer.fromEnvOrNull();
        int peerGrpcPort = 0;
        if (peerGrpcServer != null) {
            peerGrpcServer.start();
            peerGrpcPort = peerGrpcServer.port();
        } else {
            log.info("parallel join peer service: disabled (set WARP_PEER_TLS_KEYSTORE to enable "
                    + "node-to-node remote-partition-join dispatch -- see the parallel execution engine design)");
        }

        // Deployment-topology visibility: a ~10s heartbeat row on the config-primary Postgres,
        // read back via GET /api/nodes -- see NodeRegistry's javadoc. "dev" is a placeholder;
        // there's no existing warp release-version constant anywhere else in the codebase to
        // reuse (mongowire/MCP each stamp their own unrelated protocol-version strings).
        com.sayonora.warp.config.NodeRegistry nodeRegistry =
                new com.sayonora.warp.config.NodeRegistry(options, metricsPort, "dev", peerGrpcPort);
        nodeRegistry.start();

        ExecutorService sessionExecutor = Executors.newCachedThreadPool();
        ExecutorService listenerExecutor = Executors.newCachedThreadPool();

        WarpGrpcServer grpcServer = new WarpGrpcServer(options, pipelineStages, backendRegistry, connectionGate);
        grpcServer.start();
        log.info("warp listening for gRPC on port {}", options.grpcPort());
        com.sayonora.warp.http.admin.InterfaceRegistry.register("grpc", "Warp gRPC (native driver)", "sql", "gRPC", options.grpcPort(), null, null, "grpc");

        if (options.tlsEnabled()) {
            log.info("SQL-side TLS requested (WARP_TLS_KEYSTORE / WARP_TLS_CERT+WARP_TLS_KEY / WARP_<NAME>_TLS_*): "
                    + "orawire TCPS on {}, gRPC TLS on {}, pgwire+mywire+mssqlwire negotiate TLS in-band on their plain ports",
                    options.tlsPort(), options.grpcTlsPort());
            com.sayonora.warp.tls.TlsProvider oraTls = TlsSupport.provider(options, "ORAWIRE");
            if (oraTls != null) {
                SSLSocketFactory tlsSocketFactory = oraTls.sslContext().getSocketFactory();
                listenerExecutor.submit(() -> acceptOraWireTlsLoop(options, tlsSocketFactory, backendPool, pipelineStages, backendRegistry, sessionExecutor, connectionGate, auditLog));
            }
            if (TlsSupport.enabled(options, "GRPC")) {
                grpcServer.startTls();
                log.info("warp listening for gRPC TLS on port {}", options.grpcTlsPort());
                com.sayonora.warp.http.admin.InterfaceRegistry.register("grpc-tls", "Warp gRPC over TLS", "sql", "gRPC (TLS)", options.grpcTlsPort(), null, null, "grpc");
            }
            Object[][] sqlTls = {{"grpc", "GRPC", "separate-port", options.grpcTlsPort()},
                    {"orawire", "ORAWIRE", "separate-port", options.tlsPort()},
                    {"pgwire", "PGWIRE", "in-band", options.pgWireListenPort()},
                    {"mywire", "MYWIRE", "in-band", options.myWireListenPort()},
                    {"mssqlwire", "MSSQLWIRE", "in-band", options.mssqlWireListenPort()}};
            for (Object[] w : sqlTls) {
                com.sayonora.warp.tls.TlsProvider p = TlsSupport.provider(options, (String) w[1]);
                com.sayonora.warp.tls.WireTls.register(new com.sayonora.warp.tls.WireTls.Info((String) w[0], p != null,
                        p == null ? "off" : (String) w[2], p == null ? -1 : (Integer) w[3], p != null && p.selfSigned(),
                        p != null && p.settings().clientAuth() != com.sayonora.warp.tls.TlsSettings.ClientAuth.NONE,
                        p == null ? "TLS not enabled for this listener (disabled or unusable configuration, see the log)" : null));
            }
        } else {
            log.info("SQL-side TLS disabled (set WARP_TLS_CERT+WARP_TLS_KEY or WARP_TLS_KEYSTORE to enable orawire TCPS / pgwire+mywire+mssqlwire in-band TLS / gRPC TLS)");
        }

        final com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache =
                "postgres_roles".equals(System.getenv("WARP_AUTH_MODE"))
                        ? new com.sayonora.warp.auth.PgRoleAuthCache(options) : null;
        if (roleAuthCache != null) {
            log.info("auth: WARP_AUTH_MODE=postgres_roles -- pgwire/mssqlwire logins verified against "
                    + "real pg_authid role passwords (refreshed every {}s), not CredentialStore's shared secret",
                    parseIntEnv("WARP_AUTH_REFRESH_SECONDS", 30));
        }

        // auditLog (constructed earlier, shared with MetricsServer's /api/audit) is wired into
        // every login attempt on the two protocols that authenticate a real, distinguishable
        // Postgres role -- see PgWireSessionHandler/MssqlWireSessionHandler's
        // DB_LOGIN_SUCCEEDED/DB_LOGIN_FAILED events, and JdbcBackendExecutor's native-RLS
        // session-context propagation, which uses that same real identity.
        listenerExecutor.submit(() -> acceptPgWireLoop(options, pipelineStages, backendRegistry, sessionExecutor, roleAuthCache, connectionGate, auditLog));
        listenerExecutor.submit(() -> acceptMySqlWireLoop(options, pipelineStages, backendRegistry, sessionExecutor, connectionGate));
        listenerExecutor.submit(() -> acceptMssqlWireLoop(options, pipelineStages, backendRegistry, sessionExecutor, roleAuthCache, connectionGate, auditLog));
        // Second, independent listener per backend for running BOTH native-passthrough and
        // dialect-translated (JDBC) modes from the SAME Warp process at once -- disabled (0) by
        // default, so a deployment that never sets WARP_MYWIRE_NATIVE_PORT/
        // WARP_MSSQLWIRE_NATIVE_PORT/WARP_ORAWIRE_NATIVE_PORT (orawire's own native listener is
        // submitted further down, right before its primary loop's own blocking call) sees no
        // change at all -- see ServerOptions#withMywireNativeListener/withMssqlwireNativeListener/
        // withOracleNativeListener's own javadoc for exactly what the copied config flips.
        if (options.mywireNativeListenPort() != 0) {
            listenerExecutor.submit(() -> acceptMySqlWireLoop(options.withMywireNativeListener(), pipelineStages, backendRegistry, sessionExecutor, connectionGate));
        }
        if (options.mssqlwireNativeListenPort() != 0) {
            listenerExecutor.submit(() -> acceptMssqlWireLoop(options.withMssqlwireNativeListener(), pipelineStages, backendRegistry, sessionExecutor, roleAuthCache, connectionGate, auditLog));
        }
        listenerExecutor.submit(() -> acceptMongoWireLoop(options, sessionExecutor, mongoCache, connectionGate, sqlMetrics, backendRegistry));
        // Cross-protocol row-cache sharing, mongowire's half: unlike dynamowire's PgItemStore,
        // PostgresDocumentStore's physical-table registry is a static field (it's constructed
        // fresh per client session, so nothing else could be shared across sessions) -- so this
        // can be wired immediately, with no server-instance handle to wait on.
        if (cacheStage != null && mongoCache != null) {
            cacheStage.setRowCache(mongoCache);
            cacheStage.setMongoRowTableLookup(com.sayonora.warp.mongowire.MongoWireSessionHandler::isKnownMongoTable);
            log.info("cross-protocol row cache: SQL SELECT-by-id against a mongowire collection now shares its cache entry");
        }
        int boltWirePort = parseIntEnv("WARP_BOLTWIRE_PORT", 7687);
        listenerExecutor.submit(() -> acceptBoltWireLoop(boltWirePort, backendRegistry, sessionExecutor, connectionGate, sqlMetrics));

        int dynamoWirePort = parseIntEnv("WARP_DYNAMOWIRE_PORT", 18000);

        com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore awsIamCredentials =
                com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore.create(config.awsIamCredentials());
        // Sharded when WARP_SHARD_BACKENDS is configured (the same shard group SQL's
        // value-shard rules already use) -- item storage splits across it by partition-key hash,
        // same as real DynamoDB's own partition model. Falls back to the single implicit
        // backend automatically when no shard group is configured -- see PgItemStore's javadoc.
        // Wrapped so a dynamowire-only misconfiguration (e.g. its catalog backend unreachable)
        // logs loudly and leaves dynamowire off instead of taking down every other wire protocol
        // this process serves -- an unhandled exception here used to kill the whole main thread.
        DynamoWireServer dynamoForMcp = null;
        try {
            DynamoWireServer dynamoWireServer = new DynamoWireServer(dynamoWirePort, backendRegistry, dynamoCache,
                    connectionGate, oauth, awsIamCredentials, sqlMetrics);
            dynamoWireServer.start();
            dynamoForMcp = dynamoWireServer;
            com.sayonora.warp.awswire.AwsWireBootstrap.register("dynamodb", dynamoWireServer.handler());
            log.info("warp listening for DynamoDB HTTP/JSON (dynamowire) on port {}", dynamoWirePort);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("dynamowire", "DynamoDB", "api", "DynamoDB HTTP/JSON", dynamoWirePort, "Emulate", "dynamodb", "dynamowire");
            // Cross-protocol row-cache sharing: CacheStage was built before dynamowire existed
            // (both need constructing before either can be wired to the other), so this closes
            // the loop -- a SELECT-by-primary-key against a dynamowire-backed table via
            // pgwire/mywire/mssqlwire/orawire can now hit the exact same RowCache entry GetItem
            // populated, and vice versa. See CacheStage#tryRowCacheLookup's own javadoc.
            if (cacheStage != null && dynamoCache != null) {
                cacheStage.setRowCache(dynamoCache);
                cacheStage.setDynamoRowTableLookup(physicalTable -> {
                    com.sayonora.warp.dynamowire.TableSchema schema = dynamoWireServer.store().lookupByPhysicalTable(physicalTable);
                    return schema == null ? null : schema.hasSortKey();
                });
                log.info("cross-protocol row cache: SQL SELECT-by-primary-key against a dynamowire table now shares its cache entry");
            }
        } catch (Exception e) {
            log.error("dynamowire failed to start on port {} -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring dynamowire back.",
                    dynamoWirePort, e);
        }

        int sqsWirePort = parseIntEnv("WARP_SQSWIRE_PORT", 9324);
        // Sharded by queue name across backendRegistry.shardGroup(), same mechanism as
        // dynamowire/mongowire -- see PgQueueStore's javadoc. Wrapped the same way dynamowire is:
        // a sqswire-only misconfiguration logs loudly and leaves sqswire off, without affecting
        // any other wire protocol this process serves.
        try {
            com.sayonora.warp.sqswire.SqsWireServer sqsWireServer = new com.sayonora.warp.sqswire.SqsWireServer(
                    sqsWirePort, backendRegistry, connectionGate, sqlMetrics);
            sqsWireServer.start();
            com.sayonora.warp.awswire.AwsWireBootstrap.registerSqs(sqsWireServer.handler(), sqsWireServer.operations());
            log.info("warp listening for Amazon SQS HTTP/JSON (sqswire) on port {}", sqsWirePort);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("sqswire", "Amazon SQS", "api", "SQS HTTP/JSON", sqsWirePort, "Emulate", "sqs", "sqswire");
        } catch (Exception e) {
            log.error("sqswire failed to start on port {} -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring sqswire back.",
                    sqsWirePort, e);
        }

        // rediswire: Redis (RESP2/RESP3) frontend whose data lives in the "redis" store of the set's Postgres backends.
        // Starts when WARP_REDISWIRE_PORT is set, the redis store is enabled on a backend, or WARP_REDISWIRE_ENABLED=true.
        try {
            boolean redisStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.REDIS).isEmpty();
            boolean redisPort = System.getenv("WARP_REDISWIRE_PORT") != null && !System.getenv("WARP_REDISWIRE_PORT").isBlank();
            boolean redisForced = "true".equalsIgnoreCase(System.getenv("WARP_REDISWIRE_ENABLED"));
            if (redisStore || redisPort || redisForced) {
                int redisWirePort = parseIntEnv("WARP_REDISWIRE_PORT", 16379);
                com.sayonora.warp.rediswire.RedisWireServer redisWireServer = new com.sayonora.warp.rediswire.RedisWireServer(
                        redisWirePort, backendRegistry, connectionGate, sqlMetrics);
                redisWireServer.start();
                log.info("warp listening for Redis RESP2/RESP3 (rediswire) on port {}", redisWirePort);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("rediswire", "Redis", "api", "RESP2/RESP3", redisWirePort, "Emulate", "redis", "rediswire");
            }
        } catch (Exception e) {
            log.error("rediswire failed to start -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring rediswire back.", e);
        }

        // azurewire: Azure Storage REST frontends (Blob 10000, Queue 10001, Table 10002) whose data lives in the azblob /
        // azqueue / aztable stores of the set's Postgres backends. Each starts when its port env var is set, its store is
        // enabled on a backend, or WARP_AZ<SERVICE>WIRE_ENABLED=true. Accounts: WARP_AZURE_ACCOUNTS / WARP_AZURE_DEV_ACCOUNT.
        try {
            com.sayonora.warp.azurewire.AzureConfig azCfg = null;
            String[][] azServices = {{"AZBLOB", "AZBLOBWIRE", "10000"}, {"AZQUEUE", "AZQUEUEWIRE", "10001"},
                {"AZTABLE", "AZTABLEWIRE", "10002"}};
            for (String[] svc : azServices) {
                boolean store = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.valueOf(svc[0])).isEmpty();
                String portEnv = System.getenv("WARP_" + svc[1] + "_PORT");
                boolean forced = "true".equalsIgnoreCase(System.getenv("WARP_" + svc[1] + "_ENABLED"));
                if (!(store || portEnv != null && !portEnv.isBlank() || forced)) {
                    continue;
                }
                try {
                    if (azCfg == null) {
                        azCfg = com.sayonora.warp.azurewire.AzureConfig.fromEnv();
                    }
                    if (!azCfg.hasAccounts()) {
                        throw new IllegalStateException("no storage account configured -- set WARP_AZURE_ACCOUNTS "
                                + "(account:base64key;...) or WARP_AZURE_DEV_ACCOUNT=true; refusing to serve unauthenticated");
                    }
                    int azPort = parseIntEnv("WARP_" + svc[1] + "_PORT", Integer.parseInt(svc[2]));
                    com.sayonora.warp.azurewire.AzureWireServer az = switch (svc[0]) {
                        case "AZBLOB" -> com.sayonora.warp.azurewire.AzureWireServer.blob(azPort, backendRegistry, azCfg,
                                connectionGate, sqlMetrics);
                        case "AZQUEUE" -> com.sayonora.warp.azurewire.AzureWireServer.queue(azPort, backendRegistry, azCfg,
                                connectionGate, sqlMetrics);
                        default -> com.sayonora.warp.azurewire.AzureWireServer.table(azPort, backendRegistry, azCfg,
                                connectionGate, sqlMetrics);
                    };
                    az.start();
                    log.info("warp listening for Azure {} (azurewire) on port {}", svc[0].substring(2), azPort);
                    com.sayonora.warp.http.admin.InterfaceRegistry.register("az" + svc[0].substring(2).toLowerCase() + "wire", "Azure " + svc[0].substring(2), "api", "Azure Storage REST", azPort, "Emulate", svc[0].toLowerCase(), "az" + svc[0].substring(2).toLowerCase() + "wire");
                } catch (Exception e) {
                    log.error("azurewire {} failed to start -- every other wire protocol is still up.", svc[0], e);
                }
            }
        } catch (RuntimeException e) {
            log.error("azurewire failed to start", e);
        }

        // gcswire: Google Cloud Storage JSON + XML API frontend (default port 4443, like fake-gcs-server) whose data lives in the
        // "gcs" store of the set's Postgres backends. Starts when WARP_GCSWIRE_PORT is set, the gcs store is enabled on a backend,
        // or WARP_GCSWIRE_ENABLED=true. Auth: WARP_GCSWIRE_TOKENS / WARP_GCSWIRE_ALLOW_ANONYMOUS / HMAC keys / signed URLs.
        try {
            boolean gcsStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.GCS).isEmpty();
            boolean gcsPort = System.getenv("WARP_GCSWIRE_PORT") != null && !System.getenv("WARP_GCSWIRE_PORT").isBlank();
            boolean gcsForced = "true".equalsIgnoreCase(System.getenv("WARP_GCSWIRE_ENABLED"));
            if (gcsStore || gcsPort || gcsForced) {
                int gcsPortNo = parseIntEnv("WARP_GCSWIRE_PORT", 4443);
                com.sayonora.warp.gcswire.GcsWireServer gcsWireServer = new com.sayonora.warp.gcswire.GcsWireServer(gcsPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                gcsWireServer.start();
                log.info("warp listening for Google Cloud Storage (gcswire) on port {}", gcsPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("gcswire", "Google Cloud Storage", "api", "GCS JSON/XML", gcsPortNo, "Emulate", "gcs", "gcswire");
            }
        } catch (Exception e) {
            log.error("gcswire failed to start -- every other wire protocol is still up.", e);
        }

        // firestorewire / datastorewire: Google Cloud Firestore (native mode, default port 8080) and Datastore (default port 8081) gRPC + REST
        // frontends (one port each, like the official emulators) whose data lives in the "firestore" / "datastore" stores of the set's
        // Postgres backends. Each starts when its port env var is set, its store is enabled on a backend, or WARP_<X>WIRE_ENABLED=true.
        // Auth: none by default (emulator behaviour) or WARP_FIRESTOREWIRE_TOKENS / WARP_DATASTOREWIRE_TOKENS bearer lists.
        try {
            boolean fsStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.FIRESTORE).isEmpty();
            boolean fsPort = System.getenv("WARP_FIRESTOREWIRE_PORT") != null && !System.getenv("WARP_FIRESTOREWIRE_PORT").isBlank();
            boolean fsForced = "true".equalsIgnoreCase(System.getenv("WARP_FIRESTOREWIRE_ENABLED"));
            if (fsStore || fsPort || fsForced) {
                int fsPortNo = parseIntEnv("WARP_FIRESTOREWIRE_PORT", 8080);
                com.sayonora.warp.firestorewire.FsWireServer fsWireServer = new com.sayonora.warp.firestorewire.FsWireServer(fsPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                fsWireServer.start();
                log.info("warp listening for Google Firestore (firestorewire) on port {}", fsPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("firestorewire", "Google Firestore", "api", "Firestore REST", fsPortNo, "Emulate", "firestore", "firestorewire");
            }
        } catch (Exception e) {
            log.error("firestorewire failed to start -- every other wire protocol is still up.", e);
        }
        try {
            boolean dsStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.DATASTORE).isEmpty();
            boolean dsPort = System.getenv("WARP_DATASTOREWIRE_PORT") != null && !System.getenv("WARP_DATASTOREWIRE_PORT").isBlank();
            boolean dsForced = "true".equalsIgnoreCase(System.getenv("WARP_DATASTOREWIRE_ENABLED"));
            if (dsStore || dsPort || dsForced) {
                int dsPortNo = parseIntEnv("WARP_DATASTOREWIRE_PORT", 8081);
                com.sayonora.warp.datastorewire.DsWireServer dsWireServer = new com.sayonora.warp.datastorewire.DsWireServer(dsPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                dsWireServer.start();
                log.info("warp listening for Google Datastore (datastorewire) on port {}", dsPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("datastorewire", "Google Datastore", "api", "Datastore REST", dsPortNo, "Emulate", "datastore", "datastorewire");
            }
        } catch (Exception e) {
            log.error("datastorewire failed to start -- every other wire protocol is still up.", e);
        }

        // bigtablewire: Google Cloud Bigtable gRPC frontend (data API + table admin API, default port 8088) whose data lives in
        // the "bigtable" store of the set's Postgres backends, rows sharded by hash of table name and row key. Starts when
        // WARP_BIGTABLEWIRE_PORT is set, the bigtable store is enabled on a backend, or WARP_BIGTABLEWIRE_ENABLED=true.
        // Auth: none by default; WARP_BIGTABLEWIRE_TOKENS requires an "authorization: Bearer" token.
        try {
            boolean btStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.BIGTABLE).isEmpty();
            boolean btPort = System.getenv("WARP_BIGTABLEWIRE_PORT") != null && !System.getenv("WARP_BIGTABLEWIRE_PORT").isBlank();
            boolean btForced = "true".equalsIgnoreCase(System.getenv("WARP_BIGTABLEWIRE_ENABLED"));
            if (btStore || btPort || btForced) {
                int btGrpcPort = parseIntEnv("WARP_BIGTABLEWIRE_PORT", 8088);
                com.sayonora.warp.bigtablewire.BigtableWireServer btWireServer = new com.sayonora.warp.bigtablewire.BigtableWireServer(
                        btGrpcPort, backendRegistry, connectionGate, sqlMetrics);
                btWireServer.start();
                log.info("warp listening for Google Bigtable (bigtablewire) on gRPC port {}", btGrpcPort);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("bigtablewire", "Google Bigtable", "api", "Bigtable gRPC", btGrpcPort, "Emulate", "bigtable", "bigtablewire");
            }
        } catch (Exception e) {
            log.error("bigtablewire failed to start -- every other wire protocol is still up.", e);
        }

        // cqlwire: Apache Cassandra CQL native protocol (v3/v4, default port 19042) frontend whose data lives in the "cql" store of the
        // set's Postgres backends, partitions sharded by hash of the partition key (Amazon Keyspaces / Cosmos DB Cassandra API speak
        // the same protocol). Starts when WARP_CQLWIRE_PORT is set, the cql store is enabled on a backend, or WARP_CQLWIRE_ENABLED=true.
        // Auth: none by default; WARP_CQLWIRE_AUTH=true (or WARP_AUTH_CREDENTIALS set) requires PasswordAuthenticator SASL PLAIN
        // against the shared CredentialStore (WARP_AUTH_USER/WARP_AUTH_PASSWORD or WARP_AUTH_CREDENTIALS).
        try {
            boolean cqlStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.CQL).isEmpty();
            boolean cqlPort = System.getenv("WARP_CQLWIRE_PORT") != null && !System.getenv("WARP_CQLWIRE_PORT").isBlank();
            boolean cqlForced = "true".equalsIgnoreCase(System.getenv("WARP_CQLWIRE_ENABLED"));
            if (cqlStore || cqlPort || cqlForced) {
                int cqlPortNo = parseIntEnv("WARP_CQLWIRE_PORT", 19042);
                com.sayonora.warp.cqlwire.CqlWireServer cqlWireServer = new com.sayonora.warp.cqlwire.CqlWireServer(cqlPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                cqlWireServer.start();
                log.info("warp listening for Apache Cassandra CQL (cqlwire) on port {}", cqlPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("cqlwire", "Apache Cassandra", "api", "CQL native protocol", cqlPortNo, "Emulate", "cql", "cqlwire");
            }
        } catch (Exception e) {
            log.error("cqlwire failed to start -- every other wire protocol is still up.", e);
        }

        // kafkawire: Apache Kafka wire protocol (default port 19092) frontend whose log lives in the "kafka" store of the set's Postgres
        // backends: a partition on the host owning hash(topic-partition), topic metadata / consumer groups / committed offsets on the first.
        // Starts when WARP_KAFKAWIRE_PORT is set, the kafka store is enabled on a backend, or WARP_KAFKAWIRE_ENABLED=true.
        // Clients reconnect to WARP_KAFKAWIRE_ADVERTISED_HOST:WARP_KAFKAWIRE_ADVERTISED_PORT (default localhost and the listening port).
        // Auth: none by default; WARP_KAFKAWIRE_AUTH=true (or WARP_AUTH_CREDENTIALS set) requires SASL/PLAIN against the shared CredentialStore.
        try {
            boolean kfStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.KAFKA).isEmpty();
            boolean kfPort = System.getenv("WARP_KAFKAWIRE_PORT") != null && !System.getenv("WARP_KAFKAWIRE_PORT").isBlank();
            boolean kfForced = "true".equalsIgnoreCase(System.getenv("WARP_KAFKAWIRE_ENABLED"));
            if (kfStore || kfPort || kfForced) {
                int kfPortNo = parseIntEnv("WARP_KAFKAWIRE_PORT", 19092);
                com.sayonora.warp.kafkawire.KafkaWireServer kafkaWireServer = new com.sayonora.warp.kafkawire.KafkaWireServer(kfPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                kafkaWireServer.start();
                log.info("warp listening for Apache Kafka (kafkawire) on port {}", kfPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("kafkawire", "Apache Kafka", "api", "Kafka protocol", kfPortNo, "Emulate", "kafka", "kafkawire");
            }
        } catch (Exception e) {
            log.error("kafkawire failed to start -- every other wire protocol is still up.", e);
        }

        // gremlinwire: Apache TinkerPop Gremlin Server protocol (WebSocket + HTTP on one port, default 8182; GraphSON 3/2 and GraphBinary;
        // eval and bytecode ops, sessions, SASL PLAIN) whose property graph lives in the "gremlin" store of the set's Postgres backends,
        // vertices sharded by hash of the id and edges stored with their out-vertex. This is also the Cosmos DB Gremlin API surface.
        // Starts when WARP_GREMLINWIRE_PORT is set, the gremlin store is enabled on a backend, or WARP_GREMLINWIRE_ENABLED=true.
        // Auth: none by default; WARP_GREMLINWIRE_AUTH=true (or WARP_AUTH_CREDENTIALS set) requires SASL PLAIN / HTTP Basic against the
        // shared CredentialStore.
        try {
            boolean gremlinStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.GREMLIN).isEmpty();
            boolean gremlinPort = System.getenv("WARP_GREMLINWIRE_PORT") != null && !System.getenv("WARP_GREMLINWIRE_PORT").isBlank();
            boolean gremlinForced = "true".equalsIgnoreCase(System.getenv("WARP_GREMLINWIRE_ENABLED"));
            if (gremlinStore || gremlinPort || gremlinForced) {
                int gremlinPortNo = parseIntEnv("WARP_GREMLINWIRE_PORT", 8182);
                com.sayonora.warp.gremlinwire.GremlinWireServer gremlinWireServer = new com.sayonora.warp.gremlinwire.GremlinWireServer(gremlinPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                gremlinWireServer.start();
                log.info("warp listening for Apache TinkerPop Gremlin (gremlinwire) on port {}", gremlinPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("gremlinwire", "Apache TinkerPop Gremlin", "api", "Gremlin WebSocket", gremlinPortNo, "Emulate", "gremlin", "gremlinwire");
            }
        } catch (Exception e) {
            log.error("gremlinwire failed to start -- every other wire protocol is still up.", e);
        }

        // cosmoswire: Azure Cosmos DB for NoSQL REST API (default port 18081; 8081 is datastorewire's) whose documents live in the "cosmos"
        // store of the set's Postgres backends, sharded by hash of database, container and partition key; the catalog on the first host.
        // Starts when WARP_COSMOSWIRE_PORT is set, the cosmos store is enabled on a backend, or WARP_COSMOSWIRE_ENABLED=true.
        // Auth: master-key HMAC (the emulator's well-known key unless WARP_COSMOSWIRE_KEYS is set); WARP_COSMOSWIRE_AUTH=false disables it.
        try {
            boolean cosStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.COSMOS).isEmpty();
            boolean cosPort = System.getenv("WARP_COSMOSWIRE_PORT") != null && !System.getenv("WARP_COSMOSWIRE_PORT").isBlank();
            boolean cosForced = "true".equalsIgnoreCase(System.getenv("WARP_COSMOSWIRE_ENABLED"));
            if (cosStore || cosPort || cosForced) {
                int cosPortNo = parseIntEnv("WARP_COSMOSWIRE_PORT", 18081);
                com.sayonora.warp.cosmoswire.CosmosWireServer cosmosWireServer = new com.sayonora.warp.cosmoswire.CosmosWireServer(cosPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                cosmosWireServer.start();
                log.info("warp listening for Azure Cosmos DB (cosmoswire) on port {}", cosPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("cosmoswire", "Azure Cosmos DB", "api", "Cosmos DB NoSQL REST", cosPortNo, "Emulate", "cosmos", "cosmoswire");
            }
        } catch (Exception e) {
            log.error("cosmoswire failed to start -- every other wire protocol is still up.", e);
        }

        // amqpwire: AMQP 0-9-1 (RabbitMQ clients: pika, amqplib, the RabbitMQ Java client; default port 5672) frontend whose data lives in
        // the "amqp" store of the set's Postgres backends: a queue (and its messages) on hash(vhost, queue name), exchanges and bindings on
        // the first backend. Starts when WARP_AMQPWIRE_PORT is set, the amqp store is enabled on a backend, or WARP_AMQPWIRE_ENABLED=true.
        // Auth: none by default; WARP_AMQPWIRE_AUTH=true (or WARP_AUTH_CREDENTIALS set) requires SASL PLAIN / AMQPLAIN against the CredentialStore.
        try {
            boolean amqpStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.AMQP).isEmpty();
            boolean amqpPort = System.getenv("WARP_AMQPWIRE_PORT") != null && !System.getenv("WARP_AMQPWIRE_PORT").isBlank();
            boolean amqpForced = "true".equalsIgnoreCase(System.getenv("WARP_AMQPWIRE_ENABLED"));
            if (amqpStore || amqpPort || amqpForced) {
                int amqpPortNo = parseIntEnv("WARP_AMQPWIRE_PORT", 5672);
                com.sayonora.warp.amqpwire.AmqpWireServer amqpWireServer = new com.sayonora.warp.amqpwire.AmqpWireServer(amqpPortNo,
                        backendRegistry, connectionGate, sqlMetrics);
                amqpWireServer.start();
                Runtime.getRuntime().addShutdownHook(new Thread(amqpWireServer::close, "amqpwire-shutdown"));
                log.info("warp listening for AMQP 0-9-1 (amqpwire) on port {}", amqpPortNo);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("amqpwire", "RabbitMQ (AMQP)", "api", "AMQP 0-9-1 / 1.0", amqpPortNo, "Emulate", "amqp", "amqpwire");
            }
        } catch (Exception e) {
            log.error("amqpwire failed to start -- every other wire protocol is still up.", e);
        }

        // pubsubwire: Google Cloud Pub/Sub gRPC (default port 8085, like the official emulator) and REST/JSON (default 8087,
        // WARP_PUBSUBWIRE_REST_PORT=0 disables) frontends whose data lives in the "pubsub" store of the set's Postgres backends.
        // Starts when WARP_PUBSUBWIRE_PORT is set, the pubsub store is enabled on a backend, or WARP_PUBSUBWIRE_ENABLED=true.
        // Auth: none by default; WARP_PUBSUBWIRE_TOKENS requires an "authorization: Bearer" token.
        try {
            boolean psStore = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.PUBSUB).isEmpty();
            boolean psPort = System.getenv("WARP_PUBSUBWIRE_PORT") != null && !System.getenv("WARP_PUBSUBWIRE_PORT").isBlank();
            boolean psForced = "true".equalsIgnoreCase(System.getenv("WARP_PUBSUBWIRE_ENABLED"));
            if (psStore || psPort || psForced) {
                int psGrpcPort = parseIntEnv("WARP_PUBSUBWIRE_PORT", 8085);
                int psRestPort = parseIntEnv("WARP_PUBSUBWIRE_REST_PORT", 8087);
                com.sayonora.warp.pubsubwire.PubsubWireServer psWireServer = new com.sayonora.warp.pubsubwire.PubsubWireServer(
                        psGrpcPort, psRestPort, backendRegistry, connectionGate, sqlMetrics);
                psWireServer.start();
                log.info("warp listening for Google Pub/Sub (pubsubwire) on gRPC port {} and REST port {}", psGrpcPort, psRestPort);
                com.sayonora.warp.http.admin.InterfaceRegistry.register("pubsubwire", "Google Pub/Sub (gRPC)", "api", "Pub/Sub gRPC", psGrpcPort, "Emulate", "pubsub", "pubsubwire");
                com.sayonora.warp.http.admin.InterfaceRegistry.register("pubsubwire-rest", "Google Pub/Sub (REST)", "api", "Pub/Sub REST", psRestPort, "Emulate", "pubsub", "pubsubwire");
            }
        } catch (Exception e) {
            log.error("pubsubwire failed to start -- every other wire protocol is still up.", e);
        }

        // s3wire: Amazon S3 REST API frontend. Postgres mode (objects chunked into the Postgres backends of the
        // set that enabled the "s3" store, sharded by key) or proxy mode (one real S3-compatible backend bucket
        // via WARP_S3WIRE_BACKEND_BUCKET). It starts when either is configured now, or when
        // WARP_S3WIRE_ENABLED=true (start now, adopt the store when it is enabled later); Postgres mode wins
        // when both are configured. Wrapped the same way sqswire is: an s3wire-only misconfiguration logs
        // loudly and leaves s3wire off without affecting any other wire protocol.
        try {
            com.sayonora.warp.s3wire.S3WireConfig s3Config = com.sayonora.warp.s3wire.S3WireConfig.fromEnv();
            boolean s3Postgres = !backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.S3).isEmpty();
            boolean s3Forced = "true".equalsIgnoreCase(System.getenv("WARP_S3WIRE_ENABLED"));
            if (s3Postgres || s3Config.proxyConfigured() || s3Forced) {
                s3Config.requireCredentials();
                if (s3Postgres && s3Config.proxyConfigured()) {
                    log.warn("s3wire: the s3 store is enabled on {} AND WARP_S3WIRE_BACKEND_BUCKET is set -- "
                            + "Postgres mode wins and the proxy configuration is ignored while the store stays "
                            + "enabled (remove the store from the backend set to fall back to the proxy)",
                            backendRegistry.storeHosts(com.sayonora.warp.core.StoreType.S3));
                }
                int s3WirePort = parseIntEnv("WARP_S3WIRE_PORT", 18020);
                com.sayonora.warp.s3wire.S3WireServer s3WireServer = new com.sayonora.warp.s3wire.S3WireServer(
                        s3WirePort, s3Config, connectionGate, sqlMetrics, backendRegistry,
                        com.sayonora.warp.s3wire.S3StoreOptions.fromEnv());
                s3WireServer.start();
                com.sayonora.warp.awswire.AwsWireBootstrap.register("s3", s3WireServer.handler());
                log.info("warp listening for Amazon S3 REST API (s3wire) on port {}, mode {}", s3WirePort,
                        s3Postgres ? "postgres (hosts " + backendRegistry.storeHosts(
                                com.sayonora.warp.core.StoreType.S3) + ")"
                                : s3Config.proxyConfigured() ? "proxy (backend bucket '" + s3Config.backendBucket() + "')"
                                : "waiting for the s3 store to be enabled");
                com.sayonora.warp.http.admin.InterfaceRegistry.register("s3wire", "Amazon S3", "api", "S3 REST", s3WirePort, s3Postgres ? "Emulate" : "Relay", "s3", "s3wire");
            }
        } catch (Exception e) {
            log.error("s3wire failed to start -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring s3wire back.", e);
        }

        // awswire: Amazon SNS, Kinesis, Secrets Manager, SSM, KMS and STS on Postgres, each on its own port
        // (WARP_SNSWIRE_PORT, WARP_KINESISWIRE_PORT, WARP_SECRETSWIRE_PORT, WARP_SSMWIRE_PORT, WARP_KMSWIRE_PORT,
        // WARP_STSWIRE_PORT) and/or behind ONE unified AWS endpoint (WARP_AWSWIRE_PORT, default 4566) that also dispatches
        // to dynamowire, sqswire and s3wire in process. Off unless configured; started last so it sees the handlers above.
        try {
            com.sayonora.warp.awswire.AwsWireBootstrap.start(backendRegistry, connectionGate, sqlMetrics);
        } catch (RuntimeException e) {
            log.error("awswire failed to start -- every other wire protocol is still up.", e);
        }

        int osWirePort = parseIntEnv("WARP_OSWIRE_PORT", 9200);
        // V1: OpenSearch-compatible _search/documents/_bulk backed by plain Postgres -- see
        // OpenSearchWireServer's javadoc for exactly what's covered and the internal Search IR
        // (SearchRequest) this is staged to let a future Qdrant adapter reuse. Wrapped the same
        // way dynamowire/sqswire are: an oswire-only misconfiguration logs loudly and leaves
        // oswire off, without affecting any other wire protocol this process serves.
        try {
            com.sayonora.warp.oswire.OpenSearchWireServer osWireServer = new com.sayonora.warp.oswire.OpenSearchWireServer(
                    osWirePort, backendRegistry, connectionGate, oauth, sqlMetrics);
            osWireServer.start();
            log.info("warp listening for OpenSearch HTTP/JSON (oswire) on port {}", osWirePort);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("oswire", "OpenSearch", "api", "OpenSearch HTTP/JSON", osWirePort, "Emulate", "opensearch", "oswire");
        } catch (Exception e) {
            log.error("oswire failed to start on port {} -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring oswire back.",
                    osWirePort, e);
        }

        int influxWirePort = parseIntEnv("WARP_INFLUXWIRE_PORT", 8086);
        // V1: InfluxDB line-protocol writes plus a narrow SHOW MEASUREMENTS / SELECT * FROM
        // <measurement> read path, backed by plain Postgres (or a real TimescaleDB hypertable when
        // detected on the backend -- see PgTimeSeriesStore's javadoc for that dual code path).
        // Wrapped the same way oswire/dynamowire/sqswire are: an influxwire-only misconfiguration
        // logs loudly and leaves influxwire off, without affecting any other wire protocol.
        try {
            com.sayonora.warp.influxwire.InfluxWireServer influxWireServer =
                    new com.sayonora.warp.influxwire.InfluxWireServer(
                            influxWirePort, backendRegistry, connectionGate, oauth, sqlMetrics);
            influxWireServer.start();
            log.info("warp listening for InfluxDB HTTP/JSON (influxwire) on port {}", influxWirePort);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("influxwire", "InfluxDB", "api", "InfluxDB HTTP", influxWirePort, "Emulate", "influxdb", "influxwire");
        } catch (Exception e) {
            log.error("influxwire failed to start on port {} -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring influxwire back.",
                    influxWirePort, e);
        }

        int mcpPort = parseIntEnv("WARP_MCP_PORT", 18010);
        com.sayonora.warp.mcp.WarpMcpServer mcpServer = new com.sayonora.warp.mcp.WarpMcpServer(
                mcpPort, options, pipelineStages, backendRegistry, connectionGate, System.getenv("WARP_MCP_TOOLS"),
                oauth, mcpMetrics, auditLog, dialectTranslationStage::llmClient);
        // Backend-kind MCP tools (WARP_MCP_KIND): share the running dynamowire handlers and the
        // mongowire row cache so MCP reads/writes see and invalidate exactly what wire clients do.
        mcpServer.emulatedStores().setDynamo(dynamoForMcp);
        mcpServer.emulatedStores().setSqlMetrics(sqlMetrics);
        mcpServer.emulatedStores().setMongo(new com.sayonora.warp.mongowire.MongoWireEmbedded(
                backendRegistry, mongoCache, sqlMetrics));
        mcpServer.endpoints().load(config.mcpEndpoints());
        mcpServer.upstreams().load(config.mcpUpstreams());
        mcpServer.start();
        metricsServer.setMcpServer(mcpServer);
        com.sayonora.warp.mcp.McpScope mcpScope = com.sayonora.warp.mcp.McpScope.fromEnv();
        com.sayonora.warp.tls.TlsListeners.Info mcpTls = com.sayonora.warp.tls.TlsListeners.info("MCP");
        log.info("warp listening for MCP (Model Context Protocol) on port {}{} (scope: {}{})", mcpPort,
                mcpTls != null && mcpTls.tlsEnabled() ? " + HTTPS " + mcpTls.httpsPort() : "",
                mcpScope.type().name().toLowerCase(java.util.Locale.ROOT),
                mcpScope.isAll() ? "" : "=" + mcpScope.name());
        com.sayonora.warp.http.admin.InterfaceRegistry.register("mcp", "MCP server", "mcp", "MCP over HTTP", mcpPort, null, null, "mcp");

        // A real A2A (Agent2Agent) frontend -- the gap found auditing Warp's own architecture
        // diagram against what was actually implemented (MCP was real, A2A was zero lines of
        // code). See A2AServer's own javadoc for scope: one JSON-RPC method (message/send,
        // synchronous), delegating to the SAME governed natural-language-to-SQL pipeline MCP's
        // own query_natural_language tool already uses -- not a separate, less-governed path.
        int a2aPort = parseIntEnv("WARP_A2A_PORT", 18030);
        // Wrapped the same way dynamowire/sqswire/oswire/influxwire are: an a2a-only bind failure
        // (e.g. port already in use by another local Warp instance) used to kill the whole main
        // thread before it ever reached orawire/pgwire/etc. below -- now it just logs and leaves
        // A2A off, matching every other optional wire protocol's failure behavior.
        try {
            String a2aPublicUrl = System.getenv("WARP_A2A_PUBLIC_URL");
            com.sayonora.warp.a2a.A2AServer a2aServer = new com.sayonora.warp.a2a.A2AServer(
                    a2aPort, a2aPublicUrl, mcpServer, connectionGate, oauth);
            a2aServer.start();
            log.info("warp listening for A2A (Agent2Agent Protocol) on port {}", a2aPort);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("a2a", "A2A agent", "mcp", "Agent2Agent JSON-RPC", a2aPort, null, null, null);
        } catch (Exception e) {
            log.error("A2A failed to start on port {} -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring A2A back.",
                    a2aPort, e);
        }

        configStore.listen(currentConfigVersion.get().version(), newVersion -> {
            currentConfigVersion.set(newVersion);
            WarpConfig c = newVersion.payload();
            log.info("config: applying warp_config version {} in place", newVersion.version());
            QosControlStage parsedQos = QosControlStage.fromConfig(c.qosRatePerSec(), c.qosBurst(),
                    c.qosMaxWaitMs(), c.qosClassLimits(), c.qosPoolWaitThreshold(), telemetry);
            qosStage.reconfigure(parsedQos.defaultLimit(), parsedQos.classLimits(), parsedQos.poolWaitThreshold());
            // backendRegistry reloads BEFORE routerStage reconfigures: a table-shard rule's
            // "backends" field can name a WARP_BACKEND_SETS set, expanded using whatever
            // sets are live in the registry at the moment routerStage rebuilds its rules (see
            // RouterStage#expandBackendSets) -- reconfiguring first would expand against the
            // sets from BEFORE this same config version, one version stale.
            backendRegistry.reload(c.backends(), c.shardBackends(), c.backendSets(), c.backendGroups());
            backendRegistry.applyDescriptions(c.backendDescriptions(), c.backendGroupDescriptions());
            backendRegistry.applyStoreConfig(c.backendStores(), c.backendSetNames());
            backendRegistry.applyStoreFrontendSets(c.storeFrontendSets());
            backendRegistry.connectionRouter().load(c.connectionRoutes());
            com.sayonora.warp.core.StoreBootstrap.ensureAll(backendRegistry);
            mcpServer.endpoints().load(c.mcpEndpoints());
            mcpServer.upstreams().load(c.mcpUpstreams());
            if (schemaAutoDiscoveryStage != null) {
                schemaAutoDiscoveryStage.invalidateCatalogCache();
            }
            routerStage.reconfigure(c.routerSchemaRules(), c.routerPredicateRules(),
                    c.routerValueShardRules(), c.routerShardTables(), c.routerTableShards());
            if (cacheStage != null) {
                cacheStage.reconfigure(c.cacheTables(), c.cacheTtlMs());
                // Re-discover against the (possibly just-reloaded) backend registry and the
                // (possibly just-changed) table list -- same call as startup's, just re-run here
                // so a table added to WARP_CACHE_TABLES via a config reload gets its PK picked up
                // without a restart.
                cacheStage.setPrimaryKeyCatalog(com.sayonora.warp.cluster.PrimaryKeyCatalog.discover(
                        backendRegistry,
                        java.util.Arrays.asList((c.cacheTables() == null ? "" : c.cacheTables()).split(","))));
            }
            List<RollupDefinition> newRollups = RollupConfig.parse(c.rollupDefinitionsYaml());
            rollupStore.reload(newRollups);
            for (RollupDefinition def : newRollups) {
                try {
                    rollupRefreshJob.refreshNow(def);
                } catch (Exception e) {
                    log.warn("rollup: reload materialization failed for \"{}\" ({})", def.name(), e.toString());
                }
            }
            rollupRefreshJob.scheduleAll();
            
            try {
                accessControlStage.reloadPolicy(c.accessPolicy() == null || c.accessPolicy().isBlank()
                        ? com.sayonora.warp.core.access.AccessPolicy.EMPTY
                        : com.sayonora.warp.core.access.AccessPolicyYamlConfig.parse(c.accessPolicy()));
            } catch (IllegalArgumentException e) {
                log.warn("access-control: config version {} has an unparseable accessPolicy ({}) -- "
                        + "keeping the previous policy live rather than falling back to an empty one",
                        newVersion.version(), e.getMessage());
            }
            clientAcl.reload(c.aclRules());
            connectionGate.reload("true".equalsIgnoreCase(c.aclPpv2Enabled()),
                    com.sayonora.warp.acl.ConnectionGate.parseTrustedProxies(c.aclTrustedProxies()));
            oauth.reload(c.oauthIssuer(), c.oauthAudience(), c.oauthUserIdClaim(), c.oauthRolesClaim());
            awsIamCredentials.reload(c.awsIamCredentials());
            dialectTranslationStage.reconfigureLlm(c.llmProvider(), c.llmApiKey(), c.llmBaseUrl(), c.llmModel());
            queryRepairStage.reconfigureLlm(c.llmProvider(), c.llmApiKey(), c.llmBaseUrl(), c.llmModel());
            log.info("config: version {} applied (qos rate={}/s burst={}, {} router rule set(s), "
                            + "{} backend(s), cache={}, {} rollup definition(s), acl={} rule(s), "
                            + "oauth={}, awsIam={} credential(s))",
                    newVersion.version(), c.qosRatePerSec(), c.qosBurst(),
                    routerStage.schemaRules().size() + routerStage.predicateRules().size()
                            + routerStage.valueShardRules().size() + routerStage.valueShardColumnRules().size()
                            + routerStage.shardRules().size() + routerStage.tableShardRules().size(),
                    backendRegistry.all().size(), cacheStage != null, newRollups.size(),
                    clientAcl.hasRules() ? "some" : "0", c.oauthIssuer() == null ? "disabled" : "enabled",
                    awsIamCredentials.isEnabled() ? "some" : "0");
        });

        // Second, independent orawire listener for running native Oracle passthrough and
        // dialect-translated (JDBC) mode from the SAME Warp process at once -- see
        // ServerOptions#withOracleNativeListener's own javadoc. Submitted here, BEFORE the
        // primary loop's own blocking call just below, so it actually starts (that call never
        // returns).
        if (options.oracleNativeListenPort() != 0) {
            listenerExecutor.submit(() -> acceptOraWireLoop(options.withOracleNativeListener(), backendPool, pipelineStages, backendRegistry, sessionExecutor, connectionGate, auditLog));
        }
        acceptOraWireLoop(options, backendPool, pipelineStages, backendRegistry, sessionExecutor, connectionGate, auditLog);
    }

    /**
     * Real proactive conflict detection, at startup -- the gap raised directly: a plain-group
     * table-name conflict should be "flagged as soon as discovery finds them," not only when some
     * later {@code query_federated} call happens to reference the colliding table. Runs the same
     * {@link com.sayonora.warp.core.BackendCatalogDiscovery} a live MCP call would, once, here.
     * Loud, not fatal -- a real, disclosed narrowing for a first implementation: a genuinely live,
     * periodic re-check (matching {@code StatisticsScheduler}'s own background-refresh pattern) is
     * a real follow-up, not built yet; this catches the conflict an operator can act on before any
     * real traffic hits it, which is the common case (a config mistake made once, not one that
     * appears fresh mid-flight from an unrelated schema migration).
     */
    private static void logSchemaDiscoveryConflicts(BackendRegistry backendRegistry) {
        var discovered = com.sayonora.warp.core.BackendCatalogDiscovery.discoverAll(backendRegistry);
        var byName = com.sayonora.warp.core.BackendCatalogDiscovery.byTableNameLowercase(discovered);
        int conflicts = 0;
        for (var entry : byName.entrySet()) {
            if (entry.getValue().size() < 2) {
                continue;
            }
            try {
                com.sayonora.warp.core.BackendCatalogDiscovery.resolveUnambiguous(entry.getValue(), backendRegistry);
            } catch (IllegalStateException conflict) {
                conflicts++;
                log.warn("schema auto-discovery: table \"{}\" is a real conflict -- {}. This table is "
                        + "unusable via query_federated's plain-table-name auto-discovery until resolved "
                        + "(rename one, or mark the right WARP_BACKEND_GROUPS group \":sharded\" if this "
                        + "collision is actually intentional).", entry.getKey(), conflict.getMessage());
            }
        }
        if (conflicts > 0) {
            log.warn("schema auto-discovery: {} table-name conflict(s) found across registered backends "
                    + "at startup -- see the warning(s) above for which table(s) and why", conflicts);
        }
    }

    private static WarpCluster startLocalCacheCluster() {
        return WarpCluster.startSingleNodeForCacheOnly();
    }

    private static int parseIntEnv(String name, int defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Integer.parseInt(value);
    }

    private static long parseLongEnv(String name, long defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Long.parseLong(value);
    }

    /** Every TCP session handler ({@code PgWireSessionHandler}, {@code MySqlWireSessionHandler},
     * etc.) gets submitted through here rather than a bare {@code sessionExecutor.submit(handler)}
     * -- {@code connectionGate.acceptTcp} increments its live-connection count on accept (see its
     * javadoc), and this is the one place that guarantees the matching {@code release()} on every
     * exit path (normal return, an uncaught exception, doesn't matter), without needing to touch
     * any individual session handler's own {@code run()} method. */
    private static void submitSession(ExecutorService sessionExecutor, com.sayonora.warp.acl.ConnectionGate connectionGate,
            Runnable session) {
        sessionExecutor.submit(() -> {
            try {
                session.run();
            } finally {
                connectionGate.release();
            }
        });
    }

    @FunctionalInterface
    private interface SessionFactory {
        Runnable create(Socket clientSocket) throws Exception;
    }

    /** The one accept loop every TCP frontend shares. Resilient by construction: an aborted connection (a
     * {@code SocketException} from {@code setTcpNoDelay} on a peer that already reset, a handler that fails to
     * construct, a rejected submit) drops THAT connection with a log line and the loop continues -- it used to
     * end the whole listener until Warp restarted. Handlers must not borrow from the backend pool in their
     * constructor: this runs on the single accept thread and a saturated pool would freeze accepting for
     * everyone (see FailedStatementLog for the one place that used to). Only a closed server socket (shutdown)
     * ends the loop, by rethrowing to the caller. */
    private static void acceptLoop(String listenerName, ServerSocket serverSocket,
            com.sayonora.warp.acl.ConnectionGate connectionGate, ExecutorService sessionExecutor,
            SessionFactory sessionFactory) throws IOException {
        while (true) {
            Socket clientSocket;
            try {
                clientSocket = serverSocket.accept();
            } catch (IOException e) {
                if (serverSocket.isClosed()) {
                    throw e;
                }
                log.warn("{} listener: accept failed ({}), continuing", listenerName, e.toString());
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
                continue;
            }
            boolean gated = false;
            try {
                clientSocket.setTcpNoDelay(true);
                if (!connectionGate.acceptTcp(clientSocket)) {
                    continue;
                }
                gated = true;
                Runnable session = sessionFactory.create(clientSocket);
                submitSession(sessionExecutor, connectionGate, session);
                gated = false; // submitSession's finally now owns the release
            } catch (Exception e) {
                log.warn("{} listener: dropping a connection that could not be served ({}); listener keeps running",
                        listenerName, e.toString());
                if (gated) {
                    connectionGate.release();
                }
                try {
                    clientSocket.close();
                } catch (IOException ignored) {
                    // already closed
                }
            }
        }
    }

    private static void acceptPgWireLoop(ServerOptions options, List<PipelineStage> pipelineStages,
            BackendRegistry backendRegistry, ExecutorService sessionExecutor,
            com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.audit.AuditLog auditLog) {
        try (ServerSocket serverSocket = new ServerSocket(options.pgWireListenPort())) {
            log.info("warp listening for TCP (Postgres wire) on port {}, proxying to postgres {}:{}/{}",
                    options.pgWireListenPort(), options.pgHost(), options.pgPort(), options.pgDatabase());
            com.sayonora.warp.http.admin.InterfaceRegistry.register("pgwire", "PostgreSQL", "sql", "PostgreSQL wire", options.pgWireListenPort(), "Relay", null, "pgwire");
            acceptLoop("Postgres wire", serverSocket, connectionGate, sessionExecutor,
                    clientSocket -> new PgWireSessionHandler(clientSocket, options, pipelineStages, backendRegistry, roleAuthCache, auditLog));
        } catch (IOException e) {
            log.error("Postgres wire listener on port {} failed", options.pgWireListenPort(), e);
        }
    }

    // V1: real Bolt (binary TCP, PackStream-framed) so a genuine Neo4j client driver can point at
    // Warp directly -- see com.sayonora.warp.boltwire.BoltWireSessionHandler's own javadoc for
    // exactly what's covered (Phase 1: handshake/HELLO/RUN/PULL/RECORD/SUCCESS/GOODBYE against a
    // narrow "RETURN <literal>" Cypher subset, proven against a real captured Neo4j session) and
    // what's still Phase 2+ (real MATCH/pattern-matching Cypher-to-SQL translation). Same
    // TCP-accept-loop shape as pgwire/mywire/mssqlwire/mongowire above, not the Jetty HTTP pattern
    // oswire/dynamowire/sqswire/influxwire use, since Bolt is a real binary protocol, not HTTP/JSON.
    private static void acceptBoltWireLoop(int port, BackendRegistry backendRegistry,
            ExecutorService sessionExecutor, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        try (ServerSocket serverSocket = new ServerSocket(port)) {
            log.info("warp listening for Bolt (Neo4j wire) on port {}", port);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("boltwire", "Neo4j (Bolt)", "api", "Bolt", port, "Emulate", "neo4j", "boltwire");
            com.sayonora.warp.tls.WireTls.Sniff boltTls = com.sayonora.warp.tls.WireTls.sniff("boltwire", "BOLTWIRE", port, System.getenv());
            acceptLoop("Bolt", serverSocket, connectionGate, sessionExecutor,
                    clientSocket -> boltTls.wrap(clientSocket, s -> new com.sayonora.warp.boltwire.BoltWireSessionHandler(s, backendRegistry, sqlMetrics)));
        } catch (IOException e) {
            log.error("Bolt (boltwire) listener on port {} failed -- every other wire protocol is still up. "
                    + "Fix the config (see the cause below) and restart to bring boltwire back.", port, e);
        }
    }

    private static void acceptMySqlWireLoop(ServerOptions options, List<PipelineStage> pipelineStages,
            BackendRegistry backendRegistry, ExecutorService sessionExecutor,
            com.sayonora.warp.acl.ConnectionGate connectionGate) {
        try (ServerSocket serverSocket = new ServerSocket(options.myWireListenPort())) {
            log.info("warp listening for TCP (MySQL wire) on port {}, proxying to postgres {}:{}/{}",
                    options.myWireListenPort(), options.pgHost(), options.pgPort(), options.pgDatabase());
            com.sayonora.warp.http.admin.InterfaceRegistry.register(options.mywireNativeBackend() ? "mywire-native" : "mywire", "MySQL", "sql", "MySQL wire", options.myWireListenPort(), mySqlBackendModeLabel(options), null, "mywire");
            acceptLoop("MySQL wire", serverSocket, connectionGate, sessionExecutor,
                    clientSocket -> new MySqlWireSessionHandler(clientSocket, options, pipelineStages, backendRegistry));
        } catch (IOException e) {
            log.error("MySQL wire listener on port {} failed", options.myWireListenPort(), e);
        }
    }

    private static void acceptMssqlWireLoop(ServerOptions options, List<PipelineStage> pipelineStages,
            BackendRegistry backendRegistry, ExecutorService sessionExecutor,
            com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.audit.AuditLog auditLog) {
        try (ServerSocket serverSocket = new ServerSocket(options.mssqlWireListenPort())) {
            log.info("warp listening for TCP (SQL Server TDS wire) on port {}, proxying to postgres {}:{}/{}",
                    options.mssqlWireListenPort(), options.pgHost(), options.pgPort(), options.pgDatabase());
            com.sayonora.warp.http.admin.InterfaceRegistry.register(options.mssqlwireNativeBackend() ? "mssqlwire-native" : "mssqlwire", "SQL Server", "sql", "TDS", options.mssqlWireListenPort(), mssqlBackendModeLabel(options), null, "mssqlwire");
            acceptLoop("SQL Server TDS wire", serverSocket, connectionGate, sessionExecutor,
                    clientSocket -> new MssqlWireSessionHandler(clientSocket, options, pipelineStages, backendRegistry, roleAuthCache, auditLog));
        } catch (IOException e) {
            log.error("SQL Server TDS wire listener on port {} failed", options.mssqlWireListenPort(), e);
        }
    }

    private static void acceptMongoWireLoop(ServerOptions options, ExecutorService sessionExecutor,
            com.sayonora.warp.cluster.RowCache mongoCache, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.core.SqlMetricsCollector sqlMetrics, BackendRegistry backendRegistry) {
        int mongoPort = parseIntEnv("WARP_MONGOWIRE_PORT", 27017);
        try (ServerSocket serverSocket = new ServerSocket(mongoPort)) {
            log.info("warp listening for TCP (MongoDB wire) on port {} "
                    + "(find/insert/update/delete, plus a real [$match][$group][$sort][$limit][$project] "
                    + "aggregate pipeline -- see MongoAggregationTranslator for its exact scope)",
                    mongoPort);
            com.sayonora.warp.http.admin.InterfaceRegistry.register("mongowire", "MongoDB", "api", "MongoDB wire", mongoPort, "Emulate", "mongodb", "mongowire");
            com.sayonora.warp.tls.WireTls.Sniff mongoTls = com.sayonora.warp.tls.WireTls.sniff("mongowire", "MONGOWIRE", mongoPort, System.getenv());
            acceptLoop("MongoDB wire", serverSocket, connectionGate, sessionExecutor,
                    clientSocket -> mongoTls.wrap(clientSocket, s -> new MongoWireSessionHandler(s, backendRegistry, mongoCache, sqlMetrics)));
        } catch (IOException e) {
            log.error("MongoDB wire listener on port {} failed", mongoPort, e);
        }
    }

    /** orawire's admin-console/API mode label: "Relay" (RELAY's raw-byte passthrough), "Bridge"
     * (BRIDGE's real-TTC-parse + verbatim-SQL-against-pooled-Oracle mode -- firewall/QoS/audit
     * still apply, dialect translation does not, see docs/WARP_GUIDE.md Section 8.1.1), or
     * "Emulate" (EMULATE's dialect-translated-to-Postgres default, unchanged). */
    private static String oracleWireModeLabel(ServerOptions options) {
        return switch (options.oracleBackendMode()) {
            case RELAY -> "Relay";
            case BRIDGE -> "Bridge";
            case EMULATE -> "Emulate";
        };
    }

    private static String mySqlBackendModeLabel(ServerOptions options) {
        return switch (options.mySqlBackendMode()) {
            case RELAY -> "Relay";
            case BRIDGE -> "Bridge";
            case EMULATE -> "Emulate";
        };
    }

    private static String mssqlBackendModeLabel(ServerOptions options) {
        return switch (options.mssqlBackendMode()) {
            case RELAY -> "Relay";
            case BRIDGE -> "Bridge";
            case EMULATE -> "Emulate";
        };
    }

    private static void acceptOraWireLoop(ServerOptions options, PgBackendPool backendPool,
            List<PipelineStage> pipelineStages, BackendRegistry backendRegistry, ExecutorService sessionExecutor,
            com.sayonora.warp.acl.ConnectionGate connectionGate, com.sayonora.warp.audit.AuditLog auditLog) {
        try (ServerSocket serverSocket = new ServerSocket(options.listenPort())) {
            log.info("warp listening for TCP (Oracle wire) on port {}, proxying to postgres {}:{}/{}",
                    options.listenPort(), options.pgHost(), options.pgPort(), options.pgDatabase());
            com.sayonora.warp.http.admin.InterfaceRegistry.register(options.oracleBackendMode() == ServerOptions.OracleBackendMode.RELAY ? "orawire-native" : "orawire", "Oracle", "sql", "Oracle TNS", options.listenPort(), oracleWireModeLabel(options), null, "orawire");
            acceptLoop("Oracle wire", serverSocket, connectionGate, sessionExecutor,
                    clientSocket -> new SessionHandler(clientSocket, backendPool, options, pipelineStages, backendRegistry, auditLog));
        } catch (IOException e) {
            log.error("Oracle wire listener on port {} failed", options.listenPort(), e);
        }
    }

    private static void acceptOraWireTlsLoop(ServerOptions options, SSLSocketFactory tlsSocketFactory,
            PgBackendPool backendPool, List<PipelineStage> pipelineStages, BackendRegistry backendRegistry,
            ExecutorService sessionExecutor, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.audit.AuditLog auditLog) {
        try (ServerSocket serverSocket = new ServerSocket(options.tlsPort())) {
            log.info("warp listening for TCPS (Oracle wire over TLS) on port {}, proxying to postgres {}:{}/{}",
                    options.tlsPort(), options.pgHost(), options.pgPort(), options.pgDatabase());
            com.sayonora.warp.http.admin.InterfaceRegistry.register("orawire-tls", "Oracle (TCPS)", "sql", "Oracle TNS over TLS", options.tlsPort(), oracleWireModeLabel(options), null, "orawire");
            acceptLoop("Oracle wire TCPS", serverSocket, connectionGate, sessionExecutor, plainSocket -> {
                SSLSocket tlsSocket = (SSLSocket) tlsSocketFactory.createSocket(
                        plainSocket, null, plainSocket.getPort(), true);
                tlsSocket.setUseClientMode(false);
                return new SessionHandler(tlsSocket, backendPool, options, pipelineStages, backendRegistry, auditLog);
            });
        } catch (IOException e) {
            log.error("Oracle wire TCPS listener on port {} failed", options.tlsPort(), e);
        }
    }

    private Main() {
    }
}
