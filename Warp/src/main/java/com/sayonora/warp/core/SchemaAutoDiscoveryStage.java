package com.sayonora.warp.core;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Real, protocol-agnostic schema auto-discovery federation -- makes {@link SchemaAutoDiscovery}'s
 * resolution logic (previously reachable only from MCP's own {@code query_federated} tool) work
 * for ANY wire-protocol client (pgwire/orawire/mywire/mssqlwire) sending plain, unqualified table
 * names across backends, with no {@code WARP_ROUTER_SCHEMA_RULES} configuration at all. Runs
 * BEFORE {@link RouterStage} in the shared pipeline, same slot as {@link SchemaFederationStage} and
 * for the identical reason: a statement referencing 2+ backends has to be federated before {@link
 * RouterStage#resolveBackend} ever narrows it down to just one of them.
 *
 * <p>Only added to the pipeline when {@link BackendRegistry#all()} has 2+ backends ({@code
 * Main}'s own gate, mirroring {@link SchemaFederationStage#fromConfigOrNull}'s "&lt; 2 means
 * nothing to ever federate" reasoning) -- a single-backend deployment has nothing this stage could
 * ever do, so it's not even constructed there.
 *
 * <p>Uses a {@link BackendCatalogCache}, not a fresh {@link BackendCatalogDiscovery#discoverAll}
 * per statement -- required here in a way it wasn't for MCP's own comparatively rare tool calls: a
 * real driver client can send thousands of statements a second, and live JDBC introspection
 * against every registered backend on every single one would be a real, unacceptable latency
 * regression for ALL protocol traffic, not just federated queries.
 */
public final class SchemaAutoDiscoveryStage implements PipelineStage {

    private static final Logger log = LoggerFactory.getLogger(SchemaAutoDiscoveryStage.class);

    private final BackendRegistry backendRegistry;
    // null in the one-off stage overCatalog builds, whose caller discovered the catalog itself
    private final BackendCatalogCache catalogCache;
    private final Supplier<Map<String, List<BackendCatalogDiscovery.DiscoveredTable>>> catalog;
    private final boolean selectOnly;
    private final RouterStage routerStage;
    // Threaded into the throwaway SchemaFederationStage this stage builds per statement (see
    // handle()'s own executeWithMounts call) -- without this, a plain wire-protocol client's
    // unqualified cross-backend query (or MCP's own query_federated auto-discovery) would silently
    // get NO native RLS/VPD enforcement even when WARP_ACCESS_NATIVE_RLS_DIALECTS is configured,
    // since this stage never reused the shared, config-declared SchemaFederationStage instance Main
    // builds -- a real gap found while wiring the config-declared path, not present there.
    private final Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers;

    public SchemaAutoDiscoveryStage(BackendRegistry backendRegistry, BackendCatalogCache catalogCache,
            RouterStage routerStage) {
        this(backendRegistry, catalogCache, routerStage, Map.of());
    }

    public SchemaAutoDiscoveryStage(BackendRegistry backendRegistry, BackendCatalogCache catalogCache,
            RouterStage routerStage,
            Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers) {
        this(backendRegistry, catalogCache, catalogCache::byTableNameLowercase, true, routerStage, nativeRlsInitializers);
    }

    private SchemaAutoDiscoveryStage(BackendRegistry backendRegistry, BackendCatalogCache catalogCache,
            Supplier<Map<String, List<BackendCatalogDiscovery.DiscoveredTable>>> catalog, boolean selectOnly,
            RouterStage routerStage,
            Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers) {
        this.backendRegistry = backendRegistry;
        this.catalogCache = catalogCache;
        this.catalog = catalog;
        this.selectOnly = selectOnly;
        this.routerStage = routerStage;
        this.nativeRlsInitializers = nativeRlsInitializers == null ? Map.of() : Map.copyOf(nativeRlsInitializers);
    }

    /** {@code null} when fewer than 2 real backends are registered -- same "absent means the
     * feature doesn't exist" shape {@link SchemaFederationStage#fromConfigOrNull} uses; {@code
     * Main} skips adding this stage entirely in that case. */
    /** Forces the next statement to pay for a fresh discovery instead of using a possibly-stale
     * cached catalog -- called on {@link BackendRegistry#reload}, so a backend topology change is
     * picked up promptly rather than waiting out the TTL. Like {@link SchemaFederationStage}, a
     * deployment that had FEWER than 2 backends at startup (so this stage was never constructed at
     * all -- see {@link #fromRegistryOrNull}) doesn't gain auto-discovery federation retroactively
     * just because a reload added a second backend; that's a real, disclosed limitation shared
     * with {@code SchemaFederationStage}'s own reload behavior, not new here. */
    public void invalidateCatalogCache() {
        catalogCache.invalidate();
    }

    public static SchemaAutoDiscoveryStage fromRegistryOrNull(BackendRegistry backendRegistry, RouterStage routerStage) {
        return fromRegistryOrNull(backendRegistry, routerStage, Map.of());
    }

    /** As the other {@code fromRegistryOrNull}, plus {@code nativeRlsInitializers} (see this
     * class's own field javadoc) -- {@code Main} wires this from the same
     * {@code WARP_ACCESS_NATIVE_RLS_DIALECTS} config the schema-rule-declared federation path
     * uses, so a client relying on auto-discovery instead of a declared schema rule gets identical
     * RLS/VPD coverage. */
    public static SchemaAutoDiscoveryStage fromRegistryOrNull(BackendRegistry backendRegistry, RouterStage routerStage,
            Map<SourceDialect, com.sayonora.warp.core.access.NativeRlsSessionInitializer> nativeRlsInitializers) {
        if (backendRegistry.all().size() < 2) {
            return null;
        }
        return new SchemaAutoDiscoveryStage(backendRegistry, new BackendCatalogCache(backendRegistry), routerStage,
                nativeRlsInitializers);
    }

    /**
     * {@code stages} with auto-discovery resolving against {@code catalog}, which the caller has just
     * discovered, for any statement it can resolve (a {@code WITH ... SELECT} too, not only one starting with
     * {@code SELECT}): MCP's {@code query_federated}. It takes this stage's own place, so a federated statement
     * first passes what every other statement passes (firewall, access control, capture). A pipeline without
     * this stage (fewer than two backends at startup) gets it ahead of the router.
     */
    public static List<PipelineStage> overCatalog(List<PipelineStage> stages, BackendRegistry backendRegistry,
            Map<String, List<BackendCatalogDiscovery.DiscoveredTable>> catalog) {
        List<PipelineStage> result = new ArrayList<>(stages);
        int own = -1;
        int router = -1;
        for (int i = 0; i < result.size(); i++) {
            if (result.get(i) instanceof SchemaAutoDiscoveryStage) {
                own = i;
            } else if (result.get(i) instanceof RouterStage) {
                router = i;
            }
        }
        PipelineStage stage = new SchemaAutoDiscoveryStage(backendRegistry, null, () -> catalog, false,
                router < 0 ? new RouterStage() : (RouterStage) result.get(router),
                RouterStage.nativeRlsInitializersIn(stages));
        if (own >= 0) {
            result.set(own, stage);
        } else {
            result.add(router < 0 ? result.size() : router, stage);
        }
        return result;
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        // read and rewritten with the comments blanked; a statement that is not federated goes on as written
        String sql = SqlKeywords.blankComments(statement.sqlText(), statement.sourceDialect());
        if (selectOnly && !"SELECT".equals(SqlKeywords.leading(sql, statement.sourceDialect()))) {
            return next.proceed(statement);
        }
        BackendScope scope = statement.backendScope();
        // A connection routed to ONE backend has nothing to discover or federate: the statement is pinned
        // to it. (Without this, a same-named table on an out-of-scope backend would be reported as an
        // "ambiguous table" for a client that can only ever see its own backend.)
        if (scope != null && scope.allowedBackends().size() == 1) {
            return next.proceed(statement);
        }
        Map<String, List<BackendCatalogDiscovery.DiscoveredTable>> tables = catalog.get();
        if (scope != null) {
            // A set-routed connection resolves table names among ITS members only.
            tables = new ScopedCatalog(tables, scope);
        }
        SchemaAutoDiscovery.Resolution resolution = SchemaAutoDiscovery.resolve(
                sql, backendRegistry, tables,
                RouterStage.tableShardBackendNames(routerStage.tableShardRules()));
        if (resolution.ambiguous()) {
            throw new SQLException("table \"" + resolution.ambiguousTable() + "\" is ambiguous: "
                    + resolution.ambiguousMessage(), "42P09");
        }
        if (!resolution.federated()) {
            return next.proceed(statement);
        }
        // Same per-mount BackendScope check as SchemaFederationStage#handle, same reasoning: a
        // federated execution opens every mounted backend here, never via RouterStage/
        // RoutingBackendExecutor. No-op when the scope is null.
        if (statement.backendScope() != null) {
            for (SchemaFederationStage.BackendMount mount : resolution.mounts().values()) {
                BackendScope.check(statement.backendScope(), mount.backendName());
            }
        }
        log.info("schema auto-discovery: statement references {} backend(s) with no schema-rule "
                + "configured -- executing via a federated Calcite connection instead of routing to one: {}",
                resolution.mounts().size(), resolution.mounts().keySet());
        // withSqlText (not a positional re-construction) so every other component -- including
        // backendScope -- is carried through unchanged.
        Statement rewritten = statement.withSqlText(resolution.rewrittenSql());
        return new SchemaFederationStage(java.util.List.of(), backendRegistry, null, null, nativeRlsInitializers)
                .executeWithMounts(resolution.mounts(), rewritten);
    }

    /** A read-only view of the discovered catalog restricted to the backends a scope permits. Built per
     * statement, so it filters lazily on {@code get} (all {@link SchemaAutoDiscovery#resolve} uses)
     * instead of copying the whole catalog. */
    private static final class ScopedCatalog
            extends java.util.AbstractMap<String, java.util.List<BackendCatalogDiscovery.DiscoveredTable>> {
        private final Map<String, java.util.List<BackendCatalogDiscovery.DiscoveredTable>> all;
        private final BackendScope scope;

        ScopedCatalog(Map<String, java.util.List<BackendCatalogDiscovery.DiscoveredTable>> all, BackendScope scope) {
            this.all = all;
            this.scope = scope;
        }

        @Override
        public java.util.List<BackendCatalogDiscovery.DiscoveredTable> get(Object key) {
            java.util.List<BackendCatalogDiscovery.DiscoveredTable> hits = all.get(key);
            if (hits == null) {
                return null;
            }
            java.util.List<BackendCatalogDiscovery.DiscoveredTable> inScope = new java.util.ArrayList<>(hits.size());
            for (BackendCatalogDiscovery.DiscoveredTable t : hits) {
                if (scope.permits(t.backendName())) {
                    inScope.add(t);
                }
            }
            return inScope.isEmpty() ? null : inScope;
        }

        @Override
        public java.util.Set<Entry<String, java.util.List<BackendCatalogDiscovery.DiscoveredTable>>> entrySet() {
            Map<String, java.util.List<BackendCatalogDiscovery.DiscoveredTable>> filtered = new java.util.LinkedHashMap<>();
            for (String name : all.keySet()) {
                java.util.List<BackendCatalogDiscovery.DiscoveredTable> hits = get(name);
                if (hits != null) {
                    filtered.put(name, hits);
                }
            }
            return filtered.entrySet();
        }
    }
}
