package com.sayonora.warp.core;

import java.util.List;

/** {@code sessionCache} is nullable too and is set only by {@link StatementPipeline};
 * {@code cacheDirective} is nullable and carries what the cache cannot read from the final text.
 * {@code backendScope} is nullable ("unconstrained" -- what every wire frontend sends); see
 * {@link BackendScope}'s own javadoc. It's a Statement component rather than an
 * {@link AccessContext} attribute so it survives paths that deliberately pass
 * {@link AccessContext#ANONYMOUS}. */
public record Statement(
        String tenantId,
        SourceDialect sourceDialect,
        String sqlText,
        List<Object> bindParams,
        String workloadClass,
        String targetBackend,
        AccessContext accessContext,
        BackendScope backendScope,
        SessionCacheContext sessionCache,
        CacheDirective cacheDirective) {

    public Statement {
        if (tenantId == null || tenantId.isBlank()) {
            tenantId = "default";
        }
        if (workloadClass == null || workloadClass.isBlank()) {
            workloadClass = "default";
        }
        if (accessContext == null) {
            accessContext = AccessContext.ANONYMOUS;
        }
    }

    /** Without a session cache context: a statement that runs outside any wire session. */
    public Statement(String tenantId, SourceDialect sourceDialect, String sqlText, List<Object> bindParams,
            String workloadClass, String targetBackend, AccessContext accessContext, BackendScope backendScope) {
        this(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, accessContext, backendScope, null, null);
    }

    public Statement(String tenantId, SourceDialect sourceDialect, String sqlText, List<Object> bindParams,
            String workloadClass, String targetBackend, AccessContext accessContext) {
        this(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, accessContext, null, null, null);
    }

    public Statement(String tenantId, SourceDialect sourceDialect, String sqlText, List<Object> bindParams,
            String workloadClass, String targetBackend) {
        this(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, AccessContext.ANONYMOUS, null, null, null);
    }

    public static Statement of(SourceDialect dialect, String sqlText, List<Object> bindParams) {
        return new Statement("default", dialect, sqlText, bindParams, "default", null, AccessContext.ANONYMOUS, null, null, null);
    }

    /** As {@link #of(SourceDialect, String, List)}, but carrying a real, non-anonymous
     * {@code accessContext} -- e.g. the Postgres role a pgwire/mssqlwire session actually
     * authenticated as under {@code WARP_AUTH_MODE=postgres_roles}, propagated from here into
     * {@code JdbcBackendExecutor}'s native-RLS session-context call. */
    public static Statement of(SourceDialect dialect, String sqlText, List<Object> bindParams, AccessContext accessContext) {
        return new Statement("default", dialect, sqlText, bindParams, "default", null, accessContext, null, null, null);
    }

    public Statement withSqlText(String newSqlText) {
        return new Statement(tenantId, sourceDialect, newSqlText, bindParams, workloadClass, targetBackend, accessContext,
                backendScope, sessionCache, cacheDirective);
    }

    public Statement withSqlAndBinds(String newSqlText, List<Object> newBindParams) {
        return new Statement(tenantId, sourceDialect, newSqlText, newBindParams, workloadClass, targetBackend,
                accessContext, backendScope, sessionCache, cacheDirective);
    }

    public Statement withRouting(String newWorkloadClass, String newTargetBackend) {
        return new Statement(tenantId, sourceDialect, sqlText, bindParams, newWorkloadClass, newTargetBackend,
                accessContext, backendScope, sessionCache, cacheDirective);
    }

    public Statement withAccessContext(AccessContext newAccessContext) {
        return new Statement(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, newAccessContext,
                backendScope, sessionCache, cacheDirective);
    }

    public Statement withBackendScope(BackendScope newBackendScope) {
        return new Statement(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, accessContext,
                newBackendScope, sessionCache, cacheDirective);
    }

    /** The session this statement runs in, for the result cache's transaction handling; {@code null}
     * outside a wire session. Stamped by {@link StatementPipeline}, never by a front end. */
    public Statement withSessionCache(SessionCacheContext newSessionCache) {
        return new Statement(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, accessContext,
                backendScope, newSessionCache, cacheDirective);
    }

    public Statement withCacheDirective(CacheDirective newCacheDirective) {
        return new Statement(tenantId, sourceDialect, sqlText, bindParams, workloadClass, targetBackend, accessContext,
                backendScope, sessionCache, newCacheDirective);
    }
}
