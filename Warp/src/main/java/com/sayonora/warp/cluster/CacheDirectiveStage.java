package com.sayonora.warp.cluster;

import com.sayonora.warp.core.CacheDirective;
import com.sayonora.warp.core.ColumnInfo;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.ExternalCallAware;
import com.sayonora.warp.core.PipelineChain;
import com.sayonora.warp.core.Statement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

/**
 * Reads what the client says to the result cache ({@link CacheCommands}) from the statement exactly as
 * it was sent, so it runs near the front of the pipeline: dialect translation is free to drop comments,
 * and {@code warp_invalidate} must never reach a backend, which has no such function.
 *
 * <p>Present whether or not caching is configured, so an application that calls
 * {@code warp_invalidate} keeps working with the cache switched off.
 */
public final class CacheDirectiveStage implements ExternalCallAware {

    private final CacheStage cache;

    /** @param cache {@code null} when no result cache is configured */
    public CacheDirectiveStage(CacheStage cache) {
        this.cache = cache;
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        CacheDirective directive = statement.cacheDirective();
        CacheCommands.Invalidate call = CacheCommands.parseInvalidateCall(
                statement.sqlText(), statement.sourceDialect(), statement.bindParams());
        if (call != null) {
            int cached = cache == null ? 0 : cache.declareInvalidation(statement, call.tables(), call.everything());
            boolean asProcedure = directive != null && directive.procedureCall() != null;
            if (call.resultColumn() == null || asProcedure) {
                return ExecutionResult.ofUpdate(0);
            }
            return ExecutionResult.ofQuery(
                    List.of(new ColumnInfo(call.resultColumn(), Types.INTEGER, 10, 0, 11, false, "int4")),
                    List.of(List.of(cached)));
        }
        CacheCommands.Hint hint = CacheCommands.parseHint(statement.sqlText(), statement.sourceDialect());
        if (hint != null) {
            statement = statement.withCacheDirective(directive == null
                    ? CacheDirective.forHint(hint.tables(), hint.everything())
                    : directive.withHint(hint.tables(), hint.everything()));
        }
        return next.proceed(statement);
    }
}
