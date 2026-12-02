package com.sayonora.warp.core;

import java.sql.SQLException;

/**
 * A pipeline stage that decides whether a statement may run at all, and so must also be asked about the
 * statements a front end runs itself, outside the pipeline's backend (orawire's PL/SQL calls). See {@link
 * StatementPipeline#checkExternally}.
 */
public interface ExternalCallPolicy extends PipelineStage {

    /**
     * @throws SQLException the statement may not run. The front end runs it exactly as sent, so a stage that
     *      would otherwise rewrite it must refuse it.
     */
    void checkExternal(Statement statement) throws SQLException;
}
