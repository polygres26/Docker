package com.sayonora.warp.core;

/**
 * A pipeline stage that must also see the statements a front end runs itself, outside the pipeline's
 * backend: orawire's PL/SQL calls need a JDBC {@code CallableStatement} of their own. See
 * {@link StatementPipeline#executeExternally}.
 */
public interface ExternalCallAware extends PipelineStage {
}
