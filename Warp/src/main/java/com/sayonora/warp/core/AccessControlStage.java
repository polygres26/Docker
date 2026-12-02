package com.sayonora.warp.core;

import com.sayonora.warp.core.access.AccessPolicy;
import com.sayonora.warp.core.access.ColumnMasker;
import com.sayonora.warp.core.access.SqlTableReferences;
import com.sayonora.warp.core.access.WhereClauseInjector;
import java.sql.SQLException;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class AccessControlStage implements ExternalCallPolicy {

    private static final Logger log = LoggerFactory.getLogger(AccessControlStage.class);

    private volatile AccessPolicy policy;
    private final com.sayonora.warp.audit.AuditLog auditLog;

    public AccessControlStage(AccessPolicy policy) {
        this(policy, null);
    }

    public AccessControlStage(AccessPolicy policy, com.sayonora.warp.audit.AuditLog auditLog) {
        this.policy = policy == null ? AccessPolicy.EMPTY : policy;
        this.auditLog = auditLog;
    }

    public AccessPolicy policy() {
        return policy;
    }

    public void reloadPolicy(AccessPolicy newPolicy) {
        this.policy = newPolicy == null ? AccessPolicy.EMPTY : newPolicy;
        log.info("access-control: policy reloaded ({} column grant(s), {} row filter(s))",
                this.policy.columnGrants().size(), this.policy.rowFilters().size());
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        AccessPolicy currentPolicy = policy;
        if (currentPolicy.isEmpty()) {
            return next.proceed(statement);
        }
        Statement result = enforce(statement, currentPolicy, true);
        return next.proceed(result);
    }

    public Statement enforce(Statement statement) throws SQLException {
        return enforce(statement, policy, true);
    }

    /** Refuses what {@link #enforce} would refuse, and also whatever it could only allow by rewriting. */
    @Override
    public void checkExternal(Statement statement) throws SQLException {
        AccessPolicy currentPolicy = policy;
        if (!currentPolicy.isEmpty()) {
            enforce(statement, currentPolicy, false);
        }
    }

    private Statement enforce(Statement statement, AccessPolicy policy, boolean rewritable) throws SQLException {
        AccessContext accessContext = statement.accessContext();
        Set<String> referencedTables = SqlTableReferences.extract(statement.sqlText());

        for (AccessPolicy.RowFilter rule : policy.rowFilters()) {
            if (!anyTableMatches(referencedTables, rule.tablePattern())) {
                continue;
            }
            if (rule.bypassedBy(accessContext)) {
                continue;
            }
            String value = accessContext.attributes().get(rule.requiredAttribute());
            if (value == null) {
                log.warn("access-control: rejecting statement — table matches row_filter (column={}) but "
                        + "caller's AccessContext (user={}) has no \"{}\" attribute; fail-closed, not unfiltered",
                        rule.filterColumn(), accessContext.userId(), rule.requiredAttribute());
                audit(com.sayonora.warp.audit.AuditEvent.Type.ACCESS_DENIED, accessContext.userId(),
                        "missing required attribute \"" + rule.requiredAttribute() + "\" for a row-restricted table",
                        java.util.Map.of("filterColumn", rule.filterColumn()));
                throw ErrorCatalog.sqlExceptionWithState(
                        "ERR_ACCESS_MISSING_ATTRIBUTE", "42501", rule.requiredAttribute());
            }
            if (!rewritable) {
                throw cannotRewrite(accessContext, "a row filter on column " + rule.filterColumn());
            }
            WhereClauseInjector.Injected injected = WhereClauseInjector.inject(
                    statement.sqlText(), statement.bindParams(), rule.filterColumn(), value);
            statement = statement.withSqlAndBinds(injected.sqlText(), injected.bindParams());
            referencedTables = SqlTableReferences.extract(statement.sqlText());
            audit(com.sayonora.warp.audit.AuditEvent.Type.ROW_FILTER_APPLIED, accessContext.userId(),
                    "applied " + rule.filterColumn() + " = " + value,
                    java.util.Map.of("filterColumn", rule.filterColumn(), "value", value));
        }

        for (AccessPolicy.ColumnGrant grant : policy.columnGrants()) {
            if (!anyTableMatches(referencedTables, grant.tablePattern())) {
                continue;
            }
            if (grant.satisfiedBy(accessContext.attributes())) {
                continue;
            }
            for (String column : grant.columns()) {
                if (!referencesColumn(statement.sqlText(), column)) {
                    continue;
                }
                if (grant.onViolation() == AccessPolicy.OnViolation.MASK) {
                    if (!rewritable) {
                        throw cannotRewrite(accessContext, "a mask on column " + column);
                    }
                    log.info("access-control: masking column \"{}\" for user={} (attribute \"{}\" not satisfied)",
                            column, accessContext.userId(), grant.requiredAttribute());
                    statement = statement.withSqlText(ColumnMasker.mask(statement.sqlText(), column));
                    audit(com.sayonora.warp.audit.AuditEvent.Type.COLUMN_MASKED, accessContext.userId(),
                            "masked column \"" + column + "\"", java.util.Map.of("column", column));
                } else {
                    log.warn("access-control: rejecting statement — column \"{}\" requires attribute \"{}\" in {}, "
                            + "user={} attributes={}",
                            column, grant.requiredAttribute(), grant.allowedValues(), accessContext.userId(),
                            accessContext.attributes());
                    audit(com.sayonora.warp.audit.AuditEvent.Type.ACCESS_DENIED, accessContext.userId(),
                            "not entitled to column \"" + column + "\"", java.util.Map.of("column", column));
                    throw ErrorCatalog.sqlExceptionWithState(
                            "ERR_ACCESS_COLUMN_NOT_ENTITLED", "42501", column);
                }
            }
        }

        return statement;
    }

    private SQLException cannotRewrite(AccessContext accessContext, String what) {
        log.warn("access-control: rejecting statement — {} applies to user={} and this statement cannot be rewritten",
                what, accessContext.userId());
        audit(com.sayonora.warp.audit.AuditEvent.Type.ACCESS_DENIED, accessContext.userId(),
                what + " applies to a statement that cannot be rewritten", java.util.Map.of());
        return ErrorCatalog.sqlExceptionWithState("ERR_ACCESS_CANNOT_REWRITE", "42501", what);
    }

    private void audit(com.sayonora.warp.audit.AuditEvent.Type type, String userId, String summary, java.util.Map<String, String> details) {
        if (auditLog != null) {
            auditLog.record(com.sayonora.warp.audit.AuditEvent.of(type, userId, summary, details));
        }
    }

    private static boolean anyTableMatches(Set<String> tables, java.util.regex.Pattern pattern) {
        for (String table : tables) {
            if (pattern.matcher(table).find()) {
                return true;
            }
        }
        return false;
    }

    private static boolean referencesColumn(String sqlText, String column) {
        return java.util.regex.Pattern
                .compile("(?:\\b[\\w$]+\\.)?\\b" + java.util.regex.Pattern.quote(column) + "\\b",
                        java.util.regex.Pattern.CASE_INSENSITIVE)
                .matcher(sqlText)
                .find();
    }
}
