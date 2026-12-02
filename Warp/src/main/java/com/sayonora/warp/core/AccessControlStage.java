package com.sayonora.warp.core;

import com.sayonora.warp.core.access.AccessPolicy;
import com.sayonora.warp.core.access.ColumnMasker;
import com.sayonora.warp.core.access.SqlLexer;
import com.sayonora.warp.core.access.SqlStatements;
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
        SourceDialect dialect = statement.sourceDialect();
        Set<SqlTableReferences.Reference> references = SqlTableReferences.references(statement.sqlText(), dialect);

        for (AccessPolicy.RowFilter rule : policy.rowFilters()) {
            Set<SqlTableReferences.Role> roles = rolesOfMatching(references, rule.tablePattern());
            if (roles.isEmpty()) {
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
            String what = "a row filter on column " + rule.filterColumn();
            if (!rewritable) {
                throw cannotRewrite(accessContext, "ERR_ACCESS_CANNOT_REWRITE", what);
            }
            WhereClauseInjector.Injected injected = roles.contains(SqlTableReferences.Role.UNFILTERABLE) ? null
                    : WhereClauseInjector.inject(
                            statement.sqlText(), dialect, statement.bindParams(), rule.filterColumn(), value);
            if (injected == null) {
                throw cannotRewrite(accessContext, "ERR_ACCESS_UNSUPPORTED_REWRITE", what);
            }
            statement = statement.withSqlAndBinds(injected.sqlText(), injected.bindParams());
            references = SqlTableReferences.references(statement.sqlText(), dialect);
            audit(com.sayonora.warp.audit.AuditEvent.Type.ROW_FILTER_APPLIED, accessContext.userId(),
                    "applied " + rule.filterColumn() + " = " + value,
                    java.util.Map.of("filterColumn", rule.filterColumn(), "value", value));
        }

        for (AccessPolicy.ColumnGrant grant : policy.columnGrants()) {
            Set<SqlTableReferences.Role> roles = rolesOfMatching(references, grant.tablePattern());
            if (roles.isEmpty()) {
                continue;
            }
            if (grant.satisfiedBy(accessContext.attributes())) {
                continue;
            }
            for (String column : grant.columns()) {
                if (!referencesColumn(SqlLexer.readings(statement.sqlText(), dialect), column)) {
                    continue;
                }
                if (grant.onViolation() == AccessPolicy.OnViolation.MASK) {
                    if (!rewritable) {
                        throw cannotRewrite(accessContext, "ERR_ACCESS_CANNOT_REWRITE", "a mask on column " + column);
                    }
                    // Putting NULL for a column would change what an UPDATE writes, or which rows a DELETE removes.
                    if (roles.contains(SqlTableReferences.Role.UNFILTERABLE)
                            || changesRows(statement.sqlText(), dialect)) {
                        throw cannotRewrite(accessContext, "ERR_ACCESS_UNSUPPORTED_REWRITE", "a mask on column " + column);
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

    private SQLException cannotRewrite(AccessContext accessContext, String errorKey, String what) {
        log.warn("access-control: rejecting statement — {} applies to user={} and this statement cannot be rewritten",
                what, accessContext.userId());
        audit(com.sayonora.warp.audit.AuditEvent.Type.ACCESS_DENIED, accessContext.userId(),
                what + " applies to a statement that cannot be rewritten", java.util.Map.of());
        return ErrorCatalog.sqlExceptionWithState(errorKey, "42501", what);
    }

    private void audit(com.sayonora.warp.audit.AuditEvent.Type type, String userId, String summary, java.util.Map<String, String> details) {
        if (auditLog != null) {
            auditLog.record(com.sayonora.warp.audit.AuditEvent.of(type, userId, summary, details));
        }
    }

    /** How the statement uses the tables a rule's pattern matches, where it reads or changes existing rows. */
    private static Set<SqlTableReferences.Role> rolesOfMatching(Set<SqlTableReferences.Reference> references,
            java.util.regex.Pattern pattern) {
        Set<SqlTableReferences.Role> roles = java.util.EnumSet.noneOf(SqlTableReferences.Role.class);
        for (SqlTableReferences.Reference reference : references) {
            if (reference.role() != SqlTableReferences.Role.INSERT && reference.role() != SqlTableReferences.Role.SCHEMA
                    && pattern.matcher(reference.name()).find()) {
                roles.add(reference.role());
            }
        }
        return roles;
    }

    private static final Set<String> ROW_CHANGES = Set.of("UPDATE", "DELETE", "MERGE");

    private static boolean changesRows(String sql, SourceDialect dialect) {
        return SqlLexer.readings(sql, dialect).stream()
                .anyMatch(r -> SqlStatements.operations(r, dialect).stream()
                        .anyMatch(o -> ROW_CHANGES.contains(o.verb())));
    }

    /** Whether the statement's code names the column; a comment that mentions it does not. */
    private static boolean referencesColumn(java.util.List<SqlLexer.Reading> readings, String column) {
        java.util.regex.Pattern reference = java.util.regex.Pattern.compile(
                "(?:\\b[\\w$]+\\.)?\\b" + java.util.regex.Pattern.quote(column) + "\\b",
                java.util.regex.Pattern.CASE_INSENSITIVE);
        return readings.stream().anyMatch(r -> reference.matcher(r.code()).find());
    }
}
