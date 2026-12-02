package com.sayonora.warp.core;

import com.sayonora.warp.core.access.SqlLexer;
import com.sayonora.warp.core.access.SqlStatements;
import com.sayonora.warp.core.access.SqlTableReferences;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Allows or denies a statement by the first rule, in priority order, that matches each command it performs.
 * Rules are matched against the statement as its source dialect reads it, comments apart; where the database
 * might read it in another way ({@link SqlLexer#readings}), a command denied in any reading denies it. A deny
 * rule is also matched against the raw text, an allow rule never is, so a comment can neither hide a statement
 * from a rule nor earn it an allowance.
 */
public final class FirewallStage implements ExternalCallPolicy {

    private static final Logger log = LoggerFactory.getLogger(FirewallStage.class);

    private static final Pattern STACKED_QUERY = Pattern.compile(
            ";\\s*(select|insert|update|delete|drop|alter|create|grant|exec)\\b", Pattern.CASE_INSENSITIVE);

    private static final Set<String> STACKED_VERBS = Set.of(
            "SELECT", "INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE", "GRANT", "EXEC");

    /** The commands a {@code DDL} rule covers. */
    private static final Set<String> DDL_VERBS = Set.of("CREATE", "ALTER", "DROP", "TRUNCATE", "RENAME", "COMMENT");

    // What a deny rule's table_pattern also reads in the raw text, comments and string literals included.
    private static final List<Pattern> RAW_TABLE_TARGETS = List.of(
            Pattern.compile("\\b(?:from|join)\\s+([a-zA-Z_][\\w$]*(?:\\.[a-zA-Z_][\\w$]*)*)", Pattern.CASE_INSENSITIVE),
            Pattern.compile("\\b(?:TABLE|INTO)\\s+([a-zA-Z_][\\w$]*(?:\\.[a-zA-Z_][\\w$]*)*)", Pattern.CASE_INSENSITIVE),
            Pattern.compile("^\\s*UPDATE\\s+([a-zA-Z_][\\w$]*(?:\\.[a-zA-Z_][\\w$]*)*)", Pattern.CASE_INSENSITIVE));

    private static final SqlStatements.Operation NO_COMMAND = new SqlStatements.Operation("", null);

    public enum Action { ALLOW, DENY }

    public record Rule(long id, int priority, Action action, String statementType, Pattern tablePattern,
            Pattern sqlPattern, String description) {

        boolean matchesStatementType(SqlStatements.Operation operation) {
            String wanted = statementType == null ? "" : statementType.trim();
            if (wanted.isEmpty() || wanted.equals("*") || wanted.equalsIgnoreCase("ANY")) {
                return true;
            }
            if (wanted.equalsIgnoreCase(operation.verb())
                    || (wanted.equalsIgnoreCase("DDL") && DDL_VERBS.contains(operation.verb()))
                    // "TABLE t" is "SELECT * FROM t".
                    || (wanted.equalsIgnoreCase("SELECT") && operation.verb().equals("TABLE"))) {
                return true;
            }
            // "WITH ... DELETE" is a DELETE. A WITH rule denies it too, but only allows a WITH ... SELECT.
            return wanted.equalsIgnoreCase(operation.prefix())
                    && (action == Action.DENY || operation.verb().equals("SELECT"));
        }

        boolean matchesTables(List<SqlTableReferences.Reference> references, String rawSql) {
            if (tablePattern == null) {
                return true;
            }
            for (SqlTableReferences.Reference reference : references) {
                if (tablePattern.matcher(reference.name()).find()) {
                    return true;
                }
            }
            if (action != Action.DENY) {
                return false;
            }
            for (Pattern target : RAW_TABLE_TARGETS) {
                Matcher m = target.matcher(rawSql);
                while (m.find()) {
                    if (tablePattern.matcher(m.group(1)).find()) {
                        return true;
                    }
                }
            }
            return false;
        }

        boolean matchesSql(String code, String rawSql) {
            return sqlPattern == null || sqlPattern.matcher(code).find()
                    || (action == Action.DENY && sqlPattern.matcher(rawSql).find());
        }
    }

    private volatile List<Rule> rules;

    public FirewallStage(List<Rule> rules) {
        this.rules = List.copyOf(rules);
    }

    public void reloadRules(List<Rule> newRules) {
        this.rules = List.copyOf(newRules);
        log.info("firewall: reloaded {} rule(s)", newRules.size());
    }

    public static FirewallStage fromConfig(String spec) {
        List<Rule> parsed = new java.util.ArrayList<>();
        if (spec != null && !spec.isBlank()) {
            long id = 1;
            for (String entry : spec.split(",")) {
                int idx = entry.lastIndexOf(':');
                if (idx <= 0) {
                    continue;
                }
                Pattern pattern = Pattern.compile(entry.substring(0, idx).trim(), Pattern.CASE_INSENSITIVE);
                Action action = "deny".equalsIgnoreCase(entry.substring(idx + 1).trim()) ? Action.DENY : Action.ALLOW;
                parsed.add(new Rule(id++, 100, action, null, null, pattern, null));
            }
        }
        return new FirewallStage(parsed);
    }

    @Override
    public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
        checkExternal(statement);
        return next.proceed(statement);
    }

    @Override
    public void checkExternal(Statement statement) throws SQLException {
        String sql = statement.sqlText();
        List<Rule> currentRules = rules;
        boolean separated = sql.indexOf(';') >= 0;
        if (currentRules.isEmpty() && !separated) {
            return;
        }
        List<SqlLexer.Reading> readings = SqlLexer.readings(sql, statement.sourceDialect());
        if (separated && (STACKED_QUERY.matcher(sql).find()
                || readings.stream().anyMatch(r -> SqlStatements.hasLaterStatement(r, STACKED_VERBS)))) {
            log.warn("firewall: rejecting statement -- stacked-query pattern detected");
            PolicyDecisionLog.get().record("SQL firewall", statement.accessContext().userId(), sql, "Block",
                    "Stacked-query pattern");
            throw ErrorCatalog.sqlExceptionWithState("ERR_FIREWALL_STACKED_QUERY", "42000");
        }
        if (currentRules.isEmpty()) {
            return;
        }
        for (SqlLexer.Reading reading : readings) {
            List<SqlTableReferences.Reference> tables = SqlTableReferences.references(reading);
            Set<SqlStatements.Operation> operations = SqlStatements.operations(reading, statement.sourceDialect());
            for (SqlStatements.Operation operation : operations.isEmpty() ? Set.of(NO_COMMAND) : operations) {
                for (Rule rule : currentRules) {
                    if (rule.matchesStatementType(operation) && rule.matchesTables(tables, sql)
                            && rule.matchesSql(reading.code(), sql)) {
                        if (rule.action() == Action.DENY) {
                            throw denied(statement, rule);
                        }
                        break;
                    }
                }
            }
        }
    }

    private static SQLException denied(Statement statement, Rule rule) {
        log.warn("firewall: rejecting statement -- matched deny rule id={} ({})",
                rule.id(), rule.description() == null ? "no description" : rule.description());
        PolicyDecisionLog.get().record("SQL firewall", statement.accessContext().userId(), statement.sqlText(), "Block",
                "Deny rule #" + rule.id() + (rule.description() == null ? "" : ": " + rule.description()));
        return ErrorCatalog.sqlExceptionWithState("ERR_FIREWALL_RULE_MATCH", "42000",
                rule.description() == null ? "" : ": " + rule.description());
    }
}
