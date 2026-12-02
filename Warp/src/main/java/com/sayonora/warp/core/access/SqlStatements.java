package com.sayonora.warp.core.access;

import com.sayonora.warp.core.SourceDialect;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * What a statement does, read from its {@link SqlLexer} tokens: the commands it performs, whatever stands in
 * front of them (comments, parentheses, a {@code WITH} clause, {@code EXPLAIN ANALYZE}).
 */
public final class SqlStatements {

    /**
     * A command a statement performs.
     *
     * @param verb the command's keyword, upper case; empty if the statement does not start with one
     * @param prefix {@code WITH} if a common table expression list precedes the command, otherwise {@code null}
     */
    public record Operation(String verb, String prefix) {
    }

    private static final Set<String> MAIN_VERBS = Set.of(
            "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "REPLACE", "UPSERT", "VALUES", "TABLE");

    private static final Set<String> DATA_CHANGES = Set.of("INSERT", "UPDATE", "DELETE", "MERGE");

    // Reserved words in T-SQL, which needs no ";" between the statements of a batch.
    private static final Set<String> TSQL_BATCH_VERBS = Set.of(
            "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "DROP", "ALTER", "CREATE", "EXEC", "EXECUTE",
            "BACKUP", "RESTORE", "SHUTDOWN", "KILL", "DBCC");

    private static final Set<String> ROUTINES = Set.of(
            "PROC", "PROCEDURE", "FUNCTION", "TRIGGER", "VIEW", "PACKAGE", "TYPE");

    private SqlStatements() {
    }

    /** The statements of a text, split at {@code ;}; empty ones are left out. */
    public static List<List<SqlLexer.Token>> split(List<SqlLexer.Token> tokens) {
        List<List<SqlLexer.Token>> statements = new ArrayList<>();
        int from = 0;
        for (int i = 0; i <= tokens.size(); i++) {
            if (i == tokens.size() || tokens.get(i).is(';')) {
                if (i > from) {
                    statements.add(tokens.subList(from, i));
                }
                from = i + 1;
            }
        }
        return statements;
    }

    /** Every command the text performs, as far as its words tell. */
    public static Set<Operation> operations(SqlLexer.Reading reading, SourceDialect dialect) {
        SqlLexer.Family family = SqlLexer.family(dialect);
        Set<Operation> operations = new LinkedHashSet<>();
        List<List<SqlLexer.Token>> statements = split(reading.tokens());
        for (int i = 0; i < statements.size(); i++) {
            List<SqlLexer.Token> statement = statements.get(i);
            Set<Operation> leading = leading(statement, 0);
            if (i > 0) {
                leading.removeIf(o -> o.verb().equals("END"));
            }
            operations.addAll(leading);
            addNestedChanges(statement, operations);
            if (family == SqlLexer.Family.SQL_SERVER) {
                addBatchVerbs(statement, operations);
            }
            // What follows the first ";" of a PL/SQL unit is its body, not another command.
            if (i == 0 && family == SqlLexer.Family.ORACLE && (definesRoutine(statement)
                    || leading.stream().anyMatch(o -> o.verb().equals("BEGIN") || o.verb().equals("DECLARE")))) {
                break;
            }
        }
        return operations;
    }

    /** Whether any statement after the first starts with one of {@code verbs}. */
    public static boolean hasLaterStatement(SqlLexer.Reading reading, Set<String> verbs) {
        List<List<SqlLexer.Token>> statements = split(reading.tokens());
        for (int i = 1; i < statements.size(); i++) {
            for (Operation operation : leading(statements.get(i), 0)) {
                if (verbs.contains(operation.verb())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The command that does one statement's work (the explained one of an {@code EXPLAIN ANALYZE}), or empty. */
    static String command(List<SqlLexer.Token> statement) {
        return leading(statement, 0).stream().map(Operation::verb).reduce((first, second) -> second).orElse("");
    }

    private static int skipOpeners(List<SqlLexer.Token> s, int from) {
        int i = from;
        // "(" and the JDBC escape openers of "{call p}" and "{? = call f}".
        while (i < s.size() && (s.get(i).is('(') || s.get(i).is('{') || s.get(i).is('?') || s.get(i).is('='))) {
            i++;
        }
        return i;
    }

    private static Set<Operation> leading(List<SqlLexer.Token> s, int from) {
        Set<Operation> operations = new LinkedHashSet<>();
        int i = skipOpeners(s, from);
        String verb = word(s, i);
        if (verb.isEmpty()) {
            return operations;
        }
        if (verb.equals("WITH")) {
            int main = afterCommonTables(s, i + 1);
            if (main >= 0) {
                leading(s, main).forEach(o -> operations.add(new Operation(o.verb(), "WITH")));
                return operations;
            }
            operations.add(new Operation(verb, null));
            for (int k = i + 1; k < s.size(); k++) {
                if (DATA_CHANGES.contains(word(s, k))) {
                    operations.add(new Operation(word(s, k), null));
                }
            }
            return operations;
        }
        operations.add(new Operation(verb, null));
        if (verb.equals("EXPLAIN") || verb.equals("DESCRIBE") || verb.equals("DESC")) {
            int explained = analyzedStatement(s, i + 1);
            if (explained >= 0) {
                operations.addAll(leading(s, explained));
            }
        } else if (verb.equals("PREPARE")) {
            // "PREPARE name AS DELETE ...": the DELETE runs at an EXECUTE that does not name it.
            for (int k = i + 1; k + 1 < s.size(); k++) {
                if (word(s, k).equals("AS")) {
                    operations.addAll(leading(s, k + 1));
                    break;
                }
            }
        }
        return operations;
    }

    /** The offset of the command that follows a {@code WITH} clause, or -1. */
    private static int afterCommonTables(List<SqlLexer.Token> s, int from) {
        int depth = 0;
        boolean inBody = false;
        boolean bodyClosed = false;
        boolean anyBody = false;
        for (int k = from; k < s.size(); k++) {
            SqlLexer.Token t = s.get(k);
            if (t.is('(')) {
                if (depth == 0) {
                    if (bodyClosed) {
                        return k;
                    }
                    String before = word(s, k - 1);
                    inBody = before.equals("AS") || before.equals("MATERIALIZED");
                }
                depth++;
            } else if (t.is(')')) {
                depth--;
                if (depth == 0 && inBody) {
                    inBody = false;
                    bodyClosed = true;
                    anyBody = true;
                }
            } else if (depth == 0) {
                if (t.is(',')) {
                    bodyClosed = false;
                } else if (bodyClosed && MAIN_VERBS.contains(t.word())) {
                    return k;
                }
            }
        }
        if (!anyBody) {
            for (int k = from; k < s.size(); k++) {
                if (MAIN_VERBS.contains(word(s, k))) {
                    return k;
                }
            }
        }
        return -1;
    }

    /** The offset of the statement an {@code EXPLAIN ANALYZE} runs, or -1 if the {@code EXPLAIN} runs nothing. */
    private static int analyzedStatement(List<SqlLexer.Token> s, int from) {
        boolean analyze = false;
        int k = from;
        if (k + 1 < s.size() && s.get(k).is('(') && !s.get(k + 1).is('(')
                && !MAIN_VERBS.contains(word(s, k + 1)) && !word(s, k + 1).equals("WITH")) {
            while (k < s.size() && !s.get(k).is(')')) {
                analyze |= word(s, k).equals("ANALYZE") || word(s, k).equals("ANALYSE");
                k++;
            }
            k++;
        }
        while (k < s.size()) {
            String w = word(s, k);
            if (w.equals("ANALYZE") || w.equals("ANALYSE")) {
                analyze = true;
            } else if (!(s.get(k).is('=') || Set.of("VERBOSE", "EXTENDED", "PARTITIONS", "FORMAT", "TREE", "JSON",
                    "TRADITIONAL").contains(w))) {
                break;
            }
            k++;
        }
        return analyze && k < s.size() ? k : -1;
    }

    /** {@code (DELETE FROM ...)}: a data-modifying common table expression or a composable DML subquery. */
    private static void addNestedChanges(List<SqlLexer.Token> s, Set<Operation> operations) {
        for (int k = 1; k + 1 < s.size(); k++) {
            String w = word(s, k);
            if (s.get(k - 1).is('(') && DATA_CHANGES.contains(w) && s.get(k + 1).isName()
                    && operations.stream().noneMatch(o -> o.verb().equals(w))) {
                operations.add(new Operation(w, null));
            }
        }
    }

    private static void addBatchVerbs(List<SqlLexer.Token> s, Set<Operation> operations) {
        // CREATE/ALTER PROCEDURE, VIEW, ... is alone in its batch: the rest of it is a definition.
        if (definesRoutine(s)) {
            return;
        }
        boolean privileges = false;
        for (int k = 0; k < s.size(); k++) {
            String w = word(s, k);
            String before = word(s, k - 1);
            if ((w.equals("GRANT") || w.equals("REVOKE") || w.equals("DENY")) && !before.equals("WITH")) {
                addVerb(operations, w);
                privileges = true;
            } else if (privileges) {
                // "GRANT SELECT, UPDATE ON t": privilege names, not commands.
                privileges = !(w.equals("ON") || w.equals("TO") || w.equals("FROM"));
            } else if (TSQL_BATCH_VERBS.contains(w)) {
                String after = word(s, k + 1);
                boolean clause = isReferentialAction(s, k) || before.equals("FOR") || before.equals("THEN")
                        || (k > 0 && s.get(k - 1).is('.'))
                        || (w.equals("UPDATE") && k + 1 < s.size() && s.get(k + 1).is('('))
                        || (w.equals("MERGE") && after.equals("JOIN"))
                        || ((w.equals("DROP") || w.equals("ALTER"))
                                && (after.equals("COLUMN") || after.equals("CONSTRAINT")));
                if (!clause) {
                    addVerb(operations, w);
                }
            }
        }
    }

    private static void addVerb(Set<Operation> operations, String verb) {
        if (operations.stream().noneMatch(o -> o.verb().equals(verb))) {
            operations.add(new Operation(verb, null));
        }
    }

    private static boolean definesRoutine(List<SqlLexer.Token> s) {
        int i = skipOpeners(s, 0);
        if (!word(s, i).equals("CREATE") && !word(s, i).equals("ALTER")) {
            return false;
        }
        for (int k = i + 1; k < Math.min(s.size(), i + 6); k++) {
            if (ROUTINES.contains(word(s, k))) {
                return true;
            }
        }
        return false;
    }

    private static final Set<String> AFTER_ON_ACTION = Set.of(
            "CASCADE", "SET", "NO", "RESTRICT", "CURRENT_TIMESTAMP", "NOW", "LOCALTIME", "LOCALTIMESTAMP");

    /** {@code ON DELETE CASCADE}, {@code ON UPDATE CURRENT_TIMESTAMP}: part of a column or key definition. */
    static boolean isReferentialAction(List<SqlLexer.Token> s, int k) {
        return word(s, k - 1).equals("ON") && AFTER_ON_ACTION.contains(word(s, k + 1));
    }

    static String word(List<SqlLexer.Token> s, int i) {
        return i >= 0 && i < s.size() ? s.get(i).word() : "";
    }
}
