package com.sayonora.warp.core.access;

import com.sayonora.warp.core.SourceDialect;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The tables a statement names, and what it does with each. */
public final class SqlTableReferences {

    public enum Role {
        /** Read: after {@code FROM}, {@code JOIN} or {@code USING}. */
        READ,
        /** The target of an {@code UPDATE}. */
        UPDATE,
        /** The target of a {@code DELETE} written without {@code FROM}. */
        DELETE,
        /** Rows are added to it. */
        INSERT,
        /** Rows are read or changed by a command no {@code WHERE} clause can narrow ({@code MERGE}, {@code TRUNCATE}). */
        UNFILTERABLE,
        /** Named by DDL or another command that neither reads nor changes particular rows. */
        SCHEMA
    }

    /** {@code name} is as written, without quotes, schema parts joined by dots. */
    public record Reference(String name, Role role) {
    }

    private static final Pattern FROM_OR_JOIN = Pattern.compile(
            "\\b(?:from|join)\\s+([a-zA-Z_][\\w$]*(?:\\.[a-zA-Z_][\\w$]*)*)", Pattern.CASE_INSENSITIVE);

    private static final Set<String> NOT_A_TABLE = Set.of(
            "SELECT", "WITH", "VALUES", "ON", "SET", "WHERE", "FROM", "INTO", "AS", "OR", "AND", "OF", "WHEN",
            "THEN", "DO", "USING", "TABLE", "TO", "NULL", "UPDATE", "DELETE", "INSERT", "STDIN", "STDOUT",
            "NOWAIT", "OUTFILE", "DUMPFILE");

    // The words each command allows between itself and the name of its table.
    private static final Set<String> FROM_MODIFIERS = Set.of("ONLY", "LATERAL");
    private static final Set<String> UPDATE_MODIFIERS = Set.of(
            "ONLY", "LOW_PRIORITY", "IGNORE", "OR", "REPLACE", "ROLLBACK", "ABORT", "FAIL", "STATISTICS");
    private static final Set<String> DELETE_MODIFIERS = Set.of("ONLY", "LOW_PRIORITY", "QUICK", "IGNORE");
    private static final Set<String> INSERT_MODIFIERS = Set.of(
            "LOW_PRIORITY", "HIGH_PRIORITY", "DELAYED", "IGNORE", "OR", "REPLACE", "ROLLBACK", "ABORT", "FAIL",
            "OVERWRITE");
    private static final Set<String> INTO_MODIFIERS = Set.of("ONLY", "TEMP", "TEMPORARY", "UNLOGGED", "STRICT");
    private static final Set<String> TABLE_MODIFIERS = Set.of("ONLY", "IF", "NOT", "EXISTS");

    // After one of these, what looked like a modifier was the table's own name: "UPDATE statistics SET ...".
    private static final Set<String> AFTER_NAME = Set.of("SET", "VALUES", "SELECT", "WHERE", "WITH", "AS");

    private static final Set<String> LIST_END = Set.of(
            "WHERE", "SET", "FROM", "GROUP", "ORDER", "HAVING", "LIMIT", "UNION", "EXCEPT", "INTERSECT", "MINUS",
            "RETURNING", "WINDOW", "SELECT", "VALUES", "WHEN", "INTO", "OPTION", "OFFSET", "FETCH", "CONNECT", "FOR");

    // "FOR UPDATE", "ON CONFLICT DO UPDATE", "ON DUPLICATE KEY UPDATE", "AFTER DELETE": no table follows.
    private static final Set<String> AFTER_CLAUSE_WORDS = Set.of("FOR", "DO", "THEN", "AFTER", "BEFORE", "KEY", "OF");

    private SqlTableReferences() {
    }

    /** Every table named, in any role. */
    public static Set<String> extract(String sqlText, SourceDialect dialect) {
        Set<String> tables = new LinkedHashSet<>();
        for (Reference reference : references(sqlText, dialect)) {
            tables.add(reference.name());
        }
        return tables;
    }

    /**
     * The references of every {@link SqlLexer#readings reading} of the text. Comments are not read; string
     * literals still are for {@code FROM}/{@code JOIN}, as they may hold SQL the database will run.
     */
    public static Set<Reference> references(String sqlText, SourceDialect dialect) {
        Set<Reference> references = new LinkedHashSet<>();
        if (sqlText == null) {
            return references;
        }
        for (SqlLexer.Reading reading : SqlLexer.readings(sqlText, dialect)) {
            references.addAll(references(reading));
            Set<String> found = new LinkedHashSet<>();
            references.forEach(r -> found.add(r.name()));
            Matcher matcher = FROM_OR_JOIN.matcher(reading.code());
            while (matcher.find()) {
                if (!found.contains(matcher.group(1))) {
                    references.add(new Reference(matcher.group(1), Role.READ));
                }
            }
        }
        return references;
    }

    /** The references in the code of one reading. */
    public static List<Reference> references(SqlLexer.Reading reading) {
        List<Reference> references = new ArrayList<>();
        for (List<SqlLexer.Token> statement : SqlStatements.split(reading.tokens())) {
            scan(statement, references);
        }
        return references;
    }

    private static void scan(List<SqlLexer.Token> s, List<Reference> out) {
        String command = SqlStatements.command(s);
        boolean merge = command.equals("MERGE");
        for (int k = 0; k < s.size(); k++) {
            String w = word(s, k);
            String before = word(s, k - 1);
            switch (w) {
                case "FROM", "JOIN" -> {
                    Role role = merge ? Role.UNFILTERABLE : Role.READ;
                    if (before.equals("DISTINCT")) {
                        // "a IS DISTINCT FROM b, c": what follows the comma is not part of a table list.
                        name(s, k + 1, role, FROM_MODIFIERS, true, out);
                    } else {
                        list(s, k + 1, role, FROM_MODIFIERS, true, out);
                    }
                }
                case "USING" -> {
                    if (merge || command.equals("DELETE")) {
                        list(s, k + 1, merge ? Role.UNFILTERABLE : Role.READ, FROM_MODIFIERS, false, out);
                    }
                }
                case "UPDATE", "DELETE" -> {
                    if (!AFTER_CLAUSE_WORDS.contains(before) && !SqlStatements.isReferentialAction(s, k)
                            && !word(s, k + 1).equals("FROM")) {
                        Role role = merge ? Role.UNFILTERABLE : w.equals("UPDATE") ? Role.UPDATE : Role.DELETE;
                        list(s, k + 1, role, w.equals("UPDATE") ? UPDATE_MODIFIERS : DELETE_MODIFIERS, false, out);
                    }
                }
                case "INSERT" -> {
                    if (!AFTER_CLAUSE_WORDS.contains(before)) {
                        name(s, k + 1, merge ? Role.UNFILTERABLE : Role.INSERT, INSERT_MODIFIERS, false, out);
                    }
                }
                case "REPLACE" -> {
                    if (command.equals("REPLACE") && k == 0) {
                        name(s, k + 1, Role.INSERT, INSERT_MODIFIERS, false, out);
                    }
                }
                case "INTO" -> name(s, k + 1, intoRole(s, k, command), INTO_MODIFIERS, false, out);
                case "MERGE" -> name(s, k + 1, Role.UNFILTERABLE, FROM_MODIFIERS, false, out);
                case "TRUNCATE" -> {
                    int name = word(s, k + 1).equals("TABLE") ? k + 2 : k + 1;
                    list(s, name, Role.UNFILTERABLE, TABLE_MODIFIERS, false, out);
                }
                case "TABLE" -> {
                    if (!before.equals("TRUNCATE")) {
                        // "TABLE t" on its own is a query for every row of t.
                        if (command.equals("TABLE") || k == 0 || s.get(k - 1).is('(') || before.equals("UNION")
                                || before.equals("ALL")) {
                            name(s, k + 1, Role.UNFILTERABLE, TABLE_MODIFIERS, false, out);
                        } else if (before.equals("DROP") || before.equals("LOCK")) {
                            list(s, k + 1, Role.SCHEMA, TABLE_MODIFIERS, false, out);
                        } else {
                            name(s, k + 1, Role.SCHEMA, TABLE_MODIFIERS, false, out);
                        }
                    }
                }
                case "COPY" -> {
                    if (command.equals("COPY") && k == 0) {
                        boolean loads = false;
                        for (int i = 2; i < s.size(); i++) {
                            loads |= word(s, i).equals("FROM");
                        }
                        name(s, k + 1, loads ? Role.INSERT : Role.UNFILTERABLE, Set.of(), false, out);
                    }
                }
                default -> {
                }
            }
        }
    }

    private static Role intoRole(List<SqlLexer.Token> s, int into, String command) {
        for (int k = into - 1; k >= 0 && k >= into - 6; k--) {
            String w = word(s, k);
            if (w.equals("INSERT") || w.equals("REPLACE")) {
                return Role.INSERT;
            }
            if (w.equals("MERGE")) {
                return Role.UNFILTERABLE;
            }
        }
        if (command.equals("MERGE")) {
            return Role.UNFILTERABLE;
        }
        return command.equals("INSERT") || command.equals("REPLACE") ? Role.INSERT : Role.SCHEMA;
    }

    /** A table, and those listed after it with commas. */
    private static void list(List<SqlLexer.Token> s, int from, Role role, Set<String> modifiers,
            boolean mayBeParenthesized, List<Reference> out) {
        int i = name(s, from, role, modifiers, mayBeParenthesized, out);
        if (i < 0) {
            if (!mayBeParenthesized) {
                return;
            }
            i = from; // "FROM (SELECT ...) s, t": the first entry is no table, the next may be
        }
        int within = openings(s, from, i); // parentheses around the list itself, "FROM (a, b)"
        int depth = 0; // parentheses opened since
        while (i < s.size()) {
            SqlLexer.Token t = s.get(i);
            if (t.is('(')) {
                depth++;
            } else if (t.is(')')) {
                if (depth > 0) {
                    depth--;
                } else if (--within < 0) {
                    return;
                }
            } else if (depth == 0 && endsList(s, i)) {
                return;
            } else if (depth == 0 && t.is(',')) {
                int next = name(s, i + 1, role, modifiers, mayBeParenthesized, out);
                if (next >= 0) {
                    within += openings(s, i + 1, next);
                    i = next;
                    continue;
                }
            }
            i++;
        }
    }

    /** A clause word, unless it stands where only a name can: "t offset, u" and "t AS offset" are aliases. */
    private static boolean endsList(List<SqlLexer.Token> s, int i) {
        return LIST_END.contains(s.get(i).word()) && !(i > 0 && s.get(i - 1).is('.')) && !word(s, i - 1).equals("AS")
                && !(i + 1 < s.size() && s.get(i + 1).is(','));
    }

    /** The parentheses left open between two offsets. */
    private static int openings(List<SqlLexer.Token> s, int from, int to) {
        int open = 0;
        for (int i = from; i < to; i++) {
            open += s.get(i).is('(') ? 1 : s.get(i).is(')') ? -1 : 0;
        }
        return open;
    }

    /** Reads a table name at {@code from}; returns the offset after it, or -1 if there is none. */
    private static int name(List<SqlLexer.Token> s, int from, Role role, Set<String> modifiers,
            boolean mayBeParenthesized, List<Reference> out) {
        int i = from;
        int modifier = -1;
        while (i < s.size()) {
            String w = word(s, i);
            if (modifiers.contains(w)) {
                modifier = i++;
            } else if (w.equals("TOP") && i + 1 < s.size() && s.get(i + 1).is('(')) {
                while (i < s.size() && !s.get(i).is(')')) {
                    i++;
                }
                i++;
            } else if (mayBeParenthesized && s.get(i).is('(')) {
                i++;
            } else {
                break;
            }
        }
        if (modifier >= 0 && modifier == i - 1 && (i >= s.size() || s.get(i).is('(') || AFTER_NAME.contains(word(s, i)))) {
            i = modifier;
        }
        if (i >= s.size() || !s.get(i).isName() || NOT_A_TABLE.contains(word(s, i))) {
            return -1;
        }
        String first = s.get(i).text();
        if (s.get(i).type() == SqlLexer.Type.WORD && (first.startsWith("@") || Character.isDigit(first.charAt(0)))) {
            return -1;
        }
        List<String> parts = new ArrayList<>();
        parts.add(first);
        i++;
        while (i < s.size() && s.get(i).is('.')) {
            int next = i + 1;
            // T-SQL "database..table": the schema left out, so only the table's name is certain.
            boolean schemaLeftOut = next < s.size() && s.get(next).is('.');
            if (schemaLeftOut) {
                next++;
            }
            if (next >= s.size() || !s.get(next).isName()) {
                break;
            }
            if (schemaLeftOut) {
                parts.clear();
            }
            parts.add(s.get(next).text());
            i = next + 1;
        }
        out.add(new Reference(String.join(".", parts), role));
        return i;
    }

    private static String word(List<SqlLexer.Token> s, int i) {
        return SqlStatements.word(s, i);
    }
}
