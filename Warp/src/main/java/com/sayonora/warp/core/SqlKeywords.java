package com.sayonora.warp.core;

import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Finds the verb of a SQL statement. Statements routinely arrive with a comment in front (sqlcommenter, Hibernate's
 * {@code use_sql_comments}, APM agents) or a {@code WITH} clause, so "the first token of the text" is not the verb:
 * anything that has to know which statement it is looking at -- a front end building its reply, say -- must look past
 * them.
 */
public final class SqlKeywords {

    private SqlKeywords() {
    }

    /**
     * The first word of {@code sql} after any whitespace, {@code --} line comments and block comments, upper-cased.
     * Empty when no letter comes next (an empty or comment-only string, an unterminated comment, a leading parenthesis).
     *
     * @param dialect the dialect {@code sql} is written in; PostgreSQL and SQL Server nest block comments, the
     *     others end a block comment at its first terminator
     */
    public static String leading(String sql, SourceDialect dialect) {
        int start = skipBlank(sql, 0, nestsBlockComments(dialect));
        int end = start;
        while (end < sql.length() && Character.isLetter(sql.charAt(end))) {
            end++;
        }
        return sql.substring(start, end).toUpperCase(Locale.ROOT);
    }

    /** The words that can begin the statement a {@code WITH} clause is attached to. */
    private static final Set<String> AFTER_WITH_CLAUSE = Set.of("SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "VALUES", "TABLE");

    /**
     * What comes before a name inside a {@code WITH} clause (a table expression's, or a {@code SEARCH}/{@code CYCLE}
     * column's). Such a name may be spelled like a verb: {@code INSERT}, {@code UPDATE}, {@code DELETE} and
     * {@code MERGE} are not reserved words in PostgreSQL.
     */
    private static final Set<String> BEFORE_A_NAME = Set.of("WITH", "RECURSIVE", ",", "BY", "CYCLE", "SET", "USING");

    /**
     * The verb that says what {@code sql} does: {@link #leading}, except that a {@code WITH} clause is looked through
     * to the statement it is attached to, so {@code WITH x AS (...) UPDATE t ...} is an {@code UPDATE}. Stays
     * {@code WITH} when no such statement can be found.
     */
    public static String verb(String sql, SourceDialect dialect) {
        String first = leading(sql, dialect);
        if (!first.equals("WITH")) {
            return first;
        }
        boolean nested = nestsBlockComments(dialect);
        int depth = 0;
        String previous = first;
        int i = skipBlank(sql, 0, nested) + first.length();
        while ((i = skipBlank(sql, i, nested)) < sql.length()) {
            char c = sql.charAt(i);
            int end = i + 1;
            if (Character.isLetter(c) || c == '_') {
                while (end < sql.length() && isNameCharacter(sql.charAt(end))) {
                    end++;
                }
                String word = sql.substring(i, end).toUpperCase(Locale.ROOT);
                if (depth == 0 && AFTER_WITH_CLAUSE.contains(word) && !BEFORE_A_NAME.contains(previous)) {
                    return word;
                }
                if (word.equals("E") && sql.startsWith("'", end)) {
                    end = afterQuoted(sql, end, true);
                }
                previous = word;
            } else {
                if (c == '\'' || c == '"') {
                    end = afterQuoted(sql, i, false);
                } else if (c == '$') {
                    end = afterDollarQuoted(sql, i);
                } else if (c == '(') {
                    depth++;
                } else if (c == ')') {
                    depth--;
                }
                previous = String.valueOf(c);
            }
            i = end;
        }
        return first;
    }

    private static boolean nestsBlockComments(SourceDialect dialect) {
        return dialect == SourceDialect.POSTGRES || dialect == SourceDialect.SQL_SERVER;
    }

    private static boolean isNameCharacter(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$';
    }

    /** The index of the first character at or after {@code from} that is neither whitespace nor part of a comment. */
    private static int skipBlank(String sql, int from, boolean nested) {
        int n = sql.length();
        int i = from;
        while (i < n) {
            if (Character.isWhitespace(sql.charAt(i))) {
                i++;
            } else if (sql.startsWith("--", i)) {
                while (i < n && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
                    i++;
                }
            } else if (sql.startsWith("/*", i)) {
                i = afterBlockComment(sql, i, nested);
            } else {
                break;
            }
        }
        return i;
    }

    /**
     * The index just past the string or quoted name that opens at {@code start}, or the end of {@code sql} if it never
     * closes. A doubled quote stays inside; so does a backslash-escaped one when {@code backslashEscapes}.
     */
    private static int afterQuoted(String sql, int start, boolean backslashEscapes) {
        char quote = sql.charAt(start);
        int i = start + 1;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (backslashEscapes && c == '\\') {
                i += 2;
            } else if (c != quote) {
                i++;
            } else if (i + 1 < sql.length() && sql.charAt(i + 1) == quote) {
                i += 2;
            } else {
                return i + 1;
            }
        }
        return sql.length();
    }

    private static final Pattern DOLLAR_QUOTE = Pattern.compile("\\$(?:[\\p{L}_][\\p{L}\\p{N}_]*)?\\$");

    /** The index just past the dollar-quoted string at {@code start}; just past the {@code $} if none opens there. */
    private static int afterDollarQuoted(String sql, int start) {
        Matcher open = DOLLAR_QUOTE.matcher(sql).region(start, sql.length());
        if (!open.lookingAt()) {
            return start + 1;
        }
        int close = sql.indexOf(open.group(), open.end());
        return close < 0 ? sql.length() : close + open.group().length();
    }

    /** The index just past the block comment that opens at {@code start}, or the end of {@code sql} if it never closes. */
    private static int afterBlockComment(String sql, int start, boolean nested) {
        int depth = 1;
        int i = start + 2;
        while (i < sql.length()) {
            if (sql.startsWith("*/", i)) {
                i += 2;
                if (--depth == 0) {
                    return i;
                }
            } else if (nested && sql.startsWith("/*", i)) {
                i += 2;
                depth++;
            } else {
                i++;
            }
        }
        return sql.length();
    }
}
