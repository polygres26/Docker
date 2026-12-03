package com.sayonora.warp.core;

import java.util.Locale;
import java.util.Set;

/**
 * Reads a SQL statement past its comments. Statements routinely arrive with them (sqlcommenter, Hibernate's
 * {@code use_sql_comments}, APM agents) in front, at the end or in between, and may open with a {@code WITH} clause, so
 * neither "the first token of the text" nor a pattern over the whole text says what the statement is. Anything that only
 * has to know which statement it is looking at -- a front end building its reply, say -- asks {@link #leading} or
 * {@link #verb}; anything that reads more of the text -- shard routing, say -- reads {@link #blankComments}.
 */
public final class SqlKeywords {

    private SqlKeywords() {
    }

    /**
     * The first word of {@code sql} after any whitespace, {@code --} line comments and block comments, upper-cased.
     * Empty when no letter comes next (an empty or comment-only string, an unterminated comment, a leading parenthesis).
     *
     * @param dialect the dialect {@code sql} is written in; PostgreSQL and SQL Server nest block comments, the
     *     others end a block comment at its first terminator; MySQL also has {@code #} line comments, and wants a
     *     blank after {@code --}
     */
    public static String leading(String sql, SourceDialect dialect) {
        int start = skipBlank(sql, 0, dialect);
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
        int depth = 0;
        String previous = first;
        int i = skipBlank(sql, 0, dialect) + first.length();
        while ((i = skipBlank(sql, i, dialect)) < sql.length()) {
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
    private static int skipBlank(String sql, int from, SourceDialect dialect) {
        int n = sql.length();
        int i = from;
        while (i < n) {
            if (Character.isWhitespace(sql.charAt(i))) {
                i++;
            } else if (startsLineComment(sql, i, dialect)) {
                i = lineEnd(sql, i);
            } else if (sql.startsWith("/*", i)) {
                i = afterBlockComment(sql, i, nestsBlockComments(dialect));
            } else {
                break;
            }
        }
        return i;
    }

    /**
     * The index just past the string or quoted name ({@code [bracketed]} too) that opens at {@code start}, or the end of
     * {@code sql} if it never closes. A doubled closing quote stays inside; so does a backslash-escaped one when
     * {@code backslashEscapes}.
     */
    private static int afterQuoted(String sql, int start, boolean backslashEscapes) {
        char close = sql.charAt(start) == '[' ? ']' : sql.charAt(start);
        int i = start + 1;
        while (i < sql.length()) {
            char c = sql.charAt(i);
            if (backslashEscapes && c == '\\') {
                i += 2;
            } else if (c != close) {
                i++;
            } else if (i + 1 < sql.length() && sql.charAt(i + 1) == close) {
                i += 2;
            } else {
                return i + 1;
            }
        }
        return sql.length();
    }

    /**
     * {@code sql} with every comment overwritten by blanks: the same length, line breaks kept, string literals and quoted
     * identifiers untouched. A position found in the result is the same position in {@code sql}, so a parser can read the
     * result and cut the original, which keeps the comments (and optimizer hints) on what is sent on to a backend.
     *
     * @param dialect the dialect {@code sql} is written in, which decides what is a comment (see {@link #leading}) and
     *     what is quoted text
     */
    public static String blankComments(String sql, SourceDialect dialect) {
        boolean mysql = dialect == SourceDialect.MYSQL;
        if (sql.indexOf("--") < 0 && sql.indexOf("/*") < 0 && !(mysql && sql.indexOf('#') >= 0)) {
            return sql;
        }
        char[] out = sql.toCharArray();
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            if (startsLineComment(sql, i, dialect) || sql.startsWith("/*", i)) {
                int end = c == '/' ? afterBlockComment(sql, i, nestsBlockComments(dialect)) : lineEnd(sql, i);
                for (; i < end; i++) {
                    if (out[i] != '\n' && out[i] != '\r') {
                        out[i] = ' ';
                    }
                }
            } else if (c == '\'') {
                i = afterQuoted(sql, i, mysql || dialect == SourceDialect.POSTGRES && isEscapeString(sql, i));
            } else if (c == '"') {
                i = afterQuoted(sql, i, mysql);
            } else if (c == '`' || c == '[' && dialect == SourceDialect.SQL_SERVER) {
                i = afterQuoted(sql, i, false);
            } else if (c == '$' && dialect == SourceDialect.POSTGRES) {
                i = afterDollarQuoted(sql, i);
            } else if ((c == 'q' || c == 'Q') && dialect == SourceDialect.ORACLE) {
                i = afterAlternativeQuoted(sql, i);
            } else {
                i++;
            }
        }
        return new String(out);
    }

    private static boolean startsLineComment(String sql, int i, SourceDialect dialect) {
        if (dialect != SourceDialect.MYSQL) {
            return sql.startsWith("--", i);
        }
        // MySQL reads 5--1 as five minus minus one
        return sql.charAt(i) == '#' || sql.startsWith("--", i)
                && (i + 2 == sql.length() || Character.isWhitespace(sql.charAt(i + 2)) || Character.isISOControl(sql.charAt(i + 2)));
    }

    private static int lineEnd(String sql, int i) {
        while (i < sql.length() && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
            i++;
        }
        return i;
    }

    /** Whether the quote at {@code quote} opens a PostgreSQL {@code E'...'} string. */
    private static boolean isEscapeString(String sql, int quote) {
        return quote > 0 && (sql.charAt(quote - 1) == 'e' || sql.charAt(quote - 1) == 'E')
                && (quote == 1 || !isNameCharacter(sql.charAt(quote - 2)));
    }

    /** Past a PostgreSQL {@code $tag$...$tag$} string if one opens at {@code start}, else past the {@code $} alone. */
    private static int afterDollarQuoted(String sql, int start) {
        if (start > 0 && isNameCharacter(sql.charAt(start - 1))) {
            return start + 1;
        }
        int i = start + 1;
        if (i < sql.length() && (Character.isLetter(sql.charAt(i)) || sql.charAt(i) == '_')) {
            while (i < sql.length() && (Character.isLetterOrDigit(sql.charAt(i)) || sql.charAt(i) == '_')) {
                i++;
            }
        }
        if (i >= sql.length() || sql.charAt(i) != '$') {
            return start + 1;
        }
        String tag = sql.substring(start, i + 1);
        int close = sql.indexOf(tag, i + 1);
        return close < 0 ? sql.length() : close + tag.length();
    }

    /** Past an Oracle {@code q'[...]'} string if one opens at {@code start}, else past the {@code q} alone. */
    private static int afterAlternativeQuoted(String sql, int start) {
        boolean national = start > 0 && (sql.charAt(start - 1) == 'n' || sql.charAt(start - 1) == 'N');
        int word = national ? start - 1 : start;
        if (start + 2 >= sql.length() || sql.charAt(start + 1) != '\'' || word > 0 && isNameCharacter(sql.charAt(word - 1))) {
            return start + 1;
        }
        char open = sql.charAt(start + 2);
        int pair = "[({<".indexOf(open);
        int end = sql.indexOf((pair < 0 ? open : "])}>".charAt(pair)) + "'", start + 3);
        return end < 0 ? sql.length() : end + 2;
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
