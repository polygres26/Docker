package com.sayonora.warp.core;

import java.util.Locale;

/**
 * Finds the verb of a SQL statement. Statements routinely arrive with a comment in front (sqlcommenter, Hibernate's
 * {@code use_sql_comments}, APM agents), so "the first token of the text" is not the verb: anything that has to know
 * which statement it is looking at -- a front end building its reply, say -- must look past the comments.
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
        boolean nested = dialect == SourceDialect.POSTGRES || dialect == SourceDialect.SQL_SERVER;
        int n = sql.length();
        int i = 0;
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
        int end = i;
        while (end < n && Character.isLetter(sql.charAt(end))) {
            end++;
        }
        return sql.substring(i, end).toUpperCase(Locale.ROOT);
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
