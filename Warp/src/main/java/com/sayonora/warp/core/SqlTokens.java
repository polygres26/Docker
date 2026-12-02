package com.sayonora.warp.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Splits SQL text into words, quoted identifiers, string literals and symbols, dropping whitespace and comments, for
 * recognising the statements a front end runs itself (transaction control, savepoints). Those must be recognised as
 * whole statements: finding a keyword somewhere in the text is not enough, because it may sit in a comment or a literal.
 *
 * <p>Comment and quoting rules follow the client's dialect: {@code #} comments and backtick identifiers for MySQL (where
 * {@code --} needs a following blank), nested block comments for Postgres and SQL Server, {@code [name]} for SQL Server.
 */
public final class SqlTokens {

    public enum Type { WORD, QUOTED, STRING, SYMBOL }

    /** One token. {@code value} is the text without its quotes, with doubled closing quotes undoubled. */
    public record Token(Type type, String value, char quote) {

        /** True if this is the unquoted word {@code keyword}, in any case. */
        public boolean is(String keyword) {
            return type == Type.WORD && value.equalsIgnoreCase(keyword);
        }

        public boolean isSymbol(char symbol) {
            return type == Type.SYMBOL && value.charAt(0) == symbol;
        }
    }

    private SqlTokens() {
    }

    /** The first word after any whitespace and comments, in lower case; empty if the text does not start with one. */
    public static String firstWord(SourceDialect dialect, String sql) {
        int start = skipBlank(dialect, sql, 0);
        if (start < 0) {
            return "";
        }
        int end = start;
        while (end < sql.length() && isWordChar(dialect, sql.charAt(end))) {
            end++;
        }
        return sql.substring(start, end).toLowerCase(Locale.ROOT);
    }

    /** All tokens of {@code sql}, or null if a comment, literal or quoted identifier is not terminated. */
    public static List<Token> tokenize(SourceDialect dialect, String sql) {
        List<Token> tokens = new ArrayList<>();
        int i = 0;
        int length = sql.length();
        while (true) {
            i = skipBlank(dialect, sql, i);
            if (i < 0) {
                return null;
            }
            if (i >= length) {
                return tokens;
            }
            char c = sql.charAt(i);
            char closing = closingQuote(dialect, c);
            String dollarTag = dialect == SourceDialect.POSTGRES && c == '$' ? dollarTag(sql, i) : null;
            if (dollarTag != null) {
                int end = sql.indexOf(dollarTag, i + dollarTag.length());
                if (end < 0) {
                    return null;
                }
                tokens.add(new Token(Type.STRING, sql.substring(i + dollarTag.length(), end), '$'));
                i = end + dollarTag.length();
            } else if (closing != 0) {
                StringBuilder value = new StringBuilder();
                boolean backslashEscapes = (dialect == SourceDialect.MYSQL && c != '`')
                        || (dialect == SourceDialect.POSTGRES && c == '\'' && isEscapeString(sql, i));
                int j = i + 1;
                while (true) {
                    if (j >= length) {
                        return null;
                    }
                    char d = sql.charAt(j);
                    if (backslashEscapes && d == '\\' && j + 1 < length) {
                        value.append(sql.charAt(j + 1));
                        j += 2;
                    } else if (d != closing) {
                        value.append(d);
                        j++;
                    } else if (j + 1 < length && sql.charAt(j + 1) == closing) {
                        value.append(closing);
                        j += 2;
                    } else {
                        break;
                    }
                }
                tokens.add(new Token(c == '\'' ? Type.STRING : Type.QUOTED, value.toString(), c));
                i = j + 1;
            } else if (isWordChar(dialect, c)) {
                int j = i + 1;
                while (j < length && isWordChar(dialect, sql.charAt(j))) {
                    j++;
                }
                tokens.add(new Token(Type.WORD, sql.substring(i, j), (char) 0));
                i = j;
            } else {
                tokens.add(new Token(Type.SYMBOL, String.valueOf(c), (char) 0));
                i++;
            }
        }
    }

    /** {@code tokens} without the semicolons at the end. */
    public static List<Token> withoutTrailingSemicolons(List<Token> tokens) {
        int end = tokens.size();
        while (end > 0 && tokens.get(end - 1).isSymbol(';')) {
            end--;
        }
        return tokens.subList(0, end);
    }

    /** The Postgres dollar-quote delimiter ({@code $$}, {@code $tag$}) starting at {@code at}, or null. */
    private static String dollarTag(String sql, int at) {
        int i = at + 1;
        while (i < sql.length() && (Character.isLetter(sql.charAt(i)) || sql.charAt(i) == '_'
                || (i > at + 1 && Character.isDigit(sql.charAt(i))))) {
            i++;
        }
        return i < sql.length() && sql.charAt(i) == '$' ? sql.substring(at, i + 1) : null;
    }

    /** Whether the quote at {@code quote} belongs to a Postgres {@code E'...'} string, where a backslash escapes. */
    private static boolean isEscapeString(String sql, int quote) {
        return quote > 0 && (sql.charAt(quote - 1) == 'e' || sql.charAt(quote - 1) == 'E')
                && (quote == 1 || !isWordChar(SourceDialect.POSTGRES, sql.charAt(quote - 2)));
    }

    private static boolean isWordChar(SourceDialect dialect, char c) {
        if (Character.isLetterOrDigit(c) || c == '_' || c == '$') {
            return true;
        }
        if (dialect == SourceDialect.SQL_SERVER) {
            return c == '#' || c == '@';
        }
        return dialect == SourceDialect.ORACLE && c == '#';
    }

    private static char closingQuote(SourceDialect dialect, char c) {
        if (c == '\'' || c == '"') {
            return c;
        }
        if (c == '`' && dialect == SourceDialect.MYSQL) {
            return c;
        }
        return c == '[' && dialect == SourceDialect.SQL_SERVER ? ']' : 0;
    }

    /** The index of the next character that is neither blank nor inside a comment, or -1 for an unterminated comment. */
    private static int skipBlank(SourceDialect dialect, String sql, int from) {
        int i = from;
        int length = sql.length();
        while (i < length) {
            char c = sql.charAt(i);
            char next = i + 1 < length ? sql.charAt(i + 1) : 0;
            if (Character.isWhitespace(c)) {
                i++;
            } else if (c == '-' && next == '-' && (dialect != SourceDialect.MYSQL || i + 2 >= length
                    || sql.charAt(i + 2) <= ' ')) {
                i = endOfLine(sql, i);
            } else if (c == '#' && dialect == SourceDialect.MYSQL) {
                i = endOfLine(sql, i);
            } else if (c == '/' && next == '*') {
                boolean nests = dialect == SourceDialect.POSTGRES || dialect == SourceDialect.SQL_SERVER;
                int depth = 1;
                i += 2;
                while (depth > 0) {
                    if (i + 1 >= length) {
                        return -1;
                    }
                    if (sql.charAt(i) == '*' && sql.charAt(i + 1) == '/') {
                        depth--;
                        i += 2;
                    } else if (nests && sql.charAt(i) == '/' && sql.charAt(i + 1) == '*') {
                        depth++;
                        i += 2;
                    } else {
                        i++;
                    }
                }
            } else {
                return i;
            }
        }
        return length;
    }

    private static int endOfLine(String sql, int from) {
        int newline = sql.indexOf('\n', from);
        return newline < 0 ? sql.length() : newline + 1;
    }
}
