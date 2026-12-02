package com.sayonora.warp.core.access;

import com.sayonora.warp.core.SourceDialect;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.Consumer;

/**
 * Splits SQL into tokens the way the client's dialect reads it, comments dropped, for the SQL firewall and
 * access control. Where the database that runs a statement may read the same text differently (a MySQL
 * version-gated executable comment, an escape rule a session can switch off, a translated backend with other
 * comment rules), {@link #readings} returns each of those readings as well, the dialect's own first. A rule
 * that denies applies if it applies to any reading.
 */
public final class SqlLexer {

    public enum Type {
        WORD, QUOTED, STRING, PUNCT
    }

    /** {@code text} of a quoted identifier is its name without the quotes. {@code start}/{@code end} are offsets. */
    public record Token(Type type, String text, int start, int end) {
        public boolean is(char punctuation) {
            return type == Type.PUNCT && text.charAt(0) == punctuation;
        }

        /** The word in upper case; empty for anything that is not an unquoted word. */
        public String word() {
            return type == Type.WORD ? text.toUpperCase(Locale.ROOT) : "";
        }

        public boolean isName() {
            return type == Type.WORD || type == Type.QUOTED;
        }
    }

    /** One reading of a statement: its tokens, and its text with every comment replaced by a space. */
    public record Reading(List<Token> tokens, String code) {
    }

    enum Family {
        POSTGRES, MYSQL, ORACLE, SQL_SERVER
    }

    static Family family(SourceDialect dialect) {
        if (dialect == SourceDialect.MYSQL || dialect == SourceDialect.SINGLESTORE) {
            return Family.MYSQL;
        }
        if (dialect == SourceDialect.ORACLE) {
            return Family.ORACLE;
        }
        if (dialect == SourceDialect.SQL_SERVER || dialect == SourceDialect.SYNAPSE) {
            return Family.SQL_SERVER;
        }
        return Family.POSTGRES;
    }

    private static final class Options {
        private final Family family;
        private boolean runExecutableComments;
        private boolean backslashEscapes;
        private boolean nestedComments;
        private boolean dashNeedsSpace;
        private boolean carriageReturnEndsComment;

        private Options(Family family) {
            this.family = family;
            runExecutableComments = family == Family.MYSQL;
            backslashEscapes = family == Family.MYSQL;
            dashNeedsSpace = family == Family.MYSQL;
            nestedComments = family == Family.POSTGRES || family == Family.SQL_SERVER;
            carriageReturnEndsComment = family == Family.POSTGRES;
        }
    }

    private record Lexed(List<Token> tokens, boolean complete) {
    }

    private SqlLexer() {
    }

    /** The dialect's own reading first, then every other reading that is complete and differs from it. */
    public static List<Reading> readings(String sql, SourceDialect dialect) {
        Family family = family(dialect);
        Lexed own = lex(sql, new Options(family));
        List<Reading> readings = new ArrayList<>();
        readings.add(new Reading(own.tokens(), code(sql, own.tokens())));

        List<Consumer<Options>> doubts = doubts(sql, family);
        List<Options> others = new ArrayList<>();
        for (Consumer<Options> doubt : doubts) {
            Options options = new Options(family);
            doubt.accept(options);
            others.add(options);
        }
        if (doubts.size() > 1) {
            Options all = new Options(family);
            doubts.forEach(doubt -> doubt.accept(all));
            others.add(all);
        }
        for (Options options : others) {
            Lexed other = lex(sql, options);
            if (other.complete() && readings.stream().noneMatch(r -> r.tokens().equals(other.tokens()))) {
                readings.add(new Reading(other.tokens(), code(sql, other.tokens())));
            }
        }
        return readings;
    }

    private static List<Consumer<Options>> doubts(String sql, Family family) {
        List<Consumer<Options>> doubts = new ArrayList<>();
        boolean backslash = sql.indexOf('\\') >= 0;
        int firstComment = sql.indexOf("/*");
        boolean twoComments = firstComment >= 0 && sql.indexOf("/*", firstComment + 2) >= 0;
        if (family == Family.MYSQL) {
            // A server older than the version named, or a translated backend, reads these as comments.
            if (sql.contains("/*!") || sql.contains("/*M!")) {
                doubts.add(o -> o.runExecutableComments = false);
            }
            // A translated (Postgres) backend needs no space after "--".
            if (sql.contains("--")) {
                doubts.add(o -> o.dashNeedsSpace = false);
            }
            // sql_mode NO_BACKSLASH_ESCAPES.
            if (backslash) {
                doubts.add(o -> o.backslashEscapes = false);
            }
        } else if (family == Family.POSTGRES && backslash) {
            // standard_conforming_strings = off.
            doubts.add(o -> o.backslashEscapes = true);
        }
        // A translated (Postgres) backend nests block comments.
        if (twoComments && (family == Family.MYSQL || family == Family.ORACLE)) {
            doubts.add(o -> o.nestedComments = true);
        }
        if (family != Family.POSTGRES && hasLoneCarriageReturn(sql)) {
            doubts.add(o -> o.carriageReturnEndsComment = true);
        }
        return doubts;
    }

    private static boolean hasLoneCarriageReturn(String sql) {
        for (int i = sql.indexOf('\r'); i >= 0; i = sql.indexOf('\r', i + 1)) {
            if (i + 1 >= sql.length() || sql.charAt(i + 1) != '\n') {
                return true;
            }
        }
        return false;
    }

    private static Lexed lex(String sql, Options options) {
        Family family = options.family;
        List<Token> tokens = new ArrayList<>();
        int n = sql.length();
        int i = 0;
        boolean complete = true;
        boolean inExecutableComment = false;
        while (i < n) {
            char c = sql.charAt(i);
            if (isSpace(c)) {
                i++;
            } else if (sql.startsWith("--", i)
                    && (!options.dashNeedsSpace || i + 2 >= n || isSpace(sql.charAt(i + 2)))) {
                i = lineEnd(sql, i, options);
            } else if (c == '#' && family == Family.MYSQL) {
                i = lineEnd(sql, i, options);
            } else if (options.runExecutableComments && (sql.startsWith("/*!", i) || sql.startsWith("/*M!", i))) {
                i = sql.indexOf('!', i) + 1;
                int digits = 0;
                while (i + digits < n && isDigit(sql.charAt(i + digits))) {
                    digits++;
                }
                if (digits == 5 || digits == 6) {
                    i += digits;
                }
                inExecutableComment = true;
            } else if (inExecutableComment && sql.startsWith("*/", i)) {
                inExecutableComment = false;
                i += 2;
            } else if (sql.startsWith("/*", i)) {
                int end = commentEnd(sql, i, options.nestedComments);
                complete &= end >= 0;
                i = end < 0 ? n : end;
            } else if (c == '\'' || c == '"' || c == '`' || (c == '[' && family == Family.SQL_SERVER)) {
                char close = c == '[' ? ']' : c;
                boolean escapes = options.backslashEscapes && (c == '\'' || (c == '"' && family == Family.MYSQL));
                int end = quoteEnd(sql, i, close, escapes);
                complete &= end >= 0;
                String inner = sql.substring(i + 1, end < 0 ? n : end - 1);
                end = end < 0 ? n : end;
                tokens.add(c == '\''
                        ? new Token(Type.STRING, inner, i, end)
                        : new Token(Type.QUOTED, inner.replace("" + close + close, "" + close), i, end));
                i = end;
            } else if (c == '$' && family == Family.POSTGRES && dollarTag(sql, i) != null) {
                String tag = dollarTag(sql, i);
                int close = sql.indexOf(tag, i + tag.length());
                complete &= close >= 0;
                int end = close < 0 ? n : close + tag.length();
                tokens.add(new Token(Type.STRING, sql.substring(i, end), i, end));
                i = end;
            } else if (family == Family.ORACLE && qQuoteStart(sql, i) >= 0) {
                int quote = qQuoteStart(sql, i);
                char open = sql.charAt(quote + 1);
                char close = open == '[' ? ']' : open == '{' ? '}' : open == '(' ? ')' : open == '<' ? '>' : open;
                int found = sql.indexOf(close + "'", quote + 2);
                complete &= found >= 0;
                int end = found < 0 ? n : found + 2;
                tokens.add(new Token(Type.STRING, sql.substring(i, end), i, end));
                i = end;
            } else if (family == Family.POSTGRES && (c == 'e' || c == 'E') && i + 1 < n && sql.charAt(i + 1) == '\'') {
                int end = quoteEnd(sql, i + 1, '\'', true);
                complete &= end >= 0;
                end = end < 0 ? n : end;
                tokens.add(new Token(Type.STRING, sql.substring(i, end), i, end));
                i = end;
            } else if (isNameChar(c, family) || c == '@') {
                int j = i;
                while (j < n && sql.charAt(j) == '@') {
                    j++;
                }
                // "@" only leads a variable name: in "table@dblink" it ends the table's name.
                while (j < n && isNameChar(sql.charAt(j), family)) {
                    j++;
                }
                tokens.add(new Token(Type.WORD, sql.substring(i, j), i, j));
                i = j;
            } else {
                tokens.add(new Token(Type.PUNCT, String.valueOf(c), i, i + 1));
                i++;
            }
        }
        return new Lexed(tokens, complete && !inExecutableComment);
    }

    private static String code(String sql, List<Token> tokens) {
        StringBuilder out = new StringBuilder(sql.length());
        int from = 0;
        for (Token token : tokens) {
            appendGap(out, sql, from, token.start(), from > 0);
            out.append(sql, token.start(), token.end());
            from = token.end();
        }
        appendGap(out, sql, from, sql.length(), false);
        return out.toString();
    }

    /** What lies between two tokens: kept if it is only white space, otherwise it holds a comment. */
    private static void appendGap(StringBuilder out, String sql, int from, int to, boolean between) {
        for (int i = from; i < to; i++) {
            if (!isSpace(sql.charAt(i))) {
                if (between && to < sql.length()) {
                    out.append(' ');
                }
                return;
            }
        }
        out.append(sql, from, to);
    }

    private static int lineEnd(String sql, int from, Options options) {
        int i = from;
        while (i < sql.length() && sql.charAt(i) != '\n'
                && !(options.carriageReturnEndsComment && sql.charAt(i) == '\r')) {
            i++;
        }
        return i;
    }

    private static int commentEnd(String sql, int from, boolean nested) {
        int depth = 1;
        for (int i = from + 2; i + 1 < sql.length(); i++) {
            if (sql.charAt(i) == '*' && sql.charAt(i + 1) == '/') {
                if (--depth == 0) {
                    return i + 2;
                }
                i++;
            } else if (nested && sql.charAt(i) == '/' && sql.charAt(i + 1) == '*') {
                depth++;
                i++;
            }
        }
        return -1;
    }

    private static int quoteEnd(String sql, int from, char close, boolean backslashEscapes) {
        for (int i = from + 1; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (backslashEscapes && c == '\\') {
                i++;
            } else if (c == close) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == close) {
                    i++;
                } else {
                    return i + 1;
                }
            }
        }
        return -1;
    }

    private static String dollarTag(String sql, int from) {
        int i = from + 1;
        while (i < sql.length() && sql.charAt(i) != '$') {
            char c = sql.charAt(i);
            if (!(Character.isLetter(c) || c == '_' || (i > from + 1 && isDigit(c)))) {
                return null;
            }
            i++;
        }
        return i < sql.length() ? sql.substring(from, i + 1) : null;
    }

    /** The offset of the quote of an Oracle {@code q'[...]'} or {@code nq'[...]'} literal, or -1. */
    private static int qQuoteStart(String sql, int from) {
        int i = from;
        if (i < sql.length() && (sql.charAt(i) == 'n' || sql.charAt(i) == 'N')) {
            i++;
        }
        return i + 2 < sql.length() && (sql.charAt(i) == 'q' || sql.charAt(i) == 'Q') && sql.charAt(i + 1) == '\''
                ? i + 1 : -1;
    }

    private static boolean isSpace(char c) {
        return Character.isWhitespace(c) || Character.isSpaceChar(c) || Character.isISOControl(c)
                || Character.getType(c) == Character.FORMAT;
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static boolean isNameChar(char c, Family family) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$'
                || (c == '#' && (family == Family.ORACLE || family == Family.SQL_SERVER))
                || (c >= 0x80 && !isSpace(c));
    }
}
