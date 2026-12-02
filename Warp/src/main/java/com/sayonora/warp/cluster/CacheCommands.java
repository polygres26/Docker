package com.sayonora.warp.cluster;

import com.sayonora.warp.core.SourceDialect;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The two ways a client tells the result cache about a change Warp cannot see -- a stored procedure,
 * a trigger, a job that runs inside the database:
 *
 * <ul>
 *   <li>the statement {@code warp_invalidate('orders', 'order_items')}, in whatever form the client's
 *       protocol calls a function or procedure. It never reaches the backend. Inside a transaction it
 *       takes effect at COMMIT and is forgotten on ROLLBACK;</li>
 *   <li>a comment on the statement that makes the change:
 *       {@code CALL bump_orders() /* warp:invalidate(orders) *}{@code /}.</li>
 * </ul>
 *
 * <p>Table names are matched the way the rest of the cache matches them: lower-cased, a schema
 * qualifier ignored. {@code '*'} means every table; {@code none} (comment only) means the statement
 * changes nothing cached.
 */
public final class CacheCommands {

    static final String FUNCTION = "warp_invalidate";

    private static final Pattern TABLE_NAME = Pattern.compile("[a-z_][\\w$#]*(\\.[a-z_][\\w$#]*)*");
    private static final Pattern HINT = Pattern.compile("(?is)warp\\s*:\\s*invalidate\\s*\\(([^()]*)\\)");
    private static final Pattern HINT_PREFIX = Pattern.compile("(?is)warp\\s*:.*");

    private CacheCommands() {
    }

    /**
     * A parsed {@code warp_invalidate} statement.
     *
     * @param resultColumn the column to answer with for the query forms ({@code SELECT ...}), or
     *      {@code null} for the procedure forms ({@code CALL}, {@code EXEC}, {@code BEGIN ... END})
     */
    record Invalidate(Set<String> tables, boolean everything, String resultColumn) {
    }

    /** A {@code warp:invalidate(...)} comment. */
    record Hint(Set<String> tables, boolean everything) {
    }

    /** Whether the statement is a {@code warp_invalidate} call (well formed or not), which Warp answers itself. */
    public static boolean isInvalidateCall(String sql, SourceDialect dialect) {
        if (!mentionsWarp(sql)) {
            return false;
        }
        Lexed lexed = lex(sql, dialect);
        return lexed != null && shapeOf(lexed.tokens) != null;
    }

    /** The column a {@code SELECT warp_invalidate(...)} answers with, or {@code null} if the statement is not one. */
    public static String resultColumn(String sql, SourceDialect dialect) {
        if (!mentionsWarp(sql)) {
            return null;
        }
        Lexed lexed = lex(sql, dialect);
        Shape shape = lexed == null ? null : shapeOf(lexed.tokens);
        if (shape == null || (shape.form != Form.SELECT && shape.form != Form.SELECT_FROM)) {
            return null;
        }
        Parser parser = new Parser(lexed.tokens, shape.afterName);
        try {
            parser.arguments(false);
        } catch (SQLException e) {
            return null;
        }
        String alias = parser.alias();
        return alias != null ? alias : FUNCTION;
    }

    /**
     * @return {@code null} if the statement is not a {@code warp_invalidate} call
     * @throws SQLException it is one, but cannot be understood
     */
    static Invalidate parseInvalidateCall(String sql, SourceDialect dialect, List<Object> binds) throws SQLException {
        if (!mentionsWarp(sql)) {
            return null;
        }
        Lexed lexed = lex(sql, dialect);
        if (lexed == null) {
            return null;
        }
        Shape shape = shapeOf(lexed.tokens);
        if (shape == null) {
            return null;
        }
        Parser p = new Parser(lexed.tokens, shape.afterName);
        List<Token> args;
        String column = null;
        switch (shape.form) {
            case SELECT -> {
                args = p.arguments(false);
                String alias = p.alias();
                if (p.word("from") && !p.word("dual")) {
                    throw malformed();
                }
                column = alias != null ? alias : FUNCTION;
            }
            case SELECT_FROM -> {
                args = p.arguments(false);
                String alias = p.alias();
                column = alias != null ? alias : FUNCTION;
            }
            case CALL -> args = p.arguments(false);
            case EXEC -> args = p.arguments(true);
            default -> {
                args = p.arguments(false);
                if (!p.punct(";") || !p.word("end")) {
                    throw malformed();
                }
            }
        }
        p.punct(";");
        if (!p.atEnd()) {
            throw malformed();
        }
        Set<String> tables = new LinkedHashSet<>();
        boolean everything = false;
        int nextBind = 0;
        for (Token arg : args) {
            String value;
            if (arg.type == Type.STRING) {
                value = arg.text;
            } else {
                int index = arg.text.matches("\\$\\d+") ? Integer.parseInt(arg.text.substring(1)) - 1 : nextBind++;
                if (binds == null || index < 0 || index >= binds.size() || binds.get(index) == null) {
                    throw new SQLException("warp_invalidate: no value for parameter " + arg.text, "22023");
                }
                value = String.valueOf(binds.get(index));
            }
            for (String name : value.split(",", -1)) {
                if (name.trim().equals("*")) {
                    everything = true;
                } else {
                    tables.add(tableName(name, "warp_invalidate"));
                }
            }
        }
        if (tables.isEmpty() && !everything) {
            throw new SQLException("warp_invalidate needs at least one table name, or '*' for every table", "22023");
        }
        return new Invalidate(tables, everything, column);
    }

    /**
     * The {@code warp:invalidate(...)} comments of a statement, combined.
     *
     * @return {@code null} if it has none
     * @throws SQLException a comment starts with {@code warp:} but is not a valid hint: silently ignoring
     *      a misspelt one would leave stale rows being served
     */
    static Hint parseHint(String sql, SourceDialect dialect) throws SQLException {
        if (!mentionsWarp(sql)) {
            return null;
        }
        Lexed lexed = lex(sql, dialect);
        if (lexed == null) {
            return null;
        }
        Set<String> tables = new LinkedHashSet<>();
        boolean everything = false;
        boolean found = false;
        for (String comment : lexed.comments) {
            String body = comment.strip();
            if (body.startsWith("+")) {
                body = body.substring(1).strip();
            }
            if (!HINT_PREFIX.matcher(body).matches()) {
                continue;
            }
            Matcher m = HINT.matcher(body);
            if (!m.matches()) {
                throw new SQLException("unrecognised Warp hint '" + body + "': expected warp:invalidate(table, ...),"
                        + " warp:invalidate(*) or warp:invalidate(none)", "42601");
            }
            found = true;
            for (String name : m.group(1).split(",", -1)) {
                String trimmed = name.trim();
                if (trimmed.equals("*")) {
                    everything = true;
                } else if (!trimmed.equalsIgnoreCase("none")) {
                    tables.add(tableName(trimmed, "warp:invalidate"));
                }
            }
        }
        return found ? new Hint(tables, everything) : null;
    }

    private static String tableName(String raw, String where) throws SQLException {
        String name = normalizeName(raw);
        if (name == null) {
            throw new SQLException(where + ": '" + raw.trim() + "' is not a table name", "22023");
        }
        return name;
    }

    /** A table or routine name as written (quotes or brackets allowed) in its lower-case plain form, or {@code null}. */
    static String normalizeName(String raw) {
        String name = raw.trim().replaceAll("[\"`\\[\\]']", "").toLowerCase(Locale.ROOT);
        return TABLE_NAME.matcher(name).matches() ? name : null;
    }

    private static SQLException malformed() {
        return new SQLException("warp_invalidate must be a statement of its own with quoted table names or"
                + " parameters, e.g. SELECT warp_invalidate('orders', 'order_items')", "42601");
    }

    // Cheap test before any tokenizing: this runs for every statement.
    private static boolean mentionsWarp(String sql) {
        if (sql == null) {
            return false;
        }
        for (int i = 0, last = sql.length() - 4; i <= last; i++) {
            if (sql.regionMatches(true, i, "warp", 0, 4)) {
                return true;
            }
        }
        return false;
    }

    // ------------------------------------------------------------------------------------------
    // statement shapes
    // ------------------------------------------------------------------------------------------

    private enum Form {
        SELECT, SELECT_FROM, CALL, EXEC, BLOCK
    }

    private record Shape(Form form, int afterName) {
    }

    private static Shape shapeOf(List<Token> tokens) {
        Parser p = new Parser(tokens, 0);
        Form form;
        if (p.word("select")) {
            if (p.punct("*")) {
                if (!p.word("from")) {
                    return null;
                }
                form = Form.SELECT_FROM;
            } else {
                form = Form.SELECT;
            }
        } else if (p.word("call")) {
            form = Form.CALL;
        } else if (p.word("exec") || p.word("execute")) {
            form = Form.EXEC;
        } else if (p.word("begin")) {
            form = Form.BLOCK;
        } else {
            return null;
        }
        return p.functionName() ? new Shape(form, p.at) : null;
    }

    private static final class Parser {
        private final List<Token> tokens;
        private int at;

        Parser(List<Token> tokens, int at) {
            this.tokens = tokens;
            this.at = at;
        }

        private Token peek(int ahead) {
            return at + ahead < tokens.size() ? tokens.get(at + ahead) : null;
        }

        boolean atEnd() {
            return at >= tokens.size();
        }

        boolean word(String expected) {
            Token t = peek(0);
            if (t != null && t.type == Type.WORD && t.text.equalsIgnoreCase(expected)) {
                at++;
                return true;
            }
            return false;
        }

        boolean punct(String expected) {
            Token t = peek(0);
            if (t != null && t.type == Type.PUNCT && t.text.equals(expected)) {
                at++;
                return true;
            }
            return false;
        }

        private static boolean isName(Token t) {
            return t != null && (t.type == Type.WORD || t.type == Type.QUOTED);
        }

        /** {@code [qualifier.]warp_invalidate} */
        boolean functionName() {
            Token t = peek(0);
            if (!isName(t)) {
                return false;
            }
            at++;
            while (isName(peek(1)) && punct(".")) {
                t = tokens.get(at++);
            }
            return t.text.equalsIgnoreCase(FUNCTION);
        }

        List<Token> arguments(boolean parenthesesOptional) throws SQLException {
            boolean parens = punct("(");
            if (!parens && !parenthesesOptional) {
                throw malformed();
            }
            List<Token> out = new ArrayList<>();
            if (parens && punct(")")) {
                return out;
            }
            if (!parens && (atEnd() || peek(0).text.equals(";"))) {
                return out;
            }
            do {
                Token t = peek(0);
                if (t == null || (t.type != Type.STRING && t.type != Type.PARAM)) {
                    throw malformed();
                }
                out.add(t);
                at++;
            } while (punct(","));
            if (parens && !punct(")")) {
                throw malformed();
            }
            return out;
        }

        /** An optional {@code [AS] name} after a select item. */
        String alias() {
            boolean as = word("as");
            Token t = peek(0);
            if (isName(t) && (as || !t.text.equalsIgnoreCase("from"))) {
                at++;
                return t.text;
            }
            return null;
        }
    }

    // ------------------------------------------------------------------------------------------
    // tokens
    // ------------------------------------------------------------------------------------------

    private enum Type {
        WORD, QUOTED, STRING, PARAM, PUNCT
    }

    private record Token(Type type, String text) {
    }

    private record Lexed(List<Token> tokens, List<String> comments) {
    }

    /** {@code null} when a quote or comment is never closed. */
    private static Lexed lex(String sql, SourceDialect dialect) {
        boolean mysql = dialect == SourceDialect.MYSQL;
        List<Token> tokens = new ArrayList<>();
        List<String> comments = new ArrayList<>();
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            char next = i + 1 < n ? sql.charAt(i + 1) : '\0';
            if (Character.isWhitespace(c)) {
                i++;
            } else if ((c == '-' && next == '-') || (mysql && c == '#')) {
                int nl = sql.indexOf('\n', i);
                int end = nl < 0 ? n : nl;
                comments.add(sql.substring(i + (c == '#' ? 1 : 2), end));
                i = end;
            } else if (c == '/' && next == '*') {
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) {
                    return null;
                }
                comments.add(sql.substring(i + 2, end));
                i = end + 2;
            } else if (c == '\'' || ((c == 'n' || c == 'N') && next == '\'') || (mysql && c == '"')) {
                if (c == 'n' || c == 'N') {
                    i++;
                }
                char quote = sql.charAt(i);
                StringBuilder value = new StringBuilder();
                int j = i + 1;
                boolean closed = false;
                while (j < n) {
                    char d = sql.charAt(j);
                    if (mysql && d == '\\' && j + 1 < n) {
                        value.append(sql.charAt(j + 1));
                        j += 2;
                    } else if (d == quote && j + 1 < n && sql.charAt(j + 1) == quote) {
                        value.append(quote);
                        j += 2;
                    } else if (d == quote) {
                        closed = true;
                        break;
                    } else {
                        value.append(d);
                        j++;
                    }
                }
                if (!closed) {
                    return null;
                }
                tokens.add(new Token(Type.STRING, value.toString()));
                i = j + 1;
            } else if (c == '"' || c == '`' || (c == '[' && dialect == SourceDialect.SQL_SERVER)) {
                int end = sql.indexOf(c == '[' ? ']' : c, i + 1);
                if (end < 0) {
                    return null;
                }
                tokens.add(new Token(Type.QUOTED, sql.substring(i + 1, end)));
                i = end + 1;
            } else if (Character.isLetterOrDigit(c) || c == '_') {
                int j = i + 1;
                while (j < n && (Character.isLetterOrDigit(sql.charAt(j)) || "_$#".indexOf(sql.charAt(j)) >= 0)) {
                    j++;
                }
                tokens.add(new Token(Type.WORD, sql.substring(i, j)));
                i = j;
            } else if (c == '$' && Character.isDigit(next)) {
                int j = i + 1;
                while (j < n && Character.isDigit(sql.charAt(j))) {
                    j++;
                }
                tokens.add(new Token(Type.PARAM, sql.substring(i, j)));
                i = j;
            } else if (c == '$') {
                int tagEnd = sql.indexOf('$', i + 1);
                String tag = tagEnd < 0 ? null : sql.substring(i, tagEnd + 1);
                if (tag != null && tag.matches("\\$[A-Za-z_]*\\$")) {
                    int close = sql.indexOf(tag, tagEnd + 1);
                    if (close < 0) {
                        return null;
                    }
                    tokens.add(new Token(Type.STRING, sql.substring(tagEnd + 1, close)));
                    i = close + tag.length();
                } else {
                    tokens.add(new Token(Type.PUNCT, "$"));
                    i++;
                }
            } else if (c == '?') {
                tokens.add(new Token(Type.PARAM, "?"));
                i++;
            } else if (c == ':' && (next == ':' || next == '=')) {
                tokens.add(new Token(Type.PUNCT, sql.substring(i, i + 2)));
                i += 2;
            } else if ((c == ':' || c == '@') && (Character.isLetterOrDigit(next) || next == '_')) {
                int j = i + 1;
                while (j < n && (Character.isLetterOrDigit(sql.charAt(j)) || sql.charAt(j) == '_')) {
                    j++;
                }
                tokens.add(new Token(Type.PARAM, sql.substring(i, j)));
                i = j;
            } else {
                tokens.add(new Token(Type.PUNCT, String.valueOf(c)));
                i++;
            }
        }
        return new Lexed(tokens, comments);
    }
}
