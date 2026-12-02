package com.sayonora.warp.mywire;

import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlTokens;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * What to do with a query that begins with {@code SET} when Warp translates for another engine. Warp carries out a few
 * settings and has no use for the rest, which it acknowledges. It may only answer that way if the query holds nothing
 * but {@code SET} statements: anything else in it would be lost. So a query with another statement in it, with or without
 * a semicolon before it, is refused as MySQL refuses a query string when multi-statements are not on offer, and so is an
 * {@code autocommit} value Warp cannot read. The whole query is read before anything is done: a refused one does nothing.
 */
final class MySqlSetQuery {

    enum Setting {
        /** The session's {@code autocommit}; the value is {@code true} or {@code false}. */
        AUTOCOMMIT,
        /** The session's {@code time_zone}, given as a literal. */
        TIME_ZONE,
        /** {@code SET ... TRANSACTION ISOLATION LEVEL}; the value is the level's name. */
        ISOLATION_LEVEL
    }

    /** One thing Warp carries out. Every other setting is ignored, {@code SET NAMES} among them: the backend connection
     * is already UTF8, and the Postgres driver depends on that. */
    record Action(Setting setting, String value) {
    }

    private static final int ER_PARSE_ERROR = 1064;
    private static final int ER_WRONG_VALUE_FOR_VAR = 1231;

    /** Words that start a statement. Loose inside a {@code SET}, one is a statement that lacks its semicolon. */
    private static final Set<String> STATEMENT_WORDS = Set.of("alter", "analyze", "begin", "call", "change", "check",
            "commit", "create", "deallocate", "delete", "describe", "do", "drop", "execute", "explain", "flush", "grant",
            "handler", "insert", "install", "kill", "load", "lock", "optimize", "prepare", "purge", "release", "rename",
            "repair", "replace", "reset", "restart", "revoke", "rollback", "savepoint", "select", "set", "show",
            "shutdown", "start", "stop", "truncate", "uninstall", "unlock", "update", "use", "with", "xa");

    /** Those of them that are functions too, when a parenthesis follows. */
    private static final Set<String> FUNCTION_WORDS = Set.of("insert", "replace", "truncate");

    private static final Set<String> SCOPES = Set.of("global", "session", "local", "persist", "persist_only");

    private static final Set<String> ISOLATION_LEVELS = Set.of("READ UNCOMMITTED", "READ COMMITTED", "REPEATABLE READ",
            "SERIALIZABLE");

    private final List<SqlTokens.Token> tokens;
    private final List<Object> binds; // null while the query is only being prepared
    private final List<Action> actions = new ArrayList<>();

    private MySqlSetQuery(List<SqlTokens.Token> tokens, List<Object> binds) {
        this.tokens = tokens;
        this.binds = binds;
    }

    /** Whether the query's first word, past blanks, comments and stray semicolons, is {@code SET}. */
    static boolean startsWithSet(String sql) {
        int from = 0;
        while (from < sql.length() && (sql.charAt(from) == ';' || Character.isWhitespace(sql.charAt(from)))) {
            from++;
        }
        return SqlTokens.firstWord(SourceDialect.MYSQL, sql.substring(from)).equals("set");
    }

    /**
     * What Warp is to carry out for a query that {@link #startsWithSet begins with SET}, in order.
     *
     * @param binds the values of its {@code ?} markers, or null if it is only being prepared
     * @throws SQLException with a MySQL error number if nothing of the query may be run
     */
    static List<Action> actions(String sql, List<Object> binds) throws SQLException {
        String text = withExecutableComments(sql);
        List<SqlTokens.Token> tokens = text == null ? null : SqlTokens.tokenize(SourceDialect.MYSQL, text);
        if (tokens == null) {
            throw refusal("a string, quoted name or comment is not closed");
        }
        MySqlSetQuery query = new MySqlSetQuery(tokens, binds);
        int start = 0;
        for (int i = 0; i <= tokens.size(); i++) {
            if (i == tokens.size() || tokens.get(i).isSymbol(';')) {
                if (i > start) {
                    query.statement(start, i);
                }
                start = i + 1;
            }
        }
        return query.actions;
    }

    private void statement(int from, int to) throws SQLException {
        if (!is(from, to, "set")) {
            throw refusal("Warp does not run SET together with other statements in one query; send each statement on "
                    + "its own");
        }
        if (is(from + 1, to, "statement")) {
            throw refusal("Warp cannot run a statement under SET STATEMENT settings");
        }
        boolean password = is(from + 1, to, "password");
        requireNothingElse(from, to, password);
        if (password || is(from + 1, to, "role") || is(from + 1, to, "resource")
                || (is(from + 1, to, "default") && is(from + 2, to, "role"))) {
            return;
        }
        int transaction = SCOPES.contains(word(from + 1, to)) ? from + 2 : from + 1;
        if (is(transaction, to, "transaction")) {
            transaction(transaction + 1, to);
            return;
        }
        List<Action> autocommit = new ArrayList<>();
        String scope = "session";
        int depth = 0;
        int start = from + 1;
        for (int i = start; i <= to; i++) {
            if (i < to) {
                depth += symbol(i, to, '(') ? 1 : symbol(i, to, ')') ? -1 : 0;
                if (depth != 0 || !symbol(i, to, ',')) {
                    continue;
                }
            }
            scope = assignment(start, i, scope, autocommit);
            start = i + 1;
        }
        // last, so that a setting the backend turns down leaves the transaction as it was
        actions.addAll(autocommit);
    }

    /** Refuses a {@code SET} that has another statement in it, or parentheses that do not pair. */
    private void requireNothingElse(int from, int to, boolean password) throws SQLException {
        int depth = 0;
        for (int i = from + 1; i < to; i++) {
            depth += symbol(i, to, '(') ? 1 : symbol(i, to, ')') ? -1 : 0;
            if (depth < 0) {
                break;
            }
            String word = word(i, to);
            if (depth != 0 || !STATEMENT_WORDS.contains(word)
                    // a variable of that name
                    || symbol(i - 1, to, '@') || symbol(i - 1, to, '.')
                    || symbol(i + 1, to, '=') || symbol(i + 1, to, ':')
                    // a value that is just that word, as in completion_type = RELEASE
                    || (symbol(i - 1, to, '=') && (i + 1 == to || symbol(i + 1, to, ',')))
                    || (FUNCTION_WORDS.contains(word) && symbol(i + 1, to, '('))
                    || (word.equals("set") && (is(i - 1, to, "character") || is(i - 1, to, "char")))
                    || (password && word.equals("replace"))) {
                continue;
            }
            throw refusal("there is another statement inside a SET; Warp runs neither");
        }
        if (depth != 0) {
            throw refusal("the parentheses of a SET do not pair");
        }
    }

    /** {@code characteristic [, characteristic]...} of {@code SET TRANSACTION}. */
    private void transaction(int from, int to) throws SQLException {
        int i = from;
        while (true) {
            if (is(i, to, "read") && (is(i + 1, to, "only") || is(i + 1, to, "write"))) {
                i += 2;
            } else if (is(i, to, "isolation") && is(i + 1, to, "level")) {
                String level = word(i + 2, to).toUpperCase(Locale.ROOT);
                i += 3;
                if (!level.equals("SERIALIZABLE")) {
                    level += " " + word(i, to).toUpperCase(Locale.ROOT);
                    i++;
                }
                if (!ISOLATION_LEVELS.contains(level)) {
                    throw refusal("that is not an isolation level");
                }
                actions.add(new Action(Setting.ISOLATION_LEVEL, level));
            } else {
                throw refusal("that is not a transaction characteristic");
            }
            if (i >= to) {
                return;
            }
            if (!symbol(i++, to, ',')) {
                throw refusal("there is more after the transaction characteristic");
            }
        }
    }

    /**
     * One assignment of a {@code SET}.
     *
     * @param scope the last {@code GLOBAL} or {@code SESSION} written before it, which a plain name falls under
     * @return the scope the next assignment falls under
     */
    private String assignment(int from, int to, String scope, List<Action> autocommit) throws SQLException {
        int i = from;
        String modifier = scope;
        if (SCOPES.contains(word(i, to)) && i + 1 < to && !symbol(i + 1, to, '=') && !symbol(i + 1, to, ':')) {
            modifier = word(i++, to);
        }
        String variableScope = modifier;
        if (symbol(i, to, '@')) {
            if (!symbol(i + 1, to, '@')) {
                return modifier; // a user variable
            }
            i += 2;
            variableScope = "session";
            if (SCOPES.contains(word(i, to)) && symbol(i + 1, to, '.')) {
                variableScope = word(i, to);
                i += 2;
            }
        }
        if (i >= to) {
            return modifier;
        }
        String name = tokens.get(i).value().toLowerCase(Locale.ROOT);
        boolean isAutocommit = name.equals("autocommit");
        if (!isAutocommit && !name.equals("time_zone")) {
            return modifier;
        }
        int value = symbol(i + 1, to, ':') ? i + 2 : i + 1;
        if (!symbol(value++, to, '=')) {
            throw refusal(name + " is not followed by a value");
        }
        if (!variableScope.equals("session") && !variableScope.equals("local")) {
            return modifier; // not this session's
        }
        if (isAutocommit) {
            autocommit(value, to, autocommit);
        } else if (value + 1 == to) {
            String zone = literal(value);
            if (zone != null) {
                actions.add(new Action(Setting.TIME_ZONE, zone));
            }
        }
        return modifier;
    }

    private void autocommit(int from, int to, List<Action> autocommit) throws SQLException {
        String text = null;
        if (from + 1 == to) {
            if (symbol(from, to, '?') && binds == null) {
                return; // judged when it is executed
            }
            text = symbol(from, to, '?') ? bound(from) : tokens.get(from).value();
        }
        String on = switch (text == null ? "" : text.toLowerCase(Locale.ROOT)) {
            case "0", "off", "false" -> "false";
            case "1", "on", "true", "default" -> "true";
            default -> throw new SQLException("Variable 'autocommit' can't be set to a value Warp cannot read; use 0, 1, "
                    + "ON or OFF. Nothing in this query was run.", "42000", ER_WRONG_VALUE_FOR_VAR);
        };
        autocommit.add(new Action(Setting.AUTOCOMMIT, on));
    }

    /** The text of the string at {@code at}, written out or bound to a marker there; else null. */
    private String literal(int at) {
        SqlTokens.Token token = tokens.get(at);
        if (token.type() == SqlTokens.Type.STRING || (token.type() == SqlTokens.Type.QUOTED && token.quote() == '"')) {
            return token.value();
        }
        return token.isSymbol('?') && binds != null ? bound(at) : null;
    }

    /** The value bound to the marker at {@code at} as text, or null. */
    private String bound(int at) {
        int marker = 0;
        for (int i = 0; i < at; i++) {
            if (tokens.get(i).isSymbol('?')) {
                marker++;
            }
        }
        Object value = marker < binds.size() ? binds.get(marker) : null;
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (value instanceof Boolean flag) {
            return flag ? "1" : "0";
        }
        return value == null ? null : value.toString();
    }

    private boolean is(int at, int to, String keyword) {
        return at < to && tokens.get(at).is(keyword);
    }

    private boolean symbol(int at, int to, char symbol) {
        return at < to && tokens.get(at).isSymbol(symbol);
    }

    /** The unquoted word at {@code at}, in lower case, or an empty string. */
    private String word(int at, int to) {
        return at < to && tokens.get(at).type() == SqlTokens.Type.WORD
                ? tokens.get(at).value().toLowerCase(Locale.ROOT) : "";
    }

    private static SQLException refusal(String why) {
        return new SQLException("You have an error in your SQL syntax: " + why + ". Nothing in this query was run.",
                "42000", ER_PARSE_ERROR);
    }

    /**
     * {@code sql} with the markers of MySQL's executable comments ({@code /*!40101 ...}) blanked: the server runs what is
     * in them, so it counts as part of the query. Null if one is not closed.
     */
    private static String withExecutableComments(String sql) {
        if (!sql.contains("/*!")) {
            return sql;
        }
        StringBuilder out = new StringBuilder(sql);
        int length = sql.length();
        boolean inside = false;
        int i = 0;
        while (i < length) {
            char c = sql.charAt(i);
            if (c == '\'' || c == '"' || c == '`') {
                i++;
                while (i < length && sql.charAt(i) != c) {
                    i += c != '`' && sql.charAt(i) == '\\' ? 2 : 1;
                }
                i++;
            } else if (c == '#' || (sql.startsWith("--", i) && (i + 2 == length || sql.charAt(i + 2) <= ' '))) {
                int newline = sql.indexOf('\n', i);
                i = newline < 0 ? length : newline + 1;
            } else if (sql.startsWith("/*!", i)) {
                int end = i + 3;
                while (end < length && Character.isDigit(sql.charAt(end))) {
                    end++;
                }
                while (i < end) {
                    out.setCharAt(i++, ' ');
                }
                inside = true;
            } else if (sql.startsWith("/*", i)) {
                int end = sql.indexOf("*/", i + 2);
                i = end < 0 ? length : end + 2;
            } else if (inside && sql.startsWith("*/", i)) {
                out.setCharAt(i++, ' ');
                out.setCharAt(i++, ' ');
                inside = false;
            } else {
                i++;
            }
        }
        return inside ? null : out.toString();
    }
}
