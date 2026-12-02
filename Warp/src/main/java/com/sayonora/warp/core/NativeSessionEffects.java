package com.sayonora.warp.core;

import com.sayonora.warp.core.ReadOnlyCalls.Token;
import com.sayonora.warp.core.ReadOnlyCalls.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * What a statement that mywire or mssqlwire runs verbatim on a real backend of the client's own engine (bridge mode)
 * leaves on the backend connection for the session's later statements. Such a session has to keep that connection (see
 * {@link NativeBackendSession}): the next one it would borrow does not have the state, and the next session to borrow
 * this one would find it there.
 *
 * <p>This reads the statement's text. A false positive costs a held connection, a false negative loses the state and
 * leaks it. What the text cannot show (a procedure that makes a temporary table) is left to the server where it reports
 * it (MySQL session tracking).
 */
public final class NativeSessionEffects {

    /**
     * @param reason what is left behind
     * @param probe a query whose one row shows everything the statement can change, so that if it reads the same before
     *      and after, nothing was left. Null when no query can say that.
     * @param transactionOnly it changes how the session's transactions behave, not what a statement means
     * @param endsWithCall SQL Server takes it back when the statement runs with parameters, that is in
     *      {@code sp_executesql}
     */
    public record Effect(String reason, String probe, boolean transactionOnly, boolean endsWithCall) {
        public Effect(String reason, String probe) {
            this(reason, probe, false, false);
        }
    }

    private NativeSessionEffects() {
    }

    // ---- MySQL ----------------------------------------------------------------------------------

    private static final Effect UNREADABLE = new Effect("a statement Warp cannot read", null);

    // Session variables whose whole effect is their value: setting one to what it already is leaves nothing behind.
    // (Not here: insert_id, timestamp, rand_seed1 and the like, which do more than they read back.)
    private static final Set<String> COMPARABLE_VARIABLES = Set.of("autocommit", "auto_increment_increment",
            "auto_increment_offset", "character_set_client", "character_set_connection", "character_set_results",
            "collation_connection", "foreign_key_checks", "group_concat_max_len", "innodb_lock_wait_timeout",
            "interactive_timeout", "lock_wait_timeout", "max_execution_time", "net_read_timeout", "net_write_timeout",
            "sql_auto_is_null", "sql_big_selects", "sql_mode", "sql_notes", "sql_safe_updates", "sql_select_limit",
            "sql_warnings", "time_zone", "unique_checks", "wait_timeout");

    private static final Set<String> TRANSACTION_VARIABLES = Set.of("transaction_isolation", "tx_isolation",
            "transaction_read_only", "tx_read_only");

    private static final Set<String> VALUE_FUNCTIONS = Set.of("concat", "concat_ws", "replace", "ifnull", "coalesce",
            "upper", "lower", "trim");

    // Warp reads every result as Unicode text whatever character_set_results says, so the NULL ("do not convert") of
    // its own backend connections and the utf8mb4 that SET NAMES utf8mb4 puts there are the same to a client. Telling
    // them apart would tie to its connection every driver that sends SET character_set_results = NULL after somebody
    // else's SET NAMES.
    private static final String RESULTS_READ = "IFNULL(@@session.character_set_results, 'utf8mb4')";
    private static final String NAMES_PROBE = "@@session.character_set_client, @@session.character_set_connection, "
            + RESULTS_READ + ", @@session.collation_connection";

    private static final Set<String> ROUTINE_KINDS = Set.of("procedure", "function", "trigger", "event");

    /** What the MySQL statement {@code sql} may leave on its connection, or null if its text shows nothing. */
    public static Effect mysql(String sql) {
        List<Token> tokens = ReadOnlyCalls.tokenize(SourceDialect.MYSQL, sql, true);
        if (tokens == null) {
            return UNREADABLE;
        }
        if (definesARoutine(tokens)) {
            return null; // the statements in the body are not run now
        }
        List<String> probes = new ArrayList<>();
        Effect comparable = null;
        for (List<Token> statement : split(tokens, ";")) {
            Effect effect = mysqlStatement(statement);
            if (effect == null) {
                continue;
            }
            if (effect.probe() == null) {
                return effect;
            }
            comparable = effect;
            probes.add(effect.probe());
        }
        // several statements at once: not worth comparing
        return probes.size() > 1 ? new Effect(comparable.reason(), null) : comparable;
    }

    private static Effect mysqlStatement(List<Token> t) {
        if (t.isEmpty()) {
            return null;
        }
        for (int i = 0; i < t.size(); i++) {
            if (word(t, i, "get_lock") && symbol(t, i + 1, "(")) {
                return new Effect("a user-level lock (GET_LOCK)", null);
            }
        }
        if (word(t, 0, "set")) {
            return mysqlSet(t);
        }
        for (int i = 0; i < t.size(); i++) {
            if (symbol(t, i, ":") && symbol(t, i + 1, "=") || word(t, i, "into") && isUserVariable(t, i + 1)
                    || word(t, 0, "call") && isUserVariable(t, i)) {
                return new Effect("a user variable", null);
            }
        }
        if (word(t, 0, "use") && t.size() > 1) {
            return new Effect("USE", "SELECT DATABASE()");
        }
        if (word(t, 0, "create")) {
            int i = word(t, 1, "or") && word(t, 2, "replace") ? 3 : 1;
            return word(t, i, "temporary") ? new Effect("a temporary table", null) : null;
        }
        if (word(t, 0, "lock") && (word(t, 1, "tables") || word(t, 1, "table") || word(t, 1, "instance"))) {
            return new Effect("LOCK TABLES", null);
        }
        if (word(t, 0, "flush")) {
            for (int i = 1; i < t.size(); i++) {
                if (word(t, i, "with") && word(t, i + 1, "read") && word(t, i + 2, "lock")
                        || word(t, i, "for") && word(t, i + 1, "export")) {
                    return new Effect("tables locked by FLUSH", null);
                }
            }
            return null;
        }
        if (word(t, 0, "handler") && t.stream().anyMatch(token -> token.is("open"))) {
            return new Effect("an open HANDLER", null);
        }
        if (word(t, 0, "prepare")) {
            return new Effect("a prepared statement", null);
        }
        return null;
    }

    private static Effect mysqlSet(List<Token> t) {
        if (word(t, 1, "password") || word(t, 1, "default") && word(t, 2, "role")) {
            return null;
        }
        if (word(t, 1, "role") || word(t, 1, "resource") && word(t, 2, "group")) {
            return new Effect("SET " + t.get(1).text().toUpperCase(java.util.Locale.ROOT), null);
        }
        int first = word(t, 1, "global") || word(t, 1, "session") || word(t, 1, "local") || word(t, 1, "persist")
                || word(t, 1, "persist_only") ? 2 : 1;
        if (word(t, first, "transaction")) {
            return word(t, 1, "global") || word(t, 1, "persist") || word(t, 1, "persist_only") ? null
                    : new Effect("SET TRANSACTION characteristics", null, true, false);
        }
        boolean global = false; // a GLOBAL or SESSION holds for the assignments after it that have none
        boolean left = false;
        boolean comparable = true;
        boolean transactionOnly = true;
        List<String> reads = new ArrayList<>();
        for (List<Token> assignment : split(t.subList(1, t.size()), ",")) {
            int i = 0;
            if (word(assignment, 0, "global") || word(assignment, 0, "persist") || word(assignment, 0, "persist_only")) {
                global = true;
                i = 1;
            } else if (word(assignment, 0, "session") || word(assignment, 0, "local")) {
                global = false;
                i = 1;
            }
            if (i >= assignment.size()) {
                return UNREADABLE;
            }
            String name = assignment.get(i).text();
            if (word(assignment, i, "names") || word(assignment, i, "charset")
                    || word(assignment, i, "character") && word(assignment, i + 1, "set")) {
                left = true;
                transactionOnly = false;
                reads.add(NAMES_PROBE);
                comparable &= plainValue(assignment, i + 1);
                continue;
            }
            if (assignment.get(i).type() == Type.WORD && name.startsWith("@@")) {
                if (name.equals("@@global") || name.equals("@@persist") || name.equals("@@persist_only")) {
                    continue;
                }
                if (name.equals("@@session") || name.equals("@@local")) {
                    i += 2;
                    if (i >= assignment.size()) {
                        return UNREADABLE;
                    }
                    name = assignment.get(i).text();
                } else {
                    name = name.substring(2);
                }
            } else if (assignment.get(i).type() == Type.WORD && name.startsWith("@")) {
                left = true;
                comparable = false;
                transactionOnly = false;
                continue;
            } else if (global) {
                continue;
            }
            left = true;
            transactionOnly &= TRANSACTION_VARIABLES.contains(name);
            int value = i + 1;
            if (symbol(assignment, value, ":")) {
                value++;
            }
            if (COMPARABLE_VARIABLES.contains(name) && symbol(assignment, value, "=") && plainValue(assignment, value + 1)) {
                reads.add(name.equals("character_set_results") ? RESULTS_READ : "@@session." + name);
            } else {
                comparable = false;
            }
        }
        if (!left) {
            return null;
        }
        return new Effect("SET", comparable ? "SELECT " + String.join(", ", reads) : null, transactionOnly, false);
    }

    /** True if evaluating the tokens from {@code from} on can do nothing but yield a value. */
    private static boolean plainValue(List<Token> t, int from) {
        for (int i = from; i < t.size(); i++) {
            if (word(t, i, "select") || symbol(t, i, ":")) {
                return false;
            }
            if (symbol(t, i, "(") && i > from && t.get(i - 1).isName()
                    && (!VALUE_FUNCTIONS.contains(t.get(i - 1).text()) || symbol(t, i - 2, "."))) {
                return false;
            }
        }
        return true;
    }

    private static boolean isUserVariable(List<Token> t, int i) {
        return i < t.size() && t.get(i).type() == Type.WORD && t.get(i).text().startsWith("@")
                && !t.get(i).text().startsWith("@@");
    }

    /** True if {@code sql} reads MySQL's LAST_INSERT_ID(), which the server keeps per connection. */
    public static boolean mysqlReadsInsertId(String sql) {
        String lower = sql.toLowerCase(java.util.Locale.ROOT);
        return (lower.contains("last_insert_id") || lower.contains("identity"))
                && mysqlAny(sql, (t, i) -> word(t, i, "last_insert_id") && symbol(t, i + 1, "(")
                        || word(t, i, "@@identity") || word(t, i, "@@last_insert_id")
                        || (word(t, i, "@@session") || word(t, i, "@@local")) && symbol(t, i + 1, ".")
                                && (word(t, i + 2, "identity") || word(t, i + 2, "last_insert_id")));
    }

    /** True if {@code sql} can change LAST_INSERT_ID() in a way the statement's own generated key does not show:
     * {@code LAST_INSERT_ID(expr)}, or a procedure. */
    public static boolean mysqlMaySetInsertId(String sql) {
        return mysqlAny(sql, (t, i) -> i == 0 && word(t, 0, "call")
                || word(t, i, "last_insert_id") && symbol(t, i + 1, "(") && !symbol(t, i + 2, ")"));
    }

    private interface At {
        boolean test(List<Token> tokens, int i);
    }

    private static boolean mysqlAny(String sql, At at) {
        List<Token> t = ReadOnlyCalls.tokenize(SourceDialect.MYSQL, sql, true);
        if (t == null) {
            return false;
        }
        for (int i = 0; i < t.size(); i++) {
            if (at.test(t, i)) {
                return true;
            }
        }
        return false;
    }

    // ---- SQL Server -----------------------------------------------------------------------------

    // Not here: FMTONLY, NOEXEC, PARSEONLY and SHOWPLAN_*, under which the server would not answer the questions Warp
    // asks about the connection after a batch.
    private static final Set<String> SET_OPTIONS = Set.of("ansi_defaults", "ansi_null_dflt_off", "ansi_null_dflt_on",
            "ansi_nulls", "ansi_padding", "ansi_warnings", "arithabort", "arithignore", "concat_null_yields_null",
            "context_info", "cursor_close_on_commit", "datefirst", "dateformat", "deadlock_priority", "fips_flagger",
            "forceplan", "identity_insert", "implicit_transactions", "language", "lock_timeout", "nocount",
            "numeric_roundabort", "offsets", "query_governor_cost_limit", "quoted_identifier",
            "remote_proc_transactions", "rowcount", "statistics", "textsize", "transaction", "xact_abort");

    private static final Set<String> SESSION_PROCEDURES = Set.of("sp_set_session_context", "sp_getapplock",
            "sp_setapprole");

    private static final Set<String> COMPOUND = Set.of("+", "-", "*", "/", "%", "&", "|", "^");

    /** What the T-SQL batch {@code sql} may leave on its connection, or null if its text shows nothing. Of several, one
     * that outlasts a parameterized call is reported before one that does not. */
    public static Effect sqlServer(String sql) {
        List<Token> t = ReadOnlyCalls.tokenize(SourceDialect.SQL_SERVER, sql, false);
        if (t == null) {
            return UNREADABLE;
        }
        if (definesARoutine(t)) {
            // CREATE PROCEDURE and its like are the whole batch: nothing in the body runs now
            for (int i = 1; i < t.size() && i < 4; i++) {
                if (word(t, i, "proc") || word(t, i, "procedure")) {
                    return temporary("a temporary procedure", temporaryName(t, i + 1));
                }
            }
            return null;
        }
        Effect passing = null;
        for (int i = 0; i < t.size(); i++) {
            Effect effect = sqlServerAt(t, i);
            if (effect == null) {
                continue;
            }
            if (!effect.endsWithCall()) {
                return effect;
            }
            if (passing == null || passing.transactionOnly()) {
                passing = effect;
            }
        }
        return passing;
    }

    /** What starts at token {@code i}. */
    private static Effect sqlServerAt(List<Token> t, int i) {
        if (word(t, i, "set") && i + 1 < t.size() && t.get(i + 1).type() == Type.WORD
                && SET_OPTIONS.contains(t.get(i + 1).text()) && !assigns(t, i + 2)) {
            String option = t.get(i + 1).text();
            return new Effect("SET " + option.toUpperCase(java.util.Locale.ROOT), null, option.equals("transaction"),
                    !option.equals("context_info"));
        }
        if (word(t, i, "use") && i + 1 < t.size() && !word(t, i + 1, "hint") && !word(t, i + 1, "plan")) {
            boolean alone = i == 0 && (t.size() == 2 || t.size() == 3 && symbol(t, 2, ";"));
            return new Effect("USE", alone ? "SELECT DB_NAME()" : null, false, true);
        }
        if (word(t, i, "create")) {
            int j = word(t, i + 1, "or") && word(t, i + 2, "alter") ? i + 3 : i + 1;
            return word(t, j, "table") ? temporary("a temporary table", temporaryName(t, j + 1)) : null;
        }
        if (word(t, i, "into") && selectInto(t, i)) {
            return temporary("a temporary table", temporaryName(t, i + 1));
        }
        if (word(t, i, "declare") && i + 1 < t.size() && t.get(i + 1).isName() && !t.get(i + 1).text().startsWith("@")) {
            int j = i + 2;
            while (word(t, j, "insensitive") || word(t, j, "scroll")) {
                j++;
            }
            return word(t, j, "cursor") && !word(t, j + 1, "local") ? new Effect("a global cursor", null) : null;
        }
        if (t.get(i).isName() && SESSION_PROCEDURES.contains(t.get(i).text())) {
            return new Effect(t.get(i).text(), null);
        }
        if ((word(t, i, "exec") || word(t, i, "execute")) && word(t, i + 1, "as") && !(i > 0 && word(t, i - 1, "with"))) {
            return new Effect("EXECUTE AS", null, false, true);
        }
        if (word(t, i, "setuser")) {
            return new Effect("SETUSER", null);
        }
        if (word(t, i, "open") && (word(t, i + 1, "symmetric") || word(t, i + 1, "master"))) {
            return new Effect("an open key", null);
        }
        if (word(t, i, "dbcc") && word(t, i + 1, "traceon")) {
            return new Effect("DBCC TRACEON", null);
        }
        return null;
    }

    /** The effect of making something called {@code name}, if that is a temporary one. A {@code ##global} one lasts
     * beyond the call that made it. */
    private static Effect temporary(String what, String name) {
        return name == null ? null : new Effect(what, null, false, !name.startsWith("##"));
    }

    /** {@code SET language = 'x'} sets a column or a variable, {@code SET LANGUAGE x} the session. */
    private static boolean assigns(List<Token> t, int i) {
        return symbol(t, i, "=") || symbol(t, i, ".")
                || i < t.size() && t.get(i).type() == Type.SYMBOL && COMPOUND.contains(t.get(i).text()) && symbol(t, i + 1, "=");
    }

    /** True if the INTO at {@code i} is a SELECT's, which makes the table, not an INSERT's, MERGE's or OUTPUT's. */
    private static boolean selectInto(List<Token> t, int i) {
        for (int j = i - 1; j >= 0; j--) {
            if (word(t, j, "select")) {
                return true;
            }
            if (word(t, j, "insert") || word(t, j, "merge") || word(t, j, "output")) {
                return false;
            }
        }
        return false;
    }

    /** The {@code #temp} part of the (possibly qualified) name starting at {@code i}, or null if it has none. */
    private static String temporaryName(List<Token> t, int i) {
        while (i < t.size() && t.get(i).isName()) {
            if (t.get(i).text().startsWith("#")) {
                return t.get(i).text();
            }
            if (!symbol(t, ++i, ".")) {
                return null;
            }
            while (symbol(t, i, ".")) {
                i++;
            }
        }
        return null;
    }

    // ---- shared ---------------------------------------------------------------------------------

    private static boolean definesARoutine(List<Token> t) {
        if (!word(t, 0, "create") && !word(t, 0, "alter")) {
            return false;
        }
        // MySQL puts DEFINER = ... and the like between CREATE and the kind of routine
        for (int i = 1; i < t.size() && i < 16; i++) {
            if (symbol(t, i, "(") || word(t, i, "table")) {
                return false;
            }
            if (t.get(i).type() == Type.WORD && (ROUTINE_KINDS.contains(t.get(i).text()) || t.get(i).text().equals("proc")
                    || t.get(i).text().equals("view"))) {
                return true;
            }
        }
        return false;
    }

    private static List<List<Token>> split(List<Token> tokens, String separator) {
        List<List<Token>> parts = new ArrayList<>();
        int depth = 0;
        int from = 0;
        for (int i = 0; i < tokens.size(); i++) {
            if (tokens.get(i).is("(")) {
                depth++;
            } else if (tokens.get(i).is(")")) {
                depth--;
            } else if (depth <= 0 && tokens.get(i).is(separator)) {
                parts.add(tokens.subList(from, i));
                from = i + 1;
            }
        }
        if (from < tokens.size()) {
            parts.add(tokens.subList(from, tokens.size()));
        }
        return parts;
    }

    private static boolean word(List<Token> t, int i, String word) {
        return i >= 0 && i < t.size() && t.get(i).type() == Type.WORD && t.get(i).text().equals(word);
    }

    private static boolean symbol(List<Token> t, int i, String symbol) {
        return i >= 0 && i < t.size() && t.get(i).type() == Type.SYMBOL && t.get(i).text().equals(symbol);
    }
}
