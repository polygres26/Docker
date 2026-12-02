package com.sayonora.warp.mssqlwire.session;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * What to do with a T-SQL batch that begins with {@code SET} when Warp translates for another engine. The backend is
 * not given T-SQL settings: the ones Warp may ignore are dropped, and {@code ROWCOUNT}, {@code FMTONLY} and {@code
 * IMPLICIT_TRANSACTIONS} are reported for Warp to apply. Everything else in the batch runs, or the whole batch is
 * refused: nothing is reported as done that was not.
 *
 * <p>SET statements are read at the start of the batch, where they need no semicolon, and after a semicolon further on.
 * Anywhere else the word may belong to another statement ({@code UPDATE t SET ...}) and is left to the backend, which
 * rejects a T-SQL setting it meets there. A batch of nothing but transaction statements and settings is
 * {@link TsqlTransactionBatch}'s to run, semicolons or not.
 *
 * @param sql what is left to run, for the kinds that run something
 * @param implicitTransactions what the batch switches {@code IMPLICIT_TRANSACTIONS} to, or null if it does not
 * @param droppedBinds positions, among the batch's {@code ?} markers, of those that went with a dropped setting
 * @param refusal why nothing may run, for {@link Kind#REFUSE}
 * @param ahead what the batch sets {@code ROWCOUNT} and {@code FMTONLY} to ahead of what it runs
 * @param after what it leaves them at
 */
record TsqlSetBatch(Kind kind, String sql, Boolean implicitTransactions, Set<Integer> droppedBinds, String refusal,
        Limits ahead, Limits after) {

    /** Each null where the batch does not set it; {@code rowCount} is -1 where the value is not a whole number. */
    record Limits(Long rowCount, Boolean fmtOnly) {
        static final Limits UNCHANGED = new Limits(null, null);
    }

    /** What a batch would have the backend do, as far as a row limit or {@code FMTONLY} cares. */
    enum Shape {
        /** Nothing at all, or {@code USE}. */
        NO_STATEMENT,
        /** A single query. */
        QUERY,
        /** Only transaction statements. */
        TRANSACTION,
        /** Anything else, a write included. */
        OTHER
    }

    enum Kind {
        /** Does not begin with SET: handled like any other batch. */
        NOT_SET,
        /** Nothing but settings Warp may ignore: acknowledged. */
        SETTINGS_ONLY,
        /** {@code sql} is the rest of the batch; it holds no transaction statement. */
        RUN,
        /** {@code sql} describes the columns of the query {@code SET FMTONLY ON} covers, without returning rows. */
        DESCRIBE,
        /** {@code sql} is the single transaction statement that follows the settings. */
        TRANSACTION,
        /** {@code sql} is the whole batch, nothing but transaction statements and settings, to be run step by step. */
        SEQUENCE,
        /** Nothing may run. */
        REFUSE
    }

    /** Settings that are only ON or OFF and may be ignored either way. */
    private static final Set<String> IGNORABLE_FLAGS = Set.of("ansi_defaults", "ansi_null_dflt_off",
            "ansi_null_dflt_on", "ansi_nulls", "ansi_padding", "ansi_warnings", "arithabort", "arithignore",
            "concat_null_yields_null", "cursor_close_on_commit", "disable_def_cnst_chk", "forceplan", "no_browsetable",
            "nocount", "numeric_roundabort", "quoted_identifier", "remote_proc_transactions", "xact_abort");

    /** Settings under which SQL Server does not run what follows: ignoring ON would run it. */
    private static final Set<String> NOT_RUNNING_FLAGS = Set.of("noexec", "parseonly", "showplan_all", "showplan_text",
            "showplan_xml");

    private static final Set<String> STATISTICS = Set.of("io", "profile", "time", "xml");

    private static final String ROW_LIMIT = "SET ROWCOUNT shares this batch with other statements, which Warp cannot "
            + "limit; send it on its own ahead of a query, or use TOP";

    /** Words T-SQL reserves that change something or start another statement. */
    private static final Set<String> NOT_IN_A_QUERY = Set.of("alter", "backup", "begin", "bulk", "commit", "create",
            "dbcc", "declare", "delete", "deny", "drop", "exec", "execute", "grant", "insert", "into", "kill", "merge",
            "reconfigure", "restore", "revoke", "rollback", "save", "set", "shutdown", "truncate", "update",
            "updatetext", "use", "writetext");

    private static final Pattern STARTS_WITH_SET = Pattern.compile("^\\s*set\\b", Pattern.CASE_INSENSITIVE);

    static TsqlSetBatch analyze(String sql) {
        List<Token> t = tokenize(sql);
        if (t == null) {
            return STARTS_WITH_SET.matcher(sql).find()
                    ? refuse("it has an unterminated comment, string or quoted name") : notSet(sql);
        }
        int size = t.size();
        int i = 0;
        while (i < size && t.get(i).is(";")) {
            i++;
        }
        if (i == size || !t.get(i).is("set")) {
            return notSet(sql);
        }
        BitSet dropped = new BitSet(size);
        dropped.set(0, i);
        Boolean implicit = null;
        Boolean fmtOnly = null;
        Long rowCount = null;
        while (i < size && (t.get(i).is("set") || t.get(i).is(";"))) {
            if (t.get(i).is(";")) {
                dropped.set(i++);
                continue;
            }
            Setting setting = read(t, i);
            if (setting == null) {
                return unknown(sql, t, i);
            }
            if (setting.stopsExecution()) {
                return stopsExecution(setting);
            }
            if (setting.flags.contains("implicit_transactions")) {
                implicit = setting.on;
            }
            if (setting.flags.contains("fmtonly")) {
                fmtOnly = setting.on;
            }
            if (setting.rowCount != null) {
                rowCount = setting.rowCount;
            }
            dropped.set(i, setting.end);
            i = setting.end;
        }
        Limits ahead = new Limits(rowCount, fmtOnly);
        if (i == size) {
            return new TsqlSetBatch(Kind.SETTINGS_ONLY, "", implicit, Set.of(), null, ahead, ahead);
        }
        if (rowCount != null && rowCount != 0) {
            return refuse(ROW_LIMIT);
        }
        boolean describe = Boolean.TRUE.equals(fmtOnly);
        Long rowCountAfter = rowCount;
        Boolean fmtOnlyAfter = fmtOnly;

        // The rest: settings after a semicolon go too, as does the SET FMTONLY OFF that closes a described query.
        int depth = 0;
        int afterDropped = -1;
        boolean laterModeSwitch = false;
        for (int j = i; j < size; j++) {
            Token token = t.get(j);
            depth += token.is("(") ? 1 : token.is(")") ? -1 : 0;
            if (depth != 0 || !token.is("set")) {
                continue;
            }
            boolean startsStatement = j > i && (t.get(j - 1).is(";") || j == afterDropped);
            if (!startsStatement && !(describe && is(t, j + 1, "fmtonly") && is(t, j + 2, "off"))) {
                continue;
            }
            Setting setting = read(t, j);
            if (setting == null) {
                return unknown(sql, t, j);
            }
            if (setting.stopsExecution()) {
                return stopsExecution(setting);
            }
            if (setting.flags.contains("implicit_transactions")) {
                laterModeSwitch = true; // stays in the batch: only a run of transaction statements can apply it
                continue;
            }
            if (setting.on && setting.flags.contains("fmtonly")) {
                return refuse("SET FMTONLY ON is only supported ahead of the other statements in a batch");
            }
            if (setting.rowCount != null) {
                if (setting.rowCount != 0) {
                    return refuse(ROW_LIMIT);
                }
                rowCountAfter = setting.rowCount;
            }
            if (setting.flags.contains("fmtonly")) {
                fmtOnlyAfter = false;
            }
            dropped.set(j, setting.end);
            j = setting.end - 1;
            afterDropped = setting.end;
            while (afterDropped < size && t.get(afterDropped).is(";")) {
                dropped.set(afterDropped++);
                j++;
            }
        }

        List<Token> rest = new ArrayList<>();
        for (int j = i; j < size; j++) {
            if (!dropped.get(j)) {
                rest.add(t.get(j));
            }
        }
        while (!rest.isEmpty() && rest.get(rest.size() - 1).is(";")) {
            rest.remove(rest.size() - 1);
        }
        Limits after = new Limits(rowCountAfter, fmtOnlyAfter);
        if (!describe && controlsTransaction(rest) && !(isOneTransactionStatement(rest) && !laterModeSwitch)) {
            if (TsqlTransactionBatch.analyze(sql).kind() == TsqlTransactionBatch.Kind.SEQUENCE) {
                return new TsqlSetBatch(Kind.SEQUENCE, sql, null, Set.of(), null, ahead, after);
            }
            return refuse(laterModeSwitch
                    ? "SET IMPLICIT_TRANSACTIONS is only supported ahead of the other statements in a batch"
                    : "transaction statements cannot share a batch with other statements here");
        }
        if (describe) {
            if (laterModeSwitch) {
                return refuse("SET IMPLICIT_TRANSACTIONS is only supported ahead of the other statements in a batch");
            }
            if (shape(rest) != Shape.QUERY) {
                return refuse("SET FMTONLY ON can only describe a single SELECT here, and nothing under it may run");
            }
            return new TsqlSetBatch(Kind.DESCRIBE, description(sql, t, dropped), implicit, binds(t, dropped), null,
                    ahead, after);
        }
        if (controlsTransaction(rest)) { // a single statement, or it was dealt with above
            StringBuilder words = new StringBuilder();
            rest.forEach(token -> words.append(words.isEmpty() ? "" : " ").append(token.text));
            return new TsqlSetBatch(Kind.TRANSACTION, words.toString(), implicit, binds(t, dropped), null, ahead,
                    after);
        }
        return new TsqlSetBatch(Kind.RUN, without(sql, t, dropped), implicit, binds(t, dropped), null, ahead, after);
    }

    static Shape shapeOf(String sql) {
        List<Token> t = tokenize(sql);
        return t == null ? Shape.OTHER : shape(t);
    }

    /** This batch, a single query, turned into one that returns its columns and none of its rows. */
    TsqlSetBatch described() {
        List<Token> t = tokenize(sql);
        BitSet dropped = new BitSet(t.size());
        for (int i = 0; i < t.size() && t.get(i).is(";"); i++) {
            dropped.set(i);
        }
        return new TsqlSetBatch(Kind.DESCRIBE, description(sql, t, dropped), implicitTransactions, droppedBinds, null,
                ahead, after);
    }

    private static String description(String sql, List<Token> t, BitSet dropped) {
        for (int i = t.size() - 1; i >= 0 && (t.get(i).is(";") || dropped.get(i)); i--) {
            dropped.set(i);
        }
        return "SELECT * FROM (" + without(sql, t, dropped) + "\n) AS warp_fmtonly_probe WHERE 1 = 0";
    }

    private static Shape shape(List<Token> all) {
        int from = 0;
        int to = all.size();
        while (from < to && all.get(from).is(";")) {
            from++;
        }
        while (to > from && all.get(to - 1).is(";")) {
            to--;
        }
        List<Token> t = all.subList(from, to);
        if (t.isEmpty() || is(t, 0, "use") && isName(t, 1) && t.size() == 2) {
            return Shape.NO_STATEMENT;
        }
        if ((is(t, 0, "select") || is(t, 0, "with") || is(t, 0, "("))
                && t.stream().noneMatch(token -> token.is(";") || isNotInAQuery(token))) {
            return Shape.QUERY;
        }
        return isOnlyTransactionStatements(t) ? Shape.TRANSACTION : Shape.OTHER;
    }

    private static boolean isNotInAQuery(Token token) {
        return token.type == Type.WORD && NOT_IN_A_QUERY.contains(token.text.toLowerCase(Locale.ROOT));
    }

    /** True if {@code t} holds nothing but the words of transaction statements, their names and the {@code
     * @@TRANCOUNT} conditions drivers put around them. */
    private static boolean isOnlyTransactionStatements(List<Token> t) {
        boolean any = false;
        for (int i = 0; i < t.size(); i++) {
            String word = word(t, i);
            boolean verb = word.equals("begin") || word.equals("commit") || word.equals("rollback")
                    || word.equals("save");
            boolean name = i > 0 && isTran(t, i - 1) && isName(t, i) && !isNotInAQuery(t.get(i));
            if (!(verb || name || isTran(t, i) || Set.of("if", "end", "work", "distributed", "@@trancount").contains(word)
                    || !word.isEmpty() && word.chars().allMatch(Character::isDigit)
                    || t.get(i).is("=") || t.get(i).is(">") || t.get(i).is("<") || t.get(i).is(";"))) {
                return false;
            }
            any |= verb;
        }
        return any;
    }

    /** {@code values} without those that belonged to dropped settings. */
    List<Object> remainingBinds(List<Object> values) {
        if (droppedBinds.isEmpty()) {
            return values;
        }
        List<Object> left = new ArrayList<>(values.size());
        for (int i = 0; i < values.size(); i++) {
            if (!droppedBinds.contains(i)) {
                left.add(values.get(i));
            }
        }
        return left;
    }

    private static TsqlSetBatch notSet(String sql) {
        return new TsqlSetBatch(Kind.NOT_SET, sql, null, Set.of(), null, Limits.UNCHANGED, Limits.UNCHANGED);
    }

    static TsqlSetBatch refuse(String why) {
        return new TsqlSetBatch(Kind.REFUSE, "", null, Set.of(), "Warp did not run this batch: " + why + ".",
                Limits.UNCHANGED, Limits.UNCHANGED);
    }

    private static TsqlSetBatch unknown(String sql, List<Token> t, int set) {
        String what = set + 1 < t.size() ? sql.substring(t.get(set).start, t.get(set + 1).end) : "SET";
        return refuse("\"" + what + "\" is not a setting Warp can ignore, and it cannot apply it"
                + (set + 1 < t.size() && t.get(set + 1).text.startsWith("@") ? " (T-SQL variables are not supported)" : ""));
    }

    private static TsqlSetBatch stopsExecution(Setting setting) {
        String names = String.join(", ", setting.flags.stream().filter(NOT_RUNNING_FLAGS::contains).sorted().toList());
        return refuse("SET " + names.toUpperCase(Locale.ROOT)
                + " ON asks for statements not to be run, which Warp cannot do");
    }

    /** One SET statement.
     *
     * @param end the index of the token after it
     * @param flags the options of an {@code ON | OFF} statement, else empty
     * @param rowCount the value of {@code SET ROWCOUNT}, -1 if it is not a whole number; else null */
    private record Setting(int end, List<String> flags, boolean on, Long rowCount) {

        boolean stopsExecution() {
            return on && flags.stream().anyMatch(NOT_RUNNING_FLAGS::contains);
        }
    }

    private static Setting ignorable(int end) {
        return end < 0 ? null : new Setting(end, List.of(), false, null);
    }

    /** The SET statement starting at {@code set}, or null if it is not a setting known here. */
    private static Setting read(List<Token> t, int set) {
        int i = set + 1;
        switch (word(t, i)) {
            case "transaction": {
                if (!is(t, i + 1, "isolation") || !is(t, i + 2, "level")) {
                    return null;
                }
                int j = i + 3;
                if (is(t, j, "read") && (is(t, j + 1, "committed") || is(t, j + 1, "uncommitted"))
                        || is(t, j, "repeatable") && is(t, j + 1, "read")) {
                    return ignorable(j + 2);
                }
                return is(t, j, "snapshot") || is(t, j, "serializable") ? ignorable(j + 1) : null;
            }
            case "textsize", "lock_timeout", "query_governor_cost_limit", "datefirst":
                return ignorable(afterNumber(t, i + 1));
            case "rowcount": {
                int end = afterNumber(t, i + 1);
                if (end < 0) {
                    return null;
                }
                String value = end == i + 2 ? t.get(i + 1).text : "";
                return new Setting(end, List.of(), false, value.matches("\\d{1,18}") ? Long.parseLong(value) : -1L);
            }
            case "deadlock_priority":
                return ignorable(is(t, i + 1, "low") || is(t, i + 1, "normal") || is(t, i + 1, "high")
                        || isString(t, i + 1) ? i + 2 : afterNumber(t, i + 1));
            case "dateformat", "language":
                return isName(t, i + 1) || isString(t, i + 1) || is(t, i + 1, "?") ? ignorable(i + 2) : null;
            case "context_info":
                return word(t, i + 1).startsWith("0x") || is(t, i + 1, "?") ? ignorable(i + 2) : null;
            case "fips_flagger":
                return isString(t, i + 1) || is(t, i + 1, "off") ? ignorable(i + 2) : null;
            case "identity_insert": {
                int j = i + 1;
                if (!isName(t, j)) {
                    return null;
                }
                j++;
                while (is(t, j, ".")) {
                    while (is(t, j, ".")) {
                        j++;
                    }
                    j++;
                }
                return is(t, j, "on") || is(t, j, "off") ? ignorable(j + 1) : null;
            }
            case "statistics":
                return onOff(t, i + 1, STATISTICS, false);
            case "offsets":
                return onOff(t, i + 1, null, false);
            default:
                return onOff(t, i, null, true);
        }
    }

    /** {@code option [, option]... ON | OFF} from {@code from}. With {@code flags}, the options must be known flags and
     * are reported; otherwise they must be among {@code allowed} (any word if null) and the statement is ignorable. */
    private static Setting onOff(List<Token> t, int from, Set<String> allowed, boolean flags) {
        List<String> options = new ArrayList<>();
        int i = from;
        while (true) {
            String option = word(t, i);
            boolean known = flags
                    ? IGNORABLE_FLAGS.contains(option) || NOT_RUNNING_FLAGS.contains(option) || option.equals("fmtonly")
                            || option.equals("implicit_transactions")
                    : !option.isEmpty() && (allowed == null || allowed.contains(option));
            if (!known) {
                return null;
            }
            options.add(option);
            if (!is(t, ++i, ",")) {
                break;
            }
            i++;
        }
        if (!is(t, i, "on") && !is(t, i, "off")) {
            return null;
        }
        return new Setting(i + 1, flags ? options : List.of(), is(t, i, "on"), null);
    }

    /** The index after the number or {@code ?} marker at {@code i}, or -1 if there is none. */
    private static int afterNumber(List<Token> t, int i) {
        if (is(t, i, "?")) {
            return i + 1;
        }
        if (is(t, i, "-") || is(t, i, "+")) {
            i++;
        }
        String number = word(t, i);
        if (number.isEmpty() || !Character.isDigit(number.charAt(0))) {
            return -1;
        }
        return is(t, i + 1, ".") && !word(t, i + 2).isEmpty() ? i + 3 : i + 1;
    }

    private static boolean controlsTransaction(List<Token> t) {
        for (int i = 0; i < t.size(); i++) {
            if (is(t, i, "commit") || is(t, i, "rollback") || is(t, i, "implicit_transactions")
                    || is(t, i, "begin") && (isTran(t, i + 1) || is(t, i + 1, "distributed"))
                    || is(t, i, "save") && isTran(t, i + 1)
                    || is(t, i, "if") && is(t, i + 1, "@@trancount")) {
                return true;
            }
        }
        return false;
    }

    /** {@code [IF @@TRANCOUNT > 0] COMMIT | ROLLBACK [WORK | TRAN [name]]}, {@code BEGIN TRAN [name]} or
     * {@code SAVE TRAN name}. */
    private static boolean isOneTransactionStatement(List<Token> t) {
        int i = is(t, 0, "if") && is(t, 1, "@@trancount") && is(t, 2, ">") && is(t, 3, "0") ? 4 : 0;
        boolean ends = is(t, i, "commit") || is(t, i, "rollback");
        if (ends && (i + 1 == t.size() || is(t, i + 1, "work") && i + 2 == t.size())) {
            return true;
        }
        if (!(ends || is(t, i, "begin") || is(t, i, "save")) || !isTran(t, i + 1)) {
            return false;
        }
        return i + 2 == t.size() && !is(t, i, "save") || i + 3 == t.size() && isName(t, i + 2);
    }

    private static boolean isTran(List<Token> t, int i) {
        return is(t, i, "tran") || is(t, i, "transaction");
    }

    private static boolean is(List<Token> t, int i, String text) {
        return i < t.size() && t.get(i).is(text);
    }

    /** The unquoted word at {@code i}, in lower case, or an empty string. */
    private static String word(List<Token> t, int i) {
        return i < t.size() && t.get(i).type == Type.WORD ? t.get(i).text.toLowerCase(Locale.ROOT) : "";
    }

    private static boolean isName(List<Token> t, int i) {
        return i < t.size() && (t.get(i).type == Type.WORD || t.get(i).type == Type.QUOTED);
    }

    private static boolean isString(List<Token> t, int i) {
        return i < t.size() && t.get(i).type == Type.STRING;
    }

    /** {@code sql} with the dropped tokens cut out; comments stay. */
    private static String without(String sql, List<Token> t, BitSet dropped) {
        StringBuilder left = new StringBuilder();
        int copied = 0;
        for (int i = dropped.nextSetBit(0); i >= 0; i = dropped.nextSetBit(i + 1)) {
            Token token = t.get(i);
            String gap = sql.substring(copied, token.start);
            if (i == 0 || !dropped.get(i - 1)) {
                left.append(gap).append(' '); // a run of dropped tokens leaves one blank
            } else if (!gap.isBlank()) {
                left.append(gap); // a comment inside the run
            }
            copied = token.end;
        }
        return left.append(sql.substring(copied)).toString().strip();
    }

    private static Set<Integer> binds(List<Token> t, BitSet dropped) {
        Set<Integer> positions = new java.util.HashSet<>();
        int marker = 0;
        for (int i = 0; i < t.size(); i++) {
            if (t.get(i).is("?")) {
                if (dropped.get(i)) {
                    positions.add(marker);
                }
                marker++;
            }
        }
        return positions;
    }

    private enum Type { WORD, QUOTED, STRING, SYMBOL }

    private record Token(Type type, String text, int start, int end) {
        /** True if this is the unquoted word or symbol {@code s}, in any case. */
        boolean is(String s) {
            return (type == Type.WORD || type == Type.SYMBOL) && text.equalsIgnoreCase(s);
        }
    }

    /** Words, quoted names, strings and symbols with their places, comments skipped; null if one is not terminated. */
    private static List<Token> tokenize(String sql) {
        List<Token> tokens = new ArrayList<>();
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            char next = i + 1 < n ? sql.charAt(i + 1) : '\0';
            int end = i + 1;
            Type type = Type.SYMBOL;
            if (Character.isWhitespace(c)) {
                i = end;
                continue;
            } else if (c == '-' && next == '-') {
                int newline = sql.indexOf('\n', i);
                i = newline < 0 ? n : newline;
                continue;
            } else if (c == '/' && next == '*') {
                int depth = 0; // T-SQL block comments nest
                do {
                    if (sql.startsWith("/*", i)) {
                        depth++;
                        i += 2;
                    } else if (sql.startsWith("*/", i)) {
                        depth--;
                        i += 2;
                    } else {
                        i++;
                    }
                } while (depth > 0 && i < n);
                if (depth > 0) {
                    return null;
                }
                continue;
            } else if (c == '\'' || c == '"' || c == '[' || (c == 'n' || c == 'N') && next == '\'') {
                int open = c == 'n' || c == 'N' ? i + 1 : i;
                end = afterClosing(sql, open, c == '[' ? ']' : sql.charAt(open));
                if (end < 0) {
                    return null;
                }
                type = c == '[' || c == '"' ? Type.QUOTED : Type.STRING;
            } else if (isWordChar(c)) {
                while (end < n && isWordChar(sql.charAt(end))) {
                    end++;
                }
                type = Type.WORD;
            }
            tokens.add(new Token(type, sql.substring(i, end), i, end));
            i = end;
        }
        return tokens;
    }

    private static boolean isWordChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$' || c == '#' || c == '@';
    }

    /** The index after the quote closing the one at {@code open}, doubled closing quotes read as one; -1 if none. */
    private static int afterClosing(String sql, int open, char closing) {
        for (int i = open + 1; i < sql.length(); i++) {
            if (sql.charAt(i) == closing) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == closing) {
                    i++;
                } else {
                    return i + 1;
                }
            }
        }
        return -1;
    }
}
