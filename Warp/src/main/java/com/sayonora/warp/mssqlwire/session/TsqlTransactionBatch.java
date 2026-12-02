package com.sayonora.warp.mssqlwire.session;

import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlTokens;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * What a T-SQL batch asks of the session's transaction. A batch that is, as a whole, one savepoint, rollback or commit
 * request (bare, or in the forms drivers send) is told apart exactly, and so is a batch made of transaction statements
 * and session options only. Warp carries those out itself, so a batch that has anything else besides transaction
 * statements cannot be run at all: the rest would be lost. Comments, literals and quoted identifiers never count as
 * keywords.
 *
 * @param name the savepoint or transaction name, for the kinds that carry one
 * @param onlyInTransaction the request was guarded with {@code IF @@TRANCOUNT > 0}
 * @param steps the statements, for a batch of kind {@code SEQUENCE}
 */
record TsqlTransactionBatch(Kind kind, String name, boolean onlyInTransaction, List<Step> steps) {

    enum Kind {
        /** {@code SAVE TRAN name} */
        SAVE,
        /** The batch mssql-jdbc's {@code setSavepoint} sends: begin a transaction if there is none, then save. */
        BEGIN_AND_SAVE,
        /** {@code ROLLBACK TRAN name}: a savepoint's name, or the transaction's own. */
        ROLLBACK_NAMED,
        /** {@code ROLLBACK TRAN @variable} */
        ROLLBACK_VARIABLE,
        /** {@code ROLLBACK [WORK | TRAN]} */
        ROLLBACK,
        /** {@code COMMIT [WORK | TRAN [name]]} */
        COMMIT,
        /** Several transaction statements and session options, or a single BEGIN or option: run each in order. */
        SEQUENCE,
        /** A savepoint request that cannot be carried out faithfully: with other statements, or naming a variable. */
        UNSUPPORTED,
        /** Transaction statements together with anything Warp does not carry out itself. */
        MIXED,
        /** No transaction statement at all. */
        OTHER
    }

    enum Op {
        BEGIN, COMMIT, ROLLBACK, IMPLICIT_ON, IMPLICIT_OFF,
        /** A session option, which Warp acknowledges without doing anything. */
        OPTION,
        /** {@code BEGIN ... END} after an {@code IF} */
        BLOCK
    }

    /** One statement of a {@code SEQUENCE}. {@code condition} is null unless it follows {@code IF @@TRANCOUNT ...}. */
    record Step(Op op, String name, Condition condition, List<Step> block) {
    }

    /** {@code IF @@TRANCOUNT <operator> <value>} */
    record Condition(String operator, int value) {

        boolean holds(int tranCount) {
            return switch (operator) {
                case "=" -> tranCount == value;
                case ">" -> tranCount > value;
                case "<" -> tranCount < value;
                case ">=" -> tranCount >= value;
                case "<=" -> tranCount <= value;
                default -> tranCount != value;
            };
        }
    }

    private static final Set<String> OPERATORS = Set.of("=", ">", "<", ">=", "<=", "<>", "!=");

    /** Options under which SQL Server does not carry out the statements that follow: ignoring ON would run them. */
    private static final Set<String> NOT_RUNNING_OPTIONS = Set.of("fmtonly", "noexec", "parseonly", "showplan_all",
            "showplan_text", "showplan_xml");

    /** Words that start a statement, so they cannot be the name in {@code ROLLBACK TRAN <name>}. */
    private static final Set<String> STATEMENT_WORDS = Set.of("alter", "backup", "begin", "break", "bulk", "checkpoint",
            "close", "commit", "continue", "create", "dbcc", "deallocate", "declare", "delete", "deny", "disable", "drop",
            "else", "enable", "end", "exec", "execute", "fetch", "goto", "grant", "if", "insert", "kill", "merge", "open",
            "print", "raiserror", "readtext", "receive", "reconfigure", "restore", "return", "revert", "revoke",
            "rollback", "save", "select", "send", "set", "setuser", "shutdown", "throw", "truncate", "update",
            "updatetext", "use", "waitfor", "while", "with", "writetext");

    static TsqlTransactionBatch analyze(String sql) {
        List<SqlTokens.Token> all = SqlTokens.tokenize(SourceDialect.SQL_SERVER, sql);
        if (all == null) {
            return of(Kind.MIXED, null, false); // something is left open: nothing can be told apart
        }
        List<SqlTokens.Token> t = SqlTokens.withoutTrailingSemicolons(all);
        int size = t.size();

        if (size == 17 && matches(t, 0, "IF", "@@TRANCOUNT", "=", "0", "BEGIN", "BEGIN", "TRAN", "IF", "@@TRANCOUNT", "=",
                "2", "COMMIT", "TRAN", "END", "SAVE", "TRAN") && isName(t.get(16))) {
            return of(isVariable(t.get(16)) ? Kind.UNSUPPORTED : Kind.BEGIN_AND_SAVE, t.get(16).value(), false);
        }
        boolean guarded = matches(t, 0, "IF", "@@TRANCOUNT", ">", "0");
        int i = guarded ? 4 : 0;
        boolean oneName = i + 3 == size && isTran(t, i + 1) && isName(t.get(i + 2));
        if (matches(t, i, "SAVE") && oneName) {
            return of(isVariable(t.get(i + 2)) ? Kind.UNSUPPORTED : Kind.SAVE, t.get(i + 2).value(), guarded);
        }
        if (matches(t, i, "ROLLBACK")) {
            if (i + 1 == size || (i + 2 == size && (isTran(t, i + 1) || matches(t, i + 1, "WORK")))) {
                return of(Kind.ROLLBACK, null, guarded);
            }
            if (oneName) {
                return of(isVariable(t.get(i + 2)) ? Kind.ROLLBACK_VARIABLE : Kind.ROLLBACK_NAMED, t.get(i + 2).value(),
                        guarded);
            }
        }
        if (matches(t, i, "COMMIT") && endOfCommit(t, i + 1) == size) {
            return of(Kind.COMMIT, null, guarded);
        }

        for (int k = 0; k < all.size(); k++) {
            if (isTran(all, k + 1) && (matches(all, k, "SAVE")
                    || (matches(all, k, "ROLLBACK") && k + 2 < all.size() && isName(all.get(k + 2))))) {
                return of(Kind.UNSUPPORTED, null, false);
            }
        }
        if (!mentionsTransaction(all)) {
            return of(Kind.OTHER, null, false);
        }
        List<Step> steps = new ArrayList<>();
        int end = parseStatements(all, 0, false, steps);
        return end == all.size() ? new TsqlTransactionBatch(Kind.SEQUENCE, null, false, steps)
                : of(Kind.MIXED, null, false);
    }

    private static TsqlTransactionBatch of(Kind kind, String name, boolean guarded) {
        return new TsqlTransactionBatch(kind, name, guarded, List.of());
    }

    /** Whether the batch begins, ends or saves a transaction, changes the implicit mode, or branches on its depth. */
    private static boolean mentionsTransaction(List<SqlTokens.Token> t) {
        for (int k = 0; k < t.size(); k++) {
            if (matches(t, k, "COMMIT") || matches(t, k, "IMPLICIT_TRANSACTIONS")
                    // ALTER DATABASE ... WITH ROLLBACK IMMEDIATE ends nobody's own transaction
                    || (matches(t, k, "ROLLBACK") && !(k > 0 && matches(t, k - 1, "WITH")))
                    || (matches(t, k, "BEGIN") && (isTran(t, k + 1) || matches(t, k + 1, "DISTRIBUTED")))
                    || (matches(t, k, "SAVE") && isTran(t, k + 1))
                    || matches(t, k, "IF", "@@TRANCOUNT") || matches(t, k, "IF", "(", "@@TRANCOUNT")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reads statements into {@code steps} from {@code from} on, up to the end of the batch or, inside a block, up to its
     * {@code END}.
     *
     * @return where reading stopped, or -1 at anything that is not a statement Warp carries out itself
     */
    private static int parseStatements(List<SqlTokens.Token> t, int from, boolean inBlock, List<Step> steps) {
        int i = from;
        while (i < t.size() && !(inBlock && matches(t, i, "END"))) {
            if (matches(t, i, ";")) {
                i++;
            } else if (matches(t, i, "IF")) {
                i = parseIf(t, i + 1, steps);
            } else {
                i = parseSimple(t, i, null, steps);
            }
            if (i < 0) {
                return -1;
            }
        }
        return i;
    }

    private static int parseIf(List<SqlTokens.Token> t, int from, List<Step> steps) {
        int i = from;
        boolean parenthesis = matches(t, i, "(");
        if (parenthesis) {
            i++;
        }
        if (!matches(t, i, "@@TRANCOUNT")) {
            return -1;
        }
        i++;
        StringBuilder operator = new StringBuilder();
        while (i < t.size() && t.get(i).type() == SqlTokens.Type.SYMBOL && "=<>!".contains(t.get(i).value())) {
            operator.append(t.get(i++).value());
        }
        if (!OPERATORS.contains(operator.toString()) || !isNumber(t, i)) {
            return -1;
        }
        Condition condition = new Condition(operator.toString(), Integer.parseInt(t.get(i++).value()));
        if (parenthesis && !matches(t, i++, ")")) {
            return -1;
        }
        if (matches(t, i, "BEGIN") && !isTran(t, i + 1) && !matches(t, i + 1, "DISTRIBUTED")) {
            List<Step> block = new ArrayList<>();
            int end = parseStatements(t, i + 1, true, block);
            if (end < 0 || !matches(t, end, "END") || block.isEmpty()) {
                return -1;
            }
            steps.add(new Step(Op.BLOCK, null, condition, block));
            return end + 1;
        }
        return parseSimple(t, i, condition, steps);
    }

    private static int parseSimple(List<SqlTokens.Token> t, int from, Condition condition, List<Step> steps) {
        Op op;
        String name = null;
        int i = from + 1;
        if (matches(t, from, "BEGIN") && isTran(t, i)) {
            op = Op.BEGIN;
            i++;
            if (i < t.size() && isName(t.get(i))) {
                name = isVariable(t.get(i)) ? null : t.get(i).value();
                i++;
            }
            if (matches(t, i, "WITH", "MARK")) {
                i += 2;
                if (matches(t, i, "N")) {
                    i++;
                }
                if (i < t.size() && t.get(i).type() == SqlTokens.Type.STRING) {
                    i++;
                }
            }
        } else if (matches(t, from, "COMMIT")) {
            op = Op.COMMIT;
            i = endOfCommit(t, i);
        } else if (matches(t, from, "ROLLBACK")) {
            op = Op.ROLLBACK; // a named one was refused above
            if (isTran(t, i) || matches(t, i, "WORK")) {
                i++;
            }
        } else if (matches(t, from, "SET")) {
            return parseSet(t, i, condition, steps);
        } else {
            return -1;
        }
        steps.add(new Step(op, name, condition, List.of()));
        return i;
    }

    /**
     * A {@code SET} of session options, which Warp acknowledges as it does any batch of them, or of the implicit
     * transaction mode. Drivers send both together at login. A variable assignment is neither.
     */
    private static int parseSet(List<SqlTokens.Token> t, int from, Condition condition, List<Step> steps) {
        int i = from;
        if (matches(t, i, "TRANSACTION", "ISOLATION", "LEVEL")) {
            i += 3;
            if (matches(t, i, "READ", "COMMITTED") || matches(t, i, "READ", "UNCOMMITTED")
                    || matches(t, i, "REPEATABLE", "READ")) {
                i += 2;
            } else if (matches(t, i, "SNAPSHOT") || matches(t, i, "SERIALIZABLE")) {
                i++;
            } else {
                return -1;
            }
            steps.add(new Step(Op.OPTION, null, condition, List.of()));
            return i;
        }
        if (matches(t, i, "STATISTICS")) {
            i++;
        }
        if (matches(t, i, "ROWCOUNT") && !matches(t, i + 1, "0")) {
            return -1; // a row limit cannot be applied from here
        }
        boolean implicit = false;
        boolean notRunning = false;
        int names = 0;
        while (true) {
            if (i >= t.size() || t.get(i).type() != SqlTokens.Type.WORD || isVariable(t.get(i))) {
                return -1;
            }
            implicit |= matches(t, i, "IMPLICIT_TRANSACTIONS");
            notRunning |= NOT_RUNNING_OPTIONS.contains(t.get(i).value().toLowerCase(Locale.ROOT));
            names++;
            i++;
            if (!matches(t, i, ",")) {
                break;
            }
            i++;
        }
        Op op = Op.OPTION;
        if (matches(t, i, "ON") || matches(t, i, "OFF")) {
            if (notRunning && matches(t, i, "ON")) {
                return -1;
            }
            if (implicit) {
                op = matches(t, i, "ON") ? Op.IMPLICIT_ON : Op.IMPLICIT_OFF;
            }
            i++;
        } else if (implicit || names > 1) {
            return -1;
        } else {
            i = endOfValue(t, i); // SET TEXTSIZE 2147483647, SET LANGUAGE us_english, SET LOCK_TIMEOUT -1
        }
        if (i >= 0) {
            steps.add(new Step(op, null, condition, List.of()));
        }
        return i;
    }

    /** Where the value of an option that is not switched ON or OFF ends, or -1 if there is none. */
    private static int endOfValue(List<SqlTokens.Token> t, int from) {
        if (matches(t, from, "-")) {
            return isDigits(t, from + 1) ? from + 2 : -1;
        }
        int i = matches(t, from, "N") && from + 1 < t.size() && t.get(from + 1).type() == SqlTokens.Type.STRING
                ? from + 1 : from;
        if (i >= t.size()) {
            return -1;
        }
        SqlTokens.Token value = t.get(i);
        boolean literal = value.type() == SqlTokens.Type.STRING || value.type() == SqlTokens.Type.QUOTED;
        return literal || isDigits(t, i) || (isName(value) && !isVariable(value)) ? i + 1 : -1;
    }

    /** Where a COMMIT's own clauses, starting at {@code from}, end. */
    private static int endOfCommit(List<SqlTokens.Token> t, int from) {
        int j = from;
        if (matches(t, j, "WORK")) {
            j++;
        } else if (isTran(t, j)) {
            j++;
            if (j < t.size() && isName(t.get(j))) {
                j++;
            }
        }
        if (matches(t, j, "WITH", "(", "DELAYED_DURABILITY", "=") && j + 5 < t.size() && matches(t, j + 5, ")")) {
            j += 6;
        }
        return j;
    }

    private static boolean matches(List<SqlTokens.Token> tokens, int from, String... expected) {
        if (from + expected.length > tokens.size()) {
            return false;
        }
        for (int i = 0; i < expected.length; i++) {
            SqlTokens.Token token = tokens.get(from + i);
            boolean bare = token.type() == SqlTokens.Type.WORD || token.type() == SqlTokens.Type.SYMBOL;
            if (!bare || !token.value().equalsIgnoreCase(expected[i])) {
                return false;
            }
        }
        return true;
    }

    private static boolean isTran(List<SqlTokens.Token> tokens, int index) {
        return matches(tokens, index, "TRAN") || matches(tokens, index, "TRANSACTION");
    }

    private static boolean isName(SqlTokens.Token token) {
        if (token.type() == SqlTokens.Type.QUOTED) {
            return true;
        }
        return token.type() == SqlTokens.Type.WORD && !Character.isDigit(token.value().charAt(0))
                && !STATEMENT_WORDS.contains(token.value().toLowerCase(Locale.ROOT));
    }

    private static boolean isDigits(List<SqlTokens.Token> tokens, int index) {
        return index < tokens.size() && tokens.get(index).type() == SqlTokens.Type.WORD
                && tokens.get(index).value().matches("\\d+");
    }

    /** A number small enough to read as an int. */
    private static boolean isNumber(List<SqlTokens.Token> tokens, int index) {
        return isDigits(tokens, index) && tokens.get(index).value().length() <= 9;
    }

    private static boolean isVariable(SqlTokens.Token token) {
        return token.type() == SqlTokens.Type.WORD && token.value().startsWith("@");
    }
}
