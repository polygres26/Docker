package com.sayonora.warp.mssqlwire.session;

import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlTokens;
import java.util.List;
import java.util.Set;

/**
 * What a T-SQL batch asks of the session's transaction. A batch that is, as a whole, one savepoint, rollback or commit
 * request (bare, or in the forms drivers send) is told apart exactly. Comments, literals and quoted identifiers never
 * count as keywords.
 *
 * @param name the savepoint or transaction name, for the kinds that carry one
 * @param onlyInTransaction the request was guarded with {@code IF @@TRANCOUNT > 0}
 * @param code the batch's words and symbols alone, for the batches of kind {@code OTHER}
 * @param beginName the name given to {@code BEGIN TRAN name} in the batch, or null
 */
record TsqlTransactionBatch(Kind kind, String name, boolean onlyInTransaction, String code, String beginName) {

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
        /** A savepoint request that cannot be carried out faithfully: with other statements, or naming a variable. */
        UNSUPPORTED,
        /** Anything else. */
        OTHER
    }

    /** Words that start a statement, so they cannot be the name in {@code ROLLBACK TRAN <name>}. */
    private static final Set<String> STATEMENT_WORDS = Set.of("alter", "begin", "break", "close", "commit", "continue",
            "create", "deallocate", "declare", "delete", "deny", "drop", "else", "end", "exec", "execute", "fetch", "goto",
            "grant", "if", "insert", "merge", "open", "print", "raiserror", "return", "revoke", "rollback", "save",
            "select", "set", "throw", "truncate", "update", "use", "waitfor", "while", "with");

    static TsqlTransactionBatch analyze(String sql) {
        List<SqlTokens.Token> all = SqlTokens.tokenize(SourceDialect.SQL_SERVER, sql);
        if (all == null) {
            return new TsqlTransactionBatch(Kind.OTHER, null, false, sql, null);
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
        StringBuilder code = new StringBuilder();
        String beginName = null;
        for (int k = 0; k < all.size(); k++) {
            SqlTokens.Token token = all.get(k);
            if (token.type() == SqlTokens.Type.WORD || token.type() == SqlTokens.Type.SYMBOL) {
                code.append(token.value()).append(' ');
            }
            if (beginName == null && matches(all, k, "BEGIN") && isTran(all, k + 1) && k + 2 < all.size()
                    && isName(all.get(k + 2)) && !isVariable(all.get(k + 2))) {
                beginName = all.get(k + 2).value();
            }
        }
        return new TsqlTransactionBatch(Kind.OTHER, null, false, code.toString(), beginName);
    }

    private static TsqlTransactionBatch of(Kind kind, String name, boolean guarded) {
        return new TsqlTransactionBatch(kind, name, guarded, "", null);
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
                && !STATEMENT_WORDS.contains(token.value().toLowerCase(java.util.Locale.ROOT));
    }

    private static boolean isVariable(SqlTokens.Token token) {
        return token.type() == SqlTokens.Type.WORD && token.value().startsWith("@");
    }
}
