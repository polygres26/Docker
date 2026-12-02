package com.sayonora.warp.orawire.session;

import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlTokens;
import java.util.List;

/**
 * A PL/SQL block that is, as a whole, one packaged call with bind variables for arguments -- what a JDBC
 * {@code CallableStatement} sends: {@code BEGIN [:r :=] package.name[(:a, ...)]; END;}. Only such a block may be
 * rewritten into a plain function call: from any longer one, everything but the call would be lost.
 *
 * @param name {@code package.name} as written
 * @param isFunction the call's result is assigned to a bind variable
 * @param argumentCount the number of arguments in parentheses
 */
record PlSqlSingleCall(String name, boolean isFunction, int argumentCount) {

    /** The call if {@code sql} is nothing but one, otherwise null. */
    static PlSqlSingleCall parse(String sql) {
        List<SqlTokens.Token> t = SqlTokens.tokenize(SourceDialect.ORACLE, sql);
        if (t == null || !word(t, 0, "begin")) {
            return null;
        }
        int i = 1;
        boolean function = isBind(t, i);
        if (function) {
            if (!symbol(t, i + 2, ':') || !symbol(t, i + 3, '=')) {
                return null;
            }
            i += 4;
        }
        if (!isWord(t, i) || !symbol(t, i + 1, '.') || !isWord(t, i + 2)) {
            return null;
        }
        String name = t.get(i).value() + "." + t.get(i + 2).value();
        i += 3;
        int arguments = 0;
        if (symbol(t, i, '(')) {
            i++;
            while (isBind(t, i)) {
                arguments++;
                i += 2;
                if (!symbol(t, i, ',') || !isBind(t, i + 1)) {
                    break;
                }
                i++;
            }
            if (!symbol(t, i++, ')')) {
                return null;
            }
        }
        if (!symbol(t, i, ';') || !word(t, i + 1, "end")) {
            return null;
        }
        i += 2;
        if (symbol(t, i, ';')) {
            i++;
        }
        return i == t.size() ? new PlSqlSingleCall(name, function, arguments) : null;
    }

    private static boolean isBind(List<SqlTokens.Token> t, int i) {
        return symbol(t, i, ':') && isWord(t, i + 1);
    }

    private static boolean isWord(List<SqlTokens.Token> t, int i) {
        return i < t.size() && t.get(i).type() == SqlTokens.Type.WORD;
    }

    private static boolean word(List<SqlTokens.Token> t, int i, String expected) {
        return i < t.size() && t.get(i).is(expected);
    }

    private static boolean symbol(List<SqlTokens.Token> t, int i, char expected) {
        return i < t.size() && t.get(i).isSymbol(expected);
    }
}
