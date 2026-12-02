package com.sayonora.warp.orawire.session;

import com.sayonora.warp.orawire.translator.PlSqlBlocks;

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
        PlSqlBlocks.Call call = PlSqlBlocks.singleCall(sql);
        if (call == null || call.quoted() || call.name().size() != 2 || !call.plainBindArguments()) {
            return null;
        }
        return new PlSqlSingleCall(String.join(".", call.name()), call.returnBind(), call.argumentCount());
    }
}
