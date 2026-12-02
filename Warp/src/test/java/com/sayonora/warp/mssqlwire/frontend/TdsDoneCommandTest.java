package com.sayonora.warp.mssqlwire.frontend;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

/** The DONE token's CurCmd field must name the statement's own verb, whatever comments sit in front of it. */
class TdsDoneCommandTest {

    private static final int INSERT = 195;
    private static final int DELETE = 196;
    private static final int UPDATE = 197;

    @Test
    void bareStatement() {
        assertEquals(INSERT, TdsTokens.curCmdFor("INSERT INTO t VALUES (1)"));
        assertEquals(UPDATE, TdsTokens.curCmdFor("update t set a = 1"));
        assertEquals(DELETE, TdsTokens.curCmdFor("  DELETE FROM t"));
    }

    @Test
    void leadingComments() {
        assertEquals(UPDATE, TdsTokens.curCmdFor("/* app */ UPDATE t SET a = 1"));
        assertEquals(DELETE, TdsTokens.curCmdFor("-- app\nDELETE FROM t"));
        assertEquals(DELETE, TdsTokens.curCmdFor("/* outer /* inner */ update */ DELETE FROM t"));
        assertEquals(UPDATE, TdsTokens.curCmdFor("UPDATE/*c*/t SET a = 1"));
    }
}
