package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class SqlKeywordsTest {

    private static String postgres(String sql) {
        return SqlKeywords.leading(sql, SourceDialect.POSTGRES);
    }

    @Test
    void bareStatement() {
        assertEquals("UPDATE", postgres("update t set a = 1"));
        assertEquals("INSERT", postgres("  \n\tInsert INTO t VALUES (1)"));
        assertEquals("VACUUM", postgres("vacuum;"));
    }

    @Test
    void leadingCommentsAreSkipped() {
        assertEquals("UPDATE", postgres("/* app */ UPDATE t SET a = 1"));
        assertEquals("DELETE", postgres("-- app\nDELETE FROM t"));
        assertEquals("DELETE", postgres("-- app\r\nDELETE FROM t"));
        assertEquals("INSERT", postgres("  /* a */\n-- b\n\t/* c */INSERT INTO t VALUES (1)"));
        assertEquals("UPDATE", postgres("/* select\n insert */ UPDATE t SET a = 1"));
        assertEquals("UPDATE", postgres("/**/UPDATE t SET a = 1"));
    }

    @Test
    void commentGluedToTheVerbIsNotPartOfIt() {
        assertEquals("UPDATE", postgres("UPDATE/*c*/t SET a = 1"));
        assertEquals("DELETE", postgres("DELETE--c\nFROM t"));
    }

    @Test
    void postgresAndSqlServerNestBlockComments() {
        String sql = "/* outer /* inner */ select */ UPDATE t SET a = 1";
        assertEquals("UPDATE", postgres(sql));
        assertEquals("UPDATE", SqlKeywords.leading(sql, SourceDialect.SQL_SERVER));
    }

    @Test
    void oracleBlockCommentsEndAtTheFirstTerminator() {
        assertEquals("UPDATE", SqlKeywords.leading("/* a /* b */ UPDATE t SET a = 1", SourceDialect.ORACLE));
    }

    @Test
    void nothingToFind() {
        assertEquals("", postgres(""));
        assertEquals("", postgres("   "));
        assertEquals("", postgres("/* only a comment */"));
        assertEquals("", postgres("-- only a comment"));
        assertEquals("", postgres("/* never closed UPDATE t"));
        assertEquals("", postgres("(SELECT 1)"));
        assertEquals("", postgres("- not a comment"));
        assertEquals("", postgres("/ not a comment"));
    }
}
