package com.sayonora.warp.orawire.translator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class PlSqlBlocksTest {

    @Test
    void blocksAreRecognisedWhateverComesFirst() {
        for (String sql : List.of(
                "BEGIN p; END;",
                "  declare x number; begin null; end;",
                "/* c */ BEGIN null; END;",
                "-- c\nBEGIN null; END;",
                "/* a */ -- b\r\n /* c */begin null; end;",
                "<<outer>> BEGIN null; END;",
                "<< \">>\" >> BEGIN null; END;",
                "﻿ \u0000BEGIN null; END;",
                // Whether a lone carriage return ends a comment decides what comes first: held to be a block.
                "-- a\r BEGIN null; END;",
                "-- a\r SELECT\n BEGIN null; END;")) {
            assertTrue(PlSqlBlocks.isBlock(sql), sql);
        }
    }

    @Test
    void otherStatementsAreNotBlocks() {
        for (String sql : List.of(
                "SELECT 'BEGIN' FROM dual",
                "-- BEGIN\nSELECT 1 FROM dual",
                "/* BEGIN */ UPDATE t SET a = 1",
                "UPDATE begin_t SET x = 1",
                "/* unterminated BEGIN",
                "{call p()}",
                "")) {
            assertFalse(PlSqlBlocks.isBlock(sql), sql);
        }
        assertFalse(PlSqlBlocks.isBlock(null));
    }

    @Test
    void aSingleCallIsRead() {
        assertEquals(new PlSqlBlocks.Call(List.of("touch_orders"), false, false, true, 1, true),
                PlSqlBlocks.singleCall("BEGIN touch_orders(:1); END;"));
        assertEquals(new PlSqlBlocks.Call(List.of("pkg", "proc"), false, false, true, 2, true),
                PlSqlBlocks.singleCall("begin\r\n  pkg.proc(:a, ?);\nend"));
        assertEquals(new PlSqlBlocks.Call(List.of("dbms_output", "new_line"), false, false, false, 0, true),
                PlSqlBlocks.singleCall("BEGIN dbms_output.new_line; END;"));
        assertEquals(new PlSqlBlocks.Call(List.of("dbms_random", "value"), false, true, true, 0, true),
                PlSqlBlocks.singleCall("BEGIN :1 := dbms_random.value(); END;"));
        assertEquals(new PlSqlBlocks.Call(List.of("Proc"), true, false, true, 1, true),
                PlSqlBlocks.singleCall("BEGIN \"Proc\"(?); END;"));
        assertEquals(new PlSqlBlocks.Call(List.of("p"), false, false, true, 3, false),
                PlSqlBlocks.singleCall("/* app */ BEGIN -- c\n p(:1 /* ; */, 'it''s; fine', f(1, 2)); END; -- end"));
        assertNotNull(PlSqlBlocks.singleCall("BEGIN p(a => :1, b => 'x'); END ;"));
    }

    @Test
    void anythingMoreThanASingleCallIsNot() {
        for (String sql : List.of(
                "BEGIN p(:1); DELETE FROM t; END;",
                "BEGIN p; q; END;",
                "BEGIN p(:1); END; DELETE FROM t",
                "BEGIN p(:1); END;;",
                "BEGIN p(:1); END label;",
                "BEGIN p(:1) END;",
                "BEGIN p(:1); EXCEPTION WHEN OTHERS THEN NULL; END;",
                "BEGIN BEGIN p; END; END;",
                "DECLARE n NUMBER; BEGIN p(n); END;",
                "<<l>> BEGIN p; END;",
                "BEGIN END;",
                "BEGIN null; END;",
                "BEGIN DELETE t; END;",
                "BEGIN DELETE (SELECT * FROM t); END;",
                "BEGIN delete.x(1); END;",
                "BEGIN UPDATE t SET a = 1; END;",
                "BEGIN x := 1; END;",
                "BEGIN :1 := 2; END;",
                "BEGIN p(1).x := 2; END;",
                "BEGIN p@remote(1); END;",
                "BEGIN 1p(1); END;",
                "BEGIN p((1); END;",
                "BEGIN p(1)); END;",
                "BEGIN p(,1); END;",
                "BEGIN p(1,); END;",
                "p(1)",
                "")) {
            assertNull(PlSqlBlocks.singleCall(sql), sql);
        }
        assertNull(PlSqlBlocks.singleCall(null));
    }

    @Test
    void textThatOracleMightReadDifferentlyIsNot() {
        for (String sql : List.of(
                "BEGIN p(q'[a]'); END;",
                "BEGIN p(q'[']'); DELETE FROM t; --'); END;",
                "BEGIN p(Nq'{x}'); END;",
                "BEGIN p(1q'[']'); END;",
                "BEGIN p(1 -- c\r); DELETE FROM t;\n); END;",
                "BEGIN p('unterminated); END;",
                "BEGIN p(\"unterminated); END;",
                "BEGIN p(1); END; /* unterminated",
                "BEGIN p($$plsql_line); END;",
                "BEGIN p(1 $if false $then $end); END;",
                "BEGIN p(1); END;",
                "BEGIN p(1); END;\u0000",
                "BEGİN p(1); END;")) {
            assertNull(PlSqlBlocks.singleCall(sql), sql);
        }
    }
}
