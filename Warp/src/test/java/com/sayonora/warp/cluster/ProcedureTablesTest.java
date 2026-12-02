package com.sayonora.warp.cluster;

import static com.sayonora.warp.core.SourceDialect.ORACLE;
import static com.sayonora.warp.core.SourceDialect.POSTGRES;
import static com.sayonora.warp.core.SourceDialect.SQL_SERVER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.SourceDialect;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class ProcedureTablesTest {

    private static final ProcedureTables MAP = ProcedureTables.parse(
            "bump=orders, order_items; Billing.Close_Month=*; log_it=none; pkg.touch=public.stock; b=bees;");

    private static ProcedureTables.Effect cover(String sql, SourceDialect dialect) {
        return MAP.coverCalls(ProcedureTables.code(sql, dialect));
    }

    @Test
    void aSettingThatCannotBeReadStopsStartup() {
        for (String bad : List.of("bump", "=orders", "bump=", "bump=orders,none", "bu mp=orders", "bump=or ders")) {
            assertThrows(IllegalArgumentException.class, () -> ProcedureTables.parse(bad), bad);
        }
        ProcedureTables.parse(null);
        ProcedureTables.parse("  ;  ");
    }

    @Test
    void namesMatchInAnySchemaAndTheMostSpecificWins() {
        ProcedureTables map = ProcedureTables.parse("p=a; audit.p=b");
        assertEquals(Set.of("a"), map.forCall("p").tables());
        assertEquals(Set.of("a"), map.forCall("dbo.P").tables());
        assertEquals(Set.of("b"), map.forCall("[audit].[p]").tables());
        assertEquals(Set.of("b"), map.forCall("db.audit.p").tables());
        assertNull(map.forCall("xp"));
    }

    @Test
    void readOnlySystemRoutinesAreKnownAndCanBeOverridden() {
        assertTrue(MAP.forCall("sys.sp_columns").tables().isEmpty());
        assertTrue(cover("BEGIN DBMS_OUTPUT.ENABLE(1000000); END;", ORACLE).tables().isEmpty());
        assertEquals(Set.of("t"), ProcedureTables.parse("sp_tables=t").forCall("sp_tables").tables());
    }

    @Test
    void statementsThatAreOnlyKnownCallsAreCovered() {
        Set<String> bumped = Set.of("orders", "order_items");
        assertEquals(bumped, cover("CALL bump()", POSTGRES).tables());
        assertEquals(bumped, cover("call public.bump(1, 'x;y', f(2));", POSTGRES).tables());
        assertEquals(bumped, cover("EXEC [dbo].[bump] @id = 1, @name = 'a'", SQL_SERVER).tables());
        assertEquals(bumped, cover("SET NOCOUNT ON; EXEC @rc = bump 1", SQL_SERVER).tables());
        assertEquals(bumped, cover("BEGIN bump(:1); END;", ORACLE).tables());
        assertEquals(bumped, cover("BEGIN :1 := bump(:2); END;", ORACLE).tables());
        assertEquals(bumped, cover("begin\n  bump;\n  null;\n  commit;\nend;", ORACLE).tables());
        assertEquals(Set.of("orders", "order_items", "bees"), cover("BEGIN bump(1); b(2); END;", ORACLE).tables());
        assertEquals(Set.of("public.stock"), cover("BEGIN pkg.touch(); END;", ORACLE).tables());
        assertTrue(cover("CALL billing.close_month()", POSTGRES).everything());
        assertTrue(cover("CALL log_it()", POSTGRES).tables().isEmpty());
    }

    @Test
    void anythingElseIsNotCovered() {
        for (String sql : List.of(
                "CALL unknown()",
                "CALL bump(); CALL unknown()",
                "CALL bump(); DELETE FROM x",
                "CALL bump() , x()",
                "EXEC bump 1 EXEC unknown",
                "EXEC sp_executesql N'update x set y = 1'",
                "EXEC('update x set y = 1')",
                "DO $$ BEGIN PERFORM bump(); END $$",
                "BEGIN IF 1 = 1 THEN bump(); END IF; END;",
                "DECLARE n NUMBER; BEGIN bump(n); END;",
                "BEGIN TRANSACTION; EXEC bump; COMMIT",
                "BEGIN UPDATE x SET y = 1; END;",
                "BEGIN bump(1) x := (2); END;",
                "CALL bump(")) {
            assertNull(cover(sql, sql.startsWith("EXEC") ? SQL_SERVER : ORACLE), sql);
        }
    }

    @Test
    void configuredFunctionsAreFoundInsideOtherStatements() {
        ProcedureTables map = ProcedureTables.parse("bump_fn=orders");
        assertEquals(Set.of("orders"), map.functionsMentioned(ProcedureTables.code("SELECT bump_fn()", POSTGRES)).tables());
        assertEquals(Set.of("orders"),
                map.functionsMentioned(ProcedureTables.code("select id, public.\"BUMP_FN\" (id) from t", POSTGRES)).tables());
        for (String not : List.of("select xbump_fn()", "select bump_fn from t", "select 'bump_fn()'", "select bump_fn2()")) {
            assertTrue(map.functionsMentioned(ProcedureTables.code(not, POSTGRES)).tables().isEmpty(), not);
        }
    }
}
