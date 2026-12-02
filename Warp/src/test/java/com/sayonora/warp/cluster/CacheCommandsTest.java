package com.sayonora.warp.cluster;

import static com.sayonora.warp.core.SourceDialect.MYSQL;
import static com.sayonora.warp.core.SourceDialect.ORACLE;
import static com.sayonora.warp.core.SourceDialect.POSTGRES;
import static com.sayonora.warp.core.SourceDialect.SQL_SERVER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.SourceDialect;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class CacheCommandsTest {

    private static CacheCommands.Invalidate parse(String sql, SourceDialect dialect, Object... binds) throws SQLException {
        return CacheCommands.parseInvalidateCall(sql, dialect, List.of(binds));
    }

    @Test
    void everyProtocolsWayOfCallingIt() throws Exception {
        assertEquals(Set.of("orders", "items"), parse("SELECT warp_invalidate('orders', 'Items')", POSTGRES).tables());
        assertEquals("warp_invalidate", parse("select warp_invalidate('orders');", POSTGRES).resultColumn());
        assertEquals("x", parse("SELECT warp_invalidate('orders') AS x FROM dual", ORACLE).resultColumn());
        assertEquals("warp_invalidate", parse("SELECT warp_invalidate('orders') from DUAL", MYSQL).resultColumn());
        // pgjdbc turns {call warp_invalidate(?)} into this.
        assertEquals("result", parse("select * from warp_invalidate($1) as result", POSTGRES, "orders").resultColumn());
        assertNull(parse("CALL warp_invalidate('public.Orders')", MYSQL).resultColumn());
        assertEquals(Set.of("public.orders"), parse("CALL warp_invalidate('public.Orders')", POSTGRES).tables());
        assertEquals(Set.of("a", "b"), parse("EXEC warp_invalidate 'a', N'b'", SQL_SERVER).tables());
        assertEquals(Set.of("a"), parse("execute [dbo].[warp_invalidate] N'[dbo].[a]';", SQL_SERVER).tables().stream()
                .map(t -> t.substring(t.indexOf('.') + 1)).collect(java.util.stream.Collectors.toSet()));
        assertEquals(Set.of("orders"), parse("BEGIN warp_invalidate(:1); END;", ORACLE, "ORDERS").tables());
        assertNull(parse("BEGIN warp_invalidate('orders'); END;", ORACLE).resultColumn());
        assertEquals(Set.of("a", "b"), parse("call warp_invalidate('a, b')", POSTGRES).tables());
        assertTrue(parse("CALL warp_invalidate('*')", POSTGRES).everything());
        assertEquals(Set.of("orders"), parse("SELECT /* from the batch job */ warp_invalidate(\n'orders'\n)", POSTGRES).tables());
        assertEquals(Set.of("orders"), parse("SELECT warp_invalidate(\"orders\")", MYSQL).tables(),
                "double quotes are a string in MySQL");
    }

    @Test
    void parametersAreTakenFromTheBindValues() throws Exception {
        assertEquals(Set.of("a", "b"), parse("select warp_invalidate(?, ?)", MYSQL, "a", "b").tables());
        assertEquals(Set.of("a", "b"), parse("select warp_invalidate($2, $1)", POSTGRES, "b", "a").tables());
        assertEquals(Set.of("a", "b"), parse("EXEC warp_invalidate @P0, 'b'", SQL_SERVER, "a").tables());
        assertThrows(SQLException.class, () -> parse("select warp_invalidate(?)", POSTGRES));
        assertThrows(SQLException.class, () -> parse("select warp_invalidate(?)", POSTGRES, (Object) "not a table!"));
        assertThrows(SQLException.class, () -> CacheCommands.parseInvalidateCall(
                "select warp_invalidate(?)", POSTGRES, java.util.Arrays.asList((Object) null)));
    }

    @Test
    void aCallThatCannotBeUnderstoodIsAnErrorNotASilentPassThrough() {
        for (String sql : List.of(
                "SELECT warp_invalidate()",
                "SELECT warp_invalidate('')",
                "SELECT warp_invalidate(name) FROM tables_to_drop",
                "SELECT warp_invalidate('a') FROM orders",
                "SELECT warp_invalidate('a'), 1",
                "CALL warp_invalidate('a'); DELETE FROM a",
                "CALL warp_invalidate",
                "BEGIN warp_invalidate('a'); other_proc; END;")) {
            assertTrue(CacheCommands.isInvalidateCall(sql, ORACLE), sql);
            assertThrows(SQLException.class, () -> parse(sql, ORACLE), sql);
        }
    }

    @Test
    void otherStatementsPassThrough() throws Exception {
        for (String sql : List.of(
                "SELECT * FROM warp_log",
                "SELECT 'warp_invalidate(x)'",
                "SELECT warp_invalidate_all('a')",
                "UPDATE t SET note = 'select warp_invalidate(1)'",
                "-- SELECT warp_invalidate('a')\nSELECT 1",
                "SELECT my.warp_invalidate_not FROM t",
                "select 1")) {
            assertFalse(CacheCommands.isInvalidateCall(sql, POSTGRES), sql);
            assertNull(parse(sql, POSTGRES), sql);
        }
    }

    @Test
    void theResultColumnIsKnownBeforeExecution() {
        assertEquals("warp_invalidate", CacheCommands.resultColumn("SELECT warp_invalidate(?)", MYSQL));
        assertEquals("n", CacheCommands.resultColumn("SELECT warp_invalidate(?, ?) n", MYSQL));
        assertNull(CacheCommands.resultColumn("CALL warp_invalidate(?)", MYSQL));
        assertNull(CacheCommands.resultColumn("SELECT 1", MYSQL));
    }

    @Test
    void hintsAreReadFromCommentsOnly() throws Exception {
        assertEquals(Set.of("orders"), CacheCommands.parseHint("CALL bump() /* warp:invalidate(orders) */", POSTGRES).tables());
        assertEquals(Set.of("a", "s.b"), CacheCommands.parseHint("-- warp:invalidate(A, \"S\".\"B\")\nCALL p()", POSTGRES).tables());
        assertTrue(CacheCommands.parseHint("EXEC p /*+ WARP:INVALIDATE(*) */", SQL_SERVER).everything());
        CacheCommands.Hint none = CacheCommands.parseHint("CALL log_it() /* warp:invalidate(none) */", POSTGRES);
        assertNotNull(none);
        assertTrue(none.tables().isEmpty());
        assertFalse(none.everything());
        assertEquals(Set.of("a", "b"), CacheCommands.parseHint(
                "CALL p() /* warp:invalidate(a) */ /* warp:invalidate(b) */", POSTGRES).tables());
        assertEquals(Set.of("a"), CacheCommands.parseHint("CALL p() # warp:invalidate(a)", MYSQL).tables());
        assertNull(CacheCommands.parseHint("SELECT '/* warp:invalidate(a) */'", POSTGRES));
        assertNull(CacheCommands.parseHint("SELECT 1 /* warp speed */", POSTGRES));
        assertNull(CacheCommands.parseHint("SELECT 1", POSTGRES));
    }

    @Test
    void aMisspeltHintIsReported() {
        for (String sql : List.of("CALL p() /* warp:invalidat(a) */", "CALL p() /* warp:invalidate a */",
                "CALL p() /* warp:invalidate() */", "CALL p() /* warp:invalidate(a b) */")) {
            assertThrows(SQLException.class, () -> CacheCommands.parseHint(sql, POSTGRES), sql);
        }
    }
}
