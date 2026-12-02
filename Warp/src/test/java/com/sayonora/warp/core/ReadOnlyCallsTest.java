package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * Which SELECTs may run outside the client's transaction. A "yes" that should be "no" commits a function's write behind
 * the client's back; a "no" that should be "yes" holds a backend connection until the transaction ends.
 */
class ReadOnlyCallsTest {

    private static void stays(SourceDialect dialect, String... statements) {
        for (String sql : statements) {
            assertTrue(SessionStatePins.isReadWithoutSideEffects(dialect, sql), () -> "should run outside: " + sql);
        }
    }

    private static void joins(SourceDialect dialect, String... statements) {
        for (String sql : statements) {
            assertFalse(SessionStatePins.isReadWithoutSideEffects(dialect, sql), () -> "must join the transaction: " + sql);
        }
    }

    @Test
    void ordinaryReadsOnEveryDialectStayOutside() {
        for (SourceDialect d : new SourceDialect[] {SourceDialect.MYSQL, SourceDialect.SQL_SERVER, SourceDialect.ORACLE}) {
            stays(d, "SELECT 1",
                    "SELECT * FROM t WHERE a = ? AND (b = 2 OR c IN (1, 2, 3))",
                    "SELECT count(*), max(a), coalesce(sum(b), 0) FROM t GROUP BY (c) HAVING count(*) > 1 ORDER BY (c)",
                    "SELECT upper(substr(name, 1, 3)), CAST(a AS varchar(10)), CAST(b AS numeric(10, 2)) FROM t",
                    "SELECT * FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.id = t.id) AND NOT (a IS NULL)",
                    "SELECT * FROM (SELECT a FROM t) AS d JOIN (VALUES (1)) AS v(n) ON (d.a = v.n)",
                    "SELECT * FROM (SELECT a FROM t) d (x) WHERE x > 0",
                    "SELECT a FROM t UNION ALL (SELECT a FROM u)",
                    "WITH x AS (SELECT 1) SELECT * FROM x",
                    "WITH x (a, b) AS (SELECT 1, 2), y (c) AS (SELECT a FROM x) SELECT * FROM y",
                    "SELECT row_number() OVER (PARTITION BY a ORDER BY b), sum(b) OVER (ORDER BY (a)) FROM t",
                    "SELECT count(*) FILTER (WHERE a > 0) OVER () FROM t",
                    "SELECT 'bump() it''s' AS label FROM t /* bump() */ -- bump()\n WHERE a = 1",
                    "SELECT pg_catalog.now()",
                    "SELECT 1;");
        }
        stays(SourceDialect.MYSQL, "SELECT 'it\\'s bump()' FROM t", "SELECT \"a bump()\" FROM t",
                "SELECT 1 # it's bump()\n", "SELECT * FROM t USE INDEX (i) WHERE a REGEXP ('x') AND b DIV (2) = 1",
                "SELECT group_concat(a), ifnull(b, now()) FROM `t`", "SELECT version(), database(), connection_id()",
                "SELECT * FROM t WHERE MATCH (a) AGAINST ('x')");
        stays(SourceDialect.SQL_SERVER, "SELECT TOP (10) * FROM t (NOLOCK)", "SELECT * FROM dbo.t WITH (NOLOCK, READPAST)",
                "SELECT TOP 5 (price * qty) FROM [t] ORDER BY [price]", "SELECT isnull(a, getdate()), len(b) FROM t",
                "SELECT name FROM sys.tables FOR XML PATH('t'), ROOT('r')",
                "SELECT (SELECT a FROM t FOR XML PATH(''), TYPE).value('.', 'nvarchar(max)')",
                "SELECT * FROM t WHERE a = 1 OPTION (RECOMPILE)", "SELECT N'bump()', serverproperty('x')",
                "SELECT * FROM sp_columns('t')");
        stays(SourceDialect.ORACLE, "SELECT 1 FROM dual", "SELECT nvl(a, sysdate), to_char(b, 'YYYY') FROM t",
                "SELECT * FROM a, b WHERE a.id = b.id (+)", "SELECT q'[it's bump()]' FROM dual",
                "SELECT listagg(a, ',') WITHIN GROUP (ORDER BY a) FROM t",
                "SELECT max(a) KEEP (DENSE_RANK FIRST ORDER BY b) FROM t",
                "SELECT * FROM t START WITH (p IS NULL) CONNECT BY PRIOR (id) = p",
                "SELECT dbms_lob.getlength(a) FROM t");
    }

    @Test
    void callingAnUnknownRoutineJoinsTheTransaction() {
        for (SourceDialect d : new SourceDialect[] {SourceDialect.MYSQL, SourceDialect.SQL_SERVER, SourceDialect.ORACLE}) {
            joins(d, "SELECT bump_fn()",
                    "select BUMP_FN () from dual",
                    "SELECT * FROM bump_fn(?)",
                    "SELECT count(bump_fn()) FROM t",
                    "SELECT * FROM t WHERE a = bump_fn(1)",
                    "SELECT coalesce(a, (bump_fn())) FROM t",
                    "SELECT public.bump_fn()",
                    "SELECT billing.count(1) FROM t",
                    "SELECT a.b.bump_fn() FROM t",
                    "SELECT pg_catalog.pg_notify('c', 'x')",
                    "SELECT pg_advisory_xact_lock(1)",
                    "SELECT warp_invalidate('t')",
                    "SELECT DISTINCT bump_fn() FROM t",
                    "SELECT CASE WHEN a = 1 THEN bump_fn() ELSE (0) END FROM t",
                    "SELECT 1; SELECT bump_fn()",
                    "SELECT 1; EXEC bump",
                    "SELECT 1 EXEC bump",
                    "SELECT 1; CALL bump",
                    "SELECT * FROM t, bump_fn() AS (x int)",
                    "WITH x AS (SELECT bump_fn()) SELECT * FROM x",
                    "SELECT * FROM t, bump_fn(a) AS (x int)",
                    "SELECT * FROM (SELECT 1) d WHERE bump_fn() = 1",
                    "SELECT 'unterminated, bump_fn()",
                    "SELECT 1 /* unterminated bump_fn()");
        }
        joins(SourceDialect.MYSQL, "SELECT `bump_fn`()", "SELECT /*! bump_fn() */ 1", "SELECT 1 # it's\n, bump_fn()",
                "SELECT 'a\\'', bump_fn()", "SELECT 1--bump_fn()");
        joins(SourceDialect.SQL_SERVER, "SELECT dbo.bump_fn(1)", "SELECT [dbo].[bump_fn]()", "SELECT TOP 5 bump_fn(a) FROM t",
                "SELECT TOP (5) bump_fn(a) FROM t", "SELECT TOP (@n) bump_fn(a) FROM t",
                "SELECT a FROM t CROSS APPLY dbo.f(t.a) x", "SELECT * FROM bump_fn()");
        joins(SourceDialect.ORACLE, "SELECT \"BUMP_FN\"() FROM dual", "SELECT billing.recalc(1) FROM dual",
                "SELECT q'[it's]', bump_fn() FROM dual");
    }

    @Test
    void whatWasNeverAPlainReadStillIsNot() {
        joins(SourceDialect.ORACLE, "SELECT * FROM t FOR UPDATE", "UPDATE t SET a = 1", "SELECT s.NEXTVAL FROM dual", null);
        joins(SourceDialect.SQL_SERVER, "EXEC bump_fn", "SELECT * INTO u FROM t");
        joins(SourceDialect.MYSQL, "CALL bump()", "SELECT LAST_INSERT_ID()");
    }

    @Test
    void catalogProceduresAreRecognisedByBareName() {
        assertTrue(SessionStatePins.isCatalogProcedure("sp_columns"));
        assertTrue(SessionStatePins.isCatalogProcedure("sys.sp_tables"));
        assertTrue(SessionStatePins.isCatalogProcedure("[sys].[SP_PKEYS]"));
        assertFalse(SessionStatePins.isCatalogProcedure("format"));
        assertFalse(SessionStatePins.isCatalogProcedure("sp_executesql"));
    }
}
