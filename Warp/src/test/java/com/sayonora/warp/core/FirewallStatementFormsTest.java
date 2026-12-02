package com.sayonora.warp.core;

import static com.sayonora.warp.core.SourceDialect.MYSQL;
import static com.sayonora.warp.core.SourceDialect.ORACLE;
import static com.sayonora.warp.core.SourceDialect.POSTGRES;
import static com.sayonora.warp.core.SourceDialect.SQL_SERVER;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.fail;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/** Firewall rules apply however a statement is commented, wrapped or prefixed, in each source dialect. */
class FirewallStatementFormsTest {

    private static final List<SourceDialect> EVERY = List.of(POSTGRES, MYSQL, ORACLE, SQL_SERVER);

    private static final class Rules {
        private final List<FirewallStage.Rule> rules = new ArrayList<>();

        Rules deny(String type, String table, String sql) {
            return add(FirewallStage.Action.DENY, type, table, sql);
        }

        Rules allow(String type, String table, String sql) {
            return add(FirewallStage.Action.ALLOW, type, table, sql);
        }

        private Rules add(FirewallStage.Action action, String type, String table, String sql) {
            rules.add(new FirewallStage.Rule(rules.size() + 1, rules.size(), action, type, pattern(table),
                    pattern(sql), "test"));
            return this;
        }

        private static Pattern pattern(String regex) {
            return regex == null ? null : Pattern.compile(regex, Pattern.CASE_INSENSITIVE);
        }

        FirewallStage stage() {
            return new FirewallStage(rules);
        }
    }

    private static Rules rules() {
        return new Rules();
    }

    private static boolean denies(FirewallStage firewall, SourceDialect dialect, String sql) {
        try {
            firewall.checkExternal(Statement.of(dialect, sql, List.of()));
            return false;
        } catch (SQLException e) {
            return true;
        }
    }

    private static void check(boolean blocked, Rules rules, List<SourceDialect> dialects, String... statements) {
        FirewallStage firewall = rules.stage();
        List<Executable> checks = new ArrayList<>();
        for (SourceDialect dialect : dialects) {
            for (String sql : statements) {
                checks.add(() -> {
                    if (denies(firewall, dialect, sql) != blocked) {
                        fail(dialect + (blocked ? " let through: " : " refused: ") + sql);
                    }
                });
            }
        }
        assertAll(checks);
    }

    private static void blocked(Rules rules, List<SourceDialect> dialects, String... statements) {
        check(true, rules, dialects, statements);
    }

    private static void allowed(Rules rules, List<SourceDialect> dialects, String... statements) {
        check(false, rules, dialects, statements);
    }

    private static Rules noDeletes() {
        return rules().deny("DELETE", null, null);
    }

    private static Rules onlySelects() {
        return rules().allow("SELECT", null, null).deny(null, null, null);
    }

    @Test
    void statementTypeIsReadPastCommentsAndParentheses() {
        blocked(noDeletes(), EVERY,
                "DELETE FROM t",
                "/* x */ DELETE FROM t",
                "/**/DELETE/**/FROM t",
                "-- x\nDELETE FROM t",
                "-- x\r\n  /* y */\n-- z\n DELETE FROM t",
                "/* a ; SELECT */ DELETE FROM t",
                "(DELETE FROM t)",
                "((/* x */ DELETE FROM t))",
                ";DELETE FROM t",
                "﻿DELETE FROM t",
                " DELETE FROM t",
                "delete from t");
        allowed(noDeletes(), EVERY,
                "SELECT * FROM t",
                "-- DELETE FROM t\nSELECT 1",
                "/* DELETE FROM t */ SELECT 1",
                "SELECT 1 /* DELETE */",
                "SELECT 'DELETE FROM t'",
                "SELECT '/*', 'DELETE' FROM t -- */",
                "UPDATE t SET note = 'delete' WHERE id = 1",
                "INSERT INTO t VALUES ('--', 'DELETE')",
                "-- only a comment");
    }

    @Test
    void mysqlCommentSyntax() {
        List<SourceDialect> mysql = List.of(MYSQL);
        blocked(noDeletes(), mysql,
                "# x\nDELETE FROM t",
                "/*! DELETE */ FROM t",
                "/*!DELETE FROM t*/",
                "/*!50100 DELETE FROM t */",
                "/*!999999 DELETE FROM t */",
                "/*M!100100 DELETE FROM t */",
                "/*! /* inner */ DELETE */ FROM t",
                "/*+ hint */ DELETE FROM t",
                // "--" with no space after it is two minus signs, so the /* opens a comment that ends before DELETE
                "SELECT 1 --/*\n*/ ; DELETE FROM t",
                "/* /* */ DELETE FROM t",
                "SELECT 'a\\' ' ; DELETE FROM t");
        allowed(noDeletes(), mysql,
                "# DELETE FROM t\nSELECT 1",
                "SELECT 1 # DELETE FROM t",
                "SELECT 1 -- DELETE FROM t",
                "SELECT 'it\\'s # not a comment', \"DELETE\"",
                "SELECT /*! STRAIGHT_JOIN */ * FROM t",
                "SELECT /*!40001 SQL_NO_CACHE */ * FROM t",
                "SELECT `delete` FROM t");
        // "#" is no comment elsewhere, and "/*!" is an ordinary comment.
        allowed(noDeletes(), List.of(POSTGRES, ORACLE, SQL_SERVER), "/*! DELETE FROM t */ SELECT 1");
    }

    @Test
    void aVersionGatedCommentCannotEarnAnAllowance() {
        // A server older than 99.99.99 skips the comment and runs only the DELETE.
        blocked(onlySelects(), List.of(MYSQL), "/*!999999 SELECT 1 */ DELETE FROM t");
        allowed(onlySelects(), List.of(MYSQL), "SELECT /*!40001 SQL_NO_CACHE */ * FROM t");
    }

    @Test
    void eachDialectsBlockCommentsAndQuoting() {
        // Postgres and SQL Server nest block comments.
        allowed(noDeletes(), List.of(POSTGRES, SQL_SERVER), "/* /* */ DELETE FROM t */ SELECT 1");
        blocked(noDeletes(), List.of(ORACLE, MYSQL), "/* /* */ DELETE FROM t");
        blocked(noDeletes(), List.of(POSTGRES), "/* /* */ */ DELETE FROM t");
        // A "--" comment ends at a carriage return in Postgres, and may elsewhere.
        blocked(noDeletes(), EVERY, "-- x\rDELETE FROM t");
        // Quoting that a naive reading would end early or late.
        blocked(noDeletes(), List.of(POSTGRES), "SELECT $$ /* $$; DELETE FROM t",
                "SELECT $tag$ ' $tag$; DELETE FROM t", "SELECT E'\\' /*'; DELETE FROM t");
        allowed(noDeletes(), List.of(POSTGRES), "SELECT $$ DELETE FROM t $$", "SELECT E'\\' DELETE FROM t'");
        blocked(noDeletes(), List.of(ORACLE), "SELECT q'[ ' /* ]' FROM dual; DELETE FROM t");
        blocked(noDeletes(), List.of(SQL_SERVER), "SELECT [a/*b] FROM t; DELETE FROM t");
    }

    @Test
    void aWithClauseExplainAnalyzeAndPrepareDoNotHideTheCommand() {
        blocked(noDeletes(), EVERY,
                "WITH a AS (SELECT 1) DELETE FROM t",
                "/* x */ WITH a AS (SELECT 1), b (c) AS (SELECT 2) DELETE FROM t WHERE id IN (SELECT c FROM b)",
                "WITH a AS /* x */ (SELECT 1) /* y */ DELETE FROM t");
        blocked(noDeletes(), List.of(POSTGRES),
                "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
                "WITH d AS MATERIALIZED (/* x */ DELETE FROM t RETURNING *) SELECT * FROM d",
                "WITH RECURSIVE a(n) AS (SELECT 1) SEARCH DEPTH FIRST BY n SET o DELETE FROM t",
                "SELECT * FROM (WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d) s",
                "COPY (DELETE FROM t RETURNING *) TO STDOUT",
                "EXPLAIN ANALYZE DELETE FROM t",
                "EXPLAIN (ANALYZE, BUFFERS) DELETE FROM t",
                "EXPLAIN /* x */ ANALYZE VERBOSE WITH a AS (SELECT 1) DELETE FROM t",
                "PREPARE p AS DELETE FROM t",
                "PREPARE p (int) AS /* x */ DELETE FROM t WHERE id = $1");
        blocked(noDeletes(), List.of(MYSQL), "EXPLAIN ANALYZE DELETE t FROM t JOIN u ON t.id = u.id",
                "DESCRIBE ANALYZE FORMAT=TREE DELETE FROM t");
        allowed(noDeletes(), EVERY,
                "WITH a AS (SELECT 1) SELECT * FROM a",
                "WITH \"delete\" AS (SELECT 1) SELECT * FROM \"delete\"",
                "SELECT * FROM t FOR UPDATE");
        allowed(noDeletes(), List.of(POSTGRES, MYSQL, ORACLE), "EXPLAIN DELETE FROM t");
        allowed(rules().deny("UPDATE", null, null), EVERY, "SELECT * FROM t FOR UPDATE",
                "CREATE TABLE c (p int REFERENCES t ON UPDATE CASCADE)");
        // An upsert is an INSERT.
        allowed(rules().deny("UPDATE", null, null), List.of(MYSQL),
                "INSERT INTO t VALUES (1) ON DUPLICATE KEY UPDATE a = 2");
        allowed(rules().deny("UPDATE", null, null), List.of(POSTGRES),
                "INSERT INTO t VALUES (1) ON CONFLICT (id) DO UPDATE SET a = 2");
    }

    @Test
    void allowRulesCoverEveryCommandAStatementPerforms() {
        allowed(onlySelects(), EVERY,
                "SELECT 1",
                "/* x */ SELECT 1",
                "(SELECT 1) UNION (SELECT 2)",
                "WITH a AS (SELECT 1) SELECT * FROM a");
        blocked(onlySelects(), EVERY,
                "DELETE FROM t",
                "/* SELECT */ DELETE FROM t",
                "WITH a AS (SELECT 1) DELETE FROM t");
        blocked(onlySelects(), List.of(POSTGRES),
                "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
                "EXPLAIN ANALYZE SELECT 1");
        // A rule for WITH still allows a query that starts with one, but no longer a DELETE behind it.
        Rules withOnly = rules().allow("WITH", null, null).deny(null, null, null);
        allowed(withOnly, EVERY, "WITH a AS (SELECT 1) SELECT * FROM a");
        blocked(withOnly, EVERY, "WITH a AS (SELECT 1) DELETE FROM t");
        blocked(rules().deny("WITH", null, null), EVERY, "WITH a AS (SELECT 1) SELECT 1",
                "/* x */ WITH a AS (SELECT 1) DELETE FROM t");
    }

    @Test
    void statementTypeStarAndDdlMatch() {
        blocked(rules().deny("*", null, null), EVERY, "SELECT 1", "DELETE FROM t", "-- only a comment");
        blocked(rules().deny("any", null, null), EVERY, "SELECT 1");
        blocked(rules().deny("DDL", null, null), EVERY, "CREATE TABLE t (a int)", "/* x */ DROP TABLE t",
                "alter table t add b int", "TRUNCATE TABLE t", "RENAME TABLE a TO b", "COMMENT ON TABLE t IS 'x'");
        allowed(rules().deny("DDL", null, null), EVERY, "SELECT 1", "DELETE FROM t", "GRANT SELECT ON t TO u");
        blocked(rules().deny(" delete ", null, null), EVERY, "DELETE FROM t");
    }

    @Test
    void aTableCommandIsASelect() {
        List<SourceDialect> dialects = List.of(POSTGRES, MYSQL);
        blocked(rules().deny("SELECT", "^secret$", null), dialects, "TABLE secret", "/* x */ TABLE secret",
                "(TABLE secret)", "EXPLAIN ANALYZE TABLE secret", "WITH a AS (SELECT 1) TABLE secret");
        blocked(rules().deny("TABLE", null, null), dialects, "TABLE t");
        allowed(onlySelects(), dialects, "TABLE t");
    }

    @Test
    void sqlServerBatchesNeedNoSemicolon() {
        List<SourceDialect> mssql = List.of(SQL_SERVER);
        blocked(noDeletes(), mssql,
                "SELECT 1 DELETE FROM t",
                "SELECT 1 /* x */ DELETE t",
                "IF 1 = 1 DELETE FROM t",
                "BEGIN DELETE FROM t END",
                "DECLARE @a int DELETE FROM t",
                "SET NOCOUNT ON\nDELETE FROM t",
                "SET XACT_ABORT ON DELETE t WHERE id = 1",
                "label: DELETE FROM t",
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1; DELETE FROM u");
        blocked(rules().deny("DDL", null, null), mssql, "SELECT 1 DROP TABLE t", "IF 1 = 1 TRUNCATE TABLE t");
        blocked(onlySelects(), mssql, "SELECT 1 EXEC sp_x", "SELECT 1 UPDATE t SET a = 1");
        allowed(noDeletes(), mssql,
                "SELECT [delete] FROM t",
                "SELECT deleted FROM t",
                "CREATE TABLE c (p int REFERENCES t ON DELETE CASCADE)",
                "ALTER TABLE c ADD FOREIGN KEY (p) REFERENCES t ON DELETE SET NULL",
                "GRANT SELECT, DELETE ON t TO u",
                "REVOKE DELETE ON t FROM u",
                "ALTER TRIGGER x ON t AFTER DELETE AS SELECT 1",
                "SELECT * FROM a INNER MERGE JOIN b ON a.id = b.id");
        allowed(rules().deny("DDL", null, null), mssql, "SELECT * FROM t OPTION (MERGE JOIN)");
        allowed(rules().allow("ALTER", null, null).deny(null, null, null), mssql,
                "ALTER TABLE t DROP COLUMN c", "ALTER TABLE t ALTER COLUMN c int");
    }

    @Test
    void stackedQueriesAreRefusedHoweverTheSecondStatementIsWritten() {
        blocked(rules(), EVERY,
                "SELECT 1; DELETE FROM t",
                "SELECT 1;/* x */DELETE FROM t",
                "SELECT 1; -- x\nDELETE FROM t",
                "SELECT 1;\n(DELETE FROM t)",
                "SELECT 1;/* x */ WITH a AS (SELECT 1) DELETE FROM t",
                "SELECT 1;/**/DROP/**/TABLE t");
        blocked(rules(), List.of(MYSQL), "SELECT 1;# x\nDROP TABLE t", "SELECT 1; /*!50100 DROP TABLE t */",
                "SELECT 1 /*! ; DROP TABLE t */");
        blocked(rules(), List.of(POSTGRES), "SELECT 1; EXPLAIN ANALYZE DELETE FROM t");
        allowed(rules(), EVERY,
                "SELECT 1;",
                "SELECT 1; -- done",
                "SELECT 1;;",
                ";WITH a AS (SELECT 1) SELECT * FROM a",
                "SELECT 1 /* a */",
                "BEGIN proc(:1); END;");
        allowed(rules(), List.of(POSTGRES), "CREATE FUNCTION f() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$;");
    }

    @Test
    void aPlSqlBlockIsOneCommand() {
        Rules onlyBlocks = rules().allow("BEGIN", null, null).deny(null, null, null);
        allowed(onlyBlocks, List.of(ORACLE), "BEGIN proc(:1); END;", "/* x */ BEGIN proc(:1); END;");
        allowed(rules().allow("CREATE", null, null).deny(null, null, null), List.of(ORACLE),
                "CREATE OR REPLACE PROCEDURE p IS BEGIN NULL; END;");
    }

    @Test
    void tablePatternsSeeTheTableHoweverItIsWritten() {
        Rules noOrders = rules().deny(null, "^orders$", null);
        blocked(noOrders, EVERY,
                "SELECT * FROM/* x */orders",
                "SELECT * FROM -- x\norders",
                "UPDATE/* x */orders SET a = 1",
                "/* x */ UPDATE orders SET a = 1",
                "WITH a AS (SELECT 1) UPDATE orders SET a = 1",
                "INSERT INTO/* x */orders VALUES (1)",
                "INSERT orders VALUES (1)",
                "DELETE/* x */orders WHERE id = 1",
                "DROP TABLE/* x */orders",
                "DROP TABLE IF EXISTS a, orders",
                "ALTER TABLE ONLY orders ADD c int",
                "TRUNCATE orders",
                "TRUNCATE TABLE a, orders",
                "MERGE orders USING s ON 1 = 1 WHEN MATCHED THEN DELETE",
                "MERGE INTO t USING orders ON 1 = 1 WHEN MATCHED THEN DELETE",
                "DELETE FROM a USING orders WHERE a.id = orders.id",
                "SELECT * FROM a, orders",
                "SELECT * FROM a x, /* y */ orders o WHERE 1 = 1",
                "SELECT * FROM (SELECT 1) s, orders",
                "SELECT * FROM LATERAL (SELECT 1) s, orders",
                "SELECT * FROM ((SELECT 1) s JOIN b ON 1 = 1), orders",
                "SELECT * FROM (a), orders",
                "SELECT * FROM (a, orders)",
                "SELECT * FROM(orders)",
                "SELECT * FROM a JOIN b ON a.id = b.id, orders",
                "SELECT * FROM \"orders\"",
                "UPDATE a, orders SET a.x = 1",
                "UPDATE LOW_PRIORITY IGNORE orders SET a = 1",
                "UPDATE ONLY orders SET a = 1",
                "SELECT * FROM ONLY orders",
                "COPY orders TO STDOUT",
                "TABLE orders",
                "SELECT 1 WHERE EXISTS (TABLE orders)");
        // A clause word as an alias does not end the list; a table named like a modifier is still a table.
        blocked(noOrders, EVERY, "SELECT * FROM a offset, orders", "SELECT * FROM a AS minus, orders");
        for (String table : new String[] {"temp", "statistics", "ignore"}) {
            allowed(rules().allow(null, "^" + table + "$", null).deny(null, null, null), EVERY,
                    "SELECT * FROM " + table + " t", "UPDATE " + table + " SET a = 1",
                    "INSERT INTO " + table + " (a) VALUES (1)", "INSERT INTO " + table + " VALUES (1)");
        }
        blocked(noOrders, List.of(MYSQL), "SELECT * FROM `orders`", "SELECT * FROM# x\norders",
                "SELECT * FROM /*! orders */", "DELETE QUICK orders FROM orders", "REPLACE orders VALUES (1)");
        blocked(noOrders, List.of(SQL_SERVER), "SELECT * FROM [orders]", "DELETE TOP (5) orders",
                "SET NOCOUNT ON UPDATE orders SET a = 1",
                "UPDATE TOP (5) [orders] SET a = 1");
        blocked(rules().deny(null, "^dbo\\.orders$", null), List.of(SQL_SERVER), "SELECT * FROM [dbo] . /* x */ [orders]");
        blocked(noOrders, List.of(SQL_SERVER), "SELECT * FROM mydb..orders");
        blocked(noOrders, List.of(ORACLE), "SELECT * FROM orders@remote");
        allowed(noOrders, EVERY,
                "SELECT * FROM customers",
                "SELECT * FROM customers -- orders",
                "SELECT orders FROM customers",
                "SELECT * FROM customers WHERE note = 'orders'",
                "SELECT * FROM customers ORDER BY name, orders",
                "SELECT * FROM customers WHERE a IS DISTINCT FROM b AND c IN (1, orders)",
                "UPDATE customers SET a = 1, orders = 2");
    }

    @Test
    void allowRulesDoNotReadCommentsOrRawText() {
        Rules publicOnly = rules().allow(null, "^public_x$", null).deny(null, null, null);
        allowed(publicOnly, EVERY, "SELECT * FROM public_x", "SELECT * FROM/* c */public_x",
                "/* c */ UPDATE public_x SET a = 1");
        blocked(publicOnly, EVERY,
                "DELETE FROM secret /* from public_x */",
                "DELETE FROM secret -- from public_x",
                "DELETE FROM secret WHERE a = 'from public_x'",
                "/* from public_x */ DELETE FROM secret");
        Rules tagged = rules().allow(null, null, "app_report").deny(null, null, null);
        blocked(tagged, EVERY, "DELETE FROM secret /* app_report */", "DELETE FROM secret -- app_report");
        allowed(tagged, EVERY, "SELECT app_report()");
    }

    @Test
    void sqlPatternsMatchAcrossComments() {
        Rules noDrop = rules().deny(null, null, "DROP\\s+TABLE");
        blocked(noDrop, EVERY, "DROP/* x */TABLE t", "DROP --x\nTABLE t", "DROP /* a */ /* b */ TABLE t");
        blocked(rules().deny(null, null, "DROP TABLE"), EVERY, "DROP /* a */ /* b */\n TABLE t");
        blocked(noDrop, List.of(MYSQL), "/*!50100 DROP */ TABLE t", "DROP # x\nTABLE t");
        // A deny pattern still sees the raw text, so a rule about comments keeps working.
        blocked(rules().deny(null, null, "/\\*"), EVERY, "SELECT 1 /* x */");
        allowed(noDrop, EVERY, "SELECT 1");
        allowed(rules().allow(null, null, "^SELECT 1$").deny(null, null, null), EVERY,
                "SELECT 1", "/* x */ SELECT 1 -- y", "SELECT/* x */1");
    }
}
