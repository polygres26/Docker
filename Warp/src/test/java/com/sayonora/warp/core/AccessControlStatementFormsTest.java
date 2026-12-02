package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.access.AccessPolicyYamlConfig;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** Row filters and column grants apply to write targets, and however a statement is commented. */
class AccessControlStatementFormsTest {

    private static final AccessContext ACME = new AccessContext("alice", Set.of(), Map.of("tenant", "acme"));

    private static final AccessControlStage ROWS = access("""
            row_filters:
              - table_pattern: '^orders$'
                filter_column: tenant_id
                required_attribute: tenant
            """);

    private static final AccessControlStage DENY_SALARY = access("""
            column_grants:
              - table_pattern: '^employees$'
                columns: [salary]
                required_attribute: clearance
                allowed_values: [high]
            """);

    private static final AccessControlStage MASK_SALARY = access("""
            column_grants:
              - table_pattern: '^employees$'
                columns: [salary]
                required_attribute: clearance
                allowed_values: [high]
                on_violation: mask
            """);

    private static AccessControlStage access(String yaml) {
        return new AccessControlStage(AccessPolicyYamlConfig.parse(yaml));
    }

    private static Statement enforce(AccessControlStage stage, SourceDialect dialect, String sql, Object... binds)
            throws SQLException {
        return stage.enforce(Statement.of(dialect, sql, List.of(binds), ACME));
    }

    private static void rewrites(SourceDialect dialect, String sql, String expected) throws SQLException {
        Statement result = enforce(ROWS, dialect, sql);
        assertEquals(expected, result.sqlText());
        assertEquals(List.of("acme"), result.bindParams());
    }

    private static void unchanged(AccessControlStage stage, SourceDialect dialect, String sql) throws SQLException {
        assertEquals(sql, enforce(stage, dialect, sql).sqlText());
    }

    private static void refused(AccessControlStage stage, SourceDialect dialect, String sql) {
        SQLException e = assertThrows(SQLException.class, () -> enforce(stage, dialect, sql), sql);
        assertEquals("42501", e.getSQLState(), sql);
    }

    @Test
    void aRowFilterNarrowsAnUpdateAndADelete() throws SQLException {
        rewrites(SourceDialect.POSTGRES, "UPDATE orders SET a = 1", "UPDATE orders SET a = 1 WHERE tenant_id = ?");
        rewrites(SourceDialect.POSTGRES, "/* x */ UPDATE/* y */orders SET a = 1;",
                "/* x */ UPDATE/* y */orders SET a = 1 WHERE tenant_id = ?;");
        rewrites(SourceDialect.POSTGRES, "UPDATE ONLY \"orders\" SET a = 1 WHERE id = 1 RETURNING a",
                "UPDATE ONLY \"orders\" SET a = 1 WHERE (id = 1) AND tenant_id = ? RETURNING a");
        rewrites(SourceDialect.SQL_SERVER, "DELETE orders WHERE id = 1", "DELETE orders WHERE (id = 1) AND tenant_id = ?");
        rewrites(SourceDialect.SQL_SERVER, "UPDATE [orders] SET a = 1 OPTION (MAXDOP 1)",
                "UPDATE [orders] SET a = 1 WHERE tenant_id = ? OPTION (MAXDOP 1)");
        rewrites(SourceDialect.MYSQL, "UPDATE orders SET a = 1 ORDER BY id LIMIT 1",
                "UPDATE orders SET a = 1 WHERE tenant_id = ? ORDER BY id LIMIT 1");
        rewrites(SourceDialect.POSTGRES, "WITH c AS (SELECT 1 FROM x WHERE y = 2) UPDATE orders SET a = 1",
                "WITH c AS (SELECT 1 FROM x WHERE y = 2) UPDATE orders SET a = 1 WHERE tenant_id = ?");
    }

    @Test
    void anOrInTheConditionCannotEscapeTheFilter() throws SQLException {
        rewrites(SourceDialect.POSTGRES, "UPDATE orders SET a = 1 WHERE id = 1 OR 1 = 1",
                "UPDATE orders SET a = 1 WHERE (id = 1 OR 1 = 1) AND tenant_id = ?");
        rewrites(SourceDialect.POSTGRES, "SELECT * FROM orders WHERE id = 1 OR 1 = 1 ORDER BY id",
                "SELECT * FROM orders WHERE (id = 1 OR 1 = 1) AND tenant_id = ? ORDER BY id");
    }

    @Test
    void theConditionIsNeverWrittenIntoACommentStringOrSubquery() throws SQLException {
        rewrites(SourceDialect.POSTGRES, "SELECT * FROM orders -- all of them",
                "SELECT * FROM orders WHERE tenant_id = ? -- all of them");
        rewrites(SourceDialect.POSTGRES, "SELECT * FROM orders/* order by */",
                "SELECT * FROM orders WHERE tenant_id = ? /* order by */");
        rewrites(SourceDialect.MYSQL, "SELECT * FROM orders # where",
                "SELECT * FROM orders WHERE tenant_id = ? # where");
        rewrites(SourceDialect.MYSQL, "SELECT /*!40001 SQL_NO_CACHE */ * FROM orders",
                "SELECT /*!40001 SQL_NO_CACHE */ * FROM orders WHERE tenant_id = ?");
        rewrites(SourceDialect.POSTGRES, "SELECT 'where limit' FROM orders",
                "SELECT 'where limit' FROM orders WHERE tenant_id = ?");
        rewrites(SourceDialect.POSTGRES, "SELECT (SELECT 1 FROM x WHERE y = 1 LIMIT 1) FROM orders FOR UPDATE",
                "SELECT (SELECT 1 FROM x WHERE y = 1 LIMIT 1) FROM orders WHERE tenant_id = ? FOR UPDATE");
        rewrites(SourceDialect.POSTGRES, "INSERT INTO archive SELECT * FROM orders ON CONFLICT DO NOTHING",
                "INSERT INTO archive SELECT * FROM orders WHERE tenant_id = ? ON CONFLICT DO NOTHING");
    }

    @Test
    void theFilterValueIsBoundInTheRightPlace() throws SQLException {
        Statement result = enforce(ROWS, SourceDialect.POSTGRES,
                "UPDATE orders SET a = ? /* ? */ WHERE b = '?' AND c = ? ORDER BY d LIMIT ?", 1, 3, 5);
        assertEquals(List.of(1, 3, "acme", 5), result.bindParams());
    }

    @Test
    void whatAWhereClauseCannotNarrowIsRefused() {
        refused(ROWS, SourceDialect.POSTGRES, "TRUNCATE orders");
        refused(ROWS, SourceDialect.POSTGRES, "TABLE orders");
        refused(ROWS, SourceDialect.POSTGRES, "COPY orders TO STDOUT");
        refused(ROWS, SourceDialect.POSTGRES, "MERGE INTO orders USING s ON s.id = orders.id WHEN MATCHED THEN DELETE");
        refused(ROWS, SourceDialect.POSTGRES, "MERGE INTO t USING orders ON t.id = orders.id WHEN MATCHED THEN DELETE");
        refused(ROWS, SourceDialect.POSTGRES, "(SELECT * FROM orders)");
        refused(ROWS, SourceDialect.POSTGRES, "UPDATE orders SET a = 1; SET x = 1");
        // The condition's place depends on whether the server runs the version-gated comment.
        refused(ROWS, SourceDialect.MYSQL, "SELECT * FROM orders /*!99999 WHERE 0 */");
    }

    @Test
    void statementsThatNeitherReadNorChangeTheTablesRowsPass() throws SQLException {
        unchanged(ROWS, SourceDialect.POSTGRES, "INSERT INTO orders (a) VALUES (1)");
        unchanged(ROWS, SourceDialect.POSTGRES, "DROP TABLE orders");
        unchanged(ROWS, SourceDialect.POSTGRES, "SELECT 1 -- from orders");
        unchanged(ROWS, SourceDialect.POSTGRES, "SELECT 1 /* update orders */");
        unchanged(ROWS, SourceDialect.POSTGRES, "UPDATE customers SET orders = 1");
        unchanged(ROWS, SourceDialect.POSTGRES, "SELECT * FROM customers FOR UPDATE");
    }

    @Test
    void aColumnGrantSeesAnUpdateTarget() throws SQLException {
        refused(DENY_SALARY, SourceDialect.POSTGRES, "UPDATE employees SET salary = 0");
        refused(DENY_SALARY, SourceDialect.POSTGRES, "UPDATE/* x */employees SET note = salary");
        refused(DENY_SALARY, SourceDialect.SQL_SERVER, "DELETE employees WHERE salary > 1");
        refused(DENY_SALARY, SourceDialect.POSTGRES, "SELECT salary FROM/* x */\"employees\"");
        unchanged(DENY_SALARY, SourceDialect.POSTGRES, "UPDATE employees SET note = 'x' -- salary");
        unchanged(DENY_SALARY, SourceDialect.POSTGRES, "UPDATE departments SET salary = 0");
    }

    @Test
    void aMaskNeverChangesWhatIsWrittenOrDeleted() throws SQLException {
        refused(MASK_SALARY, SourceDialect.POSTGRES, "UPDATE employees SET note = salary");
        refused(MASK_SALARY, SourceDialect.POSTGRES, "DELETE FROM employees WHERE salary IS NULL");
        refused(MASK_SALARY, SourceDialect.SQL_SERVER, "DELETE employees WHERE salary IS NULL");
        refused(MASK_SALARY, SourceDialect.MYSQL, "DELETE e FROM employees e WHERE e.salary IS NULL");
        refused(MASK_SALARY, SourceDialect.POSTGRES,
                "DELETE FROM t WHERE id IN (SELECT id FROM employees WHERE salary IS NULL)");
        assertTrue(enforce(MASK_SALARY, SourceDialect.POSTGRES, "SELECT salary FROM employees").sqlText()
                .startsWith("SELECT NULL"));
    }
}
