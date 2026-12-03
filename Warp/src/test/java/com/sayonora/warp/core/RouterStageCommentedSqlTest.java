package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A comment is not part of what a statement says. Statements that carry one (sqlcommenter, Hibernate's {@code use_sql_comments}, APM
 * agents) must be routed on a sharded table exactly like the bare statement, and words inside a comment must route nothing.
 */
class RouterStageCommentedSqlTest {

    private static final BackendRegistry REGISTRY = new BackendRegistry(Map.of(
            "default", new BackendTarget("default", "jdbc:postgresql://h:5432/db", "u", "p"),
            "s1", new BackendTarget("s1", "jdbc:postgresql://h1:5432/db", "u", "p"),
            "s2", new BackendTarget("s2", "jdbc:mysql://h2:3306/db", "u", "p")), List.of());

    private static final RouterStage ROUTER = RouterStage.fromConfig(null, null, null, null,
            "orders:hash:customer_id:s1,s2|customers:hash:id:s1,s2", REGISTRY);

    private static final RouterStage SCHEMA_SHARDED = RouterStage.fromConfig(null, null, null, "public", null, REGISTRY);

    private static final List<String> COMMENTS = List.of(
            "/* app */ ",
            "/*app*/",
            "-- app\n",
            "  /* a */\n-- b\n\t/* c */ ",
            "/* it's the app@host:8080, not select/insert/update/delete? */ ",
            "/* user@host:8080 */ ",
            "-- don't\r\n");

    private static final String NESTED = "/* outer /* inner */ still outer */ ";

    private static String route(RouterStage router, SourceDialect dialect, String sql, Object... binds) throws SQLException {
        String[] captured = new String[1];
        router.handle(new Statement("t", dialect, sql, java.util.Arrays.asList(binds), "default", null, AccessContext.ANONYMOUS), s -> {
            captured[0] = s.targetBackend();
            return ExecutionResult.ofQuery(List.of(), List.of());
        });
        return captured[0];
    }

    private static String routed(String sql, Object... binds) throws SQLException {
        return route(ROUTER, SourceDialect.POSTGRES, sql, binds);
    }

    private static String shardOf(int customer) throws SQLException {
        return routed("SELECT * FROM orders WHERE customer_id = " + customer);
    }

    /** A customer id owned by the other shard than {@code customer}'s. */
    private static int onOtherShard(int customer) throws SQLException {
        for (int other = customer + 1; other < customer + 100; other++) {
            if (!shardOf(other).equals(shardOf(customer))) {
                return other;
            }
        }
        throw new AssertionError("every customer hashed to one shard");
    }

    @Test
    void aCommentedSelectScattersLikeTheBareOne() throws SQLException {
        for (String comment : COMMENTS) {
            assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed(comment + "SELECT id FROM orders ORDER BY id"), comment);
            assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed(comment + "select count(*) from orders"), comment);
        }
        assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed(NESTED + "SELECT id FROM orders"));
        assertEquals(RoutingBackendExecutor.SCATTER_ALL,
                route(ROUTER, SourceDialect.SQL_SERVER, NESTED + "SELECT id FROM orders"));
        for (SourceDialect dialect : SourceDialect.values()) {
            assertEquals(RoutingBackendExecutor.SCATTER_ALL, route(ROUTER, dialect, "/* app */ SELECT id FROM orders"), dialect.name());
            assertEquals(RoutingBackendExecutor.SCATTER_ALL, route(ROUTER, dialect, "-- app\nSELECT id FROM orders"), dialect.name());
        }
        assertEquals(RoutingBackendExecutor.SCATTER_ALL, route(ROUTER, SourceDialect.MYSQL, "# app's\nSELECT id FROM orders"));
    }

    @Test
    void aCommentedSelectOnAShardSchemaScatters() throws SQLException {
        for (String comment : COMMENTS) {
            assertEquals(RoutingBackendExecutor.SCATTER_ALL,
                    route(SCHEMA_SHARDED, SourceDialect.POSTGRES, comment + "SELECT id FROM public.orders"), comment);
        }
        assertNotEquals(RoutingBackendExecutor.SCATTER_ALL,
                route(SCHEMA_SHARDED, SourceDialect.POSTGRES, "SELECT id FROM audit /* was public.orders */"));
    }

    @Test
    void aCommentedBroadcastWriteAndASpanningInsertScatter() throws SQLException {
        int other = onOtherShard(1);
        for (String comment : COMMENTS) {
            assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed(comment + "UPDATE orders SET amount = 2"), comment);
            assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed(comment + "DELETE FROM orders"), comment);
            assertEquals(RoutingBackendExecutor.SCATTER_ALL,
                    routed(comment + "INSERT INTO orders (id, customer_id) VALUES (1, 1), (2, " + other + ")"), comment);
            assertEquals(RoutingBackendExecutor.SCATTER_ALL,
                    routed("INSERT INTO orders (id, customer_id) VALUES (1, 1), (2, " + other + ") " + comment.strip()), comment);
        }
    }

    @Test
    void aCommentedKeyedStatementStillGoesToItsShard() throws SQLException {
        for (int customer = 1; customer <= 10; customer++) {
            for (String comment : COMMENTS) {
                assertEquals(shardOf(customer), routed(comment + "SELECT * FROM orders WHERE customer_id = " + customer), comment);
                assertEquals(shardOf(customer), routed(comment + "UPDATE orders SET amount = 1 WHERE customer_id = " + customer), comment);
                assertEquals(shardOf(customer), routed(comment + "DELETE FROM orders WHERE customer_id = " + customer), comment);
                assertEquals(shardOf(customer), routed(comment + "INSERT INTO orders (id, customer_id) VALUES (1, " + customer + ")"), comment);
            }
        }
    }

    @Test
    void aKeyPredicateInsideACommentPinsNothing() throws SQLException {
        assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed("/* customer_id = 1 */ SELECT id FROM orders"));
        assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed("SELECT id FROM orders -- customer_id = 1"));
        int other = onOtherShard(1);
        assertEquals(shardOf(other), routed("SELECT id FROM orders /* was customer_id = 1 */ WHERE customer_id = " + other));
    }

    @Test
    void aQuestionMarkInsideACommentDoesNotShiftTheBinds() throws SQLException {
        int other = onOtherShard(1);
        assertEquals(shardOf(other), routed("/* why? */ SELECT * FROM orders WHERE id = ? AND customer_id = ?", 1, other));
        assertEquals(shardOf(other), routed("SELECT * FROM orders WHERE /* id? */ id = ? AND customer_id = ?", 1, other));
    }

    @Test
    void aTableNameInsideACommentShardsNothing() throws SQLException {
        assertEquals("default", routed("SELECT * FROM audit /* orders */"));
        assertEquals("default", routed("/* orders report */ SELECT * FROM audit"));
        // and a write is not refused for "reading" a sharded table that only its comment names
        assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed("UPDATE orders SET amount = 1 /* copied from customers */"));
        assertEquals(RoutingBackendExecutor.SCATTER_ALL, routed("DELETE FROM orders -- join customers\n WHERE amount > 1"));
    }

    @Test
    void aCommentCannotHideAnAssignmentToTheShardKey() {
        SQLException e = assertThrows(SQLException.class,
                () -> routed("UPDATE orders SET /* a=b */ customer_id = 9 WHERE customer_id = 1"));
        assertTrue(e.getMessage().contains("customer_id"), e.getMessage());
    }
}
