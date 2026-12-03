package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A join across two backends is federated whether or not the statement carries a comment: both through declared schema rules
 * ({@link SchemaFederationStage}) and through schema auto-discovery ({@link SchemaAutoDiscoveryStage}).
 */
class CommentedFederatedSqlIntegrationTest {

    private static RealPostgres sales;
    private static RealPostgres inventory;
    private static WarpProcess warp;

    private static final List<String> COMMENTS = List.of(
            "/* app */ ",
            "-- app\n",
            "/* it's a join, from nowhere */\n-- b\n",
            "/* outer /* inner */ still outer */ ");

    @BeforeAll
    static void startInfra() throws Exception {
        sales = RealPostgres.start();
        inventory = RealPostgres.start();
        exec(sales, "CREATE SCHEMA sales", "CREATE TABLE sales.leads (id int primary key, name text)",
                "INSERT INTO sales.leads VALUES (1, 'a'), (2, 'b')",
                "CREATE TABLE products (id int primary key, name text)", "INSERT INTO products VALUES (1, 'p'), (2, 'q')");
        exec(inventory, "CREATE SCHEMA inventory", "CREATE TABLE inventory.items (lead_id int, qty int)",
                "INSERT INTO inventory.items VALUES (1, 10), (2, 20)",
                "CREATE TABLE stock (product_id int, qty int)", "INSERT INTO stock VALUES (1, 30), (2, 40)");
        String backends = "default=" + sales.jdbcUrl() + "|" + sales.username() + "|" + sales.password()
                + ";invdb=" + inventory.jdbcUrl() + "|" + inventory.username() + "|" + inventory.password();
        warp = WarpProcess.builder()
                .pgBackend(sales.host(), sales.port(), sales.database(), sales.username(), sales.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_BACKENDS", backends)
                .env("WARP_ROUTER_SCHEMA_RULES", "sales:default,inventory:invdb")
                .env("WARP_MCP_PORT", "0")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
    }

    @AfterAll
    static void stopInfra() {
        if (warp != null) {
            warp.close();
        }
        if (inventory != null) {
            inventory.close();
        }
        if (sales != null) {
            sales.close();
        }
    }

    private static void exec(RealPostgres pg, String... sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password()); Statement st = c.createStatement()) {
            for (String s : sql) {
                st.execute(s);
            }
        }
    }

    private static List<String> rows(String sql) throws SQLException {
        String url = "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres?preferQueryMode=simple";
        try (Connection c = DriverManager.getConnection(url, sales.username(), sales.password()); Statement st = c.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            List<String> out = new ArrayList<>();
            while (rs.next()) {
                out.add(rs.getString(1) + ":" + rs.getInt(2));
            }
            return out;
        }
    }

    @Test
    void aCommentedJoinAcrossDeclaredSchemasIsFederated() throws SQLException {
        for (String comment : COMMENTS) {
            assertEquals(List.of("a:10", "b:20"), rows(comment
                    + "SELECT l.name, i.qty FROM sales.leads l JOIN inventory.items i ON i.lead_id = l.id ORDER BY l.id -- end"), comment);
        }
    }

    @Test
    void aCommentedJoinOfPlainTableNamesIsDiscoveredAndFederated() throws SQLException {
        for (String comment : COMMENTS) {
            assertEquals(List.of("p:30", "q:40"), rows(comment
                    + "SELECT p.name, s.qty FROM products p JOIN /* the */ stock s ON s.product_id = p.id ORDER BY p.id -- end"), comment);
        }
    }
}
