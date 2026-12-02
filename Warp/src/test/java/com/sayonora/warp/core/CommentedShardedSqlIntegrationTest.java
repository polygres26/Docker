package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Statements that carry a comment, against tables hash-sharded over two real Postgres backends, through a running Warp. The default
 * backend is the first shard's own database (the usual way to set one up), so a statement that falls through to it answers from part of
 * the table without any error. Results are checked against what the shards themselves hold.
 */
class CommentedShardedSqlIntegrationTest {

    private static RealPostgres shard1;
    private static RealPostgres shard2;
    private static WarpProcess warp;

    private static final List<String> COMMENTS = List.of(
            "/* app */ ",
            "/*app*/",
            "-- app\n",
            "  /* a */\n-- b\n\t/* c */ ",
            "/* it's from orders order by id limit 1 */ ",
            "-- app@host: don't join, select count(*)\n",
            "/* outer /* inner */ still outer */ ");

    private static final String[] PROTOCOLS = {"simple", "extended"};

    @BeforeAll
    static void startInfra() throws Exception {
        shard1 = RealPostgres.start(List.of("max_prepared_transactions=20"));
        shard2 = RealPostgres.start(List.of("max_prepared_transactions=20"));
        for (RealPostgres pg : List.of(shard1, shard2)) {
            exec(pg, "CREATE TABLE orders (id int primary key, customer_id int, amount int)",
                    "CREATE TABLE customers (id int primary key, name text)");
        }
        String backends = "default=" + spec(shard1) + ";shard1=" + spec(shard1) + ";shard2=" + spec(shard2);
        warp = WarpProcess.builder()
                .pgBackend(shard1.host(), shard1.port(), shard1.database(), shard1.username(), shard1.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .env("WARP_BACKENDS", backends)
                .env("WARP_TABLE_SHARDS", "orders:hash:customer_id:shard1,shard2|customers:hash:id:shard1,shard2")
                .env("WARP_QOS_RATE_PER_SEC", "1000000").env("WARP_QOS_BURST", "1000000")
                .env("WARP_MCP_PORT", "0")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
    }

    @AfterAll
    static void stopInfra() {
        if (warp != null) {
            warp.close();
        }
        for (RealPostgres pg : new RealPostgres[] {shard2, shard1}) {
            if (pg != null) {
                pg.close();
            }
        }
    }

    private static String spec(RealPostgres pg) {
        return pg.jdbcUrl() + "|" + pg.username() + "|" + pg.password();
    }

    private static void exec(RealPostgres pg, String... sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password()); Statement st = c.createStatement()) {
            for (String s : sql) {
                st.execute(s);
            }
        }
    }

    private static long scalar(RealPostgres pg, String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password()); Statement st = c.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static long onShards(String sql) throws SQLException {
        return scalar(shard1, sql) + scalar(shard2, sql);
    }

    private static Connection connect(String url) throws SQLException {
        return DriverManager.getConnection(url, shard1.username(), shard1.password());
    }

    private static Connection pg(String protocol) throws SQLException {
        return connect("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres?preferQueryMode=" + protocol);
    }

    /** Eight orders (id = customer_id = 1..8, amount = 10 * id) and their eight customers, spread over the shards by Warp itself. */
    @BeforeEach
    void seed() throws SQLException {
        for (RealPostgres pg : List.of(shard1, shard2)) {
            exec(pg, "DELETE FROM orders", "DELETE FROM customers");
        }
        try (Connection c = pg("simple"); Statement st = c.createStatement()) {
            StringBuilder orders = new StringBuilder();
            StringBuilder customers = new StringBuilder();
            for (int i = 1; i <= 8; i++) {
                orders.append(i == 1 ? "" : ", ").append("(").append(i).append(", ").append(i).append(", ").append(i * 10).append(")");
                customers.append(i == 1 ? "" : ", ").append("(").append(i).append(", 'c").append(i).append("')");
            }
            st.executeUpdate("INSERT INTO orders (id, customer_id, amount) VALUES " + orders);
            st.executeUpdate("INSERT INTO customers (id, name) VALUES " + customers);
        }
        assertTrue(scalar(shard1, "SELECT count(*) FROM orders") > 0 && scalar(shard2, "SELECT count(*) FROM orders") > 0,
                "the seed rows are on both shards");
    }

    private static List<Integer> ints(Statement st, String sql) throws SQLException {
        List<Integer> out = new ArrayList<>();
        try (ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                out.add(rs.getInt(1));
            }
        }
        return out;
    }

    private static final List<Integer> ALL = List.of(1, 2, 3, 4, 5, 6, 7, 8);

    @Test
    void aCommentedSelectReturnsEveryShardsRowsInOrder() throws SQLException {
        for (String protocol : PROTOCOLS) {
            try (Connection c = pg(protocol); Statement st = c.createStatement()) {
                for (String comment : COMMENTS) {
                    assertEquals(ALL, ints(st, comment + "SELECT id FROM orders ORDER BY id"), protocol + " " + comment);
                }
            }
        }
    }

    @Test
    void aCommentedSelectKeepsItsGlobalOrderLimitAndOffset() throws SQLException {
        for (String protocol : PROTOCOLS) {
            try (Connection c = pg(protocol); Statement st = c.createStatement()) {
                for (String comment : COMMENTS) {
                    assertEquals(List.of(8, 7, 6), ints(st, comment + "SELECT id FROM orders ORDER BY id DESC LIMIT 3"), comment);
                    assertEquals(List.of(3, 4, 5), ints(st, comment + "SELECT id FROM orders ORDER BY id LIMIT 3 OFFSET 2"), comment);
                }
            }
        }
    }

    @Test
    void commentsAfterOrInsideTheStatementDoNotDisturbOrderAndLimit() throws SQLException {
        try (Connection c = pg("simple"); Statement st = c.createStatement()) {
            assertEquals(List.of(8, 7, 6), ints(st, "SELECT id FROM orders ORDER BY id DESC LIMIT 3 /*controller='a',route='%2F'*/"));
            assertEquals(List.of(8, 7, 6), ints(st, "SELECT id FROM orders ORDER BY id DESC LIMIT 3 -- trailing"));
            assertEquals(List.of(8, 7, 6), ints(st, "SELECT id FROM orders /* isn't order by */ ORDER BY id DESC /* x */ LIMIT 3"));
            assertEquals(ALL, ints(st, "SELECT id FROM orders -- first\nORDER BY id -- last"));
        }
    }

    @Test
    void aCommentedAggregateIsMergedAcrossShards() throws SQLException {
        List<String> prefixes = new ArrayList<>(COMMENTS);
        prefixes.add("");
        for (String protocol : PROTOCOLS) {
            try (Connection c = pg(protocol); Statement st = c.createStatement()) {
                for (String comment : prefixes) {
                    // the comment also sits between SELECT and the list, where an optimizer hint goes
                    for (String sql : new String[] {
                            comment + "SELECT count(*), sum(amount), min(amount), max(amount), avg(amount) FROM orders",
                            comment + "SELECT /* hint, from */ count(*), sum(amount), min(amount), max(amount), avg(amount) FROM orders",
                            comment + "SELECT count(*) /* n */, sum(amount), min(amount), max(amount), avg(amount) -- a\nFROM orders"}) {
                        try (ResultSet rs = st.executeQuery(sql)) {
                            assertTrue(rs.next(), sql);
                            assertEquals(8, rs.getInt(1), sql);
                            assertEquals(360, rs.getInt(2), sql);
                            assertEquals(10, rs.getInt(3), sql);
                            assertEquals(80, rs.getInt(4), sql);
                            assertEquals(45.0, rs.getDouble(5), 0.0001, sql);
                            assertTrue(!rs.next(), "one merged row, not one per shard: " + sql);
                        }
                    }
                    try (ResultSet rs = st.executeQuery(
                            comment + "SELECT customer_id % 2 AS parity, count(*) AS n FROM orders GROUP BY customer_id % 2 ORDER BY parity")) {
                        List<String> groups = new ArrayList<>();
                        while (rs.next()) {
                            groups.add(rs.getInt(1) + ":" + rs.getInt(2));
                        }
                        assertEquals(List.of("0:4", "1:4"), groups, comment);
                    }
                }
            }
        }
    }

    @Test
    void aCommentedBroadcastUpdateAndDeleteRunOnEveryShard() throws SQLException {
        for (String protocol : PROTOCOLS) {
            for (String comment : COMMENTS) {
                seed();
                try (Connection c = pg(protocol); Statement st = c.createStatement()) {
                    assertEquals(8, st.executeUpdate(comment + "UPDATE orders SET amount = 2"), protocol + " " + comment);
                    assertEquals(16, onShards("SELECT coalesce(sum(amount), 0) FROM orders"), protocol + " " + comment);
                    assertEquals(8, st.executeUpdate(comment + "DELETE FROM orders WHERE amount = 2"), protocol + " " + comment);
                    assertEquals(0, onShards("SELECT count(*) FROM orders"), protocol + " " + comment);
                }
            }
        }
    }

    @Test
    void aCommentedMultiRowInsertIsSplitPerShard() throws SQLException {
        for (String protocol : PROTOCOLS) {
            for (String comment : COMMENTS) {
                seed();
                StringBuilder values = new StringBuilder();
                for (int i = 101; i <= 108; i++) {
                    values.append(i == 101 ? "" : ", ").append("(").append(i).append(", ").append(i).append(", 1)");
                }
                try (Connection c = pg(protocol); Statement st = c.createStatement()) {
                    String where = protocol + " " + comment;
                    assertEquals(8, st.executeUpdate(comment + "INSERT INTO orders (id, customer_id, amount) VALUES " + values), where);
                    assertEquals(8, onShards("SELECT count(*) FROM orders WHERE id > 100"), where);
                    assertTrue(scalar(shard1, "SELECT count(*) FROM orders WHERE id > 100") > 0, where);
                    assertTrue(scalar(shard2, "SELECT count(*) FROM orders WHERE id > 100") > 0, where);
                    for (int i = 101; i <= 108; i++) {
                        assertEquals(List.of(i), ints(st, comment + "SELECT id FROM orders WHERE customer_id = " + i), where);
                    }
                }
            }
        }
    }

    @Test
    void aCommentedPreparedInsertAndReadKeepTheirBindsInStep() throws SQLException {
        try (Connection c = pg("extended")) {
            StringBuilder sql = new StringBuilder("/* who? when? */ INSERT INTO orders (id, customer_id, amount) VALUES ");
            for (int i = 0; i < 8; i++) {
                sql.append(i == 0 ? "" : ", ").append("(?, ? /* key? */, ?)");
            }
            try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
                int p = 1;
                for (int i = 101; i <= 108; i++) {
                    ps.setInt(p++, i);
                    ps.setInt(p++, i);
                    ps.setInt(p++, i + 1);
                }
                assertEquals(8, ps.executeUpdate());
            }
            assertEquals(8, onShards("SELECT count(*) FROM orders WHERE id > 100 AND amount = id + 1"));
            try (PreparedStatement ps = c.prepareStatement("/* really? */ SELECT amount FROM orders WHERE id = ? AND customer_id = ?")) {
                for (int i = 101; i <= 108; i++) {
                    ps.setInt(1, i);
                    ps.setInt(2, i);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertTrue(rs.next(), "row " + i);
                        assertEquals(i + 1, rs.getInt(1));
                    }
                }
            }
        }
    }

    @Test
    void wordsInACommentRouteNothing() throws SQLException {
        try (Connection c = pg("simple"); Statement st = c.createStatement()) {
            assertEquals(ALL, ints(st, "/* customer_id = 1 */ SELECT id FROM orders ORDER BY id"));
            assertEquals(ALL, ints(st, "SELECT id FROM orders ORDER BY id -- customer_id = 1"));
            // the default backend answers, not a scatter over shards that would return this row twice
            for (RealPostgres pg : List.of(shard1, shard2)) {
                exec(pg, "CREATE TABLE IF NOT EXISTS audit (id int)", "DELETE FROM audit", "INSERT INTO audit VALUES (42)");
            }
            assertEquals(List.of(42), ints(st, "SELECT id FROM audit /* orders */"));
            assertEquals(8, st.executeUpdate("UPDATE orders SET amount = 3 /* copied from customers */"));
            assertEquals(24, onShards("SELECT sum(amount) FROM orders"));
        }
    }

    @Test
    void aCommentCannotHideAnUpdateOfTheShardKey() throws SQLException {
        try (Connection c = pg("simple"); Statement st = c.createStatement()) {
            assertThrows(SQLException.class,
                    () -> st.executeUpdate("UPDATE orders SET /* a=b */ customer_id = 99 WHERE customer_id = 1"));
            assertEquals(0, onShards("SELECT count(*) FROM orders WHERE customer_id = 99"));
        }
    }

    @Test
    void aCommentedCrossShardJoinIsFederated() throws SQLException {
        for (String comment : COMMENTS) {
            try (Connection c = pg("simple"); Statement st = c.createStatement();
                    ResultSet rs = st.executeQuery(comment
                            + "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY o.id")) {
                List<String> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(rs.getInt(1) + ":" + rs.getString(2));
                }
                assertEquals(List.of("1:c1", "2:c2", "3:c3", "4:c4", "5:c5", "6:c6", "7:c7", "8:c8"), rows, comment);
            }
        }
    }

    /** One merged value, read as text: a scatter-gather aggregate does not reach every front end with an integer type, comments or not. */
    private static double number(Statement st, String sql) throws SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            assertTrue(rs.next(), sql);
            double value = Double.parseDouble(rs.getString(1));
            assertTrue(!rs.next(), "one merged row, not one per shard: " + sql);
            return value;
        }
    }

    /** The other front ends, each with its own real driver and its own comment rules, in front of the same shards. */
    @Test
    void theOtherFrontEndsRouteCommentedStatementsTheSameWay() throws SQLException {
        String mysql = "jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres?useSSL=false&allowPublicKeyRetrieval=true";
        String mssql = "jdbc:sqlserver://localhost:" + warp.port("mssqlwire") + ";databaseName=postgres;encrypt=false";
        String oracle = "jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/postgres";
        for (String url : new String[] {mysql, mssql, oracle}) {
            // not MySQL's "#": a MySQL client's "#" comment cannot reach a Postgres backend at all, sharded or not (see the MySQL shard test)
            for (String comment : List.of("/* app */ ", "-- app\n", "/* it's from orders */\n-- b\n")) {
                seed();
                String where = url + " " + comment;
                try (Connection c = connect(url); Statement st = c.createStatement()) {
                    assertEquals(ALL, ints(st, comment + "SELECT id FROM orders ORDER BY id"), where);
                    assertEquals(8.0, number(st, comment + "SELECT count(*) FROM orders"), where);
                    assertEquals(8, st.executeUpdate(comment + "UPDATE orders SET amount = 2"), where);
                    assertEquals(16, onShards("SELECT sum(amount) FROM orders"), where);
                    assertEquals(8, st.executeUpdate(comment + "INSERT INTO orders (id, customer_id, amount) VALUES "
                            + "(101, 101, 1), (102, 102, 1), (103, 103, 1), (104, 104, 1), (105, 105, 1), (106, 106, 1), (107, 107, 1), (108, 108, 1)"),
                            where);
                    assertEquals(16, onShards("SELECT count(*) FROM orders"), where);
                    assertEquals(16, st.executeUpdate(comment + "DELETE FROM orders"), where);
                    assertEquals(0, onShards("SELECT count(*) FROM orders"), where);
                }
            }
        }
    }
}
