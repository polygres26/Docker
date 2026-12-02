package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.LocalPostgres;
import com.sayonora.warp.testsupport.ShardCluster;
import com.sayonora.warp.testsupport.WarpProcess;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

/**
 * Commented statements against a table hash-sharded over three real shards of one engine, through a running Warp. Opt-in by environment, see
 * {@link ShardCluster#available}: WARP_TEST_BROWNOUT_PG_BIN for PostgreSQL, plus WARP_TEST_MYSQL_BIN for MySQL, or WARP_TEST_SHARD_ENGINE=mssql|oracle
 * with that container running.
 *
 * <p>Only comment forms the shard's engine reads the same way as the client's dialect are used: a scattered statement is not translated.
 */
class CommentedShardedSqlEnginesLiveTest {

    @Test
    void postgresShards() throws Exception {
        run("postgres");
    }

    @Test
    void mysqlShards() throws Exception {
        run("mysql");
    }

    @Test
    void sqlServerShards() throws Exception {
        run("mssql");
    }

    @Test
    void oracleShards() throws Exception {
        run("oracle");
    }

    private static final List<String> COMMENTS = List.of(
            "/* app */ ",
            "-- app\n",
            "/* it's from orders order by id limit 1 */\n-- a@host: don't join, select count(*) ?\n");

    private void run(String engine) throws Exception {
        Assumptions.assumeTrue(ShardCluster.available(engine), "no " + engine + " shards in this environment");
        Path dir = Files.createTempDirectory("commentedshards");
        LocalPostgres config = LocalPostgres.primary(System.getenv("WARP_TEST_BROWNOUT_PG_BIN"), dir, "cfg", LocalPostgres.freePort());
        try (ShardCluster shards = ShardCluster.start(engine, dir)) {
            StringBuilder backends = new StringBuilder("default=" + config.url() + "|warp|secret");
            for (int i = 0; i < 3; i++) {
                shards.createOrders(i);
                backends.append(';').append(shards.shard(i).backendSpec("s" + i));
            }
            try (WarpProcess warp = WarpProcess.builder().pgBackend("127.0.0.1", config.port(), "postgres", "warp", "secret")
                    .frontend("pgwire", "WARP_PGWIRE_PORT")
                    .frontend("mywire", "WARP_MYWIRE_PORT")
                    .env("WARP_BACKENDS", backends.toString())
                    .env("WARP_TABLE_SHARDS", "orders:hash:customer_id:s0,s1,s2")
                    .env("WARP_QOS_RATE_PER_SEC", "1000000").env("WARP_QOS_BURST", "1000000")
                    .env("WARP_MCP_PORT", "0")
                    .env("WARP_OTEL_ENDPOINT", "disabled").start()) {
                String pg = "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres?preferQueryMode=";
                for (String protocol : new String[] {"simple", "extended"}) {
                    try (Connection c = DriverManager.getConnection(pg + protocol, "warp", "secret")) {
                        statements(shards, c, COMMENTS, protocol);
                    }
                }
                try (Connection c = DriverManager.getConnection(pg + "extended", "warp", "secret")) {
                    preparedStatements(shards, c);
                }
                if (engine.equals("mysql")) { // MySQL's own "#" comments, from a MySQL client to MySQL shards
                    String my = "jdbc:mysql://localhost:" + warp.port("mywire") + "/shard?useSSL=false&allowPublicKeyRetrieval=true";
                    try (Connection c = DriverManager.getConnection(my, "warp", "secret")) {
                        statements(shards, c, List.of("# app's\n", "/* app */ ", "-- app\n"), "mywire");
                    }
                }
            }
        } finally {
            config.stop("immediate");
        }
    }

    private static void statements(ShardCluster shards, Connection c, List<String> comments, String how) throws Exception {
        for (String comment : comments) {
            String where = shards.engine() + " " + how + " " + comment;
            empty(shards);
            try (Statement st = c.createStatement()) {
                StringBuilder values = new StringBuilder();
                for (int i = 1; i <= 12; i++) {
                    values.append(i == 1 ? "" : ", ").append("(").append(i).append(", ").append(i).append(", ").append(i * 10).append(")");
                }
                assertEquals(12, st.executeUpdate(comment + "INSERT INTO orders (id, customer_id, amount) VALUES " + values), where);
                for (int i = 0; i < 3; i++) {
                    assertTrue(shards.count(i) > 0, where + ": shard " + i + " got its rows");
                }
                assertEquals(12, total(shards), where);

                assertEquals(List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12), ints(st, comment + "SELECT id FROM orders ORDER BY id"), where);
                assertEquals(List.of(12, 11, 10), ints(st, comment + "SELECT id FROM orders ORDER BY id DESC LIMIT 3"), where);
                assertEquals(List.of(3, 4), ints(st, "SELECT id FROM orders ORDER BY id LIMIT 2 OFFSET 2 " + comment.strip()), where);
                assertEquals(List.of(12.0, 780.0, 65.0),
                        row(st, comment + "SELECT /* n */ count(*), sum(amount), avg(amount) FROM orders"), where);
                for (int i = 1; i <= 12; i++) {
                    assertEquals(List.of(i), ints(st, comment + "SELECT id FROM orders WHERE customer_id = " + i), where);
                }

                assertEquals(12, st.executeUpdate(comment + "UPDATE orders SET amount = 2"), where);
                assertEquals(List.of(24.0), row(st, "SELECT sum(amount) FROM orders"), where);
                assertEquals(12, st.executeUpdate(comment + "DELETE FROM orders WHERE amount = 2"), where);
                assertEquals(0, total(shards), where);
            }
        }
    }

    private static void preparedStatements(ShardCluster shards, Connection c) throws Exception {
        empty(shards);
        StringBuilder sql = new StringBuilder("/* who? when? */ INSERT INTO orders (id, customer_id, amount) VALUES ");
        for (int i = 0; i < 12; i++) {
            sql.append(i == 0 ? "" : ", ").append("(?, ? /* key? */, ?)");
        }
        try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
            int p = 1;
            for (int i = 1; i <= 12; i++) {
                ps.setInt(p++, i);
                ps.setInt(p++, i);
                ps.setInt(p++, i + 1);
            }
            assertEquals(12, ps.executeUpdate(), shards.engine());
        }
        assertEquals(12, total(shards), shards.engine());
        try (PreparedStatement ps = c.prepareStatement("/* really? */ SELECT amount FROM orders WHERE id = ? AND customer_id = ?")) {
            for (int i = 1; i <= 12; i++) {
                ps.setInt(1, i);
                ps.setInt(2, i);
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next(), shards.engine() + " row " + i);
                    assertEquals(i + 1, rs.getInt(1));
                }
            }
        }
    }

    private static void empty(ShardCluster shards) throws Exception {
        for (int i = 0; i < 3; i++) {
            try (Connection c = shards.shard(i).conn(); Statement st = c.createStatement()) {
                st.execute("delete from orders");
            }
        }
    }

    private static long total(ShardCluster shards) throws Exception {
        return shards.count(0) + shards.count(1) + shards.count(2);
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

    /** The single row of a merged aggregate, read as text: it does not reach every front end with a numeric type, comments or not. */
    private static List<Double> row(Statement st, String sql) throws SQLException {
        try (ResultSet rs = st.executeQuery(sql)) {
            assertTrue(rs.next(), sql);
            List<Double> out = new ArrayList<>();
            for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                out.add(Double.parseDouble(rs.getString(i)));
            }
            assertTrue(!rs.next(), "one merged row, not one per shard: " + sql);
            return out;
        }
    }
}
