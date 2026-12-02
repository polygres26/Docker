package com.sayonora.warp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A write whose verb is not the first word of the statement ({@code WITH ... INSERT/UPDATE/DELETE/MERGE}), and
 * {@code MERGE} itself, must report the rows the backend changed. Counts are all above 1 so no default fits.
 */
class CteAndMergeDmlCountIntegrationTest {

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void startInfra() throws Exception {
        postgres = RealPostgres.start();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .env("WARP_MCP_PORT", "0")
                .start();
    }

    @AfterAll
    static void stopInfra() {
        if (warp != null) {
            warp.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    private static Connection connect(String url) throws SQLException {
        return DriverManager.getConnection(url, postgres.username(), postgres.password());
    }

    private static String pgUrl() {
        return "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres";
    }

    @Test
    void pgwireExtendedProtocol() throws SQLException {
        assertPostgresWriteCounts(pgUrl(), "cm_pg_ext");
    }

    @Test
    void pgwireSimpleProtocol() throws SQLException {
        assertPostgresWriteCounts(pgUrl() + "?preferQueryMode=simple", "cm_pg_simple");
    }

    private static void assertPostgresWriteCounts(String url, String t) throws SQLException {
        String log = t + "_log";
        try (Connection direct = connect(postgres.jdbcUrl()); Statement admin = direct.createStatement();
                Connection conn = connect(url); Statement stmt = conn.createStatement()) {
            createItems(admin, t);
            admin.execute("CREATE TABLE " + log + " (id INTEGER)");

            try (PreparedStatement ps = conn.prepareStatement("WITH picked AS (SELECT id FROM " + t + " WHERE id <= ?) "
                    + "UPDATE " + t + " SET name = ? WHERE id IN (SELECT id FROM picked)")) {
                ps.setInt(1, 3);
                ps.setString(2, "cte");
                assertEquals(3, ps.executeUpdate(), "prepared WITH ... UPDATE");
            }
            assertEquals(3, count(admin, t, "name = 'cte'"));

            assertEquals(4, stmt.executeUpdate("WITH RECURSIVE n(i) AS (SELECT 6 UNION ALL SELECT i + 1 FROM n WHERE i < 9) "
                    + "INSERT INTO " + t + " (id, name) SELECT i, 'rec' FROM n"), "WITH RECURSIVE ... INSERT");

            assertEquals(2, stmt.executeUpdate("WITH gone AS (DELETE FROM " + t + " WHERE id >= 8 RETURNING id) "
                    + "INSERT INTO " + log + " SELECT id FROM gone"), "the main verb counts, not the CTE's");

            // CTE names spelled like verbs, parentheses and verbs inside literals, comments between the parts
            assertEquals(2, stmt.executeUpdate("/* app */ WITH \"select\" AS (SELECT ') select (' AS s), "
                    + "update AS MATERIALIZED (SELECT $q$ ) insert ( $q$ AS s, E'it\\'s ) merge' AS e)\n"
                    + "-- now the verb: select\n"
                    + "/* insert */ DELETE FROM " + t + " WHERE id >= 6"), "WITH ... DELETE");

            assertEquals(0, stmt.executeUpdate("WITH x AS (SELECT 1) UPDATE " + t + " SET name = 'none' WHERE id > 1000"));

            try (PreparedStatement ps = conn.prepareStatement("MERGE INTO " + t
                    + " USING (SELECT g AS id FROM generate_series(1, ?) g) s ON " + t + ".id = s.id"
                    + " WHEN MATCHED THEN UPDATE SET name = 'merged'"
                    + " WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'merged')")) {
                ps.setInt(1, 7);
                assertEquals(7, ps.executeUpdate(), "prepared MERGE (5 updated, 2 inserted)");
            }
            assertEquals(7, count(admin, t, "name = 'merged'"));

            assertEquals(3, stmt.executeUpdate("/* app */ MERGE INTO " + t + " USING (VALUES (1), (2), (3)) s(id) ON "
                    + t + ".id = s.id WHEN MATCHED THEN UPDATE SET name = 'again'"), "MERGE behind a comment");

            assertEquals(2, stmt.executeUpdate("WITH s AS (SELECT id FROM " + t + " WHERE id <= 2) MERGE INTO " + t
                    + " USING s ON " + t + ".id = s.id WHEN MATCHED THEN DELETE"), "WITH ... MERGE");
            assertEquals(5, count(admin, t, "1 = 1"));

            try (ResultSet rs = stmt.executeQuery("WITH x AS (SELECT 41 AS n) SELECT n + 1 FROM x")) {
                assertTrue(rs.next());
                assertEquals(42, rs.getInt(1), "a WITH query still returns its rows");
            }
        }
    }

    @Test
    void mywire() throws SQLException {
        String url = "jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres?useSSL=false&allowPublicKeyRetrieval=true";
        try (Connection direct = connect(postgres.jdbcUrl()); Statement admin = direct.createStatement();
                Connection conn = connect(url); Statement stmt = conn.createStatement()) {
            createItems(admin, "cm_my");
            assertCteWriteCounts(stmt, "cm_my");
            assertEquals(2, count(admin, "cm_my", "1 = 1"));
        }
    }

    @Test
    void mssqlwire() throws SQLException {
        String url = "jdbc:sqlserver://localhost:" + warp.port("mssqlwire") + ";encrypt=false";
        try (Connection direct = connect(postgres.jdbcUrl()); Statement admin = direct.createStatement();
                Connection conn = connect(url); Statement stmt = conn.createStatement()) {
            createItems(admin, "cm_ms");
            assertCteWriteCounts(stmt, "cm_ms");
            assertEquals(3, stmt.executeUpdate("MERGE INTO cm_ms USING (SELECT 4 AS id UNION ALL SELECT 5 UNION ALL SELECT 99) AS s"
                    + " ON cm_ms.id = s.id WHEN MATCHED THEN UPDATE SET name = 'm'"
                    + " WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'm');"), "MERGE");
            assertEquals(3, count(admin, "cm_ms", "name = 'm'"));
        }
    }

    /** Oracle has no {@code WITH} in front of a write, only {@code MERGE}. */
    @Test
    void orawire() throws SQLException {
        String url = "jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything";
        try (Connection direct = connect(postgres.jdbcUrl()); Statement admin = direct.createStatement();
                Connection conn = connect(url); Statement stmt = conn.createStatement()) {
            createItems(admin, "cm_ora");
            assertEquals(3, stmt.executeUpdate("MERGE INTO cm_ora USING (SELECT 4 AS id FROM dual UNION ALL SELECT 5 FROM dual"
                    + " UNION ALL SELECT 99 FROM dual) s ON (cm_ora.id = s.id) WHEN MATCHED THEN UPDATE SET name = 'm'"
                    + " WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'm')"), "MERGE");
            assertEquals(3, count(admin, "cm_ora", "name = 'm'"));
        }
    }

    /** {@code WITH ... UPDATE} and {@code WITH ... DELETE} in the form MySQL and SQL Server share; leaves rows 4 and 5. */
    private static void assertCteWriteCounts(Statement stmt, String t) throws SQLException {
        assertEquals(3, stmt.executeUpdate("WITH picked AS (SELECT id FROM " + t + " WHERE id <= 3) UPDATE " + t
                + " SET name = 'cte' WHERE id IN (SELECT id FROM picked)"), "WITH ... UPDATE");
        assertEquals(3, stmt.executeUpdate("WITH picked AS (SELECT id FROM " + t + " WHERE id <= 3) DELETE FROM " + t
                + " WHERE id IN (SELECT id FROM picked)"), "WITH ... DELETE");
    }

    private static void createItems(Statement admin, String table) throws SQLException {
        admin.execute("CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, name VARCHAR(50))");
        admin.execute("INSERT INTO " + table + " SELECT g, 'new' FROM generate_series(1, 5) g");
    }

    private static int count(Statement stmt, String table, String where) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table + " WHERE " + where)) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
