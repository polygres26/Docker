package com.sayonora.warp;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * An {@code INSERT}/{@code UPDATE}/{@code DELETE} that begins with a comment (what sqlcommenter, Hibernate's
 * {@code use_sql_comments} and most APM agents produce) must report the same update count as the bare statement.
 * Each front end is driven with its own real JDBC driver; the table's actual content is checked straight on the
 * backend, so a wrong count cannot hide behind a statement that did not run.
 */
class LeadingCommentDmlIntegrationTest {

    private static RealPostgres postgres;
    private static WarpProcess warp;

    private static final List<String> COMMENTS = List.of(
            "/* app */ ",
            "/*app*/",
            "-- app\n",
            "  /* a */\n-- b\n\t/* c */ ",
            "/* multi\n line: select, insert, update, delete */\n");

    /** PostgreSQL and SQL Server nest block comments; MySQL and Oracle do not. */
    private static final String NESTED_COMMENT = "/* outer /* inner */ still outer */ ";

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

    private static String mysqlUrl() {
        return "jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres?useSSL=false&allowPublicKeyRetrieval=true";
    }

    @Test
    void pgwireExtendedProtocol() throws SQLException {
        try (Connection conn = connect(pgUrl())) {
            for (String comment : COMMENTS) {
                assertDmlCounts(conn, "lc_pg_ext", comment);
            }
            assertDmlCounts(conn, "lc_pg_ext", NESTED_COMMENT);
        }
    }

    @Test
    void pgwireSimpleProtocol() throws SQLException {
        try (Connection conn = connect(pgUrl() + "?preferQueryMode=simple")) {
            for (String comment : COMMENTS) {
                assertDmlCounts(conn, "lc_pg_simple", comment);
            }
            assertDmlCounts(conn, "lc_pg_simple", NESTED_COMMENT);
        }
    }

    /** No leading comment, but one glued to the verb: the same first-token classification has to cope with it. */
    @Test
    void pgwireCommentRightAfterTheVerb() throws SQLException {
        try (Connection conn = connect(pgUrl()); Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE TABLE lc_pg_glued (id INTEGER PRIMARY KEY)");
            assertEquals(2, stmt.executeUpdate("INSERT/*c*/INTO lc_pg_glued (id) VALUES (1), (2)"));
            assertEquals(2, stmt.executeUpdate("UPDATE/*c*/lc_pg_glued SET id = id + 10"));
            assertEquals(2, stmt.executeUpdate("DELETE/*c*/FROM lc_pg_glued"));
        }
    }

    @Test
    void mywireTextProtocol() throws SQLException {
        try (Connection conn = connect(mysqlUrl())) {
            for (String comment : COMMENTS) {
                assertDmlCounts(conn, "lc_my_text", comment);
            }
        }
    }

    @Test
    void mywireServerPreparedStatements() throws SQLException {
        try (Connection conn = connect(mysqlUrl() + "&useServerPrepStmts=true")) {
            for (String comment : COMMENTS) {
                assertDmlCounts(conn, "lc_my_prep", comment);
            }
        }
    }

    @Test
    void mssqlwire() throws SQLException {
        try (Connection conn = connect("jdbc:sqlserver://localhost:" + warp.port("mssqlwire") + ";encrypt=false")) {
            for (String comment : COMMENTS) {
                assertDmlCounts(conn, "lc_ms", comment);
            }
            assertDmlCounts(conn, "lc_ms", NESTED_COMMENT);
        }
    }

    @Test
    void orawire() throws SQLException {
        try (Connection conn = connect("jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything")) {
            for (String comment : COMMENTS) {
                assertDmlCounts(conn, "lc_ora", comment);
            }
        }
    }

    /** Runs every DML verb behind {@code comment}, prepared and unprepared, with counts above 1 so no default fits. */
    private static void assertDmlCounts(Connection conn, String table, String comment) throws SQLException {
        String label = table + " after comment " + comment.replace("\n", "\\n");
        try (Connection direct = connect(postgres.jdbcUrl()); Statement admin = direct.createStatement()) {
            admin.execute("DROP TABLE IF EXISTS " + table);
            admin.execute("CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, name VARCHAR(50))");

            try (PreparedStatement insert = conn.prepareStatement(
                    comment + "INSERT INTO " + table + " (id, name) VALUES (?, ?)")) {
                for (int id = 1; id <= 3; id++) {
                    insert.setInt(1, id);
                    insert.setString(2, "new");
                    assertEquals(1, insert.executeUpdate(), "prepared INSERT, " + label);
                }
            }
            try (Statement stmt = conn.createStatement()) {
                assertEquals(2, stmt.executeUpdate(comment + "INSERT INTO " + table
                        + " (id, name) VALUES (4, 'new'), (5, 'new')"), "INSERT, " + label);
            }
            assertEquals(5, count(admin, table, "1 = 1"), "rows inserted, " + label);

            try (PreparedStatement update = conn.prepareStatement(
                    comment + "UPDATE " + table + " SET name = ? WHERE id <= ?")) {
                update.setString(1, "prepared");
                update.setInt(2, 3);
                assertEquals(3, update.executeUpdate(), "prepared UPDATE, " + label);
            }
            assertEquals(3, count(admin, table, "name = 'prepared'"), "rows updated, " + label);
            try (Statement stmt = conn.createStatement()) {
                assertEquals(2, stmt.executeUpdate(comment + "UPDATE " + table + " SET name = 'plain' WHERE id > 3"),
                        "UPDATE, " + label);
                assertEquals(0, stmt.executeUpdate(comment + "UPDATE " + table + " SET name = 'none' WHERE id > 100"),
                        "UPDATE matching nothing, " + label);
            }

            try (PreparedStatement delete = conn.prepareStatement(comment + "DELETE FROM " + table + " WHERE id <= ?")) {
                delete.setInt(1, 2);
                assertEquals(2, delete.executeUpdate(), "prepared DELETE, " + label);
            }
            try (Statement stmt = conn.createStatement()) {
                assertEquals(3, stmt.executeUpdate(comment + "DELETE FROM " + table), "DELETE, " + label);
            }
            assertEquals(0, count(admin, table, "1 = 1"), "rows deleted, " + label);
        }
    }

    private static int count(Statement stmt, String table, String where) throws SQLException {
        try (ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table + " WHERE " + where)) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
