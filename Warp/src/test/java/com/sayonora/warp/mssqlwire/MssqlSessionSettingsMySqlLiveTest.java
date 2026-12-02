package com.sayonora.warp.mssqlwire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.LocalMySql;
import com.sayonora.warp.testsupport.LocalPostgres;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code SET ROWCOUNT} and {@code SET FMTONLY} on a translated mssqlwire session routed to a real MySQL: Warp applies
 * them itself, but a description is SQL the backend has to accept without running the query. Opt-in:
 * WARP_TEST_MYSQL_BIN (the directory holding mysqld).
 */
class MssqlSessionSettingsMySqlLiveTest {

    @TempDir
    static Path dir;

    private static RealPostgres pg;
    private static LocalMySql mysql;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        String bin = System.getenv("WARP_TEST_MYSQL_BIN");
        Assumptions.assumeTrue(bin != null && !bin.isBlank(), "set WARP_TEST_MYSQL_BIN");
        pg = RealPostgres.start();
        mysql = LocalMySql.create(bin, dir, "m", LocalPostgres.freePort(), 7);
        mysql.exec("SET GLOBAL log_bin_trust_function_creators = 1",
                "CREATE USER 'warp'@'%' IDENTIFIED BY 'warp'", "CREATE DATABASE wt",
                "GRANT ALL ON wt.* TO 'warp'@'%'", "CREATE TABLE wt.sb_log (n int)",
                "INSERT INTO wt.sb_log VALUES (1), (2), (3), (4), (5)",
                "CREATE FUNCTION wt.sb_add(v int) RETURNS int BEGIN INSERT INTO wt.sb_log VALUES (v); RETURN v; END");
        warp = WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("mcp", "WARP_MCP_PORT")
                .env("WARP_BACKENDS", "default=" + pg.jdbcUrl() + "|" + pg.username() + "|" + pg.password()
                        + ";mysqlb=" + mysql.url("wt") + "|warp|warp")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .env("WARP_DYNAMOWIRE_CACHE_ENABLED", "false")
                .env("WARP_MONGOWIRE_CACHE_ENABLED", "false")
                .start();
    }

    @AfterAll
    static void stop() {
        if (warp != null) {
            warp.close();
        }
        if (mysql != null) {
            mysql.stop();
        }
        if (pg != null) {
            pg.close();
        }
    }

    /** The database name is a backend's, which routes the whole session to it. */
    private static Connection connect() throws SQLException {
        return DriverManager.getConnection("jdbc:sqlserver://localhost:" + warp.port("mssqlwire")
                + ";encrypt=false;trustServerCertificate=true;databaseName=mysqlb", pg.username(), pg.password());
    }

    private static List<Integer> rows(ResultSet rs) throws SQLException {
        try (rs) {
            List<Integer> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getInt(1));
            }
            return rows;
        }
    }

    private static long count() throws Exception {
        return mysql.scalar("SELECT count(*) FROM wt.sb_log");
    }

    @Test
    void rowLimitAndFmtOnlyHoldOnAMySqlBackend() throws Exception {
        String query = "SELECT n FROM sb_log ORDER BY n";
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.execute("SET ROWCOUNT 2");
            assertEquals(List.of(1, 2), rows(st.executeQuery(query)));
            SQLException limited = assertThrows(SQLException.class, () -> st.executeUpdate("DELETE FROM sb_log"));
            assertTrue(limited.getMessage().contains("ROWCOUNT"), limited.getMessage());
            st.execute("SET ROWCOUNT 0");

            // MySQL calls a function while describing a query over it: such a query is refused, in one batch or later
            SQLException sameBatch = assertThrows(SQLException.class,
                    () -> st.executeQuery("SET FMTONLY ON SELECT sb_add(9) AS n"));
            assertTrue(sameBatch.getMessage().contains("FMTONLY"), sameBatch.getMessage());
            assertEquals(5, count());
            st.execute("SET FMTONLY ON");
            for (String probe : new String[] {query, "SELECT count(*) AS n FROM sb_log"}) {
                try (ResultSet rs = st.executeQuery(probe)) {
                    assertEquals("n", rs.getMetaData().getColumnName(1), probe);
                    assertTrue(!rs.next(), probe + ": no rows");
                }
            }
            SQLException writing = assertThrows(SQLException.class, () -> st.executeQuery("SELECT sb_add(9) AS n"));
            assertTrue(writing.getMessage().contains("FMTONLY"), writing.getMessage());
            assertEquals(5, count());
            SQLException described = assertThrows(SQLException.class,
                    () -> st.executeUpdate("INSERT INTO sb_log VALUES (9)"));
            assertTrue(described.getMessage().contains("FMTONLY"), described.getMessage());
            assertEquals(5, count());
            st.execute("SET FMTONLY OFF");
            assertEquals(5, st.executeUpdate("DELETE FROM sb_log"));
            assertEquals(0, count());
        }
    }
}
