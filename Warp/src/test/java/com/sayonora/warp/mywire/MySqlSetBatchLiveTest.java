package com.sayonora.warp.mywire;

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
 * A query that begins with {@code SET} through the real MySQL Connector/J on mywire (translated mode) against a real
 * Postgres. Warp acknowledged any such query as a success without running it, so
 * {@code SET NAMES utf8mb4; INSERT ...} reported success and wrote nothing, and
 * {@code SET autocommit=0, sql_mode=''} left the session in autocommit. A query made only of SET statements is carried
 * out, as far as Warp carries out any setting; anything else in it is an error that leaves nothing run.
 */
class MySqlSetBatchLiveTest {

    private static final int ER_PARSE_ERROR = 1064;
    private static final int ER_WRONG_VALUE_FOR_VAR = 1231;

    private static RealPostgres pg;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        pg = RealPostgres.start();
        try (Connection c = direct(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE my_set_log (n int)");
        }
        warp = WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .start();
    }

    @AfterAll
    static void stop() {
        if (warp != null) {
            warp.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    @BeforeEach
    void empty() throws SQLException {
        try (Connection c = direct(); Statement s = c.createStatement()) {
            s.execute("DELETE FROM my_set_log");
        }
    }

    private static Connection direct() throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
    }

    private static Connection connect(String options) throws SQLException {
        return DriverManager.getConnection("jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres"
                + "?useSSL=false&allowPublicKeyRetrieval=true&allowMultiQueries=true" + options, pg.username(),
                pg.password());
    }

    /** Committed rows, read straight from Postgres. */
    private static List<Integer> committed() throws SQLException {
        try (Connection c = direct();
                Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT n FROM my_set_log ORDER BY n")) {
            List<Integer> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getInt(1));
            }
            return rows;
        }
    }

    private static String insert(int n) {
        return "INSERT INTO my_set_log VALUES (" + n + ")";
    }

    private static String timeZone(Statement s) throws SQLException {
        try (ResultSet rs = s.executeQuery("SELECT current_setting('TimeZone')")) {
            assertTrue(rs.next());
            return rs.getString(1);
        }
    }

    private static void assertRefused(Statement s, String sql, int error) {
        SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
        assertEquals(error, e.getErrorCode(), sql + ": " + e.getMessage());
    }

    /** Inserts a row and asks for it back: it must have been held in a transaction. */
    private static void assertAutocommitOff(Statement s, String after) throws SQLException {
        s.execute(insert(1));
        assertEquals(List.of(), committed(), "autocommit must be off after " + after);
        s.execute("ROLLBACK");
        assertEquals(List.of(), committed(), "ROLLBACK must undo the insert after " + after);
    }

    private static void assertAutocommitOn(Statement s, String after) throws SQLException {
        s.execute(insert(2));
        assertEquals(List.of(2), committed(), "autocommit must be on after " + after);
        s.execute("DELETE FROM my_set_log");
    }

    @Test
    void aSettingFollowedByAnotherStatementIsRefusedAndNothingRuns() throws Exception {
        String[] queries = {
            "SET NAMES utf8mb4; " + insert(1),
            "SET foreign_key_checks=0; " + insert(2),
            "set @x = 1;\n" + insert(3) + ";",
            "SET time_zone = '+05:00'; " + insert(4),
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED; " + insert(5),
            ";SET NAMES utf8mb4; " + insert(6),
            "/* app */ SET NAMES utf8mb4; " + insert(7),
            "SET sql_mode=''; SELECT 1",
            "SET sql_mode=''; TRUNCATE TABLE my_set_log",
            // MySQL takes none of these: without the semicolon it is a syntax error
            "SET NAMES utf8mb4 " + insert(8),
            "SET foreign_key_checks=0\n" + insert(9),
            "SET @a = 1 SET autocommit = 0",
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED " + insert(10),
            "SET sql_mode='" + "unterminated; " + insert(11),
            // an executable comment is part of the query
            "SET @a = 1 /*!40101 ; " + insert(12) + " */",
            // MariaDB's form, which runs the statement after FOR
            "SET STATEMENT max_statement_time=1 FOR " + insert(13),
        };
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            String zone = timeZone(s);
            for (String query : queries) {
                assertRefused(s, query, ER_PARSE_ERROR);
                assertEquals(List.of(), committed(), query);
            }
            assertEquals(zone, timeZone(s), "no setting of a refused query was applied");
            assertAutocommitOn(s, "the refused queries");
        }
    }

    @Test
    void insideATransactionARefusedQueryLeavesItAsItWas() throws Exception {
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            s.execute("SET autocommit=0");
            s.execute(insert(1));
            assertRefused(s, "SET NAMES utf8mb4; " + insert(2), ER_PARSE_ERROR);
            assertRefused(s, "SET autocommit=1, sql_mode=@@nothing; " + insert(3), ER_PARSE_ERROR);
            assertEquals(List.of(), committed());
            s.execute("COMMIT");
            assertEquals(List.of(1), committed());
        }
    }

    @Test
    void autocommitAmongOtherAssignmentsTakesEffect() throws Exception {
        String[] off = {
            "SET autocommit=0, sql_mode=''",
            "SET sql_mode='', autocommit=0",
            "SET autocommit=0;",
            "SET @a = 'x, autocommit=1', @@session.autocommit := OFF -- autocommit=1",
            "SET NAMES utf8mb4,  @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), ',X'), "
                    + "@@SESSION.autocommit = 0",
            "SET SESSION sql_mode = '', autocommit = 'OFF'",
            "SET NAMES utf8mb4; SET autocommit=0",
            "SET autocommit=0; SET sql_mode='';",
            "/* app */ SET autocommit=false",
        };
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            for (String query : off) {
                s.execute(query);
                assertAutocommitOff(s, query);
                s.execute("SET autocommit=1, sql_mode=''");
                assertAutocommitOn(s, "SET autocommit=1, sql_mode=''");
            }
        }
    }

    @Test
    void turningAutocommitBackOnAmongOtherAssignmentsCommits() throws Exception {
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            s.execute("SET autocommit=0");
            s.execute(insert(1));
            s.execute("SET sql_mode='', autocommit=1");
            assertEquals(List.of(1), committed());
            s.execute("DELETE FROM my_set_log");
            // autocommit already on: MySQL commits nothing
            s.execute("BEGIN");
            s.execute(insert(2));
            s.execute("SET autocommit=1, sql_mode=''");
            assertEquals(List.of(), committed());
            s.execute("ROLLBACK");
            assertEquals(List.of(), committed());
        }
    }

    @Test
    void otherPeoplesAutocommitIsNotTheSessions() throws Exception {
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            for (String query : List.of("SET GLOBAL autocommit=0", "SET @@global.autocommit=0, sql_mode=''",
                    "SET GLOBAL sql_mode='', autocommit=0", "SET @autocommit=0", "SET @x='autocommit=0'")) {
                s.execute(query);
                assertAutocommitOn(s, query);
            }
            s.execute("SET GLOBAL sql_mode='', SESSION autocommit=0");
            assertAutocommitOff(s, "SESSION autocommit=0 after a GLOBAL assignment");
        }
    }

    @Test
    void anAutocommitValueWarpCannotReadIsRefusedWithTheWholeQuery() throws Exception {
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            for (String query : List.of("SET autocommit=@OLD_AUTOCOMMIT",
                    "SET sql_mode='', autocommit=@@global.autocommit", "SET autocommit=2",
                    "SET autocommit=0; SET autocommit=IF(1, 0, 1)")) {
                assertRefused(s, query, ER_WRONG_VALUE_FOR_VAR);
                assertAutocommitOn(s, query);
            }
        }
    }

    @Test
    void everySettingWarpCarriesOutIsCarriedOutWhereverItStands() throws Exception {
        try (Connection c = connect(""); Statement s = c.createStatement()) {
            s.execute("SET sql_mode='', time_zone='+05:00'");
            assertEquals("<+05>-05", timeZone(s)); // how Postgres names UTC+5
            s.execute("SET NAMES utf8mb4; SET @@session.time_zone = \"-08:00\";");
            assertEquals("<-08>+08", timeZone(s));
            s.execute("SET time_zone = 'UTC', autocommit = 0");
            assertEquals("UTC", timeZone(s));
            assertAutocommitOff(s, "SET time_zone = 'UTC', autocommit = 0");
            s.execute("SET autocommit=1");
            s.execute("SET sql_mode=''; SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE");
            try (ResultSet rs = s.executeQuery("SELECT current_setting('transaction_isolation')")) {
                assertTrue(rs.next());
                assertEquals("serializable", rs.getString(1));
            }
        }
    }

    /** What drivers and frameworks send when they connect. */
    @Test
    void queriesOfSettingsAloneAreStillAcknowledged() throws Exception {
        String[] queries = {
            "SET NAMES utf8mb4",
            "SET NAMES 'utf8mb4' COLLATE 'utf8mb4_0900_ai_ci'",
            "SET CHARACTER SET utf8",
            "SET character_set_results = NULL",
            "SET sql_mode='STRICT_TRANS_TABLES'",
            "SET SQL_AUTO_IS_NULL = 0, SQL_SELECT_LIMIT=DEFAULT",
            "SET NAMES utf8mb4,  @@SESSION.sql_mode = CONCAT(CONCAT(@@sql_mode, ',STRICT_ALL_TABLES'), "
                    + "',NO_AUTO_VALUE_ON_ZERO'),  @@SESSION.sql_auto_is_null = 0, @@SESSION.wait_timeout = 2147483",
            "set autocommit=1, tx_isolation='REPEATABLE-READ', session_track_schema=1, "
                    + "session_track_system_variables = CONCAT(@@global.session_track_system_variables,',tx_isolation')",
            "SET sql_mode=(SELECT REPLACE(@@sql_mode,'ONLY_FULL_GROUP_BY',''))",
            "SET @x = INSERT('abc', 1, 1, 'z'), @y = TRUNCATE(1.5, 0)",
            "SET @OLD_AUTOCOMMIT=@@AUTOCOMMIT",
            "SET completion_type = RELEASE",
            "SET SESSION TRANSACTION READ WRITE",
            "SET ROLE ALL",
            "SET NAMES utf8mb4; SET sql_mode=''; SET FOREIGN_KEY_CHECKS=0;",
        };
        try (Connection c = connect("&sessionVariables=sql_mode='TRADITIONAL',wait_timeout=100,autocommit=1"
                + "&characterEncoding=UTF-8&connectionTimeZone=UTC&forceConnectionTimeZoneToSession=true");
                Statement s = c.createStatement()) {
            for (String query : queries) {
                s.execute(query);
            }
            assertAutocommitOn(s, "the login settings");
        }
    }

    @Test
    void serverSidePreparedStatementsFollowTheSameRules() throws Exception {
        try (Connection c = connect("&useServerPrepStmts=true&emulateUnsupportedPstmts=false")) {
            SQLException e = assertThrows(SQLException.class, () -> {
                try (PreparedStatement ps = c.prepareStatement("SET NAMES utf8mb4; INSERT INTO my_set_log VALUES (?)")) {
                    ps.setInt(1, 1);
                    ps.execute();
                }
            });
            assertEquals(ER_PARSE_ERROR, e.getErrorCode(), e.getMessage());
            assertEquals(List.of(), committed());
            try (PreparedStatement ps = c.prepareStatement("SET sql_mode = ?, autocommit = ?");
                    Statement s = c.createStatement()) {
                ps.setString(1, "");
                ps.setInt(2, 0);
                ps.execute();
                assertAutocommitOff(s, "SET autocommit = ? bound to 0");
                ps.setInt(2, 1);
                ps.execute();
                assertAutocommitOn(s, "SET autocommit = ? bound to 1");
            }
        }
    }
}
