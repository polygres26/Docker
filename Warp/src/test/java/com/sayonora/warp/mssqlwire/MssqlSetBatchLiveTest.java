package com.sayonora.warp.mssqlwire;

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
 * A batch that begins with {@code SET} through the real SQL Server JDBC driver on mssqlwire (translated mode) against a
 * real Postgres. Warp acknowledged any such batch as a success without running it, so
 * {@code SET NOCOUNT ON; INSERT ...} reported success and wrote nothing. Only a batch made up entirely of settings Warp
 * may ignore may be answered that way; everything else in it must run, or the client must be told why it did not.
 */
class MssqlSetBatchLiveTest {

    private static RealPostgres pg;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        pg = RealPostgres.start();
        try (Connection c = direct()) {
            run(c, "CREATE TABLE sb_log (n int)");
            run(c, "CREATE FUNCTION sb_add(v int) RETURNS int LANGUAGE sql AS $$ INSERT INTO sb_log VALUES (v) RETURNING n $$");
        }
        warp = WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("mcp", "WARP_MCP_PORT")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                // no key-value caches, so no embedded Ignite node to collide with another Warp on this machine
                .env("WARP_DYNAMOWIRE_CACHE_ENABLED", "false")
                .env("WARP_MONGOWIRE_CACHE_ENABLED", "false")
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
        try (Connection c = direct()) {
            run(c, "DELETE FROM sb_log");
        }
    }

    private static Connection direct() throws SQLException {
        return DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection("jdbc:sqlserver://localhost:" + warp.port("mssqlwire")
                + ";encrypt=false;trustServerCertificate=true;databaseName=" + pg.database(), pg.username(),
                pg.password());
    }

    private static void run(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    /** Committed rows, read straight from Postgres. */
    private static List<Integer> committed() throws SQLException {
        try (Connection c = direct();
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SELECT n FROM sb_log ORDER BY n")) {
            List<Integer> rows = new ArrayList<>();
            while (rs.next()) {
                rows.add(rs.getInt(1));
            }
            return rows;
        }
    }

    private static int single(ResultSet rs) throws SQLException {
        try (rs) {
            assertTrue(rs.next(), "a row");
            return rs.getInt(1);
        }
    }

    @Test
    void theStatementsAfterASettingRun() throws Exception {
        String[] batches = {
            "SET NOCOUNT ON; INSERT INTO sb_log VALUES (1)",
            "SET NOCOUNT ON\nINSERT INTO sb_log VALUES (2)",
            "SET NOCOUNT ON INSERT INTO sb_log VALUES (3)",
            "set nocount on;\r\nset xact_abort on;\r\ninsert into sb_log values (4);",
            "SET ANSI_NULLS, QUOTED_IDENTIFIER ON SET LOCK_TIMEOUT -1 SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED\n"
                    + "INSERT INTO sb_log VALUES (5)",
            "/* header */ SET NOCOUNT ON; -- why\nINSERT INTO sb_log VALUES (6)",
            "SET NOCOUNT ON; INSERT INTO sb_log VALUES (7); SET NOCOUNT OFF;",
            "SET NOCOUNT ON; EXEC sb_add 8",
            // words that only look like transaction control
            "SET NOCOUNT ON; INSERT INTO sb_log SELECT 9 WHERE 'IF @@TRANCOUNT > 0 COMMIT TRAN' <> ''",
            "sp_executesql N'SET NOCOUNT ON; INSERT INTO sb_log VALUES (10)'",
        };
        try (Connection c = connect()) {
            List<Integer> expected = new ArrayList<>();
            for (int i = 0; i < batches.length; i++) {
                run(c, batches[i]);
                expected.add(i + 1);
                assertEquals(expected, committed(), batches[i]);
            }
        }
    }

    @Test
    void aQueryAfterASettingReturnsItsRows() throws Exception {
        try (Connection c = connect(); Statement st = c.createStatement()) {
            assertEquals(41, single(st.executeQuery("SET NOCOUNT ON; SELECT 41")));
            assertEquals(42, single(st.executeQuery("SET TRANSACTION ISOLATION LEVEL READ COMMITTED\nSELECT 42")));
        }
    }

    /** sp_executesql on the first execution, sp_prepexec and sp_execute afterwards. */
    @Test
    void preparedBatchesRunEveryTime() throws Exception {
        try (Connection c = connect()) {
            try (PreparedStatement ps = c.prepareStatement("SET NOCOUNT ON; INSERT INTO sb_log VALUES (?)")) {
                for (int i = 1; i <= 4; i++) {
                    ps.setInt(1, i);
                    ps.execute();
                    assertEquals(i, committed().size(), "execution " + i);
                }
            }
            // a bind value that belongs to the setting goes with it
            try (PreparedStatement ps = c.prepareStatement("SET CONTEXT_INFO ?; INSERT INTO sb_log VALUES (?)")) {
                for (int i = 5; i <= 7; i++) {
                    ps.setBytes(1, new byte[] {1, 2});
                    ps.setInt(2, i);
                    ps.execute();
                    assertEquals(i, committed().size(), "execution " + i);
                }
            }
            assertEquals(List.of(1, 2, 3, 4, 5, 6, 7), committed());
            try (PreparedStatement ps = c.prepareStatement("SET NOCOUNT ON; SELECT CAST(? AS int)")) {
                for (int i = 1; i <= 4; i++) {
                    ps.setInt(1, i);
                    assertEquals(i, single(ps.executeQuery()));
                }
            }
        }
    }

    @Test
    void settingsAloneAreStillAcknowledged() throws Exception {
        String[] batches = {
            "SET NOCOUNT ON",
            "SET NOCOUNT ON;",
            "SET TEXTSIZE 2147483647",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "SET ROWCOUNT 0",
            "SET ROWCOUNT 100",
            "SET FMTONLY ON",
            "SET FMTONLY OFF",
            "SET NOEXEC, PARSEONLY, FMTONLY OFF",
            "SET SHOWPLAN_XML OFF",
            "SET IDENTITY_INSERT dbo.[sb log] ON",
            // what pymssql, SSMS and tedious send on connecting
            "SET ARITHABORT ON;SET CONCAT_NULL_YIELDS_NULL ON;SET ANSI_NULLS ON;SET ANSI_NULL_DFLT_ON ON;"
                    + "SET ANSI_PADDING ON;SET ANSI_WARNINGS ON;SET CURSOR_CLOSE_ON_COMMIT ON;"
                    + "SET QUOTED_IDENTIFIER ON;SET TEXTSIZE 2147483647;",
            "SET ROWCOUNT 0 SET TEXTSIZE 2147483647 SET NOCOUNT OFF SET CONCAT_NULL_YIELDS_NULL ON SET ARITHABORT ON "
                    + "SET LOCK_TIMEOUT -1 SET QUERY_GOVERNOR_COST_LIMIT 0 SET DEADLOCK_PRIORITY NORMAL "
                    + "SET TRANSACTION ISOLATION LEVEL READ COMMITTED SET CURSOR_CLOSE_ON_COMMIT OFF "
                    + "SET IMPLICIT_TRANSACTIONS OFF SET NOEXEC, PARSEONLY, FMTONLY OFF",
            "set ansi_nulls on\nset ansi_null_dflt_on on\nset datefirst 7\nset dateformat mdy\n"
                    + "set implicit_transactions off\nset language us_english\nset numeric_roundabort off\n"
                    + "set textsize 2147483647\nset transaction isolation level read committed\nset xact_abort off",
        };
        try (Connection c = connect()) {
            for (String batch : batches) {
                run(c, batch);
            }
            try (PreparedStatement ps = c.prepareStatement("SET NOCOUNT ON")) {
                for (int i = 0; i < 4; i++) {
                    ps.execute();
                }
            }
            try (Statement st = c.createStatement()) {
                assertEquals(1, single(st.executeQuery("SELECT 1")), "the session is still in step");
            }
        }
    }

    @Test
    void whatCannotBeRunIsRefusedAndNothingOfItRuns() throws Exception {
        // batch, and what the error has to mention
        String[][] refused = {
            {"SET ROWCOUNT 1; INSERT INTO sb_log VALUES (1)", "ROWCOUNT"},
            {"SET NOEXEC ON; INSERT INTO sb_log VALUES (1)", "NOEXEC"},
            {"SET PARSEONLY ON", "PARSEONLY"},
            {"SET SHOWPLAN_XML ON", "SHOWPLAN_XML"},
            {"SET FMTONLY ON; INSERT INTO sb_log VALUES (1)", "FMTONLY"},
            {"SET NOCOUNT ON; INSERT INTO sb_log VALUES (1); SET ROWCOUNT 1", "ROWCOUNT"},
            {"SET @n = 1; INSERT INTO sb_log VALUES (1)", "@n"},
            {"SET search_path = public; INSERT INTO sb_log VALUES (1)", "search_path"},
            {"SET NOCOUNT ON; BEGIN TRAN; INSERT INTO sb_log VALUES (1); COMMIT TRAN", "transaction"},
            {"SET XACT_ABORT ON BEGIN TRANSACTION INSERT INTO sb_log VALUES (1) COMMIT", "transaction"},
            {"SET IMPLICIT_TRANSACTIONS OFF; INSERT INTO sb_log VALUES (1); COMMIT TRAN", "transaction"},
            {"SET NOCOUNT ON; INSERT INTO sb_log VALUES (1); SET IMPLICIT_TRANSACTIONS ON", "IMPLICIT_TRANSACTIONS"},
            // what is left goes through the firewall like any batch
            {"SET NOCOUNT ON; INSERT INTO sb_log VALUES (1); SELECT 1", "stacked query"},
            // Postgres refuses these: the whole batch fails, the first INSERT included
            {"SET NOCOUNT ON; INSERT INTO sb_log VALUES (1); DECLARE @x int", ""},
            {"SET NOCOUNT ON; INSERT INTO sb_log VALUES (1) SET NOCOUNT OFF", ""},
        };
        try (Connection c = connect()) {
            for (String[] batch : refused) {
                SQLException e = assertThrows(SQLException.class, () -> run(c, batch[0]), batch[0]);
                assertTrue(e.getMessage().contains(batch[1]), batch[0] + " -> " + e.getMessage());
                assertEquals(List.of(), committed(), batch[0]);
            }
            // the same over RPC, on every execution
            try (PreparedStatement ps = c.prepareStatement("SET ROWCOUNT 1; INSERT INTO sb_log VALUES (?)")) {
                for (int i = 0; i < 3; i++) {
                    ps.setInt(1, 1);
                    SQLException e = assertThrows(SQLException.class, ps::execute);
                    assertTrue(e.getMessage().contains("ROWCOUNT"), e.getMessage());
                }
            }
            assertEquals(List.of(), committed());
            try (Statement st = c.createStatement()) {
                assertEquals(1, single(st.executeQuery("SELECT 1")), "the session is still in step");
            }
        }
    }

    @Test
    void fmtOnlyDescribesWithoutRunning() throws Exception {
        try (Connection c = direct()) {
            run(c, "INSERT INTO sb_log VALUES (5)");
        }
        String[] probes = {
            "SET FMTONLY ON SELECT n FROM sb_log",
            "SET FMTONLY ON SELECT n FROM sb_log; SET FMTONLY OFF",
            "SET FMTONLY ON; SELECT n FROM sb_log; SET FMTONLY OFF;",
            "SET NOCOUNT ON SET FMTONLY ON SELECT n FROM sb_log SET FMTONLY OFF",
        };
        try (Connection c = connect(); Statement st = c.createStatement()) {
            for (String probe : probes) {
                try (ResultSet rs = st.executeQuery(probe)) {
                    assertEquals("n", rs.getMetaData().getColumnName(1), probe);
                    assertTrue(!rs.next(), probe + ": no rows");
                }
            }
        }
    }

    @Test
    void implicitTransactionsSwitchedInTheSameBatch() throws Exception {
        try (Connection c = connect()) {
            run(c, "SET IMPLICIT_TRANSACTIONS ON; INSERT INTO sb_log VALUES (1)");
            assertEquals(List.of(), committed(), "held in the implicit transaction");
            run(c, "IF @@TRANCOUNT > 0 ROLLBACK TRAN");
            assertEquals(List.of(), committed());
            run(c, "SET NOCOUNT ON; INSERT INTO sb_log VALUES (2)");
            run(c, "SET NOCOUNT ON; COMMIT TRAN");
            assertEquals(List.of(2), committed(), "the mode is still on, and the commit counts");
            run(c, "INSERT INTO sb_log VALUES (3)");
            // mssql-jdbc's own setAutoCommit(true)
            run(c, "set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN");
            assertEquals(List.of(2, 3), committed());
            run(c, "INSERT INTO sb_log VALUES (4)");
            assertEquals(List.of(2, 3, 4), committed(), "autocommit again");
        }
    }

    @Test
    void settingsAndTransactionStatementsAloneRunStepByStep() throws Exception {
        try (Connection c = connect()) {
            run(c, "SET NOCOUNT ON; IF @@TRANCOUNT > 0 ROLLBACK BEGIN TRAN");
            run(c, "INSERT INTO sb_log VALUES (1)");
            assertEquals(List.of(), committed(), "the BEGIN TRAN ran");
            run(c, "SET XACT_ABORT ON; COMMIT TRAN; BEGIN TRAN");
            assertEquals(List.of(1), committed());
            run(c, "INSERT INTO sb_log VALUES (2)");
            run(c, "SET NOCOUNT ON; COMMIT TRAN; SET IMPLICIT_TRANSACTIONS ON");
            assertEquals(List.of(1, 2), committed());
            run(c, "INSERT INTO sb_log VALUES (3)");
            assertEquals(List.of(1, 2), committed(), "the mode switch after the COMMIT ran");
            run(c, "SET NOCOUNT ON; ROLLBACK; SET IMPLICIT_TRANSACTIONS OFF");
            run(c, "INSERT INTO sb_log VALUES (4)");
            assertEquals(List.of(1, 2, 4), committed());
            SQLException e = assertThrows(SQLException.class,
                    () -> run(c, "SET NOCOUNT ON BEGIN TRAN SET NOEXEC ON COMMIT TRAN"));
            assertEquals(50000, e.getErrorCode(), e.getMessage());
            run(c, "INSERT INTO sb_log VALUES (5)");
            assertEquals(List.of(1, 2, 4, 5), committed(), "its BEGIN TRAN did not run either");
        }
    }

    /** Otherwise the client, told that nothing ran, would go on in a transaction it does not know of. */
    @Test
    void aRefusedBatchLeavesImplicitTransactionsOff() throws Exception {
        try (Connection c = connect()) {
            assertThrows(SQLException.class,
                    () -> run(c, "SET IMPLICIT_TRANSACTIONS ON; INSERT INTO sb_log VALUES (1); SELECT 1"));
            run(c, "INSERT INTO sb_log VALUES (2)");
            assertEquals(List.of(2), committed(), "autocommit");
        }
    }

    @Test
    void theDriversOwnTransactionCallsStillWork() throws Exception {
        try (Connection c = connect()) {
            c.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            c.setAutoCommit(false);
            run(c, "SET NOCOUNT ON; INSERT INTO sb_log VALUES (1)");
            assertEquals(List.of(), committed());
            c.rollback();
            assertEquals(List.of(), committed(), "ROLLBACK undoes it");
            run(c, "SET NOCOUNT ON; INSERT INTO sb_log VALUES (2)");
            c.commit();
            assertEquals(List.of(2), committed());
            run(c, "INSERT INTO sb_log VALUES (3)");
            c.setAutoCommit(true);
            assertEquals(List.of(2, 3), committed());
        }
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.setMaxRows(1);
            st.setMaxFieldSize(10);
            assertEquals(1, single(st.executeQuery("SELECT 1")));
        }
    }

    @Test
    void useAfterASettingStillSwitchesDatabase() throws Exception {
        try (Connection c = connect()) {
            run(c, "SET NOCOUNT ON; USE " + pg.database());
            run(c, "SET NOCOUNT ON; INSERT INTO sb_log VALUES (1)");
            assertEquals(List.of(1), committed());
        }
    }
}
