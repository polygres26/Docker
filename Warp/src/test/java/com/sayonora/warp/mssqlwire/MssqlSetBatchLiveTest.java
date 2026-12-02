package com.sayonora.warp.mssqlwire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.microsoft.sqlserver.jdbc.SQLServerBulkCopy;
import com.microsoft.sqlserver.jdbc.SQLServerConnectionPoolDataSource;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import javax.sql.PooledConnection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/**
 * A batch that begins with {@code SET} through the real SQL Server JDBC driver on mssqlwire (translated mode) against a
 * real Postgres. Warp acknowledged any such batch as a success without running it, so
 * {@code SET NOCOUNT ON; INSERT ...} reported success and wrote nothing. Only a batch made up entirely of settings may
 * be answered that way; everything else in it must run, or the client must be told why it did not. {@code SET ROWCOUNT}
 * and {@code SET FMTONLY} sent on their own were acknowledged and forgotten, so what came after ran unlimited, or for
 * real: they must hold for the session.
 */
class MssqlSetBatchLiveTest {

    private static RealPostgres pg;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        pg = RealPostgres.start();
        try (Connection c = direct()) {
            run(c, "CREATE TABLE sb_log (n int)");
            run(c, "CREATE TABLE sb_bulk (name varchar(50))");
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
            run(c, "DELETE FROM sb_bulk");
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

    private static final String ALL_QUERY = "SELECT n FROM sb_log ORDER BY n";
    private static final List<Integer> SEEDED = List.of(1, 2, 3, 4, 5);

    private static void seed() throws SQLException {
        try (Connection c = direct()) {
            run(c, "INSERT INTO sb_log SELECT generate_series(1, 5)");
        }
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

    private static void describes(ResultSet rs, String what) throws SQLException {
        try (rs) {
            assertEquals("n", rs.getMetaData().getColumnName(1), what);
            assertTrue(!rs.next(), what + ": no rows");
        }
    }

    /** {@code action} fails with an error naming {@code setting}, and the table is as it was seeded. */
    private static void refused(String what, String setting, Executable action) throws SQLException {
        SQLException e = assertThrows(SQLException.class, action, what);
        assertTrue(e.getMessage().contains(setting), what + " -> " + e.getMessage());
        assertEquals(SEEDED, committed(), what);
        try (Connection c = direct(); Statement st = c.createStatement()) {
            assertEquals(0, single(st.executeQuery("SELECT count(*) FROM pg_tables WHERE tablename = 'sb_copy'")), what);
        }
    }

    /** One row into {@code sb_bulk} over the bulk copy protocol. */
    private static void bulkCopyIn(Connection c) throws SQLException {
        try (Connection source = direct();
                Statement st = source.createStatement();
                ResultSet rs = st.executeQuery("SELECT CAST('bulk' AS varchar(50)) AS name");
                SQLServerBulkCopy bulk = new SQLServerBulkCopy(c)) {
            bulk.setDestinationTableName("sb_bulk");
            bulk.writeToServer(rs);
        }
    }

    private static int bulkRows() throws SQLException {
        try (Connection c = direct(); Statement st = c.createStatement()) {
            return single(st.executeQuery("SELECT count(*) FROM sb_bulk"));
        }
    }

    @Test
    void aRowLimitSetOnItsOwnCapsTheQueriesAfterIt() throws Exception {
        seed();
        try (Connection c = connect(); Statement st = c.createStatement()) {
            run(c, "SET ROWCOUNT 2");
            assertEquals(List.of(1, 2), rows(st.executeQuery(ALL_QUERY)));
            assertEquals(List.of(1, 2), rows(st.executeQuery("SET NOCOUNT ON; " + ALL_QUERY + ";")));
            assertEquals(List.of(1, 2), rows(st.executeQuery("sp_executesql N'" + ALL_QUERY + "'")));
            // sp_executesql, then sp_prepexec and sp_execute
            try (PreparedStatement ps = c.prepareStatement("SELECT n FROM sb_log WHERE n > ? ORDER BY n")) {
                for (int i = 0; i < 4; i++) {
                    ps.setInt(1, 1);
                    assertEquals(List.of(2, 3), rows(ps.executeQuery()), "execution " + i);
                }
            }
            run(c, "SET ROWCOUNT 0");
            assertEquals(SEEDED, rows(st.executeQuery(ALL_QUERY)));
            // a batch may lift the limit ahead of what it runs, or after it
            run(c, "SET ROWCOUNT 3");
            assertEquals(SEEDED, rows(st.executeQuery("SET ROWCOUNT 0 " + ALL_QUERY)));
            run(c, "SET ROWCOUNT 3");
            assertEquals(List.of(1, 2, 3), rows(st.executeQuery("SET NOCOUNT ON; " + ALL_QUERY + "; SET ROWCOUNT 0")));
            assertEquals(SEEDED, rows(st.executeQuery(ALL_QUERY)));
        }
    }

    /** mssql-jdbc sends {@code SET ROWCOUNT n} on its own whenever the next statement's limit differs. */
    @Test
    void setMaxRowsLimitsQueries() throws Exception {
        seed();
        try (Connection c = connect(); Statement two = c.createStatement(); Statement unlimited = c.createStatement()) {
            two.setMaxRows(2);
            assertEquals(List.of(1, 2), rows(two.executeQuery(ALL_QUERY)));
            assertEquals(SEEDED, rows(unlimited.executeQuery(ALL_QUERY)));
            try (PreparedStatement ps = c.prepareStatement(ALL_QUERY)) {
                ps.setMaxRows(3);
                for (int i = 0; i < 4; i++) {
                    assertEquals(List.of(1, 2, 3), rows(ps.executeQuery()), "execution " + i);
                }
            }
            // commit and autocommit are not statements a limit touches
            c.setAutoCommit(false);
            assertEquals(List.of(1, 2), rows(two.executeQuery(ALL_QUERY)));
            c.commit();
            c.setAutoCommit(true);
            // executeUpdate drops the limit first, and so does bulk copy's own look at the table
            assertEquals(5, two.executeUpdate("UPDATE sb_log SET n = n"));
            assertEquals(List.of(1, 2), rows(two.executeQuery(ALL_QUERY)));
            bulkCopyIn(c);
            assertEquals(1, bulkRows());
        }
    }

    @Test
    void underARowLimitNothingButAQueryRuns() throws Exception {
        seed();
        try (Connection c = connect(); Statement st = c.createStatement()) {
            run(c, "SET ROWCOUNT 1000");
            for (String sql : new String[] {"DELETE FROM sb_log", "UPDATE sb_log SET n = 0",
                    "INSERT INTO sb_log VALUES (9)", "SELECT n INTO sb_copy FROM sb_log",
                    "WITH x AS (SELECT 1 AS a) DELETE FROM sb_log", "SET NOCOUNT ON; DELETE FROM sb_log",
                    "sp_executesql N'DELETE FROM sb_log'", "EXEC sb_add 9", "SELECT 1 EXEC sb_add 9",
                    "BEGIN TRAN DELETE FROM sb_log COMMIT TRAN", "TRUNCATE TABLE sb_log"}) {
                refused(sql, "ROWCOUNT", () -> st.executeUpdate(sql));
            }
            try (PreparedStatement ps = c.prepareStatement("DELETE FROM sb_log WHERE n > ?")) {
                for (int i = 0; i < 3; i++) {
                    ps.setInt(1, 0);
                    refused("prepared DELETE " + i, "ROWCOUNT", ps::executeUpdate);
                }
            }
            try (CallableStatement cs = c.prepareCall("{call sb_add(?)}")) {
                cs.setInt(1, 9);
                refused("procedure call", "ROWCOUNT", cs::execute);
            }
            refused("bulk copy", "ROWCOUNT", () -> bulkCopyIn(c));
            assertEquals(0, bulkRows());
            // transactions are not limited
            run(c, "BEGIN TRAN");
            run(c, "ROLLBACK TRAN");
            c.setAutoCommit(false);
            c.commit();
            c.setAutoCommit(true);
            run(c, "SET ROWCOUNT 0");
            assertEquals(5, st.executeUpdate("DELETE FROM sb_log"), "the limit is off again");
        }
        seed();
        // execute(), unlike executeUpdate(), keeps the statement's limit
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.setMaxRows(1);
            refused("execute with setMaxRows", "ROWCOUNT", () -> st.execute("DELETE FROM sb_log"));
        }
    }

    @Test
    void fmtOnlySetOnItsOwnDescribesUntilItIsSwitchedOff() throws Exception {
        seed();
        try (Connection c = connect(); Statement st = c.createStatement()) {
            run(c, "SET FMTONLY ON");
            for (String query : new String[] {"SELECT n FROM sb_log", ALL_QUERY + ";",
                    "SET NOCOUNT ON; SELECT n FROM sb_log", "SELECT sb_add(9) AS n", "SELECT n FROM sb_add(9) AS f(n)"}) {
                describes(st.executeQuery(query), query);
                assertEquals(SEEDED, committed(), query);
            }
            try (PreparedStatement ps = c.prepareStatement("SELECT n FROM sb_log WHERE n > ?")) {
                for (int i = 0; i < 4; i++) {
                    ps.setInt(1, 0);
                    describes(ps.executeQuery(), "execution " + i);
                }
            }
            for (String sql : new String[] {"INSERT INTO sb_log VALUES (9)", "DELETE FROM sb_log",
                    "SET NOCOUNT ON; DELETE FROM sb_log", "sp_executesql N'INSERT INTO sb_log VALUES (9)'",
                    "EXEC sb_add 9", "SELECT n INTO sb_copy FROM sb_log", "BEGIN TRAN",
                    "IF @@TRANCOUNT > 0 COMMIT TRAN"}) {
                refused(sql, "FMTONLY", () -> st.executeUpdate(sql));
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO sb_log VALUES (?)")) {
                for (int i = 0; i < 3; i++) {
                    ps.setInt(1, 9);
                    refused("prepared INSERT " + i, "FMTONLY", ps::executeUpdate);
                }
            }
            try (CallableStatement cs = c.prepareCall("{call sb_add(?)}")) {
                cs.setInt(1, 9);
                refused("procedure call", "FMTONLY", cs::execute);
            }
            refused("bulk copy", "FMTONLY", () -> bulkCopyIn(c));
            assertEquals(0, bulkRows());
            run(c, "SET FMTONLY OFF");
            assertEquals(SEEDED, rows(st.executeQuery(ALL_QUERY)));
            // left on by a batch that also asked for a description, until a batch switches it off ahead of its query
            describes(st.executeQuery("SET FMTONLY ON SELECT n FROM sb_log"), "same batch");
            refused("after the batch", "FMTONLY", () -> st.executeUpdate("DELETE FROM sb_log"));
            assertEquals(SEEDED, rows(st.executeQuery("SET FMTONLY OFF " + ALL_QUERY)));
            assertEquals(1, st.executeUpdate("INSERT INTO sb_log VALUES (6)"));
        }
    }

    /** SQL Server restores a setting when the dynamic SQL that made it returns. */
    @Test
    void aSettingMadeInDynamicSqlEndsWithIt() throws Exception {
        seed();
        try (Connection c = connect(); Statement st = c.createStatement()) {
            for (String setting : new String[] {"SET ROWCOUNT 1", "SET FMTONLY ON"}) {
                try (PreparedStatement ps = c.prepareStatement(setting)) {
                    for (int i = 0; i < 3; i++) {
                        ps.execute();
                    }
                }
                run(c, "sp_executesql N'" + setting + "'");
                assertEquals(SEEDED, rows(st.executeQuery(ALL_QUERY)), setting);
            }
            run(c, "SET ROWCOUNT 2");
            run(c, "sp_executesql N'SET ROWCOUNT 0'");
            assertEquals(List.of(1, 2), rows(st.executeQuery(ALL_QUERY)), "the session's own limit stays");
        }
    }

    /** A pool hands a connection out again with TDS's reset flag, and the driver then takes the limit to be gone. */
    @Test
    void aReusedPooledConnectionStartsWithoutThem() throws Exception {
        seed();
        SQLServerConnectionPoolDataSource source = new SQLServerConnectionPoolDataSource();
        source.setURL("jdbc:sqlserver://localhost:" + warp.port("mssqlwire")
                + ";encrypt=false;trustServerCertificate=true;databaseName=" + pg.database());
        PooledConnection pooled = source.getPooledConnection(pg.username(), pg.password());
        try {
            try (Connection c = pooled.getConnection(); Statement st = c.createStatement()) {
                st.setMaxRows(1);
                assertEquals(List.of(1), rows(st.executeQuery(ALL_QUERY)));
            }
            try (Connection c = pooled.getConnection(); Statement st = c.createStatement()) {
                assertEquals(SEEDED, rows(st.executeQuery(ALL_QUERY)));
                run(c, "SET FMTONLY ON");
            }
            try (Connection c = pooled.getConnection(); Statement st = c.createStatement()) {
                assertEquals(1, st.executeUpdate("INSERT INTO sb_log VALUES (6)"));
                assertEquals(List.of(1, 2, 3, 4, 5, 6), committed());
            }
        } finally {
            pooled.close();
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
