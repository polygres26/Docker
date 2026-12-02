package com.sayonora.warp.mssqlwire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * T-SQL batches with transaction statements, through mssqlwire (translated onto Postgres), driven by the real
 * mssql-jdbc driver. Regression for silent data loss: a batch such as {@code BEGIN TRAN INSERT ... COMMIT TRAN} was
 * taken for its transaction effect only and never sent to the backend, of {@code ROLLBACK BEGIN TRAN} only the rollback
 * happened, and an inner {@code COMMIT TRAN} committed the whole of a nested transaction. A batch of transaction
 * statements alone runs in order; one that mixes them with other statements is refused whole. Expected rows are SQL
 * Server's.
 */
class MssqlTransactionBatchIntegrationTest {

    private static final int WARP_REFUSAL = 50000;

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .start();
    }

    @AfterAll
    static void stop() {
        if (warp != null) {
            warp.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    private static Connection throughWarp() throws SQLException {
        return DriverManager.getConnection("jdbc:sqlserver://localhost:" + warp.port("mssqlwire") + ";encrypt=false;"
                + "user=" + postgres.username() + ";password=" + postgres.password() + ";");
    }

    private static Connection direct() throws SQLException {
        return DriverManager.getConnection(postgres.jdbcUrl(), postgres.username(), postgres.password());
    }

    private static String table(String name) throws SQLException {
        try (Connection c = direct(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE " + name + " (id INTEGER PRIMARY KEY)");
        }
        return name;
    }

    private static List<Integer> committed(String table) throws SQLException {
        try (Connection c = direct(); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
            List<Integer> ids = new ArrayList<>();
            while (rs.next()) {
                ids.add(rs.getInt(1));
            }
            return ids;
        }
    }

    private static String insert(String table, int id) {
        return "INSERT INTO " + table + " (id) VALUES (" + id + ")";
    }

    private static void assertRefused(Statement s, String sql) {
        SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
        assertEquals(WARP_REFUSAL, e.getErrorCode(), sql + ": " + e.getMessage());
    }

    @Test
    void aBatchThatMixesTransactionStatementsWithOthersIsRefusedAndRunsNothing() throws Exception {
        String t = table("ms_batch");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            for (String sql : List.of(
                    "BEGIN TRAN " + insert(t, 1) + " COMMIT TRAN",
                    "BEGIN TRANSACTION;\n" + insert(t, 2) + ";\nCOMMIT TRANSACTION;",
                    "BEGIN TRAN " + insert(t, 3),
                    insert(t, 4) + " COMMIT",
                    insert(t, 5) + "; COMMIT;",
                    "SET XACT_ABORT ON; BEGIN TRAN; " + insert(t, 6) + "; COMMIT TRAN",
                    "BEGIN TRY BEGIN TRAN " + insert(t, 7) + " COMMIT TRAN END TRY BEGIN CATCH ROLLBACK TRAN END CATCH",
                    "IF @@TRANCOUNT = 0 BEGIN BEGIN TRAN " + insert(t, 8) + " COMMIT END",
                    "IF @@TRANCOUNT > 0 " + insert(t, 9))) {
                assertRefused(s, sql);
                assertEquals(List.of(), committed(t), sql);
            }
            s.executeUpdate(insert(t, 100)); // the session is still in autocommit
            assertEquals(List.of(100), committed(t));
        }
    }

    @Test
    void aStatementAfterSwitchingImplicitTransactionsOnRunsInATransaction() throws Exception {
        String t = table("ms_batch_implicit_switch");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("SET IMPLICIT_TRANSACTIONS ON " + insert(t, 1));
            assertEquals(List.of(), committed(t));
            s.execute("ROLLBACK");
            s.execute(insert(t, 2)); // the mode is still on
            s.execute("COMMIT");
        }
        assertEquals(List.of(2), committed(t));
    }

    @Test
    void aParameterizedMixedBatchIsRefusedAndRunsNothing() throws Exception {
        String t = table("ms_batch_params");
        try (Connection c = throughWarp();
                PreparedStatement ps = c.prepareStatement("BEGIN TRAN INSERT INTO " + t + " (id) VALUES (?) COMMIT TRAN")) {
            for (int i = 1; i <= 3; i++) {
                ps.setInt(1, i);
                SQLException e = assertThrows(SQLException.class, ps::execute);
                assertEquals(WARP_REFUSAL, e.getErrorCode(), e.getMessage());
            }
        }
        assertEquals(List.of(), committed(t));
    }

    @Test
    void insideATransactionAMixedBatchLeavesItAsItWas() throws Exception {
        String t = table("ms_batch_open");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.executeUpdate(insert(t, 1));
            assertRefused(s, "COMMIT TRAN " + insert(t, 2));
            assertRefused(s, "ROLLBACK; " + insert(t, 3));
            assertRefused(s, insert(t, 4) + "; COMMIT");
            assertEquals(List.of(), committed(t));
            c.commit();
        }
        assertEquals(List.of(1), committed(t));
    }

    @Test
    void everyStatementOfABatchOfTransactionStatementsRuns() throws Exception {
        String t = table("ms_sequence");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            // the rollback finds nothing, the BEGIN must still happen
            s.execute("IF @@TRANCOUNT > 0 ROLLBACK BEGIN TRANSACTION");
            s.executeUpdate(insert(t, 1));
            assertEquals(List.of(), committed(t));
            // commit, then begin the next one
            s.execute("IF @@TRANCOUNT > 0 COMMIT TRAN BEGIN TRAN");
            assertEquals(List.of(1), committed(t));
            s.executeUpdate(insert(t, 2));
            s.execute("ROLLBACK TRAN; BEGIN TRAN;");
            s.executeUpdate(insert(t, 3));
            assertEquals(List.of(1), committed(t));
            s.execute("SET NOCOUNT ON; IF (@@TRANCOUNT > 0) BEGIN COMMIT TRAN END");
            assertEquals(List.of(1, 3), committed(t));
            s.execute("BEGIN TRAN; COMMIT TRAN");
            s.executeUpdate(insert(t, 4)); // back in autocommit
            assertEquals(List.of(1, 3, 4), committed(t));
        }
    }

    @Test
    void anInnerCommitDoesNotCommitANestedTransaction() throws Exception {
        String t = table("ms_nested");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRAN");
            s.executeUpdate(insert(t, 1));
            s.execute("BEGIN TRAN");
            s.executeUpdate(insert(t, 2));
            s.execute("COMMIT TRAN");
            assertEquals(List.of(), committed(t), "an inner COMMIT commits nothing");
            s.execute("ROLLBACK TRAN"); // rolls back every level
            assertEquals(List.of(), committed(t));

            s.execute("BEGIN TRAN BEGIN TRAN");
            s.executeUpdate(insert(t, 3));
            s.execute("IF @@TRANCOUNT > 0 COMMIT TRAN");
            assertEquals(List.of(), committed(t));
            s.execute("COMMIT TRAN");
            assertEquals(List.of(3), committed(t));

            s.execute("BEGIN TRAN outer_tran");
            s.execute("BEGIN TRAN");
            s.executeUpdate(insert(t, 4));
            s.execute("ROLLBACK TRAN outer_tran");
            s.executeUpdate(insert(t, 5)); // no level is left
            assertEquals(List.of(3, 5), committed(t));
        }
    }

    @Test
    void beginTranUnderImplicitTransactionsCountsTwoLevels() throws Exception {
        String t = table("ms_implicit");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.execute("BEGIN TRAN");
            s.executeUpdate(insert(t, 1));
            s.execute("COMMIT TRAN");
            assertEquals(List.of(), committed(t), "SQL Server's @@TRANCOUNT is still 1 here");
            c.commit();
            assertEquals(List.of(1), committed(t));

            s.executeUpdate(insert(t, 2));
            s.execute("BEGIN TRAN");
            c.commit();
            assertEquals(List.of(1), committed(t));
            c.commit();
            assertEquals(List.of(1, 2), committed(t));

            // setSavepoint's own batch must leave exactly one level
            Savepoint sp = c.setSavepoint("first");
            s.executeUpdate(insert(t, 3));
            c.rollback(sp);
            s.executeUpdate(insert(t, 4));
            c.commit();
            assertEquals(List.of(1, 2, 4), committed(t));

            s.executeUpdate(insert(t, 5));
            c.setAutoCommit(true);
            assertEquals(List.of(1, 2, 4, 5), committed(t));
        }
    }

    @Test
    void aDriversLoginBatchOfSessionOptionsIsAccepted() throws Exception {
        String t = table("ms_login");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            // part of what Node's tedious sends on connecting
            s.execute("set ansi_nulls on\nset datefirst 7\nset dateformat mdy\nset implicit_transactions off\n"
                    + "set language us_english\nset textsize 2147483647\nset transaction isolation level read committed");
            s.executeUpdate(insert(t, 1));
        }
        assertEquals(List.of(1), committed(t));
    }

    @Test
    void blocksAndCaseExpressionsWithoutTransactionStatementsAreNotRefused() throws Exception {
        String t = table("ms_plain");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.executeUpdate("INSERT INTO " + t + " (id) VALUES (CASE WHEN 1 = 1 THEN 1 END)");
            s.executeUpdate("INSERT INTO " + t + " (id) SELECT 2 WHERE 'BEGIN TRAN; COMMIT' <> '' -- ROLLBACK");
        }
        assertEquals(List.of(1, 2), committed(t));
    }
}
