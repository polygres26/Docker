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
 * Savepoints through mssqlwire (translated onto Postgres), driven by the real mssql-jdbc driver.
 * Regression for two silent data-loss bugs: {@code Connection.setSavepoint()} -- a batch that
 * happens to contain the word COMMIT -- committed the whole transaction, and {@code ROLLBACK TRAN
 * <savepoint>} rolled all of it back. Expected rows and error numbers are SQL Server's.
 */
class MssqlSavepointIntegrationTest {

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
            s.execute("CREATE TABLE " + name + " (id INTEGER PRIMARY KEY, note VARCHAR(60))");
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

    private static void insert(Statement s, String table, int id) throws SQLException {
        s.executeUpdate("INSERT INTO " + table + " (id) VALUES (" + id + ")");
    }

    private static void assertError(int number, Statement s, String sql) {
        SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
        assertEquals(number, e.getErrorCode(), e.getMessage());
    }

    @Test
    void jdbcRollbackToSavepointKeepsTheEarlierWorkAndStaysInTheTransaction() throws Exception {
        String t = table("ms_sp_jdbc");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            Savepoint sp = c.setSavepoint();
            insert(s, t, 2);
            c.rollback(sp);
            insert(s, t, 3);
            assertEquals(List.of(), committed(t), "neither setSavepoint nor rollback(savepoint) may commit");
            c.commit();
        }
        assertEquals(List.of(1, 3), committed(t));
    }

    @Test
    void jdbcSetSavepointDoesNotCommitSoAFullRollbackDiscardsEverything() throws Exception {
        String t = table("ms_sp_full");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            c.setSavepoint("first");
            insert(s, t, 2);
            c.rollback();
        }
        assertEquals(List.of(), committed(t));
    }

    @Test
    void jdbcSetSavepointBeforeAnyStatementAndReusedAfterCommit() throws Exception {
        String t = table("ms_sp_early");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            Savepoint early = c.setSavepoint("early");
            insert(s, t, 1);
            c.rollback(early);
            insert(s, t, 2);
            c.commit();
            Savepoint again = c.setSavepoint("early");
            insert(s, t, 3);
            c.rollback(again);
            c.commit();
        }
        assertEquals(List.of(2), committed(t));
    }

    @Test
    void saveTranAndRollbackTranOfASavepoint() throws Exception {
        String t = table("ms_sp_sql");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRAN");
            s.execute("SAVE TRAN s0"); // first statement of the transaction
            insert(s, t, 1);
            s.execute("ROLLBACK TRAN s0");
            insert(s, t, 2);
            s.execute("SAVE TRANSACTION [s one]");
            insert(s, t, 3);
            s.execute("ROLLBACK TRANSACTION [s one];");
            insert(s, t, 4);
            s.execute("ROLLBACK TRANSACTION [s one]"); // still there after being rolled back to
            insert(s, t, 5);
            s.execute("-- keep going\nsave tran s2");
            insert(s, t, 6);
            s.execute("IF @@TRANCOUNT > 0 ROLLBACK TRAN s2");
            s.execute("COMMIT TRAN");
        }
        assertEquals(List.of(2, 5), committed(t));
    }

    @Test
    void duplicateNamesRollBackToTheMostRecentAndNamesAreCaseSensitive() throws Exception {
        String t = table("ms_sp_dup");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRAN");
            insert(s, t, 1);
            s.execute("SAVE TRAN Point");
            insert(s, t, 2);
            s.execute("SAVE TRAN Point");
            insert(s, t, 3);
            s.execute("ROLLBACK TRAN Point");
            assertError(6401, s, "ROLLBACK TRAN point");
            insert(s, t, 4);
            s.execute("COMMIT TRAN");
        }
        assertEquals(List.of(1, 2, 4), committed(t));
    }

    @Test
    void rollingBackTheTransactionByItsNameRollsBackEverything() throws Exception {
        String t = table("ms_sp_named_txn");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRANSACTION outer_work");
            insert(s, t, 1);
            s.execute("SAVE TRAN inner_point");
            insert(s, t, 2);
            s.execute("ROLLBACK TRAN outer_work");
            insert(s, t, 3); // autocommit again
        }
        assertEquals(List.of(3), committed(t));
    }

    @Test
    void anUnknownNameAndASaveWithoutATransactionAreSqlServersOwnErrors() throws Exception {
        String t = table("ms_sp_errors");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            assertError(628, s, "SAVE TRAN orphan");
            s.execute("BEGIN TRAN");
            insert(s, t, 1);
            assertError(6401, s, "ROLLBACK TRAN nope");
            insert(s, t, 2);
            s.execute("COMMIT TRAN");
        }
        assertEquals(List.of(1, 2), committed(t));
    }

    @Test
    void rollbackToSavepointRecoversAFailedStatement() throws Exception {
        String t = table("ms_sp_recover");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            Savepoint sp = c.setSavepoint("before_duplicate");
            assertThrows(SQLException.class, () -> insert(s, t, 1));
            c.rollback(sp);
            insert(s, t, 3);
            c.commit();
        }
        assertEquals(List.of(1, 3), committed(t));
    }

    @Test
    void bareCommitAndRollbackEndTheTransaction() throws Exception {
        String t = table("ms_sp_bare");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRAN");
            insert(s, t, 1);
            s.execute("ROLLBACK");
            insert(s, t, 2); // autocommit again
            assertEquals(List.of(2), committed(t));
            s.execute("BEGIN TRAN");
            insert(s, t, 3);
            s.execute("COMMIT WORK");
            insert(s, t, 4);
        }
        assertEquals(List.of(2, 3, 4), committed(t));
    }

    @Test
    void textThatMerelyMentionsARollbackIsOrdinarySql() throws Exception {
        String t = table("ms_sp_text");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRAN");
            insert(s, t, 1);
            s.executeUpdate("INSERT INTO " + t + " (id, note) VALUES (2, 'ROLLBACK TRAN and SAVE TRAN x')");
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + t + " (id, note) VALUES (?, 'commit tran')")) {
                ps.setInt(1, 3);
                ps.executeUpdate();
            }
            s.execute("COMMIT TRAN");
        }
        assertEquals(List.of(1, 2, 3), committed(t));
    }

    @Test
    void aSavepointStatementMixedIntoALargerBatchIsRefusedRatherThanHalfRun() throws Exception {
        String t = table("ms_sp_mixed");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN TRAN");
            insert(s, t, 1);
            s.execute("SAVE TRAN s1");
            insert(s, t, 2);
            assertThrows(SQLException.class, () -> s.execute("ROLLBACK TRAN s1; INSERT INTO " + t + " (id) VALUES (3)"));
            assertThrows(SQLException.class, () -> s.execute("INSERT INTO " + t + " (id) VALUES (4) SAVE TRAN s2"));
            s.execute("ROLLBACK TRAN s1");
            s.execute("COMMIT TRAN");
        }
        assertEquals(List.of(1), committed(t));
    }
}
