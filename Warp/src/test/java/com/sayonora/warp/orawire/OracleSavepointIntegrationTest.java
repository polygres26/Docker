package com.sayonora.warp.orawire;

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
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Savepoints through orawire (translated onto Postgres), driven by the real Oracle JDBC thin driver.
 * Expected rows and errors are Oracle's: a statement that fails is undone on its own and the
 * transaction (savepoints included) goes on, and rolling back to a savepoint that does not exist is
 * ORA-01086 and changes nothing.
 */
class OracleSavepointIntegrationTest {

    private static final int ORA_NO_SUCH_SAVEPOINT = 1086;

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("orawire", "WARP_ORAWIRE_PORT")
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
        Connection c = DriverManager.getConnection("jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything",
                postgres.username(), postgres.password());
        c.setAutoCommit(false);
        return c;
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

    private static void insert(Statement s, String table, int id) throws SQLException {
        s.executeUpdate("INSERT INTO " + table + " (id) VALUES (" + id + ")");
    }

    private static void assertNoSuchSavepoint(Statement s, String sql) {
        SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
        assertEquals(ORA_NO_SUCH_SAVEPOINT, e.getErrorCode(), e.getMessage());
    }

    @Test
    void jdbcRollbackToSavepointKeepsTheEarlierWorkAndStaysInTheTransaction() throws Exception {
        String t = table("ora_sp_jdbc");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            insert(s, t, 1);
            Savepoint sp = c.setSavepoint();
            insert(s, t, 2);
            c.rollback(sp);
            insert(s, t, 3);
            assertEquals(List.of(), committed(t), "nothing may be committed before COMMIT");
            c.commit();
        }
        assertEquals(List.of(1, 3), committed(t));
    }

    @Test
    void everySpellingOfTheSavepointStatementsWorks() throws Exception {
        String t = table("ora_sp_spellings");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("SAVEPOINT start_here"); // first statement of the transaction
            insert(s, t, 1);
            s.execute("ROLLBACK TO START_HERE");
            insert(s, t, 2);
            s.execute("savepoint \"Mixed\"");
            insert(s, t, 3);
            s.execute("rollback work to savepoint \"Mixed\"");
            assertNoSuchSavepoint(s, "ROLLBACK TO SAVEPOINT mixed");
            insert(s, t, 4);
            s.execute("/* undo */ ROLLBACK TO SAVEPOINT start_here");
            assertNoSuchSavepoint(s, "ROLLBACK TO SAVEPOINT \"Mixed\""); // established after start_here
            insert(s, t, 5);
            c.commit();
            assertNoSuchSavepoint(s, "ROLLBACK TO SAVEPOINT start_here"); // gone with the transaction
        }
        assertEquals(List.of(5), committed(t));
    }

    @Test
    void aMissingSavepointLeavesTheTransactionAlone() throws Exception {
        String t = table("ora_sp_missing");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            insert(s, t, 1);
            assertNoSuchSavepoint(s, "ROLLBACK TO SAVEPOINT nope");
            insert(s, t, 2);
            c.commit();
        }
        assertEquals(List.of(1, 2), committed(t));
    }

    @Test
    void aFailedStatementCanBeRolledBackToASavepoint() throws Exception {
        String t = table("ora_sp_recover");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            insert(s, t, 1);
            Savepoint sp = c.setSavepoint("before_duplicate");
            insert(s, t, 2);
            assertThrows(SQLException.class, () -> insert(s, t, 1));
            c.rollback(sp);
            insert(s, t, 3);
            c.commit();
        }
        assertEquals(List.of(1, 3), committed(t));
    }

    @Test
    void aFailedStatementUndoesOnlyItselfWhileASavepointIsOpen() throws Exception {
        String t = table("ora_sp_statement");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            insert(s, t, 1);
            c.setSavepoint("sp");
            insert(s, t, 2);
            assertThrows(SQLException.class, () -> insert(s, t, 1));
            assertThrows(SQLException.class, () -> s.executeQuery("SELECT 1 / 0 FROM dual"));
            insert(s, t, 3);
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + t + " (id) VALUES (?)")) {
                ps.setInt(1, 4);
                ps.executeUpdate();
                ps.setInt(1, 4);
                assertThrows(SQLException.class, ps::executeUpdate);
                ps.setInt(1, 5);
                ps.executeUpdate();
            }
            try (ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM " + t)) {
                assertTrue(rs.next());
                assertEquals(5, rs.getInt(1));
            }
            c.commit();
        }
        assertEquals(List.of(1, 2, 3, 4, 5), committed(t));
    }

    @Test
    void aFullRollbackForgetsTheSavepoints() throws Exception {
        String t = table("ora_sp_full");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            insert(s, t, 1);
            s.execute("SAVEPOINT a");
            insert(s, t, 2);
            c.rollback();
            insert(s, t, 3);
            assertNoSuchSavepoint(s, "ROLLBACK TO a");
            c.commit();
            s.execute("SAVEPOINT b");
            insert(s, t, 4);
            s.execute("ROLLBACK");
            assertNoSuchSavepoint(s, "ROLLBACK TO b");
            insert(s, t, 5);
            c.commit();
        }
        assertEquals(List.of(3, 5), committed(t));
    }
}
