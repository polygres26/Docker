package com.sayonora.warp.mywire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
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
 * Savepoints through mywire (translated onto Postgres), driven by the real MySQL Connector/J.
 * Regression for a silent data-loss bug: {@code ROLLBACK TO SAVEPOINT} was taken for a full
 * {@code ROLLBACK}. The expected rows and errors are MySQL's own savepoint semantics, which differ
 * from the Postgres backend's (names are case-insensitive, re-using a name moves it, a missing one
 * is error 1305 and leaves the transaction alone, SAVEPOINT in autocommit is accepted).
 */
class MySqlSavepointIntegrationTest {

    private static final int ER_SP_DOES_NOT_EXIST = 1305;

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("mywire", "WARP_MYWIRE_PORT")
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
        return DriverManager.getConnection("jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres"
                + "?useSSL=false&allowPublicKeyRetrieval=true", postgres.username(), postgres.password());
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
        assertEquals(ER_SP_DOES_NOT_EXIST, e.getErrorCode(), e.getMessage());
    }

    @Test
    void jdbcRollbackToSavepointKeepsTheEarlierWorkAndStaysInTheTransaction() throws Exception {
        String t = table("my_sp_jdbc");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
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
        String t = table("my_sp_spellings");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("START TRANSACTION");
            s.execute("SAVEPOINT Alpha"); // first statement of the transaction
            insert(s, t, 1);
            s.execute("ROLLBACK TO alpha");
            insert(s, t, 2);
            s.execute("SAVEPOINT `beta one`");
            insert(s, t, 3);
            s.execute("ROLLBACK WORK TO SAVEPOINT `BETA ONE`;");
            s.execute("RELEASE SAVEPOINT `beta one`");
            assertNoSuchSavepoint(s, "ROLLBACK TO SAVEPOINT `beta one`");
            insert(s, t, 4);
            s.execute("/* app */ ROLLBACK TO SAVEPOINT alpha # undo");
            insert(s, t, 5);
            s.execute("COMMIT");
            assertNoSuchSavepoint(s, "RELEASE SAVEPOINT alpha"); // gone with the transaction
        }
        assertEquals(List.of(5), committed(t));
    }

    @Test
    void nestedSavepointsReleaseEverythingEstablishedAfterThem() throws Exception {
        String t = table("my_sp_nested");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            s.execute("SAVEPOINT a");
            insert(s, t, 2);
            s.execute("SAVEPOINT b");
            insert(s, t, 3);
            s.execute("ROLLBACK TO a");
            assertNoSuchSavepoint(s, "ROLLBACK TO b");
            insert(s, t, 4);
            s.execute("SAVEPOINT b");
            s.execute("RELEASE SAVEPOINT a");
            assertNoSuchSavepoint(s, "ROLLBACK TO b");
            c.commit();
        }
        assertEquals(List.of(1, 4), committed(t));
    }

    @Test
    void aReusedNameMovesTheSavepoint() throws Exception {
        String t = table("my_sp_reuse");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.execute("SAVEPOINT a");
            insert(s, t, 1);
            s.execute("SAVEPOINT b");
            insert(s, t, 2);
            s.execute("SAVEPOINT a"); // the first "a" no longer exists
            insert(s, t, 3);
            s.execute("RELEASE SAVEPOINT a");
            assertNoSuchSavepoint(s, "ROLLBACK TO a");
            s.execute("ROLLBACK TO b"); // "b" survived the re-use of "a"
            c.commit();
        }
        assertEquals(List.of(1), committed(t));
    }

    @Test
    void aMissingSavepointLeavesTheTransactionAlone() throws Exception {
        String t = table("my_sp_missing");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            assertNoSuchSavepoint(s, "ROLLBACK TO SAVEPOINT nope");
            assertNoSuchSavepoint(s, "RELEASE SAVEPOINT nope");
            insert(s, t, 2);
            c.commit();
        }
        assertEquals(List.of(1, 2), committed(t));
    }

    @Test
    void rollbackToSavepointRecoversAFailedStatement() throws Exception {
        String t = table("my_sp_recover");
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
    void savepointInAutocommitModeIsAcceptedAndHoldsNothing() throws Exception {
        String t = table("my_sp_autocommit");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("SAVEPOINT a");
            insert(s, t, 1);
            assertNoSuchSavepoint(s, "ROLLBACK TO a");
            assertEquals(List.of(1), committed(t));
        }
    }

    @Test
    void commitAndRollbackAndChainStartTheNextTransaction() throws Exception {
        String t = table("my_sp_chain");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("START TRANSACTION");
            insert(s, t, 1);
            s.execute("COMMIT AND CHAIN");
            insert(s, t, 2);
            s.execute("ROLLBACK WORK AND CHAIN");
            insert(s, t, 3);
            s.execute("ROLLBACK");
            insert(s, t, 4); // autocommit again
            s.execute("BEGIN");
            insert(s, t, 5);
            s.execute("COMMIT AND NO CHAIN NO RELEASE");
            insert(s, t, 6);
        }
        assertEquals(List.of(1, 4, 5, 6), committed(t));
    }
}
