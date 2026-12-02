package com.sayonora.warp.pgwire;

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
 * Savepoints and COMMIT/ROLLBACK variants through pgwire against a real Postgres, driven by the real
 * pgjdbc driver. Regression for a silent data-loss bug: {@code ROLLBACK TO SAVEPOINT} was taken for a
 * full {@code ROLLBACK}, so the whole transaction was discarded and every later statement of the
 * client's "transaction" autocommitted. The expected rows in every test are what the same statements
 * leave behind on Postgres itself.
 */
class PgWireSavepointIntegrationTest {

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start(List.of("max_prepared_transactions=10"));
        try (Connection c = direct("postgres"); Statement s = c.createStatement()) {
            s.execute("CREATE DATABASE sp_second");
        }
        try (Connection c = direct("sp_second"); Statement s = c.createStatement()) {
            s.execute("CREATE SCHEMA shard_b");
            s.execute("CREATE TABLE shard_b.routed (id INTEGER PRIMARY KEY)");
        }
        String base = "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/";
        String credentials = "|" + postgres.username() + "|" + postgres.password();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_BACKENDS", "default=" + base + "postgres" + credentials + ";second=" + base + "sp_second" + credentials)
                .env("WARP_ROUTER_SCHEMA_RULES", "shard_b:second")
                .env("WARP_BACKEND_HEALTH_CHECK_SECONDS", "0")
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

    private static Connection direct(String database) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + database,
                postgres.username(), postgres.password());
    }

    private static Connection throughWarp() throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres",
                postgres.username(), postgres.password());
    }

    private static String table(String name) throws SQLException {
        try (Connection c = direct("postgres"); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE " + name + " (id INTEGER PRIMARY KEY)");
        }
        return name;
    }

    /** What is really committed, read straight from the backend. */
    private static List<Integer> committed(String database, String table) throws SQLException {
        try (Connection c = direct(database); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
            List<Integer> ids = new ArrayList<>();
            while (rs.next()) {
                ids.add(rs.getInt(1));
            }
            return ids;
        }
    }

    private static List<Integer> committed(String table) throws SQLException {
        return committed("postgres", table);
    }

    private static void insert(Statement s, String table, int id) throws SQLException {
        s.executeUpdate("INSERT INTO " + table + " (id) VALUES (" + id + ")");
    }

    @Test
    void jdbcRollbackToSavepointKeepsTheEarlierWorkAndStaysInTheTransaction() throws Exception {
        String t = table("sp_jdbc");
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
    void nestedSavepointsAndReleaseBehaveAsOnPostgres() throws Exception {
        String t = table("sp_nested");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            Savepoint a = c.setSavepoint("a");
            insert(s, t, 2);
            Savepoint b = c.setSavepoint("b");
            insert(s, t, 3);
            c.releaseSavepoint(b);
            insert(s, t, 4);
            c.rollback(a);
            insert(s, t, 5);
            c.rollback(a); // a savepoint survives a rollback to it
            insert(s, t, 6);
            c.commit();
        }
        assertEquals(List.of(1, 6), committed(t));
    }

    @Test
    void rollbackToSavepointRecoversAFailedTransaction() throws Exception {
        String t = table("sp_recover");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            Savepoint sp = c.setSavepoint();
            assertThrows(SQLException.class, () -> insert(s, t, 1));
            c.rollback(sp);
            insert(s, t, 3);
            c.commit();
        }
        assertEquals(List.of(1, 3), committed(t));
    }

    @Test
    void everySpellingOfTheSavepointStatementsWorks() throws Exception {
        String t = table("sp_spellings");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            s.execute("SAVEPOINT Alpha");
            insert(s, t, 2);
            s.execute("ROLLBACK TO alpha");
            insert(s, t, 3);
            s.execute("rollback work to savepoint ALPHA;");
            s.execute("SAVEPOINT \"Mixed Case\"");
            insert(s, t, 4);
            s.execute("ROLLBACK TRANSACTION TO SAVEPOINT \"Mixed Case\"");
            s.execute("RELEASE \"Mixed Case\"");
            insert(s, t, 5);
            s.execute("/* app=billing */ ROLLBACK TO SAVEPOINT alpha -- undo");
            insert(s, t, 6);
            s.execute("RELEASE SAVEPOINT alpha");
            c.commit();
        }
        assertEquals(List.of(1, 6), committed(t));
    }

    @Test
    void rollbackToAnUnknownSavepointFailsAndAbortsTheTransactionLikePostgres() throws Exception {
        String t = table("sp_unknown");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            SQLException e = assertThrows(SQLException.class, () -> s.execute("ROLLBACK TO SAVEPOINT nope"));
            assertEquals("3B001", e.getSQLState());
            assertThrows(SQLException.class, () -> insert(s, t, 2), "Postgres refuses work in an aborted transaction");
            c.rollback();
        }
        assertEquals(List.of(), committed(t));
    }

    @Test
    void rollbackToSavepointOutsideATransactionIsAnError() throws Exception {
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            SQLException e = assertThrows(SQLException.class, () -> s.execute("ROLLBACK TO SAVEPOINT nope"));
            assertEquals("25P01", e.getSQLState());
        }
    }

    @Test
    void commitAndRollbackAndChainStartTheNextTransaction() throws Exception {
        String t = table("sp_chain");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN");
            insert(s, t, 1);
            s.execute("COMMIT AND CHAIN");
            insert(s, t, 2);
            s.execute("ROLLBACK WORK AND CHAIN");
            insert(s, t, 3);
            s.execute("ROLLBACK");
            insert(s, t, 4); // autocommit again
            s.execute("BEGIN");
            insert(s, t, 5);
            s.execute("COMMIT AND NO CHAIN");
            insert(s, t, 6);
        }
        assertEquals(List.of(1, 4, 5, 6), committed(t));
    }

    @Test
    void abortAndEndEndTheTransaction() throws Exception {
        String t = table("sp_abort");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN");
            insert(s, t, 1);
            s.execute("ABORT");
            insert(s, t, 2);
            assertEquals(List.of(2), committed(t), "after ABORT the session is back in autocommit");
            s.execute("BEGIN");
            insert(s, t, 3);
            s.execute("END TRANSACTION");
        }
        assertEquals(List.of(2, 3), committed(t));
    }

    @Test
    void preparedTransactionsArePreparedAndFinishedAsWritten() throws Exception {
        String t = table("sp_prepared");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.execute("BEGIN");
            insert(s, t, 1);
            s.execute("PREPARE TRANSACTION 'sp-commit'");
            insert(s, t, 2); // the session has no open transaction any more
            assertEquals(List.of(2), committed(t));
            s.execute("COMMIT PREPARED 'sp-commit'");
            assertEquals(List.of(1, 2), committed(t));

            s.execute("BEGIN");
            insert(s, t, 3);
            s.execute("PREPARE TRANSACTION 'sp-rollback'");
            s.execute("ROLLBACK PREPARED 'sp-rollback'");
            insert(s, t, 4);
        }
        assertEquals(List.of(1, 2, 4), committed(t));
    }

    @Test
    void savepointsCoverEveryBackendOfATransaction() throws Exception {
        String t = table("sp_multi");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            insert(s, "shard_b.routed", 1);
            Savepoint sp = c.setSavepoint();
            insert(s, t, 2);
            insert(s, "shard_b.routed", 2);
            c.rollback(sp);
            insert(s, t, 3);
            insert(s, "shard_b.routed", 3);
            c.commit();
        }
        assertEquals(List.of(1, 3), committed(t));
        assertEquals(List.of(1, 3), committed("sp_second", "shard_b.routed"));
    }

    @Test
    void aBackendThatJoinsAfterTheSavepointIsRolledBackToItToo() throws Exception {
        String t = table("sp_late");
        try (Connection c = direct("sp_second"); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE shard_b.late (id INTEGER PRIMARY KEY)");
        }
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            insert(s, t, 1);
            Savepoint outer = c.setSavepoint("outer_sp");
            Savepoint inner = c.setSavepoint("inner_sp");
            insert(s, "shard_b.late", 2); // first use of the second backend, after both savepoints
            c.rollback(inner);
            insert(s, "shard_b.late", 3);
            c.rollback(outer);
            insert(s, "shard_b.late", 4);
            assertThrows(SQLException.class, () -> insert(s, "shard_b.late", 4));
            c.rollback(outer); // recovers the second backend as well
            insert(s, "shard_b.late", 5);
            c.commit();
        }
        assertEquals(List.of(1), committed(t));
        assertEquals(List.of(5), committed("sp_second", "shard_b.late"));
    }
}
