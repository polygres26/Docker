package com.sayonora.warp.cluster;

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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A transaction that uses savepoints still invalidates what it wrote when it commits: neither rolling back to a
 * savepoint nor a statement that fails under one ends the transaction, so the cache must not forget the earlier writes.
 */
class CacheSavepointIntegrationTest {

    private static final String TABLE = "warp_cache_savepoints";

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        try (Connection c = DriverManager.getConnection(postgres.jdbcUrl(), postgres.username(), postgres.password());
                Statement s = c.createStatement()) {
            s.execute("CREATE TABLE " + TABLE + " (id INTEGER PRIMARY KEY, status VARCHAR(20))");
            s.execute("INSERT INTO " + TABLE + " VALUES (1, 'new'), (2, 'new'), (3, 'new'), (4, 'new')");
        }
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_CACHE_TABLES", TABLE)
                .env("WARP_OTEL_ENDPOINT", "disabled")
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

    private static Connection oracle() throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything",
                postgres.username(), postgres.password());
        c.setAutoCommit(false);
        return c;
    }

    private static Connection pgReader() throws SQLException {
        Connection c = pg();
        c.setAutoCommit(true); // a read inside a Postgres transaction bypasses the cache
        return c;
    }

    private static Connection pg() throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres",
                postgres.username(), postgres.password());
        c.setAutoCommit(false);
        return c;
    }

    private static String status(Connection reader, int id) throws SQLException {
        try (Statement s = reader.createStatement();
                ResultSet rs = s.executeQuery("SELECT status FROM " + TABLE + " WHERE id = " + id)) {
            rs.next();
            return rs.getString(1);
        }
    }

    /** Fills the cache, then changes the row behind Warp's back: still answering "new" proves the read is cached. */
    private static void cacheTheRow(Connection reader, int id) throws SQLException {
        assertEquals("new", status(reader, id));
        try (Connection c = DriverManager.getConnection(postgres.jdbcUrl(), postgres.username(), postgres.password());
                Statement s = c.createStatement()) {
            set(s, id, "behind");
        }
        assertEquals("new", status(reader, id), "this read has to come from the cache");
    }

    private static void set(Statement s, int id, String status) throws SQLException {
        s.executeUpdate("UPDATE " + TABLE + " SET status = '" + status + "' WHERE id = " + id);
    }

    private static void rollingBackToASavepoint(Connection writer, Connection reader, int id) throws SQLException {
        cacheTheRow(reader, id);
        try (Statement s = writer.createStatement()) {
            set(s, id, "kept");
            Savepoint savepoint = writer.setSavepoint();
            set(s, id, "undone");
            writer.rollback(savepoint);
            assertEquals("new", status(reader, id), "nothing is committed yet");
            writer.commit();
        }
        assertEquals("kept", status(reader, id));
    }

    private static void failingUnderASavepoint(Connection writer, Connection reader, int id) throws SQLException {
        cacheTheRow(reader, id);
        try (Statement s = writer.createStatement()) {
            set(s, id, "kept");
            Savepoint savepoint = writer.setSavepoint();
            assertThrows(SQLException.class,
                    () -> s.executeUpdate("INSERT INTO " + TABLE + " (id, status) VALUES (" + id + ", 'duplicate')"));
            // Postgres refuses further work after an error until the savepoint is rolled back to; Oracle does not.
            writer.rollback(savepoint);
            writer.commit();
        }
        assertEquals("kept", status(reader, id));
    }

    @Test
    void anOracleRollbackToASavepointKeepsTheEarlierInvalidation() throws Exception {
        try (Connection writer = oracle(); Connection reader = oracle()) {
            rollingBackToASavepoint(writer, reader, 1);
        }
    }

    @Test
    void anOracleStatementFailingUnderASavepointKeepsTheEarlierInvalidation() throws Exception {
        try (Connection writer = oracle(); Connection reader = oracle()) {
            failingUnderASavepoint(writer, reader, 2);
        }
    }

    @Test
    void aPostgresRollbackToASavepointKeepsTheEarlierInvalidation() throws Exception {
        try (Connection writer = pg(); Connection reader = pgReader()) {
            rollingBackToASavepoint(writer, reader, 3);
        }
    }

    @Test
    void aPostgresStatementFailingUnderASavepointKeepsTheEarlierInvalidation() throws Exception {
        try (Connection writer = pg(); Connection reader = pgReader()) {
            failingUnderASavepoint(writer, reader, 4);
        }
    }
}
