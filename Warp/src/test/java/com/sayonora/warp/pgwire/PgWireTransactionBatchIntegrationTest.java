package com.sayonora.warp.pgwire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.sayonora.warp.testsupport.RawPgClient;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Query strings that hold transaction control together with other statements, through pgwire against a real Postgres.
 * Regression for a silent data-loss bug: {@code BEGIN; INSERT ...; COMMIT} sent as one query ran only the BEGIN and
 * reported success. Warp does not run such a string; it must refuse it whole, so that nothing is run and the client
 * knows it.
 */
class PgWireTransactionBatchIntegrationTest {

    private static final String REFUSED = "0A000";
    private static final String SYNTAX_ERROR = "42601";

    private static RealPostgres postgres;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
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

    private static RawPgClient client() throws Exception {
        return new RawPgClient("localhost", warp.port("pgwire"), postgres.database(), postgres.username(),
                postgres.password());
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

    private static void ok(RawPgClient client, String sql) throws Exception {
        RawPgClient.Reply reply = client.query(sql);
        assertNull(reply.errorCode(), sql + ": " + reply.errorMessage());
    }

    private static void assertRefused(RawPgClient client, String sql, String sqlState, char status) throws Exception {
        RawPgClient.Reply reply = client.query(sql);
        assertEquals(sqlState, reply.errorCode(), sql + " answered " + reply);
        assertEquals(List.of(), reply.tags(), sql);
        assertEquals(status, reply.status(), sql);
    }

    @Test
    void aWholeTransactionInOneStringIsRefusedAndRunsNothing() throws Exception {
        String t = table("batch_whole");
        try (RawPgClient c = client()) {
            for (String sql : List.of(
                    "BEGIN; INSERT INTO " + t + " VALUES (1); COMMIT",
                    "START TRANSACTION;\nINSERT INTO " + t + " VALUES (2);\nCOMMIT;",
                    "/* nightly load */ begin; insert into " + t + " values (3); end",
                    ";BEGIN",
                    "SELECT 1; BEGIN; INSERT INTO " + t + " VALUES (4)",
                    "INSERT INTO " + t + " VALUES (5); COMMIT",
                    "INSERT INTO " + t + " VALUES (6); ROLLBACK")) {
                assertRefused(c, sql, REFUSED, 'I');
                assertEquals(List.of(), committed(t), sql);
            }
            ok(c, "INSERT INTO " + t + " VALUES (100)"); // the session is still in autocommit
            assertEquals(List.of(100), committed(t));
        }
    }

    @Test
    void insideATransactionTheStringIsRefusedAndTheTransactionStaysOpen() throws Exception {
        String t = table("batch_open");
        try (RawPgClient c = client()) {
            ok(c, "BEGIN");
            ok(c, "INSERT INTO " + t + " VALUES (1)");
            for (String sql : List.of(
                    "COMMIT; INSERT INTO " + t + " VALUES (2)",
                    "ROLLBACK; INSERT INTO " + t + " VALUES (3)",
                    "INSERT INTO " + t + " VALUES (4); COMMIT",
                    "SAVEPOINT a; INSERT INTO " + t + " VALUES (5)",
                    "ROLLBACK TO SAVEPOINT a; INSERT INTO " + t + " VALUES (6)")) {
                assertRefused(c, sql, REFUSED, 'T');
                assertEquals(List.of(), committed(t), sql);
            }
            ok(c, "COMMIT");
        }
        assertEquals(List.of(1), committed(t));
    }

    @Test
    void aTransactionStatementFollowedByMoreSqlWithoutASemicolonIsASyntaxError() throws Exception {
        String t = table("batch_nosemicolon");
        try (RawPgClient c = client()) {
            for (String sql : List.of(
                    "BEGIN INSERT INTO " + t + " VALUES (1)",
                    "COMMIT\nINSERT INTO " + t + " VALUES (2)",
                    "ROLLBACK SELECT 1")) {
                assertRefused(c, sql, SYNTAX_ERROR, 'I');
            }
            assertEquals(List.of(), committed(t));
        }
    }

    @Test
    void theExtendedProtocolRefusesItToo() throws Exception {
        String t = table("batch_extended");
        try (RawPgClient c = client()) {
            for (String sql : List.of(
                    "BEGIN; INSERT INTO " + t + " VALUES (1); COMMIT",
                    "INSERT INTO " + t + " VALUES (2); BEGIN")) {
                RawPgClient.Reply reply = c.extended(sql);
                assertEquals(REFUSED, reply.errorCode(), sql + " answered " + reply);
                assertEquals(List.of(), reply.tags(), sql);
                assertEquals('I', reply.status(), sql);
                assertEquals(List.of(), committed(t), sql);
            }
            RawPgClient.Reply begin = c.extended("BEGIN ISOLATION LEVEL REPEATABLE READ, READ WRITE;");
            assertNull(begin.errorCode(), begin.errorMessage());
            assertEquals('T', begin.status());
        }
    }

    @Test
    void singleTransactionStatementsStillWorkInEveryForm() throws Exception {
        String t = table("batch_single");
        try (RawPgClient c = client()) {
            for (String begin : List.of("BEGIN;", "begin work", "BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                    "START TRANSACTION READ WRITE, ISOLATION LEVEL READ COMMITTED NOT DEFERRABLE",
                    "BEGIN READ ONLY -- ; COMMIT")) {
                RawPgClient.Reply reply = c.query(begin);
                assertNull(reply.errorCode(), begin + ": " + reply.errorMessage());
                assertEquals('T', reply.status(), begin);
                ok(c, "ROLLBACK WORK AND NO CHAIN;;");
            }
            ok(c, "BEGIN");
            ok(c, "INSERT INTO " + t + " VALUES (1)");
            ok(c, "COMMIT TRANSACTION;");
        }
        assertEquals(List.of(1), committed(t));
    }

    @Test
    void transactionWordsInBodiesAndLiteralsDoNotMakeABatch() throws Exception {
        String t = table("batch_plain");
        try (RawPgClient c = client()) {
            ok(c, "INSERT INTO " + t + " VALUES (CASE WHEN true THEN 1 END);");
            ok(c, "DO $$ BEGIN INSERT INTO " + t + " VALUES (2); COMMIT; END $$");
            ok(c, "INSERT INTO " + t + " SELECT 3 WHERE 'a; COMMIT' <> E'b\\'; ROLLBACK'");
            ok(c, "INSERT INTO " + t + " VALUES (4) /* ; BEGIN */ ; -- ; COMMIT");
        }
        assertEquals(List.of(1, 2, 3, 4), committed(t));
    }
}
