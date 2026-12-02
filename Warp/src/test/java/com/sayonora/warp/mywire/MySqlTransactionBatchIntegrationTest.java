package com.sayonora.warp.mywire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
import org.junit.jupiter.api.Test;

/**
 * Query strings that hold transaction control together with other statements, through mywire (translated onto Postgres),
 * driven by the real MySQL Connector/J with {@code allowMultiQueries}. Regression for a silent data-loss bug: of
 * {@code START TRANSACTION; INSERT ...; COMMIT} only the first statement ran, and success was reported. Warp does not
 * offer multi-statements, so it answers as MySQL does without them: error 1064 and nothing run.
 */
class MySqlTransactionBatchIntegrationTest {

    private static final int ER_PARSE_ERROR = 1064;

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

    private static Connection throughWarp(String options) throws SQLException {
        return DriverManager.getConnection("jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres"
                + "?useSSL=false&allowPublicKeyRetrieval=true&allowMultiQueries=true" + options, postgres.username(),
                postgres.password());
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

    private static void assertRefused(Statement s, String sql) {
        SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
        assertEquals(ER_PARSE_ERROR, e.getErrorCode(), sql + ": " + e.getMessage());
    }

    private static String insert(String table, int id) {
        return "INSERT INTO " + table + " (id) VALUES (" + id + ")";
    }

    @Test
    void aStringWithTransactionControlAndMoreIsRefusedAndRunsNothing() throws Exception {
        String t = table("my_batch");
        try (Connection c = throughWarp(""); Statement s = c.createStatement()) {
            for (String sql : List.of(
                    "START TRANSACTION; " + insert(t, 1) + "; COMMIT",
                    "begin;\n" + insert(t, 2) + ";\ncommit;",
                    "# nightly load\nBEGIN; " + insert(t, 3),
                    "SET autocommit=0; " + insert(t, 4) + "; COMMIT",
                    "SET NAMES utf8mb4; START TRANSACTION; " + insert(t, 5),
                    "SELECT 1; BEGIN; " + insert(t, 6),
                    insert(t, 7) + "; COMMIT",
                    insert(t, 8) + "; ROLLBACK")) {
                assertRefused(s, sql);
                assertEquals(List.of(), committed(t), sql);
            }
            s.executeUpdate(insert(t, 100)); // the session is still in autocommit
            assertEquals(List.of(100), committed(t));
        }
    }

    @Test
    void insideATransactionTheStringIsRefusedAndTheTransactionStaysOpen() throws Exception {
        String t = table("my_batch_open");
        try (Connection c = throughWarp(""); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.executeUpdate(insert(t, 1));
            for (String sql : List.of(
                    "COMMIT; " + insert(t, 2),
                    "ROLLBACK; " + insert(t, 3),
                    insert(t, 4) + "; COMMIT",
                    "SAVEPOINT a; " + insert(t, 5),
                    "SET autocommit=1; " + insert(t, 6))) {
                assertRefused(s, sql);
                assertEquals(List.of(), committed(t), sql);
            }
            c.commit();
        }
        assertEquals(List.of(1), committed(t));
    }

    @Test
    void aTransactionStatementFollowedByMoreSqlWithoutASemicolonIsASyntaxError() throws Exception {
        String t = table("my_batch_nosemicolon");
        try (Connection c = throughWarp(""); Statement s = c.createStatement()) {
            for (String sql : List.of("BEGIN " + insert(t, 1), "COMMIT\n" + insert(t, 2), "ROLLBACK SELECT 1",
                    "START TRANSACTION " + insert(t, 3))) {
                assertRefused(s, sql);
            }
        }
        assertEquals(List.of(), committed(t));
    }

    @Test
    void serverSidePreparedStatementsRefuseItToo() throws Exception {
        String t = table("my_batch_prepared");
        try (Connection c = throughWarp("&useServerPrepStmts=true&emulateUnsupportedPstmts=false")) {
            SQLException e = assertThrows(SQLException.class, () -> {
                try (PreparedStatement ps = c.prepareStatement("BEGIN; INSERT INTO " + t + " (id) VALUES (?); COMMIT")) {
                    ps.setInt(1, 1);
                    ps.execute();
                }
            });
            assertEquals(ER_PARSE_ERROR, e.getErrorCode(), e.getMessage());
        }
        assertEquals(List.of(), committed(t));
    }

    @Test
    void singleTransactionStatementsStillWorkInEveryForm() throws Exception {
        String t = table("my_batch_single");
        try (Connection c = throughWarp(""); Statement s = c.createStatement()) {
            s.execute("BEGIN WORK;");
            s.executeUpdate(insert(t, 1));
            s.execute("COMMIT AND NO CHAIN NO RELEASE");
            s.execute("START TRANSACTION /*!40100 WITH CONSISTENT SNAPSHOT */");
            s.executeUpdate(insert(t, 2));
            s.execute("ROLLBACK WORK");
            s.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ WRITE");
            s.executeUpdate(insert(t, 3));
            assertEquals(List.of(1), committed(t));
            s.execute("COMMIT -- ; ROLLBACK");
        }
        assertEquals(List.of(1, 3), committed(t));
    }

    @Test
    void transactionWordsInLiteralsAndExpressionsDoNotMakeABatch() throws Exception {
        String t = table("my_batch_plain");
        try (Connection c = throughWarp(""); Statement s = c.createStatement()) {
            s.execute("INSERT INTO " + t + " (id, note) VALUES (1, 'a; commit'), (2, CASE WHEN 1 = 1 THEN 'end' END);");
            s.execute("INSERT INTO " + t + " (id) VALUES (3) /* ; BEGIN */ ; -- ; COMMIT");
        }
        assertEquals(List.of(1, 2, 3), committed(t));
    }
}
