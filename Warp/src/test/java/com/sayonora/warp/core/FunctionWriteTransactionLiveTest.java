package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * A function that writes, called from a SELECT (or EXEC) that is the first thing a transaction does, through a real
 * driver on mywire, mssqlwire and orawire against a real Postgres: ROLLBACK must undo it. Warp opens the backend
 * transaction late, at the first statement that might write, and used to take any SELECT for a read: the function ran
 * in autocommit and its write was permanent.
 *
 * <p>The other half is that late opening still pays off: sessions that only read must not hold a backend connection.
 */
class FunctionWriteTransactionLiveTest {

    private static final int POOL = 4;

    private static RealPostgres pg;
    private static WarpProcess warp;

    @BeforeAll
    static void start() throws Exception {
        pg = RealPostgres.start();
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password())) {
            run(c, "CREATE TABLE fw_log (n int)");
            run(c, "CREATE TABLE fw_one (id int)");
            run(c, "INSERT INTO fw_one VALUES (1)");
            run(c, "CREATE FUNCTION bump_fn() RETURNS int LANGUAGE sql AS $$ INSERT INTO fw_log VALUES (1) RETURNING n $$");
            // a routine named like a built-in: only the fact that it is EXECed says it is not one
            run(c, "CREATE FUNCTION reverse() RETURNS int LANGUAGE sql AS $$ INSERT INTO fw_log VALUES (1) RETURNING n $$");
        }
        warp = builder().env("WARP_ORAWIRE_HOLD_FUNCTION_WRITES", "true").start();
    }

    private static WarpProcess.Builder builder() {
        return WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .frontend("mcp", "WARP_MCP_PORT") // two Warps run side by side in one test: no fixed default ports
                .env("WARP_POOL_MAX_SIZE", String.valueOf(POOL))
                .env("WARP_POOL_CONNECT_TIMEOUT_MS", "3000")
                .env("WARP_OTEL_ENDPOINT", "disabled");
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

    private static void run(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            if (st.execute(sql)) {
                drain(st.getResultSet());
            }
        }
    }

    private static void drain(ResultSet rs) throws SQLException {
        try (rs) {
            while (rs.next()) {
                rs.getObject(1);
            }
        }
    }

    /** Committed rows, read straight from Postgres. */
    private static long committed() throws SQLException {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM fw_log")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @FunctionalInterface
    private interface Call {
        void on(Connection c) throws SQLException;
    }

    /** One way of calling a writing function, and how many rows it writes. */
    private record Form(String name, int writes, Call call) {
    }

    private static Form plain(String sql) {
        return new Form(sql, 1, c -> run(c, sql));
    }

    private static Form prepared(String sql, int times) {
        return new Form("prepared x" + times + ": " + sql, times, c -> {
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                for (int i = 0; i < times; i++) {
                    ps.setInt(1, 1);
                    drain(ps.executeQuery());
                }
            }
        });
    }

    private static Form afterARead(String read, String write) {
        return new Form(read + "; then " + write, 1, c -> {
            run(c, read);
            run(c, write);
        });
    }

    private static void check(String url, List<Form> forms) throws SQLException {
        for (Form form : forms) {
            try (Connection c = DriverManager.getConnection(url, pg.username(), pg.password())) {
                c.setAutoCommit(false);
                long before = committed();
                form.call().on(c);
                assertEquals(before, committed(), form.name() + ": nothing is committed before the client says so");
                c.rollback();
                assertEquals(before, committed(), form.name() + ": ROLLBACK undoes it");
                // again on the same session: the mode outlives the transaction
                form.call().on(c);
                assertEquals(before, committed(), form.name() + ": second transaction");
                c.commit();
                assertEquals(before + form.writes(), committed(), form.name() + ": COMMIT keeps it");
            }
        }
    }

    /** The same calls with autocommit on are committed at once. */
    private static void checkAutocommit(String url, List<Form> forms) throws SQLException {
        for (Form form : forms) {
            try (Connection c = DriverManager.getConnection(url, pg.username(), pg.password())) {
                long before = committed();
                form.call().on(c);
                assertEquals(before + form.writes(), committed(), form.name() + ": autocommit");
            }
        }
    }

    private static void checkExplicit(String url, String begin, String write, String rollback) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, pg.username(), pg.password())) {
            long before = committed();
            run(c, begin);
            run(c, write);
            assertEquals(before, committed(), begin + ": nothing is committed yet");
            run(c, rollback);
            assertEquals(before, committed(), begin + " ... " + rollback);
        }
    }

    /** More idle readers with autocommit off than the pool has connections: none of them may be holding one. */
    private static void checkReadersHoldNothing(String url, String read) throws SQLException {
        List<Connection> open = new ArrayList<>();
        try {
            for (int i = 0; i < POOL * 2; i++) {
                Connection c = DriverManager.getConnection(url, pg.username(), pg.password());
                open.add(c);
                c.setAutoCommit(false);
                run(c, read);
            }
        } finally {
            for (Connection c : open) {
                c.close();
            }
        }
    }

    private static String mysqlUrl(WarpProcess w) {
        return "jdbc:mysql://localhost:" + w.port("mywire") + "/" + pg.database()
                + "?useSSL=false&allowPublicKeyRetrieval=true&useServerPrepStmts=true";
    }

    private static String sqlServerUrl(WarpProcess w) {
        return "jdbc:sqlserver://localhost:" + w.port("mssqlwire")
                + ";encrypt=false;trustServerCertificate=true;databaseName=" + pg.database();
    }

    private static String oracleUrl(WarpProcess w) {
        return "jdbc:oracle:thin:@//localhost:" + w.port("orawire") + "/anything";
    }

    @Test
    void rollbackUndoesAFunctionWriteThroughMySqlClients() throws Exception {
        List<Form> forms = List.of(
                plain("SELECT bump_fn()"),
                plain("SELECT public.bump_fn()"),
                plain("SELECT count(bump_fn()) FROM fw_one"),
                prepared("SELECT bump_fn() FROM fw_one WHERE id = ?", 3),
                afterARead("SELECT count(*) FROM fw_one", "SELECT bump_fn()"));
        check(mysqlUrl(warp), forms);
        checkAutocommit(mysqlUrl(warp), forms);
        checkExplicit(mysqlUrl(warp), "START TRANSACTION", "SELECT bump_fn()", "ROLLBACK");
        checkReadersHoldNothing(mysqlUrl(warp), "SELECT count(*), upper('a'), coalesce(max(id), 0) FROM fw_one");
    }

    @Test
    void rollbackUndoesAFunctionWriteThroughSqlServerClients() throws Exception {
        List<Form> forms = List.of(
                plain("SELECT bump_fn()"),
                plain("EXEC bump_fn"),
                plain("EXEC reverse"),
                new Form("{call bump_fn}", 1, c -> {
                    try (CallableStatement cs = c.prepareCall("{call bump_fn}")) {
                        cs.execute();
                    }
                }),
                new Form("{call reverse}", 1, c -> {
                    try (CallableStatement cs = c.prepareCall("{call reverse}")) {
                        cs.execute();
                    }
                }),
                prepared("SELECT bump_fn() FROM fw_one WHERE id = ?", 4),
                afterARead("SELECT count(*) FROM fw_one", "EXEC bump_fn"));
        check(sqlServerUrl(warp), forms);
        checkAutocommit(sqlServerUrl(warp), forms);
        checkExplicit(sqlServerUrl(warp), "BEGIN TRAN", "SELECT bump_fn()", "ROLLBACK TRAN");
        checkExplicit(sqlServerUrl(warp), "BEGIN TRAN", "EXEC bump_fn", "ROLLBACK TRAN");
        checkReadersHoldNothing(sqlServerUrl(warp), "SELECT count(*), upper('a'), coalesce(max(id), 0) FROM fw_one");
    }

    @Test
    void rollbackUndoesAFunctionWriteThroughOracleClientsWhenAskedTo() throws Exception {
        List<Form> forms = List.of(
                plain("SELECT bump_fn() FROM dual"),
                plain("SELECT count(bump_fn()) FROM fw_one"),
                prepared("SELECT bump_fn() FROM fw_one WHERE id = ?", 3),
                afterARead("SELECT count(*) FROM fw_one", "SELECT bump_fn() FROM dual"));
        check(oracleUrl(warp), forms);
        checkReadersHoldNothing(oracleUrl(warp), "SELECT nvl(max(id), 0), upper('a') FROM fw_one");
        // The price, and why the setting is off by default: the same bytes arrive from a client with autocommit on,
        // so its write too waits for the next statement that carries the commit flag.
        try (Connection c = DriverManager.getConnection(oracleUrl(warp), pg.username(), pg.password())) {
            long before = committed();
            run(c, "SELECT bump_fn() FROM dual");
            assertEquals(before, committed(), "held although the client has autocommit on");
            run(c, "INSERT INTO fw_one VALUES (2)");
            assertEquals(before + 1, committed(), "committed with the next statement that says commit");
            run(c, "DELETE FROM fw_one WHERE id = 2");
        }
    }

    @Test
    void byDefaultAnOracleClientWithAutocommitOnSeesItsFunctionWriteCommittedAtOnce() throws Exception {
        try (WarpProcess byDefault = builder().start()) {
            checkAutocommit(oracleUrl(byDefault), List.of(plain("SELECT bump_fn() FROM dual"),
                    prepared("SELECT bump_fn() FROM fw_one WHERE id = ?", 3)));
        }
    }
}
