package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.testsupport.LocalMySql;
import com.sayonora.warp.testsupport.LocalPostgres;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Is a client's transaction one transaction when the statements do not run on the default Postgres backend? Each front end
 * is driven with its real JDBC driver and the outcome is read straight from the backend, never through Warp.
 *
 * <p>Three ways of leaving the default backend are covered: <b>routed</b> (connect-time route to a named backend, every
 * front end translating), <b>by rule</b> (a session on the default backend whose statement a schema router rule sends
 * elsewhere) and <b>bridge</b> (mywire's {@code WARP_MYWIRE_BACKEND_MODE=bridge}, the client's own SQL run
 * verbatim). Backends: MySQL (needs {@code WARP_TEST_MYSQL_BIN}, a MySQL bin directory) and a second Postgres left at the
 * stock {@code max_prepared_transactions=0}.
 */
class BackendTransactionLiveTest {

    private static RealPostgres control;
    private static RealPostgres routed;
    private static LocalMySql mysql;
    private static WarpProcess routedWarp;
    private static WarpProcess bridgeWarp;
    private static final AtomicInteger IDS = new AtomicInteger(1000);

    @BeforeAll
    static void start() throws Exception {
        String bin = System.getenv("WARP_TEST_MYSQL_BIN");
        assumeTrue(bin != null && !bin.isBlank(), "set WARP_TEST_MYSQL_BIN");
        control = RealPostgres.start();
        routed = RealPostgres.start(List.of("max_prepared_transactions=0"));
        Path base = Files.createTempDirectory("warp-txn-mysql-");
        mysql = LocalMySql.create(bin, base, "m", LocalPostgres.freePort(), 7);
        mysql.exec("SET GLOBAL log_bin_trust_function_creators=1", "SET GLOBAL innodb_lock_wait_timeout=5",
                "CREATE DATABASE txdb");
        try (Connection c = DriverManager.getConnection(mysql.url("txdb"), "root", ""); Statement st = c.createStatement()) {
            for (String table : tables()) {
                st.execute("CREATE TABLE " + table + " (id int PRIMARY KEY)");
            }
            st.execute("CREATE TABLE fw_log (n int)");
            st.execute("CREATE FUNCTION bump() RETURNS int MODIFIES SQL DATA BEGIN INSERT INTO fw_log VALUES (1); RETURN 1; END");
            st.execute("CREATE PROCEDURE open_and_fail(IN k int) BEGIN START TRANSACTION; INSERT INTO t_bridge VALUES (k); "
                    + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom'; END");
        }
        // Warp keeps its configuration in the control database: the second Warp needs its own, or it takes on the
        // first one's backends
        try (Connection c = DriverManager.getConnection(control.jdbcUrl(), control.username(), control.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE DATABASE warp_bridge");
            st.execute("CREATE TABLE t_default (id int PRIMARY KEY)");
        }
        try (Connection c = DriverManager.getConnection(routed.jdbcUrl(), routed.username(), routed.password());
                Statement st = c.createStatement()) {
            for (String table : tables()) {
                st.execute("CREATE TABLE " + table + " (id int PRIMARY KEY)");
            }
            st.execute("CREATE TABLE fw_log (n int)");
            st.execute("CREATE FUNCTION bump() RETURNS int LANGUAGE sql AS $$ INSERT INTO fw_log VALUES (1) RETURNING n $$");
            st.execute("CREATE SCHEMA ruled");
            for (String table : tables()) {
                st.execute("CREATE TABLE ruled." + table + " (id int PRIMARY KEY)");
            }
            st.execute("CREATE FUNCTION ruled.bump() RETURNS int LANGUAGE sql AS "
                    + "$$ INSERT INTO public.fw_log VALUES (1) RETURNING n $$");
        }
        String backends = "default=" + control.jdbcUrl() + "|" + control.username() + "|" + control.password()
                + ";myb=" + mysql.url("txdb") + "|root|"
                + ";pgb=" + routed.jdbcUrl() + "|" + routed.username() + "|" + routed.password();
        routedWarp = base(control.database())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .env("WARP_BACKENDS", backends)
                .env("WARP_ROUTER_SCHEMA_RULES", "txdb:myb,ruled:pgb")
                .env("WARP_ORAWIRE_HOLD_FUNCTION_WRITES", "true")
                .start();
        bridgeWarp = base("warp_bridge")
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .env("WARP_MYWIRE_BACKEND_MODE", "bridge")
                .env("WARP_MYSQL_HOST", "127.0.0.1")
                .env("WARP_MYSQL_PORT", String.valueOf(mysql.port()))
                .env("WARP_MYSQL_DATABASE", "txdb")
                .env("WARP_MYSQL_USER", "root")
                .env("WARP_MYSQL_PASSWORD", "")
                .start();
    }

    private static WarpProcess.Builder base(String controlDatabase) {
        return WarpProcess.builder()
                .pgBackend(control.host(), control.port(), controlDatabase, control.username(), control.password())
                .frontend("mcp", "WARP_MCP_PORT")
                .env("WARP_POOL_MAX_SIZE", "6")
                .env("WARP_POOL_CONNECT_TIMEOUT_MS", "3000")
                .env("WARP_OTEL_ENDPOINT", "disabled");
    }

    @AfterAll
    static void stop() {
        if (bridgeWarp != null) {
            bridgeWarp.close();
        }
        if (routedWarp != null) {
            routedWarp.close();
        }
        if (mysql != null) {
            mysql.stop();
        }
        if (routed != null) {
            routed.close();
        }
        if (control != null) {
            control.close();
        }
    }

    /** One table per way in, so a transaction one test leaves open cannot block another. */
    private static List<String> tables() {
        return List.of("t_pgwire", "t_mywire", "t_mssqlwire", "t_orawire", "t_bridge");
    }

    /** A front end and where its statements end up. */
    private record Path_(String front, String backend) {

        private boolean byRule() {
            return backend.endsWith("-by-rule");
        }

        /** The schema prefix that makes a router rule send a statement away from the default backend. */
        private String schema() {
            return switch (backend) {
                case "myb-by-rule" -> "txdb.";
                case "pgb-by-rule" -> "ruled.";
                default -> "";
            };
        }

        String table() {
            return "bridge".equals(backend) ? "t_bridge" : schema() + "t_" + front;
        }

        Connection client() throws SQLException {
            WarpProcess w = "bridge".equals(backend) ? bridgeWarp : routedWarp;
            String database = "bridge".equals(backend) ? "txdb" : byRule() ? control.database() : backend;
            String url = switch (front) {
                case "pgwire" -> "jdbc:postgresql://localhost:" + w.port("pgwire") + "/" + database;
                case "mywire" -> "jdbc:mysql://localhost:" + w.port("mywire") + "/" + database
                        + "?useSSL=false&allowPublicKeyRetrieval=true&useServerPrepStmts=true";
                case "mssqlwire" -> "jdbc:sqlserver://localhost:" + w.port("mssqlwire")
                        + ";encrypt=false;trustServerCertificate=true;databaseName=" + database;
                case "orawire" -> "jdbc:oracle:thin:@//localhost:" + w.port("orawire") + "/" + database;
                default -> throw new IllegalArgumentException(front);
            };
            return DriverManager.getConnection(url, control.username(), control.password());
        }

        /** A connection straight to the backend, past Warp. */
        Connection direct() throws SQLException {
            return backend.startsWith("pgb")
                    ? DriverManager.getConnection(routed.jdbcUrl(), routed.username(), routed.password())
                    : DriverManager.getConnection(mysql.url("txdb"), "root", "");
        }

        long committed(String sql) throws SQLException {
            try (Connection c = direct(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
                rs.next();
                return rs.getLong(1);
            }
        }

        long rows(int id) throws SQLException {
            return committed("SELECT count(*) FROM " + table() + " WHERE id = " + id);
        }

        long functionWrites() throws SQLException {
            return committed("SELECT count(*) FROM fw_log");
        }

        String functionCall() {
            String call = "SELECT " + schema() + "bump()";
            return "orawire".equals(front) ? call + " FROM dual" : call;
        }
    }

    private static void run(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            if (st.execute(sql)) {
                try (ResultSet rs = st.getResultSet()) {
                    while (rs.next()) {
                        rs.getObject(1);
                    }
                }
            }
        }
    }

    private static long count(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static String text(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static void insert(Connection c, Path_ p, int id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + p.table() + " (id) VALUES (?)")) {
            ps.setInt(1, id);
            ps.executeUpdate();
        }
    }

    private static final String EVERY_PATH = """
            pgwire,    myb
            pgwire,    pgb
            mywire,    myb
            mywire,    pgb
            mywire,    bridge
            mssqlwire, myb
            mssqlwire, pgb
            orawire,   myb
            orawire,   pgb
            pgwire,    myb-by-rule
            pgwire,    pgb-by-rule
            mywire,    myb-by-rule
            mywire,    pgb-by-rule
            mssqlwire, myb-by-rule
            mssqlwire, pgb-by-rule
            orawire,   myb-by-rule
            orawire,   pgb-by-rule
            """;

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = EVERY_PATH)
    @Timeout(60)
    void rollbackUndoesAndCommitKeeps(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            int b = IDS.incrementAndGet();
            insert(c, p, a);
            run(c, "INSERT INTO " + p.table() + " (id) VALUES (" + b + ")");
            assertEquals(0, p.rows(a) + p.rows(b), "nothing is committed before the client says so");
            assertEquals(2, count(c, "SELECT count(*) FROM " + p.table() + " WHERE id IN (" + a + "," + b + ")"),
                    "the transaction reads its own writes");
            c.rollback();
            assertEquals(0, p.rows(a) + p.rows(b), "ROLLBACK undoes both");

            int d = IDS.incrementAndGet();
            int e = IDS.incrementAndGet();
            insert(c, p, d);
            insert(c, p, e);
            assertEquals(0, p.rows(d) + p.rows(e), "second transaction is held too");
            c.commit();
            assertEquals(2, p.rows(d) + p.rows(e), "COMMIT keeps both");
        }
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = EVERY_PATH)
    @Timeout(60)
    void autocommitWritesAreCommittedAtOnceAlsoAfterAnotherSessionsTransaction(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            insert(c, p, IDS.incrementAndGet());
            c.rollback();
            c.setAutoCommit(true);
            int a = IDS.incrementAndGet();
            insert(c, p, a);
            assertEquals(1, p.rows(a), "same session, back in autocommit");
        }
        // several fresh sessions: a transaction left open on a pooled connection would swallow one of these
        for (int i = 0; i < 8; i++) {
            try (Connection c = p.client()) {
                int a = IDS.incrementAndGet();
                insert(c, p, a);
                assertEquals(1, p.rows(a), "new session " + i);
            }
        }
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = EVERY_PATH)
    @Timeout(60)
    void turningAutocommitOnCommitsWhatIsPending(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            insert(c, p, a);
            assertEquals(0, p.rows(a), "held");
            c.setAutoCommit(true);
            // the Oracle thin driver sends its COMMIT as part of setAutoCommit(true) only on newer drivers
            if (!"orawire".equals(front)) {
                assertEquals(1, p.rows(a), "committed by setAutoCommit(true)");
            }
        }
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = """
            pgwire,    myb
            pgwire,    pgb
            mywire,    myb
            mywire,    pgb
            mywire,    bridge
            mssqlwire, myb
            mssqlwire, pgb
            """)
    @Timeout(60)
    void closingWithoutCommitRollsBack(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        int a = IDS.incrementAndGet();
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            insert(c, p, a);
        }
        Thread.sleep(500);
        assertEquals(0, p.rows(a), "closed without COMMIT");
        // and it left no lock behind
        try (Connection c = p.client()) {
            insert(c, p, a);
        }
        assertEquals(1, p.rows(a));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = EVERY_PATH)
    @Timeout(60)
    void rollbackUndoesAFunctionWrite(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            long before = p.functionWrites();
            run(c, p.functionCall()); // the first thing the transaction does
            assertEquals(before, p.functionWrites(), "nothing is committed before the client says so");
            c.rollback();
            assertEquals(before, p.functionWrites(), "ROLLBACK undoes it");
            run(c, p.functionCall());
            assertEquals(before, p.functionWrites(), "second transaction");
            c.commit();
            assertEquals(before + 1, p.functionWrites(), "COMMIT keeps it");
        }
    }

    /** One transaction that writes on the default backend and on a backend a router rule leads to. */
    @ParameterizedTest(name = "{0} -> default + {1}")
    @CsvSource(textBlock = """
            pgwire,    myb-by-rule
            pgwire,    pgb-by-rule
            mywire,    myb-by-rule
            mywire,    pgb-by-rule
            mssqlwire, myb-by-rule
            mssqlwire, pgb-by-rule
            orawire,   myb-by-rule
            orawire,   pgb-by-rule
            """)
    @Timeout(60)
    void aTransactionOverTheDefaultAndARuledBackendEndsOnBoth(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            run(c, "INSERT INTO t_default (id) VALUES (" + a + ")");
            insert(c, p, a);
            assertEquals(0, onDefault(a) + p.rows(a), "held on both");
            c.rollback();
            assertEquals(0, onDefault(a) + p.rows(a), "ROLLBACK undoes both");
            int b = IDS.incrementAndGet();
            insert(c, p, b);
            run(c, "INSERT INTO t_default (id) VALUES (" + b + ")");
            assertEquals(0, onDefault(b) + p.rows(b), "held on both");
            c.commit();
            assertEquals(1, onDefault(b), "COMMIT keeps the default backend's row");
            assertEquals(1, p.rows(b), "and the routed one");
        }
    }

    private static long onDefault(int id) throws SQLException {
        try (Connection c = DriverManager.getConnection(control.jdbcUrl(), control.username(), control.password())) {
            return count(c, "SELECT count(*) FROM t_default WHERE id = " + id);
        }
    }

    /** Savepoints in bridge mode are MySQL's own; on routed backends they are covered elsewhere. */
    @Test
    @Timeout(60)
    void bridgeSavepointsAreTheBackendsOwn() throws Exception {
        Path_ p = new Path_("mywire", "bridge");
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            int b = IDS.incrementAndGet();
            insert(c, p, a);
            Savepoint s = c.setSavepoint("s1");
            insert(c, p, b);
            c.rollback(s);
            assertEquals(0, p.rows(a), "still one open transaction");
            c.commit();
            assertEquals(1, p.rows(a), "the row before the savepoint");
            assertEquals(0, p.rows(b), "the row after it");
        }
    }

    /** One client's open transaction is nobody else's: a statement of another session must not land inside it. */
    @ParameterizedTest(name = "{0}")
    @CsvSource(textBlock = """
            START TRANSACTION
            SET autocommit=0
            """)
    @Timeout(60)
    void anotherSessionIsNotDrawnIntoAnOpenBridgeTransaction(String begin) throws Exception {
        Path_ p = new Path_("mywire", "bridge");
        try (Connection a = p.client(); Connection b = p.client()) {
            run(a, begin);
            int mine = IDS.incrementAndGet();
            run(a, "INSERT INTO t_bridge (id) VALUES (" + mine + ")");
            int theirs = IDS.incrementAndGet();
            insert(b, p, theirs);
            assertEquals(1, p.rows(theirs), "the other session is in autocommit");
            assertEquals(0, count(b, "SELECT count(*) FROM t_bridge WHERE id = " + mine), "and cannot see the open one");
            run(a, "ROLLBACK");
            assertEquals(0, p.rows(mine));
            assertEquals(1, p.rows(theirs));
        }
    }

    @Test
    @Timeout(60)
    void bridgeTransactionStatementsKeepMySqlsOwnMeaning() throws Exception {
        Path_ p = new Path_("mywire", "bridge");
        try (Connection c = p.client()) {
            int a = IDS.incrementAndGet();
            run(c, "/* from an ORM */ begin work;");
            run(c, "INSERT INTO t_bridge (id) VALUES (" + a + ")");
            run(c, "COMMIT AND CHAIN");
            assertEquals(1, p.rows(a));
            int b = IDS.incrementAndGet();
            run(c, "INSERT INTO t_bridge (id) VALUES (" + b + ")");
            assertEquals(0, p.rows(b), "chained into a new transaction");
            run(c, "ROLLBACK");
            assertEquals(0, p.rows(b));
            // DDL commits on MySQL, and an explicit transaction is over with it
            int d = IDS.incrementAndGet();
            run(c, "START TRANSACTION");
            run(c, "INSERT INTO t_bridge (id) VALUES (" + d + ")");
            run(c, "CREATE TABLE IF NOT EXISTS ddl_in_txn (id int)");
            assertEquals(1, p.rows(d), "committed by the DDL");
            int e = IDS.incrementAndGet();
            run(c, "INSERT INTO t_bridge (id) VALUES (" + e + ")");
            assertEquals(1, p.rows(e), "autocommit after it");
            // a failed statement leaves the rest of the transaction alone
            c.setAutoCommit(false);
            int f = IDS.incrementAndGet();
            insert(c, p, f);
            assertThrows(SQLException.class, () -> insert(c, p, f));
            assertEquals(0, p.rows(f));
            c.commit();
            assertEquals(1, p.rows(f));
        }
    }

    @Test
    @Timeout(60)
    void bridgeTransactionRunsAtTheIsolationLevelTheClientSet() throws Exception {
        Path_ p = new Path_("mywire", "bridge");
        try (Connection c = p.client()) {
            c.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            c.setAutoCommit(false);
            for (int i = 0; i < 3; i++) {
                assertEquals("SERIALIZABLE", text(c, "SELECT @@session.transaction_isolation"));
                c.commit();
            }
        }
        // and the next sessions get ordinary connections back
        for (int i = 0; i < 6; i++) {
            try (Connection c = p.client()) {
                assertEquals("REPEATABLE-READ", text(c, "SELECT @@session.transaction_isolation"));
            }
        }
    }

    /** An error packet says nothing about the transaction, so the state has to be asked for after a failure. */
    @Test
    @Timeout(60)
    void aTransactionAProcedureLeftOpenWhenItFailedStaysWithItsSession() throws Exception {
        Path_ p = new Path_("mywire", "bridge");
        try (Connection a = p.client()) {
            int left = IDS.incrementAndGet();
            assertThrows(SQLException.class, () -> run(a, "CALL open_and_fail(" + left + ")"));
            for (int i = 0; i < 8; i++) {
                try (Connection b = p.client()) {
                    int theirs = IDS.incrementAndGet();
                    insert(b, p, theirs);
                    assertEquals(1, p.rows(theirs), "another session is not drawn in: " + i);
                }
            }
            assertEquals(0, p.rows(left));
            run(a, "ROLLBACK");
            assertEquals(0, p.rows(left));
            int after = IDS.incrementAndGet();
            insert(a, p, after);
            assertEquals(1, p.rows(after), "autocommit again");
        }
    }

    /** Going on after the backend connection died would run the rest of the transaction in autocommit. */
    @Test
    @Timeout(60)
    void losingTheBackendConnectionInATransactionEndsTheSession() throws Exception {
        Path_ p = new Path_("mywire", "bridge");
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            insert(c, p, a);
            long backendSession = count(c, "SELECT connection_id()");
            try (Connection direct = p.direct()) {
                run(direct, "KILL " + backendSession);
            }
            int b = IDS.incrementAndGet();
            assertThrows(SQLException.class, () -> insert(c, p, b));
            assertThrows(SQLException.class, () -> insert(c, p, b));
            assertThrows(SQLException.class, c::commit);
            assertEquals(0, p.rows(a) + p.rows(b), "nothing of the transaction, and nothing after it");
        }
    }

    /** Preparing a statement must not run it: the Connector/J way of describing a result set does. */
    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = """
            mywire,    myb
            mywire,    bridge
            """)
    @Timeout(60)
    void aPreparedFunctionCallWritesOncePerExecution(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            long before = p.functionWrites();
            try (PreparedStatement ps = c.prepareStatement("SELECT bump()")) {
                assertEquals(before, p.functionWrites(), "preparing writes nothing");
                if ("bridge".equals(backend)) {
                    assertEquals("bump()", ps.getMetaData().getColumnName(1), "and still describes the result");
                }
                for (int i = 0; i < 3; i++) {
                    try (ResultSet rs = ps.executeQuery()) {
                        rs.next();
                    }
                }
            }
            assertEquals(before, p.functionWrites());
            c.commit();
            assertEquals(before + 3, p.functionWrites());
        }
    }

    @ParameterizedTest(name = "orawire -> {0}")
    @CsvSource({"myb", "pgb"})
    @Timeout(60)
    void anOracleClientsTransactionStatementsReachTheRoutedBackend(String backend) throws Exception {
        Path_ p = new Path_("orawire", backend);
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            run(c, "INSERT INTO t_orawire (id) VALUES (" + a + ")");
            run(c, "ROLLBACK");
            assertEquals(0, p.rows(a), "ROLLBACK sent as SQL");
            int b = IDS.incrementAndGet();
            insert(c, p, b);
            assertEquals(0, p.rows(b));
            run(c, "commit work");
            assertEquals(1, p.rows(b), "COMMIT sent as SQL");
            // DDL ends the transaction, as on Oracle, and runs
            int d = IDS.incrementAndGet();
            insert(c, p, d);
            run(c, "CREATE TABLE ddl_" + backend + "_" + d + " (id int)");
            assertEquals(1, p.rows(d), "committed by the DDL");
            // a failed statement costs the whole transaction (documented for orawire)
            int e = IDS.incrementAndGet();
            insert(c, p, e);
            assertThrows(SQLException.class, () -> insert(c, p, e));
            c.commit();
            assertEquals(0, p.rows(e));
            // a read alone opens nothing: the next one sees what others committed since
            count(c, "SELECT count(*) FROM t_orawire");
            try (Connection direct = p.direct()) {
                run(direct, "INSERT INTO t_orawire (id) VALUES (" + (e + 500000) + ")");
            }
            assertEquals(1, count(c, "SELECT count(*) FROM t_orawire WHERE id = " + (e + 500000)));
        }
        // closing with work pending rolls it back, as on the default backend
        int f = IDS.incrementAndGet();
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            insert(c, p, f);
        }
        try (Connection c = p.client()) {
            insert(c, p, f);
        }
        assertEquals(1, p.rows(f));
    }

    /** Each routed transaction opens its own XA connection; ending the transaction has to close it. */
    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(textBlock = """
            pgwire, myb
            pgwire, pgb
            """)
    @Timeout(120)
    void routedTransactionsDoNotLeaveBackendConnectionsBehind(String front, String backend) throws Exception {
        Path_ p = new Path_(front, backend);
        String sessions = "pgb".equals(backend)
                ? "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
                : "SELECT count(*) FROM information_schema.processlist WHERE db = 'txdb'";
        try (Connection c = p.client()) {
            c.setAutoCommit(false);
            insert(c, p, IDS.incrementAndGet());
            c.commit();
            long before = p.committed(sessions);
            for (int i = 0; i < 25; i++) {
                insert(c, p, IDS.incrementAndGet());
                if (i % 2 == 0) {
                    c.commit();
                } else {
                    c.rollback();
                }
            }
            Thread.sleep(500);
            long after = p.committed(sessions);
            assertTrue(after <= before + 2, "backend sessions grew from " + before + " to " + after);
        }
    }

    @ParameterizedTest(name = "{0} -> {1}: {2}")
    @CsvSource(textBlock = """
            pgwire,    myb,    BEGIN,             ROLLBACK
            pgwire,    pgb,    BEGIN,             ROLLBACK
            mywire,    myb,    START TRANSACTION, ROLLBACK
            mywire,    pgb,    BEGIN,             ROLLBACK
            mywire,    bridge, START TRANSACTION, ROLLBACK
            mywire,    bridge, BEGIN,             ROLLBACK
            mssqlwire, myb,    BEGIN TRAN,        ROLLBACK TRAN
            mssqlwire, pgb,    BEGIN TRAN,        ROLLBACK TRAN
            """)
    @Timeout(60)
    void anExplicitTransactionRollsBack(String front, String backend, String begin, String rollback) throws Exception {
        Path_ p = new Path_(front, backend);
        try (Connection c = p.client()) {
            int a = IDS.incrementAndGet();
            run(c, begin);
            run(c, "INSERT INTO " + p.table() + " (id) VALUES (" + a + ")");
            assertEquals(0, p.rows(a), "nothing is committed yet");
            run(c, rollback);
            assertEquals(0, p.rows(a), begin + " ... " + rollback);
            int b = IDS.incrementAndGet();
            insert(c, p, b);
            assertEquals(1, p.rows(b), "autocommit again afterwards");
        }
    }
}
