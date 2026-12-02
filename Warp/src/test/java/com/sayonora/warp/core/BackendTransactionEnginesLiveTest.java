package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.testsupport.RealAzureSqlEdge;
import com.sayonora.warp.testsupport.RealOracle;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The questions of {@link BackendTransactionLiveTest} asked of a real SQL Server (Azure SQL Edge) or Oracle backend,
 * one engine per run: {@code WARP_TEST_TXN_ENGINE=sqlserver} or {@code oracle}. The engine is a container started with
 * the {@code docker} CLI ({@code DOCKER_CONTEXT} chooses where). Front ends reach it by connect-time route, by schema
 * router rule and, where the engine has one, through its own front end's bridge mode.
 */
class BackendTransactionEnginesLiveTest {

    private static final String ENGINE = System.getenv("WARP_TEST_TXN_ENGINE");
    private static final String BRIDGE_PASSWORD = "BridgePass123";
    private static final AtomicInteger IDS = new AtomicInteger(1000);

    private static RealPostgres control;
    private static AutoCloseable server;
    private static String directUrl;
    private static String directUser;
    private static String directPassword;
    private static String adminUrl;
    private static String adminUser;
    private static String adminPassword;
    private static WarpProcess routedWarp;
    private static WarpProcess bridgeWarp;

    private static boolean oracle() {
        return "oracle".equals(ENGINE);
    }

    /** The schema a router rule watches for; on Oracle it is the connecting user's own. */
    private static String ruleSchema() {
        return oracle() ? "txu" : "ruled";
    }

    private static List<String> tables() {
        return List.of("t_pgwire", "t_mywire", "t_mssqlwire", "t_orawire", "t_bridge");
    }

    @BeforeAll
    static void start() throws Exception {
        assumeTrue("sqlserver".equals(ENGINE) || oracle(), "set WARP_TEST_TXN_ENGINE=sqlserver or oracle");
        control = RealPostgres.start();
        try (Connection c = DriverManager.getConnection(control.jdbcUrl(), control.username(), control.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE DATABASE warp_bridge");
            st.execute("CREATE TABLE t_default (id int PRIMARY KEY)");
        }
        if (oracle()) {
            startOracle();
        } else {
            startSqlServer();
        }
    }

    private static void startSqlServer() throws Exception {
        RealAzureSqlEdge sql = RealAzureSqlEdge.start();
        server = sql;
        sql.createDatabase("txdb");
        adminUrl = sql.masterJdbcUrl();
        adminUser = sql.username();
        adminPassword = sql.password();
        directUrl = sql.masterJdbcUrl() + ";databaseName=txdb";
        directUser = sql.username();
        directPassword = sql.password();
        try (Connection c = admin(); Statement st = c.createStatement()) {
            // so that a look from outside sees committed rows instead of waiting for the transaction's locks
            st.execute("ALTER DATABASE txdb SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE");
        }
        // two shards of one table, as two backends on two databases
        sql.createDatabase("txdb2");
        try (Connection c = admin(); Statement st = c.createStatement()) {
            st.execute("ALTER DATABASE txdb2 SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE");
            for (int shard = 1; shard <= 2; shard++) {
                String table = (shard == 1 ? "txdb" : "txdb2") + ".dbo.shard_t";
                st.execute("CREATE TABLE " + table + " (id int PRIMARY KEY, val int)");
                st.execute("INSERT INTO " + table + " VALUES (" + shard + ", 0)");
            }
        }
        try (Connection c = direct(); Statement st = c.createStatement()) {
            st.execute("CREATE SCHEMA ruled");
            for (String table : tables()) {
                st.execute("CREATE TABLE " + table + " (id int PRIMARY KEY)");
                st.execute("CREATE TABLE ruled." + table + " (id int PRIMARY KEY)");
            }
            st.execute("CREATE TABLE fw_log (n int)");
            st.execute("CREATE PROCEDURE bump AS INSERT INTO fw_log VALUES (1)");
        }
        try (Connection c = DriverManager.getConnection(control.jdbcUrl(), control.username(), control.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE SCHEMA other");
            st.execute("CREATE TABLE other.t_default (id int PRIMARY KEY)");
        }
        String secondShard = (sql.masterJdbcUrl() + ";databaseName=txdb2").replace(";", "%3B");
        routedWarp = routed("msb", directUrl, directUser, directPassword,
                // a second routed backend, one that does have two-phase commit, and the second shard
                ";pgb=" + control.jdbcUrl() + "|" + control.username() + "|" + control.password()
                        + ";msb2=" + secondShard + "|" + sql.username() + "|" + sql.password(),
                ",other:pgb", "shard_t:list:id:msb=1;msb2=2");
        bridgeWarp = base("warp_bridge")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .env("WARP_MSSQLWIRE_BACKEND_MODE", "bridge")
                .env("WARP_MSSQL_HOST", "127.0.0.1")
                .env("WARP_MSSQL_PORT", String.valueOf(sql.port()))
                .env("WARP_MSSQL_DATABASE", "txdb")
                .env("WARP_MSSQL_USER", sql.username())
                .env("WARP_MSSQL_PASSWORD", sql.password())
                .start();
    }

    private static void startOracle() throws Exception {
        RealOracle db = RealOracle.start();
        server = db;
        db.createSchema("txu", "txp");
        adminUrl = db.sysJdbcUrl();
        adminUser = db.sysUsername();
        adminPassword = db.sysPassword();
        directUrl = db.jdbcUrl();
        directUser = "txu";
        directPassword = "txp";
        try (Connection c = direct(); Statement st = c.createStatement()) {
            for (String table : tables()) {
                st.execute("CREATE TABLE " + table + " (id number(10) PRIMARY KEY)");
            }
        }
        try (Connection c = admin(); Statement st = c.createStatement()) {
            st.execute("CREATE USER app_user1 IDENTIFIED BY \"" + BRIDGE_PASSWORD + "\"");
            st.execute("GRANT CREATE SESSION TO app_user1");
            st.execute("GRANT SELECT, INSERT ON txu.t_bridge TO app_user1");
        }
        routedWarp = routed("orb", directUrl, directUser, directPassword, "", "", "");
        bridgeWarp = base("warp_bridge")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .env("WARP_ORACLE_BACKEND_MODE", "bridge")
                .env("WARP_ORACLE_HOST", db.host())
                .env("WARP_ORACLE_PORT", String.valueOf(db.port()))
                .env("WARP_ORACLE_SERVICE", db.serviceName())
                .env("WARP_ORACLE_USER", "txu")
                .env("WARP_ORACLE_PASSWORD", "txp")
                .env("WARP_ORACLE_BRIDGE_LOGIN_CREDENTIALS", "app_user1=" + BRIDGE_PASSWORD)
                // small, so that a connection the bridge failed to give back soon leaves none
                .env("WARP_ORACLE_BRIDGE_POOL_SIZE", "3")
                .start();
    }

    private static WarpProcess routed(String name, String url, String user, String password, String moreBackends,
            String moreRules, String tableShards) throws Exception {
        String backends = "default=" + control.jdbcUrl() + "|" + control.username() + "|" + control.password()
                + ";" + name + "=" + url.replace(";", "%3B") + "|" + user + "|" + password + moreBackends;
        return base(control.database())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .env("WARP_BACKENDS", backends)
                .env("WARP_ROUTER_SCHEMA_RULES", ruleSchema() + ":" + name + moreRules)
                .env("WARP_TABLE_SHARDS", tableShards)
                .start();
    }

    private static WarpProcess.Builder base(String controlDatabase) {
        return WarpProcess.builder()
                .pgBackend(control.host(), control.port(), controlDatabase, control.username(), control.password())
                .frontend("mcp", "WARP_MCP_PORT")
                .env("WARP_POOL_MAX_SIZE", "6")
                .env("WARP_POOL_CONNECT_TIMEOUT_MS", "5000")
                .env("WARP_OTEL_ENDPOINT", "disabled");
    }

    @AfterAll
    static void stop() throws Exception {
        if (observer != null) {
            observer.close();
        }
        if (bridgeWarp != null) {
            bridgeWarp.close();
        }
        if (routedWarp != null) {
            routedWarp.close();
        }
        if (server != null) {
            server.close();
        }
        if (control != null) {
            control.close();
        }
    }

    private static Connection direct() throws SQLException {
        return DriverManager.getConnection(directUrl, directUser, directPassword);
    }

    private static Connection observer;

    /** One connection, in autocommit, for every look at the engine: Oracle Free's listener refuses a churn of new ones. */
    private static synchronized Connection observer() throws SQLException {
        if (observer == null) {
            observer = direct();
        }
        return observer;
    }

    private static Connection admin() throws SQLException {
        return DriverManager.getConnection(adminUrl, adminUser, adminPassword);
    }

    /** A front end and how its statements get to the engine: {@code routed}, {@code by-rule} or {@code bridge}. */
    private record Via(String front, String way) {

        String table() {
            if ("bridge".equals(way)) {
                return oracle() ? "txu.t_bridge" : "t_bridge";
            }
            return ("by-rule".equals(way) ? ruleSchema() + "." : "") + "t_" + front;
        }

        Connection client() throws SQLException {
            boolean bridge = "bridge".equals(way);
            WarpProcess w = bridge ? bridgeWarp : routedWarp;
            String database = bridge ? "txdb" : "by-rule".equals(way) ? control.database() : oracle() ? "orb" : "msb";
            String url = switch (front) {
                case "pgwire" -> "jdbc:postgresql://localhost:" + w.port("pgwire") + "/" + database;
                case "mywire" -> "jdbc:mysql://localhost:" + w.port("mywire") + "/" + database
                        + "?useSSL=false&allowPublicKeyRetrieval=true&useServerPrepStmts=true";
                case "mssqlwire" -> "jdbc:sqlserver://localhost:" + w.port("mssqlwire")
                        + ";encrypt=false;trustServerCertificate=true;databaseName=" + database;
                case "orawire" -> "jdbc:oracle:thin:@//localhost:" + w.port("orawire") + "/"
                        + (bridge ? "FREEPDB1" : database);
                default -> throw new IllegalArgumentException(front);
            };
            if (bridge && oracle()) {
                return DriverManager.getConnection(url, "app_user1", BRIDGE_PASSWORD);
            }
            return DriverManager.getConnection(url, control.username(), control.password());
        }

        /** Committed rows, seen straight on the engine. */
        long rows(int id) throws SQLException {
            return count(observer(), "SELECT count(*) FROM " + table() + " WHERE id = " + id);
        }

        @Override
        public String toString() {
            return front + " " + way;
        }
    }

    static Stream<Via> everyWay() {
        List<Via> ways = new ArrayList<>();
        for (String front : List.of("pgwire", "mywire", "mssqlwire", "orawire")) {
            ways.add(new Via(front, "routed"));
            ways.add(new Via(front, "by-rule"));
        }
        ways.add(new Via(oracle() ? "orawire" : "mssqlwire", "bridge"));
        return ways.stream();
    }

    static Stream<Via> byRule() {
        return Stream.of("pgwire", "mywire", "mssqlwire", "orawire").map(front -> new Via(front, "by-rule"));
    }

    /** Closing an Oracle JDBC connection commits, so orawire has no such case. */
    static Stream<Via> closable() {
        return everyWay().filter(v -> !"orawire".equals(v.front()));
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

    private static void insert(Connection c, Via v, int id) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + v.table() + " (id) VALUES (?)")) {
            ps.setInt(1, id);
            ps.executeUpdate();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("everyWay")
    @Timeout(90)
    void rollbackUndoesAndCommitKeeps(Via v) throws Exception {
        try (Connection c = v.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            int b = IDS.incrementAndGet();
            insert(c, v, a);
            run(c, "INSERT INTO " + v.table() + " (id) VALUES (" + b + ")");
            assertEquals(0, v.rows(a) + v.rows(b), "nothing is committed before the client says so");
            // the column is named because orawire cannot yet describe SQL Server's unnamed one
            assertEquals(2, count(c, "SELECT count(*) AS n FROM " + v.table() + " WHERE id IN (" + a + "," + b + ")"),
                    "the transaction reads its own writes");
            c.rollback();
            assertEquals(0, v.rows(a) + v.rows(b), "ROLLBACK undoes both");

            int d = IDS.incrementAndGet();
            int e = IDS.incrementAndGet();
            insert(c, v, d);
            insert(c, v, e);
            assertEquals(0, v.rows(d) + v.rows(e), "second transaction is held too");
            c.commit();
            assertEquals(2, v.rows(d) + v.rows(e), "COMMIT keeps both");
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("everyWay")
    @Timeout(90)
    void autocommitWritesAreCommittedAtOnceAlsoAfterAnotherSessionsTransaction(Via v) throws Exception {
        try (Connection c = v.client()) {
            c.setAutoCommit(false);
            insert(c, v, IDS.incrementAndGet());
            c.rollback();
            c.setAutoCommit(true);
            int a = IDS.incrementAndGet();
            insert(c, v, a);
            assertEquals(1, v.rows(a), "same session, back in autocommit");
        }
        for (int i = 0; i < 8; i++) {
            try (Connection c = v.client()) {
                int a = IDS.incrementAndGet();
                insert(c, v, a);
                assertEquals(1, v.rows(a), "new session " + i);
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("closable")
    @Timeout(90)
    void closingWithoutCommitRollsBack(Via v) throws Exception {
        int a = IDS.incrementAndGet();
        try (Connection c = v.client()) {
            c.setAutoCommit(false);
            insert(c, v, a);
        }
        Thread.sleep(1000);
        assertEquals(0, v.rows(a), "closed without COMMIT");
        try (Connection c = v.client()) {
            insert(c, v, a);
        }
        assertEquals(1, v.rows(a), "and no lock is left behind");
    }

    @ParameterizedTest(name = "default + {0}")
    @MethodSource("byRule")
    @Timeout(90)
    void aTransactionOverTheDefaultAndARuledBackendEndsOnBoth(Via v) throws Exception {
        try (Connection c = v.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            run(c, "INSERT INTO t_default (id) VALUES (" + a + ")");
            insert(c, v, a);
            assertEquals(0, onDefault(a) + v.rows(a), "held on both");
            c.rollback();
            assertEquals(0, onDefault(a) + v.rows(a), "ROLLBACK undoes both");
            int b = IDS.incrementAndGet();
            insert(c, v, b);
            run(c, "INSERT INTO t_default (id) VALUES (" + b + ")");
            c.commit();
            assertEquals(1, onDefault(b), "COMMIT keeps the default backend's row");
            assertEquals(1, v.rows(b), "and the routed one");
        }
    }

    private static long onDefault(int id) throws SQLException {
        try (Connection c = DriverManager.getConnection(control.jdbcUrl(), control.username(), control.password())) {
            return count(c, "SELECT count(*) FROM t_default WHERE id = " + id);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("everyWay")
    @Timeout(120)
    void transactionsDoNotLeaveBackendConnectionsBehind(Via v) throws Exception {
        String sessions = oracle() ? "SELECT count(*) FROM v$session WHERE username = 'TXU'"
                : "SELECT count(*) FROM sys.dm_exec_sessions WHERE is_user_process = 1";
        try (Connection c = v.client(); Connection admin = admin()) {
            c.setAutoCommit(false);
            for (int i = 0; i < 4; i++) {
                insert(c, v, IDS.incrementAndGet());
                c.commit();
            }
            long before = count(admin, sessions);
            for (int i = 0; i < 25; i++) {
                insert(c, v, IDS.incrementAndGet());
                if (i % 2 == 0) {
                    c.commit();
                } else {
                    c.rollback();
                }
            }
            Thread.sleep(1000);
            long after = count(admin, sessions);
            assertTrue(after <= before + 4, "backend sessions grew from " + before + " to " + after);
        }
    }

    /**
     * A stock SQL Server has no XA, so a transaction there is a local one and cannot also reach another routed backend:
     * the statement that would make it span two is refused, in whichever order they come.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("byRule")
    @Timeout(90)
    void aTransactionCannotSpanSqlServerWithoutXaAndAnotherRoutedBackend(Via v) throws Exception {
        assumeTrue("sqlserver".equals(ENGINE), "SQL Server only");
        for (boolean sqlServerFirst : new boolean[] {true, false}) {
            try (Connection c = v.client()) {
                c.setAutoCommit(false);
                int a = IDS.incrementAndGet();
                String other = "INSERT INTO other.t_default (id) VALUES (" + a + ")";
                String sqlServer = "INSERT INTO " + v.table() + " (id) VALUES (" + a + ")";
                run(c, sqlServerFirst ? sqlServer : other);
                SQLException refused =
                        assertThrows(SQLException.class, () -> run(c, sqlServerFirst ? other : sqlServer));
                assertTrue(refused.getMessage().contains("two-phase commit"), refused.getMessage());
                c.rollback();
                assertEquals(0, v.rows(a) + onOther(a), "nothing is left behind");
            }
        }
    }

    /** A transaction can hold only one SQL Server without XA, so a write that needs both shards must leave nothing. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("byRule")
    @Timeout(90)
    void aShardedWriteOverTwoSqlServersWithoutXaLeavesNothingInATransaction(Via v) throws Exception {
        assumeTrue("sqlserver".equals(ENGINE), "SQL Server only");
        try (Connection c = v.client()) {
            run(c, "UPDATE shard_t SET val = 0");
            assertEquals(0, shardSum());
            c.setAutoCommit(false);
            SQLException refused = assertThrows(SQLException.class, () -> run(c, "UPDATE shard_t SET val = 1"));
            assertTrue(refused.getMessage().contains("two-phase commit"), refused.getMessage());
            try {
                c.commit();
            } catch (SQLException saidSo) {
                c.rollback(); // pgjdbc reports a COMMIT that could only roll back
            }
            assertEquals(0, shardSum(), "the shard it did reach is not committed");
            run(c, "UPDATE shard_t SET val = 5 WHERE id = 2");
            c.rollback();
            assertEquals(0, shardSum(), "a write to one shard rolls back");
            run(c, "UPDATE shard_t SET val = 5 WHERE id = 2");
            c.commit();
            assertEquals(5, shardSum(), "and commits");
            c.setAutoCommit(true);
            run(c, "UPDATE shard_t SET val = 1");
            assertEquals(2, shardSum(), "outside a transaction both shards are written");
        }
    }

    private static long shardSum() throws SQLException {
        return count(observer(), "SELECT (SELECT sum(val) FROM txdb.dbo.shard_t) + (SELECT sum(val) FROM txdb2.dbo.shard_t)");
    }

    private static long onOther(int id) throws SQLException {
        try (Connection c = DriverManager.getConnection(control.jdbcUrl(), control.username(), control.password())) {
            return count(c, "SELECT count(*) FROM other.t_default WHERE id = " + id);
        }
    }

    // ---- SQL Server bridge: the backend's own transaction statements ----

    private static Via sqlServerBridge() {
        assumeTrue("sqlserver".equals(ENGINE), "SQL Server only");
        return new Via("mssqlwire", "bridge");
    }

    private static long procedureWrites() throws SQLException {
        return count(observer(), "SELECT count(*) FROM fw_log");
    }

    @Test
    @Timeout(90)
    void bridgeRollbackUndoesAProcedureWrite() throws Exception {
        Via v = sqlServerBridge();
        try (Connection c = v.client()) {
            c.setAutoCommit(false);
            long before = procedureWrites();
            run(c, "EXEC bump");
            try (CallableStatement cs = c.prepareCall("{call bump}")) {
                cs.execute();
            }
            assertEquals(before, procedureWrites(), "nothing is committed before the client says so");
            c.rollback();
            assertEquals(before, procedureWrites(), "ROLLBACK undoes it");
            run(c, "EXEC bump");
            c.commit();
            assertEquals(before + 1, procedureWrites(), "COMMIT keeps it");
        }
    }

    @Test
    @Timeout(90)
    void bridgeBeginSavepointsAndNestingMeanWhatTheyMeanOnSqlServer() throws Exception {
        Via v = sqlServerBridge();
        try (Connection c = v.client()) {
            int a = IDS.incrementAndGet();
            run(c, "BEGIN TRAN");
            run(c, "INSERT INTO t_bridge (id) VALUES (" + a + ")");
            assertEquals(0, v.rows(a), "held");
            run(c, "ROLLBACK TRAN");
            assertEquals(0, v.rows(a), "BEGIN TRAN ... ROLLBACK TRAN");

            int b = IDS.incrementAndGet();
            run(c, "BEGIN TRANSACTION");
            run(c, "BEGIN TRANSACTION");
            run(c, "INSERT INTO t_bridge (id) VALUES (" + b + ")");
            run(c, "COMMIT TRANSACTION");
            assertEquals(0, v.rows(b), "the outer transaction is still open");
            run(c, "COMMIT TRANSACTION");
            assertEquals(1, v.rows(b));

            int d = IDS.incrementAndGet();
            insert(c, v, d);
            assertEquals(1, v.rows(d), "autocommit again");

            c.setAutoCommit(false);
            int e = IDS.incrementAndGet();
            int f = IDS.incrementAndGet();
            insert(c, v, e);
            Savepoint s = c.setSavepoint("s1");
            insert(c, v, f);
            c.rollback(s);
            assertEquals(0, v.rows(e), "still one open transaction");
            assertThrows(SQLException.class, () -> insert(c, v, e));
            c.commit();
            assertEquals(1, v.rows(e), "a failed statement leaves the rest of the transaction alone");
            assertEquals(0, v.rows(f), "the row after the savepoint");
        }
    }

    @Test
    @Timeout(90)
    void anotherSessionIsNotDrawnIntoAnOpenSqlServerBridgeTransaction() throws Exception {
        Via v = sqlServerBridge();
        for (String begin : List.of("BEGIN TRAN", "SET IMPLICIT_TRANSACTIONS ON")) {
            try (Connection a = v.client(); Connection b = v.client()) {
                run(a, begin);
                int mine = IDS.incrementAndGet();
                run(a, "INSERT INTO t_bridge (id) VALUES (" + mine + ")");
                int theirs = IDS.incrementAndGet();
                insert(b, v, theirs);
                assertEquals(1, v.rows(theirs), begin + ": the other session is in autocommit");
                assertEquals(0, v.rows(mine), begin + ": held");
                run(a, "ROLLBACK TRAN");
                assertEquals(0, v.rows(mine));
                assertEquals(1, v.rows(theirs));
            }
        }
    }

    @Test
    @Timeout(90)
    void bridgeTransactionRunsAtTheIsolationLevelTheClientSet() throws Exception {
        Via v = sqlServerBridge();
        String level = "SELECT CAST(transaction_isolation_level AS int) FROM sys.dm_exec_sessions WHERE session_id = @@SPID";
        try (Connection c = v.client()) {
            c.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            c.setAutoCommit(false);
            for (int i = 0; i < 3; i++) {
                assertEquals(4, count(c, level), "serializable");
                c.commit();
            }
        }
    }

    @Test
    @Timeout(90)
    void losingTheSqlServerConnectionInATransactionEndsTheSession() throws Exception {
        Via v = sqlServerBridge();
        try (Connection c = v.client()) {
            c.setAutoCommit(false);
            int a = IDS.incrementAndGet();
            insert(c, v, a);
            long spid = count(c, "SELECT CAST(@@SPID AS int)");
            try (Connection admin = admin()) {
                run(admin, "KILL " + spid);
            }
            int b = IDS.incrementAndGet();
            assertThrows(SQLException.class, () -> insert(c, v, b));
            assertThrows(SQLException.class, () -> insert(c, v, b));
            assertThrows(SQLException.class, c::commit);
            assertEquals(0, v.rows(a) + v.rows(b), "nothing of the transaction, and nothing after it");
        }
    }
}
