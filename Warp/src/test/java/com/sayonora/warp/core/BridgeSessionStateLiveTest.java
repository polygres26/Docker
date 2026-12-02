package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.mysql.cj.NativeSession;
import com.mysql.cj.jdbc.JdbcConnection;
import com.mysql.cj.protocol.a.NativeMessageBuilder;
import com.mysql.cj.protocol.a.NativeProtocol;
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
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * In mywire's bridge mode, is what a client leaves on its backend connection (database, variables, {@code SET} options,
 * temporary tables, locks) still there for its next statement, and never there for anybody else? Connector/J against a real
 * MySQL (needs {@code WARP_TEST_MYSQL_BIN}, a MySQL bin directory), through a Warp whose pool is only {@value #POOL}
 * connections wide, so that sessions have to share them.
 */
@Timeout(120)
class BridgeSessionStateLiveTest {

    private static final int POOL = 3;

    private static RealPostgres control;
    private static LocalMySql mysql;
    private static WarpProcess warp;
    private static String defaultSqlMode;

    @BeforeAll
    static void start() throws Exception {
        String bin = System.getenv("WARP_TEST_MYSQL_BIN");
        assumeTrue(bin != null && !bin.isBlank(), "set WARP_TEST_MYSQL_BIN");
        control = RealPostgres.start();
        Path base = Files.createTempDirectory("warp-state-mysql-");
        mysql = LocalMySql.create(bin, base, "m", LocalPostgres.freePort(), 7);
        mysql.exec("SET GLOBAL log_bin_trust_function_creators=1", "SET GLOBAL lock_wait_timeout=2",
                "SET GLOBAL time_zone='+00:00'", "CREATE DATABASE txdb", "CREATE DATABASE otherdb",
                "CREATE TABLE txdb.place (name varchar(20))", "INSERT INTO txdb.place VALUES ('txdb')",
                "CREATE TABLE otherdb.place (name varchar(20))", "INSERT INTO otherdb.place VALUES ('otherdb')",
                "CREATE TABLE txdb.t_cached (id int PRIMARY KEY, name varchar(20))",
                "INSERT INTO txdb.t_cached VALUES (1, 'txdb')",
                "CREATE TABLE otherdb.t_cached (id int PRIMARY KEY, name varchar(20))",
                "INSERT INTO otherdb.t_cached VALUES (1, 'otherdb')",
                "CREATE TABLE txdb.locked (id int)", "CREATE TABLE txdb.free_table (id int)",
                "CREATE TABLE txdb.auto_t (id int AUTO_INCREMENT PRIMARY KEY, note varchar(20))",
                "CREATE TABLE txdb.child (parent int)", "CREATE TABLE txdb.seq (n int)", "INSERT INTO txdb.seq VALUES (500)",
                "CREATE TABLE txdb.watched (id int)",
                "CREATE TRIGGER txdb.watched_bi BEFORE INSERT ON txdb.watched FOR EACH ROW SET @from_trigger = NEW.id",
                "CREATE FUNCTION txdb.remember(v int) RETURNS int NO SQL BEGIN SET @from_function = v; RETURN v; END",
                "CREATE PROCEDURE txdb.make_temp() BEGIN CREATE TEMPORARY TABLE from_procedure (i int); END",
                "CREATE PROCEDURE txdb.set_and_fail() BEGIN SET @before_failing = 9; "
                        + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'boom'; END",
                "CREATE PROCEDURE txdb.only_reads() BEGIN SELECT count(*) FROM place; END",
                "CREATE PROCEDURE txdb.add_row() BEGIN INSERT INTO auto_t (note) VALUES ('proc'); END");
        try (Connection c = mysql.conn(); Statement st = c.createStatement()) {
            defaultSqlMode = one(c, "SELECT @@global.sql_mode");
        }
        warp = WarpProcess.builder()
                .pgBackend(control.host(), control.port(), control.database(), control.username(), control.password())
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mcp", "WARP_MCP_PORT")
                .env("WARP_MYWIRE_BACKEND_MODE", "bridge")
                .env("WARP_MYSQL_HOST", "127.0.0.1")
                .env("WARP_MYSQL_PORT", String.valueOf(mysql.port()))
                .env("WARP_MYSQL_DATABASE", "txdb")
                .env("WARP_MYSQL_USER", "root")
                .env("WARP_MYSQL_PASSWORD", "")
                .env("WARP_POOL_MAX_SIZE", String.valueOf(POOL))
                .env("WARP_POOL_CONNECT_TIMEOUT_MS", "3000")
                .env("WARP_CACHE_TABLES", "t_cached")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
    }

    @AfterAll
    static void stop() {
        if (warp != null) {
            warp.close();
        }
        if (mysql != null) {
            mysql.stop();
        }
        if (control != null) {
            control.close();
        }
    }

    @Test
    void variablesAndSetOptionsStayWithTheirSession() throws Exception {
        String probe = "SELECT CONCAT_WS('|', IFNULL(@x, 'unset'), @@session.sql_mode, @@session.time_zone)";
        String clean = "unset|" + defaultSqlMode + "|+00:00";
        try (Connection a = client(); Connection b = client()) {
            run(a, "SET @x = 5");
            run(a, "SET SESSION sql_mode = ''");
            run(a, "SET time_zone = '+05:45'");
            for (int i = 0; i < 5; i++) {
                assertEquals("5||+05:45", one(a, probe), "the client's own state");
                assertEquals(clean, one(b, probe), "somebody else's");
            }
            // a transaction on top changes nothing about it
            a.setAutoCommit(false);
            run(a, "SET @x = 6");
            a.commit();
            a.setAutoCommit(true);
            assertEquals("6||+05:45", one(a, probe));
        }
        settle();
        assertEquals(Set.of(clean), askEveryPooledConnection(probe));
    }

    @Test
    void variablesAssignedInQueriesStayToo() throws Exception {
        String probe = "SELECT CONCAT_WS('|', IFNULL(@q, '-'), IFNULL(@r, '-'))";
        try (Connection a = client(); Connection b = client()) {
            one(a, "SELECT @q := 5");
            run(a, "SELECT name INTO @r FROM place");
            assertEquals("5|txdb", one(a, probe));
            assertEquals("-|-", one(b, probe));
        }
        settle();
        assertEquals(Set.of("-|-"), askEveryPooledConnection(probe));
    }

    @Test
    void useChangesTheDatabaseOfItsSessionOnly() throws Exception {
        String probe = "SELECT CONCAT(DATABASE(), '/', name) FROM place";
        try (Connection a = client(); Connection b = client()) {
            try (PreparedStatement ps = a.prepareStatement("SELECT name FROM place")) {
                assertEquals("txdb", one(ps));
                run(a, "USE otherdb");
                assertEquals("otherdb", one(ps), "a statement prepared before the USE");
            }
            for (int i = 0; i < 5; i++) {
                assertEquals("otherdb/otherdb", one(a, probe));
                assertEquals("txdb/txdb", one(b, probe));
            }
            a.setCatalog("txdb");
            assertEquals("txdb/txdb", one(a, probe));
            a.setCatalog("otherdb");
            assertEquals("otherdb/otherdb", one(a, probe));
        }
        settle();
        assertEquals(Set.of("txdb/txdb"), askEveryPooledConnection(probe));
    }

    /** What the {@code mysql} command line sends for {@code use db}. */
    @Test
    void theInitDatabaseCommandChangesTheDatabaseToo() throws Exception {
        try (Connection a = client(); Connection b = client()) {
            initDatabase(a, "otherdb");
            assertEquals("otherdb", one(a, "SELECT name FROM place"));
            assertEquals("txdb", one(b, "SELECT name FROM place"));
            assertThrows(Exception.class, () -> initDatabase(a, "no_such_db"));
            assertEquals("otherdb", one(a, "SELECT name FROM place"), "a refused change changes nothing");
            assertThrows(SQLException.class, () -> run(a, "USE no_such_db"));
            assertEquals("otherdb", one(a, "SELECT name FROM place"));
        }
        settle();
        assertEquals(Set.of("txdb"), askEveryPooledConnection("SELECT DATABASE()"));
    }

    @Test
    void temporaryTablesBelongToTheirSession() throws Exception {
        try (Connection a = client(); Connection b = client()) {
            run(a, "CREATE TEMPORARY TABLE scratch (id int, label varchar(10))");
            run(a, "INSERT INTO scratch VALUES (1, 'a')");
            run(a, "CREATE TEMPORARY TABLE place (name varchar(20))"); // hides the real one
            run(a, "INSERT INTO place VALUES ('temporary')");
            for (int i = 0; i < 5; i++) {
                assertEquals("1", one(a, "SELECT count(*) FROM scratch"));
                assertEquals("temporary", one(a, "SELECT name FROM place"));
                assertEquals("txdb", one(b, "SELECT name FROM place"));
                assertThrows(SQLException.class, () -> one(b, "SELECT count(*) FROM scratch"));
            }
            try (PreparedStatement ps = a.prepareStatement("SELECT id, label FROM scratch WHERE id = ?")) {
                ps.setInt(1, 1);
                try (ResultSet rs = ps.executeQuery()) {
                    assertEquals(2, rs.getMetaData().getColumnCount());
                    assertTrue(rs.next());
                    assertEquals("a", rs.getString(2));
                }
            }
        }
        settle();
        assertEquals(Set.of("txdb"), askEveryPooledConnection("SELECT name FROM place"));
        try (Connection c = client()) {
            assertThrows(SQLException.class, () -> one(c, "SELECT count(*) FROM scratch"));
        }
    }

    @Test
    void lockedTablesStayLockedForOthersUntilUnlockedOrGone() throws Exception {
        try (Connection a = client(); Connection b = client()) {
            run(a, "LOCK TABLES locked WRITE");
            run(a, "INSERT INTO locked VALUES (1)");
            SQLException blocked = assertThrows(SQLException.class, () -> run(b, "INSERT INTO locked VALUES (2)"));
            // MySQL's "lock wait timeout", which the driver files under SQLSTATE 40001 and Warp words as a deadlock
            assertTrue(blocked.getMessage().toLowerCase().matches("(?s).*(lock wait timeout|deadlock found).*"),
                    blocked.getMessage());
            run(b, "INSERT INTO free_table VALUES (1)"); // b is not on a connection that holds the lock
            // a is still on it: under LOCK TABLES, MySQL refuses it the tables it did not lock
            assertThrows(SQLException.class, () -> one(a, "SELECT count(*) FROM free_table"));
            run(a, "INSERT INTO locked VALUES (3)");
            run(a, "UNLOCK TABLES");
            run(b, "INSERT INTO locked VALUES (4)");
        }
        try (Connection a = client()) {
            run(a, "LOCK TABLES locked WRITE"); // and leaves without UNLOCK TABLES
        }
        settle();
        askEveryPooledConnection("SELECT count(*) FROM free_table"); // none is still under LOCK TABLES
        try (Connection b = client()) {
            run(b, "INSERT INTO locked VALUES (5)");
        }
    }

    @Test
    void userLocksAndPreparedStatementsStayWithTheirSession() throws Exception {
        try (Connection a = client(); Connection b = client()) {
            assertEquals("1", one(a, "SELECT GET_LOCK('job', 0)"));
            assertEquals("0", one(b, "SELECT GET_LOCK('job', 0)"));
            run(a, "PREPARE add_one FROM 'SELECT ? + 1'");
            run(a, "SET @n = 1");
            assertEquals("2", one(a, "EXECUTE add_one USING @n"));
            assertThrows(SQLException.class, () -> one(b, "EXECUTE add_one USING @n"));
            assertEquals("1", one(a, "SELECT RELEASE_LOCK('job')"));
            assertEquals("1", one(a, "SELECT GET_LOCK('job', 0)"));
        }
        settle();
        assertEquals(Set.of("1"), askEveryPooledConnection("SELECT IS_FREE_LOCK('job')"), "released when its holder left");
    }

    /** Nothing in the statements' own text says they leave anything: the server's session tracking does. */
    @Test
    void stateMadeInsideRoutinesAndTriggersStaysToo() throws Exception {
        String probe = "SELECT CONCAT_WS('|', IFNULL(@from_function, '-'), IFNULL(@from_trigger, '-'), "
                + "IFNULL(@before_failing, '-'))";
        try (Connection a = client(); Connection b = client()) {
            one(a, "SELECT remember(7)");
            assertEquals("7|-|-", one(a, probe));
            run(a, "INSERT INTO watched VALUES (8)");
            assertEquals("7|8|-", one(a, probe));
            assertEquals("-|-|-", one(b, probe));
        }
        try (Connection a = client(); Connection b = client()) {
            run(a, "CALL make_temp()");
            run(a, "INSERT INTO from_procedure VALUES (1)");
            assertEquals("1", one(a, "SELECT count(*) FROM from_procedure"));
            assertThrows(SQLException.class, () -> one(b, "SELECT count(*) FROM from_procedure"));
        }
        try (Connection a = client(); Connection b = client()) {
            assertThrows(SQLException.class, () -> run(a, "CALL set_and_fail()"));
            assertEquals("-|-|9", one(a, probe));
            assertEquals("-|-|-", one(b, probe));
        }
        settle();
        assertEquals(Set.of("-|-|-"), askEveryPooledConnection(probe));
    }

    @Test
    void lastInsertIdFollowsItsSession() throws Exception {
        try (Connection a = client(); Connection b = client()) {
            long first = insert(a, "INSERT INTO auto_t (note) VALUES ('a')");
            for (int i = 0; i < 2 * POOL; i++) {
                insert(b, "INSERT INTO auto_t (note) VALUES ('b')");
            }
            assertEquals(String.valueOf(first), one(a, "SELECT LAST_INSERT_ID()"));
            run(a, "INSERT INTO child VALUES (LAST_INSERT_ID())");
            assertEquals(1, mysql.scalar("SELECT count(*) FROM txdb.child WHERE parent = " + first));
            // an id the client chose does not move it
            run(a, "INSERT INTO auto_t (id, note) VALUES (91000, 'explicit')");
            assertEquals(String.valueOf(first), one(a, "SELECT @@identity"));
            try (Connection fresh = client()) {
                assertEquals("0", one(fresh, "SELECT LAST_INSERT_ID()"), "a new session has generated nothing");
                run(fresh, "INSERT INTO auto_t (id, note) VALUES (92000, 'explicit')");
                assertEquals("0", one(fresh, "SELECT LAST_INSERT_ID()"));
            }
            // inside a transaction, a generated id followed by a chosen one
            a.setAutoCommit(false);
            long inTransaction = insert(a, "INSERT INTO auto_t (note) VALUES ('t')");
            run(a, "INSERT INTO auto_t (id, note) VALUES (93000, 'explicit')");
            assertEquals(String.valueOf(inTransaction), one(a, "SELECT LAST_INSERT_ID()"));
            a.commit();
            a.setAutoCommit(true);
            assertEquals(String.valueOf(inTransaction), one(a, "SELECT LAST_INSERT_ID()"));
            // set by an expression, and by a procedure
            run(a, "UPDATE seq SET n = LAST_INSERT_ID(n + 1)");
            insert(b, "INSERT INTO auto_t (note) VALUES ('b')");
            assertEquals("501", one(a, "SELECT LAST_INSERT_ID()"));
            run(a, "CALL add_row()");
            long fromProcedure = mysql.scalar("SELECT max(id) FROM txdb.auto_t WHERE note = 'proc'");
            insert(b, "INSERT INTO auto_t (note) VALUES ('b')");
            assertEquals(String.valueOf(fromProcedure), one(a, "SELECT LAST_INSERT_ID()"));
        }
    }

    /** What drivers send when they connect, statements that change nothing, inserts and reading procedures must not tie
     * a session to a connection: many more sessions than the pool is wide stay open and keep working. */
    @Test
    void sessionsThatLeaveNothingStillShareThePool() throws Exception {
        List<Connection> sessions = new ArrayList<>();
        try {
            for (int i = 0; i < 4 * POOL; i++) {
                Connection c = client();
                sessions.add(c);
                run(c, "SET NAMES utf8mb4");
                run(c, "USE txdb");
                run(c, "SET SESSION sql_mode = @@global.sql_mode, time_zone = '+00:00'");
                c.setCatalog("txdb");
                c.setAutoCommit(true);
                insert(c, "INSERT INTO auto_t (note) VALUES ('many')");
                one(c, "SELECT LAST_INSERT_ID()");
                run(c, "CALL only_reads()");
                run(c, "CREATE TABLE ddl_" + i + " (id int)");
                run(c, "ALTER TABLE ddl_" + i + " ADD COLUMN v int");
                run(c, "TRUNCATE TABLE ddl_" + i);
                run(c, "ANALYZE TABLE ddl_" + i);
                run(c, "SHOW TABLES");
                run(c, "SELECT count(*) FROM information_schema.columns WHERE table_schema = DATABASE()");
                run(c, "DROP TABLE ddl_" + i);
                c.setAutoCommit(false);
                one(c, "SELECT count(*) FROM place");
                c.commit();
                c.setAutoCommit(true);
            }
            for (Connection c : sessions) {
                assertEquals("txdb", one(c, "SELECT name FROM place"));
            }
        } finally {
            for (Connection c : sessions) {
                c.close();
            }
        }
    }

    /** The result cache is shared: a session whose connection says something else about the same SQL has to stay out. */
    @Test
    void theResultCacheDoesNotCrossSessionState() throws Exception {
        String query = "SELECT name FROM t_cached WHERE id = 1";
        try (Connection a = client(); Connection b = client()) {
            assertEquals("txdb", one(b, query));
            assertEquals("txdb", one(b, query)); // cached now
            run(a, "USE otherdb");
            assertEquals("otherdb", one(a, query), "not the cached row of another database");
            assertEquals("txdb", one(b, query));
        }
        settle();
        mysql.exec("UPDATE txdb.t_cached SET name = 'txdb2' WHERE id = 1"); // past Warp: only the cache still says txdb
        try (Connection a = client(); Connection b = client()) {
            run(a, "CREATE TEMPORARY TABLE t_cached (id int PRIMARY KEY, name varchar(20))");
            run(a, "INSERT INTO t_cached VALUES (2, 'private'), (1, 'private')");
            assertEquals("private", one(a, query));
            assertNotEquals("private", one(b, query), "a temporary table's row served to another session");
        } finally {
            mysql.exec("UPDATE txdb.t_cached SET name = 'txdb' WHERE id = 1");
        }
    }

    @Test
    void aSessionKeepsOneConnectionAndNobodyElseGetsIt() throws Exception {
        try (Connection a = client()) {
            run(a, "SET @mine = 1");
            String id = one(a, "SELECT CONNECTION_ID()");
            for (int i = 0; i < 3; i++) {
                assertEquals(id, one(a, "SELECT CONNECTION_ID()"));
                for (String other : askEveryPooledConnection("SELECT CONNECTION_ID()", POOL - 1)) {
                    assertNotEquals(id, other);
                }
            }
        }
    }

    @Test
    void aSessionWhoseStateIsGoneIsNotCarriedOn() throws Exception {
        try (Connection a = client()) {
            run(a, "SET @mine = 1");
            mysql.exec("KILL " + one(a, "SELECT CONNECTION_ID()"));
            assertThrows(SQLException.class, () -> one(a, "SELECT @mine"));
            assertThrows(SQLException.class, () -> one(a, "SELECT 1"));
            assertFalse(a.isValid(2), "carrying on would run the client's statements without what it set");
        }
    }

    // ---------------------------------------------------------------------------------------------

    private static Connection client() throws SQLException {
        return DriverManager.getConnection("jdbc:mysql://localhost:" + warp.port("mywire")
                + "/txdb?useSSL=false&allowPublicKeyRetrieval=true&useServerPrepStmts=true", control.username(),
                control.password());
    }

    private static void initDatabase(Connection client, String database) throws Exception {
        NativeProtocol protocol = ((NativeSession) client.unwrap(JdbcConnection.class).getSession()).getProtocol();
        protocol.sendCommand(new NativeMessageBuilder(false).buildComInitDb(protocol.getSharedSendPacket(), database),
                false, 0);
    }

    /** The server notices that a client has gone, and Warp drops what it held for it, a moment after close() returns. */
    private static void settle() throws InterruptedException {
        Thread.sleep(750);
    }

    private static Set<String> askEveryPooledConnection(String query) throws SQLException {
        return new LinkedHashSet<>(askEveryPooledConnection(query, POOL));
    }

    /** The answer of {@code count} different pooled connections: each is held by a session in a transaction while the
     * next one is asked. */
    private static List<String> askEveryPooledConnection(String query, int count) throws SQLException {
        List<Connection> holders = new ArrayList<>();
        List<String> answers = new ArrayList<>();
        try {
            for (int i = 0; i < count; i++) {
                Connection c = client();
                holders.add(c);
                c.setAutoCommit(false);
                answers.add(one(c, query));
            }
        } finally {
            for (Connection c : holders) {
                c.rollback();
                c.setAutoCommit(true);
                c.close();
            }
        }
        return answers;
    }

    private static void run(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    private static long insert(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.executeUpdate(sql, Statement.RETURN_GENERATED_KEYS);
            try (ResultSet keys = st.getGeneratedKeys()) {
                assertTrue(keys.next());
                return keys.getLong(1);
            }
        }
    }

    private static String one(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            assertTrue(rs.next(), sql);
            return rs.getString(1);
        }
    }

    private static String one(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            assertTrue(rs.next());
            return rs.getString(1);
        }
    }
}
