package com.sayonora.warp.mssqlwire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.BackendTarget;
import com.sayonora.warp.core.JdbcBackendExecutor;
import com.sayonora.warp.core.NativeBackendSession;
import com.sayonora.warp.core.RoutingBackendExecutor;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import com.sayonora.warp.mssqlwire.wireformat.TdsPacket;
import com.sayonora.warp.mssqlwire.wireformat.TdsPacketType;
import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Warp's half of bridge mode's session state against SQL Server, with a driver that only records what it is asked: which
 * batches go through a plain {@code Statement}, and which make a session keep its connection. It says nothing about what
 * SQL Server itself does; native mode against a real one has no test here.
 */
class MssqlNativeSessionStateTest {

    private static final AtomicInteger POOLS = new AtomicInteger();

    /** "connection how sql" for everything run, in order. */
    private final List<String> run = new CopyOnWriteArrayList<>();
    private final AtomicInteger connections = new AtomicInteger();
    private final List<Integer> closed = new CopyOnWriteArrayList<>();
    private Driver driver;
    private NativeBackendSession session;
    private StatementPipeline pipeline;

    @BeforeEach
    void start() throws SQLException {
        String url = "jdbc:warpfake:mssql-" + POOLS.incrementAndGet() + "-" + System.nanoTime();
        driver = fake(Driver.class, (method, args) -> switch (method) {
            case "acceptsURL" -> url.equals(args[0]);
            case "connect" -> url.equals(args[0]) ? connection(connections.incrementAndGet()) : null;
            default -> null;
        });
        DriverManager.registerDriver(driver);
        BackendRegistry registry = new BackendRegistry(Map.of(BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME,
                new BackendTarget(BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME, url, "u", "p")), List.of());
        RoutingBackendExecutor routing = new RoutingBackendExecutor(registry, new JdbcBackendExecutor(null));
        pipeline = new StatementPipeline(List.of(), routing);
        session = new NativeBackendSession(registry, BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME,
                MssqlNativeTransactions.ENGINE, routing);
    }

    @AfterEach
    void stop() throws SQLException {
        session.close();
        DriverManager.deregisterDriver(driver);
    }

    @Test
    void aSetOptionSentAsABatchRunsAsOneAndKeepsTheConnection() throws SQLException {
        batch("SET NOCOUNT ON");
        assertTrue(session.keepsConnection());
        batch("SELECT 1");
        String connection = connectionOf("SET NOCOUNT ON");
        assertTrue(run.contains(connection + " plain SET NOCOUNT ON"), run.toString());
        assertTrue(run.contains(connection + " prepared SELECT 1"), run.toString());
    }

    @Test
    void aTemporaryTableAndAnotherDatabaseKeepTheConnection() throws SQLException {
        batch("CREATE TABLE #t (i int)");
        assertTrue(session.keepsConnection());
        batch("USE tempdb");
        batch("INSERT INTO #t VALUES (1)");
        String connection = connectionOf("CREATE TABLE #t (i int)");
        assertTrue(run.contains(connection + " plain USE tempdb"), run.toString());
        assertTrue(run.contains(connection + " prepared INSERT INTO #t VALUES (1)"), run.toString());
    }

    @Test
    void useOfTheCurrentDatabaseKeepsNothing() throws SQLException {
        batch("USE master");
        assertFalse(session.keepsConnection());
        batch("USE tempdb");
        assertTrue(session.keepsConnection());
    }

    @Test
    void dataAccessKeepsNothing() throws SQLException {
        batch("SELECT 1");
        batch("UPDATE t SET language = 'x'");
        batch("INSERT INTO #t VALUES (1)");
        assertFalse(session.keepsConnection());
        assertTrue(run.stream().noneMatch(line -> line.contains(" plain INSERT") || line.contains(" plain UPDATE")),
                run.toString());
    }

    /** A prepared statement or sp_executesql: run as before, and the connection is kept in case something stays. */
    @Test
    void aSetOptionInAnRpcIsNotTurnedIntoABatch() throws SQLException {
        execute("SET ROWCOUNT 5", false);
        assertTrue(session.keepsConnection());
        assertTrue(run.contains(connectionOf("SET ROWCOUNT 5") + " prepared SET ROWCOUNT 5"), run.toString());
    }

    /** With parameters it runs in {@code sp_executesql}, and SQL Server takes a SET back when that returns. */
    @Test
    void whatEndsWithAParameterizedCallKeepsNothing() throws SQLException {
        execute("SET NOCOUNT ON; INSERT INTO t VALUES (?)", false, 1);
        assertFalse(session.keepsConnection());
        execute("SET NOCOUNT ON; EXEC sp_getapplock @Resource = ?", false, "r");
        assertTrue(session.keepsConnection(), "a session lock outlasts the call");
    }

    @Test
    void theConnectionIsDroppedWithTheSession() throws Exception {
        batch("SET XACT_ABORT ON");
        int connection = Integer.parseInt(connectionOf("SET XACT_ABORT ON"));
        session.close();
        awaitClosed(connection);
    }

    /** What a client's own pool asks for with the TDS reset-connection flag. */
    @Test
    void aResetDropsTheConnectionAndWhatWasOnIt() throws Exception {
        batch("USE tempdb");
        int connection = Integer.parseInt(connectionOf("USE tempdb"));
        session.reset(false);
        assertFalse(session.keepsConnection());
        awaitClosed(connection);
        batch("SELECT 2");
        assertFalse(connectionOf("SELECT 2").equals(String.valueOf(connection)));
    }

    @Test
    void theResetFlagIsReadFromTheFirstPacketOfAMessage() throws Exception {
        byte[] packets = {
                TdsPacketType.SQL_BATCH, TdsPacketType.STATUS_RESET_CONNECTION, 0, 9, 0, 0, 1, 0, 'a',
                TdsPacketType.SQL_BATCH, TdsPacketType.STATUS_EOM, 0, 9, 0, 0, 2, 0, 'b',
                TdsPacketType.SQL_BATCH, TdsPacketType.STATUS_EOM, 0, 9, 0, 0, 3, 0, 'c'};
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(packets));
        TdsPacket reader = new TdsPacket();
        TdsPacket.Message first = reader.readMessage(in);
        assertTrue(first.resetsConnection());
        assertFalse(first.resetKeepsTransaction());
        assertFalse(reader.readMessage(in).resetsConnection());
    }

    private void awaitClosed(int connection) throws InterruptedException {
        for (int i = 0; i < 100 && !closed.contains(connection); i++) {
            Thread.sleep(20); // the pool closes an evicted connection on its own thread
        }
        assertTrue(closed.contains(connection), "state must not reach the pool's next borrower");
    }

    private void batch(String sql) throws SQLException {
        execute(sql, true);
    }

    /** As the front end's {@code executeNative} does it. */
    private void execute(String sql, boolean ownBatch, Object... binds) throws SQLException {
        Statement statement = Statement.of(SourceDialect.SQL_SERVER, sql, List.of(binds));
        session.before(sql, ownBatch);
        pipeline.execute(statement.withRouting(statement.workloadClass(), BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME));
        session.after(sql, NativeBackendSession.Ran.STATEMENT);
    }

    private String connectionOf(String sql) {
        String line = run.stream().filter(l -> l.endsWith(" " + sql)).findFirst().orElseThrow();
        assertEquals(3, line.split(" ", 3).length);
        return line.substring(0, line.indexOf(' '));
    }

    // ---- a SQL Server that knows its current database and has no transaction open -----------------

    private Connection connection(int id) {
        String[] database = {"master"};
        boolean[] open = {true};
        return fake(Connection.class, (method, args) -> switch (method) {
            case "createStatement" -> statement(id, database, null);
            case "prepareStatement" -> statement(id, database, (String) args[0]);
            case "getAutoCommit", "isValid" -> true;
            case "isClosed" -> !open[0];
            case "getTransactionIsolation" -> Connection.TRANSACTION_READ_COMMITTED;
            case "close" -> {
                open[0] = false;
                closed.add(id);
                yield null;
            }
            default -> null;
        });
    }

    private PreparedStatement statement(int id, String[] database, String preparedSql) {
        boolean[] done = {false};
        return fake(PreparedStatement.class, (method, args) -> {
            String sql = preparedSql != null ? preparedSql : args == null || args.length == 0 ? null : String.valueOf(args[0]);
            switch (method) {
                case "execute" -> {
                    run.add(id + (preparedSql != null ? " prepared " : " plain ") + sql);
                    if (sql.startsWith("USE ")) {
                        database[0] = sql.substring(4);
                    }
                    return false;
                }
                case "executeQuery" -> {
                    return sql.equals("SELECT DB_NAME()") ? row(database[0]) : row("0"); // @@TRANCOUNT, @@OPTIONS & 2
                }
                case "getGeneratedKeys" -> {
                    return row();
                }
                case "getMoreResults" -> {
                    done[0] = true;
                    return false;
                }
                case "getUpdateCount" -> {
                    return done[0] ? -1 : 0;
                }
                default -> {
                    return null;
                }
            }
        });
    }

    private static ResultSet row(String... value) {
        int[] rows = {value.length == 0 ? 0 : 1};
        ResultSetMetaData metaData = fake(ResultSetMetaData.class,
                (method, args) -> method.equals("getColumnCount") ? 1 : null);
        return fake(ResultSet.class, (method, args) -> switch (method) {
            case "next" -> rows[0]-- > 0;
            case "getString" -> value[0];
            case "getInt" -> 0;
            case "getMetaData" -> metaData;
            default -> null;
        });
    }

    private interface Answer {
        Object to(String method, Object[] args) throws SQLException;
    }

    /** An object of {@code type} that answers what {@code answer} knows; the rest gets the zero of its return type. */
    private static <T> T fake(Class<T> type, Answer answer) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            switch (method.getName()) {
                case "equals" -> {
                    return proxy == args[0];
                }
                case "hashCode" -> {
                    return System.identityHashCode(proxy);
                }
                case "toString" -> {
                    return type.getSimpleName();
                }
                default -> {
                }
            }
            Object value = answer.to(method.getName(), args);
            Class<?> returns = method.getReturnType();
            if (value != null || !returns.isPrimitive() || returns == void.class) {
                return value;
            }
            return returns == boolean.class ? (Object) false : returns == long.class ? (Object) 0L : (Object) 0;
        }));
    }
}
