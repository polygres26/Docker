package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sayonora.warp.auth.CredentialStore;
import com.sayonora.warp.core.AccessContext;
import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.orawire.frontend.AnoNegotiation;
import com.sayonora.warp.orawire.frontend.ConnectHandshake;
import com.sayonora.warp.orawire.frontend.ProtocolNegotiation;
import com.sayonora.warp.orawire.frontend.auth.O5LogonHandler;
import com.sayonora.warp.orawire.session.RequestLoop;
import com.sayonora.warp.orawire.wireformat.TnsPacketReader;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.RealPostgres;
import java.io.IOException;
import java.io.OutputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * What the client is told when the COMMIT of an authoritative Oracle backend fails, with the real Oracle JDBC thin driver
 * against orawire's login handshake and {@link RequestLoop}. Regression: in Bridge mode that COMMIT ran as a dual-exec
 * shadow, so its failure was only logged and the client was told the transaction had committed.
 *
 * <p>The Oracle backend here is a stand-in: a Postgres connection that reports itself as Oracle and renames a failed
 * COMMIT to ORA-02091. Its transaction and its deferred foreign key are real, which is what this is about: what Warp does
 * with a COMMIT that throws. {@code SessionHandler} can only build a real {@code jdbc:oracle:thin} backend, hence the
 * in-JVM listener. The same against a real Oracle: {@link OracleBridgeCommitFailureIntegrationTest}.
 */
@Timeout(60)
class OrawireCommitFailureTest {

    private static final int ORA_TRANSACTION_ROLLED_BACK = 2091;
    private static final String SHADOW_DATABASE = "commit_failure_shadow";

    private static RealPostgres postgres;
    private static Listener bridge;
    private static Listener dualExec;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        try (Connection c = direct(postgres.database()); Statement s = c.createStatement()) {
            s.execute("CREATE DATABASE " + SHADOW_DATABASE);
        }
        for (String database : List.of(postgres.database(), SHADOW_DATABASE)) {
            try (Connection c = direct(database); Statement s = c.createStatement()) {
                s.execute("CREATE TABLE parent (id integer PRIMARY KEY)");
                s.execute("CREATE TABLE child (id integer PRIMARY KEY, parent_id integer NOT NULL "
                        + "REFERENCES parent (id) DEFERRABLE INITIALLY DEFERRED)");
            }
        }
        ServerOptions bridgeOptions = options(postgres.database());
        set(bridgeOptions, "oracleBackendMode", ServerOptions.OracleBackendMode.BRIDGE);
        bridge = Listener.start(bridgeOptions);

        // dual-exec with Oracle as the authority: the client's backend is the "Oracle" database, Postgres a shadow
        ServerOptions dualExecOptions = options(SHADOW_DATABASE);
        set(dualExecOptions, "dualExecEnabled", true);
        set(dualExecOptions, "dualExecAuthority", ServerOptions.DualExecAuthority.ORACLE);
        set(dualExecOptions, "dualExecShadowEnabled", true);
        dualExec = Listener.start(dualExecOptions);
    }

    @AfterAll
    static void stop() throws IOException {
        if (bridge != null) {
            bridge.close();
        }
        if (dualExec != null) {
            dualExec.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    @BeforeEach
    void emptyTables() throws SQLException {
        for (String database : List.of(postgres.database(), SHADOW_DATABASE)) {
            try (Connection c = direct(database); Statement s = c.createStatement()) {
                s.execute("TRUNCATE child, parent");
            }
        }
    }

    @Test
    void failedCommitCallReachesTheClientAndTheSessionGoesOn() throws SQLException {
        try (Connection c = bridge.connect(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            assertEquals(1, s.executeUpdate("INSERT INTO child VALUES (1, 99)"));

            SQLException e = assertThrows(SQLException.class, c::commit, "the backend refused the COMMIT");
            assertEquals(ORA_TRANSACTION_ROLLED_BACK, e.getErrorCode(), e.getMessage());
            assertEquals(0, children(postgres.database()));

            s.executeUpdate("INSERT INTO parent VALUES (1)");
            s.executeUpdate("INSERT INTO child VALUES (2, 1)");
            c.commit();
        }
        assertEquals(1, children(postgres.database()), "the next transaction commits as usual");
    }

    @Test
    void failedCommitOfAnAutocommitExecuteReachesTheClient() throws SQLException {
        try (Connection c = bridge.connect(); Statement s = c.createStatement()) {
            SQLException e = assertThrows(SQLException.class, () -> s.executeUpdate("INSERT INTO child VALUES (1, 99)"),
                    "nothing was committed, so the insert cannot be reported as done");
            assertEquals(ORA_TRANSACTION_ROLLED_BACK, e.getErrorCode(), e.getMessage());
            assertEquals(0, children(postgres.database()));

            s.executeUpdate("INSERT INTO parent VALUES (1)");
            s.executeUpdate("INSERT INTO child VALUES (2, 1)");
        }
        assertEquals(1, children(postgres.database()));
    }

    @Test
    void failedCommitStatementReachesTheClient() throws SQLException {
        try (Connection c = bridge.connect(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.executeUpdate("INSERT INTO child VALUES (1, 99)");
            assertThrows(SQLException.class, () -> s.execute("COMMIT"));
        }
        assertEquals(0, children(postgres.database()));
    }

    @Test
    void dualExecWithOracleAuthorityReportsTheOracleCommit() throws SQLException {
        // parent 1 exists in the shadow only, so only the authoritative COMMIT fails
        try (Connection c = direct(SHADOW_DATABASE); Statement s = c.createStatement()) {
            s.execute("INSERT INTO parent VALUES (1)");
        }
        try (Connection c = dualExec.connect(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.executeUpdate("INSERT INTO child VALUES (1, 1)");
            SQLException e = assertThrows(SQLException.class, c::commit);
            assertEquals(ORA_TRANSACTION_ROLLED_BACK, e.getErrorCode(), e.getMessage());
        }
        assertEquals(0, children(postgres.database()));
    }

    @Test
    void dualExecWithOracleAuthorityOnlyLogsAFailedShadowCommit() throws SQLException {
        // parent 1 exists in the authoritative database only, so only the shadow's COMMIT fails
        try (Connection c = direct(postgres.database()); Statement s = c.createStatement()) {
            s.execute("INSERT INTO parent VALUES (1)");
        }
        try (Connection c = dualExec.connect(); Statement s = c.createStatement()) {
            c.setAutoCommit(false);
            s.executeUpdate("INSERT INTO child VALUES (1, 1)");
            assertDoesNotThrow(c::commit);
        }
        assertEquals(1, children(postgres.database()));
        assertEquals(0, children(SHADOW_DATABASE));
    }

    private static ServerOptions options(String database) {
        return ServerOptions.forTesting(postgres.host(), postgres.port(), database, postgres.username(),
                postgres.password());
    }

    /** Bridge and dual-exec are only configurable through the environment, which a running JVM cannot change. */
    private static void set(ServerOptions options, String name, Object value) throws ReflectiveOperationException {
        java.lang.reflect.Field field = ServerOptions.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(options, value);
    }

    private static Connection direct(String database) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + database,
                postgres.username(), postgres.password());
    }

    private static int children(String database) throws SQLException {
        try (Connection c = direct(database); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT count(*) FROM child")) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private static Connection standInOracle() throws SQLException {
        Connection real = direct(postgres.database());
        DatabaseMetaData realMetaData = real.getMetaData();
        DatabaseMetaData metaData = proxy(DatabaseMetaData.class, (method, args) ->
                method.getName().equals("getDatabaseProductName") ? "Oracle" : invoke(method, realMetaData, args));
        return proxy(Connection.class, (method, args) -> {
            if (method.getName().equals("getMetaData")) {
                return metaData;
            }
            try {
                return invoke(method, real, args);
            } catch (SQLException e) {
                if (method.getName().equals("commit")) {
                    throw new SQLException("ORA-02091: transaction rolled back\n" + e.getMessage(), "23000",
                            ORA_TRANSACTION_ROLLED_BACK, e);
                }
                throw e;
            }
        });
    }

    private interface Call {
        Object apply(Method method, Object[] args) throws Throwable;
    }

    private static <T> T proxy(Class<T> type, Call call) {
        return type.cast(Proxy.newProxyInstance(OrawireCommitFailureTest.class.getClassLoader(), new Class<?>[] {type},
                (self, method, args) -> call.apply(method, args)));
    }

    private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** {@code SessionHandler}'s steps, with the Oracle connection replaced by the stand-in. */
    private record Listener(ServerSocket server) {

        static Listener start(ServerOptions options) throws IOException {
            ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            BackendRegistry registry = BackendRegistry.fromConfig(null, null);
            Thread accept = new Thread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket client = server.accept();
                        Thread session = new Thread(() -> serve(client, options, registry));
                        session.setDaemon(true);
                        session.start();
                    } catch (IOException closed) {
                        return;
                    }
                }
            });
            accept.setDaemon(true);
            accept.start();
            return new Listener(server);
        }

        private static void serve(Socket client, ServerOptions options, BackendRegistry registry) {
            try (Socket socket = client;
                    LazyPooledConnection pg = new LazyPooledConnection(() -> direct(options.pgDatabase()), null);
                    LazyPooledConnection oracle = new LazyPooledConnection(OrawireCommitFailureTest::standInOracle, null)) {
                TnsPacketReader reader = new TnsPacketReader(socket.getInputStream());
                OutputStream out = socket.getOutputStream();
                new ConnectHandshake().perform(reader, out);
                if (reader.isAnoEligible()) {
                    new AnoNegotiation().perform(reader, out);
                }
                new ProtocolNegotiation().perform(reader, out);
                if (new O5LogonHandler(new CredentialStore()).authenticate(reader, out).success()) {
                    new RequestLoop(reader, out, pg, oracle, null, null, options, List.of(), registry, null, null,
                            AccessContext.ANONYMOUS).run();
                }
            } catch (Exception e) {
                System.out.println("[in-JVM orawire] session ended: " + e);
            }
        }

        Connection connect() throws SQLException {
            // the defaults CredentialStore falls back to
            return DriverManager.getConnection("jdbc:oracle:thin:@//localhost:" + server.getLocalPort() + "/anything",
                    System.getenv().getOrDefault("WARP_AUTH_USER", "orapg"),
                    System.getenv().getOrDefault("WARP_AUTH_PASSWORD", "orapg"));
        }

        void close() throws IOException {
            server.close();
        }
    }
}
