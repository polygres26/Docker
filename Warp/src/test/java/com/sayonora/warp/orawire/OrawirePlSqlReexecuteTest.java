package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A client re-executes a statement by cursor id and new bind values, without the text. Warp did not
 * remember the cursor of a PL/SQL call, so it searched the second request for SQL, found it in a bind
 * value and ran that. Uses a real ojdbc client; the Oracle backend is a {@link RecordingOracle}.
 */
@Timeout(120)
class OrawirePlSqlReexecuteTest {

    private static final List<String> BIND_VALUES = List.of("1", "DELETE FROM secret_orders", "x DROP TABLE secret_orders");

    private static final RecordingOracle ORACLE = new RecordingOracle()
            .procedure("touch_orders", 1)
            .procedure("count_orders", "IN", "OUT");

    private static InProcessOrawire orawire;

    @BeforeAll
    static void start() throws Exception {
        // No Postgres: a Bridge session never touches one. Port 1 only receives the failed-statement log.
        ServerOptions options = ServerOptions.forTesting("localhost", 1, "none", "none", "none");
        java.lang.reflect.Field mode = ServerOptions.class.getDeclaredField("oracleBackendMode");
        mode.setAccessible(true);
        mode.set(options, ServerOptions.OracleBackendMode.BRIDGE);
        orawire = InProcessOrawire.start(options, List.of(),
                () -> new LazyPooledConnection(() -> {
                    throw new SQLException("a Bridge session must not open Postgres");
                }, null, null, false),
                () -> new LazyPooledConnection(ORACLE::connection, null, null, false));
    }

    @AfterAll
    static void stop() throws Exception {
        orawire.close();
    }

    @BeforeEach
    void reset() {
        ORACLE.reset();
    }

    @Test
    void reexecutingACallRunsTheCallAgainAndNeverItsBindValue() throws Exception {
        Exception failure = null;
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call touch_orders(?)}")) {
            for (String value : BIND_VALUES) {
                cs.setString(1, value);
                cs.execute();
            }
        } catch (Exception e) {
            failure = e;
        }
        assertTrue(ORACLE.executed().stream().noneMatch(sql -> sql.contains("secret_orders")),
                "a bind value reached the backend as SQL: " + ORACLE.executed());
        assertNull(failure);
        assertOnlyTheCallRan(BIND_VALUES.size());
    }

    @Test
    void aCallWithAnOutParameterCanBeReexecuted() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call count_orders(?, ?)}")) {
            cs.registerOutParameter(2, Types.NUMERIC);
            for (int i = 0; i < 3; i++) {
                cs.setInt(1, i);
                cs.execute();
            }
        }
        assertOnlyTheCallRan(3);
    }

    @Test
    void reexecutingAFailedCallNeverRunsItsBindValue() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call no_such_proc(?)}")) {
            for (String value : BIND_VALUES) {
                cs.setString(1, value);
                assertThrows(SQLException.class, cs::execute);
            }
        }
        assertEquals(List.of(), ORACLE.executed());
    }

    /** Emulate mode's one PL/SQL path: a Shim built-in, rewritten into a Postgres call. */
    @Test
    void reexecutingAShimBuiltinRunsItAgainAndNeverItsBindValue() throws Exception {
        RealPostgres started = null;
        try {
            started = RealPostgres.start(List.of("shared_preload_libraries=pg_oracle"));
        } catch (Exception e) {
            assumeTrue(false, "requires a local Postgres with pg_oracle -- skipping: " + e);
        }
        try (RealPostgres postgres = started) {
            String url = "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database();
            try (Connection setup = DriverManager.getConnection(url, postgres.username(), postgres.password());
                    Statement st = setup.createStatement()) {
                st.execute("CREATE EXTENSION IF NOT EXISTS pg_oracle CASCADE");
                st.execute("CREATE TABLE secret_orders (id int)");
                st.execute("INSERT INTO secret_orders VALUES (1)");
            }
            ServerOptions options = ServerOptions.forTesting(postgres.host(), postgres.port(), postgres.database(),
                    postgres.username(), postgres.password());
            Exception failure = null;
            try (InProcessOrawire emulate = InProcessOrawire.start(options, List.of(),
                    () -> new LazyPooledConnection(
                            () -> DriverManager.getConnection(url, postgres.username(), postgres.password()),
                            null, null, false),
                    null);
                    Connection conn = emulate.connect();
                    CallableStatement cs = conn.prepareCall("{call dbms_output.put_line(?)}")) {
                for (String value : BIND_VALUES) {
                    cs.setString(1, value);
                    cs.execute();
                }
            } catch (Exception e) {
                failure = e;
            }
            try (Connection check = DriverManager.getConnection(url, postgres.username(), postgres.password());
                    Statement st = check.createStatement();
                    ResultSet rs = st.executeQuery("SELECT count(*) FROM secret_orders")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1), "a bind value must never run as SQL");
            }
            assertNull(failure);
        }
    }

    private static void assertOnlyTheCallRan(int times) {
        List<String> executed = ORACLE.executed();
        assertTrue(!executed.isEmpty() && executed.get(0).toUpperCase().startsWith("BEGIN"), executed.toString());
        assertEquals(Collections.nCopies(times, executed.get(0)), executed);
    }
}
