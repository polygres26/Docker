package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.core.FirewallStage;
import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RealPostgres;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Emulate mode's one PL/SQL path -- a call of a Shim built-in, rewritten into a Postgres call -- against a
 * real Postgres with pg_oracle: the SQL firewall applies to it, and nothing beside the call is accepted.
 * Needs {@code WARP_TEST_PG_LOCAL=1} and a built pg_oracle, like {@link EmulateShimPlsqlBuiltinIntegrationTest};
 * skips otherwise.
 */
@Timeout(120)
class OrawireShimPlSqlPolicyTest {

    private static final FirewallStage FIREWALL = new FirewallStage(List.of());
    private static RealPostgres postgres;
    private static InProcessOrawire orawire;

    @BeforeAll
    static void start() throws Exception {
        try {
            postgres = RealPostgres.start(List.of("shared_preload_libraries=pg_oracle"));
            try (Connection setup = postgres(); Statement st = setup.createStatement()) {
                st.execute("CREATE EXTENSION IF NOT EXISTS pg_oracle CASCADE");
                st.execute("CREATE TABLE secret_orders (id int)");
                st.execute("INSERT INTO secret_orders VALUES (1)");
            }
        } catch (Exception e) {
            assumeTrue(false, "requires a local Postgres with pg_oracle -- skipping: " + e);
        }
        ServerOptions options = ServerOptions.forTesting(postgres.host(), postgres.port(), postgres.database(),
                postgres.username(), postgres.password());
        orawire = InProcessOrawire.start(options, List.of(FIREWALL),
                () -> new LazyPooledConnection(OrawireShimPlSqlPolicyTest::postgres, null, null, false), null);
    }

    @AfterAll
    static void stop() throws Exception {
        if (orawire != null) {
            orawire.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    @BeforeEach
    void rules() {
        FIREWALL.reloadRules(List.of(new FirewallStage.Rule(
                1, 10, FirewallStage.Action.DENY, null, null, Pattern.compile("put_line"), "put_line is closed")));
    }

    private static Connection postgres() throws SQLException {
        return DriverManager.getConnection(
                "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database(),
                postgres.username(), postgres.password());
    }

    private static SQLException refused(String sql, String... binds) {
        return assertThrows(SQLException.class, () -> {
            try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall(sql)) {
                for (int i = 0; i < binds.length; i++) {
                    cs.setString(i + 1, binds[i]);
                }
                cs.execute();
            }
        }, sql);
    }

    @Test
    void theFirewallAppliesToAShimBuiltin() {
        SQLException e = refused("{call dbms_output.put_line(?)}", "hello");
        assertTrue(e.getMessage().contains("put_line is closed"), e.getMessage());
    }

    @Test
    void anAllowedShimBuiltinStillRuns() throws Exception {
        FIREWALL.reloadRules(List.of());
        try (Connection conn = orawire.connect()) {
            try (CallableStatement cs = conn.prepareCall("{call dbms_output.put_line(?)}")) {
                cs.setString(1, "hello");
                cs.execute();
            }
            try (CallableStatement cs = conn.prepareCall("{? = call dbms_random.value}")) {
                cs.registerOutParameter(1, Types.NUMERIC);
                cs.execute();
                assertTrue(cs.getDouble(1) < 1.0);
            }
        }
    }

    @Test
    void reexecutingAShimBuiltinRunsItAgainAndNeverItsBindValue() throws Exception {
        FIREWALL.reloadRules(List.of());
        try (Connection conn = orawire.connect()) {
            try (CallableStatement cs = conn.prepareCall("{call dbms_output.put_line(?)}")) {
                for (String value : List.of("hello", "DELETE FROM secret_orders", "again")) {
                    cs.setString(1, value);
                    cs.execute();
                }
            }
            try (CallableStatement cs = conn.prepareCall("{? = call dbms_random.value}")) {
                cs.registerOutParameter(1, Types.NUMERIC);
                cs.execute();
                cs.execute();
                assertTrue(cs.getDouble(1) < 1.0);
            }
        }
        assertSecretOrdersUntouched();
    }

    // These used to be answered with success after running only the first call: the rest was silently dropped.
    @Test
    void aBlockHoldingMoreThanTheBuiltinCallIsRefused() throws Exception {
        FIREWALL.reloadRules(List.of());
        for (String sql : List.of(
                "BEGIN dbms_output.put_line(?); DELETE FROM secret_orders; COMMIT; END;",
                "BEGIN dbms_output.put_line(? || (SELECT max(id) FROM secret_orders)); END;")) {
            SQLException e = refused(sql, "hello");
            assertTrue(e.getMessage().contains("PL/SQL execution requires a real Oracle backend"), e.getMessage());
        }
        assertSecretOrdersUntouched();
    }

    private static void assertSecretOrdersUntouched() throws SQLException {
        try (Connection conn = postgres(); Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT count(*) FROM secret_orders")) {
            rs.next();
            assertEquals(1, rs.getInt(1));
        }
    }
}
