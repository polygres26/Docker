package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.cluster.CacheDirectiveStage;
import com.sayonora.warp.core.AccessControlStage;
import com.sayonora.warp.core.FirewallStage;
import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.core.PipelineStage;
import com.sayonora.warp.core.access.AccessPolicy;
import com.sayonora.warp.core.access.AccessPolicyYamlConfig;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Whether PL/SQL blocks from a real ojdbc client are subject to the SQL firewall and access control on
 * their way to the Oracle backend (Bridge mode). The backend is a {@link RecordingOracle}: what matters
 * here is what Warp sends it, so no Oracle (or Docker) is needed.
 */
@Timeout(60)
class OrawirePlSqlPolicyWireTest {

    private static final RecordingOracle ORACLE = new RecordingOracle()
            .procedure("touch_orders", 1)
            .procedure("purge_orders", 1)
            .procedure("count_orders", "IN", "OUT");

    private static final FirewallStage FIREWALL = new FirewallStage(List.of());
    private static final AccessControlStage ACCESS = new AccessControlStage(AccessPolicy.EMPTY);
    private static InProcessOrawire orawire;

    @BeforeAll
    static void start() throws Exception {
        // No Postgres: a Bridge session never touches one. Port 1 only receives the failed-statement log.
        ServerOptions options = ServerOptions.forTesting("localhost", 1, "none", "none", "none");
        java.lang.reflect.Field mode = ServerOptions.class.getDeclaredField("oracleBackendMode");
        mode.setAccessible(true);
        mode.set(options, ServerOptions.OracleBackendMode.BRIDGE);
        List<PipelineStage> stages = List.of(FIREWALL, new CacheDirectiveStage(null), ACCESS);
        orawire = InProcessOrawire.start(options, stages,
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
    void reset() throws Exception {
        ORACLE.reset();
        FIREWALL.reloadRules(List.of(
                new FirewallStage.Rule(1, 10, FirewallStage.Action.DENY, null,
                        Pattern.compile("secret_orders", Pattern.CASE_INSENSITIVE), null, "secret_orders is closed"),
                new FirewallStage.Rule(2, 20, FirewallStage.Action.DENY, null, null,
                        Pattern.compile("purge_", Pattern.CASE_INSENSITIVE), "no purge routines")));
        ACCESS.reloadPolicy(AccessPolicy.EMPTY);
    }

    private static SQLException refused(String sql, Object... binds) {
        SQLException e = assertThrows(SQLException.class, () -> {
            try (Connection conn = orawire.connect(); PreparedStatement ps = conn.prepareStatement(sql)) {
                for (int i = 0; i < binds.length; i++) {
                    ps.setObject(i + 1, binds[i]);
                }
                ps.execute();
            }
        }, () -> "not refused; the Oracle backend ran: " + ORACLE.executed());
        assertEquals(List.of(), ORACLE.executed(), "nothing of a refused block may run on the backend");
        return e;
    }

    private static void call(String jdbcCall, int value) throws SQLException {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall(jdbcCall)) {
            cs.setInt(1, value);
            cs.execute();
        }
    }

    @Test
    void anAllowedProcedureCallRunsAndTheSessionStaysUsable() throws Exception {
        try (Connection conn = orawire.connect()) {
            for (int i = 0; i < 2; i++) {
                try (CallableStatement cs = conn.prepareCall("{call touch_orders(?)}")) {
                    cs.setInt(1, i);
                    cs.execute();
                }
            }
        }
        assertEquals(2, ORACLE.executed().size(), ORACLE.executed().toString());
        assertTrue(ORACLE.executed().get(0).contains("touch_orders"), ORACLE.executed().toString());
    }

    // A re-execute carries a cursor id and bind values only. Warp had not remembered the block's cursor, so it
    // searched the request for SQL, found it in the bind value and ran that.
    @Test
    void reexecutingACallRunsTheCallAgainAndNeverItsBindValue() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call touch_orders(?)}")) {
            for (String value : List.of("1", "DELETE FROM invoices", "x DROP TABLE invoices")) {
                cs.setString(1, value);
                cs.execute();
            }
        }
        assertEquals(java.util.Collections.nCopies(3, "BEGIN touch_orders(:1); END;"), ORACLE.executed());
    }

    @Test
    void aCallWithAnOutParameterCanBeReexecuted() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call count_orders(?, ?)}")) {
            cs.registerOutParameter(2, java.sql.Types.NUMERIC);
            for (int i = 0; i < 3; i++) {
                cs.setInt(1, i);
                cs.execute();
            }
        }
        assertEquals(3, ORACLE.executed().size(), ORACLE.executed().toString());
    }

    @Test
    void aRuleAddedAfterTheFirstExecuteAppliesToTheNextOne() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call touch_orders(?)}")) {
            cs.setInt(1, 1);
            cs.execute();
            FIREWALL.reloadRules(List.of(new FirewallStage.Rule(3, 10, FirewallStage.Action.DENY, null, null,
                    Pattern.compile("touch_"), "touching is closed")));
            SQLException e = assertThrows(SQLException.class, cs::execute);
            assertTrue(e.getMessage().contains("touching is closed"), e.getMessage());
        }
        assertEquals(1, ORACLE.executed().size(), ORACLE.executed().toString());
    }

    @Test
    void reexecutingARefusedCallIsRefusedAgain() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call purge_orders(?)}")) {
            for (String value : List.of("1", "DELETE FROM invoices")) {
                cs.setString(1, value);
                SQLException e = assertThrows(SQLException.class, cs::execute);
                assertTrue(e.getMessage().contains("no purge routines"), e.getMessage());
            }
        }
        assertEquals(List.of(), ORACLE.executed());
    }

    @Test
    void aFirewallRuleRefusesAProcedureCallBeforeTheBackendSeesAnything() {
        SQLException e = assertThrows(SQLException.class, () -> call("{call purge_orders(?)}", 1),
                () -> "not refused; the Oracle backend ran: " + ORACLE.executed());
        assertTrue(e.getMessage().contains("firewall") && e.getMessage().contains("no purge routines"), e.getMessage());
        assertEquals(List.of(), ORACLE.prepared(), "not even the parameter lookup");
    }

    @Test
    void theSessionSurvivesARefusal() throws Exception {
        try (Connection conn = orawire.connect()) {
            try (CallableStatement cs = conn.prepareCall("{call purge_orders(?)}")) {
                cs.setInt(1, 1);
                assertThrows(SQLException.class, cs::execute);
            }
            try (CallableStatement cs = conn.prepareCall("{call touch_orders(?)}")) {
                cs.setInt(1, 1);
                cs.execute();
            }
        }
        assertEquals(1, ORACLE.executed().size(), ORACLE.executed().toString());
    }

    @Test
    void aStatementSmuggledAfterAProcedureCallIsRefused() {
        SQLException e = refused("BEGIN touch_orders(?); DELETE FROM secret_orders; END;", 1);
        assertEquals(1031, e.getErrorCode(), e.getMessage());
        assertTrue(e.getMessage().contains("Only a single procedure call"), e.getMessage());
    }

    @Test
    void aDeleteThatLooksLikeAProcedureCallIsRefused() {
        refused("BEGIN DELETE (SELECT * FROM secret_orders); END;");
    }

    @Test
    void aGeneralAnonymousBlockIsRefusedWithAClearOracleError() {
        SQLException e = refused("DECLARE n NUMBER; BEGIN DELETE secret_orders; END;");
        assertEquals(1031, e.getErrorCode(), e.getMessage());
        assertTrue(e.getMessage().contains("firewall"), e.getMessage());
    }

    @Test
    void aCommentOrLabelBeforeABlockDoesNotAvoidTheCheck() {
        // UPDATE and "DELETE table" name their table in a way the firewall's table rules do not read inside a block.
        refused("/* hello */ BEGIN DELETE secret_orders; END;");
        refused("-- hello\nBEGIN UPDATE secret_orders SET paid = 1; END;");
        refused("<<outer>> BEGIN DELETE secret_orders; END;");
    }

    @Test
    void aBlockedCallBehindACommentIsStillRefused() {
        SQLException e = refused("/* hello */ BEGIN purge_orders(?); END;", 1);
        assertTrue(e.getMessage().contains("no purge routines"), e.getMessage());
    }

    @Test
    void anAllowedCallBehindACommentStillRuns() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement ps = conn.prepareStatement("/* app:billing */ BEGIN touch_orders(?); END;")) {
            ps.setInt(1, 1);
            ps.execute();
        }
        assertEquals(1, ORACLE.executed().size(), ORACLE.executed().toString());
    }

    @Test
    void accessControlRefusesABlockThatReadsARowFilteredTable() throws Exception {
        FIREWALL.reloadRules(List.of());
        ACCESS.reloadPolicy(AccessPolicyYamlConfig.parse("""
                row_filters:
                  - table_pattern: 'secret_orders'
                    filter_column: tenant_id
                    required_attribute: tenant
                """));
        // The caller has no "tenant" attribute: refused for the same reason a SELECT from the table would be.
        SQLException e = refused("BEGIN touch_orders((SELECT id FROM secret_orders)); END;");
        assertEquals(1031, e.getErrorCode(), e.getMessage());
        assertTrue(e.getMessage().contains("tenant"), e.getMessage());
        refused("BEGIN touch_orders(?); UPDATE secret_orders SET paid = 1; END;", 1);
    }

    @Test
    void aPlainStatementIsStillFirewalledAsBefore() {
        SQLException e = assertThrows(SQLException.class, () -> {
            try (Connection conn = orawire.connect(); Statement st = conn.createStatement()) {
                st.executeUpdate("DELETE FROM secret_orders");
            }
        });
        assertTrue(e.getMessage().contains("secret_orders is closed"), e.getMessage());
        assertEquals(List.of(), ORACLE.executed());
    }
}
