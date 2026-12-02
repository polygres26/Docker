package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.access.AccessPolicyYamlConfig;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** What the SQL firewall and access control decide about a statement a front end runs itself. */
class ExternalCallPolicyTest {

    private static final String BLOCK = "BEGIN archive((SELECT salary FROM payroll)); END;";

    private static Statement block(AccessContext ctx) {
        return Statement.of(SourceDialect.ORACLE, BLOCK, List.of(), ctx);
    }

    private static AccessContext user(Map<String, String> attributes, String... roles) {
        return new AccessContext("alice", Set.of(roles), attributes);
    }

    private static AccessControlStage access(String yaml) {
        return new AccessControlStage(AccessPolicyYamlConfig.parse(yaml));
    }

    private static final class Recording implements ExternalCallAware {
        private final List<String> seen = new ArrayList<>();

        @Override
        public ExecutionResult handle(Statement statement, PipelineChain next) throws SQLException {
            seen.add(statement.sqlText());
            return next.proceed(statement);
        }
    }

    private static StatementPipeline pipeline(PipelineStage... stages) {
        return new StatementPipeline(List.of(stages), s -> ExecutionResult.ofUpdate(0));
    }

    @Test
    void aStatementTheFirewallDeniesIsNeitherRunNorShownToTheCache() {
        FirewallStage firewall = new FirewallStage(List.of(new FirewallStage.Rule(
                1, 10, FirewallStage.Action.DENY, null, Pattern.compile("payroll"), null, "payroll is closed")));
        Recording cache = new Recording();
        List<String> ran = new ArrayList<>();
        SQLException e = assertThrows(SQLException.class, () -> pipeline(firewall, cache)
                .executeExternally(block(AccessContext.ANONYMOUS), () -> ran.add("ran")));
        assertTrue(e.getMessage().contains("payroll is closed"), e.getMessage());
        assertEquals(List.of(), ran);
        assertEquals(List.of(), cache.seen);
    }

    @Test
    void anAllowedStatementRunsOnce() throws SQLException {
        Recording cache = new Recording();
        List<String> ran = new ArrayList<>();
        pipeline(new FirewallStage(List.of()), cache, access("""
                row_filters:
                  - table_pattern: 'orders'
                    filter_column: tenant_id
                    required_attribute: tenant
                """)).executeExternally(block(AccessContext.ANONYMOUS), () -> ran.add("ran"));
        assertEquals(List.of("ran"), ran);
        assertEquals(List.of(BLOCK), cache.seen);
    }

    @Test
    void aRowFilterThatWouldRewriteTheStatementRefusesIt() throws SQLException {
        AccessControlStage stage = access("""
                row_filters:
                  - table_pattern: 'payroll'
                    filter_column: tenant_id
                    required_attribute: tenant
                    bypass_roles: [admin]
                """);
        SQLException e = assertThrows(SQLException.class,
                () -> pipeline(stage).checkExternally(block(user(Map.of("tenant", "acme")))));
        assertEquals("42501", e.getSQLState());
        assertTrue(e.getMessage().contains("row filter on column tenant_id"), e.getMessage());
        pipeline(stage).checkExternally(block(user(Map.of(), "admin")));
    }

    @Test
    void aColumnGrantRefusesTheStatementWhetherItWouldMaskOrReject() throws SQLException {
        for (String onViolation : List.of("mask", "reject")) {
            AccessControlStage stage = access("""
                    column_grants:
                      - table_pattern: 'payroll'
                        columns: [salary]
                        required_attribute: clearance
                        allowed_values: [high]
                        on_violation: %s
                    """.formatted(onViolation));
            SQLException e = assertThrows(SQLException.class,
                    () -> pipeline(stage).checkExternally(block(user(Map.of()))));
            assertEquals("42501", e.getSQLState());
            assertTrue(e.getMessage().contains("salary"), e.getMessage());
            pipeline(stage).checkExternally(block(user(Map.of("clearance", "high"))));
        }
    }
}
