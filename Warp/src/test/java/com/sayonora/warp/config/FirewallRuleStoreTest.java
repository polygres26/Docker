package com.sayonora.warp.config;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sayonora.warp.core.FirewallStage;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.RealPostgres;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Rules as a DBA writes them in {@code warp_firewall_rules}, read back through {@link FirewallRuleStore}. */
class FirewallRuleStoreTest {

    private static RealPostgres postgres;
    private static FirewallRuleStore store;

    @BeforeAll
    static void startPostgres() throws Exception {
        postgres = RealPostgres.start();
        store = new FirewallRuleStore(ServerOptions.forTesting(postgres.host(), postgres.port(), postgres.database(),
                postgres.username(), postgres.password()));
        store.ensureSchema();
    }

    @AfterAll
    static void stopPostgres() {
        if (postgres != null) {
            postgres.close();
        }
    }

    private static FirewallStage firewall(Object[]... rules) throws SQLException {
        for (FirewallRuleStore.AdminRow row : store.listAll()) {
            store.delete(row.id());
        }
        int priority = 0;
        for (Object[] rule : rules) {
            store.insert(priority++, (String) rule[0], (String) rule[1], (String) rule[2], null, true, "test");
        }
        return new FirewallStage(store.readRules());
    }

    private static Object[] rule(String action, String statementType, String tableGlob) {
        return new Object[] {action, statementType, tableGlob};
    }

    private static void denied(FirewallStage firewall, String sql) {
        assertThrows(SQLException.class, () -> check(firewall, sql), sql);
    }

    private static void allowed(FirewallStage firewall, String sql) {
        assertDoesNotThrow(() -> check(firewall, sql), sql);
    }

    private static void check(FirewallStage firewall, String sql) throws SQLException {
        firewall.checkExternal(Statement.of(SourceDialect.POSTGRES, sql, List.of()));
    }

    @Test
    void aDenyGlobMatchesTheTableUnderAnyQualification() throws SQLException {
        FirewallStage firewall = firewall(rule("deny", "*", "orders"), rule("deny", null, "*pii_*"),
                rule("deny", null, "hr.salaries"));
        denied(firewall, "SELECT * FROM orders");
        denied(firewall, "SELECT * FROM public.orders");
        denied(firewall, "SELECT * FROM shop.public.\"orders\"");
        denied(firewall, "SELECT * FROM public.user_pii_data");
        denied(firewall, "SELECT * FROM salaries");
        denied(firewall, "SELECT * FROM hr.salaries");
        denied(firewall, "SELECT * FROM db.hr.salaries");
        allowed(firewall, "SELECT * FROM orders_archive");
        allowed(firewall, "SELECT * FROM finance.salaries");
    }

    @Test
    void anAllowGlobMatchesNoMoreQualificationThanItGives() throws SQLException {
        FirewallStage firewall = firewall(rule("allow", null, "orders"), rule("allow", null, "*.reports"),
                rule("deny", null, null));
        allowed(firewall, "SELECT * FROM orders");
        allowed(firewall, "SELECT * FROM public.reports");
        denied(firewall, "SELECT * FROM secret.orders");
    }

    @Test
    void statementTypeStarAndDdlAreHonoured() throws SQLException {
        FirewallStage firewall = firewall(rule("deny", "DDL", null), rule("allow", "*", null));
        denied(firewall, "/* x */ DROP TABLE t");
        allowed(firewall, "SELECT 1");
        denied(firewall(rule("deny", "*", "*")), "DELETE FROM t");
    }
}
