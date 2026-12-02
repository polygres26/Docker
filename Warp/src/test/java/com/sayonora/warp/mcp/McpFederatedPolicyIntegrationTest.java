package com.sayonora.warp.mcp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sayonora.warp.core.DdlTemplates;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.Date;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * {@code query_federated} across two backends obeys what {@code execute_sql} obeys: the SQL firewall, row filters,
 * column grants, the backends' own row-level security and workload capture. {@code explain_sql} obeys the firewall
 * and access control too.
 *
 * <p>An MCP token's only attribute is {@code warp_scope}, so the row filter here is keyed on it.
 */
class McpFederatedPolicyIntegrationTest {

    private static final String ISSUER = "https://test-issuer.example";
    private static final String ADMIN_TOKEN = "test-admin-token";

    private static final String ACCESS_POLICY = """
            row_filters:
              - table_pattern: 'orders'
                filter_column: region
                required_attribute: warp_scope
                bypass_roles: [auditor]
            column_grants:
              - table_pattern: 'customers'
                columns: [ssn]
                required_attribute: warp_scope
                allowed_values: [nobody]
                on_violation: mask
              - table_pattern: 'customers'
                columns: [credit_limit]
                required_attribute: warp_scope
                allowed_values: [nobody]
                on_violation: deny
            """;

    private static final String ORDERS_JOIN =
            "SELECT c.name, o.amount FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY o.id";

    private static RealPostgres first;
    private static RealPostgres second;
    private static HttpServer jwksServer;
    private static RSAPrivateKey privateKey;
    private static WarpProcess warp;

    @BeforeAll
    static void startInfra() throws Exception {
        first = RealPostgres.start();
        second = RealPostgres.start();
        try (Connection c = DriverManager.getConnection(first.jdbcUrl(), first.username(), first.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, region VARCHAR(10), amount INTEGER)");
            st.execute("INSERT INTO orders VALUES (1, 100, 'all', 50), (2, 101, 'emea', 75)");
            st.execute("CREATE TABLE regions (code VARCHAR(10) PRIMARY KEY, label VARCHAR(20))");
            st.execute("INSERT INTO regions VALUES ('emea', 'europe-label')");
            st.execute("CREATE SCHEMA sales_db");
            st.execute("CREATE TABLE sales_db.orders_archive (id INTEGER PRIMARY KEY, client VARCHAR(10), region VARCHAR(10))");
            st.execute("INSERT INTO sales_db.orders_archive VALUES (1, 'c1', 'all'), (2, 'c2', 'emea')");
            // no rule covers this one: a wire user has no warp_scope, so it could not read orders_archive
            st.execute("CREATE TABLE sales_db.invoices (client VARCHAR(10))");
            st.execute("INSERT INTO sales_db.invoices VALUES ('c1'), ('c2')");
            DdlTemplates.run(st, "postgres", "warp_firewall_rules", Map.of("channel", "warp_firewall_rules_changed"));
            st.execute("INSERT INTO warp_firewall_rules (action, table_pattern, description) "
                    + "VALUES ('deny', 'payroll', 'payroll is closed')");
            // only a rule that names a statement type can be dodged by putting EXPLAIN in front
            st.execute("INSERT INTO warp_firewall_rules (action, statement_type, table_pattern, description) "
                    + "VALUES ('deny', 'SELECT', 'ledger', 'ledger reads are closed')");
        }
        try (Connection c = DriverManager.getConnection(second.jdbcUrl(), second.username(), second.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR(20), ssn VARCHAR(20), credit_limit INTEGER)");
            st.execute("INSERT INTO customers VALUES (100, 'alice', 'ssn-alice', 9001), (101, 'bob', 'ssn-bob', 9002)");
            st.execute("CREATE TABLE payroll (customer_id INTEGER, salary INTEGER)");
            st.execute("INSERT INTO payroll VALUES (100, 123456)");
            st.execute("CREATE TABLE products (code VARCHAR(10), title VARCHAR(20))");
            st.execute("INSERT INTO products VALUES ('emea', 'widget-title')");
            st.execute("CREATE TABLE shipments (region_code VARCHAR(10), owner VARCHAR(20), carrier VARCHAR(20))");
            st.execute("INSERT INTO shipments VALUES ('emea', 'analyst', 'own-carrier'), ('emea', 'someone', 'other-carrier')");
            st.execute("CREATE TABLE ledger (entry INTEGER)");
            st.execute("ALTER TABLE shipments ENABLE ROW LEVEL SECURITY");
            st.execute("CREATE POLICY shipments_owner ON shipments USING (owner = current_setting('warp.user_id', true))");
            st.execute("CREATE TABLE zones (region VARCHAR(10))");
            st.execute("INSERT INTO zones VALUES ('all')");
            st.execute("CREATE SCHEMA crm_db");
            st.execute("CREATE TABLE crm_db.clients (code VARCHAR(10), title VARCHAR(20))");
            st.execute("INSERT INTO crm_db.clients VALUES ('c1', 'first-client'), ('c2', 'second-client')");
            // Row-level security does not apply to a superuser, so Warp connects to this backend as a plain role.
            st.execute("CREATE ROLE warp_app LOGIN PASSWORD 'app'");
            st.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO warp_app");
            st.execute("GRANT USAGE ON SCHEMA crm_db TO warp_app");
            st.execute("GRANT SELECT ON ALL TABLES IN SCHEMA crm_db TO warp_app");
        }

        java.security.KeyPairGenerator gen = java.security.KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        java.security.KeyPair pair = gen.generateKeyPair();
        privateKey = (RSAPrivateKey) pair.getPrivate();
        String jwks = new JWKSet(new RSAKey.Builder((RSAPublicKey) pair.getPublic()).keyID("k1").build()).toString();
        jwksServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        jwksServer.createContext("/jwks", exchange -> {
            byte[] body = jwks.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        jwksServer.start();

        warp = startWarp(Map.of());
    }

    private static WarpProcess startWarp(Map<String, String> extraEnv) throws Exception {
        String backends = "default=" + first.jdbcUrl() + "|" + first.username() + "|" + first.password()
                + ";second=" + second.jdbcUrl() + "|warp_app|app";
        WarpProcess.Builder builder = WarpProcess.builder()
                .pgBackend(first.host(), first.port(), first.database(), first.username(), first.password())
                .frontend("mcp", "WARP_MCP_PORT")
                .frontend("pg", "WARP_PGWIRE_PORT")
                .env("WARP_BACKENDS", backends)
                .env("WARP_ROUTER_SCHEMA_RULES", "sales_db:default,crm_db:second")
                .env("WARP_ACCESS_POLICY", ACCESS_POLICY)
                .env("WARP_ACCESS_NATIVE_RLS_DIALECTS", "postgres")
                .env("WARP_CAPTURE_ENABLED", "true")
                .env("WARP_ADMIN_TOKEN", ADMIN_TOKEN)
                .env("WARP_OAUTH_ISSUER", ISSUER)
                .env("WARP_OAUTH_JWKS_URI", "http://localhost:" + jwksServer.getAddress().getPort() + "/jwks")
                .env("WARP_DYNAMOWIRE_CACHE_ENABLED", "false")
                .env("WARP_MONGOWIRE_CACHE_ENABLED", "false")
                .env("WARP_OTEL_ENDPOINT", "disabled");
        extraEnv.forEach(builder::env);
        return builder.start();
    }

    @AfterAll
    static void stopInfra() {
        if (warp != null) warp.close();
        if (jwksServer != null) jwksServer.stop(0);
        if (second != null) second.close();
        if (first != null) first.close();
    }

    /** A caller whose {@code warp_scope} attribute is {@code all}: the orders row filter keeps region {@code all}. */
    private static String filteredUser() throws Exception {
        return token("all", List.of());
    }

    /** A caller the orders row filter does not apply to; column grants still do. */
    private static String auditor() throws Exception {
        return token(null, List.of("auditor"));
    }

    private static String token(String warpScope, List<String> roles) throws Exception {
        JWTClaimsSet.Builder claims = new JWTClaimsSet.Builder().subject("analyst").issuer(ISSUER)
                .claim("roles", roles)
                .expirationTime(new Date(System.currentTimeMillis() + Duration.ofMinutes(5).toMillis()));
        if (warpScope != null) {
            claims.claim("warp_scope", warpScope);
        }
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("k1").build(), claims.build());
        jwt.sign(new RSASSASigner(privateKey));
        return jwt.serialize();
    }

    private record Reply(boolean isError, String text) {
    }

    private static Reply call(String tool, String sql, String token) throws Exception {
        return call(warp, tool, sql, token);
    }

    private static Reply call(WarpProcess target, String tool, String sql, String token) throws Exception {
        JsonObject arguments = new JsonObject();
        arguments.addProperty("sql", sql);
        JsonObject params = new JsonObject();
        params.addProperty("name", tool);
        params.add("arguments", arguments);
        JsonObject req = new JsonObject();
        req.addProperty("jsonrpc", "2.0");
        req.addProperty("id", 1);
        req.addProperty("method", "tools/call");
        req.add("params", params);
        HttpRequest httpReq = HttpRequest.newBuilder(URI.create("http://localhost:" + target.port("mcp") + "/"))
                .header("content-type", "application/json")
                .header("Authorization", "Bearer " + token)
                .timeout(Duration.ofSeconds(30))
                .POST(HttpRequest.BodyPublishers.ofString(req.toString()))
                .build();
        HttpResponse<String> response = HttpClient.newHttpClient().send(httpReq, HttpResponse.BodyHandlers.ofString());
        JsonObject result = JsonParser.parseString(response.body()).getAsJsonObject().getAsJsonObject("result");
        // The last content item is the rows or the error; query_federated's note precedes it.
        JsonArray content = result.getAsJsonArray("content");
        return new Reply(result.get("isError").getAsBoolean(),
                content.get(content.size() - 1).getAsJsonObject().get("text").getAsString());
    }

    private static Reply allowed(String sql, String token) throws Exception {
        Reply reply = call("query_federated", sql, token);
        assertFalse(reply.isError(), reply.text());
        return reply;
    }

    private static Reply refused(String tool, String sql, String token, String reason) throws Exception {
        Reply reply = call(tool, sql, token);
        assertTrue(reply.isError(), tool + " must refuse this -- got: " + reply.text());
        assertTrue(reply.text().contains(reason), tool + " must say why -- got: " + reply.text());
        return reply;
    }

    @Test
    void aFirewallDenyRuleRefusesAFederatedJoin() throws Exception {
        String sql = "SELECT o.id, p.salary FROM orders o JOIN payroll p ON p.customer_id = o.customer_id";
        refused("query_federated", sql, auditor(), "payroll is closed");
        refused("execute_sql", sql, auditor(), "payroll is closed");
    }

    @Test
    void aRowFilterAppliesToAFederatedJoin() throws Exception {
        for (String tool : List.of("query_federated", "execute_sql")) {
            Reply reply = call(tool, ORDERS_JOIN, filteredUser());
            assertFalse(reply.isError(), tool + ": " + reply.text());
            assertTrue(reply.text().contains("alice"), tool + ": " + reply.text());
            assertFalse(reply.text().contains("bob"), tool + " returned a filtered-out row: " + reply.text());
        }
    }

    @Test
    void aCallerWithoutTheRowFilterAttributeIsRefused() throws Exception {
        refused("query_federated", ORDERS_JOIN, token(null, List.of()), "warp_scope");
    }

    @Test
    void aBypassRoleSeesEveryRow() throws Exception {
        Reply reply = allowed(ORDERS_JOIN, auditor());
        assertTrue(reply.text().contains("alice") && reply.text().contains("bob"), reply.text());
    }

    @Test
    void aMaskedColumnStaysMaskedInAFederatedJoin() throws Exception {
        String sql = "SELECT c.name, c.ssn, o.amount FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY o.id";
        Reply reply = call("query_federated", sql, auditor());
        assertFalse(reply.text().contains("ssn-"), "masked value returned: " + reply.text());
        assertFalse(reply.isError(), reply.text());
        assertTrue(reply.text().contains("alice") && reply.text().contains("bob"), reply.text());
    }

    @Test
    void aColumnTheCallerIsNotEntitledToRefusesTheFederatedJoin() throws Exception {
        refused("query_federated",
                "SELECT c.credit_limit, o.amount FROM orders o JOIN customers c ON o.customer_id = c.id",
                auditor(), "credit_limit");
    }

    @Test
    void aFederatedJoinNoRuleCoversStillRuns() throws Exception {
        Reply reply = allowed("SELECT r.label, p.title FROM regions r JOIN products p ON p.code = r.code", auditor());
        assertTrue(reply.text().contains("europe-label") && reply.text().contains("widget-title"), reply.text());
    }

    @Test
    void aFederatedCommonTableExpressionStillRuns() throws Exception {
        Reply reply = allowed("WITH e AS (SELECT code, label FROM regions) "
                + "SELECT e.label, p.title FROM e JOIN products p ON p.code = e.code", auditor());
        assertTrue(reply.text().contains("europe-label") && reply.text().contains("widget-title"), reply.text());
    }

    @Test
    void theBackendsOwnRowLevelSecuritySeesTheCaller() throws Exception {
        Reply reply = allowed("SELECT r.label, s.carrier FROM regions r JOIN shipments s ON r.code = 'emea'", auditor());
        assertTrue(reply.text().contains("own-carrier"), reply.text());
        assertFalse(reply.text().contains("other-carrier"), reply.text());
    }

    @Test
    void aRowFilterAndAMaskApplyTogether() throws Exception {
        Reply reply = allowed("SELECT c.name, c.ssn, o.amount FROM orders o JOIN customers c ON o.customer_id = c.id",
                filteredUser());
        assertTrue(reply.text().contains("alice"), reply.text());
        assertFalse(reply.text().contains("bob") || reply.text().contains("ssn-"), reply.text());
    }

    @Test
    void aRowFilterAppliesToAFederatedAggregate() throws Exception {
        Reply reply = allowed("SELECT c.name, COUNT(*) AS n, SUM(o.amount) AS total, AVG(o.amount) AS mean "
                + "FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.name ORDER BY c.name",
                filteredUser());
        assertTrue(reply.text().contains("alice") && reply.text().contains("50"), reply.text());
        assertFalse(reply.text().contains("bob"), reply.text());
    }

    @Test
    void aRowFilterAppliesToAFederatedCommonTableExpression() throws Exception {
        Reply reply = allowed("WITH o AS (SELECT * FROM orders) "
                + "SELECT c.name, o.amount FROM o JOIN customers c ON o.customer_id = c.id", filteredUser());
        assertTrue(reply.text().contains("alice"), reply.text());
        assertFalse(reply.text().contains("bob"), reply.text());
    }

    @Test
    void aRowFilterAppliesToAJoinFederatedBySchemaRules() throws Exception {
        Reply reply = allowed("SELECT c.title FROM sales_db.orders_archive o JOIN crm_db.clients c ON c.code = o.client",
                filteredUser());
        assertTrue(reply.text().contains("first-client"), reply.text());
        assertFalse(reply.text().contains("second-client"), reply.text());
    }

    @Test
    void aRowFilterOnAColumnBothTablesHaveRefusesTheFederatedJoin() throws Exception {
        Reply reply = refused("query_federated", "SELECT o.amount FROM orders o JOIN zones z ON z.region = o.region",
                filteredUser(), "ambiguous");
        assertFalse(reply.text().contains("50"), reply.text());
    }

    @Test
    void aWireClientsOwnParametersReachAFederatedJoin() throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pg") + "/postgres",
                first.username(), first.password());
                java.sql.PreparedStatement ps = c.prepareStatement(
                        "SELECT c.name, r.label FROM customers c JOIN regions r ON r.code = ? WHERE c.id = ?")) {
            ps.setString(1, "emea");
            ps.setInt(2, 101);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals("bob", rs.getString(1));
                assertEquals("europe-label", rs.getString(2));
                assertFalse(rs.next());
            }
            // the same through a join federated by schema rules
            try (java.sql.PreparedStatement bySchema = c.prepareStatement("SELECT c2.title FROM "
                    + "sales_db.invoices o JOIN crm_db.clients c2 ON c2.code = o.client WHERE c2.code = ?")) {
                bySchema.setString(1, "c2");
                try (java.sql.ResultSet rs = bySchema.executeQuery()) {
                    assertTrue(rs.next());
                    assertEquals("second-client", rs.getString(1));
                    assertFalse(rs.next());
                }
            }
        }
    }

    @Test
    void theParallelJoinEngineDoesNotBypassTheBackendsRowLevelSecurity() throws Exception {
        // MIN_ROWS=0: without it a join this small stays on the sequential path and proves nothing
        try (WarpProcess parallel = startWarp(Map.of("WARP_PARALLEL_JOIN_ENABLED", "true",
                "WARP_PARALLEL_JOIN_MIN_ROWS", "0"))) {
            Reply reply = call(parallel, "query_federated",
                    "SELECT r.label, s.carrier FROM regions r JOIN shipments s ON s.region_code = r.code", auditor());
            assertFalse(reply.isError(), reply.text());
            assertTrue(reply.text().contains("own-carrier"), reply.text());
            assertFalse(reply.text().contains("other-carrier"), reply.text());
        }
    }

    @Test
    void explainRefusesWhatTheFirewallDenies() throws Exception {
        refused("explain_sql", "SELECT salary FROM payroll", auditor(), "payroll is closed");
        refused("explain_sql", "SELECT entry FROM ledger", auditor(), "ledger reads are closed");
    }

    @Test
    void explainAppliesAccessControlForTheCaller() throws Exception {
        Reply reply = call("explain_sql", "SELECT amount FROM orders", filteredUser());
        assertFalse(reply.isError(), reply.text());
        assertTrue(reply.text().contains("region"), "the plan must show the row filter: " + reply.text());
        refused("explain_sql", "SELECT amount FROM orders", token(null, List.of()), "warp_scope");
    }

    @Test
    void aFederatedStatementIsCaptured() throws Exception {
        allowed("SELECT r.label AS captured_marker, p.title FROM regions r JOIN products p ON p.code = r.code", auditor());
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + warp.metricsPort() + "/api/capture?since=0&limit=1000"))
                .header("Authorization", "Bearer " + ADMIN_TOKEN).build();
        String captured = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString()).body();
        assertTrue(captured.contains("captured_marker"), captured);
    }
}
