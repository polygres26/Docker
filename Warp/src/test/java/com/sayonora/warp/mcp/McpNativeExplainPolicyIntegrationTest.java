package com.sayonora.warp.mcp;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sayonora.warp.core.DdlTemplates;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * {@code explain_sql} in the Oracle and SQL Server modes sends the caller's SQL to the backend outside the pipeline,
 * so the SQL firewall and access control have to be asked first.
 *
 * <p>The backend here is Postgres, opened through a {@code db:} scope, which opens the named backend whatever the
 * mode. What is under test is what Warp lets through, not what Oracle or SQL Server answers: a statement that gets
 * past the policies reaches the backend, which rejects the other engine's explain syntax.
 */
class McpNativeExplainPolicyIntegrationTest {

    private static final String ACCESS_POLICY = """
            row_filters:
              - table_pattern: 'orders'
                filter_column: region
                required_attribute: tenant
            column_grants:
              - table_pattern: 'customers'
                columns: [ssn]
                required_attribute: tenant
                allowed_values: [nobody]
                on_violation: mask
            """;

    private static RealPostgres postgres;

    @BeforeAll
    static void startInfra() throws Exception {
        postgres = RealPostgres.start();
        try (Connection c = DriverManager.getConnection(postgres.jdbcUrl(), postgres.username(), postgres.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE TABLE orders (region VARCHAR(10))");
            st.execute("CREATE TABLE customers (ssn VARCHAR(20))");
            st.execute("CREATE TABLE payroll (salary INTEGER)");
            st.execute("CREATE TABLE regions (code VARCHAR(10))");
            DdlTemplates.run(st, "postgres", "warp_firewall_rules", Map.of("channel", "warp_firewall_rules_changed"));
            st.execute("INSERT INTO warp_firewall_rules (action, statement_type, table_pattern, description) "
                    + "VALUES ('deny', 'SELECT', 'payroll', 'payroll is closed')");
        }
    }

    @AfterAll
    static void stopInfra() {
        if (postgres != null) postgres.close();
    }

    private static String explain(WarpProcess warp, String sql) throws Exception {
        JsonObject arguments = new JsonObject();
        arguments.addProperty("sql", sql);
        JsonObject params = new JsonObject();
        params.addProperty("name", "explain_sql");
        params.add("arguments", arguments);
        JsonObject req = new JsonObject();
        req.addProperty("jsonrpc", "2.0");
        req.addProperty("id", 1);
        req.addProperty("method", "tools/call");
        req.add("params", params);
        HttpRequest httpReq = HttpRequest.newBuilder(URI.create("http://localhost:" + warp.port("mcp") + "/"))
                .header("content-type", "application/json")
                .timeout(Duration.ofSeconds(20))
                .POST(HttpRequest.BodyPublishers.ofString(req.toString()))
                .build();
        HttpResponse<String> response = HttpClient.newHttpClient().send(httpReq, HttpResponse.BodyHandlers.ofString());
        return JsonParser.parseString(response.body()).getAsJsonObject().getAsJsonObject("result")
                .getAsJsonArray("content").get(0).getAsJsonObject().get("text").getAsString();
    }

    @ParameterizedTest
    @ValueSource(strings = {"oracle", "sqlserver"})
    void nativeExplainAsksTheFirewallAndAccessControlFirst(String mode) throws Exception {
        try (WarpProcess warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("mcp", "WARP_MCP_PORT")
                .env("WARP_MCP_BACKEND", mode)
                .env("WARP_MCP_SCOPE", "db:default")
                .env("WARP_ACCESS_POLICY", ACCESS_POLICY)
                .env("WARP_DYNAMOWIRE_CACHE_ENABLED", "false")
                .env("WARP_MONGOWIRE_CACHE_ENABLED", "false")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start()) {
            String denied = explain(warp, "SELECT salary FROM payroll");
            assertTrue(denied.contains("payroll is closed"), denied);

            String filtered = explain(warp, "SELECT region FROM orders");
            assertTrue(filtered.startsWith("ERROR [42501]") && filtered.contains("tenant"), filtered);

            String masked = explain(warp, "SELECT ssn FROM customers");
            assertTrue(masked.startsWith("ERROR [42501]") && masked.contains("ssn"), masked);

            String allowed = explain(warp, "SELECT code FROM regions");
            assertTrue(allowed.contains("syntax error"), "an allowed statement must reach the backend: " + allowed);
        }
    }
}
