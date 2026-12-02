package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.WarpProcess;
import com.sayonora.warp.testsupport.RealPostgres;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeDefinition;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BillingMode;
import software.amazon.awssdk.services.dynamodb.model.CreateTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteTableRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.KeySchemaElement;
import software.amazon.awssdk.services.dynamodb.model.KeyType;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.ScalarAttributeType;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveSpecification;
import software.amazon.awssdk.services.dynamodb.model.UpdateItemRequest;
import software.amazon.awssdk.services.dynamodb.model.UpdateTimeToLiveRequest;

/**
 * End-to-end proof that {@link RowCache} is actually SHARED across dynamowire and the SQL
 * frontends, not just present in both -- a real AWS SDK v2 {@code DynamoDbClient} and a real
 * pgwire JDBC connection, against the same Warp subprocess and the same real Postgres backend,
 * same discipline as {@code DynamoDbErrorMappingIntegrationTest} and
 * {@code ShortRegressionSuiteTest}. No mocks: this either proves the exact cache entry crossed
 * protocols, via the real admin metrics endpoint's per-protocol {@code cache_hit} breakdown, or it
 * doesn't -- there's no way to fake this assertion passing.
 *
 * <p>Deliberately does NOT set {@code WARP_DYNAMOWIRE_CACHE_ENABLED=false} the way the other
 * dynamowire integration tests do (they're testing error paths that don't want the cache in the
 * way) -- this test's whole point needs the row cache on, which is the default.
 */
class RowCacheSharingIntegrationTest {

    private static final String ADMIN_TOKEN = "row-cache-sharing-test-token";

    private static DynamoDbClient dynamoClient(int port) {
        return DynamoDbClient.builder()
                .endpointOverride(URI.create("http://localhost:" + port))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test-access-key", "test-secret-key")))
                .overrideConfiguration(o -> o.retryPolicy(
                        software.amazon.awssdk.core.retry.RetryPolicy.builder().numRetries(0).build()))
                .build();
    }

    private static String metricsSummary(WarpProcess warp) throws Exception {
        HttpClient http = HttpClient.newHttpClient();
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + warp.metricsPort() + "/api/metrics/summary"))
                .header("Authorization", "Bearer " + ADMIN_TOKEN)
                .timeout(Duration.ofSeconds(5))
                .GET().build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        return resp.body();
    }

    /** The physical Postgres table dynamowire creates for a table named {@code orders} with no
     * sort key -- see {@code PgItemStore}'s own {@code pgTableName}: {@code "dynamo_item_" +
     * lowercased table name}. Deliberately hardcoded here rather than discovered, the same way a
     * real SQL client pointed at a dynamowire-backed table would have to know this name -- it's
     * dynamowire's own documented physical naming convention, not an implementation detail this
     * test reaches into.
     */
    private static final String PHYSICAL_TABLE = "dynamo_item_orders";

    @Test
    void aDynamoDbPutItemIsVisibleAsASqlCacheHitOnTheExactSameRow() throws Exception {
        try (RealPostgres postgres = RealPostgres.start();
                WarpProcess warp = WarpProcess.builder()
                        .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                        .frontend("dynamowire", "WARP_DYNAMOWIRE_PORT")
                        .frontend("pgwire", "WARP_PGWIRE_PORT")
                        .env("WARP_CACHE_TABLES", PHYSICAL_TABLE)
                        .env("WARP_ADMIN_TOKEN", ADMIN_TOKEN)
                        .env("WARP_OTEL_ENDPOINT", "disabled")
                        .start()) {

            try (DynamoDbClient dynamo = dynamoClient(warp.port("dynamowire"))) {
                dynamo.createTable(CreateTableRequest.builder()
                        .tableName("orders")
                        .attributeDefinitions(AttributeDefinition.builder()
                                .attributeName("id").attributeType(ScalarAttributeType.S).build())
                        .keySchema(KeySchemaElement.builder().attributeName("id").keyType(KeyType.HASH).build())
                        // CreateTable needs a billing mode (or provisioned throughput), as on real DynamoDB.
                        .billingMode(BillingMode.PAY_PER_REQUEST)
                        .build());
                dynamo.putItem(PutItemRequest.builder().tableName("orders")
                        .item(Map.of(
                                "id", AttributeValue.builder().s("item-42").build(),
                                "amount", AttributeValue.builder().n("129.99").build()))
                        .build());

                // Real GetItem, real Postgres round trip -- populates RowCache under the PHYSICAL
                // table name (dynamo_item_orders|42|), not dynamowire's own logical "orders" name.
                dynamo.getItem(GetItemRequest.builder().tableName("orders")
                        .key(Map.of("id", AttributeValue.builder().s("item-42").build()))
                        .build());
            }

            // The actual cross-protocol claim: a real SQL SELECT-by-primary-key over real pgwire/
            // JDBC, against the physical table dynamowire's GetItem above already populated the
            // row cache for -- CacheStage's own SQL-side fast path (tryRowCacheLookup) must find
            // that exact entry and never touch Postgres for this read at all.
            try (Connection conn = DriverManager.getConnection(
                    "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres", postgres.username(), postgres.password());
                    PreparedStatement ps = conn.prepareStatement(
                            "SELECT item FROM " + PHYSICAL_TABLE + " WHERE pk_value = ?")) {
                ps.setString(1, "item-42");
                try (ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next(), "expected one row for pk_value=item-42");
                    String itemJson = rs.getString(1);
                    assertTrue(itemJson.contains("item-42"),
                            "the SQL-visible row must be the same item DynamoDB wrote -- got: " + itemJson);
                    assertTrue(itemJson.contains("129.99"),
                            "the SQL-visible row must carry the same attribute DynamoDB wrote -- got: " + itemJson);
                }
            }

            // Not "it returned the right data" (Postgres would also return the right data on a
            // real, uncached round trip) -- specifically that it came from the shared row cache,
            // under the pgwire protocol label, proving CacheStage's fast path is what served it.
            String summary = metricsSummary(warp);
            assertTrue(summary.contains("\"protocol\":\"pgwire\"") && summary.contains("\"outcome\":\"cache_hit\""),
                    "expected a pgwire cache_hit in rttByOutcome (the SQL side hitting dynamowire's "
                            + "own populated row-cache entry) -- got: " + summary);
        }
    }

    @Test
    void aSqlUpdateByPrimaryKeyInvalidatesTheRowDynamoDbSeesNext() throws Exception {
        try (RealPostgres postgres = RealPostgres.start();
                WarpProcess warp = WarpProcess.builder()
                        .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                        .frontend("dynamowire", "WARP_DYNAMOWIRE_PORT")
                        .frontend("pgwire", "WARP_PGWIRE_PORT")
                        .env("WARP_CACHE_TABLES", PHYSICAL_TABLE)
                        .env("WARP_ADMIN_TOKEN", ADMIN_TOKEN)
                        .env("WARP_OTEL_ENDPOINT", "disabled")
                        .start()) {

            try (DynamoDbClient dynamo = dynamoClient(warp.port("dynamowire"))) {
                dynamo.createTable(CreateTableRequest.builder()
                        .tableName("orders")
                        .attributeDefinitions(AttributeDefinition.builder()
                                .attributeName("id").attributeType(ScalarAttributeType.S).build())
                        .keySchema(KeySchemaElement.builder().attributeName("id").keyType(KeyType.HASH).build())
                        // CreateTable needs a billing mode (or provisioned throughput), as on real DynamoDB.
                        .billingMode(BillingMode.PAY_PER_REQUEST)
                        .build());
                dynamo.putItem(PutItemRequest.builder().tableName("orders")
                        .item(Map.of("id", AttributeValue.builder().s("item-77").build(),
                                "status", AttributeValue.builder().s("pending").build()))
                        .build());
                // Warm the row cache the same way the other test does.
                dynamo.getItem(GetItemRequest.builder().tableName("orders")
                        .key(Map.of("id", AttributeValue.builder().s("item-77").build()))
                        .build());

                // A real SQL UPDATE against the same primary key, over real pgwire/JDBC -- not
                // through dynamowire at all. CacheStage#invalidateRowCacheForPointWrite must drop
                // the exact row-cache entry dynamowire's own GetItem above just populated. A real
                // bind parameter, not an inlined literal: the invalidation regex (like the lookup
                // one) only recognizes the `?`-placeholder shape a real prepared statement sends,
                // matching how CacheStage sees sqlText/bindParams as separate fields throughout.
                try (Connection conn = DriverManager.getConnection(
                        "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres", postgres.username(), postgres.password());
                        PreparedStatement ps = conn.prepareStatement(
                                "UPDATE " + PHYSICAL_TABLE + " SET item = ?::jsonb WHERE pk_value = ?")) {
                    ps.setString(1, "{\"id\":{\"S\":\"77\"},\"status\":{\"S\":\"shipped\"}}");
                    ps.setString(2, "item-77");
                    ps.executeUpdate();
                }

                var resp = dynamo.getItem(GetItemRequest.builder().tableName("orders")
                        .key(Map.of("id", AttributeValue.builder().s("item-77").build()))
                        .build());
                assertEquals("shipped", resp.item().get("status").s(),
                        "dynamowire's GetItem must see the fresh row the SQL UPDATE wrote, not a "
                                + "stale row-cache entry from before the SQL-side write");
            }
        }
    }

    // ---------------------------------------------------------------- dynamowire writes and everything SQL cached

    private static final String INVENTORY = "dynamo_item_inventory";

    private static WarpProcess inventoryWarp(RealPostgres postgres) throws Exception {
        return WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("dynamowire", "WARP_DYNAMOWIRE_PORT")
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_CACHE_TABLES", INVENTORY)
                .env("WARP_DYNAMOWIRE_TTL_SWEEP_MS", "500")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
    }

    private static Connection pgwire(WarpProcess warp, RealPostgres postgres) throws Exception {
        return DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres",
                postgres.username(), postgres.password());
    }

    private static void createInventory(DynamoDbClient dynamo) {
        dynamo.createTable(CreateTableRequest.builder().tableName("inventory")
                .attributeDefinitions(AttributeDefinition.builder().attributeName("id").attributeType(ScalarAttributeType.S).build())
                .keySchema(KeySchemaElement.builder().attributeName("id").keyType(KeyType.HASH).build())
                .billingMode(BillingMode.PAY_PER_REQUEST)
                .build());
    }

    private static AttributeValue s(String value) {
        return AttributeValue.builder().s(value).build();
    }

    private static void put(DynamoDbClient dynamo, String id, String status) {
        dynamo.putItem(PutItemRequest.builder().tableName("inventory").item(Map.of("id", s(id), "status", s(status))).build());
    }

    /** Every status in the table, through a query only the result cache can hold. */
    private static String statuses(Connection sql) throws Exception {
        try (Statement statement = sql.createStatement();
                ResultSet rs = statement.executeQuery(
                        "SELECT coalesce(string_agg(item->'status'->>'S', ',' ORDER BY pk_value), '') FROM " + INVENTORY)) {
            rs.next();
            return rs.getString(1);
        }
    }

    /** One item through SQL by its key: the shape the shared row cache serves. */
    private static String row(Connection sql, String id) throws Exception {
        try (PreparedStatement ps = sql.prepareStatement("SELECT item FROM " + INVENTORY + " WHERE pk_value = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    private static void setStatusBehindWarp(RealPostgres postgres, String status) throws Exception {
        try (Connection direct = DriverManager.getConnection(
                "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database(),
                postgres.username(), postgres.password());
                PreparedStatement ps = direct.prepareStatement(
                        "UPDATE " + INVENTORY + " SET item = jsonb_set(item, '{status,S}', to_jsonb(?::text))")) {
            ps.setString(1, status);
            ps.executeUpdate();
        }
    }

    @Test
    void dynamoDbWritesInvalidateWhatSqlCached() throws Exception {
        try (RealPostgres postgres = RealPostgres.start();
                WarpProcess warp = inventoryWarp(postgres);
                DynamoDbClient dynamo = dynamoClient(warp.port("dynamowire"));
                Connection sql = pgwire(warp, postgres)) {
            createInventory(dynamo);
            put(dynamo, "a", "in");
            assertEquals("in", statuses(sql));
            setStatusBehindWarp(postgres, "changed behind Warp");
            assertEquals("in", statuses(sql), "the second SQL read comes from the result cache");

            put(dynamo, "b", "new");
            assertEquals("changed behind Warp,new", statuses(sql), "after PutItem");

            dynamo.updateItem(UpdateItemRequest.builder().tableName("inventory").key(Map.of("id", s("b")))
                    .updateExpression("SET #s = :s").expressionAttributeNames(Map.of("#s", "status"))
                    .expressionAttributeValues(Map.of(":s", s("sent"))).build());
            assertEquals("changed behind Warp,sent", statuses(sql), "after UpdateItem");

            dynamo.deleteItem(DeleteItemRequest.builder().tableName("inventory").key(Map.of("id", s("b"))).build());
            assertEquals("changed behind Warp", statuses(sql), "after DeleteItem");

            // Expiry by TimeToLive is a write too.
            dynamo.updateTimeToLive(UpdateTimeToLiveRequest.builder().tableName("inventory")
                    .timeToLiveSpecification(TimeToLiveSpecification.builder().enabled(true).attributeName("until").build()).build());
            long until = System.currentTimeMillis() / 1000 + 3;
            dynamo.putItem(PutItemRequest.builder().tableName("inventory").item(Map.of("id", s("c"), "status", s("held"),
                    "until", AttributeValue.builder().n(Long.toString(until)).build())).build());
            assertEquals("changed behind Warp,held", statuses(sql));
            Thread.sleep(Math.max(0, until * 1000 - System.currentTimeMillis()) + 2_000);
            assertEquals("changed behind Warp", statuses(sql), "after the TTL sweep");

            // A table made again under the same name starts empty, for SQL as for DynamoDB.
            assertTrue(row(sql, "a").contains("changed behind Warp"));
            dynamo.deleteTable(DeleteTableRequest.builder().tableName("inventory").build());
            createInventory(dynamo);
            assertNull(row(sql, "a"), "the deleted table's cached row must not answer");
            assertEquals("", statuses(sql), "nor its cached query results");
        }
    }

    @Test
    void aSqlWriteSpelledWithASchemaOrBehindACommentInvalidatesTheDynamoRow() throws Exception {
        try (RealPostgres postgres = RealPostgres.start();
                WarpProcess warp = inventoryWarp(postgres);
                DynamoDbClient dynamo = dynamoClient(warp.port("dynamowire"));
                Connection sql = pgwire(warp, postgres)) {
            createInventory(dynamo);
            put(dynamo, "a", "in");
            assertTrue(row(sql, "a").contains("\"in\""));

            for (String[] write : new String[][] {
                    {"UPDATE public." + INVENTORY, "qualified"},
                    {"/* app=stock */ UPDATE " + INVENTORY, "commented"}}) {
                try (PreparedStatement ps = sql.prepareStatement(write[0] + " SET item = ?::jsonb WHERE pk_value = ?")) {
                    ps.setString(1, "{\"id\":{\"S\":\"a\"},\"status\":{\"S\":\"" + write[1] + "\"}}");
                    ps.setString(2, "a");
                    ps.execute();
                }
                assertTrue(row(sql, "a").contains(write[1]), write[1] + " write");
            }
        }
    }
}
