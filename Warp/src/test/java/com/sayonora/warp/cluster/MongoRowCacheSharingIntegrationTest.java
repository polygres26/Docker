package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.mongodb.MongoNamespace;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.RenameCollectionOptions;
import com.sayonora.warp.core.DdlTemplates;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The {@link RowCache} between mongowire and the SQL front ends, end to end: a real MongoDB Java driver and a real
 * pgwire JDBC connection against one Warp subprocess and a real Postgres.
 *
 * <p>The sharing is one-way. A SQL {@code SELECT doc ... WHERE id = ?} fills and reads the cache; mongowire never reads
 * or fills it, and invalidates it on its writes. A third connection goes straight to Postgres, behind Warp's back: that
 * is what tells a cached answer (the old value) from a fresh one.
 *
 * <p>The collections {@code invoices}, {@code receipts} and {@code stock} are also listed in {@code WARP_CACHE_TABLES}, so
 * SQL reads of them in other shapes are cached too, by the query-result and primary-key tiers.
 */
class MongoRowCacheSharingIntegrationTest {

    private static RealPostgres postgres;
    private static WarpProcess warp;
    private static MongoClient mongo;
    private static Connection sql;
    private static Connection behindWarp;

    private static final String CACHE_TABLES = "invoices,receipts,stock";

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        behindWarp = DriverManager.getConnection(
                "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database(),
                postgres.username(), postgres.password());
        // Primary keys are discovered at startup, so the collection the primary-key tier is tested on exists before Warp does.
        createCollectionTable("test", "stock");
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("mongowire", "WARP_MONGOWIRE_PORT")
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                // Any non-empty list switches the cache on; document rows do not have to be listed.
                .env("WARP_CACHE_TABLES", CACHE_TABLES)
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
        mongo = MongoClients.create("mongodb://localhost:" + warp.port("mongowire") + "/?directConnection=true");
        sql = pgwire(warp);
    }

    private static Connection pgwire(WarpProcess instance) throws SQLException {
        return DriverManager.getConnection("jdbc:postgresql://localhost:" + instance.port("pgwire") + "/postgres",
                postgres.username(), postgres.password());
    }

    /** A collection's table as mongowire makes it, from mongowire's own DDL. */
    private static void createCollectionTable(String database, String collection) throws SQLException {
        try (var statement = behindWarp.createStatement()) {
            DdlTemplates.run(statement, "postgres", "mongowire_database", Map.of("schema", database,
                    "catalog", database + ".__warp_catalog", "unique_keys", database + ".__warp_uk", "index", "__warp_uk_id_" + database));
            DdlTemplates.run(statement, "postgres", "mongowire_collection",
                    Map.of("table", database + "." + collection, "index", "wseq_" + collection));
        }
    }

    @AfterAll
    static void stop() throws Exception {
        if (behindWarp != null) {
            behindWarp.close();
        }
        if (sql != null) {
            sql.close();
        }
        if (mongo != null) {
            mongo.close();
        }
        if (warp != null) {
            warp.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    private static MongoCollection<Document> collection(String name) {
        return mongo.getDatabase("test").getCollection(name);
    }

    private static void insert(String collection, String status) {
        collection(collection).insertOne(new Document("_id", "u1").append("status", status));
    }

    private static void mongoUpdate(String collection, String status) {
        collection(collection).updateOne(new Document("_id", "u1"), new Document("$set", new Document("status", status)));
    }

    private static String mongoStatus(String collection) {
        Document found = collection(collection).find(new Document("_id", "u1")).first();
        return found == null ? null : found.getString("status");
    }

    /** The status in the {@code doc} column, read through Warp by exact id: the shape the row cache serves. */
    private static String sqlStatus(String table) throws SQLException {
        return sqlStatus(sql, table);
    }

    private static String sqlStatus(Connection connection, String table) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT doc FROM " + table + " WHERE id = ?")) {
            // The id column holds the Extended-JSON form of _id, so a string id keeps its quotes.
            ps.setString(1, "\"u1\"");
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Document.parse(rs.getString(1)).getString("status") : null;
            }
        }
    }

    private static int update(Connection connection, String table, String status, String where, String id) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "UPDATE " + table + " SET doc = jsonb_set(doc, '{status}', to_jsonb(?::text)) WHERE " + where)) {
            ps.setString(1, status);
            ps.setString(2, id);
            return ps.executeUpdate();
        }
    }

    private static void changeBehindWarp(String table, String status) throws SQLException {
        assertEquals(1, update(behindWarp, table, status, "id = ?", "\"u1\""));
    }

    private static void mongoWriteInvalidatesTheSqlRead(String name) throws SQLException {
        String table = "\"test\".\"" + name + "\"";
        insert(name, "new");
        assertEquals("new", mongoStatus(name));
        changeBehindWarp(table, "changed");
        assertEquals("changed", sqlStatus(table), "mongowire's find must not have filled the row cache");
        changeBehindWarp(table, "changed again");
        assertEquals("changed", sqlStatus(table), "the second SQL read comes from the row cache");
        mongoUpdate(name, "updated");
        assertEquals("updated", sqlStatus(table), "a mongowire update must invalidate the row SQL cached");
        collection(name).deleteOne(new Document("_id", "u1"));
        assertNull(sqlStatus(table), "a mongowire delete must invalidate the row SQL cached");
    }

    @Test
    void aMongoWriteInvalidatesTheRowSqlCachedInALowerCaseCollection() throws Exception {
        mongoWriteInvalidatesTheSqlRead("profiles");
    }

    @Test
    void aMongoWriteInvalidatesTheRowSqlCachedInAMixedCaseCollection() throws Exception {
        mongoWriteInvalidatesTheSqlRead("userProfiles");
    }

    @Test
    void collectionsDifferingOnlyInCaseKeepSeparateRows() throws Exception {
        insert("accounts", "lower");
        insert("Accounts", "upper");
        assertEquals("lower", sqlStatus("\"test\".\"accounts\""));
        assertEquals("upper", sqlStatus("\"test\".\"Accounts\""));

        changeBehindWarp("\"test\".\"accounts\"", "lower behind");
        mongoUpdate("Accounts", "upper updated");
        assertEquals("upper updated", sqlStatus("\"test\".\"Accounts\""));
        assertEquals("lower", sqlStatus("\"test\".\"accounts\""), "the other collection's row stays cached");
    }

    @Test
    void anUnquotedSqlNameMeansTheLowerCaseTableAsInPostgres() throws Exception {
        insert("sessionData", "mixed");
        assertEquals("mixed", sqlStatus("\"test\".\"sessionData\""));
        // There is no table test.sessiondata, so Postgres has to say so; the quoted table's cached row must not answer.
        assertThrows(SQLException.class, () -> sqlStatus("test.sessionData"));

        insert("devices", "plain");
        assertEquals("plain", sqlStatus("\"test\".\"devices\""));
        changeBehindWarp("\"test\".\"devices\"", "behind");
        assertEquals("plain", sqlStatus("TEST.Devices"), "unquoted TEST.Devices is the same table, and the same cached row");
        update(sql, "Test.DEVICES", "written unquoted", "id = ?", "\"u1\"");
        assertEquals("written unquoted", sqlStatus("\"test\".\"devices\""));
        update(sql, "Test.DEVICES", "by pattern", "id LIKE ?", "%u1%");
        assertEquals("by pattern", sqlStatus("\"test\".\"devices\""));
    }

    /** {@code warp_invalidate} takes names in any case, so it has to reach a mixed-case collection. */
    @Test
    void aDeclaredInvalidationReachesAMixedCaseCollection() throws Exception {
        String table = "\"test\".\"auditTrail\"";
        insert("auditTrail", "first");
        assertEquals("first", sqlStatus(table));
        changeBehindWarp(table, "second");
        assertEquals("first", sqlStatus(table));
        try (var statement = sql.createStatement()) {
            statement.executeQuery("SELECT warp_invalidate('test.auditTrail')").close();
        }
        assertEquals("second", sqlStatus(table));
    }

    @Test
    void aSqlWriteInvalidatesTheRowsOfAMixedCaseCollection() throws Exception {
        String table = "\"test\".\"orderLines\"";
        insert("orderLines", "pending");
        assertEquals("pending", sqlStatus(table));

        // Names the one row.
        update(sql, table, "by id", "id = ?", "\"u1\"");
        assertEquals("by id", sqlStatus(table));

        // Does not name it, so every cached row of the table has to go.
        update(sql, table, "by pattern", "id LIKE ?", "%u1%");
        assertEquals("by pattern", sqlStatus(table));

        try (PreparedStatement ps = sql.prepareStatement("DELETE FROM " + table + " WHERE id = ?")) {
            ps.setString(1, "\"u1\"");
            assertEquals(1, ps.executeUpdate());
        }
        assertNull(sqlStatus(table));
        assertNull(mongoStatus("orderLines"));
    }

    /**
     * mongowire's source of truth is the {@code bson} column; {@code doc} is a mirror it writes for SQL readers. A SQL
     * UPDATE of {@code doc} is therefore seen by SQL and not by MongoDB clients, and the next mongowire write of the
     * document replaces it. Documented in docs/WARP_GUIDE.md, "The MongoDB store".
     */
    @Test
    void aSqlUpdateOfTheDocColumnDoesNotChangeTheDocumentMongoDbReads() throws Exception {
        String table = "\"test\".\"shipments\"";
        insert("shipments", "pending");
        assertEquals("pending", sqlStatus(table));

        update(sql, table, "shipped", "id = ?", "\"u1\"");
        assertEquals("shipped", sqlStatus(table));
        assertEquals("pending", mongoStatus("shipments"));

        collection("shipments").updateOne(new Document("_id", "u1"), new Document("$set", new Document("carrier", "x")));
        assertEquals("pending", sqlStatus(table), "mongowire rewrote the mirror from its own copy");
    }

    /** Leaves {@code table}'s row cached with {@code status}, and proves it: Postgres holds something else. */
    private static void cacheRowThenChangeBehindWarp(String table, String status) throws SQLException {
        assertEquals(status, sqlStatus(table));
        changeBehindWarp(table, "changed behind Warp");
        assertEquals(status, sqlStatus(table), "the second SQL read comes from the row cache");
    }

    // ---------------------------------------------------------------- mongowire operations that replace or remove tables

    @Test
    void aMongoDropInvalidatesTheRowSqlCached() throws Exception {
        String table = "\"test\".\"dropped\"";
        insert("dropped", "old");
        cacheRowThenChangeBehindWarp(table, "old");

        collection("dropped").drop();
        assertThrows(SQLException.class, () -> sqlStatus(table), "the table is gone, so the cached row must not answer");
        insert("dropped", "new collection");
        assertEquals("new collection", sqlStatus(table));
    }

    @Test
    void aMongoRenameInvalidatesTheRowsOfBothCollections() throws Exception {
        insert("draft", "draft");
        insert("published", "replaced");
        cacheRowThenChangeBehindWarp("\"test\".\"draft\"", "draft");
        cacheRowThenChangeBehindWarp("\"test\".\"published\"", "replaced");
        changeBehindWarp("\"test\".\"draft\"", "draft");

        collection("draft").renameCollection(new MongoNamespace("test", "published"), new RenameCollectionOptions().dropTarget(true));

        assertThrows(SQLException.class, () -> sqlStatus("\"test\".\"draft\""));
        assertEquals("draft", sqlStatus("\"test\".\"published\""), "the target now holds the renamed collection's document");
    }

    @Test
    void anOutStageInvalidatesTheRowsOfTheCollectionItReplaces() throws Exception {
        insert("source", "from the pipeline");
        insert("report", "old report");
        cacheRowThenChangeBehindWarp("\"test\".\"report\"", "old report");

        collection("source").aggregate(List.of(new Document("$out", "report"))).toCollection();

        assertEquals("from the pipeline", sqlStatus("\"test\".\"report\""));
    }

    @Test
    void droppingTheDatabaseInvalidatesTheRowsOfItsCollections() throws Exception {
        var scratch = mongo.getDatabase("scratch");
        scratch.getCollection("notes").insertOne(new Document("_id", "u1").append("status", "old"));
        cacheRowThenChangeBehindWarp("\"scratch\".\"notes\"", "old");

        scratch.drop();

        assertThrows(SQLException.class, () -> sqlStatus("\"scratch\".\"notes\""));
        scratch.getCollection("notes").insertOne(new Document("_id", "u1").append("status", "new database"));
        assertEquals("new database", sqlStatus("\"scratch\".\"notes\""));
    }

    @Test
    void ttlExpiryInvalidatesTheRowSqlCached() throws Exception {
        String table = "\"test\".\"leases\"";
        long expiresAt = System.currentTimeMillis() + 3_000;
        collection("leases").insertOne(new Document("_id", "u1").append("status", "held").append("until", new Date(expiresAt)));
        collection("leases").createIndex(new Document("until", 1), new IndexOptions().expireAfter(0L, TimeUnit.SECONDS));
        cacheRowThenChangeBehindWarp(table, "held");

        Thread.sleep(Math.max(0, expiresAt - System.currentTimeMillis()) + 300);
        // mongowire expires documents when it next reads the collection.
        assertNull(mongoStatus("leases"));
        assertNull(sqlStatus(table), "the expired document's cached row must not answer");
    }

    // ---------------------------------------------------------------- mongowire writes and the SQL result and primary-key caches

    /** Every status in a collection, through a query only the result cache can hold. */
    private static String sqlStatuses(String collection) throws SQLException {
        try (var statement = sql.createStatement();
                ResultSet rs = statement.executeQuery(
                        "SELECT coalesce(string_agg(doc->>'status', ',' ORDER BY id), '') FROM \"test\".\"" + collection + "\"")) {
            rs.next();
            return rs.getString(1);
        }
    }

    @Test
    void mongoWritesInvalidateCachedSqlQueryResults() throws Exception {
        insert("invoices", "open");
        assertEquals("open", sqlStatuses("invoices"));
        changeBehindWarp("\"test\".\"invoices\"", "changed behind Warp");
        assertEquals("open", sqlStatuses("invoices"), "the second SQL read comes from the result cache");

        mongoUpdate("invoices", "paid");
        assertEquals("paid", sqlStatuses("invoices"), "after updateOne");

        collection("invoices").insertOne(new Document("_id", "u2").append("status", "new"));
        assertEquals("paid,new", sqlStatuses("invoices"), "after insertOne");

        collection("invoices").findOneAndUpdate(new Document("_id", "u2"), new Document("$set", new Document("status", "sent")));
        assertEquals("paid,sent", sqlStatuses("invoices"), "after findAndModify");

        collection("invoices").deleteOne(new Document("_id", "u2"));
        assertEquals("paid", sqlStatuses("invoices"), "after deleteOne");

        collection("invoices").drop();
        assertThrows(SQLException.class, () -> sqlStatuses("invoices"), "after drop");
    }

    @Test
    void anOutStageInvalidatesCachedSqlQueryResults() throws Exception {
        insert("receipts", "old");
        insert("receiptsSource", "replacement");
        assertEquals("old", sqlStatuses("receipts"));

        collection("receiptsSource").aggregate(List.of(new Document("$out", "receipts"))).toCollection();

        assertEquals("replacement", sqlStatuses("receipts"));
    }

    /** A point read by primary key in a shape the document row cache does not take, so the primary-key tier does. */
    private static String stockStatus(String id) throws SQLException {
        try (PreparedStatement ps = sql.prepareStatement("SELECT id, doc ->> 'status' FROM test.stock WHERE id = ?")) {
            ps.setString(1, "\"" + id + "\"");
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(2) : null;
            }
        }
    }

    @Test
    void mongoWritesAndUnqualifiedSqlWritesInvalidateThePrimaryKeyCache() throws Exception {
        assertNull(stockStatus("u1"), "cached as 'no such row'");
        insert("stock", "in");
        assertEquals("in", stockStatus("u1"), "after insertOne");
        changeBehindWarp("test.stock", "changed behind Warp");
        assertEquals("in", stockStatus("u1"), "the second SQL read comes from the primary-key cache");

        mongoUpdate("stock", "reserved");
        assertEquals("reserved", stockStatus("u1"), "after updateOne");

        // The same row, named without its schema.
        try (Connection other = pgwire(warp); var statement = other.createStatement()) {
            statement.execute("SET search_path TO test");
            assertEquals(1, update(other, "stock", "written unqualified", "id = ?", "\"u1\""));
        }
        assertEquals("written unqualified", stockStatus("u1"), "after a SQL UPDATE through search_path");

        collection("stock").deleteOne(new Document("_id", "u1"));
        assertNull(stockStatus("u1"), "after deleteOne");
    }

    // ---------------------------------------------------------------- SQL writes that name a collection less plainly

    @Test
    void aSqlWriteThroughSearchPathInvalidatesTheDocumentRow() throws Exception {
        String table = "\"test\".\"cartItems\"";
        insert("cartItems", "added");
        cacheRowThenChangeBehindWarp(table, "added");

        try (Connection other = pgwire(warp); var statement = other.createStatement()) {
            statement.execute("SET search_path TO test");
            update(other, "\"cartItems\"", "by id", "id = ?", "\"u1\"");
            assertEquals("by id", sqlStatus(table));
            update(other, "\"cartItems\"", "by pattern", "id LIKE ?", "%u1%");
            assertEquals("by pattern", sqlStatus(table));
            try (PreparedStatement ps = other.prepareStatement("DELETE FROM \"cartItems\" WHERE id = ?")) {
                ps.setString(1, "\"u1\"");
                ps.executeUpdate();
            }
            assertNull(sqlStatus(table));
        }
    }

    /** Runs a statement with two string parameters through Warp; what it reports is not the subject here. */
    private static void run(String statement, String first, String second) throws SQLException {
        try (PreparedStatement ps = sql.prepareStatement(statement)) {
            ps.setString(1, first);
            ps.setString(2, second);
            ps.execute();
        }
    }

    @Test
    void aSqlWriteBehindACommentInvalidatesTheDocumentRow() throws Exception {
        String table = "\"test\".\"coupons\"";
        String set = "UPDATE " + table + " SET doc = jsonb_set(doc, '{status}', to_jsonb(?::text)) WHERE ";
        insert("coupons", "issued");
        cacheRowThenChangeBehindWarp(table, "issued");

        run("/* app=billing */ " + set + "id = ?", "by id", "\"u1\"");
        assertEquals("by id", sqlStatus(table));

        run("-- nightly job\n" + set + "id LIKE ?", "by pattern", "%u1%");
        assertEquals("by pattern", sqlStatus(table));
    }

    @Test
    void aWritableCteInvalidatesTheDocumentRow() throws Exception {
        String table = "\"test\".\"vouchers\"";
        insert("vouchers", "issued");
        cacheRowThenChangeBehindWarp(table, "issued");

        run("WITH changed AS (UPDATE " + table + " SET doc = jsonb_set(doc, '{status}', to_jsonb(?::text)) WHERE id = ? "
                + "RETURNING id) SELECT count(*) FROM changed", "redeemed", "\"u1\"");

        assertEquals("redeemed", sqlStatus(table));
    }

    @Test
    void aTruncateOfSeveralTablesInvalidatesEveryOne() throws Exception {
        insert("binA", "full");
        insert("binB", "full");
        cacheRowThenChangeBehindWarp("\"test\".\"binA\"", "full");
        cacheRowThenChangeBehindWarp("\"test\".\"binB\"", "full");

        try (var statement = sql.createStatement()) {
            statement.execute("TRUNCATE \"test\".\"binA\", \"test\".\"binB\"");
        }

        assertNull(sqlStatus("\"test\".\"binA\""));
        assertNull(sqlStatus("\"test\".\"binB\""));
    }

    // ---------------------------------------------------------------- names without a database, and other nodes

    @Test
    void aDeclaredInvalidationWithoutTheDatabaseReachesTheDocumentRows() throws Exception {
        String table = "\"test\".\"shipLog\"";
        insert("shipLog", "first");
        cacheRowThenChangeBehindWarp(table, "first");

        try (var statement = sql.createStatement();
                ResultSet rs = statement.executeQuery("SELECT warp_invalidate('shipLog')")) {
            rs.next();
            assertEquals(1, rs.getInt(1), "one table Warp caches");
        }

        assertEquals("changed behind Warp", sqlStatus(table));
    }

    /** The second node never serves a MongoDB request: what it knows about collections, the cluster told it. */
    @Test
    void aSqlWriteThroughAnotherNodeInvalidatesTheDocumentRow() throws Exception {
        String table = "\"test\".\"fleet\"";
        try (WarpProcess first = clusterNode().frontend("mongowire", "WARP_MONGOWIRE_PORT").start();
                WarpProcess second = clusterNode().start();
                MongoClient client = MongoClients.create("mongodb://localhost:" + first.port("mongowire") + "/?directConnection=true");
                Connection one = pgwire(first);
                Connection other = pgwire(second)) {
            client.getDatabase("test").getCollection("fleet").insertOne(new Document("_id", "u1").append("status", "docked"));
            assertEquals("docked", sqlStatus(one, table));
            changeBehindWarp(table, "changed behind Warp");
            assertEquals("docked", sqlStatus(one, table), "the second SQL read comes from the row cache");

            update(other, table, "sailed", "id = ?", "\"u1\"");
            assertEquals("sailed", sqlStatus(one, table), "the first node must not keep the row the second node changed");

            changeBehindWarp(table, "changed behind Warp");
            assertEquals("sailed", sqlStatus(other, table), "the two nodes share one row cache, and both know the collection");

            update(other, table, "returned", "id LIKE ?", "%u1%");
            assertEquals("returned", sqlStatus(one, table));
        }
    }

    private static WarpProcess.Builder clusterNode() {
        return WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_CACHE_TABLES", CACHE_TABLES)
                .env("WARP_CLUSTER_ENABLED", "true")
                .env("WARP_CLUSTER_SEED_NODES", "127.0.0.1:47500..47509")
                // two nodes run on one host, so neither may claim the fixed default MCP port
                .env("WARP_MCP_PORT", "0")
                .env("WARP_OTEL_ENDPOINT", "disabled");
    }
}
