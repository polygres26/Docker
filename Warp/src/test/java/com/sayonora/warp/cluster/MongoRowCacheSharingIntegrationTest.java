package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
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
 */
class MongoRowCacheSharingIntegrationTest {

    private static RealPostgres postgres;
    private static WarpProcess warp;
    private static MongoClient mongo;
    private static Connection sql;
    private static Connection behindWarp;

    @BeforeAll
    static void start() throws Exception {
        postgres = RealPostgres.start();
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("mongowire", "WARP_MONGOWIRE_PORT")
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                // Any non-empty list switches the cache on; document rows do not have to be listed.
                .env("WARP_CACHE_TABLES", "unrelated_table")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
        mongo = MongoClients.create("mongodb://localhost:" + warp.port("mongowire") + "/?directConnection=true");
        sql = DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/postgres",
                postgres.username(), postgres.password());
        behindWarp = DriverManager.getConnection(
                "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database(),
                postgres.username(), postgres.password());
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
        try (PreparedStatement ps = sql.prepareStatement("SELECT doc FROM " + table + " WHERE id = ?")) {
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
}
