package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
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
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Cache correctness around transactions, end to end: a real Postgres behind a real Warp process, real
 * JDBC sessions over pgwire. The unit tests prove the rules against a fake backend; this proves the
 * wiring (BEGIN/COMMIT/ROLLBACK reach the cache) and that the answers a client sees are the ones Postgres
 * would give.
 *
 * <p>Every assertion below fails on the cache as it was before: it invalidated when a write STATEMENT ran
 * rather than when it COMMITTED, so another session's read in between re-cached the old row (stale after
 * the commit), and a transaction's own read of its uncommitted row was cached for everybody (a dirty read
 * that survived the rollback).
 */
class CacheTransactionLiveTest {

    private static final String ADMIN_TOKEN = "cache-transaction-live-token";
    private static final String TABLE = "txn_orders";

    private static Connection open(RealPostgres pg, WarpProcess warp) throws Exception {
        return DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/" + pg.database(),
                pg.username(), pg.password());
    }

    /** A point lookup: served by the primary-key tier. */
    private static String value(Connection c, int id) throws Exception {
        try (PreparedStatement ps = c.prepareStatement("SELECT v FROM " + TABLE + " WHERE id = ?")) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    /** A whole-table read: served by the result tier. */
    private static String all(Connection c) throws Exception {
        List<String> out = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT v FROM " + TABLE + " ORDER BY id");
                ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return String.join(",", out);
    }

    private static JsonObject cacheStats(WarpProcess warp) throws Exception {
        HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + warp.metricsPort() + "/api/cache/stats"))
                .header("Authorization", "Bearer " + ADMIN_TOKEN).timeout(Duration.ofSeconds(5)).GET().build();
        HttpResponse<String> resp = HttpClient.newHttpClient().send(req, HttpResponse.BodyHandlers.ofString());
        return JsonParser.parseString(resp.body()).getAsJsonObject();
    }

    private static long hits(JsonObject stats, String tier) {
        return stats.getAsJsonObject("tiers").getAsJsonObject(tier).get("hits").getAsLong();
    }

    @Test
    void transactionsNeitherLoseNorLeakCacheEntries() throws Exception {
        try (RealPostgres pg = RealPostgres.start()) {
            try (Connection direct = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                    Statement st = direct.createStatement()) {
                st.execute("CREATE TABLE " + TABLE + " (id int PRIMARY KEY, v text)");
                st.execute("INSERT INTO " + TABLE + " VALUES (1, 'a'), (2, 'b')");
            }
            try (WarpProcess warp = WarpProcess.builder()
                    .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                    .frontend("pgwire", "WARP_PGWIRE_PORT")
                    .env("WARP_CACHE_TABLES", TABLE)
                    .env("WARP_CACHE_TTL_MS", "120000")
                    .env("WARP_ADMIN_TOKEN", ADMIN_TOKEN)
                    .env("WARP_OTEL_ENDPOINT", "disabled")
                    .start();
                    Connection a = open(pg, warp);
                    Connection b = open(pg, warp)) {

                // --- warm both tiers; the second read of each must be a cache hit, or this test proves nothing
                assertEquals("a", value(a, 1));
                assertEquals("a,b", all(a));
                assertEquals("a", value(a, 1));
                assertEquals("a,b", all(a));
                JsonObject warm = cacheStats(warp);
                assertTrue(hits(warm, "pk") >= 1 && hits(warm, "result") >= 1, "the cache must be serving: " + warm);

                // --- 1. a write that has not committed must not disturb anyone else, and must not be the moment of invalidation
                b.setAutoCommit(false);
                try (PreparedStatement ps = b.prepareStatement("UPDATE " + TABLE + " SET v = 'changed' WHERE id = 1")) {
                    ps.executeUpdate();
                }
                // Another session reads while the transaction is open: the committed value, and (the bug) this
                // read used to re-fill the cache with it AFTER the invalidation, where it outlived the commit.
                assertEquals("a", value(a, 1));
                assertEquals("a,b", all(a));
                b.commit();
                assertEquals("changed", value(a, 1), "the commit must be visible to a cached point lookup");
                assertEquals("changed,b", all(a), "the commit must be visible to a cached result");

                // --- 2. a transaction's own uncommitted row is never handed to anyone else
                try (PreparedStatement ps = b.prepareStatement("UPDATE " + TABLE + " SET v = 'dirty' WHERE id = 2")) {
                    ps.executeUpdate();
                }
                assertEquals("dirty", value(b, 2), "a session sees its own uncommitted write");
                assertEquals("changed,dirty", all(b));
                assertEquals("b", value(a, 2), "...and nobody else does (this used to be cached for everyone)");
                assertEquals("changed,b", all(a));
                b.rollback();
                assertEquals("b", value(a, 2), "after the rollback the dirty row is gone for everyone");
                assertEquals("changed,b", all(a));
                assertEquals("b", value(b, 2));
                assertEquals("changed,b", all(b));

                // --- 3. a rollback leaves the cache alone: the next read is still a hit
                long before = hits(cacheStats(warp), "result");
                assertEquals("changed,b", all(a));
                assertTrue(hits(cacheStats(warp), "result") > before, "reads after a rollback are still served from the cache");

                // --- 3b. DDL is part of a Postgres transaction: a read between it and the COMMIT must not outlive the COMMIT
                try (Statement st = b.createStatement()) {
                    st.executeUpdate("UPDATE " + TABLE + " SET v = 'ddl' WHERE v <> 'changed'");
                    st.execute("CREATE TEMP TABLE txn_scratch (n int)");
                }
                assertEquals("changed,b", all(a), "not committed yet");
                b.commit();
                assertEquals("changed,ddl", all(a), "the commit must be visible, DDL in the transaction or not");

                // --- 4. a locking read is never served from, or stored in, the cache
                a.setAutoCommit(true);
                for (int i = 0; i < 2; i++) {
                    try (PreparedStatement ps = a.prepareStatement("SELECT v FROM " + TABLE + " WHERE id = 2 FOR UPDATE");
                            ResultSet rs = ps.executeQuery()) {
                        assertTrue(rs.next());
                    }
                }
                String reasons = cacheStats(warp).getAsJsonObject("bypass").getAsJsonArray("byReason").toString();
                assertTrue(reasons.contains("not_cacheable"), "a FOR UPDATE read is bypassed, with the reason reported: " + reasons);
            }
        }
    }
}
