package com.sayonora.warp.cluster;

import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.ignite.IgniteCache;

/**
 * A "generation" token per table, folded into every cache key, so that invalidating a table is one
 * small write that makes every entry built before it unreachable.
 *
 * <p>This is what closes the race that deleting entries cannot: a slow reader that started before a
 * write committed, and stores its (old) result after the write's invalidation has already run. The
 * reader read the token BEFORE it queried the backend, so it stores under the OLD token's key; the
 * write bumped the token, so no later reader ever builds that key. The stale entry is simply never
 * found again and expires at its TTL.
 *
 * <p>Three kinds of token, all in one small REPLICATED cache so a lookup is local on every node:
 * {@code *} (everything, bumped by a stored-procedure call or an operator clear), {@code r:table}
 * (the query-result tier) and {@code p:table} (the primary-key row tier). The row tier has its own
 * token because a point write (UPDATE/DELETE by exact primary key) removes just that row there,
 * while still invalidating every query result over the table.
 */
final class CacheGenerations {

    private static final String CACHE_NAME = "warp-cache-generations";
    private static final String GLOBAL = "*";

    private final IgniteCache<String, String> tokens;

    CacheGenerations(WarpCluster cluster) {
        this.tokens = cluster.getOrCreateReplicatedCache(CACHE_NAME);
    }

    /** Folded into a result-tier key: the global token plus one per table the query mentions. */
    String resultKey(Collection<String> tables) {
        Set<String> keys = new TreeSet<>();
        keys.add(GLOBAL);
        for (String t : tables) {
            keys.add("r:" + t);
        }
        return join(keys);
    }

    /** Folded into a primary-key-tier key. */
    String pkKey(String table) {
        return join(new TreeSet<>(Set.of(GLOBAL, "p:" + table)));
    }

    private String join(Set<String> sortedKeys) {
        Map<String, String> found = tokens.getAll(new HashSet<>(sortedKeys));
        StringBuilder sb = new StringBuilder();
        for (String k : sortedKeys) {
            String v = found.get(k);
            sb.append(v == null ? "0" : v).append('.');
        }
        return sb.toString();
    }

    void bumpResult(String table) {
        bump("r:" + table);
    }

    void bumpPk(String table) {
        bump("p:" + table);
    }

    void bumpAll() {
        bump(GLOBAL);
    }

    int trackedTables() {
        return tokens.size(org.apache.ignite.cache.CachePeekMode.PRIMARY);
    }

    // A fresh random value, not a counter: no read-modify-write, so two nodes bumping at once
    // cannot lose an update, and a token can never come back to a value an old entry was built with.
    private void bump(String key) {
        tokens.put(key, Long.toHexString(ThreadLocalRandom.current().nextLong()));
    }
}
