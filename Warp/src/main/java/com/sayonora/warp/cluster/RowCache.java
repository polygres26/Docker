package com.sayonora.warp.cluster;

import java.io.Serializable;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import javax.cache.processor.EntryProcessor;
import javax.cache.processor.MutableEntry;
import org.apache.ignite.IgniteCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The shared, cross-protocol row-identity cache: one exact-primary-key lookup, one cache entry,
 * reachable from any wire protocol that can express "give me the row identified by this key" --
 * today that's dynamowire's GetItem and CacheStage's own single-table/primary-key-equality
 * SELECT fast path (see {@link CacheStage#tryRowCacheLookup}). mongowire only invalidates here, on
 * its writes; its own reads come from the {@code bson} column, which a cached {@code doc} cannot replace.
 *
 * <p>This intentionally does NOT replace {@link CacheStage}'s own {@code resultCache} -- that one
 * caches arbitrary query results (joins, ranges, aggregates, whatever shape a SELECT has) and
 * stays exactly as it is. A row cache and a result cache are different granularities; there's no
 * single structure that's both. What DynamoDB's GetItem and a SQL SELECT-by-primary-key have in
 * common is that they're both point lookups, so a point-lookup cache is the actual shared surface.
 *
 * <p>The cache key MUST be built from the physical Postgres table name (the string a SQL
 * FROM/WHERE clause actually contains), never a protocol-specific logical name (e.g. dynamowire's
 * own DynamoDB table name, which is transformed into a different physical table via
 * {@code PgItemStore.tableToPgName}) -- otherwise a SQL query and the protocol that populated the
 * entry would never compute the same key.
 */
public final class RowCache {

    private static final Logger log = LoggerFactory.getLogger(RowCache.class);

    private static final String CACHE_NAME = "warp-row-cache";
    private static final String DOCUMENT_TABLES_NAME = "warp-document-tables";

    private final IgniteCache<String, String> cache;
    // Which tables are mongowire collections, for every node of the cluster: lower-cased collection name -> the
    // "db.collection" tables of that name. A node that never served MongoDB traffic for a collection still has to
    // recognise it in a SQL statement. Entries are never removed: knowing a dropped table costs nothing.
    private final IgniteCache<String, HashSet<String>> documentTables;

    // Shared by every RowCache instance (dynamowire and mongowire each hold one, over the same Ignite cache).
    private static final java.util.concurrent.atomic.LongAdder HITS = new java.util.concurrent.atomic.LongAdder();
    private static final java.util.concurrent.atomic.LongAdder MISSES = new java.util.concurrent.atomic.LongAdder();
    private static final java.util.concurrent.atomic.LongAdder INVALIDATED_KEYS = new java.util.concurrent.atomic.LongAdder();

    public static long hitCount() {
        return HITS.sum();
    }

    public static long missCount() {
        return MISSES.sum();
    }

    /** Keys removed by point invalidations (a requested removal, whether or not the key was still cached). */
    public static long invalidatedKeyCount() {
        return INVALIDATED_KEYS.sum();
    }

    public long size() {
        return cache.size(org.apache.ignite.cache.CachePeekMode.PRIMARY);
    }

    private RowCache(IgniteCache<String, String> cache, IgniteCache<String, HashSet<String>> documentTables) {
        this.cache = cache;
        this.documentTables = documentTables;
    }

    public static RowCache create(WarpCluster cluster, String ttlMillisSpec) {
        long ttl = ttlMillisSpec == null || ttlMillisSpec.isBlank() ? 30_000 : Long.parseLong(ttlMillisSpec);
        return new RowCache(cluster.getOrCreateCache(CACHE_NAME, ttl), cluster.getOrCreateRegistryCache(DOCUMENT_TABLES_NAME));
    }

    public static String key(String physicalTable, String pk, String sk) {
        return physicalTable + "|" + pk + "|" + (sk == null ? "" : sk);
    }

    /**
     * The table of a mongowire collection as keys name it: schema and table exactly as Postgres holds them. mongowire
     * quotes both, so case is part of the name ({@code Profiles} and {@code profiles} are two collections); a caller
     * working from SQL text has to resolve its identifiers first ({@link CacheSql#identifier}).
     */
    public static String documentTable(String database, String collection) {
        return database + "." + collection;
    }

    /** The key of one document, shared by mongowire's invalidation and the SQL side. */
    public static String documentKey(String database, String collection, String idKey) {
        return key(documentTable(database, collection), idKey, null);
    }

    /** Records that this {@link #documentTable} is a mongowire collection; mongowire calls it before it writes one. */
    public void addDocumentTable(String database, String collection) {
        String table = documentTable(database, collection);
        if (!isDocumentTable(table)) {
            documentTables.invoke(collection.toLowerCase(Locale.ROOT), new AddDocumentTable(table));
        }
    }

    /** Whether {@code table} ({@link #documentTable}, case included) is a collection's table, as far as any node knows. */
    public boolean isDocumentTable(String table) {
        int dot = table.indexOf('.');
        if (dot < 0) {
            return false;
        }
        Set<String> tables = documentTables.get(table.substring(dot + 1).toLowerCase(Locale.ROOT));
        return tables != null && tables.contains(table);
    }

    /** The tables of every collection with this name, in any database and ignoring case: for a name that came without them. */
    public List<String> documentTablesNamed(String collection) {
        Set<String> tables = documentTables.get(collection.toLowerCase(Locale.ROOT));
        return tables == null ? List.of() : List.copyOf(tables);
    }

    /** A named class, as {@link CacheStage}'s processors: Ignite marshals it, so a lambda will not do. */
    private static final class AddDocumentTable implements EntryProcessor<String, HashSet<String>, Void>, Serializable {
        private static final long serialVersionUID = 1L;
        private final String table;

        AddDocumentTable(String table) {
            this.table = table;
        }

        @Override
        public Void process(MutableEntry<String, HashSet<String>> entry, Object... args) {
            HashSet<String> tables = entry.getValue() == null ? new HashSet<>() : new HashSet<>(entry.getValue());
            tables.add(table);
            entry.setValue(tables);
            return null;
        }
    }

    public String get(String key) {
        String value = cache.get(key);
        (value == null ? MISSES : HITS).increment();
        return value;
    }

    public void put(String key, String valueJson) {
        cache.put(key, valueJson);
    }

    public void invalidate(String key) {
        cache.remove(key);
        INVALIDATED_KEYS.increment();
        log.debug("row cache invalidated: {}", key);
    }

    /**
     * Batch form of {@link #invalidate} for {@link CacheInvalidationListener}'s rows-mode payloads:
     * each entry of {@code keys} is {@code [pk]} or {@code [pk, sk]} (a {@code null}/absent sk
     * becomes the same empty-string sk {@link #key} already produces), all against one physical
     * table, removed in a single Ignite {@code removeAll} round trip rather than one per key.
     */
    public void invalidateRows(String physicalTable, java.util.List<String[]> keys) {
        if (keys == null || keys.isEmpty()) {
            return;
        }
        java.util.Set<String> cacheKeys = new java.util.HashSet<>();
        for (String[] k : keys) {
            if (k == null || k.length == 0 || k[0] == null) {
                continue;
            }
            cacheKeys.add(key(physicalTable, k[0], k.length > 1 ? k[1] : null));
        }
        if (cacheKeys.isEmpty()) {
            return;
        }
        cache.removeAll(cacheKeys);
        INVALIDATED_KEYS.add(cacheKeys.size());
        log.debug("row cache invalidated {} key(s) on {}", cacheKeys.size(), physicalTable);
    }

    /**
     * Removes every cached row of one physical table: for a write that cannot name the single row it
     * changed (an UPDATE by some other column, an INSERT ... SELECT, a TRUNCATE). A scan, because the
     * cache is keyed by row; that is acceptable here since writes to a row-cached table that are not
     * exact-key point writes are rare (dynamowire and mongowire issue exact-key writes themselves).
     * The table prefix is compared ignoring case: a table named by a client or operator ({@code warp_invalidate},
     * a procedure map) arrives in lower case whatever its real case, and dropping the rows of a
     * same-named table as well only costs a read.
     */
    public void invalidateTable(String physicalTable) {
        removeWithPrefix(physicalTable + "|", "table " + physicalTable);
    }

    /** As {@link #invalidateTable}, for every collection of one MongoDB database (dropDatabase). */
    public void invalidateDatabase(String database) {
        removeWithPrefix(documentTable(database, ""), "database " + database);
    }

    private void removeWithPrefix(String prefix, String what) {
        java.util.Set<String> doomed = new java.util.HashSet<>();
        try (var cursor = cache.query(new org.apache.ignite.cache.query.ScanQuery<String, String>(new TablePrefixFilter(prefix)))) {
            for (var entry : cursor) {
                doomed.add(entry.getKey());
            }
        }
        if (!doomed.isEmpty()) {
            cache.removeAll(doomed);
            INVALIDATED_KEYS.add(doomed.size());
        }
        log.debug("row cache invalidated {} row(s) of {}", doomed.size(), what);
    }

    private static final class TablePrefixFilter implements org.apache.ignite.lang.IgniteBiPredicate<String, String> {
        private static final long serialVersionUID = 1L;
        private final String prefix;

        TablePrefixFilter(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public boolean apply(String key, String value) {
            return key.regionMatches(true, 0, prefix, 0, prefix.length());
        }
    }

    /** As {@link CacheStage#clearAll} -- the full clear a LISTEN (re)connect has to fall back
     * to, since a notify dropped while disconnected can't be replayed. */
    public void clearAll(String reason) {
        int before = cache.size();
        cache.clear();
        log.info("row cache: cleared all entries ({}) -- {}", before, reason);
    }
}
