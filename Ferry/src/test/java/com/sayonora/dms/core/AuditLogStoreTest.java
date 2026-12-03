package com.sayonora.dms.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** Isolated in-memory HSQLDB per test (see {@link AuditLogStore}'s test-only constructor) --
 * never touches the real {@code sayonora-store} file. */
class AuditLogStoreTest {

    private AuditLogStore newStore(String testName) {
        String poolKey = "test-audit-" + testName;
        return new AuditLogStore(poolKey, "jdbc:hsqldb:mem:" + poolKey + ";shutdown=true");
    }

    @Test
    void recordPersistsEntries() {
        AuditLogStore store = newStore("entries");
        store.record("admin", "login.succeeded", "role=ADMIN");
        store.record("admin", "POST /api/connections", "status=200");

        var entries = store.list();
        assertEquals(2, entries.size());
        assertTrue(entries.stream().anyMatch(e -> e.action().equals("login.succeeded")));
        assertTrue(entries.stream().anyMatch(e -> e.action().equals("POST /api/connections")));
    }
}
