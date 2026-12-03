package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit coverage for {@code WARP_BACKEND_SETS} parsing/validation -- a named, reusable set of
 * backend names an admin defines once (possibly spanning multiple engines: a Postgres, an
 * Oracle, a MySQL, a SQL Server, and a MongoDB backend all in one group) and then references BY
 * NAME wherever a backend list would otherwise be typed out by hand (see
 * {@code RouterStageTest}'s {@code tableShardBackendsField...} tests for the consuming side).
 */
class BackendRegistryTest {

    // Three different engines (Postgres/Oracle/MySQL) are enough to prove a group can mix engines; SQL Server and
    // MongoDB are exercised the same way in RouterStageTest's group-expansion tests.
    private static final String BACKENDS = "pg=jdbc:postgresql://h:5432/db|u|p"
            + ";ora=jdbc:oracle:thin:@h:1521:xe|u|p"
            + ";mysql=jdbc:mysql://h:3306/db|u|p";

    @Test
    void aGroupCanMixEnginesAndIsExposedByName() {
        BackendRegistry registry = BackendRegistry.fromConfig(BACKENDS, null,
                "all-engines=pg,ora,mysql", null, Map.of());
        assertEquals(Map.of("all-engines", List.of("pg", "ora", "mysql")), registry.backendSets());
    }

    @Test
    void multipleGroupsAreIndependent() {
        BackendRegistry registry = BackendRegistry.fromConfig(BACKENDS, null,
                "pair-a=pg,ora|pair-b=ora,mysql", null, Map.of());
        assertEquals(List.of("pg", "ora"), registry.backendSets().get("pair-a"));
        assertEquals(List.of("ora", "mysql"), registry.backendSets().get("pair-b"));
    }

    @Test
    void noGroupsConfiguredIsAnEmptyMapNotNull() {
        BackendRegistry registry = BackendRegistry.fromConfig(BACKENDS, null, null, null, Map.of());
        assertTrue(registry.backendSets().isEmpty());
    }

    @Test
    void aGroupNamingAnUnregisteredBackendFailsLoudAtConstruction() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () ->
                BackendRegistry.fromConfig(BACKENDS, null, "bad-group=pg,nonexistent", null, Map.of()));
        assertTrue(e.getMessage().contains("nonexistent"), e.getMessage());
    }

    @Test
    void aGroupNameCollidingWithARealBackendNameFailsLoud() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () ->
                BackendRegistry.fromConfig(BACKENDS, null, "pg=ora,mysql", null, Map.of()));
        assertTrue(e.getMessage().contains("pg"), e.getMessage());
    }

    @Test
    void anEntryMissingEqualsFailsLoud() {
        assertThrows(IllegalArgumentException.class, () ->
                BackendRegistry.fromConfig(BACKENDS, null, "not-a-valid-entry", null, Map.of()));
    }

    @Test
    void anEmptyGroupFailsLoud() {
        assertThrows(IllegalArgumentException.class, () ->
                BackendRegistry.fromConfig(BACKENDS, null, "empty=", null, Map.of()));
    }

    @Test
    void reloadPicksUpChangedGroups() {
        BackendRegistry registry = BackendRegistry.fromConfig(BACKENDS, null, "g=pg,ora", null, Map.of());
        assertEquals(List.of("pg", "ora"), registry.backendSets().get("g"));
        registry.reload(BACKENDS, null, "g=pg,ora,mysql");
        assertEquals(List.of("pg", "ora", "mysql"), registry.backendSets().get("g"));
    }
}
