package com.sayonora.warp.license;

import java.lang.reflect.Field;

/**
 * Test-only seam that puts this JVM on the license the public distribution runs with: no
 * {@code WARP_LICENSE_KEY}, Developer tier. A plain build does not default to that -- without
 * {@code WARP_ENFORCE_DEVELOPER_TIER=true} (set by {@code docker/warp/Dockerfile}) {@link
 * License#fromEnv()} resolves a missing key to Enterprise -- so a test of a Developer-tier limit
 * has to say so. Reflection rather than a setter in {@link License}, so the shipped class gains no
 * way to replace the license.
 */
public final class LicenseTestSupport {

    private LicenseTestSupport() {
    }

    public static void forceDeveloperTier() {
        setCached(License.fromKey(null));
    }

    /** Drops the cached license, so the next {@link License#current()} reads the environment again. */
    public static void reset() {
        setCached(null);
    }

    private static void setCached(License license) {
        try {
            Field cached = License.class.getDeclaredField("cached");
            cached.setAccessible(true);
            cached.set(null, license);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("License no longer caches in a field named 'cached'", e);
        }
    }
}
