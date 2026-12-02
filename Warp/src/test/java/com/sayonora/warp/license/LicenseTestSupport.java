package com.sayonora.warp.license;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;

/**
 * Test-only seam that sets the license of this JVM. {@link #forceDeveloperTier()} is what a build with no
 * {@code WARP_LICENSE_KEY} runs with, whatever the caller's shell exports. {@link #forceEnterpriseTier()} is for tests
 * of Enterprise features: it signs a license with a keypair generated on the spot, so no signing key is committed and
 * the shipped verification key stays the only one {@link License} reads the environment against. Reflection rather than
 * a setter in {@link License}, so the shipped class gains no way to replace the license.
 */
public final class LicenseTestSupport {

    private LicenseTestSupport() {
    }

    public static void forceDeveloperTier() {
        setCached(License.fromKey(null));
    }

    public static void forceEnterpriseTier() {
        setCached(throwawayEnterpriseLicense());
    }

    /** Drops the cached license, so the next {@link License#current()} reads the environment again. */
    public static void reset() {
        setCached(null);
    }

    private static License throwawayEnterpriseLicense() {
        try {
            KeyPair pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            byte[] payload = "{\"tier\":\"ENTERPRISE\",\"licensedTo\":\"test harness\"}".getBytes(StandardCharsets.UTF_8);
            Signature signer = Signature.getInstance("Ed25519");
            signer.initSign(pair.getPrivate());
            signer.update(payload);
            Base64.Encoder url = Base64.getUrlEncoder().withoutPadding();
            return License.fromKey(url.encodeToString(payload) + "." + url.encodeToString(signer.sign()),
                    Base64.getEncoder().encodeToString(pair.getPublic().getEncoded()));
        } catch (GeneralSecurityException e) {
            throw new AssertionError("could not sign a test license", e);
        }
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
