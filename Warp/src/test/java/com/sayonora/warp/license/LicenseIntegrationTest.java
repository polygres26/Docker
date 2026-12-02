package com.sayonora.warp.license;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Proves the offline license loop end to end -- {@link LicenseKeyGenTool} mints a key and {@link
 * License} verifies its signature, no mocks on either side. Also proves the "fails closed" contract
 * that's the whole point of an offline license: no key, a corrupted key, a wrong-signer key, and an
 * expired key must all resolve to {@link LicenseTier#DEVELOPER}, never silently to {@code ENTERPRISE}.
 *
 * <p>The signing keys here are generated for each run and verified against their own public half. The
 * private half of the shipped verification key must never be in this repository.
 */
class LicenseIntegrationTest {

    private static final SigningKey SIGNER = SigningKey.generate();
    private static final SigningKey OTHER_SIGNER = SigningKey.generate();

    private record SigningKey(String privateB64, String publicB64) {
        static SigningKey generate() {
            try {
                KeyPair pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
                return new SigningKey(Base64.getEncoder().encodeToString(pair.getPrivate().getEncoded()),
                        Base64.getEncoder().encodeToString(pair.getPublic().getEncoded()));
            } catch (NoSuchAlgorithmException e) {
                throw new AssertionError(e);
            }
        }
    }

    @Test
    void noKeyAtAllMeansDeveloperTier() {
        License license = License.fromKey(null);
        assertEquals(LicenseTier.DEVELOPER, license.tier());
        assertEquals(25, license.maxConnectionsPerInstance());
    }

    @Test
    void anEnvironmentWithNoKeyIsDeveloperTier() {
        assumeTrue(System.getenv("WARP_LICENSE_KEY") == null, "this shell exports a license key");
        assertEquals(LicenseTier.DEVELOPER, License.fromEnv().tier());
    }

    @Test
    void aBlankKeyMeansDeveloperTier() {
        assertEquals(LicenseTier.DEVELOPER, License.fromKey("   ").tier());
    }

    @Test
    void aGenuineEnterpriseKeyVerifiesAndUnlocksUnlimitedTier() throws Exception {
        String key = generateKey(SIGNER, "ENTERPRISE", "Acme Corp", null);
        License license = License.fromKey(key, SIGNER.publicB64());
        assertEquals(LicenseTier.ENTERPRISE, license.tier());
        assertEquals("Acme Corp", license.licensedTo());
        assertNull(license.expiresAt());
        assertEquals(Integer.MAX_VALUE, license.maxConnectionsPerInstance());
        assertEquals(Integer.MAX_VALUE, license.maxInstances());
        assertEquals(Integer.MAX_VALUE, license.maxBackends());
    }

    @Test
    void aMalformedKeyFallsBackToDeveloperNotAnException() {
        // fromKey (unlike verify) must never throw -- a bad key is an operational fact to log and
        // degrade from, not a startup crash.
        assertEquals(LicenseTier.DEVELOPER, License.fromKey("not-a-real-key-at-all").tier());
        assertEquals(LicenseTier.DEVELOPER, License.fromKey("nodothere").tier());
        assertEquals(LicenseTier.DEVELOPER, License.fromKey("..").tier());
    }

    @Test
    void aKeyFromADifferentSigningKeyFailsVerification() throws Exception {
        String forgedKey = generateKey(OTHER_SIGNER, "ENTERPRISE", "Attacker Inc", null);
        RuntimeException e = assertThrows(RuntimeException.class, () -> License.verify(forgedKey, SIGNER.publicB64()));
        assertTrue(e.getMessage().contains("signature"), "must reject on signature mismatch, not something else: " + e.getMessage());
        // The full fromKey path must swallow this and degrade, not propagate it.
        assertEquals(LicenseTier.DEVELOPER, License.fromKey(forgedKey, SIGNER.publicB64()).tier());
    }

    @Test
    void theShippedVerificationKeyLoads() throws Exception {
        // otherwise the test below would pass on a mistyped key, which refuses everything
        KeyFactory.getInstance("Ed25519")
                .generatePublic(new X509EncodedKeySpec(Base64.getDecoder().decode(License.PUBLIC_KEY_B64)));
    }

    @Test
    void theShippedKeyRefusesALicenseSignedByAnyOtherKey() throws Exception {
        String key = generateKey(SIGNER, "ENTERPRISE", "Acme Corp", null);
        RuntimeException e = assertThrows(RuntimeException.class, () -> License.verify(key));
        assertTrue(e.getMessage().contains("signature"), e.getMessage());
        assertEquals(LicenseTier.DEVELOPER, License.fromKey(key).tier());
    }

    @Test
    void noSigningKeyIsCommittedInTheSources() throws Exception {
        // how every base64 PKCS#8 Ed25519 private key begins; split so this file does not match itself
        String privateKeyStart = "MC4CAQAwBQYDK2Vw" + "BCIE";
        try (Stream<Path> files = Files.walk(Path.of("src"))) {
            List<Path> holding = files.filter(Files::isRegularFile)
                    .filter(file -> read(file).contains(privateKeyStart))
                    .toList();
            assertEquals(List.of(), holding, "a private signing key is committed");
        }
    }

    private static String read(Path file) {
        try {
            return Files.readString(file, StandardCharsets.ISO_8859_1);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void aTamperedPayloadFailsVerificationEvenWithARealSignature() throws Exception {
        String genuine = generateKey(SIGNER, "ENTERPRISE", "Acme Corp", null);
        int dot = genuine.indexOf('.');
        // Flip one character in the payload half -- the signature (untouched) now covers
        // different bytes than what's actually being claimed, exactly what hand-editing the tier
        // in a real tamper attempt would produce.
        String payload = genuine.substring(0, dot);
        char last = payload.charAt(payload.length() - 1);
        String tamperedPayload = payload.substring(0, payload.length() - 1) + (last == 'A' ? 'B' : 'A');
        String tampered = tamperedPayload + genuine.substring(dot);
        assertThrows(RuntimeException.class, () -> License.verify(tampered, SIGNER.publicB64()));
        assertEquals(LicenseTier.DEVELOPER, License.fromKey(tampered, SIGNER.publicB64()).tier());
    }

    @Test
    void anExpiredKeyFallsBackToDeveloperNotEnterprise() throws Exception {
        String expiredKey = generateKey(SIGNER, "ENTERPRISE", "Acme Corp",
                Instant.now().minusSeconds(3600).toString());
        // The raw signature itself is still genuinely valid -- verify() alone reports ENTERPRISE;
        // it's fromKey()'s expiry check on top that must downgrade it. Proves both halves.
        assertEquals(LicenseTier.ENTERPRISE, License.verify(expiredKey, SIGNER.publicB64()).tier());
        assertEquals(LicenseTier.DEVELOPER, License.fromKey(expiredKey, SIGNER.publicB64()).tier());
    }

    @Test
    void aFutureExpiryStillVerifiesAsEnterprise() throws Exception {
        String key = generateKey(SIGNER, "ENTERPRISE", "Acme Corp",
                Instant.now().plusSeconds(3600 * 24 * 365).toString());
        assertEquals(LicenseTier.ENTERPRISE, License.fromKey(key, SIGNER.publicB64()).tier());
    }

    @Test
    void developerTierCapsMatchThePricingPlan() {
        assertEquals(25, License.DEVELOPER_MAX_CONNECTIONS);
        assertEquals(3, License.DEVELOPER_MAX_INSTANCES);
        assertEquals(3, License.DEVELOPER_MAX_BACKENDS);
    }

    private static String generateKey(SigningKey signer, String tier, String licensedTo, String expires)
            throws Exception {
        List<String> args = new ArrayList<>(List.of(
                "--private-key", signer.privateB64(), "--tier", tier, "--licensed-to", licensedTo));
        if (expires != null) {
            args.add("--expires");
            args.add(expires);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrintStream original = System.out;
        System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
        try {
            LicenseKeyGenTool.main(args.toArray(new String[0]));
        } finally {
            System.setOut(original);
        }
        return out.toString(StandardCharsets.UTF_8).strip();
    }
}
