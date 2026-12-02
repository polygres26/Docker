package com.sayonora.warp.license;

/**
 * Starts Warp's real {@code Main} under a throwaway Enterprise license, for integration tests that run Warp as a
 * subprocess and need database emulations or more than the Developer edition's limits. Test sources only: it is not in
 * the built jar, so a shipped Warp needs a real {@code WARP_LICENSE_KEY} for the same.
 */
public final class EnterpriseTestLauncher {

    private EnterpriseTestLauncher() {
    }

    public static void main(String[] args) throws Exception {
        LicenseTestSupport.forceEnterpriseTier();
        com.sayonora.warp.server.Main.main(args);
    }
}
