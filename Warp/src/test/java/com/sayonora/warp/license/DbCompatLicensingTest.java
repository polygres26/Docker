package com.sayonora.warp.license;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class DbCompatLicensingTest {

    @AfterEach
    void resetOverride() {
        DbCompatLicensingTestSupport.reset();
        LicenseTestSupport.reset();
    }

    @Test
    void freeTierDisallowsDbEmulation() {
        DbCompatLicensingTestSupport.forceTier(LicenseTier.DEVELOPER);
        assertEquals(false, DbCompatLicensing.dbEmulationAllowed());
    }

    @Test
    void enterpriseTierAllowsDbEmulation() {
        DbCompatLicensingTestSupport.forceTier(LicenseTier.ENTERPRISE);
        assertEquals(true, DbCompatLicensing.dbEmulationAllowed());
    }

    @Test
    void withNoOverrideAndNoKeyDbEmulationIsDisallowed() {
        assumeTrue(System.getenv("WARP_LICENSE_KEY") == null, "this shell exports a license key");
        // No override anywhere: the license is read from the environment, as a shipped Warp reads it.
        LicenseTestSupport.reset();
        assertEquals(false, DbCompatLicensing.dbEmulationAllowed());
    }
}
