package com.sayonora.warp.license;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
    void withNoDbCompatOverrideADeveloperTierLicenseDisallowsDbEmulation() {
        // No override on DbCompatLicensing itself: it has to read License.current(). The license is
        // pinned to what a keyless public build resolves to, because a keyless plain build is not
        // free-tier (see LicenseTestSupport).
        LicenseTestSupport.forceDeveloperTier();
        assertEquals(false, DbCompatLicensing.dbEmulationAllowed());
    }
}
