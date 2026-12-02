package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.RealOracle;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A COMMIT that a real Oracle refuses must fail at the client of orawire's Bridge mode too, with Oracle's own error. A
 * deferred foreign key makes the INSERT succeed and the COMMIT fail with ORA-02091 (transaction rolled back), carrying
 * ORA-02291. The same logic without an Oracle container: {@link OrawireCommitFailureTest}.
 */
class OracleBridgeCommitFailureIntegrationTest {

    private static final int ORA_TRANSACTION_ROLLED_BACK = 2091;

    @Test
    @Timeout(300)
    void aCommitTheRealOracleRefusesReachesTheClient() throws Exception {
        try (RealOracle oracle = RealOracle.start();
                RealPostgres postgres = RealPostgres.start()) {

            try (Connection setup = oracleDirect(oracle); Statement s = setup.createStatement()) {
                s.execute("CREATE TABLE commit_it_parent (id NUMBER PRIMARY KEY)");
                s.execute("CREATE TABLE commit_it_child (id NUMBER PRIMARY KEY, parent_id NUMBER NOT NULL, "
                        + "CONSTRAINT commit_it_fk FOREIGN KEY (parent_id) REFERENCES commit_it_parent (id) "
                        + "DEFERRABLE INITIALLY DEFERRED)");
            }

            try (WarpProcess warp = WarpProcess.builder()
                    .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(),
                            postgres.password())
                    .frontend("orawire", "WARP_ORAWIRE_PORT")
                    .env("WARP_ORACLE_BACKEND_MODE", "bridge")
                    .env("WARP_ORACLE_HOST", oracle.host())
                    .env("WARP_ORACLE_PORT", String.valueOf(oracle.port()))
                    .env("WARP_ORACLE_SERVICE", oracle.serviceName())
                    .env("WARP_ORACLE_USER", oracle.sysUsername())
                    .env("WARP_ORACLE_PASSWORD", oracle.sysPassword())
                    .env("WARP_ORACLE_BRIDGE_LOGIN_CREDENTIALS", "app_user1=" + oracle.sysPassword())
                    .env("WARP_OTEL_ENDPOINT", "disabled")
                    .start()) {
                String url = "jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything";

                try (Connection conn = DriverManager.getConnection(url, "app_user1", oracle.sysPassword());
                        Statement s = conn.createStatement()) {
                    conn.setAutoCommit(false);
                    assertEquals(1, s.executeUpdate("INSERT INTO commit_it_child VALUES (1, 99)"));
                    assertRefused(assertThrows(SQLException.class, conn::commit, "Oracle refused the COMMIT"));
                    assertEquals(0, children(oracle));

                    s.executeUpdate("INSERT INTO commit_it_parent VALUES (1)");
                    s.executeUpdate("INSERT INTO commit_it_child VALUES (2, 1)");
                    conn.commit();
                    assertEquals(1, children(oracle), "the next transaction commits as usual");

                    s.executeUpdate("INSERT INTO commit_it_child VALUES (3, 99)");
                    assertThrows(SQLException.class, () -> s.execute("COMMIT"));
                }

                try (Connection conn = DriverManager.getConnection(url, "app_user1", oracle.sysPassword());
                        Statement s = conn.createStatement()) {
                    assertRefused(assertThrows(SQLException.class,
                            () -> s.executeUpdate("INSERT INTO commit_it_child VALUES (4, 99)"),
                            "an autocommit INSERT whose COMMIT was refused cannot be reported as done"));
                    s.executeUpdate("INSERT INTO commit_it_child VALUES (5, 1)");
                }
                assertEquals(2, children(oracle));
            }
        }
    }

    private static void assertRefused(SQLException e) {
        assertEquals(ORA_TRANSACTION_ROLLED_BACK, e.getErrorCode(), e.getMessage());
        assertTrue(e.getMessage().contains("ORA-02291"), e.getMessage());
    }

    private static Connection oracleDirect(RealOracle oracle) throws SQLException {
        return DriverManager.getConnection(oracle.sysJdbcUrl(), oracle.sysUsername(), oracle.sysPassword());
    }

    private static int children(RealOracle oracle) throws SQLException {
        try (Connection c = oracleDirect(oracle); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT count(*) FROM commit_it_child")) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
