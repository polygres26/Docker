package com.sayonora.warp.mywire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.junit.jupiter.api.Test;

/**
 * Real proof that {@code SET time_zone = '...'} actually changes how the session renders
 * date/time values -- a genuine gap found auditing this frontend for GA transparency: every
 * {@code SET} statement other than autocommit was a silent no-op, so an app relying on session
 * timezone (session-local date/time rendering, any timezone-sensitive comparison) got whatever
 * timezone the backend Postgres session happened to default to, with no error or indication
 * anything was ignored.
 */
class MySqlSetTimeZoneIntegrationTest {

    private Connection connect(WarpProcess warp, RealPostgres postgres) throws Exception {
        String url = "jdbc:mysql://localhost:" + warp.port("mywire") + "/postgres"
                + "?useSSL=false&allowPublicKeyRetrieval=true";
        return DriverManager.getConnection(url, postgres.username(), postgres.password());
    }

    @Test
    void setTimeZoneChangesHowATimestampWithTimeZoneValueRenders() throws Exception {
        try (RealPostgres postgres = RealPostgres.start();
                WarpProcess warp = WarpProcess.builder()
                        .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                        .frontend("mywire", "WARP_MYWIRE_PORT")
                        .start()) {

            try (Connection conn = connect(warp, postgres); Statement stmt = conn.createStatement()) {
                // The text is rendered by the REAL backend session, so it shows both that SET reached it and which way
                // the offset went: MySQL counts east of UTC as positive, a bare Postgres offset string the other way.
                stmt.execute("SET time_zone = '+05:00'");
                assertEquals("2026-01-01 05:00", midnightUtcAsShown(stmt));

                stmt.execute("SET time_zone = '-08:00'");
                assertEquals("2025-12-31 16:00", midnightUtcAsShown(stmt), "a second SET must change it again");

                stmt.execute("SET time_zone = '+5:45'");
                assertEquals("2026-01-01 05:45", midnightUtcAsShown(stmt));

                stmt.execute("SET time_zone = 'Asia/Kolkata'");
                assertEquals("2026-01-01 05:30", midnightUtcAsShown(stmt), "a zone name needs no translation");
            }
        }
    }

    private static String midnightUtcAsShown(Statement stmt) throws Exception {
        try (ResultSet rs = stmt.executeQuery(
                "SELECT to_char(timestamptz '2026-01-01 00:00:00+00', 'YYYY-MM-DD HH24:MI')")) {
            assertTrue(rs.next());
            return rs.getString(1);
        }
    }
}
