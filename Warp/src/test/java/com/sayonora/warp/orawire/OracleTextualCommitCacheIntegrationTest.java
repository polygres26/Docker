package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.junit.jupiter.api.Test;

/**
 * An Oracle client may end its transaction with a {@code COMMIT} or {@code ROLLBACK} statement instead of the
 * protocol's commit and rollback calls. The result cache must hear of either one.
 */
class OracleTextualCommitCacheIntegrationTest {

    private static final String TABLE = "warp_cache_textual";

    private static Connection connect(RealPostgres pg, WarpProcess warp) throws SQLException {
        Connection c = DriverManager.getConnection(
                "jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything", pg.username(), pg.password());
        c.setAutoCommit(false);
        return c;
    }

    private static String status(Connection c) throws SQLException {
        try (Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SELECT status FROM " + TABLE + " WHERE id = 1")) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    @Test
    void commitAndRollbackStatementsReachTheCache() throws Exception {
        try (RealPostgres pg = RealPostgres.start()) {
            try (Connection direct = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                    Statement st = direct.createStatement()) {
                st.execute("CREATE TABLE " + TABLE + " (id int PRIMARY KEY, status varchar(20))");
                st.execute("INSERT INTO " + TABLE + " VALUES (1, 'pending')");
            }
            try (WarpProcess warp = WarpProcess.builder()
                    .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                    .frontend("orawire", "WARP_ORAWIRE_PORT")
                    .env("WARP_CACHE_TABLES", TABLE)
                    .env("WARP_CACHE_TTL_MS", "120000")
                    .env("WARP_OTEL_ENDPOINT", "disabled")
                    .start();
                    Connection writer = connect(pg, warp);
                    Connection reader = connect(pg, warp);
                    Statement w = writer.createStatement()) {

                assertEquals("pending", status(reader));
                w.executeUpdate("UPDATE " + TABLE + " SET status = 'shipped' WHERE id = 1");
                assertEquals("pending", status(reader), "not committed yet");
                w.execute("COMMIT");
                assertEquals("shipped", status(reader), "after a COMMIT statement");

                // A rolled-back write is forgotten, so the session is answered from the cache again. The change
                // made behind Warp's back shows that the answer really is the cached one.
                w.executeUpdate("UPDATE " + TABLE + " SET status = 'lost' WHERE id = 1");
                w.execute("ROLLBACK");
                try (Connection direct = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                        Statement st = direct.createStatement()) {
                    st.executeUpdate("UPDATE " + TABLE + " SET status = 'behind-warp' WHERE id = 1");
                }
                assertEquals("shipped", status(writer), "after a ROLLBACK statement");
            }
        }
    }
}
