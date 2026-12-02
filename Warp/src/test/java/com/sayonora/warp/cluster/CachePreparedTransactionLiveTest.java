package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A prepared transaction's changes become visible at COMMIT PREPARED, which may come long after PREPARE
 * TRANSACTION and from a different session. Anyone reading in between is still right to see (and cache) the old
 * row; nobody may be handed it afterwards.
 */
class CachePreparedTransactionLiveTest {

    private static final String TABLE = "cache_prepared_items";

    private static Connection open(RealPostgres pg, WarpProcess warp) throws Exception {
        return DriverManager.getConnection("jdbc:postgresql://localhost:" + warp.port("pgwire") + "/" + pg.database(),
                pg.username(), pg.password());
    }

    /** A point lookup: served by the primary-key tier. */
    private static String value(Connection c, int id) throws Exception {
        try (PreparedStatement ps = c.prepareStatement("SELECT v FROM " + TABLE + " WHERE id = ?")) {
            ps.setInt(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    /** A whole-table read: served by the result tier. */
    private static String all(Connection c) throws Exception {
        List<String> out = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("SELECT v FROM " + TABLE + " ORDER BY id");
                ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                out.add(rs.getString(1));
            }
        }
        return String.join(",", out);
    }

    @Test
    void commitPreparedFromAnotherSessionLeavesNoStaleRow() throws Exception {
        try (RealPostgres pg = RealPostgres.start(List.of("max_prepared_transactions=10"))) {
            try (Connection direct = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                    Statement st = direct.createStatement()) {
                st.execute("CREATE TABLE " + TABLE + " (id int PRIMARY KEY, v text)");
                st.execute("INSERT INTO " + TABLE + " VALUES (1, 'a'), (2, 'b')");
            }
            try (WarpProcess warp = WarpProcess.builder()
                    .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                    .frontend("pgwire", "WARP_PGWIRE_PORT")
                    .env("WARP_CACHE_TABLES", TABLE)
                    .env("WARP_CACHE_TTL_MS", "120000")
                    .env("WARP_OTEL_ENDPOINT", "disabled")
                    .start();
                    Connection writer = open(pg, warp);
                    Connection reader = open(pg, warp);
                    Connection coordinator = open(pg, warp);
                    Statement w = writer.createStatement();
                    Statement c = coordinator.createStatement()) {

                w.execute("BEGIN");
                w.execute("UPDATE " + TABLE + " SET v = 'new' WHERE id = 1");
                w.execute("PREPARE TRANSACTION 'cache-prepared'");

                // Not committed yet: the old values are the right ones, and they may be cached.
                assertEquals("a", value(reader, 1));
                assertEquals("a,b", all(reader));

                c.execute("COMMIT PREPARED 'cache-prepared'");

                assertEquals("new", value(reader, 1), "point lookup after COMMIT PREPARED");
                assertEquals("new,b", all(reader), "whole-table read after COMMIT PREPARED");
            }
        }
    }
}
