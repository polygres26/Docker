package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.junit.jupiter.api.Test;

/**
 * Without {@code WARP_CLUSTER_ENABLED} every Warp instance has its own cache (docs/WARP_GUIDE.md), also
 * when several run on one host. The embedded Ignite node used to look for peers on {@code 127.0.0.1:47500},
 * so a second instance joined the first one's grid; cache keys do not name the backend's address, and the
 * second instance answered from the first one's database.
 */
class CacheNodeIsolationTest {

    private static final String TABLE = "iso_orders";

    private static void seed(RealPostgres pg, String value) throws SQLException {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                Statement st = c.createStatement()) {
            st.execute("CREATE TABLE " + TABLE + " (id int PRIMARY KEY, v text)");
            st.execute("INSERT INTO " + TABLE + " VALUES (1, '" + value + "')");
        }
    }

    private static WarpProcess warp(RealPostgres pg) throws Exception {
        return WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_CACHE_TABLES", TABLE)
                .env("WARP_CACHE_TTL_MS", "120000")
                .env("WARP_MCP_PORT", "0")
                .env("WARP_CLUSTER_ENABLED", "false")
                .start();
    }

    private static String read(RealPostgres pg, WarpProcess warp) throws SQLException {
        try (Connection c = DriverManager.getConnection(
                "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/" + pg.database(), pg.username(), pg.password());
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SELECT v FROM " + TABLE + " ORDER BY id")) {
            rs.next();
            return rs.getString(1);
        }
    }

    @Test
    void twoUnclusteredInstancesOnOneHostNeverSeeEachOthersCache() throws Exception {
        try (RealPostgres first = RealPostgres.start(); RealPostgres second = RealPostgres.start()) {
            seed(first, "first database");
            seed(second, "second database");
            try (WarpProcess warpA = warp(first)) {
                assertEquals("first database", read(first, warpA));
                try (WarpProcess warpB = warp(second)) {
                    assertEquals("second database", read(second, warpB),
                            "an instance over its own database must not be answered from another instance's cache");
                    assertEquals("first database", read(first, warpA));
                }
            }
        }
    }

    @Test
    void theCacheOnlyNodeNeverJoinsANodeAlreadyOnThisHost() {
        TcpDiscoveryVmIpFinder loopback = new TcpDiscoveryVmIpFinder();
        loopback.setAddresses(List.of("127.0.0.1:47500"));
        IgniteConfiguration neighbour = new IgniteConfiguration()
                .setIgniteInstanceName("neighbour")
                .setDiscoverySpi(new TcpDiscoverySpi().setIpFinder(loopback));
        try (Ignite other = Ignition.start(neighbour)) {
            WarpCluster node = WarpCluster.startSingleNodeForCacheOnly();
            try {
                assertEquals(1, node.clusterSize());
            } finally {
                node.shutdown();
            }
        }
    }
}
