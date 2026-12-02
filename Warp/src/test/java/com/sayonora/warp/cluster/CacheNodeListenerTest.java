package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.ListeningSockets;
import com.sayonora.warp.testsupport.ListeningSockets.Listener;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.io.IOException;
import java.net.ServerSocket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.ignite.IgniteCache;
import org.junit.jupiter.api.Test;

/**
 * What the embedded Ignite node behind the caches can be reached on. Left to itself Ignite also listens for thin
 * clients (10800) and REST (11211) on every interface; neither asks for credentials, and the cached entries are
 * query results.
 */
class CacheNodeListenerTest {

    private static final String TABLE = "listener_orders";

    // Ignite's defaults; each takes the first free port of 100 from here.
    private static final int COMMUNICATION_PORT = 47100;
    private static final int DISCOVERY_PORT = 47500;
    private static final int THIN_CLIENT_PORT = 10800;
    private static final int REST_PORT = 11211;
    private static final int PORT_RANGE = 100;

    @Test
    void theUnclusteredNodeListensOnLoopbackOnlyAndOnlyToItsOwnProtocol() throws Exception {
        long pid = ProcessHandle.current().pid();
        Set<Listener> before = ListeningSockets.of(pid);
        WarpCluster node = WarpCluster.startSingleNodeForCacheOnly();
        try {
            IgniteCache<String, String> cache = node.getOrCreateCache("listener-test", 0);
            cache.put("k", "v");
            assertEquals("v", cache.get("k"));

            Set<Listener> opened = new LinkedHashSet<>(ListeningSockets.of(pid));
            opened.removeAll(before);
            assertEquals(List.of(), opened.stream().filter(l -> !l.loopbackOnly()).toList(),
                    "nothing the cache node opens may be reachable from another host");
            assertEquals(1, opened.size(),
                    "only the communication listener; no thin client or REST connector: " + opened);
            assertEquals(node.rawIgnite().cluster().localNode().<Integer>attribute("TcpCommunicationSpi.comm.tcp.port"),
                    opened.iterator().next().port());
        } finally {
            node.shutdown();
        }
    }

    @Test
    void clusteredInstancesShareOneCacheAndOpenOnlyDiscoveryAndCommunication() throws Exception {
        // Ignite takes the first free discovery port, so seeding exactly that one makes the first instance find
        // only itself and the second one find the first, whatever else on this host runs Ignite.
        String seed = "127.0.0.1:" + firstFreePort(DISCOVERY_PORT);
        try (RealPostgres pg = RealPostgres.start()) {
            execute(pg.jdbcUrl(), pg, "CREATE TABLE " + TABLE + " (id int PRIMARY KEY, v text)");
            execute(pg.jdbcUrl(), pg, "INSERT INTO " + TABLE + " VALUES (1, 'original')");
            try (WarpProcess a = clustered(pg, seed); WarpProcess b = clustered(pg, seed)) {
                assertEquals("original", read(pg, a));
                // Changed without Warp knowing, so that only the cache still has the old value.
                execute(pg.jdbcUrl(), pg, "UPDATE " + TABLE + " SET v = 'behind its back' WHERE id = 1");
                assertEquals("original", read(pg, a));
                assertEquals("original", read(pg, b), "the second instance must be answered from the shared cache");
                execute(url(pg, b), pg, "UPDATE " + TABLE + " SET v = 'written through b' WHERE id = 1");
                assertEquals("written through b", read(pg, a), "a write through one instance must reach the other");

                for (WarpProcess warp : List.of(a, b)) {
                    Set<Listener> listeners = ListeningSockets.of(warp.pid());
                    assertEquals(List.of(), listeners.stream()
                            .filter(l -> l.portWithin(THIN_CLIENT_PORT, PORT_RANGE) || l.portWithin(REST_PORT, PORT_RANGE))
                            .toList(), "no thin client or REST connector");
                    assertEquals(1, listeners.stream().filter(l -> l.portWithin(DISCOVERY_PORT, PORT_RANGE)).count(),
                            "discovery: " + listeners);
                    assertEquals(1, listeners.stream().filter(l -> l.portWithin(COMMUNICATION_PORT, PORT_RANGE)).count(),
                            "communication: " + listeners);
                }
            }
        }
    }

    private static WarpProcess clustered(RealPostgres pg, String seed) throws Exception {
        return WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .env("WARP_CACHE_TABLES", TABLE)
                .env("WARP_CACHE_TTL_MS", "120000")
                .env("WARP_MCP_PORT", "0")
                .env("WARP_CLUSTER_ENABLED", "true")
                .env("WARP_CLUSTER_DISCOVERY", "static")
                .env("WARP_CLUSTER_SEED_NODES", seed)
                .start();
    }

    private static String url(RealPostgres pg, WarpProcess warp) {
        return "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/" + pg.database();
    }

    private static void execute(String url, RealPostgres pg, String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(url, pg.username(), pg.password());
                Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    private static String read(RealPostgres pg, WarpProcess warp) throws SQLException {
        try (Connection c = DriverManager.getConnection(url(pg, warp), pg.username(), pg.password());
                Statement st = c.createStatement();
                ResultSet rs = st.executeQuery("SELECT v FROM " + TABLE + " ORDER BY id")) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static int firstFreePort(int from) {
        for (int port = from; port < from + PORT_RANGE; port++) {
            try (ServerSocket socket = new ServerSocket(port)) {
                return port;
            } catch (IOException taken) {
                // next one
            }
        }
        throw new IllegalStateException("no free port from " + from);
    }
}
