package com.sayonora.warp.mongowire;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.OutputStream;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import org.bson.BsonDocument;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class MongoWireSessionHandler implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(MongoWireSessionHandler.class);

    private final Socket clientSocket;
    private final MongoCommandDispatcher dispatcher;
    private final com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;

    public MongoWireSessionHandler(Socket clientSocket, String pgUrl, String pgUser, String pgPassword) {
        this(clientSocket, pgUrl, pgUser, pgPassword, null, null);
    }

    public MongoWireSessionHandler(Socket clientSocket, String pgUrl, String pgUser, String pgPassword, com.sayonora.warp.cluster.RowCache cache) {
        this(clientSocket, pgUrl, pgUser, pgPassword, cache, null);
    }

    public MongoWireSessionHandler(Socket clientSocket, String pgUrl, String pgUser, String pgPassword,
            com.sayonora.warp.cluster.RowCache cache, com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        this.clientSocket = clientSocket;
        PostgresDocumentStore store = new PostgresDocumentStore(() -> openConnection(pgUrl, pgUser, pgPassword));
        this.dispatcher = new MongoCommandDispatcher(store, cache, sqlMetrics);
        this.sqlMetrics = sqlMetrics;
    }

    /**
     * Sharded mode -- documents route by hashing {@code _id} across
     * {@code backendRegistry.shardGroup()}, the same shard group dynamowire and SQL sharding
     * already use. Empty shard group behaves like the single-backend constructor above, pointed
     * at the registry's default target -- see {@link PostgresDocumentStore}'s javadoc.
     */
    public MongoWireSessionHandler(Socket clientSocket, com.sayonora.warp.core.BackendRegistry backendRegistry,
            com.sayonora.warp.cluster.RowCache cache, com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        this.clientSocket = clientSocket;
        PostgresDocumentStore store = new PostgresDocumentStore(backendRegistry);
        this.dispatcher = new MongoCommandDispatcher(store, cache, sqlMetrics)
                .withRouter(backendRegistry.connectionRouter());
        this.sqlMetrics = sqlMetrics;
    }

    private static Connection openConnection(String url, String user, String password) throws SQLException {
        return DriverManager.getConnection(url, user, password);
    }

    /** Lets {@code CacheStage} (in a different package, and {@code PostgresDocumentStore} itself
     * is package-private) recognize a SQL statement's target table as a mongowire collection --
     * delegates to the store's static registry, populated across every session as collections are
     * created. */
    public static boolean isKnownMongoTable(String physicalTable) {
        return PostgresDocumentStore.isKnownPhysicalTable(physicalTable);
    }

    /** As {@link #isKnownMongoTable}, for a name that carries no reliable case. */
    public static boolean isKnownMongoTableInAnyCase(String physicalTable) {
        return PostgresDocumentStore.isKnownPhysicalTableInAnyCase(physicalTable);
    }

    @Override
    public void run() {
        try (Socket socket = clientSocket) {
            DataInputStream in = new DataInputStream(new java.io.BufferedInputStream(socket.getInputStream(), 65536));
            dispatcher.withRemoteAddress(String.valueOf(socket.getRemoteSocketAddress()).replace("/", ""));
            OutputStream out = socket.getOutputStream();
            while (true) {
                OpMsgFrame frame = OpMsgFrame.read(in);
                // RTT: from here (request frame fully read) through writeReply below -- unlike
                // dispatch()'s own internal exec-time measurement (which stops before this method
                // gets the reply back), this span covers the write too. Label mirrors dispatch()'s
                // own first-command-key logic just enough to land in the same per-fingerprint
                // bucket record() already created -- see SqlMetricsCollector's RTT javadoc.
                long rttStart = System.nanoTime();
                if (frame.legacyDb != null && !frame.body.containsKey("$db")) {
                    frame.body.put("$db", new org.bson.BsonString(frame.legacyDb));
                }
                BsonDocument reply = dispatcher.dispatch(frame.body);
                if (!frame.noReply) {
                    OpMsgFrame.writeReply(out, frame.requestId, reply, frame.legacyQuery);
                }
                if (sqlMetrics != null && !frame.body.isEmpty()) {
                    // Must match MongoCommandDispatcher#dispatch's own label exactly ("db.command",
                    // not just "command") or this updates a bucket that was never created and
                    // silently no-ops -- found by actually running mixed traffic through this and
                    // checking avgRttMs came back null for mongowire entries.
                    String commandName = frame.body.getFirstKey().toLowerCase(java.util.Locale.ROOT);
                    String db = frame.body.containsKey("$db") ? frame.body.getString("$db").getValue() : "test";
                    sqlMetrics.recordOperationRtt(db + "." + commandName, System.nanoTime() - rttStart);
                }
            }
        } catch (EOFException e) {

        } catch (Exception e) {
            log.warn("mongowire session terminated: {}", e.getMessage(), e);
        }
    }
}
