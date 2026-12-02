package com.sayonora.warp.mywire;

import com.sayonora.warp.auth.CredentialStore;
import com.sayonora.warp.cluster.CacheCommands;
import com.sayonora.warp.config.FailedStatementLog;
import com.sayonora.warp.core.DialectErrorMessages;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.JdbcBackendExecutor;
import com.sayonora.warp.core.SavepointCommand;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlStateErrorMapper;
import com.sayonora.warp.core.SqlTokens;
import com.sayonora.warp.core.TransactionStatements;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import com.sayonora.warp.core.UntranslatableQueryException;
import com.sayonora.warp.pgwire.PgConnections;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.server.TlsSupport;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class MySqlWireSessionHandler implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(MySqlWireSessionHandler.class);
    private static final AtomicLong NEXT_CONNECTION_ID = new AtomicLong(1);

    private final Socket clientSocket;
    
    private volatile Socket activeSocket;
    private final ServerOptions options;
    private final CredentialStore credentials = new CredentialStore();
    
    // See com.sayonora.warp.core.access.MySqlPgEmulationSessionInitializer's own header comment --
    // the mywire equivalent of orawire's OraclePgEmulationSessionInitializer (RequestLoop.java):
    // `SET db_emulation = 'mysql'` once per statement (cheap/idempotent when already set, see
    // pg_oracle.c's own db_emulation_assign_hook), so pg_mysql's unqualified LAST_INSERT_ID(),
    // GROUP_CONCAT(...), DATE_FORMAT(...), etc. resolve without Shim/pg_mysql needing every caller
    // to schema-qualify mysql_catalog.* by hand.
    private final JdbcBackendExecutor terminalExecutor =
            new JdbcBackendExecutor(null, new com.sayonora.warp.core.access.MySqlPgEmulationSessionInitializer());
    private final com.sayonora.warp.core.RoutingBackendExecutor routingExecutor;
    private final StatementPipeline pipeline;
    // Real gap found auditing this frontend for GA transparency: every statement used to open a
    // BRAND NEW backend connection, force autocommit=true, execute, and close -- meaning
    // START TRANSACTION/COMMIT/ROLLBACK sent by a real MySQL client were just strings executed
    // against a throwaway connection with zero effect on any OTHER statement. Any ORM transaction
    // (ActiveRecord, Django, Hibernate, Sequelize -- virtually every write path in a typical app)
    // was silently non-atomic. Fixed the same way pgwire already does it: one connection lives for
    // the whole session (now a lease, see below), and BEGIN/COMMIT/ROLLBACK toggle its real
    // autoCommit state and actually commit/rollback, instead of being no-op'd or run against a
    // connection nobody else will ever see again.
    // Backend connection lease (connection multiplexing, WARP_MULTIPLEX_SESSIONS): borrowed per statement /
    // transaction and returned to the pool right after the statement, unless the session is pinned -- open
    // transaction (BEGIN / START TRANSACTION / SET autocommit=0) or session state (SET time_zone, isolation level,
    // temp tables, LAST_INSERT_ID(), ...). See SessionConnectionLease. Prepared statements are client-side
    // (statement id -> SQL text) and re-executed per COM_STMT_EXECUTE, so they need no pin.
    private final com.sayonora.warp.core.SessionConnectionLease lease;
    // Native (bridge) mode: the session's connection to the real MySQL backend, held for as long as MySQL says a
    // transaction is open on it; see NativeBackendSession. Null in translated mode, which uses the lease above.
    private final com.sayonora.warp.core.NativeBackendSession nativeSession;
    private boolean inTransaction;
    // "SET autocommit = 0" (what mysql-connector-j / pymysql send for autocommit=false): MySQL starts the
    // transaction at the next statement, not at the SET. Tracked as a mode, so an idle autocommit=0 client holds
    // no backend connection; the connection is borrowed and pinned when the first statement that might write
    // runs (see ensurePhysicalTransaction) and released at COMMIT/ROLLBACK, after which the mode is still on.
    private boolean implicitTransactions;
    // START TRANSACTION / BEGIN: the transaction exists logically (inTransaction) from here, but the backend
    // connection is only borrowed and pinned by the first statement that might write (ensurePhysical
    // Transaction) -- a driver that begins a transaction right after connecting must not pin a connection while
    // idle. Reads before that first write run in autocommit mode, which is indistinguishable at the backend's
    // READ COMMITTED level. A SELECT calling a function Warp does not know to be read-only might write.
    private boolean pendingBegin;
    // MySQL's LAST_INSERT_ID() is per-session state; with the connection released after every statement it is
    // answered from the generated key of this session's last INSERT instead of from the backend.
    private long lastInsertId;
    private static final java.util.regex.Pattern LAST_INSERT_ID_QUERY = java.util.regex.Pattern.compile(
            "^\\s*select\\s+last_insert_id\\s*\\(\\s*\\)\\s*;?\\s*$", java.util.regex.Pattern.CASE_INSENSITIVE);
    private final com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;

    private final FailedStatementLog failedStatementLog;

    /** Session-scoped: statement handles are only meaningful within the connection that
     * PREPAREd them, same as real MySQL. */
    private final Map<Integer, PreparedStmt> preparedStatements = new HashMap<>();

    // Connect-time backend routing (handshake database, re-resolved on COM_INIT_DB / USE db); see
    // core/ConnectionRouter. Every Statement this session builds passes through route.apply().
    private com.sayonora.warp.core.BackendRegistry backendRegistry;
    private com.sayonora.warp.core.ConnectionRoute route = com.sayonora.warp.core.ConnectionRoute.UNROUTED;
    private String loginUser = "";
    private final AtomicInteger nextStmtId = new AtomicInteger(1);

    private static final class PreparedStmt {
        final String sql;
        final int paramCount;
        // -1 sentinel in [0] means "no cached types yet" -- see MySqlBinaryProtocol.decodeExecuteParams.
        final int[] cachedParamTypes;
        // COM_STMT_SEND_LONG_DATA-accumulated chunks, keyed by parameter index -- populated across
        // possibly many SEND_LONG_DATA packets, consumed (and cleared) by the next EXECUTE. Lazily
        // created since most statements never use it.
        Map<Integer, ByteArrayOutputStream> longData;

        PreparedStmt(String sql, int paramCount) {
            this.sql = sql;
            this.paramCount = paramCount;
            this.cachedParamTypes = new int[Math.max(paramCount, 1)];
            this.cachedParamTypes[0] = -1;
        }
    }

    public MySqlWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<com.sayonora.warp.core.PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry) {
        this.clientSocket = clientSocket;
        this.options = options;
        this.backendRegistry = backendRegistry;
        this.routingExecutor = new com.sayonora.warp.core.RoutingBackendExecutor(backendRegistry, terminalExecutor,
                new com.sayonora.warp.xa.XaRecoveryLog(options),
                com.sayonora.warp.core.RouterStage.shardRulesIn(sharedStages), com.sayonora.warp.core.RouterStage.tableShardRulesIn(sharedStages))
                .withFederationSupport(com.sayonora.warp.core.RouterStage.statisticsStoreIn(sharedStages),
                        com.sayonora.warp.core.RouterStage.planStoreIn(sharedStages));
        this.pipeline = new StatementPipeline(sharedStages, routingExecutor);
        this.sqlMetrics = com.sayonora.warp.core.StatsCollectorStage.findIn(sharedStages);
        this.failedStatementLog = new FailedStatementLog(options);
        this.failedStatementLog.ensureSchema();
        this.lease = PgConnections.newSessionLease(options);
        this.terminalExecutor.bindLease(lease);
        this.routingExecutor.withSessionStatePredicate(
                () -> lease.hasSettings() || lease.isPinned() || lease.inTransaction());
        this.nativeSession = options.mywireNativeBackend() && backendRegistry != null
                ? new com.sayonora.warp.core.NativeBackendSession(backendRegistry, nativeBackendName(options),
                        new MySqlNativeTransactions(), routingExecutor)
                : null;
    }

    private static String nativeBackendName(ServerOptions options) {
        return options.mywireNativeViaDualPort()
                ? com.sayonora.warp.core.BackendRegistry.MYSQL_NATIVE_DUAL_PORT_NAME
                : com.sayonora.warp.core.BackendRegistry.MYSQL_NATIVE_DEFAULT_NAME;
    }

    /** True if the client's statements run on this session's own native backend connection. A session routed at connect
     * time to a backend it may not leave never uses that connection; its transactions are tracked as in translated
     * mode, on the routed backend. */
    private boolean onNativeBackend() {
        return nativeSession != null && route.permitsDefault();
    }

    @Override
    public void run() {
        activeSocket = clientSocket;
        // RELAY (WARP_MYWIRE_BACKEND_MODE=relay) is a raw-byte proxy straight to a real MySQL
        // instance, 1 socket per client session, no wire parsing at all -- mirrors orawire's own
        // OracleBackendMode.RELAY (see SessionHandler#run). It must be checked and dispatched
        // before any of this class's own handshake/query-loop code runs, since a real MySQL server
        // does its own handshake with the client directly over the relayed bytes.
        // NativeSessionRelay is a generic byte-pump utility with no Oracle-specific logic, so it is
        // reused as-is rather than duplicated for mywire.
        if (options.mySqlBackendMode() == ServerOptions.MySqlBackendMode.RELAY) {
            try (java.net.Socket socket = activeSocket) {
                var target = com.sayonora.warp.core.RelayTargets.primary("WARP_MYWIRE_RELAY", backendRegistry,
                        options.mysqlHost(), options.mysqlPort(), 3306);
                com.sayonora.warp.orawire.backend.NativeSessionRelay.relay(socket, target.host(), target.port());
            } catch (IOException e) {
                log.warn("native mysql relay ended: {}", e.getMessage());
            }
            return;
        }
        try {
            DataInputStream in = new DataInputStream(activeSocket.getInputStream());
            OutputStream out = activeSocket.getOutputStream();
            MySqlPacket packets = new MySqlPacket();

            HandshakeStreams handshake = performHandshake(in, out, packets);
            if (handshake == null) {
                return;
            }
            queryLoop(handshake.in(), handshake.out(), packets);
        } catch (java.io.EOFException e) {
            
        } catch (Exception e) {
            log.warn("mywire session terminated: {}", e.getMessage(), e);
        } finally {
            try {
                activeSocket.close();
            } catch (IOException ignoredOnSessionTeardown) {

            }
            try {
                routingExecutor.endTransaction(false);
            } catch (SQLException ignoredOnSessionTeardown) {

            }
            if (nativeSession != null) {
                nativeSession.close();
            }
            lease.close();
        }
    }

    // MySQL clients express transaction control two ways a real app hits constantly: the SQL
    // verbs (START TRANSACTION/BEGIN/COMMIT/ROLLBACK), and mysql-connector-j's own
    // Connection#setAutoCommit(boolean), which it implements by sending a literal
    // "SET autocommit = 0/1" statement -- not a TDS/wire-level flag, plain SQL text, the same as
    // real MySQL itself expects. Both need to actually toggle this session's real backend
    // connection; the verbs are handled here, SET by handleSet.
    private static final java.util.Set<String> TXN_CONTROL_WORDS =
            java.util.Set.of("start", "begin", "commit", "rollback", "savepoint", "release");

    private void endTransaction(boolean commit) throws SQLException {
        boolean doCommit = commit && !routingExecutor.mustRollBack();
        try {
            if (doCommit) {
                lease.commit();
            } else {
                lease.rollback();
            }
        } finally {
            inTransaction = false;
            pendingBegin = false;
            lease.releaseIfIdle();
        }
        routingExecutor.endTransaction(doCommit);
        if (doCommit != commit) {
            throw com.sayonora.warp.core.RoutingBackendExecutor.rolledBackInsteadOfCommitted();
        }
    }

    private void beginTransaction() {
        inTransaction = true;
        pendingBegin = true;
        routingExecutor.beginTransaction();
    }

    /** Borrows and pins the backend connection for the transaction the client is in (BEGIN) or implicitly starts
     * (autocommit=0), at the first statement that needs it -- see {@link #pendingBegin}. */
    private void ensurePhysicalTransaction(String sql) throws SQLException {
        if (!(pendingBegin || implicitTransactions) || lease.inTransaction()) {
            return;
        }
        // warp_invalidate reads like a plain SELECT but belongs to the transaction: it takes effect at COMMIT.
        if (!CacheCommands.isInvalidateCall(sql, SourceDialect.MYSQL)
                && lease.pinReason() == null && !lease.hasSettings()
                && com.sayonora.warp.core.SessionStatePins.isReadWithoutSideEffects(SourceDialect.MYSQL, sql)) {
            return; // nothing to keep on the connection yet, and nothing a ROLLBACK would have to undo
        }
        beginPhysicalTransaction();
    }

    private void beginPhysicalTransaction() throws SQLException {
        if (route.permitsDefault() && !lease.inTransaction()) {
            lease.begin(); // a session routed to another backend never borrows the default backend's connection
        }
        if (!inTransaction) {
            inTransaction = true;
            routingExecutor.beginTransaction();
        }
        pendingBegin = false;
    }

    /** Warp offers no multi-statements (the handshake does not declare CLIENT_MULTI_STATEMENTS), so a query string that
     * holds transaction control together with other statements gets what MySQL answers then: a syntax error, with
     * nothing run. */
    private static void refuseTransactionBatch(String sql) throws SQLException {
        if (TransactionStatements.isTransactionBatch(SourceDialect.MYSQL, sql)) {
            throw parseError("You have an error in your SQL syntax: Warp does not run transaction control together with "
                    + "other statements in one query; send each statement on its own. Nothing in this query was run.");
        }
    }

    private static SQLException parseError(String message) {
        return new SQLException(message, "42000", ER_PARSE_ERROR);
    }

    private static final int ER_PARSE_ERROR = 1064;

    private boolean handleTransactionControl(String sql) throws SQLException {
        refuseTransactionBatch(sql);
        String verb = SqlTokens.firstWord(SourceDialect.MYSQL, sql);
        if (!TXN_CONTROL_WORDS.contains(verb)) {
            return false;
        }
        SavepointCommand savepoint = SavepointCommand.parse(SourceDialect.MYSQL, sql);
        if (savepoint != null) {
            handleSavepoint(savepoint);
            return true;
        }
        java.util.List<SqlTokens.Token> words = SqlTokens.tokenize(SourceDialect.MYSQL, sql);
        if (words == null) {
            return false;
        }
        int clause = isWord(words, 1, "work") ? 2 : 1; // where COMMIT/ROLLBACK's own clauses start
        boolean chain = isWord(words, clause, "and") && isWord(words, clause + 1, "chain");
        switch (verb) {
            case "begin" -> {
                requireOnlyOwnClauses(words);
                beginTransaction();
            }
            case "start" -> {
                if (!isWord(words, 1, "transaction")) {
                    return false;
                }
                requireOnlyOwnClauses(words);
                beginTransaction();
            }
            // Real gap found live: a real mysql-connector-j client sends a bare "COMMIT"/
            // "ROLLBACK" even when it never explicitly started a transaction via SQL text (no
            // preceding START TRANSACTION/BEGIN and, confirmed live, no SET autocommit=0 either --
            // its own client-side setAutoCommit(false) apparently updates local state only, with
            // nothing sent over the wire until the actual commit()/rollback() call). Calling
            // connection.commit()/rollback() unconditionally in that case throws a real "Cannot
            // commit when autoCommit is enabled" from the BACKEND's own JDBC connection (still
            // genuinely in autocommit mode, since nothing here ever told it otherwise) -- a hard
            // failure for what real MySQL treats as a harmless no-op (COMMIT/ROLLBACK outside an
            // active transaction commits/rolls back nothing, it's not an error).
            case "commit", "rollback" -> {
                // "ROLLBACK ... TO" that is not a single savepoint statement is never a full rollback
                if (verb.equals("rollback") && isWord(words, clause, "to")) {
                    return false;
                }
                requireOnlyOwnClauses(words);
                if (inTransaction) {
                    endTransaction(verb.equals("commit"));
                }
                if (chain) {
                    beginTransaction();
                }
            }
            default -> {
                return false;
            }
        }
        return true;
    }

    private static boolean isWord(java.util.List<SqlTokens.Token> tokens, int index, String word) {
        return index < tokens.size() && tokens.get(index).is(word);
    }

    /** Anything after a BEGIN, COMMIT or ROLLBACK that is not one of its clauses would be dropped with it. */
    private static void requireOnlyOwnClauses(java.util.List<SqlTokens.Token> words) throws SQLException {
        if (!TransactionStatements.hasOnlyOwnClauses(SourceDialect.MYSQL, words)) {
            throw parseError("You have an error in your SQL syntax near a transaction statement; nothing was run");
        }
    }

    /**
     * SAVEPOINT / ROLLBACK TO SAVEPOINT / RELEASE SAVEPOINT with MySQL's rules, on a Postgres backend whose own differ:
     * names ignore case, re-using a name moves the savepoint, SAVEPOINT outside a transaction is accepted and holds
     * nothing, and a missing savepoint is error 1305 that leaves the transaction untouched -- which is why the backend
     * only ever sees Warp's own savepoint names, and never one that is not there.
     */
    private void handleSavepoint(SavepointCommand command) throws SQLException {
        if (command.kind() == SavepointCommand.Kind.SAVEPOINT) {
            if (inTransaction || implicitTransactions) {
                beginPhysicalTransaction(); // the savepoint needs a transaction that really exists
                routingExecutor.savepoint(command.key(), true, transactionConnection(), null);
            }
            return;
        }
        boolean found = inTransaction && (command.kind() == SavepointCommand.Kind.ROLLBACK_TO
                ? routingExecutor.rollbackToSavepoint(command.key(), transactionConnection(), null)
                : routingExecutor.releaseSavepoint(command.key(), transactionConnection(), null));
        if (!found) {
            throw new SQLException("SAVEPOINT " + command.name() + " does not exist", "42000", ER_SP_DOES_NOT_EXIST);
        }
    }

    private static final int ER_SP_DOES_NOT_EXIST = 1305;

    /** The session's own backend connection if the open transaction holds one, else null. */
    private java.sql.Connection transactionConnection() throws SQLException {
        return lease.inTransaction() ? lease.acquire() : null;
    }

    private record HandshakeStreams(DataInputStream in, OutputStream out) {
    }

    private HandshakeStreams performHandshake(DataInputStream in, OutputStream out, MySqlPacket packets) throws IOException {
        byte[] scramble = MySqlMessages.newScramble();
        long connectionId = NEXT_CONNECTION_ID.getAndIncrement();
        packets.writePayload(out, MySqlMessages.handshakeV10(connectionId, scramble, TlsSupport.enabled(options, "MYWIRE")));

        byte[] response = packets.readPayload(in);
        int clientCapabilities = (response[0] & 0xFF) | ((response[1] & 0xFF) << 8)
                | ((response[2] & 0xFF) << 16) | ((response[3] & 0xFF) << 24);
        if (TlsSupport.enabled(options, "MYWIRE") && (clientCapabilities & MySqlMessages.CLIENT_SSL) != 0) {
            try {
                SSLSocket sslSocket = TlsSupport.provider(options, "MYWIRE").wrapServer(activeSocket, null);
                sslSocket.startHandshake();
                activeSocket = sslSocket;
                in = new DataInputStream(sslSocket.getInputStream());
                out = sslSocket.getOutputStream();
            } catch (RuntimeException e) {
                throw new IOException("mywire TLS upgrade failed", e);
            }
            response = packets.readPayload(in);
        }

        int[] pos = {0};
        pos[0] += 4;
        pos[0] += 4;
        pos[0] += 1;
        pos[0] += 23;
        String username = MySqlPacket.readNulString(response, pos);
        int authLen = response[pos[0]++] & 0xFF;
        // This first auth_response is NOT always computed with mysql_native_password, even
        // though that's the only plugin this server declares in the handshake and the only one it
        // implements: modern JDBC client defaults (confirmed live -- MySQL Connector/J 8.4 and 9.1
        // both, despite the server's declared plugin) optimistically guess caching_sha2_password
        // for their very first response regardless, and only actually honor the server-declared
        // plugin after an explicit AuthSwitchRequest.
        byte[] firstAuthResponse = Arrays.copyOfRange(response, pos[0], pos[0] + authLen);
        pos[0] += authLen;
        String database = null;
        if ((clientCapabilities & MySqlMessages.CLIENT_CONNECT_WITH_DB) != 0) {
            database = MySqlPacket.readNulString(response, pos);
        }
        loginUser = username;
        String firstPluginName = (clientCapabilities & MySqlMessages.CLIENT_PLUGIN_AUTH) != 0
                ? MySqlPacket.readNulString(response, pos)
                : null;

        byte[] expected = credentials.lookupPassword(username);
        String expectedPassword = expected == null ? "" : new String(expected, StandardCharsets.UTF_8);
        byte[] expectedScramble = MySqlMessages.nativePasswordScramble(expectedPassword, scramble);

        // Try the first response directly before falling back to an AuthSwitchRequest -- confirmed
        // live via a raw packet capture that this differs by client, and by more than just the
        // plugin name each one declares: the real native mysql client (Oracle's official CLI,
        // libmysqlclient-based, distinct from the JDBC driver) correctly honors the server-declared
        // plugin on its FIRST response and does not expect a redundant AuthSwitchRequest asking it
        // to "switch" to the exact same plugin it already used -- sending one anyway desyncs its
        // native auth state machine ("ERROR 2012: Error in server handshake"). A JDBC client's
        // first response, even when it names "mysql_native_password" in firstPluginName, doesn't
        // reliably contain a scramble actually computed that way (confirmed live: trusting
        // firstPluginName alone broke real JDBC logins outright, "Access denied", even though the
        // name matched) -- so this checks the ACTUAL bytes against what's expected, not the
        // client's self-declared plugin name, and only falls back to the switch when they don't
        // match. firstPluginName itself ends up unused for this decision, but is still parsed
        // above since CLIENT_PLUGIN_AUTH means it's really on the wire and must be consumed before
        // whatever might follow it.
        byte[] actualResponse = firstAuthResponse;
        if (authLen != expectedScramble.length || !Arrays.equals(expectedScramble, firstAuthResponse)) {
            packets.writePayload(out, MySqlMessages.authSwitchRequest("mysql_native_password", scramble));
            actualResponse = packets.readPayload(in);
        }

        if (!Arrays.equals(expectedScramble, actualResponse)) {
            packets.writePayload(out, MySqlMessages.errPacket(1045, "28000",
                    "Access denied for user '" + username + "'"));
            return null;
        }

        // Only AFTER a successful login, so an unauthenticated client cannot probe which backend and
        // set names exist.
        if (backendRegistry != null) {
            route = backendRegistry.connectionRouter().resolve(
                    com.sayonora.warp.core.ConnectionRouter.PROTO_MYSQL, database, username);
            if (route.isRejected()) {
                packets.writePayload(out, MySqlMessages.errPacket(1049, "42000",
                        "Unknown database '" + route.requestedName() + "'"));
                return null;
            }
        }
        packets.writePayload(out, MySqlMessages.okPacket(0));
        return new HandshakeStreams(in, out);
    }

    private static final int COM_QUIT = 0x01;
    private static final int COM_INIT_DB = 0x02;
    private static final int COM_QUERY = 0x03;
    private static final int COM_STMT_PREPARE = 0x16;
    private static final int COM_STMT_EXECUTE = 0x17;
    private static final int COM_STMT_SEND_LONG_DATA = 0x18;
    private static final int COM_STMT_CLOSE = 0x19;
    private static final int COM_STMT_RESET = 0x1a;
    private static final int COM_PING = 0x0e;

    private void queryLoop(DataInputStream in, OutputStream out, MySqlPacket packets) throws IOException {
        while (true) {
            byte[] payload = packets.readPayload(in);
            if (payload.length == 0) {
                continue;
            }
            int command = payload[0] & 0xFF;
            switch (command) {
                case COM_QUIT -> {
                    return;
                }
                case COM_PING -> packets.writePayload(out, MySqlMessages.okPacket(0));
                case COM_INIT_DB -> switchDatabase(out, packets,
                        new String(payload, 1, payload.length - 1, StandardCharsets.UTF_8));
                case COM_QUERY -> {
                    String sql = new String(payload, 1, payload.length - 1, StandardCharsets.UTF_8);
                    long rttStart = System.nanoTime();
                    executeQuery(out, packets, sql, List.of());
                    if (sqlMetrics != null) {
                        sqlMetrics.recordRtt(SourceDialect.MYSQL, sql, System.nanoTime() - rttStart);
                    }
                }
                case COM_STMT_PREPARE -> {
                    String sql = new String(payload, 1, payload.length - 1, StandardCharsets.UTF_8);
                    handlePrepare(out, packets, sql);
                }
                case COM_STMT_EXECUTE -> handleExecute(out, packets, payload);
                case COM_STMT_SEND_LONG_DATA -> handleSendLongData(payload);
                case COM_STMT_CLOSE -> {
                    if (payload.length >= 5) {
                        preparedStatements.remove(readInt32LE(payload, 1));
                    }
                    // No response -- COM_STMT_CLOSE is one of the rare commands MySQL never
                    // acknowledges, matching real server behavior.
                }
                case COM_STMT_RESET -> {
                    if (payload.length >= 5) {
                        PreparedStmt stmt = preparedStatements.get(readInt32LE(payload, 1));
                        if (stmt != null && stmt.longData != null) {
                            stmt.longData.clear();
                        }
                    }
                    packets.writePayload(out, MySqlMessages.okPacket(0));
                }
                default -> packets.writePayload(out, MySqlMessages.errPacket(1047, "08S01",
                        "unsupported command: 0x" + Integer.toHexString(command)));
            }
        }
    }

    /** COM_INIT_DB / {@code USE db}: re-resolves this connection's route for the new database name, and in bridge mode
     * changes the database on the session's backend connection. A strict-mode rejection is MySQL error 1049 and, like a
     * backend's refusal, leaves the current route unchanged. */
    private void switchDatabase(OutputStream out, MySqlPacket packets, String database) throws IOException {
        com.sayonora.warp.core.ConnectionRoute previous = route;
        if (backendRegistry != null) {
            com.sayonora.warp.core.ConnectionRoute next = backendRegistry.connectionRouter().resolve(
                    com.sayonora.warp.core.ConnectionRouter.PROTO_MYSQL, database.strip(), loginUser);
            if (next.isRejected()) {
                packets.writePayload(out, MySqlMessages.errPacket(1049, "42000",
                        "Unknown database '" + next.requestedName() + "'"));
                return;
            }
            route = next;
        }
        if (onNativeBackend() && !route.isRouted()) {
            // statements run on the real backend as written, so it has to be in the database the client believes in
            String use = "USE `" + database.strip().replace("`", "``") + "`";
            try {
                executeNative(nativeStatement(use, List.of()), use);
            } catch (SQLException e) {
                route = previous;
                writeError(out, packets, use, e);
                return;
            }
        }
        packets.writePayload(out, MySqlMessages.okPacket(0));
    }

    /** The statement as the pipeline takes it in bridge mode. */
    private Statement nativeStatement(String sql, List<Object> bindParams) {
        Statement statement = route.apply(Statement.of(SourceDialect.MYSQL, sql, bindParams));
        // Dual-port mode's own native listener pins its target: see the comment where statements are run.
        return options.mywireNativeViaDualPort()
                ? statement.withRouting(statement.workloadClass(),
                        com.sayonora.warp.core.BackendRegistry.MYSQL_NATIVE_DUAL_PORT_NAME)
                : statement;
    }

    private static final java.util.regex.Pattern USE_DATABASE = java.util.regex.Pattern.compile(
            "^\\s*use\\s+`?([^`\\s;]+)`?\\s*;?\\s*$", java.util.regex.Pattern.CASE_INSENSITIVE);

    private void handleSendLongData(byte[] payload) {
        // COM_STMT_SEND_LONG_DATA streams a BLOB/CLOB parameter across possibly many packets, sent
        // separately from -- and excluded entirely from -- the following EXECUTE's own parameter
        // value section (that param's null-bitmap bit stays 0 and its declared type is sent as
        // usual, but no value bytes for it appear in EXECUTE's payload at all). No response is
        // sent for this command either way, matching real MySQL. Layout: command(1) + stmt_id(4) +
        // param_id(2) + data(rest, raw bytes, appended verbatim to whatever arrived before).
        if (payload.length < 7) {
            return;
        }
        PreparedStmt stmt = preparedStatements.get(readInt32LE(payload, 1));
        if (stmt == null) {
            return;
        }
        int paramId = (payload[5] & 0xFF) | ((payload[6] & 0xFF) << 8);
        if (stmt.longData == null) {
            stmt.longData = new HashMap<>();
        }
        stmt.longData.computeIfAbsent(paramId, k -> new ByteArrayOutputStream())
                .write(payload, 7, payload.length - 7);
    }

    private static int readInt32LE(byte[] data, int offset) {
        return (data[offset] & 0xFF) | ((data[offset + 1] & 0xFF) << 8)
                | ((data[offset + 2] & 0xFF) << 16) | ((data[offset + 3] & 0xFF) << 24);
    }

    private void handlePrepare(OutputStream out, MySqlPacket packets, String sql) throws IOException {
        if (!options.mywireNativeBackend()) {
            try {
                if (MySqlSetQuery.startsWithSet(sql)) {
                    MySqlSetQuery.actions(sql, null); // refused now, as at execution
                } else {
                    refuseTransactionBatch(sql);
                }
            } catch (SQLException e) {
                packets.writePayload(out, MySqlMessages.errPacket(e.getErrorCode(), e.getSQLState(), e.getMessage()));
                return;
            }
        }
        int paramCount = MySqlBinaryProtocol.countPlaceholders(sql);
        List<String> columnNames = List.of();
        // Warp answers SELECT warp_invalidate(...) itself; there is nothing to ask a backend.
        String warpColumn = CacheCommands.resultColumn(sql, SourceDialect.MYSQL);
        if (warpColumn != null) {
            columnNames = List.of(warpColumn);
        } else if (sql.stripLeading().regionMatches(true, 0, "SELECT", 0, 6) && route.permitsDefault()) {
            // Best-effort only: prepare-time column metadata is used purely to size
            // COM_STMT_PREPARE_OK's num_columns declaration, NOT held across PREPARE->EXECUTE --
            // EXECUTE re-runs the full statement against a fresh connection (same as plain
            // COM_QUERY already does) and uses that real execution's own result columns for the
            // actual response. A metadata-fetch failure here just means PREPARE_OK declares 0
            // columns; some clients tolerate that better than others, but EXECUTE's response is
            // unaffected either way.
            // Outside a transaction the probe runs on this session's own lease (borrowed for the call, released
            // right after unless pinned). Inside one it must NOT touch the session's connection -- a probe that
            // fails (MySQL-only syntax) would abort the client's open transaction -- so it takes a separate,
            // short-lived borrow exactly as before multiplexing.
            // A bridge session that keeps its connection (transaction, USE, temporary table) is described there: the
            // tables it names may not exist anywhere else.
            boolean native_ = options.mywireNativeBackend();
            boolean own = onNativeBackend() && nativeSession.keepsConnection();
            boolean separate = !own && (native_ || lease.inTransaction());
            Connection backend = null;
            try {
                if (own) {
                    columnNames = nativeSession.onOwnConnection(connection -> describe(connection, sql, true));
                } else {
                    backend = native_ ? MySqlBackendConnections.open(options)
                            : separate ? PgConnections.open(options) : lease.acquire();
                    columnNames = describe(backend, sql, native_);
                }
            } catch (SQLException e) {
                log.debug("mywire: could not fetch prepare-time column metadata for \"{}\" -- "
                        + "PREPARE_OK will declare 0 columns, EXECUTE's response is unaffected: {}",
                        sql, e.getMessage());
            } finally {
                if (separate) {
                    if (backend != null) {
                        try {
                            backend.close();
                        } catch (SQLException ignored) {
                            // best effort
                        }
                    }
                } else if (!own) {
                    lease.releaseIfIdle();
                }
            }
        }

        int stmtId = nextStmtId.getAndIncrement();
        preparedStatements.put(stmtId, new PreparedStmt(sql, paramCount));

        ByteArrayOutputStream okBody = new ByteArrayOutputStream();
        okBody.write(0x00);
        MySqlPacket.writeFixedInt(okBody, stmtId, 4);
        MySqlPacket.writeFixedInt(okBody, columnNames.size(), 2);
        MySqlPacket.writeFixedInt(okBody, paramCount, 2);
        okBody.write(0);
        MySqlPacket.writeFixedInt(okBody, 0, 2);
        packets.writePayload(out, okBody.toByteArray());

        for (int i = 0; i < paramCount; i++) {
            packets.writePayload(out, MySqlMessages.columnDefinition("?", Types.VARCHAR));
        }
        if (paramCount > 0) {
            packets.writePayload(out, MySqlMessages.eofPacket());
        }
        for (String name : columnNames) {
            packets.writePayload(out, MySqlMessages.columnDefinition(name, Types.VARCHAR));
        }
        if (!columnNames.isEmpty()) {
            packets.writePayload(out, MySqlMessages.eofPacket());
        }
    }

    private static List<String> describe(Connection backend, String sql, boolean mysql) throws SQLException {
        // Connector/J prepares on the client by default, and a client-side statement answers getMetaData() by executing
        // the query -- a SELECT calling a function that writes would write at PREPARE. The server can describe a
        // statement without running it.
        try (PreparedStatement ps = mysql
                ? backend.unwrap(com.mysql.cj.jdbc.JdbcConnection.class).serverPrepareStatement(sql)
                : backend.prepareStatement(sql)) {
            ResultSetMetaData md = ps.getMetaData();
            List<String> names = new ArrayList<>();
            if (md != null) {
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    names.add(md.getColumnLabel(i));
                }
            }
            return names;
        }
    }

    private void handleExecute(OutputStream out, MySqlPacket packets, byte[] payload) throws IOException {
        int stmtId = readInt32LE(payload, 1);
        PreparedStmt stmt = preparedStatements.get(stmtId);
        if (stmt == null) {
            packets.writePayload(out, MySqlMessages.errPacket(1243, "HY000",
                    "Unknown prepared statement handle: " + stmtId));
            return;
        }
        List<Object> bindParams;
        try {
            int[] pos = {10}; // command(1) + stmt_id(4) + flags(1) + iteration_count(4)
            Map<Integer, byte[]> longData = null;
            if (stmt.longData != null && !stmt.longData.isEmpty()) {
                longData = new HashMap<>();
                for (Map.Entry<Integer, ByteArrayOutputStream> e : stmt.longData.entrySet()) {
                    longData.put(e.getKey(), e.getValue().toByteArray());
                }
            }
            bindParams = stmt.paramCount == 0
                    ? List.of()
                    : MySqlBinaryProtocol.decodeExecuteParams(payload, pos, stmt.paramCount, stmt.cachedParamTypes, longData);
        } catch (IOException e) {
            packets.writePayload(out, MySqlMessages.errPacket(1210, "HY000",
                    "could not decode COM_STMT_EXECUTE parameters: " + e.getMessage()));
            return;
        } finally {
            // Real MySQL clears accumulated long-data buffers once the statement is executed
            // (or reset/closed) -- a second EXECUTE without a fresh SEND_LONG_DATA must not
            // silently reuse the previous value.
            if (stmt.longData != null) {
                stmt.longData.clear();
            }
        }

        long rttStart = System.nanoTime();
        executeQuery(out, packets, stmt.sql, bindParams, true);
        if (sqlMetrics != null) {
            sqlMetrics.recordRtt(SourceDialect.MYSQL, stmt.sql, System.nanoTime() - rttStart);
        }
    }

    /**
     * A query that begins with SET, in translated mode. Nothing of it reaches the pipeline: {@link MySqlSetQuery} reads
     * all of it first, refusing one that holds anything but SET statements, and Warp then carries out the settings it
     * knows and acknowledges the rest. Settings that live on the default backend are skipped for a session routed
     * elsewhere.
     */
    private void handleSet(OutputStream out, MySqlPacket packets, String sql, List<Object> bindParams)
            throws IOException {
        try {
            List<MySqlSetQuery.Action> actions;
            try {
                actions = MySqlSetQuery.actions(sql, bindParams);
            } catch (SQLException e) {
                failedStatementLog.record(SourceDialect.MYSQL, sql,
                        FailedStatementLog.FailureType.UNTRANSLATABLE, null, null, e.getMessage());
                throw e;
            }
            try {
                for (MySqlSetQuery.Action action : actions) {
                    switch (action.setting()) {
                        case AUTOCOMMIT -> setAutocommit(Boolean.parseBoolean(action.value()));
                        case TIME_ZONE -> {
                            if (route.permitsDefault()) {
                                setTimeZone(action.value());
                            }
                        }
                        case ISOLATION_LEVEL -> {
                            if (route.permitsDefault()) {
                                setIsolationLevel(action.value());
                            }
                        }
                    }
                }
            } finally {
                lease.releaseIfIdle();
            }
        } catch (SQLException e) {
            writeError(out, packets, e);
            return;
        }
        packets.writePayload(out, MySqlMessages.okPacket(0));
    }

    private static void writeError(OutputStream out, MySqlPacket packets, SQLException e) throws IOException {
        String state = sqlState(e);
        // a vendor code is already MySQL's own (Warp raised it); the Postgres driver never sets one
        int number = e.getErrorCode() > 0 ? e.getErrorCode()
                : SqlStateErrorMapper.toMySqlError(state, e.getMessage());
        packets.writePayload(out, MySqlMessages.errPacket(number, state,
                e.getMessage() == null ? "backend error" : e.getMessage()));
    }

    /** As in MySQL, turning autocommit back on commits what is pending; setting it to what it already is does nothing. */
    private void setAutocommit(boolean on) throws SQLException {
        boolean turnedOn = on && implicitTransactions;
        implicitTransactions = !on;
        if (turnedOn && inTransaction) {
            endTransaction(true);
        }
    }

    private static final java.util.regex.Pattern UTC_OFFSET = java.util.regex.Pattern.compile("[+-]\\d{1,2}:\\d{2}");

    // time_zone is a real, common setting any app relying on it (session-local date/time
    // rendering, TIMESTAMPDIFF/CONVERT_TZ-style logic) gets silently wrong results without. Zone
    // names go to Postgres's own SET TIME ZONE unchanged. An offset has to be given to it as an
    // interval: Postgres reads the bare string '+05:00' the POSIX way, as five hours WEST of UTC.
    // MySQL's "SYSTEM" keyword has no equivalent meaning here (there is no real MySQL system
    // config to defer to) and is ignored.
    private void setTimeZone(String value) throws SQLException {
        if (value.isEmpty() || "system".equalsIgnoreCase(value)) {
            return;
        }
        // A plain session setting: recorded on the lease and replayed on whichever backend connection the session
        // gets next instead of pinning it (see SessionConnectionLease#recordSetting).
        String zone = UTC_OFFSET.matcher(value).matches()
                ? "INTERVAL '" + value + "' HOUR TO MINUTE"
                : "'" + value.replace("'", "''") + "'";
        applySetting("timezone", "SET TIME ZONE " + zone, "SET time_zone");
    }

    // MySQL and Postgres share the exact same four standard isolation level names, so no value
    // translation is needed, just the statement shape.
    private void setIsolationLevel(String level) throws SQLException {
        applySetting("default_transaction_isolation",
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL " + level,
                "SET TRANSACTION ISOLATION LEVEL");
    }

    private void applySetting(String name, String statement, String what) throws SQLException {
        if (lease.inTransaction()) {
            lease.pinSessionState(what + " inside a transaction"); // a rollback would undo it: keep the connection
        }
        try (java.sql.Statement stmt = lease.acquire().createStatement()) {
            stmt.execute(statement);
        }
        if (!lease.inTransaction()) {
            lease.recordSetting(name, statement);
        }
    }

    private void executeQuery(OutputStream out, MySqlPacket packets, String sql, List<Object> bindParams)
            throws IOException {
        executeQuery(out, packets, sql, bindParams, false);
    }

    /** {@code binaryResult} selects COM_STMT_EXECUTE's binary row/column-definition encoding
     * instead of COM_QUERY's plain text encoding -- see MySqlBinaryProtocol's class doc for why
     * every column is declared/encoded as VAR_STRING either way. */
    private void executeQuery(OutputStream out, MySqlPacket packets, String sql, List<Object> bindParams,
            boolean binaryResult) throws IOException {
        if (!options.mywireNativeBackend() && MySqlSetQuery.startsWithSet(sql)) {
            handleSet(out, packets, sql, bindParams);
            return;
        }
        try {
            com.sayonora.warp.core.NativeBackendSession.Ran transaction =
                    onNativeBackend() ? MySqlNativeTransactions.transactionStatement(sql) : null;
            if (transaction != null) {
                nativeSession.runAsWritten(sql, transaction);
                packets.writePayload(out, MySqlMessages.okPacket(0));
                return;
            }
            if (!onNativeBackend() && handleTransactionControl(sql)) {
                packets.writePayload(out, MySqlMessages.okPacket(0));
                return;
            }
        } catch (SQLException e) {
            writeError(out, packets, e);
            closeIfTransactionLost();
            return;
        }
        java.util.regex.Matcher use = USE_DATABASE.matcher(sql);
        if (use.matches() && !options.mywireNativeBackend()) {
            switchDatabase(out, packets, use.group(1));
            return;
        }
        if (!options.mywireNativeBackend() && MySqlSessionVariableQuery.matches(sql)) {
            MySqlSessionVariableQuery.SyntheticResult synthetic = MySqlSessionVariableQuery.synthesize(sql);
            packets.writePayload(out, columnCountPayload(synthetic.columnNames().size()));
            for (String name : synthetic.columnNames()) {
                packets.writePayload(out, MySqlMessages.columnDefinition(name, Types.VARCHAR));
            }
            packets.writePayload(out, MySqlMessages.eofPacket());
            packets.writePayload(out, binaryResult
                    ? MySqlBinaryProtocol.encodeRow(synthetic.row())
                    : MySqlMessages.textRow(synthetic.row()));
            packets.writePayload(out, MySqlMessages.eofPacket());
            return;
        }

        Statement statement = route.apply(Statement.of(SourceDialect.MYSQL, sql, bindParams));
        try {
            ExecutionResult result;
            try {
                if (options.mywireNativeBackend()) {
                    // No pin: leave targetBackend unset and let RouterStage resolve it like any
                    // other statement -- same generalization as mssqlwire's own native mode (see
                    // its identical comment). Any configured WARP_ROUTER_*/WARP_TABLE_SHARDS rule
                    // can route this statement to ANY registered backend of ANY dialect; with no
                    // rule matched, RouterStage.resolveUnambiguousDefault() falls back to the sole
                    // registered MYSQL-dialect backend if exactly one exists -- "mysql-native",
                    // registered by Main.java only when WARP_MYWIRE_BACKEND=mysql is set -- same
                    // single-target behavior as before, just reached generically. Register a
                    // SECOND MySQL target via WARP_BACKENDS and that fallback stops being
                    // unambiguous, requiring an explicit rule instead. DialectTranslationStage
                    // no-ops once resolved to a same-dialect target, so the client's real SQL still
                    // reaches a real MySQL backend untouched. FirewallStage/QosControlStage/
                    // CacheStage still run unmodified. RoutingBackendExecutor.execute() resolves
                    // any non-default named target via its own executeOnFreshConnection path -- a
                    // pooled connection via BackendTarget#open() and a plain
                    // JdbcBackendExecutor(Connection) with NO NativeRlsSessionInitializer, unlike
                    // this session's own terminalExecutor (bound to MySqlPgEmulationSessionInitializer,
                    // Postgres-only session setup a real MySQL backend has no use for).
                    //
                    // EXCEPT for dual-port mode's own native listener (see ServerOptions#
                    // mywireNativeViaDualPort's own javadoc): there, this same ambiguous fallback
                    // would ALSO match the TRANSLATED listener's own statements once BOTH are
                    // registered at once (a real bug, found live) -- so that one case pins
                    // targetBackend explicitly to its own reserved dual-port name instead of
                    // relying on the fallback at all.
                    result = executeNative(nativeStatement(sql, bindParams), sql);
                } else {
                    // The connection comes from this session's lease (bound to terminalExecutor): borrowed by
                    // the executor at the moment the statement really needs the backend, kept while the
                    // session is pinned (open transaction, session state), otherwise returned to the pool right
                    // after -- see SessionConnectionLease.
                    ensurePhysicalTransaction(sql);
                    String pinReason = com.sayonora.warp.core.SessionStatePins.sessionStateReason(SourceDialect.MYSQL, sql);
                    if (pinReason != null) {
                        lease.pinSessionState(pinReason);
                    }
                    try {
                        if (lease.multiplexing() && LAST_INSERT_ID_QUERY.matcher(sql).matches()) {
                            result = ExecutionResult.ofQuery(
                                    List.of(new com.sayonora.warp.core.ColumnInfo("LAST_INSERT_ID()", Types.BIGINT,
                                            20, 0, 20, false, "int8")),
                                    List.of(List.of(lastInsertId)));
                        } else {
                            result = pipeline.execute(statement);
                            if (result.generatedKey() != 0) {
                                lastInsertId = result.generatedKey();
                            }
                        }
                    } finally {
                        lease.releaseIfIdle();
                    }
                }
            } catch (UntranslatableQueryException e) {
                failedStatementLog.record(SourceDialect.MYSQL, sql,
                        FailedStatementLog.FailureType.UNTRANSLATABLE, null, null, e.getMessage());
                packets.writePayload(out, MySqlMessages.errPacket(SqlStateErrorMapper.MYSQL_DEFAULT, e.getSQLState(),
                        e.getMessage() == null ? "statement could not be translated" : e.getMessage()));
                return;
            }
            if (result.isQuery()) {
                List<String> columnNames = result.columnNames();
                List<Integer> columnJdbcTypes = result.columnJdbcTypes();
                packets.writePayload(out, columnCountPayload(columnNames.size()));
                for (int i = 0; i < columnNames.size(); i++) {
                    int declaredType = binaryResult ? Types.VARCHAR : columnJdbcTypes.get(i);
                    packets.writePayload(out, MySqlMessages.columnDefinition(columnNames.get(i), declaredType));
                }
                packets.writePayload(out, MySqlMessages.eofPacket());
                for (List<Object> row : result.rows()) {
                    packets.writePayload(out, binaryResult ? MySqlBinaryProtocol.encodeRow(row) : MySqlMessages.textRow(row));
                }
                packets.writePayload(out, MySqlMessages.eofPacket());
            } else {
                packets.writePayload(out, MySqlMessages.okPacket(result.updateCount(), result.generatedKey()));
            }
        } catch (SQLException e) {
            writeError(out, packets, sql, e);
        }
    }

    private void writeError(OutputStream out, MySqlPacket packets, String sql, SQLException e) throws IOException {
        String state = sqlState(e);
        int nativeError = SqlStateErrorMapper.toMySqlError(state, e.getMessage());
        failedStatementLog.record(SourceDialect.MYSQL, sql,
                FailedStatementLog.FailureType.BACKEND_ERROR, e.getSQLState(), nativeError, e.getMessage());
        // The client sees real MySQL error text ("Table 'x' doesn't exist", etc.) when a
        // dialect-native template exists for this SQLSTATE -- the audit log line above still
        // records Postgres's own raw message.
        String clientMessage = e.getMessage() == null ? "backend error"
                : DialectErrorMessages.render(SourceDialect.MYSQL, state, e.getMessage());
        packets.writePayload(out, MySqlMessages.errPacket(nativeError, state, clientMessage));
        closeIfTransactionLost();
    }

    private ExecutionResult executeNative(Statement statement, String sql) throws SQLException {
        if (!onNativeBackend()) {
            ensurePhysicalTransaction(sql);
            return pipeline.execute(statement);
        }
        nativeSession.before(sql, false);
        if (MySqlNativeTransactions.setsTransactionCharacteristics(sql)) {
            nativeSession.keepForSession("SET TRANSACTION characteristics");
        }
        ExecutionResult result;
        try {
            result = pipeline.execute(statement);
        } catch (SQLException | RuntimeException e) {
            nativeSession.after(sql, com.sayonora.warp.core.NativeBackendSession.Ran.FAILED, e);
            throw e;
        }
        nativeSession.after(sql, com.sayonora.warp.core.NativeBackendSession.Ran.STATEMENT);
        return result;
    }

    /** The backend connection died with the client's transaction on it: carrying on would run the rest of that
     * transaction in autocommit, so the client's connection goes too, as it would without a proxy. */
    private void closeIfTransactionLost() throws IOException {
        if (nativeSession != null && nativeSession.lost()) {
            activeSocket.close();
        }
    }

    private static byte[] columnCountPayload(int count) {
        java.io.ByteArrayOutputStream b = new java.io.ByteArrayOutputStream();
        MySqlPacket.writeLenEncInt(b, count);
        return b.toByteArray();
    }

    private static String sqlState(SQLException e) {
        String state = e.getSQLState();
        return state == null || state.isBlank() ? "HY000" : state;
    }
}
