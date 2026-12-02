package com.sayonora.warp.mssqlwire.session;

import com.sayonora.warp.auth.CredentialStore;
import com.sayonora.warp.cluster.CacheCommands;
import com.sayonora.warp.config.FailedStatementLog;
import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.CacheDirective;
import com.sayonora.warp.core.DialectErrorMessages;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.JdbcBackendExecutor;
import com.sayonora.warp.core.PipelineStage;
import com.sayonora.warp.core.RoutingBackendExecutor;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlStateErrorMapper;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import com.sayonora.warp.core.UntranslatableQueryException;
import com.sayonora.warp.mssqlwire.frontend.Login7Handler;
import com.sayonora.warp.mssqlwire.frontend.PreLoginHandshake;
import com.sayonora.warp.mssqlwire.frontend.RpcRequestReader;
import com.sayonora.warp.mssqlwire.frontend.SqlBatchReader;
import com.sayonora.warp.mssqlwire.frontend.TdsTlsChannel;
import com.sayonora.warp.mssqlwire.frontend.TdsTokens;
import com.sayonora.warp.mssqlwire.wireformat.TdsPacket;
import com.sayonora.warp.mssqlwire.wireformat.TdsPacketType;
import com.sayonora.warp.pgwire.PgConnections;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.server.TlsSupport;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.Socket;
import java.security.GeneralSecurityException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class MssqlWireSessionHandler implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(MssqlWireSessionHandler.class);

    private final Socket clientSocket;
    
    private volatile Socket activeSocket;
    private final ServerOptions options;
    private final CredentialStore credentials = new CredentialStore();
    private final JdbcBackendExecutor terminalExecutor;
    private final RoutingBackendExecutor routingExecutor;
    // Native (bridge) mode: the session's connection to the real SQL Server backend, held for as long as the server says
    // a transaction is open on it; see NativeBackendSession. Null in translated mode, which uses the lease.
    private final com.sayonora.warp.core.NativeBackendSession nativeSession;
    private final StatementPipeline pipeline;
    // Real gap found auditing this frontend for GA transparency: every statement used to open a
    // BRAND NEW backend connection, execute, and close -- meaning BEGIN TRAN/COMMIT TRAN/ROLLBACK
    // TRAN (already regex-matched below, but only to NO-OP them) had nowhere real to apply. Same
    // fix as pgwire/mywire already have: one connection lives for the whole session.
    // Backend connection lease (connection multiplexing, WARP_MULTIPLEX_SESSIONS): borrowed per statement /
    // transaction and returned to the pool right after the statement, unless the session is pinned -- open
    // transaction (BEGIN TRAN / SET IMPLICIT_TRANSACTIONS ON) or backend session state (#temp tables,
    // SCOPE_IDENTITY(), ...). See SessionConnectionLease. sp_prepare/sp_prepexec handles are client-side
    // (handle -> SQL text) and re-executed per sp_execute, so they need no pin.
    private final com.sayonora.warp.core.SessionConnectionLease lease;
    private boolean inTransaction;
    // SQL Server's @@TRANCOUNT while inTransaction: only the COMMIT that takes it to zero commits anything
    private int tranCount;
    // SET IMPLICIT_TRANSACTIONS ON (what mssql-jdbc / FreeTDS send for autocommit=false): SQL Server starts the
    // transaction at the next statement, not at the SET. Tracked as a mode, so an idle autocommit-off client holds
    // no backend connection; the connection is borrowed and pinned when the first statement that might write
    // runs (see ensurePhysicalTransaction) and released at COMMIT/ROLLBACK, after which the mode is still on.
    private boolean implicitTransactions;
    // BEGIN TRAN: the transaction exists logically (inTransaction) from here, but the backend connection is only
    // borrowed and pinned by the first statement that might write (ensurePhysicalTransaction) -- pymssql
    // begins a transaction right after connecting, and that must not pin a connection while the client is idle.
    // Reads before the first write run in autocommit mode, which is indistinguishable at READ COMMITTED. An EXEC,
    // or a SELECT calling a function Warp does not know to be read-only, might write.
    private boolean pendingBegin;
    // The name BEGIN TRAN gave the open transaction, if any: ROLLBACK TRAN <that name> rolls all of it back.
    private String transactionName;
    // SCOPE_IDENTITY() / @@IDENTITY are per-session: with the connection released after every statement they are
    // answered from the generated key of this session's last INSERT instead of from the backend.
    private long lastIdentity;
    private static final Pattern IDENTITY_QUERY = Pattern.compile(
            "^\\s*select\\s+(?:scope_identity\\s*\\(\\s*\\)|@@identity)(?:\\s+as\\s+\\w+)?\\s*;?\\s*$",
            Pattern.CASE_INSENSITIVE);
    // Set by an "INSERT BULK <table> (...)" statement (real BCP's own literal-SQL_BATCH trigger --
    // see #INSERT_BULK's javadoc), consumed by the very next TdsPacketType.BULK_LOAD_BCP packet.
    // Session-scoped, one in flight at a time -- a real client always completes one bulk load
    // (INSERTBULK text, then its data packet(s)) before starting another, same assumption
    // preparedRpcStatements' handle table already makes about single-session sequencing.
    private volatile String pendingBulkLoadTable;
    private final com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;

    private final FailedStatementLog failedStatementLog;

    private final com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache;
    private final com.sayonora.warp.audit.AuditLog auditLog;
    private volatile com.sayonora.warp.core.AccessContext accessContext = com.sayonora.warp.core.AccessContext.ANONYMOUS;

    // sp_prepare/sp_execute/sp_unprepare's own handle table -- server-side statement caching a
    // real client (mssql-jdbc confirmed live) switches to automatically after a few repeated
    // executions of the SAME PreparedStatement, instead of continuing to use sp_executesql every
    // time. Session-scoped (one connection's own handles, not shared or persisted), same lifetime
    // as a real SQL Server's own prepared-statement cache for a session. A plain incrementing int
    // is enough -- these handles are never compared against anything but this same map, on this
    // same connection, unlike a real backend's actual statement-cache identifiers.
    private final Map<Integer, String> preparedRpcStatements = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicInteger nextPreparedHandle = new java.util.concurrent.atomic.AtomicInteger(1);
    // SET ROWCOUNT / SET FMTONLY, applied by Warp itself in translated mode (never set in native mode).
    private final TsqlSessionSettings sessionSettings = new TsqlSessionSettings(this::onlyPostgresBackends);

    public MssqlWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<PipelineStage> sharedStages, BackendRegistry backendRegistry) {
        this(clientSocket, options, sharedStages, backendRegistry, null, null);
    }

    public MssqlWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<PipelineStage> sharedStages, BackendRegistry backendRegistry,
            com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache) {
        this(clientSocket, options, sharedStages, backendRegistry, roleAuthCache, null);
    }

    // Connect-time backend routing (LOGIN7 database, re-resolved on USE db); see core/ConnectionRouter.
    // Every Statement this session builds passes through route.apply().
    private final BackendRegistry backendRegistry;
    private com.sayonora.warp.core.ConnectionRoute route = com.sayonora.warp.core.ConnectionRoute.UNROUTED;
    private String loginUser = "";

    /** Resolves the LOGIN7 database after a successful login; on a strict-mode rejection writes SQL Server
     * error 4060 and returns false (the caller closes the connection). */
    private boolean applyLoginRoute(OutputStream out, TdsPacket packets, String database, String user)
            throws IOException {
        loginUser = user == null ? "" : user;
        if (backendRegistry == null) {
            return true;
        }
        route = backendRegistry.connectionRouter().resolve(
                com.sayonora.warp.core.ConnectionRouter.PROTO_SQLSERVER, database, loginUser);
        if (route.isRejected()) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(4060,
                    "Cannot open database \"" + route.requestedName() + "\" requested by the login. The login failed."));
            return false;
        }
        return true;
    }

    private boolean onlyPostgresBackends() {
        return backendRegistry == null
                || backendRegistry.all().stream().allMatch(target -> target.dialect() == SourceDialect.POSTGRES);
    }

    private static String databaseOfUse(String sql) {
        String name = sql.strip().replaceFirst("(?i)^use\\s+", "").replaceFirst(";\\s*$", "").strip();
        if (name.length() >= 2 && (name.startsWith("[") && name.endsWith("]")
                || name.startsWith("\"") && name.endsWith("\""))) {
            name = name.substring(1, name.length() - 1);
        }
        return name;
    }

    public MssqlWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<PipelineStage> sharedStages, BackendRegistry backendRegistry,
            com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache, com.sayonora.warp.audit.AuditLog auditLog) {
        this.clientSocket = clientSocket;
        this.backendRegistry = backendRegistry;
        this.options = options;
        // Same real-identity-into-native-RLS wiring as PgWireSessionHandler -- see its
        // constructor's javadoc for the full reasoning. MssqlPgEmulationSessionInitializer
        // delegates to PostgresRlsSessionInitializer for that and adds `SET db_emulation =
        // 'sqlserver'` on top, so pg_sqlserver's unqualified sys.tables/OBJECT_ID(...)/
        // SCOPE_IDENTITY() etc. resolve -- see that class's own javadoc.
        this.terminalExecutor = new JdbcBackendExecutor(null, new com.sayonora.warp.core.access.MssqlPgEmulationSessionInitializer());
        this.routingExecutor = new RoutingBackendExecutor(backendRegistry, terminalExecutor,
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
        this.nativeSession = options.mssqlwireNativeBackend() && backendRegistry != null
                ? new com.sayonora.warp.core.NativeBackendSession(backendRegistry, nativeBackendName(options),
                        MssqlNativeTransactions.ENGINE, routingExecutor)
                : null;
        this.roleAuthCache = roleAuthCache;
        this.auditLog = auditLog;
    }

    private static String nativeBackendName(ServerOptions options) {
        return options.mssqlwireNativeViaDualPort()
                ? BackendRegistry.MSSQL_NATIVE_DUAL_PORT_NAME
                : BackendRegistry.MSSQL_NATIVE_DEFAULT_NAME;
    }

    /** True if the client's statements run on this session's own native backend connection. A session routed at connect
     * time to a backend it may not leave never uses that connection; its transactions are tracked as in translated
     * mode, on the routed backend. */
    private boolean onNativeBackend() {
        return nativeSession != null && route.permitsDefault();
    }

    private boolean authenticate(String username, String presentedPassword) {
        boolean ok;
        if (roleAuthCache != null) {
            ok = roleAuthCache.verify(username, presentedPassword);
        } else {
            byte[] expected = credentials.lookupPassword(username);
            ok = expected != null && new String(expected, java.nio.charset.StandardCharsets.UTF_8).equals(presentedPassword);
        }
        if (ok && roleAuthCache != null) {
            accessContext = new com.sayonora.warp.core.AccessContext(username, java.util.Set.of(), java.util.Map.of());
        }
        if (auditLog != null) {
            auditLog.record(ok
                    ? com.sayonora.warp.audit.AuditEvent.of(com.sayonora.warp.audit.AuditEvent.Type.DB_LOGIN_SUCCEEDED,
                            username, "mssqlwire login succeeded for user \"" + username + "\""
                                    + (roleAuthCache != null ? " (real Postgres role)" : " (shared credential)"))
                    : com.sayonora.warp.audit.AuditEvent.of(com.sayonora.warp.audit.AuditEvent.Type.DB_LOGIN_FAILED,
                            username, "mssqlwire login failed for user \"" + username + "\""));
        }
        return ok;
    }

    @Override
    public void run() {
        activeSocket = clientSocket;
        // RELAY (WARP_MSSQLWIRE_BACKEND_MODE=relay) is a raw-byte proxy straight to a real SQL
        // Server instance, 1 socket per client session, no TDS parsing at all -- mirrors orawire's
        // OracleBackendMode.RELAY and mywire's MySqlBackendMode.RELAY. Checked before any of this
        // class's own handshake/query-loop code runs, since a real SQL Server does its own
        // PRELOGIN/LOGIN7 handshake directly over the relayed bytes.
        if (options.mssqlBackendMode() == com.sayonora.warp.server.ServerOptions.MssqlBackendMode.RELAY) {
            try (Socket socket = activeSocket) {
                var target = com.sayonora.warp.core.RelayTargets.primary("WARP_MSSQLWIRE_RELAY", backendRegistry,
                        options.mssqlHost(), options.mssqlPort(), 1433);
                com.sayonora.warp.orawire.backend.NativeSessionRelay.relay(socket, target.host(), target.port());
            } catch (IOException e) {
                log.warn("native mssql relay ended: {}", e.getMessage());
            }
            return;
        }
        try {
            DataInputStream in = new DataInputStream(activeSocket.getInputStream());
            OutputStream out = activeSocket.getOutputStream();
            TdsPacket packets = new TdsPacket();

            HandshakeStreams streams = performHandshake(in, out, packets);
            if (streams == null) {
                return;
            }
            queryLoop(streams.in(), streams.out(), packets);
        } catch (java.io.EOFException e) {
            
        } catch (Exception e) {
            log.warn("mssqlwire session terminated: {}", e.getMessage(), e);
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

    private record HandshakeStreams(DataInputStream in, OutputStream out) {
    }

    private HandshakeStreams performHandshake(DataInputStream in, OutputStream out, TdsPacket packets) throws IOException {
        TdsPacket.Message preloginReq = packets.readMessage(in);
        if (preloginReq.type() != TdsPacketType.PRE_LOGIN) {
            log.warn("mssqlwire: expected PRELOGIN (0x12), got 0x{}", Integer.toHexString(preloginReq.type()));
            return null;
        }
        Map<Integer, byte[]> clientOptions = PreLoginHandshake.parse(preloginReq.payload());
        byte requestedEncryption = PreLoginHandshake.requestedEncryption(clientOptions);
        boolean mssqlTls = TlsSupport.enabled(options, "MSSQLWIRE");
        boolean willUpgrade = mssqlTls
                && (requestedEncryption == PreLoginHandshake.ENCRYPT_ON
                        || requestedEncryption == PreLoginHandshake.ENCRYPT_REQUIRED);
        if (!mssqlTls && requestedEncryption == PreLoginHandshake.ENCRYPT_REQUIRED) {
            
            log.warn("mssqlwire: client requires encryption but TLS isn't configured (set WARP_TLS_CERT/WARP_TLS_KEY or WARP_TLS_KEYSTORE)");
            return null;
        }
        byte negotiatedEncryption = willUpgrade
                ? PreLoginHandshake.ENCRYPT_ON
                : PreLoginHandshake.ENCRYPT_NOT_SUPPORTED;
        
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, PreLoginHandshake.buildResponse(negotiatedEncryption));

        if (willUpgrade) {
            
            try {
                SSLContext sslContext = TlsSupport.contextFor(options, "MSSQLWIRE");
                
                TdsTlsChannel tls = new TdsTlsChannel(sslContext, activeSocket, TlsSupport.provider(options, "MSSQLWIRE").settings().clientAuth());
                tls.handshake();
                in = new DataInputStream(tls.inputStream());
                out = tls.outputStream();
            } catch (RuntimeException e) {
                throw new IOException("mssqlwire TLS upgrade failed", e);
            }
        }

        TdsPacket.Message loginReq = packets.readMessage(in);
        if (loginReq.type() != TdsPacketType.LOGIN7) {
            log.warn("mssqlwire: expected LOGIN7 (0x10), got 0x{}", Integer.toHexString(loginReq.type()));
            return null;
        }
        Login7Handler.Credentials creds = Login7Handler.parse(loginReq.payload());
        if (creds.integratedSecurity()) {
            return performNtlmHandshake(in, out, packets, creds);
        }

        if (!authenticate(creds.userName(), creds.password())) {
            log.warn("mssqlwire: login failed for user '{}'", creds.userName());
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(18456, "Login failed for user '" + creds.userName() + "'"));
            return null;
        }

        if (!applyLoginRoute(out, packets, creds.database(), creds.userName())) {
            return null;
        }
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.loginAck(creds.database()));
        return new HandshakeStreams(in, out);
    }

    /**
     * NTLMv2 continuation exchange for a Windows/SSPI login (LOGIN7's {@code fIntSecurity} bit
     * set) -- see {@link com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages}' javadoc for the
     * real wire shape (raw Type-2/Type-3 blobs in standalone {@code TdsPacketType.SSPI} packets,
     * confirmed live against mssql-jdbc's {@code authenticationScheme=NTLM}). The presented
     * password is verified via {@link com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages
     * #verifyNtlmV2Response} against {@link CredentialStore}'s plaintext credential -- the same
     * server-side-plaintext-needed structural reason orawire's O5LOGON and mongowire's SCRAM both
     * already depend on (an NTLMv2 response can only be verified by recomputing it from the real
     * password, never from a stored hash of some other shape).
     */
    private HandshakeStreams performNtlmHandshake(DataInputStream in, OutputStream out, TdsPacket packets,
            Login7Handler.Credentials creds) throws IOException {
        if (!com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages.isType1Negotiate(creds.sspiBlob())) {
            log.warn("mssqlwire: client set fIntSecurity but sent no real NTLM Type-1 message -- "
                    + "Kerberos/SSPI-native Windows auth isn't supported, only NTLM");
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(18456, "Windows authentication is only supported via NTLM"));
            return null;
        }
        byte[] serverChallenge = com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages.randomServerChallenge();
        byte[] type2 = com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages.buildType2Challenge(serverChallenge);
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.sspiToken(type2));

        TdsPacket.Message type3Msg = packets.readMessage(in);
        if (type3Msg.type() != TdsPacketType.SSPI) {
            log.warn("mssqlwire: expected an SSPI (0x11) continuation packet with the client's NTLM "
                    + "Type-3 message, got 0x{}", Integer.toHexString(type3Msg.type()));
            return null;
        }
        com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages.Type3Message type3;
        try {
            type3 = com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages.parseType3(type3Msg.payload());
        } catch (IllegalArgumentException malformed) {
            log.warn("mssqlwire: malformed NTLM Type-3 message: {}", malformed.getMessage());
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(18456, "Login failed: malformed NTLM authenticate message"));
            return null;
        }

        byte[] expectedPassword = credentials.lookupPassword(type3.userName());
        boolean ok = expectedPassword != null
                && com.sayonora.warp.mssqlwire.frontend.auth.NtlmMessages.verifyNtlmV2Response(
                        type3.ntChallengeResponse(), serverChallenge,
                        new String(expectedPassword, java.nio.charset.StandardCharsets.UTF_8),
                        type3.userName(), type3.domain());
        if (auditLog != null) {
            auditLog.record(ok
                    ? com.sayonora.warp.audit.AuditEvent.of(com.sayonora.warp.audit.AuditEvent.Type.DB_LOGIN_SUCCEEDED,
                            type3.userName(), "mssqlwire NTLM login succeeded for user \"" + type3.userName() + "\"")
                    : com.sayonora.warp.audit.AuditEvent.of(com.sayonora.warp.audit.AuditEvent.Type.DB_LOGIN_FAILED,
                            type3.userName(), "mssqlwire NTLM login failed for user \"" + type3.userName() + "\""));
        }
        if (!ok) {
            log.warn("mssqlwire: NTLM login failed for user '{}'", type3.userName());
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(18456, "Login failed for user '" + type3.userName() + "'"));
            return null;
        }
        if (!applyLoginRoute(out, packets, creds.database(), type3.userName())) {
            return null;
        }
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.loginAck(creds.database()));
        return new HandshakeStreams(in, out);
    }

    // "USE <db>" -- pymssql (database=...) and many T-SQL tools send it right after login. The one backend
    // database is fixed by Warp's own configuration, so switching is a no-op that is only acknowledged.
    private static final Pattern IMPLICIT_TRANSACTIONS_SWITCH = Pattern.compile("IMPLICIT_TRANSACTIONS\\s+(ON|OFF)\\b");
    private static final Pattern USE_DATABASE = Pattern.compile(
            "^\\s*use\\s+(?:\\[[^\\]]+\\]|\"[^\"]+\"|\\w+)\\s*;?\\s*$", Pattern.CASE_INSENSITIVE);

    // mssql-jdbc (and other TDS clients) manage a client-driven transaction by sending literal batches rather than
    // relying on a TDS-level transaction descriptor: "IF @@TRANCOUNT > 0 COMMIT TRAN" for Connection#commit(), and
    // "set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN" -- ONE batch -- for setAutoCommit(true), where
    // IMPLICIT_TRANSACTIONS is SQL Server's own "next statement opens a transaction" mode. Warp carries these out on the
    // session's backend connection; Postgres would not understand them.
    // Cheap first look: only a batch containing one of these can be transaction control, and only it is taken apart.
    private static final Pattern TRANSACTION_CONTROL_HINT = Pattern.compile(
            "\\b(?:BEGIN|COMMIT|ROLLBACK|SAVE|IMPLICIT_TRANSACTIONS)\\b|@@TRANCOUNT", Pattern.CASE_INSENSITIVE);

    /** Real gap found live (same audit that found mywire's identical one): the comment this
     * pattern used to justify no-op'ing every match is now out of date -- mssql-jdbc's
     * "IF @@TRANCOUNT &gt; 0 COMMIT/ROLLBACK TRAN" idiom for {@code Connection#commit()}/
     * {@code rollback()}, and its {@code SET IMPLICIT_TRANSACTIONS ON/OFF} for {@code
     * Connection#setAutoCommit(false/true)}, need a REAL backend connection in manual-commit mode
     * to mean anything; with the old per-statement-fresh-connection design there wasn't one, so
     * no-op was the only safe choice. Now that the session's backend connection lease is in place,
     * these can (and must) actually run. */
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
            tranCount = 0;
            pendingBegin = false;
            lease.releaseIfIdle();
        }
        routingExecutor.endTransaction(doCommit);
        if (doCommit != commit) {
            throw com.sayonora.warp.core.RoutingBackendExecutor.rolledBackInsteadOfCommitted();
        }
    }

    private void beginTransaction(String name) {
        if (inTransaction) {
            tranCount++; // nested: starting over would forget the open transaction's savepoints
            return;
        }
        inTransaction = true;
        // under IMPLICIT_TRANSACTIONS the BEGIN TRAN that finds no transaction opens two levels
        tranCount = implicitTransactions ? 2 : 1;
        pendingBegin = true;
        transactionName = name;
        routingExecutor.beginTransaction();
    }

    /** COMMIT TRAN: one level less, and a commit only when it was the last. Without a transaction it does nothing. */
    private void commitTransaction() throws SQLException {
        if (tranCount > 1) {
            tranCount--;
        } else if (inTransaction) {
            endTransaction(true);
        }
    }

    /** Borrows and pins the backend connection for the transaction the client is in (BEGIN TRAN) or implicitly
     * starts (IMPLICIT_TRANSACTIONS ON), at the first statement that needs it -- see {@link #pendingBegin}.
     *
     * @param calledProcedure the procedure {@code sql} was rewritten from (EXEC or a procedure RPC), else
     *      {@code null}. A procedure may write whatever its name looks like. */
    private void ensurePhysicalTransaction(String sql, String calledProcedure) throws SQLException {
        if (!(pendingBegin || implicitTransactions) || lease.inTransaction()) {
            return;
        }
        // warp_invalidate reads like a plain SELECT but belongs to the transaction: it takes effect at COMMIT.
        if (!CacheCommands.isInvalidateCall(sql, SourceDialect.SQL_SERVER)
                && lease.pinReason() == null && !lease.hasSettings()
                && (calledProcedure == null || com.sayonora.warp.core.SessionStatePins.isCatalogProcedure(calledProcedure))
                && com.sayonora.warp.core.SessionStatePins.isReadWithoutSideEffects(SourceDialect.SQL_SERVER, sql)) {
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
            tranCount = 1;
            transactionName = null;
            routingExecutor.beginTransaction();
        }
        pendingBegin = false;
    }

    /** @return true if the batch was transaction control and has been carried out here */
    private boolean handleTransactionControl(String sql) throws SQLException {
        if (!TRANSACTION_CONTROL_HINT.matcher(sql).find()) {
            return false;
        }
        TsqlTransactionBatch batch = TsqlTransactionBatch.analyze(sql);
        switch (batch.kind()) {
            case SAVE -> saveTransaction(batch.name(), batch.onlyInTransaction());
            case BEGIN_AND_SAVE -> {
                if (!inTransaction) {
                    beginTransaction(null);
                    tranCount = 1; // the batch itself commits the second level of IMPLICIT_TRANSACTIONS
                }
                saveTransaction(batch.name(), false);
            }
            case ROLLBACK_NAMED, ROLLBACK_VARIABLE -> rollbackTransaction(batch);
            case ROLLBACK -> rollbackWholeTransaction();
            case COMMIT -> commitTransaction();
            case SEQUENCE -> runSteps(batch.steps());
            case UNSUPPORTED -> throw unsupportedSavepointBatch();
            case MIXED -> throw sqlServerError(50000, "Warp does not run transaction statements together with other "
                    + "statements in one batch; send them separately. Nothing in this batch was run.");
            case OTHER -> {
                return false;
            }
        }
        return true;
    }

    private void rollbackWholeTransaction() throws SQLException {
        if (inTransaction) {
            endTransaction(false);
        }
    }

    /** The statements of a batch made of transaction statements and session options, in order. */
    private void runSteps(List<TsqlTransactionBatch.Step> steps) throws SQLException {
        for (TsqlTransactionBatch.Step step : steps) {
            if (step.condition() != null && !step.condition().holds(tranCount)) {
                continue;
            }
            switch (step.op()) {
                case BEGIN -> beginTransaction(step.name());
                case COMMIT -> commitTransaction();
                case ROLLBACK -> rollbackWholeTransaction();
                // turning the mode off ends no transaction that is already open
                case IMPLICIT_ON -> implicitTransactions = true;
                case IMPLICIT_OFF -> implicitTransactions = false;
                case BLOCK -> runSteps(step.block());
                case OPTION -> {
                }
            }
        }
    }

    private void saveTransaction(String name, boolean onlyInTransaction) throws SQLException {
        if (!inTransaction) {
            if (onlyInTransaction) {
                return;
            }
            if (!implicitTransactions) {
                throw sqlServerError(628, "Cannot issue SAVE TRANSACTION when there is no active transaction.");
            }
        }
        beginPhysicalTransaction(); // the savepoint needs a transaction that really exists
        routingExecutor.savepoint(name, false, transactionConnection(), null);
    }

    /** {@code ROLLBACK TRAN name}: back to the latest savepoint of that name, or the whole transaction if it is the
     * transaction's own name; any other name is an error that changes nothing. */
    private void rollbackTransaction(TsqlTransactionBatch batch) throws SQLException {
        if (!inTransaction) {
            if (batch.onlyInTransaction()) {
                return;
            }
            throw sqlServerError(3903, "The ROLLBACK TRANSACTION request has no corresponding BEGIN TRANSACTION.");
        }
        if (batch.kind() == TsqlTransactionBatch.Kind.ROLLBACK_VARIABLE) {
            if (routingExecutor.hasSavepoints()) {
                throw unsupportedSavepointBatch(); // the variable may name a savepoint or the transaction: no guessing
            }
            endTransaction(false);
        } else if (!routingExecutor.rollbackToSavepoint(batch.name(), transactionConnection(), null)) {
            if (!batch.name().equals(transactionName)) {
                throw sqlServerError(6401, "Cannot roll back " + batch.name()
                        + ". No transaction or savepoint of that name was found.");
            }
            endTransaction(false);
        }
    }

    private static SQLException unsupportedSavepointBatch() {
        return sqlServerError(50000, "Warp runs SAVE TRANSACTION and ROLLBACK TRANSACTION <name> only as a batch of "
                + "their own with a literal name. Nothing in this batch was run.");
    }

    private static SQLException sqlServerError(int number, String message) {
        return new SQLException(message, "HY000", number);
    }

    /** The session's own backend connection if the open transaction holds one, else null. */
    private java.sql.Connection transactionConnection() throws SQLException {
        return lease.inTransaction() ? lease.acquire() : null;
    }

    private void queryLoop(DataInputStream in, OutputStream out, TdsPacket packets) throws IOException {
        while (true) {
            TdsPacket.Message msg = packets.readMessage(in);
            if (msg.resetsConnection()) {
                if (nativeSession != null) {
                    nativeSession.reset(msg.resetKeepsTransaction()); // what the session left on the backend goes now
                }
                sessionSettings.reset();
            }
            switch (msg.type()) {
                case TdsPacketType.SQL_BATCH -> {
                    String sql = SqlBatchReader.readSqlText(msg.payload());
                    long rttStart = System.nanoTime();
                    executeQuery(out, packets, sql);
                    if (sqlMetrics != null) {
                        sqlMetrics.recordRtt(SourceDialect.SQL_SERVER, sql, System.nanoTime() - rttStart);
                    }
                }
                case TdsPacketType.ATTENTION -> {
                    // DONE_ATTN, not DONE_FINAL -- see TdsTokens' javadoc on doneAttnStatus for
                    // why a plain DONE_FINAL here leaves real TDS clients hanging forever.
                    ByteArrayOutputStream body = new ByteArrayOutputStream();
                    TdsTokens.writeDone(body, TdsTokens.doneAttnStatus(), 0, 0);
                    packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
                }
                case TdsPacketType.BULK_LOAD_BCP -> handleBulkLoadPacket(out, packets, msg.payload());
                case TdsPacketType.RPC -> {
                    long rttStart = System.nanoTime();
                    String rpcSql = handleRpc(out, packets, msg.payload());
                    if (sqlMetrics != null && rpcSql != null) {
                        sqlMetrics.recordRtt(SourceDialect.SQL_SERVER, rpcSql, System.nanoTime() - rttStart);
                    }
                }
                default -> {
                    if (msg.payload().length == 0 && msg.type() == 0) {
                        return;
                    }
                    log.warn("mssqlwire: unsupported message type 0x{}", Integer.toHexString(msg.type()));
                    packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                            TdsTokens.errorMessage(50000, "unsupported TDS message type 0x" + Integer.toHexString(msg.type())));
                }
            }
        }
    }

    private void executeQuery(OutputStream out, TdsPacket packets, String sql) throws IOException {
        executeQuery(out, packets, sql, List.of(), false);
    }

    /**
     * {@code EXEC}/{@code EXECUTE proc arg1, arg2, ...} -- Postgres has no {@code EXEC} statement
     * at all, so forwarded untranslated this is a flat syntax error. Confirmed live to be a real,
     * common shape (not just a hypothetical one): mssql-jdbc's own client-side JDBC-escape
     * processing for {@code {call proc(?)}} builds exactly this text ("EXEC proc  ?") as an
     * sp_executesql {@code @stmt} -- so this rewrite, together with {@link #rewriteNamedParams}'s
     * bare-{@code ?} handling above, is what actually makes a real {@code CallableStatement} call
     * work, not just a hand-typed {@code EXEC} batch.
     *
     * <p>Rewritten to {@code SELECT * FROM proc(arg1, arg2, ...)} -- Postgres's own way to invoke
     * a {@code FUNCTION} and get its result rows back (see {@code
     * MssqlStoredProcedureCallIntegrationTest} for why this assumes an equivalently-named,
     * equivalently-positioned Postgres FUNCTION already exists; a bare {@code PROCEDURE} with no
     * return value still executes correctly through this same rewrite, just yields an empty
     * result set). Scope, deliberately narrow: only plain positional arguments are recognized --
     * SQL Server's {@code @name = value} named-argument form is left untouched (and still fails
     * exactly as before this fix) rather than guessed at.
     *
     * @return the rewritten SQL, or {@code null} if {@code sql} isn't an EXEC call at all.
     */
    private static final Pattern EXEC_CALL = Pattern.compile(
            "(?is)^\\s*EXEC(?:UTE)?\\s+([A-Za-z_][\\w.$#]*)\\s*(.*?)\\s*;?\\s*$");

    private static String rewriteExecCallToFunctionCall(String sql) {
        if (sql == null) {
            return null;
        }
        Matcher m = EXEC_CALL.matcher(sql);
        if (!m.matches()) {
            return null;
        }
        String procName = m.group(1);
        String args = m.group(2);
        // A "--" comment at the end of the call must not swallow the closing parenthesis.
        return "SELECT * FROM " + procName + "(" + args + (args.contains("--") ? "\n)" : ")");
    }

    /** {@code viaRpc} controls only the final DONE token's flavor (DONEPROC vs DONE) -- see
     * TdsTokens#writeDoneProc's javadoc for why an RPC (sp_executesql) response needs it. */
    private void executeQuery(OutputStream out, TdsPacket packets, String sql, List<Object> bindParams,
            boolean viaRpc) throws IOException {
        executeQuery(out, packets, sql, bindParams, viaRpc, null);
    }

    /** @param prepareHandleToReturn non-null only for {@code sp_prepexec} -- the handle its own
     *      {@code @handle OUTPUT} parameter names, written as a RETURNVALUE token ahead of the
     *      real query result in the SAME response message (a real client reads one continuous
     *      token stream per RPC call; a separate TDS message here would set the End-Of-Message
     *      flag after just the handle, telling the client the whole response was already done). */
    // {@code SET FMTONLY ON <select> [SET FMTONLY OFF]} -- SQL Server's legacy "describe the
    // result set's columns without actually running the query" mechanism, predating
    // sp_describe_first_result_set. Found live: SQLServerBulkCopy sends exactly this (wrapped in a
    // literal sp_executesql call, see BARE_SP_EXECUTESQL below) to learn its destination table's
    // real column shape before it ever gets to the actual BCP wire protocol -- without handling it,
    // bulk copy can't even start ("Unable to retrieve column metadata", the SELECT passed straight
    // through to Postgres, which has no FMTONLY concept and chokes on the literal T-SQL syntax).
    // Real SQL Server semantics: FMTONLY is a session-level setting that persists until explicitly
    // turned off (or, set in dynamic SQL like this probe, until that returns). This pattern serves native
    // mode and only covers a query in the SAME batch; in translated mode TsqlSetBatch reads the statement and
    // TsqlSessionSettings keeps the setting.
    private static final Pattern FMTONLY_ON = Pattern.compile(
            "(?is)^\\s*SET\\s+FMTONLY\\s+ON\\s+(.*?)\\s*(?:;\\s*SET\\s+FMTONLY\\s+OFF\\s*;?)?\\s*$");

    // SQLServerBulkCopy's own literal-call shape for sp_executesql -- confirmed live: it sends
    // {@code sp_executesql N'<stmt>'} as plain SQL_BATCH text, with NO leading EXEC/EXECUTE keyword
    // (unlike {@link #EXEC_CALL}'s shape), so neither that rewrite nor DialectTranslationStage's
    // normal handling ever sees this as a call at all -- it falls straight through as literal T-SQL
    // and fails against Postgres ("syntax error at or near sp_executesql"). Only the single-N'...'-
    // literal-argument shape is unwrapped (real doubled-quote escaping inside the literal is
    // honored); sp_executesql's OWN parameter-list/bind-value arguments (its 2nd/3rd+ args, used
    // for a real parameterized call) are a materially different, RPC-shaped case already handled
    // by {@code RpcRequestReader}'s isExecSql path -- not this literal-SQL_BATCH shape at all.
    private static final Pattern BARE_SP_EXECUTESQL = Pattern.compile(
            "(?is)^\\s*sp_executesql\\s+N?'((?:[^']|'')*)'\\s*;?\\s*$");

    private static String unwrapBareSpExecuteSql(String sql) {
        Matcher m = BARE_SP_EXECUTESQL.matcher(sql);
        return m.matches() ? m.group(1).replace("''", "'") : sql;
    }

    // SQLServerBulkCopy's own second real metadata-discovery query (after the FMTONLY probe
    // above), confirmed live: an exact, fixed shape asking sys.columns for each destination
    // column's collation and computed-ness. Real SQL Server's sys.columns has no direct Postgres
    // analog outside the optional, not-always-installed pg_sqlserver emulation extension (see
    // MssqlPgEmulationSessionInitializer's own javadoc on that being best-effort) -- rather than
    // require that extension just for BCP to work, this recognizes the ONE exact query shape a
    // real client sends and answers it directly from information_schema.columns, matching real
    // driver behavior for the common case this project can actually verify: an ordinary table with
    // no exotic per-column COLLATE clause and no computed columns. A real collation-aware or
    // computed-column BCP target is a narrower case left unhandled (NULL collation, is_computed
    // always false) rather than guessed at.
    private static final Pattern BCP_SYS_COLUMNS_PROBE = Pattern.compile(
            "(?is)^\\s*select\\s+collation_name\\s*,\\s*is_computed\\s+from\\s+sys\\.columns\\s+"
                    + "where\\s+object_id\\s*=\\s*OBJECT_ID\\('([^']+)'\\)\\s+order\\s+by\\s+column_id\\s+ASC\\s*$");

    // Real BCP's own trigger, sent as plain SQL_BATCH text just like INSERT/CREATE TABLE (not RPC)
    // -- confirmed live via SQLServerBulkCopy: "INSERT BULK <table> ([col] TYPE [, ...])". Only the
    // table name is captured here; the authoritative column list/types arrive again, properly
    // wire-encoded, in the COLMETADATA-shaped header of the BULK_LOAD_BCP packet(s) that follow --
    // see #handleBulkLoadPacket.
    private static final Pattern INSERT_BULK = Pattern.compile(
            "(?is)^\\s*INSERT\\s+BULK\\s+([A-Za-z_][\\w.$#\\[\\]]*)\\s*\\(.*\\)\\s*$");

    private static String rewriteBcpSysColumnsProbe(String sql) {
        Matcher m = BCP_SYS_COLUMNS_PROBE.matcher(sql);
        if (!m.matches()) {
            return sql;
        }
        return "SELECT NULL AS collation_name, false AS is_computed FROM information_schema.columns "
                + "WHERE table_name = '" + m.group(1).replace("'", "''") + "' ORDER BY ordinal_position ASC";
    }

    private static String stripBrackets(String identifier) {
        return identifier.replace("[", "").replace("]", "");
    }

    /**
     * Real BCP data ({@code TdsPacketType.BULK_LOAD_BCP}), decoded by {@link
     * com.sayonora.warp.mssqlwire.frontend.BcpDataReader} -- see its own javadoc for the wire
     * shape. Each decoded row is inserted as a real, ordinary parameterized {@code INSERT}
     * through this session's normal {@link #executeQuery} path (same dialect-translation/routing
     * pipeline every other statement uses), one statement per row rather than a true batched/COPY
     * write -- correctness over raw bulk-load throughput for a first working implementation; a
     * genuinely large BCP load would be materially slower here than real SQL Server's own bulk
     * path, a real, disclosed limitation rather than a silent one.
     */
    private void handleBulkLoadPacket(OutputStream out, TdsPacket packets, byte[] payload) throws IOException {
        String table = pendingBulkLoadTable;
        pendingBulkLoadTable = null;
        com.sayonora.warp.mssqlwire.frontend.BcpDataReader.BcpResult bcp;
        try {
            bcp = com.sayonora.warp.mssqlwire.frontend.BcpDataReader.read(payload);
        } catch (IOException e) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "could not decode BCP data: " + e.getMessage()));
            return;
        }
        if (table == null) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "BCP data packet with no preceding INSERT BULK statement"));
            return;
        }
        String columnList = String.join(", ", bcp.columns().stream().map(c -> "[" + c.name() + "]").toList());
        String placeholders = String.join(", ", bcp.columns().stream().map(c -> "?").toList());
        String insertSql = "INSERT INTO " + table + " (" + columnList + ") VALUES (" + placeholders + ")";
        int rowsInserted = 0;
        try {
            try {
                if (!onNativeBackend()) {
                    ensurePhysicalTransaction(insertSql, null);
                }
                for (List<Object> row : bcp.rows()) {
                    Statement statement = route.apply(
                            Statement.of(SourceDialect.SQL_SERVER, insertSql, row, accessContext));
                    pipeline.execute(pinDualPortTarget(statement));
                    rowsInserted++;
                }
            } catch (SQLException | RuntimeException e) {
                if (onNativeBackend()) {
                    nativeSession.after(insertSql, com.sayonora.warp.core.NativeBackendSession.Ran.FAILED, e);
                }
                throw e;
            } finally {
                lease.releaseIfIdle();
            }
            if (onNativeBackend()) {
                nativeSession.after(insertSql, com.sayonora.warp.core.NativeBackendSession.Ran.STATEMENT);
            }
        } catch (SQLException e) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(SqlStateErrorMapper.SQL_SERVER_DEFAULT,
                            "BCP bulk load into '" + table + "' failed after " + rowsInserted + " row(s): "
                                    + (e.getMessage() == null ? "backend error" : e.getMessage())));
            closeIfTransactionLost();
            return;
        }
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        TdsTokens.writeDone(body, TdsTokens.doneFinalStatus(), 0, rowsInserted);
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
    }

    private void executeQuery(OutputStream out, TdsPacket packets, String sql, List<Object> bindParams,
            boolean viaRpc, Integer prepareHandleToReturn) throws IOException {
        executeQuery(out, packets, sql, bindParams, viaRpc, prepareHandleToReturn, null);
    }

    /** @param calledProcedure the procedure {@code sql} invokes when it was built from a named RPC call
     *      and so no longer says it is one; otherwise {@code null} */
    private void executeQuery(OutputStream out, TdsPacket packets, String sql, List<Object> bindParams,
            boolean viaRpc, Integer prepareHandleToReturn, String calledProcedure) throws IOException {
        boolean dynamicSql = viaRpc || BARE_SP_EXECUTESQL.matcher(sql).matches();
        sql = rewriteBcpSysColumnsProbe(unwrapBareSpExecuteSql(sql));
        Matcher insertBulk = INSERT_BULK.matcher(sql);
        // Under SET ROWCOUNT or SET FMTONLY ON it falls through, and is refused like any other write.
        if (insertBulk.matches() && !sessionSettings.inEffect()) {
            // A real client DOES wait for a response to INSERT BULK itself (confirmed live: no
            // response here hangs both sides -- this server waiting to read the next packet, the
            // client waiting for an ack of this one) before sending the actual
            // BULK_LOAD_BCP data packet(s) -- see #handleBulkLoadPacket. A plain DONE (same shape
            // as any other successful zero-row batch) is what a real client expects.
            pendingBulkLoadTable = stripBrackets(insertBulk.group(1));
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            TdsTokens.writeDone(body, TdsTokens.doneFinalStatus(), 0, 0);
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
            return;
        }
        boolean mayControlTransaction = false;
        Boolean modeBefore = null; // IMPLICIT_TRANSACTIONS as it was, if this batch switches it ahead of statements
        boolean hadTransaction = inTransaction;
        long rowLimit = 0;
        if (options.mssqlwireNativeBackend()) {
            Matcher fmtOnly = FMTONLY_ON.matcher(sql);
            if (fmtOnly.matches()) {
                // Metadata-only: wrap the real query so the backend never returns any rows (no separate
                // "describe without executing" primitive exists over a plain JDBC PreparedStatement/
                // ResultSetMetaData path here), while still getting the query's real column shape back --
                // exactly what FMTONLY ON is for.
                sql = "SELECT * FROM (" + fmtOnly.group(1) + ") AS warp_fmtonly_probe WHERE 1 = 0";
            }
            try {
                if (handleNativeTransactionBatch(sql, bindParams)) {
                    ByteArrayOutputStream body = new ByteArrayOutputStream();
                    if (viaRpc) {
                        TdsTokens.writeDoneProc(body, TdsTokens.doneFinalStatus(), 0, 0);
                    } else {
                        TdsTokens.writeDone(body, TdsTokens.doneFinalStatus(), 0, 0);
                    }
                    packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
                    return;
                }
            } catch (SQLException e) {
                packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(
                        SqlStateErrorMapper.toSqlServerError(e.getSQLState()),
                        e.getMessage() == null ? "backend error" : e.getMessage()));
                closeIfTransactionLost();
                return;
            }
        } else {
            // A T-SQL SET means nothing to the translated backend: drop the settings Warp may ignore, apply the
            // ones it can to what is left (under SET ROWCOUNT / FMTONLY ON of this or an earlier batch), or refuse
            // the batch. In native mode SET is real and reaches the SQL Server backend untouched.
            TsqlSessionSettings.Admission admission =
                    sessionSettings.admit(TsqlSetBatch.analyze(sql), dynamicSql, calledProcedure);
            TsqlSetBatch set = admission.batch();
            rowLimit = admission.rowLimit();
            if (set.kind() == TsqlSetBatch.Kind.REFUSE) {
                failedStatementLog.record(SourceDialect.SQL_SERVER, sql,
                        FailedStatementLog.FailureType.UNTRANSLATABLE, null, null, set.refusal());
                packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(50000, set.refusal()));
                return;
            }
            if (set.implicitTransactions() != null) {
                modeBefore = set.kind() == TsqlSetBatch.Kind.RUN ? implicitTransactions : null;
                implicitTransactions = set.implicitTransactions();
            }
            if (set.kind() == TsqlSetBatch.Kind.SETTINGS_ONLY) {
                writeAcknowledgement(out, packets);
                return;
            }
            sql = set.sql();
            bindParams = set.remainingBinds(bindParams);
            // In a RUN or DESCRIBE batch no transaction statement is left; words in a literal or comment are not one.
            mayControlTransaction = set.kind() == TsqlSetBatch.Kind.NOT_SET
                    || set.kind() == TsqlSetBatch.Kind.TRANSACTION || set.kind() == TsqlSetBatch.Kind.SEQUENCE;
            // EXEC warp_invalidate is answered by Warp itself, as written.
            String execRewrite = CacheCommands.isInvalidateCall(sql, SourceDialect.SQL_SERVER)
                    ? null : rewriteExecCallToFunctionCall(sql);
            if (execRewrite != null) {
                Matcher exec = EXEC_CALL.matcher(sql);
                calledProcedure = exec.matches() ? exec.group(1) : calledProcedure;
                sql = execRewrite;
            }
            try {
                if (mayControlTransaction && handleTransactionControl(sql)) {
                    writeAcknowledgement(out, packets);
                    return;
                }
            } catch (SQLException e) {
                // a vendor code is already SQL Server's own (Warp raised it); the Postgres driver never sets one
                int number = e.getErrorCode() > 0 ? e.getErrorCode() : SqlStateErrorMapper.SQL_SERVER_DEFAULT;
                packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                        TdsTokens.errorMessage(number, e.getMessage() == null ? "backend error" : e.getMessage()));
                return;
            }
        }
        // USE <db> re-resolves the connect-time route (a strict-mode rejection is error 4060 and leaves the
        // current route unchanged). Outside native mode it is then only acknowledged; in native mode it
        // still falls through and runs against the real backend.
        if (USE_DATABASE.matcher(sql).matches()) {
            if (backendRegistry != null) {
                com.sayonora.warp.core.ConnectionRoute next = backendRegistry.connectionRouter().resolve(
                        com.sayonora.warp.core.ConnectionRouter.PROTO_SQLSERVER, databaseOfUse(sql), loginUser);
                if (next.isRejected()) {
                    packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(4060,
                            "Cannot open database \"" + next.requestedName() + "\" requested by the login. "
                                    + "The login failed."));
                    return;
                }
                route = next;
            }
        }
        if (!options.mssqlwireNativeBackend() && USE_DATABASE.matcher(sql).matches()) {
            writeAcknowledgement(out, packets);
            return;
        }

        Statement statement = route.apply(Statement.of(SourceDialect.SQL_SERVER, sql, bindParams, accessContext));
        if (calledProcedure != null) {
            // Rewritten to a SELECT above: tell the result cache it is still a procedure call.
            statement = statement.withCacheDirective(CacheDirective.forProcedureCall(calledProcedure));
        }
        try {
            ExecutionResult result;
            try {
                if (options.mssqlwireNativeBackend()) {
                    // No pin: leave targetBackend unset and let RouterStage resolve it like any
                    // other statement. Any configured WARP_ROUTER_*/WARP_TABLE_SHARDS rule can
                    // route this statement to ANY registered backend of ANY dialect (including a
                    // Postgres one -- correctly translated by DialectTranslationStage, since that
                    // stage keys off the RESOLVED target's own dialect, not this protocol's usual
                    // one). When no rule matches, RouterStage.resolveUnambiguousDefault() falls
                    // back to the sole registered SQL_SERVER-dialect backend if exactly one exists
                    // -- "mssql-native", registered by Main.java only when
                    // WARP_MSSQLWIRE_BACKEND=sqlserver is set -- which is exactly today's single-
                    // target behavior, just reached generically instead of via a hardcoded pin.
                    // Register a SECOND SQL Server target via WARP_BACKENDS and that fallback stops
                    // being unambiguous, requiring an explicit rule -- the whole point of this.
                    // DialectTranslationStage no-ops once resolved to a same-dialect target, so the
                    // client's real T-SQL still reaches a real SQL Server backend untouched, same as
                    // before. FirewallStage/QosControlStage/CacheStage still run unmodified -- none
                    // of them inspect dialect at all. RoutingBackendExecutor.execute() resolves any
                    // non-default named target via its own executeOnFreshConnection path -- a pooled
                    // connection via BackendTarget#open() and a plain JdbcBackendExecutor(Connection)
                    // with NO NativeRlsSessionInitializer, unlike this session's own terminalExecutor
                    // (bound to MssqlPgEmulationSessionInitializer, Postgres-only `SET db_emulation =
                    // 'sqlserver'` setup a real SQL Server backend has no use for and would reject).
                    //
                    // EXCEPT for dual-port mode's own native listener (see ServerOptions#
                    // mssqlwireNativeViaDualPort's own javadoc): there, this same ambiguous
                    // fallback would ALSO match the TRANSLATED listener's own statements once BOTH
                    // are registered at once (a real bug, found live) -- so that one case pins
                    // targetBackend explicitly to its own reserved dual-port name instead of
                    // relying on the fallback at all.
                    result = executeNative(pinDualPortTarget(statement), sql, calledProcedure, !viaRpc);
                } else {
                    // The connection comes from this session's lease (bound to terminalExecutor): borrowed by
                    // the executor at the moment the statement really needs the backend, kept while the
                    // session is pinned (open transaction, session state), otherwise returned to the pool right
                    // after -- see SessionConnectionLease.
                    ensurePhysicalTransaction(sql, calledProcedure);
                    String pinReason = com.sayonora.warp.core.SessionStatePins.sessionStateReason(SourceDialect.SQL_SERVER, sql);
                    if (pinReason != null) {
                        lease.pinSessionState(pinReason);
                    }
                    try {
                        if (lease.multiplexing() && IDENTITY_QUERY.matcher(sql).matches()) {
                            result = ExecutionResult.ofQuery(
                                    List.of(new com.sayonora.warp.core.ColumnInfo("", java.sql.Types.BIGINT,
                                            19, 0, 20, true, "int8")),
                                    List.of(java.util.Collections.singletonList(
                                            lastIdentity == 0 ? null : (Object) Long.valueOf(lastIdentity))));
                        } else {
                            result = pipeline.execute(statement);
                            if (result.generatedKey() != 0) {
                                lastIdentity = result.generatedKey();
                            }
                        }
                    } finally {
                        lease.releaseIfIdle();
                    }
                }
            } catch (UntranslatableQueryException e) {
                restoreModeIfNothingRan(modeBefore, hadTransaction, e);
                failedStatementLog.record(SourceDialect.SQL_SERVER, sql,
                        FailedStatementLog.FailureType.UNTRANSLATABLE, null, null, e.getMessage());
                packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                        TdsTokens.errorMessage(SqlStateErrorMapper.SQL_SERVER_DEFAULT,
                                e.getMessage() == null ? "statement could not be translated" : e.getMessage()));
                return;
            }

            ByteArrayOutputStream body = new ByteArrayOutputStream();
            if (prepareHandleToReturn != null) {
                TdsTokens.writeReturnValueInt(body, 1, prepareHandleToReturn);
            }
            if (result.isQuery()) {
                List<List<Object>> rows = TsqlSessionSettings.firstRows(result.rows(), rowLimit);
                TdsTokens.writeColMetaData(body, result.columns());
                for (List<Object> row : rows) {
                    TdsTokens.writeRow(body, row, result.columns());
                }
                writeFinalDone(body, viaRpc, TdsTokens.curCmdSelect(), rows.size());
            } else {

                writeFinalDone(body, viaRpc, TdsTokens.curCmdFor(sql), result.updateCount());
            }
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
        } catch (SQLException e) {
            restoreModeIfNothingRan(modeBefore, hadTransaction, e);
            int nativeError = SqlStateErrorMapper.toSqlServerError(e.getSQLState());
            failedStatementLog.record(SourceDialect.SQL_SERVER, sql,
                    FailedStatementLog.FailureType.BACKEND_ERROR, e.getSQLState(), nativeError, e.getMessage());
            // The client sees real SQL Server error text ("Invalid object name 'x'.", etc.) when
            // a dialect-native template exists for this SQLSTATE -- the audit log line above
            // still records Postgres's own raw message.
            String clientMessage = e.getMessage() == null ? "backend error"
                    : DialectErrorMessages.render(SourceDialect.SQL_SERVER, e.getSQLState(), e.getMessage());
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(nativeError, clientMessage));
            closeIfTransactionLost();
        }
    }

    /** Dual-port mode's native listener names its own backend instead of relying on the router's fallback. */
    private Statement pinDualPortTarget(Statement statement) {
        return options.mssqlwireNativeBackend() && options.mssqlwireNativeViaDualPort()
                ? statement.withRouting(statement.workloadClass(), BackendRegistry.MSSQL_NATIVE_DUAL_PORT_NAME)
                : statement;
    }

    /** Native mode: a batch of transaction control and nothing else. On the session's own backend it goes there as
     * written; a session routed elsewhere has its transaction tracked here, as in translated mode. */
    private boolean handleNativeTransactionBatch(String sql, List<Object> bindParams) throws SQLException {
        com.sayonora.warp.core.NativeBackendSession.Ran transaction =
                bindParams.isEmpty() ? MssqlNativeTransactions.transactionBatch(sql) : null;
        if (transaction == null) {
            return false;
        }
        if (!onNativeBackend()) {
            return handleTransactionControl(sql);
        }
        if (MssqlNativeTransactions.setsIsolationLevel(sql)) {
            nativeSession.keepForSession("SET TRANSACTION ISOLATION LEVEL");
        }
        nativeSession.runAsWritten(sql, transaction);
        return true;
    }

    /** @param ownBatch the client sent {@code sql} as a SQL batch, not as an RPC */
    private ExecutionResult executeNative(Statement statement, String sql, String calledProcedure, boolean ownBatch)
            throws SQLException {
        if (!onNativeBackend()) {
            ensurePhysicalTransaction(sql, calledProcedure);
            return pipeline.execute(statement);
        }
        nativeSession.before(sql, ownBatch);
        if (MssqlNativeTransactions.setsIsolationLevel(sql)) {
            nativeSession.keepForSession("SET TRANSACTION ISOLATION LEVEL");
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

    // SQLSTATE classes of a statement turned away before it did anything: syntax and access (Warp's firewall and access
    // control among them), untranslatable, and Warp's own rate and pool limits.
    private static final Set<String> NOTHING_RAN = Set.of("0A", "42", "53", "57");

    /** A batch that is turned away runs nothing, and that includes the {@code SET IMPLICIT_TRANSACTIONS} ahead of the
     * statements: left switched, it would hold the client's later statements in a transaction it knows nothing of. */
    private void restoreModeIfNothingRan(Boolean modeBefore, boolean hadTransaction, SQLException failure) {
        String state = failure.getSQLState();
        if (modeBefore == null || state == null || state.length() < 2 || !NOTHING_RAN.contains(state.substring(0, 2))) {
            return;
        }
        implicitTransactions = modeBefore;
        if (!hadTransaction && inTransaction) {
            try {
                endTransaction(false); // opened for this batch alone
            } catch (SQLException e) {
                log.warn("mssqlwire: rolling back after a refused batch: {}", e.getMessage());
            }
        }
    }

    /** Success for a batch with nothing to send to a backend. */
    private static void writeAcknowledgement(OutputStream out, TdsPacket packets) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        TdsTokens.writeDone(body, TdsTokens.doneFinalStatus(), 0, 0);
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
    }

    private static void writeFinalDone(ByteArrayOutputStream body, boolean viaRpc, int curCmd, long rowCount) {
        if (viaRpc) {
            TdsTokens.writeDoneProc(body, TdsTokens.doneCountStatus(), curCmd, rowCount);
        } else {
            TdsTokens.writeDone(body, TdsTokens.doneCountStatus(), curCmd, rowCount);
        }
    }

    // sp_executesql, sp_prepare, sp_execute, and sp_unprepare are the four RPC shapes actually
    // covering real parameterized-query traffic (JDBC PreparedStatement, .NET SqlCommand with
    // parameters, most ORMs) -- sp_executesql for a statement's first few executions, then a real
    // client (mssql-jdbc confirmed live) switches to sp_prepare (once) + sp_execute (every
    // execution after) + sp_unprepare (on close), the server-side statement-caching path.
    // sp_prepexec/sp_cursor*/arbitrary stored-procedure calls are still refused with a clean
    // error rather than attempted -- a driver that probes one of those first sees an error, not
    // the silent hang the old blanket RPC rejection risked for anything that assumed *some* RPC
    // response would come back. Proc IDs are the standard MS-TDS special-stored-procedure numbers
    // (2.2.6.6), not arbitrary constants.
    private static final int SP_EXECUTESQL_PROC_ID = 10;
    private static final int SP_PREPARE_PROC_ID = 11;
    private static final int SP_EXECUTE_PROC_ID = 12;
    private static final int SP_PREPEXEC_PROC_ID = 13;
    private static final int SP_UNPREPARE_PROC_ID = 15;

    // Confirmed live: mssql-jdbc's own client-side JDBC-escape processing for {@code
    // {call proc(?)}} (via CallableStatement) builds an sp_executesql @stmt whose text is
    // literally "EXEC proc  ?" -- a bare ODBC-style '?' marker, not an @P0-style named
    // placeholder -- alongside the real bound value as an ordinary unnamed RPC parameter. A bare
    // '?' is also matched here (see rewriteNamedParams's own handling of it) so this one real
    // client shape resolves correctly, not just the @P0/@name shapes.
    private static final Pattern NAMED_PARAM_PLACEHOLDER = Pattern.compile("@[A-Za-z_][A-Za-z0-9_]*|\\?");
    // Confirmed live against a real client (mssql-jdbc): the RPC parameters carrying the actual
    // bound values are sent UNNAMED (name field empty) -- only @stmt/@params carry real content,
    // and the @P0/@P1/... placeholders in @stmt are matched to bound values purely positionally,
    // in declaration order. This is why rewriteNamedParams below resolves a "@P<n>" placeholder by
    // numeric index first and only falls back to name matching for a driver that DOES set names.
    private static final Pattern POSITIONAL_PLACEHOLDER = Pattern.compile("(?i)^@P(\\d+)$");

    /** Returns the executed SQL text for RTT metrics, or {@code null} if nothing was executed
     * (decode failure / unsupported RPC / bad shape -- an error was already written to the
     * client in every such case). */
    private String handleRpc(OutputStream out, TdsPacket packets, byte[] payload) throws IOException {
        RpcRequestReader.RpcRequest request;
        try {
            request = RpcRequestReader.read(payload);
        } catch (IOException e) {
            log.warn("mssqlwire: could not decode RPC request: {}", e.getMessage());
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "could not decode RPC request: " + e.getMessage()));
            return null;
        }
        boolean isExecSql = request.procId() == SP_EXECUTESQL_PROC_ID
                || "sp_executesql".equalsIgnoreCase(request.procName());
        boolean isPrepare = request.procId() == SP_PREPARE_PROC_ID || "sp_prepare".equalsIgnoreCase(request.procName());
        boolean isExecute = request.procId() == SP_EXECUTE_PROC_ID || "sp_execute".equalsIgnoreCase(request.procName());
        boolean isPrepExec = request.procId() == SP_PREPEXEC_PROC_ID || "sp_prepexec".equalsIgnoreCase(request.procName());
        boolean isUnprepare = request.procId() == SP_UNPREPARE_PROC_ID || "sp_unprepare".equalsIgnoreCase(request.procName());
        if (isPrepare) {
            return handleSpPrepare(out, packets, request);
        }
        if (isExecute) {
            return handleSpExecute(out, packets, request);
        }
        if (isPrepExec) {
            return handleSpPrepExec(out, packets, request);
        }
        if (isUnprepare) {
            return handleSpUnprepare(out, packets, request);
        }
        if (!isExecSql) {
            if (request.procName() != null && !request.procName().isBlank()) {
                return handleUserDefinedProcCall(out, packets, request);
            }
            log.warn("mssqlwire: RPC call to proc #{} not supported -- only sp_executesql/sp_prepare/"
                    + "sp_execute/sp_prepexec/sp_unprepare/a named stored procedure are", request.procId());
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "only sp_executesql/sp_prepare/sp_execute/sp_prepexec/"
                            + "sp_unprepare/a named stored procedure call are supported (not a numeric "
                            + "system proc id)"));
            return null;
        }
        // @params is optional in real T-SQL sp_executesql syntax: mssql-jdbc omits it (sending
        // @stmt as the sole RPC parameter) for a PreparedStatement with zero bind ('?') params,
        // observed on the 2nd+ execution of the same statement object -- confirmed live. A bare
        // single-parameter call is therefore a valid, zero-bound-value sp_executesql, not an error.
        if (request.params().isEmpty() || !(request.params().get(0).value() instanceof String sql)) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "sp_executesql call missing a string @stmt parameter"));
            return null;
        }
        List<RpcRequestReader.RpcParam> boundParams = request.params().size() >= 2
                ? request.params().subList(2, request.params().size())
                : List.of();
        List<Object> orderedBinds = new java.util.ArrayList<>();
        String jdbcSql;
        try {
            jdbcSql = rewriteNamedParams(sql, boundParams, orderedBinds);
        } catch (IOException e) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(50000, e.getMessage()));
            return null;
        }
        executeQuery(out, packets, jdbcSql, orderedBinds, true);
        return jdbcSql;
    }

    /**
     * A real, user-defined stored-procedure call ({@code {call myproc(?, ?)}}/{@code EXEC
     * myproc @p1, @p2} -- confirmed live via mssql-jdbc's {@code CallableStatement}: this arrives
     * as an ordinary RPC with {@code procName} set to the real procedure name and its arguments as
     * plain, unnamed, positional params, the exact same shape {@code sp_execute}'s bound params
     * already use). Previously refused outright with a clean error -- a real, common gap: any app
     * that calls its own stored procedures (not just ad-hoc parameterized SQL) got a hard failure
     * for every one of those calls.
     *
     * <p>Scope, deliberately narrow: this assumes the Postgres backend already has an
     * equivalently-named, equivalently-positioned {@code FUNCTION} (not a bare {@code PROCEDURE}
     * -- {@code SELECT * FROM name(...)} is what actually returns a result set for the common
     * "procedure that returns rows" case a real app relies on; a true void {@code PROCEDURE} with
     * no return value still executes correctly via this same call shape, just yields an empty
     * result set instead of a real error). OUT/INOUT parameters are NOT supported (there is no
     * data-dictionary lookup here the way {@code OracleProcedureCatalog} gives orawire's PL/SQL
     * path real parameter directions) -- every argument is sent as a plain IN value; a mismatch
     * (the real proc expects more args than an OUT parameter's caller sends actual values for)
     * surfaces as an ordinary backend SQL error, not silently wrong results.
     */
    private String handleUserDefinedProcCall(OutputStream out, TdsPacket packets, RpcRequestReader.RpcRequest request)
            throws IOException {
        String procName = request.procName();
        List<RpcRequestReader.RpcParam> params = request.params();
        StringBuilder sql = new StringBuilder("SELECT * FROM ").append(procName).append('(');
        List<Object> orderedBinds = new java.util.ArrayList<>(params.size());
        for (int i = 0; i < params.size(); i++) {
            if (i > 0) {
                sql.append(", ");
            }
            sql.append('?');
            orderedBinds.add(params.get(i).value());
        }
        sql.append(')');
        String jdbcSql = sql.toString();
        executeQuery(out, packets, jdbcSql, orderedBinds, true, null, procName);
        return jdbcSql;
    }

    /** {@code sp_prepare(@handle OUTPUT, @params, @stmt)} -- real SQL Server doesn't execute
     * anything at this step, it just hands back a handle the client uses in every later
     * {@code sp_execute} call for the same statement. Nothing here reaches a real backend either;
     * this only ever stores {@code @stmt}'s text against a new handle and returns it. */
    private String handleSpPrepare(OutputStream out, TdsPacket packets, RpcRequestReader.RpcRequest request)
            throws IOException {
        if (request.params().size() < 3 || !(request.params().get(2).value() instanceof String sql)) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "sp_prepare call missing a string @stmt parameter"));
            return null;
        }
        int handle = nextPreparedHandle.getAndIncrement();
        preparedRpcStatements.put(handle, sql);
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        TdsTokens.writeReturnValueInt(body, 1, handle);
        TdsTokens.writeDoneProc(body, TdsTokens.doneFinalStatus(), 0, 0);
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
        return null; // Nothing executed against any backend -- no RTT sample to attribute.
    }

    /** {@code sp_execute(@handle, @P0, @P1, ...)} -- the handle names a statement this same
     * session's {@code sp_prepare} already stored; the rest is identical to
     * {@code sp_executesql}'s own bind-and-execute path, just against that remembered SQL text
     * instead of a freshly-supplied one. */
    private String handleSpExecute(OutputStream out, TdsPacket packets, RpcRequestReader.RpcRequest request)
            throws IOException {
        if (request.params().isEmpty() || !(request.params().get(0).value() instanceof Number handleValue)) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "sp_execute call missing an integer @handle parameter"));
            return null;
        }
        int handle = handleValue.intValue();
        String sql = preparedRpcStatements.get(handle);
        if (sql == null) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "sp_execute: no prepared statement for handle " + handle
                            + " (never sp_prepare'd on this connection, or already sp_unprepare'd)"));
            return null;
        }
        List<RpcRequestReader.RpcParam> boundParams = request.params().subList(1, request.params().size());
        List<Object> orderedBinds = new java.util.ArrayList<>();
        String jdbcSql;
        try {
            jdbcSql = rewriteNamedParams(sql, boundParams, orderedBinds);
        } catch (IOException e) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(50000, e.getMessage()));
            return null;
        }
        executeQuery(out, packets, jdbcSql, orderedBinds, true);
        return jdbcSql;
    }

    /** {@code sp_prepexec(@handle OUTPUT, @params, @stmt, @P0, @P1, ...)} -- confirmed live as
     * the actual shape mssql-jdbc sends (not the separate {@code sp_prepare}+{@code sp_execute}
     * pair {@link #handleSpPrepare}/{@link #handleSpExecute} also support, for whichever client
     * DOES split them): prepare AND execute in the same round trip, remembering {@code @stmt}
     * under a new handle for any LATER {@code sp_execute} call the same statement reuses. */
    private String handleSpPrepExec(OutputStream out, TdsPacket packets, RpcRequestReader.RpcRequest request)
            throws IOException {
        if (request.params().size() < 3 || !(request.params().get(2).value() instanceof String sql)) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT,
                    TdsTokens.errorMessage(50000, "sp_prepexec call missing a string @stmt parameter"));
            return null;
        }
        int handle = nextPreparedHandle.getAndIncrement();
        preparedRpcStatements.put(handle, sql);
        List<RpcRequestReader.RpcParam> boundParams = request.params().subList(3, request.params().size());
        List<Object> orderedBinds = new java.util.ArrayList<>();
        String jdbcSql;
        try {
            jdbcSql = rewriteNamedParams(sql, boundParams, orderedBinds);
        } catch (IOException e) {
            packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, TdsTokens.errorMessage(50000, e.getMessage()));
            return null;
        }
        executeQuery(out, packets, jdbcSql, orderedBinds, true, handle);
        return jdbcSql;
    }

    /** {@code sp_unprepare(@handle)} -- releases a handle {@code sp_prepare} returned. A real
     * client calls this once it closes the {@code PreparedStatement} object; a handle that's
     * never explicitly unprepared just stays in {@link #preparedRpcStatements} for the rest of
     * the connection's lifetime, same as a real SQL Server session's own prepared-statement
     * cache would until the connection closes. */
    private String handleSpUnprepare(OutputStream out, TdsPacket packets, RpcRequestReader.RpcRequest request)
            throws IOException {
        if (!request.params().isEmpty() && request.params().get(0).value() instanceof Number handleValue) {
            preparedRpcStatements.remove(handleValue.intValue());
        }
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        TdsTokens.writeDoneProc(body, TdsTokens.doneFinalStatus(), 0, 0);
        packets.writeMessage(out, TdsPacketType.TABULAR_RESULT, body.toByteArray());
        return null;
    }

    /** Rewrites {@code @P0}/{@code @name}-style placeholders in {@code sql} to JDBC {@code ?}.
     * Every real client observed (mssql-jdbc, confirmed live) sends the actual bound-value RPC
     * parameters unnamed and matches them to {@code @stmt}'s placeholders purely by position/
     * declaration order -- so a {@code @P<n>} placeholder resolves directly to
     * {@code boundParams.get(n)} first. Falls back to matching by name for a driver that DOES set
     * names (the TDS spec allows it even though the one real client tested here doesn't use it).
     * A placeholder that resolves neither way is refused rather than guessed at, same "refuse over
     * silently wrong" convention as RouterStage/ScatterGatherAggregateMerge. */
    private static String rewriteNamedParams(String sql, List<RpcRequestReader.RpcParam> boundParams,
            List<Object> orderedBinds) throws IOException {
        Matcher matcher = NAMED_PARAM_PLACEHOLDER.matcher(sql);
        StringBuilder rewritten = new StringBuilder();
        int last = 0;
        int nextBarePlaceholder = 0;
        while (matcher.find()) {
            String name = matcher.group();
            RpcRequestReader.RpcParam match;
            if ("?".equals(name)) {
                if (nextBarePlaceholder >= boundParams.size()) {
                    throw new IOException("sp_executesql: more '?' placeholders than bound values sent");
                }
                match = boundParams.get(nextBarePlaceholder++);
            } else {
                match = resolveBoundParam(name, boundParams);
                if (match == null) {
                    throw new IOException("sp_executesql: no bound value found for placeholder " + name);
                }
            }
            rewritten.append(sql, last, matcher.start());
            rewritten.append('?');
            orderedBinds.add(match.value());
            last = matcher.end();
        }
        rewritten.append(sql, last, sql.length());
        return rewritten.toString();
    }

    private static RpcRequestReader.RpcParam resolveBoundParam(String placeholderName,
            List<RpcRequestReader.RpcParam> boundParams) {
        Matcher positional = POSITIONAL_PLACEHOLDER.matcher(placeholderName);
        if (positional.matches()) {
            int index = Integer.parseInt(positional.group(1));
            if (index >= 0 && index < boundParams.size()) {
                return boundParams.get(index);
            }
        }
        for (RpcRequestReader.RpcParam p : boundParams) {
            if (placeholderName.equalsIgnoreCase(p.name())) {
                return p;
            }
        }
        return null;
    }
}
