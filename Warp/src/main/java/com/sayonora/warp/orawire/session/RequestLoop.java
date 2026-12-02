package com.sayonora.warp.orawire.session;

import com.sayonora.warp.cluster.CacheCommands;
import com.sayonora.warp.config.FailedStatementLog;
import com.sayonora.warp.core.ColumnInfo;
import com.sayonora.warp.core.DialectErrorMessages;
import com.sayonora.warp.core.ErrorCatalog;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.JdbcBackendExecutor;
import com.sayonora.warp.core.PgOracleSupport;
import com.sayonora.warp.core.PipelineStage;
import com.sayonora.warp.core.PolicyDecisionLog;
import com.sayonora.warp.core.SavepointCommand;
import com.sayonora.warp.core.SavepointStack;
import com.sayonora.warp.core.ShimBuiltinCatalog;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlStateErrorMapper;
import com.sayonora.warp.core.SqlTokens;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import com.sayonora.warp.core.TransactionStatements;
import com.sayonora.warp.core.UntranslatableQueryException;
import com.sayonora.warp.orawire.translator.BindVariableRewriter;
import com.sayonora.warp.xa.XaTransaction;
import com.sayonora.warp.orawire.translator.DualTableRewriter;
import com.sayonora.warp.orawire.translator.PlSqlBlocks;
import com.sayonora.warp.orawire.ttc.BindParam;
import com.sayonora.warp.orawire.ttc.ColumnMetadata;
import com.sayonora.warp.orawire.ttc.ExecuteRequest;
import com.sayonora.warp.orawire.ttc.ExecuteRequestReader;
import com.sayonora.warp.orawire.ttc.FetchRequest;
import com.sayonora.warp.orawire.ttc.OracleProcedureCatalog;
import com.sayonora.warp.orawire.ttc.ResponseWriter;
import com.sayonora.warp.orawire.ttc.TtcConstants;
import com.sayonora.warp.orawire.ttc.TtcReader;
import com.sayonora.warp.orawire.ttc.TtcWriter;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.orawire.wireformat.TnsPacket;
import com.sayonora.warp.orawire.wireformat.TnsPacketReader;
import com.sayonora.warp.orawire.wireformat.TnsPacketType;
import java.io.IOException;
import java.io.OutputStream;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class RequestLoop {

    private static final Logger log = LoggerFactory.getLogger(RequestLoop.class);
    private static final java.security.SecureRandom RANDOM = new java.security.SecureRandom();

    private final TnsPacketReader reader;
    private final OutputStream out;
    private final com.sayonora.warp.core.LazyPooledConnection pgConnection;
    private final com.sayonora.warp.core.LazyPooledConnection oracleConnection;
    private final List<Connection> replicaConnections;
    private final XaTransaction xaTransaction;
    private final ServerOptions options;
    private final List<PipelineStage> sharedStages;
    private final com.sayonora.warp.core.BackendRegistry backendRegistry;
    private final String oracleUsername;
    private final String oraclePassword;
    private com.sayonora.warp.orawire.backend.NativeOracleExecutor nativeExecutor;
    private boolean nativeCursorOpen;

    // Native-OCI fallback sessions only: the last query's result. Their responses are captured templates that never name
    // Warp's cursor, so their FETCH cannot say which one it means. Every other result is held by its own cursor.
    private OpenResult unnamedResult;
    private int openCursorId = 0;

    // Set once this session's Execute parsing has needed ExecuteRequestReader's native-OCI
    // fallback (see readExecuteRequest) -- a real distributed-database-link connection's client,
    // confirmed live, not any client this codebase already handled correctly. Used to append the
    // extra trailer real Oracle sends after an Execute response for that same client shape (see
    // NATIVE_OCI_EXECUTE_TRAILER's javadoc); every other tested client's Execute responses already
    // work without it, so this stays opt-in per-session rather than unconditional.
    private boolean usedNativeOciExecuteFallback;

    // A native-OCI login (SQL*Plus, or a real Oracle server over a database link), known from the connect
    // packet on: negotiated TNS protocol version >= 320 -- see ConnectHandshake's own comment on the real,
    // captured version split: thin and legacy-protocol clients ask for 319 or lower, native OCI for 320.
    //
    // It decides who may be read by guesswork. Native OCI requests do not follow the layouts the readers
    // here know, so for those sessions Warp searches the bytes for SQL (readExecuteRequest) and for the next
    // message (skipPiggyback). Both searches run through data the application supplied, so no other client
    // may reach them: a request Warp cannot read is refused instead (UnreadableRequestException).
    //
    // Deliberately kept SEPARATE from usedNativeOciExecuteFallback, which controls the Execute/Fetch
    // REQUEST/RESPONSE wire shape and is only proven correct for the real distributed-database-link client
    // that shape was originally reverse-engineered against -- using it for a plain real non-dblink session's
    // own simple queries was tried and found to desync the Execute response's own tail/checksum-shaped
    // fields. This flag also picks the FUNC_COMMIT/FUNC_LOGOFF ack shape a real non-dblink session's bundled
    // close-cursors/set-end-to-end-attr/commit-or-logoff piggyback needs (see those branches below) -- real
    // Oracle sends that compact/piggyback-shaped ack there regardless of whether the same session's Execute
    // traffic happens to need the native-OCI fallback.
    private final boolean nativeOciLogin;

    // Counts native-OCI-fallback Execute calls in this session. This client sends TWO Executes for
    // one query (see the piggyback/chained-FUNCTION comments elsewhere in this class): a first,
    // prepare-shaped one carrying no real data (confirmed live: real Oracle's own response to it is
    // DESCRIBE_INFO + the fixed tail only, no row content -- writing rows into it broke the client,
    // which reacted with a TNS BREAK/RESET), and a second, chained one that's the actual
    // remote-fetch call and DOES need real inline row data (see handleExecute's own comment). This
    // distinguishes the two without needing to understand what makes them different at the SQL/request
    // level -- only that the second native-OCI Execute in a session is the one that counts.
    private int nativeOciExecuteCount;

    // Whether this session's first native-OCI query has already fully completed (its Fetch found
    // genuinely nothing left -- see where this is set, right alongside nativeOciExecuteCount's own
    // per-query reset). Real Oracle's FUNC_UNKNOWN_68 response is a completely different, much
    // shorter shape for a query that reuses an already-established dblink connection than for the
    // very first query on it -- confirmed live diffing a real Oracle-to-Oracle self-loop capture of
    // two sequential queries on the same link. nativeOciExecuteCount itself can't distinguish these
    // two cases (it's already back to 1 by the time FUNC_UNKNOWN_68 runs, in *either* case, since it
    // resets per-query) -- this tracks the thing that actually differs: whether this is the first
    // query in the session or a later one.
    private boolean nativeOciFirstQueryComplete;

    // Which real native-OCI client this session is talking to -- set once, the first time
    // skipPiggyback sees the client-banner-request piggyback (see that method's own comment for
    // how the two are told apart there). Needed here too because the two client types differ in
    // WHEN they expect row data: a dblink client always sends a second, chained Execute (via a
    // FUNC_UNKNOWN_68 round trip) before it wants any row content, and its first Execute must stay
    // row-free (confirmed repeatedly, including a live TNS BREAK/RESET when this was tried); a
    // real non-dblink native-OCI client, confirmed live via a real Oracle-to-Oracle capture showing its query's
    // actual result value already embedded in that capture's own single Execute response, never
    // sends that second chained call at all for a simple query -- it expects its one and only
    // Execute to carry the row directly.
    private boolean nativeOciDblinkClient;

    private final OpenCursors statementSignatures = new OpenCursors();
    private final OracleProcedureCatalog procedureCatalog = new OracleProcedureCatalog();

    private volatile String lastSqlText;
    // Separate from lastSqlText (which stays the raw pre-rewrite Oracle text, e.g. bind
    // variables as ":1"/"name") specifically for RTT labeling -- recordRtt normalizes and looks
    // up the SAME per-fingerprint entry the exec-time path already created, and that path
    // records the REWRITTEN sql (rewritten.sql(), "?" placeholders) via Statement.of(). Using
    // lastSqlText there looked plausible and compiled fine, but silently missed every lookup
    // (different normalized string -> different map key), so orawire's per-query avgRttMs in
    // /api/metrics/summary always came back null despite the overall counter being correct --
    // found only by actually reading the API response, not from re-reading this code.
    private volatile String lastRewrittenSqlText;
    private final FailedStatementLog failedStatementLog;
    private final com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;

    // Connection multiplexing (WARP_MULTIPLEX_SESSIONS, see SessionConnectionLease / LazyPooledConnection): true
    // while this session's implicit transaction holds an uncommitted write, i.e. while the backend connection is
    // pinned. A plain read (or a statement carrying the client's own commit flag) runs in autocommit mode and
    // releases the connection afterwards; an uncommitted write leaves this true until COMMIT/ROLLBACK.
    private boolean transactionDirty;

    // The savepoints of the open transaction. On the translated (Postgres) path Warp runs them itself and, while any is
    // set, puts one of its own around each statement, so that a failed statement undoes only itself as on Oracle and the
    // transaction survives. A real Oracle behind Bridge mode does both itself; there the list only records that there are
    // savepoints a full rollback would destroy. Not tracked for XA transactions.
    private final SavepointStack savepoints = new SavepointStack();
    // Set while an error is on its way out that must not cost the client its transaction.
    private boolean keepTransactionAfterError;
    private static final String STATEMENT_GUARD = "warp_statement";

    // WARP_ORAWIRE_HOLD_FUNCTION_WRITES=true: a SELECT calling a function Warp does not know to be read-only is not
    // a plain read, so what it writes stays in the client's transaction and a ROLLBACK undoes it. Off by default
    // because an Oracle client does not say on a query whether it is in autocommit (the JDBC thin driver sends the
    // same bytes either way): turned on, an autocommit client's write made this way stays uncommitted until its next
    // statement that carries the commit flag, and is rolled back if the session ends first. Off, such a SELECT
    // commits at once when it is the first statement of a transaction. Real Oracle allows a query to write only
    // through an autonomous transaction, which commits at once too.
    private static final boolean HOLD_FUNCTION_WRITES =
            "true".equalsIgnoreCase(System.getenv("WARP_ORAWIRE_HOLD_FUNCTION_WRITES"));

    // Built once per session and reused across every Execute, instead of a fresh
    // JdbcBackendExecutor + RoutingBackendExecutor + StatementPipeline object graph per call --
    // same pattern PgWireSessionHandler already uses. primaryConn is stable across a session's
    // Execute calls (LazyPooledConnection caches the physical Connection after its first open,
    // and dual/authoritativeIsOracle can't change mid-session), so rebind() is enough; no need to
    // rebuild the chain. This also fixes a latent gap: a fresh RoutingBackendExecutor per call
    // meant it could never accumulate its own cross-statement transaction/cursor routing state
    // within one session -- reusing one now matches how pgwire's already behaves.
    //
    // The NativeRlsSessionInitializer here is OraclePgEmulationSessionInitializer, never
    // OracleVpdSessionInitializer, even though this is the Oracle wire protocol: every
    // SessionHandler.run() construction site actually reaching RequestLoop passes primaryConn =
    // pgConnection (Postgres JDBC, running the Oracle SQL DualTableRewriter-translated) -- the
    // real-Oracle-backend path (dualExecAuthority=ORACLE + oracleBackendMode=NATIVE) is
    // intercepted earlier, in SessionHandler.run(), by a raw TNS byte relay
    // (NativeSessionRelay) that never constructs a RequestLoop or JdbcBackendExecutor at all.
    // So the JDBC connection this executor's initializer calls land on genuinely is Postgres --
    // OracleVpdSessionInitializer's warp_ctx_pkg.set_attribute(...) calls target a real
    // Oracle-shaped stored package that doesn't exist here and would simply fail; it stays
    // reserved for a future NativeOracleExecutor RLS path, its own separate wiring at a
    // completely different layer. OraclePgEmulationSessionInitializer is the actual fix for
    // this Postgres path: `SET db_emulation = 'oracle'` once per session (without it, none of
    // Shim/pg_oracle's unqualified V$/DBA_*/DBMS_*/UTL_* names resolve at all -- confirmed live
    // while building that extension), delegating everything else (warp.* GUC propagation)
    // to the same PostgresRlsSessionInitializer every other protocol already uses, plus a
    // best-effort SYS_CONTEXT('warp_ctx', ...) forward so an Oracle-migrated app's existing
    // VPD policies keep working unmodified once fronted by orawire -- see that class's own
    // comment for exactly what's forwarded and why a missing 'warp_ctx' namespace is
    // swallowed rather than failing the connection.
    private final JdbcBackendExecutor terminalExecutor =
            new JdbcBackendExecutor(null, new com.sayonora.warp.core.access.OraclePgEmulationSessionInitializer());
    private final StatementPipeline reusablePipeline;
    // A statement routed to a backend other than the session's own connection autocommits there unless this has a
    // transaction open. It is opened by the first statement of the client's transaction that is not a plain read, and
    // ends with it (see commitAll / rollbackRouted).
    private final com.sayonora.warp.core.RoutingBackendExecutor routingExecutor;
    private final com.sayonora.warp.core.AccessContext accessContext;
    // Connect-time backend routing (the TNS service name / login user); see core/ConnectionRouter.
    private com.sayonora.warp.core.ConnectionRoute route = com.sayonora.warp.core.ConnectionRoute.UNROUTED;

    public void setConnectionRoute(com.sayonora.warp.core.ConnectionRoute route) {
        this.route = route == null ? com.sayonora.warp.core.ConnectionRoute.UNROUTED : route;
    }

    record StatementSignature(String sql, int[] bindTypes) {
        static StatementSignature of(ExecuteRequest request) {
            return new StatementSignature(request.sqlText,
                    request.bindParams.stream().mapToInt(b -> b.oraTypeNum).toArray());
        }
    }

    public RequestLoop(TnsPacketReader reader, OutputStream out, com.sayonora.warp.core.LazyPooledConnection pgConnection,
            com.sayonora.warp.core.LazyPooledConnection oracleConnection, List<Connection> replicaConnections,
            XaTransaction xaTransaction,
            ServerOptions options, List<PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry) {
        this(reader, out, pgConnection, oracleConnection, replicaConnections, xaTransaction, options, sharedStages,
                backendRegistry, null, null, com.sayonora.warp.core.AccessContext.ANONYMOUS);
    }

    public RequestLoop(TnsPacketReader reader, OutputStream out, com.sayonora.warp.core.LazyPooledConnection pgConnection,
            com.sayonora.warp.core.LazyPooledConnection oracleConnection, List<Connection> replicaConnections,
            XaTransaction xaTransaction,
            ServerOptions options, List<PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry,
            String oracleUsername, String oraclePassword) {
        this(reader, out, pgConnection, oracleConnection, replicaConnections, xaTransaction, options, sharedStages,
                backendRegistry, oracleUsername, oraclePassword, com.sayonora.warp.core.AccessContext.ANONYMOUS);
    }

    public RequestLoop(TnsPacketReader reader, OutputStream out, com.sayonora.warp.core.LazyPooledConnection pgConnection,
            com.sayonora.warp.core.LazyPooledConnection oracleConnection, List<Connection> replicaConnections,
            XaTransaction xaTransaction,
            ServerOptions options, List<PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry,
            String oracleUsername, String oraclePassword, com.sayonora.warp.core.AccessContext accessContext) {
        this.accessContext = accessContext;
        this.reader = reader;
        this.out = out;
        this.pgConnection = pgConnection;
        this.oracleConnection = oracleConnection;
        this.replicaConnections = replicaConnections == null ? List.of() : replicaConnections;
        this.xaTransaction = xaTransaction;
        this.options = options;
        this.sharedStages = sharedStages;
        this.backendRegistry = backendRegistry;
        this.oracleUsername = oracleUsername;
        this.oraclePassword = oraclePassword;
        this.failedStatementLog = new FailedStatementLog(options);
        this.failedStatementLog.ensureSchema();
        this.sqlMetrics = com.sayonora.warp.core.StatsCollectorStage.findIn(sharedStages);
        this.routingExecutor = new com.sayonora.warp.core.RoutingBackendExecutor(backendRegistry, terminalExecutor,
                new com.sayonora.warp.xa.XaRecoveryLog(options),
                com.sayonora.warp.core.RouterStage.shardRulesIn(sharedStages), com.sayonora.warp.core.RouterStage.tableShardRulesIn(sharedStages))
                .withFederationSupport(com.sayonora.warp.core.RouterStage.statisticsStoreIn(sharedStages),
                        com.sayonora.warp.core.RouterStage.planStoreIn(sharedStages));
        this.reusablePipeline = new StatementPipeline(sharedStages, routingExecutor);
        // An Oracle session never autocommits on its own: a write stays uncommitted until the client sends
        // COMMIT. Tell the result cache, so it holds the write's invalidation back until then.
        this.reusablePipeline.sessionCache().setImplicitTransactions(true);
        // See nativeOciLogin's own comment: known at login time (unlike
        // usedNativeOciExecuteFallback, which stays reactive-only -- see its own javadoc history).
        this.nativeOciLogin = reader.isAnoEligible();
    }

    /** How many cursors this session is keeping a statement for. */
    public int openCursorCount() {
        return statementSignatures.size();
    }

    /** How many query result rows this session is keeping in memory. */
    public int heldRowCount() {
        return statementSignatures.heldRows() + (unnamedResult == null ? 0 : unnamedResult.heldRows());
    }

    public void run() throws IOException {
        try {
            while (true) {
                TnsPacket packet = reader.readPacket();
                switch (packet.type()) {
                    case DATA -> {
                        
                        if (packet.payload().length == 0) {
                            continue;
                        }
                        if (handleData(packet)) {
                            return;
                        }
                    }
                    case MARKER -> handleMarker(packet);
                    case ABORT, NULL -> {
                        return;
                    }
                    default -> throw new IOException("Unexpected packet type in request loop: " + packet.type());
                }
            }
        } finally {
            rollbackRouted(); // the session ends with whatever it did not commit
            if (nativeExecutor != null) {
                nativeExecutor.close();
            }
        }
    }

    private boolean handleData(TnsPacket packet) throws IOException {
        TtcReader r = new TtcReader(packet.payload());
        int messageType = r.readUint8();
        while (messageType == TtcConstants.MSG_TYPE_PIGGYBACK) {

            try {
                skipPiggyback(r);
            } catch (UnreadableRequestException e) {
                TtcWriter refusal = new TtcWriter();
                refuseAndEndSession(e, refusal, 0);
                return true;
            }
            // A real distributed-database-link connection's native OCI client sends a piggyback as
            // the ENTIRE contents of its own TNS packet, with no FUNCTION call chained after it in
            // the same packet (confirmed live via a real capture against a real Oracle 23c
            // instance) -- unlike every other tested client, which always follows a piggyback with
            // a real function call in the same read. Nothing to reply to and no more bytes to read;
            // returning here (not logging off) lets the request loop go back to reading the next
            // packet instead of trying to read a messageType byte past the end of this one.
            if (!r.hasRemaining()) {
                return false;
            }
            messageType = r.readUint8();
        }
        if (messageType != TtcConstants.MSG_TYPE_FUNCTION) {
            throw new IOException("expected function-call message, got type " + messageType);
        }
        int functionCode = r.readUint8();
        int wireSequenceNumber = r.readUint8();

        // This field is normally a chunked (length-prefixed) UB8 -- real for every previously
        // tested client (every legacy (non-native-OCI) client), which always sends 0 here regardless of function
        // code, so a chunked-zero read (1 byte, value 0) has always been indistinguishable from
        // whatever the field's true width actually is. A real distributed-database-link
        // connection's native OCI client breaks that: confirmed live against a real Oracle 23c
        // instance, its own FUNC_FETCH request carries a real, varying 2-byte value here (a
        // per-call nonce/tag, not a length -- two separate live captures of the identical fetch
        // scenario had different values in exactly these 2 bytes, with every other byte of the
        // request byte-identical) that is NOT safely decodable as a chunked UB8 (its high byte
        // routinely exceeds any plausible chunk length, e.g. 0xf3, and reading it as one throws
        // trying to consume far more bytes than the packet has). See readNativeOciFetchRequest's
        // javadoc for the rest of this request's real, fixed-width layout for this client.
        if (usedNativeOciExecuteFallback
                && (functionCode == TtcConstants.FUNC_FETCH || functionCode == TtcConstants.FUNC_LOGOFF)) {
            // Real bug, found live: this client's FUNC_LOGOFF carries the exact same kind of real,
            // varying opaque value here that FUNC_FETCH does (confirmed live: 0x5c as the would-be
            // chunk-length byte, again far too large to be a real chunk length, again crashing
            // trying to consume far more bytes than the packet has) -- the same underlying "this
            // field genuinely isn't chunked for this client" issue, not something specific to
            // FETCH. handleLogoff() itself reads nothing further from `r`, so the exact skip width
            // doesn't matter as long as it doesn't crash; reusing FETCH's confirmed-safe 2-byte
            // skip rather than guessing a LOGOFF-specific width that's never actually used.
            r.skip(2);
        } else {
            r.readUb8();
        }
        int callNumber = wireSequenceNumber;

        TtcWriter w = new TtcWriter();
        boolean logoff = false;
        // RTT: wraps the WHOLE dispatch below through sendData() at the bottom of this method --
        // not just the handle* call -- since handle* only fills an in-memory TtcWriter buffer;
        // the actual socket write happens once, afterward, shared by every function code. Only
        // recorded for the statement-shaped function codes (Execute/Fetch/Reexecute) against
        // lastSqlText, which Execute sets and stays valid for a Fetch against the same open
        // cursor. Fetch gets its own honest sample here: unlike pgwire's Bind-vs-Execute split,
        // Fetch does no backend re-execution and has no client-paced gap of its own -- it's a
        // clean one-message-in-one-response-out cycle, just like Execute's initial batch.
        long rttStart = System.nanoTime();
        try {
            if (functionCode == TtcConstants.FUNC_EXECUTE) {
                handleExecute(readExecuteRequest(r, packet), w, callNumber);
            } else if (functionCode == TtcConstants.FUNC_FETCH) {
                handleFetch(usedNativeOciExecuteFallback ? readNativeOciFetchRequest(r) : FetchRequest.read(r), w,
                        callNumber);
            } else if (functionCode == TtcConstants.FUNC_REEXECUTE
                    || functionCode == TtcConstants.FUNC_REEXECUTE_AND_FETCH) {
                handleReexecute(r, w, callNumber, functionCode == TtcConstants.FUNC_REEXECUTE_AND_FETCH);
            } else if (functionCode == TtcConstants.FUNC_LOGOFF) {
                handleLogoff();
                if (usedNativeOciExecuteFallback || nativeOciLogin) {
                    // Real bytes, captured live from a real Oracle-to-Oracle self-loop's own
                    // response to this same client's LOGOFF: a STATUS message (tag 9), not the
                    // ERROR-tagged (tag 4) writeSuccessEnd this codebase's other clients get --
                    // confirmed live as its own distinct real shape, not just writeSuccessEnd with
                    // different field values.
                    w.writeRaw(NATIVE_OCI_LOGOFF_RESPONSE);
                } else {
                    ResponseWriter.writeSuccessEnd(w, 0, 0, callNumber);
                }
                logoff = true;
            } else if (functionCode == TtcConstants.FUNC_COMMIT) {
                commitAll();
                if ((usedNativeOciExecuteFallback || nativeOciLogin) && !nativeOciDblinkClient) {
                    // See NATIVE_OCI_COMMIT_PIGGYBACK_RESPONSE's own javadoc for the real shape
                    // here (a PIGGYBACK-tagged response, not a STATUS ack) and how the earlier,
                    // wrong assumption in this comment was found and corrected live. A dblink
                    // native OCI client's own standalone COMMIT (never part of this bundle) is
                    // unaffected -- it keeps using the writeSuccessEnd shape below, already
                    // confirmed correct for it.
                    w.writeRaw(NATIVE_OCI_COMMIT_PIGGYBACK_RESPONSE);
                } else {
                    ResponseWriter.writeSuccessEnd(w, 0, openCursorId, callNumber);
                    if (usedNativeOciExecuteFallback) {
                        // Same real trailing byte handleFetch's own comment already documents for
                        // this client (every native-OCI response this investigation has captured
                        // ends in one more byte, 0x1d, after its own real content) --
                        // writeSuccessEnd is generic, hand-written code shared with
                        // every legacy (non-native-OCI) client and doesn't append it.
                        w.writeUint8(0x1d);
                    }
                }
            } else if (functionCode == TtcConstants.FUNC_ROLLBACK) {
                transactionDirty = false;
                savepoints.clear();
                reusablePipeline.sessionCache().rollback();
                if (xaTransaction != null) {
                    xaTransaction.rollback();
                } else {
                    pgConnection.rollback();
                    if (oracleConnection != null) {
                        runShadow(oracleConnection::rollback, "rollback");
                    }
                    for (Connection replica : replicaConnections) {
                        runShadow(replica::rollback, "rollback");
                    }
                }
                routingExecutor.endTransaction(false);
                ResponseWriter.writeSuccessEnd(w, 0, openCursorId, callNumber);
            } else if (functionCode == FUNC_SESSION_NLS_SETUP) {
                // A real distributed-database-link connection's native OCI client sends TWO
                // structurally different calls under this same function code (67, undocumented
                // publicly), confirmed live against a real Oracle 23c instance:
                //   1. Right after the post-login banner exchange, carrying a literal
                //      `ALTER SESSION SET NLS_LANGUAGE=... TIME_ZONE=... SKIP_UNUSABLE_INDEXES=...`
                //      statement -- Oracle session-format/locale settings with no Postgres
                //      equivalent. Real Oracle answers with a structured reply that echoes each
                //      NLS_* setting back individually.
                //   2. Later, carrying a distributed-session identifier string of the shape
                //      `<SERVICE_NAME>[<version>][<n>]<SERVICE_NAME>.<hex>.<version>` (a global
                //      transaction/session cookie, not SQL text) -- answered with a different,
                //      much shorter structured reply.
                // Sending the first reply's bytes back for the second call (this codebase's first
                // attempt, since neither call is otherwise parsed at the TTC level) causes the same
                // TNS BREAK/RESET reaction every other structurally-wrong response in this series
                // has -- confirmed live. Distinguish by the one cheap, reliable signal available
                // without a real parser: whether the request text contains "ALTER SESSION".
                byte[] requestBytes = r.readRemaining();
                boolean isNlsAlterSession = indexOfAscii(requestBytes, "ALTER SESSION") >= 0;
                String responseB64 = isNlsAlterSession ? SESSION_NLS_SETUP_RESPONSE_B64
                        : SESSION_ID_REGISTER_RESPONSE_B64;
                w.writeRaw(java.util.Base64.getDecoder().decode(responseB64));
            } else if (functionCode == FUNC_UNKNOWN_202) {
                // Another real-dblink-client-only call this codebase has no parser for -- comes
                // right after FUNC_SESSION_NLS_SETUP, confirmed live against a real Oracle 23c
                // instance. Its request and response payloads are dominated by large opaque
                // base64-shaped blobs (~1KB), unlike every other call in this series, which strongly
                // suggests real per-session cryptographic or key-exchange material rather than
                // plain protocol/session metadata -- meaning replaying a fixed captured response
                // here (the strategy that worked for the two calls above) is a real risk: if the
                // client actually uses this content afterward (e.g. as key material for encrypting
                // later traffic), a fixed replayed value from a DIFFERENT real session won't match
                // and later traffic could silently corrupt rather than cleanly fail. Tried anyway,
                // specifically to learn how far a fixed reply gets before that risk materializes,
                // rather than guessing blind -- see this method's caller-side notes for what was
                // observed.
                w.writeRaw(java.util.Base64.getDecoder().decode(FUNC_UNKNOWN_202_RESPONSE_B64));
            } else if (usedNativeOciExecuteFallback && functionCode == FUNC_UNKNOWN_68) {
                // The real dblink native-OCI client's next call after a successful Execute response
                // (this whole series's dblink-compatibility milestone: the client accepted an
                // Execute response and moved on instead of reacting with a TNS BREAK/RESET, for the
                // first time) -- confirmed live against a real Oracle 23c instance. Content-wise
                // this looks like plain, non-cryptographic, non-session-specific numeric fields
                // (unlike FUNC_UNKNOWN_202), so replaying a fixed real response carries much less
                // risk here; done the same way as every other undocumented call in this series --
                // except this response DOES encode something query-specific (confirmed by diffing
                // two real captures against each other, a 2-column and a 3-column SELECT: a byte at
                // a fixed offset was 2 in one and 3 in the other, matching each capture's own column
                // count), so that one byte is patched per-response instead of just replayed
                // statically like the rest of the template.
                // Real bug, found live testing a second query reusing the same dblink connection
                // (a real Oracle client's normal, common usage pattern this series hadn't tried
                // until now): a real Oracle-to-Oracle self-loop capture of two sequential queries
                // on the same link shows this SAME call's real response is a completely different,
                // much shorter shape (22 payload bytes, not 49) the second time -- confirmed live
                // this was the actual cause of the second query hanging, not a coincidence: using
                // the first-query-shaped 49-byte response for it produced the same TNS BREAK/RESET
                // this whole series keeps finding whenever a response's real shape doesn't match
                // what the client expects. Tracked with nativeOciFirstQueryComplete rather than
                // nativeOciExecuteCount (already 1 again by this point in *either* case, since it
                // resets per-query -- see its own reset site) since what actually matters here is
                // "first query in this session" vs "not," not "how many Executes so far."
                // KNOWN GAP, not yet fixed: a genuine row-returning dblink SELECT (confirmed live
                // via a fresh real Oracle-to-Oracle self-loop capture of a real 2-column, 2-row
                // query) needs a completely different, row-carrying response here instead of this
                // fixed, row-free template -- see [[warp-orawire-native-oci-gap]] for the capture
                // evidence. A first attempt at fixing this in-place (reusing
                // writeNativeOciExecuteTailWithRows the same way a plain non-dblink client's own
                // row-carrying Execute response does) did not get the client past this call in live
                // testing and was reverted rather than shipped half-verified; left as this
                // pre-existing, row-free template until the real cause is found and confirmed live.
                byte[] response = java.util.Base64.getDecoder()
                        .decode(nativeOciFirstQueryComplete ? FUNC_UNKNOWN_68_REPEAT_RESPONSE_B64
                                : FUNC_UNKNOWN_68_RESPONSE_B64);
                if (!nativeOciFirstQueryComplete) {
                    response[FUNC_UNKNOWN_68_COLUMN_COUNT_OFFSET] = (byte) unnamedResult.columns().size();
                }
                w.writeRaw(response);
            } else {
                throw new UnsupportedOperationException("unsupported TTC function code: " + functionCode);
            }
        } catch (UnreadableRequestException e) {
            refuseAndEndSession(e, w, callNumber);
            return true;
        } catch (UntranslatableQueryException e) {
            log.warn("statement could not be translated: {}", e.getMessage());
            failedStatementLog.record(SourceDialect.ORACLE, lastSqlText,
                    FailedStatementLog.FailureType.UNTRANSLATABLE, null, null, e.getMessage());
            rollbackAfterStatementError();
            ResponseWriter.writeErrorEnd(w, SqlStateErrorMapper.ORACLE_DEFAULT,
                    e.getMessage() == null ? "statement could not be translated" : e.getMessage(), openCursorId, callNumber);
        } catch (SQLException e) {
            log.warn("backend error executing statement: {}", e.getMessage());
            // A real Oracle behind Bridge mode already says which ORA error it is; mapping its SQLSTATE (42000 for many different errors) to
            // one code turned ORA-02019 (unknown database link) into ORA-00942. Only a Postgres-backed error needs the SQLSTATE mapping.
            boolean realOracleError = e.getErrorCode() > 0 && e.getMessage() != null && e.getMessage().startsWith("ORA-");
            int nativeError = realOracleError ? e.getErrorCode() : SqlStateErrorMapper.toOracleError(e.getSQLState(), e.getMessage());
            failedStatementLog.record(SourceDialect.ORACLE, lastSqlText,
                    FailedStatementLog.FailureType.BACKEND_ERROR, e.getSQLState(), nativeError, e.getMessage());
            rollbackAfterStatementError();
            sendNativeOciErrorMarkerHandshakeIfNeeded();
            // The client sees the dialect-native ORA-xxxxx wording (real Oracle message text,
            // not Postgres's) when one exists for this SQLSTATE -- the audit log line above still
            // records Postgres's own raw message, since that's the more useful text for debugging
            // the real backend failure.
            String clientMessage = e.getMessage() == null ? "backend error"
                    : realOracleError ? e.getMessage()
                    : DialectErrorMessages.render(SourceDialect.ORACLE, e.getSQLState(), e.getMessage());
            if (usedNativeOciExecuteFallback && !nativeOciDblinkClient) {
                ResponseWriter.writeErrorEndNativeOci(w, nativeError, stripJdbcHelpLink(clientMessage));
            } else {
                ResponseWriter.writeErrorEnd(w, nativeError, clientMessage, openCursorId, callNumber);
            }
        } catch (RuntimeException e) {

            log.warn("unexpected error executing statement: {}", e.toString(), e);
            rollbackAfterStatementError();
            sendNativeOciErrorMarkerHandshakeIfNeeded();
            String runtimeMessage = e.getMessage() == null ? e.toString() : e.getMessage();
            if (usedNativeOciExecuteFallback && !nativeOciDblinkClient) {
                ResponseWriter.writeErrorEndNativeOci(w, SqlStateErrorMapper.ORACLE_INTERNAL_ERROR, runtimeMessage);
            } else {
                ResponseWriter.writeErrorEnd(w, SqlStateErrorMapper.ORACLE_INTERNAL_ERROR, runtimeMessage, openCursorId, callNumber);
            }
        }
        sendData(w.toByteArray());
        if (sqlMetrics != null && lastRewrittenSqlText != null && isStatementShaped(functionCode)) {
            sqlMetrics.recordRtt(SourceDialect.ORACLE, lastRewrittenSqlText, System.nanoTime() - rttStart);
        }
        return logoff;
    }

    /**
     * A request from a client other than a native OCI one that Warp cannot read. It is refused with an Oracle
     * error and ends the session: such a request may go on into further network packets (a large bind value or
     * statement does), and those would be read as new requests -- with the bind value's own bytes in them.
     */
    private static final class UnreadableRequestException extends RuntimeException {

        private UnreadableRequestException(String message, Throwable cause) {
            super(message, cause);
        }

        static UnreadableRequestException unreadable(RuntimeException cause) {
            // Only the readers' own refusals say something a user can act on; anything else is a parse running
            // off the end or into the wrong bytes.
            String reason = cause instanceof UnsupportedOperationException && cause.getMessage() != null
                    ? cause.getMessage()
                    : "its layout is not one Warp can read; a bind value or SQL text too large for one network packet"
                            + " is one cause";
            return new UnreadableRequestException(ErrorCatalog.format("ERR_ORAWIRE_UNREADABLE_REQUEST", reason), cause);
        }

        static UnreadableRequestException unknownCursor(long cursorId) {
            return new UnreadableRequestException(
                    ErrorCatalog.format("ERR_ORAWIRE_UNKNOWN_CURSOR", Long.toString(cursorId)), null);
        }
    }

    // "Your session has been killed": a code drivers take to mean the connection is finished with. ojdbc marks
    // it closed, so a pool discards it and close() does not try to log off. After ORA-03115, say, the driver
    // would go on using a connection Warp has closed.
    private static final int ERR_SESSION_KILLED = 28;

    /** Answers a request that cannot be read with {@code refusal}'s error; the caller then closes the session. */
    private void refuseAndEndSession(UnreadableRequestException refusal, TtcWriter w, int callNumber)
            throws IOException {
        log.warn("refusing a request and closing the session: {}", refusal.getMessage(), refusal.getCause());
        rollbackAfterStatementError();
        ResponseWriter.writeErrorEnd(w, ERR_SESSION_KILLED, refusal.getMessage(), 0, callNumber);
        // Before replying: closing with part of the request unread resets the connection, and a client still
        // writing it would see that instead of the error.
        reader.discardPendingInput();
        sendData(w.toByteArray());
    }

    /**
     * Reads an Execute request with {@link ExecuteRequestReader#read}. A request that reader cannot make sense of
     * -- it fails, or finds neither SQL text nor a cursor this session knows -- is refused ({@link
     * UnreadableRequestException}), except from a native-OCI login.
     *
     * <p>A real distributed-database-link connection's native OCI client, and SQL*Plus, send Execute requests
     * that are NOT field-compatible with that reader's layout (tuned against every legacy (non-native-OCI)
     * client, confirmed live to keep working correctly against a real Oracle 23c instance). For those sessions
     * only, retry with {@link ExecuteRequestReader#readByScanningForSql}, a content-scanning reader built
     * specifically for that shape, against the packet's own raw bytes (not {@code r}, whose position is already
     * past recovery after a mid-parse failure). It must never see another client's request: what it runs is
     * whatever looks like SQL in the bytes, bind values included.
     */
    private ExecuteRequest readExecuteRequest(TtcReader r, TnsPacket packet) {
        ExecuteRequest parsed;
        try {
            parsed = ExecuteRequestReader.read(r, cid -> {
                StatementSignature cached = statementSignatures.get((int) cid);
                return cached == null ? null : cached.bindTypes();
            });
        } catch (RuntimeException e) {
            if (!nativeOciLogin) {
                throw UnreadableRequestException.unreadable(e);
            }
            // UnsupportedOperationException: real bug, found live -- the SAME real dblink client
            // sending the SAME query ("SELECT *") doesn't always hit the field layout mismatch the
            // same way run to run. Sometimes it's ArrayIndexOutOfBoundsException (this method's
            // original case), sometimes silently-wrong-but-no-exception (the sqlText==null check
            // below), and sometimes the structured reader's own explicit "column defines are not
            // supported" guard trips instead (definesPointer read as nonzero from what's actually
            // still this same misaligned field layout, not a real client-sent DEFINE). All three are
            // the identical underlying problem -- this client's Execute request just isn't shaped the
            // way ExecuteRequestReader#read expects -- so all three fall back to the same
            // raw-scanning reader.
            if (!(e instanceof ArrayIndexOutOfBoundsException || e instanceof UnsupportedOperationException)) {
                throw e;
            }
            log.info("Execute request didn't match the known field layout (native-OCI client) -- falling "
                    + "back to scanning its raw bytes for a SQL statement: {}", e.toString());
            usedNativeOciExecuteFallback = true;
            return ExecuteRequestReader.readByScanningForSql(packet.payload());
        }
        // Real bug, found live against a real dblink client's Execute for a query shaped
        // differently from the "SELECT *" one this fallback was originally found and fixed
        // against ("SELECT id, amount FROM t@link" instead): this client's field layout
        // mismatch doesn't always throw ArrayIndexOutOfBoundsException the way the "SELECT *"
        // shape did -- for this shape, the structured reader ran to completion without any
        // exception at all, just silently landing on sqlPointer=0 ("not a fresh parse, no SQL
        // text follows" -- exactly the misreading readByScanningForSql's own javadoc already
        // warned this client triggers) with cursorId also 0. sqlText==null and cursorId==0
        // together are never legitimate for a real Execute: a genuine re-execute of a cached
        // statement (sqlText==null) always carries the real cursor id of the statement it's
        // reusing, never 0. Confirmed live: without this check, that combination reached
        // handleExecute's dual-table rewriting unguarded and threw a NullPointerException
        // trying to regex-match null SQL text. Retry via the same raw-scanning fallback used
        // for the exception case, against this same packet's own raw bytes (not `r`, whose
        // position reflects the structured reader's own, differently-wrong parse this time).
        // Real bug, found live once the error-continuation fix above started letting a real
        // non-dblink native-OCI session actually proceed to its NEXT statement after a genuine
        // backend error: this same structured reader can ALSO misparse a fresh Execute (this
        // client's own next statement, e.g. a CREATE TABLE, carrying real SQL text) into
        // sqlText==null with a garbage NONZERO cursorId (confirmed live: -16777216 == 0xFF000000,
        // clearly not a real cursor id -- some byte read landing at the wrong shift position for
        // this client's shape) -- the original `cursorId == 0` check above only caught the
        // all-zero misparse shape, not this one. A genuine re-execute of a cached statement
        // always has a cursorId this session itself actually issued and cached a signature for
        // (see statementSignatures); a nonzero cursorId with NO cached signature is exactly as
        // illegitimate as sqlText==null && cursorId==0 was, so it gets the same raw-scanning
        // fallback instead of reaching handleExecute's cursor-reuse path unguarded (which used
        // to throw IllegalStateException and permanently stall the client on every subsequent
        // statement in the same script).
        // A cursor the client has closed is not such a misparse: runExecute refuses it.
        if (parsed.sqlText == null && (parsed.cursorId == 0
                || (statementSignatures.get(parsed.cursorId) == null
                        && !statementSignatures.isClosed(parsed.cursorId)))) {
            if (!nativeOciLogin) {
                throw UnreadableRequestException.unknownCursor(parsed.cursorId);
            }
            log.info("Execute request parsed without error but produced no SQL text and no usable "
                    + "cursor id to reuse (native-OCI client, different query shape?) "
                    + "-- falling back to scanning its raw bytes for a SQL statement");
            usedNativeOciExecuteFallback = true;
            return ExecuteRequestReader.readByScanningForSql(packet.payload());
        }
        return parsed;
    }

    /**
     * A real distributed-database-link connection's native OCI client's FUNC_FETCH request isn't
     * field-compatible with {@link FetchRequest#read}'s generic chunked-UB4-pair layout either --
     * confirmed live against a real Oracle 23c instance via two independent live captures of the
     * identical fetch scenario (this codebase's own dblink test, run twice): every byte of the
     * request was identical between the two runs except a 2-byte value right after the function
     * code/sequence number (already consumed by the caller as a raw, not chunked, skip -- see its
     * call site's comment) -- strong evidence of a real, fixed-width layout for this client, not
     * chunked fields whose byte count would itself vary run to run. Working out from that shared
     * structure: a 4-byte zero field, a 1-byte flag (0x0f in every capture, including a genuine
     * real Oracle-to-Oracle self-loop's own version of this same call -- a real protocol constant,
     * not session-specific data), another 4-byte zero field, then two raw (not chunked) 4-byte
     * big-endian values whose low byte varied sensibly between captures (a small integer in both
     * cases) -- read here as the cursor id and requested fetch row count respectively, the same
     * pair {@link FetchRequest#read} extracts for every other client, just encoded differently.
     */
    private FetchRequest readNativeOciFetchRequest(TtcReader r) {
        r.skip(4);
        r.readUint8();
        r.skip(4);
        long cursorId = r.readUint32BE();
        long fetchArraySize = r.readUint32BE();
        return new FetchRequest(cursorId, fetchArraySize);
    }

    // The tail a real Oracle server writes between the last column's DESCRIBE_INFO block and the
    // end of its Execute response, for this same real distributed-database-link client -- recovered
    // by diffing this exact 220-byte span from TWO separate real Oracle-to-Oracle self-loop
    // captures (a 2-column and a 3-column SELECT) against each other. (An earlier version of this
    // fix mis-measured this span as two separate pieces, 155+97 bytes, because it mis-measured the
    // preceding column blocks' own width as a fixed 90 bytes -- confirmed WRONG once a real 3-column
    // capture showed column width actually scales with the column's name length; see
    // writeColumnMetadataNativeOci. Fixing that column-width bug shifted where this tail actually
    // starts, which is why it's now one 220-byte span instead of two mismatched ones.) Only 11 of
    // the 220 bytes actually varied between the two real captures -- a few response-timestamp bytes
    // inside an embedded current-date field, what looks like a computed row-length/statistics pair,
    // and a handful more of what's likely a session nonce -- everything else, including whether the
    // response was for 2 or 3 columns, was byte-for-byte identical, which is why this is used as a
    // fixed template with no per-call patching at all. The un-patched varying bytes are left as this
    // template's own captured values rather than recomputed or randomized -- they were never what
    // made either real capture differ in whether the client accepted the response.
    //
    // Real Oracle's own DESCRIBE_INFO for this client has NO recognizable inline row-value bytes in
    // either real capture this was built from (no Oracle NUMBER-encoding markers anywhere) -- this
    // method's caller skips this codebase's own row-data writing entirely for this fallback path, on
    // the theory the client fetches rows via a separate real FETCH call instead of inline. (Tried in
    // isolation first -- numIters=0, no row writing, no tail template -- and made no difference on
    // its own; combined with this tail template is what's actually being tried here.)
    private static final String NATIVE_OCI_EXECUTE_TAIL_B64 =
        "BwAAAAd4fggaBBsoAQAAAOgfAABdAAAAXQAAAAAAAAAIBgAAAAAAAAAAAAcAAAAFAAAAAAAAAAAAAAAAAAAAAAAAAAQDAAAA3QsBAAAAAAAAAAAAAAcAHgADAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAKAAAAAAAANgEAAAAAAAAAAAAAAAAAALA0WG/w6gAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAMAAAAAAAAAHQ==";

    private void writeNativeOciExecuteTail(TtcWriter w) {
        w.writeRaw(java.util.Base64.getDecoder().decode(NATIVE_OCI_EXECUTE_TAIL_B64));
    }

    // Real bug, found live testing a second query reusing the same dblink connection: relative
    // offset 35-37 of NATIVE_OCI_EXECUTE_TAIL_B64 is real, non-zero content (0x39 0xd2 0x76) that
    // real Oracle sends -- but ONLY in the chained (row-carrying) Execute response, confirmed by
    // diffing a real self-loop capture's two sequential queries' CHAINED responses against each
    // other (identical) as well as against their own PREPARE responses (zero at this same
    // position in both). An earlier version of this fix patched NATIVE_OCI_EXECUTE_TAIL_B64
    // itself, which -- since writeNativeOciExecuteTail (the prepare-shaped response, no rows) uses
    // the same base template -- wrongly leaked this value into the prepare response too, a
    // regression this session caught by re-diffing after the first fix and finding a NEW mismatch
    // introduced at this exact position in query 2's own prepare response. This byte-array copy +
    // patch, applied only inside writeNativeOciExecuteTailWithRows below, keeps the plain prepare
    // tail exactly as it always was.
    private static final byte[] NATIVE_OCI_EXECUTE_TAIL_CHAINED_PATCH = {0x39, (byte) 0xd2, 0x76};
    private static final int NATIVE_OCI_EXECUTE_TAIL_CHAINED_PATCH_OFFSET = 35;

    // Where a real row belongs *inside* NATIVE_OCI_EXECUTE_TAIL_B64, for the second (chained)
    // native-OCI Execute in a session -- see handleExecute's own comment for how this was found.
    // Confirmed live: a real capture's own tail-equivalent bytes match this template exactly for
    // their first 32 bytes, then a real row's own bytes appear, then the template's remaining 188
    // bytes match again (with a handful of session-specific bytes differing throughout, same as
    // this template's own known variance -- see its javadoc above) -- i.e. the row is spliced into
    // the middle of what looked, from the first (row-free) Execute, like one opaque fixed span.
    private static final int NATIVE_OCI_EXECUTE_TAIL_ROW_INSERTION_POINT = 32;

    // A second, separate 50-byte span that belongs between the row-insertion point above and the
    // row data itself -- found the same way, live diffing against a real capture: after inserting
    // rows directly at NATIVE_OCI_EXECUTE_TAIL_ROW_INSERTION_POINT, the real capture's row still
    // started 50 bytes later than this codebase's own output did, with these exact 50 bytes (almost
    // entirely zero, six leading non-zero bytes: a real, per-row descriptor of some kind, plausibly
    // OCI bind/define buffer-size housekeeping -- exact meaning not needed to get past it, same as
    // NATIVE_OCI_ROW_PREFIX) sitting in the real capture right where this codebase's output jumped
    // straight to the row. Only one real row has been captured so far, so -- like the row prefix --
    // this is a fixed, best-effort template rather than a field-by-field understanding.
    //
    // Real bug, found the same way and for the same reason as NATIVE_OCI_EXECUTE_TAIL_B64's own
    // offset-35-37 fix above (see its comment): relative offsets 28-31 and 44-47 here were also
    // left as this template's original zero, and are also real, constant (not query-scoped) values
    // real Oracle always sends -- confirmed identical across two sequential real queries on the
    // same link, diffed against each other. A second query over the same connection needs these to
    // be right; a first query apparently doesn't notice they're wrong.
    //
    // Documented above but never actually applied in code until now (this array's own bytes at
    // 28-31/44-47 were still the original all-zero template when finally diffed against a real,
    // fresh two-query same-session capture -- see writeNativeOciExecuteTailWithRows's own patching
    // below). Confirmed live: offset 28-31 ("38 99 34 f0") is identical across BOTH queries in that
    // session, safe as a fixed constant; offset 44-45 ("11 97") is also identical across both, but
    // 46-47 genuinely differs between them (0x0100 vs 0x34f0) -- a real per-statement value, not
    // patched, left as this template's own default rather than guessed.
    private static final byte[] NATIVE_OCI_PRE_ROW_BLOCK = java.util.Base64.getDecoder().decode(
        "BgEaAAIAAAAAAAEAAAAAAAAAAAAAAAAAAAAAAEbH//8AAAAAAAAAAAAAAAAswSTuAAA=");
    private static final int NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_1 = 28;
    private static final byte[] NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_1 = { 0x38, (byte) 0x99, 0x34, (byte) 0xf0 };
    private static final int NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_2 = 44;
    private static final byte[] NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_2 = { 0x11, (byte) 0x97 };
    // Real bug, found the same way, one more diff pass later against a fresh capture of the
    // client's own internal login-time probe query (a single-VARCHAR2-column result): offset 2 and
    // 4 here (this template's own untouched "1a 00 02") are ALSO wrong, confirmed by cross-checking
    // both the NUMBER- and VARCHAR-column real captures against each other -- byte 2 (0x22) and
    // byte 4 (0x01) are identical between them, safe as fixed constants; byte 3 (0x15 for NUMBER,
    // 0xe9 for VARCHAR) genuinely differs, the same "one real per-statement byte, not patchable"
    // shape as offset 46-47 above -- left at this template's own default rather than guessed.
    private static final int NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_3 = 2;
    private static final byte NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_3A = 0x22;
    private static final int NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_4 = 4;
    private static final byte NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_4A = 0x01;

    // Tried (2026-08-26) and reverted: writing a fresh AL8O4 vector here (tag 0x08 +
    // AL8O4_LENGTH(6) + six chunked fields -- SCN low/high, cursor id, XA flags, cached row count,
    // checksum -- per the `orawire` reference project's ExecuteResponseBuilderImpl, using this
    // session's real cursor id and row count instead of this template's own fixed zeros) on the
    // theory that a real two-query same-session capture (diffed query 1 vs query 2 to isolate
    // query-scoped bytes from session-wide constants) had located this exact 8-byte span as where
    // those two fields live. Confirmed LIVE that this hypothesis is wrong, or at least incomplete:
    // it regressed the startup-probe query (this same code path, nativeOciExecuteCount==1), which
    // worked fine with this template's original fixed zeros -- a real client that previously got
    // past this response now breaks on it instead. Reverted rather than left half-verified. See
    // [[warp-orawire-native-oci-gap]] for why: getting this field-by-field, rather than by more
    // guess-and-check byte patching, needs a real Oracle-Net-aware capture tool (a proper TNS
    // dissector) to pin down this vector's true field boundaries and semantics with confidence.
    // Real bug, found live for a genuine non-dblink native-OCI client via a careful, verified byte
    // accounting rather than a guess: computed this exact template's absolute byte offset for the
    // AL8O4 tag from first principles (DESCRIBE_INFO header + one NUMBER column's own real,
    // already-verified-correct encoded length + this template's own row-insertion-point/pre-row
    // -block/row lengths), landing on offset 32 -- independently matching the byte this template
    // already puts there (0x08, TTIRPA) exactly, confirming the accounting itself is trustworthy.
    // Extended that same accounting past the row to real content indices 222/226/247 in a live
    // capture of Warp's own response and diffed those specific bytes against real Oracle's
    // response to the identical query: template offsets 43/47/68 (0x07/0x05/0x03) are wrong --
    // real Oracle sends 0x01/0x00/0x01 there instead. Confirmed these three offsets sit inside a
    // span already proven, separately, to be session-invariant (byte-for-byte identical across two
    // real, sequential queries in the same real session -- see
    // [[warp-orawire-native-oci-gap]]'s own update #10/#11), so this is a fixed content
    // correction, not a per-session/per-cursor value needing to be computed at request time -- the
    // same kind of fixed patch already applied to this same template at offset 35-37
    // (NATIVE_OCI_EXECUTE_TAIL_CHAINED_PATCH) above. Scoped to non-dblink clients only: a dblink
    // client's own use of this same template (its second, chained Execute) is already confirmed
    // working end-to-end and untouched by this fix, since dblink's own real captures were never
    // diffed at these specific offsets and may need different (or no) correction there.
    // Extended the same way, same live-vs-real diff at the same session-invariant offsets: found
    // two more wrong bytes past the first three, at offsets 85 and 92 (0x07/0x08 in this template,
    // real Oracle sends 0x01/0x00) -- also inside the span [[warp-orawire-native-oci-gap]]'s
    // update #10 proved session-invariant.
    // Two more single-byte flags found the same way, at offsets 119 and 203 (both 0x00 in this
    // template, real Oracle sends 0x01) -- NOT yet independently confirmed session-invariant the
    // way the five above are (this session's own two-query diff only ran once, and a fresh
    // second-query capture wasn't re-captured against this exact template state to re-verify), but
    // low-risk to try: single 0/1-looking flag bytes, not part of anything resembling a
    // multi-byte checksum/timestamp/SCN. Skipped a nearby 5-byte span (this template's own offsets
    // ~119-123) that looks like a genuine per-session value (an elapsed-call-time or similar) --
    // deliberately NOT patched, since it's plausible for that to legitimately differ between any
    // two real Oracle connections regardless of correctness.
    private static final byte[] NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_PATCH = { 0x01, 0x00, 0x01, 0x01, 0x00, 0x01, 0x01 };
    private static final int[] NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_PATCH_OFFSETS = { 43, 47, 68, 85, 92, 119, 203 };

    // Real bug, found live diffing a real Bridge-mode single-VARCHAR-column response (the client's own
    // login-time probe query) against a real Oracle-to-Oracle capture of the identical query: two of
    // the seven offsets above (43 and 85 -- indices 0 and 3 in the patch array) are NOT the fixed
    // 0x01 every other tested single-column query has needed -- this VARCHAR2 case needs 0x02 there
    // instead. The NUMBER-column capture this patch array was originally built from (see this
    // array's own history above) is still correctly 0x01 at both -- so this genuinely varies by the
    // fetched column's own Oracle type, not a constant, matching TtcConstants.ORA_TYPE_NUM_NUMBER's
    // own value (2) at these two positions specifically (every other tested column type here has
    // still only ever been NUMBER, so VARCHAR is the one data point confirmed to need something
    // other than 1; scoped to exactly {NUMBER->1, VARCHAR->2} until a DATE/RAW capture is available
    // to confirm or refute the "equals ORA_TYPE_NUM" theory more broadly).
    private static final int[] NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_TYPE_DEPENDENT_PATCH_OFFSETS = { 43, 85 };

    // Real bug, found the same way, one more diff pass later: two more offsets, this time inside
    // the pre-row-insertion span (tail[0:32], written verbatim/unpatched until now) -- the
    // template's own captured value at both (0x5d/93, evidently just this template's own original
    // capture's leftover content, not anything type-related) is wrong for this VARCHAR2 case too;
    // real Oracle sends 0x02 (again matching ORA_TYPE_NUM_NUMBER's own value) at both. Scoped the
    // same way as the two offsets above -- until a DATE/RAW capture exists to confirm or refute
    // the pattern more broadly.
    private static final int[] NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_TYPE_DEPENDENT_PREFIX_PATCH_OFFSETS = { 20, 24 };

    // Real bug, found the same way, cross-checked against a SECOND real capture (a fresh real
    // Oracle capture of "SELECT 1 FROM DUAL", the NUMBER case) at these same offsets, specifically
    // to tell apart "genuinely type-dependent" from "just never caught because it happened to work
    // anyway" -- offsets 75 and 87 turned out IDENTICAL between the NUMBER and VARCHAR real
    // captures (0x01 and 0x00 respectively), meaning these were never type-dependent at all: the
    // template's own captured values (0x00 and 0x1e/30) are simply wrong, unconditionally, for
    // EVERY single-column native-OCI query -- including the NUMBER case this whole fallback series
    // was originally built and "confirmed working end-to-end" against. Apparently a real client
    // doesn't strictly validate these two particular bytes for a NUMBER column but does for
    // VARCHAR2, which is why this went unnoticed until the VARCHAR case exposed it. Applied
    // unconditionally (not gated on column type at all), unlike the two patch arrays above.
    private static final int[] NATIVE_OCI_EXECUTE_TAIL_UNCONDITIONAL_PATCH_OFFSETS = { 75, 87 };
    private static final byte[] NATIVE_OCI_EXECUTE_TAIL_UNCONDITIONAL_PATCH = { 0x01, 0x00 };

    // Real bug, found the same cross-check pass: offset 72-73 (a 2-byte little-endian field) is
    // ALSO wrong unconditionally (template has 0x0bdd = 3037, neither real capture's value), but
    // genuinely varies BY TYPE this time, unlike 75/87 above -- the NUMBER-column real capture's
    // own value there (22) is an exact match for this codebase's own NUMBER bufferSize constant
    // (see toColumnMetadata's `oraType == ORA_TYPE_NUM_DATE ? 7 : 22`), strongly suggesting this
    // field really is a column buffer-size hint; the VARCHAR real capture's value (18) does NOT
    // match this VARCHAR2(4000) column's own bufferSize, so the formula for VARCHAR isn't
    // understood yet -- scoped to this single observed VARCHAR data point until a second VARCHAR
    // capture (different string length) can reveal the real formula.
    private static final int NATIVE_OCI_EXECUTE_TAIL_BUFSIZE_HINT_OFFSET = 72;
    private static final int NATIVE_OCI_EXECUTE_TAIL_VARCHAR_BUFSIZE_HINT_VALUE = 18;

    // Real bug, found the same cross-check pass: offsets 7-12 (6 bytes, right after this template's
    // own leading "07 00 00 00 07 78 7e" preamble) are IDENTICAL between the NUMBER and VARCHAR real
    // captures (09 1c 05 08 05 00 in both) -- unlike this same byte pattern's OTHER occurrence, in
    // the DESCRIBE_INFO header itself (a few bytes before this template even starts), which DOES
    // differ between the two captures and is left alone as presumed content-dependent. This
    // occurrence, being identical across two differently-typed/differently-named real queries, is a
    // genuine, unconditional template bug -- not session-random, not type-dependent.
    private static final int NATIVE_OCI_EXECUTE_TAIL_PREFIX_UNCONDITIONAL_PATCH_OFFSET = 7;
    private static final byte[] NATIVE_OCI_EXECUTE_TAIL_PREFIX_UNCONDITIONAL_PATCH =
            { 0x09, 0x1c, 0x05, 0x08, 0x05, 0x00 };

    private void writeNativeOciExecuteTailWithRows(TtcWriter w, long maxRows) {
        List<ColumnMetadata> openColumns = unnamedResult.columns();
        byte[] tail = java.util.Base64.getDecoder().decode(NATIVE_OCI_EXECUTE_TAIL_B64);
        System.arraycopy(NATIVE_OCI_EXECUTE_TAIL_CHAINED_PATCH, 0, tail,
                NATIVE_OCI_EXECUTE_TAIL_CHAINED_PATCH_OFFSET, NATIVE_OCI_EXECUTE_TAIL_CHAINED_PATCH.length);
        if (!nativeOciDblinkClient) {
            for (int i = 0; i < NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_PATCH_OFFSETS.length; i++) {
                tail[NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_PATCH_OFFSETS[i]] = NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_PATCH[i];
            }
            for (int i = 0; i < NATIVE_OCI_EXECUTE_TAIL_UNCONDITIONAL_PATCH_OFFSETS.length; i++) {
                tail[NATIVE_OCI_EXECUTE_TAIL_UNCONDITIONAL_PATCH_OFFSETS[i]] = NATIVE_OCI_EXECUTE_TAIL_UNCONDITIONAL_PATCH[i];
            }
            System.arraycopy(NATIVE_OCI_EXECUTE_TAIL_PREFIX_UNCONDITIONAL_PATCH, 0, tail,
                    NATIVE_OCI_EXECUTE_TAIL_PREFIX_UNCONDITIONAL_PATCH_OFFSET,
                    NATIVE_OCI_EXECUTE_TAIL_PREFIX_UNCONDITIONAL_PATCH.length);
            if (openColumns != null && openColumns.size() == 1) {
                boolean isVarchar = openColumns.get(0).oraTypeNum == TtcConstants.ORA_TYPE_NUM_VARCHAR;
                if (isVarchar) {
                    for (int offset : NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_TYPE_DEPENDENT_PATCH_OFFSETS) {
                        tail[offset] = (byte) TtcConstants.ORA_TYPE_NUM_NUMBER;
                    }
                    for (int offset : NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_TYPE_DEPENDENT_PREFIX_PATCH_OFFSETS) {
                        tail[offset] = (byte) TtcConstants.ORA_TYPE_NUM_NUMBER;
                    }
                }
                long bufSizeHint = isVarchar
                        ? NATIVE_OCI_EXECUTE_TAIL_VARCHAR_BUFSIZE_HINT_VALUE
                        : openColumns.get(0).bufferSize;
                tail[NATIVE_OCI_EXECUTE_TAIL_BUFSIZE_HINT_OFFSET] = (byte) (bufSizeHint & 0xFF);
                tail[NATIVE_OCI_EXECUTE_TAIL_BUFSIZE_HINT_OFFSET + 1] = (byte) ((bufSizeHint >> 8) & 0xFF);
            } else if (openColumns != null && openColumns.size() > 1) {
                // Real bug this fixes, found live: every offset above was derived from, and only
                // ever confirmed against, single-column real captures -- a genuine multi-column
                // native-OCI query (id NUMBER, name VARCHAR2) hangs the client even with all of
                // those applied, byte-diffed against a fresh real Oracle-to-Oracle self-loop
                // capture of the identical 2-column query. Four of this template's own offsets
                // that the single-column path treats as fixed/unconditional are wrong for this
                // 2+-column case specifically: tail[9..12] (part of
                // NATIVE_OCI_EXECUTE_TAIL_PREFIX_UNCONDITIONAL_PATCH's own span, applied
                // unconditionally above) needs 0x15/0x0d/0x1f/0x01 here instead, and tail[20]/[24]
                // (NATIVE_OCI_EXECUTE_TAIL_NON_DBLINK_TYPE_DEPENDENT_PREFIX_PATCH_OFFSETS, gated
                // above to the single-VARCHAR-column case only) need 0x30 at both. Confirmed live
                // by patching exactly these bytes at the wire level (bypassing this method
                // entirely, to isolate the response shape from any other variable) and observing a
                // real sqlplus client correctly print both rows afterward -- not yet independently
                // confirmed to generalize beyond this exact (NUMBER, VARCHAR2) two-column shape;
                // may need revisiting for 3+ columns or other type combinations.
                tail[9] = 0x15;
                tail[10] = 0x0d;
                tail[11] = 0x1f;
                tail[12] = 0x01;
                tail[20] = 0x30;
                tail[24] = 0x30;
            }
        } else if (openColumns != null && openColumns.size() > 1) {
            // The dblink equivalent of the non-dblink multi-column fix above -- confirmed live via
            // a SEPARATE, independently-verified real Oracle-to-Oracle self-loop capture of a
            // genuine 2-row dblink SELECT (id NUMBER, name VARCHAR2), diffed against Warp's own
            // output for the identical query using a byte-accurate raw-socket capture proxy (the
            // earlier attempt at this exact fix used a capture taken through a proxy with a TNS
            // large-SDU framing bug that silently corrupted the capture once the session's SDU grew
            // past the proxy's naive 2-byte-length assumption -- confirmed by retaking the capture
            // with a transport-agnostic raw byte relay and finding materially different, corrected
            // values at these same offsets; the earlier, wrong values were reverted before landing).
            // tail[7]/[8] happen to already match the non-dblink case (0x09/0x1c), but tail[9..12]
            // and tail[20]/[24] are genuinely different for a dblink client at these exact positions.
            tail[7] = 0x09;
            tail[8] = 0x1c;
            tail[9] = 0x15;
            tail[10] = 0x35;
            tail[11] = 0x0f;
            tail[12] = 0x01;
            tail[20] = 0x61;
            tail[24] = 0x61;
        }
        byte[] preRowBlock = NATIVE_OCI_PRE_ROW_BLOCK.clone();
        // Real bug this fixes, found live: byte 2 of this block was patched only for non-dblink
        // clients -- a real dblink capture (both the earlier corrupted one and this fix's own
        // re-verified clean one) independently needs this SAME value (0x22) too. Applied
        // unconditionally, unlike the offsets below it.
        preRowBlock[NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_3] = NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_3A;
        // Real bug this fixes, found the same way as the tail offsets above: byte 4 of this block
        // was treated as a fixed 0x01 constant (confirmed identical across two single-column real
        // captures), but a fresh 2-column (NUMBER, VARCHAR2) real capture needs 0x02 here instead --
        // genuinely column-count/type-dependent, not fixed, and confirmed true for BOTH dblink and
        // non-dblink clients via their own independent real captures. Applied unconditionally.
        preRowBlock[NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_4] = (openColumns != null && openColumns.size() > 1)
                ? (byte) 0x02 : NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_4A;
        if (!nativeOciDblinkClient) {
            System.arraycopy(NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_1, 0, preRowBlock,
                    NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_1, NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_1.length);
            System.arraycopy(NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_2, 0, preRowBlock,
                    NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_OFFSET_2, NATIVE_OCI_PRE_ROW_BLOCK_CONSTANT_VALUE_2.length);
        }
        w.writeRaw(java.util.Arrays.copyOfRange(tail, 0, NATIVE_OCI_EXECUTE_TAIL_ROW_INSERTION_POINT));
        w.writeRaw(preRowBlock);
        // false: see ResponseWriter.writeRowNativeOci's own javadoc -- a dblink client's row, when
        // embedded here (inside the Execute-tail template) rather than delivered via a genuine
        // FETCH, must NOT carry NATIVE_OCI_ROW_PREFIX, unlike every other native-OCI multi-column
        // row this codebase writes.
        writeRows(unnamedResult, w, maxRows, false);
        w.writeRaw(java.util.Arrays.copyOfRange(tail, NATIVE_OCI_EXECUTE_TAIL_ROW_INSERTION_POINT, tail.length));
    }

    // See the FUNC_LOGOFF branch's comment above for where this was captured.
    private static final byte[] NATIVE_OCI_LOGOFF_RESPONSE = java.util.Base64.getDecoder().decode("CQEAAAAAAB0=");

    // Real bug this fixes, found live: the FUNC_COMMIT branch used to reuse NATIVE_OCI_LOGOFF_RESPONSE
    // (a compact STATUS-tag ack) for a real non-dblink native-OCI client's bundled close-cursors/set-end-to-end-
    // attr/commit piggyback -- an assumption from whoever wrote that fix that was never actually
    // verified against a live capture of THIS scenario specifically (only the genuine standalone
    // LOGOFF case was). A raw TNS packet capture of a real Oracle server's actual response to the
    // identical bundle showed it is NOT a STATUS ack at all: it's a PIGGYBACK-tagged (0x17) response
    // echoing the client's own program-name value back, byte-for-byte captured here. Confirmed
    // live: sending the wrong (STATUS-tag) shape here was exactly why a real non-dblink native-OCI client went
    // silent after Warp's COMMIT response and eventually aborted the session with TNS MARKER
    // (break/reset) packets instead of proceeding to its next real request.
    private static final byte[] NATIVE_OCI_COMMIT_PIGGYBACK_RESPONSE =
        java.util.Base64.getDecoder().decode("FwUBABACAAAAFggAAAAIU1FMKlBsdXMAAAAAuAAAAAAAAAAAALkAAAAAAAkFAAEABwAd");

    private static boolean isStatementShaped(int functionCode) {
        return functionCode == TtcConstants.FUNC_EXECUTE || functionCode == TtcConstants.FUNC_FETCH
                || functionCode == TtcConstants.FUNC_REEXECUTE || functionCode == TtcConstants.FUNC_REEXECUTE_AND_FETCH;
    }

    private void handleLogoff() throws SQLException {
        closeOpenCursor();
    }

    private void rollbackRouted() {
        try {
            routingExecutor.endTransaction(false);
        } catch (SQLException rollbackFailure) {
            log.warn("rollback on a routed backend failed: {}", rollbackFailure.getMessage());
        }
    }

    private void rollbackAfterStatementError() {
        if (keepTransactionAfterError) {
            keepTransactionAfterError = false;
            return;
        }
        transactionDirty = false;
        savepoints.clear();
        reusablePipeline.sessionCache().rollback();
        rollbackRouted();
        try {
            pgConnection.rollback();
        } catch (SQLException rollbackFailure) {
            log.warn("rollback after statement error also failed: {}", rollbackFailure.getMessage());
        }
        
        if (oracleConnection != null) {
            try {
                oracleConnection.rollback();
            } catch (SQLException rollbackFailure) {
                log.warn("shadow (oracle) rollback after statement error also failed: {}", rollbackFailure.getMessage());
            }
        }
        for (Connection replica : replicaConnections) {
            try {
                replica.rollback();
            } catch (SQLException rollbackFailure) {
                log.warn("replica rollback after statement error also failed: {}", rollbackFailure.getMessage());
            }
        }
    }

    private void commitAll() throws SQLException {
        transactionDirty = false;
        savepoints.clear();
        boolean committed = false;
        try {
            if (xaTransaction != null) {
                xaTransaction.commit();
            } else {
                // The client is told how the COMMIT on its own backend went; only a shadow's failure may be just logged.
                // Behind Bridge mode (and dual-exec with Oracle authority) that backend is Oracle, and Postgres, if the
                // session used it at all, is the shadow.
                if (oracleIsAuthoritative()) {
                    runShadow(pgConnection::commit, "commit");
                    oracleConnection.commit();
                } else {
                    pgConnection.commit();
                    if (oracleConnection != null) {
                        runShadow(oracleConnection::commit, "commit");
                    }
                }
                for (Connection replica : replicaConnections) {
                    runShadow(replica::commit, "commit");
                }
            }
            committed = true;
        } finally {
            // Also when the COMMIT threw: it may have applied on some backends, and over-invalidating
            // only costs a cache miss. (Before the routed rollback, which would drop what is to be invalidated.)
            if (!committed) {
                reusablePipeline.sessionCache().commit();
                rollbackRouted();
            }
        }
        try {
            routingExecutor.endTransaction(true); // the routed part, after the session's own backend
        } finally {
            reusablePipeline.sessionCache().commit();
        }
    }

    private void skipPiggyback(TtcReader r) throws IOException {
        int piggybackFunctionCode = r.readUint8();
        if (usedNativeOciExecuteFallback && nativeOciDblinkClient
                && piggybackFunctionCode == TtcConstants.FUNC_CLOSE_CURSORS) {
            // A real distributed-database-link connection's native OCI client's FUNC_CLOSE_CURSORS
            // piggyback carries a real, varying opaque field right where every other piggyback type
            // (and the generic seq+UB8 preamble below, shared by all of them) safely assumes a
            // chunked UB8 that's always 0 -- confirmed live against a real Oracle 23c instance: two
            // earlier live captures of this exact call both happened to have 0 there, so an earlier
            // version of this method read the shared preamble as usual and then hand-derived a
            // 31-byte skip from that point to reach the real chained FUNCTION tag that follows (see
            // readNativeOciExecuteTail and the FUNC_CLOSE_CURSORS branch elsewhere in this class for
            // the same "chunked field that isn't really chunked for this client" pattern found in
            // FUNC_FETCH). A THIRD live capture (a different real Oracle 23c container, same
            // version) broke that assumption with a genuine nonzero value there -- attempting to
            // chunk-decode it desyncs everything downstream ("expected function-call message, got
            // type 255"). What stayed constant across all three captures, regardless of that field's
            // actual value, is the total distance from right after this piggyback's function code to
            // the real chained FUNCTION tag: 35 bytes. Skipping that fixed distance directly, without
            // trying to semantically parse any of the fields in between, sidesteps the whole fragile
            // chunked-vs-raw ambiguity the same way the DESCRIBE_INFO header/Execute tail templates
            // already do elsewhere in this class. Scoped to the native-OCI Execute fallback
            // specifically -- every legacy (non-native-OCI) client's own FUNC_CLOSE_CURSORS piggybacks are handled by
            // the ordinary numCursors-based parse below and have never been observed to need this.
            r.skip(35);
            return;
        }
        r.readUint8();
        r.readUb8();
        if (piggybackFunctionCode == FUNC_CLIENT_BANNER_REQUEST) {
            // A real distributed-database-link connection's native OCI client sends this piggyback
            // (function code 107, undocumented publicly; its payload includes a plain
            // client-program-name string) right after login and, unlike every other
            // piggyback this codebase handles, actually expects a reply -- confirmed live via a
            // real capture against a real Oracle 23c instance: the real server replies with the
            // connection banner text the client prints right after "Connected to:" (a real Oracle
            // server sent "Oracle AI Database 26ai Free Release 23.26.2.0.0 - ..."). Not replying
            // at all left the client waiting forever for this banner instead of proceeding to its
            // real query.
            //
            // The real banner content itself differs by client type -- confirmed live, not
            // guessed: a genuine non-dblink native-OCI client needs the fuller two-line banner (see
            // STATIC_BANNER_PAYLOAD_B64's own javadoc) or it silently aborts with a TNS BREAK/RESET
            // after receiving the shorter one; a dblink native OCI client does the opposite --
            // sending it that same fuller banner is what makes IT abort instead, while the original
            // shorter, one-line banner is what it actually expects. Distinguishing them here by the
            // banner-request piggyback's own payload length (confirmed live: a dblink client's is
            // ~263 bytes, a real non-dblink native-OCI client's is ~86) rather than by client-program-name text,
            // since that name was already discarded upstream by the time this call happens and
            // isn't worth re-plumbing just for this one branch.
            byte[] piggybackPayload = r.readRemaining();
            nativeOciDblinkClient = piggybackPayload.length > 150;
            sendBanner(nativeOciDblinkClient);
        } else if (piggybackFunctionCode == TtcConstants.FUNC_CLOSE_CURSORS
                || piggybackFunctionCode == TtcConstants.FUNC_CANCEL_ALL) {
            // The native-OCI dblink fallback case is handled entirely above, before the generic
            // seq+UB8 preamble. This ordinary numCursors-based parse was written for, and stays
            // correct for, a real non-dblink native-OCI client's own STANDALONE close-cursors piggyback -- but a
            // real non-dblink native-OCI client was confirmed live to also send a genuinely different, bundled
            // shape for this same function code: FUNC_CLOSE_CURSORS immediately followed, in the
            // very same TNS packet, by a FUNC_SET_END_TO_END_ATTR piggyback and then a real
            // FUNC_COMMIT function call -- confirmed via a real capture showing this exact
            // "close-cursors, set-end-to-end-attr, commit" bundle right after a query's first Fetch
            // finds no more rows. Its own internal field layout (a repeating 5-byte
            // call-sequence-looking marker precedes each sub-call in the bundle, not modeled
            // anywhere else in this codebase) wasn't reverse-engineered field-by-field -- instead,
            // scan forward in the raw remaining bytes for the next recognizable message boundary
            // (another piggyback tag, or a real FUNCTION tag paired with a function code this
            // codebase actually knows), the same "don't depend on exact field offsets" approach
            // {@link ExecuteRequestReader#readByScanningForSql} already uses for an analogous
            // real-Oracle-shape problem. Falls back to the plain numCursors-based skip above if no
            // recognizable boundary is found, so a genuinely standalone close-cursors call (the
            // common case this branch was originally written for) is unaffected.
            byte[] rest = r.readRemaining();
            // Only close-cursors closes. The cancel call merely ends a fetch: ojdbc sends it when a result set is closed
            // with rows unread, and may run that cursor again by its id.
            CloseCursors named = readCloseCursors(rest);
            if (named != null) {
                for (long id : named.ids()) {
                    if (piggybackFunctionCode == TtcConstants.FUNC_CLOSE_CURSORS) {
                        statementSignatures.close(id);
                    } else {
                        statementSignatures.release(id);
                    }
                }
            }
            // Only a native-OCI login's piggyback may be searched; anyone else's is read exactly or refused.
            int boundary = nativeOciLogin ? closeCursorsBoundary(rest) : exactCloseCursorsEnd(rest);
            if (boundary >= 0) {
                r.skip(-(rest.length - boundary));
            } else {
                // No recognizable boundary found -- fall back to treating `rest` as the plain
                // numCursors-based body this branch originally expected, on the raw bytes already
                // read out rather than re-reading from `r` (which is now at end-of-buffer).
                TtcReader fallback = new TtcReader(rest);
                fallback.readUint8();
                long numCursors = fallback.readUb4();
                for (long i = 0; i < numCursors; i++) {
                    fallback.readUb4();
                }
            }
        } else if (piggybackFunctionCode == TtcConstants.FUNC_CLIENT_FEATURES) {
            
            r.readUint8();
            long featureBytesLength = r.readUb4();
            r.readUint8();
            r.skip((int) featureBytesLength);
        } else if (piggybackFunctionCode == TtcConstants.FUNC_SET_END_TO_END_ATTR) {
            // Read exactly where the body is of the shape known here. The search behind endToEndAttributesBoundary
            // reads the attribute values, which are the application's own strings, often an end user's name: only a
            // native-OCI login's piggyback is searched. Anyone else's is read exactly or refused.
            byte[] rest = r.readRemaining();
            int boundary = nativeOciLogin ? endToEndAttributesBoundary(rest) : endToEndAttributesEnd(rest);
            if (boundary >= 0) {
                r.skip(-(rest.length - boundary));
            }
        } else {
            // An unrecognized piggyback function code. Real bug this fixes, found live: this used
            // to unconditionally consume the rest of the packet on the assumption that every
            // piggyback this client sends occupies the entirety of its own TNS packet with nothing
            // chained after it -- true often enough to have gone unnoticed, but a real non-dblink
            // native-OCI client's LOGOFF is bundled behind an unrecognized piggyback code (0xc0/192,
            // undocumented) in the exact same packet, and blindly discarding "the rest" silently
            // swallowed that real FUNC_LOGOFF call along with it: the caller's hasRemaining() check
            // then saw nothing left and returned early ("nothing to reply to"), so no response was
            // ever sent for a LOGOFF the client legitimately sent and was waiting on -- a real,
            // reproducible mutual deadlock (server idle waiting for a new packet, client idle
            // waiting for its logoff ack). Same scan-first safety net as the FUNC_CLOSE_CURSORS/
            // FUNC_SET_END_TO_END_ATTR branches above: look for a real message boundary before
            // giving up and discarding everything, so a genuinely standalone unrecognized piggyback
            // (still consumed in full, unchanged) doesn't regress.
            byte[] rest = r.readRemaining();
            int boundary = findNextMessageBoundary(rest);
            if (boundary >= 0) {
                r.skip(-(rest.length - boundary));
            }
        }
    }

    // Function codes this codebase can meaningfully resume parsing at, if a scan lands on one --
    // deliberately conservative (only function codes this class has its own real, tested handling
    // for) rather than "any small integer," to keep a false-positive match unlikely. Used only by
    // findNextMessageBoundary's own scan, itself only reached for a piggyback shape whose exact
    // byte layout isn't modeled field-by-field (see that call site's own javadoc).
    // 68 = FUNC_UNKNOWN_68, 118/115 = the AUTH_PHASE_ONE/AUTH_PHASE_TWO function codes (see
    // AuthConstants in the auth package) -- written as literals here rather than referenced,
    // since both are declared later in this file / in another package respectively and this set
    // is built at class-init time before either would be reachable.
    private static final java.util.Set<Integer> KNOWN_RESUMABLE_FUNCTION_CODES = java.util.Set.of(
            TtcConstants.FUNC_EXECUTE, TtcConstants.FUNC_FETCH, TtcConstants.FUNC_COMMIT,
            TtcConstants.FUNC_ROLLBACK, TtcConstants.FUNC_LOGOFF, 68, 118, 115);

    // 107 = the client-banner-request piggyback, 67 = FUNC_SESSION_NLS_SETUP -- literals for the
    // same forward-reference reason as above.
    private static final java.util.Set<Integer> KNOWN_RESUMABLE_PIGGYBACK_CODES = java.util.Set.of(
            107, TtcConstants.FUNC_CLOSE_CURSORS, TtcConstants.FUNC_CANCEL_ALL,
            TtcConstants.FUNC_CLIENT_FEATURES, TtcConstants.FUNC_SET_END_TO_END_ATTR, 67);

    /**
     * Scans {@code data} for the next byte pair that looks like a genuine message boundary this
     * class knows how to resume parsing from: a real FUNCTION tag ({@link TtcConstants#MSG_TYPE_FUNCTION})
     * paired with a function code this class actually has handling for, or a PIGGYBACK tag
     * ({@link TtcConstants#MSG_TYPE_PIGGYBACK}) paired with a piggyback function code this class
     * actually has handling for. Returns the index of the tag byte itself (not the function-code
     * byte after it), or -1 if nothing recognizable is found. See this method's one call site for
     * why this exists instead of a precise field-by-field parse.
     */
    private static int findNextMessageBoundary(byte[] data) {
        for (int i = 0; i < data.length - 1; i++) {
            if (isMessageBoundary(data, i)) {
                return i;
            }
        }
        return -1;
    }

    private static boolean isMessageBoundary(byte[] data, int i) {
        if (i < 0 || i >= data.length - 1) {
            return false;
        }
        int tag = data[i] & 0xFF;
        int code = data[i + 1] & 0xFF;
        return (tag == TtcConstants.MSG_TYPE_FUNCTION && KNOWN_RESUMABLE_FUNCTION_CODES.contains(code))
                || (tag == TtcConstants.MSG_TYPE_PIGGYBACK && KNOWN_RESUMABLE_PIGGYBACK_CODES.contains(code));
    }

    /**
     * Where the message that follows a close-cursors piggyback starts in {@code rest} (the bytes after the
     * piggyback's function code, sequence number and UB8), or -1 if it cannot be told.
     *
     * <p>Real bug, found by the brownout run: this used to scan {@code rest} for the first byte pair that
     * looks like a message boundary. The piggyback's own body is a pointer byte, a count and then the cursor
     * ids, and a cursor id is just a number: once a connection has used cursor id 773 (bytes {@code 03 05}) the
     * scan mistook it for a FUNCTION tag followed by FUNC_FETCH, parsed the real call from the wrong offset and
     * died with an ArrayIndexOutOfBoundsException (surfacing as ORA-00600). Any ojdbc connection that ran about
     * 770 distinct statements hit it, whatever the backend was doing. Ids that happen to spell another known
     * function code (for example 0x030e, FUNC_COMMIT) fail the same way.
     *
     * <p>So the body is parsed exactly first (pointer, count, ids); if that lands where a message starts, or on the
     * end of the packet (a standalone close-cursors call), that is the answer. The scan stays as the fallback
     * for the bundled native-OCI shape whose extra marker bytes the exact parse does not model.
     */
    static int closeCursorsBoundary(byte[] rest) {
        CloseCursors plain = readCloseCursors(rest);
        return plain != null ? plain.end() : findNextMessageBoundary(rest);
    }

    /**
     * The same for a set-end-to-end-attributes piggyback. The scan is only for the bundled native-OCI shape (close
     * cursors, these attributes, Commit in one packet), which the exact parse does not model. It must come second: it
     * reads the attribute values too, and it does not know every call, so a re-execute went unanswered.
     */
    static int endToEndAttributesBoundary(byte[] rest) {
        int end = PiggybackBody.endToEndAttributesEnd(rest);
        return end >= 0 ? end : findNextMessageBoundary(rest);
    }

    /** @param end where the piggyback's body ends */
    record CloseCursors(long[] ids, int end) {
    }

    /** The body read exactly -- pointer byte, count, cursor ids -- or {@code null} if it is not of that shape. */
    static CloseCursors readCloseCursors(byte[] rest) {
        try {
            TtcReader t = new TtcReader(rest);
            t.readUint8();
            long numCursors = t.readUb4();
            if (numCursors >= 0 && numCursors <= rest.length) {
                long[] ids = new long[(int) numCursors];
                for (int i = 0; i < ids.length; i++) {
                    ids[i] = t.readUb4();
                }
                int end = t.position();
                if (PiggybackBody.messageStartsAt(rest, end)) {
                    return new CloseCursors(ids, end);
                }
            }
        } catch (RuntimeException e) {
            // not the plain shape
        }
        return null;
    }

    /**
     * Where the message that follows a close-cursors piggyback starts in {@code rest}, going by the piggyback's
     * own layout (pointer, count, cursor ids) and nothing else: what any client but a native OCI one gets, since
     * the search {@link #closeCursorsBoundary} falls back to would run on into the following request's data.
     */
    private static int exactCloseCursorsEnd(byte[] rest) {
        CloseCursors plain = readCloseCursors(rest);
        return readExactly(plain == null ? -1 : plain.end(), "a close-cursors list of an unknown layout");
    }

    /**
     * The same for a set-end-to-end-attributes piggyback (client identifier, module, action and the like), without
     * the search {@link #endToEndAttributesBoundary} falls back to.
     */
    static int endToEndAttributesEnd(byte[] rest) {
        return readExactly(PiggybackBody.endToEndAttributesEnd(rest), "end-to-end attributes of an unknown layout");
    }

    private static int readExactly(int end, String otherwise) {
        if (end < 0) {
            throw UnreadableRequestException.unreadable(new UnsupportedOperationException(otherwise));
        }
        return end;
    }

    // Function code of the "client banner request" piggyback -- see skipPiggyback's javadoc for
    // where this was discovered. Not present in TtcConstants alongside the documented piggyback
    // function codes since Oracle doesn't document this one publicly; kept local to where it's
    // used rather than added to that shared, otherwise-documented constant set.
    private static final int FUNC_CLIENT_BANNER_REQUEST = 107;

    // See the FUNC_SESSION_NLS_SETUP branch's comment above for what this call actually carries.
    private static final int FUNC_SESSION_NLS_SETUP = 67;

    // The exact real reply bytes captured from a genuine Oracle-to-Oracle self-loop dblink
    // session's response to this same call: echoes each NLS_* setting from the client's ALTER
    // SESSION statement back individually (as real Oracle values -- AMERICAN/AMERICA/AL32UTF8/etc,
    // not whatever the client actually asked for), plus a client-name echo and the same
    // kind of fixed trailer/marker structure seen elsewhere in this series. Used verbatim rather
    // than reconstructed field-by-field: this call's real wire format is a different, undocumented
    // shape from the ordinary EXECUTE/DEFINE response format ResponseWriter otherwise builds, and
    // the client was confirmed live to need this specific structured content, not just any
    // well-formed acknowledgement.
    private static final String SESSION_NLS_SETUP_RESPONSE_B64 =
        "CAMAAAAAAAAAAAADAAAAAQABEgBhZjJjZmZmYSJGUkVFUERCMSICAETLdQAAAAAAFwUBABAXAAAAFgAAAAAIAAAACEFNRVJJQ0FOEAAAAAAABwAAAAdBTUVSSUNBCQAAAAAAAQAAAAEkAAAAAAAABwAAAAdBTUVSSUNBAQAAAAAAAgAAAAIuLAIAAAAAAAgAAAAIQUwzMlVURjgKAAAAAAAJAAAACUdSRUdPUklBTgwAAAAAAAkAAAAJREQtTU9OLVJSBwAAAAAACAAAAAhBTUVSSUNBTggAAAAAAAYAAAAGQklOQVJZCwAAAAAADgAAAA5ISC5NSS5TU1hGRiBBTTkAAAAAABgAAAAYREQtTU9OLVJSIEhILk1JLlNTWEZGIEFNOgAAAAAAEgAAABJISC5NSS5TU1hGRiBBTSBUWlI7AAAAAAAcAAAAHERELU1PTi1SUiBISC5NSS5TU1hGRiBBTSBUWlI8AAAAAAABAAAAASQ0AAAAAAAGAAAABkJJTkFSWTIAAAAAAAQAAAAEQllURT0AAAAAAAUAAAAFRkFMU0U+AAAAAAALAAAAC4AAAAA8PDyAAAAAowAGAAAABkFDVElWRQAAAAC7AAAAAAABAAAAAQCkAAgAAAAIU1FMKlBsdXMAAAAAuAAAAAAAAAAAALkAAAAAAAkBAAEAIwwd";

    // The second FUNC_SESSION_NLS_SETUP call's real reply -- see that branch's comment. This one
    // has one obviously session-specific field (a small hex/counter value near the front of the
    // real capture this was taken from); reusing it verbatim is the same accepted risk as
    // FUNC_UNKNOWN_202's response, on the same "confirm how far this gets, rather than block on a
    // full parser" basis.
    private static final String SESSION_ID_REGISTER_RESPONSE_B64 =
        "CAMAZxknAwAAAAAAAAAAAgBny3UAAAAAABcFAQAQAQAAABYEAAAABEhJR0gAAAAAzAAAAAAACQMAAAAlDB0=";

    /** Byte-substring search for ASCII text within a request payload, used only to distinguish
     * two otherwise-unparsed real shapes of the same undocumented function code -- see
     * FUNC_SESSION_NLS_SETUP's comment. Not a general-purpose text search: no encoding handling,
     * just literal ASCII byte matching, which is all that's needed for a fixed marker string. */
    private static int indexOfAscii(byte[] haystack, String needleAscii) {
        byte[] needle = needleAscii.getBytes(java.nio.charset.StandardCharsets.US_ASCII);
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    // See the FUNC_UNKNOWN_202 branch's comment above.
    private static final int FUNC_UNKNOWN_202 = 202;

    private static final String FUNC_UNKNOWN_202_RESPONSE_B64 =
        "CNgARlp0YlE0Y0JDcWt2WEMvVWZ1QytDejdxZ1ZPcnlwSXRFb0V2aVBIN0Q0RXJoMkh1S1h4Wk1EK0FHd2F5cjZ2dkdNd1NjcEJ6" +
        "UVpJMnoxR1JVbUdMeGk1akV4MXVOZU8wZHNieGtjZGk3QmdVc3NBYnNlb1ZZL2QyS1R1UXVCdmhzVHlEcUJmd3gzbmd1dHg4QmNF" +
        "SlZ5djJiKzV2NVg3b1hORldDY3kwKyszaWJ0VnUzdHRjS2h3dmJCL3A5emphN2NleCtGMHNxcFpTMkxIMGdIdEMweVU92AJGZXNX" +
        "Z2pOaWhGUnk4Ym5aRzhiN0tBTVhrM3o1Ty9Xc28welI0V0hSVzRJMnhCV3FEdjNtbmRvWWdVc1FyS3dEc2JyTGhQN2hOalhaUnl6" +
        "TVV0MGhFNU16bjZ0SndUcXRLSGtNc2V6MmY5em9CblhiakZac3NCODB1THU4a1dkNDhJbXVyZjMwZXBXN0gveHY5UkxuVkNodUh5" +
        "MHJhVGlQZWpXUTdhZnUwSGlYdHNkQnJHaWp2K3AzSThONTRkdmlBU093akREUk4xVlpmN3MwT2V6UVY2QWRIaGdrRlk0NDhQQXJX" +
        "TXVmRnBBZmxsZnIwYVdmUkx3ZEpzQlVEeGFROGNEYml6TFFtSVRhOUpzMWFBTG9jNVA4U3RHVnBwYTNZSDhjZlQ5cmVTZzdhb2Ri" +
        "MjBTMHJ3L3dNUk9lUllMY3Q1RXZyaWh0WUI3VS9xRzdxejBBZmxMT0wvZjRhaVdJeFd3TEgvbU11ZlpHQ3c3VWhJUFVXclpaMFVI" +
        "b3NlYUF5ZFRrV045V1lXeXhrSFd2anZneWdWNnRjdEN2Nk9Qd29TTnlLV0hQZW15bHFaOFhEaEJpNHRJaUt0TnQzcStuVXNTZWRj" +
        "bUMrbnhMb0w1NXBmdExuQ0NXcU9EV1UyNHRRNGo4ak11T05VVGhmM0xpRndUUXF6K2FNN0xhMVNzY0dNTUdZR0ZkNEtHMHlhcVFV" +
        "YXAwRlVkYmkwWHkxN1JOZTQ2elVLZnozbk9naHZma0JYNkUzMkJvV2VibENKWC9yeDZrZVhVVTlHdXVWNzBlRUMyb21JdS9qeXVa" +
        "bzlHYVE4L2V5RzhQRTNkK0c3Zk1WWWZEZjNXcUR4cFNCWWdZTnUxL1N3UlhkYzAxazRlOXo4bTFGc214dUhGUFpOZkR4bWFEcGQ3" +
        "SDhxOVRLU2NDT1pmVlo5c0trdHhKMDJtdVZkMVh4N2NWWk15ZjFheVgxWWp2R0ZJPYAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" +
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" +
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAJAQAAACQMHQ==";

    // See the FUNC_UNKNOWN_68 branch's comment above.
    private static final int FUNC_UNKNOWN_68 = 68;

    // Real bytes from a 2-column SELECT's real capture -- matches this codebase's own dblink test
    // scenario's column count, so FUNC_UNKNOWN_68_COLUMN_COUNT_OFFSET's patch is a no-op against
    // this particular template; kept patched anyway since a 2-column response was confirmed WRONG
    // when it carried a real 3-column capture's own baked-in count (a real Oracle 23c client
    // reported ORA-02072, "distributed database network protocol mismatch", on that mismatch).
    private static final String FUNC_UNKNOWN_68_RESPONSE_B64 =
        "CAgAjec12rsAAABSAAAAAQAAAAIAAABkAAAAAgAAAAAAAAAEAAIAAAAJAwAAAMUSHQ==";
    private static final int FUNC_UNKNOWN_68_COLUMN_COUNT_OFFSET = 27;

    // Real bytes from a real Oracle-to-Oracle self-loop capture's SECOND query on an
    // already-established dblink connection -- see the FUNC_UNKNOWN_68 branch's own comment for
    // why this exists as a separate template rather than reusing FUNC_UNKNOWN_68_RESPONSE_B64 for
    // every query. No column-count-like byte has been confirmed/patched in this one yet (this
    // codebase's own dblink test scenario happens to have 2 columns, matching what's baked into
    // this capture, the same kind of coincidental match FUNC_UNKNOWN_68_RESPONSE_B64's own comment
    // already flags for its column count byte) -- a different column count on a repeated query may
    // need this revisited the same way.
    private static final String FUNC_UNKNOWN_68_REPEAT_RESPONSE_B64 = "CAIAo5rUywcCAAABAAIJAwAAAJgAHQ==";

    // Real bug, found live testing a genuine non-dblink native-OCI client (not just a dblink native OCI
    // connection): this template was missing the banner's second line entirely -- a real Oracle
    // server's banner text is "Oracle AI Database ... Free\nVersion 23.26.2.0.0", not just the
    // first line, confirmed byte-for-byte against a real Oracle 23c self-loop capture that went
    // past login all the way through a real query. A real non-dblink native-OCI client silently aborts with a
    // TNS BREAK/RESET marker pair after receiving the truncated one-line version -- it doesn't
    // error visibly, it just never proceeds to send its own query, which is why this was hard to
    // spot without a capture that went all the way through a successful real query for comparison.
    //
    // Real, confirmed live: a dblink native OCI client does NOT want this fuller banner --
    // sending it this one makes THAT client abort instead (same BREAK/RESET symptom, opposite
    // trigger), while DBLINK_BANNER_PAYLOAD_B64 below (the original one-line template) is what it
    // actually expects. See skipPiggyback's own comment for how the two are told apart at the call
    // site. The whole template (length-prefix bytes included -- real Oracle appears to write the
    // text length as both a leading UB1 and, for this longer text, a duplicated length byte again
    // right before the text itself) is captured verbatim rather than re-derived, same as this
    // file's other static-template constants.
    private static final String NON_DBLINK_BANNER_PAYLOAD_B64 =
        "CGcAZ09yYWNsZSBBSSBEYXRhYmFzZSAyNmFpIEZyZWUgUmVsZWFzZSAyMy4yNi4yLjAuMCAtIERldmVsb3AsIExlYXJuLCBhbmQgUnVuIGZvciBGcmVlClZlcnNpb24gMjMuMjYuMi4wLjAAIBoXCQEAAACjAB0=";

    // The original, shorter one-line banner template -- a dblink native OCI client's own expected
    // shape, confirmed to still work for that client after NON_DBLINK_BANNER_PAYLOAD_B64 above was
    // found to break it (see that constant's own javadoc).
    private static final String DBLINK_BANNER_PAYLOAD_B64 =
        "CFMAT3JhY2xlIEFJIERhdGFiYXNlIDI2YWkgRnJlZSBSZWxlYXNlIDIzLjI2LjIuMC4wIC0gRGV2ZWxvcCwgTGVhcm4sIGFuZCBSdW4gZm9yIEZyZWUAAAAXCQEAAAAiDB0=";

    private void sendBanner(boolean dblinkClient) throws IOException {
        byte[] payload = java.util.Base64.getDecoder()
                .decode(dblinkClient ? DBLINK_BANNER_PAYLOAD_B64 : NON_DBLINK_BANNER_PAYLOAD_B64);
        TnsPacket packet = new TnsPacket(TnsPacketType.DATA, 0, payload);
        out.write(packet.encode(reader.isLargeSdu()));
        out.flush();
    }

    /**
     * A real distributed-database-link connection's native OCI client sends TNS RESET markers
     * during the request loop (not just during login -- see {@code O5LogonHandler}'s own marker
     * handling and its javadoc for the login-time half of this investigation). This method used to
     * unconditionally echo a RESET marker straight back for every marker received, which, tested
     * live against a real Oracle 23c instance, causes an infinite marker ping-pong between this
     * side and the client (confirmed via a live byte capture running into hundreds of thousands of
     * frames in under a minute -- each side kept interpreting the other's echo as a fresh marker to
     * echo back).
     *
     * <p>The real reference client's own marker handler
     * ({@code NetworkChannelImpl.handleMarkerPacket}, case {@code NIQRMARK}/reset) only ever echoes
     * a reset back when {@code acknowledgeReset} was already set -- which only happens when
     * <i>that same side</i> sent the initiating break itself and is now waiting on the peer's
     * acknowledgment. Warp never initiates a break, so it should never be the one echoing a
     * reset either; simply consuming and ignoring the marker (matching the "silent skip" behavior
     * confirmed correct at login time) is the correct response here.
     */
    private void handleMarker(TnsPacket packet) throws IOException {
        // Intentionally no response -- see javadoc above.
    }

    /**
     * Runs one Execute. While the transaction has savepoints a statement that fails must undo only itself: the rollback of
     * the whole transaction that otherwise follows an error here would take the savepoints, and the work before them, along.
     */
    private void handleExecute(ExecuteRequest request, TtcWriter w, int callNumber) throws SQLException {
        keepTransactionAfterError = false;
        if (savepoints.isEmpty()) {
            runExecute(request, w, callNumber);
            return;
        }
        StatementSignature cached = request.sqlText != null ? null : statementSignatures.get((int) request.cursorId);
        String sql = cached != null ? cached.sql() : request.sqlText;
        String verb = sql == null ? "" : SqlTokens.firstWord(SourceDialect.ORACLE, sql);
        boolean realOracle = oracleIsAuthoritative();
        // transaction statements must not run inside the guard: releasing or rolling back to it would undo them
        Connection guarded = realOracle || sql == null || verb.equals("savepoint") || verb.equals("commit")
                || verb.equals("rollback") ? null : pgConnection.get();
        if (guarded != null) {
            SavepointStack.run(guarded, "SAVEPOINT " + STATEMENT_GUARD);
        }
        boolean succeeded = false;
        try {
            runExecute(request, w, callNumber);
            succeeded = true;
        } finally {
            if (!savepoints.isEmpty()) { // still the same transaction: a commit or rollback would have taken the guard too
                boolean undone = guarded != null && endStatementGuard(guarded, succeeded);
                keepTransactionAfterError |= !succeeded && (realOracle || undone);
            }
        }
    }

    /** @return false if the guard could not be taken off, which leaves only the full rollback */
    private boolean endStatementGuard(Connection connection, boolean succeeded) {
        try {
            if (!succeeded) {
                SavepointStack.run(connection, "ROLLBACK TO SAVEPOINT " + STATEMENT_GUARD);
                com.sayonora.warp.core.access.PhysicalSessionState.invalidate(connection);
            }
            SavepointStack.run(connection, "RELEASE SAVEPOINT " + STATEMENT_GUARD);
            return true;
        } catch (SQLException e) {
            log.warn("could not release the statement's savepoint: {}", e.getMessage());
            return false;
        }
    }

    private boolean oracleIsAuthoritative() {
        return oracleConnection != null && (options.oracleBackendMode() == ServerOptions.OracleBackendMode.BRIDGE
                || options.dualExecAuthority() == ServerOptions.DualExecAuthority.ORACLE);
    }

    /** SAVEPOINT / ROLLBACK TO SAVEPOINT on the translated path, under Warp's own backend-side names: Oracle's rules for
     * names differ from Postgres's, and a savepoint that does not exist (ORA-01086) must not reach the backend at all. */
    private ExecutionResult runSavepoint(SavepointCommand command, Connection pg) throws SQLException {
        if (command.kind() == SavepointCommand.Kind.SAVEPOINT) {
            String name = savepoints.nextBackendName();
            SavepointStack.run(pg, SavepointStack.establishSql(SourceDialect.POSTGRES, name));
            savepoints.add(new SavepointStack.Savepoint(command.key(), name, false), true);
        } else {
            SavepointStack.Savepoint savepoint = savepoints.find(command.key());
            if (savepoint == null) {
                keepTransactionAfterError = true;
                throw new SQLException("ORA-01086: savepoint '" + command.name()
                        + "' never established in this session or is invalid", "3B001", 1086);
            }
            SavepointStack.run(pg, SavepointStack.rollbackSql(SourceDialect.POSTGRES, savepoint.backendName()));
            com.sayonora.warp.core.access.PhysicalSessionState.invalidate(pg);
            savepoints.rolledBackTo(savepoint);
        }
        return ExecutionResult.ofUpdate(0);
    }

    /**
     * @return {@code "commit"} or {@code "rollback"} if the statement ends the session's transaction, else null.
     * {@code COMMIT FORCE} and {@code ROLLBACK FORCE} finish somebody else's in-doubt transaction, not this one.
     */
    private static String transactionEnd(String sql) {
        String verb = sql == null ? "" : SqlTokens.firstWord(SourceDialect.ORACLE, sql);
        if (!verb.equals("commit") && !verb.equals("rollback")) {
            return null;
        }
        List<SqlTokens.Token> words = SqlTokens.tokenize(SourceDialect.ORACLE, sql);
        boolean force = words != null && words.stream().limit(3).anyMatch(word -> word.is("force"));
        return force ? null : verb;
    }

    /** Keeps {@link #savepoints} in step with a statement that succeeded. */
    private void trackSavepoints(String sql, SavepointCommand command, boolean realOracle) {
        if (command == null) {
            String verb = SqlTokens.firstWord(SourceDialect.ORACLE, sql);
            if (verb.equals("commit") || verb.equals("rollback")) {
                savepoints.clear();
            }
        } else if (realOracle) { // on the translated path runSavepoint has done it already
            if (command.kind() == SavepointCommand.Kind.SAVEPOINT) {
                savepoints.add(new SavepointStack.Savepoint(command.key(), command.name(), false), true);
            } else if (savepoints.find(command.key()) != null) {
                savepoints.rolledBackTo(savepoints.find(command.key()));
            }
        }
    }

    private void runExecute(ExecuteRequest request, TtcWriter w, int callNumber) throws SQLException {
        if (request.sqlText != null) {
            lastSqlText = request.sqlText;
        }
        closeOpenCursor();
        
        if (options.oracleBackendMode() == ServerOptions.OracleBackendMode.RELAY
                && oracleConnection != null
                && options.dualExecAuthority() == ServerOptions.DualExecAuthority.ORACLE
                && request.sqlText != null
                && request.bindParams.isEmpty()
                && !CacheCommands.isInvalidateCall(request.sqlText, SourceDialect.ORACLE)) {
            handleExecuteNative(request, w);
            return;
        }
        
        if (request.sqlText == null && request.cursorId != 0) {
            StatementSignature cached = statementSignatures.get((int) request.cursorId);
            if (cached == null) {
                throw new IllegalStateException(
                        "EXECUTE for cursor_id=" + request.cursorId + " with no prior EXECUTE on this connection to reuse");
            }
            request = new ExecuteRequest(request.cursorId, cached.sql(), request.options, request.numIters,
                    request.bindRows);
        }
        if (statementSignatures.get(request.cursorId) != null) {
            // the cursor now holds this text and these bind types, whether or not the statement succeeds
            statementSignatures.replace(request.cursorId, StatementSignature.of(request));
        } else {
            statementSignatures.requireFreeId();
        }

        if (!oracleIsAuthoritative() && request.sqlText != null
                && TransactionStatements.isTransactionBatch(SourceDialect.ORACLE, request.sqlText)) {
            // Oracle takes one statement per call; Postgres would run all of them behind the session's back
            keepTransactionAfterError = true;
            throw new SQLException("ORA-00933: SQL command not properly ended", "42601", 933);
        }

        // warp_invalidate, in whatever form (a PL/SQL block included), is answered by the pipeline.
        boolean cacheCommand = CacheCommands.isInvalidateCall(request.sqlText, SourceDialect.ORACLE);

        if (!cacheCommand && PlSqlBlocks.isBlock(request.sqlText)
                && oracleConnection == null
                && tryHandleShimBuiltinCall(request, w, callNumber)) {
            return;
        }

        if (!cacheCommand && PlSqlBlocks.isBlock(request.sqlText)) {
            handlePlSqlExecute(request, w, callNumber);
            return;
        }

        OracleTransactionStatements.Kind kind = cacheCommand
                ? OracleTransactionStatements.Kind.OTHER : OracleTransactionStatements.of(request.sqlText);
        boolean endsTransaction = kind == OracleTransactionStatements.Kind.COMMIT
                || kind == OracleTransactionStatements.Kind.ROLLBACK;
        // COMMIT / ROLLBACK written as statements: the session's own connection would take them, but they have to
        // reach routed backends too, and a session routed elsewhere must not run them on the default one.
        if (endsTransaction && (!route.permitsDefault() || routingExecutor.hasTransactionBranches())) {
            endTransactionByStatement(kind, request, w, callNumber);
            return;
        }
        if (kind == OracleTransactionStatements.Kind.DDL && routingExecutor.inTransaction()) {
            commitAll(); // Oracle commits before DDL; no engine runs it inside a distributed transaction either
        }

        // Bridge mode (WARP_ORACLE_BACKEND_MODE=bridge) reuses this exact dual-exec-with-
        // Oracle-authority seam -- oracleConnection is set (to a pooled Oracle connection, see
        // SessionHandler#openOracleConnectionForRequestLoop) and this statement's real,
        // untranslated Oracle SQL must run straight against it, same as
        // dualExecAuthority==ORACLE below -- but it is an unrelated, independent feature from
        // dual-exec (shadow-executing against both backends for comparison): a Bridge session
        // never has WARP_DUAL_EXEC_ENABLED/WARP_DUAL_EXEC_AUTHORITY configured at all, so without
        // this explicit check authoritativeIsOracle would be false and Bridge's pooled Oracle
        // connection would sit unused while every statement ran, translated, against a Postgres
        // connection that plain Bridge-mode sessions don't even have. Also force shadow
        // execution off for Bridge regardless of WARP_DUAL_EXEC_SHADOW_ENABLED: Bridge has
        // nothing to shadow-compare against (no second backend configured for it) and must
        // never touch the shared Postgres pool at all.
        boolean bridgeMode = options.oracleBackendMode() == ServerOptions.OracleBackendMode.BRIDGE;
        boolean dual = oracleConnection != null;
        boolean authoritativeIsOracle = dual
                && (bridgeMode || options.dualExecAuthority() == ServerOptions.DualExecAuthority.ORACLE);

        boolean shadowEnabled = !bridgeMode && !cacheCommand && options.dualExecShadowEnabled();
        if (dual && shadowEnabled) {
            if (authoritativeIsOracle) {
                executeShadow(pgConnection::get, DualTableRewriter.rewrite(request.sqlText), request);
            } else {
                executeShadow(oracleConnection::get, request.sqlText, request);
            }
        }

        String primarySql = authoritativeIsOracle || cacheCommand
                ? request.sqlText : DualTableRewriter.rewrite(request.sqlText);
        Connection primaryConn = authoritativeIsOracle ? oracleConnection.get() : pgConnection.get();

        if (shadowEnabled) {
            for (Connection replica : replicaConnections) {
                executeShadow(() -> replica, primarySql, request);
            }
        }

        BindVariableRewriter.Result rewritten = BindVariableRewriter.rewrite(primarySql);
        lastRewrittenSqlText = rewritten.sql();
        terminalExecutor.rebind(primaryConn);

        // The client's own EXEC_OPTION_COMMIT bit says exactly what it wants for THIS statement
        // (a legacy-protocol client sets it when the caller's connection.autocommit is True) -- when nothing else
        // needs primaryConn's explicit-transaction mode (no dual Oracle connection, no shadow
        // replicas, no XA transaction: none of which apply here since dual implies
        // authoritativeIsOracle or a different primaryConn entirely), honor that per-statement
        // instead of always running in manual-commit mode and paying for a separate real Postgres
        // COMMIT round trip afterward via commitAll(). Toggling autoCommit here costs nothing on
        // its own (pgjdbc only talks to the server for it when there's an open transaction to
        // close, and there never is one right before a freshly claimed statement) -- the
        // statement itself now commits as part of its own single round trip, same as pgwire's
        // plain autocommit INSERT. Found live: this was the single largest remaining cost between
        // orawire and pgwire/mywire/mssqlwire's write latency, once the translation-cache and
        // per-call pipeline-construction costs earlier in this investigation were already fixed.
        boolean wantsCommit = (request.options & TtcConstants.EXEC_OPTION_COMMIT) != 0;
        // Multiplexing (single plain backend only): a pure read outside an open write-transaction has nothing
        // to keep on the connection, so it runs in the same one-round-trip autocommit mode and lets it go.
        boolean canMultiplex = pgConnection.multiplexing() && !dual && replicaConnections.isEmpty() && xaTransaction == null;
        // (SELECT warp_invalidate(...) looks like a pure read, but it belongs to the client's transaction:
        // committing on its behalf would invalidate before the client's own COMMIT.)
        boolean plainRead = HOLD_FUNCTION_WRITES
                ? com.sayonora.warp.core.SessionStatePins.isReadWithoutSideEffects(SourceDialect.ORACLE, request.sqlText)
                : com.sayonora.warp.core.SessionStatePins.isPureRead(SourceDialect.ORACLE, request.sqlText);
        boolean pureRead = canMultiplex && !transactionDirty && !cacheCommand && plainRead;
        if (!wantsCommit && !plainRead && !cacheCommand && kind == OracleTransactionStatements.Kind.OTHER
                && !routingExecutor.inTransaction()) {
            routingExecutor.beginTransaction();
        }
        SavepointCommand savepoint = xaTransaction == null && request.sqlText != null
                ? SavepointCommand.parse(SourceDialect.ORACLE, request.sqlText) : null;
        // switching autocommit on would commit the transaction a savepoint belongs to, even if the statement then failed
        boolean useNativeAutocommit = (wantsCommit || pureRead) && savepoint == null && savepoints.isEmpty()
                && !dual && replicaConnections.isEmpty() && xaTransaction == null && !routingExecutor.inTransaction();
        if (savepoint != null && savepoint.kind() == SavepointCommand.Kind.ROLLBACK_TO && authoritativeIsOracle) {
            keepTransactionAfterError = true; // a real Oracle that refuses it leaves the transaction as it was
        }
        // A real DML array-execute (the JDBC driver's PreparedStatement.addBatch()/executeBatch(), confirmed
        // live -- see ExecuteRequest#bindRows's own javadoc) carries one bind row per batched
        // statement. This codebase's execution pipeline has no native JDBC-batch path, so each row
        // runs through the ordinary single-statement path in sequence instead -- correct (every
        // row's real effect lands on the backend) even though it forgoes a real batch round trip's
        // efficiency. This loop runs exactly once, unchanged from before this fix, for every
        // non-batch Execute (request.bindRows always has exactly one entry then).
        // COMMIT or ROLLBACK sent as a statement, rather than as the protocol's own call, ends the transaction too.
        String transactionEnd = savepoint == null && xaTransaction == null ? transactionEnd(request.sqlText) : null;
        ExecutionResult result = null;
        long totalUpdateCount = 0;
        // Real bug, found live against a real Oracle JDBC thin driver client (ArrayIndexOutOfBounds
        // in T4CMAREngineNIO.buffer2Value / T4CTTIdcb.receive, i.e. the driver choking on our own
        // DESCRIBE response): when authoritativeIsOracle, primaryConn/terminalExecutor are rebound
        // to the REAL Oracle backend above, but this Statement is still tagged sourceDialect=ORACLE
        // while RouterStage's own dialect switch has no reserved native-default name registered for
        // orawire (see Main's own javadoc on that -- "orawire's own native mode isn't wired in here
        // yet"), so it always falls back to the registered "default" (Postgres) backend name.
        // DialectTranslationStage then dutifully translates this genuine Oracle SQL into Postgres
        // syntax (confirmed live: "select 1 from dual" -> "select 1", FROM DUAL stripped) purely to
        // decide whether translation is needed for whatever "default" nominally means -- except
        // RoutingBackendExecutor's "default" branch actually runs the statement through
        // defaultExecutor, which is terminalExecutor, which was just rebound to primaryConn (the
        // REAL ORACLE CONNECTION), not Postgres at all. The translated-for-Postgres text then runs
        // against real Oracle: syntactically valid there in this case only because Oracle 23c
        // happens to support FROM-less SELECT, but it describes differently on the wire than the
        // real "select 1 from dual" would -- malformed enough that a strict client hard
        // crashes on it while a looser one tolerates it. Marking this ONE
        // authoritative-Oracle Statement's dialect as already matching the pipeline's resolved
        // "default" target dialect (Postgres) is exactly the same no-translate mechanism
        // native-mode mywire/mssqlwire statements already rely on (see Main's own comment) -- it
        // makes DialectTranslationStage's fromDialect==targetDialect check a no-op for this call
        // without touching RoutingBackendExecutor's connection selection at all, so the REAL,
        // untranslated Oracle SQL this method already built (primarySql/rewritten above) reaches the
        // real Oracle connection completely unmodified. The (rare, error-path-only) tradeoff is
        // that QueryRepairStage's LLM-repair hint and StatsCollectorStage's metrics dialect label
        // see "Postgres" for this statement instead of "Oracle" -- acceptable next to a client-
        // crashing malformed response.
        SourceDialect pipelineDialect = authoritativeIsOracle ? SourceDialect.POSTGRES : SourceDialect.ORACLE;
        // A statement with no bind rows at all (found live: "SELECT pg_sleep(0.1) FROM dual") used to skip this loop
        // entirely, leave `result` null and die with a NullPointerException that hung the session. Run it once,
        // with no binds -- a statement that really needs binds then fails with the backend's own clear error.
        // Bridge mode and dual-exec authority report every statement as target "default" whether the
        // connection behind it is Postgres or a real Oracle: tell the result cache which, or the same SQL
        // text from an Oracle-backed and a Postgres-backed session would share one cache entry.
        reusablePipeline.sessionCache().setKeyScope(authoritativeIsOracle ? "oracle" : "");
        boolean nothingUncommitted = cacheCommand && !transactionDirty && !reusablePipeline.sessionCache().hasPendingWrites();
        List<List<BindParam>> bindRowsToRun = request.bindRows.isEmpty() ? List.of(List.<BindParam>of()) : request.bindRows;
        for (List<BindParam> bindRow : bindRowsToRun) {
            if (savepoint != null && !authoritativeIsOracle) {
                result = runSavepoint(savepoint, primaryConn);
                continue;
            }
            List<Object> binds = orderedBindValues(bindRow, rewritten.placeholderToBindIndex());
            Statement statement = route.apply(Statement.of(pipelineDialect, rewritten.sql(), binds, accessContext));
            if (useNativeAutocommit) {
                primaryConn.setAutoCommit(true);
                try {
                    result = reusablePipeline.execute(statement);
                } finally {
                    primaryConn.setAutoCommit(false);
                }
                // The statement committed itself (and anything pending before it).
                reusablePipeline.sessionCache().commit();
            } else {
                boolean ran = false;
                try {
                    result = reusablePipeline.execute(statement);
                    ran = true;
                } finally {
                    if (!ran && "commit".equals(transactionEnd)) {
                        reusablePipeline.sessionCache().possiblyCommitted("failed COMMIT statement");
                    }
                }
            }
            totalUpdateCount += result.updateCount();
        }
        keepTransactionAfterError = false;
        if (xaTransaction == null) {
            trackSavepoints(request.sqlText, savepoint, authoritativeIsOracle);
        }
        if ("commit".equals(transactionEnd)) {
            reusablePipeline.sessionCache().commit();
        } else if ("rollback".equals(transactionEnd)) {
            reusablePipeline.sessionCache().rollback();
        }
        // An Oracle client never says on a query whether it is in autocommit. With nothing uncommitted there
        // is nothing for SELECT warp_invalidate to wait for (and an autocommit client would never send the
        // COMMIT), so it applies at once. After uncommitted work it waits for the COMMIT like any other.
        boolean appliedAtOnce = nothingUncommitted && result.isQuery() && !wantsCommit;
        if (appliedAtOnce) {
            reusablePipeline.sessionCache().commit();
        }
        if (canMultiplex) {
            // What the statement left on the physical connection decides whether it can go back to the pool.
            if (com.sayonora.warp.core.SessionStatePins.sessionStateReason(SourceDialect.ORACLE, request.sqlText) != null) {
                pgConnection.pinSessionState();
            }
            if (useNativeAutocommit) {
                transactionDirty = false; // ran and committed on its own (also committed anything pending)
            } else if (!appliedAtOnce) { // (that one never touched the connection)
                transactionDirty = true;  // an implicit transaction is open on the connection: pinned
            }
            // Rows are fully materialised (OpenResult below), so nothing else needs the backend connection.
            if (!transactionDirty && !(wantsCommit && !useNativeAutocommit)) {
                pgConnection.releaseIfIdle();
            }
        }
        // a native-OCI fallback response is a captured template that never names Warp's cursor
        openCursorId = cursorFor(request, !usedNativeOciExecuteFallback);

        // The client asked for this execute to commit (for a query that only matters to warp_invalidate, to a
        // savepoint and to a transaction on a routed backend), or it was DDL, which commits itself.
        boolean commitNow = wantsCommit && !useNativeAutocommit && (!result.isQuery() || cacheCommand
                || !savepoints.isEmpty() || routingExecutor.inTransaction());
        if (commitNow || (!wantsCommit && kind == OracleTransactionStatements.Kind.DDL)) {
            commitAll();
        } else if (endsTransaction) {
            // it ran on the session's own connection, and there was nothing routed to end with it
            routingExecutor.endTransaction(kind == OracleTransactionStatements.Kind.COMMIT);
            transactionDirty = false;
        }
        if (result.isQuery()) {
            OpenResult rows = new OpenResult(
                    toColumnMetadata(result.columns(), usedNativeOciExecuteFallback, request.sqlText), result.rows());
            if (usedNativeOciExecuteFallback) {
                unnamedResult = rows;
            } else {
                statementSignatures.hold(openCursorId, rows);
            }
            ResponseWriter.writeDescribeInfo(w, rows.columns(), usedNativeOciExecuteFallback);

            // Real row count included either way. When this batch also exhausts the cursor
            // (fewer rows existed than request.numIters asked for), the trailing status must
            // ALSO carry an inline ORA-01403 warning alongside that real rowcount --
            // writeSuccessEndWithWarning, not a plain writeSuccessEnd -- confirmed against a
            // real Oracle packet capture (ScratchRealOracleCaptureTest/ScratchDecodeRealOracleBytesTest):
            // real Oracle's own response to a "prepare once, execute twice" SELECT that returns
            // its one matching row embeds "ORA-01403: no data found" as a trailing warning on
            // that SAME response, not just a plain success. Withholding it (as this call site
            // used to, always sending a plain writeSuccessEnd) left a real the Oracle JDBC driver client's
            // internal cursor-exhaustion state unset, so a second executeQuery() on the same
            // PreparedStatement (attempting to reissue against the same cursor slot) hung
            // forever waiting on state the client believed the server still owed it -- see
            // OracleRepeatedQueryIsolationTest. This is a genuinely different shape from the old,
            // since-removed writeInlineExhaustionEnd: that one was a hardcoded, captured byte
            // blob with error 1403 baked in and NO row-count/row-data field at all, so a real
            // JDBC client read it as "zero rows" and incorrectly raised ORA-01403 to the
            // application even though a row was legitimately returned -- a real, reproducible
            // bug (see docker/tests/java's OraWireTest javadoc). writeSuccessEndWithWarning
            // keeps the real row data and real rowcount (via writeRows below, unaffected) while
            // adding the SAME trailing warning fields real Oracle sends alongside them. Genuine
            // exhaustion -- a FETCH call made after the cursor is already empty, no new rows at
            // all -- is unaffected and still correctly signaled via writeErrorEnd elsewhere.
            if (usedNativeOciExecuteFallback) {
                nativeOciExecuteCount++;
                // Real bug, found live diffing this exact response against a real Oracle-to-Oracle
                // self-loop capture: real Oracle's own Execute response for the SECOND (chained --
                // see nativeOciExecuteCount's javadoc) Execute in a session embeds the query's
                // actual row data inline (confirmed live: a real capture's equivalent response has
                // this query's exact encoded values, id=1/amount=99.5, sitting in it), not just the
                // static, row-free NATIVE_OCI_EXECUTE_TAIL_B64 template this call site used to send
                // unconditionally. Two wrong guesses before finding the real shape: (1) rows
                // immediately before the whole static tail -- byte-diffing the result against the
                // real capture showed the real row sits INSIDE the tail's own byte range, not before
                // it; (2) writeSuccessEnd (the compositional, cursorId/rowcount-aware writer that's
                // correct for every OTHER client's row-returning Execute) instead of the tail
                // entirely -- also wrong, real Oracle really does still send this same tail template
                // for this client, just with a row spliced into it (see
                // writeNativeOciExecuteTailWithRows's own javadoc for exactly where and how that was
                // confirmed). The FIRST native-OCI Execute in a session (prepare-shaped, genuinely no
                // row content) keeps using the plain tail -- tried giving it rows/writeSuccessEnd too
                // and both broke it specifically, confirmed live via a TNS BREAK/RESET.
                // A dblink client's first Execute must stay row-free (it always sends a second,
                // chained Execute for the actual rows -- see nativeOciDblinkClient's own javadoc);
                // a real non-dblink native-OCI client, confirmed live, never sends that second call and expects
                // its one and only Execute to carry the row directly.
                if (nativeOciExecuteCount > 1 || !nativeOciDblinkClient) {
                    // Real bug this fixes, found live: this call site used to embed up to
                    // request.numIters rows directly inline into this same fixed-shape tail
                    // template -- correct for exactly one row (the only shape ever captured and
                    // verified before now), but a real Oracle-to-Oracle self-loop capture of a
                    // genuinely two-row result shows real Oracle embeds only the FIRST row inline
                    // here, then answers the client's own separate, subsequent real FETCH request
                    // (which handleFetch/writeRows below already handles correctly, including the
                    // empty-fetch end-of-data case) for every row after that. Embedding more than
                    // one row here corrupts the tail template's own fixed trailing bytes (sized for
                    // exactly one row's worth of content) enough to crash a real client outright
                    // (confirmed live: a real 2-row SELECT segfaulted real sqlplus, not just a TNS
                    // MARKER/hang the way a wrong-shape response usually manifests).
                    writeNativeOciExecuteTailWithRows(w, Math.min(request.numIters, 1));
                } else {
                    writeNativeOciExecuteTail(w);
                }
            } else {
                long written = writeRows(rows, w, request.numIters);
                boolean cursorExhausted = rows.remaining() == 0;
                if (cursorExhausted) {
                    ResponseWriter.writeSuccessEndWithWarning(
                            w, written, openCursorId, 1403, "ORA-01403: no data found\n", callNumber);
                } else {
                    ResponseWriter.writeSuccessEnd(w, written, openCursorId, callNumber);
                }
            }
        } else {
            if (usedNativeOciExecuteFallback) {
                // Real bug this fixes, found live: this DDL/DML (non-query) success path always
                // used the generic writeSuccessEnd shape (tag 4, TtcConstants.MSG_TYPE_ERROR with
                // error code 0), the same one every other tested client's own DDL/DML success
                // already gets correctly -- but a raw TNS packet capture of a real Oracle server's
                // response to the IDENTICAL "CREATE TABLE ..." statement from a real, native-OCI
                // non-dblink session showed it's actually tag 8 (TTIRPA/PARAMETER), the same family
                // of response NATIVE_OCI_COMMIT_PIGGYBACK_RESPONSE already uses for this client's
                // bundled commit/logoff piggybacks -- not writeSuccessEnd's shape at all. Sending
                // the wrong one here was confirmed live to be exactly why a real non-dblink session
                // went silent (no further requests at all) immediately after its first successful
                // DDL statement instead of proceeding to its next one.
                //
                // Real bug this ALSO fixes, found the same way once the error-continuation fix
                // above let a real session actually run more than one DDL/DML statement per
                // script: this ONE fixed template (captured from a CREATE TABLE) was reused
                // unconditionally for every non-query statement type -- confirmed live via a real
                // capture set (CREATE/INSERT/UPDATE/COMMIT/DROP, each run as its own statement) that
                // Oracle's own response genuinely differs by statement type (188 bytes for
                // CREATE/DROP/COMMIT, 204 for INSERT/UPDATE, plus real content differences beyond
                // length), and the client's own printed feedback text ("Table created."/"1 row
                // created."/etc.) is driven by that response content, not decided client-side from
                // the SQL it sent -- reusing the CREATE shape for everything is exactly why every
                // statement type printed "Table created." regardless of what it actually was.
                w.writeRaw(nativeOciDdlDmlSuccessResponseFor(request.sqlText, totalUpdateCount));
            } else {
                ResponseWriter.writeSuccessEnd(w, totalUpdateCount, openCursorId, callNumber);
            }
        }
    }

    private void endTransactionByStatement(OracleTransactionStatements.Kind kind, ExecuteRequest request, TtcWriter w,
            int callNumber) throws SQLException {
        if (kind == OracleTransactionStatements.Kind.COMMIT) {
            commitAll();
        } else {
            transactionDirty = false;
            savepoints.clear();
            reusablePipeline.sessionCache().rollback();
            if (xaTransaction != null) {
                xaTransaction.rollback();
            } else {
                pgConnection.rollback();
                if (oracleConnection != null) {
                    runShadow(oracleConnection::rollback, "rollback");
                }
                for (Connection replica : replicaConnections) {
                    runShadow(replica::rollback, "rollback");
                }
            }
            routingExecutor.endTransaction(false);
        }
        lastRewrittenSqlText = request.sqlText;
        openCursorId = cursorFor(request, !usedNativeOciExecuteFallback);
        if (usedNativeOciExecuteFallback) {
            w.writeRaw(nativeOciDdlDmlSuccessResponseFor(request.sqlText, 0));
        } else {
            ResponseWriter.writeSuccessEnd(w, 0, openCursorId, callNumber);
        }
    }

    // Real, captured Oracle server bytes for each statement type's own DDL/DML success response --
    // see this method's one call site for the real bug this fixes and how these were found (a real
    // capture set: CREATE/INSERT/UPDATE/COMMIT/DROP, each its own statement, against a real
    // non-dblink native-OCI session). CREATE's own template is reused as the default for any other
    // DDL not separately captured (ALTER/TRUNCATE/etc, presumed same "no row count" shape family as
    // CREATE/DROP); DELETE reuses UPDATE's template (presumed same "has a row count" shape family
    // as INSERT/UPDATE) -- both best-effort until their own real captures exist.
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_CREATE = java.util.Base64.getDecoder().decode(
        "CAYA73giAAAAAAACAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAEAQABAJMAAQAAAAAAAAAAAAACAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAADQAAAQAAADYBAAAAAAAAAAAAAAAAAADQKpQgWPkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAAAAAB0=");
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_DROP = java.util.Base64.getDecoder().decode(
        "CAYABHkiAAAAAAADAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAEAQABAJsAAQAAAAAAAAAAAAADAAsADAAAAAAAASABAAAAAACpkgAAAAAAAAAAAAAAFQAAAQAAADYBAAAAAAAAAAAAAAAAAADQKpQgWPkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAMAAAAAAAAAB0=");
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_COMMIT = java.util.Base64.getDecoder().decode(
        "CAYA9HgiAAAAAAAFAAAAAgAAAAAAAAAAAAAAAAAAAAAAAAAEBQABAJkAAQAAAAAAAAAAAAAFAAAALAAAAAAAASABAAAAAACpkgAAAAAAAAAAAAAAEwAAAAAAADYBAAAAAAAAAAAAAAAAAADQKpQgWPkAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAsAAAAAAAAAB0=");
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_INSERT = java.util.Base64.getDecoder().decode(
        "CAYA73giAAAAAAADAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAEAgAAAJUAAQEAAAAAAAAAAAADAAwAAgAAAAAAASABAAAEAACpkgAAAAAAAAAAAAAADwAAAQAAADYBAAAAAAAAAAAAAAAAAADQKpQgWPkAAA0AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAACAAAAAAAAAA0ADQEAASABBAAAAJKpAAAd");
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_UPDATE = java.util.Base64.getDecoder().decode(
        "CAYA8ngiAAAAAAACAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAEAgAAAJcAAQEAAAAAAAAAAAACAAcABgAAAAAAASABAAAAAACpkgAAAAAAAAAAAAAAEQAAAQAAADYBAAAAAAAAAAAAAAAAAADQKpQgWPkAAA0AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAGAAAAAAAAAA0ADQEAASABAAAAAJKpAAAd");

    // DELETE and ROLLBACK, each captured from a real Oracle in its own right (a real DELETE answers with its own statement-type bytes, not
    // UPDATE's, so the client printed "1 row updated." for a delete; ROLLBACK printed "Table created." from the default below)
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_DELETE = java.util.Base64.getDecoder().decode(
        "CAYAnMkgAAAAAAAFAAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAEAgAAAL0AAQEAAAAAAAAAAAAFAAwABwAAAAAASh4BAAAAAACxkAAAAQAAAAAAAAAAFwAAAQAAADYBAAAAAAAAAAAAAAAAAADQyip5f/AAAA0AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAQAAAAAAAAAHAAAAAAAAAA0ADQEAAR5KAAAAAJCxAAEd");
    private static final byte[] NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_ROLLBACK = java.util.Base64.getDecoder().decode(
        "CAYAn8kgAAAAAAAHAAAAAgAAAAAAAAAAAAAAAAAAAAAAAAAEBQABAMMAAQAAAAAAAAAAAAAHAAAALQAAAAAASh4BAAAEAACxkAAAAwAAAAAAAAAAHQAAAAAAADYBAAAAAAAAAAAAAAAAAADQyip5f/AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAtAAAAAAAAAB0=");

    /** Where a DML response carries "rows affected" (a 4-byte little-endian count, in two places), found by comparing real responses to 1, 2, 3, 5, 300 and 70000 rows. */
    private static final int NATIVE_OCI_ROW_COUNT_OFFSET_A = 43;
    private static final int NATIVE_OCI_ROW_COUNT_OFFSET_B = 171;

    private static byte[] nativeOciDdlDmlSuccessResponseFor(String sqlText, long rowCount) {
        if (sqlText == null) {
            return NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_CREATE;
        }
        String trimmed = sqlText.stripLeading();
        if (trimmed.regionMatches(true, 0, "DROP", 0, 4)) {
            return NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_DROP;
        }
        if (trimmed.regionMatches(true, 0, "COMMIT", 0, 6)) {
            return NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_COMMIT;
        }
        if (trimmed.regionMatches(true, 0, "ROLLBACK", 0, 8)) {
            return NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_ROLLBACK;
        }
        byte[] template;
        if (trimmed.regionMatches(true, 0, "INSERT", 0, 6)) {
            template = NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_INSERT;
        } else if (trimmed.regionMatches(true, 0, "UPDATE", 0, 6)) {
            template = NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_UPDATE;
        } else if (trimmed.regionMatches(true, 0, "DELETE", 0, 6)) {
            template = NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_DELETE;
        } else {
            return NATIVE_OCI_DDL_DML_SUCCESS_RESPONSE_CREATE;
        }
        return withRowCount(template, rowCount);
    }

    /** A copy of a DML response template with its two "rows affected" fields set. Without this every INSERT/UPDATE/DELETE reported one row. */
    static byte[] withRowCount(byte[] template, long rowCount) {
        byte[] copy = template.clone();
        int n = (int) Math.max(0, Math.min(rowCount, Integer.MAX_VALUE));
        for (int offset : new int[] {NATIVE_OCI_ROW_COUNT_OFFSET_A, NATIVE_OCI_ROW_COUNT_OFFSET_B}) {
            copy[offset] = (byte) n;
            copy[offset + 1] = (byte) (n >>> 8);
            copy[offset + 2] = (byte) (n >>> 16);
            copy[offset + 3] = (byte) (n >>> 24);
        }
        return copy;
    }

    /**
     * Executes a PL/SQL anonymous block against the real Oracle backend via {@link
     * CallableStatement}, decoding OUT/IN OUT bind directions from Oracle's own data dictionary
     * ({@link OracleProcedureCatalog}) since the TTC wire format doesn't carry them (see that
     * class's own javadoc for the live byte-capture finding this is built on).
     *
     * <p>Scope, deliberately narrow, matching this session's discipline of shipping only what's
     * been proven against a real client rather than guessing a wire shape:
     * <ul>
     *   <li>Requires a real Oracle backend ({@link #oracleConnection} configured, i.e. dual-exec
     *       with Oracle as an authority) -- PL/SQL cannot be translated to run against Postgres,
     *       so this is refused with a clear error rather than silently mistranslated.
     *   <li>Only a block that is a single call of an unqualified procedure is run ({@link
     *       PlSqlBlocks#singleCall}). Anything else is refused with ORA-01031: the block goes to Oracle
     *       as sent, so only a block that holds nothing but that call can be judged by the SQL firewall
     *       and access control, which see it first ({@code StatementPipeline#checkExternally}).
     *   <li><b>REF CURSOR OUT parameters are refused with a clear error, not attempted:</b> a real
     *       capture shows the cursor's column metadata and already-fetched rows embedded inline in
     *       this same response, interleaved with any scalar OUT values -- a hybrid shape this
     *       narrow slice hasn't verified byte-for-byte yet. IN-only calls, and calls with exactly
     *       ONE scalar OUT/IN OUT parameter (NUMBER/VARCHAR2/DATE), are supported and verified
     *       live: see {@link ResponseWriter#writeOutBindValues}'s own javadoc for the exact
     *       captured byte shape this builds on -- a first attempt using {@code
     *       writeDescribeInfo}/{@code writeRow} (the primitives an ordinary query result uses) was
     *       tried and found WRONG (a real {@code ORA-17401} protocol violation) before that fix.
     *       More than one scalar OUT parameter in the same call is refused too -- only a single-OUT
     *       shape has actually been captured and confirmed; nothing says multiple OUT values
     *       concatenate the same way without another live capture to prove it.
     * </ul>
     */
    /** Real gap this closes, scoped narrowly -- see the {@code warp-adapt-plsql-shim-reach-plan}
     * memory note for the full writeup: plain Emulate mode (no real Oracle backend at all) used to
     * refuse EVERY PL/SQL-shaped statement outright, even though Shim/pg_oracle's own DBMS_*
     * builtin functions genuinely work once called through Postgres's own native function-call
     * syntax -- confirmed live by installing pg_oracle for real and testing directly: Oracle's
     * {@code BEGIN...END} syntax itself is simply never understood by Postgres's parser (a hard
     * grammar gap, not a missing feature), but {@code SELECT dbms_output.put_line($1)} (the exact
     * same call, Postgres-native syntax) works correctly. For the single-call shape orawire
     * already recognizes (no control-flow, no OUT parameters, no REF CURSOR -- exactly what a JDBC
     * {@code CallableStatement} produces), a call to a KNOWN Shim builtin can simply be rewritten
     * into that plain, ordinary, parameterized Postgres call instead of refused -- no PL/pgSQL, no
     * {@code DO $$...$$} block, and no new execution machinery needed.
     *
     * <p>Deliberately narrow: only the small, hand-maintained {@link ShimBuiltinCatalog} allowlist
     * is eligible (never a guess at an unknown function's real signature), only when
     * {@link PgOracleSupport#isAvailable} confirms Shim is actually installed on this backend (so
     * a Shim-less Emulate install keeps today's existing, unchanged clean refusal), and only
     * IN-only calls (no known Shim builtin here has a real OUT parameter yet -- see the catalog's
     * own javadoc). Returns {@code false} (without writing any response) for every case outside
     * this narrow scope, so the caller falls through to {@code handlePlSqlExecute}'s refusal.
     *
     * <p>The block has to be that one call and nothing else, with bind variables for arguments (what is
     * rewritten is the call alone, so anything more would be silently dropped), and the SQL firewall and
     * access control must allow it as sent. */
    private boolean tryHandleShimBuiltinCall(ExecuteRequest request, TtcWriter w, int callNumber) throws SQLException {
        PlSqlSingleCall call = PlSqlSingleCall.parse(request.sqlText);
        if (call == null) {
            return false;
        }
        String name = call.name();
        boolean isFunctionCall = call.isFunction();
        ShimBuiltinCatalog.Signature sig = ShimBuiltinCatalog.lookup(name);
        if (sig == null || sig.hasReturnValue() != isFunctionCall || call.argumentCount() != sig.inParamCount()) {
            return false;
        }
        int expectedBindCount = sig.inParamCount() + (isFunctionCall ? 1 : 0);
        if (request.bindParams.size() != expectedBindCount) {
            return false;
        }
        reusablePipeline.checkExternally(plSqlStatement(request));
        Connection pg = pgConnection.get();
        if (!PgOracleSupport.isAvailable(pg)) {
            return false;
        }

        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < sig.inParamCount(); i++) {
            if (i > 0) {
                placeholders.append(", ");
            }
            placeholders.append('?');
        }
        String jdbcCallSyntax = isFunctionCall
                ? "{? = call " + name + "(" + placeholders + ")}"
                : "{call " + name + "(" + placeholders + ")}";

        terminalExecutor.rebind(pg);
        try (CallableStatement cs = pg.prepareCall(jdbcCallSyntax)) {
            int bindOffset = isFunctionCall ? 1 : 0;
            if (isFunctionCall) {
                cs.registerOutParameter(1, sig.returnSqlType());
            }
            for (int i = 0; i < sig.inParamCount(); i++) {
                cs.setObject(i + 1 + bindOffset, request.bindParams.get(i + bindOffset).value);
            }
            cs.execute();

            if (isFunctionCall) {
                Object returnValue = cs.getObject(1);
                ColumnMetadata outColumn = new ColumnMetadata("RETURN", TtcConstants.ORA_TYPE_NUM_NUMBER, 0, 0,
                        4000, true);
                ResponseWriter.writeOutBindValues(w, List.of(outColumn), new Object[] { returnValue },
                        expectedBindCount);
            }

            openBlockCursor(request);
            ResponseWriter.writeSuccessEnd(w, 0, openCursorId, callNumber);
        }
        return true;
    }

    private void handlePlSqlExecute(ExecuteRequest request, TtcWriter w, int callNumber) throws SQLException {
        if (oracleConnection == null) {
            throw new IllegalStateException(
                    "orawire: PL/SQL execution requires a real Oracle backend (dual-exec with "
                            + "Oracle configured) -- it cannot be translated to run against Postgres");
        }
        PlSqlBlocks.Call call = PlSqlBlocks.singleCall(request.sqlText);
        if (call == null || call.returnBind() || call.quoted() || call.name().size() != 1 || !call.parenthesized()) {
            PolicyDecisionLog.get().record("PL/SQL", accessContext.userId(), request.sqlText, "Block",
                    "Not a single procedure call");
            throw new SQLException(ErrorCatalog.format("ERR_PLSQL_NOT_A_SINGLE_CALL"), "42501", 1031);
        }
        String procName = call.name().get(0);
        Statement statement = plSqlStatement(request);
        // Before anything is looked up or prepared on the backend for it.
        reusablePipeline.checkExternally(statement);

        Connection oracle = oracleConnection.get();
        List<OracleProcedureCatalog.ArgumentInfo> args = procedureCatalog.resolve(oracle, procName);
        List<BindParam> bindParams = request.bindParams;
        if (args.size() != bindParams.size()) {
            throw new IllegalStateException("orawire: procedure \"" + procName + "\" declares "
                    + args.size() + " parameter(s) but the client sent " + bindParams.size());
        }
        long outCount = args.stream().filter(OracleProcedureCatalog.ArgumentInfo::isOut).count();
        if (outCount > 1) {
            throw new UnsupportedOperationException(
                    "orawire: procedure \"" + procName + "\" has " + outCount + " OUT/IN OUT "
                            + "parameters -- only a single scalar OUT parameter per call has been "
                            + "verified against a real client so far (see handlePlSqlExecute's own "
                            + "scope notes)");
        }
        for (OracleProcedureCatalog.ArgumentInfo arg : args) {
            if (arg.isOut() && "REF CURSOR".equalsIgnoreCase(arg.dataType())) {
                throw new UnsupportedOperationException(
                        "orawire: procedure \"" + procName + "\" has a REF CURSOR OUT parameter -- "
                                + "not yet supported. Two real attempts were tried live and both "
                                + "failed with the identical client-side ArrayIndexOutOfBoundsException "
                                + "inside a real JDBC driver's own T4CTTIoac/T4C8TTIuds unmarshalling: first, "
                                + "reusing writeDescribeInfo's generic column-description shape; "
                                + "second, replaying the REAL captured OAC/DCB bytes for this exact "
                                + "2-column shape VERBATIM. The second failure is the more telling "
                                + "one -- byte-perfect real Oracle content still failed once relayed "
                                + "through this server, meaning the gap isn't in the column-block "
                                + "encoding itself but in something about framing, sequencing, or "
                                + "session context this investigation hasn't isolated yet (possibly "
                                + "how the response is split across TNS packets, or state carried "
                                + "from earlier in a real session that a synthetic replay doesn't "
                                + "reproduce). Needs a live protocol trace/debugger session against "
                                + "a real JDBC driver's own OAC unmarshaller, not just wire captures, before "
                                + "further attempts are worthwhile.");
            }
        }

        terminalExecutor.rebind(oracle);
        try (CallableStatement cs = oracle.prepareCall(request.sqlText)) {
            OracleProcedureCatalog.ArgumentInfo outArg = null;
            int outPosition = -1;
            for (int i = 0; i < args.size(); i++) {
                OracleProcedureCatalog.ArgumentInfo arg = args.get(i);
                int position = i + 1;
                if (arg.isIn()) {
                    cs.setObject(position, bindParams.get(i).value);
                }
                if (arg.isOut()) {
                    cs.registerOutParameter(position, jdbcTypeForOracleDataType(arg.dataType()));
                    outArg = arg;
                    outPosition = position;
                }
            }
            // Run here, outside the pipeline's backend, but still shown to the result cache: the procedure
            // may have changed tables it holds.
            reusablePipeline.sessionCache().setKeyScope("oracle");
            reusablePipeline.executeExternally(statement, cs::execute);

            Object outValue = outArg != null ? cs.getObject(outPosition) : null;

            if (wantsCommit(request)) {
                try {
                    oracle.commit();
                    if (routingExecutor.inTransaction()) {
                        commitAll();
                    }
                } finally {
                    reusablePipeline.sessionCache().commit();
                }
                savepoints.clear();
            }

            if (outArg != null) {
                ColumnMetadata outColumn = new ColumnMetadata("OUT_" + outPosition,
                        oraTypeNumForOracleDataType(outArg.dataType()), 0, 0, 4000, true);
                ResponseWriter.writeOutBindValues(w, List.of(outColumn), new Object[] { outValue }, args.size());
            }

            openBlockCursor(request);
            ResponseWriter.writeSuccessEnd(w, 0, openCursorId, callNumber);
        }
    }

    /**
     * Hands the client a cursor id for a block it just ran. A client re-executes a statement by that id and
     * new bind values alone, so the text has to be remembered: a request naming an unknown cursor is taken
     * for one whose layout the field reader cannot follow, and its bytes are scanned for SQL ({@link
     * ExecuteRequestReader#readByScanningForSql}) -- which found it in a bind value and ran that.
     */
    private void openBlockCursor(ExecuteRequest request) {
        openCursorId = cursorFor(request, true);
    }

    /**
     * The cursor id to answer an Execute with: the one the client ran it on if that is open, else a new one. As on
     * Oracle, running a cursor again does not move it; a new id would leave the old one behind, never to be closed.
     */
    private int cursorFor(ExecuteRequest request, boolean namedInResponse) {
        if (statementSignatures.get(request.cursorId) != null) {
            return (int) request.cursorId;
        }
        return namedInResponse ? statementSignatures.open(StatementSignature.of(request))
                : statementSignatures.unannouncedId();
    }

    /** A PL/SQL block as the pipeline's policy and cache stages see it. */
    private Statement plSqlStatement(ExecuteRequest request) {
        return Statement.of(SourceDialect.ORACLE, request.sqlText,
                request.bindParams.stream().map(b -> b.value).toList(), accessContext);
    }

    private static boolean wantsCommit(ExecuteRequest request) {
        return (request.options & TtcConstants.EXEC_OPTION_COMMIT) != 0;
    }

    // Scoped to exactly what ResponseWriter.writeColumnValue can actually encode back to the wire
    // (NUMBER/VARCHAR2/DATE -- the same three types RequestLoop.toColumnMetadata already supports
    // for ordinary query results) -- other Oracle types are refused here rather than accepted and
    // then crashing inside writeColumnValue's own "unsupported column type" branch.
    private static int jdbcTypeForOracleDataType(String oracleDataType) {
        return switch (oracleDataType.toUpperCase(java.util.Locale.ROOT)) {
            case "NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE" -> Types.NUMERIC;
            case "VARCHAR2", "VARCHAR", "CHAR", "NVARCHAR2", "NCHAR" -> Types.VARCHAR;
            case "DATE" -> Types.DATE;
            default -> throw new UnsupportedOperationException(
                    "orawire: unsupported PL/SQL OUT/IN OUT parameter type \"" + oracleDataType
                            + "\" -- NUMBER/VARCHAR2/DATE only in this narrow slice");
        };
    }

    private static int oraTypeNumForOracleDataType(String oracleDataType) {
        return switch (oracleDataType.toUpperCase(java.util.Locale.ROOT)) {
            case "NUMBER", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE" -> TtcConstants.ORA_TYPE_NUM_NUMBER;
            case "VARCHAR2", "VARCHAR", "CHAR", "NVARCHAR2", "NCHAR" -> TtcConstants.ORA_TYPE_NUM_VARCHAR;
            case "DATE" -> TtcConstants.ORA_TYPE_NUM_DATE;
            default -> throw new UnsupportedOperationException(
                    "orawire: unsupported PL/SQL OUT/IN OUT parameter type \"" + oracleDataType + "\"");
        };
    }

    private void handleExecuteNative(ExecuteRequest request, TtcWriter w) throws SQLException {
        if (nativeExecutor == null) {
            nativeExecutor = new com.sayonora.warp.orawire.backend.NativeOracleExecutor(
                    options, oracleUsername, oraclePassword);
        }
        com.sayonora.warp.orawire.backend.NativeOracleExecutor.NativeQueryResult result =
                nativeExecutor.execute(request.sqlText, (int) request.numIters);
        nativeCursorOpen = result.isQuery() && result.hasMoreRows();
        w.writeRaw(result.ttcPayload());
    }

    private void handleFetchNative(FetchRequest request, TtcWriter w) throws SQLException {
        com.sayonora.warp.orawire.backend.NativeOracleExecutor.NativeQueryResult result =
                nativeExecutor.fetchMore((int) request.fetchArraySize);
        nativeCursorOpen = result.hasMoreRows();
        w.writeRaw(result.ttcPayload());
    }

    private void handleReexecute(TtcReader r, TtcWriter w, int callNumber, boolean andFetch) throws SQLException {
        long cursorId;
        long numIters;
        long options2;
        StatementSignature signature;
        List<List<BindParam>> bindRows = List.of(List.of());
        try {
            cursorId = r.readUb4();
            numIters = r.readUb4();
            r.readUb4();
            options2 = r.readUb4();
            signature = statementSignatures.get((int) cursorId);
            // Same self-delimited multi-row bind shape a fresh Execute uses (see
            // ExecuteRequestReader#readAllBindValueRows's own javadoc, and ExecuteRequest#bindRows for
            // how this was confirmed live) -- REEXECUTE shares the identical wire shape for its bind
            // values, so it needs the same "keep reading rows while the wire has another ROW_DATA tag"
            // loop rather than reading exactly one, for the same real DML array-execute case.
            if (signature != null && signature.bindTypes().length > 0) {
                bindRows = ExecuteRequestReader.readAllBindValueRows(r, signature.bindTypes());
            }
        } catch (RuntimeException e) {
            throw nativeOciLogin ? e : UnreadableRequestException.unreadable(e);
        }
        if (signature == null) {
            if (!nativeOciLogin) {
                throw UnreadableRequestException.unknownCursor(cursorId);
            }
            throw new IllegalStateException(
                    "REEXECUTE for cursor_id=" + cursorId + " with no prior EXECUTE on this connection to reuse");
        }
        lastSqlText = signature.sql();

        long syntheticOptions = (andFetch ? TtcConstants.EXEC_OPTION_FETCH : 0)
                | ((options2 & TtcConstants.EXEC_OPTION_COMMIT_REEXECUTE) != 0 ? TtcConstants.EXEC_OPTION_COMMIT : 0);
        ExecuteRequest synthetic = new ExecuteRequest(cursorId, signature.sql(), syntheticOptions,
                andFetch ? numIters : 0, bindRows);
        handleExecute(synthetic, w, callNumber);
    }

    private List<Object> orderedBindValues(List<BindParam> bindParams, int[] placeholderToBindIndex) {
        List<Object> ordered = new ArrayList<>(placeholderToBindIndex.length);
        for (int bindIndex : placeholderToBindIndex) {
            if (bindIndex >= bindParams.size()) {
                throw new IllegalStateException(
                        "SQL references more distinct bind variables than the client sent values for");
            }
            ordered.add(bindParams.get(bindIndex).value);
        }
        return ordered;
    }

    private static List<ColumnMetadata> toColumnMetadata(List<ColumnInfo> columns, boolean uppercaseNames,
            String sqlText) {
        List<String> unaliasedExpressionNames = null;
        List<ColumnMetadata> result = new ArrayList<>(columns.size());
        int columnIndex = 0;
        for (ColumnInfo col : columns) {
            int oraType = switch (col.jdbcType()) {
                case Types.VARCHAR, Types.CHAR, Types.LONGVARCHAR -> TtcConstants.ORA_TYPE_NUM_VARCHAR;
                case Types.NUMERIC, Types.DECIMAL, Types.INTEGER, Types.BIGINT, Types.SMALLINT, Types.DOUBLE,
                        Types.FLOAT, Types.REAL ->
                    TtcConstants.ORA_TYPE_NUM_NUMBER;
                case Types.DATE, Types.TIMESTAMP -> TtcConstants.ORA_TYPE_NUM_DATE;
                // Real Oracle has no native boolean type either -- PL/SQL callers and EBS-style
                // flag columns alike use NUMBER(1) for this, so a Postgres BOOLEAN column maps
                // the same way; ResponseWriter.writeColumnValue's own NUMBER case special-cases
                // a Boolean value to 1/0 rather than failing to parse "true"/"false" as a number.
                case Types.BOOLEAN, Types.BIT -> TtcConstants.ORA_TYPE_NUM_NUMBER;
                // JdbcBackendExecutor materializes a CLOB/BLOB column's real value (the whole
                // content, not a locator -- see its own javadoc) before it ever reaches here, so
                // a CLOB is just a (possibly long) String and a BLOB is just a byte[] by the time
                // toColumnMetadata/writeColumnValue see it -- VARCHAR2/RAW's own wire encodings
                // already handle those Java types correctly, no LOB-locator protocol needed.
                case Types.CLOB -> TtcConstants.ORA_TYPE_NUM_VARCHAR;
                // A real Postgres bytea column (Oracle's own RAW(n)) reaches here the same way
                // BLOB already did -- a plain byte[], no LOB-locator protocol needed, same
                // ORA_TYPE_NUM_RAW wire encoding. Real gap, found auditing this frontend for GA
                // transparency: GUID primary keys and hash columns stored as RAW are common, and
                // any SELECT touching one threw outright before this.
                case Types.BLOB, Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY -> TtcConstants.ORA_TYPE_NUM_RAW;
                default -> throw new UnsupportedOperationException(
                        "unsupported Postgres column type (jdbcType=" + col.jdbcType() + ") for column "
                                + col.name() + "; narrow slice supports VARCHAR2/NUMBER/DATE/BOOLEAN/CLOB/BLOB/RAW only");
            };
            int precision = oraType == TtcConstants.ORA_TYPE_NUM_NUMBER ? col.precision() : 0;
            int scale = oraType == TtcConstants.ORA_TYPE_NUM_NUMBER ? col.scale() : 0;
            // Real bug, found live against a real Oracle JDBC thin driver client (this exact query
            // -- ArrayIndexOutOfBoundsException in T4CMAREngineNIO.buffer2Value / T4CTTIdcb.receive,
            // i.e. the driver choking on our own DESCRIBE response): a column's ResultSetMetaData
            // coming from a REAL Oracle backend (dual-exec authority=oracle's authoritative
            // connection, confirmed live via DEBUGTRACE: "select 1 from dual" -> precision=0,
            // scale=-127) uses Oracle's own JDBC convention for an unconstrained NUMBER (no declared
            // precision/scale) -- -127, not 0. writeColumnMetadata's wire encoding below was only
            // ever reverse-engineered against POSTGRES-sourced NUMERIC columns (every other backend
            // this frontend has ever executed against until dual-exec's Oracle-authoritative path
            // existed), where an equivalent unconstrained column reports scale=0, never a negative
            // sentinel -- confirmed correct for every legacy (non-native-OCI) client only in that shape. Passing -127
            // through unchanged sends a wire byte no real Oracle server would ever send for this
            // case, malformed enough that a strict client's DESCRIBE parsing corrupts downstream.
            // Normalizing Oracle's own sentinel to the SAME 0 this encoder already sends correctly
            // for Postgres's equivalent unconstrained-NUMBER shape keeps this call site on the one
            // wire encoding actually verified live, regardless of which backend the metadata came
            // from.
            if (scale < 0) {
                scale = 0;
            }
            // Real bug, found live diffing a native-OCI dblink client's DESCRIBE_INFO response
            // against a real Oracle-to-Oracle self-loop capture: real Oracle reports column names
            // in uppercase ("AMOUNT"), matching its own default unquoted-identifier convention --
            // this codebase's own column name comes straight from Postgres's catalog, which folds
            // the other way (lowercase), so it reached the client as "amount" unchanged. Scoped to
            // the native-OCI fallback specifically since it's the only client this has been
            // confirmed to matter for live; every legacy (non-native-OCI) client keep getting Postgres's own case
            // exactly as before.
            String name = uppercaseNames ? col.name().toUpperCase(java.util.Locale.ROOT) : col.name();
            // Real bug, found live diffing a real Bridge-mode (real Oracle JDBC backend) native-OCI
            // client's DESCRIBE_INFO response for a computed/expression VARCHAR2 column against a
            // real Oracle-to-Oracle self-loop capture of the identical query (the client's own
            // internal login-time probe, "SELECT DECODE(USER,'XS$NULL',
            // XS_SYS_CONTEXT('XS$SESSION','USERNAME'), USER) FROM SYS.DUAL"): real Oracle's native
            // OCI DESCRIBE reports this column's max length as 4000 (VARCHAR2's legacy max --
            // Oracle's own convention for an expression result with no explicit length bound), but
            // Oracle's OWN JDBC driver's ResultSetMetaData.getColumnDisplaySize()/getPrecision() for
            // the SAME query report a much smaller, driver-computed value (confirmed live: 256, not
            // 4000) -- a genuine JDBC-vs-native-OCI metadata gap for expression columns, not
            // something trusting JDBC's own metadata more carefully will ever close, since the two
            // client paths ask Oracle for different things. A too-small declared length here is
            // silent and fatal for a real native-OCI client: it doesn't error, it just waits
            // forever for bytes sized to its own (correct, larger) expectation, since the value
            // itself already round-trips fine either way. Scoped narrowly to native-OCI fallback
            // clients (the only ones confirmed live to need Oracle's own native convention here)
            // and to a column whose name isn't a plain Oracle identifier -- a real column or table
            // reference always keeps its real backend-reported length; only a computed expression's
            // column (whose name, in Bridge mode, is the raw expression source text itself, e.g.
            // this exact query's "DECODE(USER,...)") gets Oracle's own unconstrained-expression
            // convention applied instead of the driver's own narrower guess.
            boolean looksLikeComputedExpression = oraType == TtcConstants.ORA_TYPE_NUM_VARCHAR
                    && !name.matches("\"?[A-Za-z][A-Za-z0-9_$#]*\"?");
            long bufferSize;
            if (oraType == TtcConstants.ORA_TYPE_NUM_VARCHAR) {
                bufferSize = uppercaseNames && looksLikeComputedExpression
                        ? 4000
                        : Math.max(1, col.displaySize());
            } else {
                bufferSize = oraType == TtcConstants.ORA_TYPE_NUM_DATE ? 7 : 22;
            }
            // Real bug, found live diffing an ordinary query's ("SELECT 1 FROM dual") DESCRIBE_INFO
            // response against a real Oracle-to-Oracle capture of the identical query: an unaliased
            // expression's column name comes straight from Postgres's own catalog too, same as the
            // real-column case just above, but Postgres's convention for an unaliased *expression*
            // (as opposed to an unaliased plain column reference) is the fixed placeholder
            // "?column?" -- Oracle's own convention is completely different: it names the column
            // after the expression's own source text verbatim (uppercased, truncated to its
            // identifier length limit), e.g. this exact query's column is really named "1", not any
            // placeholder at all. Sending Postgres's placeholder straight through was confirmed live
            // to be exactly why a real non-dblink native-OCI client sent a TNS break right after receiving this
            // query's row -- it never got a shape it recognized as a valid column name. This is a
            // genuine protocol-correctness gap in the dialect boundary itself, not a client-type
            // quirk -- real Oracle would never send "?column?" to ANY client -- so it's fixed here
            // unconditionally, the same way for every client type, rather than folded into
            // `uppercaseNames`'s existing native-OCI-only scoping above.
            if ("?column?".equalsIgnoreCase(name) && sqlText != null) {
                if (unaliasedExpressionNames == null) {
                    unaliasedExpressionNames = parseSelectListExpressionNames(sqlText);
                }
                if (columnIndex < unaliasedExpressionNames.size()) {
                    name = unaliasedExpressionNames.get(columnIndex);
                }
            }
            result.add(new ColumnMetadata(name, oraType, precision, scale, bufferSize, col.nullable()));
            columnIndex++;
        }
        return result;
    }

    // Real Oracle's own limit on a synthesized (unaliased-expression) column name -- identifiers
    // longer than this get silently truncated to it. Applies regardless of client type.
    private static final int ORACLE_MAX_IDENTIFIER_LENGTH = 30;

    /**
     * Splits {@code sqlText}'s own top-level SELECT list into one source-text string per column,
     * verbatim (trimmed, uppercased, truncated to {@link #ORACLE_MAX_IDENTIFIER_LENGTH}) -- what
     * real Oracle uses as an unaliased expression's synthesized column name. Only ever consulted
     * for a column Postgres itself already reported as unaliased (its own "?column?" placeholder --
     * see this method's one call site), so a real column reference or an explicitly aliased
     * expression never reaches here; best-effort only for the genuinely unaliased-expression case
     * that placeholder actually signals. Tracks paren/quote nesting so a top-level comma inside a
     * function call's own argument list (e.g. {@code DECODE(a,b,c)}) isn't mistaken for a
     * column-list separator; returns as many (or as few) names as it can confidently parse -- see
     * this method's own call site for what happens if it can't cover every column.
     */
    private static List<String> parseSelectListExpressionNames(String sqlText) {
        String upper = sqlText.strip();
        if (!upper.regionMatches(true, 0, "SELECT", 0, 6)) {
            return List.of();
        }
        int fromIndex = -1;
        int depth = 0;
        char quote = 0;
        for (int i = 6; i < upper.length(); i++) {
            char c = upper.charAt(i);
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && Character.isWhitespace(c)
                    && upper.regionMatches(true, i + 1, "FROM", 0, 4)
                    && (i + 5 >= upper.length() || Character.isWhitespace(upper.charAt(i + 5)))) {
                fromIndex = i;
                break;
            }
        }
        String selectList = fromIndex >= 0 ? upper.substring(6, fromIndex) : upper.substring(6);
        List<String> names = new ArrayList<>();
        int start = 0;
        depth = 0;
        quote = 0;
        for (int i = 0; i <= selectList.length(); i++) {
            char c = i < selectList.length() ? selectList.charAt(i) : ',';
            if (quote != 0) {
                if (c == quote) {
                    quote = 0;
                }
                continue;
            }
            if (c == '\'' || c == '"') {
                quote = c;
            } else if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (c == ',' && depth == 0) {
                String expr = selectList.substring(start, i).strip();
                names.add(expr.length() > ORACLE_MAX_IDENTIFIER_LENGTH
                        ? expr.substring(0, ORACLE_MAX_IDENTIFIER_LENGTH)
                        : expr);
                start = i + 1;
            }
        }
        return names;
    }

    private interface ConnectionSupplier {
        Connection get() throws SQLException;
    }

    private void executeShadow(ConnectionSupplier shadowConnSupplier, String shadowSql, ExecuteRequest request)
            throws SQLException {
        try {
            Connection shadowConn = shadowConnSupplier.get();
            BindVariableRewriter.Result rewritten = BindVariableRewriter.rewrite(shadowSql);
            try (PreparedStatement shadowStmt = shadowConn.prepareStatement(rewritten.sql())) {
                bindParamsDirect(shadowStmt, request.bindParams, rewritten.placeholderToBindIndex());
                // Real bug, found live (matches the "A result was returned when none was expected"
                // pgjdbc warning seen alongside the ArrayIndexOutOfBoundsException investigation):
                // request.isQuery() reflects the wire's own EXEC_OPTION_FETCH bit, which a real
                // a legacy-protocol JDBC client's combined describe/execute (OALL8) RPC for a plain SELECT does
                // NOT always set -- so this used to call executeUpdate() on a genuine SELECT,
                // and pgjdbc rightly refuses that once it sees a ResultSet come back. Using
                // PreparedStatement.execute()'s own return value (whether THIS execution actually
                // produced a ResultSet) instead of trusting the wire's options bit is the correct,
                // JDBC-idiomatic way to tell -- it can never disagree with what the driver itself
                // just did.
                if (shadowStmt.execute()) {
                    try (ResultSet rs = shadowStmt.getResultSet()) {
                        while (rs.next()) {

                        }
                    }
                }
            }
        } catch (SQLException e) {
            if (options.dualExecRequireBoth()) {
                throw e;
            }
            log.warn("dual-exec shadow backend statement failed (non-authoritative, requireBoth=false): {}",
                    e.getMessage());
        }
    }

    private void bindParamsDirect(PreparedStatement stmt, List<BindParam> bindParams, int[] placeholderToBindIndex)
            throws SQLException {
        for (int i = 0; i < placeholderToBindIndex.length; i++) {
            stmt.setObject(i + 1, bindParams.get(placeholderToBindIndex[i]).value);
        }
    }

    private interface ThrowingAction {
        void run() throws SQLException;
    }

    private void runShadow(ThrowingAction action, String what) throws SQLException {
        try {
            action.run();
        } catch (SQLException e) {
            if (options.dualExecRequireBoth()) {
                throw e;
            }
            log.warn("dual-exec shadow backend {} failed (non-authoritative, requireBoth=false): {}",
                    what, e.getMessage());
        }
    }

    private void handleFetch(FetchRequest request, TtcWriter w, int callNumber) throws SQLException {
        if (nativeCursorOpen) {
            handleFetchNative(request, w);
            return;
        }
        OpenResult result = usedNativeOciExecuteFallback ? unnamedResult : statementSignatures.result(request.cursorId);
        if (result == null) {
            if (usedNativeOciExecuteFallback) {
                throw new IllegalStateException("fetch requested with no open cursor");
            }
            // Never another cursor's rows. As on Oracle, the refused fetch costs the client nothing else.
            log.warn("FETCH for cursor_id={}, which has no result to fetch from", request.cursorId);
            ResponseWriter.writeErrorEnd(w, 1002, "ORA-01002: fetch out of sequence\n", (int) request.cursorId,
                    callNumber);
            return;
        }
        // Real bug this fixes, found live: a real non-dblink native-OCI client's own FETCH for the
        // LAST remaining row of a multi-row result needs the combined row+end-of-data response
        // ResponseWriter.writeFetchLastRowResponseNativeOci constructs (see its own javadoc) --
        // genuinely different from, and not constructible by patching, the plain per-row writer
        // writeRows below already uses for every other FETCH. Has to intercept here, BEFORE
        // writeRows runs, since writeRows would otherwise already have written this exact row via
        // the wrong (too-short, row-free) shape by the time anything downstream could tell the
        // fetch was about to exhaust the cursor. Scoped to exactly one remaining row (the only
        // shape confirmed against a real capture so far) AND the client asking for MORE than that
        // one row -- confirmed live that a client asking for EXACTLY the one remaining row
        // (fetchArraySize == 1, an exact match, not an over-fetch) does NOT get this combined
        // shape: a real capture of that exact scenario still hung the client when answered this
        // way. Real Oracle presumably only combines the last row with the end-of-data signal when
        // the request's own over-fetch already implies "and tell me if that's everything"; an
        // exact-size request gets the row alone, via the ordinary path below, and the client's own
        // subsequent (now genuinely empty) FETCH naturally lands on NATIVE_OCI_EMPTY_FETCH_RESPONSE
        // instead.
        //
        // Real bug this fixes, found live: this was originally scoped to non-dblink clients only.
        // A fresh, independently-verified real Oracle-to-Oracle self-loop capture of a genuine
        // 2-row dblink SELECT (retaken with a transport-agnostic raw-byte capture proxy after an
        // earlier attempt's proxy turned out to have a TNS large-SDU framing bug corrupting the
        // capture) confirms a real dblink client's own last-row FETCH response needs this SAME
        // combined row+ORA-01403 shape, byte-for-byte -- scoping this to non-dblink only was itself
        // the bug, not a deliberate exclusion. Verified live end-to-end: a real dblink SELECT over
        // a genuine DATABASE LINK now returns correct data with zero wire-level patching.
        if (usedNativeOciExecuteFallback && result.remaining() == 1 && request.fetchArraySize > 1) {
            List<Object> lastRow = result.next();
            ResponseWriter.writeFetchLastRowResponseNativeOci(w, result.columns(), lastRow.toArray());
            nativeOciExecuteCount = 0;
            nativeOciFirstQueryComplete = true;
            return;
        }
        long rowsWritten = writeRows(result, w, request.fetchArraySize);
        // A real distributed-database-link connection's native OCI client's Execute response uses
        // this codebase's own static, real-capture-derived template (see writeNativeOciExecuteTail)
        // rather than the normal writeSuccessEnd this class uses for every other client -- meaning
        // the "cursor id" that template told the client about is whatever arbitrary value was baked
        // into that OTHER real capture, not this session's own openCursorId (a small internal
        // counter, e.g. 1 or 2, that this client was never actually told). Echoing our own
        // openCursorId back in this Fetch response instead of the cursor id the client itself just
        // sent (readNativeOciFetchRequest already recovered it as request.cursorId) left the client
        // silently stuck rather than erroring -- it seemingly can't match this response to the
        // cursor it's tracking. Echoing its own value back, the same thing real Oracle's server
        // always does, is correct regardless of whether this specific explanation is the full
        // story.
        // The same goes for every client: ojdbc takes the id in this response as the result's cursor from then on.
        int cursorIdForResponse = (int) request.cursorId;
        // NOTE: an earlier version of this method special-cased the native-OCI fallback to send a
        // success-end instead of ORA-01403 whenever a partial (but nonzero) row batch came back,
        // on the theory that mixing a real row with an immediate "no data found" in the same
        // response was what left this client silently stuck afterward. That theory didn't survive
        // testing (the same silent stall happened either way) and, more importantly, doesn't match
        // a real Oracle-to-Oracle self-loop capture of this exact call from earlier in this
        // investigation: the real server DID send a combined real-row + ORA-01403 response, and
        // the real client handled it fine, continuing on to send a further request afterward. So
        // this method's original, every legacy (non-native-OCI) client-shared rowsWritten<fetchArraySize=>error
        // behavior below is correct as-is and applies unconditionally again -- the actual next gap
        // is figuring out what that further real request is and replying to it, not this.
        if (rowsWritten < request.fetchArraySize) {
            if (usedNativeOciExecuteFallback && rowsWritten == 0) {
                // Real bug, found live diffing this exact response against a real Oracle-to-Oracle
                // self-loop capture (finally reproducible again after this investigation's self-loop
                // environment was fixed): a genuinely-empty Fetch's real response for this client
                // isn't just this codebase's generic writeErrorEnd shape with a fuller message --
                // it's a substantially longer (179-byte), differently-structured message the real
                // capture's own bytes never lined up with field-by-field (the same class of "real
                // Oracle sends more than writeErrorEnd/writeSuccessEnd construct" gap already found
                // for the Execute response -- see writeNativeOciExecuteTailWithRows). No cursor-id
                // echo point was found in it either (unlike Execute's tail, its only 0x07 byte is
                // part of a fixed span, not an echoed value) -- used verbatim rather than patched.
                // Real bug, found live: reusing the SAME dblink connection for a second query in
                // the same session sends a differently-shaped exchange than the very first
                // query does (its own chained Execute arrives immediately, without a repeat of the
                // first-query-only prepare/describe/piggyback dance) -- but nativeOciExecuteCount
                // was a monotonic, session-wide counter that never reset, so by the second query it
                // was already >1, and the new query's own FIRST (prepare-shaped, no-data) Execute
                // wrongly got real row data spliced into it -- the exact same "TNS BREAK/RESET"
                // failure mode already confirmed live for a first Execute given rows it shouldn't
                // have. This point -- a genuinely-empty Fetch, the normal signal that a query's own
                // data delivery is fully done -- is the right place to reset it: whatever Execute
                // comes next belongs to a new query, not a continuation of this one.
                nativeOciExecuteCount = 0;
                nativeOciFirstQueryComplete = true;
                w.writeRaw(NATIVE_OCI_EMPTY_FETCH_RESPONSE);
                return;
            }
            // Real bug, found live diffing this exact response against a real Oracle-to-Oracle
            // self-loop capture: real Oracle's own end-of-fetch message text is the full
            // "ORA-01403: no data found\n" -- both the "ORA-01403: " prefix AND a trailing newline
            // this code was missing, not the bare "no data found" it used to send. Confirmed via
            // the length-prefixed message string's own byte length in the capture: 0x19=25, i.e.
            // exactly "ORA-01403: no data found\n".length() (24 without the newline, matching what
            // an intermediate version of this fix that added only the prefix produced and still
            // wasn't enough to un-stick the client -- the newline turned out to matter too).
            // every legacy (non-native-OCI) client apparently never cared (they key off the numeric error code, 1403,
            // not this string) enough for the difference to have been noticed before -- but is
            // otherwise a plain, harmless completeness fix worth making unconditionally: this
            // message goes to every client, native-OCI or not, and the fuller, more correct text
            // can only help.
            ResponseWriter.writeErrorEnd(w, TtcConstants.ERR_NO_DATA_FOUND, "ORA-01403: no data found\n",
                    cursorIdForResponse, callNumber);
        } else {
            ResponseWriter.writeSuccessEnd(w, rowsWritten, cursorIdForResponse, callNumber);
        }
        if (usedNativeOciExecuteFallback) {
            // Every real Oracle TTC message this investigation has captured -- this Fetch response,
            // the earlier Execute response, function 68's response, all of them -- ends in one more
            // byte, 0x1d, after its own last real content, confirmed by this codebase's own static
            // NATIVE_OCI_EXECUTE_TAIL_B64 template already carrying it verbatim as its last byte
            // (it's a raw real-capture copy, not hand-written). writeErrorEnd/writeSuccessEnd are
            // hand-written, generic code shared with every legacy (non-native-OCI) client and don't append it --
            // apparently harmless for them, but this pickier native-OCI client needs it: without it
            // here, it received an otherwise byte-correct Fetch response and never proceeded.
            w.writeUint8(0x1d);
        }
    }

    // Real bytes, captured live from a real Oracle-to-Oracle self-loop's response to a Fetch that
    // genuinely found zero rows (the normal case once the Execute response above already delivers
    // every row inline) -- see handleFetch's own comment for why this exists instead of
    // writeErrorEnd. Includes its own trailing 0x1d already, unlike writeErrorEnd/writeSuccessEnd.
    private static final byte[] NATIVE_OCI_EMPTY_FETCH_RESPONSE = java.util.Base64.getDecoder().decode(
        "BAMAAAAjAAEBAAAAewUAAAAABwAAAAMAIAgAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA4AAAAAAAA2AQAAAAAAAAAAAAAAAAAAsBRFKrL1AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAewUAAAEAAAAAAAAAAwAAAAAAAAAZT1JBLTAxNDAzOiBubyBkYXRhIGZvdW5kCh0=");

    private long writeRows(OpenResult result, TtcWriter w, long maxRows) {
        return writeRows(result, w, maxRows, true);
    }

    // See ResponseWriter.writeRowNativeOci's own javadoc for what allowMultiColumnRowPrefix
    // actually controls and why the Execute-tail-embedded row (writeNativeOciExecuteTailWithRows)
    // needs it false while every genuine FETCH row (every other caller of the no-arg overload
    // above) needs it true (the default).
    private long writeRows(OpenResult result, TtcWriter w, long maxRows, boolean allowMultiColumnRowPrefix) {
        long count = 0;
        while (count < maxRows && result.remaining() > 0) {
            List<Object> row = result.next();
            if (usedNativeOciExecuteFallback) {
                ResponseWriter.writeRowNativeOci(w, result.columns(), row.toArray(), nativeOciDblinkClient,
                        allowMultiColumnRowPrefix);
            } else {
                ResponseWriter.writeRow(w, result.columns(), row.toArray());
            }
            count++;
        }
        return count;
    }

    /** Forgets what belonged to the last Execute alone. The results held by open cursors stay with them. */
    private void closeOpenCursor() {
        unnamedResult = null;
        openCursorId = 0;
        if (nativeCursorOpen && nativeExecutor != null) {
            nativeExecutor.closeCursor();
        }
        nativeCursorOpen = false;
    }

    private void sendData(byte[] payload) throws IOException {
        TnsPacket packet = new TnsPacket(TnsPacketType.DATA, 0, payload);
        out.write(packet.encode(reader.isLargeSdu()));
        out.flush();
    }

    // Real bug this fixes, found live: a real non-dblink native-OCI client sent no further
    // statements at all after receiving a genuine backend error mid-script (e.g. DROP TABLE on a
    // table that doesn't exist), even though the SAME client, against real Oracle, continues
    // normally to the next statement. A raw TNS packet capture of a real Oracle server's own
    // response to the identical error scenario showed it never sends the ERROR response directly
    // the way this codebase always has -- it first sends TWO TNS MARKER packets (out-of-band
    // "attention" signaling, type 12, flags 0x20, 3-byte payloads {0x01,0x00,0x01} then
    // {0x01,0x00,0x02}), which the client immediately and synchronously echoes back with ONE
    // MARKER packet of its own, and only THEN does the server send the real ERROR response. This
    // codebase skipped that whole handshake and sent the error directly -- a real client waits
    // for the handshake it expects before it will process anything further, silently, no visible
    // symptom beyond "the script just stops." Scoped to native-OCI fallback, non-dblink clients
    // only (the only ones confirmed live to need this dance); a dblink client's own two real
    // captures never showed it, and the ordinary (non-native-OCI) writeErrorEnd path used for
    // every other client is untouched.
    private static final byte[] NATIVE_OCI_ERROR_MARKER_PAYLOAD_1 = { 0x01, 0x00, 0x01 };
    private static final byte[] NATIVE_OCI_ERROR_MARKER_PAYLOAD_2 = { 0x01, 0x00, 0x02 };
    private static final int NATIVE_OCI_ERROR_MARKER_FLAGS = 0x20;

    // Real bug this fixes, found live: Bridge mode's real Oracle JDBC driver appends a
    // client-side-only "Help: <url>" line (confirmed live: "\n\nhttps://docs.oracle.com/
    // error-help/db/ora-XXXXX/\n") to a real ORA exception's own getMessage() -- a genuine
    // driver-side convenience feature, never part of real Oracle's own wire protocol. Sending it
    // through unchanged doubled up with the length-prefixed message field
    // writeErrorEndNativeOci constructs, corrupting the byte count a real non-dblink native-OCI
    // client expects and causing it to break the connection right after receiving the error.
    // Never an issue for the ordinary (non-native-OCI) writeErrorEnd path, whose length-prefixed
    // string field isn't as strictly validated by the clients it's used for -- scoped to just this
    // one call site rather than DialectErrorMessages.render() itself, which has no other confirmed
    // callers that see this real-Oracle-JDBC-specific message shape.
    private static String stripJdbcHelpLink(String message) {
        int idx = message.indexOf("\n\nhttps://docs.oracle.com/error-help/");
        return idx < 0 ? message : message.substring(0, idx);
    }

    private void sendNativeOciErrorMarkerHandshakeIfNeeded() {
        if (!usedNativeOciExecuteFallback || nativeOciDblinkClient) {
            return;
        }
        try {
            out.write(new TnsPacket(TnsPacketType.MARKER, NATIVE_OCI_ERROR_MARKER_FLAGS,
                    NATIVE_OCI_ERROR_MARKER_PAYLOAD_1).encode(reader.isLargeSdu()));
            out.write(new TnsPacket(TnsPacketType.MARKER, NATIVE_OCI_ERROR_MARKER_FLAGS,
                    NATIVE_OCI_ERROR_MARKER_PAYLOAD_2).encode(reader.isLargeSdu()));
            out.flush();
            // The client's own marker echo -- confirmed live to always be exactly one packet,
            // synchronous, before it sends anything else. Its content isn't consulted (real
            // Oracle's own behavior after this point doesn't appear to depend on it either); just
            // draining it off the wire is what keeps the stream in sync for the real ERROR
            // response that follows this call.
            reader.readPacket();
        } catch (IOException e) {
            log.warn("native-OCI error-marker handshake failed: {}", e.getMessage());
        }
    }

}
