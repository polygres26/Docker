package com.sayonora.warp.pgwire;

import com.sayonora.warp.config.FailedStatementLog;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.JdbcBackendExecutor;
import com.sayonora.warp.core.RoutingBackendExecutor;
import com.sayonora.warp.core.SavepointCommand;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.core.SqlTokens;
import com.sayonora.warp.core.TransactionStatements;
import com.sayonora.warp.core.Statement;
import com.sayonora.warp.core.StatementPipeline;
import com.sayonora.warp.core.UntranslatableQueryException;
import com.sayonora.warp.auth.CredentialStore;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.server.TlsSupport;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class PgWireSessionHandler implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(PgWireSessionHandler.class);

    private final Socket clientSocket;
    
    private volatile Socket activeSocket;
    private final ServerOptions options;
    private final CredentialStore credentials = new CredentialStore();
    
    private final com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache;

    private boolean authenticate(String username, String presentedPassword) {
        if (roleAuthCache != null) {
            return roleAuthCache.verify(username, presentedPassword);
        }
        byte[] expected = credentials.lookupPassword(username);
        return expected != null && presentedPassword.equals(new String(expected, StandardCharsets.UTF_8));
    }
    
    private final JdbcBackendExecutor terminalExecutor;
    private final com.sayonora.warp.audit.AuditLog auditLog;
    private volatile com.sayonora.warp.core.AccessContext accessContext = com.sayonora.warp.core.AccessContext.ANONYMOUS;
    
    private final com.sayonora.warp.core.RoutingBackendExecutor routingExecutor;
    private final StatementPipeline pipeline;
    private final com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;

    private final FailedStatementLog failedStatementLog;

    // Backend connection lease (connection multiplexing, WARP_MULTIPLEX_SESSIONS): borrowed per statement /
    // transaction and returned to the pool as soon as the response is computed, unless the session is pinned
    // (open transaction, SQL-level cursor, session state) -- see SessionConnectionLease for the pin list.
    // Named prepared statements and portals need no pin: Parse only records the SQL text on the Warp side, and
    // Bind executes it fully and materialises the rows, so nothing of either lives on a backend connection.
    private final com.sayonora.warp.core.SessionConnectionLease lease;
    /** @param sql the prepared statement's original {@code $n}-placeholder SQL text
     *  @param paramTypeOids the real Postgres type OIDs the client declared in its own Parse
     *      message, one per {@code $n} placeholder, in order -- 0 for a slot the client left
     *      unspecified (meaning "infer it," which a real client only does for text-format binds;
     *      a binary-format bind always names a real OID). Needed to decode a binary-format Bind
     *      value correctly -- see {@link PgBinaryParamDecoder} -- which {@code handleParse} used
     *      to discard entirely (a real gap: every binary-format parameter was refused outright,
     *      since there was no way left to know what shape it was in). */
    private record PreparedStatementInfo(String sql, int[] paramTypeOids) {
    }

    private final Map<String, PreparedStatementInfo> preparedStatements = new LinkedHashMap<>();
    private final Map<String, Portal> portals = new LinkedHashMap<>();
    private boolean skipUntilSync;

    // Connect-time backend routing (startup "database" parameter -> a backend or backend set); see
    // core/ConnectionRouter. UNROUTED (today's behavior) unless the name selects one. Every Statement
    // this session builds passes through route.apply().
    private final com.sayonora.warp.core.BackendRegistry backendRegistry;
    private com.sayonora.warp.core.ConnectionRoute route = com.sayonora.warp.core.ConnectionRoute.UNROUTED;

    private volatile String lastExtendedSql;

    // Tracks transaction state locally instead of asking the JDBC driver (connection.getAutoCommit())
    // on every single statement -- readyForQueryStatus() used to do that unconditionally, which is a
    // real driver/socket call, not a free field read. handleTransactionControl is the only place this
    // ever changes, so mirroring its transitions here is exact, not a heuristic.
    private boolean inTransaction;

    private static final Pattern DOLLAR_PARAM = Pattern.compile("\\$(\\d+)");

    // The first words that can make a statement transaction or savepoint control. Looking only at the first word lets
    // every ordinary SELECT/INSERT/UPDATE/DELETE (the overwhelming majority of traffic) fall straight through
    // handleTransactionControl.
    private static final Set<String> TXN_CONTROL_WORDS = Set.of(
            "begin", "start", "commit", "end", "rollback", "abort", "savepoint", "release", "prepare");

    /** @param resultFormatCodes the client's own requested result format per column, from its
     *      Bind message -- empty means "text for every column" (the common case), one entry
     *      means "this format for every column," N entries means one per column, all per the
     *      real pgwire wire format's own broadcast rule. Resolved against
     *      {@link PgBinaryResultEncoder#supports} once in {@link #binaryColumnsFor} rather than
     *      per row, since every row in one portal's result set shares the same column types. */
    private record Portal(String sqlText, ExecutionResult result, int[] nextRow, int[] resultFormatCodes,
            String controlTag) {
        Portal(String sqlText, ExecutionResult result, int[] resultFormatCodes) {
            this(sqlText, result, new int[1], resultFormatCodes, null);
        }

        /** A transaction or savepoint statement, already run at Bind; Execute only has its command tag left to send. */
        static Portal control(String sqlText, String controlTag, int[] resultFormatCodes) {
            return new Portal(sqlText, ExecutionResult.ofUpdate(0), new int[1], resultFormatCodes, controlTag);
        }
    }

    /** Resolves this portal's requested-per-column format codes against what
     * {@link PgBinaryResultEncoder} can actually encode -- a column whose OID has no binary
     * encoder stays text even if the client asked for binary (encoding it as raw UTF-8 text bytes
     * while RowDescription claims binary would be a real protocol violation, not a graceful
     * fallback). {@code null} when the portal isn't a query at all (no columns to resolve). */
    private static boolean[] binaryColumnsFor(Portal portal) {
        if (!portal.result().isQuery()) {
            return null;
        }
        List<Integer> jdbcTypes = portal.result().columnJdbcTypes();
        List<String> typeNames = portal.result().columnTypeNames();
        int[] codes = portal.resultFormatCodes();
        boolean[] binary = new boolean[jdbcTypes.size()];
        for (int i = 0; i < binary.length; i++) {
            int requested = codes.length == 0 ? 0 : codes[codes.length == 1 ? 0 : Math.min(i, codes.length - 1)];
            binary[i] = requested != 0
                    && PgBinaryResultEncoder.supports(PgMessages.oidFor(jdbcTypes.get(i), typeNames.get(i)));
        }
        return binary;
    }

    public PgWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<com.sayonora.warp.core.PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry) {
        this(clientSocket, options, sharedStages, backendRegistry, null, null);
    }

    public PgWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<com.sayonora.warp.core.PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry,
            com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache) {
        this(clientSocket, options, sharedStages, backendRegistry, roleAuthCache, null);
    }

    public PgWireSessionHandler(Socket clientSocket, ServerOptions options,
            List<com.sayonora.warp.core.PipelineStage> sharedStages, com.sayonora.warp.core.BackendRegistry backendRegistry,
            com.sayonora.warp.auth.PgRoleAuthCache roleAuthCache, com.sayonora.warp.audit.AuditLog auditLog) {
        this.clientSocket = clientSocket;
        this.options = options;
        this.backendRegistry = backendRegistry;
        // Real, per-connection identity for whichever login actually verified a distinct Postgres
        // role (roleAuthCache != null) -- propagated into every Statement this session executes,
        // and from there into JdbcBackendExecutor's native-RLS session-context call (see
        // terminalExecutor below), so a real Postgres RLS policy on the backend can key off
        // current_setting('warp.user_id'). Stays AccessContext.ANONYMOUS for the
        // shared-credential fallback -- that path has no real distinguishable identity to assert.
        this.terminalExecutor = new JdbcBackendExecutor(null, new com.sayonora.warp.core.access.PostgresRlsSessionInitializer());
        this.lease = PgConnections.newSessionLease(options);
        this.terminalExecutor.bindLease(lease);
        this.routingExecutor = new com.sayonora.warp.core.RoutingBackendExecutor(backendRegistry, terminalExecutor,
                new com.sayonora.warp.xa.XaRecoveryLog(options),
                com.sayonora.warp.core.RouterStage.shardRulesIn(sharedStages), com.sayonora.warp.core.RouterStage.tableShardRulesIn(sharedStages))
                .withFederationSupport(com.sayonora.warp.core.RouterStage.statisticsStoreIn(sharedStages),
                        com.sayonora.warp.core.RouterStage.planStoreIn(sharedStages));
        this.routingExecutor.withSessionStatePredicate(
                () -> lease.hasSettings() || lease.isPinned() || lease.inTransaction());
        this.pipeline = new StatementPipeline(sharedStages, routingExecutor);
        this.sqlMetrics = com.sayonora.warp.core.StatsCollectorStage.findIn(sharedStages);
        this.failedStatementLog = new FailedStatementLog(options);
        this.failedStatementLog.ensureSchema();
        this.roleAuthCache = roleAuthCache;
        this.auditLog = auditLog;
    }

    @Override
    public void run() {
        activeSocket = clientSocket;
        try {
            DataInputStream in = new DataInputStream(activeSocket.getInputStream());
            DataOutputStream out = new DataOutputStream(activeSocket.getOutputStream());

            StartupStreams startup = performStartup(in, out);
            if (startup == null) {
                return;
            }
            queryLoop(startup.in(), startup.out());
        } catch (java.io.EOFException e) {
            
        } catch (Exception e) {
            log.warn("pgwire session terminated: {}", e.getMessage(), e);
        } finally {
            try {
                activeSocket.close();
            } catch (IOException ignoredOnSessionTeardown) {
                
            }
            try {
                routingExecutor.endTransaction(false);
            } catch (SQLException ignoredOnSessionTeardown) {
                
            }
            lease.close();
        }
    }

    /** Classifies {@code sql} for connection multiplexing before it runs. Returns an effect to apply once it
     * SUCCEEDED (while the connection is still held), or null.
     * <ul>
     *   <li>a plain session {@code SET name = value} / {@code RESET name|ALL} outside a transaction is recorded on
     *       the lease and replayed on whichever connection the session gets next -- it does NOT pin (this is what
     *       drivers send at connect time, e.g. psycopg2's {@code SET DATESTYLE TO 'ISO'});</li>
     *   <li>anything else that creates backend session state (SET ROLE, temp table, advisory lock, LISTEN, ...,
     *       or a SET inside a transaction) pins the session for good; a SQL-level cursor pins until CLOSE.</li>
     * </ul> */
    private Runnable prepareStateEffects(String sql) {
        if (!lease.inTransaction()) {
            com.sayonora.warp.core.SessionStatePins.ReplayableSetting setting =
                    com.sayonora.warp.core.SessionStatePins.replayableSetting(sql);
            if (setting != null) {
                return () -> lease.recordSetting(setting.name(), setting.sql());
            }
            String reset = com.sayonora.warp.core.SessionStatePins.resetTarget(sql);
            if (reset != null) {
                return () -> lease.forgetSetting(reset);
            }
        }
        String reason = com.sayonora.warp.core.SessionStatePins.sessionStateReason(SourceDialect.POSTGRES, sql);
        if (reason != null) {
            lease.pinSessionState(reason);
        } else if (com.sayonora.warp.core.SessionStatePins.isDeclareCursor(sql)) {
            lease.pinCursor();
        } else if (com.sayonora.warp.core.SessionStatePins.isCloseCursor(sql)) {
            lease.unpinCursor();
        }
        return null;
    }

    private ExecutionResult executeReleasing(Statement statement, Runnable afterSuccess) throws SQLException {
        try {
            ExecutionResult result = pipeline.execute(statement);
            if (afterSuccess != null) {
                afterSuccess.run();
            }
            return result;
        } finally {
            lease.releaseIfIdle();
        }
    }

    /**
     * Runs {@code sql} if it is transaction control or a savepoint statement, which act on the session's transaction
     * (its own connection and any routed backends) instead of going through the pipeline. The caller has already
     * refused a query string that holds such a statement together with anything else.
     *
     * @return the command tag to answer with, or null for any other statement
     */
    private String handleTransactionControl(String sql) throws SQLException {
        String verb = SqlTokens.firstWord(SourceDialect.POSTGRES, sql);
        if (!TXN_CONTROL_WORDS.contains(verb)) {
            return null;
        }
        SavepointCommand savepoint = SavepointCommand.parse(SourceDialect.POSTGRES, sql);
        if (savepoint != null) {
            return handleSavepoint(savepoint, sql);
        }
        List<SqlTokens.Token> words = SqlTokens.tokenize(SourceDialect.POSTGRES, sql);
        if (words == null) {
            return null;
        }
        // where COMMIT/ROLLBACK's own clauses start, after the optional WORK / TRANSACTION
        int clause = isWord(words, 1, "work") || isWord(words, 1, "transaction") ? 2 : 1;
        boolean chain = isWord(words, clause, "and") && isWord(words, clause + 1, "chain");
        switch (verb) {
            case "begin", "start" -> {
                requireOnlyOwnClauses(words);
                beginClientTransaction();
                return verb.equals("begin") ? "BEGIN" : "START TRANSACTION";
            }
            case "commit", "end" -> {
                if (isWord(words, 1, "prepared")) {
                    return null; // finishes a prepared transaction: the backend's business
                }
                requireOnlyOwnClauses(words);
                finishClientTransaction(true, chain);
                return "COMMIT";
            }
            case "rollback", "abort" -> {
                // "ROLLBACK ... TO" that is not a single savepoint statement (more SQL follows) is never a full rollback
                if (isWord(words, 1, "prepared") || isWord(words, clause, "to")) {
                    return null;
                }
                requireOnlyOwnClauses(words);
                finishClientTransaction(false, chain);
                return "ROLLBACK";
            }
            case "prepare" -> {
                boolean prepareTransaction = isWord(words, 1, "transaction")
                        && SqlTokens.withoutTrailingSemicolons(words).size() == 3
                        && words.get(2).type() == SqlTokens.Type.STRING;
                return prepareTransaction ? prepareTransaction(sql) : null;
            }
            default -> {
                return null;
            }
        }
    }

    private static boolean isWord(List<SqlTokens.Token> tokens, int index, String word) {
        return index < tokens.size() && tokens.get(index).is(word);
    }

    /** An error Warp raised before anything ran: an open transaction is as it was, and stays usable. */
    private static final class NothingRunException extends SQLException {
        NothingRunException(String message, String sqlState) {
            super(message, sqlState);
        }
    }

    /** Postgres itself runs several statements sent in one query string; Warp does not when one of them is transaction
     * control, so it refuses the whole string before any of it has run. */
    private static void refuseTransactionBatch(String sql) throws SQLException {
        if (TransactionStatements.isTransactionBatch(SourceDialect.POSTGRES, sql)) {
            throw new NothingRunException("Warp does not run transaction control together with other statements in "
                    + "one query string; send each statement on its own. Nothing in this query was run.", "0A000");
        }
    }

    /** Anything after a BEGIN, COMMIT or ROLLBACK that is not one of its clauses would be dropped with it. */
    private static void requireOnlyOwnClauses(List<SqlTokens.Token> words) throws SQLException {
        if (!TransactionStatements.hasOnlyOwnClauses(SourceDialect.POSTGRES, words)) {
            throw new NothingRunException("syntax error in transaction statement; nothing was run", "42601");
        }
    }

    private void beginClientTransaction() throws SQLException {
        if (inTransaction) {
            return; // Postgres only warns; starting over would forget the open transaction's savepoints and branches
        }
        if (route.permitsDefault()) {
            lease.begin();
        }
        inTransaction = true;
        routingExecutor.beginTransaction();
    }

    private void finishClientTransaction(boolean commit, boolean chain) throws SQLException {
        if (chain && !inTransaction) {
            throw new SQLException((commit ? "COMMIT" : "ROLLBACK") + " AND CHAIN can only be used in transaction blocks",
                    "25P01");
        }
        endClientTransaction(commit);
        if (chain) {
            beginClientTransaction();
        }
    }

    private void endClientTransaction(boolean commit) throws SQLException {
        boolean doCommit = commit && !routingExecutor.mustRollBack();
        try {
            if (doCommit) {
                lease.commit();
            } else {
                lease.rollback();
            }
        } finally {
            inTransaction = false;
            lease.releaseIfIdle();
        }
        routingExecutor.endTransaction(doCommit);
        if (doCommit != commit) {
            throw RoutingBackendExecutor.rolledBackInsteadOfCommitted();
        }
    }

    private String handleSavepoint(SavepointCommand command, String sql) throws SQLException {
        if (!inTransaction) {
            return null; // Postgres refuses these outside a transaction block: let it say so
        }
        Connection own = lease.inTransaction() ? lease.acquire() : null;
        switch (command.kind()) {
            case SAVEPOINT -> {
                routingExecutor.savepoint(command.key(), false, own, sql);
                return "SAVEPOINT";
            }
            case ROLLBACK_TO -> {
                if (!routingExecutor.rollbackToSavepoint(command.key(), own, sql)) {
                    throw noSuchSavepoint(command);
                }
                return "ROLLBACK";
            }
            default -> {
                if (!routingExecutor.releaseSavepoint(command.key(), own, sql)) {
                    throw noSuchSavepoint(command);
                }
                return "RELEASE";
            }
        }
    }

    private static SQLException noSuchSavepoint(SavepointCommand command) {
        return new SQLException("savepoint \"" + command.name() + "\" does not exist", "3B001");
    }

    /**
     * PREPARE TRANSACTION hands the open transaction to the backend, to be finished later by COMMIT PREPARED or ROLLBACK
     * PREPARED. As on Postgres the session has no open transaction afterwards, whether preparing succeeded or not.
     */
    private String prepareTransaction(String sql) throws SQLException {
        if (!inTransaction) {
            return null;
        }
        if (routingExecutor.hasRoutedBranches() || !lease.inTransaction()) {
            endClientTransaction(false);
            throw new SQLException("PREPARE TRANSACTION is only supported for a transaction on the session's own backend; "
                    + "the transaction was rolled back", "0A000");
        }
        if (routingExecutor.transactionFailed()) {
            endClientTransaction(false);
            return "ROLLBACK";
        }
        try (java.sql.Statement prepare = lease.acquire().createStatement()) {
            prepare.execute(sql);
        } catch (SQLException e) {
            endClientTransaction(false);
            throw e;
        }
        endClientTransaction(true); // nothing is left open on the backend: this returns lease and session to autocommit
        return "PREPARE TRANSACTION";
    }

    /**
     * Reads locally-tracked state instead of {@code connection.getAutoCommit()} -- that used to be
     * called on every statement's reply, a real JDBC/driver call (and potentially a socket round
     * trip) for something {@link #handleTransactionControl} already knows exactly, and is the only
     * place that ever changes it.
     */
    private char readyForQueryStatus() {
        return inTransaction ? 'T' : 'I';
    }

    private record StartupStreams(DataInputStream in, DataOutputStream out) {
    }

    private StartupStreams performStartup(DataInputStream in, DataOutputStream out) throws IOException {
        StartupMessage startup = readStartupMessage(in, out);
        if (startup == null) {
            return null;
        }
        in = startup.in();
        out = startup.out();
        Map<String, String> params = startup.params();
        String username = params.getOrDefault("user", "");

        PgMessages.writeAuthCleartextPassword(out);
        int type = in.readUnsignedByte();
        if (type != 'p') {
            throw new IOException("expected PasswordMessage, got type " + type);
        }
        int len = in.readInt();
        byte[] body = new byte[len - 4];
        in.readFully(body);
        String password = new String(body, 0, body.length - 1, StandardCharsets.UTF_8);

        if (!authenticate(username, password)) {
            if (auditLog != null) {
                auditLog.record(com.sayonora.warp.audit.AuditEvent.of(
                        com.sayonora.warp.audit.AuditEvent.Type.DB_LOGIN_FAILED, username,
                        "pgwire login failed for user \"" + username + "\""));
            }
            PgMessages.writeErrorAndReady(out, "28P01", "password authentication failed for user \"" + username + "\"");
            return null;
        }
        if (roleAuthCache != null) {
            // Only when a real, distinguishable Postgres role was actually verified -- the
            // shared-credential fallback has no real per-connection identity to assert, and
            // asserting one anyway would let a single shared secret masquerade as a real user for
            // native-RLS/audit purposes.
            accessContext = new com.sayonora.warp.core.AccessContext(username, java.util.Set.of(), java.util.Map.of());
        }
        if (auditLog != null) {
            auditLog.record(com.sayonora.warp.audit.AuditEvent.of(
                    com.sayonora.warp.audit.AuditEvent.Type.DB_LOGIN_SUCCEEDED, username,
                    "pgwire login succeeded for user \"" + username + "\""
                            + (roleAuthCache != null ? " (real Postgres role)" : " (shared credential)")));
        }

        // Only AFTER a successful login, so an unauthenticated client cannot probe which backend and
        // set names exist. "options"/search_path are untouched.
        if (backendRegistry != null) {
            route = backendRegistry.connectionRouter().resolve(
                    com.sayonora.warp.core.ConnectionRouter.PROTO_POSTGRES, params.get("database"), username);
            if (route.isRejected()) {
                PgMessages.writeFatal(out, "3D000", "database \"" + route.requestedName() + "\" does not exist");
                return null;
            }
        }

        PgMessages.writeAuthOk(out);
        PgMessages.writeParameterStatus(out, "server_version", "14.0 (warp)");
        PgMessages.writeParameterStatus(out, "client_encoding", "UTF8");
        // Real gap found live fixing binary-format timestamp results: pgjdbc checks this exact
        // startup parameter to decide whether a binary date/timestamp value is the modern
        // int64-microseconds-since-2000-01-01 encoding (PgBinaryResultEncoder/PgBinaryParamDecoder
        // both assume this -- correct for every real Postgres server since 8.4) or the pre-8.4
        // float8-seconds encoding. Every real Postgres server still sends this parameter for
        // exactly that driver-compatibility reason, even though the underlying GUC has been
        // hardcoded "on" (unconfigurable) since 8.4 -- omitting it left pgjdbc to guess, and it
        // guessed wrong, silently decoding a correct binary timestamp as 2000-01-01 (its epoch).
        PgMessages.writeParameterStatus(out, "integer_datetimes", "on");
        PgMessages.writeBackendKeyData(out);
        PgMessages.writeReadyForQuery(out, 'I');
        out.flush();
        return new StartupStreams(in, out);
    }

    private record StartupMessage(DataInputStream in, DataOutputStream out, Map<String, String> params) {
    }

    private StartupMessage readStartupMessage(DataInputStream in, DataOutputStream out) throws IOException {
        while (true) {
            int len = in.readInt();
            int code = in.readInt();
            if (code == PgMessages.SSL_REQUEST_CODE) {
                if (TlsSupport.enabled(options, "PGWIRE")) {
                    out.writeByte('S');
                    out.flush();
                    try {
                        SSLSocket sslSocket = TlsSupport.provider(options, "PGWIRE").wrapServer(activeSocket, null);
                        sslSocket.startHandshake();
                        activeSocket = sslSocket;
                        in = new DataInputStream(sslSocket.getInputStream());
                        out = new DataOutputStream(sslSocket.getOutputStream());
                    } catch (RuntimeException e) {
                        throw new IOException("pgwire TLS upgrade failed", e);
                    }
                } else {
                    out.writeByte('N');
                    out.flush();
                }
                continue;
            }
            if (code == PgMessages.GSSENC_REQUEST_CODE) {
                out.writeByte('N');
                out.flush();
                continue;
            }
            if (code != PgMessages.PROTOCOL_VERSION_3_0) {
                throw new IOException("unsupported startup protocol version: " + code);
            }
            byte[] rest = new byte[len - 8];
            in.readFully(rest);
            return new StartupMessage(in, out, parseStartupParams(rest));
        }
    }

    private Map<String, String> parseStartupParams(byte[] rest) {
        Map<String, String> params = new LinkedHashMap<>();
        int i = 0;
        while (i < rest.length && rest[i] != 0) {
            int keyEnd = indexOfNul(rest, i);
            String key = new String(rest, i, keyEnd - i, StandardCharsets.UTF_8);
            int valStart = keyEnd + 1;
            int valEnd = indexOfNul(rest, valStart);
            String value = new String(rest, valStart, valEnd - valStart, StandardCharsets.UTF_8);
            params.put(key, value);
            i = valEnd + 1;
        }
        return params;
    }

    private static int indexOfNul(byte[] data, int from) {
        for (int i = from; i < data.length; i++) {
            if (data[i] == 0) {
                return i;
            }
        }
        return data.length;
    }

    private void queryLoop(DataInputStream in, DataOutputStream out) throws IOException {
        while (true) {
            int type = in.readUnsignedByte();
            int len = in.readInt();
            byte[] body = new byte[len - 4];
            in.readFully(body);

            switch (type) {
                case 'X' -> { return; }
                case 'Q' -> {
                    String simpleQuerySql = new String(body, 0, body.length - 1, StandardCharsets.UTF_8);
                    // RTT: from here (request fully parsed) through executeSimpleQuery's own
                    // out.flush() -- the one client-message-in, response-out boundary the simple
                    // query protocol actually has. Extended protocol (P/B/D/E/C below) can't offer
                    // the same honest span -- see SqlMetricsCollector's RTT javadoc.
                    long rttStart = System.nanoTime();
                    executeSimpleQuery(out, simpleQuerySql);
                    if (sqlMetrics != null) {
                        sqlMetrics.recordRtt(SourceDialect.POSTGRES, simpleQuerySql, System.nanoTime() - rttStart);
                    }
                }
                case 'P' -> dispatchExtended(out, () -> handleParse(out, body));
                case 'B' -> dispatchExtended(out, () -> handleBind(out, body));
                case 'D' -> dispatchExtended(out, () -> handleDescribe(out, body));
                case 'E' -> dispatchExtended(out, () -> handleExecute(out, body));
                case 'C' -> dispatchExtended(out, () -> handleClose(out, body));
                case 'H' -> out.flush();
                case 'S' -> handleSync(out);
                default -> throw new IOException("unsupported pgwire message type: " + (char) type);
            }
        }
    }

    @FunctionalInterface
    private interface ExtendedStep {
        void run() throws IOException, SQLException;
    }

    private void dispatchExtended(DataOutputStream out, ExtendedStep step) throws IOException {
        if (skipUntilSync) {
            return;
        }
        try {
            step.run();
        } catch (SQLException e) {

            if (!(e instanceof NothingRunException)) {
                routingExecutor.markTransactionFailed();
            }
            if (lastExtendedSql != null) {
                recordFailure(lastExtendedSql, e);
            }
            PgMessages.writeErrorResponse(out, sqlState(e), e.getMessage() == null ? "backend error" : e.getMessage());
            out.flush();
            skipUntilSync = true;
        } catch (IOException e) {
            // Real bug, found live auditing this frontend: PgBinaryParamDecoder throws a plain
            // IOException (not SQLException) for a bind value whose binary-format type it doesn't
            // decode (UUID/JSON/JSONB/NUMERIC/arrays -- see that class's own javadoc). Before this
            // fix, that IOException propagated straight out of dispatchExtended and up through
            // queryLoop uncaught, killing the ENTIRE connection over one unsupported parameter
            // type -- turning "this one statement can't bind a UUID" into "this client's session
            // is now dead," including every other unrelated statement already pending on it.
            // Every real Postgres server error is recoverable at the statement level; this must
            // be too. IOExceptions from genuine socket I/O failure (a truly dead connection)
            // still ultimately terminate the session the same way they always did -- they just
            // do it via the normal write-side IOException the next real I/O call raises, not via
            // this decode-time exception being conflated with one.
            // Not recordFailure: this is a protocol-level bind-decode failure before the
            // statement ever reached the backend, not a real backend SQL failure -- there's
            // nothing meaningful to attribute to the backend/failed-statement log here.
            routingExecutor.markTransactionFailed();
            PgMessages.writeErrorResponse(out, "08P01", e.getMessage() == null ? "protocol error" : e.getMessage());
            out.flush();
            skipUntilSync = true;
        }
    }

    private void handleSync(DataOutputStream out) throws IOException {
        skipUntilSync = false;
        PgMessages.writeReadyForQuery(out, readyForQueryStatus());
        out.flush();
    }

    private void handleParse(DataOutputStream out, byte[] body) throws IOException, SQLException {
        PgBodyReader r = new PgBodyReader(body);
        String stmtName = r.readCString();
        String sql = r.readCString();
        int numParamTypes = r.readInt16();
        int[] paramTypeOids = new int[numParamTypes];
        for (int i = 0; i < numParamTypes; i++) {
            paramTypeOids[i] = r.readInt32();
        }
        lastExtendedSql = sql;
        refuseTransactionBatch(sql);
        preparedStatements.put(stmtName, new PreparedStatementInfo(sql, paramTypeOids));
        PgMessages.writeParseComplete(out);
    }

    private void handleBind(DataOutputStream out, byte[] body) throws IOException, SQLException {
        PgBodyReader r = new PgBodyReader(body);
        String portalName = r.readCString();
        String stmtName = r.readCString();
        PreparedStatementInfo stmtInfo = preparedStatements.get(stmtName);
        if (stmtInfo == null) {
            throw new IOException("no such prepared statement: " + stmtName);
        }
        int numParamFormats = r.readInt16();
        int[] paramFormats = new int[numParamFormats];
        for (int i = 0; i < numParamFormats; i++) {
            paramFormats[i] = r.readInt16();
        }
        int numParams = r.readInt16();
        List<Object> rawParams = new ArrayList<>(numParams);
        for (int i = 0; i < numParams; i++) {
            int valueLen = r.readInt32();
            if (valueLen == -1) {
                rawParams.add(null);
                continue;
            }
            int format = numParamFormats == 0 ? 0 : paramFormats[Math.min(i, numParamFormats - 1)];
            byte[] valueBytes = r.readBytes(valueLen);
            int oid = i < stmtInfo.paramTypeOids().length ? stmtInfo.paramTypeOids()[i] : 0;
            if (format == 0) {
                rawParams.add(PgBinaryParamDecoder.decodeText(oid, new String(valueBytes, StandardCharsets.UTF_8)));
            } else {
                // oid above is the real Postgres type OID the client declared for this
                // placeholder in its own Parse message -- see PreparedStatementInfo's javadoc
                // for why this has to be threaded through from there instead of guessed here.
                rawParams.add(PgBinaryParamDecoder.decode(oid, valueBytes, i));
            }
        }
        int numResultFormats = r.readInt16();
        int[] resultFormatCodes = new int[numResultFormats];
        for (int i = 0; i < numResultFormats; i++) {
            resultFormatCodes[i] = r.readInt16();
        }

        String sql = stmtInfo.sql();
        lastExtendedSql = sql;

        String controlTag = handleTransactionControl(sql);
        if (controlTag != null) {
            portals.put(portalName, Portal.control(sql, controlTag, resultFormatCodes));
            PgMessages.writeBindComplete(out);
            return;
        }

        List<Object> orderedBinds = new ArrayList<>();
        String jdbcSql = rewriteDollarParams(sql, rawParams, orderedBinds);

        Runnable afterSuccess = prepareStateEffects(sql);
        Statement statement = route.apply(Statement.of(SourceDialect.POSTGRES, jdbcSql, orderedBinds, accessContext));
        ExecutionResult result = executeReleasing(statement, afterSuccess);
        portals.put(portalName, new Portal(sql, result, resultFormatCodes));
        PgMessages.writeBindComplete(out);
    }

    private static String rewriteDollarParams(String sql, List<Object> rawParams, List<Object> orderedBinds) {
        Matcher matcher = DOLLAR_PARAM.matcher(sql);
        StringBuilder rewritten = new StringBuilder();
        int last = 0;
        while (matcher.find()) {
            rewritten.append(sql, last, matcher.start());
            rewritten.append('?');
            int index = Integer.parseInt(matcher.group(1)) - 1;
            orderedBinds.add(index >= 0 && index < rawParams.size() ? rawParams.get(index) : null);
            last = matcher.end();
        }
        rewritten.append(sql, last, sql.length());
        return rewritten.toString();
    }

    private void handleDescribe(DataOutputStream out, byte[] body) throws IOException {
        PgBodyReader r = new PgBodyReader(body);
        char kind = (char) r.readByte();
        String name = r.readCString();
        if (kind == 'S') {
            // Real bug, found live auditing this frontend for GA transparency: this always
            // claimed 0 parameters regardless of the real statement -- but the client's own real
            // declared OIDs from its Parse message are sitting right here in preparedStatements
            // the whole time (see PreparedStatementInfo's own javadoc). Some drivers/tools use
            // Describe(Statement) for real parameter-count/type introspection (e.g. building
            // ParameterMetaData) and would misbehave being told a parameterized statement has no
            // parameters at all.
            PreparedStatementInfo stmtInfo = preparedStatements.get(name);
            PgMessages.writeParameterDescription(out, stmtInfo == null ? new int[0] : stmtInfo.paramTypeOids());
            PgMessages.writeNoData(out);
            return;
        }
        Portal portal = portals.get(name);
        if (portal == null) {
            throw new IOException("no such portal: " + name);
        }
        if (portal.result().isQuery()) {
            PgMessages.writeRowDescription(out, portal.result().columnNames(), portal.result().columnJdbcTypes(),
                    portal.result().columnTypeNames(), binaryColumnsFor(portal));
        } else {
            PgMessages.writeNoData(out);
        }
    }

    private void handleExecute(DataOutputStream out, byte[] body) throws IOException {
        PgBodyReader r = new PgBodyReader(body);
        String portalName = r.readCString();
        int maxRows = r.readInt32();
        Portal portal = portals.get(portalName);
        if (portal == null) {
            throw new IOException("no such portal: " + portalName);
        }
        // RTT: Execute's own span is honest on its own -- unlike Bind (which ran the query but
        // sends nothing) it does no backend re-execution and has no client-paced gap inside it,
        // just "read this request, stream rows, write the response" -- see SqlMetricsCollector's
        // RTT javadoc for why Bind itself never gets a sample.
        long rttStart = System.nanoTime();
        try {
            if (portal.controlTag() != null) {
                PgMessages.writeCommandComplete(out, portal.controlTag());
                return;
            }
            if (!portal.result().isQuery()) {
                PgMessages.writeCommandComplete(out, commandTag(portal.sqlText(), (int) portal.result().updateCount()));
                return;
            }
            List<List<Object>> rows = portal.result().rows();
            boolean[] binaryColumns = binaryColumnsFor(portal);
            int start = portal.nextRow()[0];
            int end = maxRows <= 0 ? rows.size() : Math.min(rows.size(), start + maxRows);
            for (int i = start; i < end; i++) {
                PgMessages.writeDataRow(out, rows.get(i), portal.result().columnJdbcTypes(),
                        portal.result().columnTypeNames(), binaryColumns);
            }
            portal.nextRow()[0] = end;
            if (end < rows.size()) {
                PgMessages.writePortalSuspended(out);
            } else {
                PgMessages.writeCommandComplete(out, "SELECT " + rows.size());
            }
        } finally {
            if (sqlMetrics != null) {
                sqlMetrics.recordRtt(SourceDialect.POSTGRES, portal.sqlText(), System.nanoTime() - rttStart);
            }
        }
    }

    private void handleClose(DataOutputStream out, byte[] body) throws IOException {
        PgBodyReader r = new PgBodyReader(body);
        char kind = (char) r.readByte();
        String name = r.readCString();
        if (kind == 'S') {
            preparedStatements.remove(name);
        } else {
            portals.remove(name);
        }
        PgMessages.writeCloseComplete(out);
    }

    private void executeSimpleQuery(DataOutputStream out, String sql) throws IOException {
        try {
            refuseTransactionBatch(sql);
            String controlTag = handleTransactionControl(sql);
            if (controlTag != null) {
                PgMessages.writeCommandComplete(out, controlTag);
                PgMessages.writeReadyForQuery(out, readyForQueryStatus());
                out.flush();
                return;
            }
            Runnable afterSuccess = prepareStateEffects(sql);
            Statement statement = route.apply(Statement.of(SourceDialect.POSTGRES, sql, List.of(), accessContext));
            ExecutionResult result = executeReleasing(statement, afterSuccess);
            if (result.isQuery()) {
                PgMessages.writeRowDescription(out, result.columnNames(), result.columnJdbcTypes(),
                        result.columnTypeNames(), null);
                for (List<Object> row : result.rows()) {
                    PgMessages.writeDataRow(out, row, result.columnJdbcTypes(), result.columnTypeNames(), null);
                }
                PgMessages.writeCommandComplete(out, "SELECT " + result.rows().size());
            } else {
                PgMessages.writeCommandComplete(out, commandTag(sql, (int) result.updateCount()));
            }
            PgMessages.writeReadyForQuery(out, readyForQueryStatus());
            out.flush();
        } catch (SQLException e) {
            
            boolean nothingRan = e instanceof NothingRunException;
            if (!nothingRan) {
                routingExecutor.markTransactionFailed();
            }
            recordFailure(sql, e);
            String message = e.getMessage() == null ? "backend error" : e.getMessage();
            if (nothingRan) {
                // saying the transaction is over would leave the client unaware of what it holds
                PgMessages.writeErrorResponse(out, sqlState(e), message);
                PgMessages.writeReadyForQuery(out, readyForQueryStatus());
            } else {
                PgMessages.writeErrorAndReady(out, sqlState(e), message);
            }
            out.flush();
        }
    }

    private void recordFailure(String sql, SQLException e) {
        if (e instanceof UntranslatableQueryException) {
            failedStatementLog.record(SourceDialect.POSTGRES, sql,
                    FailedStatementLog.FailureType.UNTRANSLATABLE, null, null, e.getMessage());
        } else {
            failedStatementLog.record(SourceDialect.POSTGRES, sql,
                    FailedStatementLog.FailureType.BACKEND_ERROR, e.getSQLState(), null, e.getMessage());
        }
    }

    private static String sqlState(SQLException e) {
        String state = e.getSQLState();
        return state == null || state.isBlank() ? "58000" : state;
    }

    /** Whether {@code sql}, a {@code COMMIT} or {@code ROLLBACK}, is the one that finishes a prepared transaction. */
    private static boolean finishesPrepared(String sql) {
        List<SqlTokens.Token> words = SqlTokens.tokenize(SourceDialect.POSTGRES, sql);
        return words != null && isWord(words, 1, "prepared");
    }

    static String commandTag(String sql, int updateCount) {
        String verb = com.sayonora.warp.core.SqlKeywords.verb(sql, SourceDialect.POSTGRES);
        return switch (verb) {
            case "INSERT" -> "INSERT 0 " + updateCount;
            case "UPDATE" -> "UPDATE " + updateCount;
            case "DELETE" -> "DELETE " + updateCount;
            case "MERGE" -> "MERGE " + updateCount;
            case "COMMIT", "ROLLBACK" -> finishesPrepared(sql) ? verb + " PREPARED" : verb;
            default -> verb;
        };
    }
}
