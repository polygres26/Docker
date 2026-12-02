package com.sayonora.warp.mywire;

import com.mysql.cj.jdbc.JdbcConnection;
import com.mysql.cj.protocol.ServerSession;
import com.mysql.cj.protocol.ServerSessionStateController;
import com.mysql.cj.protocol.ServerSessionStateController.ServerSessionStateChanges;
import com.mysql.cj.protocol.ServerSessionStateController.SessionStateChange;
import com.mysql.cj.protocol.ServerSessionStateController.SessionStateChangesListener;
import com.sayonora.warp.core.ExecutionResult;
import com.sayonora.warp.core.NativeBackendSession;
import com.sayonora.warp.core.NativeSessionEffects;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What one mywire session on a real MySQL backend leaves on its connection. The backend's own status flags say whether a
 * transaction is open and whether autocommit is on, and its session state tracking whether a statement left something
 * else behind (a procedure that made a temporary table, which the statement's text does not show). This also recognises
 * the statements that are nothing but transaction control, which go to the backend as written, past the pipeline.
 *
 * <p>MySQL keeps LAST_INSERT_ID() per connection too, but nearly every session inserts, so keeping the connection for it
 * would end multiplexing. The value travels with the session instead: it is read before the connection goes back to the
 * pool and put on the next one before a statement that asks for it.
 *
 * <p>One instance per session.
 */
final class MySqlNativeTransactions implements NativeBackendSession.Engine {

    private static final Logger log = LoggerFactory.getLogger(MySqlNativeTransactions.class);

    /** Physical connections session state tracking has been asked of. */
    private static final Map<JdbcConnection, Boolean> TRACKED = Collections.synchronizedMap(new WeakHashMap<>());

    private static final int REPORTED_IDS_KEPT = 1024;

    /** The session's LAST_INSERT_ID(), unless the held connection has a newer one. */
    private long insertId;
    /** The held connection's LAST_INSERT_ID() is the session's. */
    private boolean insertIdOnConnection;
    /** ... and may have moved on since {@link #insertId} was read. */
    private boolean insertIdMoved;
    /** Ids the held connection reported while it did not have the session's value. A statement reports the id it was
     * given as well as one the server generated; only the latter moves LAST_INSERT_ID(), which tells them apart. */
    private final Set<Long> reportedIds = new LinkedHashSet<>();

    private static final String NAME = "(?:`(?:[^`]|``)*`|[^\\s;`]+)";
    private static final String START_OPTION = "(?:with\\s+consistent\\s+snapshot|read\\s+write|read\\s+only)";
    private static final Pattern OTHER_CONTROL = pattern(
            "start\\s+transaction(?:\\s+" + START_OPTION + "(?:\\s*,\\s*" + START_OPTION + ")*)?"
                    + "|begin(?:\\s+work)?"
                    + "|set\\s+(?:session\\s+|local\\s+|@@(?:session\\.|local\\.)?)?autocommit\\s*:?=\\s*'?(?:0|1|on|off|true|false)'?"
                    + "|savepoint\\s+" + NAME
                    + "|release\\s+savepoint\\s+" + NAME
                    + "|rollback(?:\\s+work)?\\s+to(?:\\s+savepoint)?\\s+" + NAME);
    private static final String COMPLETION = "(?:\\s+work)?(?:\\s+and(?:\\s+no)?\\s+chain)?(?:\\s+(?:no\\s+)?release)?";
    private static final Pattern COMMIT = pattern("commit" + COMPLETION);
    private static final Pattern ROLLBACK = pattern("rollback" + COMPLETION);
    // The session's (or the next transaction's) characteristics; SET GLOBAL / PERSIST are not the session's business.
    private static final Pattern CHARACTERISTICS = pattern(
            "set\\s+(?:session\\s+|local\\s+|@@(?:session\\.|local\\.)?)?"
                    + "(?:transaction\\s+(?:isolation\\s+level|read\\s+(?:only|write))\\b.*"
                    + "|(?:transaction_isolation|tx_isolation|transaction_read_only|tx_read_only)\\s*:?=.*)");
    // Comments before and after the statement (not /*! ... */, which MySQL executes) and its terminator.
    private static final Pattern LEADING = Pattern.compile("^(?:\\s+|/\\*(?!!).*?\\*/|(?:--\\s|#)[^\\n]*)+", Pattern.DOTALL);
    private static final Pattern TRAILING = Pattern.compile("(?:\\s+|;|/\\*(?!!)(?:(?!\\*/).)*\\*/)+$", Pattern.DOTALL);

    private static Pattern pattern(String regex) {
        return Pattern.compile("(?:" + regex + ")", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    }

    private static String bare(String sql) {
        return TRAILING.matcher(LEADING.matcher(sql).replaceFirst("")).replaceFirst("");
    }

    /** What {@code sql} is, if it is a transaction statement and nothing else; otherwise {@code null}. */
    static NativeBackendSession.Ran transactionStatement(String sql) {
        String statement = bare(sql);
        if (COMMIT.matcher(statement).matches()) {
            return NativeBackendSession.Ran.COMMIT;
        }
        if (ROLLBACK.matcher(statement).matches()) {
            return NativeBackendSession.Ran.ROLLBACK;
        }
        return OTHER_CONTROL.matcher(statement).matches() ? NativeBackendSession.Ran.STATEMENT : null;
    }

    /** True for a statement that sets how this session's transactions behave, which stays on the connection it ran on. */
    static boolean setsTransactionCharacteristics(String sql) {
        return CHARACTERISTICS.matcher(bare(sql)).matches();
    }

    @Override
    public NativeBackendSession.State state(Connection connection, boolean afterError) throws SQLException {
        JdbcConnection mysql = connection.unwrap(JdbcConnection.class);
        if (afterError) {
            // An error packet carries no status flags (a procedure may have started a transaction and then failed).
            // The terminator of a diagnostics statement does, and leaves SHOW WARNINGS / SHOW ERRORS as it was.
            try (java.sql.Statement statement = mysql.createStatement();
                    ResultSet rs = statement.executeQuery("SHOW COUNT(*) WARNINGS")) {
                while (rs.next()) {
                    rs.getLong(1);
                }
            }
        }
        ServerSession server = mysql.getSession().getServerSession();
        return new NativeBackendSession.State(server.inTransactionOnServer(), server.isAutocommit());
    }

    @Override
    public NativeSessionEffects.Effect effectOf(String sql) {
        return NativeSessionEffects.mysql(sql);
    }

    @Override
    public boolean needsOwnConnection(String sql) {
        return NativeSessionEffects.mysqlReadsInsertId(sql);
    }

    @Override
    public void borrowed(Connection connection) throws SQLException {
        insertIdOnConnection = false;
        insertIdMoved = false;
        reportedIds.clear();
        JdbcConnection mysql = connection.unwrap(JdbcConnection.class);
        if (TRACKED.putIfAbsent(mysql, Boolean.TRUE) != null) {
            return;
        }
        try (java.sql.Statement statement = mysql.createStatement()) {
            statement.execute("SET SESSION session_track_state_change = ON");
        } catch (SQLException e) {
            log.warn("mywire bridge: the backend does not report session state changes, so only what a statement's "
                    + "text shows keeps a session on its connection: {}", e.getMessage());
        }
    }

    @Override
    public NativeBackendSession.Watch watch(Connection connection) throws SQLException {
        ServerSessionStateController controller = connection.unwrap(JdbcConnection.class).getServerSessionStateController();
        if (controller == null) {
            return null;
        }
        Reports reports = new Reports(controller);
        controller.addSessionStateChangesListener(reports);
        return reports;
    }

    private static final class Reports implements NativeBackendSession.Watch, SessionStateChangesListener {
        private final ServerSessionStateController controller;
        private boolean stateLeft;

        Reports(ServerSessionStateController controller) {
            this.controller = controller;
        }

        @Override
        public void handleSessionStateChanges(ServerSessionStateChanges changes) {
            for (SessionStateChange change : changes.getSessionStateChangesList()) {
                int type = change.getType();
                stateLeft |= type == ServerSessionStateController.SESSION_TRACK_STATE_CHANGE
                        || type == ServerSessionStateController.SESSION_TRACK_SCHEMA;
            }
        }

        @Override
        public boolean stateLeft() {
            return stateLeft;
        }

        @Override
        public void close() {
            controller.removeSessionStateChangesListener(this);
        }
    }

    @Override
    public void beforeStatement(Connection connection, String sql) throws SQLException {
        boolean maySet = NativeSessionEffects.mysqlMaySetInsertId(sql);
        if (maySet || NativeSessionEffects.mysqlReadsInsertId(sql)) {
            putInsertIdOn(connection);
            insertIdMoved |= maySet;
        }
    }

    @Override
    public void ran(String sql, ExecutionResult result) {
        long id = result.generatedKey();
        if (id == 0) {
            return;
        }
        if (insertIdOnConnection) {
            insertIdMoved = true;
            return;
        }
        reportedIds.add(id);
        if (reportedIds.size() > REPORTED_IDS_KEPT) {
            var oldest = reportedIds.iterator();
            oldest.next();
            oldest.remove();
        }
    }

    @Override
    public void releasing(Connection connection) throws SQLException {
        if (insertIdOnConnection ? insertIdMoved : !reportedIds.isEmpty()) {
            long onConnection = query(connection, "SELECT LAST_INSERT_ID()");
            if (insertIdOnConnection || reportedIds.contains(onConnection)) {
                insertId = onConnection;
            }
        }
        insertIdOnConnection = false;
        insertIdMoved = false;
        reportedIds.clear();
    }

    private void putInsertIdOn(Connection connection) throws SQLException {
        if (insertIdOnConnection) {
            return;
        }
        long onConnection = reportedIds.isEmpty() ? 0 : query(connection, "SELECT LAST_INSERT_ID()");
        if (reportedIds.contains(onConnection)) {
            insertId = onConnection; // generated here
        } else {
            query(connection, "SELECT LAST_INSERT_ID(" + insertId + ")");
        }
        insertIdOnConnection = true;
        reportedIds.clear();
    }

    private static long query(Connection connection, String sql) throws SQLException {
        try (java.sql.Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
