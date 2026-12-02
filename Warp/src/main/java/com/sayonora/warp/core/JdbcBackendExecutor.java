package com.sayonora.warp.core;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class JdbcBackendExecutor implements BackendExecutor {

    private static final Logger log = LoggerFactory.getLogger(JdbcBackendExecutor.class);

    private Connection connection;
    private final com.sayonora.warp.core.access.NativeRlsSessionInitializer nativeRlsInitializer;

    /** Real, found-live optimization: {@code execute()} used to {@code prepareStatement}/close a
     * brand-new {@link PreparedStatement} on every single call, even for the exact same SQL text
     * repeated hundreds of times (e.g. a hot parameterized {@code SELECT ... WHERE id = ?}) --
     * which meant pgjdbc's own server-side prepare (activated only once the SAME {@code
     * PreparedStatement} object has actually been executed {@code prepareThreshold} times, 5 by
     * default) could never trigger: every call started a fresh object with its own
     * execution-count back at zero. Postgres re-parsed and re-planned the identical statement
     * from scratch on every call, forever.
     *
     * <p>Fixed by keeping one {@code PreparedStatement} per (connection, exact SQL text) and
     * reusing it across calls -- {@code bindParams} still get rebound fresh every time via {@code
     * setObject} in {@link #executeOnPreparedStatement}, only the parse/plan is what gets reused.
     * Bounded to {@link #STATEMENT_CACHE_MAX_SIZE} entries, LRU-evicted, closing the evicted
     * statement -- an unbounded cache would leak server-side prepared statements for genuinely
     * one-off/ad-hoc SQL (e.g. a client that embeds literal values directly in the text instead of
     * binding them, so every call is a distinct string) that's never repeated. On any {@link
     * SQLException} from execution, the offending entry is evicted and closed rather than kept --
     * defensive: a statement object that just failed isn't assumed safe to hand back out. {@link
     * #rebind} (a failover/reconnect) closes and clears every cached entry, since a {@code
     * PreparedStatement} is only ever valid against the connection that created it. */
    private static final int STATEMENT_CACHE_MAX_SIZE = 256;
    private final Map<String, PreparedStatement> statementCache = new LinkedHashMap<>(16, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, PreparedStatement> eldest) {
            if (size() > STATEMENT_CACHE_MAX_SIZE) {
                closeQuietly(eldest.getValue());
                return true;
            }
            return false;
        }
    };

    public JdbcBackendExecutor(Connection connection) {
        this(connection, null);
    }

    public JdbcBackendExecutor(Connection connection, com.sayonora.warp.core.access.NativeRlsSessionInitializer nativeRlsInitializer) {
        this.connection = connection;
        this.nativeRlsInitializer = nativeRlsInitializer;
    }

    public void rebind(Connection connection) {
        closeAllCachedStatements();
        this.connection = connection;
    }

    // Connection multiplexing (SessionConnectionLease): when bound, the connection is borrowed HERE, at the
    // last moment before the statement really needs the backend -- after firewall / QoS / cache stages have
    // had their say -- instead of by the session handler up front. A pooled connection is a new proxy per
    // borrow whose statements were closed on release, so the per-connection statement cache is dropped when
    // the connection changes (pgjdbc's own per-physical-connection server-prepared cache, enabled by
    // WARP_STMT_CACHE_SIZE, keeps repeated statements cheap across borrows).
    private com.sayonora.warp.core.SessionConnectionLease lease;

    public void bindLease(com.sayonora.warp.core.SessionConnectionLease lease) {
        this.lease = lease;
    }

    private void useLeasedConnection() throws SQLException {
        if (lease != null) {
            Connection leased = lease.acquire();
            if (leased != connection) {
                closeAllCachedStatements();
                connection = leased;
            }
        }
    }

    /** Runs {@code statement}, which has no binds, as written through a plain {@code Statement}. A prepared one wraps it
     * in {@code sp_executesql} on SQL Server, which undoes SET and USE and drops temporary tables when it returns. The
     * first result is the answer, as with {@link #execute}; the rest are read so that a later error is not missed. */
    ExecutionResult executeAsBatch(Statement statement) throws SQLException {
        useLeasedConnection();
        try (java.sql.Statement plain = connection.createStatement()) {
            ExecutionResult result;
            if (plain.execute(statement.sqlText())) {
                try (ResultSet rs = plain.getResultSet()) {
                    result = readResultSet(rs);
                }
            } else {
                result = ExecutionResult.ofUpdate(Math.max(plain.getUpdateCount(), 0), 0);
            }
            while (plain.getMoreResults() || plain.getUpdateCount() != -1) {
                // the remaining results of the batch
            }
            return result;
        }
    }

    /** Prepared statements kept for reuse are closed: they were prepared for the connection as it was. */
    void forgetStatements() {
        closeAllCachedStatements();
    }

    @Override
    public ExecutionResult execute(Statement statement) throws SQLException {

        useLeasedConnection();
        if (nativeRlsInitializer != null
                && (!statement.accessContext().isAnonymous() || nativeRlsInitializer.runEvenWhenAnonymous()
                        || nativeRlsInitializer.needsRunEvenWhenAnonymous(connection))) {
            nativeRlsInitializer.initialize(connection, statement.accessContext());
        }
        String sqlText = stripTrailingSemicolon(statement.sqlText());
        PreparedStatement stmt = statementCache.get(sqlText);
        if (stmt == null) {
            // RETURN_GENERATED_KEYS is harmless to request unconditionally -- pgjdbc (the only
            // backend driver this executor targets) only appends its RETURNING machinery for
            // INSERT statements; for everything else getGeneratedKeys() just comes back empty and
            // executeOnPreparedStatement()'s own read of it below is a no-op. Real gap this closes:
            // without it, a MySQL/Oracle app relying on the backend to assign an auto-increment /
            // sequence-based primary key got LAST_INSERT_ID()/getGeneratedKeys() == 0 always.
            stmt = connection.prepareStatement(sqlText, java.sql.Statement.RETURN_GENERATED_KEYS);
            statementCache.put(sqlText, stmt);
        }
        try {
            return executeOnPreparedStatement(stmt, statement.bindParams());
        } catch (SQLException e) {
            statementCache.remove(sqlText);
            closeQuietly(stmt);
            if (e.getErrorCode() == ORA_RETURNING_WITH_TABLE_VALUE_CONSTRUCTOR) {
                // Oracle 23ai: the driver turns RETURN_GENERATED_KEYS into a RETURNING clause, which a multi-row
                // INSERT ... VALUES (...), (...) does not allow. Run it plainly; there is no single generated key to return.
                PreparedStatement plain = connection.prepareStatement(sqlText);
                try {
                    return executeOnPreparedStatement(plain, statement.bindParams());
                } finally {
                    closeQuietly(plain);
                }
            }
            throw e;
        }
    }

    private static final int ORA_RETURNING_WITH_TABLE_VALUE_CONSTRUCTOR = 63809;

    private void closeAllCachedStatements() {
        for (PreparedStatement stmt : statementCache.values()) {
            closeQuietly(stmt);
        }
        statementCache.clear();
    }

    private static void closeQuietly(PreparedStatement stmt) {
        try {
            stmt.close();
        } catch (SQLException e) {
            log.debug("jdbc backend executor: failed to close a cached PreparedStatement -- harmless, "
                    + "the connection's own close will reclaim it regardless", e);
        }
    }

    static ExecutionResult executeOnPreparedStatement(PreparedStatement stmt, List<Object> binds) throws SQLException {
        for (int i = 0; i < binds.size(); i++) {
            stmt.setObject(i + 1, coerce(binds.get(i)));
        }
        boolean hasResultSet = stmt.execute();
        if (hasResultSet) {
            try (ResultSet rs = stmt.getResultSet()) {
                return readResultSet(rs);
            }
        }
        long generatedKey = 0;
        try (ResultSet keys = stmt.getGeneratedKeys()) {
            if (keys.next()) {
                generatedKey = keys.getLong(1);
            }
        } catch (SQLException ignoredNoGeneratedKeysSupport) {
            // Some backends/drivers throw rather than return an empty ResultSet for statements
            // that never asked for generated keys in a way they support -- treat identically to
            // "no generated key", since that's exactly what it means here.
        }
        return ExecutionResult.ofUpdate(Math.max(stmt.getUpdateCount(), 0), generatedKey);
    }

    private static String stripTrailingSemicolon(String sql) {
        String trimmed = sql.stripTrailing();
        return trimmed.endsWith(";") ? trimmed.substring(0, trimmed.length() - 1) : sql;
    }

    private static Object coerce(Object value) {
        if (!(value instanceof String s) || s.isEmpty()) {
            return value;
        }
        try {
            return Long.valueOf(s);
        } catch (NumberFormatException ignoredNotAnInteger) {
            
        }
        try {
            return new java.math.BigDecimal(s);
        } catch (NumberFormatException ignoredNotANumber) {
            return s;
        }
    }

    /** Callback for {@link #streamOnPreparedStatement} -- {@code onColumns} fires exactly once,
     * before any {@code onRow} call, matching {@link ExecutionResult#columns()}'s "known up front"
     * shape; {@code onRow} fires once per result row, in cursor order, instead of the row being
     * accumulated into an in-memory {@code List} the way {@link #readResultSet} does. Used by
     * {@code core/parallel/}'s partitioned join executor to consume a leaf scan's rows as they
     * arrive from the backend rather than waiting for the whole result set to materialize first --
     * a genuine, separate streaming path, deliberately not a change to {@link #readResultSet}
     * itself (every other caller of {@link #executeOnPreparedStatement} keeps its current,
     * fully-materialized behavior unchanged). */
    interface StreamingRowHandler {
        void onColumns(List<ColumnInfo> columns) throws SQLException;

        void onRow(List<Object> row) throws SQLException;
    }

    /** Streaming sibling of {@link #executeOnPreparedStatement} -- same bind-param coercion, same
     * {@link ColumnInfo} construction, same {@link #materializeLob} per-value conversion, but each
     * row is handed to {@code handler.onRow} as soon as it's read instead of being collected into
     * an {@code ExecutionResult}. Only meaningful for statements that produce a result set; a
     * caller that might pass an update/DDL statement must check {@code hasResultSet} independently
     * before choosing this method, since it does not return an update count. */
    static void streamOnPreparedStatement(PreparedStatement stmt, List<Object> binds, StreamingRowHandler handler)
            throws SQLException {
        for (int i = 0; i < binds.size(); i++) {
            stmt.setObject(i + 1, coerce(binds.get(i)));
        }
        boolean hasResultSet = stmt.execute();
        if (!hasResultSet) {
            throw new SQLException("streamOnPreparedStatement: statement produced no result set "
                    + "-- only meaningful for queries, not updates/DDL");
        }
        try (ResultSet rs = stmt.getResultSet()) {
            ResultSetMetaData md = rs.getMetaData();
            int columnCount = md.getColumnCount();
            List<ColumnInfo> columns = new ArrayList<>(columnCount);
            for (int i = 1; i <= columnCount; i++) {
                columns.add(new ColumnInfo(md.getColumnLabel(i), md.getColumnType(i), md.getPrecision(i), md.getScale(i),
                        md.getColumnDisplaySize(i), md.isNullable(i) != ResultSetMetaData.columnNoNulls,
                        md.getColumnTypeName(i)));
            }
            handler.onColumns(columns);
            while (rs.next()) {
                List<Object> row = new ArrayList<>(columnCount);
                for (int i = 1; i <= columnCount; i++) {
                    Object value = rs.getObject(i);
                    row.add(rs.wasNull() ? null : materializeLob(value));
                }
                handler.onRow(row);
            }
        }
    }

    private static ExecutionResult readResultSet(ResultSet rs) throws SQLException {
        ResultSetMetaData md = rs.getMetaData();
        int columnCount = md.getColumnCount();
        List<ColumnInfo> columns = new ArrayList<>(columnCount);
        for (int i = 1; i <= columnCount; i++) {
            columns.add(new ColumnInfo(md.getColumnLabel(i), md.getColumnType(i), md.getPrecision(i), md.getScale(i),
                    md.getColumnDisplaySize(i), md.isNullable(i) != ResultSetMetaData.columnNoNulls,
                    md.getColumnTypeName(i)));
        }
        List<List<Object>> rows = new ArrayList<>();
        while (rs.next()) {
            List<Object> row = new ArrayList<>(columnCount);
            for (int i = 1; i <= columnCount; i++) {
                Object value = rs.getObject(i);
                row.add(rs.wasNull() ? null : materializeLob(value));
            }
            rows.add(row);
        }
        return ExecutionResult.ofQuery(columns, rows);
    }

    /** A CLOB/BLOB column's {@code getObject} returns a real JDBC {@link java.sql.Clob}/{@link
     * java.sql.Blob} locator object, not its content -- every wire protocol's own row-encoding
     * expects a plain value (a String, a byte[], a number) it already knows how to write, not a
     * locator it would have to separately stream. Materializing here, at the one place every
     * protocol's query results pass through, means a real backend CLOB/BLOB column round-trips as
     * plain text/bytes everywhere (orawire included, where {@code RequestLoop.toColumnMetadata}
     * maps {@code Types.CLOB}/{@code Types.BLOB} to VARCHAR2/RAW accordingly) instead of failing
     * or producing a locator's generic {@code toString()} garbage. Deliberately eager/whole-value
     * (no streaming) -- real LOB streaming is a materially larger, separate piece of work; this
     * covers the common case of a LOB column that comfortably fits in memory. */
    private static Object materializeLob(Object value) throws SQLException {
        if (value instanceof java.sql.Clob clob) {
            long length = clob.length();
            return length == 0 ? "" : clob.getSubString(1, (int) length);
        }
        if (value instanceof java.sql.Blob blob) {
            long length = blob.length();
            return length == 0 ? new byte[0] : blob.getBytes(1, (int) length);
        }
        return value;
    }
}
