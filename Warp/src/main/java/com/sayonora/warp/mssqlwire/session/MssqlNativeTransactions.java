package com.sayonora.warp.mssqlwire.session;

import com.sayonora.warp.core.NativeBackendSession;
import com.sayonora.warp.core.NativeSessionEffects;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.regex.Pattern;

/**
 * Transactions of an mssqlwire session on a real SQL Server backend: {@code @@TRANCOUNT} and the
 * {@code IMPLICIT_TRANSACTIONS} bit of {@code @@OPTIONS} say whether the session's connection has to be kept, and this
 * recognises the batches that are nothing but transaction control, among them the ones mssql-jdbc sends for
 * {@code Connection}'s own methods. Those go to the backend as written, past the pipeline, which would wrap them in
 * {@code sp_executesql} (a {@code SET} would be undone when it returns, an open {@code BEGIN TRAN} would raise error 266).
 */
final class MssqlNativeTransactions implements NativeBackendSession.Engine {

    static final MssqlNativeTransactions ENGINE = new MssqlNativeTransactions();

    private static final int IMPLICIT_TRANSACTIONS_OPTION = 2;

    private static final String NAME = "(?:\\[(?:[^\\]]|\\]\\])*\\]|\"[^\"]*\"|[@#\\w$]+)";
    private static final String TRAN = "tran(?:saction)?";
    private static final String DURABILITY = "(?:\\s+with\\s*\\(\\s*delayed_durability\\s*=\\s*(?:on|off)\\s*\\))?";
    private static final String GUARD = "(?:if\\s+@@trancount\\s*>\\s*0\\s+)?";
    private static final String COMMIT_UNIT = GUARD + "commit(?:\\s+(?:" + TRAN + "|work))?(?:\\s+" + NAME + ")??" + DURABILITY;
    private static final String ROLLBACK_UNIT = GUARD + "rollback(?:\\s+(?:" + TRAN + "|work))?(?:\\s+" + NAME + ")??";
    private static final String OTHER_UNIT = "(?:"
            + "set\\s+implicit_transactions\\s+(?:on|off)"
            + "|begin\\s+" + TRAN + "(?:\\s+" + NAME + ")??"
            + "|save\\s+" + TRAN + "\\s+" + NAME
            // Connection#setSavepoint
            + "|if\\s+@@trancount\\s*=\\s*0\\s+begin\\s+begin\\s+" + TRAN + "\\s+if\\s+@@trancount\\s*=\\s*2\\s+commit\\s+"
            + TRAN + "\\s+end"
            + ")";
    private static final String ISOLATION_UNIT =
            "set\\s+transaction\\s+isolation\\s+level\\s+(?:read\\s+uncommitted|read\\s+committed|repeatable\\s+read|serializable|snapshot)";
    private static final Pattern ONLY_CONTROL = pattern(
            "\\s*(?:(?:" + COMMIT_UNIT + "|" + ROLLBACK_UNIT + "|" + OTHER_UNIT + "|" + ISOLATION_UNIT + ")(?![\\w$#@])[\\s;]*)+");
    private static final Pattern HAS_COMMIT = pattern("(?<![\\w$#@])commit(?![\\w$#@])");
    private static final Pattern HAS_ROLLBACK = pattern("(?<![\\w$#@])rollback(?![\\w$#@])");
    private static final Pattern HAS_ISOLATION = pattern("(?<![\\w$#@])" + ISOLATION_UNIT);

    // A batch that is plain data access and names none of these cannot have opened or ended a transaction. Not asking
    // after those keeps @@ROWCOUNT and @@ERROR as the client's own statement left them.
    private static final Pattern DATA_ACCESS = pattern("\\s*(?:select|insert|update|delete|merge|with)(?![\\w$#@]).*");
    private static final Pattern MIGHT_CONTROL = pattern(
            "(?<![\\w$#@])(?:tran|transaction|commit|rollback|implicit_transactions|exec|execute)(?![\\w$#@])");

    private static Pattern pattern(String regex) {
        return Pattern.compile(regex, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    }

    /** What {@code sql} does, if it is a batch of transaction control and nothing else; otherwise {@code null}. */
    static NativeBackendSession.Ran transactionBatch(String sql) {
        if (!ONLY_CONTROL.matcher(sql).matches()) {
            return null;
        }
        if (HAS_ROLLBACK.matcher(sql).find()) {
            return NativeBackendSession.Ran.ROLLBACK;
        }
        return HAS_COMMIT.matcher(sql).find() ? NativeBackendSession.Ran.COMMIT : NativeBackendSession.Ran.STATEMENT;
    }

    /** True if the batch sets the isolation level, which stays on the connection it ran on. */
    static boolean setsIsolationLevel(String sql) {
        return HAS_ISOLATION.matcher(sql).find();
    }

    @Override
    public NativeBackendSession.State state(Connection connection, boolean afterError) throws SQLException {
        try (java.sql.Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery("SELECT @@TRANCOUNT, @@OPTIONS & " + IMPLICIT_TRANSACTIONS_OPTION)) {
            rs.next();
            return new NativeBackendSession.State(rs.getInt(1) > 0, rs.getInt(2) == 0);
        }
    }

    @Override
    public boolean commitMayLeaveTransactionOpen() {
        return true; // a nested BEGIN TRAN, or ROLLBACK TRAN to a savepoint
    }

    @Override
    public boolean mayChangeState(String sql) {
        return !DATA_ACCESS.matcher(sql).matches() || MIGHT_CONTROL.matcher(sql).find();
    }

    @Override
    public NativeSessionEffects.Effect effectOf(String sql) {
        return NativeSessionEffects.sqlServer(sql);
    }

    @Override
    public boolean runsEffectsAsBatch() {
        return true; // sp_executesql, which a prepared statement runs in, takes SET, USE and #temp tables back with it
    }
}
