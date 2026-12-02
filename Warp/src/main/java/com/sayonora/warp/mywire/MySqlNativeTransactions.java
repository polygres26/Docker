package com.sayonora.warp.mywire;

import com.mysql.cj.jdbc.JdbcConnection;
import com.mysql.cj.protocol.ServerSession;
import com.sayonora.warp.core.NativeBackendSession;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.regex.Pattern;

/**
 * Transactions of a mywire session on a real MySQL backend: the backend's own status flags say whether a transaction is
 * open and whether autocommit is on, and this recognises the statements that are nothing but transaction control, which
 * go to the backend as written, past the pipeline.
 */
final class MySqlNativeTransactions implements NativeBackendSession.Engine {

    static final MySqlNativeTransactions ENGINE = new MySqlNativeTransactions();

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
}
