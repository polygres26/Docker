package com.sayonora.warp.orawire.session;

import java.util.regex.Pattern;

/** What an Oracle statement means for the transaction it is run in, as far as orawire has to know. */
final class OracleTransactionStatements {

    enum Kind {
        /** {@code COMMIT}, as a statement. */
        COMMIT,
        /** {@code ROLLBACK} of the whole transaction, as a statement. */
        ROLLBACK,
        /** DDL, which Oracle commits before and after. */
        DDL,
        /** {@code ALTER SESSION} / {@code ALTER SYSTEM}: nothing a transaction holds. */
        SETTING,
        OTHER
    }

    private static final String COMMENTS = "(?:\\s+|/\\*.*?\\*/|--[^\\n]*\\n)*+";
    private static final Pattern COMMIT = pattern(COMMENTS
            + "commit(?:\\s+work)?(?:\\s+comment\\s+'[^']*')?(?:\\s+write(?:\\s+(?:wait|nowait|immediate|batch))*)?\\s*;?\\s*");
    private static final Pattern ROLLBACK = pattern(COMMENTS + "rollback(?:\\s+work)?\\s*;?\\s*");
    private static final Pattern SETTING = pattern(COMMENTS + "alter\\s+(?:session|system)\\b.*");
    private static final Pattern DDL =
            pattern(COMMENTS + "(?:create|alter|drop|truncate|rename|grant|revoke|comment|analyze|purge)\\b.*");

    private static Pattern pattern(String regex) {
        return Pattern.compile(regex, Pattern.CASE_INSENSITIVE | Pattern.DOTALL);
    }

    static Kind of(String sql) {
        if (sql == null) {
            return Kind.OTHER;
        }
        if (COMMIT.matcher(sql).matches()) {
            return Kind.COMMIT;
        }
        if (ROLLBACK.matcher(sql).matches()) {
            return Kind.ROLLBACK;
        }
        if (SETTING.matcher(sql).matches()) {
            return Kind.SETTING;
        }
        return DDL.matcher(sql).matches() ? Kind.DDL : Kind.OTHER;
    }

    private OracleTransactionStatements() {
    }
}
