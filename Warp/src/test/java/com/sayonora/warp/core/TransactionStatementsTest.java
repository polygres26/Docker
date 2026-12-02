package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class TransactionStatementsTest {

    private static void assertBatch(SourceDialect dialect, String... strings) {
        for (String sql : strings) {
            assertTrue(TransactionStatements.isTransactionBatch(dialect, sql), sql);
        }
    }

    private static void assertNoBatch(SourceDialect dialect, String... strings) {
        for (String sql : strings) {
            assertFalse(TransactionStatements.isTransactionBatch(dialect, sql), sql);
        }
    }

    @Test
    void postgres() {
        assertBatch(SourceDialect.POSTGRES, "BEGIN; SELECT 1", "SELECT 1; commit", ";BEGIN", "END; SELECT 1",
                "SAVEPOINT a; SELECT 1", "RELEASE a; SELECT 1", "PREPARE TRANSACTION 'x'; SELECT 1",
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END; COMMIT",
                "SELECT $1; ROLLBACK", "SELECT a$$; COMMIT");
        assertNoBatch(SourceDialect.POSTGRES, "BEGIN", "COMMIT;", "COMMIT;;  ", "COMMIT; -- done", "SELECT 1; SELECT 2",
                "SELECT 'x; COMMIT'", "SELECT E'\\'; COMMIT'", "DO $$ BEGIN COMMIT; END $$",
                "DO $do$ BEGIN PERFORM 1; ROLLBACK; END $do$;",
                "/* BEGIN; */ SELECT 1; SELECT CASE WHEN true THEN 1 END",
                "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN true THEN 1 END; END",
                "CREATE RULE r AS ON INSERT TO t DO (SELECT 1; SELECT 2)", "PREPARE q AS SELECT 1; EXECUTE q",
                "SELECT 'unterminated; COMMIT");
    }

    @Test
    void mysql() {
        assertBatch(SourceDialect.MYSQL, "BEGIN; SELECT 1", "start transaction; select 1", "SET autocommit=0; SELECT 1",
                "SELECT 1; SET @@session.autocommit = 1", "XA START 'x'; SELECT 1", "RELEASE SAVEPOINT a; SELECT 1");
        assertNoBatch(SourceDialect.MYSQL, "BEGIN;", "SET autocommit=0", "SELECT 'it\\'s; commit'", "SELECT 1 # ; commit",
                "SET @a = 1; SELECT 'autocommit'", "START SLAVE; SELECT 1",
                "CREATE PROCEDURE p() BEGIN INSERT INTO t VALUES (1); COMMIT; END",
                "CREATE DEFINER=`root`@`localhost` TRIGGER g BEFORE INSERT ON t FOR EACH ROW BEGIN SET @a = 1; END");
    }

    @Test
    void oracle() {
        assertBatch(SourceDialect.ORACLE, "COMMIT; SELECT 1 FROM dual", "INSERT INTO t VALUES (1); ROLLBACK",
                "SET TRANSACTION READ ONLY; SELECT 1 FROM dual");
        assertNoBatch(SourceDialect.ORACLE, "COMMIT", "BEGIN INSERT INTO t VALUES (1); COMMIT; END;",
                "/* x */ DECLARE n NUMBER; BEGIN COMMIT; END;",
                "CREATE OR REPLACE PROCEDURE p IS n NUMBER; BEGIN n := 1; COMMIT; END;",
                "CREATE PACKAGE BODY k AS PROCEDURE p IS BEGIN ROLLBACK; END; END;");
    }

    @Test
    void onlyOwnClauses() {
        for (String sql : List.of("BEGIN", "BEGIN WORK;",
                "begin transaction isolation level serializable, read only, deferrable", "START TRANSACTION READ WRITE",
                "COMMIT AND NO CHAIN", "END TRANSACTION", "ABORT WORK")) {
            assertTrue(ownClausesOnly(SourceDialect.POSTGRES, sql), sql);
        }
        for (String sql : List.of("BEGIN SELECT 1", "COMMIT SELECT 1", "START", "ROLLBACK x", "BEGIN, , SELECT")) {
            assertFalse(ownClausesOnly(SourceDialect.POSTGRES, sql), sql);
        }
        for (String sql : List.of("BEGIN WORK", "START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY",
                "COMMIT WORK AND CHAIN NO RELEASE", "ROLLBACK RELEASE")) {
            assertTrue(ownClausesOnly(SourceDialect.MYSQL, sql), sql);
        }
        for (String sql : List.of("BEGIN TRANSACTION", "BEGIN NOT ATOMIC", "START TRANSACTION INSERT", "COMMIT SELECT")) {
            assertFalse(ownClausesOnly(SourceDialect.MYSQL, sql), sql);
        }
    }

    private static boolean ownClausesOnly(SourceDialect dialect, String sql) {
        return TransactionStatements.hasOnlyOwnClauses(dialect, SqlTokens.tokenize(dialect, sql));
    }
}
