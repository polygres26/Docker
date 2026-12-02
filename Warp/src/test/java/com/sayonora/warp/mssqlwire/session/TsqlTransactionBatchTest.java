package com.sayonora.warp.mssqlwire.session;

import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.BEGIN_AND_SAVE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.COMMIT;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.MIXED;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.OTHER;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.ROLLBACK;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.ROLLBACK_NAMED;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.ROLLBACK_VARIABLE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.SAVE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.SEQUENCE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Op;
import java.util.List;
import org.junit.jupiter.api.Test;

class TsqlTransactionBatchTest {

    private static void assertBatch(String sql, TsqlTransactionBatch.Kind kind, String name) {
        TsqlTransactionBatch batch = TsqlTransactionBatch.analyze(sql);
        assertEquals(kind, batch.kind(), sql);
        assertEquals(name, batch.name(), sql);
    }

    @Test
    void theBatchesMssqlJdbcSends() {
        assertBatch("IF @@TRANCOUNT = 0 BEGIN BEGIN TRAN IF @@TRANCOUNT = 2 COMMIT TRAN END SAVE TRAN [S1]",
                BEGIN_AND_SAVE, "S1");
        assertBatch("IF @@TRANCOUNT > 0 ROLLBACK TRAN [my point]", ROLLBACK_NAMED, "my point");
        assertBatch("IF @@TRANCOUNT > 0 ROLLBACK TRAN", ROLLBACK, null);
        assertBatch("IF @@TRANCOUNT > 0 COMMIT TRAN", COMMIT, null);
        assertBatch("IF @@TRANCOUNT > 0 COMMIT TRAN WITH ( DELAYED_DURABILITY =  ON )", COMMIT, null);
    }

    @Test
    void statementsOnTheirOwn() {
        assertBatch("SAVE TRAN a", SAVE, "a");
        assertBatch("/* x */ save transaction \"A b\";", SAVE, "A b");
        assertBatch("ROLLBACK TRANSACTION a", ROLLBACK_NAMED, "a");
        assertBatch("ROLLBACK TRAN @name", ROLLBACK_VARIABLE, "@name");
        assertBatch("rollback", ROLLBACK, null);
        assertBatch("ROLLBACK WORK;", ROLLBACK, null);
        assertBatch("COMMIT", COMMIT, null);
        assertBatch("COMMIT TRANSACTION t1", COMMIT, null);
    }

    @Test
    void savepointRequestsThatCannotBeCarriedOutFaithfully() {
        assertBatch("SAVE TRAN @name", UNSUPPORTED, "@name");
        assertBatch("ROLLBACK TRAN a; SELECT 1", UNSUPPORTED, null);
        assertBatch("INSERT INTO t VALUES (1) SAVE TRAN a", UNSUPPORTED, null);
        assertBatch("BEGIN TRY SELECT 1 END TRY BEGIN CATCH ROLLBACK TRAN a END CATCH", UNSUPPORTED, null);
    }

    private static List<Op> steps(String sql) {
        TsqlTransactionBatch batch = TsqlTransactionBatch.analyze(sql);
        assertEquals(SEQUENCE, batch.kind(), sql);
        return batch.steps().stream().map(TsqlTransactionBatch.Step::op).toList();
    }

    @Test
    void batchesOfTransactionStatementsAreRunStepByStep() {
        assertEquals(List.of(Op.IMPLICIT_OFF, Op.COMMIT), steps("set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN"));
        assertEquals(List.of(Op.OPTION, Op.IMPLICIT_ON),
                steps("set transaction isolation level read committed set implicit_transactions on "));
        assertEquals(List.of(Op.ROLLBACK, Op.BEGIN), steps("IF @@TRANCOUNT > 0 ROLLBACK BEGIN TRANSACTION"));
        assertEquals(List.of(Op.COMMIT, Op.BEGIN), steps("IF @@TRANCOUNT > 0 COMMIT TRAN BEGIN TRAN"));
        assertEquals(List.of(Op.ROLLBACK, Op.BEGIN), steps("ROLLBACK TRAN; BEGIN TRAN;"));
        assertEquals(List.of(Op.BEGIN, Op.BEGIN), steps("BEGIN TRAN BEGIN TRANSACTION t WITH MARK N'x'"));
        assertEquals(List.of(Op.OPTION, Op.OPTION, Op.OPTION, Op.BLOCK),
                steps("SET NOCOUNT ON; SET ANSI_NULLS, QUOTED_IDENTIFIER ON SET LOCK_TIMEOUT -1 "
                        + "IF (@@TRANCOUNT > 0) BEGIN COMMIT TRAN END"));
        assertEquals("work", TsqlTransactionBatch.analyze("BEGIN TRAN work").steps().get(0).name());
    }

    @Test
    void loginBatchesOfSessionOptionsStillWork() {
        // what Node's tedious sends on connecting, and the forms of SET found in SQL Server Management Studio's
        String tedious = String.join("\n", "set ansi_nulls on", "set ansi_null_dflt_on on", "set ansi_padding on",
                "set ansi_warnings on", "set arithabort on", "set concat_null_yields_null on",
                "set cursor_close_on_commit off", "set datefirst 7", "set dateformat mdy", "set implicit_transactions off",
                "set language us_english", "set numeric_roundabort off", "set quoted_identifier on",
                "set textsize 2147483647", "set transaction isolation level read committed", "set xact_abort off");
        List<Op> ops = steps(tedious);
        assertEquals(16, ops.size());
        assertEquals(Op.IMPLICIT_OFF, ops.get(9));
        assertEquals(List.of(Op.OPTION, Op.OPTION, Op.OPTION, Op.OPTION, Op.OPTION, Op.IMPLICIT_OFF),
                steps("SET ROWCOUNT 0 SET DEADLOCK_PRIORITY NORMAL SET LANGUAGE N'us_english' SET LOCK_TIMEOUT -1 "
                        + "SET STATISTICS IO, TIME OFF SET IMPLICIT_TRANSACTIONS OFF"));
    }

    @Test
    void transactionStatementsAmongOthersAreNeverTakenForTheirEffectAlone() {
        for (String sql : List.of(
                "BEGIN TRAN INSERT INTO t VALUES (1) COMMIT TRAN",
                "BEGIN TRAN; INSERT INTO t VALUES (1)",
                "BEGIN TRAN CHECKPOINT",
                "INSERT INTO t VALUES (1) COMMIT",
                "INSERT INTO t VALUES (1); ROLLBACK;",
                "ROLLBACK TRAN; SELECT 1",
                "SET XACT_ABORT ON; BEGIN TRAN; UPDATE t SET a = 1; COMMIT TRAN",
                "SET NOCOUNT ON BEGIN TRY BEGIN TRAN DELETE t COMMIT END TRY BEGIN CATCH THROW END CATCH",
                "BEGIN DISTRIBUTED TRAN",
                "IF @@TRANCOUNT > 0 SELECT 1",
                "IF @@TRANCOUNT > 0 BEGIN COMMIT",
                "IF @@TRANCOUNT > 0 COMMIT ELSE BEGIN TRAN",
                "WHILE @@TRANCOUNT > 0 ROLLBACK",
                "SET @x = 1 BEGIN TRAN",
                "SET IDENTITY_INSERT t ON BEGIN TRAN",
                "SET ROWCOUNT SELECT 1 BEGIN TRAN",
                "SET IMPLICIT_TRANSACTIONS 1",
                "CREATE PROCEDURE p AS BEGIN TRAN DELETE t COMMIT",
                "BEGIN TRAN SELECT 'unterminated")) {
            assertEquals(MIXED, TsqlTransactionBatch.analyze(sql).kind(), sql);
        }
    }

    @Test
    void everythingElse() {
        for (String sql : List.of(
                "SELECT 'ROLLBACK TRAN a' -- COMMIT TRAN",
                "BEGIN SELECT CASE WHEN 1 = 1 THEN 2 END END",
                "SELECT @@TRANCOUNT",
                "ALTER DATABASE d SET SINGLE_USER WITH ROLLBACK IMMEDIATE",
                "SELECT [commit] FROM t /* BEGIN TRAN */")) {
            assertEquals(OTHER, TsqlTransactionBatch.analyze(sql).kind(), sql);
        }
    }
}
