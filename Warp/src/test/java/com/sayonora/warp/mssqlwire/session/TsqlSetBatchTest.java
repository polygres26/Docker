package com.sayonora.warp.mssqlwire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.mssqlwire.session.TsqlSetBatch.Kind;
import java.util.List;
import org.junit.jupiter.api.Test;

class TsqlSetBatchTest {

    private static TsqlSetBatch of(String sql) {
        return TsqlSetBatch.analyze(sql);
    }

    private static void runs(String batch, String rest) {
        TsqlSetBatch set = of(batch);
        assertEquals(Kind.RUN, set.kind(), batch + " -> " + set.refusal());
        assertEquals(rest, set.sql(), batch);
    }

    private static void ignored(String... batches) {
        for (String batch : batches) {
            TsqlSetBatch set = of(batch);
            assertEquals(Kind.SETTINGS_ONLY, set.kind(), batch + " -> " + set.refusal());
        }
    }

    private static void refused(String batch, String mentions) {
        TsqlSetBatch set = of(batch);
        assertEquals(Kind.REFUSE, set.kind(), batch);
        assertTrue(set.refusal().contains(mentions), batch + " -> " + set.refusal());
    }

    private static void leftAlone(String... batches) {
        for (String batch : batches) {
            TsqlSetBatch set = of(batch);
            assertEquals(Kind.NOT_SET, set.kind(), batch);
            assertEquals(batch, set.sql());
        }
    }

    @Test
    void whatFollowsTheSettingsIsKept() {
        runs("SET NOCOUNT ON; INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (1)");
        runs("SET NOCOUNT ON\nINSERT INTO t VALUES (1)", "INSERT INTO t VALUES (1)");
        runs(";set nocount on set xact_abort on;;delete from t;", "delete from t;");
        runs("SET NOCOUNT ON; INSERT INTO t VALUES (1); SET NOCOUNT OFF", "INSERT INTO t VALUES (1);");
        runs("SET NOCOUNT ON; SELECT 1; SET NOCOUNT OFF SET XACT_ABORT OFF; SELECT 2", "SELECT 1;   SELECT 2");
        runs("SET NOCOUNT ON; UPDATE t SET nocount = 1, language = 'x'", "UPDATE t SET nocount = 1, language = 'x'");
        runs("SET NOCOUNT ON; INSERT INTO t VALUES ('a; SET ROWCOUNT 1; commit')",
                "INSERT INTO t VALUES ('a; SET ROWCOUNT 1; commit')");
        runs("SET NOCOUNT ON; SELECT [commit], \"rollback\" FROM t -- BEGIN TRAN",
                "SELECT [commit], \"rollback\" FROM t -- BEGIN TRAN");
        runs("/* a /* nested */ one */ SET NOCOUNT ON /* kept */ SELECT 1",
                "/* a /* nested */ one */   /* kept */ SELECT 1");
        runs("SET NOCOUNT ON; EXEC bump 1", "EXEC bump 1");
        runs("SET NOCOUNT ON; USE db", "USE db");
    }

    @Test
    void settingsAloneAreIgnored() {
        ignored("SET NOCOUNT ON", "set nocount on;", "SET NOCOUNT ON -- done", "SET ANSI_NULLS, ANSI_PADDING OFF",
                "SET TEXTSIZE -1", "SET LOCK_TIMEOUT 5000", "SET DEADLOCK_PRIORITY -5", "SET DEADLOCK_PRIORITY LOW",
                "SET LANGUAGE N'us_english'", "SET DATEFORMAT dmy", "SET DATEFIRST 1", "SET CONTEXT_INFO 0x01FF",
                "SET QUERY_GOVERNOR_COST_LIMIT 0.5", "SET FIPS_FLAGGER OFF", "SET OFFSETS SELECT, FROM ON",
                "SET STATISTICS IO, TIME ON", "SET STATISTICS XML ON", "SET IDENTITY_INSERT db..[t x] ON",
                "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", "set transaction isolation level  snapshot ",
                "SET ROWCOUNT 10", "SET FMTONLY ON", "SET FMTONLY ON;", "SET FMTONLY OFF;",
                "SET NOEXEC, PARSEONLY, FMTONLY OFF", "SET NO_BROWSETABLE ON",
                "SET ROWCOUNT 5 SET ROWCOUNT 0");
        assertNull(of("SET NOCOUNT ON").implicitTransactions());
        assertEquals(true, of("set implicit_transactions on ").implicitTransactions());
        assertEquals(false, of("SET NOCOUNT ON SET IMPLICIT_TRANSACTIONS OFF").implicitTransactions());
    }

    @Test
    void otherBatchesAreLeftAlone() {
        leftAlone("SELECT 1", "UPDATE t SET a = 1", "INSERT INTO t VALUES (1); SET NOCOUNT OFF",
                "IF @@TRANCOUNT > 0 COMMIT TRAN", "-- SET NOCOUNT ON", "SETUSER", "", "SELECT 'unterminated");
    }

    @Test
    void aTransactionStatementAfterSettingsIsHandedOn() {
        TsqlSetBatch set = of("set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN ");
        assertEquals(Kind.TRANSACTION, set.kind());
        assertEquals("IF @@TRANCOUNT > 0 COMMIT TRAN", set.sql());
        assertEquals(false, set.implicitTransactions());
        assertEquals("BEGIN TRANSACTION t1", of("SET XACT_ABORT ON; BEGIN TRANSACTION t1;").sql());
        assertEquals("ROLLBACK", of("SET NOCOUNT ON ROLLBACK -- commit").sql());
        assertEquals(Kind.TRANSACTION, of("SET NOCOUNT ON; SAVE TRAN a").kind());
    }

    @Test
    void settingsAndTransactionStatementsAloneAreASequence() {
        for (String batch : List.of("SET NOCOUNT ON; BEGIN TRAN; COMMIT TRAN",
                "SET NOCOUNT ON; IF (@@TRANCOUNT > 0) BEGIN COMMIT TRAN END",
                "set implicit_transactions off IF @@TRANCOUNT > 0 ROLLBACK BEGIN TRAN",
                "SET NOCOUNT ON; COMMIT; SET IMPLICIT_TRANSACTIONS OFF")) {
            TsqlSetBatch set = of(batch);
            assertEquals(Kind.SEQUENCE, set.kind(), batch + " -> " + set.refusal());
            assertEquals(batch, set.sql());
            assertNull(set.implicitTransactions(), "the steps switch the mode, in their turn");
        }
        refused("SET NOCOUNT ON BEGIN TRAN SET NOEXEC ON COMMIT TRAN", "transaction");
    }

    @Test
    void whatCannotBeHonouredIsRefused() {
        refused("SET ROWCOUNT 10 DELETE FROM t", "ROWCOUNT");
        refused("SET ROWCOUNT ?; DELETE FROM t", "ROWCOUNT");
        refused("SET NOCOUNT ON; DELETE FROM t; SET ROWCOUNT 10", "ROWCOUNT");
        refused("SET NOEXEC ON", "NOEXEC");
        refused("SET NOCOUNT, PARSEONLY ON", "PARSEONLY");
        refused("SET NOCOUNT ON; SELECT 1; SET SHOWPLAN_ALL ON", "SHOWPLAN_ALL");
        refused("SET @x = 1", "variables");
        refused("SET NOCOUNT ON; SELECT 1; SET @x = 1", "@x");
        refused("SET something ON", "something");
        refused("SET NOCOUNT", "NOCOUNT");
        refused("SET", "SET");
        refused("SET NOCOUNT ON SELECT 'open", "unterminated");
        refused("SET NOCOUNT ON BEGIN TRAN DELETE FROM t COMMIT TRAN", "transaction");
        refused("SET NOCOUNT ON; DELETE FROM t; ROLLBACK", "transaction");
        refused("SET NOCOUNT ON IF @@TRANCOUNT > 0 COMMIT TRAN DELETE FROM t", "transaction");
        refused("SET NOCOUNT ON; SELECT 1; SET IMPLICIT_TRANSACTIONS ON", "IMPLICIT_TRANSACTIONS");
        refused("SET NOCOUNT ON; SELECT 1; SET FMTONLY ON", "FMTONLY");
        refused("SET FMTONLY ON; DELETE FROM t", "FMTONLY");
        refused("SET FMTONLY ON SELECT 1; DELETE FROM t", "FMTONLY");
        refused("SET FMTONLY ON COMMIT TRAN", "FMTONLY");
    }

    @Test
    void fmtOnlyDescribesTheQuery() {
        String wrapped = "SELECT * FROM (SELECT a FROM t\n) AS warp_fmtonly_probe WHERE 1 = 0";
        for (String batch : List.of("SET FMTONLY ON SELECT a FROM t", "SET FMTONLY ON; SELECT a FROM t; SET FMTONLY OFF;",
                "SET FMTONLY ON SELECT a FROM t SET FMTONLY OFF ")) {
            TsqlSetBatch set = of(batch);
            assertEquals(Kind.DESCRIBE, set.kind(), batch + " -> " + set.refusal());
            assertEquals(wrapped, set.sql(), batch);
        }
    }

    @Test
    void bindValuesOfDroppedSettingsGoWithThem() {
        TsqlSetBatch set = of("SET CONTEXT_INFO ?; INSERT INTO t VALUES (?, '?'); SET LOCK_TIMEOUT ?");
        assertEquals("INSERT INTO t VALUES (?, '?');", set.sql());
        assertEquals(List.of("b"), set.remainingBinds(List.of("a", "b", "c")));
    }
}
