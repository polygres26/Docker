package com.sayonora.warp.mssqlwire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.mssqlwire.session.TsqlSetBatch.Kind;
import com.sayonora.warp.mssqlwire.session.TsqlSetBatch.Limits;
import com.sayonora.warp.mssqlwire.session.TsqlSetBatch.Shape;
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
    void rowCountAndFmtOnlyAreReported() {
        assertEquals(new Limits(10L, null), of("SET ROWCOUNT 10").after());
        assertEquals(new Limits(0L, null), of("SET ROWCOUNT 5 SET ROWCOUNT 0").after());
        assertEquals(new Limits(null, true), of("SET FMTONLY ON").after());
        assertEquals(new Limits(null, true), of("SET FMTONLY ON SELECT a FROM t").after());
        assertEquals(new Limits(null, false), of("SET FMTONLY ON SELECT a FROM t SET FMTONLY OFF").after());
        TsqlSetBatch lifted = of("SET NOCOUNT ON; SELECT 1; SET ROWCOUNT 0");
        assertEquals(Limits.UNCHANGED, lifted.ahead());
        assertEquals(new Limits(0L, null), lifted.after());
        for (String unreadable : List.of("SET ROWCOUNT -1", "SET ROWCOUNT 0.5", "SET ROWCOUNT ?")) {
            assertEquals(-1L, of(unreadable).after().rowCount(), unreadable);
        }
        refused("SET ROWCOUNT -1 SELECT 1", "ROWCOUNT");
    }

    @Test
    void whatABatchWouldDo() {
        shape(Shape.NO_STATEMENT, "", ";", "-- note", "USE db", "use [my db];");
        shape(Shape.QUERY, "SELECT 1", ";select a from t;", "(SELECT 1) UNION (SELECT 2)",
                "WITH x AS (SELECT 1 AS a) SELECT a FROM x", "SELECT [delete], 'update', copy FROM t -- insert",
                "SELECT a FROM t GROUP BY GROUPING SETS (a)");
        shape(Shape.TRANSACTION, "BEGIN TRAN", "ROLLBACK", "SAVE TRAN [a b]", "IF @@TRANCOUNT > 0 COMMIT TRAN",
                "IF @@TRANCOUNT > 0 ROLLBACK TRAN sp1",
                "IF @@TRANCOUNT = 0 BEGIN BEGIN TRAN IF @@TRANCOUNT = 2 COMMIT TRAN END SAVE TRAN sp1");
        shape(Shape.OTHER, "DELETE FROM t", "SELECT * INTO u FROM t", "SELECT 1 DELETE FROM t", "SELECT 1; SELECT 2",
                "WITH x AS (SELECT 1 AS a) UPDATE t SET a = 1", "BEGIN TRAN DELETE FROM t COMMIT TRAN",
                "COMMIT TRAN SHUTDOWN", "BEGIN SELECT 1 END", "EXEC p", "sp_who", "CREATE TABLE t (a int)",
                "USE db DELETE FROM t", "SELECT 'open");
    }

    private static void shape(Shape expected, String... batches) {
        for (String batch : batches) {
            assertEquals(expected, TsqlSetBatch.shapeOf(batch), batch);
        }
    }

    private static TsqlSessionSettings.Admission admit(TsqlSessionSettings session, String batch) {
        return session.admit(of(batch), false, null);
    }

    private static void turnedAway(TsqlSessionSettings session, String batch, String mentions) {
        TsqlSetBatch set = admit(session, batch).batch();
        assertEquals(Kind.REFUSE, set.kind(), batch);
        assertTrue(set.refusal().contains(mentions), batch + " -> " + set.refusal());
    }

    @Test
    void aRowLimitStaysWithTheSession() {
        TsqlSessionSettings session = new TsqlSessionSettings(() -> true);
        admit(session, "SET ROWCOUNT 5");
        assertEquals(5, admit(session, "SELECT 1").rowLimit());
        assertEquals(5, admit(session, "SET NOCOUNT ON SELECT 1").rowLimit());
        assertEquals(0, admit(session, "SET ROWCOUNT 0 DELETE FROM t").rowLimit());
        admit(session, "SET ROWCOUNT 5");
        turnedAway(session, "DELETE FROM t", "SET ROWCOUNT 5");
        assertEquals(Kind.NOT_SET, admit(session, "IF @@TRANCOUNT > 0 COMMIT TRAN").batch().kind());
        // a procedure call looks like a query by the time Warp has built its SQL
        assertEquals(Kind.REFUSE, session.admit(of("SELECT * FROM wipe(?)"), true, "wipe").batch().kind());
        assertEquals(5, session.admit(of("SELECT * FROM sp_columns(?)"), true, "sp_columns").rowLimit());
        // dynamic SQL takes what it sets with it, and a refused batch sets nothing
        session.admit(of("SET ROWCOUNT 0"), true, null);
        turnedAway(session, "SET NOCOUNT ON; DELETE FROM t; SET ROWCOUNT 0", "ROWCOUNT");
        assertEquals(5, admit(session, "SELECT 1").rowLimit());
        assertEquals(5, admit(session, "SET NOCOUNT ON; SELECT 1; SET ROWCOUNT 0").rowLimit());
        assertFalse(session.inEffect());
        turnedAway(session, "SET ROWCOUNT -1", "whole number");
        assertFalse(session.inEffect());
        admit(session, "SET ROWCOUNT 5");
        session.reset();
        assertEquals(Kind.NOT_SET, admit(session, "DELETE FROM t").batch().kind());
        assertEquals(List.of(1, 2), TsqlSessionSettings.firstRows(List.of(1, 2, 3), 2));
        assertEquals(List.of(1, 2, 3), TsqlSessionSettings.firstRows(List.of(1, 2, 3), 0));
    }

    @Test
    void aRunOfTransactionStatementsAndSettingsIsNotHeldBackByARowLimit() {
        TsqlSessionSettings session = new TsqlSessionSettings(() -> true);
        admit(session, "SET ROWCOUNT 5");
        assertEquals(Kind.SEQUENCE, admit(session, "SET NOCOUNT ON; BEGIN TRAN; COMMIT TRAN").batch().kind());
        assertEquals(Kind.REFUSE, admit(session, "SET FMTONLY ON BEGIN TRAN").batch().kind());
        // inside such a run Warp only acknowledges options, so a new row limit there is refused, not lost
        refused("SET NOCOUNT ON; BEGIN TRAN; SET ROWCOUNT 3; COMMIT TRAN", "ROWCOUNT");
        assertEquals(TsqlTransactionBatch.Kind.MIXED,
                TsqlTransactionBatch.analyze("BEGIN TRAN; SET ROWCOUNT 3; COMMIT TRAN").kind());
    }

    @Test
    void fmtOnlyStaysWithTheSessionUntilSwitchedOff() {
        TsqlSessionSettings session = new TsqlSessionSettings(() -> true);
        admit(session, "SET FMTONLY ON");
        TsqlSetBatch described = admit(session, ";SELECT a FROM t;").batch();
        assertEquals(Kind.DESCRIBE, described.kind());
        assertEquals("SELECT * FROM (SELECT a FROM t\n) AS warp_fmtonly_probe WHERE 1 = 0", described.sql());
        TsqlSetBatch bound = admit(session, "SET CONTEXT_INFO ?; SELECT ?").batch();
        assertEquals(List.of("b"), bound.remainingBinds(List.of("a", "b")));
        assertEquals(Kind.DESCRIBE, bound.kind());
        assertEquals(Kind.NOT_SET, admit(session, "USE db").batch().kind());
        for (String batch : List.of("DELETE FROM t", "BEGIN TRAN", "SET NOCOUNT ON; INSERT INTO t VALUES (1)",
                "set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN")) {
            turnedAway(session, batch, "FMTONLY");
        }
        assertEquals(Kind.RUN, admit(session, "SET FMTONLY OFF DELETE FROM t").batch().kind());
        assertFalse(session.inEffect());
    }

    @Test
    void aBackendThatMayRunADescribedQueryOnlyGetsOnesThatCannotWrite() {
        TsqlSessionSettings session = new TsqlSessionSettings(() -> false);
        turnedAway(session, "SET FMTONLY ON SELECT bump(1) AS n", "function");
        assertFalse(session.inEffect(), "nothing of a refused batch takes effect");
        assertEquals(Kind.DESCRIBE, admit(session, "SET FMTONLY ON SELECT a FROM t").batch().kind());
        assertEquals(Kind.DESCRIBE, admit(session, "SELECT TOP (5) count(*) FROM t WHERE a = ?").batch().kind());
        turnedAway(session, "SELECT dbo.bump(1) AS n", "function");
        assertEquals(Kind.DESCRIBE, session.admit(of("SELECT * FROM sp_columns(?)"), true, "sp_columns").batch().kind());
    }

    @Test
    void bindValuesOfDroppedSettingsGoWithThem() {
        TsqlSetBatch set = of("SET CONTEXT_INFO ?; INSERT INTO t VALUES (?, '?'); SET LOCK_TIMEOUT ?");
        assertEquals("INSERT INTO t VALUES (?, '?');", set.sql());
        assertEquals(List.of("b"), set.remainingBinds(List.of("a", "b", "c")));
    }
}
