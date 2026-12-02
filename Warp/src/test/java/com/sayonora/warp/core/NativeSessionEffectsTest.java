package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Text analysis only. What MySQL then does with these is in {@code BridgeSessionStateLiveTest}. */
class NativeSessionEffectsTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "SET @x = 5",
            "SET @x := 5, @y = 6",
            "SET SESSION tmp_table_size = 1048576",
            "SET insert_id = 7",
            "SET timestamp = 100",
            "SET sql_mode = (SELECT m FROM modes)",
            "SET sql_mode = pick_mode()",
            "SET sql_mode = otherdb.concat('a')",
            "SET GLOBAL max_connections = 100, SESSION sql_buffer_result = 1",
            "SET ROLE reader",
            "SET @@sql_log_bin = 0",
            "CREATE TEMPORARY TABLE t (i int)",
            "create or replace temporary table t (i int)",
            "/* c */ CREATE /*!32312 TEMPORARY */ TABLE t (i int)",
            "LOCK TABLES t READ",
            "lock instance for backup",
            "FLUSH TABLES WITH READ LOCK",
            "FLUSH TABLES t FOR EXPORT",
            "HANDLER t OPEN",
            "PREPARE s FROM 'SELECT 1'",
            "SELECT GET_LOCK('a', 10)",
            "SELECT @n := @n + 1 FROM t",
            "SELECT id INTO @last FROM t LIMIT 1",
            "CALL p(1, @out)",
            "SELECT 'unterminated"})
    void mysqlStatementsThatLeaveSomethingNothingCanCompare(String sql) {
        NativeSessionEffects.Effect effect = NativeSessionEffects.mysql(sql);
        assertNotNull(effect, sql);
        assertNull(effect.probe(), sql);
        assertFalse(effect.transactionOnly(), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SET character_set_results = NULL",
            "SET sql_mode = ''",
            "SET SESSION sql_mode = CONCAT(@@sql_mode, ',ANSI_QUOTES')",
            "SET @@session.time_zone = '+00:00', sql_safe_updates = 0",
            "set autocommit=1, sql_select_limit = DEFAULT",
            "SET NAMES utf8mb4 COLLATE utf8mb4_bin",
            "SET CHARACTER SET latin1",
            "/*!40101 SET NAMES utf8 */",
            "USE otherdb",
            "use `other db`;"})
    void mysqlStatementsWhoseEffectAQueryShows(String sql) {
        NativeSessionEffects.Effect effect = NativeSessionEffects.mysql(sql);
        assertNotNull(effect, sql);
        assertNotNull(effect.probe(), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET TRANSACTION READ ONLY",
            "SET @@session.transaction_isolation = 'READ-COMMITTED'"})
    void mysqlTransactionCharacteristicsAreMarkedAsSuch(String sql) {
        assertTrue(NativeSessionEffects.mysql(sql).transactionOnly(), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT 1",
            "SELECT @x, @@session.sql_mode, DATABASE()",
            "UPDATE t SET a = 1 WHERE b = 2",
            "INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE a = 2",
            "INSERT INTO t (note) VALUES ('SET @x = 1; USE y; CREATE TEMPORARY TABLE z')",
            "-- SET @x = 1\nSELECT 1",
            "CREATE TABLE t (i int)",
            "CREATE TABLE temporary_things (i int)",
            "SET GLOBAL max_connections = 100",
            "SET @@global.sql_mode = '', @@persist.max_connections = 5",
            "SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET PASSWORD = 'x'",
            "CALL p(1, 'a')",
            "UNLOCK TABLES",
            "SELECT RELEASE_LOCK('a')",
            "SELECT * FROM t FOR UPDATE",
            "CREATE PROCEDURE p() BEGIN CREATE TEMPORARY TABLE t (i int); SET @a = 1; END",
            "CREATE DEFINER=`root`@`localhost` TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET @n = 1"})
    void mysqlStatementsThatLeaveNothing(String sql) {
        assertNull(NativeSessionEffects.mysql(sql), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT LAST_INSERT_ID()",
            "select last_insert_id ( )",
            "SELECT @@identity",
            "SELECT @@session.last_insert_id",
            "INSERT INTO child (parent) VALUES (LAST_INSERT_ID())"})
    void mysqlStatementsThatAskForTheInsertId(String sql) {
        assertTrue(NativeSessionEffects.mysqlReadsInsertId(sql), sql);
        assertFalse(NativeSessionEffects.mysqlMaySetInsertId(sql), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"UPDATE seq SET n = LAST_INSERT_ID(n + 1)", "CALL add_row()"})
    void mysqlStatementsThatMaySetTheInsertId(String sql) {
        assertTrue(NativeSessionEffects.mysqlMaySetInsertId(sql), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT 'last_insert_id()'", "SELECT identity FROM t", "INSERT INTO t VALUES (1)"})
    void mysqlStatementsThatDoNeither(String sql) {
        assertFalse(NativeSessionEffects.mysqlReadsInsertId(sql), sql);
        assertFalse(NativeSessionEffects.mysqlMaySetInsertId(sql), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SET NOCOUNT ON",
            "set quoted_identifier on set ansi_nulls on",
            "SET ROWCOUNT 5",
            "SET LANGUAGE us_english",
            "SET IDENTITY_INSERT dbo.t ON",
            "SET LOCK_TIMEOUT 100; UPDATE t SET a = 1",
            "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; SET XACT_ABORT ON",
            "USE otherdb",
            "USE [other db]; SELECT 1",
            "CREATE TABLE #t (i int)",
            "CREATE TABLE ##g (i int)",
            "create table tempdb..#t (i int)",
            "CREATE TABLE [#t x] (i int)",
            "SELECT * INTO #t FROM src",
            "CREATE PROCEDURE #p AS SELECT 1",
            "DECLARE c CURSOR FOR SELECT 1",
            "DECLARE c SCROLL CURSOR GLOBAL FOR SELECT 1",
            "EXEC sp_set_session_context 'tenant', 7",
            "EXEC sys.sp_getapplock @Resource = 'r', @LockMode = 'Exclusive', @LockOwner = 'Session'",
            "EXECUTE AS USER = 'bob'",
            "OPEN SYMMETRIC KEY k DECRYPTION BY CERTIFICATE c"})
    void sqlServerBatchesThatLeaveSomething(String sql) {
        NativeSessionEffects.Effect effect = NativeSessionEffects.sqlServer(sql);
        assertNotNull(effect, sql);
        assertFalse(effect.transactionOnly(), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "SELECT 1",
            "UPDATE t SET language = 'x', nocount = 1",
            "UPDATE t SET textsize += 1",
            "UPDATE t SET t.rowcount = 2",
            "DECLARE @x int; SET @x = 1",
            "INSERT INTO t VALUES ('SET NOCOUNT ON; USE x; CREATE TABLE #t')",
            "SELECT * FROM #t",
            "INSERT INTO #t VALUES (1)",
            "DECLARE @t TABLE (i int)",
            "DECLARE c CURSOR LOCAL FOR SELECT 1",
            "DECLARE @c CURSOR",
            "SELECT * FROM t OPTION (USE HINT ('x'))",
            "CREATE PROCEDURE p WITH EXECUTE AS OWNER AS SELECT 1",
            "CREATE PROCEDURE p AS SET NOCOUNT ON SELECT 1"})
    void sqlServerBatchesThatLeaveNothing(String sql) {
        assertNull(NativeSessionEffects.sqlServer(sql), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SET NOCOUNT ON", "SET IMPLICIT_TRANSACTIONS OFF; SET NOCOUNT ON; INSERT INTO t VALUES (@p0)",
            "USE otherdb", "CREATE TABLE #t (i int)", "SELECT * INTO #t FROM src", "EXECUTE AS USER = 'bob'"})
    void sqlServerTakesTheseBackAfterAParameterizedCall(String sql) {
        assertTrue(NativeSessionEffects.sqlServer(sql).endsWithCall(), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SET CONTEXT_INFO 0x01", "CREATE TABLE ##g (i int)", "DECLARE c CURSOR FOR SELECT 1",
            "SET NOCOUNT ON; EXEC sp_getapplock @Resource = @p0, @LockMode = 'Exclusive', @LockOwner = 'Session'",
            "CREATE TABLE #t (i int); EXEC sp_set_session_context 'tenant', @p0"})
    void sqlServerKeepsTheseAfterAParameterizedCall(String sql) {
        assertFalse(NativeSessionEffects.sqlServer(sql).endsWithCall(), sql);
    }

    @ParameterizedTest
    @ValueSource(strings = {"USE otherdb", "use [other db];"})
    void sqlServerUseAloneCanBeCompared(String sql) {
        assertEquals("SELECT DB_NAME()", NativeSessionEffects.sqlServer(sql).probe());
    }
}
