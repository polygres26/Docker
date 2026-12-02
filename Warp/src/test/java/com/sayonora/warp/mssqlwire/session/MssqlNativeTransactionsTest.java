package com.sayonora.warp.mssqlwire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.NativeBackendSession.Ran;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Text analysis only: native (bridge) mode against a real SQL Server has no test here. */
class MssqlNativeTransactionsTest {

    /** The first lines are the batches mssql-jdbc 12.8 sends for {@code Connection}'s methods. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            set implicit_transactions on                                   | STATEMENT
            set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN   | COMMIT
            IF @@TRANCOUNT > 0 COMMIT TRAN                                 | COMMIT
            IF @@TRANCOUNT > 0 COMMIT TRAN WITH ( DELAYED_DURABILITY =  ON ) | COMMIT
            IF @@TRANCOUNT > 0 ROLLBACK TRAN                               | ROLLBACK
            IF @@TRANCOUNT > 0 ROLLBACK TRAN [s1]                          | ROLLBACK
            IF @@TRANCOUNT = 0 BEGIN BEGIN TRAN IF @@TRANCOUNT = 2 COMMIT TRAN END SAVE TRAN [s1] | COMMIT
            set transaction isolation level serializable                   | STATEMENT
            BEGIN TRAN                                                     | STATEMENT
            begin transaction t1;                                          | STATEMENT
            COMMIT                                                         | COMMIT
            ROLLBACK TRANSACTION;                                          | ROLLBACK
            save tran sp1                                                  | STATEMENT
            """)
    void transactionControlAlone(String batch, Ran expected) {
        assertEquals(expected, MssqlNativeTransactions.transactionBatch(batch));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "BEGIN TRAN; INSERT INTO t VALUES (1)",
            "COMMIT TRAN; DELETE FROM t",
            "BEGIN SELECT 1 END",
            "IF @@TRANCOUNT > 0 SELECT 1",
            "SELECT 1",
            "UPDATE t SET note = 'commit tran'",
            "INSERT INTO commits VALUES (1)"})
    void aBatchThatAlsoDoesOtherThingsIsNotSwallowed(String batch) {
        assertNull(MssqlNativeTransactions.transactionBatch(batch));
    }

    @Test
    void plainDataAccessNeedsNoQuestionAfterwards() {
        for (String sql : new String[] {"SELECT * FROM t", "update t set a = 1", "DELETE FROM committed_rows"}) {
            assertFalse(MssqlNativeTransactions.ENGINE.mayChangeState(sql), sql);
        }
        for (String sql : new String[] {"SELECT 1; BEGIN TRAN", "INSERT INTO t EXEC p", "EXEC p", "p_that_commits",
                "DECLARE @x int", "SET XACT_ABORT ON", "SELECT 1 SET IMPLICIT_TRANSACTIONS ON"}) {
            assertTrue(MssqlNativeTransactions.ENGINE.mayChangeState(sql), sql);
        }
    }
}
