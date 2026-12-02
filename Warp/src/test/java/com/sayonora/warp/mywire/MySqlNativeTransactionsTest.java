package com.sayonora.warp.mywire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.sayonora.warp.core.NativeBackendSession.Ran;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class MySqlNativeTransactionsTest {

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            begin                                       | STATEMENT
            BEGIN WORK;                                 | STATEMENT
            /* from an ORM */ start transaction read only | STATEMENT
            START TRANSACTION WITH CONSISTENT SNAPSHOT, READ WRITE | STATEMENT
            set autocommit=0                            | STATEMENT
            SET @@session.autocommit = ON               | STATEMENT
            savepoint a                                 | STATEMENT
            rollback to savepoint `a b`                 | STATEMENT
            release savepoint a                         | STATEMENT
            commit                                      | COMMIT
            COMMIT AND CHAIN NO RELEASE;                | COMMIT
            commit /* trailing tag */                   | COMMIT
            rollback work                               | ROLLBACK
            """)
    void transactionStatements(String sql, Ran expected) {
        assertEquals(expected, MySqlNativeTransactions.transactionStatement(sql));
    }

    @ParameterizedTest
    @ValueSource(strings = {"BEGIN SELECT 1", "commit; delete from t", "set autocommit=0, sql_mode=''",
            "/*!40101 SET autocommit=0 */", "select 'rollback'", "set global autocommit=0"})
    void anythingElseGoesThroughThePipeline(String sql) {
        assertNull(MySqlNativeTransactions.transactionStatement(sql));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE | true
            set transaction read only                            | true
            SET @@session.transaction_isolation = 'SERIALIZABLE' | true
            set tx_isolation='READ-COMMITTED'                    | true
            SET GLOBAL TRANSACTION ISOLATION LEVEL SERIALIZABLE  | false
            set @@global.transaction_isolation='SERIALIZABLE'    | false
            set sql_mode=''                                      | false
            """)
    void transactionCharacteristics(String sql, boolean expected) {
        assertEquals(expected, MySqlNativeTransactions.setsTransactionCharacteristics(sql));
    }
}
