package com.sayonora.warp.orawire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.orawire.session.OracleTransactionStatements.Kind;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class OracleTransactionStatementsTest {

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', textBlock = """
            commit                                  | COMMIT
            COMMIT WORK;                            | COMMIT
            commit write batch nowait               | COMMIT
            commit comment 'nightly'                | COMMIT
            /* app */ rollback                      | ROLLBACK
            rollback to savepoint a                 | OTHER
            alter session set nls_date_format='x'   | SETTING
            alter table t add (c number)            | DDL
            create table t (id number)              | DDL
            truncate table t                        | DDL
            select commit_date from t               | OTHER
            insert into dropped values (1)          | OTHER
            set transaction read only               | OTHER
            """)
    void kinds(String sql, Kind expected) {
        assertEquals(expected, OracleTransactionStatements.of(sql));
    }
}
