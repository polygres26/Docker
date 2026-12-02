package com.sayonora.warp.mssqlwire.session;

import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.BEGIN_AND_SAVE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.COMMIT;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.OTHER;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.ROLLBACK;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.ROLLBACK_NAMED;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.ROLLBACK_VARIABLE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.SAVE;
import static com.sayonora.warp.mssqlwire.session.TsqlTransactionBatch.Kind.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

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

    @Test
    void everythingElse() {
        assertBatch("set implicit_transactions off IF @@TRANCOUNT > 0 COMMIT TRAN", OTHER, null);
        assertBatch("IF @@TRANCOUNT > 0 ROLLBACK BEGIN TRANSACTION", OTHER, null);
        assertBatch("IF @@TRANCOUNT > 0 COMMIT TRAN BEGIN TRAN", OTHER, null);
        assertBatch("ROLLBACK TRAN; SELECT 1", OTHER, null);
        TsqlTransactionBatch literal = TsqlTransactionBatch.analyze("SELECT 'ROLLBACK TRAN a' -- COMMIT TRAN");
        assertEquals(OTHER, literal.kind());
        assertFalse(literal.code().contains("ROLLBACK"), literal.code());
        assertFalse(literal.code().contains("COMMIT"), literal.code());
        assertEquals("work", TsqlTransactionBatch.analyze("BEGIN TRAN work").beginName());
    }
}
