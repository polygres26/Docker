package com.sayonora.warp.core;

import static com.sayonora.warp.core.SavepointCommand.Kind.RELEASE;
import static com.sayonora.warp.core.SavepointCommand.Kind.ROLLBACK_TO;
import static com.sayonora.warp.core.SavepointCommand.Kind.SAVEPOINT;
import static com.sayonora.warp.core.SourceDialect.MYSQL;
import static com.sayonora.warp.core.SourceDialect.ORACLE;
import static com.sayonora.warp.core.SourceDialect.POSTGRES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

class SavepointCommandTest {

    private static void assertCommand(SourceDialect dialect, String sql, SavepointCommand.Kind kind, String key) {
        SavepointCommand command = SavepointCommand.parse(dialect, sql);
        assertEquals(kind, command == null ? null : command.kind(), sql);
        assertEquals(key, command.key(), sql);
    }

    private static void assertNotACommand(SourceDialect dialect, String... statements) {
        for (String sql : statements) {
            assertNull(SavepointCommand.parse(dialect, sql), sql);
        }
    }

    @Test
    void postgresStatements() {
        assertCommand(POSTGRES, "SAVEPOINT Alpha", SAVEPOINT, "alpha");
        assertCommand(POSTGRES, "rollback to b;", ROLLBACK_TO, "b");
        assertCommand(POSTGRES, "ROLLBACK TRANSACTION TO SAVEPOINT \"Mixed \"\"Case\"\"\"", ROLLBACK_TO, "Mixed \"Case\"");
        assertCommand(POSTGRES, "ROLLBACK WORK TO savepoint", ROLLBACK_TO, "savepoint");
        assertCommand(POSTGRES, "RELEASE a ;", RELEASE, "a");
        assertCommand(POSTGRES, "RELEASE SAVEPOINT a", RELEASE, "a");
        assertCommand(POSTGRES, "/* x /* nested */ */ ROLLBACK/**/TO a -- trailing", ROLLBACK_TO, "a");
        assertNotACommand(POSTGRES, "ROLLBACK", "ROLLBACK AND CHAIN", "ROLLBACK PREPARED 'x'", "SAVEPOINT",
                "ROLLBACK TO a; INSERT INTO t VALUES (1)", "SELECT 'ROLLBACK TO a'", "ROLLBACK TO 'a'",
                "/* unterminated ROLLBACK TO a", "-- ROLLBACK TO a");
    }

    @Test
    void mysqlStatements() {
        assertCommand(MYSQL, "SAVEPOINT Alpha", SAVEPOINT, "alpha");
        assertCommand(MYSQL, "ROLLBACK WORK TO SAVEPOINT `A b`", ROLLBACK_TO, "a b");
        assertCommand(MYSQL, "# why\nrollback to x # undo", ROLLBACK_TO, "x");
        assertCommand(MYSQL, "RELEASE SAVEPOINT x", RELEASE, "x");
        assertNotACommand(MYSQL, "RELEASE x", "ROLLBACK TRANSACTION TO x", "ROLLBACK RELEASE");
    }

    @Test
    void oracleStatements() {
        assertCommand(ORACLE, "savepoint a", SAVEPOINT, "A");
        assertCommand(ORACLE, "savepoint \"a\"", SAVEPOINT, "a");
        assertCommand(ORACLE, "ROLLBACK WORK TO SAVEPOINT a", ROLLBACK_TO, "A");
        assertNotACommand(ORACLE, "RELEASE SAVEPOINT a", "ROLLBACK", "ROLLBACK FORCE 'x'");
    }
}
