package com.sayonora.warp.mywire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.mywire.MySqlSetQuery.Action;
import com.sayonora.warp.mywire.MySqlSetQuery.Setting;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;

class MySqlSetQueryTest {

    private static final Action AUTOCOMMIT_OFF = new Action(Setting.AUTOCOMMIT, "false");

    @Test
    void recognisesAQueryThatBeginsWithSet() {
        for (String sql : List.of("SET x = 1", "  set\nnames utf8", "/* a */ SET x = 1", "# a\nSET x = 1",
                ";; SET x = 1")) {
            assertTrue(MySqlSetQuery.startsWithSet(sql), sql);
        }
        for (String sql : List.of("SELECT 1", "SETVAL", "INSERT INTO t SET a = 1", "'set'", "")) {
            assertFalse(MySqlSetQuery.startsWithSet(sql), sql);
        }
    }

    @Test
    void settingsThatOnlyLookLikeStatementsAreAccepted() throws Exception {
        for (String sql : List.of(
                "SET completion_type = RELEASE",
                "SET completion_type := RELEASE, sql_mode = ''",
                "SET @start = 1, @@session.sql_mode = DEFAULT",
                "SET @x = INSERT('abc', 1, 1, 'z'), @y = REPLACE ('a', 'a', 'b')",
                "SET @x = (SELECT MAX(id) FROM t)",
                "SET CHARACTER SET utf8mb4",
                "SET CHARSET DEFAULT",
                "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci",
                "SET PASSWORD FOR 'u'@'h' = 'new' REPLACE 'old'",
                "SET ROLE ALL",
                "SET DEFAULT ROLE NONE TO u",
                "SET SESSION TRANSACTION READ ONLY",
                "SET @s = 'a; DROP TABLE t'",
                "SET @s = 1 # ; DROP TABLE t",
                "/*!40101 SET NAMES utf8mb4 */;",
                "SET @OLD_SQL_MODE=@@SQL_MODE, SQL_MODE='NO_AUTO_VALUE_ON_ZERO'")) {
            assertEquals(List.of(), MySqlSetQuery.actions(sql, List.of()), sql);
        }
    }

    @Test
    void anythingElseInTheQueryIsASyntaxError() {
        for (String sql : List.of(
                "SET @x = 1; SELECT 1",
                "SET @x = 1 SELECT 1",
                "SET @x = INSERT INTO t VALUES (1)",
                "SET @@completion_type = RELEASE SET @x = 1",
                "SET @x = 1 /*! ; DELETE FROM t */",
                "SET @x = 1 /*!40101 DELETE FROM t */",
                "SET @x = (1; DELETE FROM t",
                "SET @x = 'open",
                "SET @x = 1 /*! open",
                "SET TRANSACTION READ ONLY DELETE FROM t",
                "SET STATEMENT max_statement_time = 1 FOR DELETE FROM t")) {
            SQLException e = assertThrows(SQLException.class, () -> MySqlSetQuery.actions(sql, List.of()), sql);
            assertEquals(1064, e.getErrorCode(), sql);
        }
    }

    @Test
    void picksOutWhatWarpCarriesOut() throws Exception {
        assertEquals(List.of(new Action(Setting.TIME_ZONE, "UTC"), AUTOCOMMIT_OFF),
                MySqlSetQuery.actions("SET autocommit = 0, time_zone = 'UTC'", List.of()));
        assertEquals(List.of(new Action(Setting.ISOLATION_LEVEL, "REPEATABLE READ"), AUTOCOMMIT_OFF),
                MySqlSetQuery.actions("SET SESSION TRANSACTION ISOLATION LEVEL repeatable read; SET autocommit=0",
                        List.of()));
        assertEquals(List.of(), MySqlSetQuery.actions("SET GLOBAL autocommit = 0, time_zone = 'UTC'", List.of()));
    }

    @Test
    void readsBoundValues() throws Exception {
        String sql = "SET @x = ?, time_zone = ?, autocommit = ?";
        assertEquals(List.of(new Action(Setting.TIME_ZONE, "UTC"), AUTOCOMMIT_OFF),
                MySqlSetQuery.actions(sql, List.of(7, "UTC", 0)));
        assertEquals(List.of(), MySqlSetQuery.actions(sql, null)); // at prepare time there is nothing to judge
        SQLException e = assertThrows(SQLException.class, () -> MySqlSetQuery.actions(sql, List.of(7, "UTC", "x")));
        assertEquals(1231, e.getErrorCode());
    }
}
