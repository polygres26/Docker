package com.sayonora.warp.orawire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;
import org.junit.jupiter.api.Test;

class PlSqlSingleCallTest {

    @Test
    void theBlocksACallableStatementSends() {
        assertEquals(new PlSqlSingleCall("dbms_output.put_line", false, 1),
                PlSqlSingleCall.parse("BEGIN dbms_output.put_line(:1 ); END;"));
        assertEquals(new PlSqlSingleCall("dbms_random.value", true, 0),
                PlSqlSingleCall.parse("BEGIN :1 := dbms_random.value; END;"));
        assertEquals(new PlSqlSingleCall("p.f", true, 2), PlSqlSingleCall.parse("begin :r := p.f(:a, :b); end"));
        assertEquals(new PlSqlSingleCall("p.q", false, 0), PlSqlSingleCall.parse("/* x */ BEGIN p.q(); -- y\nEND;"));
    }

    @Test
    void anythingMoreIsNotASingleCall() {
        for (String sql : List.of(
                "BEGIN dbms_output.new_line; INSERT INTO t VALUES (1); COMMIT; END;",
                "BEGIN dbms_output.new_line; dbms_output.new_line; END;",
                "BEGIN dbms_output.put_line(:1 || 'x'); END;",
                "BEGIN dbms_output.put_line(:1, ); END;",
                "BEGIN dbms_output.new_line; END; DELETE FROM t",
                "BEGIN dbms_output.new_line; EXCEPTION WHEN OTHERS THEN NULL; END;",
                "BEGIN dbms_output.new_line END;",
                "DECLARE n NUMBER; BEGIN p.q; END;",
                "BEGIN q; END;")) {
            assertNull(PlSqlSingleCall.parse(sql), sql);
        }
    }
}
