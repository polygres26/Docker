package com.sayonora.warp.orawire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

class OpenCursorsTest {

    private final OpenCursors cursors = new OpenCursors();

    private static RequestLoop.StatementSignature statement(String sql) {
        return new RequestLoop.StatementSignature(sql, new int[0]);
    }

    @Test
    void anEntryLastsUntilTheCursorIsClosed() {
        RequestLoop.StatementSignature first = statement("a");
        int id = cursors.open(first);
        assertSame(first, cursors.get(id));
        assertFalse(cursors.isClosed(id));

        cursors.close(id);
        assertNull(cursors.get(id));
        assertTrue(cursors.isClosed(id));
        assertEquals(0, cursors.size());
        assertNotEquals(id, cursors.open(statement("b")), "a closed id is not given out again at once");
    }

    @Test
    void closingOrAskingAboutAnIdNeverGivenOutDoesNothing() {
        cursors.open(statement("a"));
        for (long id : new long[] {0, -1, 7, 0xFFFF + 1L, 0xFF000000L, 0x1_0000_0001L}) {
            cursors.close(id);
            assertNull(cursors.get(id), "id " + id);
            assertFalse(cursors.isClosed(id), "id " + id);
        }
        assertEquals(1, cursors.size());
    }

    @Test
    void idsStayWithinTwoBytesAndSkipTheOnesStillOpen() {
        RequestLoop.StatementSignature kept = statement("kept");
        int keptId = cursors.open(kept);
        for (int i = 0; i < 3 * OpenCursors.MAX_ID; i++) {
            int id = cursors.open(statement("passing"));
            assertTrue(id > 0 && id <= OpenCursors.MAX_ID && id != keptId, "id " + id);
            cursors.close(id);
        }
        assertSame(kept, cursors.get(keptId));
        assertEquals(1, cursors.size());
    }

    @Test
    void whenEveryIdIsOpenTheNextStatementIsRefusedRatherThanOneEvicted() throws Exception {
        for (int i = 0; i < OpenCursors.MAX_ID; i++) {
            cursors.requireFreeId();
            cursors.open(statement("s"));
        }
        assertEquals(1000, assertThrows(SQLException.class, cursors::requireFreeId).getErrorCode());
        assertEquals(OpenCursors.MAX_ID, cursors.size());

        cursors.close(42);
        cursors.requireFreeId();
        assertEquals(42, cursors.open(statement("t")));
        assertFalse(cursors.isClosed(42));
    }

    @Test
    void aResultGoesWhenItsCursorIsClosedCancelledOrRunAgain() {
        int a = cursors.open(statement("a"));
        int b = cursors.open(statement("b"));
        OpenResult resultOfB = result(3);
        for (Runnable end : List.<Runnable>of(() -> cursors.release(a), () -> cursors.replace(a, statement("a2")),
                () -> cursors.close(a))) {
            cursors.hold(a, result(5));
            cursors.hold(b, resultOfB);
            assertEquals(8, cursors.heldRows());
            end.run();
            assertNull(cursors.result(a));
            assertSame(resultOfB, cursors.result(b));
            assertEquals(3, cursors.heldRows());
        }
        cursors.release(0x1_0000_0000L + b); // no cursor's id
        assertSame(resultOfB, cursors.result(b));
        assertNull(cursors.result(0x1_0000_0000L + b));
    }

    @Test
    void nothingIsHeldForACursorThatIsNotOpen() {
        cursors.hold(cursors.unannouncedId(), result(5));
        cursors.hold(7, result(5));
        assertEquals(0, cursors.heldRows());
    }

    @Test
    void aResultReadToItsEndKeepsNoRowsAndLeavesTheListAlone() {
        List<List<Object>> rows = new ArrayList<>(List.of(List.of(1), List.of(2)));
        OpenResult result = new OpenResult(List.of(), rows);
        assertEquals(List.of(1), result.next());
        assertEquals(1, result.remaining());
        assertEquals(List.of(2), result.next());
        assertEquals(0, result.remaining());
        assertEquals(0, result.heldRows());
        assertEquals(2, rows.size());
    }

    private static OpenResult result(int rows) {
        return new OpenResult(List.of(), Collections.nCopies(rows, List.<Object>of()));
    }

    @Test
    void theUnannouncedIdKeepsNothingAndIsNobodyElses() {
        int unannounced = cursors.unannouncedId();
        assertEquals(unannounced, cursors.unannouncedId());
        assertNull(cursors.get(unannounced));
        assertEquals(0, cursors.size());
        for (int i = 0; i < 2 * OpenCursors.MAX_ID; i++) {
            int id = cursors.open(statement("passing"));
            assertNotEquals(unannounced, id);
            cursors.close(id);
        }
    }
}
