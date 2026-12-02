package com.sayonora.warp.orawire.session;

import java.sql.SQLException;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

/**
 * The statements behind the cursor ids one session has given its client. A client re-executes a statement by id and bind
 * values alone, so an entry lasts as long as the client may name the id: until it closes the cursor. Nothing is ever
 * evicted, because a request for a cursor Warp does not know is taken for a layout the field reader cannot follow, and
 * its bytes -- bind values included -- are searched for SQL to run.
 *
 * <p>An open cursor also keeps the rows of its query that are still to be fetched, each cursor its own: a client reads
 * several side by side. Those go as soon as the client can no longer ask for them: when it closes the cursor, cancels
 * the fetch or runs the cursor again.
 */
final class OpenCursors {

    /** The status block of a response carries a cursor id in two bytes; a larger one reaches the client as another's. */
    static final int MAX_ID = 0xFFFF;

    private final Map<Integer, RequestLoop.StatementSignature> open = new HashMap<>();
    private final Map<Integer, OpenResult> results = new HashMap<>();
    private final BitSet closed = new BitSet();
    private int lastId;
    private int unannouncedId;

    /** @return the statement behind an open cursor, or {@code null} */
    RequestLoop.StatementSignature get(long id) {
        return id > 0 && id <= MAX_ID ? open.get((int) id) : null;
    }

    /** True for an id the client has closed and that has not been given out again. */
    boolean isClosed(long id) {
        return id > 0 && id <= MAX_ID && closed.get((int) id);
    }

    /** To be asked before running a statement that has no cursor yet: one that cannot be given an id must not run. */
    void requireFreeId() throws SQLException {
        if (open.size() + (unannouncedId == 0 ? 0 : 1) >= MAX_ID) {
            throw new SQLException("ORA-01000: maximum open cursors exceeded", "53000", 1000);
        }
    }

    int open(RequestLoop.StatementSignature statement) {
        int id = nextId();
        open.put(id, statement);
        return id;
    }

    /** The client runs an open cursor again, perhaps with other text or bind types. */
    void replace(long id, RequestLoop.StatementSignature statement) {
        open.replace((int) id, statement);
        release(id);
    }

    void close(long id) {
        if (get(id) != null) {
            open.remove((int) id);
            release(id);
            closed.set((int) id);
        }
    }

    /** Keeps the result of the query an open cursor has just run, for the FETCH calls to come. */
    void hold(int id, OpenResult result) {
        if (get(id) != null) {
            results.put(id, result);
        }
    }

    /** @return what is left to fetch from a cursor, or {@code null} if it has no result to fetch from */
    OpenResult result(long id) {
        return get(id) != null ? results.get((int) id) : null;
    }

    /** Drops a cursor's result; the cursor stays open and can be run again. */
    void release(long id) {
        if (id > 0 && id <= MAX_ID) {
            results.remove((int) id);
        }
    }

    int heldRows() {
        return results.values().stream().mapToInt(OpenResult::heldRows).sum();
    }

    /**
     * The one id for statements whose response never names a cursor (the native-OCI fallback answers with captured
     * templates). The client cannot come back to such a statement by id, so nothing is kept for it.
     */
    int unannouncedId() {
        if (unannouncedId == 0) {
            unannouncedId = nextId();
        }
        return unannouncedId;
    }

    int size() {
        return open.size();
    }

    /** Counts up and wraps, so that a closed id is not given out again until the rest of the range has been. */
    private int nextId() {
        do {
            lastId = lastId == MAX_ID ? 1 : lastId + 1;
        } while (lastId == unannouncedId || open.containsKey(lastId));
        closed.clear(lastId);
        return lastId;
    }
}
