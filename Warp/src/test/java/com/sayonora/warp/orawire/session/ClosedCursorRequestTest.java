package com.sayonora.warp.orawire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.orawire.ttc.TtcConstants;
import com.sayonora.warp.orawire.ttc.TtcWriter;
import com.sayonora.warp.orawire.wireformat.TnsPacket;
import com.sayonora.warp.orawire.wireformat.TnsPacketReader;
import com.sayonora.warp.orawire.wireformat.TnsPacketType;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * An Execute for a cursor Warp does not know is searched for SQL, bind values included. A cursor Warp forgot because the
 * client closed it must not end up there. ojdbc never names a closed cursor, so the requests are written by hand.
 */
@Timeout(60)
class ClosedCursorRequestTest {

    private static final String SQL = "update orders set note = :1";
    private static final String PREPARED = "update orders set note = ?";
    private static final String BIND_THAT_LOOKS_LIKE_SQL = "DELETE FROM secret_orders";

    @Test
    void anOpenCursorRunsItsStatementWithTheNewValue() throws Exception {
        RecordingOracle oracle = new RecordingOracle();
        run(oracle, execute(0, SQL, "first"), execute(1, null, BIND_THAT_LOOKS_LIKE_SQL));
        assertEquals(List.of(PREPARED, PREPARED), oracle.executed());
    }

    @Test
    void aClosedCursorIsRefusedAndItsBindValueNeverRuns() throws Exception {
        RecordingOracle oracle = new RecordingOracle();
        String responses = run(oracle, execute(0, SQL, "first"),
                concat(closeCursor(1), execute(1, null, BIND_THAT_LOOKS_LIKE_SQL)));
        assertEquals(List.of(PREPARED), oracle.executed());
        assertTrue(responses.contains("no prior EXECUTE"), responses);
    }

    /** Whatever else is open, a FETCH gets the rows of the cursor it names or none. */
    @Test
    void aFetchForACursorWithoutAResultIsRefused() throws Exception {
        RecordingOracle oracle = new RecordingOracle();
        String responses = run(oracle, execute(0, SQL, "first"), fetch(1), fetch(7),
                execute(1, null, "second"));
        assertEquals(2, responses.split("ORA-01002", -1).length - 1, responses);
        assertEquals(List.of(PREPARED, PREPARED), oracle.executed()); // and the session goes on
    }

    /** Sends the requests to a Bridge session and returns everything it answered. */
    private static String run(RecordingOracle oracle, byte[]... requests) throws Exception {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        for (byte[] request : requests) {
            wire.write(new TnsPacket(TnsPacketType.DATA, 0, request).encode(false));
        }
        ServerOptions options = ServerOptions.forTesting("localhost", 1, "none", "none", "none");
        java.lang.reflect.Field mode = ServerOptions.class.getDeclaredField("oracleBackendMode");
        mode.setAccessible(true);
        mode.set(options, ServerOptions.OracleBackendMode.BRIDGE);
        ByteArrayOutputStream answered = new ByteArrayOutputStream();
        try (LazyPooledConnection postgres = new LazyPooledConnection(() -> {
            throw new SQLException("a Bridge session must not open Postgres");
        }, null, null, false);
                LazyPooledConnection backend = new LazyPooledConnection(oracle::connection, null, null, false)) {
            new RequestLoop(new TnsPacketReader(new ByteArrayInputStream(wire.toByteArray())), answered, postgres,
                    backend, null, null, options, List.of(), BackendRegistry.fromConfig(null, null)).run();
        } catch (EOFException endOfRequests) {
            // the session reads until the client hangs up
        }
        return answered.toString(StandardCharsets.ISO_8859_1);
    }

    private static byte[] fetch(int cursorId) {
        TtcWriter w = new TtcWriter();
        w.writeUint8(TtcConstants.MSG_TYPE_FUNCTION);
        w.writeUint8(TtcConstants.FUNC_FETCH);
        w.writeUint8(3); // sequence number
        w.writeUb8(0);
        w.writeUb4(cursorId);
        w.writeUb4(10); // rows wanted
        return w.toByteArray();
    }

    private static byte[] closeCursor(int id) {
        TtcWriter w = new TtcWriter();
        w.writeUint8(TtcConstants.MSG_TYPE_PIGGYBACK);
        w.writeUint8(TtcConstants.FUNC_CLOSE_CURSORS);
        w.writeUint8(1); // sequence number
        w.writeUb8(0);
        w.writeUint8(1); // pointer
        w.writeUb4(1); // count
        w.writeUb4(id);
        return w.toByteArray();
    }

    /** An Execute with one VARCHAR bind: with {@code sql} a parse, without it a re-run of {@code cursorId}. */
    private static byte[] execute(int cursorId, String sql, String bind) {
        boolean parse = sql != null;
        byte[] text = parse ? sql.getBytes(StandardCharsets.UTF_8) : new byte[0];
        TtcWriter w = new TtcWriter();
        w.writeUint8(TtcConstants.MSG_TYPE_FUNCTION);
        w.writeUint8(TtcConstants.FUNC_EXECUTE);
        w.writeUint8(2); // sequence number
        w.writeUb8(0);

        w.writeUb4(0); // options
        w.writeUb4(cursorId);
        w.writeUint8(parse ? 1 : 0); // SQL pointer
        w.writeUb4(text.length);
        zeros(w, 7); // the iteration count among them
        w.writeUint8(parse ? 1 : 0); // bind descriptor pointer
        w.writeUb4(parse ? 1 : 0); // parameter count
        zeros(w, 5);
        zeros(w, 2); // no defines
        zeros(w, 8);
        zeros(w, 2);
        zeros(w, 1);
        zeros(w, 5);
        zeros(w, 2);
        if (parse) {
            w.writeRaw(text);
        }
        zeros(w, 13); // the fields between the SQL text and the binds
        if (parse) {
            w.writeUint8(TtcConstants.ORA_TYPE_NUM_VARCHAR);
            zeros(w, 12); // the rest of the descriptor
        }
        w.writeUint8(TtcConstants.MSG_TYPE_ROW_DATA);
        w.writeStrWithLength(bind);
        return w.toByteArray();
    }

    /** A zero of any width -- one byte, or a length-prefixed integer -- is a single zero byte. */
    private static void zeros(TtcWriter w, int fields) {
        for (int i = 0; i < fields; i++) {
            w.writeUint8(0);
        }
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] both = java.util.Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, both, a.length, b.length);
        return both;
    }
}
