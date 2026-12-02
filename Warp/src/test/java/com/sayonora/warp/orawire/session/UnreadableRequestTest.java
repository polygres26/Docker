package com.sayonora.warp.orawire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.orawire.ttc.TtcWriter;
import com.sayonora.warp.orawire.wireformat.TnsPacket;
import com.sayonora.warp.orawire.wireformat.TnsPacketReader;
import com.sayonora.warp.orawire.wireformat.TnsPacketType;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Which sessions may have a request searched for SQL (native OCI ones) and which have it refused (everyone
 * else), on packets handed straight to {@link RequestLoop}; and where it finds the call that follows a thin
 * client's end-to-end attributes. {@code OrawireUnreadableRequestWireTest} covers the same with a real driver.
 */
@Timeout(60)
class UnreadableRequestTest {

    /** The Execute a real SQL*Plus 23ai sends for "select 1 from dual", without the TNS data flags. */
    private static final byte[] SQLPLUS_EXECUTE = HexFormat.of().parseHex("035e1200007b0500000b000000000000006180000000000000feffffffffffffff1200000000000000feffffffffffffff0d00000000000000fefffffffffffffffeffffffffffffff00000000010000000000000000000000000000000000000000000000000000000000000000000000feffffffffffffff0000000000000000fefffffffffffffffeffffffffffffffc8e5b021000000000000000000000000fefffffffffffffffeffffffffffffff0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001273656c65637420312066726f6d206475616c01000000000000000000000000000000000000000000000000000000010000000000000000800000000000000000000000000000");

    private final RecordingOracle oracle = new RecordingOracle();
    private final ByteArrayOutputStream replies = new ByteArrayOutputStream();

    /** Runs a session over exactly these requests; returns once it closes the connection itself. */
    private void session(boolean nativeOci, byte[]... payloads) throws Exception {
        ByteArrayOutputStream wire = new ByteArrayOutputStream();
        for (byte[] payload : payloads) {
            wire.write(new TnsPacket(TnsPacketType.DATA, 0, payload).encode(true));
        }
        TnsPacketReader reader = new TnsPacketReader(new ByteArrayInputStream(wire.toByteArray()));
        reader.setLargeSdu(true);
        reader.setAnoEligible(nativeOci);
        ServerOptions options = ServerOptions.forTesting("localhost", 1, "none", "none", "none");
        java.lang.reflect.Field mode = ServerOptions.class.getDeclaredField("oracleBackendMode");
        mode.setAccessible(true);
        mode.set(options, ServerOptions.OracleBackendMode.BRIDGE);
        try (LazyPooledConnection postgres = new LazyPooledConnection(() -> {
                    throw new SQLException("a Bridge session must not open Postgres");
                }, null, null, false);
                LazyPooledConnection backend = new LazyPooledConnection(oracle::connection, null, null, false)) {
            new RequestLoop(reader, replies, postgres, backend, null, null, options, List.of(),
                    BackendRegistry.fromConfig(null, null)).run();
        }
    }

    private String replyText() {
        return replies.toString(StandardCharsets.ISO_8859_1);
    }

    private static byte[] call(int functionCode, byte[] body) {
        TtcWriter w = new TtcWriter();
        w.writeUint8(3);
        w.writeUint8(functionCode);
        w.writeUint8(1); // sequence number
        w.writeUint8(0);
        w.writeRaw(body);
        return w.toByteArray();
    }

    /** An Execute that carries no SQL text, only the number of a cursor. */
    private static byte[] executeOfCursor(int cursorId) {
        TtcWriter w = new TtcWriter();
        w.writeUb4(0);
        w.writeUb4(cursorId);
        w.writeRaw(new byte[60]); // every other field zero: no SQL, no binds, no defines
        return call(94, w.toByteArray());
    }

    private static byte[] reexecuteOfCursor(int cursorId) {
        TtcWriter w = new TtcWriter();
        w.writeUb4(cursorId);
        w.writeUb4(1);
        w.writeUb4(0);
        w.writeUb4(0);
        return call(4, w.toByteArray());
    }

    /** Refused, and neither this request nor one that follows it reaches the backend. */
    private void assertRefusedAndClosed(byte[] request, String expectedInMessage) throws Exception {
        // run() returns, instead of failing at the end of the input: the session ended itself
        session(false, request, SQLPLUS_EXECUTE);
        assertTrue(replyText().contains("ORA-00028"), replyText());
        assertTrue(replyText().contains(expectedInMessage), replyText());
        assertEquals(List.of(), oracle.executed());
        assertEquals(List.of(), oracle.prepared());
    }

    @Test
    void thinSessionRequestInAnUnknownLayoutIsNotSearchedForSql() throws Exception {
        assertRefusedAndClosed(SQLPLUS_EXECUTE, "could not read this request");
    }

    @Test
    void nativeOciSessionStillHasItsExecuteReadByTheScanningFallback() {
        // The recording backend has no result set to give a query, and the input ends after this one request
        assertThrows(IOException.class, () -> session(true, SQLPLUS_EXECUTE));
        assertEquals(List.of("select 1 from dual"), oracle.executed());
    }

    @Test
    void thinSessionExecuteNamingAnUnknownCursorIsRefused() throws Exception {
        assertRefusedAndClosed(executeOfCursor(42), "names cursor 42");
    }

    @Test
    void thinSessionReexecuteOfAnUnknownCursorIsRefused() throws Exception {
        assertRefusedAndClosed(reexecuteOfCursor(42), "names cursor 42");
    }

    @Test
    void thinSessionReexecuteCutShortIsRefused() throws Exception {
        assertRefusedAndClosed(call(4, new byte[] {4, 0}), "could not read this request");
    }

    @Test
    void nativeOciSessionReexecuteOfAnUnknownCursorIsAnsweredAsBefore() {
        assertThrows(IOException.class, () -> session(true, reexecuteOfCursor(42)));
        assertTrue(replyText().contains("no prior EXECUTE"), replyText());
    }

    @Test
    void thinSessionCloseCursorsInAnUnknownLayoutIsNotSearchedForTheNextCall() throws Exception {
        // claims 200 cursors in a few bytes, with a call further on
        assertRefusedAndClosed(HexFormat.of().parseHex("1169010001 01c8 ffffff 035e".replace(" ", "")),
                "could not read this request");
    }

    // The attributes of a piggyback after its tag, function code, sequence number and UB8: two zeroes, the
    // flags, then nine (pointer, length) pairs -- here client identifier, module and action, as ojdbc sent them
    private static final String THREE_ATTRIBUTES =
            "00 00 0159 01 0110 01 010e 01 0103 00 00 00 0204e1 00 00 00 00 00 00 00 00";
    private static final String NEXT_CALL = "\u0003^\u0002\u0000";

    private static byte[] attributes(String header, String values) {
        byte[] head = HexFormat.of().parseHex(header.replace(" ", ""));
        byte[] tail = (values + NEXT_CALL).getBytes(StandardCharsets.ISO_8859_1);
        byte[] all = java.util.Arrays.copyOf(head, head.length + tail.length);
        System.arraycopy(tail, 0, all, head.length, tail.length);
        return all;
    }

    private static void assertNextCallFound(byte[] rest) {
        assertEquals(rest.length - NEXT_CALL.length(), RequestLoop.endToEndAttributesEnd(rest));
    }

    /** Header for a client identifier alone, of the given length. */
    private static String clientIdentifier(int length) {
        return "00 00 0101 01 01" + String.format("%02x", length) + " 00 00".repeat(3) + " 00 00".repeat(5);
    }

    @Test
    void attributeValuesSentBare() {
        assertNextCallFound(attributes(THREE_ATTRIBUTES, "alice-0123456789billing-modulepay"));
    }

    @Test
    void attributeValuesSentBehindTheirLengthBytes() {
        assertNextCallFound(attributes(THREE_ATTRIBUTES, "\u0010alice-0123456789\u000ebilling-module\u0003pay"));
    }

    @Test
    void aCallInsideAnAttributeValueIsNeverTakenForTheNextOne() {
        String forged = "\u0003^\u0009\u0000DELETE FROM x";
        assertNextCallFound(attributes(clientIdentifier(forged.length()), forged));
        assertNextCallFound(attributes(clientIdentifier(forged.length()), (char) forged.length() + forged));
        // ends the way a call begins: with its length byte in front, reading it as bare would stop there
        assertNextCallFound(attributes(clientIdentifier(5), "\u0005abcd\u0003"));
        // begins with its own length, sent bare
        assertNextCallFound(attributes(clientIdentifier(5), "\u0005abcd"));
    }

    @Test
    void emptyAttributeValuesWithAndWithoutALengthByte() {
        assertNextCallFound(attributes(clientIdentifier(0), ""));
        assertNextCallFound(attributes(clientIdentifier(0), "\u0000"));
    }

    @Test
    void aTagFollowedByAZeroByteStartsNoMessage() {
        byte[] rest = HexFormat.of().parseHex((clientIdentifier(4) + " 666f7572 0300").replace(" ", ""));
        assertThrows(RuntimeException.class, () -> RequestLoop.endToEndAttributesEnd(rest));
    }

    @Test
    void attributesThatDoNotAddUpAreRefused() {
        assertThrows(RuntimeException.class,
                () -> RequestLoop.endToEndAttributesEnd(attributes(clientIdentifier(9), "four")));
        assertThrows(RuntimeException.class,
                () -> RequestLoop.endToEndAttributesEnd(attributes(clientIdentifier(254), "x".repeat(254))));
        assertThrows(RuntimeException.class, () -> RequestLoop.endToEndAttributesEnd(new byte[] {0, 0}));
    }
}
