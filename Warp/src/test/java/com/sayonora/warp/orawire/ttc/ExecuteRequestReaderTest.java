package com.sayonora.warp.orawire.ttc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/**
 * Regression coverage for the SQL text of an Execute request, the field real Oracle clients frame differently. It began with two
 * opposite-direction bugs found live against two genuine Oracle clients:
 *
 * <ul>
 *   <li>A real SQLcl client sends NO redundant length-prefix byte before SQL text. The original
 *       reader ({@code TtcReader#readRawOrLengthPrefixedBytes}) guessed one was present whenever
 *       the *next* byte's value equaled the already-known {@code sqlLength} -- for a 67-byte
 *       {@code "CREATE TABLE ..."} statement, {@code 'C'} (67) coincidentally collided with the
 *       length itself, the guess fired wrongly, and the real leading {@code 'C'} got skipped,
 *       corrupting the text and misaligning every field parsed after it.
 *   <li>A real {@code python-oracledb} (thin-mode) client DOES send a genuine redundant
 *       length-prefix byte before SQL text -- confirmed live via byte-level tracing: the byte
 *       immediately before a real {@code "SELECT ..."} statement was {@code 0x26}, exactly
 *       {@code sqlLength}, a real echo of the length just parsed, not a first-character
 *       coincidence. The first fix for the SQLcl bug above (readRawBytes, no skip, ever) broke
 *       this client instead -- the marker byte got read as the SQL text's own first byte.
 * </ul>
 *
 * <p>Neither client's own identity is available to key off here, and using one would be the
 * wrong signal anyway -- Oracle's wire protocol is opcode/content-driven, not client-driven.
 * {@link ExecuteRequestReader#read} tells the framings apart from the bytes: the first byte, and when
 * that equals the statement's length, the byte just past where bare text would end. Longer
 * python-oracledb statements arrive in chunks, a third framing. The text itself is not consulted:
 * choosing by whether it started like SQL misread a length byte that passes for white space.
 */
class ExecuteRequestReaderTest {

    /** How a client puts the SQL text on the wire; all three captured live (ojdbc11 23.8, python-oracledb 4.0.2 thin mode). */
    private enum Framing {
        /** ojdbc: the text and nothing else, whatever its length. */
        BARE,
        /** python-oracledb up to {@value #LAST_SHORT_LENGTH} bytes: one byte repeating the length, then the text. */
        LENGTH_BYTE,
        /** python-oracledb beyond that: 0xFE, then (length, bytes) chunks of at most 32767 bytes, then a zero length. */
        CHUNKED
    }

    private static final int LAST_SHORT_LENGTH = 252;
    private static final int PYTHON_CHUNK_SIZE = 32767;

    private static byte[] buildExecuteRequestPayload(String sql, boolean redundantLengthPrefix) {
        return buildExecuteRequestPayload(sql, redundantLengthPrefix ? Framing.LENGTH_BYTE : Framing.BARE);
    }

    private static byte[] buildPythonOracledbPayload(String sql) {
        return buildExecuteRequestPayload(sql, utf8(sql).length > LAST_SHORT_LENGTH ? Framing.CHUNKED : Framing.LENGTH_BYTE);
    }

    private static byte[] utf8(String s) {
        return s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    /** Builds a minimal, valid Execute-request payload (matching {@link ExecuteRequestReader#read}'s
     * exact field order) around one SQL statement -- no binds, no defines, a fresh parse. */
    private static byte[] buildExecuteRequestPayload(String sql, Framing framing) {
        TtcWriter w = new TtcWriter();
        byte[] sqlBytes = utf8(sql);

        w.writeUb4(0);                 // options
        w.writeUb4(0);                 // cursorId
        w.writeUint8(1);               // sqlPointer (non-zero -> freshParse)
        w.writeUb4(sqlBytes.length);   // sqlLength

        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUint8(0);
        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUb4(0);                 // numIters
        w.writeUb4(0);

        w.writeUint8(0);               // bindsPointer
        w.writeUb4(0);                 // numParams

        for (int i = 0; i < 5; i++) w.writeUint8(0);

        w.writeUint8(0);               // definesPointer
        w.writeUb4(0);                 // numDefines

        w.writeUb4(0);
        w.writeUint8(0);
        w.writeUint8(0);
        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUb4(0);

        w.writeUint8(0);
        w.writeUb4(0);

        w.writeUint8(0);

        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUint8(0);

        w.writeUint8(0);
        w.writeUb4(0);

        switch (framing) {
            case BARE -> w.writeRaw(sqlBytes);
            case LENGTH_BYTE -> {
                w.writeUint8(sqlBytes.length);
                w.writeRaw(sqlBytes);
            }
            case CHUNKED -> {
                w.writeUint8(TtcConstants.TNS_LONG_LENGTH_INDICATOR);
                for (int from = 0; from < sqlBytes.length; from += PYTHON_CHUNK_SIZE) {
                    byte[] chunk = java.util.Arrays.copyOfRange(sqlBytes, from, Math.min(sqlBytes.length, from + PYTHON_CHUNK_SIZE));
                    w.writeUb4(chunk.length);
                    w.writeRaw(chunk);
                }
                w.writeUb4(0);
            }
        }

        // the 13 integers that follow the text, as both real clients send them for a first execute
        w.writeUb4(1);
        w.writeUb4(1);
        for (int i = 0; i < 7; i++) w.writeUb4(0);
        w.writeUb4(0x8000);
        for (int i = 0; i < 3; i++) w.writeUb4(0);

        return w.toByteArray();
    }

    @Test
    void sqlTextIsReadCorrectlyWhenItsByteLengthCollidesWithItsOwnFirstCharacter() {
        // Real SQLcl shape: no redundant length-prefix byte. "CREATE TABLE sqlcl_demo4 (id NUMBER
        // PRIMARY KEY, name VARCHAR2(50))" is 69 bytes and starts with 'C' (67), same shape as the
        // real statement that triggered this live. Use a statement engineered to hit the exact
        // collision: length == first char's ASCII value -- proves the fix doesn't fall back to
        // "always skip" the way the pre-regression code did.
        String sql = buildCollidingStatement();
        TtcReader r = new TtcReader(buildExecuteRequestPayload(sql, false));

        ExecuteRequest request = ExecuteRequestReader.read(r);

        assertEquals(sql, request.sqlText,
                "SQL text must round-trip exactly even when its length collides with its own first character's ASCII value");
    }

    @Test
    void sqlTextIsReadCorrectlyWhenNoCollisionOccurs() {
        String sql = "SELECT 1 FROM dual";
        TtcReader r = new TtcReader(buildExecuteRequestPayload(sql, false));

        ExecuteRequest request = ExecuteRequestReader.read(r);

        assertEquals(sql, request.sqlText);
    }

    @Test
    void sqlTextIsReadCorrectlyWithARealRedundantLengthPrefixByte() {
        // Real python-oracledb (thin-mode) shape, confirmed live via byte-level tracing: a genuine
        // redundant length-prefix byte DOES precede the SQL text -- reading it as the SQL text's
        // own first byte (the pre-existing regression this test guards against) corrupts every
        // statement from this client, not just a rare collision.
        String sql = "SELECT val FROM rtt_bench WHERE id = 1";
        TtcReader r = new TtcReader(buildExecuteRequestPayload(sql, true));

        ExecuteRequest request = ExecuteRequestReader.read(r);

        assertEquals(sql, request.sqlText,
                "SQL text must round-trip exactly when a real redundant length-prefix byte precedes it");
    }

    /** A statement that begins with a comment does not begin with a keyword, which used to defeat the choice between the two read windows:
     * python-oracledb's came out shifted by its length byte, the rest of the message was misaligned, and the client hung. */
    @Test
    void aCommentedStatementWithARedundantLengthPrefixByteIsReadCorrectly() {
        for (String sql : java.util.List.of(
                "/* app */ UPDATE t SET name = 'u' WHERE id <= 3",
                "/* app */ DELETE FROM t\nWHERE id = 10",
                "-- app\nDELETE FROM t WHERE id = 10",
                "  /* a */\n-- b\n/* c */ INSERT INTO t (id) VALUES (1)",
                "/* delete t */ SELECT 1 FROM dual",
                ofLength(45, "-- app\nDELETE FROM t WHERE id = 1"),
                ofLength(47, "/* app */ DELETE FROM t WHERE id = 1"))) {
            ExecuteRequest request = ExecuteRequestReader.read(new TtcReader(buildExecuteRequestPayload(sql, true)));

            assertEquals(sql, request.sqlText);
        }
    }

    /** Same statements from a client that sends no length byte, including the lengths that equal the statement's own first character
     * ('-' is 45, '/' is 47, a space 32, a newline 10), where that first character looks like a length byte. */
    @Test
    void aCommentedStatementWithoutARedundantLengthPrefixByteIsReadCorrectly() {
        for (String sql : java.util.List.of(
                "/* app */ UPDATE t SET name = 'u' WHERE id <= 3",
                "-- app\nDELETE FROM t WHERE id = 10",
                ofLength(45, "-- app\nDELETE FROM t WHERE id = 1"),
                ofLength(45, "---\n-- app\nDELETE FROM t WHERE id = 1"),
                ofLength(47, "/* app */ DELETE FROM t WHERE id = 1"),
                ofLength(32, " /**/DELETE FROM t"),
                ofLength(10, "\nCOMMIT"))) {
            ExecuteRequest request = ExecuteRequestReader.read(new TtcReader(buildExecuteRequestPayload(sql, false)));

            assertEquals(sql, request.sqlText);
        }
    }

    /** {@code sql} padded with trailing digits to exactly {@code length} bytes. */
    private static String ofLength(int length, String sql) {
        assertTrue(sql.length() <= length, "fixture is already longer than " + length);
        return sql + "0".repeat(length - sql.length());
    }

    /** Builds a "CREATE TABLE ..." statement padded to exactly 67 bytes -- 'C' is ASCII 67, the
     * exact collision that broke this live. */
    private static String buildCollidingStatement() {
        String prefix = "CREATE TABLE t (id NUMBER PRIMARY KEY, name VARCHAR2";
        StringBuilder sql = new StringBuilder(prefix);
        while (sql.length() < 63) {
            sql.append('x');
        }
        sql.append("(1))");
        String result = sql.toString();
        assertEquals('C', result.charAt(0));
        assertEquals((int) 'C', result.getBytes(java.nio.charset.StandardCharsets.UTF_8).length,
                "test fixture must actually hit the collision (length == first char's ASCII value) to be meaningful");
        return result;
    }

    /** An Execute request captured live, from its function-call header on; the reader is handed what {@code RequestLoop} hands it. */
    private static TtcReader captured(String hex) {
        TtcReader r = new TtcReader(java.util.HexFormat.of().parseHex(hex));
        r.skip(4); // message type, function code, sequence number, token
        return r;
    }

    private static ExecuteRequest readWholeMessage(TtcReader r) {
        ExecuteRequest request = ExecuteRequestReader.read(r);
        assertFalse(r.hasRemaining(), "bytes left unread: the reader is out of step with the message");
        return request;
    }

    /** 32 bytes, so the length byte in front of the text is a space: it was read as leading white space and the client hung. */
    @Test
    void aCapturedPythonOracledbStatementWhoseLengthByteIsASpaceIsReadExactly() {
        ExecuteRequest request = readWholeMessage(captured(
                "035e03000280210001012001010d0000000101047fffffff0000000000000000000000010000000000000000000000000000"
                + "002044454c4554452046524f4d206c635f7079205748455245206964203d2031303001010101000000000000000280000000"
                + "00"));

        assertEquals("DELETE FROM lc_py WHERE id = 100", request.sqlText);
    }

    @Test
    void aCapturedPythonOracledbStatementWhoseLengthByteIsASpaceKeepsItsBindValue() {
        ExecuteRequest request = readWholeMessage(captured(
                "035e03000280290001012001010d0000000101047fffffff0101010000000000000000000100000000000000000000000000"
                + "00002044454c4554452046524f4d206c635f7079205748455245206964203d203a3130010101010000000000000002800000"
                + "000002010000011600000000000000000702c202"));

        assertEquals("DELETE FROM lc_py WHERE id = :10", request.sqlText);
        assertEquals(1, request.bindParams.size());
        assertEquals(100L, request.bindParams.get(0).value);
    }

    /** From 253 bytes on python-oracledb sends the text in chunks. */
    @Test
    void aCapturedPythonOracledbStatementSentInChunksIsReadExactly() {
        String head = "UPDATE lc_py SET name = '";
        String tail = "' WHERE id = 1";
        String sql = head + "x".repeat(253 - head.length() - tail.length()) + tail;
        ExecuteRequest request = readWholeMessage(captured(
                "035e0300028021000101fd01010d0000000101047fffffff0000000000000000000000010000000000000000000000000000"
                + "00fe01fd" + java.util.HexFormat.of().formatHex(utf8(sql)) + "00"
                + "0101010100000000000000028000000000"));

        assertEquals(sql, request.sqlText);
    }

    @Test
    void aCapturedPythonOracledbNonAsciiStatementIsReadExactly() {
        ExecuteRequest request = readWholeMessage(captured(
                "035e03000280610001012401010d0000000102047fffffff0000000000000000000000010000000000000000000000000000"
                + "002453454c454354202768c3a96c6c6f2077c3b6726c6420e282ac272046524f4d206475616c010100000000000001010002"
                + "8000000000"));

        assertEquals("SELECT 'h\u00e9llo w\u00f6rld \u20ac' FROM dual", request.sqlText);
        assertTrue(request.isQuery());
    }

    /** ojdbc sends no length byte; here the text's own first character, a space, equals its length of 32. */
    @Test
    void aCapturedOjdbcStatementWhoseFirstCharacterEqualsItsLengthIsReadExactly() {
        ExecuteRequest request = readWholeMessage(captured(
                "035e03000281210001012001010d00000000047fffffff000000000000000000000001000000000001010101000000000000"
                + "002044454c4554452046524f4d206c635f6a64205748455245206964203d203130010101010000000000000002c000000000"));

        assertEquals(" DELETE FROM lc_jd WHERE id = 10", request.sqlText);
    }

    /** Every length up to well past both framing boundaries, then some large ones (the last two take more than one chunk). */
    private static java.util.stream.IntStream lengths() {
        return java.util.stream.IntStream.concat(java.util.stream.IntStream.rangeClosed(1, 1200),
                java.util.stream.IntStream.of(4000, 7000, 32767, 32768, 70000));
    }

    @Test
    void everyStatementLengthFromPythonOracledbIsReadExactly() {
        lengths().forEach(n -> assertRoundTrip(asciiStatement(n), true));
    }

    @Test
    void everyStatementLengthFromOjdbcIsReadExactly() {
        lengths().forEach(n -> assertRoundTrip(asciiStatement(n), false));
    }

    /** The length on the wire counts bytes, and a chunk boundary may fall inside a character. */
    @Test
    void nonAsciiStatementsOfEveryLengthAreReadExactly() {
        lengths().filter(n -> n >= 8).forEach(n -> {
            assertRoundTrip(nonAsciiStatement(n), true);
            assertRoundTrip(nonAsciiStatement(n), false);
        });
        String splitCharacter = "SELECT '" + "a".repeat(PYTHON_CHUNK_SIZE - 9) + "\u20ac' FROM dual";
        assertRoundTrip(splitCharacter, true);
    }

    /** The choice of framing must not rest on the text beginning with a known word: an ojdbc statement that opens with a parenthesis
     * was read one byte out, and python-oracledb hung on anything the word list did not name. */
    @Test
    void statementsThatDoNotBeginWithAKnownWordAreReadExactly() {
        for (String sql : java.util.List.of(
                "(SELECT 1 FROM dual) UNION (SELECT 2 FROM dual)",
                "PURGE RECYCLEBIN",
                "FLASHBACK TABLE t TO BEFORE DROP",
                "<<outer>> BEGIN NULL; END;",
                "\t\r\n SELECT 1 FROM dual\n")) {
            assertRoundTrip(sql, true);
            assertRoundTrip(sql, false);
        }
    }

    /** Text that begins with the very character whose code is its length, for every character a statement can plausibly start with. */
    @Test
    void anOjdbcStatementBeginningWithTheCharacterOfItsOwnLengthIsNotMistakenForALengthByte() {
        java.util.stream.IntStream.concat(java.util.stream.IntStream.rangeClosed(9, 13), java.util.stream.IntStream.range(32, 127))
                .forEach(n -> assertRoundTrip((char) n + asciiStatement(n - 1), false));
    }

    /** A chunked text that does not add up to the declared length is refused, so the caller sees a parse failure. */
    @Test
    void aChunkedTextThatDoesNotMatchTheDeclaredLengthIsRefused() {
        for (int declared : new int[] {299, 301}) {
            byte[] payload = buildExecuteRequestPayload(asciiStatement(300), Framing.CHUNKED);
            assertEquals(300 & 0xFF, payload[5] & 0xFF, "fixture: the declared length's low byte");
            payload[5] = (byte) declared;

            assertThrows(UnsupportedOperationException.class, () -> ExecuteRequestReader.read(new TtcReader(payload)),
                    "declared " + declared);
        }
    }

    /** A chunk length read from the wrong place must not be taken as a size to allocate. */
    @Test
    void anImpossibleChunkLengthIsRefused() {
        byte[] payload = buildExecuteRequestPayload(asciiStatement(300), Framing.CHUNKED);
        int indicator = 0;
        while ((payload[indicator] & 0xFF) != TtcConstants.TNS_LONG_LENGTH_INDICATOR) {
            indicator++;
        }
        byte[] corrupt = java.util.Arrays.copyOf(payload, indicator + 6);
        corrupt[indicator + 1] = 4;
        java.util.Arrays.fill(corrupt, indicator + 2, indicator + 6, (byte) 0xFF);

        assertThrows(UnsupportedOperationException.class, () -> ExecuteRequestReader.read(new TtcReader(corrupt)));
    }

    /** What the reader sees of a statement too large for one network packet: only its beginning. */
    @Test
    void aChunkedTextCutOffByTheEndOfThePacketSaysSo() {
        byte[] whole = buildExecuteRequestPayload(asciiStatement(9000), Framing.CHUNKED);
        byte[] firstPacket = java.util.Arrays.copyOf(whole, 8182);

        UnsupportedOperationException refused = assertThrows(UnsupportedOperationException.class,
                () -> ExecuteRequestReader.read(new TtcReader(firstPacket)));

        assertTrue(refused.getMessage().contains("network packet"), refused.getMessage());
    }

    private static void assertRoundTrip(String sql, boolean pythonOracledb) {
        String label = (pythonOracledb ? "python-oracledb" : "ojdbc") + ", " + utf8(sql).length + " bytes";
        TtcReader r = new TtcReader(pythonOracledb ? buildPythonOracledbPayload(sql) : buildExecuteRequestPayload(sql, Framing.BARE));

        ExecuteRequest request = ExecuteRequestReader.read(r);

        assertEquals(sql, request.sqlText, label);
        assertFalse(r.hasRemaining(), "bytes left unread, " + label);
    }

    /** A statement of exactly {@code length} bytes (cut short when {@code length} is too small for a whole one). */
    private static String asciiStatement(int length) {
        String head = "DELETE FROM lc_py WHERE name = '";
        return length <= head.length() ? head.substring(0, length) : head + "x".repeat(length - head.length() - 1) + "'";
    }

    /** As {@link #asciiStatement}, filled with two- and three-byte characters. */
    private static String nonAsciiStatement(int length) {
        StringBuilder sql = new StringBuilder("SELECT '");
        int bytes = sql.length();
        while (bytes + 5 <= length) {
            sql.append("\u00e9\u20ac");
            bytes += 5;
        }
        return sql.append("x".repeat(length - bytes)).toString();
    }

    @Test
    void aLowerCaseStatementInARealSqlPlus23aiExecuteIsFoundByTheScanningFallback() {
        // The Execute request a real SQL*Plus 23ai sends for "select 1 from dual" (captured live through a byte relay). Its layout is not the
        // one read() expects, so the scanning fallback has to find the statement, and the statement is lower case as typed
        byte[] payload = java.util.HexFormat.of().parseHex("0000035e1200007b0500000b000000000000006180000000000000feffffffffffffff1200000000000000feffffffffffffff0d00000000000000fefffffffffffffffeffffffffffffff00000000010000000000000000000000000000000000000000000000000000000000000000000000feffffffffffffff0000000000000000fefffffffffffffffeffffffffffffffc8e5b021000000000000000000000000fefffffffffffffffeffffffffffffff0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001273656c65637420312066726f6d206475616c01000000000000000000000000000000000000000000000000000000010000000000000000800000000000000000000000000000");

        ExecuteRequest request = ExecuteRequestReader.readByScanningForSql(payload);

        assertEquals("select 1 from dual", request.sqlText);
        assertTrue(request.isQuery());
    }
}
