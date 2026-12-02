package com.sayonora.warp.orawire.session;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

/** Where the call after a set-end-to-end-attributes piggyback starts. Captured bytes are from ojdbc 23.8. */
class EndToEndAttributesBoundaryTest {

    private static byte[] hex(String s) {
        return HexFormat.of().parseHex(s.replace(" ", ""));
    }

    /** What skipPiggyback hands over: the payload without tag, function code (0x87), sequence number and UB8. */
    private static byte[] afterPreamble(String payloadHex) {
        byte[] p = hex(payloadHex);
        return Arrays.copyOfRange(p, 4, p.length);
    }

    private static void assertCallAt(byte[] rest, int functionCode) {
        int b = RequestLoop.endToEndAttributesBoundary(rest);
        assertEquals(0x03, rest[b] & 0xFF);
        assertEquals(functionCode, rest[b + 1] & 0xFF);
    }

    @Test
    void aReexecuteAfterAClientIdentifierIsFound() {
        byte[] rest = afterPreamble("11870400 0000 0141 010105 00000000000000000000000000000000 6369642d31"
                + "034e05000101010a0160000702c103");
        assertEquals(28, RequestLoop.endToEndAttributesBoundary(rest));
        assertCallAt(rest, 0x4e);
    }

    @Test
    void aCallNoScanKnowsIsFound() {
        // Ping (0x93)
        byte[] rest = afterPreamble("11870300 0000 0141 010103 000000000000 000204e1 0000000000000000 616263"
                + "03930400");
        assertCallAt(rest, 0x93);
    }

    @Test
    void everyAttributeAtOnceIsReadIncludingTheEcid() {
        // six values of six bytes, and the sequence number 7, which has no value; then Execute
        String header = "0000 020379 010106 010106 010106 010106 000107 010106 0000 0000 010106";
        String values = "762d4e544944 762d44554c45 762d54494f4e 762d45434944 762d494e464f 762d44424f50";
        byte[] bare = hex(header + values + "035e0400");
        assertEquals(bare.length - 4, RequestLoop.endToEndAttributesBoundary(bare));

        byte[] withLengthBytes = hex(header + values.replace("762d", "06762d") + "035e0400");
        assertEquals(withLengthBytes.length - 4, RequestLoop.endToEndAttributesBoundary(withLengthBytes));
    }

    @Test
    void bytesInAValueThatSpellACallAreNotOne() {
        // client identifier 61 03 0f 01 00 ("a", Rollback ...), then a re-execute for DML (0x04)
        byte[] rest = hex("0000 0141 010105 00000000000000000000000000000000 61030f0100 03040500");
        assertEquals(rest.length - 4, RequestLoop.endToEndAttributesBoundary(rest));
    }

    @Test
    void aValueStartingWithItsOwnLengthIsNotTakenForALengthByte() {
        byte[] rest = hex("0000 0158 0000 010130 0100 000000000000000000000000 " + "30".repeat(48) + "034e0500");
        assertEquals(rest.length - 4, RequestLoop.endToEndAttributesBoundary(rest));
    }

    @Test
    void aStandalonePiggybackEndsWithThePacket() {
        byte[] rest = hex("0000 0141 010103 00000000000000000000000000000000 616263");
        assertEquals(rest.length, RequestLoop.endToEndAttributesBoundary(rest));
    }

    @Test
    void anotherPiggybackMayFollow() {
        byte[] rest = hex("0000 0141 010103 00000000000000000000000000000000 616263 11bf0400");
        assertEquals(rest.length - 4, RequestLoop.endToEndAttributesBoundary(rest));
    }

    @Test
    void aShapeTheExactParseDoesNotModelStillFallsBackToTheScan() {
        byte[] rest = hex("feffffffffff 030e1900");
        assertEquals(6, RequestLoop.endToEndAttributesBoundary(rest));
    }

    @Test
    void aTruncatedBodyHasNoBoundary() {
        assertEquals(-1, RequestLoop.endToEndAttributesBoundary(hex("0000 0141 010140 0000 616263")));
        assertEquals(-1, RequestLoop.endToEndAttributesBoundary(hex("0000")));
    }
}
