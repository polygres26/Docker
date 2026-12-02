package com.sayonora.warp.orawire.session;

import com.sayonora.warp.orawire.ttc.TtcConstants;
import com.sayonora.warp.orawire.ttc.TtcReader;
import java.util.Arrays;

/**
 * Where a piggyback's body ends, found by reading it. A body that is searched for the next message instead can be taken
 * for one: its bytes are cursor ids and values of the application's choosing.
 */
final class PiggybackBody {

    private static final int ATTRIBUTES = 9;
    private static final int NO_VALUE = -1;
    /** The fifth attribute is the ECID's sequence number: its integer is that number, and no value follows for it. */
    private static final int SEQUENCE_NUMBER = 4;

    private PiggybackBody() {
    }

    /**
     * True at the end of the packet, or at a tag a message starts with, whatever the call. Only for a position reached
     * by reading a body exactly: anywhere else such bytes are as likely part of a body.
     */
    static boolean messageStartsAt(byte[] data, int i) {
        // The byte after the tag is the function code, never zero.
        return i == data.length || i < data.length - 1 && data[i + 1] != 0
                && (data[i] == TtcConstants.MSG_TYPE_FUNCTION || data[i] == TtcConstants.MSG_TYPE_PIGGYBACK);
    }

    /**
     * Where the message after a set-end-to-end-attributes piggyback starts, or -1 if the body is not of this shape: two
     * pointer bytes and a UB4 of flags; a pointer byte and a UB4 for each of client identifier, module, action, ECID,
     * ECID sequence number, client info, two attributes ojdbc leaves empty, and database operation; then the string
     * values in that order, bare from ojdbc, or each behind its length byte.
     *
     * @param rest the piggyback after its function code, sequence number and UB8
     */
    static int endToEndAttributesEnd(byte[] rest) {
        try {
            TtcReader t = new TtcReader(rest);
            if (t.readUint8() > 1 || t.readUint8() > 1) {
                return -1;
            }
            t.readUb4(); // which attributes changed
            int[] lengths = new int[ATTRIBUTES];
            Arrays.fill(lengths, NO_VALUE);
            for (int i = 0; i < ATTRIBUTES; i++) {
                int pointer = t.readUint8();
                long n = t.readUb4();
                if (pointer > 1) {
                    return -1;
                }
                if (i != SEQUENCE_NUMBER) {
                    // From 254 on a length byte means something else, and no attribute is anywhere near it.
                    if (n < 0 || n > (pointer == 0 ? 0 : TtcConstants.TNS_LONG_LENGTH_INDICATOR - 1)) {
                        return -1;
                    }
                    if (pointer == 1) {
                        lengths[i] = (int) n;
                    }
                }
            }
            // With length bytes first: read as bare values, such a body would end inside its last value.
            int end = afterValues(rest, t.position(), lengths, true);
            return end >= 0 ? end : afterValues(rest, t.position(), lengths, false);
        } catch (ArrayIndexOutOfBoundsException truncated) {
            return -1;
        }
    }

    /** @return where the next message starts if the values are laid out this way, else -1 */
    private static int afterValues(byte[] rest, int at, int[] lengths, boolean lengthBytes) {
        for (int length : lengths) {
            if (length == NO_VALUE) {
                continue;
            }
            if (length == 0) {
                // An empty value may come with its length byte or without; no message starts with a zero.
                if (lengthBytes && at < rest.length && rest[at] == 0) {
                    at++;
                }
                continue;
            }
            if (lengthBytes) {
                if (at >= rest.length || (rest[at] & 0xFF) != length) {
                    return -1;
                }
                at++;
            }
            at += length;
        }
        return at <= rest.length && messageStartsAt(rest, at) ? at : -1;
    }
}
