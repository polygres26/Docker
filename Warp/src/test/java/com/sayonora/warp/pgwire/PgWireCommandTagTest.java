package com.sayonora.warp.pgwire;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class PgWireCommandTagTest {

    @Test
    void finishingAPreparedTransactionIsTaggedAsSuchPastComments() {
        assertEquals("COMMIT PREPARED", PgWireSessionHandler.commandTag("COMMIT PREPARED 'a'", 0));
        assertEquals("COMMIT PREPARED", PgWireSessionHandler.commandTag("/* app */ commit prepared 'a'", 0));
        assertEquals("ROLLBACK PREPARED", PgWireSessionHandler.commandTag("-- app\nROLLBACK /* b */ PREPARED 'a'", 0));
        assertEquals("COMMIT", PgWireSessionHandler.commandTag("/* prepared */ COMMIT", 0));
    }
}
