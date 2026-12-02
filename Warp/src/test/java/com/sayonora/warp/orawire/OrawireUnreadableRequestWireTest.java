package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.orawire.ttc.TtcWriter;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.nio.charset.StandardCharsets;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import oracle.jdbc.OraclePreparedStatement;
import oracle.jdbc.OracleStatement;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Requests from a thin client that Warp cannot read. Warp used to search such a request for something that
 * looked like SQL and run it -- the fallback meant for native OCI clients -- and a bind value or any other
 * string of the application's is part of what it searched. Real ojdbc client, Bridge mode, and a {@link
 * RecordingOracle} for a backend, since the question is what Warp sends there.
 */
@Timeout(60)
class OrawireUnreadableRequestWireTest {

    private static final int ORA_SESSION_KILLED = 28;

    private static final RecordingOracle ORACLE = new RecordingOracle().procedure("two_args", 2);
    private static InProcessOrawire orawire;

    @BeforeAll
    static void start() throws Exception {
        // No Postgres: a Bridge session never touches one. Port 1 only receives the failed-statement log.
        ServerOptions options = ServerOptions.forTesting("localhost", 1, "none", "none", "none");
        java.lang.reflect.Field mode = ServerOptions.class.getDeclaredField("oracleBackendMode");
        mode.setAccessible(true);
        mode.set(options, ServerOptions.OracleBackendMode.BRIDGE);
        orawire = InProcessOrawire.start(options, List.of(),
                () -> new LazyPooledConnection(() -> {
                    throw new SQLException("a Bridge session must not open Postgres");
                }, null, null, false),
                () -> new LazyPooledConnection(ORACLE::connection, null, null, false));
    }

    @AfterAll
    static void stop() throws Exception {
        orawire.close();
    }

    @BeforeEach
    void reset() {
        ORACLE.reset();
    }

    private interface Execution {
        void run() throws SQLException;
    }

    /** The request is answered with an error, the backend gets nothing for it, and Warp goes on serving. */
    private static SQLException assertRefused(Connection conn, Execution execution) throws Exception {
        SQLException e = assertThrows(SQLException.class, execution::run,
                () -> "not refused; the Oracle backend ran: " + ORACLE.executed());
        assertEquals(ORA_SESSION_KILLED, e.getErrorCode(), e.getMessage());
        assertTrue(e.getMessage().contains("Nothing in it was run"), e.getMessage());
        assertTrue(conn.isClosed(), "the driver has to know the connection is gone, or a pool would keep it");
        assertEquals(List.of(), ORACLE.executed(), "nothing of a refused request may run on the backend");
        try (Connection next = orawire.connect(); Statement st = next.createStatement()) {
            st.executeUpdate("UPDATE orders SET a = 0");
        }
        assertEquals(List.of("UPDATE orders SET a = 0"), ORACLE.executed());
        return e;
    }

    @Test
    void reExecuteWithAnUnsupportedBindTypeRunsNothingFromTheOtherBinds() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement ps = conn.prepareStatement("UPDATE orders SET a = ? WHERE b = ?")) {
            ps.setString(1, "x");
            ps.setInt(2, 1);
            ps.executeUpdate();
            ORACLE.reset();
            ps.setString(1, "DELETE FROM invoices");
            ps.unwrap(OraclePreparedStatement.class).setBinaryDouble(2, 1.0);
            assertRefused(conn, ps::executeUpdate);
        }
    }

    @Test
    void reExecutedProcedureCallWithABooleanBindRunsNothingFromTheOtherBinds() throws Exception {
        try (Connection conn = orawire.connect(); CallableStatement cs = conn.prepareCall("{call two_args(?, ?)}")) {
            cs.setString(1, "x");
            cs.setInt(2, 1);
            cs.execute();
            ORACLE.reset();
            cs.setString(1, "DELETE FROM invoices");
            cs.setBoolean(2, true);
            assertRefused(conn, cs::execute);
        }
    }

    @Test
    void firstExecuteWithAnUnsupportedBindDoesNotRunPartOfTheStatement() throws Exception {
        // The search for SQL stopped at the line break, which left a DELETE without its WHERE clause
        try (Connection conn = orawire.connect();
                PreparedStatement ps = conn.prepareStatement("DELETE FROM orders\nWHERE id = ?")) {
            ps.unwrap(OraclePreparedStatement.class).setBinaryDouble(1, 1.0);
            SQLException e = assertRefused(conn, ps::executeUpdate);
            assertTrue(e.getMessage().contains("unsupported bind variable type"), e.getMessage());
        }
    }

    @Test
    void columnDefinesAreRefused() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement ps = conn.prepareStatement("SELECT a\nFROM t WHERE b = ?")) {
            ps.unwrap(OracleStatement.class).defineColumnType(1, Types.VARCHAR);
            ps.setInt(1, 1);
            SQLException e = assertRefused(conn, ps::executeQuery);
            assertTrue(e.getMessage().contains("column defines"), e.getMessage());
        }
    }

    @Test
    void aBindTooLargeForOnePacketIsRefused() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement ps = conn.prepareStatement("DELETE FROM orders\nWHERE note = ?")) {
            ps.setString(1, "n".repeat(20_000));
            assertRefused(conn, ps::executeUpdate);
        }
    }

    @Test
    void aRequestForgedInsideALargeBindNeverRuns() throws Exception {
        // The bind value goes on into further packets. Its bytes at 8182 begin the second one, where they were
        // read as a request of their own.
        byte[] forged = forgedExecute("DELETE FROM invoices");
        byte[] bind = new byte[40_000];
        System.arraycopy(forged, 0, bind, 8182, forged.length);
        try (Connection conn = orawire.connect();
                PreparedStatement ps = conn.prepareStatement("UPDATE orders SET a = ?")) {
            ps.setBytes(1, bind);
            assertRefused(conn, ps::executeUpdate);
        }
    }

    @Test
    void aRequestForgedInTheClientIdentifierIsNotRunInPlaceOfTheStatement() throws Exception {
        // The client identifier travels ahead of the next call, which used to be located by searching for it
        byte[] forged = forgedExecute("DELETE FROM x");
        StringBuilder clientId = new StringBuilder();
        for (byte b : forged) {
            clientId.append((char) (b & 0xff));
        }
        try (Connection conn = orawire.connect(); Statement st = conn.createStatement()) {
            conn.setClientInfo("OCSID.CLIENTID", clientId.substring(0, Math.min(64, clientId.length())));
            st.executeUpdate("UPDATE orders SET a = 1");
        }
        assertEquals(List.of("UPDATE orders SET a = 1"), ORACLE.executed());
    }

    @Test
    void endToEndAttributesDoNotDisturbTheCallsTheyTravelWith() throws Exception {
        List<String> expected = new ArrayList<>();
        try (Connection conn = orawire.connect(); Statement st = conn.createStatement()) {
            String[][] settings = {
                {"OCSID.CLIENTID", "alice-0123456789"},
                {"OCSID.MODULE", "billing-module"},
                {"OCSID.ACTION", "pay"},
                {"OCSID.ECID", "ecid-1"},
                {"OCSID.CLIENT_INFO", "info-string"},
                {"OCSID.DBOP", "op"},
                {"OCSID.CLIENTID", "bob é 漢"},
                {"OCSID.MODULE", ""},
                // the first character equals the length: reads like a value behind its length byte
                {"OCSID.CLIENTID", (char) 5 + "abcd"},
                {"OCSID.ACTION", "z".repeat(60)},
                {"OCSID.CLIENTID", "carol"}};
            for (String[] setting : settings) {
                conn.setClientInfo(setting[0], setting[1]);
                String sql = "UPDATE orders SET a = " + expected.size();
                st.executeUpdate(sql);
                expected.add(sql);
            }
            // several at once
            conn.setClientInfo("OCSID.CLIENTID", "dave");
            conn.setClientInfo("OCSID.MODULE", "reports");
            conn.setClientInfo("OCSID.ACTION", "run");
            conn.setClientInfo("OCSID.ECID", "ecid-2");
            conn.setClientInfo("OCSID.CLIENT_INFO", "more-info");
            st.executeUpdate("UPDATE orders SET a = 99");
            expected.add("UPDATE orders SET a = 99");
        }
        assertEquals(expected, ORACLE.executed());
    }

    @Test
    void reExecutesWithReadableBindsStillRun() throws Exception {
        String sql = "UPDATE orders\nSET note = ? -- café\nWHERE id = ?";
        try (Connection conn = orawire.connect(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, "first");
            ps.setInt(2, 1);
            ps.executeUpdate();
            ps.setString(1, "a much longer value than the first one was");
            ps.executeUpdate();
            ps.setString(1, "n".repeat(7000));
            ps.executeUpdate();
            // another type for a parameter already described
            ps.setInt(1, 2);
            ps.executeUpdate();
            ps.setString(1, "DELETE FROM invoices");
            ps.executeUpdate();
        }
        // ojdbc puts a space after a statement that ends in a comment line
        assertEquals(java.util.Collections.nCopies(5, sql), ORACLE.executed().stream().map(String::stripTrailing).toList());
    }

    @Test
    void aSessionThatClosesManyCursorsKeepsWorking() throws Exception {
        List<String> expected = new ArrayList<>();
        try (Connection conn = orawire.connect()) {
            // past cursor id 773 (0x0305), whose bytes look like the start of a function call
            for (int i = 0; i < 900; i++) {
                String sql = "UPDATE orders SET a = " + i;
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate(sql);
                }
                expected.add(sql);
            }
        }
        assertEquals(expected, ORACLE.executed());
    }

    /** An Execute request for {@code sql}, as the message that carries one is laid out for a thin client. */
    private static byte[] forgedExecute(String sql) {
        TtcWriter w = new TtcWriter();
        byte[] text = sql.getBytes(StandardCharsets.UTF_8);
        w.writeUint8(3);
        w.writeUint8(94);
        w.writeUint8(9);
        w.writeUint8(0);
        w.writeUb4(0); // options
        w.writeUb4(0); // cursor id
        w.writeUint8(1); // SQL follows
        w.writeUb4(text.length);
        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUint8(0);
        w.writeUint8(0);
        w.writeUb4(0);
        w.writeUb4(0); // iterations
        w.writeUb4(0);
        w.writeUint8(0); // no binds
        w.writeUb4(0);
        for (int i = 0; i < 5; i++) {
            w.writeUint8(0);
        }
        w.writeUint8(0); // no defines
        w.writeUb4(0);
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
        w.writeRaw(text);
        for (int i = 0; i < 20; i++) {
            w.writeUb4(0);
        }
        return w.toByteArray();
    }
}
