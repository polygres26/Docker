package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import oracle.jdbc.OracleConnection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * orawire keeps the text behind every cursor id it hands out, because a client re-executes a statement by id and bind
 * values alone. What it keeps has to follow the cursors the client really has open, however long the connection lives.
 * Uses a real ojdbc client.
 */
class OrawireOpenCursorsTest {

    private static final int REPEATS = 300;

    @Nested
    @Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    class OnPostgres {

        private static RealPostgres postgres;
        private static InProcessOrawire orawire;

        @BeforeAll
        static void start() throws Exception {
            try {
                postgres = RealPostgres.start();
            } catch (Exception e) {
                assumeTrue(false, "requires a local Postgres or Docker -- skipping: " + e);
            }
            String url = "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database();
            try (Connection setup = DriverManager.getConnection(url, postgres.username(), postgres.password());
                    Statement st = setup.createStatement()) {
                st.execute("CREATE TABLE t (id int PRIMARY KEY, v text)");
                st.execute("CREATE TABLE inserted (id int PRIMARY KEY, v text)");
                st.execute("INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 100) g");
            }
            ServerOptions options = ServerOptions.forTesting(postgres.host(), postgres.port(), postgres.database(),
                    postgres.username(), postgres.password());
            orawire = InProcessOrawire.start(options, List.of(), () -> new LazyPooledConnection(() -> {
                Connection c = DriverManager.getConnection(url, postgres.username(), postgres.password());
                c.setAutoCommit(false);
                return c;
            }, null, null, false), null);
        }

        @AfterAll
        static void stop() throws Exception {
            if (orawire != null) {
                orawire.close();
            }
            if (postgres != null) {
                postgres.close();
            }
        }

        @Test
        void reexecutingOpenStatementsKeepsOneCursorEach() throws Exception {
            try (Connection conn = orawire.connect();
                    PreparedStatement query = conn.prepareStatement("select v from t where id = ?");
                    PreparedStatement dml = conn.prepareStatement("update t set v = ? where id = ?");
                    PreparedStatement noBinds = conn.prepareStatement("select count(*) from t")) {
                for (int i = 0; i < REPEATS; i++) {
                    int id = i % 100 + 1;
                    dml.setString(1, "w" + i);
                    dml.setInt(2, id);
                    assertEquals(1, dml.executeUpdate());
                    query.setInt(1, id);
                    assertEquals("w" + i, first(query));
                    assertEquals("100", first(noBinds));
                }
                assertEquals(3, orawire.openCursors());
            }
        }

        @Test
        void reexecutingWithOtherBindTypesKeepsTheCursor() throws Exception {
            try (Connection conn = orawire.connect();
                    PreparedStatement dml = conn.prepareStatement("update t set v = ? where id = ?")) {
                for (int i = 0; i < 20; i++) {
                    if (i % 2 == 0) {
                        dml.setInt(1, i);
                    } else {
                        dml.setString(1, "s" + i);
                    }
                    dml.setInt(2, 7);
                    assertEquals(1, dml.executeUpdate());
                    assertEquals(i % 2 == 0 ? String.valueOf(i) : "s" + i, valueOf(conn, 7));
                }
                try (Statement st = conn.createStatement()) {
                    st.executeQuery("select 1 from dual").close();
                    st.executeQuery("select 1 from dual").close();
                    assertTrue(orawire.openCursors() <= 3, "open cursors: " + orawire.openCursors());
                }
            }
        }

        @Test
        void closedCursorsAreForgotten() throws Exception {
            try (Connection conn = orawire.connect()) {
                for (int i = 0; i < REPEATS; i++) {
                    try (PreparedStatement ps = conn.prepareStatement("select v from t where id = " + (i % 100 + 1))) {
                        first(ps);
                    }
                    try (Statement st = conn.createStatement()) {
                        st.executeUpdate("update t set v = 'x' where id = " + (i % 100 + 1));
                    }
                }
                valueOf(conn, 1);
                assertTrue(orawire.openCursors() <= 2, "open cursors: " + orawire.openCursors());
            }
        }

        @Test
        void aStatementReusedForNewTextAndAfterErrorsStaysBounded() throws Exception {
            try (Connection conn = orawire.connect(); Statement st = conn.createStatement()) {
                for (int i = 0; i < REPEATS; i++) {
                    st.executeUpdate("update t set v = 'y' where id = " + (i % 100 + 1));
                    assertThrows(SQLException.class, () -> st.executeUpdate("update no_such_table set v = 1"));
                    try (ResultSet rs = st.executeQuery("select id from t where id = " + (i % 100 + 1))) {
                        assertTrue(rs.next());
                        assertEquals(i % 100 + 1, rs.getInt(1));
                    }
                    assertThrows(SQLException.class, () -> st.executeQuery("select no_such_column from t"));
                }
                valueOf(conn, 1);
                assertTrue(orawire.openCursors() <= 3, "open cursors: " + orawire.openCursors());
            }
        }

        @Test
        void aFailedReexecutionLeavesTheStatementUsable() throws Exception {
            try (Connection conn = orawire.connect();
                    PreparedStatement insert = conn.prepareStatement("insert into inserted values (?, 'z')")) {
                for (int i = 0; i < 20; i++) {
                    insert.setInt(1, i);
                    assertEquals(1, insert.executeUpdate());
                    assertEquals(1, assertThrows(SQLException.class, insert::executeUpdate).getErrorCode());
                }
                assertEquals(1, orawire.openCursors());
                try (Statement st = conn.createStatement()) {
                    assertEquals(20, st.executeUpdate("delete from inserted"));
                }
            }
        }

        @Test
        void theStatementCacheKeepsOnlyWhatItHolds() throws Exception {
            try (Connection conn = orawire.connect()) {
                OracleConnection oracle = conn.unwrap(OracleConnection.class);
                oracle.setImplicitCachingEnabled(true);
                oracle.setStatementCacheSize(5);
                for (int i = 0; i < REPEATS; i++) {
                    // twelve texts through a cache of five: hits re-execute a kept cursor, misses evict and close one
                    int id = i % 3 == 0 ? i % 12 + 1 : 1;
                    try (PreparedStatement ps = conn.prepareStatement("select id from t where id = " + id)) {
                        assertEquals(String.valueOf(id), first(ps));
                    }
                }
                assertTrue(orawire.openCursors() <= 6, "open cursors: " + orawire.openCursors());
            }
        }

        /** ojdbc cancels the unread rows and re-executes the same cursor in one packet. */
        @Test
        void reexecutingAfterClosingAResultSetEarly() throws Exception {
            try (Connection conn = orawire.connect();
                    PreparedStatement ps = conn.prepareStatement("select id from t order by id")) {
                ps.setFetchSize(5);
                for (int i = 0; i < 5; i++) {
                    assertEquals("1", first(ps));
                }
                try (ResultSet rs = ps.executeQuery()) {
                    int rows = 0;
                    while (rs.next()) {
                        rows++;
                    }
                    assertEquals(100, rows);
                }
                assertEquals(1, orawire.openCursors());
            }
        }

        /** ojdbc closes the other statement's cursor and re-executes this one in one packet. */
        @Test
        void reexecutingAfterAnotherStatementWasClosed() throws Exception {
            try (Connection conn = orawire.connect();
                    PreparedStatement kept = conn.prepareStatement("select v from t where id = ?")) {
                kept.setInt(1, 2);
                String value = first(kept);
                for (int i = 0; i < 5; i++) {
                    try (PreparedStatement other = conn.prepareStatement("select id from t where id = 3")) {
                        first(other);
                    }
                    assertEquals(value, first(kept));
                }
                assertEquals(1, orawire.openCursors());
            }
        }

        private static String first(PreparedStatement ps) throws SQLException {
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                return rs.getString(1);
            }
        }

        private static String valueOf(Connection conn, int id) throws SQLException {
            try (PreparedStatement ps = conn.prepareStatement("select v from t where id = " + id)) {
                return first(ps);
            }
        }
    }

    /** Bridge mode, against a {@link RecordingOracle}: no database needed, and it shows what each execution ran. */
    @Nested
    @Timeout(value = 300, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    class InBridgeMode {

        private static final RecordingOracle ORACLE = new RecordingOracle()
                .procedure("touch_orders", 1)
                .procedure("count_orders", "IN", "OUT");

        private static InProcessOrawire orawire;

        @BeforeAll
        static void start() throws Exception {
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

        @Test
        void reexecutingACallableStatementKeepsOneCursor() throws Exception {
            try (Connection conn = orawire.connect();
                    CallableStatement in = conn.prepareCall("{call touch_orders(?)}");
                    CallableStatement out = conn.prepareCall("{call count_orders(?, ?)}")) {
                out.registerOutParameter(2, Types.NUMERIC);
                for (int i = 0; i < REPEATS; i++) {
                    in.setInt(1, i);
                    in.execute();
                    out.setInt(1, i);
                    out.execute();
                }
                assertEquals(2, orawire.openCursors());
            }
            assertEquals(2 * REPEATS, ORACLE.executed().size());
        }

        @Test
        void closedCallableStatementsAreForgotten() throws Exception {
            try (Connection conn = orawire.connect()) {
                for (int i = 0; i < REPEATS; i++) {
                    try (CallableStatement cs = conn.prepareCall("{call touch_orders(?)}")) {
                        cs.setInt(1, i);
                        cs.execute();
                    }
                }
                assertTrue(orawire.openCursors() <= 1, "open cursors: " + orawire.openCursors());
            }
        }

        /**
         * The wire carries a cursor id in two bytes. A connection that has been through all of them must never hand one
         * out that the client would send back as some other, still open, statement's.
         */
        @Test
        void aConnectionThatOutlivesTheCursorIdRangeStillRunsTheRightStatement() throws Exception {
            try (Connection conn = orawire.connect();
                    PreparedStatement oldest = conn.prepareStatement("update oldest set v = ?")) {
                run(oldest);
                for (int i = 0; i < 0x10000 + 20; i++) {
                    // kept open for two executions, so the second goes by cursor id alone
                    if (i % 4096 == 0 || i >= 0x10000 - 20) {
                        try (PreparedStatement later = conn.prepareStatement("update later_" + i + " set v = ?")) {
                            ORACLE.reset();
                            run(later);
                            run(later);
                            assertEquals(List.of("update later_" + i + " set v = ?", "update later_" + i + " set v = ?"),
                                    normalized(ORACLE.executed()));
                        }
                    } else {
                        try (PreparedStatement filler = conn.prepareStatement("update filler set v = ?")) {
                            run(filler);
                        }
                    }
                }
                ORACLE.reset();
                run(oldest);
                assertEquals(List.of("update oldest set v = ?"), normalized(ORACLE.executed()));
                assertTrue(orawire.openCursors() <= 2, "open cursors: " + orawire.openCursors());
            }
        }

        private static void run(PreparedStatement ps) throws SQLException {
            ps.setInt(1, 1);
            ps.executeUpdate();
        }

        private static List<String> normalized(List<String> sql) {
            return sql.stream().map(String::strip).toList();
        }
    }
}
