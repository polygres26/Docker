package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.RecordingOracle;
import java.math.BigDecimal;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * {@code setClientInfo} makes ojdbc send a set-end-to-end-attributes piggyback ahead of its next call. Warp has to find
 * where the piggyback ends: a call it does not find is never answered, and the client waits for ever. Uses a real ojdbc
 * client.
 */
class OrawireClientInfoTest {

    /** Far more than a reply takes; a call Warp lost fails the test instead of hanging it. */
    private static final int REPLY_TIMEOUT_MILLIS = 20_000;

    private static Connection connect(InProcessOrawire orawire) throws SQLException {
        Connection conn = orawire.connect();
        conn.setNetworkTimeout(Runnable::run, REPLY_TIMEOUT_MILLIS);
        return conn;
    }

    @Nested
    @Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    class OnPostgres {

        private static RealPostgres postgres;
        private static String url;
        private static InProcessOrawire orawire;

        @BeforeAll
        static void start() throws Exception {
            try {
                postgres = RealPostgres.start();
            } catch (Exception e) {
                assumeTrue(false, "requires a local Postgres or Docker -- skipping: " + e);
            }
            url = "jdbc:postgresql://" + postgres.host() + ":" + postgres.port() + "/" + postgres.database();
            try (Connection setup = DriverManager.getConnection(url, postgres.username(), postgres.password());
                    Statement st = setup.createStatement()) {
                st.execute("CREATE TABLE t (id int PRIMARY KEY, v text)");
                st.execute("CREATE TABLE inserted (id int PRIMARY KEY)");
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
        void aQueryCanBeReexecuted() throws Exception {
            try (Connection conn = connect(orawire);
                    PreparedStatement query = conn.prepareStatement("select v from t where id = ?")) {
                assertEquals("v1", valueOf(query, 1));
                conn.setClientInfo("OCSID.CLIENTID", "request-1");
                assertEquals("v2", valueOf(query, 2));
                conn.setClientInfo("OCSID.MODULE", "billing");
                conn.setClientInfo("OCSID.ACTION", "invoice");
                assertEquals("v3", valueOf(query, 3));
                assertEquals("v4", valueOf(query, 4));
            }
        }

        @Test
        void aDmlStatementCanBeReexecuted() throws Exception {
            try (Connection conn = connect(orawire);
                    PreparedStatement update = conn.prepareStatement("update t set v = ? where id = ?");
                    PreparedStatement query = conn.prepareStatement("select v from t where id = ?")) {
                for (int i = 0; i < 4; i++) {
                    conn.setClientInfo("OCSID.CLIENTID", "request-" + i);
                    update.setString(1, "w" + i);
                    update.setInt(2, 50 + i);
                    assertEquals(1, update.executeUpdate());
                }
                for (int i = 0; i < 4; i++) {
                    assertEquals("w" + i, valueOf(query, 50 + i));
                }
            }
        }

        @Test
        void everyAttributeCanBeSetAndCleared() throws Exception {
            String[] names = {"OCSID.CLIENTID", "OCSID.MODULE", "OCSID.ACTION", "OCSID.ECID", "OCSID.CLIENT_INFO",
                    "OCSID.DBOP"};
            try (Connection conn = connect(orawire);
                    PreparedStatement query = conn.prepareStatement("select v from t where id = ?")) {
                assertEquals("v1", valueOf(query, 1));
                for (String name : names) {
                    conn.setClientInfo(name, "only-this-one");
                    assertEquals("v2", valueOf(query, 2), name);
                    conn.setClientInfo(name, null);
                    assertEquals("v3", valueOf(query, 3), name);
                }
                for (String name : names) {
                    conn.setClientInfo(name, "all-" + name.length());
                }
                conn.setClientInfo("OCSID.SEQUENCE_NUMBER", "7");
                assertEquals("v4", valueOf(query, 4));
                conn.setClientInfo(new Properties());
                assertEquals("v5", valueOf(query, 5));
            }
        }

        /** The values are whatever the application puts there, often from its own users. None of them is a call. */
        @Test
        void valuesThatSpellCallsAreOnlyValues() throws Exception {
            try (Connection conn = connect(orawire);
                    PreparedStatement query = conn.prepareStatement("select v from t where id = ?")) {
                conn.setAutoCommit(false);
                assertEquals("v1", valueOf(query, 1));
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate("insert into inserted values (1)");
                }
                // 03 0f is a Rollback call, 11 69 the start of a close-cursors piggyback
                conn.setClientInfo("OCSID.CLIENTID", "a\u0003\u000f\u0001\u0000b");
                assertEquals("v2", valueOf(query, 2));
                conn.setClientInfo("OCSID.MODULE", "\u0011i\u0001\u0000");
                assertEquals("v3", valueOf(query, 3));
                // 48 bytes starting with '0', which is 48: not a length byte in front of a 47-byte value
                conn.setClientInfo("OCSID.MODULE", "0".repeat(48));
                assertEquals("v4", valueOf(query, 4));
                conn.commit();
            }
            try (Connection check = DriverManager.getConnection(url, postgres.username(), postgres.password());
                    Statement st = check.createStatement();
                    ResultSet rs = st.executeQuery("select count(*) from inserted where id = 1")) {
                assertTrue(rs.next());
                assertEquals(1, rs.getInt(1), "the transaction must still hold the insert when it commits");
            }
        }

        /** ojdbc puts the close of a statement and the attributes ahead of the same call. */
        @Test
        void togetherWithAClosedStatement() throws Exception {
            try (Connection conn = connect(orawire);
                    PreparedStatement query = conn.prepareStatement("select v from t where id = ?")) {
                conn.setAutoCommit(false);
                assertEquals("v1", valueOf(query, 1));
                for (int i = 0; i < 3; i++) {
                    try (Statement st = conn.createStatement()) {
                        st.executeUpdate("insert into inserted values (" + (100 + i) + ")");
                    }
                    conn.setClientInfo("OCSID.CLIENTID", "request-" + i);
                    assertEquals("v2", valueOf(query, 2));
                    try (Statement st = conn.createStatement()) {
                        st.executeQuery("select 1 from dual").close();
                    }
                    conn.setClientInfo("OCSID.ACTION", "action-" + i);
                    if (i % 2 == 0) {
                        conn.commit();
                    } else {
                        conn.rollback();
                    }
                }
                try (Statement st = conn.createStatement();
                        ResultSet rs = st.executeQuery("select count(*) from inserted where id >= 100")) {
                    assertTrue(rs.next());
                    assertEquals(2, rs.getInt(1));
                }
            }
        }

        private static String valueOf(PreparedStatement query, int id) throws SQLException {
            query.setInt(1, id);
            try (ResultSet rs = query.executeQuery()) {
                assertTrue(rs.next());
                return rs.getString(1);
            }
        }
    }

    @Nested
    @Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    class InBridgeMode {

        @Test
        void aCallableStatementCanBeReexecuted() throws Exception {
            RecordingOracle oracle = new RecordingOracle()
                    .procedure("double_it", "IN", "OUT")
                    .answering(in -> BigDecimal.valueOf(2 * ((Number) in.get(0)).longValue()));
            // No Postgres: a Bridge session never touches one. Port 1 only receives the failed-statement log.
            ServerOptions options = ServerOptions.forTesting("localhost", 1, "none", "none", "none");
            java.lang.reflect.Field mode = ServerOptions.class.getDeclaredField("oracleBackendMode");
            mode.setAccessible(true);
            mode.set(options, ServerOptions.OracleBackendMode.BRIDGE);
            try (InProcessOrawire orawire = InProcessOrawire.start(options, List.of(),
                    () -> new LazyPooledConnection(() -> {
                        throw new SQLException("a Bridge session must not open Postgres");
                    }, null, null, false),
                    () -> new LazyPooledConnection(oracle::connection, null, null, false));
                    Connection conn = connect(orawire);
                    CallableStatement call = conn.prepareCall("{call double_it(?, ?)}")) {
                call.registerOutParameter(2, Types.NUMERIC);
                for (int i = 1; i <= 4; i++) {
                    if (i > 1) {
                        conn.setClientInfo("OCSID.CLIENTID", "request-" + i);
                    }
                    call.setInt(1, 10 * i);
                    call.execute();
                    assertEquals(20 * i, call.getInt(2));
                }
                assertEquals(4, oracle.executed().size(), oracle.executed().toString());
            }
        }
    }
}
