package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.server.ServerOptions;
import com.sayonora.warp.testsupport.InProcessOrawire;
import com.sayonora.warp.testsupport.RealPostgres;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A client reads several result sets of one connection side by side, a batch at a time. Each FETCH names a cursor and
 * has to be answered with that cursor's rows. Uses a real ojdbc client.
 */
@Timeout(value = 120, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class OrawireInterleavedResultSetsTest {

    private static final String RANGE = "select id from t where id between ? and ? order by id";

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
            st.execute("CREATE TABLE written (id int)");
            st.execute("INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 200) g");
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
    void aSecondQueryDoesNotTakeOverTheFirstOnesRows() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement first = range(conn, 1, 20, 2);
                PreparedStatement second = range(conn, 101, 130, 2);
                ResultSet a = first.executeQuery()) {
            List<Integer> fromA = new ArrayList<>(read(a, 2));
            try (ResultSet b = second.executeQuery()) {
                List<Integer> fromB = new ArrayList<>();
                drainInTurns(3, a, fromA, b, fromB);
                assertEquals(ids(1, 20), fromA);
                assertEquals(ids(101, 130), fromB);
            }
        }
    }

    /** Result sets that end exactly on a fetch boundary learn so from one more, empty, FETCH. */
    @Test
    void resultSetsEndingOnAFetchBoundary() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement first = range(conn, 1, 20, 5);
                PreparedStatement second = range(conn, 51, 60, 5);
                ResultSet a = first.executeQuery();
                ResultSet b = second.executeQuery()) {
            List<Integer> fromA = new ArrayList<>();
            List<Integer> fromB = new ArrayList<>();
            drainInTurns(1, a, fromA, b, fromB);
            assertEquals(ids(1, 20), fromA);
            assertEquals(ids(51, 60), fromB);
        }
    }

    @Test
    void eachResultSetKeepsItsOwnColumns() throws Exception {
        try (Connection conn = orawire.connect();
                Statement numbers = conn.createStatement();
                Statement pairs = conn.createStatement();
                Statement texts = conn.createStatement()) {
            numbers.setFetchSize(3);
            pairs.setFetchSize(4);
            texts.setFetchSize(1);
            try (ResultSet a = numbers.executeQuery("select id from t where id <= 25 order by id");
                    ResultSet b = pairs.executeQuery("select v, id from t where id between 31 and 70 order by id");
                    ResultSet c = texts.executeQuery("select v from t where id between 101 and 110 order by id")) {
                for (int i = 0; i < 40; i++) {
                    if (i < 25) {
                        assertTrue(a.next());
                        assertEquals(i + 1, a.getInt(1));
                    }
                    assertTrue(b.next());
                    assertEquals("v" + (i + 31), b.getString(1));
                    assertEquals(i + 31, b.getInt(2));
                    if (i < 10) {
                        assertTrue(c.next());
                        assertEquals("v" + (i + 101), c.getString(1));
                    }
                }
                assertFalse(a.next());
                assertFalse(b.next());
                assertFalse(c.next());
            }
        }
    }

    /** One query per row of another, as an application with a nested loop does. */
    @Test
    void aQueryPerRowOfAnotherQuery() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement outer = range(conn, 1, 30, 4);
                PreparedStatement inner = range(conn, 0, 0, 2);
                ResultSet a = outer.executeQuery()) {
            List<Integer> fromOuter = new ArrayList<>();
            while (a.next()) {
                int id = a.getInt(1);
                fromOuter.add(id);
                inner.setInt(1, id * 3);
                inner.setInt(2, id * 3 + 6);
                try (ResultSet b = inner.executeQuery()) {
                    assertEquals(ids(id * 3, id * 3 + 6), read(b, Integer.MAX_VALUE));
                }
            }
            assertEquals(ids(1, 30), fromOuter);
        }
    }

    @Test
    void reExecutingOneStatementLeavesTheOthersWhereTheyWere() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement first = range(conn, 1, 30, 3);
                PreparedStatement second = range(conn, 101, 130, 3);
                ResultSet a = first.executeQuery()) {
            List<Integer> fromA = new ArrayList<>(read(a, 4));
            try (ResultSet b = second.executeQuery()) {
                assertEquals(ids(101, 107), read(b, 7));
            }
            fromA.addAll(read(a, 4));
            // the same statement, partly read, now runs again with other values
            second.setInt(1, 161);
            second.setInt(2, 190);
            try (ResultSet b = second.executeQuery()) {
                List<Integer> fromB = new ArrayList<>(read(b, 5));
                drainInTurns(4, a, fromA, b, fromB);
                assertEquals(ids(161, 190), fromB);
            }
            assertEquals(ids(1, 30), fromA);
        }
    }

    @Test
    void closingOneInTheMiddleLeavesTheOthersWhereTheyWere() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement first = range(conn, 1, 30, 3);
                PreparedStatement third = range(conn, 161, 190, 3);
                ResultSet a = first.executeQuery()) {
            PreparedStatement second = range(conn, 101, 130, 3);
            ResultSet b = second.executeQuery();
            try (ResultSet c = third.executeQuery()) {
                List<Integer> fromA = new ArrayList<>(read(a, 4));
                assertEquals(ids(101, 104), read(b, 4));
                List<Integer> fromC = new ArrayList<>(read(c, 4));
                b.close();
                second.close();
                drainInTurns(4, a, fromA, c, fromC);
                assertEquals(ids(1, 30), fromA);
                assertEquals(ids(161, 190), fromC);
            }
        }
    }

    /** A result set closed early while its statement stays open, then the statement run again. */
    @Test
    void closingAResultSetEarlyAndRunningItsStatementAgain() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement first = range(conn, 1, 30, 3);
                PreparedStatement second = range(conn, 101, 130, 3);
                ResultSet a = first.executeQuery()) {
            List<Integer> fromA = new ArrayList<>(read(a, 4));
            for (int i = 0; i < 5; i++) {
                try (ResultSet b = second.executeQuery()) {
                    assertEquals(ids(101, 100 + 4 + i), read(b, 4 + i));
                }
                fromA.addAll(read(a, 2));
            }
            fromA.addAll(read(a, Integer.MAX_VALUE));
            assertEquals(ids(1, 30), fromA);
        }
    }

    /** What happens in between belongs to other cursors: a write, a savepoint, a commit, a statement that fails. */
    @Test
    void otherStatementsInBetweenDoNotDisturbAnOpenResultSet() throws Exception {
        try (Connection conn = orawire.connect();
                PreparedStatement query = range(conn, 1, 60, 4);
                Statement other = conn.createStatement()) {
            conn.setAutoCommit(false);
            try (ResultSet a = query.executeQuery()) {
                List<Integer> fromA = new ArrayList<>(read(a, 6));
                assertEquals(1, other.executeUpdate("insert into written values (1)"));
                fromA.addAll(read(a, 6));
                Savepoint savepoint = conn.setSavepoint();
                other.executeUpdate("insert into written values (2)");
                conn.rollback(savepoint);
                fromA.addAll(read(a, 6));
                assertThrows(SQLException.class, () -> other.executeQuery("select no_such_column from t"));
                fromA.addAll(read(a, 6));
                conn.commit();
                fromA.addAll(read(a, 6));
                conn.rollback();
                assertThrows(SQLException.class, () -> other.executeUpdate("update no_such_table set v = 1"));
                fromA.addAll(read(a, Integer.MAX_VALUE));
                assertEquals(ids(1, 60), fromA);
            } finally {
                conn.rollback();
            }
        }
    }

    @Test
    void rowsAreHeldOnlyForResultsTheClientCanStillRead() throws Exception {
        try (Connection conn = orawire.connect(); Statement ping = conn.createStatement()) {
            PreparedStatement first = range(conn, 1, 100, 5);
            PreparedStatement second = range(conn, 101, 150, 5);
            ResultSet a = first.executeQuery();
            ResultSet b = second.executeQuery();
            assertEquals(150, orawire.heldRows());

            // run again: the new result replaces the old one
            second.setInt(2, 120);
            for (int i = 0; i < 10; i++) {
                b = second.executeQuery();
                assertTrue(b.next());
                assertEquals(120, orawire.heldRows());
            }

            // read to the end: nothing left to keep, the cursor still open
            assertEquals(ids(102, 120), read(b, Integer.MAX_VALUE));
            assertEquals(100, orawire.heldRows());

            // closed: ojdbc says so along with its next call
            assertTrue(a.next());
            a.close();
            first.close();
            ping.executeUpdate("update written set id = id where 1 = 0");
            assertEquals(0, orawire.heldRows());
            second.close();
        }
    }

    @Test
    void manyResultSetsOpenedAndClosedHoldNothing() throws Exception {
        try (Connection conn = orawire.connect(); Statement ping = conn.createStatement()) {
            for (int i = 0; i < 100; i++) {
                try (PreparedStatement ps = range(conn, 1, 50, 2); ResultSet rs = ps.executeQuery()) {
                    assertTrue(rs.next());
                }
            }
            ping.executeUpdate("update written set id = id where 1 = 0");
            assertEquals(0, orawire.heldRows());
        }
    }

    /** ojdbc takes the cursor id a FETCH is answered with as that result's own, and closes by it. */
    @Test
    void interleavedStatementsAreEachClosedAsThemselves() throws Exception {
        try (Connection conn = orawire.connect(); Statement ping = conn.createStatement()) {
            ping.executeUpdate("update written set id = id where 1 = 0");
            for (int i = 0; i < 20; i++) {
                try (PreparedStatement first = range(conn, 1, 20, 3);
                        PreparedStatement second = range(conn, 101, 120, 3);
                        ResultSet a = first.executeQuery();
                        ResultSet b = second.executeQuery()) {
                    drainInTurns(4, a, new ArrayList<>(), b, new ArrayList<>());
                }
            }
            ping.executeUpdate("update written set id = id where 1 = 0");
            assertEquals(1, orawire.openCursors());
        }
    }

    /** ojdbc cancels the fetch, and keeps the cursor for the statement's next run. */
    @Test
    void aResultSetClosedEarlyIsLetGoWhileItsStatementStaysOpen() throws Exception {
        try (Connection conn = orawire.connect();
                Statement ping = conn.createStatement();
                PreparedStatement ps = range(conn, 1, 100, 5)) {
            try (ResultSet rs = ps.executeQuery()) {
                assertTrue(rs.next());
                assertEquals(100, orawire.heldRows());
            }
            ping.executeUpdate("update written set id = id where 1 = 0");
            assertEquals(0, orawire.heldRows());
            assertEquals(2, orawire.openCursors());
            try (ResultSet rs = ps.executeQuery()) {
                assertEquals(ids(1, 100), read(rs, Integer.MAX_VALUE));
            }
        }
    }

    private static PreparedStatement range(Connection conn, int from, int to, int fetchSize) throws SQLException {
        PreparedStatement ps = conn.prepareStatement(RANGE);
        ps.setFetchSize(fetchSize);
        ps.setInt(1, from);
        ps.setInt(2, to);
        return ps;
    }

    private static List<Integer> ids(int from, int to) {
        return IntStream.rangeClosed(from, to).boxed().toList();
    }

    /** The next {@code count} ids, or as many as are left. */
    private static List<Integer> read(ResultSet rs, int count) throws SQLException {
        List<Integer> ids = new ArrayList<>();
        while (ids.size() < count && rs.next()) {
            ids.add(rs.getInt(1));
        }
        return ids;
    }

    /** Reads both to their ends, {@code step} rows of one and then {@code step} of the other. */
    private static void drainInTurns(int step, ResultSet a, List<Integer> fromA, ResultSet b, List<Integer> fromB)
            throws SQLException {
        boolean moreA = true;
        boolean moreB = true;
        while (moreA || moreB) {
            if (moreA) {
                List<Integer> next = read(a, step);
                fromA.addAll(next);
                moreA = next.size() == step;
            }
            if (moreB) {
                List<Integer> next = read(b, step);
                fromB.addAll(next);
                moreB = next.size() == step;
            }
        }
    }
}
