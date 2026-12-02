package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Changes the backend makes on its own (here: Postgres procedures and functions, and updates made behind
 * Warp's back) and the three ways of telling the cache, through a real driver on each of the four front
 * ends: {@code warp_invalidate} tied to the client's COMMIT, {@code WARP_CACHE_PROCEDURE_TABLES}, and the
 * {@code warp:invalidate} comment.
 *
 * <p>The proof that something was NOT invalidated is a stale answer: the row is changed directly in
 * Postgres first, so only a cached copy can still show the old value.
 */
class CacheDeclaredInvalidationLiveTest {

    private static final String ORDERS = "cd_orders";
    private static final String ITEMS = "cd_items";

    private static RealPostgres pg;
    private static WarpProcess warp;
    private static int version;

    @BeforeAll
    static void start() throws Exception {
        pg = RealPostgres.start();
        direct("CREATE TABLE " + ORDERS + " (id int PRIMARY KEY, v text)",
                "CREATE TABLE " + ITEMS + " (id int PRIMARY KEY, v text)",
                "CREATE TABLE cd_scratch (n int)",
                "INSERT INTO " + ORDERS + " VALUES (1, 'start')",
                "INSERT INTO " + ITEMS + " VALUES (1, 'start')",
                "CREATE PROCEDURE bump_orders() LANGUAGE sql AS $$ UPDATE cd_orders SET v = v || '+' $$",
                "CREATE FUNCTION bump_fn() RETURNS int LANGUAGE sql AS $$ UPDATE cd_orders SET v = v || '+' RETURNING 1 $$",
                "CREATE FUNCTION quiet_fn() RETURNS int LANGUAGE sql AS $$ UPDATE cd_orders SET v = v || '+' RETURNING 1 $$");
        warp = WarpProcess.builder()
                .pgBackend(pg.host(), pg.port(), pg.database(), pg.username(), pg.password())
                .frontend("pgwire", "WARP_PGWIRE_PORT")
                .frontend("mywire", "WARP_MYWIRE_PORT")
                .frontend("mssqlwire", "WARP_MSSQLWIRE_PORT")
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .env("WARP_CACHE_TABLES", ORDERS + "," + ITEMS)
                .env("WARP_CACHE_TTL_MS", "600000")
                .env("WARP_CACHE_PROCEDURE_TABLES", "bump_orders=cd_orders; bump_fn=cd_orders")
                .env("WARP_OTEL_ENDPOINT", "disabled")
                .start();
    }

    @AfterAll
    static void stop() {
        if (warp != null) {
            warp.close();
        }
        if (pg != null) {
            pg.close();
        }
    }

    private static void direct(String... statements) throws SQLException {
        try (Connection c = DriverManager.getConnection(pg.jdbcUrl(), pg.username(), pg.password());
                Statement st = c.createStatement()) {
            for (String sql : statements) {
                st.execute(sql);
            }
        }
    }

    /** Both rows changed behind Warp's back; returns the new value. */
    private static String changeBehindWarp() throws SQLException {
        String v = "v" + (++version);
        direct("UPDATE " + ORDERS + " SET v = '" + v + "'", "UPDATE " + ITEMS + " SET v = '" + v + "'");
        return v;
    }

    private static String value(Connection c, String table) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT v FROM " + table + " ORDER BY id")) {
            List<String> out = new ArrayList<>();
            while (rs.next()) {
                out.add(rs.getString(1));
            }
            return String.join(",", out);
        }
    }

    private static int selectInvalidate(Connection c, String sql) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, ORDERS);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static void run(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    /** What differs between the front ends: how each spells these calls. */
    private record Dialect(String name, String url, String selectInvalidate, String callInvalidate,
            String mappedCall, String hintedCall, String mappedInSelect) {
    }

    /** Some uncommitted work of the transaction's own, in a table the cache knows nothing about. */
    private static void doSomeWork(Connection c) throws SQLException {
        run(c, "INSERT INTO cd_scratch VALUES (1)");
    }

    private static void callInvalidate(Connection c, String sql, String table) throws SQLException {
        // MySQL's driver cannot prepare a {call} through Warp (it reads information_schema first).
        try (PreparedStatement ps = sql.startsWith("{") ? c.prepareCall(sql) : c.prepareStatement(sql)) {
            ps.setString(1, table);
            ps.execute();
        }
    }

    /** The scenario, identical on every front end. */
    private static void scenario(Dialect d) throws Exception {
        try (Connection reader = DriverManager.getConnection(d.url(), pg.username(), pg.password());
                Connection writer = DriverManager.getConnection(d.url(), pg.username(), pg.password())) {
            String step = d.name() + ": ";
            // Start clean and warm, then prove the cache is really answering.
            run(writer, "SELECT warp_invalidate('*')" + (d.name().equals("orawire") ? " FROM dual" : ""));
            String old = changeBehindWarp();
            run(writer, "SELECT warp_invalidate('*')" + (d.name().equals("orawire") ? " FROM dual" : ""));
            assertEquals(old, value(reader, ORDERS), step + "warm");
            assertEquals(old, value(reader, ITEMS), step + "warm");
            String fresh = changeBehindWarp();
            assertEquals(old, value(reader, ORDERS), step + "a change behind Warp's back is not seen: the cache answers");

            // warp_invalidate, autocommit, as a query with a bound table name
            assertEquals(1, selectInvalidate(writer, d.selectInvalidate()), step + "one cached table named");
            assertEquals(fresh, value(reader, ORDERS), step + "SELECT warp_invalidate in autocommit applies at once");
            assertEquals(old, value(reader, ITEMS), step + "only the named table");

            // in a transaction: at COMMIT, not before
            old = fresh;
            fresh = changeBehindWarp();
            writer.setAutoCommit(false);
            doSomeWork(writer);
            assertEquals(1, selectInvalidate(writer, d.selectInvalidate()), step);
            assertEquals(old, value(reader, ORDERS), step + "nothing is invalidated before COMMIT");
            writer.commit();
            assertEquals(fresh, value(reader, ORDERS), step + "COMMIT applies it");

            // ROLLBACK forgets it
            old = fresh;
            changeBehindWarp();
            doSomeWork(writer);
            selectInvalidate(writer, d.selectInvalidate());
            writer.rollback();
            assertEquals(old, value(reader, ORDERS), step + "ROLLBACK forgets it");

            // the procedure form, again tied to COMMIT
            fresh = changeBehindWarp();
            doSomeWork(writer);
            callInvalidate(writer, d.callInvalidate(), ORDERS);
            assertEquals(old, value(reader, ORDERS), step + "call form: not before COMMIT");
            writer.commit();
            assertEquals(fresh, value(reader, ORDERS), step + "call form: at COMMIT");
            writer.setAutoCommit(true);
            callInvalidate(writer, d.callInvalidate(), ITEMS);
            assertEquals(fresh, value(reader, ITEMS), step + "call form in autocommit applies at once");

            // a procedure in WARP_CACHE_PROCEDURE_TABLES: exactly its tables
            old = fresh;
            fresh = changeBehindWarp();
            run(writer, d.mappedCall());
            assertEquals(fresh + "+", value(reader, ORDERS), step + "the mapped call invalidated what it writes");
            assertEquals(old, value(reader, ITEMS), step + "...and nothing else");

            // an unknown function with a hint: the hinted table
            fresh = changeBehindWarp();
            assertEquals(old, value(reader, ITEMS), step);
            run(writer, d.hintedCall());
            assertEquals(fresh + "+", value(reader, ORDERS), step + "the hint invalidated orders");
            assertEquals(old, value(reader, ITEMS), step + "...only");

            // a mapped function used inside a SELECT
            if (d.mappedInSelect() != null) {
                fresh = changeBehindWarp();
                run(writer, d.mappedInSelect());
                run(writer, d.mappedInSelect());
                assertEquals(fresh + "++", value(reader, ORDERS), step + "the function ran twice and its table was dropped");
            }
        }
    }

    @Test
    void throughPostgresClients() throws Exception {
        scenario(new Dialect("pgwire", "jdbc:postgresql://localhost:" + warp.port("pgwire") + "/" + pg.database(),
                "SELECT warp_invalidate(?)", "{call warp_invalidate(?)}", "CALL bump_orders()",
                "SELECT quiet_fn() /* warp:invalidate(cd_orders) */", "SELECT bump_fn()"));
    }

    @Test
    void throughMySqlClients() throws Exception {
        scenario(new Dialect("mywire", "jdbc:mysql://localhost:" + warp.port("mywire") + "/" + pg.database()
                + "?useSSL=false&allowPublicKeyRetrieval=true&useServerPrepStmts=true",
                "SELECT warp_invalidate(?)", "CALL warp_invalidate(?)", "CALL bump_orders()",
                "SELECT quiet_fn() /* warp:invalidate(cd_orders) */", "SELECT bump_fn()"));
    }

    @Test
    void throughSqlServerClients() throws Exception {
        String url = "jdbc:sqlserver://localhost:" + warp.port("mssqlwire")
                + ";encrypt=false;trustServerCertificate=true;databaseName=" + pg.database();
        scenario(new Dialect("mssqlwire", url, "SELECT warp_invalidate(?)", "{call warp_invalidate(?)}",
                "EXEC bump_fn", "EXEC quiet_fn -- warp:invalidate(cd_orders)", "SELECT bump_fn()"));
        // A call nothing is known about drops everything. Warp turns EXEC into a SELECT for Postgres, and
        // used to treat it as one: nothing was invalidated at all.
        try (Connection c = DriverManager.getConnection(url, pg.username(), pg.password())) {
            String old = value(c, ORDERS);
            String oldItems = value(c, ITEMS);
            String fresh = changeBehindWarp();
            run(c, "EXEC quiet_fn");
            assertEquals(fresh + "+", value(c, ORDERS), "was " + old);
            assertEquals(fresh, value(c, ITEMS), "was " + oldItems);
            fresh = changeBehindWarp();
            try (CallableStatement cs = c.prepareCall("{call quiet_fn}")) {
                cs.execute();
            }
            assertEquals(fresh + "+", value(c, ORDERS));
            assertEquals(fresh, value(c, ITEMS));
        }
    }

    @Test
    void throughOracleClients() throws Exception {
        String url = "jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything";
        scenario(new Dialect("orawire", url,
                "SELECT warp_invalidate(?) FROM dual", "{call warp_invalidate(?)}", "CALL bump_orders()",
                "SELECT quiet_fn() /* warp:invalidate(cd_orders) */ FROM dual", "SELECT bump_fn() FROM dual"));
        // Oracle's protocol never says on a query whether the client is in autocommit, so with nothing
        // uncommitted SELECT warp_invalidate does not wait for a COMMIT that may never come.
        try (Connection reader = DriverManager.getConnection(url, pg.username(), pg.password());
                Connection writer = DriverManager.getConnection(url, pg.username(), pg.password())) {
            writer.setAutoCommit(false);
            value(reader, ORDERS);
            String fresh = changeBehindWarp();
            selectInvalidate(writer, "SELECT warp_invalidate(?) FROM dual");
            assertEquals(fresh, value(reader, ORDERS));
        }
    }
}
