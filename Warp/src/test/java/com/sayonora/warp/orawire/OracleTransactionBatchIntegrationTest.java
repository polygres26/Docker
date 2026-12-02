package com.sayonora.warp.orawire;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sayonora.warp.testsupport.RealPostgres;
import com.sayonora.warp.testsupport.WarpProcess;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Strings and PL/SQL blocks with transaction control among other statements, through orawire (translated onto Postgres),
 * driven by the real Oracle JDBC thin driver. Regression for silent data loss in the shortcut that runs a call to a
 * Shim built-in: of {@code BEGIN dbms_output.new_line; INSERT ...; COMMIT; END;} only the call ran, and success was
 * reported. Warp must run such a block whole or refuse it.
 *
 * <p>The PL/SQL cases need a local Postgres with {@code pg_oracle} installed (see
 * {@link EmulateShimPlsqlBuiltinIntegrationTest}) and are skipped without it.
 */
class OracleTransactionBatchIntegrationTest {

    private static final int ORA_NOT_PROPERLY_ENDED = 933;
    private static final String PLSQL_REFUSED = "PL/SQL execution requires a real Oracle backend";

    private static RealPostgres postgres;
    private static WarpProcess warp;
    private static boolean shim;

    @BeforeAll
    static void start() throws Exception {
        try {
            postgres = RealPostgres.start(List.of("shared_preload_libraries=pg_oracle"));
            try (Connection c = direct(); Statement s = c.createStatement()) {
                s.execute("CREATE EXTENSION IF NOT EXISTS pg_oracle CASCADE");
            }
            shim = true;
        } catch (Exception noPgOracle) {
            if (postgres != null) {
                postgres.close();
            }
            postgres = RealPostgres.start();
        }
        warp = WarpProcess.builder()
                .pgBackend(postgres.host(), postgres.port(), postgres.database(), postgres.username(), postgres.password())
                .frontend("orawire", "WARP_ORAWIRE_PORT")
                .start();
    }

    @AfterAll
    static void stop() {
        if (warp != null) {
            warp.close();
        }
        if (postgres != null) {
            postgres.close();
        }
    }

    private static Connection throughWarp() throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:oracle:thin:@//localhost:" + warp.port("orawire") + "/anything",
                postgres.username(), postgres.password());
        c.setAutoCommit(false);
        return c;
    }

    private static Connection direct() throws SQLException {
        return DriverManager.getConnection(postgres.jdbcUrl(), postgres.username(), postgres.password());
    }

    private static String table(String name) throws SQLException {
        try (Connection c = direct(); Statement s = c.createStatement()) {
            s.execute("CREATE TABLE " + name + " (id INTEGER PRIMARY KEY)");
        }
        return name;
    }

    private static List<Integer> committed(String table) throws SQLException {
        try (Connection c = direct(); Statement s = c.createStatement();
                ResultSet rs = s.executeQuery("SELECT id FROM " + table + " ORDER BY id")) {
            List<Integer> ids = new ArrayList<>();
            while (rs.next()) {
                ids.add(rs.getInt(1));
            }
            return ids;
        }
    }

    private static String insert(String table, int id) {
        return "INSERT INTO " + table + " (id) VALUES (" + id + ")";
    }

    @Test
    void aBlockThatStartsWithABuiltinCallButHoldsMoreIsRefusedAndRunsNothing() throws Exception {
        assumeTrue(shim, "needs a local Postgres with pg_oracle");
        String t = table("ora_block");
        // a connection per block: the refusal answers ORA-00600, on which the driver drops the connection
        for (String sql : List.of(
                "BEGIN dbms_output.new_line; " + insert(t, 1) + "; COMMIT; END;",
                "BEGIN dbms_output.disable; ROLLBACK; END;",
                "BEGIN dbms_output.new_line; dbms_output.new_line; END;")) {
            try (Connection c = throughWarp(); Statement s = c.createStatement()) {
                SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
                assertTrue(e.getMessage().contains(PLSQL_REFUSED), sql + ": " + e.getMessage());
            }
            assertEquals(List.of(), committed(t), sql);
        }
        try (Connection c = throughWarp();
                CallableStatement cs = c.prepareCall("BEGIN dbms_output.put_line(?); " + insert(t, 2) + "; COMMIT; END;")) {
            cs.setString(1, "x");
            SQLException e = assertThrows(SQLException.class, cs::execute);
            assertTrue(e.getMessage().contains(PLSQL_REFUSED), e.getMessage());
        }
        assertEquals(List.of(), committed(t));
    }

    @Test
    void singleBuiltinCallsStillRun() throws Exception {
        assumeTrue(shim, "needs a local Postgres with pg_oracle");
        try (Connection c = throughWarp()) {
            try (Statement s = c.createStatement()) {
                s.execute("BEGIN dbms_output.new_line; END;");
                s.execute("begin\n  dbms_output.disable(); -- ; COMMIT\nend;");
            }
            try (CallableStatement cs = c.prepareCall("{call dbms_output.put_line(?)}")) {
                cs.setString(1, "x");
                cs.execute();
            }
            try (CallableStatement cs = c.prepareCall("{? = call dbms_random.value}")) {
                cs.registerOutParameter(1, Types.NUMERIC);
                cs.execute();
            }
        }
    }

    @Test
    void aStringWithTransactionControlAndMoreIsRefusedAndRunsNothing() throws Exception {
        String t = table("ora_batch");
        try (Connection c = throughWarp(); Statement s = c.createStatement()) {
            s.executeUpdate(insert(t, 1));
            for (String sql : List.of("COMMIT; " + insert(t, 2), insert(t, 3) + "; COMMIT",
                    "ROLLBACK; " + insert(t, 4), "SAVEPOINT a; " + insert(t, 5))) {
                SQLException e = assertThrows(SQLException.class, () -> s.execute(sql), sql);
                assertEquals(ORA_NOT_PROPERLY_ENDED, e.getErrorCode(), sql + ": " + e.getMessage());
                assertEquals(List.of(), committed(t), sql);
            }
            c.commit();
        }
        assertEquals(List.of(1), committed(t));
    }
}
