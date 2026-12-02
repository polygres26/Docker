package com.sayonora.warp.core;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

/**
 * The live savepoints of one client transaction, oldest first. Each has the client's name (its {@link
 * SavepointCommand#key}) and the name Warp can use for it on a backend, which differs from the client's where the two
 * dialects do not share naming rules.
 *
 * <p>Not thread-safe: one instance belongs to one session thread.
 */
public final class SavepointStack {

    /** @param transactionFailed whether the transaction had already failed when the savepoint was established */
    public record Savepoint(String key, String backendName, boolean transactionFailed) {
    }

    private final List<Savepoint> live = new ArrayList<>();
    private int created;

    /** A backend-side name not used before in this stack. */
    public String nextBackendName() {
        return "warp_sp_" + (++created);
    }

    /**
     * @param replaceSameName MySQL and Oracle forget the older savepoint of the same name (and only that one); Postgres
     *            and SQL Server keep it underneath, reachable again once the newer one is gone
     */
    public void add(Savepoint savepoint, boolean replaceSameName) {
        if (replaceSameName) {
            live.removeIf(s -> s.key().equals(savepoint.key()));
        }
        live.add(savepoint);
    }

    /** The most recent savepoint called {@code key}, or null. */
    public Savepoint find(String key) {
        for (int i = live.size() - 1; i >= 0; i--) {
            if (live.get(i).key().equals(key)) {
                return live.get(i);
            }
        }
        return null;
    }

    /** After a rollback to {@code savepoint}: it stays, everything established after it is gone. */
    public void rolledBackTo(Savepoint savepoint) {
        truncate(live.indexOf(savepoint) + 1);
    }

    /** After a release of {@code savepoint}: it and everything established after it are gone. */
    public void released(Savepoint savepoint) {
        truncate(live.indexOf(savepoint));
    }

    private void truncate(int size) {
        while (live.size() > size) {
            live.remove(live.size() - 1);
        }
    }

    public List<Savepoint> live() {
        return List.copyOf(live);
    }

    public boolean isEmpty() {
        return live.isEmpty();
    }

    public void clear() {
        live.clear();
    }

    public static String establishSql(SourceDialect backend, String name) {
        return isSqlServer(backend) ? "SAVE TRANSACTION " + name : "SAVEPOINT " + name;
    }

    public static String rollbackSql(SourceDialect backend, String name) {
        return isSqlServer(backend) ? "ROLLBACK TRANSACTION " + name : "ROLLBACK TO SAVEPOINT " + name;
    }

    /** Null where the backend has no way (and no need) to release a savepoint. */
    public static String releaseSql(SourceDialect backend, String name) {
        return isSqlServer(backend) || backend == SourceDialect.ORACLE ? null : "RELEASE SAVEPOINT " + name;
    }

    private static boolean isSqlServer(SourceDialect backend) {
        return backend == SourceDialect.SQL_SERVER || backend == SourceDialect.SYNAPSE;
    }

    /** Runs a savepoint statement directly: it must not pass through anything that would run other SQL first, because
     * in a failed transaction the rollback to the savepoint is the only statement a backend accepts. */
    public static void run(Connection connection, String sql) throws SQLException {
        try (java.sql.Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
