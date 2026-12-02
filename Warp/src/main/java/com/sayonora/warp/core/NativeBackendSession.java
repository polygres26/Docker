package com.sayonora.warp.core;

import java.sql.Connection;
import java.sql.SQLException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The backend connection of one mywire or mssqlwire session in native (bridge) mode, where the client's SQL runs as
 * written on a backend of the client's own engine.
 *
 * <p>Transaction statements reach that backend as written too, so what they mean (COMMIT AND CHAIN, nested BEGIN TRAN,
 * savepoints, DDL that commits implicitly) stays the backend's business. What Warp has to do is keep the session on one
 * connection for as long as the backend says the next statement belongs to a transaction, and hand the connection back
 * to the pool only when it says it does not: a pooled connection with a transaction open on it would draw its next
 * borrower into that transaction.
 *
 * <p>The session's {@link RoutingBackendExecutor} is told when a transaction begins and ends, so that the result cache
 * holds invalidations back until the commit and statements routed to other backends join the same transaction.
 *
 * <p>Not thread-safe: one instance belongs to one session thread.
 */
public final class NativeBackendSession implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(NativeBackendSession.class);

    /** What the backend says about a connection. */
    public record State(boolean inTransaction, boolean autocommit) {
    }

    /** What is particular to the backend's engine. */
    public interface Engine {

        /** @param afterError the last statement on the connection failed */
        State state(Connection connection, boolean afterError) throws SQLException;

        /** True if a COMMIT or ROLLBACK can leave the transaction open (SQL Server: nested transactions, savepoints). */
        default boolean commitMayLeaveTransactionOpen() {
            return false;
        }

        /** False if running {@code sql} successfully cannot have opened or ended a transaction, so that the backend
         * need not be asked. */
        default boolean mayChangeState(String sql) {
            return true;
        }
    }

    /** How the statement just run bears on the transaction. */
    public enum Ran {
        STATEMENT, COMMIT, ROLLBACK, FAILED
    }

    private final BackendRegistry registry;
    private final String backendName;
    private final Engine engine;
    private final RoutingBackendExecutor routing;
    private final SessionConnectionLease lease;
    private final JdbcBackendExecutor executor = new JdbcBackendExecutor(null);
    private String poolKey;
    private boolean sessionState;
    private boolean lost;

    public NativeBackendSession(BackendRegistry registry, String backendName, Engine engine, RoutingBackendExecutor routing) {
        this.registry = registry;
        this.backendName = backendName;
        this.engine = engine;
        this.routing = routing;
        this.lease = new SessionConnectionLease(this::open,
                connection -> BackendConnectionPools.evict(poolKey, connection),
                SessionConnectionLease.multiplexingEnabledByEnv());
        executor.bindLease(lease);
        routing.attachSessionBackend(this);
    }

    private Connection open() throws SQLException {
        // resolved on every borrow, so a switchover or failover moves the session at its next transaction
        BackendTarget target = registry.resolveForRouting(backendName);
        if (target == null) {
            throw ErrorCatalog.sqlException("ERR_ROUTER_UNKNOWN_BACKEND", backendName);
        }
        Connection connection = target.open();
        poolKey = target.poolKey();
        return connection;
    }

    String backendName() {
        return backendName;
    }

    ExecutionResult execute(Statement statement) throws SQLException {
        return executor.execute(statement);
    }

    /** True while the session's next statement belongs to a transaction on its own connection. */
    boolean inTransaction() {
        return lease.inTransaction();
    }

    boolean hasSessionState() {
        return sessionState || lease.inTransaction();
    }

    /** What is about to run leaves something on the connection that decides how the session's transactions behave (an
     * isolation level): the session keeps that connection, and it never goes back to the pool. */
    public void keepForSession(String reason) {
        lease.pinSessionState(reason);
        sessionState = true;
    }

    /** True once the backend connection died while it held the client's transaction: the session cannot go on, as the
     * transaction (or the autocommit-off mode) it believes in is gone. */
    public boolean lost() {
        return lost;
    }

    /**
     * Runs a transaction statement on the session's connection exactly as the client wrote it, through a plain
     * {@code Statement}: a prepared one would wrap it in {@code sp_executesql} on SQL Server, which undoes SET options
     * and rejects a BEGIN TRAN that does not end inside it.
     *
     * @param ran what {@code sql} is if it succeeds
     */
    public void runAsWritten(String sql, Ran ran) throws SQLException {
        try {
            try (java.sql.Statement statement = lease.acquire().createStatement()) {
                statement.execute(sql);
            }
        } catch (SQLException e) {
            after(sql, Ran.FAILED, e);
            throw e;
        }
        after(sql, ran);
    }

    /** Call after every statement run through the pipeline, whether it succeeded ({@link Ran#STATEMENT}) or not. */
    public void after(String sql, Ran ran) throws SQLException {
        State state = null;
        if (lease.isHeld()) {
            Connection connection = lease.acquire();
            if (connection.isClosed()) {
                lost = hasSessionState();
                discard();
                if (lost && ran == Ran.STATEMENT) {
                    throw ErrorCatalog.sqlExceptionWithState("ERR_NATIVE_TRANSACTION_LOST", "08S01", backendName);
                }
                return;
            }
            if (ran == Ran.STATEMENT && !engine.mayChangeState(sql)) {
                lease.releaseIfIdle(); // whatever was held stays held
                return;
            }
            state = engine.state(connection, ran == Ran.FAILED);
        }
        boolean held = state != null && (state.inTransaction() || !state.autocommit());
        boolean ends = routing.inTransaction() && switch (ran) {
            case COMMIT, ROLLBACK -> state == null
                    || !(engine.commitMayLeaveTransactionOpen() && state.inTransaction());
            case STATEMENT, FAILED -> !held;
        };
        lease.holdTransaction(held);
        try {
            if (ends) {
                // ended by something other than a COMMIT or ROLLBACK: committed implicitly, unless the statement failed
                routing.endTransaction(ran == Ran.COMMIT || ran == Ran.STATEMENT);
            }
        } finally {
            if (held && !routing.inTransaction()) {
                routing.beginTransaction();
            }
            lease.releaseIfIdle();
        }
    }

    /** {@link #after} on an error path: the error already on its way to the client is the one that matters. */
    public void after(String sql, Ran ran, Throwable alreadyFailing) {
        try {
            after(sql, ran);
        } catch (SQLException | RuntimeException e) {
            log.warn("native session: could not tell what the failed statement left behind: {}", e.getMessage());
            alreadyFailing.addSuppressed(e);
            discard();
        }
    }

    private void discard() {
        boolean open = lease.inTransaction();
        lease.discard();
        sessionState = false;
        if (open && routing.inTransaction()) {
            try {
                routing.endTransaction(false);
            } catch (SQLException e) {
                log.warn("native session: rollback of the routed part of a lost transaction failed: {}", e.getMessage());
            }
        }
    }

    /** Session end: an open transaction is rolled back, and a connection carrying anything of this session is dropped. */
    @Override
    public void close() {
        if (!hasSessionState()) {
            lease.close();
            return;
        }
        if (lease.isHeld() && lease.inTransaction()) {
            try (java.sql.Statement statement = lease.acquire().createStatement()) {
                statement.execute("ROLLBACK"); // now, so the locks are gone when the client's disconnect completes
            } catch (SQLException e) {
                log.debug("native session: rollback at session end failed, dropping the connection: {}", e.getMessage());
            }
        }
        lease.discard();
    }
}
