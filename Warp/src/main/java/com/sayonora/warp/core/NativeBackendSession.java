package com.sayonora.warp.core;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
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
 * <p>Statements that leave something else on the connection (another database, session variables, {@code SET} options,
 * temporary tables, table locks) make the session keep it too, for good: nothing can say that all of it is gone again.
 * Such a connection never returns to the pool; it is dropped when the session ends, and what was on it with it. What
 * leaves something is read from the statement ({@link NativeSessionEffects}) and, where the server reports it, from the
 * server ({@link Engine#watch}). Call {@link #before} ahead of a statement run through the pipeline for this.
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

        /** What running {@code sql} may leave on the connection, or null if its text shows nothing. */
        default NativeSessionEffects.Effect effectOf(String sql) {
            return null;
        }

        /** True if {@code sql} leaves nothing behind but still has to run on the session's own connection. */
        default boolean needsOwnConnection(String sql) {
            return false;
        }

        /** True if a statement with an effect, sent by the client as a batch of its own, has to be run through a plain
         * {@code Statement} for the effect to last. */
        default boolean runsEffectsAsBatch() {
            return false;
        }

        /** The session has just borrowed {@code connection}. */
        default void borrowed(Connection connection) throws SQLException {
        }

        /** A statement of the client's is about to run on the session's connection. */
        default void beforeStatement(Connection connection, String sql) throws SQLException {
        }

        /** Starts listening for what the server reports about the next statements, or null if it reports nothing. */
        default Watch watch(Connection connection) throws SQLException {
            return null;
        }

        /** The statement succeeded. */
        default void ran(String sql, ExecutionResult result) {
        }

        /** The session is about to hand {@code connection} back to the pool. */
        default void releasing(Connection connection) throws SQLException {
        }
    }

    /** What the server reported about the statements run since {@link Engine#watch}. */
    public interface Watch extends AutoCloseable {
        boolean stateLeft();

        @Override
        void close();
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
    /** The kept state can change what a statement means or answers, so the shared result cache is not for this session. */
    private boolean ownAnswers;
    private boolean lost;

    // the statement between before() and after()
    private boolean needsOwnConnection;
    private NativeSessionEffects.Effect effect;
    private boolean asBatch;
    private boolean parameterized;
    private boolean reached;
    private List<Object> probed;
    private Watch watch;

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
        try {
            engine.borrowed(connection);
        } catch (SQLException | RuntimeException e) {
            BackendConnectionPools.evict(poolKey, connection);
            try {
                connection.close();
            } catch (SQLException ignored) {
                // already evicted
            }
            throw e;
        }
        return connection;
    }

    String backendName() {
        return backendName;
    }

    /**
     * Call before running a statement of the client's through the pipeline, and {@link #after} once it is done.
     *
     * @param ownBatch the client sent {@code sql} as a batch of its own, not as a prepared statement or procedure call
     */
    public void before(String sql, boolean ownBatch) {
        endStatement();
        effect = engine.effectOf(sql);
        needsOwnConnection = effect != null || engine.needsOwnConnection(sql);
        asBatch = ownBatch && effect != null && engine.runsEffectsAsBatch();
        SessionCacheContext cache = routing.sessionCache();
        if (cache != null) {
            cache.setPrivateStatement(effect != null && !effect.transactionOnly()
                    || effect == null && needsOwnConnection);
        }
    }

    ExecutionResult execute(Statement statement) throws SQLException {
        Connection connection = lease.acquire();
        String sql = statement.sqlText();
        engine.beforeStatement(connection, sql);
        if (!reached) {
            if (effect != null && effect.probe() != null && !keptAs(effect)) {
                probed = row(connection, effect.probe());
            }
            watch = engine.watch(connection);
            reached = true;
        }
        parameterized = !statement.bindParams().isEmpty();
        ExecutionResult result = asBatch && !parameterized
                ? executor.executeAsBatch(statement)
                : executor.execute(statement);
        engine.ran(sql, result);
        return result;
    }

    /** True while the session's next statement belongs to a transaction on its own connection. */
    boolean inTransaction() {
        return lease.inTransaction();
    }

    /** True if the session's next statement has to run on its own connection. */
    boolean hasSessionState() {
        return holdsSomething() || needsOwnConnection;
    }

    /** True if something of the client's is on the connection. */
    private boolean holdsSomething() {
        return sessionState || lease.inTransaction();
    }

    /** True if keeping the connection for {@code left} would change nothing. */
    private boolean keptAs(NativeSessionEffects.Effect left) {
        return sessionState && (ownAnswers || left.transactionOnly());
    }

    /**
     * Runs {@code query} on the connection the session holds, borrowing one for the occasion if it holds none: for what
     * the front end has to ask on the client's behalf (the shape of a statement's result) where the session's own
     * database and temporary tables count.
     */
    public <T> T onOwnConnection(ConnectionQuery<T> query) throws SQLException {
        Connection connection = lease.acquire();
        try {
            return query.run(connection);
        } finally {
            releaseIfIdle();
        }
    }

    public interface ConnectionQuery<T> {
        T run(Connection connection) throws SQLException;
    }

    /** True once the session has to keep its connection: what it asks about may only exist there. */
    public boolean keepsConnection() {
        return holdsSomething();
    }

    /** What is about to run leaves something on the connection that decides how the session's transactions behave (an
     * isolation level): the session keeps that connection, and it never goes back to the pool. */
    public void keepForSession(String reason) {
        keep(reason, true);
    }

    private void keep(String reason, boolean transactionOnly) {
        log.debug("native session: keeping the backend connection for this session: {}", reason);
        lease.pinSessionState(reason);
        sessionState = true;
        if (!transactionOnly) {
            ownAnswers = true;
            SessionCacheContext cache = routing.sessionCache();
            if (cache != null) {
                cache.holdPrivateBackendState();
            }
        }
    }

    /** True once the backend connection died while it held the client's transaction or session state: the session cannot
     * go on, as the transaction, database or temporary table it believes in is gone. */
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
        endStatement();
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
        try {
            settle(sql, ran);
        } finally {
            endStatement();
        }
    }

    private void settle(String sql, Ran ran) throws SQLException {
        State state = null;
        if (lease.isHeld()) {
            Connection connection = lease.acquire();
            if (connection.isClosed()) {
                lost = holdsSomething();
                discard();
                if (lost && ran == Ran.STATEMENT) {
                    throw ErrorCatalog.sqlExceptionWithState("ERR_NATIVE_TRANSACTION_LOST", "08S01", backendName);
                }
                return;
            }
            boolean ask = ran != Ran.STATEMENT || engine.mayChangeState(sql);
            try {
                if (ask) {
                    state = engine.state(connection, ran == Ran.FAILED);
                }
                keepWhatWasLeft(connection);
            } catch (SQLException | RuntimeException e) {
                // what is on the connection is unknown now: it must not reach another session
                lost = holdsSomething();
                discard();
                throw e;
            }
            if (!ask) {
                releaseIfIdle(); // whatever was held stays held
                return;
            }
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
            releaseIfIdle();
        }
    }

    /** Keeps the connection if the statement that just reached it left something there, whether or not it succeeded. */
    private void keepWhatWasLeft(Connection connection) throws SQLException {
        if (!reached) {
            return;
        }
        if (effect != null) {
            if (parameterized && effect.endsWithCall()) {
                return; // the server has taken it back already
            }
            if (!keptAs(effect) && (effect.probe() == null || !row(connection, effect.probe()).equals(probed))) {
                keep(effect.reason(), effect.transactionOnly());
                executor.forgetStatements(); // prepared for the connection as it was
            }
        } else if (watch != null && watch.stateLeft() && !(sessionState && ownAnswers)) {
            keep("session state the server reported", false);
            executor.forgetStatements();
        }
    }

    private static List<Object> row(Connection connection, String query) throws SQLException {
        try (java.sql.Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(query)) {
            List<Object> row = new ArrayList<>();
            if (rs.next()) {
                for (int i = 1; i <= rs.getMetaData().getColumnCount(); i++) {
                    row.add(rs.getString(i));
                }
            }
            return row;
        }
    }

    private void endStatement() {
        if (watch != null) {
            watch.close();
            watch = null;
        }
        effect = null;
        probed = null;
        reached = false;
        asBatch = false;
        parameterized = false;
        needsOwnConnection = false;
        SessionCacheContext cache = routing.sessionCache();
        if (cache != null) {
            cache.setPrivateStatement(false);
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

    private void releaseIfIdle() {
        if (lease.isHeld() && !lease.isPinned()) {
            try {
                engine.releasing(lease.acquire());
            } catch (SQLException e) {
                log.debug("native session: could not read what to carry over to the next connection: {}", e.getMessage());
            }
        }
        lease.releaseIfIdle();
    }

    private void discard() {
        boolean open = lease.inTransaction();
        lease.discard();
        sessionState = false;
        ownAnswers = false;
        if (open && routing.inTransaction()) {
            try {
                routing.endTransaction(false);
            } catch (SQLException e) {
                log.warn("native session: rollback of the routed part of a lost transaction failed: {}", e.getMessage());
            }
        }
    }

    /**
     * The client asked for its session to start afresh (the TDS reset-connection flag, which a client's own pool sets
     * when it hands a connection to its next user): the connection goes, with what was on it.
     *
     * @param keepTransaction the open transaction is to survive; as it cannot be told apart from the rest of what is on
     *      the connection, nothing is reset then
     */
    public void reset(boolean keepTransaction) {
        if (!hasSessionState() || keepTransaction && lease.inTransaction()) {
            return;
        }
        endStatement();
        rollBack();
        discard();
    }

    private void rollBack() {
        if (lease.isHeld() && lease.inTransaction()) {
            try (java.sql.Statement statement = lease.acquire().createStatement()) {
                statement.execute("ROLLBACK"); // now, so the locks are gone when the client hears back
            } catch (SQLException e) {
                log.debug("native session: rollback failed, dropping the connection: {}", e.getMessage());
            }
        }
    }

    /** Session end: an open transaction is rolled back, and a connection carrying anything of this session is dropped. */
    @Override
    public void close() {
        if (!hasSessionState()) {
            endStatement();
            lease.close();
            return;
        }
        endStatement();
        rollBack();
        lease.discard();
    }
}
