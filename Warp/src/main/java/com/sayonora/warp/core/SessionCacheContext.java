package com.sayonora.warp.core;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What the result cache needs to know about ONE client session to stay correct around
 * transactions. The pipeline's stages are shared by every session and see only {@link Statement}s,
 * so without this the cache could not tell a write inside an open transaction (not visible to
 * anyone else yet, and possibly about to be rolled back) from an autocommitted one.
 *
 * <p>One instance per {@link StatementPipeline} (that is, per client session on the wire front
 * ends; per call on gRPC/MCP/ad-hoc, which always run in autocommit). Statements carry it as
 * {@link Statement#sessionCache()}.
 *
 * <p>The rules it supports:
 * <ul>
 *   <li>A write made while {@link #deferWrites()} is true is only <em>recorded</em> here. Its cache
 *       invalidation is applied when the transaction commits ({@link #commit()}) and dropped when it
 *       rolls back ({@link #rollback()}). Invalidating at statement time was wrong both ways: a
 *       rolled-back write still emptied the cache, and a read by another session between the write
 *       and the COMMIT could re-cache the OLD row, which then outlived the commit. DDL and procedure
 *       calls are the exception ({@link #possiblyCommitted}): they are invalidated at once as well.</li>
 *   <li>Until then this session must not read from, or write to, the cache for the tables it has
 *       changed ({@link #pendingTouches}): it has to see its own uncommitted writes, and nobody
 *       else may be handed them.</li>
 *   <li>{@link #keyScope()} lets a front end mark which physical backend the session is wired to
 *       when the statement alone does not say (orawire's bridge mode reports every statement as
 *       target {@code default}, whether the connection behind it is Postgres or a real Oracle).</li>
 * </ul>
 *
 * <p>Thread-safety: a session executes one statement at a time, but the admin and listener threads
 * never touch this, so plain volatile fields and a concurrent set are enough.
 */
public final class SessionCacheContext {

    private static final Logger log = LoggerFactory.getLogger(SessionCacheContext.class);

    private final List<Runnable> actions = new java.util.ArrayList<>();
    private final Set<String> pending = ConcurrentHashMap.newKeySet();
    private volatile boolean pendingEverything;
    private volatile boolean mayBeCommitted;
    private volatile boolean explicitTransaction;
    private volatile boolean implicitTransactions;
    private volatile String keyScope = "";
    private volatile boolean privateBackendState;
    private volatile boolean privateStatement;

    public SessionCacheContext() {
    }

    // ---- transaction state, driven by whoever owns the session's transaction ----

    /** An explicit {@code BEGIN}/{@code START TRANSACTION} (or an implicit one a front end opened). */
    public void begin() {
        explicitTransaction = true;
    }

    public boolean inTransaction() {
        return explicitTransaction;
    }

    /**
     * Front ends whose connection has autocommit off for the whole session (Oracle: every DML opens
     * a transaction that lasts until COMMIT) set this once instead of calling {@link #begin()}.
     * Reads are not then treated as "inside a transaction"; only writes are held back.
     */
    public void setImplicitTransactions(boolean implicitTransactions) {
        this.implicitTransactions = implicitTransactions;
    }

    public boolean implicitTransactions() {
        return implicitTransactions;
    }

    /** True when a write made now is not final until a later COMMIT. */
    public boolean deferWrites() {
        return explicitTransaction || implicitTransactions;
    }

    /** The transaction committed: apply everything it recorded. */
    public void commit() {
        explicitTransaction = false;
        finish("commit", true);
    }

    /**
     * The transaction rolled back: nothing it wrote is real, so nothing needs invalidating -- unless
     * something in it may already have been committed ({@link #possiblyCommitted}).
     */
    public void rollback() {
        explicitTransaction = false;
        finish("rollback", mayBeCommitted);
    }

    /**
     * Something in this transaction may already be permanent, or may only become so at COMMIT: DDL
     * commits implicitly on Oracle and MySQL but not on Postgres or SQL Server, and a stored procedure
     * may COMMIT inside itself. So everything recorded so far is applied now AND stays recorded, to be
     * applied again however the transaction ends. Invalidating twice only costs a cache miss.
     */
    public void possiblyCommitted(String why) {
        mayBeCommitted = true;
        run(recorded(), why);
    }

    private void finish(String how, boolean apply) {
        List<Runnable> toRun = recorded();
        synchronized (actions) {
            actions.clear();
        }
        pending.clear();
        pendingEverything = false;
        mayBeCommitted = false;
        if (apply) {
            run(toRun, how);
        }
    }

    private List<Runnable> recorded() {
        synchronized (actions) {
            return new java.util.ArrayList<>(actions);
        }
    }

    private static void run(List<Runnable> toRun, String after) {
        for (Runnable action : toRun) {
            try {
                action.run();
            } catch (RuntimeException e) {
                // A cache problem must never fail the customer's COMMIT.
                log.warn("cache invalidation after {} failed ({}); entries may stay until their TTL", after, e.toString());
            }
        }
    }

    // ---- what the session has written but not committed ----

    /**
     * Records that this session has written {@code tables} (or, with {@code everything}, something
     * that may have changed any table) without committing. {@code onFinal} is the invalidation to
     * apply if and when the transaction commits; a rollback discards it.
     */
    public void recordPendingWrite(Collection<String> tables, boolean everything, Runnable onFinal) {
        if (tables != null) {
            pending.addAll(tables);
        }
        if (everything) {
            pendingEverything = true;
        }
        if (onFinal != null) {
            synchronized (actions) {
                actions.add(onFinal);
            }
        }
    }

    public boolean hasPendingWrites() {
        return pendingEverything || !pending.isEmpty();
    }

    /** True when this session has uncommitted changes to any of {@code tables} (or to "everything"). */
    public boolean pendingTouches(Collection<String> tables) {
        if (pendingEverything) {
            return true;
        }
        if (pending.isEmpty()) {
            return false;
        }
        for (String t : tables) {
            if (pending.contains(t)) {
                return true;
            }
        }
        return false;
    }

    // ---- backend state only this session has ----

    /** From now on the session's connection carries something no other has (another database, session variables,
     * temporary tables): the same SQL can mean something else for it, so it is neither answered from the cache nor
     * allowed to fill it. Never undone. */
    public void holdPrivateBackendState() {
        privateBackendState = true;
    }

    /** The same, for the statement about to run only (it reads or may be changing such state). */
    public void setPrivateStatement(boolean privateStatement) {
        this.privateStatement = privateStatement;
    }

    public boolean privateBackendState() {
        return privateBackendState || privateStatement;
    }

    // ---- which backend the session really talks to ----

    public String keyScope() {
        return keyScope;
    }

    public void setKeyScope(String keyScope) {
        this.keyScope = keyScope == null ? "" : keyScope;
    }
}
