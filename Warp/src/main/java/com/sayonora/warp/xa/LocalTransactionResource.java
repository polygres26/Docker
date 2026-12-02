package com.sayonora.warp.xa;

import java.sql.Connection;
import java.sql.SQLException;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;
import javax.transaction.xa.Xid;

/**
 * An ordinary local transaction in the shape of an XA branch, for a backend that cannot start one (a SQL Server without
 * the JDBC XA procedures installed, or one that has no distributed transactions at all). It can only be committed in one
 * phase, so it has to be the only branch of its transaction; {@link XaTransaction#enlist} sees to that.
 */
final class LocalTransactionResource implements XAResource {

    private final Connection connection;

    /** @param connection with autocommit off */
    LocalTransactionResource(Connection connection) {
        this.connection = connection;
    }

    @Override
    public void commit(Xid xid, boolean onePhase) throws XAException {
        if (!onePhase) {
            throw new XAException(XAException.XAER_PROTO);
        }
        try {
            connection.commit();
        } catch (SQLException e) {
            throw failed(e);
        }
    }

    @Override
    public void rollback(Xid xid) throws XAException {
        try {
            connection.rollback();
        } catch (SQLException e) {
            throw failed(e);
        }
    }

    private static XAException failed(SQLException cause) {
        XAException e = new XAException(cause.getMessage());
        e.initCause(cause);
        return e;
    }

    @Override
    public void start(Xid xid, int flags) {
        // the transaction starts with its first statement
    }

    @Override
    public void end(Xid xid, int flags) {
    }

    @Override
    public int prepare(Xid xid) throws XAException {
        throw new XAException(XAException.XAER_PROTO);
    }

    @Override
    public void forget(Xid xid) {
    }

    @Override
    public Xid[] recover(int flag) {
        return new Xid[0];
    }

    @Override
    public boolean isSameRM(XAResource other) {
        return other == this;
    }

    @Override
    public int getTransactionTimeout() {
        return 0;
    }

    @Override
    public boolean setTransactionTimeout(int seconds) {
        return false;
    }
}
