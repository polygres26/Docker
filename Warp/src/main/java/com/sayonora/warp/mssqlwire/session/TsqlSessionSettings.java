package com.sayonora.warp.mssqlwire.session;

import com.sayonora.warp.core.SessionStatePins;
import com.sayonora.warp.core.SourceDialect;
import com.sayonora.warp.mssqlwire.session.TsqlSetBatch.Kind;
import com.sayonora.warp.mssqlwire.session.TsqlSetBatch.Shape;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * {@code SET ROWCOUNT} and {@code SET FMTONLY} on a session Warp translates. Unlike the settings it ignores, these
 * decide how much of every later statement runs, so Warp keeps them and applies what it can: under a row limit a query
 * returns that many rows, under {@code FMTONLY ON} a query is only described. Whatever else would have to run under
 * either is refused, since Warp cannot hold the backend to it.
 */
final class TsqlSessionSettings {

    /** @param batch the batch as it is to be handled: possibly refused, or its query turned into a description
     * @param rowLimit how many rows of its result to return, 0 for all of them */
    record Admission(TsqlSetBatch batch, long rowLimit) {
    }

    private final BooleanSupplier descriptionsRunNothing;
    private long rowCount;
    private boolean fmtOnly;

    /** @param descriptionsRunNothing true if no backend a statement can reach executes anything of a query to describe
     *      it, which holds for Postgres; MySQL may call the functions in it */
    TsqlSessionSettings(BooleanSupplier descriptionsRunNothing) {
        this.descriptionsRunNothing = descriptionsRunNothing;
    }

    /** True while a row limit or {@code FMTONLY ON} holds for the statements to come. */
    boolean inEffect() {
        return rowCount != 0 || fmtOnly;
    }

    /** Back to SQL Server's defaults, as a pooled connection is when it is handed out again. */
    void reset() {
        rowCount = 0;
        fmtOnly = false;
    }

    /**
     * Decides what becomes of {@code batch} and, if it is not refused, takes over what it sets.
     *
     * @param ownScope the batch is dynamic SQL ({@code sp_executesql}, a prepared statement): SQL Server restores what
     *      it sets when it returns
     * @param calledProcedure the procedure the batch was rewritten from a call of, else null
     */
    Admission admit(TsqlSetBatch batch, boolean ownScope, String calledProcedure) {
        if (batch.kind() == Kind.REFUSE) {
            return new Admission(batch, 0);
        }
        long limit = 0;
        if (batch.kind() != Kind.SETTINGS_ONLY) {
            Boolean fmtOnlyAhead = batch.ahead().fmtOnly();
            boolean describeOnly = fmtOnlyAhead != null ? fmtOnlyAhead : fmtOnly;
            limit = batch.ahead().rowCount() != null ? batch.ahead().rowCount() : rowCount;
            if (batch.kind() != Kind.DESCRIBE && (describeOnly || limit != 0)) {
                // a procedure may write whatever its name and the SQL built for it look like; a sequence holds only
                // transaction statements and settings
                Shape shape = batch.kind() == Kind.SEQUENCE ? Shape.TRANSACTION
                        : calledProcedure == null || SessionStatePins.isCatalogProcedure(calledProcedure)
                        ? TsqlSetBatch.shapeOf(batch.sql()) : Shape.OTHER;
                if (describeOnly) {
                    if (shape == Shape.QUERY) {
                        batch = batch.described();
                    } else if (shape != Shape.NO_STATEMENT) {
                        return refused("SET FMTONLY ON is in effect, under which Warp only describes a single query; "
                                + "send SET FMTONLY OFF first");
                    }
                } else if (shape == Shape.OTHER) {
                    return refused("SET ROWCOUNT " + limit + " is in effect, which Warp can only apply to a single "
                            + "query; send SET ROWCOUNT 0 first");
                }
            }
        }
        if (batch.kind() == Kind.DESCRIBE && !descriptionsRunNothing.getAsBoolean()
                && !SessionStatePins.isReadWithoutSideEffects(SourceDialect.SQL_SERVER, batch.sql())) {
            return refused("under SET FMTONLY ON it calls a function Warp does not know to be read-only, which a "
                    + "backend other than Postgres may run while describing the query");
        }
        if (!ownScope) {
            Long rows = batch.after().rowCount();
            if (rows != null) {
                if (rows < 0) {
                    return refused("SET ROWCOUNT takes a whole number of rows");
                }
                rowCount = rows;
            }
            if (batch.after().fmtOnly() != null) {
                fmtOnly = batch.after().fmtOnly();
            }
        }
        return new Admission(batch, limit);
    }

    static <T> List<T> firstRows(List<T> rows, long rowLimit) {
        return rowLimit > 0 && rows.size() > rowLimit ? rows.subList(0, (int) rowLimit) : rows;
    }

    private static Admission refused(String why) {
        return new Admission(TsqlSetBatch.refuse(why), 0);
    }
}
