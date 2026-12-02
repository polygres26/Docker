package com.sayonora.warp.core;

import java.util.Set;

/**
 * What the result cache is told about a statement beyond what its text says by the time the cache sees it.
 *
 * @param procedureCall the procedure the client invoked, when a front end has rewritten the call into
 *      something that no longer looks like one (SQL Server's {@code EXEC p} reaches the backend as
 *      {@code SELECT * FROM p()}); otherwise {@code null}
 * @param hinted the client's statement carried a {@code warp:invalidate(...)} comment, read before any
 *      stage could rewrite or drop it
 * @param tables the tables that comment listed (lower-case, possibly schema-qualified)
 * @param everything the comment listed {@code *}
 */
public record CacheDirective(String procedureCall, boolean hinted, Set<String> tables, boolean everything) {

    public CacheDirective {
        tables = tables == null ? Set.of() : Set.copyOf(tables);
    }

    public static CacheDirective forProcedureCall(String procedure) {
        return new CacheDirective(procedure, false, Set.of(), false);
    }

    public static CacheDirective forHint(Set<String> tables, boolean everything) {
        return new CacheDirective(null, true, tables, everything);
    }

    public CacheDirective withHint(Set<String> hintedTables, boolean hintedEverything) {
        return new CacheDirective(procedureCall, true, hintedTables, hintedEverything);
    }
}
