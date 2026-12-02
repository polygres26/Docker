package com.sayonora.warp.core;

import java.util.List;
import java.util.Locale;

/**
 * A savepoint statement as a Postgres, MySQL or Oracle client writes it (SQL Server's {@code SAVE TRAN} /
 * {@code ROLLBACK TRAN name} belong to its batch analysis in mssqlwire).
 *
 * @param key the name as the dialect compares it: Postgres and Oracle fold unquoted names (to lower and upper case) and
 *            keep quoted ones, MySQL ignores case altogether
 * @param name the name as the client wrote it, without quotes, for messages
 */
public record SavepointCommand(Kind kind, String key, String name) {

    public enum Kind { SAVEPOINT, ROLLBACK_TO, RELEASE }

    /** The command if {@code sql} is, as a whole, one savepoint statement of {@code dialect}; otherwise null. */
    public static SavepointCommand parse(SourceDialect dialect, String sql) {
        String first = SqlTokens.firstWord(dialect, sql);
        if (!first.equals("savepoint") && !first.equals("rollback") && !first.equals("release")) {
            return null;
        }
        List<SqlTokens.Token> tokens = SqlTokens.tokenize(dialect, sql);
        if (tokens == null) {
            return null;
        }
        tokens = SqlTokens.withoutTrailingSemicolons(tokens);
        int size = tokens.size();
        int i = 1;
        Kind kind;
        switch (first) {
            case "savepoint" -> kind = Kind.SAVEPOINT;
            case "release" -> {
                kind = Kind.RELEASE;
                if (dialect == SourceDialect.ORACLE) {
                    return null;
                }
                if (size > 2 && tokens.get(1).is("savepoint")) {
                    i = 2;
                } else if (dialect != SourceDialect.POSTGRES) {
                    return null;
                }
            }
            default -> {
                kind = Kind.ROLLBACK_TO;
                if (i < size && (tokens.get(i).is("work")
                        || (dialect == SourceDialect.POSTGRES && tokens.get(i).is("transaction")))) {
                    i++;
                }
                if (i >= size || !tokens.get(i).is("to")) {
                    return null;
                }
                i++;
                if (i + 1 < size && tokens.get(i).is("savepoint")) {
                    i++;
                }
            }
        }
        if (i != size - 1) {
            return null;
        }
        SqlTokens.Token name = tokens.get(i);
        boolean quoted = name.type() == SqlTokens.Type.QUOTED;
        if (name.type() != SqlTokens.Type.WORD && !quoted) {
            return null;
        }
        return new SavepointCommand(kind, key(dialect, name.value(), quoted), name.value());
    }

    private static String key(SourceDialect dialect, String name, boolean quoted) {
        if (dialect == SourceDialect.MYSQL) {
            return name.toLowerCase(Locale.ROOT);
        }
        if (quoted) {
            return name;
        }
        return dialect == SourceDialect.ORACLE ? name.toUpperCase(Locale.ROOT) : name.toLowerCase(Locale.ROOT);
    }
}
