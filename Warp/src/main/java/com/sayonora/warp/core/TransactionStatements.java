package com.sayonora.warp.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Keeps statements from getting lost behind transaction control. A front end carries out BEGIN, COMMIT and the like on
 * the session's own transaction instead of sending them to the backend, so it may only do that for a query string that
 * is that one statement and nothing else: whatever came with it would be dropped, or would move the backend's
 * transaction without the session knowing. This covers Postgres, MySQL and Oracle clients; SQL Server batches, which
 * need no semicolons, have their own analysis in mssqlwire.
 */
public final class TransactionStatements {

    // Cheap first look: only a string with one of these words is taken apart
    private static final Pattern HINT = Pattern.compile(
            "\\b(?:begin|start|commit|end|rollback|abort|savepoint|release|prepare|xa|autocommit|transaction)\\b",
            Pattern.CASE_INSENSITIVE);

    private static final Set<String> ROUTINES = Set.of("function", "procedure", "trigger", "event", "package", "type");

    private static final Set<String> POSTGRES_MODES = Set.of("isolation", "level", "serializable", "repeatable", "read",
            "committed", "uncommitted", "write", "only", "not", "deferrable");
    private static final Set<String> POSTGRES_END_CLAUSES = Set.of("and", "no", "chain");
    private static final Set<String> MYSQL_MODES = Set.of("with", "consistent", "snapshot", "read", "write", "only");
    private static final Set<String> MYSQL_END_CLAUSES = Set.of("and", "no", "chain", "release");

    private TransactionStatements() {
    }

    /**
     * Whether {@code sql} holds a transaction control statement together with anything else: another statement, or a
     * semicolon in front of it. Such a string must be refused as a whole.
     */
    public static boolean isTransactionBatch(SourceDialect dialect, String sql) {
        int semicolon = sql.indexOf(';');
        if (semicolon < 0 || endsWithSemicolonsFrom(sql, semicolon) || !HINT.matcher(sql).find()) {
            return false;
        }
        List<SqlTokens.Token> tokens = SqlTokens.tokenize(dialect, sql);
        if (tokens == null || (dialect == SourceDialect.ORACLE && isPlSql(tokens))) {
            return false; // unterminated text fails on the backend; a PL/SQL block or unit is one statement
        }
        List<List<SqlTokens.Token>> statements = split(dialect, tokens);
        boolean alone = statements.size() == 1 && !tokens.get(0).isSymbol(';');
        return !alone && statements.stream().anyMatch(statement -> isTransactionControl(dialect, statement));
    }

    /**
     * Whether the Postgres or MySQL {@code BEGIN}, {@code START TRANSACTION}, {@code COMMIT} or {@code ROLLBACK} that
     * {@code tokens} starts with is followed by nothing but its own clauses. {@code BEGIN INSERT ...} is a syntax error
     * to a real server, not a BEGIN.
     */
    public static boolean hasOnlyOwnClauses(SourceDialect dialect, List<SqlTokens.Token> tokens) {
        List<SqlTokens.Token> t = SqlTokens.withoutTrailingSemicolons(tokens);
        boolean postgres = dialect == SourceDialect.POSTGRES;
        String verb = t.get(0).value().toLowerCase(Locale.ROOT);
        boolean opens = verb.equals("begin") || verb.equals("start");
        int i = 1;
        if (verb.equals("start")) {
            if (!wordAt(t, 1, "transaction")) {
                return false;
            }
            i = 2;
        } else if (wordAt(t, 1, "work") || (postgres && wordAt(t, 1, "transaction"))) {
            i = 2;
        }
        Set<String> clauses;
        if (!opens) {
            clauses = postgres ? POSTGRES_END_CLAUSES : MYSQL_END_CLAUSES;
        } else if (postgres) {
            clauses = POSTGRES_MODES;
        } else {
            clauses = verb.equals("start") ? MYSQL_MODES : Set.of();
        }
        for (; i < t.size(); i++) {
            SqlTokens.Token token = t.get(i);
            boolean comma = opens && token.isSymbol(',');
            if (!comma && !(token.type() == SqlTokens.Type.WORD
                    && clauses.contains(token.value().toLowerCase(Locale.ROOT)))) {
                return false;
            }
        }
        return true;
    }

    /** The statements of a query string: split at semicolons that are not inside parentheses or a routine's body. */
    private static List<List<SqlTokens.Token>> split(SourceDialect dialect, List<SqlTokens.Token> tokens) {
        List<List<SqlTokens.Token>> statements = new ArrayList<>();
        int start = 0;
        int parentheses = 0;
        int blocks = 0; // Postgres: BEGIN ATOMIC ... END, counted the way psql does
        boolean body = false; // MySQL: a compound body, whose end cannot be told without parsing it
        for (int i = 0; i < tokens.size(); i++) {
            SqlTokens.Token token = tokens.get(i);
            if (token.isSymbol('(')) {
                parentheses++;
            } else if (token.isSymbol(')')) {
                parentheses = Math.max(0, parentheses - 1);
            } else if (token.isSymbol(';') && parentheses == 0 && blocks == 0 && !body) {
                if (i > start) {
                    statements.add(tokens.subList(start, i));
                }
                start = i + 1;
            } else if (parentheses == 0 && (token.is("begin") || token.is("case") || token.is("end"))
                    && definesRoutine(tokens, start)) {
                if (dialect != SourceDialect.POSTGRES) {
                    body |= token.is("begin");
                } else if (token.is("begin") || (token.is("case") && blocks > 0)) {
                    blocks++;
                } else if (token.is("end") && blocks > 0) {
                    blocks--;
                }
            }
        }
        if (tokens.size() > start) {
            statements.add(tokens.subList(start, tokens.size()));
        }
        return statements;
    }

    /** Whether the statement starting at {@code start} is a {@code CREATE} of a function, procedure, trigger, ... */
    private static boolean definesRoutine(List<SqlTokens.Token> tokens, int start) {
        if (!wordAt(tokens, start, "create")) {
            return false;
        }
        for (int i = start + 1; i < tokens.size(); i++) {
            SqlTokens.Token token = tokens.get(i);
            if (token.isSymbol('(') || token.isSymbol(';')) {
                return false;
            }
            if (token.type() == SqlTokens.Type.WORD && ROUTINES.contains(token.value().toLowerCase(Locale.ROOT))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isPlSql(List<SqlTokens.Token> tokens) {
        return wordAt(tokens, 0, "begin") || wordAt(tokens, 0, "declare") || definesRoutine(tokens, 0);
    }

    private static boolean isTransactionControl(SourceDialect dialect, List<SqlTokens.Token> statement) {
        if (statement.get(0).type() != SqlTokens.Type.WORD) {
            return false;
        }
        String verb = statement.get(0).value().toLowerCase(Locale.ROOT);
        return switch (verb) {
            case "commit", "rollback", "savepoint" -> true;
            case "begin" -> dialect != SourceDialect.ORACLE;
            case "end", "abort" -> dialect == SourceDialect.POSTGRES;
            case "xa" -> dialect == SourceDialect.MYSQL;
            case "release" -> dialect == SourceDialect.POSTGRES
                    || (dialect == SourceDialect.MYSQL && wordAt(statement, 1, "savepoint"));
            case "start" -> dialect != SourceDialect.ORACLE && wordAt(statement, 1, "transaction");
            case "prepare" -> dialect == SourceDialect.POSTGRES && wordAt(statement, 1, "transaction");
            case "set" -> (dialect == SourceDialect.MYSQL && statement.stream().anyMatch(t -> t.is("autocommit")))
                    || (dialect == SourceDialect.ORACLE && wordAt(statement, 1, "transaction"));
            default -> false;
        };
    }

    private static boolean wordAt(List<SqlTokens.Token> tokens, int index, String word) {
        return index < tokens.size() && tokens.get(index).is(word);
    }

    /** Whether nothing but semicolons and blanks follows: the usual {@code COMMIT;}, which needs no closer look. */
    private static boolean endsWithSemicolonsFrom(String sql, int from) {
        for (int i = from; i < sql.length(); i++) {
            if (sql.charAt(i) != ';' && !Character.isWhitespace(sql.charAt(i))) {
                return false;
            }
        }
        return true;
    }
}
