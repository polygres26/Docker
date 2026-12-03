package com.sayonora.warp.cluster;

import com.sayonora.warp.core.SourceDialect;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * The SQL analysis the result cache depends on, kept in one place so reads and writes are
 * classified by the same rules.
 *
 * <p>This is deliberately lexical, not a parser: it blanks comments and string literals, then looks
 * at keywords. That is enough for the two questions the cache asks, and each is answered so that a
 * wrong answer costs a cache miss, never a stale row:
 * <ul>
 *   <li>"Is this a plain read I may serve from, and store in, the cache?" ({@link #isCacheableRead}):
 *       anything it cannot be sure about says no.</li>
 *   <li>"Might this statement change data, and if so does it name the tables, or is it opaque?"
 *       ({@link #classify}): anything it cannot read says OPAQUE, which invalidates everything.</li>
 * </ul>
 *
 * <p>What it cannot see: a plain {@code SELECT my_function()} whose body writes, a view over a table
 * that is written, a trigger on a table that is written. Those writes are only caught by an explicit
 * hint or the backend change feed.
 */
final class CacheSql {

    private CacheSql() {
    }

    /** What a statement does, as far as the cache is concerned. The worst kind in a multi-statement string wins. */
    enum Kind {
        /** A SELECT or WITH...SELECT: may be cached (see {@link #isCacheableRead}). */
        READ,
        /** INSERT/UPDATE/DELETE/MERGE/REPLACE/TRUNCATE/COPY/SELECT INTO/writable CTE: invalidates the tables it names. */
        WRITE,
        /** CREATE/ALTER/DROP/GRANT...: as WRITE, and an implicit commit on Oracle and MySQL. */
        DDL,
        /** CALL/EXEC/DO/DECLARE/anonymous block, or text that could not be read: may change any table. */
        OPAQUE,
        /** SET/SHOW/EXPLAIN/COMMIT/...: touches no cached data. */
        OTHER
    }

    private static final Pattern LEADING_WORD = Pattern.compile("^\\s*\\(*\\s*([a-z_]+)");
    private static final Pattern LOCKING = Pattern.compile(
            "\\bfor\\s+(no\\s+key\\s+)?update\\b|\\bfor\\s+(key\\s+)?share\\b|\\block\\s+in\\s+share\\s+mode\\b"
                    + "|\\bwith\\s*\\(\\s*(updlock|xlock|holdlock|rowlock)\\b");
    private static final Pattern INTO = Pattern.compile("\\binto\\b");
    private static final Pattern MUTATING_KEYWORD = Pattern.compile("\\b(insert|update|delete|merge)\\b");
    // Function calls (the name followed by an open parenthesis, so a TABLE called sp_orders is not
    // mistaken for sp_orders(...)) whose result is not a function of the data: sequences, randomness,
    // locks, session counters, anything that writes. A cached copy would freeze or share them.
    private static final Pattern VOLATILE_CALL = Pattern.compile(
            "\\b(nextval|currval|lastval|setval|set_config|txid_current\\w*|pg_advisory\\w*|pg_try_advisory\\w*"
                    + "|pg_notify|pg_sleep\\w*|pg_terminate_backend|pg_cancel_backend|random|rand|newid|newsequentialid"
                    + "|uuid|uuid_generate_v\\w+|gen_random_uuid|sys_guid|get_lock|release_lock|release_all_locks"
                    + "|is_free_lock|last_insert_id|row_count|found_rows|scope_identity|sys_context|dblink\\w*"
                    + "|lo_\\w+|dbms_\\w+|utl_\\w+|sp_\\w+|xp_\\w+)\\s*\\("
                    + "|@@identity|@@rowcount|\\b\\w+\\.(nextval|currval)\\b|next\\s+value\\s+for"
                    // Oracle package members can be referenced without parentheses (dbms_random.value).
                    + "|\\b(dbms|utl)_\\w+\\.\\w+");
    private static final Pattern COMMIT_OF_ANOTHER = Pattern.compile(
            "^\\s*commit\\s+(?:prepared|(?:work\\s+)?force)\\b");
    private static final Pattern BEGIN_BLOCK = Pattern.compile(
            "^\\s*begin\\s+(?!transaction\\b|tran\\b|work\\b|isolation\\b|read\\b|deferred\\b|immediate\\b|exclusive\\b)\\S");

    /**
     * Comments and string literals blanked, quoting characters around identifiers dropped, lower-cased.
     * {@code null} when a quote or comment is never closed: the text cannot be trusted to be read.
     *
     * @param backslashEscapes MySQL treats {@code \'} inside a string as an escaped quote
     */
    static String strip(String sql, boolean backslashEscapes) {
        return blank(sql, backslashEscapes, false);
    }

    /**
     * As {@link #strip}, but with names left as written, quotes and case included: for working out which table a
     * write names, the way Postgres resolves it. {@code null} under the same conditions.
     */
    static String code(String sql, boolean backslashEscapes) {
        return blank(sql, backslashEscapes, true);
    }

    private static String blank(String sql, boolean backslashEscapes, boolean namesAsWritten) {
        int n = sql.length();
        StringBuilder out = new StringBuilder(n);
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            char next = i + 1 < n ? sql.charAt(i + 1) : '\0';
            if (c == '-' && next == '-') {
                int nl = sql.indexOf('\n', i);
                i = nl < 0 ? n : nl;
                out.append(' ');
            } else if (c == '/' && next == '*') {
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) {
                    return null;
                }
                i = end + 2;
                out.append(' ');
            } else if (c == '\'') {
                int j = i + 1;
                boolean closed = false;
                while (j < n) {
                    char d = sql.charAt(j);
                    if (backslashEscapes && d == '\\') {
                        j += 2;
                        continue;
                    }
                    if (d == '\'') {
                        if (j + 1 < n && sql.charAt(j + 1) == '\'') {
                            j += 2;
                            continue;
                        }
                        closed = true;
                        break;
                    }
                    j++;
                }
                if (!closed) {
                    return null;
                }
                i = j + 1;
                out.append(' ');
            } else if (c == '"' || c == '`') {
                int end = sql.indexOf(c, i + 1);
                if (end < 0) {
                    return null;
                }
                // A quoted identifier is a name: keep it, so a write to "Orders" still names orders.
                String name = sql.substring(i + 1, end);
                if (namesAsWritten) {
                    out.append('"').append(name).append('"');
                } else {
                    out.append(' ').append(name.toLowerCase(Locale.ROOT)).append(' ');
                }
                i = end + 1;
            } else if (c == '$') {
                int tagEnd = sql.indexOf('$', i + 1);
                String tag = tagEnd < 0 ? null : sql.substring(i, tagEnd + 1);
                if (tag != null && tag.matches("\\$[A-Za-z_]*\\$")) {
                    int close = sql.indexOf(tag, tagEnd + 1);
                    if (close < 0) {
                        return null;
                    }
                    i = close + tag.length();
                    out.append(' ');
                } else {
                    out.append(c);
                    i++;
                }
            } else {
                out.append(namesAsWritten ? c : Character.toLowerCase(c));
                i++;
            }
        }
        return out.toString();
    }

    /** Whether {@link #code} holds a single statement (a trailing {@code ;} does not make two). */
    static boolean isSingleStatement(String code) {
        String trimmed = code.strip();
        int semicolon = trimmed.indexOf(';');
        return semicolon < 0 || semicolon == trimmed.length() - 1;
    }

    /** A table name as Postgres resolves it; {@code schema} is {@code null} when the statement did not give one. */
    record TableName(String schema, String table) {
    }

    private static final Pattern TOKEN = Pattern.compile("\"[^\"]*\"|[\\p{L}_][\\p{L}\\p{N}_$]*|\\S");
    // After one of these, the next name (and the next after each comma) stands where a table goes.
    private static final Set<String> BEFORE_TABLE = Set.of("from", "join", "update", "into", "table", "truncate", "copy",
            "merge", "using", "delete", "insert", "replace", "upsert");
    private static final Set<String> BETWEEN = Set.of("only", "if", "not", "exists", "ignore", "low_priority", "delayed",
            "high_priority", "quick", "concurrently", "temp", "temporary", "unlogged", "lateral", "overwrite");
    private static final Set<String> AFTER_TABLES = Set.of("set", "where", "values", "select", "on", "returning", "when",
            "group", "order", "limit", "having", "union", "except", "intersect", "window", "for", "default");

    /**
     * The names in {@link #code} that may be tables: every qualified one wherever it stands, and an unqualified one
     * only where a table goes. Generous on purpose (a column written {@code alias.column} is listed too): the caller
     * keeps the ones it knows to be tables, and one too many costs a cache miss.
     */
    static Set<TableName> tableNames(String code) {
        Set<TableName> out = new LinkedHashSet<>();
        List<String> tokens = new ArrayList<>();
        for (var m = TOKEN.matcher(code); m.find(); ) {
            tokens.add(m.group());
        }
        // Per parenthesis level: inside a list of tables, and expecting a table name next.
        Deque<boolean[]> outer = new ArrayDeque<>();
        boolean inList = false;
        boolean wantName = false;
        for (int i = 0; i < tokens.size(); i++) {
            String token = tokens.get(i);
            if (isName(token)) {
                List<String> parts = new ArrayList<>(List.of(token));
                while (i + 2 < tokens.size() && tokens.get(i + 1).equals(".") && isName(tokens.get(i + 2))) {
                    parts.add(tokens.get(i + 2));
                    i += 2;
                }
                if (parts.size() > 1) {
                    out.add(new TableName(identifier(parts.get(parts.size() - 2)), identifier(parts.get(parts.size() - 1))));
                    wantName = false;
                    continue;
                }
                String word = token.toLowerCase(Locale.ROOT);
                // Listed even when it reads as a keyword: some of those are legal table names.
                if (wantName) {
                    out.add(new TableName(null, identifier(token)));
                }
                if (BEFORE_TABLE.contains(word)) {
                    inList = true;
                    wantName = true;
                } else if (AFTER_TABLES.contains(word)) {
                    inList = false;
                    wantName = false;
                } else if (!BETWEEN.contains(word)) {
                    wantName = false;
                }
            } else if (token.equals(",")) {
                wantName = inList;
            } else if (token.equals("(")) {
                outer.push(new boolean[] {inList, wantName});
                inList = wantName;
            } else if (token.equals(")") && !outer.isEmpty()) {
                inList = outer.pop()[0];
                wantName = false;
            } else if (token.equals(";")) {
                outer.clear();
                inList = false;
                wantName = false;
            } else if (token.equals("=")) {
                inList = false;
                wantName = false;
            }
        }
        return out;
    }

    private static boolean isName(String token) {
        char c = token.charAt(0);
        return Character.isLetter(c) || c == '_' || (c == '"' && token.length() > 2);
    }

    /**
     * The name Postgres resolves an identifier to, given as it is written in the statement: a quoted one keeps its case,
     * an unquoted one folds to lower case. For plain identifiers only (no {@code ""} escapes).
     */
    static String identifier(String written) {
        return written.indexOf('"') >= 0 ? written.replace("\"", "") : written.toLowerCase(Locale.ROOT);
    }

    static boolean backslashEscapes(SourceDialect dialect) {
        return dialect == SourceDialect.MYSQL;
    }

    /** The kind of a statement, and for a READ whether a stored copy may be used. One pass over the text. */
    record Analysis(Kind kind, boolean cacheable) {
    }

    static Kind classify(String sql, SourceDialect dialect) {
        return analyze(sql, dialect).kind();
    }

    static boolean isCacheableRead(String sql, SourceDialect dialect) {
        return analyze(sql, dialect).cacheable();
    }

    static Analysis analyze(String sql, SourceDialect dialect) {
        if (sql == null || sql.isBlank()) {
            return new Analysis(Kind.OTHER, false);
        }
        String clean = strip(sql, backslashEscapes(dialect));
        if (clean == null) {
            // Could not read it. The first word is still trustworthy enough to leave a plain read alone;
            // everything else has to be assumed to change anything.
            String lower = sql.toLowerCase(Locale.ROOT);
            String word = leadingWord(lower);
            if (word != null && (word.equals("select") || word.equals("with") || word.equals("show")
                    || word.equals("explain") || word.equals("set"))) {
                return new Analysis(Kind.OTHER, false);
            }
            Kind byWord = word == null ? null : byLeadingWord(word, lower);
            return new Analysis(byWord == null || byWord == Kind.OTHER || byWord == Kind.READ ? Kind.OPAQUE : byWord, false);
        }
        Kind worst = Kind.OTHER;
        int statements = 0;
        // Split on ';' so "select 1; delete from t" is not mistaken for a read.
        for (String piece : clean.split(";")) {
            if (piece.isBlank()) {
                continue;
            }
            statements++;
            Kind k = classifyOne(piece);
            if (rank(k) > rank(worst)) {
                worst = k;
            }
        }
        boolean cacheable = worst == Kind.READ && statements == 1 && cacheableClean(clean.strip());
        return new Analysis(worst, cacheable);
    }

    private static int rank(Kind k) {
        return switch (k) {
            case OTHER -> 0;
            case READ -> 1;
            case WRITE -> 2;
            case DDL -> 3;
            case OPAQUE -> 4;
        };
    }

    private static Kind classifyOne(String clean) {
        String word = leadingWord(clean);
        if (word == null) {
            return Kind.OPAQUE;
        }
        Kind k = byLeadingWord(word, clean);
        return k == null ? Kind.OTHER : k;
    }

    private static String leadingWord(String clean) {
        var m = LEADING_WORD.matcher(clean);
        return m.find() ? m.group(1) : null;
    }

    private static Kind byLeadingWord(String word, String clean) {
        switch (word) {
            case "insert", "update", "delete", "merge", "replace", "upsert", "truncate", "load", "copy", "refresh":
                return Kind.WRITE;
            case "create", "alter", "drop", "rename", "grant", "revoke", "comment", "flashback", "purge", "audit":
                return Kind.DDL;
            case "call", "exec", "execute", "do", "declare":
                return Kind.OPAQUE;
            case "commit":
                // COMMIT PREPARED (Postgres) and COMMIT FORCE (Oracle) publish the writes of a transaction that may
                // belong to another session, and nothing in the statement says which tables those were.
                return COMMIT_OF_ANOTHER.matcher(clean).find() ? Kind.OPAQUE : Kind.OTHER;
            case "begin":
                return BEGIN_BLOCK.matcher(clean).find() ? Kind.OPAQUE : Kind.OTHER;
            case "with":
                return MUTATING_KEYWORD.matcher(clean).find() ? Kind.WRITE : Kind.READ;
            case "select", "values", "table":
                // SELECT ... INTO creates a table (T-SQL, Postgres) or assigns variables (PL/SQL).
                return INTO.matcher(clean).find() ? Kind.WRITE : Kind.READ;
            default:
                return Kind.OTHER;
        }
    }

    /** One plain SELECT / WITH...SELECT: not a locking read, not SELECT INTO, no writable CTE, no volatile function. */
    private static boolean cacheableClean(String trimmed) {
        if (trimmed.endsWith(";")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        String word = leadingWord(trimmed);
        if (!"select".equals(word) && !"with".equals(word)) {
            return false;
        }
        if (LOCKING.matcher(trimmed).find() || INTO.matcher(trimmed).find() || VOLATILE_CALL.matcher(trimmed).find()) {
            return false;
        }
        return !"with".equals(word) || !MUTATING_KEYWORD.matcher(trimmed).find();
    }
}
