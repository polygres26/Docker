package com.sayonora.warp.cluster;

import com.sayonora.warp.core.SourceDialect;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * {@code WARP_CACHE_PROCEDURE_TABLES}: what each stored procedure or function writes, so calling it
 * invalidates those tables instead of everything (a procedure) or nothing (a function in a SELECT):
 *
 * <pre>bump_orders=orders,order_items; audit.log_read=none; nightly_rebuild=*</pre>
 *
 * <p>A name without a schema matches that routine in any schema. A few read-only system procedures that
 * drivers and tools call constantly are listed as {@code none} out of the box; an entry of the same
 * name replaces them.
 */
public final class ProcedureTables {

    private static final String NAME = "[a-z_][\\w$#]*(?:\\.[a-z_][\\w$#]*)*";
    private static final Pattern CALL = Pattern.compile("call\\s+(" + NAME + ")\\s*(\\(.*\\))", Pattern.DOTALL);
    private static final Pattern EXEC = Pattern.compile(
            "exec(?:ute)?\\s+(?:@\\w+\\s*=\\s*)?(" + NAME + ")(?![\\w$#.(])(.*)", Pattern.DOTALL);
    private static final Pattern BLOCK_CALL = Pattern.compile(
            "(?:(?:\\?|:\\w+)\\s*:=\\s*)?(" + NAME + ")\\s*(\\(.*\\))?", Pattern.DOTALL);
    private static final Pattern MORE_WORK = Pattern.compile(
            "\\b(exec|execute|call|begin|insert|update|delete|merge|declare)\\b");
    private static final Pattern HARMLESS = Pattern.compile("commit|set\\s+nocount\\s+(on|off)");
    private static final Set<String> PLSQL_KEYWORDS = Set.of("if", "for", "while", "loop", "select", "insert", "update",
            "delete", "merge", "declare", "begin", "end", "execute", "open", "close", "fetch", "return", "raise", "case",
            "goto", "forall", "lock", "savepoint", "rollback", "set", "pragma", "exit", "continue", "pipe", "with");

    private static final List<String> READ_ONLY_SYSTEM = List.of(
            "sp_help", "sp_helptext", "sp_columns", "sp_columns_100", "sp_tables", "sp_stored_procedures",
            "sp_sproc_columns", "sp_pkeys", "sp_fkeys", "sp_statistics", "sp_special_columns", "sp_server_info",
            "sp_describe_first_result_set", "sp_describe_undeclared_parameters", "sp_datatype_info",
            "sp_datatype_info_100", "sp_who", "sp_who2", "sp_databases", "sp_table_privileges", "sp_column_privileges",
            "dbms_output.enable", "dbms_output.disable", "dbms_output.put", "dbms_output.put_line",
            "dbms_output.new_line", "dbms_output.get_line", "dbms_output.get_lines",
            "dbms_application_info.set_module", "dbms_application_info.set_action",
            "dbms_application_info.set_client_info", "dbms_application_info.read_module");

    /** Tables a call writes; {@code everything} when it may write any. */
    record Effect(Set<String> tables, boolean everything) {
        static final Effect NONE = new Effect(Set.of(), false);

        Effect plus(Effect other) {
            if (other.tables.isEmpty() && !other.everything) {
                return this;
            }
            Set<String> all = new LinkedHashSet<>(tables);
            all.addAll(other.tables);
            return new Effect(all, everything || other.everything);
        }
    }

    private record Function(String bare, Pattern call, Effect effect) {
    }

    private static final Pattern AROUND_DOT = Pattern.compile("\\s*\\.\\s*");

    private final Map<String, Effect> byName;
    private final List<Function> configured;

    private ProcedureTables(Map<String, Effect> user) {
        Map<String, Effect> all = new HashMap<>();
        for (String name : READ_ONLY_SYSTEM) {
            all.put(name, Effect.NONE);
        }
        all.putAll(user);
        this.byName = Map.copyOf(all);
        List<Function> functions = new ArrayList<>();
        user.forEach((name, effect) -> functions.add(new Function(name.substring(name.lastIndexOf('.') + 1),
                Pattern.compile("(?<![\\w$#.])(?:[\\w$#]+\\.)*" + Pattern.quote(name) + "\\s*\\("), effect)));
        this.configured = List.copyOf(functions);
    }

    /** @throws IllegalArgumentException the setting cannot be read: better not to start than to guess */
    public static ProcedureTables parse(String spec) {
        Map<String, Effect> user = new LinkedHashMap<>();
        if (spec != null) {
            for (String entry : spec.split(";")) {
                if (entry.isBlank()) {
                    continue;
                }
                int eq = entry.indexOf('=');
                String name = eq < 0 ? null : CacheCommands.normalizeName(entry.substring(0, eq));
                if (name == null) {
                    throw invalid(entry, "expected routine=table[,table...], routine=none or routine=*");
                }
                Set<String> tables = new LinkedHashSet<>();
                boolean everything = false;
                String[] values = entry.substring(eq + 1).split(",", -1);
                for (String value : values) {
                    String v = value.trim();
                    if (v.equals("*")) {
                        everything = true;
                    } else if (!v.equalsIgnoreCase("none")) {
                        String table = CacheCommands.normalizeName(v);
                        if (table == null) {
                            throw invalid(entry, "'" + v + "' is not a table name");
                        }
                        tables.add(table);
                    } else if (values.length > 1) {
                        throw invalid(entry, "'none' cannot be combined with tables");
                    }
                }
                user.merge(name, new Effect(tables, everything), Effect::plus);
            }
        }
        return new ProcedureTables(user);
    }

    private static IllegalArgumentException invalid(String entry, String why) {
        return new IllegalArgumentException("WARP_CACHE_PROCEDURE_TABLES entry '" + entry.trim() + "': " + why);
    }

    /** A cheap test on the raw text, so that statements naming no configured routine cost nothing more. */
    boolean mightMention(String sql) {
        for (Function f : configured) {
            String name = f.bare();
            for (int i = 0, last = sql.length() - name.length(); i <= last; i++) {
                if (sql.regionMatches(true, i, name, 0, name.length())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** @return {@code null} when nothing is known about the routine */
    Effect forCall(String routine) {
        String name = CacheCommands.normalizeName(routine);
        // The most specific entry wins: schema.name before name.
        while (name != null) {
            Effect effect = byName.get(name);
            if (effect != null) {
                return effect;
            }
            int dot = name.indexOf('.');
            name = dot < 0 ? null : name.substring(dot + 1);
        }
        return null;
    }

    /**
     * A statement's text as the matching below reads it: comments and string literals blanked,
     * identifier quoting removed, lower-case. {@code null} when the text cannot be read.
     */
    static String code(String sql, SourceDialect dialect) {
        String clean = CacheSql.strip(sql, CacheSql.backslashEscapes(dialect));
        if (clean == null) {
            return null;
        }
        if (dialect == SourceDialect.SQL_SERVER) {
            clean = clean.replace('[', ' ').replace(']', ' ');
        }
        return AROUND_DOT.matcher(clean).replaceAll(".").strip();
    }

    /**
     * What a statement that consists of nothing but calls of known routines writes.
     *
     * @param code see {@link #code}
     * @return {@code null} if any part of it is something else, or calls a routine nothing is known about
     */
    Effect coverCalls(String code) {
        if (code == null) {
            return null;
        }
        List<String> pieces = new ArrayList<>();
        for (String piece : code.split(";")) {
            if (!piece.isBlank()) {
                pieces.add(piece.strip());
            }
        }
        if (pieces.isEmpty()) {
            return null;
        }
        boolean block = pieces.size() > 1 && pieces.get(0).matches("(?s)begin\\s.*")
                && pieces.get(pieces.size() - 1).equals("end");
        if (block) {
            pieces.set(0, pieces.get(0).substring("begin".length()).strip());
            pieces.remove(pieces.size() - 1);
        }
        Effect total = Effect.NONE;
        for (String piece : pieces) {
            if (HARMLESS.matcher(piece).matches() || (block && piece.equals("null"))) {
                continue;
            }
            String routine = block ? blockRoutine(piece) : routine(piece);
            Effect effect = routine == null ? null : forCall(routine);
            if (effect == null) {
                return null;
            }
            total = total.plus(effect);
        }
        return total;
    }

    private static String routine(String piece) {
        Matcher m = CALL.matcher(piece);
        if (m.matches()) {
            return isOneGroup(m.group(2)) ? m.group(1) : null;
        }
        m = EXEC.matcher(piece);
        return m.matches() && !MORE_WORK.matcher(m.group(2)).find() ? m.group(1) : null;
    }

    private static String blockRoutine(String piece) {
        Matcher m = BLOCK_CALL.matcher(piece);
        if (!m.matches() || PLSQL_KEYWORDS.contains(m.group(1))) {
            return null;
        }
        return m.group(2) == null || isOneGroup(m.group(2)) ? m.group(1) : null;
    }

    /** Whether the text is one parenthesised group: {@code (a, f(b))}, not {@code (a) x := (b)}. */
    private static boolean isOneGroup(String parenthesised) {
        int depth = 0;
        for (int i = 0; i < parenthesised.length(); i++) {
            char c = parenthesised.charAt(i);
            if (c == '(') {
                depth++;
            } else if (c == ')' && --depth == 0) {
                return i == parenthesised.length() - 1;
            }
        }
        return false;
    }

    /** What the configured routines that appear anywhere in a statement, as {@code name(...)}, write. */
    Effect functionsMentioned(String code) {
        Effect total = Effect.NONE;
        if (code != null) {
            for (Function f : configured) {
                if (f.call().matcher(code).find()) {
                    total = total.plus(f.effect());
                }
            }
        }
        return total;
    }
}
