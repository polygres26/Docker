package com.sayonora.warp.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Whether every routine a SELECT visibly calls is a built-in known to change nothing. A function in a SELECT can
 * write, and nothing in the statement says so; running it outside the client's transaction would commit that write
 * behind the client's back. So the answer is an allow-list: a call to anything not listed here, and any text this
 * cannot read, counts as a possible write. A false "no" only costs a connection held until the transaction ends.
 *
 * <p>Lexical, not a parser. What it cannot see: a view, operator or cast that runs a writing function, and a function
 * called without parentheses.
 */
final class ReadOnlyCalls {

    private ReadOnlyCalls() {
    }

    private static Set<String> words(String list) {
        return Set.copyOf(java.util.Arrays.asList(list.strip().split("\\s+")));
    }

    private static final Set<String> BUILTINS = words("""
            count count_big sum avg min max stddev stddev_pop stddev_samp stdev stdevp var varp variance var_pop var_samp
            median mode percentile_cont percentile_disc corr covar_pop covar_samp array_agg string_agg group_concat
            listagg wm_concat json_agg jsonb_agg json_object_agg jsonb_object_agg json_arrayagg json_objectagg xmlagg
            bool_and bool_or every bit_and bit_or bit_xor grouping grouping_id checksum_agg approx_count_distinct
            any_value collect rollup cube
            row_number rank dense_rank ntile lag lead first_value last_value nth_value percent_rank cume_dist
            ratio_to_report first last
            coalesce nullif nvl nvl2 ifnull isnull if iif decode choose greatest least lnnvl nanvl
            cast convert try_cast try_convert parse try_parse to_char to_date to_number to_timestamp to_timestamp_tz
            to_clob to_nchar to_binary_float to_binary_double to_dsinterval to_yminterval treat format str hextoraw
            rawtohex validate_conversion
            upper lower ucase lcase initcap trim ltrim rtrim btrim lpad rpad substr substring substring_index substrb
            instr instrb position locate charindex patindex length len lengthb char_length character_length
            octet_length bit_length datalength concat concat_ws replace regexp_replace regexp_substr regexp_instr
            regexp_like regexp_count regexp_matches regexp_match regexp_split_to_array regexp_split_to_table translate
            left right repeat replicate space reverse ascii chr unicode soundex difference quotename quote_ident
            quote_literal quote_nullable strpos split_part string_to_array array_to_string string_split stuff field
            find_in_set elt make_set export_set hex unhex bin oct to_base64 from_base64 encode decode md5 sha sha1 sha2
            sha224 sha256 sha384 sha512 crc32 hashbytes checksum binary_checksum ora_hash standard_hash compress
            uncompress strcmp overlay normalize formatmessage
            abs ceil ceiling floor round trunc truncate mod power pow sqrt cbrt exp ln log log10 log2 sign pi sin cos tan
            asin acos atan atan2 atn2 cot sinh cosh tanh degrees radians square bitand width_bucket div rand random conv
            remainder gcd lcm
            now sysdate systimestamp current_date current_time current_timestamp localtime localtimestamp getdate
            getutcdate sysdatetime sysutcdatetime sysdatetimeoffset curdate curtime utc_date utc_time utc_timestamp
            unix_timestamp from_unixtime year month day hour minute second quarter week weekday dayname monthname
            dayofmonth dayofweek dayofyear yearweek last_day eomonth next_day add_months months_between date_add
            date_sub adddate subdate addtime subtime datediff datediff_big dateadd datepart datename date_format
            str_to_date time_format timediff timestampadd timestampdiff to_days from_days makedate maketime make_date
            make_time make_timestamp make_interval date_trunc date_part extract age isdate datefromparts
            datetimefromparts datetime2fromparts timefromparts switchoffset todatetimeoffset numtodsinterval
            numtoyminterval new_time from_tz sys_extract_utc tz_offset current_timezone justify_days justify_hours
            justify_interval clock_timestamp statement_timestamp transaction_timestamp timeofday convert_tz period_add
            period_diff sec_to_time time_to_sec microsecond sleep pg_sleep
            json_value json_query json_object json_array json_extract json_unquote json_contains json_contains_path
            json_length json_keys json_search json_type json_valid json_set json_insert json_replace json_remove
            json_merge json_merge_patch json_merge_preserve json_quote json_depth json_pretty json_table json_exists
            openjson isjson json_modify to_json to_jsonb row_to_json array_to_json json_build_object json_build_array
            jsonb_build_object jsonb_build_array jsonb_extract_path jsonb_extract_path_text json_extract_path
            json_extract_path_text jsonb_array_elements jsonb_array_elements_text json_array_elements
            json_array_elements_text jsonb_each json_each jsonb_object_keys json_object_keys jsonb_typeof
            jsonb_array_length json_array_length jsonb_set jsonb_insert jsonb_strip_nulls jsonb_pretty jsonb_path_query
            jsonb_path_exists json_populate_record jsonb_populate_record xmltable xmlelement xmlforest xmlserialize
            xmlparse xmlquery xmlcast xmlexists xmlattributes xmltype extractvalue existsnode multiset match against
            array row unnest generate_series generate_subscripts array_length array_position array_append array_prepend
            array_cat array_remove cardinality
            int integer bigint smallint tinyint mediumint numeric decimal dec number float real double precision money
            smallmoney bit bool boolean char character varchar nvarchar varchar2 nvarchar2 nchar varying text ntext clob
            nclob blob raw binary varbinary date time datetime datetime2 datetimeoffset smalldatetime timestamp interval
            signed unsigned uniqueidentifier xml json jsonb bytea
            version database schema user current_user session_user system_user current_schema current_database
            current_catalog current_schemas connection_id pg_backend_pid current_setting found_rows row_count charset
            collation coercibility db_name db_id user_name user_id suser_name suser_sname suser_id suser_sid schema_name
            schema_id object_id object_name object_schema_name object_definition type_name type_id col_name col_length
            columnproperty objectproperty objectpropertyex indexproperty typeproperty databasepropertyex serverproperty
            connectionproperty sessionproperty app_name host_name host_id has_perms_by_name is_member is_srvrolemember
            is_rolemember original_login error_message error_number xact_state ident_seed ident_incr sys_context userenv
            sys_guid uid pg_table_size pg_relation_size pg_total_relation_size pg_size_pretty pg_database_size
            format_type pg_get_expr pg_get_constraintdef pg_get_indexdef obj_description col_description to_regclass
            has_table_privilege has_schema_privilege pg_typeof
            newid newsequentialid uuid uuid_short gen_random_uuid uuid_generate_v4
            """);

    /** SQL Server catalog procedures drivers call for metadata; they reach here as an EXEC or a procedure RPC. */
    private static final Set<String> CATALOG_PROCEDURES = words("""
            sp_columns sp_columns_100 sp_tables sp_stored_procedures sp_sproc_columns sp_pkeys sp_fkeys sp_statistics
            sp_special_columns sp_server_info sp_datatype_info sp_datatype_info_100 sp_databases sp_table_privileges
            sp_column_privileges
            """);

    private static final Set<String> QUALIFIED_BUILTINS = Set.of("dbms_lob.getlength", "dbms_lob.substr",
            "dbms_lob.instr");

    // methods T-SQL calls on a parenthesised XML expression: (SELECT ... FOR XML PATH(''), TYPE).value(...)
    private static final Set<String> XML_METHODS = Set.of("value", "query", "exist", "nodes");

    // Words that take a parenthesis without being a call, and that no unquoted routine can be named.
    private static final Set<String> CLAUSE_WORDS = words("""
            all and any as between by case distinct else except exists for from group having in intersect is join
            lateral like limit not offset on or order select some then to union using values when where window with
            """);

    private static final Set<String> MYSQL_CLAUSE_WORDS = Set.of("div", "regexp", "rlike", "straight_join", "xor");

    private static final Set<String> NOLOCK_HINTS = Set.of("nolock", "readuncommitted", "readcommitted", "readpast",
            "nowait", "forceseek", "forcescan", "snapshot");

    private static final Set<String> RUNS_A_ROUTINE = Set.of("call", "exec", "execute");

    private static final Pattern NUMBER = Pattern.compile("\\d+(?:e\\d*)?|0x[0-9a-f]*");

    enum Type { WORD, QUOTED, LITERAL, SYMBOL }

    record Token(Type type, String text) {
        boolean is(String s) {
            return (type == Type.WORD || type == Type.SYMBOL) && text.equals(s);
        }

        boolean isName() {
            return type == Type.WORD || type == Type.QUOTED;
        }
    }

    static boolean isCatalogProcedure(String name) {
        String bare = name.substring(name.lastIndexOf('.') + 1);
        return CATALOG_PROCEDURES.contains(bare.replace("[", "").replace("]", "").toLowerCase(Locale.ROOT));
    }

    /** True only for a single statement that can be read and in which every call is a known read-only built-in. */
    static boolean only(SourceDialect dialect, String sql) {
        List<Token> t = tokenize(dialect, sql);
        if (t == null) {
            return false;
        }
        while (!t.isEmpty() && t.get(t.size() - 1).is(";")) {
            t.remove(t.size() - 1);
        }
        boolean forXmlOrJson = false;
        for (int i = 0; i + 1 < t.size(); i++) {
            forXmlOrJson |= t.get(i).is("for") && (t.get(i + 1).is("xml") || t.get(i + 1).is("json"));
        }
        for (int i = 0; i < t.size(); i++) {
            Token token = t.get(i);
            // A second statement, or a routine run without parentheses (T-SQL: SELECT 1 EXEC p).
            if (token.is(";")
                    || token.type == Type.WORD && RUNS_A_ROUTINE.contains(token.text) && !(i > 0 && t.get(i - 1).is("."))) {
                return false;
            }
            if (token.is("(") && i > 0 && t.get(i - 1).isName() && !readOnly(dialect, t, i, forXmlOrJson)) {
                return false;
            }
        }
        return true;
    }

    /** {@code open} is a parenthesis that follows a name: true when that is not a call, or calls a read-only built-in. */
    private static boolean readOnly(SourceDialect dialect, List<Token> t, int open, boolean forXmlOrJson) {
        Token name = t.get(open - 1);
        Token before = open >= 2 ? t.get(open - 2) : null;
        boolean qualified = before != null && before.is(".");
        if (!qualified && name.type == Type.WORD && isClause(dialect, name.text, before, forXmlOrJson)) {
            return true;
        }
        // AS t(a, b) and CAST(x AS numeric(10, 2))
        if (!qualified && before != null && before.is("as")) {
            return true;
        }
        if (isTableHint(dialect, t, open) || isOuterJoinMarker(dialect, t, open) || isDerivedTableAlias(t, open)
                || isCteColumnList(t, open)) {
            return true;
        }
        if (name.type != Type.WORD) {
            return false;
        }
        if (!qualified) {
            return BUILTINS.contains(name.text) || CATALOG_PROCEDURES.contains(name.text);
        }
        Token qualifier = open >= 3 ? t.get(open - 3) : null;
        if (qualifier != null && qualifier.is(")")) {
            return XML_METHODS.contains(name.text);
        }
        if (qualifier == null || qualifier.type != Type.WORD || open >= 4 && t.get(open - 4).is(".")) {
            return false;
        }
        if (qualifier.text.equals("pg_catalog")) {
            return BUILTINS.contains(name.text);
        }
        if (qualifier.text.equals("sys")) {
            return CATALOG_PROCEDURES.contains(name.text);
        }
        return QUALIFIED_BUILTINS.contains(qualifier.text + "." + name.text);
    }

    private static boolean isClause(SourceDialect dialect, String word, Token before, boolean forXmlOrJson) {
        if (CLAUSE_WORDS.contains(word) || dialect == SourceDialect.MYSQL && MYSQL_CLAUSE_WORDS.contains(word)) {
            return true;
        }
        if (before == null) {
            return false;
        }
        return switch (word) {
            case "top" -> before.is("select") || before.is("distinct") || before.is("all");
            case "apply" -> before.is("cross") || before.is("outer");
            case "sets" -> before.is("grouping");
            case "next" -> before.is("fetch");
            case "index", "key" -> before.is("use") || before.is("force") || before.is("ignore");
            case "materialized" -> before.is("as") || before.is("not");
            case "system", "bernoulli" -> before.is("tablesample");
            case "pivot", "unpivot", "partition" -> before.isName() && !CLAUSE_WORDS.contains(before.text);
            case "path" -> before.is("xml") || before.is("json");
            case "root" -> forXmlOrJson;
            case "columns", "passing" -> before.type == Type.LITERAL;
            case "over", "filter", "keep" -> before.is(")");
            case "option" -> dialect == SourceDialect.SQL_SERVER;
            case "minus", "prior" -> dialect == SourceDialect.ORACLE;
            default -> false;
        };
    }

    /** {@code (SELECT ...) d (a, b)}. Only after a derived table: in {@code SELECT TOP (5) f(x)} it is a call. */
    private static boolean isDerivedTableAlias(List<Token> t, int open) {
        if (open < 3 || !t.get(open - 2).is(")")) {
            return false;
        }
        int depth = 0;
        for (int i = open - 2; i >= 0; i--) {
            if (t.get(i).is(")")) {
                depth++;
            } else if (t.get(i).is("(") && --depth == 0) {
                return t.get(i + 1).is("select") || t.get(i + 1).is("values") || t.get(i + 1).is("with");
            }
        }
        return false;
    }

    /** T-SQL's {@code FROM t (NOLOCK)}. */
    private static boolean isTableHint(SourceDialect dialect, List<Token> t, int open) {
        if (dialect != SourceDialect.SQL_SERVER) {
            return false;
        }
        int hints = 0;
        for (int i = open + 1; i < t.size(); i++) {
            Token token = t.get(i);
            if (token.is(")")) {
                return hints > 0;
            }
            if (token.type == Type.WORD && NOLOCK_HINTS.contains(token.text)) {
                hints++;
            } else if (!token.is(",")) {
                return false;
            }
        }
        return false;
    }

    /** Oracle's {@code a.id = b.id (+)}. */
    private static boolean isOuterJoinMarker(SourceDialect dialect, List<Token> t, int open) {
        return dialect == SourceDialect.ORACLE && open + 2 < t.size() && t.get(open + 1).is("+") && t.get(open + 2).is(")");
    }

    /** {@code WITH a (x, y) AS (SELECT ...), b (z) AS (...)}. */
    private static boolean isCteColumnList(List<Token> t, int open) {
        Token before = open >= 2 ? t.get(open - 2) : null;
        if (before == null || !t.get(0).is("with")
                || !(before.is("with") || before.is("recursive") || before.is(","))) {
            return false;
        }
        int i = open + 1;
        while (i + 1 < t.size() && t.get(i).isName() && t.get(i + 1).is(",")) {
            i += 2;
        }
        if (i + 2 >= t.size() || !t.get(i).isName() || !t.get(i + 1).is(")") || !t.get(i + 2).is("as")) {
            return false;
        }
        i += 3;
        while (i < t.size() && (t.get(i).is("not") || t.get(i).is("materialized"))) {
            i++;
        }
        // A query follows. A table function's column definition list, "f() AS (x int)", starts with a column name.
        return i + 1 < t.size() && t.get(i).is("(")
                && (t.get(i + 1).is("select") || t.get(i + 1).is("with") || t.get(i + 1).is("values") || t.get(i + 1).is("("));
    }

    /** Words (lower-cased), quoted identifiers, literals and symbols, comments dropped; {@code null} when the text
     * cannot be read with confidence. */
    private static List<Token> tokenize(SourceDialect dialect, String sql) {
        return tokenize(dialect, sql, false);
    }

    /** @param readExecutableComments read what MySQL runs inside {@code /*! ... *}{@code /} as part of the statement;
     *      otherwise a statement holding such a comment cannot be read with confidence */
    static List<Token> tokenize(SourceDialect dialect, String sql, boolean readExecutableComments) {
        boolean mysql = dialect == SourceDialect.MYSQL;
        List<Token> out = new ArrayList<>();
        int n = sql.length();
        int i = 0;
        boolean inExecutableComment = false;
        while (i < n) {
            char c = sql.charAt(i);
            char next = i + 1 < n ? sql.charAt(i + 1) : '\0';
            if (Character.isWhitespace(c)) {
                i++;
            } else if (inExecutableComment && c == '*' && next == '/') {
                inExecutableComment = false;
                i += 2;
            } else if (mysql && c == '#' || c == '-' && next == '-'
                    && (!mysql || i + 2 >= n || Character.isWhitespace(sql.charAt(i + 2)))) {
                int newline = sql.indexOf('\n', i);
                i = newline < 0 ? n : newline;
            } else if (c == '/' && next == '*') {
                // MySQL runs what is inside /*! ... */ and /*M! ... */.
                if (mysql && (sql.startsWith("!", i + 2) || sql.startsWith("M!", i + 2))) {
                    if (!readExecutableComments) {
                        return null;
                    }
                    inExecutableComment = true;
                    i = sql.indexOf('!', i + 2) + 1;
                    while (i < n && Character.isDigit(sql.charAt(i))) {
                        i++; // the server version the contents are for
                    }
                    continue;
                }
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) {
                    return null;
                }
                i = end + 2;
            } else if (c == '\'' || c == '"' || c == '`' || c == '[' && dialect == SourceDialect.SQL_SERVER) {
                int end = closingQuote(sql, i, c == '[' ? ']' : c, mysql && (c == '\'' || c == '"'));
                if (end < 0) {
                    return null;
                }
                out.add(c == '\'' ? new Token(Type.LITERAL, "")
                        : new Token(Type.QUOTED, sql.substring(i + 1, end).toLowerCase(Locale.ROOT)));
                i = end + 1;
            } else if (c == '$' && next == '$') {
                return null;
            } else if (isWordChar(c)) {
                int j = i + 1;
                while (j < n && isWordChar(sql.charAt(j))) {
                    j++;
                }
                String word = sql.substring(i, j).toLowerCase(Locale.ROOT);
                if (dialect == SourceDialect.ORACLE && (word.equals("q") || word.equals("nq"))
                        && j + 1 < n && sql.charAt(j) == '\'') {
                    // q'[it's]': the literal ends at the matching delimiter followed by a quote
                    char delimiter = sql.charAt(j + 1);
                    int at = "[{(<".indexOf(delimiter);
                    int end = sql.indexOf((at < 0 ? delimiter : "]})>".charAt(at)) + "'", j + 2);
                    if (end < 0) {
                        return null;
                    }
                    out.add(new Token(Type.LITERAL, ""));
                    i = end + 2;
                } else {
                    out.add(new Token(NUMBER.matcher(word).matches() ? Type.LITERAL : Type.WORD, word));
                    i = j;
                }
            } else {
                out.add(new Token(Type.SYMBOL, String.valueOf(c)));
                i++;
            }
        }
        return out;
    }

    private static boolean isWordChar(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '$' || c == '#' || c == '@';
    }

    private static int closingQuote(String sql, int open, char close, boolean backslashEscapes) {
        for (int i = open + 1; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (backslashEscapes && c == '\\') {
                i++;
            } else if (c == close) {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == close) {
                    i++;
                } else {
                    return i;
                }
            }
        }
        return -1;
    }
}
