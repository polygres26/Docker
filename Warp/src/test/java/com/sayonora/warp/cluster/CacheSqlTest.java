package com.sayonora.warp.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sayonora.warp.cluster.CacheSql.Kind;
import com.sayonora.warp.cluster.CacheSql.TableName;
import com.sayonora.warp.core.SourceDialect;
import java.util.Set;
import org.junit.jupiter.api.Test;

/** The lexical analysis behind the cache: what is a read, what is a write, what is opaque, what is safe to cache. */
class CacheSqlTest {

    private static Kind kind(String sql) {
        return CacheSql.classify(sql, SourceDialect.POSTGRES);
    }

    private static boolean cacheable(String sql) {
        return CacheSql.isCacheableRead(sql, SourceDialect.POSTGRES);
    }

    @Test
    void classifiesTheWriteForms() {
        for (String sql : new String[] {"insert into t values (1)", "UPDATE t SET a=1", "delete from t", "merge into t using s on 1=1 when matched then delete",
            "replace into t values (1)", "truncate t", "truncate table t", "copy t from stdin", "refresh materialized view t",
            "with m as (delete from t returning *) select * from m", "select * into backup from t"}) {
            assertEquals(Kind.WRITE, kind(sql), sql);
        }
    }

    @Test
    void classifiesDdlAndOpaqueCalls() {
        for (String sql : new String[] {"create table t (a int)", "alter table t add b int", "drop table t", "grant select on t to u", "comment on table t is 'x'"}) {
            assertEquals(Kind.DDL, kind(sql), sql);
        }
        for (String sql : new String[] {"call p()", "exec p", "execute p", "do $$ begin end $$", "declare x int; begin null; end;", "begin p; end;",
                "commit prepared 'tx-1'", "COMMIT  PREPARED 'tx-1';",
                "commit force '1.2.3'", "commit work force '1.2.3'"}) {
            assertEquals(Kind.OPAQUE, kind(sql), sql);
        }
    }

    @Test
    void readsAndNonDataStatements() {
        assertEquals(Kind.READ, kind("select 1"));
        assertEquals(Kind.READ, kind("  (select 1) union (select 2)"));
        assertEquals(Kind.READ, kind("with a as (select 1) select * from a"));
        for (String sql : new String[] {"set search_path = x", "show tables", "explain select 1", "commit", "commit work", "commit comment 'force'", "begin", "begin transaction", "rollback",
                "rollback prepared 'tx-1'", ""}) {
            assertEquals(Kind.OTHER, kind(sql), "'" + sql + "'");
        }
    }

    @Test
    void theWorstStatementOfSeveralWins() {
        assertEquals(Kind.WRITE, kind("select 1; update t set a = 1"));
        assertEquals(Kind.OPAQUE, kind("select 1; call p()"));
        assertEquals(Kind.DDL, kind("update t set a = 1; create index i on t (a)"));
    }

    @Test
    void keywordsInsideLiteralsAndCommentsDoNotCount() {
        assertEquals(Kind.READ, kind("select 'delete from t; drop table t' as s -- update t"));
        assertEquals(Kind.READ, kind("/* call p() */ select 1"));
        assertTrue(cacheable("select 'for update' from t"));
        assertEquals(Kind.WRITE, kind("/* leading comment */ update t set a = 1"));
    }

    @Test
    void textThatCannotBeReadIsNeverTrusted() {
        assertNull(CacheSql.strip("select 'oops", false));
        assertNull(CacheSql.strip("select /* oops", false));
        assertEquals(Kind.WRITE, kind("update t set a = 'unterminated"), "still an UPDATE: invalidation then works from the raw text");
        assertEquals(Kind.OPAQUE, kind("call p('unterminated"), "an unreadable call may have changed anything");
        assertEquals(Kind.OPAQUE, kind("'unterminated"), "and so may text with no recognisable first word");
        assertEquals(Kind.OTHER, kind("select 'unterminated"), "an unreadable SELECT is simply left alone");
        assertFalse(cacheable("select 'unterminated"));
    }

    @Test
    void mysqlBackslashEscapesAreHonouredOnlyForMysql() {
        String sql = "select * from t where name = 'O\\'Brien'";
        assertTrue(CacheSql.isCacheableRead(sql, SourceDialect.MYSQL), "\\' is an escaped quote in MySQL");
        assertFalse(CacheSql.isCacheableRead(sql, SourceDialect.POSTGRES), "in standard SQL the string ends at \\ and a second quote opens; unreadable, so not cached");
    }

    @Test
    void quotedIdentifiersKeepTheirNames() {
        String stripped = CacheSql.strip("update \"Orders\" set a = 1", false);
        assertTrue(stripped.contains("orders") && !stripped.contains("\""), stripped);
        assertTrue(CacheSql.strip("update `Orders` set a=1", true).contains("orders"));
    }

    private static Set<TableName> tableNames(String sql) {
        return CacheSql.tableNames(CacheSql.code(sql, false));
    }

    private static TableName name(String schema, String table) {
        return new TableName(schema, table);
    }

    @Test
    void tableNamesAreResolvedAsPostgresDoes() {
        assertTrue(tableNames("UPDATE \"test\".\"userProfiles\" SET a = 1").contains(name("test", "userProfiles")));
        assertTrue(tableNames("update Test.Orders set a = 1").contains(name("test", "orders")));
        assertTrue(tableNames("/* leading comment */ update only Orders set a = 1").contains(name(null, "orders")));
        assertTrue(tableNames("with d as (delete from orders where a = 1 returning *) select * from d").contains(name(null, "orders")));
        assertTrue(tableNames("truncate table a, \"B\" restart identity").containsAll(Set.of(name(null, "a"), name(null, "B"))));
        assertTrue(tableNames("delete from a x using b y, c where x.id = y.id").containsAll(Set.of(name(null, "a"), name(null, "b"), name(null, "c"))));
        assertTrue(tableNames("select * into backup from (a join b on a.id = b.id)")
                .containsAll(Set.of(name(null, "backup"), name(null, "a"), name(null, "b"))));
    }

    @Test
    void namesThatCannotBeTablesAreLeftOut() {
        Set<TableName> insert = tableNames("insert into a (col_one, col_two) values (1, 'update b')");
        assertTrue(insert.contains(name(null, "a")), insert.toString());
        assertFalse(insert.stream().anyMatch(n -> n.table().startsWith("col_") || n.table().equals("b")), insert.toString());
        Set<TableName> update = tableNames("update a set status = 'x', total = (select max(v) from c) where kind = 1 -- update b");
        assertTrue(update.containsAll(Set.of(name(null, "a"), name(null, "c"))), update.toString());
        assertFalse(update.stream().anyMatch(n -> Set.of("status", "total", "kind", "b").contains(n.table())), update.toString());
    }

    @Test
    void oneStatementIsToldFromSeveral() {
        assertTrue(CacheSql.isSingleStatement(CacheSql.code("update a set x = ';' ;", false)));
        assertFalse(CacheSql.isSingleStatement(CacheSql.code("update a set x = 1; delete from b where id = ?", false)));
    }

    @Test
    void cacheableReads() {
        assertTrue(cacheable("select a, b from t where id = ?"));
        assertTrue(cacheable("select a from t;"));
        assertTrue(cacheable("with x as (select 1) select * from x"));
        assertTrue(cacheable("select now(), current_timestamp from t"), "time functions are bounded by the TTL, like any cached answer");
        assertTrue(cacheable("select a from sp_orders"), "a table named like a procedure family is only a call when it is called");
        assertTrue(cacheable("select lo_orderkey from lineorder"));
    }

    @Test
    void readsThatMustNotBeCached() {
        for (String sql : new String[] {
            "select a from t for update", "select a from t for no key update", "select a from t for share", "select a from t lock in share mode",
            "select a from t with (updlock)", "select a into x from t", "select nextval('s')", "select s.nextval from dual", "select next value for s",
            "select random()", "select rand()", "select newid()", "select gen_random_uuid()", "select sys_guid() from dual", "select last_insert_id()",
            "select @@identity", "select scope_identity()", "select pg_advisory_lock(1)", "select dbms_random.value from dual", "select sp_who()",
            "select 1; select 2", "with x as (insert into t values (1) returning *) select * from x", "values (1)", "show tables"}) {
            assertFalse(cacheable(sql), sql);
        }
    }
}
