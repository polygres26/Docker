package com.sayonora.warp.core;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class SqlKeywordsTest {

    private static String postgres(String sql) {
        return SqlKeywords.leading(sql, SourceDialect.POSTGRES);
    }

    @Test
    void bareStatement() {
        assertEquals("UPDATE", postgres("update t set a = 1"));
        assertEquals("INSERT", postgres("  \n\tInsert INTO t VALUES (1)"));
        assertEquals("VACUUM", postgres("vacuum;"));
    }

    @Test
    void leadingCommentsAreSkipped() {
        assertEquals("UPDATE", postgres("/* app */ UPDATE t SET a = 1"));
        assertEquals("DELETE", postgres("-- app\nDELETE FROM t"));
        assertEquals("DELETE", postgres("-- app\r\nDELETE FROM t"));
        assertEquals("INSERT", postgres("  /* a */\n-- b\n\t/* c */INSERT INTO t VALUES (1)"));
        assertEquals("UPDATE", postgres("/* select\n insert */ UPDATE t SET a = 1"));
        assertEquals("UPDATE", postgres("/**/UPDATE t SET a = 1"));
    }

    @Test
    void commentGluedToTheVerbIsNotPartOfIt() {
        assertEquals("UPDATE", postgres("UPDATE/*c*/t SET a = 1"));
        assertEquals("DELETE", postgres("DELETE--c\nFROM t"));
    }

    @Test
    void postgresAndSqlServerNestBlockComments() {
        String sql = "/* outer /* inner */ select */ UPDATE t SET a = 1";
        assertEquals("UPDATE", postgres(sql));
        assertEquals("UPDATE", SqlKeywords.leading(sql, SourceDialect.SQL_SERVER));
    }

    @Test
    void oracleBlockCommentsEndAtTheFirstTerminator() {
        assertEquals("UPDATE", SqlKeywords.leading("/* a /* b */ UPDATE t SET a = 1", SourceDialect.ORACLE));
    }

    private static String verb(String sql) {
        return SqlKeywords.verb(sql, SourceDialect.POSTGRES);
    }

    @Test
    void verbWithoutAWithClauseIsTheLeadingKeyword() {
        assertEquals("UPDATE", verb("/* app */ UPDATE t SET a = 1"));
        assertEquals("MERGE", verb("merge into t using s on t.id = s.id when matched then delete"));
        assertEquals("CREATE", verb("CREATE TABLE t AS WITH x AS (SELECT 1) SELECT * FROM x"));
        assertEquals("", verb("-- nothing"));
    }

    @Test
    void verbLooksThroughAWithClause() {
        assertEquals("UPDATE", verb("WITH x AS (SELECT 1) UPDATE t SET a = 1"));
        assertEquals("INSERT", verb("with recursive n(i) as (select 1 union all select i + 1 from n) insert into t select i from n"));
        assertEquals("INSERT", verb("WITH gone AS (DELETE FROM a RETURNING *) INSERT INTO b SELECT * FROM gone"));
        assertEquals("DELETE", verb("WITH a AS (SELECT 1), b(c, d) AS NOT MATERIALIZED (SELECT (1), 2)DELETE FROM t"));
        assertEquals("MERGE", verb("WITH s AS (SELECT 1) MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE"));
        assertEquals("SELECT", verb("WITH x AS (UPDATE t SET a = 1 RETURNING *) SELECT * FROM x"));
        assertEquals("UPDATE", verb("/* a */ WITH x AS (SELECT 1) -- delete\n /* insert */ UPDATE t SET a = 1"));
    }

    @Test
    void namesInAWithClauseMayBeSpelledLikeVerbs() {
        assertEquals("DELETE", verb("WITH update AS (SELECT 1), insert AS (SELECT 2) DELETE FROM t"));
        assertEquals("DELETE", verb("WITH RECURSIVE merge AS (SELECT 1) DELETE FROM t"));
        assertEquals("UPDATE", verb("WITH x AS (SELECT 1) SEARCH DEPTH FIRST BY delete SET insert UPDATE t SET a = 1"));
        assertEquals("UPDATE", verb("WITH x AS (SELECT 1) CYCLE delete, merge SET insert USING select UPDATE t SET a = 1"));
        assertEquals("UPDATE", verb("WITH \"delete\" AS (SELECT 1) UPDATE t SET a = 1"));
        assertEquals("UPDATE", verb("WITH delete_log AS (SELECT 1) UPDATE t SET a = 1"));
    }

    @Test
    void textInsideAWithClauseCannotPoseAsTheVerb() {
        assertEquals("UPDATE", verb("WITH x AS (SELECT ') delete ''(', \") insert\" FROM t) UPDATE t SET a = 1"));
        assertEquals("UPDATE", verb("WITH x AS (SELECT E'it\\'s ) delete', e'\\\\') UPDATE t SET a = 1"));
        assertEquals("UPDATE", verb("WITH x AS (SELECT $$ ) delete $$, $q$ $$ ) insert $q$, $1) UPDATE t SET a = $2"));
        assertEquals("UPDATE", verb("WITH x AS (SELECT 1 /* ) delete /* nested */ ) */) UPDATE t SET a = 1"));
        // a backslash is an ordinary character outside an E'' string
        assertEquals("UPDATE", verb("WITH x AS (SELECT 'C:\\') UPDATE t SET a = 1"));
    }

    @Test
    void aWithClauseThatCannotBeFollowedKeepsItsOwnName() {
        assertEquals("WITH", verb("WITH x AS (SELECT 'never closed) UPDATE t SET a = 1"));
        assertEquals("WITH", verb("WITH x AS (SELECT 1"));
        assertEquals("WITH", verb("WITH x AS (SELECT 1) (SELECT 2)"));
    }

    @Test
    void nothingToFind() {
        assertEquals("", postgres(""));
        assertEquals("", postgres("   "));
        assertEquals("", postgres("/* only a comment */"));
        assertEquals("", postgres("-- only a comment"));
        assertEquals("", postgres("/* never closed UPDATE t"));
        assertEquals("", postgres("(SELECT 1)"));
        assertEquals("", postgres("- not a comment"));
        assertEquals("", postgres("/ not a comment"));
    }

    private static String blank(String sql, SourceDialect dialect) {
        String out = SqlKeywords.blankComments(sql, dialect);
        assertEquals(sql.length(), out.length(), "positions must not move: " + sql);
        return out.replaceAll(" +", " ").strip();
    }

    private static void untouched(String sql, SourceDialect dialect) {
        assertEquals(sql, SqlKeywords.blankComments(sql, dialect));
    }

    @Test
    void commentsAreBlankedWhereverTheyAre() {
        assertEquals("SELECT a FROM t", blank("/* it's */ SELECT a/*x*/FROM t -- y?", SourceDialect.POSTGRES));
        assertEquals("SELECT a \n \n FROM t", blank("SELECT a -- x\n/* y\n z */FROM t", SourceDialect.POSTGRES));
        assertEquals("SELECT 1", blank("SELECT 1 /* never closed", SourceDialect.POSTGRES));
        String bare = "SELECT a - 1 / 2 FROM t";
        assertSame(bare, SqlKeywords.blankComments(bare, SourceDialect.POSTGRES));
    }

    @Test
    void quotedTextIsNotAComment() {
        for (SourceDialect dialect : SourceDialect.values()) {
            untouched("SELECT '-- a', 'it''s /* b */', \"c--d\", `e/*f*/` FROM t", dialect);
            untouched("SELECT 'never closed -- a", dialect);
        }
        untouched("SELECT [a--b], [c]]/*d] FROM t", SourceDialect.SQL_SERVER);
        untouched("SELECT $$ -- a $$, $tag$ /* b */ $$ $tag$, E'it\\'s -- c' FROM t", SourceDialect.POSTGRES);
        untouched("SELECT q'[it's -- a]', nq'{b' /* c */}', Q'!d'--!' FROM t", SourceDialect.ORACLE);
        untouched("SELECT 'it\\'s -- a', \"b\\\" # c\" FROM t", SourceDialect.MYSQL);
        // and what follows the quoted text is still read
        assertEquals("SELECT $1, a$b, $$x$$", blank("SELECT $1, a$b, $$x$$ -- y", SourceDialect.POSTGRES));
        assertEquals("SELECT 'a\\'", blank("SELECT 'a\\' -- b", SourceDialect.POSTGRES));
        assertEquals("SELECT q'[a]' FROM t", blank("SELECT q'[a]' /* it's */ FROM t", SourceDialect.ORACLE));
    }

    @Test
    void blankingFollowsTheDialectsOwnCommentRules() {
        assertEquals("SELECT 1", blank("/* a /* b */ c */ SELECT 1", SourceDialect.POSTGRES));
        assertEquals("SELECT 1", blank("/* a /* b */ c */ SELECT 1", SourceDialect.SQL_SERVER));
        assertEquals("c */ SELECT 1", blank("/* a /* b */ c */ SELECT 1", SourceDialect.ORACLE));
        assertEquals("SELECT 1 \nFROM t", blank("SELECT 1 # it's\nFROM t -- x", SourceDialect.MYSQL));
        untouched("SELECT 5--1", SourceDialect.MYSQL);
        untouched("SELECT * FROM #temp", SourceDialect.SQL_SERVER);
        assertEquals("SELECT 5", blank("SELECT 5--1", SourceDialect.POSTGRES));
    }

    @Test
    void mysqlHasHashCommentsAndWantsABlankAfterTwoDashes() {
        assertEquals("SELECT", SqlKeywords.leading("# app's\nselect 1", SourceDialect.MYSQL));
        assertEquals("SELECT", SqlKeywords.leading("--\tapp\nselect 1", SourceDialect.MYSQL));
        assertEquals("", SqlKeywords.leading("--app\nselect 1", SourceDialect.MYSQL));
        assertEquals("", postgres("# not a comment\nselect 1"));
    }
}
