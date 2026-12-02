package com.sayonora.warp.orawire.translator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class BindVariableRewriterTest {

    @Test
    void bindsBecomePlaceholders() {
        BindVariableRewriter.Result r = BindVariableRewriter.rewrite("select :a, :b, :a from t where x = ':c'");
        assertEquals("select ?, ?, ? from t where x = ':c'", r.sql());
        assertArrayEquals(new int[] {0, 1, 0}, r.placeholderToBindIndex());
    }

    @Test
    void aColonInACommentOrQuotedNameIsNotABind() {
        String sql = "select fn(:1) /* warp:invalidate(orders) */ as \"a:b\" -- at 10:30\n from dual where y = :2 -- :x";
        BindVariableRewriter.Result r = BindVariableRewriter.rewrite(sql);
        assertEquals("select fn(?) /* warp:invalidate(orders) */ as \"a:b\" -- at 10:30\n from dual where y = ? -- :x", r.sql());
        assertArrayEquals(new int[] {0, 1}, r.placeholderToBindIndex());
    }

    @Test
    void anUnclosedCommentIsLeftAlone() {
        assertEquals("select 1 /* :a", BindVariableRewriter.rewrite("select 1 /* :a").sql());
    }
}
