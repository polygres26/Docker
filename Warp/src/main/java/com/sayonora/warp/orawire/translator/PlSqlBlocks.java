package com.sayonora.warp.orawire.translator;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Reads as much of a PL/SQL anonymous block as is needed to decide whether orawire may run it. orawire runs
 * blocks outside the pipeline's backend, and the only block the SQL firewall and access control can judge
 * from its text is a single call: anything else may hold statements their rules do not read. So {@link
 * #singleCall} accepts exactly that shape and nothing it is unsure about.
 */
public final class PlSqlBlocks {

    /**
     * A block that is one call and nothing else: {@code BEGIN [:r :=] name[.name...][(...)]; END;}.
     *
     * @param name the called routine's name parts as written, without quotes
     * @param quoted whether any name part is a quoted identifier
     * @param returnBind the result is assigned to a bind variable ({@code :1 := f(...)})
     * @param parenthesized an argument list is written, possibly an empty one
     * @param argumentCount number of top-level arguments
     * @param plainBindArguments every argument is a bare bind variable
     */
    public record Call(List<String> name, boolean quoted, boolean returnBind, boolean parenthesized,
            int argumentCount, boolean plainBindArguments) {
    }

    // Words that begin a PL/SQL statement, so are never the name of a called routine: "DELETE (...)" is not a call.
    private static final Set<String> STATEMENT_KEYWORDS = Set.of(
            "alter", "begin", "call", "case", "close", "commit", "continue", "create", "declare", "delete", "drop",
            "end", "execute", "exit", "fetch", "for", "forall", "goto", "grant", "if", "insert", "lock", "loop",
            "merge", "null", "open", "pipe", "raise", "return", "revoke", "rollback", "savepoint", "select", "set",
            "truncate", "update", "while", "with");

    private PlSqlBlocks() {
    }

    /**
     * Whether Oracle would read this as an anonymous block. Deliberately generous (comments and labels may come
     * first, and the rest need not be well formed): what is recognised here is held to {@link #singleCall}'s
     * standard instead of going through the pipeline as an ordinary statement.
     */
    public static boolean isBlock(String sql) {
        return sql != null && (startsBlock(sql, true) || startsBlock(sql, false));
    }

    private static boolean startsBlock(String sql, boolean carriageReturnEndsComment) {
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            if (Character.isWhitespace(c) || Character.isSpaceChar(c) || Character.isISOControl(c)
                    || Character.getType(c) == Character.FORMAT) {
                i++;
            } else if (sql.startsWith("--", i)) {
                while (i < n && sql.charAt(i) != '\n' && !(carriageReturnEndsComment && sql.charAt(i) == '\r')) {
                    i++;
                }
            } else if (sql.startsWith("/*", i)) {
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) {
                    return false;
                }
                i = end + 2;
            } else {
                // "<<": a label, which no SQL statement starts with.
                return sql.startsWith("<<", i) || sql.regionMatches(true, i, "BEGIN", 0, 5)
                        || sql.regionMatches(true, i, "DECLARE", 0, 7);
            }
        }
        return false;
    }

    /** {@code null} unless the whole text is a block holding a single call. */
    public static Call singleCall(String sql) {
        List<Token> tokens = sql == null ? null : tokenize(sql);
        if (tokens == null) {
            return null;
        }
        Cursor c = new Cursor(tokens);
        if (!c.word("begin")) {
            return null;
        }
        boolean returnBind = c.next(Type.BIND) != null;
        if (returnBind && !c.punct(":=")) {
            return null;
        }
        List<String> name = new ArrayList<>();
        boolean quoted = false;
        do {
            Token part = c.next(Type.WORD);
            if (part != null) {
                if (!Character.isLetter(part.text.charAt(0))
                        || (name.isEmpty() && STATEMENT_KEYWORDS.contains(part.text.toLowerCase(Locale.ROOT)))) {
                    return null;
                }
            } else {
                part = c.next(Type.QUOTED);
                if (part == null) {
                    return null;
                }
                quoted = true;
            }
            name.add(part.text);
        } while (c.punct("."));

        boolean parenthesized = c.punct("(");
        int arguments = 0;
        boolean plainBinds = true;
        if (parenthesized && !c.punct(")")) {
            int depth = 0;
            int length = 0;
            boolean bind = false;
            while (true) {
                Token t = c.next();
                // No statement can hide in an argument list that holds no statement terminator.
                if (t == null || t.is(";")) {
                    return null;
                }
                if (depth == 0 && (t.is(",") || t.is(")"))) {
                    if (length == 0) {
                        return null;
                    }
                    arguments++;
                    plainBinds &= length == 1 && bind;
                    length = 0;
                    if (t.is(")")) {
                        break;
                    }
                    continue;
                }
                if (t.is("(")) {
                    depth++;
                } else if (t.is(")")) {
                    depth--;
                }
                bind = t.type == Type.BIND;
                length++;
            }
        }
        if (!c.punct(";") || !c.word("end")) {
            return null;
        }
        c.punct(";");
        return c.atEnd()
                ? new Call(List.copyOf(name), quoted, returnBind, parenthesized, arguments, plainBinds)
                : null;
    }

    private enum Type {
        WORD, QUOTED, STRING, BIND, PUNCT
    }

    private record Token(Type type, String text) {
        boolean is(String punctuation) {
            return type == Type.PUNCT && text.equals(punctuation);
        }
    }

    private static final class Cursor {
        private final List<Token> tokens;
        private int at;

        Cursor(List<Token> tokens) {
            this.tokens = tokens;
        }

        boolean atEnd() {
            return at >= tokens.size();
        }

        Token next() {
            return atEnd() ? null : tokens.get(at++);
        }

        Token next(Type type) {
            return !atEnd() && tokens.get(at).type == type ? tokens.get(at++) : null;
        }

        boolean word(String expected) {
            if (!atEnd() && tokens.get(at).type == Type.WORD && tokens.get(at).text.equalsIgnoreCase(expected)) {
                at++;
                return true;
            }
            return false;
        }

        boolean punct(String expected) {
            if (!atEnd() && tokens.get(at).is(expected)) {
                at++;
                return true;
            }
            return false;
        }
    }

    /**
     * The block's tokens, comments dropped; {@code null} on anything whose reading here might differ from
     * Oracle's: an unclosed quote or comment, {@code q'...'} quoting, conditional compilation, a comment
     * ended by a lone carriage return, or an unusual character outside quotes and comments.
     */
    private static List<Token> tokenize(String sql) {
        List<Token> tokens = new ArrayList<>();
        int n = sql.length();
        int i = 0;
        while (i < n) {
            char c = sql.charAt(i);
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f') {
                i++;
            } else if (sql.startsWith("--", i)) {
                while (i < n && sql.charAt(i) != '\n' && sql.charAt(i) != '\r') {
                    i++;
                }
                if (i < n && sql.charAt(i) == '\r' && !sql.startsWith("\r\n", i)) {
                    return null;
                }
            } else if (sql.startsWith("/*", i)) {
                int end = sql.indexOf("*/", i + 2);
                if (end < 0) {
                    return null;
                }
                i = end + 2;
            } else if (c == '\'' || c == '"') {
                // A doubled single quote inside a string is a quote; a quoted identifier cannot hold one.
                int end = sql.indexOf(c, i + 1);
                while (c == '\'' && end >= 0 && end + 1 < n && sql.charAt(end + 1) == '\'') {
                    end = sql.indexOf(c, end + 2);
                }
                if (end < 0) {
                    return null;
                }
                tokens.add(new Token(c == '\'' ? Type.STRING : Type.QUOTED, sql.substring(i + 1, end)));
                i = end + 1;
            } else if (isNameChar(c) && c != '$' && c != '#') {
                int j = i + 1;
                while (j < n && isNameChar(sql.charAt(j))) {
                    j++;
                }
                if (j < n && sql.charAt(j) == '\'' && Character.toLowerCase(sql.charAt(j - 1)) == 'q') {
                    return null;
                }
                tokens.add(new Token(Type.WORD, sql.substring(i, j)));
                i = j;
            } else if (c == ':' && i + 1 < n && isNameChar(sql.charAt(i + 1))) {
                int j = i + 1;
                while (j < n && isNameChar(sql.charAt(j))) {
                    j++;
                }
                tokens.add(new Token(Type.BIND, sql.substring(i, j)));
                i = j;
            } else if (c == '?') {
                tokens.add(new Token(Type.BIND, "?"));
                i++;
            } else if (sql.startsWith(":=", i)) {
                tokens.add(new Token(Type.PUNCT, ":="));
                i += 2;
            } else if (c > ' ' && c < 0x7f && c != '$') {
                tokens.add(new Token(Type.PUNCT, String.valueOf(c)));
                i++;
            } else {
                return null;
            }
        }
        return tokens;
    }

    private static boolean isNameChar(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '$'
                || c == '#';
    }
}
