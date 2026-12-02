package com.sayonora.warp.core.access;

import com.sayonora.warp.core.SourceDialect;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Narrows a statement to the rows a row filter allows, by adding a condition to its {@code WHERE} clause. */
public final class WhereClauseInjector {

    private WhereClauseInjector() {
    }

    private static final Set<String> SET_OPERATORS = Set.of("UNION", "INTERSECT", "EXCEPT", "MINUS");

    public record Injected(String sqlText, List<Object> bindParams) {
    }

    /** Where the condition goes: offsets in the SQL, {@code conditionStart} being -1 without a {@code WHERE}. */
    private record Plan(int conditionStart, int insertAt, int placeholdersBefore) {
    }

    /**
     * {@code null} if the statement cannot be narrowed with confidence: more than one statement, one wrapped in
     * parentheses, or a text whose {@link SqlLexer#readings readings} would need the condition in different places.
     */
    public static Injected inject(String sqlText, SourceDialect dialect, List<Object> bindParams, String filterColumn,
            Object value) {
        Plan plan = null;
        for (SqlLexer.Reading reading : SqlLexer.readings(sqlText, dialect)) {
            Plan other = plan(reading.tokens());
            if (other == null || (plan != null && !plan.equals(other))) {
                return null;
            }
            plan = other;
        }
        String predicate = filterColumn + " = ?";
        String head = plan.conditionStart() < 0
                ? sqlText.substring(0, plan.insertAt()) + " WHERE " + predicate
                // The existing condition keeps its own parentheses, or an OR in it would escape the filter.
                : sqlText.substring(0, plan.conditionStart()) + " ("
                        + sqlText.substring(plan.conditionStart(), plan.insertAt()).stripLeading() + ") AND " + predicate;
        String tail = sqlText.substring(plan.insertAt());
        if (!tail.isEmpty() && !Character.isWhitespace(tail.charAt(0)) && tail.charAt(0) != ';') {
            tail = " " + tail;
        }
        List<Object> binds = new ArrayList<>(bindParams);
        binds.add(plan.placeholdersBefore(), value);
        return new Injected(head + tail, binds);
    }

    private static Plan plan(List<SqlLexer.Token> tokens) {
        List<List<SqlLexer.Token>> statements = SqlStatements.split(tokens);
        if (statements.size() != 1 || statements.get(0).get(0).is('(')) {
            return null;
        }
        List<SqlLexer.Token> s = statements.get(0);
        int from = 0;
        int depth = 0;
        for (int k = 0; k < s.size(); k++) {
            depth += s.get(k).is('(') ? 1 : s.get(k).is(')') ? -1 : 0;
            if (depth == 0 && SET_OPERATORS.contains(s.get(k).word())) {
                from = k + 1;
            }
        }
        int where = -1;
        int boundary = s.size();
        depth = 0;
        for (int k = from; k < s.size(); k++) {
            depth += s.get(k).is('(') ? 1 : s.get(k).is(')') ? -1 : 0;
            if (depth != 0 || (k > 0 && s.get(k - 1).is('.'))) {
                continue;
            }
            if (where < 0 && s.get(k).word().equals("WHERE")) {
                where = k;
            } else if (endsCondition(s, k)) {
                boundary = k;
                break;
            }
        }
        if (boundary == 0 || where == boundary - 1) {
            return null;
        }
        int insertAt = s.get(boundary - 1).end();
        int placeholders = (int) tokens.stream().filter(t -> t.is('?') && t.start() < insertAt).count();
        return new Plan(where < 0 ? -1 : s.get(where).end(), insertAt, placeholders);
    }

    private static boolean endsCondition(List<SqlLexer.Token> s, int k) {
        String next = SqlStatements.word(s, k + 1);
        return switch (s.get(k).word()) {
            case "HAVING", "LIMIT", "OFFSET", "RETURNING", "WINDOW", "QUALIFY" -> true;
            case "GROUP", "CONNECT" -> next.equals("BY");
            case "ORDER" -> next.equals("BY") || next.equals("SIBLINGS");
            case "START" -> next.equals("WITH");
            case "FETCH" -> next.equals("FIRST") || next.equals("NEXT");
            case "FOR" -> Set.of("UPDATE", "SHARE", "NO", "KEY", "XML", "JSON", "BROWSE").contains(next);
            case "LOCK" -> next.equals("IN");
            case "ON" -> next.equals("CONFLICT") || next.equals("DUPLICATE");
            case "OPTION" -> k + 1 < s.size() && s.get(k + 1).is('(');
            default -> false;
        };
    }
}
