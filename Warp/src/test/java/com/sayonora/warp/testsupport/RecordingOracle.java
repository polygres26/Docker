package com.sayonora.warp.testsupport;

import java.lang.reflect.Proxy;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Stands in for the Oracle backend of orawire's PL/SQL path and records everything that reaches it. It
 * answers the two {@code ALL_ARGUMENTS} lookups for the procedures declared on it; it does not run PL/SQL, only
 * hands out what {@link #answering} says an OUT parameter holds.
 * For tests of what Warp lets through, which is a question about what is sent, not about what Oracle does
 * with it -- tests of the latter need a real Oracle ({@link RealOracle}).
 */
public final class RecordingOracle {

    private record Arg(String inOut, String dataType) {
    }

    private final Map<String, List<Arg>> procedures = new ConcurrentHashMap<>();
    /** Every SQL text the client's session executed here, dictionary lookups excluded. */
    private final List<String> executed = new CopyOnWriteArrayList<>();
    /** Every SQL text prepared here, dictionary lookups included. */
    private final List<String> prepared = new CopyOnWriteArrayList<>();

    private volatile Function<List<Object>, Object> outValue = in -> null;

    /** What a call's OUT parameter reads back, given the values set on the call, in order. */
    public RecordingOracle answering(Function<List<Object>, Object> outValue) {
        this.outValue = outValue;
        return this;
    }

    /** Declares a procedure with the given number of {@code NUMBER} IN parameters. */
    public RecordingOracle procedure(String name, int inParams) {
        return procedure(name, java.util.Collections.nCopies(inParams, "IN").toArray(String[]::new));
    }

    /** Declares a procedure with one {@code NUMBER} parameter per direction ({@code IN}, {@code OUT}, {@code IN/OUT}). */
    public RecordingOracle procedure(String name, String... directions) {
        procedures.put(name.toUpperCase(Locale.ROOT),
                java.util.Arrays.stream(directions).map(d -> new Arg(d, "NUMBER")).toList());
        return this;
    }

    public List<String> executed() {
        return executed;
    }

    public List<String> prepared() {
        return prepared;
    }

    public void reset() {
        executed.clear();
        prepared.clear();
    }

    public Connection connection() {
        DatabaseMetaData metaData = proxy(DatabaseMetaData.class, (method, args) ->
                method.equals("getDatabaseProductName") ? "Oracle" : null);
        return proxy(Connection.class, (method, args) -> switch (method) {
            case "getMetaData" -> metaData;
            case "prepareStatement" -> {
                String sql = (String) args[0];
                prepared.add(sql);
                yield sql.contains("ALL_ARGUMENTS") ? dictionaryLookup(sql) : statement(PreparedStatement.class, sql);
            }
            case "prepareCall" -> {
                prepared.add((String) args[0]);
                yield statement(CallableStatement.class, (String) args[0]);
            }
            case "createStatement" -> statement(java.sql.Statement.class, null);
            default -> null;
        });
    }

    private <T extends java.sql.Statement> T statement(Class<T> type, String preparedSql) {
        List<Object> set = new ArrayList<>();
        return proxy(type, (method, args) -> {
            if (method.equals("setObject")) {
                set.add(args[1]);
            }
            if (method.equals("getObject")) {
                return outValue.apply(set);
            }
            if (method.equals("getGeneratedKeys")) {
                return proxy(ResultSet.class, (m, a) -> null); // empty: next() is false
            }
            if (method.startsWith("execute")) {
                executed.add(args != null && args.length > 0 && args[0] instanceof String sql ? sql : preparedSql);
            }
            // What the pipeline reads after a plain statement that returned no rows.
            return method.equals("getGeneratedKeys") ? proxy(ResultSet.class, (m, a) -> null) : null;
        });
    }

    private PreparedStatement dictionaryLookup(String sql) {
        String[] name = new String[1];
        return proxy(PreparedStatement.class, (method, args) -> {
            if (method.equals("setString")) {
                name[0] = (String) args[1];
            }
            if (!method.equals("executeQuery")) {
                return null;
            }
            List<Arg> declared = procedures.get(name[0]);
            int rows = declared == null ? 0 : sql.contains("OBJECT_ID") ? 1 : declared.size();
            int[] row = {-1};
            return proxy(ResultSet.class, (m, a) -> switch (m) {
                case "next" -> ++row[0] < rows;
                case "getInt" -> row[0] + 1;
                case "getString" -> "IN_OUT".equals(a[0]) ? declared.get(row[0]).inOut() : declared.get(row[0]).dataType();
                default -> null;
            });
        });
    }

    private interface Handler {
        Object invoke(String method, Object[] args);
    }

    private static <T> T proxy(Class<T> type, Handler handler) {
        return type.cast(Proxy.newProxyInstance(RecordingOracle.class.getClassLoader(), new Class<?>[] {type},
                (self, method, args) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> self == args[0];
                            case "hashCode" -> System.identityHashCode(self);
                            default -> "recording " + type.getSimpleName();
                        };
                    }
                    Object result = handler.invoke(method.getName(), args);
                    Class<?> returns = method.getReturnType();
                    if (result == null && returns.isPrimitive() && returns != void.class) {
                        // false / 0 for whatever the handler does not care about
                        return java.lang.reflect.Array.get(java.lang.reflect.Array.newInstance(returns, 1), 0);
                    }
                    return result;
                }));
    }
}
