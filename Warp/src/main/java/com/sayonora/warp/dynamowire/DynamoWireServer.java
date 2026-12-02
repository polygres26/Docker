package com.sayonora.warp.dynamowire;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class DynamoWireServer {

    private static final Logger log = LoggerFactory.getLogger(DynamoWireServer.class);
    private static final String TARGET_PREFIX = "DynamoDB_20120810.";

    private final Server server;
    private final PgItemStore store;
    private final OperationHandlers handlers;
    private final com.sayonora.warp.core.SqlMetricsCollector sqlMetrics;
    private final TtlSweeper ttlSweeper;

    /** Runs one TTL expiry pass now (also what the background sweeper does on its timer); returns the number of expired items removed. */
    public int sweepExpiredNow() {
        return ttlSweeper.sweepOnce();
    }

    /** Lets {@code Main} wire this server's own table-schema knowledge (physical table name ->
     * primary/sort key columns) into CacheStage's SQL-side row-cache lookup, once this server has
     * actually been constructed -- see CacheStage#setDynamoTableLookup. */
    /** Embedded entry point for the MCP gateway's DynamoDB-kind tools: runs one DynamoDB API
     * operation through the SAME {@code OperationHandlers} (and therefore the same store, row-cache
     * invalidation, and expression evaluators) the HTTP frontend uses. Throws
     * {@link DynamoException}/RuntimeException exactly like the HTTP path would map to an error. */
    public JsonObject invoke(String operation, JsonObject request) {
        return handlers.dispatch(operation, request);
    }

    public PgItemStore store() {
        return store;
    }

    public DynamoWireServer(int port, String pgHost, int pgPort, String pgDatabase, String pgUser, String pgPassword) {
        this(port, pgHost, pgPort, pgDatabase, pgUser, pgPassword, null);
    }

    public DynamoWireServer(int port, String pgHost, int pgPort, String pgDatabase, String pgUser, String pgPassword,
            com.sayonora.warp.cluster.RowCache cache) {
        this(port, pgHost, pgPort, pgDatabase, pgUser, pgPassword, cache, com.sayonora.warp.acl.ConnectionGate.DISABLED);
    }

    public DynamoWireServer(int port, String pgHost, int pgPort, String pgDatabase, String pgUser, String pgPassword,
            com.sayonora.warp.cluster.RowCache cache, com.sayonora.warp.acl.ConnectionGate connectionGate) {
        this(port, pgHost, pgPort, pgDatabase, pgUser, pgPassword, cache, connectionGate,
                com.sayonora.warp.http.auth.AccessContextResolver.DISABLED,
                com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore.DISABLED);
    }

    public DynamoWireServer(int port, String pgHost, int pgPort, String pgDatabase, String pgUser, String pgPassword,
            com.sayonora.warp.cluster.RowCache cache, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.http.auth.AccessContextResolver oauth) {
        this(port, pgHost, pgPort, pgDatabase, pgUser, pgPassword, cache, connectionGate, oauth,
                com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore.DISABLED);
    }

    public DynamoWireServer(int port, String pgHost, int pgPort, String pgDatabase, String pgUser, String pgPassword,
            com.sayonora.warp.cluster.RowCache cache, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.http.auth.AccessContextResolver oauth,
            com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore awsIamCredentials) {
        this(port, pgHost, pgPort, pgDatabase, pgUser, pgPassword, cache, connectionGate, oauth, awsIamCredentials, null);
    }

    public DynamoWireServer(int port, String pgHost, int pgPort, String pgDatabase, String pgUser, String pgPassword,
            com.sayonora.warp.cluster.RowCache cache, com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.http.auth.AccessContextResolver oauth,
            com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore awsIamCredentials,
            com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        this(port, new PgItemStore(pgHost, pgPort, pgDatabase, pgUser, pgPassword), cache, connectionGate, oauth,
                awsIamCredentials, sqlMetrics);
    }

    /**
     * Sharded mode -- {@code backendRegistry.shardGroup()} (the same shard group SQL's
     * value-shard rules already route across) becomes the set of Postgres backends item storage
     * is split over, hashed by each item's own partition-key value. An empty shard group
     * (nothing configured) behaves exactly like the single-backend constructor above, pointed at
     * the registry's default target -- see {@link PgItemStore}'s javadoc for the full story.
     */
    public DynamoWireServer(int port, com.sayonora.warp.core.BackendRegistry backendRegistry, com.sayonora.warp.cluster.RowCache cache,
            com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.http.auth.AccessContextResolver oauth,
            com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore awsIamCredentials,
            com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        this(port, new PgItemStore(backendRegistry), cache, connectionGate, oauth, awsIamCredentials, sqlMetrics);
    }

    private DynamoWireServer(int port, PgItemStore store, com.sayonora.warp.cluster.RowCache cache,
            com.sayonora.warp.acl.ConnectionGate connectionGate,
            com.sayonora.warp.http.auth.AccessContextResolver oauth,
            com.sayonora.warp.dynamowire.auth.AwsIamCredentialStore awsIamCredentials,
            com.sayonora.warp.core.SqlMetricsCollector sqlMetrics) {
        this.store = store;
        this.handlers = new OperationHandlers(store, cache, sqlMetrics);
        this.ttlSweeper = new TtlSweeper(store, handlers, TtlSweeper.configuredIntervalMs());
        this.sqlMetrics = sqlMetrics;
        com.sayonora.warp.dynamowire.auth.SigV4Verifier sigV4Verifier =
                new com.sayonora.warp.dynamowire.auth.SigV4Verifier(awsIamCredentials);
        this.server = new Server(port);
        // A/B routing (com.sayonora.warp.ab): the same authentication as below, run before a request leaves for the cloud
        com.sayonora.warp.ab.AbRouting.Authenticator abAuth = (request, response, bodyBytes) -> {
            if (!connectionGate.acceptHttp(request)) {
                return com.sayonora.warp.ab.AbRouting.AuthResult.denied(403, "AccessDeniedException", "forbidden");
            }
            String b = bodyBytes == null ? "" : new String(bodyBytes, StandardCharsets.UTF_8);
            if (awsIamCredentials.isEnabled()) {
                com.sayonora.warp.dynamowire.auth.SigV4Verifier.Result r = sigV4Verifier.verify(request, b);
                return r.valid() ? com.sayonora.warp.ab.AbRouting.AuthResult.ok(r.accessKeyId())
                        : com.sayonora.warp.ab.AbRouting.AuthResult.denied(401, "UnrecognizedClientException", r.reason());
            }
            return oauth.enforce(request, response) == null ? com.sayonora.warp.ab.AbRouting.AuthResult.respondedAlready()
                    : com.sayonora.warp.ab.AbRouting.AuthResult.ok(null);
        };
        server.setHandler(com.sayonora.warp.ab.AbRouting.wrap("dynamodb", new AbstractHandler() {
            @Override
            public void handle(String target, Request baseRequest, HttpServletRequest request, HttpServletResponse response) throws IOException {
                baseRequest.setHandled(true);
                if (!connectionGate.acceptHttp(request)) {
                    writeError(response, 403, "AccessDeniedException", "forbidden");
                    return;
                }
                String body = new String(request.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                if (awsIamCredentials.isEnabled()) {
                    com.sayonora.warp.dynamowire.auth.SigV4Verifier.Result sigResult = sigV4Verifier.verify(request, body);
                    if (!sigResult.valid()) {
                        log.warn("SigV4: rejecting request -- {}", sigResult.reason());
                        writeError(response, 401, "UnrecognizedClientException", sigResult.reason());
                        return;
                    }
                } else if (oauth.enforce(request, response) == null) {
                    return;
                }
                handleRequest(request, response, body);
            }
        }, abAuth));
    }

    private void handleRequest(HttpServletRequest request, HttpServletResponse response, String body) throws IOException {
        response.setContentType("application/x-amz-json-1.0");
        String amzTarget = request.getHeader("X-Amz-Target");
        if (amzTarget != null && amzTarget.startsWith("DynamoDBStreams_20120810.")) {
            writeError(response, 400, "UnsupportedOperationException",
                    "DynamoDB Streams is not supported by Warp's dynamowire: " + amzTarget.substring(amzTarget.indexOf('.') + 1));
            return;
        }
        if (amzTarget == null || !amzTarget.startsWith(TARGET_PREFIX)) {
            writeError(response, 400, "UnknownOperationException", "Missing or unrecognized X-Amz-Target header: " + amzTarget);
            return;
        }
        String operation = amzTarget.substring(TARGET_PREFIX.length());
        JsonObject requestJson;
        try {
            requestJson = body.isBlank() ? new JsonObject() : JsonParser.parseString(body).getAsJsonObject();
        } catch (RuntimeException e) {
            writeError(response, 400, "SerializationException", "Could not parse request body as JSON: " + e.getMessage());
            return;
        }
        long start = System.nanoTime();
        try {
            JsonObject responseJson = handlers.dispatch(operation, requestJson);
            response.setStatus(HttpServletResponse.SC_OK);
            response.getWriter().write(responseJson.toString());
        } catch (DynamoException e) {
            writeError(response, statusForError(e.dynamoErrorType), e.dynamoErrorType, e.getMessage(), e.extraBody);
        } catch (RuntimeException e) {
            if (isRequestShapeError(e)) {
                // A request member of the wrong JSON type or a missing required member: the client's mistake.
                if (e instanceof NullPointerException) {
                    log.warn("dynamowire operation {}: request missing a required member (or a bug)", operation, e);
                } else {
                    log.debug("dynamowire operation {}: malformed request", operation, e);
                }
                writeError(response, 400, "SerializationException", "The request body does not match the operation's shape ("
                        + e.getClass().getSimpleName() + (e.getMessage() == null ? "" : ": " + e.getMessage()) + ")");
                return;
            }
            log.error("dynamowire operation {} failed", operation, e);
            // PgItemStore wraps every real backend SQLException in a plain RuntimeException (e.g.
            // "CreateTable failed for foo", cause = the real SQLException) rather than letting it
            // propagate directly -- unwrap it here so a real Postgres failure (unique violation,
            // missing table, permission denied, a genuinely dead connection) gets translated to
            // real DynamoDB vocabulary via DynamoDbErrorMapper instead of collapsing to the same
            // generic InternalFailure regardless of what actually went wrong.
            if (e.getCause() instanceof java.sql.SQLException sqlEx) {
                String errorType = DynamoDbErrorMapper.errorType(sqlEx.getSQLState());
                writeError(response, DynamoDbErrorMapper.status(sqlEx.getSQLState()), errorType, e.getMessage());
            } else {
                writeError(response, DynamoDbErrorMapper.DEFAULT_STATUS, DynamoDbErrorMapper.DEFAULT_ERROR_TYPE,
                        String.valueOf(e.getMessage()));
            }
        } finally {
            // Skip schema operations (CreateTable/DeleteTable/DescribeTable/ListTables) --
            // they're not "traffic" in the sense the dashboard means, and would otherwise show up
            // as one-off top-cost entries unrelated to actual read/write volume.
            if (sqlMetrics != null) {
                var kind = switch (operation) {
                    case "GetItem", "Query", "Scan", "BatchGetItem", "TransactGetItems" ->
                            com.sayonora.warp.core.SqlMetricsCollector.StatementKind.READ;
                    case "PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem", "TransactWriteItems" ->
                            com.sayonora.warp.core.SqlMetricsCollector.StatementKind.WRITE;
                    default -> null;
                };
                if (kind != null) {
                    // This span already covers the full request-to-response-write cycle (the
                    // response.getWriter().write(...) above runs inside the timed try block), so
                    // the same duration is valid as both exec time and RTT -- see
                    // SqlMetricsCollector's RTT javadoc.
                    long elapsedNanos = System.nanoTime() - start;
                    sqlMetrics.recordOperation("dynamowire", resolveBackendLabel(operation, requestJson), kind,
                            operation, elapsedNanos, elapsedNanos);
                }
            }
        }
    }

    /**
     * Best-effort, metrics-label-only re-derivation of which shard an item-level operation
     * landed on -- PgItemStore doesn't hand the resolved backend name back from its own
     * operations (it isn't needed for correctness, only for this label), so this repeats the
     * same "find the partition key, ask the store which shard it hashes to" lookup independently.
     * Any failure (unknown table, malformed key, a Scan with no key at all) just falls back to
     * "default" -- getting the metrics label right is never worth failing the actual request.
     */
    private String resolveBackendLabel(String operation, JsonObject requestJson) {
        try {
            if (!requestJson.has("TableName")) {
                return "default";
            }
            TableSchema schema = store.describeTable(requestJson.get("TableName").getAsString());
            JsonObject keySource = requestJson.has("Key") ? requestJson.getAsJsonObject("Key")
                    : requestJson.has("Item") ? requestJson.getAsJsonObject("Item") : null;
            if (keySource == null) {
                return "default";
            }
            AttributeValue pk = PgItemStore.jsonToItem(keySource).get(schema.partitionKeyName());
            return pk == null ? "default" : store.resolveBackendFor(KeyCodec.token(pk));
        } catch (RuntimeException e) {
            return "default";
        }
    }

    private static boolean isRequestShapeError(RuntimeException e) {
        if (e.getCause() instanceof java.sql.SQLException) {
            return false;
        }
        return e instanceof com.google.gson.JsonParseException || e instanceof ClassCastException
                || e instanceof UnsupportedOperationException || e instanceof NumberFormatException
                || e instanceof NullPointerException
                || (e instanceof IllegalStateException && e.getMessage() != null && e.getMessage().startsWith("Not a JSON"));
    }

    private static int statusForError(String type) {
        return switch (type) {
            case "InternalServerError", "InternalFailure" -> 500;
            case "AccessDeniedException" -> 400;
            default -> 400;
        };
    }

    private void writeError(HttpServletResponse response, int status, String errorType, String message) throws IOException {
        writeError(response, status, errorType, message, null);
    }

    private void writeError(HttpServletResponse response, int status, String errorType, String message, JsonObject extra) throws IOException {
        JsonObject err = new JsonObject();
        err.addProperty("__type", "com.amazonaws.dynamodb.v20120810#" + errorType);
        err.addProperty("message", message);
        if (extra != null) {
            for (var e : extra.entrySet()) err.add(e.getKey(), e.getValue());
        }
        response.setStatus(status);
        response.getWriter().write(err.toString());
    }

    /** The request handler this server's own listener uses, so the unified AWS endpoint can dispatch to it in process. */
    public org.eclipse.jetty.server.Handler handler() {
        return server.getHandler();
    }

    /** Tells {@code listener} the physical table of every table changed over DynamoDB, so SQL results cached over it
     * can be dropped. Set it before {@link #start}. */
    public void setSqlCacheListener(java.util.function.Consumer<String> listener) {
        handlers.setSqlCacheListener(listener);
    }

    public void start() throws Exception {
        com.sayonora.warp.tls.TlsListeners.attach(server, "DYNAMOWIRE", 18445, System.getenv());
        server.start();
        ttlSweeper.start();
        log.info("warp dynamowire (DynamoDB HTTP/JSON) listening on port {}",
                ((org.eclipse.jetty.server.ServerConnector) server.getConnectors()[0]).getPort());
    }

    public void stop() throws Exception {
        ttlSweeper.close();
        server.stop();
        store.close();
    }
}
