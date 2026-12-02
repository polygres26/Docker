package com.sayonora.warp.testsupport;

import com.sayonora.warp.auth.CredentialStore;
import com.sayonora.warp.core.AccessContext;
import com.sayonora.warp.core.BackendRegistry;
import com.sayonora.warp.core.LazyPooledConnection;
import com.sayonora.warp.core.PipelineStage;
import com.sayonora.warp.orawire.frontend.AnoNegotiation;
import com.sayonora.warp.orawire.frontend.ConnectHandshake;
import com.sayonora.warp.orawire.frontend.ProtocolNegotiation;
import com.sayonora.warp.orawire.frontend.auth.O5LogonHandler;
import com.sayonora.warp.orawire.session.RequestLoop;
import com.sayonora.warp.orawire.wireformat.TnsPacketReader;
import com.sayonora.warp.server.ServerOptions;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * orawire's real login handshake and {@link RequestLoop}, in this JVM, for a real ojdbc client -- with
 * the pipeline stages and backend connections handed in by the test. Same steps as {@code
 * SessionHandler}, which builds its own Oracle connection from {@code jdbc:oracle:thin} and so cannot
 * be pointed at anything but a real Oracle.
 */
public final class InProcessOrawire implements AutoCloseable {

    private final ServerSocket server;
    private final AtomicReference<RequestLoop> latestSession;

    private InProcessOrawire(ServerSocket server, AtomicReference<RequestLoop> latestSession) {
        this.server = server;
        this.latestSession = latestSession;
    }

    /** How many cursors the most recently logged-in session is keeping a statement for. */
    public int openCursors() {
        return latestSession.get().openCursorCount();
    }

    /** How many query result rows the most recently logged-in session is keeping in memory. */
    public int heldRows() {
        return latestSession.get().heldRowCount();
    }

    /**
     * @param postgres supplies each session's Postgres connection
     * @param oracle supplies each session's Oracle connection; {@code null} for plain Emulate mode
     */
    public static InProcessOrawire start(ServerOptions options, List<PipelineStage> stages,
            Supplier<LazyPooledConnection> postgres, Supplier<LazyPooledConnection> oracle) throws IOException {
        ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        BackendRegistry registry = BackendRegistry.fromConfig(null, null);
        AtomicReference<RequestLoop> latestSession = new AtomicReference<>();
        Thread accept = new Thread(() -> {
            while (!server.isClosed()) {
                try {
                    Socket client = server.accept();
                    Thread session = new Thread(() -> serve(client, options, stages, registry,
                            postgres.get(), oracle == null ? null : oracle.get(), latestSession), "in-process-orawire-session");
                    session.setDaemon(true);
                    session.start();
                } catch (IOException closed) {
                    return;
                }
            }
        }, "in-process-orawire-accept");
        accept.setDaemon(true);
        accept.start();
        return new InProcessOrawire(server, latestSession);
    }

    private static void serve(Socket client, ServerOptions options, List<PipelineStage> stages,
            BackendRegistry registry, LazyPooledConnection postgres, LazyPooledConnection oracle,
            AtomicReference<RequestLoop> latestSession) {
        try (Socket socket = client; postgres; oracle) {
            TnsPacketReader reader = new TnsPacketReader(socket.getInputStream());
            OutputStream out = socket.getOutputStream();
            new ConnectHandshake().perform(reader, out);
            if (reader.isAnoEligible()) {
                new AnoNegotiation().perform(reader, out);
            }
            new ProtocolNegotiation().perform(reader, out);
            O5LogonHandler.AuthResult auth = new O5LogonHandler(new CredentialStore()).authenticate(reader, out);
            if (!auth.success()) {
                return;
            }
            RequestLoop loop = new RequestLoop(reader, out, postgres, oracle, null, null, options, stages, registry,
                    null, null, AccessContext.ANONYMOUS);
            latestSession.set(loop);
            loop.run();
        } catch (Exception e) {
            System.out.println("[in-process orawire] session ended: " + e);
        }
    }

    public Connection connect() throws SQLException {
        // The same defaults CredentialStore falls back to.
        String user = System.getenv().getOrDefault("WARP_AUTH_USER", "orapg");
        String password = System.getenv().getOrDefault("WARP_AUTH_PASSWORD", "orapg");
        return DriverManager.getConnection(
                "jdbc:oracle:thin:@//localhost:" + server.getLocalPort() + "/anything", user, password);
    }

    @Override
    public void close() throws IOException {
        server.close();
    }
}
