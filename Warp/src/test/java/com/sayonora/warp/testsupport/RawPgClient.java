package com.sayonora.warp.testsupport;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Just enough of the Postgres wire protocol to send a query string as one message, which pgjdbc never does with several
 * statements (it splits them first), while psql -c, libpq's PQexec, psycopg and node-postgres all do. Cleartext
 * password login only, which is what pgwire asks for.
 */
public final class RawPgClient implements AutoCloseable {

    /**
     * What came back for one request, up to ReadyForQuery.
     *
     * @param tags the command tags, one per CommandComplete
     * @param errorCode the SQLSTATE of the error, or null if there was none
     * @param status the transaction status of ReadyForQuery: I, T or E
     */
    public record Reply(List<String> tags, String errorCode, String errorMessage, char status) {
    }

    private final Socket socket;
    private final DataInputStream in;
    private final DataOutputStream out;

    public RawPgClient(String host, int port, String database, String user, String password) throws IOException {
        socket = new Socket(host, port);
        socket.setSoTimeout(30_000);
        in = new DataInputStream(socket.getInputStream());
        out = new DataOutputStream(socket.getOutputStream());
        ByteArrayOutputStream startup = new ByteArrayOutputStream();
        DataOutputStream body = new DataOutputStream(startup);
        body.writeInt(196608);
        for (String s : new String[] {"user", user, "database", database}) {
            writeCString(body, s);
        }
        body.writeByte(0);
        out.writeInt(startup.size() + 4);
        out.write(startup.toByteArray());
        out.flush();
        if (in.readUnsignedByte() != 'R') {
            throw new IOException("expected an authentication request");
        }
        in.readFully(new byte[in.readInt() - 4]);
        ByteArrayOutputStream secret = new ByteArrayOutputStream();
        writeCString(new DataOutputStream(secret), password);
        send('p', secret);
        out.flush();
        Reply login = readReply();
        if (login.errorCode() != null) {
            throw new IOException("login failed: " + login.errorMessage());
        }
    }

    /** The simple query protocol: the whole string in one Query message. */
    public Reply query(String sql) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        writeCString(new DataOutputStream(body), sql);
        send('Q', body);
        out.flush();
        return readReply();
    }

    /** The extended protocol: the whole string as one unnamed statement, bound without parameters and executed. */
    public Reply extended(String sql) throws IOException {
        ByteArrayOutputStream parse = new ByteArrayOutputStream();
        DataOutputStream p = new DataOutputStream(parse);
        writeCString(p, "");
        writeCString(p, sql);
        p.writeShort(0);
        send('P', parse);
        ByteArrayOutputStream bind = new ByteArrayOutputStream();
        DataOutputStream b = new DataOutputStream(bind);
        writeCString(b, "");
        writeCString(b, "");
        b.writeShort(0);
        b.writeShort(0);
        b.writeShort(0);
        send('B', bind);
        ByteArrayOutputStream execute = new ByteArrayOutputStream();
        DataOutputStream e = new DataOutputStream(execute);
        writeCString(e, "");
        e.writeInt(0);
        send('E', execute);
        send('S', new ByteArrayOutputStream());
        out.flush();
        return readReply();
    }

    private Reply readReply() throws IOException {
        List<String> tags = new ArrayList<>();
        String errorCode = null;
        String errorMessage = null;
        while (true) {
            int type = in.readUnsignedByte();
            byte[] body = new byte[in.readInt() - 4];
            in.readFully(body);
            if (type == 'C') {
                tags.add(new String(body, 0, body.length - 1, StandardCharsets.UTF_8));
            } else if (type == 'E') {
                for (int i = 0; i < body.length && body[i] != 0;) {
                    char field = (char) body[i++];
                    int end = i;
                    while (body[end] != 0) {
                        end++;
                    }
                    String value = new String(body, i, end - i, StandardCharsets.UTF_8);
                    if (field == 'C') {
                        errorCode = value;
                    } else if (field == 'M') {
                        errorMessage = value;
                    }
                    i = end + 1;
                }
            } else if (type == 'Z') {
                return new Reply(tags, errorCode, errorMessage, (char) body[0]);
            }
        }
    }

    private void send(char type, ByteArrayOutputStream body) throws IOException {
        out.writeByte(type);
        out.writeInt(body.size() + 4);
        out.write(body.toByteArray());
    }

    private static void writeCString(DataOutputStream out, String value) throws IOException {
        out.write(value.getBytes(StandardCharsets.UTF_8));
        out.writeByte(0);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }
}
