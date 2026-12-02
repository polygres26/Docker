package com.sayonora.warp.testsupport;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * The TCP sockets a process listens on, as the operating system reports them (through {@code lsof}), for tests
 * about what is reachable. It sees every listener, including ones a library opened without being asked.
 */
public final class ListeningSockets {

    /** One listener. {@code host} is {@code *} for a socket bound to every interface. */
    public record Listener(String host, int port) {

        public boolean loopbackOnly() {
            if (host.equals("*")) {
                return false;
            }
            try {
                return InetAddress.getByName(host).isLoopbackAddress();
            } catch (java.net.UnknownHostException e) {
                throw new IllegalStateException("lsof printed an address that cannot be read: " + host, e);
            }
        }

        public boolean portWithin(int first, int count) {
            return port >= first && port < first + count;
        }
    }

    private ListeningSockets() {
    }

    public static Set<Listener> of(long pid) throws IOException, InterruptedException {
        Process lsof = new ProcessBuilder("lsof", "-nP", "-a", "-p", String.valueOf(pid), "-iTCP", "-sTCP:LISTEN", "-Fn")
                .redirectError(ProcessBuilder.Redirect.DISCARD)
                .start();
        String output = new String(lsof.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!lsof.waitFor(30, TimeUnit.SECONDS)) {
            lsof.destroyForcibly();
            throw new IllegalStateException("lsof did not finish");
        }
        Set<Listener> listeners = new LinkedHashSet<>();
        for (String line : output.split("\n")) {
            if (line.startsWith("n")) {
                int colon = line.lastIndexOf(':');
                String host = line.substring(1, colon).replace("[", "").replace("]", "");
                listeners.add(new Listener(host, Integer.parseInt(line.substring(colon + 1).trim())));
            }
        }
        return listeners;
    }
}
