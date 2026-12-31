package io.tapstate.ci;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.eclipse.aether.DefaultRepositorySystemSession;
import org.eclipse.aether.RepositorySystemSession;
import org.eclipse.aether.repository.Proxy;
import org.eclipse.aether.repository.RemoteRepository;
import org.eclipse.aether.spi.connector.transport.GetTask;
import org.eclipse.aether.spi.connector.transport.PeekTask;
import org.eclipse.aether.spi.connector.transport.PutTask;
import org.eclipse.aether.spi.connector.transport.Transporter;
import org.eclipse.aether.spi.connector.transport.TransporterFactory;
import org.eclipse.aether.util.repository.AuthenticationBuilder;
import org.eclipse.aether.util.repository.DefaultProxySelector;

/** The mirror is a stub. The real HTTP client can only reach the loopback listener. */
public final class ProxySmoke implements Transporter, TransporterFactory {
    private int requests;

    @Override public float getPriority() { return 1; }
    @Override public Transporter newInstance(RepositorySystemSession session, RemoteRepository repo) { return this; }
    @Override public int classify(Throwable error) { return ERROR_OTHER; }
    @Override public void close() {}
    @Override public void put(PutTask task) { throw new AssertionError(); }
    @Override public void peek(PeekTask task) { throw new AssertionError(); }
    @Override public void get(GetTask task) throws Exception {
        requests++;
        throw ResolverHttp.failure(404);
    }

    private static void tunnel(ServerSocket server, boolean challenge, boolean authenticated) throws Exception {
        try (var socket = server.accept()) {
            socket.setSoTimeout(3000);
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
            if (!"CONNECT repo.maven.apache.org:443 HTTP/1.1".equals(reader.readLine())) {
                throw new AssertionError("Unexpected tunnel destination");
            }
            String expected = "Basic " + Base64.getEncoder().encodeToString(
                    "proxy:fixture".getBytes(StandardCharsets.US_ASCII));
            int headers = 0;
            for (String line; !(line = reader.readLine()).isEmpty();) {
                String[] pair = line.split(":", 2);
                if ("Authorization".equalsIgnoreCase(pair[0])) throw new AssertionError("Forwarded mirror header");
                if ("Proxy-Authorization".equalsIgnoreCase(pair[0])) {
                    headers++;
                    if (!expected.equals(pair[1].trim())) throw new AssertionError("Unexpected proxy header");
                }
            }
            if (headers != (authenticated ? 1 : 0)) throw new AssertionError("Unexpected challenge scope");
            String status = challenge ? "407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"fixture\""
                    : "403 response-sentinel";
            socket.getOutputStream().write(("HTTP/1.1 " + status + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .getBytes(StandardCharsets.US_ASCII));
        }
    }

    public static void main(String[] args) throws Exception {
        boolean settings = switch (args[0]) {
            case "settings" -> true;
            case "system" -> false;
            default -> throw new AssertionError("Unknown route");
        };
        try {
            InetAddress.getByName("repo.maven.apache.org");
            throw new AssertionError("Direct resolution must be unavailable");
        } catch (UnknownHostException expected) {
            // Only localhost is present in the test JVM's hosts file.
        }
        try (var server = new ServerSocket(0, 2, InetAddress.getByName("127.0.0.1"))) {
            server.setSoTimeout(4000);
            int port = server.getLocalPort();
            var session = new DefaultRepositorySystemSession();
            if (settings) {
                var auth = new AuthenticationBuilder().addUsername("proxy").addPassword("fixture").build();
                session.setProxySelector(new DefaultProxySelector().add(
                        new Proxy("http", "127.0.0.1", port, auth), "nexus.tapdata.net"));
            } else {
                System.setProperty("https.proxyHost", "127.0.0.1");
                System.setProperty("https.proxyPort", Integer.toString(port));
            }
            var observed = CompletableFuture.runAsync(() -> {
                try {
                    if (settings) tunnel(server, true, false);
                    tunnel(server, false, settings);
                } catch (Exception e) {
                    throw new AssertionError("Tunnel exchange failed", e);
                }
            });
            var repo = new RemoteRepository.Builder("central", "default", CentralTransport.MIRROR)
                    .setAuthentication(new AuthenticationBuilder().addUsername("mirror").addPassword("unused").build())
                    .build();
            var mirror = new ProxySmoke();
            var factory = new CentralTransport(Map.of("http", () -> mirror));
            try (var transport = factory.newInstance(session, repo)) {
                transport.get(new GetTask(URI.create("org/apache/commons/commons-lang3/3.17.0/commons-lang3-3.17.0.jar")));
                throw new AssertionError("Proxy refusal accepted");
            } catch (Exception failure) {
                if (ResolverHttp.status(failure) != 403
                        || !Objects.equals(failure.getMessage(), ResolverHttp.failure(403).getMessage())) {
                    throw new AssertionError("Expected a sanitized HTTP 403");
                }
            }
            observed.get(10, TimeUnit.SECONDS);
            if (mirror.requests != 1) throw new AssertionError("Unexpected mirror request count");
            System.out.println(args[0] + " loopback CONNECT and HTTP 403 verified");
        }
    }
}
