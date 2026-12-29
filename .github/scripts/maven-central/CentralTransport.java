package io.tapstate.ci;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ProxySelector;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.inject.Inject;
import javax.inject.Named;
import javax.inject.Provider;

import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.conn.routing.HttpRoutePlanner;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.DefaultProxyRoutePlanner;
import org.apache.http.impl.conn.SystemDefaultRoutePlanner;
import org.eclipse.aether.DefaultRepositorySystemSession;
import org.eclipse.aether.RepositorySystemSession;
import org.eclipse.aether.repository.AuthenticationContext;
import org.eclipse.aether.repository.RemoteRepository;
import org.eclipse.aether.spi.connector.transport.GetTask;
import org.eclipse.aether.spi.connector.transport.PeekTask;
import org.eclipse.aether.spi.connector.transport.PutTask;
import org.eclipse.aether.spi.connector.transport.Transporter;
import org.eclipse.aether.spi.connector.transport.TransporterFactory;
import org.eclipse.aether.transfer.NoTransporterException;

/** Decorate only the CI Central mirror. Leave Maven's repository identity and checksum handling intact. */
@Named("tapstate-central")
public final class CentralTransport implements TransporterFactory {
    static final String MIRROR = "https://nexus.tapdata.net/repository/maven-central/";
    static final String CENTRAL = "https://repo.maven.apache.org/maven2/";
    private final Map<String, Provider<TransporterFactory>> factories;

    @Inject
    public CentralTransport(Map<String, Provider<TransporterFactory>> factories) {
        this.factories = factories;
    }

    @Override public float getPriority() { return Float.POSITIVE_INFINITY; }

    @Override public Transporter newInstance(RepositorySystemSession session, RemoteRepository repository)
            throws NoTransporterException {
        if (session.isOffline() || !"central".equals(repository.getId()) || !MIRROR.equals(repository.getUrl())) {
            throw new NoTransporterException(repository);
        }
        var nativeFactory = factories.getOrDefault("apache", factories.get("http"));
        if (nativeFactory == null) throw new NoTransporterException(repository);
        var scoped = new DefaultRepositorySystemSession(session)
                .setConfigProperty("aether.transport.apache.followRedirects.central", false)
                .setConfigProperty("aether.connector.http.followRedirects.central", false);
        var delegate = nativeFactory.get().newInstance(scoped, repository);
        return wrap(delegate, (path, task) -> fetch(scoped, path, task));
    }

    interface Fetch {
        void get(String path, GetTask task) throws Exception;
    }

    static Transporter wrap(Transporter delegate, Fetch fetch) {
        return new Transporter() {
            @Override public int classify(Throwable error) { return delegate.classify(error); }
            @Override public void close() { delegate.close(); }
            @Override public void put(PutTask task) throws Exception { delegate.put(task); }
            @Override public void peek(PeekTask task) throws Exception { delegate.peek(task); }
            @Override public void get(GetTask task) throws Exception {
                try {
                    delegate.get(task);
                } catch (Exception error) {
                    String path = task.getLocation().toASCIIString();
                    if (ResolverHttp.status(error) != 404 || !eligible(path)) throw error;
                    fetch.get(path, task);
                }
            }
        };
    }

    static boolean eligible(String path) {
        if (path.contains("..") || path.toUpperCase(Locale.ROOT).contains("SNAPSHOT") || !path.matches("[a-zA-Z0-9_./+-]+")) return false;
        String lower = path.toLowerCase(Locale.ROOT);
        if (lower.startsWith("io/tapdata/") || lower.startsWith("io/tapstate/")) return false;
        String file = path.replaceFirst("[.](sha1|sha256|sha512|md5)$", "");
        return !file.endsWith(".exe") && Paths.VALUES.contains(file);
    }

    private static class Paths {
        static final Set<String> VALUES = load();

        static Set<String> load() {
            var result = new HashSet<String>();
            try (InputStream in = CentralTransport.class.getResourceAsStream("/public-paths.txt")) {
                add(result, in.readAllBytes());
                String expected = System.getenv("TAPSTATE_CENTRAL_PATHS_SHA256");
                if (expected != null) {
                    byte[] extra = Files.readAllBytes(Path.of(System.getenv("RUNNER_TEMP"), "verified-central-paths"));
                    String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(extra));
                    if (!actual.equals(expected)) throw new IOException("Verified Central list changed");
                    add(result, extra);
                }
                return Set.copyOf(result);
            } catch (IOException | java.security.NoSuchAlgorithmException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        static void add(Set<String> result, byte[] bytes) {
            new String(bytes, StandardCharsets.US_ASCII).lines().filter(line -> !line.startsWith("#"))
                    .filter(line -> line.matches("(?:[a-zA-Z0-9_+-][a-zA-Z0-9_.+-]*/){3,}[a-zA-Z0-9_+.-]+[.](jar|pom|zip|war)"))
                    .forEach(line -> {
                        result.add(line);
                        int version = line.lastIndexOf('/', line.lastIndexOf('/') - 1);
                        result.add(line.substring(0, version) + "/maven-metadata.xml");
                    });
        }
    }

    static HttpRoutePlanner route(RepositorySystemSession session, BasicCredentialsProvider credentials) {
        // Resolve exclusions against the destination. Never copy mirror authentication or headers.
        var central = new RemoteRepository.Builder("central-upstream", "default", CENTRAL).build();
        var proxy = session.getProxySelector().getProxy(central);
        if (proxy == null) return new SystemDefaultRoutePlanner(ProxySelector.getDefault());
        var host = new HttpHost(proxy.getHost(), proxy.getPort(), proxy.getType());
        var proxied = new RemoteRepository.Builder(central).setProxy(proxy).build();
        try (var auth = AuthenticationContext.forProxy(session, proxied)) {
            if (auth != null && !host.getHostName().equalsIgnoreCase(central.getHost())) {
                String username = auth.get(AuthenticationContext.USERNAME);
                if (username != null) {
                    credentials.setCredentials(new AuthScope(host),
                            new UsernamePasswordCredentials(username, auth.get(AuthenticationContext.PASSWORD)));
                }
            }
        }
        return new DefaultProxyRoutePlanner(host);
    }

    static void fetch(RepositorySystemSession session, String path, GetTask task) throws Exception {
        var credentials = new BasicCredentialsProvider();
        var config = RequestConfig.custom().setConnectTimeout(10000).setSocketTimeout(60000).build();
        try (var client = HttpClients.custom().disableRedirectHandling().disableAutomaticRetries()
                .disableCookieManagement().setDefaultRequestConfig(config)
                .setRoutePlanner(route(session, credentials)).setDefaultCredentialsProvider(credentials).build();
             var response = client.execute(new HttpGet(URI.create(CENTRAL + path)))) {
            int status = response.getStatusLine().getStatusCode();
            if (status != 200) throw ResolverHttp.failure(status);
            if (response.getEntity() == null) throw new IOException("Empty Central response");
            var digest = MessageDigest.getInstance("SHA-256");
            var listener = task.getListener();
            listener.transportStarted(0, response.getEntity().getContentLength());
            try (InputStream in = response.getEntity().getContent(); OutputStream out = task.newOutputStream(false)) {
                byte[] bytes = new byte[32768];
                for (int size; (size = in.read(bytes)) != -1;) {
                    digest.update(bytes, 0, size);
                    out.write(bytes, 0, size);
                    listener.transportProgressed(ByteBuffer.wrap(bytes, 0, size));
                }
            }
            String sha256 = HexFormat.of().formatHex(digest.digest());
            var checksum = response.getFirstHeader("X-Checksum-Sha256");
            if (checksum != null && !sha256.equalsIgnoreCase(checksum.getValue())) {
                throw new IOException("Maven Central SHA-256 mismatch");
            }
            System.out.println("Maven Central after mirror HTTP 404: " + path + " SHA-256 " + sha256);
        }
    }
}
