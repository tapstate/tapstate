package io.tapstate.ci;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.protocol.BasicHttpContext;
import org.eclipse.aether.DefaultRepositorySystemSession;
import org.eclipse.aether.repository.Proxy;
import org.eclipse.aether.repository.RemoteRepository;
import org.eclipse.aether.spi.connector.transport.GetTask;
import org.eclipse.aether.spi.connector.transport.PeekTask;
import org.eclipse.aether.spi.connector.transport.PutTask;
import org.eclipse.aether.spi.connector.transport.Transporter;
import org.eclipse.aether.transfer.NoTransporterException;
import org.eclipse.aether.util.repository.AuthenticationBuilder;
import org.eclipse.aether.util.repository.DefaultProxySelector;

/** Offline transport contract against the exact Resolver on the job classpath. */
public final class TransportSmoke implements Transporter {
    private Exception failure;
    private int calls;

    @Override public int classify(Throwable error) { return ERROR_OTHER; }
    @Override public void close() {}
    @Override public void put(PutTask task) { throw new AssertionError(); }
    @Override public void peek(PeekTask task) { throw new AssertionError(); }
    @Override public void get(GetTask task) throws Exception {
        if (failure != null) throw failure;
    }

    private void check(String path, Exception error, boolean fallback) throws Exception {
        calls = 0;
        failure = error;
        var transport = CentralTransport.wrap(this, (location, task) -> {
            if (!path.equals(location)) throw new AssertionError();
            calls++;
        });
        try {
            transport.get(new GetTask(URI.create(path)));
            if (error != null && !fallback) throw new AssertionError(path);
        } catch (Exception actual) {
            if (actual != error || fallback) throw actual;
        }
        if (calls != (fallback ? 1 : 0)) throw new AssertionError(path);
    }

    private static void checkProxyRoutes() throws Exception {
        var target = HttpHost.create("https://repo.maven.apache.org:443");
        var request = new HttpGet(CentralTransport.CENTRAL);
        var auth = new AuthenticationBuilder().addUsername("fixture").addPassword("fixture").build();
        var proxy = new Proxy("http", "settings.invalid", 8123, auth);
        var session = new DefaultRepositorySystemSession();
        session.setProxySelector(new DefaultProxySelector().add(proxy, "nexus.tapdata.net"));
        var credentials = new BasicCredentialsProvider();
        var route = CentralTransport.route(session, credentials).determineRoute(target, request, new BasicHttpContext());
        if (!new HttpHost("settings.invalid", 8123).equals(route.getProxyHost())
                || credentials.getCredentials(new AuthScope(route.getProxyHost())) == null
                || credentials.getCredentials(new AuthScope(target)) != null) {
            throw new AssertionError("Expected only proxy-scoped credentials");
        }
        session.setProxySelector(new DefaultProxySelector().add(proxy, "repo.maven.apache.org"));
        credentials = new BasicCredentialsProvider();
        route = CentralTransport.route(session, credentials).determineRoute(target, request, new BasicHttpContext());
        if (!new HttpHost("system.invalid", 8124).equals(route.getProxyHost())
                || credentials.getCredentials(AuthScope.ANY) != null) {
            throw new AssertionError("Expected the system route without Maven credentials");
        }
    }

    public static void main(String[] args) throws Exception {
        checkProxyRoutes();
        var smoke = new TransportSmoke();
        var missing = ResolverHttp.failure(404);
        String jar = "org/apache/commons/commons-lang3/3.17.0/commons-lang3-3.17.0.jar";
        for (String path : List.of(jar, jar + ".sha1", "commons-io/commons-io/2.18.0/commons-io-2.18.0.jar", "org/apache/apache/33/apache-33.pom",
                "org/junit/junit-bom/5.11.0/junit-bom-5.11.0.pom",
                "org/apache/maven/plugins/maven-clean-plugin/3.4.0/maven-clean-plugin-3.4.0.jar",
                "org/sonarsource/scanner/maven/sonar-maven-plugin/3.11.0.3922/sonar-maven-plugin-3.11.0.3922.jar",
                "io/micrometer/micrometer-core/1.17.0/micrometer-core-1.17.0.jar",
                "io/grpc/grpc-bom/1.80.0/grpc-bom-1.80.0.pom",
                "org/graalvm/buildtools/native-maven-plugin/0.10.6/native-maven-plugin-0.10.6.jar",
                "org/apache/camel/camel-core/4.15.0/camel-core-4.15.0.jar",
                "org/apache/maven/plugins/maven-source-plugin/maven-metadata.xml",
                "org/apache/maven/plugins/maven-failsafe-plugin/maven-metadata.xml",
                "joda-time/joda-time/maven-metadata.xml.sha1")) {
            smoke.check(path, null, false);
            smoke.check(path, missing, true);
        }
        for (String path : List.of("io/tapdata/a/1/a-1.jar", "io/tapstate/a/1/a-1.jar",
                "io/grpc/company-internal/1/company-internal-1.jar", "io/grpc/company-internal/maven-metadata.xml",
                "io/grpc/grpc-bom/1.80.0/grpc-bom-1.80.0-private.jar",
                "io/grpc/grpc-bom/1.81.0/grpc-bom-1.81.0.pom", "io/grpc/grpc-bom/1-SNAPSHOT/maven-metadata.xml",
                "org/apache/unknown/a/1/a-1.jar", "org/apachex/a/1/a-1.jar", "org/apache/a/1-SNAPSHOT/a-1-SNAPSHOT.jar",
                "org/apache/a/maven-metadata.xml", jar + "?secret=1", "org/apache/../a/1/a-1.jar",
                "io/grpc/a/1/a-1-linux-x86_64.exe")) smoke.check(path, missing, false);
        for (int code : new int[]{302, 401, 403, 408, 429, 500, 503}) {
            smoke.check(jar, ResolverHttp.failure(code), false);
        }
        smoke.check(jar, new IOException("404"), false);
        smoke.check(jar, new javax.net.ssl.SSLException("failed"), false);
        smoke.check(jar, new java.net.SocketTimeoutException(), false);
        smoke.check(jar, new java.io.EOFException(), false);
        var offline = new DefaultRepositorySystemSession().setOffline(true);
        var repo = new RemoteRepository.Builder("central", "default", CentralTransport.MIRROR).build();
        try {
            new CentralTransport(Map.of("http", () -> { throw new AssertionError(); })).newInstance(offline, repo);
            throw new AssertionError();
        } catch (NoTransporterException expected) {
            System.out.println("Central transport offline checks passed");
        }
    }
}
