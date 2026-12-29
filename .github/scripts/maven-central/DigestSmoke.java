package io.tapstate.ci;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.HexFormat;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequest;
import org.apache.http.HttpVersion;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.conn.ClientConnectionManager;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicHttpResponse;
import org.apache.http.params.HttpParams;
import org.apache.http.protocol.HttpContext;
import org.eclipse.aether.DefaultRepositorySystemSession;
import org.eclipse.aether.spi.connector.transport.GetTask;

/** Exercise the installed transport's response handling with no network stack. */
public final class DigestSmoke {
    private static final String PATH = "org/apache/commons/commons-lang3/3.17.0/commons-lang3-3.17.0.jar";
    private static final byte[] BODY = "fixed-body".getBytes(StandardCharsets.US_ASCII);

    private static final class Response extends BasicHttpResponse implements CloseableHttpResponse {
        boolean closed;

        Response(String checksum) {
            super(HttpVersion.HTTP_1_1, 200, "OK");
            setEntity(new ByteArrayEntity(BODY));
            setHeader("X-Checksum-Sha256", checksum);
        }

        @Override public void close() { closed = true; }
    }

    private static final class Client extends CloseableHttpClient {
        final Response response;
        boolean closed;
        int gets;

        Client(String checksum) { response = new Response(checksum); }

        @Override protected CloseableHttpResponse doExecute(HttpHost host, HttpRequest request, HttpContext context) {
            if (!"GET".equals(request.getRequestLine().getMethod())
                    || !(CentralTransport.CENTRAL + PATH).equals(request.getRequestLine().getUri())) {
                throw new AssertionError("Unexpected Central request");
            }
            gets++;
            return response;
        }

        @Override public HttpParams getParams() { throw new AssertionError(); }
        @Override public ClientConnectionManager getConnectionManager() { throw new AssertionError(); }
        @Override public void close() { closed = true; }
    }

    private static void check(String digest, boolean match) throws Exception {
        var client = new Client(match ? digest : "0".repeat(64));
        // This fixture-only method must resolve before an actual GET is possible.
        HttpClients.use(client);
        var task = new GetTask(URI.create(PATH));
        var original = System.out;
        var output = new ByteArrayOutputStream();
        try (var capture = new PrintStream(output, true, StandardCharsets.UTF_8)) {
            System.setOut(capture);
            CentralTransport.fetch(new DefaultRepositorySystemSession(), PATH, task);
            if (!match) throw new AssertionError("Accepted a corrupt release");
        } catch (IOException error) {
            if (match || !"Maven Central SHA-256 mismatch".equals(error.getMessage())) throw error;
        } finally {
            System.setOut(original);
        }
        String expected = match ? "Maven Central after mirror HTTP 404: " + PATH + " SHA-256 " + digest
                + System.lineSeparator() : "";
        if (!output.toString(StandardCharsets.UTF_8).equals(expected) || !Arrays.equals(task.getDataBytes(), BODY)
                || client.gets != 1 || !client.closed || !client.response.closed) {
            throw new AssertionError("Unexpected transfer result, output or resource lifetime");
        }
    }

    public static void main(String[] args) throws Exception {
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(BODY));
        check(digest, true);
        check(digest, false);
        System.out.println("Central response digest and rejection checks passed");
    }
}
