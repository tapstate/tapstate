package io.tapstate.cli;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * A streamed read that loses its connection ends the call, rather than attaching again to the address
 * it was given. The address is one member; which member to try next is a question only the session can
 * answer, and a transport that answers it by retrying the same address is how a watch stays pointed at
 * a node that is gone -- silently, because from the outside a stuck watch and a quiet one look alike.
 *
 * <p>Driven over a real socket that performs the websocket handshake and then closes, because that is
 * the behaviour under test: nothing else in the tree opens one of these, so a double here would be a
 * double of the thing being measured.
 */
class AStreamedReadEndsSoTheSessionCanMoveTest {

    private static HttpControlPlaneClient quickLivenessClient() {
        return new HttpControlPlaneClient(HttpControlPlaneClient.PROBE_TIMEOUT, HttpControlPlaneClient.HEAVY_TIMEOUT,
                java.time.Duration.ofMillis(100), java.time.Duration.ofMillis(500));
    }

    @Test
    void cancellationEndsTheWatchWhileTheUpgradeResponseIsHeld() throws Exception {
        var stopped = new AtomicBoolean();
        try (var caller = Executors.newVirtualThreadPerTaskExecutor();
                var client = new HttpControlPlaneClient();
                var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            URI address = URI.create("http://127.0.0.1:" + server.getLocalPort());
            Future<String> watch = caller.submit(() ->
                    client.watchStatus(address, "tok", "pl1", (a, b, c, d) -> {}, stopped::get));

            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                String key = ClosingWebsocketServer.readKey(peer.getInputStream());
                assertThat(key).as("WebSocket upgrade request received").isNotBlank();

                stopped.set(true);
                try {
                    assertThat(watch.get(1, TimeUnit.SECONDS)).isNull();
                } catch (TimeoutException stillWaiting) {
                    ClosingWebsocketServer.replyToUpgrade(peer, key);
                    assertThat(watch.get(5, TimeUnit.SECONDS)).isNull();
                    throw new AssertionError("Cancelled watch was still waiting after one second "
                            + "and returned only when the peer sent the WebSocket upgrade response", stillWaiting);
                }
            } finally {
                stopped.set(true);
                watch.cancel(true);
            }
        }
    }

    @Test
    void cancellationBeforeUpgradeHandoffNeverDeliversTheFirstFrame() throws Exception {
        var canCancel = new CountDownLatch(1);
        var delivered = new CountDownLatch(1);
        var checks = new AtomicInteger();
        try (var caller = Executors.newVirtualThreadPerTaskExecutor();
                var client = new HttpControlPlaneClient();
                var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            URI address = URI.create("http://127.0.0.1:" + server.getLocalPort());
            Future<String> watch = caller.submit(() -> client.watchStatus(address, "tok", "pl1",
                    (a, b, c, d) -> delivered.countDown(), () -> {
                        if (checks.incrementAndGet() == 1) {
                            return false;
                        }
                        try {
                            return canCancel.await(3, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return true;
                        }
                    }));
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                String key = ClosingWebsocketServer.readKey(peer.getInputStream());
                assertThat(key).isNotBlank();
                var out = peer.getOutputStream();
                byte[] frame = "{\"pipelineId\":\"pl1\",\"state\":\"FAILED\"}".getBytes(StandardCharsets.UTF_8);
                out.write(ClosingWebsocketServer.upgradeResponse(key));
                out.write(0x81);
                out.write(frame.length);
                out.write(frame);
                out.flush();

                assertThat(delivered.await(1, TimeUnit.SECONDS))
                        .as("the listener has not taken ownership of the upgrade").isFalse();
                canCancel.countDown();
                assertThat(watch.get(2, TimeUnit.SECONDS)).isNull();
                assertThat(peer.getInputStream().read()).isEqualTo(-1);
                assertThat(delivered.getCount()).isEqualTo(1);
            } finally {
                canCancel.countDown();
                watch.cancel(true);
            }
        }
    }

    @Test
    void aPartialUpgradeResponseCannotOutliveTheLightBudget() throws Exception {
        try (var caller = Executors.newVirtualThreadPerTaskExecutor();
                var client = new HttpControlPlaneClient(java.time.Duration.ofMillis(500),
                        HttpControlPlaneClient.HEAVY_TIMEOUT);
                var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            URI address = URI.create("http://127.0.0.1:" + server.getLocalPort());
            Future<String> watch = caller.submit(() ->
                    client.watchStatus(address, "tok", "pl1", (a, b, c, d) -> {}, () -> false));
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(2500);
                assertThat(ClosingWebsocketServer.readKey(peer.getInputStream())).isNotBlank();
                peer.getOutputStream().write(("HTTP/1.1 503 Service Unavailable\r\n"
                        + "Content-Length: 100\r\nConnection: close\r\n\r\nx")
                        .getBytes(StandardCharsets.US_ASCII));
                peer.getOutputStream().flush();

                assertThat(peer.getInputStream().read()).as("the incomplete response is released").isEqualTo(-1);
                assertThat(watch.get(2, TimeUnit.SECONDS)).isNull();
            } finally {
                watch.cancel(true);
            }
        }
    }

    @Test
    void aSilentUpgradeEndsOneAttachWithinTheLightBudgetAndBackoff() throws Exception {
        try (var caller = Executors.newVirtualThreadPerTaskExecutor();
                var client = new HttpControlPlaneClient();
                var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            URI address = URI.create("http://127.0.0.1:" + server.getLocalPort());
            long started = System.nanoTime();
            Future<String> watch = caller.submit(() ->
                    client.watchStatus(address, "tok", "pl1", (a, b, c, d) -> {}, () -> false));
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                assertThat(ClosingWebsocketServer.readKey(peer.getInputStream())).isNotBlank();
                assertThat(peer.getInputStream().read()).isEqualTo(-1);
                assertThat(watch.get(2, TimeUnit.SECONDS)).isNull();
                assertThat(System.nanoTime() - started).isGreaterThanOrEqualTo(
                        HttpControlPlaneClient.PROBE_TIMEOUT.toNanos() + TimeUnit.SECONDS.toNanos(1));
                server.setSoTimeout(200);
                org.assertj.core.api.Assertions.assertThatThrownBy(server::accept)
                        .isInstanceOf(java.net.SocketTimeoutException.class);
            }
        }
    }

    @Test
    void interruptingALogWorkerClosesALateUpgradeWithoutDeliveringItsFrame() throws Exception {
        var worker = new java.util.concurrent.atomic.AtomicReference<Thread>();
        var frames = new AtomicInteger();
        try (var caller = Executors.newVirtualThreadPerTaskExecutor();
                var client = new HttpControlPlaneClient();
                var server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            server.setSoTimeout(5000);
            URI address = URI.create("http://127.0.0.1:" + server.getLocalPort());
            Future<Boolean> follow = caller.submit(() -> {
                worker.set(Thread.currentThread());
                client.followLogs(address, "tok", "pl1", (pipeline, lines) -> frames.incrementAndGet(), () -> false);
                return Thread.currentThread().isInterrupted();
            });
            try (Socket peer = server.accept()) {
                peer.setSoTimeout(5000);
                String key = ClosingWebsocketServer.readKey(peer.getInputStream());
                assertThat(key).isNotBlank();
                worker.get().interrupt();
                assertThat(follow.get(1, TimeUnit.SECONDS)).isTrue();
                byte[] frame = """
                        {"pipelineId":"pl1","lines":[{"timestampMillis":1,"level":"INFO","message":"late"}]}
                        """.getBytes(StandardCharsets.UTF_8);
                var response = new java.io.ByteArrayOutputStream();
                response.write(ClosingWebsocketServer.upgradeResponse(key));
                response.write(0x81);
                response.write(frame.length);
                response.write(frame);
                response.writeTo(peer.getOutputStream());
                assertThat(peer.getInputStream().read()).isEqualTo(-1);
                assertThat(frames).hasValue(0);
            }
        }
    }

    @Test
    void aLogFollowSendsItsCursorAndDeliversTheOpeningPage() throws Exception {
        var cursor = new RemoteLogCursor("generation", 7);
        var page = new java.util.concurrent.atomic.AtomicReference<LogsOutcome.Found>();
        String frame = """
                {"pipelineId":"pl1","lines":[{"timestampMillis":1,"level":"INFO","message":"first"}],
                "nextCursor":{"generation":"generation","sequence":8}}
                """;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.untilPeerCloses(frame); var client = new HttpControlPlaneClient()) {
            client.followLogs(server.baseUrl(), "tok", "pl1", cursor, new LogStream() {
                public void lines(String pipelineId, java.util.List<RemoteLogLine> lines) {
                    throw new AssertionError("opening page lost its cursor");
                }

                @Override
                public void page(LogsOutcome.Found found) {
                    page.set(found);
                }
            }, () -> page.get() != null || System.nanoTime() >= deadline);
            assertThat(server.requestLine).isEqualTo("GET /api/pipelines/pl1/logs/follow?after=generation%3A7 HTTP/1.1");
            assertThat(page.get()).isNotNull();
            assertThat(page.get().nextCursor()).isEqualTo(new RemoteLogCursor("generation", 8));
            assertThat(page.get().lines()).extracting(RemoteLogLine::message).containsExactly("first");
        }
    }

    @Test
    void aQuietHealthyPeerStaysOnTheSameConnectionAcrossSeveralPongs() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.withPongs(false); var client = quickLivenessClient()) {
            client.watchStatus(server.baseUrl(), "tok", "pl1", (a,b,c,d) -> {},
                    () -> server.pongs.get() >= 3 || System.nanoTime() >= deadline);
            assertThat(server.pongs.get()).isGreaterThanOrEqualTo(3);
            assertThat(server.accepted()).isEqualTo(1);
        }
    }

    @Test
    void anUnmatchedPongDoesNotKeepADeadLogFollowAlive() throws Exception {
        var timedOut = new java.util.concurrent.atomic.AtomicBoolean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.withPongs(true); var client = quickLivenessClient()) {
            client.followLogs(server.baseUrl(), "tok", "pl1", (pipeline, lines) -> {}, () -> {
                if (System.nanoTime() >= deadline) timedOut.set(true);
                return timedOut.get();
            });
            assertThat(timedOut).isFalse();
            assertThat(server.pongs.get()).isGreaterThanOrEqualTo(1);
            assertThat(server.accepted()).isEqualTo(1);
        }
    }

    @Test
    void cancellationDoesNotWaitForAnOutstandingPingDeadline() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.withPongs(true);
                var client = new HttpControlPlaneClient(HttpControlPlaneClient.PROBE_TIMEOUT, HttpControlPlaneClient.HEAVY_TIMEOUT,
                        java.time.Duration.ofMillis(100), java.time.Duration.ofSeconds(30))) {
            client.watchStatus(server.baseUrl(), "tok", "pl1", (a,b,c,d) -> {},
                    () -> server.pongs.get() > 0 || System.nanoTime() >= deadline);
            assertThat(server.pongs.get()).isPositive();
            assertThat(System.nanoTime()).isLessThan(deadline);
            assertThat(server.accepted()).isEqualTo(1);
        }
    }

    @Test
    void aPolicyRefusalAfterAPingKeepsItsCodeWithoutReattaching() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.refusingAfterPing(); var client = quickLivenessClient()) {
            String refusal = client.watchStatus(server.baseUrl(), "tok", "pl1", (a,b,c,d) -> {},
                    () -> System.nanoTime() >= deadline);
            assertThat(refusal).isEqualTo("TS0280004");
            assertThat(server.accepted()).isEqualTo(1);
        }
    }

    @Test
    void aRealStatusFrameKeepsItsCapturedDiagnosticAndPrimaryParameters() throws Exception {
        String frame = """
                {"pipelineId":"pl1","state":"FAILED","failure":{"code":"TS0060027","params":{"detail":"safe detail"},
                "message":"write refused","diagnostic":{"message":"captured owner","cause":{"message":"safe cause"}}}}
                """;
        var observed = new java.util.concurrent.atomic.AtomicReference<StatusOutcome.Found>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.untilPeerCloses(frame); var client = new HttpControlPlaneClient()) {
            client.watchStatus(server.baseUrl(), "tok", "pl1", new StatusStream() {
                public void state(String pipeline, String state, String code, String message) { throw new AssertionError("frame flattened"); }
                public void state(StatusOutcome.Found found) { observed.set(found); }
            }, () -> observed.get() != null || System.nanoTime() >= deadline);
            assertThat(observed.get()).isNotNull();
            assertThat(observed.get().failureParams()).containsEntry("detail", "safe detail");
            assertThat(observed.get().diagnostic()).containsEntry("message", "captured owner");
            assertThat(observed.get().diagnostic().get("cause")).isEqualTo(java.util.Map.of("message", "safe cause"));
        }
    }

    @Test
    void aDroppedStreamAfterAFrameAlsoEndsWithoutAUserCancellation() throws Exception {
        var timedOut = new java.util.concurrent.atomic.AtomicBoolean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        try (var server = ClosingWebsocketServer.start("{\"pipelineId\":\"pl1\",\"state\":\"FAILED\"}");
                var client = new HttpControlPlaneClient(HttpControlPlaneClient.PROBE_TIMEOUT, HttpControlPlaneClient.HEAVY_TIMEOUT,
                        java.time.Duration.ofMillis(100), java.time.Duration.ofMillis(500))) {
            client.watchStatus(server.baseUrl(), "tok", "pl1", (a, b, c, d) -> {}, () -> {
                if (System.nanoTime() >= deadline) timedOut.set(true);
                return timedOut.get();
            });
            assertThat(timedOut).as("a closed peer must end the stream without user cancellation").isFalse();
        }
    }

    @Test
    void aDroppedStreamEndsTheCallInsteadOfAttachingAgainToTheSameNode() throws Exception {
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (ClosingWebsocketServer server = ClosingWebsocketServer.start();
                HttpControlPlaneClient client = new HttpControlPlaneClient()) {

            // The user has not stopped it: this stream ends only because the connection did.
            Future<String> call = caller.submit(() ->
                    client.watchStatus(server.baseUrl(), "tok", "pl1", (a, b, c, d) -> { }, () -> false));

            String refusal;
            try {
                refusal = call.get(20, TimeUnit.SECONDS);
            } catch (TimeoutException neverReturned) {
                call.cancel(true);
                fail("the call never ended: the transport attached again instead of handing the "
                        + "decision back, and it had attached " + server.accepted() + " times by now");
                return;
            }

            assertThat(refusal)
                    .as("a dropped connection is not a coded refusal; only the server closing with one is")
                    .isNull();
            assertThat(server.accepted())
                    .as("exactly one attach per call, so the caller chooses where the next one goes")
                    .isEqualTo(1);
        } finally {
            caller.shutdownNow();
        }
    }

    /**
     * Accepts websocket connections, completes the handshake, and closes -- a member that went away
     * mid-stream. It keeps accepting afterwards, so an attach that should not happen is counted rather
     * than refused (a refused connection would look like the server's doing, not the client's).
     */
    private static final class ClosingWebsocketServer implements AutoCloseable {

        private static final String HANDSHAKE_MAGIC = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

        private final ServerSocket socket;
        private final String frame;
        private final boolean pong;
        private final boolean wrongPong;
        private final boolean waitForPeerClose;
        private volatile boolean refuse;
        private volatile String requestLine;
        private final AtomicInteger pongs = new AtomicInteger();
        private final Thread accepting;
        private final AtomicInteger accepted = new AtomicInteger();

        private ClosingWebsocketServer(ServerSocket socket, String frame) {
            this(socket, frame, false, false);
        }

        private ClosingWebsocketServer(ServerSocket socket, String frame, boolean pong, boolean wrongPong) {
            this(socket, frame, pong, wrongPong, false);
        }

        private ClosingWebsocketServer(ServerSocket socket, String frame, boolean pong, boolean wrongPong,
                boolean waitForPeerClose) {
            this.socket = socket;
            this.frame = frame;
            this.pong = pong;
            this.wrongPong = wrongPong;
            this.waitForPeerClose = waitForPeerClose;
            this.accepting = new Thread(this::acceptUntilClosed, "closing-websocket-server");
            this.accepting.setDaemon(true);
            this.accepting.start();
        }

        static ClosingWebsocketServer start() throws IOException {
            // Bound to the loopback address itself, not to every interface: a wildcard bind does not
            // reserve the loopback address, so the port could already belong to something else there.
            return start(null);
        }

        static ClosingWebsocketServer start(String frame) throws IOException {
            return new ClosingWebsocketServer(new ServerSocket(0, 16, InetAddress.getLoopbackAddress()), frame);
        }

        static ClosingWebsocketServer untilPeerCloses(String frame) throws IOException {
            return new ClosingWebsocketServer(new ServerSocket(0, 16, InetAddress.getLoopbackAddress()),
                    frame, false, false, true);
        }

        static ClosingWebsocketServer withPongs(boolean wrong) throws IOException {
            return new ClosingWebsocketServer(new ServerSocket(0, 16, InetAddress.getLoopbackAddress()), null, true, wrong);
        }

        static ClosingWebsocketServer refusingAfterPing() throws IOException {
            var server = withPongs(false);
            server.refuse = true;
            return server;
        }

        URI baseUrl() {
            return URI.create("http://127.0.0.1:" + socket.getLocalPort());
        }

        int accepted() {
            return accepted.get();
        }

        private void acceptUntilClosed() {
            while (!socket.isClosed()) {
                try (Socket connection = socket.accept()) {
                    accepted.incrementAndGet();
                    shakeHands(connection);
                    if (frame != null) {
                        byte[] bytes = frame.getBytes(StandardCharsets.UTF_8);
                        var output = new java.io.DataOutputStream(connection.getOutputStream());
                        output.writeByte(0x81);
                        if (bytes.length < 126) output.writeByte(bytes.length);
                        else { output.writeByte(126); output.writeShort(bytes.length); }
                        output.write(bytes); output.flush();
                    }
                    if (waitForPeerClose) {
                        // A flushed frame is not a delivery acknowledgement. Keep this content fixture
                        // alive until the client observes it and cancels; abrupt EOF is tested separately.
                        connection.setSoTimeout(5000);
                        while (connection.getInputStream().read() >= 0) { }
                    }
                    if (pong) answerPings(connection);
                } catch (IOException | RuntimeException closedOrRefused) {
                    return;
                }
            }
        }

        private void answerPings(Socket connection) throws IOException {
            var input = new java.io.DataInputStream(connection.getInputStream());
            var output = new java.io.DataOutputStream(connection.getOutputStream());
            while (!socket.isClosed()) {
                int opcode = input.readUnsignedByte() & 15;
                int length = input.readUnsignedByte();
                boolean masked = (length & 128) != 0;
                length &= 127;
                if (opcode != 9 || length > 125) return;
                byte[] mask = masked ? input.readNBytes(4) : new byte[4];
                byte[] payload = input.readNBytes(length);
                if (payload.length != length) return;
                if (masked) for (int i = 0; i < length; i++) payload[i] ^= mask[i % 4];
                if (refuse) {
                    byte[] reason = "TS0280004".getBytes(StandardCharsets.UTF_8);
                    output.writeByte(0x88); output.writeByte(reason.length + 2); output.writeShort(1008);
                    output.write(reason); output.flush();
                    return;
                }
                if (wrongPong && length > 0) payload[0] ^= 1;
                output.writeByte(0x8a); output.writeByte(length); output.write(payload); output.flush();
                pongs.incrementAndGet();
            }
        }

        private void shakeHands(Socket connection) throws IOException {
            String head = readHead(connection.getInputStream());
            requestLine = head.lines().findFirst().orElse("");
            String key = handshakeKey(head);
            if (key == null) {
                return;
            }
            replyToUpgrade(connection, key);
            // and then the member goes away, without a close frame -- which is what going away looks like
        }

        private static void replyToUpgrade(Socket connection, String key) throws IOException {
            OutputStream out = connection.getOutputStream();
            out.write(upgradeResponse(key));
            out.flush();
        }

        private static byte[] upgradeResponse(String key) {
            return ("HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept(key) + "\r\n\r\n")
                    .getBytes(StandardCharsets.UTF_8);
        }

        /** Reads the request head and returns the handshake key, or null if the head never arrives. */
        private static String readKey(InputStream in) throws IOException {
            return handshakeKey(readHead(in));
        }

        private static String readHead(InputStream in) throws IOException {
            StringBuilder head = new StringBuilder();
            int b;
            while (head.length() < 8192 && (b = in.read()) >= 0) {
                head.append((char) b);
                if (head.length() >= 4 && head.lastIndexOf("\r\n\r\n") == head.length() - 4) {
                    break;
                }
            }
            return head.toString();
        }

        private static String handshakeKey(String head) {
            for (String line : head.split("\r\n")) {
                if (line.toLowerCase(java.util.Locale.ROOT).startsWith("sec-websocket-key:")) {
                    return line.substring(line.indexOf(':') + 1).trim();
                }
            }
            return null;
        }

        private static String accept(String key) {
            try {
                MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
                return Base64.getEncoder().encodeToString(
                        sha1.digest((key + HANDSHAKE_MAGIC).getBytes(StandardCharsets.UTF_8)));
            } catch (java.security.NoSuchAlgorithmException impossible) {
                throw new IllegalStateException("SHA-1 is required of every JRE", impossible);
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
            accepting.interrupt();
        }
    }
}
