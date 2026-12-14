package io.tapstate.cli;

import io.tapstate.core.common.BootErrorDefinitions;
import io.tapstate.core.common.JsonReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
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

    @ParameterizedTest
    @ValueSource(strings = {"status", "logs"})
    void theReplReattachesTheStreamToADiscoveredSameClusterMember(String verb) throws Exception {
        boolean status = verb.equals("status");
        String command = status ? "--watch" : "--follow";
        String firstFrame = status ? statusFrame("RUNNING") : logFrame(1, "first member frame");
        String secondFrame = status ? statusFrame("PAUSED") : logFrame(2, "second member frame");
        String firstLine = status ? "pl1  running" : "first member frame";
        String secondLine = status ? "pl1  paused" : "second member frame";
        try (var other = new MemberFace("west", null, false);
                var second = new MemberFace("east", secondFrame, true);
                var first = new MemberFace("east", firstFrame, true);
                var transport = new HttpControlPlaneClient();
                var caller = Executors.newVirtualThreadPerTaskExecutor()) {
            first.members = List.of(other, second);
            var repl = new SocketRepl(transport, first);
            Future<Boolean> stream = caller.submit(() -> repl.repl.dispatch(List.of(verb, "pl1", command)));
            try {
                // A socket flush does not prove the client received the frame before the drop.
                repl.awaitOutput(firstLine);
                first.dropStream();
                assertThat(second.sent.await(10, TimeUnit.SECONDS))
                        .as("stdout: %s; stderr: %s; upgrades: %s -> %s", repl.out, repl.err,
                                first.upgrades, second.upgrades)
                        .isTrue();
                repl.awaitOutput(secondLine);
                assertThat(repl.err.toString()).contains(CliError.AUTH_ISSUER_MISMATCH.code());
                assertThat(first.upgrades).hasValue(1);
                assertThat(second.upgrades).hasValue(1);
                assertThat(other.discovery).hasValue(1);
                assertThat(other.upgrades).hasValue(0);
                assertThat(other.protectedRequests).hasValue(0);
            } finally {
                repl.repl.cancelStream();
                stream.get(5, TimeUnit.SECONDS);
            }
            assertThat(repl.repl.session().landingNode()).isEqualTo(second.url());
            assertThat(repl.repl.lastExitCode()).isZero();
        }
    }

    @Test
    void aClusterReadKeepsJsonOnStdoutWhenTheOnlySeedGoesAway() throws Exception {
        try (var second = new MemberFace("east", null, false);
                var first = new MemberFace("east", null, false);
                var transport = new HttpControlPlaneClient()) {
            first.members = List.of(second);
            var repl = new SocketRepl(transport, first);
            repl.repl.dispatch(List.of("cluster", "members", "-o", "json"), true);
            assertThat(repl.repl.lastExitCode()).isZero();
            assertThat(JsonReader.parse(repl.out.toString())).isInstanceOf(Map.class);
            assertThat(repl.out.toString()).contains("\"clusterId\": \"east\"", second.url().toString());

            int seedRequestsBeforeClose = first.protectedRequests.get();
            first.close();
            first.awaitStopped();
            repl.out.getBuffer().setLength(0);
            repl.repl.dispatch("cluster status -o json");
            assertThat(repl.repl.lastExitCode()).isZero();
            assertThat(JsonReader.parse(repl.out.toString())).isInstanceOf(Map.class);
            assertThat(repl.out.toString()).contains("\"clusterId\": \"east\"", "FULL_CLUSTER_RESTART");
            assertThat(repl.repl.session().landingNode())
                    .as("landing after closing %s, with %s protected requests on the closed seed and %s on the survivor",
                            first.url(), first.protectedRequests.get() - seedRequestsBeforeClose,
                            second.protectedRequests.get())
                    .isEqualTo(second.url());
            assertThat(first.protectedRequests).hasValue(seedRequestsBeforeClose);
            assertThat(second.protectedRequests).hasValue(1);
        }
    }

    @Test
    void pipelineStatusAndExplainUseTheSameClusterFactsAsTheClusterRead() throws Exception {
        try (var seed = new MemberFace("east", null, false); var transport = new HttpControlPlaneClient()) {
            var repl = new SocketRepl(transport, seed);
            var cluster = repl.json("cluster", "status", "-o", "json");
            assertThat(repl.json("cluster", "members", "-o", "json")).isEqualTo(cluster);
            assertThat(cluster.get("observation")).isEqualTo(Map.of("revision", "frozen-7", "quorumPresent", true,
                    "qualified", false, "source", "HAZELCAST"));
            assertThat(cluster.get("lastProfileRejection")).isEqualTo(Map.of("nodeId", "new-node", "bootId", "new-boot",
                    "candidateProfileHash", "different-profile", "state", "INCOMPATIBLE",
                    "code", BootErrorDefinitions.CLUSTER_PROFILE_INVALID.code()));
            var capacity = (Map<?, ?>) cluster.get("capacity");
            assertThat(capacity.get("lastRefusal")).isEqualTo(Map.of("pipeline", "queued", "member", "member-one",
                    "dimension", "processors"));
            var running = ((List<?>) cluster.get("pipelines")).getFirst();
            var backoff = ((List<?>) cluster.get("pipelines")).getLast();
            for (String verb : List.of("status", "explain")) {
                var answer = repl.json(verb, "pl1", "-o", "json");
                var facts = (Map<?, ?>) answer.get("cluster");
                assertThat(facts.get("clusterId")).isEqualTo(cluster.get("clusterId"));
                assertThat(facts.get("topologyRevision")).isEqualTo(cluster.get("topologyRevision"));
                assertThat(facts.get("pipeline")).isEqualTo(running);
                assertThat(((Map<?, ?>) answer.get("explanation")).get("state")).isEqualTo("RUNNING");
                var queued = repl.json(verb, "queued", "-o", "json");
                assertThat(((Map<?, ?>) queued.get("cluster")).get("pipeline")).isEqualTo(backoff);
                assertThat(queued.containsKey("explanation")).isFalse();
            }
            repl.out.getBuffer().setLength(0);
            repl.repl.dispatch(List.of("cluster", "status"), true);
            assertThat(repl.out.toString()).contains("RECOVERING", "FULL_CLUSTER_RESTART", "RETRY_BACKOFF",
                    "CAPACITY_REFUSED", "queuePosition=1", "attempt=2", "appliedRecords", "qualified=false",
                    "capacity used", "capacity refusal", "profile rejection", "INCOMPATIBLE");
            repl.out.getBuffer().setLength(0);
            repl.repl.dispatch("cluster status -o yaml");
            assertThat(repl.repl.lastExitCode()).isZero();
            assertThat(repl.out.toString()).contains("qualified: false", "lastProfileRejection:", "lastRefusal:");
            repl.out.getBuffer().setLength(0);
            repl.repl.dispatch(List.of("status", "queued"), true);
            assertThat(repl.out.toString()).contains("RETRY_BACKOFF", "CAPACITY_REFUSED", "attempt=2");
        }
    }

    private static String statusFrame(String state) {
        return JsonOut.compact(Map.of("pipelineId", "pl1", "state", state));
    }

    private static String logFrame(long timestamp, String message) {
        return JsonOut.compact(Map.of("pipelineId", "pl1", "lines",
                List.of(Map.of("timestampMillis", timestamp, "level", "INFO", "message", message))));
    }

    private static final class SocketRepl {
        final Repl repl;
        final StringWriter out = new StringWriter();
        final StringWriter err = new StringWriter();

        SocketRepl(HttpControlPlaneClient transport, MemberFace seed) {
            var commandLine = Cli.newCommandLine();
            commandLine.setOut(new PrintWriter(out));
            commandLine.setErr(new PrintWriter(err));
            repl = new Repl(commandLine, Path.of("."), transport);
            repl.installMachineToken("fixture-token");
            assertThat(repl.connectForLaunch(seed.url().toString(), true)).isZero();
        }

        void awaitOutput(String line) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!out.toString().contains(line) && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertThat(out.toString()).as("stderr: %s", err).contains(line);
        }

        Map<?, ?> json(String... args) {
            out.getBuffer().setLength(0);
            repl.dispatch(List.of(args), true);
            assertThat(repl.lastExitCode()).as("stderr: %s", err).isZero();
            return (Map<?, ?>) JsonReader.parse(out.toString());
        }
    }

    /** One loopback face serves anonymous discovery, the typed read, and the product client's upgrade. */
    private static final class MemberFace implements AutoCloseable {
        private final ClosingWebsocketServer listener;
        private final String cluster;
        private final String frame;
        private final boolean holdStream;
        private volatile Socket streamConnection;
        volatile List<MemberFace> members = List.of();
        final AtomicInteger protectedRequests = new AtomicInteger();
        final AtomicInteger discovery = new AtomicInteger();
        final AtomicInteger upgrades = new AtomicInteger();
        final CountDownLatch sent = new CountDownLatch(1);

        MemberFace(String cluster, String frame, boolean holdStream) throws IOException {
            this.cluster = cluster;
            this.frame = frame;
            this.holdStream = holdStream;
            listener = ClosingWebsocketServer.serving(this::serve);
        }

        URI url() {
            return listener.baseUrl();
        }

        private void serve(Socket connection) {
            try {
                connection.setSoTimeout(8000);
                String head = ClosingWebsocketServer.readHead(connection.getInputStream());
                String[] request = head.lines().findFirst().orElse("").split(" ");
                if (request.length != 3) return;
                boolean authorized = head.lines().anyMatch("Authorization: Bearer fixture-token"::equalsIgnoreCase);
                if (authorized) protectedRequests.incrementAndGet();
                switch (request[1]) {
                    case "/healthz" -> reply(connection, "200 OK", Map.of());
                    case "/.well-known/tapstate" -> {
                        discovery.incrementAndGet();
                        reply(connection, "200 OK", Map.of("clusterId", cluster, "issuer", "urn:tapstate:cluster:" + cluster,
                                "apiVersion", "tapstate/v1", "authModes", List.of("password", "machine_token")));
                    }
                    case "/api/cluster/members" -> {
                        if (!authorized) {
                            reply(connection, "401 Unauthorized", Map.of());
                            return;
                        }
                        reply(connection, "200 OK", Map.of("clusterId", cluster, "topologyRevision", 7,
                                "recovery", Map.of("status", "RECOVERING", "cause", "FULL_CLUSTER_RESTART"),
                                "profileGeneration", 2, "profileHash", "committed-profile",
                                "observation", Map.of("revision", "frozen-7", "quorumPresent", true,
                                        "qualified", false, "source", "HAZELCAST"),
                                "lastProfileRejection", Map.of("nodeId", "new-node", "bootId", "new-boot",
                                        "candidateProfileHash", "different-profile", "state", "INCOMPATIBLE",
                                        "code", BootErrorDefinitions.CLUSTER_PROFILE_INVALID.code()),
                                "capacity", Map.of("limits", Map.of("appliedRecords", 1000),
                                        "used", Map.of("member-one", Map.of("appliedRecords", 100)),
                                        "lastRefusal", Map.of("pipeline", "queued", "member", "member-one", "dimension", "processors")),
                                "pipelines", List.of(Map.of("pipelineId", "pl1", "executionGeneration", 3,
                                                "participating", List.of("member-one")),
                                        Map.of("pipelineId", "queued", "recovery",
                                                Map.of("status", "RETRY_BACKOFF", "queuePosition", 1, "attempt", 2,
                                                        "reason", Map.of("kind", "CAPACITY_REFUSED",
                                                                "code", "TS0370002")))),
                                "members", members.stream().map(m -> Map.of("nodeId", m.cluster + "-" + m.url().getPort(),
                                        "controlUrl", m.url().toString(), "state", "ACTIVE")).toList()));
                    }
                    case "/api/pipelines/pl1/explain" -> reply(connection, "200 OK", Map.of(
                            "pipelineId", "pl1", "state", "RUNNING", "kind", "ACTIVE", "message", "The run is active.",
                            "freshness", "FRESH", "evidence", List.of(), "cannotSay", List.of(), "next", Map.of(
                                    "action", "OBSERVE", "message", "Observe its progress.")));
                    case "/api/pipelines/queued/explain" -> reply(connection, "404 Not Found",
                            Map.of("code", "TS0400001", "message", "No observation is available."));
                    case "/api/pipelines/pl1/status/watch", "/api/pipelines/pl1/logs/follow" -> {
                        upgrades.incrementAndGet();
                        if (authorized && frame != null) stream(connection, head);
                    }
                    default -> reply(connection, "404 Not Found", Map.of());
                }
            } catch (IOException closed) {
                // A dropped or cancelled stream closes its socket.
            }
        }

        private void stream(Socket connection, String head) throws IOException {
            ClosingWebsocketServer.replyToUpgrade(connection, ClosingWebsocketServer.handshakeKey(head));
            streamConnection = connection;
            ClosingWebsocketServer.sendFrame(connection, frame);
            sent.countDown();
            if (holdStream) {
                while (connection.getInputStream().read() >= 0) { }
            }
        }

        void dropStream() throws IOException {
            streamConnection.close();
        }

        private static void reply(Socket connection, String status, Map<String, ?> json) throws IOException {
            byte[] body = JsonOut.compact(json).getBytes(StandardCharsets.UTF_8);
            var out = connection.getOutputStream();
            out.write(("HTTP/1.1 " + status + "\r\nContent-Type: application/json\r\nContent-Length: "
                    + body.length + "\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.write(body);
        }

        @Override
        public void close() throws IOException {
            listener.close();
        }

        void awaitStopped() throws InterruptedException {
            assertThat(listener.accepting.join(Duration.ofSeconds(10)))
                    .as("the member has stopped accepting and serving requests")
                    .isTrue();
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
        private final java.util.function.Consumer<Socket> memberFace;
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
            this(socket, frame, pong, wrongPong, waitForPeerClose, null);
        }

        private ClosingWebsocketServer(ServerSocket socket, String frame, boolean pong, boolean wrongPong,
                boolean waitForPeerClose, java.util.function.Consumer<Socket> memberFace) {
            this.socket = socket;
            this.frame = frame;
            this.pong = pong;
            this.wrongPong = wrongPong;
            this.waitForPeerClose = waitForPeerClose;
            this.memberFace = memberFace;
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

        static ClosingWebsocketServer serving(java.util.function.Consumer<Socket> memberFace) throws IOException {
            return new ClosingWebsocketServer(new ServerSocket(0, 16, InetAddress.getLoopbackAddress()),
                    null, false, false, false, memberFace);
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
                    if (memberFace != null) {
                        memberFace.accept(connection);
                        continue;
                    }
                    shakeHands(connection);
                    if (frame != null) {
                        sendFrame(connection, frame);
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

        private static void sendFrame(Socket connection, String frame) throws IOException {
            byte[] bytes = frame.getBytes(StandardCharsets.UTF_8);
            var output = new java.io.DataOutputStream(connection.getOutputStream());
            output.writeByte(0x81);
            if (bytes.length < 126) {
                output.writeByte(bytes.length);
            } else {
                output.writeByte(126);
                output.writeShort(bytes.length);
            }
            output.write(bytes);
            output.flush();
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
