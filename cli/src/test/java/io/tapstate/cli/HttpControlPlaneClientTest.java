package io.tapstate.cli;

import com.sun.net.httpserver.HttpServer;
import io.tapstate.core.common.JsonReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * The production HTTP reachability probe against a tiny in-JVM server: {@code GET /healthz} returning
 * 200 means healthy, any non-200 or any I/O failure (connection refused) means not healthy and never
 * throws. Uses the JDK's own {@code HttpServer} so the test carries no dependency.
 */
class HttpControlPlaneClientTest {

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0280005", "lifecycle.unknown-pipeline"})
    void codedUnknownPipelineDoesNotEnableTheUncheckedLegacyStartPath(String code) throws Exception {
        HttpServer server = serverReplying("/api/pipelines/ghost/start-checks", 404,
                "{\"code\":\"" + code + "\",\"params\":{\"pipeline\":\"ghost\"},\"message\":\"Not applied.\"}");
        try {
            var result = new HttpControlPlaneClient().startChecks(baseOf(server), "token", "ghost", "rerun");
            assertThat(result).isInstanceOfSatisfying(StartChecksOutcome.Rejected.class, rejected -> {
                assertThat(rejected.code()).isEqualTo(code);
                assertThat(rejected.params()).containsEntry("pipeline", "ghost");
            });
        } finally { server.stop(0); }
    }

    @Test
    void absentStartChecksResourceStillUsesTheLegacyCompatibilityOutcome() throws Exception {
        HttpServer server = serverReplying("/api/pipelines/ghost/start-checks", 404, "{}");
        try {
            assertThat(new HttpControlPlaneClient().startChecks(baseOf(server), "token", "ghost", "rerun"))
                    .isInstanceOf(StartChecksOutcome.NotSupported.class);
        } finally { server.stop(0); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0380001", "connector.not-found"})
    void catalogRefusalDoesNotEnablePreviewFallback(String code) throws Exception {
        HttpServer server = serverReplying("/api/connector-center/mysql:download", 404,
                """
                {"code":"%s","params":{"connector":"mysql"},"message":"Connector is unavailable."}
                """.formatted(code));
        try {
            var result = new HttpControlPlaneClient().downloadConnector(baseOf(server), "token", "mysql");
            assertThat(result).containsInstanceOf(ConnectorRegisterOutcome.Rejected.class);
            assertThat(((ConnectorRegisterOutcome.Rejected) result.orElseThrow()).code()).isEqualTo(code);
        } finally { server.stop(0); }
    }

    @Test
    void absentConnectorDownloadRouteStillAllowsPreviewFallback() throws Exception {
        HttpServer server = serverReplying("/api/connector-center/mysql:download", 404, "{}");
        try {
            assertThat(new HttpControlPlaneClient().downloadConnector(baseOf(server), "token", "mysql")).isEmpty();
        } finally { server.stop(0); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    @Timeout(10)
    void readsTheFinalResultOfAnAcceptedConnectorDownload(boolean installed) throws Exception {
        String hash = "a".repeat(64);
        String operation = "242a7615-7ee0-46a7-84ce-d2cda0a4f17d";
        String finalBody = installed ? """
                {"state":"INSTALLED","connectorId":"mysql","sha256":"%s","pdkApiVersion":"2.0.11",
                 "newlyRegistered":true}
                """.formatted(hash) : """
                {"state":"FAILED","errorCode":"TS0380002"}
                """;
        var polls = new AtomicInteger();
        var methods = new java.util.concurrent.ConcurrentLinkedQueue<String>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/connector-center/mysql:download", exchange -> {
            methods.add(exchange.getRequestMethod());
            respond(exchange, 202, "{\"operationId\":\"" + operation + "\"}");
        });
        server.createContext("/api/connector-center/operations/" + operation, exchange -> {
            methods.add(exchange.getRequestMethod());
            respond(exchange, 200, polls.incrementAndGet() == 1 ? "{\"state\":\"PENDING\"}" : finalBody);
        });
        server.start();
        try {
            var result = new HttpControlPlaneClient().downloadConnector(baseOf(server), "token", "mysql");
            if (installed) {
                assertThat(result).contains(new ConnectorRegisterOutcome.Registered(
                        new RegisteredConnector("mysql", hash, "2.0.11", true)));
            } else {
                assertThat(result).containsInstanceOf(ConnectorRegisterOutcome.Rejected.class);
                assertThat(((ConnectorRegisterOutcome.Rejected) result.orElseThrow()).code()).isEqualTo("TS0380002");
            }
            assertThat(methods).containsExactly("POST", "GET", "GET");
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer serverReplying(int status, String body) throws Exception {
        return serverReplying("/healthz", status, body);
    }

    private static HttpServer serverReplying(String path, int status, String body) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(path, exchange -> respond(exchange, status, body));
        server.start();
        return server;
    }

    private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String body)
            throws java.io.IOException {
        byte[] bytes = body == null ? new byte[0] : body.getBytes(StandardCharsets.UTF_8);
        try (exchange) {
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            }
        }
    }

    private static URI baseOf(HttpServer server) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private static URI unreachableBase() {
        // A listener cannot own TCP port zero, so no other process can answer between fixture setup
        // and the request. Binding a socket to zero instead asks the kernel to allocate another port.
        return URI.create("http://127.0.0.1:0");
    }

    @Test
    void theTopologyBodyDecodesBothItsHalves() throws Exception {
        // The only place the server's JSON becomes the client's records. Every case above this seam
        // hands the REPL an outcome that was built in Java, so a field spelled differently here, or a
        // number the server sends where text is read, shows up as an answer with a hole in it and
        // nothing else notices.
        HttpServer server = serverReplying("/api/cluster/members", 200, """
                {"clusterId":"cluster-a","topologyRevision":7,
                 "members":[{"nodeId":"node-a","memberUuid":"uuid-a","bootId":"boot-a",
                             "hzAddress":"[127.0.0.1]:5701","controlUrl":"https://a.example:8443",
                             "state":"ACTIVE"}],
                 "pipelines":[{"pipelineId":"orders",
                   "controllerClaim":{"resourceId":"orders","ownerNodeId":"node-b",
                     "ownerBootId":"boot-b","claimGeneration":3,"executionGeneration":7,
                     "topologyRevision":4,"leased":true},
                   "captureClaims":[{"resourceId":"capture-f00d","ownerNodeId":"node-a",
                     "ownerBootId":"boot-a","claimGeneration":1,"executionGeneration":1,
                     "topologyRevision":4,"leased":false}],
                   "measuredAt":"2026-09-19T08:30:00Z","measuredFrom":["uuid-a","uuid-b"],
                   "awaitingRebalance":["node-c"],
                   "vertices":[{"name":"serve-orders","requested":null,"effective":2,
                     "computedLocal":null,"executionId":"exec-1",
                     "processors":[{"index":0,"memberUuid":"uuid-a","nodeId":"node-a"},
                                   {"index":1,"localIndex":0,"memberUuid":"uuid-b","nodeId":"node-b",
                                    "backlog":12,"frontierGaps":{"shop":40},
                                    "frontierStalledMillis":{"shop":1200},
                                    "queuedByStream":{"shop.orders":30},"inFlightByTable":{"orders":512}}]}]}]}
                """);
        try {
            ClusterMembersOutcome outcome =
                    new HttpControlPlaneClient().clusterMembers(baseOf(server), "tok");

            assertThat(outcome).isInstanceOf(ClusterMembersOutcome.Listed.class);
            ClusterMembersOutcome.Listed listed = (ClusterMembersOutcome.Listed) outcome;
            assertThat(listed.members()).extracting(RemoteClusterMember::nodeId)
                    .containsExactly("node-a");
            assertThat(listed.pipelines()).hasSize(1);
            RemotePipeline pipeline = listed.pipelines().get(0);
            assertThat(pipeline.controllerClaim())
                    .isEqualTo(new RemoteClaim("orders", "node-b", "boot-b", 3L, 7L, true, 4L, null));
            assertThat(pipeline.captureClaims())
                    .as("a capture's ownership is its own, with its own generations and its own lease")
                    .containsExactly(
                            new RemoteClaim("capture-f00d", "node-a", "boot-a", 1L, 1L, false, 4L, null));
            assertThat(pipeline.measuredAt())
                    .as("read as a time, so a server that sent a number instead would be caught here "
                            + "rather than by a reader wondering why a placement has no moment")
                    .isEqualTo("2026-09-19T08:30:00Z");
            assertThat(pipeline.measuredFrom()).containsExactly("uuid-a", "uuid-b");
            assertThat(pipeline.awaitingRebalance()).containsExactly("node-c");
            assertThat(pipeline.vertices()).hasSize(1);
            RemoteVertex vertex = pipeline.vertices().get(0);
            assertThat(vertex.name()).isEqualTo("serve-orders");
            assertThat(vertex.effective()).isEqualTo(2);
            assertThat(vertex.requested())
                    .as("null is what the server said, and it must not arrive as a zero a reader would "
                            + "take for a parallelism somebody asked for")
                    .isNull();
            assertThat(vertex.processors())
                    .as("what a processor carries arrives with it, and a processor the server said nothing "
                            + "of that about arrives with nothing rather than with zeros")
                    .containsExactly(
                            new RemoteProcessor(0, "uuid-a", "node-a"),
                            new RemoteProcessor(1, 0, "uuid-b", "node-b", 12L, Map.of("shop", 40L),
                                    Map.of("shop", 1200L), Map.of("shop.orders", 30L), Map.of("orders", 512L)));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anAggregateReportKeepsANullGroupValueApartFromAnEmptyOne() {
        AggregateCheckOutcome.Found found = HttpControlPlaneClient.aggregateReport("""
                {"pipeline":"pl1","step":"by_region","repaired":false,"groups":2,"next":"c1","conflicts":3,"withheld":1,
                 "findings":[{"group":{"region":null,"kind":""},"verdict":"mismatch","fields":["revenue","(rows)"],
                              "code":"aggregate.sum-out-of-range","field":"revenue"}]}""");

        assertThat(found.groups()).isEqualTo(2);
        assertThat(found.next()).isEqualTo("c1");
        assertThat(found.conflicts()).isEqualTo(3);
        assertThat(found.withheld()).isEqualTo(1);
        AggregateCheckOutcome.Finding finding = found.findings().get(0);
        assertThat(finding.group()).containsEntry("region", null).containsEntry("kind", "");
        assertThat(finding.verdict()).isEqualTo("mismatch");
        assertThat(finding.fields()).containsExactly("revenue", "(rows)");
        assertThat(finding.code()).isEqualTo("aggregate.sum-out-of-range");
        assertThat(finding.field()).isEqualTo("revenue");
    }

    @Test
    void anAggregateAnswerThatIsNotAReportIsNotReadAsAnEmptyOne() {
        // An empty report says every group matched; a body nobody could read must not say that.
        assertThat(HttpControlPlaneClient.aggregateReport("{\"findings\":[]}")).isNull();
        assertThat(HttpControlPlaneClient.aggregateReport(
                "{\"groups\":1,\"findings\":[{\"group\":{},\"fields\":[]}]}")).isNull();
    }

    @Test
    void healthyWhenHealthzReturns200() throws Exception {
        HttpServer server = serverReplying(200, "ok");
        try {
            assertThat(new HttpControlPlaneClient().isHealthy(baseOf(server))).isTrue();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void notHealthyWhenHealthzReturnsNon200() throws Exception {
        HttpServer server = serverReplying(503, null);
        try {
            assertThat(new HttpControlPlaneClient().isHealthy(baseOf(server))).isFalse();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void notHealthyForAnUnreachablePortWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().isHealthy(unreachableBase())).isFalse();
    }

    @Test
    void notHealthyForAHostlessUriWithoutThrowing() {
        // `http://foo:bar` parses but a non-numeric port makes the authority registry-based, so it has
        // no host; building the request throws IllegalArgumentException, which must resolve to not
        // healthy rather than propagate, honoring the never-throws contract
        assertThat(new HttpControlPlaneClient().isHealthy(URI.create("http://foo:bar"))).isFalse();
    }

    @Test
    void issuerDiscoveryUsesTheWellKnownGetWithoutAnyAuthorizationHeader() throws Exception {
        AtomicReference<String> authorization = new AtomicReference<>("not-called");
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/.well-known/tapstate", exchange -> {
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            byte[] body = ("{\"issuer\":\"urn:tapstate:cluster:01J5FIXTURE\","
                    + "\"clusterId\":\"01J5FIXTURE\",\"apiVersion\":\"tapstate/v1\","
                    + "\"authModes\":[\"password\",\"machine_token\"]}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(body);
            }
            exchange.close();
        });
        server.start();
        try {
            assertThat(new HttpControlPlaneClient().discover(baseOf(server)))
                    .isEqualTo(new DiscoveryOutcome.Discovered(
                            "urn:tapstate:cluster:01J5FIXTURE", "01J5FIXTURE", "tapstate/v1",
                            List.of("password", "machine_token")));
            assertThat(authorization.get()).isNull();
        } finally {
            server.stop(0);
        }
    }

    // --- the version the server reports: one field, and never a throw -----------------------------

    /*
     * Every way of not getting a version is the same answer -- null -- and the caller renders it as "not
     * reported". That makes the negative cases indistinguishable from each other by their result, which
     * is exactly why each needs its own case: the code has a separate branch for each, and a
     * simplification that collapses two of them changes no test that only checks the happy path.
     */

    @Test
    void theServerVersionIsTheVersionFieldTheServerAnswered() throws Exception {
        HttpServer server = serverReplying("/version", 200,
                "{\"version\":\"9.9.9\",\"dslVersions\":[],\"dataVersion\":null}");
        try {
            assertThat(new HttpControlPlaneClient().serverVersion(baseOf(server))).isEqualTo("9.9.9");
        } finally {
            server.stop(0);
        }
    }

    /**
     * The same body, read whole. The version half is already covered above; what this adds is that the
     * other two survive the trip, because they arrive together and only one of them used to.
     */
    @Test
    void theDetailCarriesEveryFieldTheServerAnswered() throws Exception {
        HttpServer server = serverReplying("/version", 200,
                "{\"version\":\"9.9.9\",\"dslVersions\":[\"tapstate/v1\"],\"dataVersion\":4}");
        try {
            ControlPlaneClient.ServerVersion detail =
                    new HttpControlPlaneClient().serverVersionDetail(baseOf(server));
            assertThat(detail).isNotNull();
            assertThat(detail.version()).isEqualTo("9.9.9");
            assertThat(detail.dslVersions()).containsExactly("tapstate/v1");
            assertThat(detail.dataVersion()).isEqualTo(4);
        } finally {
            server.stop(0);
        }
    }

    /**
     * A field the server leaves out has to come back as "did not say", never as an empty list or a
     * zero: an empty grammar list is a server that accepts nothing and a data version of zero is a
     * store nobody has migrated, and both are answers a caller would print as fact.
     */
    @Test
    void aFieldTheServerLeavesOutComesBackAsNotSaidRatherThanAsEmpty() throws Exception {
        HttpServer server = serverReplying("/version", 200, "{\"version\":\"9.9.9\"}");
        try {
            ControlPlaneClient.ServerVersion detail =
                    new HttpControlPlaneClient().serverVersionDetail(baseOf(server));
            assertThat(detail).isNotNull();
            assertThat(detail.dslVersions()).isNull();
            assertThat(detail.dataVersion()).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void malformedIssuerDiscoveryResponseIsReportedAsInvalidRatherThanUnreachable() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/.well-known/tapstate", exchange -> {
            byte[] body = "not-json".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(body);
            }
            exchange.close();
        });
        server.start();
        try {
            assertThat(new HttpControlPlaneClient().discover(baseOf(server)))
                    .isEqualTo(new DiscoveryOutcome.Invalid("response-body"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void noVersionWhenTheServerRefusesThatPath() throws Exception {
        // an older build with no such endpoint: the connection is fine, the question is not understood
        HttpServer server = serverReplying("/version", 404, null);
        try {
            assertThat(new HttpControlPlaneClient().serverVersion(baseOf(server))).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void issuerDiscoveryRejectsANonStringAuthMode() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/.well-known/tapstate", exchange -> {
            byte[] body = ("{\"issuer\":\"urn:tapstate:cluster:01J5FIXTURE\","
                    + "\"clusterId\":\"01J5FIXTURE\",\"apiVersion\":\"tapstate/v1\","
                    + "\"authModes\":[\"password\",12,\"machine_token\"]}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(body);
            }
            exchange.close();
        });
        server.start();
        try {
            assertThat(new HttpControlPlaneClient().discover(baseOf(server)))
                    .isEqualTo(new DiscoveryOutcome.Invalid("response-contract"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void noVersionWhenTheAnswerIsNotAnObject() throws Exception {
        HttpServer server = serverReplying("/version", 200, "[\"9.9.9\"]");
        try {
            assertThat(new HttpControlPlaneClient().serverVersion(baseOf(server))).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void noVersionWhenTheObjectCarriesNoVersionField() throws Exception {
        HttpServer server = serverReplying("/version", 200, "{\"dataVersion\":null}");
        try {
            assertThat(new HttpControlPlaneClient().serverVersion(baseOf(server))).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void noVersionWhenTheVersionFieldIsBlank() throws Exception {
        // a blank is worse than an absence: printed as-is it leaves the half a reader is meant to
        // compare looking answered
        HttpServer server = serverReplying("/version", 200, "{\"version\":\"  \"}");
        try {
            assertThat(new HttpControlPlaneClient().serverVersion(baseOf(server))).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void noVersionForAnUnreachablePortWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().serverVersion(unreachableBase()))
                .isNull();
    }

    @Test
    void noVersionForAHostlessUriWithoutThrowing() {
        // throws while the request is being built, before any I/O -- a different branch from the one a
        // refused connection takes, and the never-throws contract covers both
        assertThat(new HttpControlPlaneClient().serverVersion(URI.create("http://foo:bar"))).isNull();
    }

    // --- stream endpoint URI: http(s) base -> ws(s) with the path appended ------------------------

    @Test
    void wsUriSwapsHttpForWsAndAppendsThePath() {
        assertThat(HttpControlPlaneClient.wsUri(URI.create("http://node1:7900"), "/api/pipelines/pl1/status/watch"))
                .isEqualTo(URI.create("ws://node1:7900/api/pipelines/pl1/status/watch"));
    }

    @Test
    void wsUriSwapsHttpsForWssAndToleratesATrailingSlash() {
        assertThat(HttpControlPlaneClient.wsUri(URI.create("https://node1:7900/"), "/api/pipelines/pl1/logs/follow"))
                .isEqualTo(URI.create("wss://node1:7900/api/pipelines/pl1/logs/follow"));
    }

    // --- login: POST /auth/login -----------------------------------------------------------------

    /** A server whose {@code /auth/login} records the request body and replies with a fixed status + body. */
    private static HttpServer loginServer(int status, String responseBody, AtomicReference<String> captured)
            throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/auth/login", exchange -> {
            captured.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] bytes = responseBody == null ? new byte[0] : responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            }
            exchange.close();
        });
        server.start();
        return server;
    }

    @Test
    void loginReturnsSuccessWithTheTokenOn200() throws Exception {
        HttpServer server = loginServer(200, "{\"token\":\"jwt-xyz\"}", new AtomicReference<>());
        try {
            LoginOutcome outcome = new HttpControlPlaneClient().login(baseOf(server), "alice", "s3cret");
            assertThat(outcome).isEqualTo(new LoginOutcome.Success("jwt-xyz"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void loginSendsTheUsernameAndPasswordAsAProperlyEscapedJsonBody() throws Exception {
        AtomicReference<String> body = new AtomicReference<>();
        HttpServer server = loginServer(200, "{\"token\":\"t\"}", body);
        try {
            // a password with a quote must survive JSON escaping and round-trip back on the server side
            new HttpControlPlaneClient().login(baseOf(server), "alice", "p@ss\"word");
            Map<?, ?> sent = (Map<?, ?>) JsonReader.parse(body.get());
            assertThat(sent.get("username")).isEqualTo("alice");
            assertThat(sent.get("password")).isEqualTo("p@ss\"word");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sessionTokenAlphabetAcceptsUrlSafeSeparatorsAndRejectsOtherPunctuation() {
        assertThat(LoginOutcome.isValidSessionToken("tss_A-z_0.a_Z-9")).isTrue();
        assertThat(LoginOutcome.isValidSessionToken("tss_A*z_0.a_Z-9")).isFalse();
        assertThat(LoginOutcome.isValidSessionToken("tss_A-z_0.a_Z*9")).isFalse();
    }

    @Test
    void persistentLoginRequestsAndDecodesTheIncrementalSessionFields() throws Exception {
        AtomicReference<String> body = new AtomicReference<>();
        String response = "{\"token\":\"jwt-access\",\"accessExpiresAt\":\"2026-08-17T10:15:00Z\","
                + "\"issuer\":\"urn:tapstate:cluster:01J5FIXTURE\",\"principal\":\"alice\","
                + "\"scopes\":[\"read\",\"write\"],\"sessionToken\":\"tss_s01.secret\","
                + "\"sessionIdleExpiresAt\":\"2026-09-16T10:00:00Z\","
                + "\"sessionAbsoluteExpiresAt\":\"2026-11-15T10:00:00Z\"}";
        HttpServer server = loginServer(200, response, body);
        try {
            LoginOutcome outcome = new HttpControlPlaneClient().login(baseOf(server), "alice", "s3cret", true);

            assertThat(outcome).isEqualTo(new LoginOutcome.Success(
                    "jwt-access", Instant.parse("2026-08-17T10:15:00Z"),
                    "urn:tapstate:cluster:01J5FIXTURE", "alice", List.of("read", "write"),
                    "tss_s01.secret", Instant.parse("2026-09-16T10:00:00Z"),
                    Instant.parse("2026-11-15T10:00:00Z")));
            Map<?, ?> sent = (Map<?, ?>) JsonReader.parse(body.get());
            assertThat(sent.get("createSession")).isEqualTo(true);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void loginReturnsRejectedWithTheServerCodeAndMessageOn401() throws Exception {
        String errorBody = "{\"code\":\"control.auth-failed\",\"params\":{},\"message\":\"Login failed.\"}";
        HttpServer server = loginServer(401, errorBody, new AtomicReference<>());
        try {
            LoginOutcome outcome = new HttpControlPlaneClient().login(baseOf(server), "alice", "wrong");
            assertThat(outcome).isEqualTo(new LoginOutcome.Rejected("control.auth-failed", "Login failed."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void loginTreatsServerFailureAsUnreachableRatherThanCredentialRejection() throws Exception {
        HttpServer server = loginServer(500, "<html>Internal Server Error</html>", new AtomicReference<>());
        try {
            LoginOutcome outcome = new HttpControlPlaneClient().login(baseOf(server), "a", "b");
            assertThat(outcome).isInstanceOf(LoginOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void persistentLoginRejectsMalformedOrAccessTokenEchoedSessionCredentials() throws Exception {
        String fields = "\"accessExpiresAt\":\"2026-08-17T10:15:00Z\","
                + "\"issuer\":\"urn:tapstate:cluster:01J5FIXTURE\",\"principal\":\"alice\","
                + "\"scopes\":[\"read\"],\"sessionIdleExpiresAt\":\"2026-09-16T10:00:00Z\","
                + "\"sessionAbsoluteExpiresAt\":\"2026-11-15T10:00:00Z\"";
        for (String sessionToken : List.of("opaque-but-not-a-session", "jwt-access", "tss_password.secret")) {
            String response = "{\"token\":\"jwt-access\",\"sessionToken\":\""
                    + sessionToken + "\"," + fields + "}";
            HttpServer server = loginServer(200, response, new AtomicReference<>());
            try {
                assertThat(new HttpControlPlaneClient().login(baseOf(server), "alice", "tss_password.secret", true))
                        .as("session token %s", sessionToken)
                        .isInstanceOf(LoginOutcome.Unreachable.class);
            } finally {
                server.stop(0);
            }
        }
    }

    @Test
    void loginTreatsA200WithoutAUsableTokenAsUnreachableNotASuccess() throws Exception {
        // a bodyless / tokenless 200 (a reverse proxy, captive portal, or non-Tapstate server) is not a
        // real login and must never authenticate the session
        HttpServer emptyObject = loginServer(200, "{}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().login(baseOf(emptyObject), "a", "b"))
                    .isInstanceOf(LoginOutcome.Unreachable.class);
        } finally {
            emptyObject.stop(0);
        }
        HttpServer blankToken = loginServer(200, "{\"token\":\"\"}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().login(baseOf(blankToken), "a", "b"))
                    .isInstanceOf(LoginOutcome.Unreachable.class);
        } finally {
            blankToken.stop(0);
        }
    }

    @Test
    void loginReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        LoginOutcome outcome =
                new HttpControlPlaneClient().login(unreachableBase(), "a", "b");
        assertThat(outcome).isInstanceOf(LoginOutcome.Unreachable.class);
    }

    // --- session exchange: POST /auth/session with TapstateSession auth ---------------------------

    @Test
    void sessionExchangeUsesTapstateSessionAuthorizationAndDecodesTheAccessGrant() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/auth/session", 200,
                "{\"token\":\"jwt-access\",\"accessExpiresAt\":\"2026-08-17T10:15:00Z\","
                        + "\"issuer\":\"urn:tapstate:cluster:01J5FIXTURE\",\"principal\":\"admin\","
                        + "\"scopes\":[\"read\",\"write\",\"admin\"]}",
                seen);
        try {
            SessionExchangeOutcome outcome = new HttpControlPlaneClient()
                    .exchangeSession(baseOf(server), "tss_s01.session-secret");

            assertThat(outcome).isEqualTo(new SessionExchangeOutcome.Success(
                    "jwt-access", java.time.Instant.parse("2026-08-17T10:15:00Z"),
                    "urn:tapstate:cluster:01J5FIXTURE", "admin", List.of("read", "write", "admin")));
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().authorization()).isEqualTo("TapstateSession tss_s01.session-secret");
            assertThat(seen.get().body()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sessionExchangeRefusalKeepsTheServerCodeWithoutLeakingTheSecret() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/auth/session", 401,
                "{\"code\":\"control.auth-session-revoked\",\"message\":\"Session revoked.\",\"params\":{}}",
                seen);
        try {
            SessionExchangeOutcome outcome = new HttpControlPlaneClient()
                    .exchangeSession(baseOf(server), "tss_s01.session-secret");

            assertThat(outcome).isEqualTo(
                    new SessionExchangeOutcome.Rejected("control.auth-session-revoked", "Session revoked."));
            assertThat(outcome.toString()).doesNotContain("tss_s01.session-secret");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sessionExchangeTreatsTransientServerFailuresAsUnreachableRatherThanCredentialRejection()
            throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/auth/session", 503, "<html>maintenance</html>", seen);
        try {
            assertThat(new HttpControlPlaneClient().exchangeSession(baseOf(server), "tss_s01.session-secret"))
                    .isInstanceOf(SessionExchangeOutcome.Unreachable.class);
            assertThat(seen.get().authorization()).isEqualTo("TapstateSession tss_s01.session-secret");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sessionLogoutUsesTheOpaqueCredentialAndTreatsSuccessAsIdempotent() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/auth/logout", 204, "", seen);
        try {
            assertThat(new HttpControlPlaneClient().logoutSession(baseOf(server), "tss_s01.session-secret"))
                    .isInstanceOf(SessionLogoutOutcome.Success.class);
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().authorization()).isEqualTo("TapstateSession tss_s01.session-secret");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sessionLogoutTreatsServerFailureAsUnreachableWithoutLeakingTheCredential() throws Exception {
        HttpServer server = apiServer("/auth/logout", 503, "<html>maintenance</html>", new AtomicReference<>());
        try {
            SessionLogoutOutcome outcome = new HttpControlPlaneClient()
                    .logoutSession(baseOf(server), "tss_s01.session-secret");
            assertThat(outcome).isInstanceOf(SessionLogoutOutcome.Unreachable.class);
            assertThat(outcome.toString()).doesNotContain("tss_s01.session-secret");
        } finally {
            server.stop(0);
        }
    }

    // --- online verbs: apply / get / list under /api, authenticated by a bearer credential ---------

    /** What the fake server saw for one request: method, path, query, the Authorization header, and body. */
    private record CapturedRequest(String method, String path, String query, String authorization, String body) {
    }

    /**
     * A server that answers one {@code context} with a fixed status + body and records the request it saw,
     * so a test can assert the client sent the right method, path, bearer credential and JSON body.
     */
    private static HttpServer apiServer(String context, int status, String responseBody,
            AtomicReference<CapturedRequest> captured) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(context, exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            captured.set(new CapturedRequest(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getRawPath(),
                    exchange.getRequestURI().getQuery(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    body));
            byte[] bytes = responseBody == null ? new byte[0] : responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            }
            exchange.close();
        });
        server.start();
        return server;
    }

    /** A server that sleeps past the client's read timeout before answering {@code context}, so a request times out. */
    private static HttpServer slowServer(String context, long sleepMillis) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(context, exchange -> {
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        return server;
    }

    @Test
    void deletionWaitsForRetirementWithinTheHeavyBudget() throws Exception {
        HttpServer server = slowServer("/api/artifacts/flow", 400);
        try {
            var client = new HttpControlPlaneClient(Duration.ofMillis(100), Duration.ofSeconds(2));
            assertThat(client.delete(baseOf(server), "secret", "flow", "a".repeat(64)))
                    .isInstanceOf(DeleteOutcome.Removed.class);
        } finally { server.stop(0); }
    }

    // ---- the removal verb over the real transport ----

    /**
     * A server for the removal verb that also records {@code If-Match}, which {@link CapturedRequest}
     * does not carry — and which is the whole of what distinguishes a conditional removal from an
     * unconditional one.
     */
    private static HttpServer deleteServer(int status, String responseBody,
            AtomicReference<String> method, AtomicReference<String> path,
            AtomicReference<String> ifMatch, AtomicReference<Boolean> hadIfMatch) throws Exception {
        return deleteServer(status, responseBody, method, path, ifMatch, hadIfMatch, new AtomicReference<>());
    }

    /** The same server, for the one test that also pins the credential the removal travelled under. */
    private static HttpServer deleteServer(int status, String responseBody,
            AtomicReference<String> method, AtomicReference<String> path,
            AtomicReference<String> ifMatch, AtomicReference<Boolean> hadIfMatch,
            AtomicReference<String> authorization) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/artifacts", exchange -> {
            method.set(exchange.getRequestMethod());
            path.set(exchange.getRequestURI().getRawPath());
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            hadIfMatch.set(exchange.getRequestHeaders().containsKey("If-Match"));
            ifMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
            byte[] bytes = responseBody == null ? new byte[0] : responseBody.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(bytes);
                }
            }
            exchange.close();
        });
        server.start();
        return server;
    }

    @Test
    void deleteSendsTheMethodTheBearerAndTheQuotedPreconditionAndReportsRemoval() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<Boolean> had = new AtomicReference<>();
        AtomicReference<String> authorization = new AtomicReference<>();
        HttpServer server = deleteServer(204, null, method, path, ifMatch, had, authorization);
        try {
            String hash = "a".repeat(64);
            DeleteOutcome outcome = new HttpControlPlaneClient()
                    .delete(baseOf(server), "tok-abc", "src_kfk", hash);

            assertThat(outcome).isEqualTo(new DeleteOutcome.Removed("src_kfk"));
            // A GET to this path would answer 200 with the artifact, which a status-only assertion would
            // read as a successful removal — so the method itself is pinned.
            assertThat(method.get()).isEqualTo("DELETE");
            assertThat(path.get()).isEqualTo("/api/artifacts/src_kfk");
            // A removal that dropped the credential would reach an unauthenticated server just as well,
            // and every other assertion here would still hold.
            assertThat(authorization.get()).isEqualTo("Bearer tok-abc");
            assertThat(ifMatch.get()).isEqualTo("\"" + hash + "\"");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void deleteWithoutAPreconditionOmitsTheHeaderEntirely() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<Boolean> had = new AtomicReference<>();
        HttpServer server = deleteServer(428, "{\"code\":\"artifact.precondition-required\","
                + "\"message\":\"A precondition is required.\",\"params\":{\"id\":\"src_kfk\"}}",
                method, path, ifMatch, had);
        try {
            DeleteOutcome outcome = new HttpControlPlaneClient()
                    .delete(baseOf(server), "tok-abc", "src_kfk", null);

            // Sending an empty If-Match would be a malformed precondition, which the server answers as a
            // different refusal than none at all; the header must simply be absent.
            assertThat(had.get()).isFalse();
            assertThat(outcome).isInstanceOfSatisfying(DeleteOutcome.Rejected.class, rejected -> {
                assertThat(rejected.code()).isEqualTo("artifact.precondition-required");
                assertThat(rejected.params()).containsEntry("id", "src_kfk");
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aRefusedRemovalKeepsTheNamedParametersTheCallerHasToActOn() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<Boolean> had = new AtomicReference<>();
        HttpServer server = deleteServer(409, "{\"code\":\"artifact.in-use\","
                + "\"message\":\"Still referenced.\",\"params\":{\"id\":\"src_kfk\","
                + "\"referrers\":[\"kfk2my\",\"kfk2pg\"]}}", method, path, ifMatch, had);
        try {
            DeleteOutcome outcome = new HttpControlPlaneClient()
                    .delete(baseOf(server), "tok-abc", "src_kfk", "b".repeat(64));

            assertThat(outcome).isInstanceOfSatisfying(DeleteOutcome.Rejected.class, rejected -> {
                assertThat(rejected.code()).isEqualTo("artifact.in-use");
                // Dropping the parameters would leave the caller a sentence and no next step: which
                // resources to deal with is only in here.
                assertThat(rejected.params().get("referrers")).isEqualTo(List.of("kfk2my", "kfk2pg"));
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anUnreachableServerMakesTheRemovalUnreachableRatherThanASuccess() {
        DeleteOutcome outcome = new HttpControlPlaneClient()
                .delete(URI.create("http://127.0.0.1:1"), "tok", "src_kfk", "c".repeat(64));

        assertThat(outcome).isInstanceOf(DeleteOutcome.Unreachable.class);
    }

    @Test
    void theReadAndTheRemovalOfOneIdTargetTheSameEncodedPath() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<Boolean> had = new AtomicReference<>();
        // A space is the cheapest character that tells path encoding apart from form encoding: they
        // agree on everything else an id is likely to hold and disagree on exactly this one.
        String id = "src kfk";
        HttpServer server = deleteServer(404, "{\"code\":\"artifact.not-found\","
                + "\"message\":\"No such resource.\",\"params\":{\"id\":\"src kfk\"}}",
                method, path, ifMatch, had);
        try {
            new HttpControlPlaneClient().get(baseOf(server), "tok", id);
            String afterRead = path.get();
            new HttpControlPlaneClient().delete(baseOf(server), "tok", id, null);
            String afterRemoval = path.get();

            // A removal reads the current version and then deletes the same id, so if these two
            // disagree the halves of one removal address two different resources.
            assertThat(afterRead).isEqualTo("/api/artifacts/src%20kfk");
            assertThat(afterRemoval).isEqualTo(afterRead);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aRefusedRemovalSurvivesAParameterTheServerSentAsNull() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> path = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<Boolean> had = new AtomicReference<>();
        HttpServer server = deleteServer(409, "{\"code\":\"artifact.pipeline-not-stopped\","
                + "\"message\":\"Stop it first.\",\"params\":{\"id\":\"kfk2my\","
                + "\"actual\":\"RUNNING\",\"desired\":null}}", method, path, ifMatch, had);
        try {
            DeleteOutcome outcome = new HttpControlPlaneClient()
                    .delete(baseOf(server), "tok", "kfk2my", "d".repeat(64));

            // One null-valued parameter must not cost the caller the code and the message. Those name
            // the refusal and its next step; the null is the least informative part of the body, and
            // losing the whole refusal over it leaves a bare sentence and nothing to act on.
            assertThat(outcome).isInstanceOfSatisfying(DeleteOutcome.Rejected.class, rejected -> {
                assertThat(rejected.code()).isEqualTo("artifact.pipeline-not-stopped");
                assertThat(rejected.params()).containsEntry("actual", "RUNNING");
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void readsTheCollectionNamesOutOfWhatTheListingEndpointAnswers() throws Exception {
        // Read against the body the server really sends, entries and all. A decoder that still expected
        // bare names would find none it recognized and report an empty database — a silent wrong answer,
        // not a failure, which is why this is asserted against the wire rather than a fake client.
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/sources/views/collections", 200,
                "{\"collections\":["
                        + "{\"name\":\"order_state\",\"kind\":\"view\",\"fields\":[\"id\"],"
                        + "\"description\":\"One row per order\"},"
                        + "{\"name\":\"customers\",\"kind\":\"view\"}]}",
                seen);
        try {
            // This test exercises wire decoding, while timeout behavior has dedicated coverage. Give the
            // in-JVM server a little scheduling headroom so a cold JDK HTTP client cannot hide that contract.
            DataBrowserOutcome.Collections outcome = new HttpControlPlaneClient(
                    Duration.ofSeconds(5), HttpControlPlaneClient.HEAVY_TIMEOUT)
                    .collections(baseOf(server), "tok-abc", "views");

            assertThat(outcome).isInstanceOf(DataBrowserOutcome.Collections.Listed.class);
            assertThat(((DataBrowserOutcome.Collections.Listed) outcome).collections())
                    .containsExactly("order_state", "customers");
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void applyPostsTheDraftsWithABearerCredentialAndReturnsTheOutcomes() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts:apply", 200,
                "{\"outcomes\":[{\"id\":\"src_kfk\",\"kind\":\"source\",\"change\":\"CREATED\",\"contentHash\":\"h1\"},"
                        + "{\"id\":\"kfk2my\",\"kind\":\"pipeline\",\"change\":\"UNCHANGED\",\"contentHash\":\"h2\"}]}",
                seen);
        try {
            ApplyOutcome outcome = new HttpControlPlaneClient().apply(baseOf(server), "tok-abc",
                    List.of(new LocalDraft("src_kfk.tap.yml", "version: tapstate/v1\nkind: source\nid: src_kfk\n")));
            assertThat(outcome).isInstanceOf(ApplyOutcome.Applied.class);
            ApplyOutcome.Applied applied = (ApplyOutcome.Applied) outcome;
            assertThat(applied.items()).containsExactly(
                    new ApplyOutcome.Item("src_kfk", "source", "CREATED"),
                    new ApplyOutcome.Item("kfk2my", "pipeline", "UNCHANGED"));
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/artifacts:apply");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
            Map<?, ?> sent = (Map<?, ?>) JsonReader.parse(seen.get().body());
            assertThat(sent.get("drafts")).isInstanceOf(List.class);
            assertThat(seen.get().body()).contains("src_kfk.tap.yml").contains("kind: source");
            assertThat(applied.warnings())
                    .as("a body with no warnings array decodes to none, not to a null the caller must guard")
                    .isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    @Timeout(12)
    void applyUsesTheHeavyBudgetWithoutRetryingTheWrite() throws Exception {
        Duration probeBudget = Duration.ofMillis(500);
        Duration heavyBudget = Duration.ofSeconds(3);
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.createContext("/healthz", exchange -> {
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.createContext("/api/artifacts:apply", exchange -> {
            try (exchange) {
                int request = requests.incrementAndGet();
                exchange.getRequestBody().readAllBytes();
                try {
                    // The first response fits only the heavy budget; the second exceeds it too.
                    Thread.sleep(request == 1 ? 1000 : 6000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                byte[] response = ("{\"outcomes\":[{\"id\":\"src_kfk\",\"kind\":\"source\","
                        + "\"change\":\"CREATED\",\"contentHash\":\"h1\"}]}")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            }
        });
        server.start();
        try (var client = new HttpControlPlaneClient(probeBudget, heavyBudget)) {
            // Establish the connection before measuring server work against the read budgets.
            assertThat(client.isHealthy(baseOf(server))).isTrue();
            List<LocalDraft> drafts = List.of(new LocalDraft("src_kfk.tap.yml",
                    "version: tapstate/v1\nkind: source\nid: src_kfk\n"));
            ApplyOutcome withinHeavyBudget = client.apply(baseOf(server), "tok", drafts);
            int requestsAfterFirstApply = requests.get();
            long started = System.nanoTime();
            ApplyOutcome beyondHeavyBudget = client.apply(baseOf(server), "tok", drafts);
            Duration elapsed = Duration.ofNanos(System.nanoTime() - started);

            assertAll(
                    () -> assertThat(withinHeavyBudget)
                            .as("a valid apply response after the probe deadline but within the heavy budget")
                            .isInstanceOfSatisfying(ApplyOutcome.Applied.class, applied ->
                                    assertThat(applied.items()).containsExactly(
                                            new ApplyOutcome.Item("src_kfk", "source", "CREATED"))),
                    () -> assertThat(requestsAfterFirstApply).as("one request for the completed write").isEqualTo(1),
                    () -> assertThat(beyondHeavyBudget).isInstanceOf(ApplyOutcome.Unreachable.class),
                    () -> assertThat(elapsed).as("the ambiguous write waits for the heavy deadline")
                            .isGreaterThanOrEqualTo(heavyBudget.minusMillis(500)),
                    () -> assertThat(elapsed).as("the heavy deadline remains bounded")
                            .isLessThan(heavyBudget.plusSeconds(2)),
                    () -> assertThat(requests.get()).as("neither write is automatically retried").isEqualTo(2));
        } finally {
            server.stop(0);
            executor.shutdownNow();
            executor.close();
        }
    }

    @Test
    void applyDecodesTheServerWarningsApartFromTheOutcomes() throws Exception {
        // The server carries an advisory finding as its code plus named params — the same shape the
        // validation diagnostics travel in — and the CLI renders it from its own bundled catalog.
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts:apply", 200,
                "{\"outcomes\":[{\"id\":\"src_kfk\",\"kind\":\"source\",\"change\":\"CREATED\",\"contentHash\":\"h1\"}],"
                        + "\"warnings\":[{\"code\":\"nest.resident-demand-over-budget\","
                        + "\"params\":{\"path\":\"orders.items\",\"rows\":120000}}]}",
                seen);
        try {
            ApplyOutcome outcome = new HttpControlPlaneClient().apply(baseOf(server), "tok-abc",
                    List.of(new LocalDraft("src_kfk.tap.yml", "version: tapstate/v1\nkind: source\nid: src_kfk\n")));

            assertThat(outcome).isInstanceOf(ApplyOutcome.Applied.class);
            ApplyOutcome.Applied applied = (ApplyOutcome.Applied) outcome;
            assertThat(applied.items()).extracting(ApplyOutcome.Item::id).containsExactly("src_kfk");
            assertThat(applied.warnings()).singleElement().satisfies(warning -> {
                assertThat(warning.code()).isEqualTo("nest.resident-demand-over-budget");
                assertThat(warning.params()).containsEntry("path", "orders.items");
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void applySkipsAWarningEntryWithNoCodeRatherThanFailingTheWholeDecode() throws Exception {
        // Same tolerance the outcome decode already has: one unexpected entry costs its own line, never
        // the applied result — the batch did land on the server, and saying otherwise would be a lie.
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts:apply", 200,
                "{\"outcomes\":[{\"id\":\"src_kfk\",\"kind\":\"source\",\"change\":\"CREATED\",\"contentHash\":\"h1\"}],"
                        + "\"warnings\":[{\"params\":{\"path\":\"orders.items\"}},"
                        + "{\"code\":\"nest.resident-demand-over-budget\"}]}",
                seen);
        try {
            ApplyOutcome outcome = new HttpControlPlaneClient().apply(baseOf(server), "tok-abc",
                    List.of(new LocalDraft("src_kfk.tap.yml", "version: tapstate/v1\nkind: source\nid: src_kfk\n")));

            ApplyOutcome.Applied applied = (ApplyOutcome.Applied) outcome;
            assertThat(applied.items()).hasSize(1);
            assertThat(applied.warnings()).singleElement().satisfies(warning -> {
                assertThat(warning.code()).isEqualTo("nest.resident-demand-over-budget");
                assertThat(warning.params()).as("a warning with no params decodes to an empty map").isEmpty();
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aDraftWithAPreconditionCarriesItInTheApplyBodyAndOneWithoutOmitsTheKey() throws Exception {
        // Two halves of one contract. Present: the server has to receive it or the check never happens.
        // Absent: the key must not appear at all rather than appear as null — an existing caller's request
        // has to stay byte-identical, and a null would reach a schema that forbids what it does not declare.
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts:apply", 200, "{\"outcomes\":[]}", seen);
        try {
            new HttpControlPlaneClient().apply(baseOf(server), "tok-abc",
                    List.of(new LocalDraft("a.tap.yml", "version: tapstate/v1\nkind: source\nid: a\n", "f".repeat(64))));
            assertThat(seen.get().body()).contains("\"expectedContentHash\": \"" + "f".repeat(64) + "\"");

            new HttpControlPlaneClient().apply(baseOf(server), "tok-abc",
                    List.of(new LocalDraft("a.tap.yml", "version: tapstate/v1\nkind: source\nid: a\n")));
            assertThat(seen.get().body()).doesNotContain("expectedContentHash");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void tokenCreatePostsScopeAndReturnsTheOneTimeBearer() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/tokens", 201,
                "{\"tokenId\":\"tok_01\",\"scope\":\"WRITE\",\"token\":\"ts_live_secret\","
                        + "\"createdAt\":\"2026-07-30T01:02:03Z\"}", seen);
        try (HttpControlPlaneClient client = new HttpControlPlaneClient()) {
            TokenCreateOutcome outcome = client.tokenCreate(baseOf(server), "admin-token", "write");
            assertThat(outcome).isEqualTo(new TokenCreateOutcome.Issued(
                    new RemoteCreatedToken("tok_01", "WRITE", "ts_live_secret", "2026-07-30T01:02:03Z")));
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/tokens");
            assertThat(seen.get().authorization()).isEqualTo("Bearer admin-token");
            assertThat(JsonReader.parse(seen.get().body())).isEqualTo(Map.of("scope", "write"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void tokenListDecodesOnlySecretFreeDescriptors() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/tokens", 200,
                "{\"tokens\":[{\"tokenId\":\"tok_01\",\"scope\":\"READ\",\"revoked\":false,"
                        + "\"createdAt\":\"2026-07-30T01:02:03Z\"}]}", seen);
        try (HttpControlPlaneClient client = new HttpControlPlaneClient()) {
            TokenListOutcome outcome = client.tokenList(baseOf(server), "admin-token");
            assertThat(outcome).isEqualTo(new TokenListOutcome.Listed(List.of(
                    new RemoteToken("tok_01", "READ", false, "2026-07-30T01:02:03Z"))));
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().authorization()).isEqualTo("Bearer admin-token");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void tokenRevokeUsesTheTokenIdAsAnEncodedPathSegment() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/tokens/", 204, null, seen);
        try (HttpControlPlaneClient client = new HttpControlPlaneClient()) {
            assertThat(client.tokenRevoke(baseOf(server), "admin-token", "token/one"))
                    .isEqualTo(new TokenRevokeOutcome.Revoked());
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/tokens/token%2Fone:revoke");
            assertThat(seen.get().authorization()).isEqualTo("Bearer admin-token");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void registerPostsTheBase64ArtifactWithABearerCredentialAndReturnsTheRegistration() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/connectors:register", 200,
                "{\"connectorId\":\"orders\",\"contentHash\":\"hash-abc\",\"pdkApiVersion\":\"1.3.5\","
                        + "\"newlyRegistered\":true}",
                seen);
        try {
            ConnectorRegisterOutcome outcome =
                    new HttpControlPlaneClient().register(baseOf(server), "tok-abc", new byte[] {1, 2, 3, 4});
            assertThat(outcome).isEqualTo(new ConnectorRegisterOutcome.Registered(
                    new RegisteredConnector("orders", "hash-abc", "1.3.5", true)));
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/connectors:register");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
            // The artifact bytes travel base64-encoded in the JSON body.
            Map<?, ?> sent = (Map<?, ?>) JsonReader.parse(seen.get().body());
            assertThat(sent.get("artifact")).isEqualTo("AQIDBA==");
        } finally {
            server.stop(0);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"connector.registration-conflict", "TS0060006"})
    void registerReturnsRejectedWithTheServerCodeAndMessageOnACodedError(String code) throws Exception {
        HttpServer server = apiServer("/api/connectors:register", 400,
                "{\"code\":\"" + code + "\",\"params\":{},"
                        + "\"message\":\"A different artifact already holds that id.\"}",
                new AtomicReference<>());
        try {
            ConnectorRegisterOutcome outcome =
                    new HttpControlPlaneClient().register(baseOf(server), "tok", new byte[] {9});
            assertThat(outcome).isEqualTo(new ConnectorRegisterOutcome.Rejected(
                    code, "A different artifact already holds that id."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void registerReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        ConnectorRegisterOutcome outcome = new HttpControlPlaneClient()
                .register(unreachableBase(), "tok", new byte[] {1});
        assertThat(outcome).isInstanceOf(ConnectorRegisterOutcome.Unreachable.class);
    }

    @Test
    void registerWaitsLongerThanTheProbeBudgetAndItsWindowGrowsWithArtifactSize() {
        HttpControlPlaneClient client = new HttpControlPlaneClient();
        // The flat 3s probe budget starved a multi-MB upload; register now waits materially longer,
        assertThat(client.registerTimeout(0)).isGreaterThan(Duration.ofSeconds(3));
        // and its window scales with the number of bytes it must push to the server.
        assertThat(client.registerTimeout(50_000_000)).isGreaterThan(client.registerTimeout(1_000));
    }

    @Test
    void registerReturnsTimedOutNotUnreachableWhenTheServerAnswersTooSlowly() throws Exception {
        HttpServer server = slowServer("/api/connectors:register", 2500);
        try {
            // A tiny injected budget so a slow (but reachable) server trips the read timeout in well under a second.
            ConnectorRegisterOutcome outcome =
                    new HttpControlPlaneClient(Duration.ofMillis(400), Duration.ofMillis(400))
                            .register(baseOf(server), "tok", new byte[] {1, 2, 3, 4});
            assertThat(outcome).isInstanceOf(ConnectorRegisterOutcome.TimedOut.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void discoverSchemaReturnsTimedOutWhenTheServerAnswersTooSlowly() throws Exception {
        HttpServer server = slowServer("/api/connections:discover-schema", 2500);
        try {
            ConnectionDiscoverSchemaOutcome outcome =
                    new HttpControlPlaneClient(Duration.ofMillis(400), Duration.ofMillis(400))
                            .discoverSchema(baseOf(server), "tok", "conn1", "mysql", Map.of());
            assertThat(outcome).isInstanceOf(ConnectionDiscoverSchemaOutcome.TimedOut.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testReturnsTimedOutWhenTheServerAnswersTooSlowly() throws Exception {
        HttpServer server = slowServer("/api/connections:test", 2500);
        try {
            ConnectionTestOutcome outcome =
                    new HttpControlPlaneClient(Duration.ofMillis(400), Duration.ofMillis(400))
                            .test(baseOf(server), "tok", "conn1", "mysql", Map.of());
            assertThat(outcome).isInstanceOf(ConnectionTestOutcome.TimedOut.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void applyReturnsRejectedWithTheServerCodeAndMessageOnACodedError() throws Exception {
        HttpServer server = apiServer("/api/artifacts:apply", 400,
                "{\"code\":\"dsl.illegal-value\",\"params\":{},\"message\":\"Not a known kind.\"}",
                new AtomicReference<>());
        try {
            ApplyOutcome outcome = new HttpControlPlaneClient()
                    .apply(baseOf(server), "tok", List.of(new LocalDraft("bad.tap.yml", "kind: nope\n")));
            assertThat(outcome).isEqualTo(new ApplyOutcome.Rejected("dsl.illegal-value", "Not a known kind."));
        } finally {
            server.stop(0);
        }
    }

    /**
     * A refusal is a refusal even when one of its named parameters came down as JSON null.
     *
     * <p>Nothing on the way here rejects a null value - the server's error carries its arguments in a
     * map that permits them, and this client decodes them into one that permits them too - so the
     * first thing that refused was the copy taken when the outcome was built, one frame outside the
     * catch that turns a malformed body into a refusal. The result was an uncaught crash out of
     * {@code apply} on a path whose whole posture is that a bad error body is still an error, not a
     * stack trace.
     */
    @Test
    void applyReturnsRejectedEvenWhenAParameterCameDownAsNull() throws Exception {
        HttpServer server = apiServer("/api/artifacts:apply", 400,
                "{\"code\":\"dsl.upsert-needs-key\",\"message\":\"No key.\","
                        + "\"params\":{\"table\":\"events\",\"source\":null}}",
                new AtomicReference<>());
        try {
            ApplyOutcome outcome = new HttpControlPlaneClient()
                    .apply(baseOf(server), "tok", List.of(new LocalDraft("bad.tap.yml", "kind: nope\n")));

            assertThat(outcome).isInstanceOfSatisfying(ApplyOutcome.Rejected.class, rejected -> {
                assertThat(rejected.code()).isEqualTo("dsl.upsert-needs-key");
                assertThat(rejected.params()).containsEntry("table", "events");
                assertThat(rejected.params())
                        .as("the null value is carried, not dropped and not fatal")
                        .containsEntry("source", null);
            });
        } finally {
            server.stop(0);
        }
    }

    @Test
    void applyReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        ApplyOutcome outcome = new HttpControlPlaneClient(Duration.ofMillis(400), Duration.ofMillis(400))
                .apply(unreachableBase(),
                        "tok", List.of(new LocalDraft("a.tap.yml", "version: tapstate/v1\nkind: source\n")));
        assertThat(outcome).isInstanceOf(ApplyOutcome.Unreachable.class);
    }

    // --- lifecycle: POST /api/pipelines/{id}:{verb} under /api, authenticated ----------------------

    @Test
    void lifecyclePostsToTheColonMethodPathWithTheBearerAndReturnsTheNewState() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1:start", 200,
                "{\"pipelineId\":\"pl1\",\"targetState\":\"RUNNING\",\"revision\":\"rev-abc\"}", seen);
        try {
            LifecycleOutcome outcome =
                    new HttpControlPlaneClient().lifecycle(baseOf(server), "tok-abc", "pl1", "start", null);
            assertThat(outcome).isEqualTo(new LifecycleOutcome.Accepted("pl1", "RUNNING", "rev-abc"));
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/pipelines/pl1:start");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
            assertThat(seen.get().body()).as("a verb with nothing to say sends nothing").isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aStopCarriesTheAnswerItWasGivenInItsBody() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1:stop", 200,
                "{\"pipelineId\":\"pl1\",\"targetState\":\"STOPPED\",\"revision\":\"rev-abc\"}", seen);
        try {
            new HttpControlPlaneClient().lifecycle(baseOf(server), "tok", "pl1", "stop", true);

            // The server refuses a stop that does not state this, so an empty body here is not a smaller
            // request -- it is a stop that never happens, and the refusal names an argument the terminal
            // did supply.
            assertThat(seen.get().body()).isEqualTo("{\"purgeState\":true}");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aStopAskedToKeepSaysSoRatherThanSendingNothing() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1:stop", 200,
                "{\"pipelineId\":\"pl1\",\"targetState\":\"STOPPED\",\"revision\":\"rev-abc\"}", seen);
        try {
            new HttpControlPlaneClient().lifecycle(baseOf(server), "tok", "pl1", "stop", false);

            // Paired with the case above on purpose: "keep" and "did not say" are the two things this
            // whole argument exists to tell apart, and on the wire they are one character apart.
            assertThat(seen.get().body()).isEqualTo("{\"purgeState\":false}");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void lifecycleReturnsRejectedWithTheServerCodeAndMessageOnAConflict() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1:pause", 409,
                "{\"code\":\"lifecycle.illegal-transition\",\"params\":{},\"message\":\"Not running.\"}",
                new AtomicReference<>());
        try {
            LifecycleOutcome outcome =
                    new HttpControlPlaneClient().lifecycle(baseOf(server), "tok", "pl1", "pause", null);
            assertThat(outcome).isEqualTo(
                    new LifecycleOutcome.Rejected("lifecycle.illegal-transition", "Not running."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void lifecycleReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        LifecycleOutcome outcome = new HttpControlPlaneClient()
                .lifecycle(unreachableBase(), "tok", "pl1", "start", null);
        assertThat(outcome).isInstanceOf(LifecycleOutcome.Unreachable.class);
    }

    @Test
    void getReturnsFoundWithTheStoredArtifactAndSendsTheCredential() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts/", 200,
                "{\"id\":\"src_kfk\",\"kind\":\"source\",\"canonicalForm\":\"kind: source\\nid: src_kfk\\n\"}", seen);
        try {
            GetOutcome outcome = new HttpControlPlaneClient().get(baseOf(server), "tok-xyz", "src_kfk");
            assertThat(outcome).isEqualTo(new GetOutcome.Found(
                    new RemoteArtifact("src_kfk", "source", "kind: source\nid: src_kfk\n")));
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/artifacts/src_kfk");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-xyz");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void getReturnsAbsentOnA404() throws Exception {
        HttpServer server = apiServer("/api/artifacts/", 404, null, new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().get(baseOf(server), "tok", "missing"))
                    .isInstanceOf(GetOutcome.Absent.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void getReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        // a non-404 error status (here 403 control.forbidden) is a coded refusal, distinct from Absent
        HttpServer server = apiServer("/api/artifacts/", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            GetOutcome outcome = new HttpControlPlaneClient(
                    Duration.ofSeconds(5), HttpControlPlaneClient.HEAVY_TIMEOUT)
                    .get(baseOf(server), "tok", "src_kfk");
            assertThat(outcome).isEqualTo(new GetOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void getReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().get(unreachableBase(), "tok", "x"))
                .isInstanceOf(GetOutcome.Unreachable.class);
    }

    @Test
    void getReturnsUnreachableForAnUnreadableArtifactPayload() throws Exception {
        HttpServer server = apiServer("/api/artifacts/", 200,
                "{\"id\":\"p1\",\"kind\":\"pipeline\",\"readable\":false}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().get(baseOf(server), "tok", "p1"))
                    .isInstanceOf(GetOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listReturnsTheArtifactsAndSendsTheKindFilterAndCredential() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts", 200,
                "{\"artifacts\":[{\"id\":\"src_kfk\",\"kind\":\"source\",\"canonicalForm\":\"kind: source\\n\"}]}", seen);
        try {
            ListOutcome outcome = new HttpControlPlaneClient().list(baseOf(server), "tok-1", "source");
            assertThat(outcome).isInstanceOf(ListOutcome.Listed.class);
            assertThat(((ListOutcome.Listed) outcome).artifacts())
                    .containsExactly(new RemoteArtifact("src_kfk", "source", "kind: source\n"));
            assertThat(seen.get().path()).isEqualTo("/api/artifacts");
            assertThat(seen.get().query()).isEqualTo("kind=source");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-1");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listDecodesAnUnreadableArtifactWithoutDroppingItsRawCanonicalForm() throws Exception {
        HttpServer server = apiServer("/api/artifacts", 200,
                "{\"artifacts\":[{\"id\":\"p1\","
                        + "\"kind\":\"pipeline\",\"canonicalForm\":\"not: [valid\","
                        + "\"readable\":false}]}", new AtomicReference<>());
        try {
            ListOutcome outcome = new HttpControlPlaneClient().list(baseOf(server), "tok", null);

            assertThat(outcome).isInstanceOf(ListOutcome.Listed.class);
            assertThat(((ListOutcome.Listed) outcome).artifacts())
                    .containsExactly(new RemoteArtifact("p1", "pipeline", "not: [valid", false));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void connectorListReturnsTheConnectorsWithOriginTagsAndSendsTheCredential() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/connectors", 200,
                "{\"connectors\":[{\"id\":\"mysql\",\"name\":\"MySQL\",\"group\":\"database\","
                        + "\"modes\":[\"snapshot\",\"cdc\"],\"sink\":true,\"origin\":\"bundled\"},"
                        + "{\"id\":\"acme\",\"name\":\"Acme\",\"group\":\"database\","
                        + "\"modes\":[\"snapshot\"],\"sink\":false,\"origin\":\"registered\"}]}", seen);
        try {
            ConnectorListOutcome outcome = new HttpControlPlaneClient().connectorList(baseOf(server), "tok-1");
            assertThat(outcome).isInstanceOf(ConnectorListOutcome.Listed.class);
            assertThat(((ConnectorListOutcome.Listed) outcome).connectors()).containsExactly(
                    new CatalogConnector("mysql", "MySQL", "database", List.of("snapshot", "cdc"), true, "bundled"),
                    new CatalogConnector("acme", "Acme", "database", List.of("snapshot"), false, "registered"));
            assertThat(seen.get().path()).isEqualTo("/api/connectors");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-1");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void connectorListReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        HttpServer server = apiServer("/api/connectors", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            ConnectorListOutcome outcome = new HttpControlPlaneClient().connectorList(baseOf(server), "tok");
            assertThat(outcome).isEqualTo(new ConnectorListOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listWithoutAKindSendsNoQueryFilter() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/artifacts", 200, "{\"artifacts\":[]}", seen);
        try {
            ListOutcome outcome = new HttpControlPlaneClient().list(baseOf(server), "tok", null);
            assertThat(outcome).isInstanceOf(ListOutcome.Listed.class);
            assertThat(((ListOutcome.Listed) outcome).artifacts()).isEmpty();
            assertThat(seen.get().query()).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        HttpServer server = apiServer("/api/artifacts", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            ListOutcome outcome = new HttpControlPlaneClient().list(baseOf(server), "tok", null);
            assertThat(outcome).isEqualTo(new ListOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void listReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().list(unreachableBase(), "tok", null))
                .isInstanceOf(ListOutcome.Unreachable.class);
    }

    // --- connection test: POST /api/connections:test, authenticated, decodes the structured report -----

    @Test
    void testPostsTheConnectionAndDecodesTheStructuredReport() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/connections:test", 200,
                "{\"connectionId\":\"conn_ora\",\"connectorId\":\"oracle\",\"outcome\":\"PASSED\",\"checks\":["
                        + "{\"name\":\"ping\",\"status\":\"PASSED\",\"message\":null,\"reason\":null,"
                        + "\"solution\":null,\"connectorErrorCode\":null},"
                        + "{\"name\":\"version\",\"status\":\"WARNING\",\"message\":\"server is old\",\"reason\":null,"
                        + "\"solution\":null,\"connectorErrorCode\":null}],\"testedAt\":1752000000000}",
                seen);
        try {
            ConnectionTestOutcome outcome = new HttpControlPlaneClient()
                    .test(baseOf(server), "tok-abc", "conn_ora", "oracle", Map.of("host", "10.20.0.15"));

            assertThat(outcome).isInstanceOf(ConnectionTestOutcome.Tested.class);
            ConnectionReport report = ((ConnectionTestOutcome.Tested) outcome).report();
            assertThat(report.connectionId()).isEqualTo("conn_ora");
            assertThat(report.connectorId()).isEqualTo("oracle");
            assertThat(report.outcome()).isEqualTo("PASSED");
            assertThat(report.testedAt()).isEqualTo(1752000000000L);
            assertThat(report.checks()).containsExactly(
                    new ConnectionReport.Check("ping", "PASSED", null, null, null, null),
                    new ConnectionReport.Check("version", "WARNING", "server is old", null, null, null));

            // the request carried the connection id, its connector and settings under a bearer credential
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/connections:test");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
            Map<?, ?> sent = (Map<?, ?>) JsonReader.parse(seen.get().body());
            assertThat(sent.get("id")).isEqualTo("conn_ora");
            assertThat(sent.get("connectorId")).isEqualTo("oracle");
            assertThat(sent.get("settings")).isEqualTo(Map.of("host", "10.20.0.15"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        HttpServer server = apiServer("/api/connections:test", 400,
                "{\"code\":\"control.malformed-request\",\"params\":{},\"message\":\"a connectorId is required\"}",
                new AtomicReference<>());
        try {
            ConnectionTestOutcome outcome = new HttpControlPlaneClient()
                    .test(baseOf(server), "tok", "conn_ora", "oracle", Map.of());
            assertThat(outcome).isEqualTo(
                    new ConnectionTestOutcome.Rejected("control.malformed-request", "a connectorId is required"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient()
                .test(unreachableBase(), "tok", "c", "oracle", Map.of()))
                .isInstanceOf(ConnectionTestOutcome.Unreachable.class);
    }

    // --- connection test result: GET /api/connections/{id}/test-result, decodes the stored report ---------

    @Test
    void testResultReturnsFoundWithTheStoredReportAndSendsTheCredential() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/connections/", 200,
                "{\"connectionId\":\"conn_ora\",\"connectorId\":\"oracle\",\"outcome\":\"FAILED\",\"checks\":["
                        + "{\"name\":\"Login\",\"status\":\"FAILED\",\"message\":\"auth failed\",\"reason\":null,"
                        + "\"solution\":null,\"connectorErrorCode\":\"11000\"}],\"testedAt\":1752000000000}",
                seen);
        try {
            ConnectionTestResultOutcome outcome =
                    new HttpControlPlaneClient().testResult(baseOf(server), "tok-xyz", "conn_ora");

            assertThat(outcome).isInstanceOf(ConnectionTestResultOutcome.Found.class);
            ConnectionReport report = ((ConnectionTestResultOutcome.Found) outcome).report();
            assertThat(report.connectionId()).isEqualTo("conn_ora");
            assertThat(report.connectorId()).isEqualTo("oracle");
            assertThat(report.outcome()).isEqualTo("FAILED");
            assertThat(report.testedAt()).isEqualTo(1752000000000L);
            assertThat(report.checks()).containsExactly(
                    new ConnectionReport.Check("Login", "FAILED", "auth failed", null, null, "11000"));

            // the read is a GET to the connection's result path, under a bearer credential
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/connections/conn_ora/test-result");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-xyz");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testResultReturnsAbsentOnA404() throws Exception {
        // a 404 is "never tested", distinct from a coded refusal
        HttpServer server = apiServer("/api/connections/", 404, null, new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().testResult(baseOf(server), "tok", "never_tested"))
                    .isInstanceOf(ConnectionTestResultOutcome.Absent.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testAndLatestReadTheSameOptionalDiagnosticWithoutChangingLegacyChecks() throws Exception {
        HttpServer server = apiServer("/api/connections", 200, """
                {
                  "connectionId": "orders",
                  "connectorId": "mysql",
                  "outcome": "FAILED",
                  "testedAt": 1752000000000,
                  "checks": [
                    {"name": "Connect", "status": "FAILED", "message": "Try again",
                     "diagnostic": {"code": "TS0060001", "causes": [
                       {"code": "MYSQL43001", "arguments": ["orders", "primary"]},
                       {"message": "Second cause", "references": [{"type": "connection", "id": "orders"}]}
                     ], "futureField": "ignored"}},
                    {"name": "Read log", "status": "WARNING", "reason": "Legacy reason",
                     "diagnostic": {"cause": {"code": "DRIVER"}, "causes": [], "truncated": true}}
                  ]
                }
                """, new AtomicReference<>());
        try {
            HttpControlPlaneClient client = new HttpControlPlaneClient();
            ConnectionTestOutcome.Tested immediate = (ConnectionTestOutcome.Tested)
                    client.test(baseOf(server), "tok", "orders", "mysql", Map.of());
            ConnectionTestResultOutcome.Found latest = (ConnectionTestResultOutcome.Found)
                    client.testResult(baseOf(server), "tok", "orders");

            assertThat(latest.report()).isEqualTo(immediate.report());
            assertThat(latest.report().checks()).containsExactly(
                    new ConnectionReport.Check("Connect", "FAILED", "Try again", null, null, null,
                            Map.of("code", "TS0060001", "causes", List.of(
                                    Map.of("code", "MYSQL43001", "arguments", List.of("orders", "primary")),
                                    Map.of("message", "Second cause", "references",
                                            List.of(Map.of("type", "connection", "id", "orders")))))),
                    new ConnectionReport.Check("Read log", "WARNING", null, "Legacy reason", null, null));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testResultReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        HttpServer server = apiServer("/api/connections/", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            ConnectionTestResultOutcome outcome =
                    new HttpControlPlaneClient().testResult(baseOf(server), "tok", "conn_ora");
            assertThat(outcome).isEqualTo(
                    new ConnectionTestResultOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void testResultReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient()
                .testResult(unreachableBase(), "tok", "c"))
                .isInstanceOf(ConnectionTestResultOutcome.Unreachable.class);
    }

    @Test
    void preservesTheDiagnosticOfARefusedConnectionRequestInBothPaths() throws Exception {
        HttpServer server = apiServer("/api/connections", 500, """
                {"code":"TS0060001","message":"Unable to run the test",
                 "params":{"connector":"postgres"},
                 "diagnostic":{"causes":[{"code":"DRIVER"}],"truncated":true}}
                """, new AtomicReference<>());
        try {
            var client = new HttpControlPlaneClient();
            var params = Map.<String, Object>of("connector", "postgres");
            var diagnostic = Map.<String, Object>of(
                    "causes", List.of(Map.of("code", "DRIVER")), "truncated", true);
            assertThat(client.test(baseOf(server), "tok", "orders", "postgres", Map.of()))
                    .isEqualTo(new ConnectionTestOutcome.Rejected(
                            "TS0060001", "Unable to run the test", params, diagnostic));
            assertThat(client.testResult(baseOf(server), "tok", "orders"))
                    .isEqualTo(new ConnectionTestResultOutcome.Rejected(
                            "TS0060001", "Unable to run the test", params, diagnostic));
        } finally {
            server.stop(0);
        }
    }

    // --- schema discovery: POST /api/connections:discover-schema, decodes the discovered model ---------

    private static final String SCHEMA_BODY =
            "{\"connectionId\":\"conn_ora\",\"connectorId\":\"oracle\",\"tables\":["
                    + "{\"name\":\"orders\",\"fields\":[{\"name\":\"id\",\"type\":\"NUMBER\"},"
                    + "{\"name\":\"note\",\"type\":null}],\"primaryKey\":[\"id\"],"
                    + "\"indexes\":[{\"name\":\"pk_orders\",\"fields\":[\"id\"],\"unique\":true}]}],"
                    + "\"discoveredAt\":1752000000000}";

    private static void assertDecodedSchema(ConnectionSchema schema) {
        assertThat(schema.connectionId()).isEqualTo("conn_ora");
        assertThat(schema.connectorId()).isEqualTo("oracle");
        assertThat(schema.discoveredAt()).isEqualTo(1752000000000L);
        assertThat(schema.tables()).containsExactly(new ConnectionSchema.Table(
                "orders",
                List.of(new ConnectionSchema.Field("id", "NUMBER"), new ConnectionSchema.Field("note", null)),
                List.of("id"),
                List.of(new ConnectionSchema.Index("pk_orders", List.of("id"), true))));
    }

    @Test
    void discoverSchemaPostsTheConnectionAndDecodesTheModel() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/connections:discover-schema", 200, SCHEMA_BODY, seen);
        try {
            ConnectionDiscoverSchemaOutcome outcome = new HttpControlPlaneClient()
                    .discoverSchema(baseOf(server), "tok-abc", "conn_ora", "oracle", Map.of("host", "10.20.0.15"));

            assertThat(outcome).isInstanceOf(ConnectionDiscoverSchemaOutcome.Discovered.class);
            assertDecodedSchema(((ConnectionDiscoverSchemaOutcome.Discovered) outcome).schema());

            // the request carried the connection id, its connector and settings under a bearer credential
            assertThat(seen.get().method()).isEqualTo("POST");
            assertThat(seen.get().path()).isEqualTo("/api/connections:discover-schema");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
            Map<?, ?> sent = (Map<?, ?>) JsonReader.parse(seen.get().body());
            assertThat(sent.get("id")).isEqualTo("conn_ora");
            assertThat(sent.get("connectorId")).isEqualTo("oracle");
            assertThat(sent.get("settings")).isEqualTo(Map.of("host", "10.20.0.15"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void discoverSchemaReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        HttpServer server = apiServer("/api/connections:discover-schema", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            ConnectionDiscoverSchemaOutcome outcome = new HttpControlPlaneClient()
                    .discoverSchema(baseOf(server), "tok", "conn_ora", "oracle", Map.of());
            assertThat(outcome).isEqualTo(
                    new ConnectionDiscoverSchemaOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void discoverSchemaReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient()
                .discoverSchema(unreachableBase(), "tok", "c", "oracle", Map.of()))
                .isInstanceOf(ConnectionDiscoverSchemaOutcome.Unreachable.class);
    }

    // --- schema read-back: GET /api/connections/{id}/schema, decodes the stored model -------------------

    @Test
    void schemaReturnsFoundWithTheStoredModelAndSendsTheCredential() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/connections/", 200, SCHEMA_BODY, seen);
        try {
            ConnectionSchemaOutcome outcome =
                    new HttpControlPlaneClient().schema(baseOf(server), "tok-xyz", "conn_ora");

            assertThat(outcome).isInstanceOf(ConnectionSchemaOutcome.Found.class);
            assertDecodedSchema(((ConnectionSchemaOutcome.Found) outcome).schema());

            // the read is a GET to the connection's schema path, under a bearer credential
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/connections/conn_ora/schema");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-xyz");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void schemaSkipsAMalformedTableEntryAndKeepsTheRest() throws Exception {
        // one nameless table entry among good ones is skipped — the same lenient policy a malformed
        // check gets in a test report — rather than discarding the whole model
        String body = "{\"connectionId\":\"conn_ora\",\"connectorId\":\"oracle\",\"tables\":["
                + "{\"fields\":[]},"
                + "{\"name\":\"orders\",\"fields\":[],\"primaryKey\":[],\"indexes\":[]}],"
                + "\"discoveredAt\":1}";
        HttpServer server = apiServer("/api/connections/", 200, body, new AtomicReference<>());
        try {
            ConnectionSchemaOutcome outcome = new HttpControlPlaneClient().schema(baseOf(server), "tok", "conn_ora");

            assertThat(outcome).isInstanceOf(ConnectionSchemaOutcome.Found.class);
            ConnectionSchema schema = ((ConnectionSchemaOutcome.Found) outcome).schema();
            assertThat(schema.tables()).extracting(ConnectionSchema.Table::name).containsExactly("orders");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void schemaReturnsAbsentOnA404() throws Exception {
        // a 404 is "never discovered", distinct from a coded refusal
        HttpServer server = apiServer("/api/connections/", 404, null, new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().schema(baseOf(server), "tok", "never_discovered"))
                    .isInstanceOf(ConnectionSchemaOutcome.Absent.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void schemaReturnsRejectedWithTheServerCodeAndMessageOnACodedErrorStatus() throws Exception {
        HttpServer server = apiServer("/api/connections/", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            ConnectionSchemaOutcome outcome = new HttpControlPlaneClient().schema(baseOf(server), "tok", "conn_ora");
            assertThat(outcome).isEqualTo(
                    new ConnectionSchemaOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void schemaReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient()
                .schema(unreachableBase(), "tok", "c"))
                .isInstanceOf(ConnectionSchemaOutcome.Unreachable.class);
    }

    // --- observation reads: GET /api/pipelines/{id}/{face} under /api, authenticated ---------------

    @Test
    void statusGetsTheStatusFaceWithTheBearerAndReturnsTheState() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"RUNNING\"}", seen);
        try {
            StatusOutcome outcome = new HttpControlPlaneClient().status(baseOf(server), "tok-abc", "pl1");
            assertThat(outcome).isEqualTo(new StatusOutcome.Found("pl1", "RUNNING"));
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/pipelines/pl1/status");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aggregateStatusUsesObservedStateInsteadOfTheCatalogState() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"NEW\",\"displayState\":\"PAUSED\","
                        + "\"desiredState\":\"PAUSED\",\"observedState\":\"RUNNING\",\"hasArtifact\":true}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new StatusOutcome.Found("pl1", "RUNNING"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aggregateStatusWithNoObservationDoesNotFabricateARuntimeState() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"NEW\",\"displayState\":\"STARTING\","
                        + "\"desiredState\":\"RUNNING\",\"hasArtifact\":true}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new StatusOutcome.NoObservation());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anUnobservedStopStatusCarriesTheClearingResultAndItsDiagnostic() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200, """
                {"pipelineId":"pl1","state":"NEW","displayState":"FAILED","desiredState":"STOPPED",
                 "stopState":"CLEARING","failure":{"code":"io.clear-result-test","message":"Check the original scope",
                 "params":{"pipeline":"pl1"}}}
                """, new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new StatusOutcome.NoObservation(new StatusOutcome.StopDetails(
                            "CLEARING", "FAILED", "io.clear-result-test", "Check the original scope", Map.of("pipeline", "pl1"))));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aClearingStopCarriesTheDisplayStateSeparatelyFromTheObservedState() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200, """
                {"pipelineId":"pl1","state":"RUNNING","displayState":"STOPPING","desiredState":"STOPPED",
                 "observedState":"RUNNING","stopState":"CLEARING"}
                """, new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new StatusOutcome.Found(
                            "pl1", "RUNNING", null, null, null, Map.of(), Map.of(), "CLEARING", "STOPPING"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void hasArtifactAloneDoesNotMarkAStatusAsAnAggregateProjection() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"RUNNING\",\"hasArtifact\":true}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new StatusOutcome.Found("pl1", "RUNNING"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anUnobservedTransitionCanOmitRuntimeState() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"displayState\":\"STARTING\","
                        + "\"desiredState\":\"RUNNING\",\"hasArtifact\":true}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new StatusOutcome.NoObservation());
        } finally { server.stop(0); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"engine.job-failed", "TS0440008"})
    void statusCarriesTheCodedFailureOfAPipelineWhoseJobDied(String code) throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"FAILED\",\"failure\":{\"code\":\"" + code + "\","
                        + "\"params\":{\"cause\":\"sink refused\"},"
                        + "\"message\":\"Pipeline pl1 stopped because its job failed: sink refused.\"}}",
                seen);
        try {
            StatusOutcome outcome = new HttpControlPlaneClient().status(baseOf(server), "tok-abc", "pl1");

            assertThat(outcome).isEqualTo(new StatusOutcome.Found("pl1", "FAILED", code,
                    "Pipeline pl1 stopped because its job failed: sink refused.", null,
                    Map.of("cause", "sink refused"), Map.of()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void statusRetainsTheCapturedAttachmentAndDoesNotLoseFailureOnInvalidExtension() throws Exception {
        for (String attachment : List.of("{\"cause\":{\"rawMessage\":\"safe cause\"}}", "{\"unexpected\":true}")) {
            HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                    "{\"pipelineId\":\"pl1\",\"state\":\"FAILED\",\"failure\":{\"code\":\"TS0060027\","
                            + "\"params\":{\"detail\":\"refused\"},\"message\":\"write refused\",\"diagnostic\":" + attachment + "}}",
                    new AtomicReference<>());
            try {
                var found = (StatusOutcome.Found) new HttpControlPlaneClient().status(baseOf(server), "token", "pl1");
                assertThat(found.failureCode()).isEqualTo("TS0060027");
                assertThat(found.failureParams()).containsEntry("detail", "refused");
                if (attachment.contains("unexpected")) assertThat(found.diagnostic()).isEmpty();
                else assertThat(found.diagnostic()).containsEntry("cause", Map.of("rawMessage", "safe cause"));
            } finally { server.stop(0); }
        }
    }

    @Test
    void statusOfAHealthyPipelineCarriesNoFailure() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"RUNNING\"}", seen);
        try {
            StatusOutcome outcome = new HttpControlPlaneClient().status(baseOf(server), "tok-abc", "pl1");

            assertThat(((StatusOutcome.Found) outcome).failureCode()).isNull();
        } finally {
            server.stop(0);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"engine.job-failed", "TS0440008"})
    void statusOfAFailedPipelineSurvivesAFailureBlockWithNoMessage(String code) throws Exception {
        // A reply that names the code but carries no rendered sentence must still report the code rather
        // than dropping the whole status to unreachable: the code alone is the diagnosis worth keeping.
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"FAILED\",\"failure\":{\"code\":\"" + code + "\"}}", seen);
        try {
            StatusOutcome outcome = new HttpControlPlaneClient().status(baseOf(server), "tok-abc", "pl1");

            StatusOutcome.Found found = (StatusOutcome.Found) outcome;
            assertThat(found.failureCode()).isEqualTo(code);
            assertThat(found.failureMessage()).isNotNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void statusReturnsRejectedWithTheServerCodeAndMessageOnACodedError() throws Exception {
        HttpServer server = apiServer("/api/pipelines/ghost/status", 404,
                "{\"code\":\"TS0400001\",\"params\":{\"pipeline\":\"ghost\"},"
                        + "\"message\":\"No observation is available for pipeline ghost.\"}",
                new AtomicReference<>());
        try {
            StatusOutcome outcome = new HttpControlPlaneClient().status(baseOf(server), "tok", "ghost");
            assertThat(outcome).isEqualTo(new StatusOutcome.Rejected(
                    "TS0400001", "No observation is available for pipeline ghost."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void statusReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().status(unreachableBase(), "tok", "pl1"))
                .isInstanceOf(StatusOutcome.Unreachable.class);
    }

    @Test
    void explainDecodesWhatAnAggregateStepKeepsAndLeavesTheUnknownNull() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/explain", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"RUNNING\",\"kind\":\"NO_MATCH\","
                        + "\"message\":\"No diagnostic rule matched.\",\"freshness\":\"UNKNOWN\","
                        + "\"evidence\":[],\"cannotSay\":[\"The observation has no time.\"],\"next\":null,"
                        + "\"aggregates\":[{\"step\":\"by_region\",\"entriesPerRow\":3,"
                        + "\"keptInputFields\":[\"most\"],\"inputRows\":1000,\"estimatedEntries\":3000},"
                        + "{\"step\":\"by_day\",\"entriesPerRow\":2,\"storedEntries\":12}]}", seen);
        try {
            ExplainOutcome outcome = new HttpControlPlaneClient().explain(baseOf(server), "tok-abc", "pl1");

            assertThat(outcome).isInstanceOf(ExplainOutcome.Found.class);
            assertThat(((ExplainOutcome.Found) outcome).aggregates()).containsExactly(
                    new ExplainOutcome.Aggregate("by_region", 3, List.of("most"), 1_000L, 3_000L, null),
                    new ExplainOutcome.Aggregate("by_day", 2, List.of(), null, null, 12L));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void explainDecodesTypedEvidenceAndNullableNext() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/explain", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"RUNNING\",\"kind\":\"NO_MATCH\","
                        + "\"message\":\"No diagnostic rule matched.\",\"freshness\":\"UNKNOWN\","
                        + "\"evidence\":[{\"source\":\"status\",\"field\":\"observedAgeMillis\","
                        + "\"value\":null}],\"cannotSay\":[\"The observation has no time.\"],"
                        + "\"next\":null}", seen);
        try {
            ExplainOutcome outcome = new HttpControlPlaneClient().explain(baseOf(server), "tok-abc", "pl1");

            assertThat(outcome).isInstanceOf(ExplainOutcome.Found.class);
            ExplainOutcome.Found found = (ExplainOutcome.Found) outcome;
            assertThat(found.kind()).isEqualTo("NO_MATCH");
            assertThat(found.freshness()).isEqualTo("UNKNOWN");
            assertThat(found.evidence()).containsExactly(
                    new ExplainOutcome.Evidence("status", "observedAgeMillis", null));
            assertThat(found.next()).isNull();
            assertThat(seen.get().path()).isEqualTo("/api/pipelines/pl1/explain");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anExplanationWhosePlanCannotBeReadIsNotTakenForOneWithNoPlan() throws Exception {
        // A plan node without its batch is a plan this client cannot read, not a run with no plan: answering it
        // as the latter would print an explanation that silently says nothing about how wide the run is.
        HttpServer server = apiServer("/api/pipelines/pl1/explain", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"RUNNING\",\"kind\":\"NO_MATCH\","
                        + "\"message\":\"No diagnostic rule matched.\",\"freshness\":\"UNKNOWN\","
                        + "\"evidence\":[],\"cannotSay\":[\"The observation has no time.\"],\"next\":null,"
                        + "\"plan\":{\"members\":[\"local\"],\"plannedAt\":\"2026-09-20T10:00:00Z\","
                        + "\"nodes\":[{\"node\":\"orders_sink\",\"requested\":4,\"requestedOrigin\":\"node-default\","
                        + "\"scope\":\"native\",\"memberCount\":1,\"computedLocal\":4,\"effective\":4,"
                        + "\"reasons\":[]}]}}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().explain(baseOf(server), "tok-abc", "pl1"))
                    .isInstanceOf(ExplainOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void historySendsEverySelectorAndDecodesTheTypedPage() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/metrics/history", 200,
                "{\"pipelineId\":\"pl1\",\"from\":\"2026-09-20T10:00:00Z\","
                        + "\"to\":\"2026-09-20T11:00:00Z\","
                        + "\"effectiveFrom\":\"2026-09-20T10:00:00Z\","
                        + "\"effectiveTo\":\"2026-09-20T11:00:00Z\","
                        + "\"retentionCutoff\":\"2026-09-05T11:00:00Z\","
                        + "\"effectiveResolution\":\"PT1M\",\"status\":\"OK\","
                        + "\"consistency\":\"EVENTUAL\",\"segments\":[{"
                        + "\"intervalStart\":\"2026-09-20T10:00:00Z\","
                        + "\"intervalEnd\":\"2026-09-20T10:01:00Z\","
                        + "\"startReason\":\"WINDOW_START\",\"points\":[{"
                        + "\"intervalStart\":\"2026-09-20T10:00:00Z\","
                        + "\"intervalEnd\":\"2026-09-20T10:01:00Z\","
                        + "\"recordsOut\":{\"delta\":60,\"averageRate\":1,\"maxRate\":2},"
                        + "\"lag\":[{\"table\":\"orders\","
                        + "\"observedAt\":\"2026-09-20T10:01:00Z\",\"last\":2,\"max\":4}]}]}],"
                        + "\"gaps\":[],\"unavailable\":[{\"metric\":\"bytes.out\"}],"
                        + "\"nextCursor\":null}", seen);
        try {
            HistoryOutcome outcome = new HttpControlPlaneClient().history(
                    baseOf(server), "tok-abc", "pl1",
                    new HistoryRequest("2026-09-20T10:00:00Z", "2026-09-20T11:00:00Z",
                            "raw", 1, List.of("orders", "items"), "next page"));

            assertThat(outcome).isInstanceOf(HistoryOutcome.Found.class);
            HistoryOutcome.Found found = (HistoryOutcome.Found) outcome;
            assertThat(found.effectiveResolution()).isEqualTo("PT1M");
            assertThat(found.segments().getFirst().points().getFirst().recordsOut())
                    .isEqualTo(new HistoryOutcome.Rate(60L, 1L, 2L));
            assertThat(found.unavailable()).containsExactly(new HistoryOutcome.Unavailable("bytes.out", null));
            assertThat(found.nextCursor()).isNull();
            assertThat(seen.get().query()).contains(
                    "from=2026-09-20T10:00:00Z", "to=2026-09-20T11:00:00Z",
                    "resolution=raw", "limit=1", "table=orders", "table=items", "cursor=next+page");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsGetsTheMetricsFaceAndReturnsTheOpenMap() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{\"recordCount\":42,\"errorCount\":0}}", seen);
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok-abc", "pl1");
            assertThat(outcome)
                    .isEqualTo(new MetricsOutcome.Found("pl1", Map.of("recordCount", 42L, "errorCount", 0L)));
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/pipelines/pl1/metrics");
            assertThat(seen.get().authorization()).isEqualTo("Bearer tok-abc");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsReadsTheSingleValuedPointsOffTheFactsAndPassesADistributionOver() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{\"records.out\":42},\"facts\":["
                        + "{\"name\":\"tapstate.pipeline.records\",\"type\":\"counter\",\"unit\":\"{record}\",\"points\":["
                        + "{\"attributes\":{\"direction\":\"out\",\"tapstate.pipeline.id\":\"pl1\",\"tapstate.table.id\":\"orders\"},"
                        + "\"startTime\":\"2026-09-17T09:59:00Z\",\"observedAt\":\"2026-09-17T10:00:00Z\",\"value\":42}]},"
                        + "{\"name\":\"tapstate.pipeline.record.delivery.duration\",\"type\":\"histogram\",\"unit\":\"s\",\"points\":["
                        + "{\"attributes\":{\"tapstate.table.id\":\"orders\"},\"observedAt\":\"2026-09-17T10:00:00Z\","
                        + "\"count\":3,\"sum\":1.5,\"bounds\":[1.0],\"bucketCounts\":[3,0]}]}]}", seen);
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok-abc", "pl1");
            assertThat(outcome).isInstanceOf(MetricsOutcome.Found.class);
            MetricsOutcome.Found found = (MetricsOutcome.Found) outcome;
            assertThat(found.facts()).containsExactly(new MetricsOutcome.FactPoint(
                    "tapstate.pipeline.records",
                    Map.of("direction", "out", "tapstate.pipeline.id", "pl1", "tapstate.table.id", "orders"),
                    java.time.Instant.parse("2026-09-17T10:00:00Z"), 42L));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsCapturesTheTargetAckedPositionFromTheOpenMap() throws Exception {
        // The position is a sibling of the metrics map, not a cell inside it: a source position is a
        // string and every metrics cell is a number, so the two never share a container.
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{\"recordCount\":6},"
                        + "\"targetAckedPosition\":{\"orders\":\"w7\"}}",
                new AtomicReference<>());
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new MetricsOutcome.Found(
                    "pl1", Map.of("recordCount", 6L), Map.of("orders", "w7")));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsReadsAnOlderServersNameForTheSamePosition() throws Exception {
        // A CLI from this line against a server that has not been upgraded yet: it sends the same map under
        // the name this face used before. Read only under the current name, it comes back empty and the
        // face prints "nothing acked yet" for a position that is acked -- the "recorded but empty" against
        // "nobody records it" confusion this rename set out to end, reported against a server that is
        // answering perfectly well. The sibling fields in this same body already degrade cleanly.
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{\"recordCount\":6},"
                        + "\"perTableOffset\":{\"orders\":\"w7\"}}",
                new AtomicReference<>());
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok", "pl1");
            assertThat(outcome).isInstanceOf(MetricsOutcome.Found.class);
            assertThat(((MetricsOutcome.Found) outcome).targetAckedPosition())
                    .containsEntry("orders", "w7");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsCarriesTheNamesOfThePositionsTheServerDoesNotCollect() throws Exception {
        // Which positions exist but are not recorded is the server's fact, so it travels on the wire. A
        // CLI holding its own copy would keep printing "not collected" over a server that had started
        // collecting one, and would be wrong for exactly as long as it took to ship a CLI release.
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{\"recordCount\":6},"
                        + "\"targetAckedPosition\":{\"orders\":\"w7\"},"
                        + "\"positionsNotCollected\":[\"sourceHeadPosition\",\"processedPosition\"]}",
                new AtomicReference<>());
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new MetricsOutcome.Found("pl1", Map.of("recordCount", 6L),
                    Map.of("orders", "w7"), List.of("sourceHeadPosition", "processedPosition")));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsFromAServerThatNamesNoUncollectedPositionsReadsBackAnEmptyList() throws Exception {
        // An older server sends no such list. Reading it back as empty is what keeps this CLI usable
        // against one: the alternative is inventing names it never sent and printing them as its answer.
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{\"recordCount\":6}}", new AtomicReference<>());
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok", "pl1");
            assertThat(outcome).isInstanceOf(MetricsOutcome.Found.class);
            assertThat(((MetricsOutcome.Found) outcome).positionsNotCollected()).isEmpty();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsReturnsAnEmptyMapWhenNoMetricSourceIsWiredYet() throws Exception {
        // Honest-empty: no metric source is wired, so the open map is empty — never faked.
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":{}}", new AtomicReference<>());
        try {
            MetricsOutcome outcome = new HttpControlPlaneClient().metrics(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new MetricsOutcome.Found("pl1", Map.of()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().metrics(unreachableBase(), "tok", "pl1"))
                .isInstanceOf(MetricsOutcome.Unreachable.class);
    }

    @Test
    void snapshotReadsWhetherEachTableLandedAndLeavesItUnsaidWhereTheServerDoesNotSay() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/snapshot", 200,
                "{\"pipelineId\":\"pl1\",\"snapshot\":{"
                        + "\"orders\":{\"rowsDone\":10,\"rowsTotal\":10,\"donePct\":100,\"landed\":true},"
                        + "\"items\":{\"rowsDone\":4,\"rowsTotal\":9,\"donePct\":44,\"landed\":false},"
                        + "\"events\":{\"rowsDone\":5,\"rowsTotal\":null,\"donePct\":null}}}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().snapshot(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new SnapshotOutcome.Found("pl1", Map.of(
                            "orders", new RemoteTableSnapshot(10, 10L, 100, true),
                            "items", new RemoteTableSnapshot(4, 9L, 44, false),
                            "events", new RemoteTableSnapshot(5, null, null, null))));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void snapshotGetsThePerTableProgressIncludingAnUnavailableTotal() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/snapshot", 200,
                "{\"pipelineId\":\"pl1\",\"snapshot\":{"
                        + "\"orders\":{\"rowsDone\":10,\"rowsTotal\":100,\"donePct\":10},"
                        + "\"events\":{\"rowsDone\":5,\"rowsTotal\":null,\"donePct\":null}}}", seen);
        try {
            SnapshotOutcome outcome = new HttpControlPlaneClient().snapshot(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new SnapshotOutcome.Found("pl1", Map.of(
                    "orders", new RemoteTableSnapshot(10, 100L, 10),
                    "events", new RemoteTableSnapshot(5, null, null))));
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/pipelines/pl1/snapshot");
            assertThat(seen.get().query()).isEqualTo("view=current");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void snapshotRecognizesAnEmptyCurrentViewFromTheServer() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/snapshot", 200,
                "{\"pipelineId\":\"pl1\",\"snapshot\":{},\"snapshotView\":\"current\"}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().snapshot(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new SnapshotOutcome.Found("pl1", Map.of(), true));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void snapshotReturnsRejectedWithTheServerCodeAndMessageOnACodedError() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/snapshot", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            SnapshotOutcome outcome = new HttpControlPlaneClient().snapshot(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new SnapshotOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void snapshotReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().snapshot(unreachableBase(), "tok", "pl1"))
                .isInstanceOf(SnapshotOutcome.Unreachable.class);
    }

    @Test
    void logsGetsThePipelineTailOldestToNewest() throws Exception {
        AtomicReference<CapturedRequest> seen = new AtomicReference<>();
        HttpServer server = apiServer("/api/pipelines/pl1/logs", 200,
                "{\"pipelineId\":\"pl1\",\"lines\":["
                        + "{\"timestampMillis\":1700000000000,\"level\":\"INFO\",\"message\":\"submitted job\"},"
                        + "{\"timestampMillis\":1700000000100,\"level\":\"WARN\",\"message\":\"slow tick\"}]}", seen);
        try {
            LogsOutcome outcome = new HttpControlPlaneClient().logs(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new LogsOutcome.Found("pl1", List.of(
                    new RemoteLogLine(1700000000000L, "INFO", "submitted job"),
                    new RemoteLogLine(1700000000100L, "WARN", "slow tick"))));
            assertThat(seen.get().method()).isEqualTo("GET");
            assertThat(seen.get().path()).isEqualTo("/api/pipelines/pl1/logs");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void logsKeepsValidDiagnosticButDropsOnlyTheMalformedAttachment() throws Exception {
        var server = apiServer("/api/pipelines/pl1/logs", 200, """
                {"pipelineId":"pl1","lines":[
                  {"timestampMillis":1,"level":"WARN","message":"safe failure","diagnostic":{"code":"28000","codeSource":"jdbc-sqlstate","rawMessage":"access denied"}},
                  {"timestampMillis":2,"level":"WARN","message":"original line","diagnostic":{"unsupported":true}}]}
                """, new AtomicReference<>());
        try {
            var found = (LogsOutcome.Found) new HttpControlPlaneClient().logs(baseOf(server), "tok", "pl1");
            assertThat(found.lines()).hasSize(2);
            assertThat(found.lines().getFirst().diagnostic()).containsEntry("code", "28000");
            assertThat(found.lines().getLast().diagnostic()).isEmpty();
            assertThat(found.lines().getLast().message()).isEqualTo("original line");
        } finally { server.stop(0); }
    }

    @Test
    void logsWithNoLinesIsABenignEmptyFound() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/logs", 200,
                "{\"pipelineId\":\"pl1\",\"lines\":[]}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().logs(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new LogsOutcome.Found("pl1", List.of()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void logsDropsAMalformedLineButKeepsTheValidOnes() throws Exception {
        // A malformed line entry (missing fields) is dropped rather than crashing the read; valid lines in the
        // same tail are still returned.
        HttpServer server = apiServer("/api/pipelines/pl1/logs", 200,
                "{\"pipelineId\":\"pl1\",\"lines\":["
                        + "{\"timestampMillis\":1,\"level\":\"INFO\",\"message\":\"kept\"},"
                        + "{\"level\":\"WARN\"}]}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().logs(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new LogsOutcome.Found("pl1", List.of(new RemoteLogLine(1L, "INFO", "kept"))));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void logsReturnsRejectedWithTheServerCodeAndMessageOnACodedError() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/logs", 403,
                "{\"code\":\"control.forbidden\",\"params\":{},\"message\":\"You lack the grade.\"}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().logs(baseOf(server), "tok", "pl1"))
                    .isEqualTo(new LogsOutcome.Rejected("control.forbidden", "You lack the grade."));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void logsReturnsUnreachableOnAWrongShapeTwoHundred() throws Exception {
        // A 200 whose body is not the expected shape (a proxy splash, a wrong endpoint) is unusable: it maps
        // to unreachable, not a falsely-successful empty tail.
        HttpServer server = apiServer("/api/pipelines/pl1/logs", 200, "{\"unexpected\":true}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().logs(baseOf(server), "tok", "pl1"))
                    .isInstanceOf(LogsOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void logsReturnsUnreachableWhenTheServerIsDownWithoutThrowing() throws Exception {
        assertThat(new HttpControlPlaneClient().logs(unreachableBase(), "tok", "pl1"))
                .isInstanceOf(LogsOutcome.Unreachable.class);
    }

    @Test
    void snapshotReturnsAnEmptyMapOutsideASnapshotPhase() throws Exception {
        // Honest-empty: outside a snapshot phase the per-table map is empty — a legitimate Found, not a miss.
        HttpServer server = apiServer("/api/pipelines/pl1/snapshot", 200,
                "{\"pipelineId\":\"pl1\",\"snapshot\":{}}", new AtomicReference<>());
        try {
            SnapshotOutcome outcome = new HttpControlPlaneClient().snapshot(baseOf(server), "tok", "pl1");
            assertThat(outcome).isEqualTo(new SnapshotOutcome.Found("pl1", Map.of()));
        } finally {
            server.stop(0);
        }
    }

    // --- a well-formed 200 that is not a usable read reply resolves to unreachable (never a fabricated Found) ---

    @Test
    void statusTreatsAShapeWrong200AsUnreachableNotAFabricatedState() throws Exception {
        // A 200 whose body is valid JSON but not a usable status reply (a reverse proxy / non-Tapstate answer)
        // must never fabricate a state — it resolves to unreachable, upholding the never-throw seam.
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200, "{\"foo\":\"bar\"}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isInstanceOf(StatusOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void statusTreatsAFailureBlockMissingItsCodeAsUnreachableNotAHealthyState() throws Exception {
        // A failure block present but missing its code is a regression of the status contract (the e2e
        // reader over this identical shape throws for exactly this reason) -- it must not silently decode
        // the same way an absent failure block does, which is precisely the encoding of a healthy pipeline.
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"FAILED\",\"failure\":{\"params\":{\"cause\":\"sink refused\"}}}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isInstanceOf(StatusOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void statusTreatsANonObjectFailureBlockAsUnreachableNotAHealthyState() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/status", 200,
                "{\"pipelineId\":\"pl1\",\"state\":\"FAILED\",\"failure\":\"engine.job-failed\"}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().status(baseOf(server), "tok", "pl1"))
                    .isInstanceOf(StatusOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void metricsTreatsAShapeWrong200AsUnreachableNotAFabricatedMap() throws Exception {
        // A 200 with a non-object metrics field is not a usable metrics reply; it must not be read as an
        // empty (honest-empty is a real object), so it resolves to unreachable rather than a faked empty map.
        HttpServer server = apiServer("/api/pipelines/pl1/metrics", 200,
                "{\"pipelineId\":\"pl1\",\"metrics\":\"nope\"}", new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().metrics(baseOf(server), "tok", "pl1"))
                    .isInstanceOf(MetricsOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void snapshotTreatsAShapeWrong200AsUnreachableNotAFabricatedMap() throws Exception {
        HttpServer server = apiServer("/api/pipelines/pl1/snapshot", 200, "{\"pipelineId\":\"pl1\"}",
                new AtomicReference<>());
        try {
            assertThat(new HttpControlPlaneClient().snapshot(baseOf(server), "tok", "pl1"))
                    .isInstanceOf(SnapshotOutcome.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }
}
