package io.tapstate.control.client;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.tapstate.core.common.JsonReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HttpControlClientTest {

    @Test
    void constructorRejectsNonPositiveTimeouts() {
        assertThatThrownBy(() -> new HttpControlClient(Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lightTimeout");
        assertThatThrownBy(() -> new HttpControlClient(Duration.ofSeconds(1), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("heavyTimeout");
    }

    @Test
    void postNdjsonSendsNdjsonAcceptParsesEventLinesAndDecodesCodedErrors() throws Exception {
        AtomicReference<String> accept = new AtomicReference<>();
        AtomicReference<Integer> mode = new AtomicReference<>(0);
        HttpServer server = server(exchange -> {
            accept.set(exchange.getRequestHeaders().getFirst("Accept"));
            int current = mode.get();
            if (current == 0) {
                byte[] bytes = ("{\"kind\":\"run.accepted\",\"seq\":0}\n\n"
                        + "{\"kind\":\"run.completed\",\"seq\":1,\"payload\":{\"rowCount\":2}}\n")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            } else if (current == 1) {
                answer(exchange, 400, "{\"code\":\"TS0210001\",\"message\":\"Bad preview\"}");
            } else {
                byte[] bytes = "{\"kind\":\"run.accepted\"}\nnot-json\n".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
                exchange.close();
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse ok = client.postNdjson(
                    baseOf(server), "secret", "/api/artifacts:preview", Map.of("pipelineId", "orders"),
                    RequestBudget.CONNECTION);
            assertThat(accept.get()).isEqualTo("application/x-ndjson, application/json");
            assertThat(ok).isInstanceOfSatisfying(ControlResponse.Success.class, success -> {
                assertThat(success.status()).isEqualTo(200);
                assertThat(success.body()).isEqualTo(List.of(
                        Map.of("kind", "run.accepted", "seq", 0L),
                        Map.of("kind", "run.completed", "seq", 1L, "payload", Map.of("rowCount", 2L))));
            });

            mode.set(1);
            ControlResponse rejected = client.postNdjson(
                    baseOf(server), "secret", "/api/artifacts:preview", Map.of("pipelineId", "orders"),
                    RequestBudget.CONNECTION);
            assertThat(rejected).isEqualTo(new ControlResponse.Rejected(400, "TS0210001", "Bad preview", Map.of()));

            mode.set(2);
            ControlResponse malformed = client.postNdjson(
                    baseOf(server), "secret", "/api/artifacts:preview", Map.of("pipelineId", "orders"),
                    RequestBudget.CONNECTION);
            assertThat(malformed).isInstanceOf(ControlResponse.Unreachable.class);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void postSendsBearerAndJsonAndReturnsTheDecodedTree() throws Exception {
        AtomicReference<String> authorization = new AtomicReference<>();
        AtomicReference<Object> body = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            body.set(JsonReader.parse(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            answer(exchange, 201, "{\"tokenId\":\"tok-1\"}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse response = client.post(
                    baseOf(server), "secret", "/api/tokens", Map.of("scope", "write"), RequestBudget.LIGHT);

            assertThat(response).isInstanceOfSatisfying(ControlResponse.Success.class, success -> {
                assertThat(success.status()).isEqualTo(201);
                assertThat(success.body()).isEqualTo(Map.of("tokenId", "tok-1"));
            });
            assertThat(authorization.get()).isEqualTo("Bearer secret");
            assertThat(body.get()).isEqualTo(Map.of("scope", "write"));
        } finally {
            server.stop(0);
        }
    }

    /**
     * The removal verb rides the same transport, so it must carry the same bearer and, additionally, the
     * precondition as a quoted entity tag. The method itself is asserted: a delete sent as a GET would
     * reach a server that answers the read face and look like a success here.
     */
    @Test
    void deleteSendsTheMethodTheBearerAndTheQuotedPrecondition() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> authorization = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            method.set(exchange.getRequestMethod());
            authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
            ifMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
            answer(exchange, 204, "");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            String hash = "a".repeat(64);
            ControlResponse response = client.delete(
                    baseOf(server), "secret", "/api/artifacts/tgt_my", hash);

            assertThat(response).isInstanceOfSatisfying(ControlResponse.Success.class, success -> {
                assertThat(success.status()).isEqualTo(204);
                assertThat(success.body()).isNull();
            });
            assertThat(method.get()).isEqualTo("DELETE");
            assertThat(authorization.get()).isEqualTo("Bearer secret");
            assertThat(ifMatch.get()).isEqualTo("\"" + hash + "\"");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void deleteWithExtraHeadersForwardsConditionalDraftHeaderCleanly() throws Exception {
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<String> ifDraftMatch = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            ifMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
            ifDraftMatch.set(exchange.getRequestHeaders().getFirst("If-Draft-Match"));
            answer(exchange, 204, "");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            String hash = "b".repeat(64);
            ControlResponse response = client.delete(
                    baseOf(server), "secret", "/api/pipelines/orders", hash,
                    Map.of("If-Draft-Match", "\"none\""));
            assertThat(response).isInstanceOfSatisfying(ControlResponse.Success.class, success -> {
                assertThat(success.status()).isEqualTo(204);
                assertThat(success.body()).isNull();
            });
            assertThat(ifMatch.get()).isEqualTo("\"" + hash + "\"");
            assertThat(ifDraftMatch.get()).isEqualTo("\"none\"");

            Map<String, String> withNullEntry = new java.util.LinkedHashMap<>();
            withNullEntry.put("If-Draft-Match", "\"3\"");
            withNullEntry.put("X-Ignored", null);
            withNullEntry.put(null, "ignored");
            ControlResponse withRevision = client.delete(
                    baseOf(server), "secret", "/api/pipelines/orders", hash, withNullEntry);
            assertThat(withRevision).isInstanceOf(ControlResponse.Success.class);
            assertThat(ifDraftMatch.get()).isEqualTo("\"3\"");

            ControlResponse nullHeaders = client.delete(
                    baseOf(server), "secret", "/api/pipelines/orders", hash, null);
            assertThat(nullHeaders).isInstanceOf(ControlResponse.Success.class);
            assertThat(ifDraftMatch.get()).isNull();
        } finally {
            server.stop(0);
        }
    }

    @Test
    void deleteWithoutAPreconditionSendsNoIfMatchRatherThanAnEmptyOne() throws Exception {
        // An empty or literal-null If-Match is a malformed precondition, which the server refuses as a
        // different thing than none at all. Omitting the header is what "the caller supplied nothing" means.
        AtomicReference<String> ifMatch = new AtomicReference<>("untouched");
        HttpServer server = server(exchange -> {
            ifMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
            answer(exchange, 428, "{\"code\":\"artifact.precondition-required\"}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse response = client.delete(baseOf(server), "secret", "/api/artifacts/tgt_my", null);

            assertThat(ifMatch.get()).isNull();
            assertThat(response).isInstanceOfSatisfying(ControlResponse.Rejected.class, rejected ->
                    assertThat(rejected.code()).isEqualTo("artifact.precondition-required"));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void deletionWaitsForRetirementWithinTheHeavyBudgetWithoutRetrying() throws Exception {
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        HttpServer server = server(exchange -> {
            calls.incrementAndGet();
            try { Thread.sleep(400); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            answer(exchange, 204, "");
        });
        try (var client = new HttpControlClient(Duration.ofMillis(100), Duration.ofSeconds(2))) {
            assertThat(client.delete(baseOf(server), "secret", "/api/artifacts/flow", "a".repeat(64)))
                    .isInstanceOf(ControlResponse.Success.class);
            assertThat(calls.get()).isEqualTo(1);
        } finally { server.stop(0); }
    }

    @Test
    void codedHttpFailureRetainsStatusCodeMessageAndParams() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 403,
                "{\"code\":\"control.forbidden\",\"message\":\"Forbidden.\","
                        + "\"params\":{\"required\":\"admin\"}}"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse response = client.get(baseOf(server), "read-token", "/api/tokens");

            assertThat(response).isEqualTo(new ControlResponse.Rejected(
                    403, "control.forbidden", "Forbidden.", Map.of("required", "admin")));
        } finally {
            server.stop(0);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"TS0280006", "lifecycle.start-needs-confirmation"})
    void aRefusalKeepsWhatItCarriedBesidesItsCodeMessageAndParams(String code) throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 409,
                "{\"code\":\"" + code + "\",\"message\":\"Answer first.\","
                        + "\"params\":{\"pipeline\":\"orders\"},\"startChecks\":{\"outcome\":\"NEEDS_CONFIRMATION\"}}"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse response = client.post(baseOf(server), "token", "/api/pipelines/orders:start", null,
                    RequestBudget.HEAVY);

            assertThat(response).isEqualTo(new ControlResponse.Rejected(409, code,
                    "Answer first.", Map.of("pipeline", "orders"),
                    Map.of("startChecks", Map.of("outcome", "NEEDS_CONFIRMATION"))));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void aPostCarriesThePreconditionAsAnEntityTagAndNoneWhenThereIsNone() throws Exception {
        List<String> preconditions = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = server(exchange -> {
            preconditions.add(String.valueOf(exchange.getRequestHeaders().getFirst("If-Match")));
            answer(exchange, 200, "{}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            client.post(baseOf(server), "token", "/api/pipelines/orders:start", Map.of("decisions", List.of()),
                    RequestBudget.HEAVY, "c".repeat(64));
            client.post(baseOf(server), "token", "/api/pipelines/orders:start", null, RequestBudget.HEAVY);

            assertThat(preconditions).containsExactly("\"" + "c".repeat(64) + "\"", "null");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void successfulEmptyBodyIsRepresentedAsNull() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 200, ""));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(5), Duration.ofSeconds(5))) {
            assertThat(client.get(baseOf(server), "token", "/api/tokens"))
                    .isEqualTo(new ControlResponse.Success(200, null));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void malformedJsonBodyIsReturnedAsUnreachable() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 200, "not-json"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            assertThat(client.get(baseOf(server), "token", "/api/tokens"))
                    .isEqualTo(new ControlResponse.Unreachable());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void malformedNonSuccessBodyRetainsTheHttpRejectionStatus() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 502, "upstream gateway error"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            assertThat(client.get(baseOf(server), "token", "/api/tokens"))
                    .isEqualTo(new ControlResponse.Rejected(
                            502, "", "The server refused the request.", Map.of()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void rejectionWithoutAStableCodeUsesTheGenericControlContract() throws Exception {
        HttpServer server = server(exchange -> answer(exchange, 503, "{}"));
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse response = client.get(baseOf(server), "token", "/api/tokens");

            assertThat(response).isEqualTo(new ControlResponse.Rejected(
                    503, "", "The server refused the request.", Map.of()));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void connectionFailureIsAStableUnreachableOutcome() {
        try (HttpControlClient client = new HttpControlClient(Duration.ofMillis(250), Duration.ofMillis(250))) {
            assertThat(client.get(URI.create("http://127.0.0.1:0"), "token", "/api/tokens"))
                    .isInstanceOf(ControlResponse.Unreachable.class);
        }
    }

    @Test
    void requestBudgetBoundsAStalledExchange() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = server(exchange -> {
            received.countDown();
            try {
                release.await();
                answer(exchange, 200, "{}");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        });
        try (HttpControlClient client = new HttpControlClient(
                Duration.ofMillis(250), Duration.ofMillis(250))) {
            CompletableFuture<ControlResponse> response = new CompletableFuture<>();
            Thread.ofVirtual().start(() -> response.complete(
                    client.get(baseOf(server), "token", "/api/tokens")));

            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(response.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ControlResponse.Unreachable.class);
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @ParameterizedTest
    @EnumSource(value = RequestBudget.class, names = {"HEAVY", "CONNECTION"})
    void closeCancelsAnInFlightExchange(RequestBudget budget) throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = server(exchange -> {
            received.countDown();
            try {
                release.await();
                answer(exchange, 200, "{}");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        });
        HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(30));
        try {
            CompletableFuture<ControlResponse> response = new CompletableFuture<>();
            Thread.ofVirtual().start(() -> response.complete(client.post(
                    baseOf(server), "token", "/api/connections:test", Map.of(), budget)));

            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
            client.close();

            assertThat(response.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ControlResponse.Unreachable.class);
        } finally {
            release.countDown();
            client.close();
            server.stop(0);
        }
    }

    @Test
    void liveConnectionWorkOutlivesTheBoundedControlBudget() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = server(exchange -> {
            received.countDown();
            try {
                release.await();
                answer(exchange, 200, "{\"finished\":true}");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(5), Duration.ofMillis(100))) {
            CompletableFuture<ControlResponse> response = new CompletableFuture<>();
            Thread.ofVirtual().start(() -> response.complete(client.post(
                    baseOf(server), "token", "/api/connections:test", Map.of(), RequestBudget.CONNECTION)));

            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> response.get(400, TimeUnit.MILLISECONDS))
                    .as("the client must still be waiting while the connector's work continues")
                    .isInstanceOf(TimeoutException.class);
            release.countDown();
            assertThat(response.get(5, TimeUnit.SECONDS))
                    .isEqualTo(new ControlResponse.Success(200, Map.of("finished", true)));
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void interruptionCancelsLiveConnectionWorkAndPreservesTheInterrupt() throws Exception {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = server(exchange -> {
            received.countDown();
            try {
                release.await();
                answer(exchange, 200, "{}");
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
            }
        });
        try (HttpControlClient client = new HttpControlClient()) {
            CompletableFuture<ControlResponse> response = new CompletableFuture<>();
            CompletableFuture<Boolean> interrupted = new CompletableFuture<>();
            Thread request = Thread.ofVirtual().start(() -> {
                response.complete(client.post(baseOf(server), "token", "/api/connections:test",
                        Map.of(), RequestBudget.CONNECTION));
                interrupted.complete(Thread.currentThread().isInterrupted());
            });
            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
            request.interrupt();
            assertThat(response.get(5, TimeUnit.SECONDS)).isInstanceOf(ControlResponse.Unreachable.class);
            assertThat(interrupted.get(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void putCarriesJsonBodyAndQuotedIfMatchHeader() throws Exception {
        AtomicReference<String> method = new AtomicReference<>();
        AtomicReference<String> ifMatch = new AtomicReference<>();
        AtomicReference<String> contentType = new AtomicReference<>();
        AtomicReference<String> body = new AtomicReference<>();
        HttpServer server = server(exchange -> {
            method.set(exchange.getRequestMethod());
            ifMatch.set(exchange.getRequestHeaders().getFirst("If-Match"));
            contentType.set(exchange.getRequestHeaders().getFirst("Content-Type"));
            body.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            answer(exchange, 200, "{\"id\":\"orders\",\"contentHash\":\"next-hash\"}");
        });
        try (HttpControlClient client = new HttpControlClient(Duration.ofSeconds(1), Duration.ofSeconds(2))) {
            ControlResponse response = client.put(
                    baseOf(server), "token", "/api/sources/orders",
                    Map.of("id", "orders", "connector", "mysql", "config", Map.of("host", "db")),
                    RequestBudget.HEAVY, "prev-hash");

            assertThat(response).isEqualTo(new ControlResponse.Success(
                    200, Map.of("id", "orders", "contentHash", "next-hash")));
            assertThat(method.get()).isEqualTo("PUT");
            assertThat(ifMatch.get()).isEqualTo("\"prev-hash\"");
            assertThat(contentType.get()).isEqualTo("application/json");
            assertThat(body.get()).contains("\"connector\":\"mysql\"");
        } finally {
            server.stop(0);
        }
    }

    @Test
    void anAsyncResponseHandlerFailureIsRethrownWithoutWrapping() throws Exception {
        IllegalStateException rejected = new IllegalStateException("response handler rejected the response");
        HttpServer server = server(exchange -> answer(exchange, 200, "{}"));
        try (HttpControlClient client = new HttpControlClient()) {
            java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(baseOf(server))
                    .timeout(Duration.ofSeconds(5)).build();

            assertThatThrownBy(() -> client.<String>send(request, responseInfo -> {
                throw rejected;
            })).isSameAs(rejected);
        } finally {
            server.stop(0);
        }
    }

    private static HttpServer server(Handler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(command -> Thread.ofVirtual().name("http-control-test").start(command));
        server.createContext("/", exchange -> handler.handle(exchange));
        server.start();
        return server;
    }

    private static URI baseOf(HttpServer server) {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private static void answer(HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }

    @FunctionalInterface
    private interface Handler {
        void handle(HttpExchange exchange) throws IOException;
    }
}
