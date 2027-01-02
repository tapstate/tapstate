package io.tapstate.control.core;

import com.sun.net.httpserver.HttpServer;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class OpenAiBudgetedRequestTest {
    @ParameterizedTest
    @ValueSource(strings = {"openai-compatible", "openai-responses", "bedrock-managed"})
    void finalSerializedProtocolUsesTheTrustedWindowAndRetainsMandatoryKeys(String provider) throws Exception {
        var payloads = java.util.Collections.synchronizedList(new ArrayList<byte[]>());
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            payloads.add(exchange.getRequestBody().readAllBytes());
            String result = provider.equals("openai-responses")
                    ? "data: " + JsonWriter.write(Map.of("type", "response.completed", "response", Map.of(
                            "status", "completed", "output", List.of(Map.of("type", "message", "content",
                                    List.of(Map.of("type", "output_text", "text", "OK"))))))) + "\n\n"
                    : "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
            byte[] bytes = result.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) { out.write(bytes); }
        });
        server.start();
        try {
            var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            var window = new AtomicInteger(1000000);
            boolean managed = provider.equals("bedrock-managed");
            int output = managed ? 12288 : 8192;
            var client = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(5),
                    managed ? (request, uri, bytes) -> request.header("Authorization", "signed") : null,
                    20, "medium", 12288, ignored -> new AssistantRequestBudget.Capacity(
                            window.get(), output, 2048, managed ? 131072 : 524288));
            var settings = new AiProviderSettings(provider, endpoint.toString(), "fixture", managed ? null : "sk-test");
            var fields = new ArrayList<Map<String, Object>>();
            for (int i = 0; i < 400; i++) fields.add(Map.of("name", "column_" + i, "type", "string"));
            fields.add(Map.of("name", "association_id_at_end", "type", "integer"));
            var wizard = Map.of("root", Map.of("source", "src", "table", "orders"), "relations", List.of());
            var context = Map.<String, Object>of("sources", List.of(Map.of("sourceId", "src", "tables", List.of(
                    Map.of("name", "orders", "primaryKey", List.of("association_id_at_end"), "fields", fields)))),
                    "currentWizard", wizard, "effectiveRequirements", List.of(Map.of("sourceTurnId", "confirmed-1",
                            "text", "Keep only customer name and phone")), "proposalEnabled", true);
            var old = List.of(Map.of("role", "user", "content", "OLD_SENTINEL" + "x".repeat(40000)),
                    Map.of("role", "assistant", "content", "old answer"));
            var recent = List.of(Map.of("role", "user", "content", "RECENT_SENTINEL"),
                    Map.of("role", "user", "content", "CORRECTION_SENTINEL"),
                    Map.of("role", "assistant", "content", "corrected answer"));
            var history = List.of(old, recent);
            String latest = "LATEST_SENTINEL \u4e2d\u6587 \ud83d\ude80 \\\"";
            AiProviderClient.Output sink = ignored -> { };
            assertThat(client.proposeBudgeted(settings, history, latest, context, sink)).isEmpty();
            int fullBytes = payloads.getFirst().length;
            window.set(fullBytes - 30000 + output + 2048);
            assertThat(client.proposeBudgeted(settings, history, latest, context, sink)).isEmpty();
            assertThat(payloads).hasSize(2);
            String narrow = new String(payloads.getLast(), StandardCharsets.UTF_8);
            assertThat(narrow).contains("association_id_at_end", "confirmed-1", "Keep only customer name and phone")
                    .doesNotContain("OLD_SENTINEL", "previewRows", "diagnosticLog", "sk-test");
            assertThat(narrow).containsSubsequence("RECENT_SENTINEL", "CORRECTION_SENTINEL", "corrected answer", "LATEST_SENTINEL");
            assertThat(payloads.getLast().length + output + 2048).isLessThanOrEqualTo(window.get());
            var parsed = (Map<?, ?>) JsonReader.parse(narrow);
            assertThat(parsed.get(provider.equals("openai-responses") ? "max_output_tokens"
                    : managed ? "max_completion_tokens" : "max_tokens")).isEqualTo((long) output);
            if (provider.equals("openai-responses")) {
                assertThat(parsed.containsKey("input")).isTrue();
                assertThat(parsed.containsKey("messages")).isFalse();
            }
            var broad = new java.util.LinkedHashMap<>(context);
            broad.put("sources", List.of(Map.of("sourceId", "src", "tables", List.of(
                    Map.of("name", "orders", "primaryKey", List.of("association_id_at_end"), "fields", fields),
                    Map.of("name", "optional_catalog", "fields", "\u4e2d".repeat(30000))))));
            assertThat(client.reducedContext(settings, latest, context)).isEmpty();
            var selected = client.reducedContext(settings, latest, broad).orElseThrow();
            assertThat(payloads).hasSize(2);
            assertThatThrownBy(() -> client.proposeBudgeted(settings, history, latest, broad, sink))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
            assertThat(client.proposeBudgeted(settings, history, latest, selected, sink)).isEmpty();
            assertThat(new String(payloads.getLast(), StandardCharsets.UTF_8))
                    .contains("association_id_at_end", "confirmed-1", "LATEST_SENTINEL")
                    .doesNotContain("optional_catalog", "OLD_SENTINEL");
            window.set(100);
            assertThatThrownBy(() -> client.proposeBudgeted(settings, history, latest, context, sink))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
            assertThat(payloads).hasSize(3);
            assertThat(history).hasSize(2);
        } finally { server.stop(0); }
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 503})
    void aDurableAttemptNeverNegotiatesOrRetriesAfterDispatch(int status) throws Exception {
        var requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            var bytes = "{\"error\":{\"code\":\"unsupported_parameter\",\"param\":\"max_tokens\"}}"
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            try (var output = exchange.getResponseBody()) { output.write(bytes); }
        });
        server.start();
        try {
            var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            var client = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(3), null, 0,
                    "medium", 12288, ignored -> new AssistantRequestBudget.Capacity(100000, 8192, 2048, 524288));
            assertThatThrownBy(() -> client.proposeBudgeted(new AiProviderSettings("openai-compatible",
                    endpoint.toString(), "fixture", "sk-test"), List.of(), "question",
                    Map.of("proposalEnabled", false), ignored -> { }))
                    .isInstanceOf(TapstateException.class);
            assertThat(requests).hasValue(1);
        } finally { server.stop(0); }
    }

    @Test void interruptingABudgetedVirtualCallUnblocksItsStreamingBodyBeforeTheDeadline() throws Exception {
        var firstDelta = new java.util.concurrent.CountDownLatch(1);
        var partialBody = new java.util.concurrent.CountDownLatch(1);
        var releaseBody = new java.util.concurrent.CountDownLatch(1);
        var exited = new java.util.concurrent.CountDownLatch(1);
        var failure = new java.util.concurrent.atomic.AtomicReference<Throwable>();
        var requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requests.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, 0);
            try (var output = exchange.getResponseBody()) {
                output.write(("data: {\"choices\":[{\"delta\":{\"content\":\"Ready \"}}]}\n\n"
                        + "data: {\"choices\":[{\"delta\":{\"content\":\"unfinished")
                        .getBytes(StandardCharsets.UTF_8));
                output.flush();
                partialBody.countDown();
                try { releaseBody.await(10, java.util.concurrent.TimeUnit.SECONDS); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            }
        });
        server.start();
        var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
        var client = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(20), null, 0,
                "medium", 12288, ignored -> new AssistantRequestBudget.Capacity(100000, 8192, 2048, 524288));
        var invocation = Thread.ofVirtual().unstarted(() -> {
            try {
                client.proposeBudgeted(new AiProviderSettings("openai-compatible", endpoint.toString(), "fixture", "sk-test"),
                        List.of(), "question", Map.of("proposalEnabled", false), text -> firstDelta.countDown());
            } catch (Throwable caught) { failure.set(caught); }
            finally { exited.countDown(); }
        });
        try {
            invocation.start();
            assertThat(firstDelta.await(5, java.util.concurrent.TimeUnit.SECONDS)).as("the actual provider body was consumed").isTrue();
            assertThat(partialBody.await(5, java.util.concurrent.TimeUnit.SECONDS)).as("the provider holds an incomplete SSE line open").isTrue();
            assertThat(exited.await(100, java.util.concurrent.TimeUnit.MILLISECONDS)).isFalse();
            invocation.interrupt();
            assertThat(exited.await(2, java.util.concurrent.TimeUnit.SECONDS))
                    .as("interruption must end the invocation without waiting for its 20-second response deadline").isTrue();
            assertThat(failure.get()).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED));
            assertThat(requests).hasValue(1);
        } finally {
            releaseBody.countDown();
            server.stop(0);
            invocation.interrupt();
            invocation.join(Duration.ofSeconds(3));
        }
    }

    @Test void customEndpointsCannotClaimAnOfficialCapacityAndUnknownModelsNeverDispatch() {
        var client = new OpenAiCompatibleClient();
        for (var settings : List.of(new AiProviderSettings("openai-compatible", "https://untrusted.example/v1",
                "gpt-4o-2024-08-06", "secret"), new AiProviderSettings("openai-responses", "https://api.openai.com/v1",
                "unknown", "secret"))) {
            assertThatThrownBy(() -> client.proposeBudgeted(settings, List.of(), "question", Map.of(), ignored -> { }))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_MODEL_UNSUPPORTED));
        }
    }
}
