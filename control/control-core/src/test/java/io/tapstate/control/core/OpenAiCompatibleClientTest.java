package io.tapstate.control.core;

import com.sun.net.httpserver.HttpServer;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.control.core.AiProviderSettings;
import org.junit.jupiter.api.Test;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.time.Duration;
import static org.assertj.core.api.Assertions.*;

class OpenAiCompatibleClientTest {
    @SuppressWarnings("unchecked")
    @Test void budgetedTransportFailuresKeepTheirCauseOutOfPublicDetails() {
        var settings = new AiProviderSettings("openai", "https://api.openai.com/v1", "gpt-4o-2024-08-06", "test-secret");
        var invalidRequest = new IllegalArgumentException("private-input");
        var malformed = new OpenAiCompatibleClient(ignored -> { throw invalidRequest; });
        assertThatThrownBy(() -> malformed.proposeBudgeted(settings, List.of(), "Orders", Map.of(), delta -> {}))
                .isInstanceOfSatisfying(TapstateException.class, ex -> {
                    assertThat(ex.code()).isEqualTo(ControlError.AI_INVALID_PROPOSAL);
                    assertThat(ex.args()).isEmpty();
                    assertThat(ex.getCause()).isSameAs(invalidRequest);
                    assertThat(ex.getMessage()).doesNotContain("private-input");
                });

        var client = new OpenAiCompatibleClient(ignored -> URI.create("http://127.0.0.1:0/chat/completions"));
        try {
            Thread.currentThread().interrupt();
            assertThatThrownBy(() -> client.proposeBudgeted(settings, List.of(), "Orders", Map.of(), delta -> {}))
                    .isInstanceOfSatisfying(TapstateException.class, ex -> {
                        assertThat(ex.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED);
                        assertThat(ex.args()).isEmpty();
                        assertThat(ex.getCause()).isInstanceOf(InterruptedException.class);
                    });
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        assertThatThrownBy(() -> client.proposeBudgeted(settings, List.of(), "Orders", Map.of(), delta -> {}))
                .isInstanceOfSatisfying(TapstateException.class, ex -> {
                    assertThat(ex.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED);
                    assertThat(ex.args()).isEmpty();
                    assertThat(ex.getCause()).isInstanceOf(java.io.IOException.class);
                    assertThat(ex.getMessage()).doesNotContain("127.0.0.1", "test-secret");
                });
    }

    @Test void outputModelGuidanceGuardsAnUnmatchedNestedObject() throws Exception {
        var captured = new AtomicReference<Map<String, Object>>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            captured.set((Map<String, Object>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] response = (chunk(Map.of("content", "Keep customer name and phone."), "stop")
                    + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var out = exchange.getResponseBody()) { out.write(response); }
        });
        server.start();
        try {
            var client = new OpenAiCompatibleClient(base -> URI.create(base + "/chat/completions"),
                    Duration.ofSeconds(5), null, 0, ManagedAiProvider.DEFAULT_REASONING_EFFORT,
                    ManagedAiProvider.DEFAULT_MAX_COMPLETION_TOKENS,
                    ignored -> new AssistantRequestBudget.Capacity(60000, 8192, 2048, 524288));
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            client.proposeBudgeted(settings, List.of(), "Keep only customer name and phone.",
                    Map.of("proposalEnabled", true), ignored -> { });
            var messages = (List<Map<String, Object>>) captured.get().get("messages");
            assertThat((String) messages.getFirst().get("content"))
                    .contains("has(after.customer) && after.customer != null ? {'name': after.customer.name, 'phone': after.customer.phone} : dyn(null)");
        } finally { server.stop(0); }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, 1, 2})
    void optionalCatalogWireOverflowRequiresSelectionWithoutDispatch(int scenario) throws Exception {
        String fields = scenario == 0 ? "\u4e2d".repeat(30000) : "x".repeat(scenario == 1 ? 25000 : 48000);
        String latest = scenario == 1 ? "Design orders " + "x".repeat(23000) : "Design orders";
        var context = Map.<String, Object>of("proposalEnabled", true, "inputSelectionPending", true,
                "sources", List.of(Map.of("sourceId", "src", "tables",
                        List.of(Map.of("name", "orders", "fields", fields)))));
        assertThat(JsonWriter.write(context).length()).isLessThan(120000);
        var dispatched = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            dispatched.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            byte[] reply = (chunk(Map.of("content", "Choose a table."), "stop") + "data: [DONE]\n\n")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, reply.length);
            try (var out = exchange.getResponseBody()) { out.write(reply); }
        });
        server.start();
        try {
            var client = new OpenAiCompatibleClient(URI::create, Duration.ofSeconds(5), null, 0,
                    ManagedAiProvider.DEFAULT_REASONING_EFFORT, ManagedAiProvider.DEFAULT_MAX_COMPLETION_TOKENS,
                    ignored -> new AssistantRequestBudget.Capacity(60000, 8192, 2048, 524288));
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            assertThat(client.reducedContext(settings, latest, context).orElseThrow())
                    .as("wire overflow scenario %s", scenario)
                    .containsEntry("scopeSelectionRequired", true)
                    .containsEntry("proposalEnabled", false);
            var mandatory = new LinkedHashMap<>(context);
            mandatory.put("references", List.of(Map.of("sourceId", "src", "table", "orders")));
            assertThatThrownBy(() -> client.reducedContext(settings, latest, mandatory))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
            assertThat(dispatched).hasValue(0);
            assertThat(context).doesNotContainKey("scopeSelectionRequired");
        } finally { server.stop(0); }
    }

    @Test void streamsToolExplanationBeforeTheCandidateCompletes() throws Exception {
        CountDownLatch visibleText = new CountDownLatch(1);
        CountDownLatch releaseCandidate = new CountDownLatch(1);
        StringBuffer text = new StringBuffer();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, 0);
            try (var output = exchange.getResponseBody()) {
                output.write(chunk(Map.of("content", "Inspecting selected schema."), null).getBytes(StandardCharsets.UTF_8));
                String prefix = "{\"explanation\":\"First paragraph.\\nSecond ";
                output.write(chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of(
                        "name", "propose_pipeline", "arguments", prefix)))), null).getBytes(StandardCharsets.UTF_8));
                output.flush();
                try { releaseCandidate.await(5, TimeUnit.SECONDS); }
                catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
                String suffix = "paragraph.\",\"candidateWizard\":{\"root\":{\"table\":\"orders\"}}}";
                output.write((chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of(
                        "arguments", suffix)))), "tool_calls") + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8));
            }
        });
        server.start();
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var settings = new AiProviderSettings("openai-compatible", "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            var result = executor.submit(() -> localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "Add a filter")), Map.of(), delta -> {
                        text.append(delta);
                        if (text.toString().contains("First paragraph.\nSecond ")) visibleText.countDown();
                    }));
            try {
                assertThat(visibleText.await(1, TimeUnit.SECONDS))
                        .as("tool explanation must be visible while the provider still holds the candidate open").isTrue();
                assertThat(result.isDone()).isFalse();
            } finally { releaseCandidate.countDown(); }
            assertThat(result.get(5, TimeUnit.SECONDS)).hasValueSatisfying(candidate -> assertThat(candidate).containsKey("root"));
            assertThat(text.toString()).isEqualTo("Inspecting selected schema.\n\nFirst paragraph.\nSecond paragraph.");
        } finally {
            releaseCandidate.countDown();
            server.stop(0);
        }
    }

    @Test void managedStreamCarriesConversationAndToolArgumentsWithoutUsingAWorkspaceKey() throws Exception {
        var requests = new ArrayList<Map<?, ?>>();
        var auth = new ArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            auth.add(exchange.getRequestHeaders().getFirst("Authorization"));
            requests.add((Map<?, ?>) JsonReader.parse(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            String arguments = JsonWriter.write(Map.of("explanation", "Map the order fields.",
                    "candidateWizard", Map.of("root", Map.of("table", "orders"))));
            String result = switch (requests.size()) {
                case 1 -> chunk(Map.of("content", "Orders."), "stop") + "data: [DONE]\n\n";
                case 2 -> chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function",
                        Map.of("name", "propose_pipeline", "arguments", arguments)))), "tool_calls")
                        + "data: " + JsonWriter.write(Map.of("choices", List.of(), "usage",
                                Map.of("prompt_tokens", 80, "completion_tokens", 12))) + "\n\n"
                        + "data: [DONE]\n\n";
                default -> chunk(Map.of("content", "Partial"), null)
                        + "data: {\"error\":{\"type\":\"upstream_error\"}}\n\n";
            };
            var bytes = result.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var out = exchange.getResponseBody()) { out.write(bytes); }
        });
        server.start();
        try {
            var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            var client = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(5),
                    (request, uri, bytes) -> request.header("Authorization", "signed-test"), 3);
            var settings = new AiProviderSettings("bedrock-managed", endpoint.toString(), "global.moonshotai.kimi-k3", null);
            var first = Map.of("role", "user", "content", "Which table did I select?");
            var text = new StringBuilder();
            assertThat(client.propose(settings, List.of(first), Map.of("proposalEnabled", false), text::append)).isEmpty();
            assertThat(text).hasToString("Orders.");
            var history = Map.of("role", "assistant", "content", text.toString());
            var second = Map.of("role", "user", "content", "Add a mapping to the selected table");
            text.setLength(0);
            assertThat(client.propose(settings, List.of(first, history, second), Map.of(), text::append))
                    .hasValueSatisfying(value -> assertThat(value.get("root")).isEqualTo(Map.of("table", "orders")));
            assertThat(text).hasToString("Map the order fields.");
            assertThat(requests.get(1).get("messages").toString()).contains("Orders.", "Add a mapping");
            assertThat(new java.util.LinkedHashMap<Object, Object>(requests.get(1)))
                    .containsEntry("reasoning_effort", "medium")
                    .containsEntry("max_completion_tokens", 12288L);
            assertThat(requests.get(1).get("tools")).isNotNull();

            assertThatThrownBy(() -> client.propose(settings, List.of(second), Map.of(), ignored -> { }))
                    .isInstanceOf(TapstateException.class);
            assertThat(auth).containsExactly("signed-test", "signed-test", "signed-test");
            assertThatThrownBy(() -> client.propose(settings, List.of(second), Map.of(), ignored -> { }))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_RATE_LIMITED));
            assertThat(requests).hasSize(3);
        } finally { server.stop(0); }
    }

    @Test void managedRetriesOnlyOneTransientHttpFailureAndKeepsAllAttemptsStreaming() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        var observedBodies = new java.util.concurrent.ConcurrentLinkedQueue<Map<?, ?>>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            observedBodies.add((Map<?, ?>) JsonReader.parse(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            int attempt = requests.incrementAndGet();
            if (attempt != 2) {
                exchange.sendResponseHeaders(attempt == 1 ? 503 : 429, -1);
                exchange.close();
                return;
            }
            var response = (chunk(Map.of("content", "Recovered."), "stop") + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            var client = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(5), (request, uri, body) -> {}, 10);
            var settings = new AiProviderSettings("bedrock-managed", endpoint.toString(), "test-kimi", null);
            var text = new StringBuilder();
            assertThat(client.propose(settings, List.of(), Map.of("proposalEnabled", false), text::append)).isEmpty();
            assertThat(text).hasToString("Recovered.");
            Map<String, Object> context = Map.of("proposalEnabled", false);
            java.util.function.Consumer<String> discard = ignored -> {};
            assertThatThrownBy(() -> client.propose(settings, List.of(), context, discard))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_RATE_LIMITED));
            assertThat(requests).hasValue(4);
            assertThat(observedBodies.stream().map(body -> Boolean.TRUE.equals(body.get("stream"))).toList()).containsOnly(true);
        } finally {
            server.stop(0);
        }
    }

    @Test void managedLogsEachModelAttemptAndDoesNotCarryUsageAcrossRetries() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            String transientError = "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":17,\"completion_tokens\":3}}\n\n"
                    + "data: {\"error\":{\"type\":\"upstream_error\"}}\n\n";
            String success = chunk(Map.of("content", "Recovered."), "stop") + "data: [DONE]\n\n";
            byte[] response = (requests.incrementAndGet() == 1 ? transientError : success)
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        String model = "test-kimi-attempt-telemetry";
        var attempts = new java.util.concurrent.CopyOnWriteArrayList<List<Object>>();
        Logger logger = Logger.getLogger(OpenAiCompatibleClient.class.getName());
        var handler = new java.util.logging.Handler() {
            @Override public void publish(LogRecord record) {
                Object[] values = record.getParameters();
                if (record.getMessage().startsWith("Managed AI model=") && values != null && model.equals(values[0])) {
                    attempts.add(List.of(values[1], values[3], values[4], values[5], values[6]));
                }
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
        logger.addHandler(handler);
        server.start();
        try {
            var endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
            var provider = new OpenAiCompatibleClient(ignored -> endpoint, Duration.ofSeconds(5),
                    (request, uri, body) -> { }, 5);
            var settings = new AiProviderSettings("bedrock-managed", endpoint.toString(), model, null);
            var text = new StringBuilder();
            assertThat(provider.propose(settings, List.of(), Map.of("proposalEnabled", false), text::append)).isEmpty();
            assertThat(text).hasToString("Recovered.");
            assertThat(requests).hasValue(2);
            assertThat(attempts).containsExactly(List.of("upstream-error", 17L, 3L, 1, 200),
                    List.of("stream-completed", -1L, -1L, 2, 200));
        } finally {
            logger.removeHandler(handler);
            server.stop(0);
        }
    }

    @Test void managedRefusesIncompleteResponsesAndRejectsOversizedRequestsBeforeSigning() throws Exception {
        String limited = chunk(Map.of("content", "Partial"), "length") + "data: [DONE]\n\n";
        withServer(200, limited, settings -> {
            AtomicInteger signed = new AtomicInteger();
            var client = new OpenAiCompatibleClient(URI::create, Duration.ofSeconds(5),
                    (request, uri, body) -> signed.incrementAndGet(), 5);
            Map<String, Object> context = Map.of("proposalEnabled", false);
            java.util.function.Consumer<String> discard = ignored -> {};
            assertThatThrownBy(() -> client.propose(settings, List.of(), context, discard))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_OUTPUT_LIMIT));
            var tooLong = List.of(Map.of("role", "user", "content", "\u4e2d".repeat(48 * 1024)));
            assertThatThrownBy(() -> client.propose(settings, tooLong, context, discard))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_MANAGED_PROVIDER_INPUT_LIMIT));
            assertThat(signed).hasValue(1);
        });
    }

    @Test void managedReportsBedrockAuthorizationFailuresAndReleasesAdmissionWhenSigningFails() throws Exception {
        withServer(403, "AWS rejected the request", settings -> {
            AtomicInteger signed = new AtomicInteger();
            var client = new OpenAiCompatibleClient(URI::create, Duration.ofSeconds(5), (request, uri, body) -> {
                if (signed.incrementAndGet() <= 4) throw AiProviderService.error(ControlError.AI_PROVIDER_AUTH_FAILED);
            }, 5);
            Map<String, Object> context = Map.of("proposalEnabled", false);
            java.util.function.Consumer<String> discard = ignored -> {};
            for (int attempt = 1; attempt <= 5; attempt++) {
                assertThatThrownBy(() -> client.propose(settings, List.of(), context, discard))
                        .isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_MANAGED_PROVIDER_AUTH_FAILED));
            }
            assertThat(signed).hasValue(5);
        });
    }

    @Test void streamsOnlyTheTopLevelExplanationAndDecodesSplitEscapes() throws Exception {
        String arguments = "{\"candidateWizard\":{\"description\":\"not visible\",\"explanation\":\"nested decoy\"},"
                + "\"explanation\":\"Quote: \\\"field\\\"\\n\\uD83D\\uDE80 sk-test\"}";
        StringBuilder stream = new StringBuilder();
        for (int index = 0; index < arguments.length(); index++) {
            stream.append(chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of(
                    "name", "propose_pipeline", "arguments", arguments.substring(index, index + 1))))), null));
        }
        stream.append("data: [DONE]\n\n");
        withServer(200, stream.toString(), settings -> {
            StringBuilder text = new StringBuilder();
            assertThat(localClient().propose(settings, List.of(), Map.of(), text::append)).isPresent();
            assertThat(text.toString()).isEqualTo("Quote: \"field\"\n\uD83D\uDE80 [redacted]");
        });
    }

    @Test void returnsAPlainConversationWhenNoSchemaIsAvailable() throws Exception {
        String stream = chunk(Map.of("content", "Tell me which Source and table to choose."), null)
                + "data: " + JsonWriter.write(Map.of("usage", Map.of("total_tokens", 12))) + "\n\n"
                + "data: [DONE]\n\n";
        withServer(200, stream, settings -> {
            List<String> text = new ArrayList<>();
            Optional<Map<String, Object>> result = localClient().propose(settings, List.of(
                    Map.of("role", "user", "content", "How do I start?")),
                    Map.of("proposalEnabled", false, "sources", List.of()), text::add);

            assertThat(result).isEmpty();
            assertThat(String.join("", text)).isEqualTo("Tell me which Source and table to choose.");
        });
    }

    @Test void blankInputCanAskForClarificationInsteadOfForcingAProposal() throws Exception {
        var received = new java.util.concurrent.atomic.AtomicReference<Map<Object, Object>>();
        var server = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            received.set(new LinkedHashMap<>((Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8))));
            byte[] bytes = (chunk(Map.of("content", "Which input table should anchor the output?"), "stop")
                    + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var output = exchange.getResponseBody()) { output.write(bytes); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible", "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            List<String> text = new ArrayList<>();
            var result = localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline")),
                    Map.of("proposalEnabled", true, "inputSelectionPending", true), text::add);
            assertThat(result).isEmpty();
            assertThat(received.get()).containsKey("tools").doesNotContainKey("tool_choice");
            assertThat(String.join("", text)).contains("Which input table");
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Explain the pipeline. Do not propose or modify configuration.")),
                    Map.of("proposalEnabled", true), ignored -> { });
            assertThat(received.get()).as("explanation requests must not force a proposal").doesNotContainKey("tool_choice");
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline")),
                    Map.of("proposalEnabled", false, "scopeSelectionRequired", true), ignored -> { });
            assertThat(received.get()).doesNotContainKey("tools");
        } finally { server.stop(0); }
    }

    @Test void acceptsOnlyCompletedToolArgumentsAndKeepsTextSeparate() throws Exception {
        String arguments = JsonWriter.write(Map.of("explanation", "I will preserve the existing fields.", "candidateWizard", Map.of("root", Map.of("table", "orders"))));
        String stream = chunk(Map.of("content", "Inspecting selected schema."), null)
                + chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of("name", "propose_pipeline", "arguments", arguments.substring(0, 15))))), null)
                + chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of("arguments", arguments.substring(15))))), "tool_calls")
                + "data: [DONE]\n\n";
        withServer(200, stream, settings -> {
            List<String> text = new ArrayList<>();
            var candidate = localClient().propose(settings, List.of(Map.of("role", "user", "content", "Please propose")), Map.of(), text::add);
            assertThat(String.join("", text)).isEqualTo("Inspecting selected schema.\n\nI will preserve the existing fields.");
            assertThat(candidate).hasValueSatisfying(value -> assertThat(value).containsKey("root").doesNotContainKey("content"));
        });
    }
    @Test void acceptsCompleteToolCallsWhenTheProviderReportsStopOrOmitsFinishReason() throws Exception {
        String arguments = JsonWriter.write(Map.of("candidateWizard", Map.of("root", Map.of("table", "orders"))));
        for (String finishReason : java.util.Arrays.asList("stop", null)) {
            String stream = chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of(
                    "name", "propose_pipeline", "arguments", arguments)))), finishReason) + "data: [DONE]\n\n";
            withServer(200, stream, settings -> assertThat(localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                    .hasValueSatisfying(value -> assertThat(value).containsKey("root")));
        }
    }
    @Test void managedAcceptsACompleteToolCallWithoutFinishReason() throws Exception {
        String arguments = JsonWriter.write(Map.of("explanation", "Preserve the root.",
                "candidateWizard", Map.of("root", Map.of("table", "orders"))));
        String complete = chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function",
                Map.of("name", "propose_pipeline", "arguments", arguments)))), null);
        withServer(200, complete + "data: [DONE]\n\n", settings -> {
            var client = new OpenAiCompatibleClient(URI::create, Duration.ofSeconds(5),
                    (request, uri, body) -> { }, 5);
            var text = new StringBuilder();
            assertThat(client.propose(settings, List.of(), Map.of(), text::append))
                    .hasValueSatisfying(value -> assertThat(value).containsKey("root"));
            assertThat(text).hasToString("Preserve the root.");
        });
        withServer(200, complete, settings -> {
            var client = new OpenAiCompatibleClient(URI::create, Duration.ofSeconds(5),
                    (request, uri, body) -> { }, 5);
            assertThatThrownBy(() -> client.propose(settings, List.of(), Map.of(), ignored -> { }))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_INVALID_PROPOSAL));
        });
    }

    @Test void describesUnionAndMapRulesForBuilderProposals() throws Exception {
        String arguments = JsonWriter.write(Map.of("candidateWizard", Map.of("root", Map.of("transforms", List.of(
                Map.of("id", "copy-name", "name", "map", "type", "map", "enabled", true,
                        "config", Map.of("map", Map.of("fields", List.of(Map.of("id", "name-rule",
                                "outputField", "name", "ruleType", "rename", "value", "$Db")),
                                "passthroughUnlisted", true))))))));
        String stream = chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of(
                "name", "propose_pipeline", "arguments", arguments)))), "tool_calls") + "data: [DONE]\n\n";
        AtomicReference<Map<Object, Object>> submitted = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            submitted.set(new LinkedHashMap<>((Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8))));
            byte[] response = stream.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible", "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            String editRequest = "\u4fdd\u7559\u539f\u6709 Db \u5b57\u6bb5\uff0c\u5e76\u65b0\u589e name \u5b57\u6bb5\uff0c\u503c\u53d6\u81ea Db\uff1b\u5176\u4ed6\u914d\u7f6e\u4fdd\u6301\u4e0d\u53d8\u3002";
            var result = localClient().propose(settings, List.of(Map.of("role", "user",
                    "content", editRequest)),
                    Map.of("proposalEnabled", true, "currentWizard", Map.of()), ignored -> { });

            assertThat(result).isPresent();
            Map<?, ?> tool = (Map<?, ?>) ((List<?>) submitted.get().get("tools")).getFirst();
            Map<?, ?> function = (Map<?, ?>) tool.get("function");
            Map<?, ?> parameters = (Map<?, ?>) function.get("parameters");
            Map<?, ?> properties = (Map<?, ?>) parameters.get("properties");
            Map<?, ?> explanation = (Map<?, ?>) properties.get("explanation");
            String identifierGuidance = "Preserve the exact spelling of table names, field names and DSL identifiers when referring to them in prose.";
            assertThat(explanation.get("description")).asString()
                    .contains("language of the latest user request", "unless the user explicitly requests another reply language", identifierGuidance);
            Map<?, ?> candidateSchema = (Map<?, ?>) properties.get("candidateWizard");
            assertThat(candidateSchema).as("the provider must receive the Builder candidate contract").isNotNull();
            assertThat(candidateSchema.get("properties")).as("candidateWizard must declare its Builder fields").isNotNull();
            Map<?, ?> rootSchema = (Map<?, ?>) ((Map<?, ?>) candidateSchema.get("properties")).get("root");
            Map<?, ?> transformSchema = (Map<?, ?>) ((Map<?, ?>) rootSchema.get("properties")).get("transforms");
            Map<?, ?> transformItem = (Map<?, ?>) transformSchema.get("items");
            Map<?, ?> typeSchema = (Map<?, ?>) ((Map<?, ?>) transformItem.get("properties")).get("type");
            assertThat(((List<?>) typeSchema.get("enum")).toString()).contains("union");
            Map<?, ?> configSchema = (Map<?, ?>) ((Map<?, ?>) transformItem.get("properties")).get("config");
            Map<?, ?> unionSchema = (Map<?, ?>) ((Map<?, ?>) configSchema.get("properties")).get("union");
            assertThat(unionSchema).isNotNull();
            Map<?, ?> unionProperties = (Map<?, ?>) unionSchema.get("properties");
            Map<?, ?> inputsSchema = (Map<?, ?>) unionProperties.get("from");
            assertThat(inputsSchema.get("type")).isEqualTo("array");
            assertThat(((Map<?, ?>) inputsSchema.get("items")).get("type")).isEqualTo("string");
            assertThat(unionSchema.get("required")).isEqualTo(List.of("from"));
            Map<?, ?> mapSchema = (Map<?, ?>) ((Map<?, ?>) configSchema.get("properties")).get("map");
            Map<?, ?> mapProperties = (Map<?, ?>) mapSchema.get("properties");
            assertThat(((Map<?, ?>) mapProperties.get("softDelete")).get("type")).isEqualTo("string");
            assertThat(mapSchema.get("required")).isEqualTo(List.of("fields", "passthroughUnlisted"));
            Map<?, ?> fieldsSchema = (Map<?, ?>) mapProperties.get("fields");
            Map<?, ?> ruleSchema = (Map<?, ?>) ((Map<?, ?>) fieldsSchema.get("items")).get("properties");
            assertThat(((List<?>) ((Map<?, ?>) ruleSchema.get("ruleType")).get("enum")).toString())
                    .contains("delete", "rename", "compute", "literal");
            String systemPrompt = ((List<?>) submitted.get().get("messages")).stream()
                    .map(item -> (Map<?, ?>) item).filter(item -> "system".equals(item.get("role")))
                    .map(item -> (String) item.get("content")).findFirst().orElseThrow();
            assertThat(systemPrompt).contains("passthroughUnlisted", "ruleType", "$<sourceField>");
            assertThat(systemPrompt).contains("Preserve config.map.softDelete exactly when present",
                    "Use no leading or trailing whitespace for a new marker name",
                    "Remove the property to clear the soft-delete marker");
            assertThat(systemPrompt).contains("language of the latest user request",
                    "unless the user explicitly requests another reply language", identifierGuidance);
            assertThat(systemPrompt).contains("Bundled DSL semantics", "CEL boolean predicate",
                    "A rename consumes its source name", "ctx.emit(record)", "explicit alias map");
            assertThat(systemPrompt).contains("function process(record, ctx)", "record.after",
                    "top-level return", "deletes", "DDL", "Return the complete record", "ctx.emit(record)");
            Map<?, ?> jsSchema = (Map<?, ?>) ((Map<?, ?>) configSchema.get("properties")).get("js");
            Map<?, ?> scriptSchema = (Map<?, ?>) ((Map<?, ?>) jsSchema.get("properties")).get("script");
            assertThat((String) scriptSchema.get("description"))
                    .contains("function process(record, ctx)", "record.after", "new Date().toISOString()");
            assertThat(submitted.get()).containsKey("tool_choice");
        } finally { server.stop(0); }
    }
    @Test void keepsHowToQuestionsConversationalEvenWhenTheyMentionAnEdit() throws Exception {
        String stream = chunk(Map.of("content", "Use a map transform to add a field."), null) + "data: [DONE]\n\n";
        AtomicReference<Map<Object, Object>> submitted = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            submitted.set(new LinkedHashMap<>((Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8))));
            byte[] response = stream.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible", "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            String question = "\u5982\u4f55\u65b0\u589e name \u5b57\u6bb5\uff1f";
            var result = localClient().propose(settings, List.of(Map.of("role", "user", "content", question)),
                    Map.of("proposalEnabled", true, "currentWizard", Map.of()), ignored -> { });

            assertThat(result).isEmpty();
            assertThat(submitted.get()).containsKey("tools").doesNotContainKey("tool_choice");
        } finally { server.stop(0); }
    }
    @Test void keepsAnEmptyToolCandidatePresentForServerValidation() throws Exception {
        String stream = chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of(
                "name", "propose_pipeline", "arguments", "{\"candidateWizard\":{}}")))), "tool_calls")
                + "data: [DONE]\n\n";
        withServer(200, stream, settings -> assertThat(localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                .hasValueSatisfying(value -> assertThat(value).isEmpty()));
    }
    @Test void keyEchoAcrossTextChunksIsRedactedBeforeItLeavesTheAdapter() throws Exception {
        String arguments = JsonWriter.write(Map.of("candidateWizard", Map.of("root", Map.of("table", "orders"))));
        String stream = chunk(Map.of("content", "Do not echo sk-"), null) + chunk(Map.of("content", "test in the UI."), null)
                + chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of("name", "propose_pipeline", "arguments", arguments)))), "tool_calls") + "data: [DONE]\n\n";
        withServer(200, stream, settings -> {
            List<String> output = new ArrayList<>();
            localClient().propose(settings, List.of(), Map.of(), output::add);
            assertThat(String.join("", output)).doesNotContain("sk-test").contains("[redacted]");
        });
    }
    @Test void escapedCredentialsInDecodedCandidateValuesAndPropertyNamesAreRejected() throws Exception {
        String secret = "sk-quote\"-slash\\-secret";
        for (Map<String, Object> candidate : List.of(Map.<String, Object>of("nested", List.of(Map.of("value", "prefix-" + secret + "-suffix"))),
                Map.<String, Object>of("nested", List.of(Map.of("prefix-" + secret + "-suffix", "value"))))) {
            String arguments = JsonWriter.write(Map.of("candidateWizard", candidate));
            String stream = chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of("name", "propose_pipeline", "arguments", arguments)))), "tool_calls") + "data: [DONE]\n\n";
            withServer(200, stream, settings -> {
                var escapedSettings = new AiProviderSettings(settings.providerId(), settings.baseUrl(), settings.model(), secret);
                assertThatThrownBy(() -> localClient().propose(escapedSettings, List.of(), Map.of(), ignored -> { }))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_INVALID_PROPOSAL))
                        .hasMessageNotContaining(secret);
            });
        }
    }
    @Test void truncatedAndProviderErrorResponsesNeverReturnPartialCandidateOrSecret() throws Exception {
        for (String stream : List.of(chunk(Map.of("content", "Partial answer"), null),
                chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function", Map.of("name", "propose_pipeline", "arguments", "{\"candidateWizard\":")))), "length") + "data: [DONE]\n\n")) {
            withServer(200, stream, settings -> assertThatThrownBy(() -> localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                    .isInstanceOf(TapstateException.class).hasMessageNotContaining("sk-test"));
        }
        withServer(401, "sk-test leaked upstream diagnostic", settings -> assertThatThrownBy(() -> localClient().check(settings))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_AUTH_FAILED)).hasMessageNotContaining("sk-test"));
        withServer(403, "sk-test leaked upstream diagnostic", settings -> assertThatThrownBy(() -> localClient().check(settings))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_AUTH_FAILED)).hasMessageNotContaining("sk-test"));
        withServer(503, "provider outage diagnostic", settings -> assertThatThrownBy(() -> localClient().check(settings))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));
        withServer(500, "provider outage diagnostic", settings -> assertThatThrownBy(() -> localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                .isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));
    }

    @Test void connectionCheckRequiresToolSupportAndRejectsAnEmptyChoicesList() throws Exception {
        withServer(200, "{\"choices\":[{\"message\":{\"content\":\"OK\"}}]}", settings ->
                assertThatThrownBy(() -> localClient().check(settings)).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_REQUEST_REJECTED)));
        withServer(200, "{\"choices\":[]}", settings -> assertThatThrownBy(() -> localClient().check(settings))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));
        withServer(200, "not-json", settings -> assertThatThrownBy(() -> localClient().check(settings))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));
        withServer(200, "x".repeat(524_289), settings -> assertThatThrownBy(() -> localClient().check(settings))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));
    }

    @Test void interruptedCheckAndProposalRestoreTheInterruptFlagAndReturnCodedFailures() throws Exception {
        var settings = new AiProviderSettings("openai-compatible", "http://127.0.0.1:1", "test", "sk-test");
        try {
            Thread.currentThread().interrupt();
            assertThatThrownBy(() -> localClient().check(settings))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED));
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
        try {
            Thread.currentThread().interrupt();
            assertThatThrownBy(() -> localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED));
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test void invalidRequestUriFactoryIsReturnedAsACodedProposalFailure() throws Exception {
        withServer(200, "data: [DONE]\n\n", settings -> assertThatThrownBy(() ->
                new OpenAiCompatibleClient(baseUrl -> { throw new IllegalArgumentException("invalid uri"); })
                        .propose(settings, List.of(), Map.of(), ignored -> { }))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ControlError.AI_INVALID_PROPOSAL)));
    }

    @Test void retriesEmptyToolStreamsWithNonStreamingConversationAndProposalFallbacks() throws Exception {
        AtomicInteger streamRequests = new AtomicInteger();
        AtomicInteger fallbackRequests = new AtomicInteger();
        String arguments = JsonWriter.write(Map.of("candidateWizard", Map.of("root", Map.of("table", "orders"))));
        Map<String, Object> fallbackToolCall = Map.of("function", Map.of(
                "name", "propose_pipeline", "arguments", arguments));
        Map<String, Object> fallbackMessage = Map.of("content", "I added the requested filter.",
                "tool_calls", List.of(fallbackToolCall));
        List<String> fallbacks = List.of(
                JsonWriter.write(Map.of("choices", List.of(Map.of("message", Map.of("content", "Fallback answer."))))),
                JsonWriter.write(Map.of("choices", List.of(Map.of("message", fallbackMessage)))));
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            Map<?, ?> request = (Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            String body;
            if (Boolean.TRUE.equals(request.get("stream"))) {
                streamRequests.incrementAndGet();
                body = "data: " + JsonWriter.write(Map.of("error",
                        Map.of("code", "temporary", "type", "upstream_error"))) + "\n\n";
            } else {
                int fallback = fallbackRequests.getAndIncrement();
                body = fallbacks.get(fallback);
            }
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            List<String> conversationalText = new ArrayList<>();
            Optional<Map<String, Object>> conversation = localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "How do I start?")),
                    Map.of("proposalEnabled", false), conversationalText::add);
            assertThat(conversation).isEmpty();
            assertThat(String.join("", conversationalText)).isEqualTo("Fallback answer.");

            List<String> proposalText = new ArrayList<>();
            Optional<Map<String, Object>> proposal = localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "Add a filter for active orders")),
                    Map.of("proposalEnabled", true), proposalText::add);
            assertThat(String.join("", proposalText)).isEqualTo("I added the requested filter.");
            assertThat(proposal).hasValueSatisfying(value -> assertThat(value).containsEntry("root", Map.of("table", "orders")));
            assertThat(streamRequests).hasValue(4);
            assertThat(fallbackRequests).hasValue(2);
        } finally { server.stop(0); }
    }

    @Test void rejectsMalformedOrAmbiguousNonStreamingProposalFallbacks() throws Exception {
        Map<String, Object> proposedCall = Map.of("function", Map.of("name", "propose_pipeline", "arguments", "{}"));
        Map<String, Object> otherCall = Map.of("function", Map.of("name", "other_tool", "arguments", "{}"));
        String multipleCalls = JsonWriter.write(Map.of("choices", List.of(Map.of("message", Map.of(
                "content", "Try again.", "tool_calls", List.of(proposedCall, proposedCall))))));
        String wrongCall = JsonWriter.write(Map.of("choices", List.of(Map.of("message", Map.of(
                "content", "Try again.", "tool_calls", List.of(otherCall))))));
        for (String fallback : List.of(
                "{\"choices\":[]}",
                "{\"choices\":[{\"message\":{}}]}",
                multipleCalls,
                wrongCall)) {
            assertFallbackFailure(fallback);
        }
    }

    private static void assertFallbackFailure(String fallback) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            Map<?, ?> request = (Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            String response = Boolean.TRUE.equals(request.get("stream"))
                    ? "data: " + JsonWriter.write(Map.of("error", Map.of("code", "temporary", "type", "upstream_error"))) + "\n\n"
                    : fallback;
            byte[] body = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (var output = exchange.getResponseBody()) { output.write(body); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            Throwable failure = catchThrowable(() -> localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "Add a filter")),
                    Map.of("proposalEnabled", true), ignored -> { }));
            assertThat(failure).as("fallback response: %s", fallback)
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(ControlError.AI_INVALID_PROPOSAL));
        } finally { server.stop(0); }
    }

    @Test void rejectsUnsupportedToolIndexesAndOversizedStreamingBodies() throws Exception {
        String unsupportedIndex = chunk(Map.of("tool_calls", List.of(Map.of("index", 1,
                "function", Map.of("name", "propose_pipeline", "arguments", "{}")))), "tool_calls")
                + "data: [DONE]\n\n";
        withServer(200, unsupportedIndex, settings -> assertThatThrownBy(() ->
                localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));

        String largeDelta = "a".repeat(1_100_000);
        String oversized = chunk(Map.of("content", largeDelta), null)
                + chunk(Map.of("content", largeDelta), null) + "data: [DONE]\n\n";
        withServer(200, oversized, settings -> assertThatThrownBy(() ->
                localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));

        String oversizedUtf8Delta = "\u4e2d".repeat(720_000);
        String oversizedUtf8 = chunk(Map.of("content", oversizedUtf8Delta), null) + "data: [DONE]\n\n";
        withServer(200, oversizedUtf8, settings -> assertThatThrownBy(() ->
                localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED)));
    }
    @Test void malformedProviderStreamObjectsBecomeCodedProposalFailures() throws Exception {
        for (String malformed : List.of("null", "{\"choices\":[null]}", "{\"choices\":[{\"delta\":null}]")) {
            withServer(200, "data: " + malformed + "\n\ndata: [DONE]\n\n", settings ->
                    assertThatThrownBy(() -> localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_INVALID_PROPOSAL)));
        }
    }
    @Test void providerErrorFieldsCannotLeakTheCredentialIntoLogs() throws Exception {
        String payload = "data: " + JsonWriter.write(Map.of("error",
                Map.of("code", "sk-test", "type", "invalid_api_key"))) + "\n\n";
        Logger logger = Logger.getLogger(OpenAiCompatibleClient.class.getName());
        List<String> messages = new ArrayList<>();
        java.util.logging.Handler handler = new java.util.logging.Handler() {
            @Override public void publish(LogRecord record) {
                messages.add(record.getMessage());
                Object[] parameters = record.getParameters();
                if (parameters != null) for (Object parameter : parameters) messages.add(String.valueOf(parameter));
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
        logger.addHandler(handler);
        try {
            withServer(200, payload, settings -> assertThatThrownBy(() ->
                    localClient().propose(settings, List.of(), Map.of(), ignored -> { }))
                    .isInstanceOf(TapstateException.class).hasMessageNotContaining("sk-test"));
        } finally {
            logger.removeHandler(handler);
        }
        assertThat(messages).isNotEmpty();
        assertThat(String.join("\n", messages)).doesNotContain("sk-test");
    }

    @Test void boundsTheBodyOfTheNonStreamingFallbackResponse() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        CountDownLatch releaseBody = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            Map<?, ?> request = (Map<?, ?>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            requests.incrementAndGet();
            if (Boolean.TRUE.equals(request.get("stream"))) {
                byte[] body = ("data: " + JsonWriter.write(Map.of("error",
                        Map.of("code", "temporary", "type", "upstream_error"))) + "\n\n")
                        .getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                try (var output = exchange.getResponseBody()) { output.write(body); }
                return;
            }
            exchange.sendResponseHeaders(200, 0);
            try (var output = exchange.getResponseBody()) {
                try {
                    releaseBody.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            long started = System.nanoTime();
            assertThatThrownBy(() -> new OpenAiCompatibleClient(
                    baseUrl -> URI.create(baseUrl + "/chat/completions"), Duration.ofMillis(300))
                    .propose(settings, List.of(), Map.of(), ignored -> { }))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(ControlError.AI_PROVIDER_FAILED));
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(2));
            assertThat(requests).hasValue(3);
        } finally {
            releaseBody.countDown();
            server.stop(0);
        }
    }
    private static String chunk(Map<String, Object> delta, String reason) {
        Map<String, Object> choice = new java.util.LinkedHashMap<>(); choice.put("delta", delta);
        if (reason != null) choice.put("finish_reason", reason);
        return "data: " + JsonWriter.write(Map.of("choices", List.of(choice))) + "\n\n";
    }
    private static OpenAiCompatibleClient localClient() {
        return new OpenAiCompatibleClient(baseUrl -> URI.create(baseUrl + "/chat/completions"));
    }
    private static void withServer(int status, String body, java.util.function.Consumer<AiProviderSettings> action) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] response = body.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try { action.accept(new AiProviderSettings("openai-compatible", "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test")); }
        finally { server.stop(0); }
    }

    @SuppressWarnings("unchecked")
    @Test void proposalToolSchemaExposesOptionalDestinationOnFullLoadPolicyAndGuidance() throws Exception {
        var captured = new java.util.concurrent.atomic.AtomicReference<Map<String, Object>>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            captured.set((Map<String, Object>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] response = (chunk(Map.of("content", "Which full-load policy should I use?"), "stop")
                    + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Explain aggregate full-load policy")),
                    Map.of("proposalEnabled", true), ignored -> { });
            Map<String, Object> request = captured.get();
            List<Map<String, Object>> messages = (List<Map<String, Object>>) request.get("messages");
            assertThat(String.valueOf(messages.getFirst().get("content")))
                    .contains("destinationOnFullLoad", "never set destinationOnFullLoad to clear without the user's explicit choice");
            List<Map<String, Object>> tools = (List<Map<String, Object>>) request.get("tools");
            Map<String, Object> function = (Map<String, Object>) tools.getFirst().get("function");
            Map<String, Object> parameters = (Map<String, Object>) function.get("parameters");
            Map<String, Object> candidateWizard = (Map<String, Object>)
                    ((Map<String, Object>) parameters.get("properties")).get("candidateWizard");
            Map<String, Object> properties = (Map<String, Object>) candidateWizard.get("properties");
            assertThat(properties).containsKey("destinationOnFullLoad");
            assertThat((Map<String, Object>) properties.get("destinationOnFullLoad"))
                    .containsEntry("enum", List.of("append", "clear", "fail"));
            assertThat((List<String>) candidateWizard.get("required")).doesNotContain("destinationOnFullLoad");
        } finally {
            server.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    @Test void proposalToolSchemaExposesOptionalDestinationMatchFieldsAndCanonicalRelationPrimaryKey() throws Exception {
        var captured = new AtomicReference<Map<String, Object>>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            captured.set((Map<String, Object>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] response = (chunk(Map.of("content", "I can configure match fields."), "stop")
                    + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "Explain destinationMatchFields and child keys")),
                    Map.of("proposalEnabled", true), ignored -> { });
            Map<String, Object> request = captured.get();
            List<Map<String, Object>> messages = (List<Map<String, Object>>) request.get("messages");
            assertThat(String.valueOf(messages.getFirst().get("content")))
                    .contains("destinationMatchFields", "destinationMatchFieldsByTable",
                            "Unlike YAML DSL", "clears default match_fields only",
                            "setting destinationMatchFieldsByTable to an empty object",
                            "required on every relation", "non-empty for new sub_array and sub_doc",
                            "preserve existing relations' type, primaryKey, and arrayKey",
                            "empty array for flatten",
                            "Do not set legacy arrayKey for new relations");
            List<Map<String, Object>> tools = (List<Map<String, Object>>) request.get("tools");
            Map<String, Object> function = (Map<String, Object>) tools.getFirst().get("function");
            Map<String, Object> parameters = (Map<String, Object>) function.get("parameters");
            Map<String, Object> candidateWizard = (Map<String, Object>)
                    ((Map<String, Object>) parameters.get("properties")).get("candidateWizard");
            Map<String, Object> properties = (Map<String, Object>) candidateWizard.get("properties");
            assertThat((List<String>) candidateWizard.get("required"))
                    .doesNotContain("destinationMatchFields", "destinationMatchFieldsByTable",
                            "destinationCreateMatchIndex");
            Map<String, Object> matchFields = (Map<String, Object>) properties.get("destinationMatchFields");
            assertThat(matchFields).containsEntry("type", "array")
                    .containsEntry("items", Map.of("type", "string"));
            assertThat(String.valueOf(matchFields.get("description")))
                    .contains("upsert", "Omit to preserve", "clear default match_fields",
                            "destinationMatchFieldsByTable to an empty object");
            Map<String, Object> matchFieldsByTable = (Map<String, Object>) properties.get("destinationMatchFieldsByTable");
            assertThat(matchFieldsByTable).containsEntry("type", "object")
                    .containsEntry("additionalProperties", Map.of("type", "array", "items", Map.of("type", "string")));
            assertThat(String.valueOf(matchFieldsByTable.get("description")))
                    .contains("Omit to preserve", "empty object");
            Map<String, Object> createMatchIndex = (Map<String, Object>) properties.get("destinationCreateMatchIndex");
            assertThat(createMatchIndex).containsEntry("type", "boolean");
            assertThat(String.valueOf(createMatchIndex.get("description")))
                    .contains("default false", "Omit to preserve");

            Map<String, Object> relation = (Map<String, Object>)
                    ((Map<String, Object>) properties.get("relations")).get("items");
            for (int depth = 0; depth < 2; depth++) {
                Map<String, Object> relationProperties = (Map<String, Object>) relation.get("properties");
                assertThat((List<String>) relation.get("required"))
                        .contains("primaryKey")
                        .doesNotContain("arrayKey");
                Map<String, Object> relationType = (Map<String, Object>) relationProperties.get("type");
                assertThat((List<String>) relationType.get("enum"))
                        .containsExactly("flatten", "sub_array", "sub_doc", "sub_rollup");
                assertThat(String.valueOf(relationType.get("description")))
                        .contains("Preserve sub_rollup", "do not create new sub_rollup");
                Map<String, Object> primaryKey = (Map<String, Object>) relationProperties.get("primaryKey");
                assertThat(primaryKey).containsEntry("type", "array")
                        .containsEntry("items", Map.of("type", "string"));
                assertThat(String.valueOf(primaryKey.get("description")))
                        .contains("embed[].key", "Required on every relation", "new sub_array and sub_doc",
                                "Preserve existing relations' primaryKey", "flatten");
                Map<String, Object> arrayKey = (Map<String, Object>) relationProperties.get("arrayKey");
                assertThat(arrayKey).containsEntry("type", "array")
                        .containsEntry("items", Map.of("type", "string"));
                assertThat(String.valueOf(arrayKey.get("description")))
                        .containsIgnoringCase("deprecated")
                        .contains("preserve existing arrayKey on unchanged relations",
                                "set an empty array to clear it when primaryKey is set");
                relation = (Map<String, Object>)
                        ((Map<String, Object>) relationProperties.get("children")).get("items");
            }
        } finally {
            server.stop(0);
        }
    }

    @Test void chatCompletionsStreamsReasoningContentAndFallbackReasoningWithRedaction() throws Exception {
        String stream = chunk(Map.of("reasoning_content", "Check secret sk-te"), null)
                + chunk(Map.of("reasoning_content", "st before proposing."), null)
                + chunk(Map.of("content", "Done."), "stop")
                + "data: [DONE]\n\n";
        withServer(200, stream, settings -> {
            List<AiProviderClient.Reasoning> parts = new ArrayList<>();
            StringBuilder text = new StringBuilder();
            AiProviderClient.Output output = new AiProviderClient.Output() {
                @Override public void accept(String delta) { text.append(delta); }
                @Override public void reasoning(AiProviderClient.Reasoning part) { parts.add(part); }
            };
            assertThat(localClient().propose(settings, List.of(Map.of("role", "user", "content", "Explain")),
                    Map.of("proposalEnabled", false), output)).isEmpty();
            assertThat(parts).isNotEmpty();
            assertThat(parts.getFirst().phase()).isEqualTo(AiProviderClient.Reasoning.Phase.START);
            assertThat(parts.getLast().phase()).isEqualTo(AiProviderClient.Reasoning.Phase.END);
            String reasoning = parts.stream()
                    .filter(p -> p.phase() == AiProviderClient.Reasoning.Phase.DELTA)
                    .map(AiProviderClient.Reasoning::text)
                    .collect(java.util.stream.Collectors.joining());
            assertThat(reasoning).contains("[redacted]").doesNotContain("sk-test");
            assertThat(text).hasToString("Done.");
        });

        String fallbackStream = chunk(Map.of("reasoning", "Step one."), null)
                + chunk(Map.of("tool_calls", List.of(Map.of("index", 0, "function",
                        Map.of("name", "propose_pipeline", "arguments",
                                JsonWriter.write(Map.of("explanation", "Updated.",
                                        "candidateWizard", Map.of("root", Map.of("table", "orders")))))))), "tool_calls")
                + "data: [DONE]\n\n";
        withServer(200, fallbackStream, settings -> {
            List<String> order = new ArrayList<>();
            AiProviderClient.Output output = new AiProviderClient.Output() {
                @Override public void accept(String delta) { order.add("text:" + delta); }
                @Override public void reasoning(AiProviderClient.Reasoning part) {
                    order.add("reasoning:" + part.phase() + ":" + part.text());
                }
            };
            assertThat(localClient().propose(settings, List.of(Map.of("role", "user", "content", "Update orders")),
                    Map.of("proposalEnabled", true), output)).isPresent();
            assertThat(order).containsExactly(
                    "reasoning:START:",
                    "reasoning:DELTA:Step one.",
                    "reasoning:END:",
                    "text:Updated.");
        });
    }

    @Test void chatCompletionsAllowsLargeReasoningSseStreamOver512KiB() throws Exception {
        StringBuilder sse = new StringBuilder();
        String token = "a".repeat(20);
        for (int i = 0; i < 8000; i++) {
            sse.append(chunk(Map.of("reasoning_content", token), null));
        }
        sse.append(chunk(Map.of("content", "Finished."), "stop")).append("data: [DONE]\n\n");
        assertThat(sse.toString().getBytes(StandardCharsets.UTF_8)).hasSizeGreaterThan(524288);
        withServer(200, sse.toString(), settings -> {
            StringBuilder text = new StringBuilder();
            List<AiProviderClient.Reasoning> parts = new ArrayList<>();
            AiProviderClient.Output output = new AiProviderClient.Output() {
                @Override public void accept(String delta) { text.append(delta); }
                @Override public void reasoning(AiProviderClient.Reasoning part) { parts.add(part); }
            };
            assertThat(localClient().propose(settings, List.of(Map.of("role", "user", "content", "Analyze")),
                    Map.of("proposalEnabled", false), output)).isEmpty();
            assertThat(text).hasToString("Finished.");
            assertThat(parts.getFirst().phase()).isEqualTo(AiProviderClient.Reasoning.Phase.START);
            assertThat(parts.getLast().phase()).isEqualTo(AiProviderClient.Reasoning.Phase.END);
        });
    }

    @SuppressWarnings("unchecked")
    @Test void chineseEditPhrasesAndWorkingWizardOrNamedTableEnableToolChoice() throws Exception {
        var received = new AtomicReference<Map<String, Object>>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            received.set((Map<String, Object>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] bytes = (chunk(Map.of("content", "OK"), "stop") + "data: [DONE]\n\n")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var output = exchange.getResponseBody()) { output.write(bytes); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            String chineseTurn = "\u4e0d\u8981\u628a tables_priv \u653e\u5230 db \u4e0b\u9762\u4e86\uff0c"
                    + "\u6539\u6210\u76f4\u63a5\u628a password_history \u4f5c\u4e3a sub_array "
                    + "\u5d4c\u5957\u5230 user \u4e0b\u9762\uff0c\u628a processed_at \u6539\u6210 sync_time";
            Map<String, Object> sourcesInventory = Map.of(
                    "proposalEnabled", true,
                    "inputSelectionPending", true,
                    "sources", List.of(Map.of("sourceId", "mysql", "connector", "mysql",
                            "tables", List.of(Map.of("name", "user"), Map.of("name", "db"),
                                    Map.of("name", "password_history")))));
            localClient().propose(settings, List.of(Map.of("role", "user", "content", chineseTurn)),
                    sourcesInventory, ignored -> { });
            assertThat(received.get()).containsKey("tool_choice");

            Map<String, Object> withWorkingWizard = Map.of(
                    "proposalEnabled", true,
                    "inputSelectionPending", true,
                    "workingWizard", Map.of("root", Map.of("source", "mysql", "table", "user")));
            localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "\u628a processed_at \u6539\u6210 sync_time")),
                    withWorkingWizard, ignored -> { });
            assertThat(received.get()).containsKey("tool_choice");

            Map<String, Object> withLastDiagnostics = Map.of(
                    "proposalEnabled", true,
                    "inputSelectionPending", true,
                    "lastValidationDiagnostics", List.of(Map.of(
                            "code", "TS0250005",
                            "path", "relations[0].targetField",
                            "reasonId", "missing-target-field")));
            for (String fixPrompt : List.of(
                    "\u8bf7\u6839\u636e\u4ee5\u4e0a\u6821\u9a8c\u9519\u8bef\u4fee\u590d\u4e0a\u4e00\u4e2a\u65b9\u6848\uff0c\u5e76\u91cd\u65b0\u751f\u6210\u6709\u6548\u7684\u6d41\u6c34\u7ebf\u914d\u7f6e\u63d0\u6848\u3002",
                    "\u4fee\u590d\u8fd9\u4e2a\u9519\u8bef",
                    "Fix the validation error")) {
                localClient().propose(settings, List.of(Map.of("role", "user", "content", fixPrompt)),
                        withLastDiagnostics, ignored -> { });
                assertThat(received.get()).as("fix request with lastValidationDiagnostics must force tool_choice: %s", fixPrompt)
                        .containsKey("tool_choice");
            }
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline")),
                    withLastDiagnostics, ignored -> { });
            assertThat(received.get()).as("unrelated new request after prior diagnostics must not force tool_choice")
                    .doesNotContainKey("tool_choice");

            for (String question : List.of(
                    "Can you show the map transform?",
                    "How does the join work?",
                    "What are the output fields?")) {
                localClient().propose(settings, List.of(Map.of("role", "user", "content", question)),
                        Map.of("proposalEnabled", true, "inputSelectionPending", false), ignored -> { });
                assertThat(received.get()).as("question must not force tool_choice: %s", question)
                        .doesNotContainKey("tool_choice");
            }

            Map<String, Object> multiSourceOverlap = Map.of(
                    "proposalEnabled", true,
                    "inputSelectionPending", true,
                    "sources", List.of(
                            Map.of("sourceId", "mysql", "connector", "mysql",
                                    "tables", List.of(Map.of("name", "orders"), Map.of("name", "customers"))),
                            Map.of("sourceId", "pg", "connector", "postgres",
                                    "tables", List.of(Map.of("name", "orders")))));
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline from orders")),
                    multiSourceOverlap, ignored -> { });
            assertThat(received.get()).as("ambiguous table across sources must not force tool_choice")
                    .doesNotContainKey("tool_choice");
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline from mysql.orders")),
                    multiSourceOverlap, ignored -> { });
            assertThat(received.get()).as("source-qualified table must force tool_choice")
                    .containsKey("tool_choice");
            localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "Create a pipeline from orders or customers")),
                    Map.of("proposalEnabled", true, "inputSelectionPending", true,
                            "sources", List.of(Map.of("sourceId", "mysql", "connector", "mysql",
                                    "tables", List.of(Map.of("name", "orders"), Map.of("name", "customers"))))),
                    ignored -> { });
            assertThat(received.get()).as("alternative root tables must not force tool_choice")
                    .doesNotContainKey("tool_choice");

            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline")),
                    sourcesInventory, ignored -> { });
            assertThat(received.get()).as("vague blank-input prompt must still allow clarification")
                    .doesNotContainKey("tool_choice");

            Map<String, Object> ambiguousTableInventory = Map.of(
                    "proposalEnabled", true,
                    "inputSelectionPending", true,
                    "sources", List.of(Map.of("sourceId", "mysql", "connector", "mysql",
                            "tables", List.of(Map.of("name", "pipeline"), Map.of("name", "orders")))));
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Create a pipeline")),
                    ambiguousTableInventory, ignored -> { });
            assertThat(received.get()).as("incidental match against a table named pipeline must not bypass clarification")
                    .doesNotContainKey("tool_choice");

            for (String explicitPrompt : List.of(
                    "Create a pipeline from orders",
                    "Create a pipeline for the pipeline table",
                    "Create a pipeline from mysql.pipeline",
                    "\u628a pipeline \u8868\u540c\u6b65\u5230 atlas")) {
                localClient().propose(settings, List.of(Map.of("role", "user", "content", explicitPrompt)),
                        ambiguousTableInventory, ignored -> { });
                assertThat(received.get()).as("explicit table selection must enable tool_choice: %s", explicitPrompt)
                        .containsKey("tool_choice");
            }
        } finally {
            server.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    @Test void proposalToolSchemaIsCompactAndClarifiesRelationTargetFieldIdAndWriteMode() throws Exception {
        var captured = new AtomicReference<Map<String, Object>>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            captured.set((Map<String, Object>) JsonReader.parse(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
            byte[] response = (chunk(Map.of("content", "OK"), "stop") + "data: [DONE]\n\n")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Explain the schema")),
                    Map.of("proposalEnabled", true), ignored -> { });
            Map<String, Object> request = captured.get();
            List<Map<String, Object>> messages = (List<Map<String, Object>>) request.get("messages");
            String systemPrompt = String.valueOf(messages.getFirst().get("content"));
            assertThat(systemPrompt).contains("targetField", "workingWizard", "lastValidationDiagnostics");

            List<Map<String, Object>> tools = (List<Map<String, Object>>) request.get("tools");
            Map<String, Object> function = (Map<String, Object>) tools.getFirst().get("function");
            Map<String, Object> parameters = (Map<String, Object>) function.get("parameters");
            Map<String, Object> candidateWizard = (Map<String, Object>)
                    ((Map<String, Object>) parameters.get("properties")).get("candidateWizard");
            String wizardSchemaJson = JsonWriter.write(candidateWizard);
            assertThat(wizardSchemaJson.getBytes(StandardCharsets.UTF_8)).hasSizeLessThan(13 * 1024);
            assertThat(wizardSchemaJson).doesNotContain("JavaScript receives all events including deletes");

            Map<String, Object> properties = (Map<String, Object>) candidateWizard.get("properties");
            Map<String, Object> writeMode = (Map<String, Object>) properties.get("destinationWriteMode");
            assertThat((List<String>) writeMode.get("enum")).containsExactly("upsert", "append");

            Map<String, Object> relation = (Map<String, Object>)
                    ((Map<String, Object>) properties.get("relations")).get("items");
            assertThat((List<String>) relation.get("required")).contains("id", "targetField");
            Map<String, Object> relationProps = (Map<String, Object>) relation.get("properties");
            assertThat(String.valueOf(((Map<String, Object>) relationProps.get("targetField")).get("description")))
                    .contains("sub_array", "sub_doc", "flatten");
            assertThat(String.valueOf(((Map<String, Object>) relationProps.get("id")).get("description")))
                    .containsIgnoringCase("unique");
        } finally {
            server.stop(0);
        }
    }

    @Test void chunksOversizedReasoningDeltasHandlesLengthWithoutDoneAndStreamsNonStreamingReasoning() throws Exception {
        String hugeReasoning = "r".repeat(70_000);
        var mode = new AtomicReference<>("chunked");
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/chat/completions", exchange -> {
            byte[] response = switch (mode.get()) {
                case "chunked" -> (chunk(Map.of("reasoning_content", hugeReasoning), null)
                        + chunk(Map.of("content", "Done"), "stop") + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8);
                case "length-no-done" -> chunk(Map.of("content", "Truncated"), "length").getBytes(StandardCharsets.UTF_8);
                case "non-stream" -> {
                    String req = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    if (req.contains("\"stream\":true")) {
                        yield "data: {\"error\":{\"type\":\"upstream_error\"}}\n\n".getBytes(StandardCharsets.UTF_8);
                    }
                    yield JsonWriter.write(Map.of("choices", List.of(Map.of("message", Map.of(
                            "reasoning_content", "Fallback thought.",
                            "content", "Fallback answer."))))).getBytes(StandardCharsets.UTF_8);
                }
                default -> throw new AssertionError(mode.get());
            };
            exchange.sendResponseHeaders(200, response.length);
            try (var output = exchange.getResponseBody()) { output.write(response); }
        });
        server.start();
        try {
            var settings = new AiProviderSettings("openai-compatible",
                    "http://127.0.0.1:" + server.getAddress().getPort(), "test", "sk-test");
            List<AiProviderClient.Reasoning> parts = new ArrayList<>();
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Explain")),
                    Map.of("proposalEnabled", false), new AiProviderClient.Output() {
                        @Override public void accept(String delta) { }
                        @Override public void reasoning(AiProviderClient.Reasoning part) { parts.add(part); }
                    });
            List<AiProviderClient.Reasoning> deltas = parts.stream()
                    .filter(p -> p.phase() == AiProviderClient.Reasoning.Phase.DELTA).toList();
            assertThat(deltas.size()).isGreaterThan(1);
            assertThat(deltas).allSatisfy(p -> assertThat(p.text().length()).isLessThanOrEqualTo(65_536));
            assertThat(deltas.stream().map(AiProviderClient.Reasoning::text).reduce("", String::concat))
                    .isEqualTo(hugeReasoning);

            mode.set("length-no-done");
            assertThatThrownBy(() -> localClient().propose(settings,
                    List.of(Map.of("role", "user", "content", "Explain")),
                    Map.of("proposalEnabled", false), ignored -> { }))
                    .isInstanceOf(TapstateException.class)
                    .extracting(e -> ((TapstateException) e).code())
                    .isEqualTo(ControlError.AI_PROVIDER_OUTPUT_LIMIT);

            mode.set("non-stream");
            List<AiProviderClient.Reasoning> fallbackReasoning = new ArrayList<>();
            List<String> fallbackText = new ArrayList<>();
            localClient().propose(settings, List.of(Map.of("role", "user", "content", "Explain")),
                    Map.of("proposalEnabled", false), new AiProviderClient.Output() {
                        @Override public void accept(String delta) { fallbackText.add(delta); }
                        @Override public void reasoning(AiProviderClient.Reasoning part) { fallbackReasoning.add(part); }
                    });
            assertThat(fallbackReasoning.stream()
                    .filter(p -> p.phase() == AiProviderClient.Reasoning.Phase.DELTA)
                    .map(AiProviderClient.Reasoning::text).toList()).containsExactly("Fallback thought.");
            assertThat(String.join("", fallbackText)).isEqualTo("Fallback answer.");
        } finally {
            server.stop(0);
        }
    }
}
