package io.tapstate.control.core;

import com.sun.net.httpserver.HttpServer;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.IntFunction;

/** Local protocol fixture: its trusted capacity is injected only from test sources. */
public final class BuilderFixtureProvider implements AiProviderClient, AutoCloseable {
    public static final String KEY = "sk-builder-local-fixture-only";
    public static final String MODEL = "local-builder-fixture";
    private final HttpServer server;
    private final OpenAiCompatibleClient delegate;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger calls = new AtomicInteger();
    private volatile long window = 1_000_000;
    private final java.util.concurrent.atomic.AtomicReference<List<String>> answer = new java.util.concurrent.atomic.AtomicReference<>();

    public void modelWindow(long value) { window = value; }
    public void answerNext(String... deltas) { answer.set(List.of(deltas)); }

    private final AtomicInteger failure = new AtomicInteger();
    private final AtomicBoolean invalidInput = new AtomicBoolean();
    private final AtomicBoolean invalidJoin = new AtomicBoolean();
    private final AtomicBoolean appendEvents = new AtomicBoolean();
    public void appendEventsNext() { appendEvents.set(true); }
    private final AtomicBoolean deleteField = new AtomicBoolean();
    public void deleteFieldNext() { deleteField.set(true); }
    public void invalidJoinNext() { invalidJoin.set(true); }

    public void unknownTableNext() { invalidInput.set(true); }
    private final java.util.concurrent.atomic.AtomicReference<Gate> queued = new java.util.concurrent.atomic.AtomicReference<>();
    private volatile Gate last;
    private final java.util.concurrent.ExecutorService workers = java.util.concurrent.Executors.newFixedThreadPool(
            4, Thread.ofVirtual().name("builder-fixture-provider-", 0).factory());
    private record Gate(Duration deadline, java.util.concurrent.CountDownLatch entered,
                        java.util.concurrent.CountDownLatch released) { }
    private final List<String> requests = new CopyOnWriteArrayList<>();

    public BuilderFixtureProvider(IntFunction<Map<String, Object>> candidates) throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(workers);
        server.createContext("/v1/models", exchange -> {
            var bytes = JsonWriter.write(Map.of("data", List.of(Map.of("id", MODEL)))).getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, bytes.length);
            try (var output = exchange.getResponseBody()) { output.write(bytes); }
        });
        server.createContext("/v1/chat/completions", exchange -> {
            String raw = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            var request = (Map<?, ?>) JsonReader.parse(raw);
            requests.add(raw);
            String response;
            if (!Boolean.TRUE.equals(request.get("stream"))) {
                Object message = request.containsKey("tools")
                        ? Map.of("tool_calls", List.of(Map.of("function", Map.of("name", "connection_check", "arguments", "{\"ok\":true}"))))
                        : Map.of("content", "OK");
                response = JsonWriter.write(Map.of("choices", List.of(Map.of("message", message))));
            } else {
                int call = calls.getAndIncrement();
                Gate gate = queued.getAndSet(null);
                if (gate != null) {
                    gate.entered().countDown();
                    boolean released;
                    try { released = gate.released().await(gate.deadline().toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); released = false; }
                    finally { gate.released().countDown(); }
                    if (!released) {
                        reject(exchange, 503);
                        return;
                    }
                }
                int rejected = failure.getAndSet(0);
                if (rejected != 0) {
                    reject(exchange, rejected);
                    return;
                }
                var deltas = answer.getAndSet(null);
                if (deltas != null) {
                    var stream = new StringBuilder();
                    for (String delta : deltas) {
                        stream.append("data: ").append(JsonWriter.write(Map.of("choices",
                                List.of(Map.of("delta", Map.of("content", delta)))))).append("\n\n");
                    }
                    stream.append("data: ").append(JsonWriter.write(Map.of("choices",
                            List.of(Map.of("delta", Map.of(), "finish_reason", "stop"))))).append("\n\ndata: [DONE]\n\n");
                    response = stream.toString();
                } else {
                    var candidate = new java.util.LinkedHashMap<>(candidates.apply(call));
                    if (invalidInput.getAndSet(false)) {
                        var root = new java.util.LinkedHashMap<String, Object>();
                        ((Map<?, ?>)candidate.get("root")).forEach((key, value) -> root.put((String)key, value));
                        root.put("table", "not-in-the-discovered-schema");
                        candidate.put("root", root);
                    }
                    if (appendEvents.getAndSet(false)) {
                        candidate.put("root", Map.of("nodeId", "root", "source", "alternate", "table", "events",
                                "keys", List.of(), "primaryKey", "", "columns", List.of(), "transforms", List.of()));
                        candidate.put("relations", List.of());
                        candidate.put("transforms", List.of());
                        candidate.put("destinationWriteMode", "append");
                    }
                    if (deleteField.getAndSet(false)) {
                        var rule = Map.of("id", "remove", "outputField", "refresh_token", "ruleType", "delete");
                        var fields = Map.of("passthroughUnlisted", true, "fields", List.of(rule));
                        candidate.put("transforms", List.of(Map.of("id", "drop", "type", "map", "enabled", true,
                                "config", Map.of("map", fields))));
                    }
                    if (invalidJoin.getAndSet(false)) {
                        var relations = (List<?>) candidate.get("relations");
                        var customer = new java.util.LinkedHashMap<String, Object>();
                        ((Map<?, ?>)relations.getFirst()).forEach((key, value) -> customer.put((String) key, value));
                        customer.put("primaryKey", List.of("future_field"));
                        customer.put("conditions", List.of(Map.of("childKey", "future_field", "parentKey", "status")));
                        var updated = new java.util.ArrayList<Object>(relations);
                        updated.set(0, customer);
                        candidate.put("relations", updated);
                    }
                    String arguments = JsonWriter.write(Map.of("explanation", call == 0
                            ? "One document per order, with a customer object and an items array."
                            : "Keep only customer name and phone. Preserve every line item and the existing settings.",
                            "candidateWizard", candidate));
                    response = "data: " + JsonWriter.write(Map.of("choices", List.of(Map.of("delta", Map.of(
                            "tool_calls", List.of(Map.of("index", 0, "function", Map.of("name", "propose_pipeline", "arguments", arguments)))),
                            "finish_reason", "tool_calls")))) + "\n\ndata: [DONE]\n\n";
                }
            }
            var bytes = response.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", Boolean.TRUE.equals(request.get("stream"))
                    ? "text/event-stream" : "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            try (var output = exchange.getResponseBody()) { output.write(bytes); }
        });
        server.start();
        delegate = new OpenAiCompatibleClient(ignored -> URI.create(baseUrl()), Duration.ofSeconds(30), null, 0,
                "medium", 12288, ignored -> new AssistantRequestBudget.Capacity(window, 8192, 2048, 524288));
    }
    public String baseUrl() { return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1"; }
    public int calls() { return calls.get(); }
    public void reset() {
        if (queued.get() != null || last != null && last.released().getCount() != 0) {
            throw new IllegalStateException("release the held fixture request before reset");
        }
        window = 1_000_000;
        answer.set(null);
        invalidInput.set(false);
        invalidJoin.set(false);
        appendEvents.set(false);
        calls.set(0);
        failure.set(0);
        requests.clear();
    }
    public void holdNext() { holdNext(Duration.ofSeconds(20)); }
    public void holdNext(Duration deadline) {
        if (deadline.isZero() || deadline.isNegative() || deadline.compareTo(Duration.ofSeconds(20)) > 0) {
            throw new IllegalArgumentException("fixture holds must be positive and at most twenty seconds");
        }
        if (last != null && last.released().getCount() != 0) throw new IllegalStateException("a fixture request is already held");
        Gate next = new Gate(deadline, new java.util.concurrent.CountDownLatch(1), new java.util.concurrent.CountDownLatch(1));
        if (!queued.compareAndSet(null, next)) throw new IllegalStateException("a fixture hold is already pending");
        last = next;
    }
    public boolean awaitEntered(Duration timeout) throws InterruptedException {
        if (last == null) throw new IllegalStateException("holdNext must precede awaitEntered");
        if (timeout.isNegative() || timeout.compareTo(Duration.ofSeconds(20)) > 0) {
            throw new IllegalArgumentException("fixture entry waits must be bounded by twenty seconds");
        }
        return last.entered().await(timeout.toNanos(), java.util.concurrent.TimeUnit.NANOSECONDS);
    }
    public void release() { if (last != null) last.released().countDown(); }
    public void failNext() { failNext(503); }
    public void failNext(int status) {
        if (!List.of(400, 401, 403, 429, 500, 503).contains(status)) throw new IllegalArgumentException("unsupported fixture failure status");
        if (!failure.compareAndSet(0, status)) throw new IllegalStateException("a fixture failure is already pending");
    }
    private static void reject(com.sun.net.httpserver.HttpExchange exchange, int status) throws IOException {
        byte[] bytes = JsonWriter.write(Map.of("error", Map.of("type", "fixture_failure"))).getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (var output = exchange.getResponseBody()) { output.write(bytes); }
    }
    public List<String> requests() { return List.copyOf(requests); }
    @Override public void check(AiProviderSettings settings) { delegate.check(settings); }
    @Override public List<String> models(AiProviderSettings settings) { return delegate.models(settings); }
    @Override public Optional<Map<String, Object>> propose(AiProviderSettings settings,
            List<Map<String, String>> messages, Map<String, Object> context, Consumer<String> output) {
        return delegate.propose(settings, messages, context, output);
    }
    @Override public Optional<Map<String, Object>> reducedContext(AiProviderSettings settings,
            String text, Map<String, Object> context) {
        return delegate.reducedContext(settings, text, context);
    }
    @Override public Optional<Map<String, Object>> proposeBudgeted(AiProviderSettings settings,
            List<List<Map<String, String>>> history, String latest, Map<String, Object> context, Output output) {
        return delegate.proposeBudgeted(settings, history, latest, context, output);
    }
    @Override public boolean proposalRequestFits(AiProviderSettings settings,
            List<Map<String, String>> messages, Map<String, Object> context) {
        return delegate.proposalRequestFits(settings, messages, context);
    }
    @Override public void close() {
        if (closed.compareAndSet(false, true)) {
            release();
            server.stop(0);
            workers.shutdownNow();
        }
    }
}
