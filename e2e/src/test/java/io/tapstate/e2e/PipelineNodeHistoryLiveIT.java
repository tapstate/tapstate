package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** A shipped OP serves retained logical node facts through the authenticated node-history route. */
class PipelineNodeHistoryLiveIT {

    private static final String PIPELINE = "node_history_smoke";
    private static final String SOURCE = "node_history_source";
    private static final String TARGET = "node_history_target";
    private static final String TABLE = "orders";
    private static final String SINK_NODE = "serve.output";
    private static final Duration LOAD = Duration.ofSeconds(130);
    private static final Duration CONNECTOR_WAIT = Duration.ofSeconds(90);
    private static final Duration HISTORY_WAIT = Duration.ofSeconds(75);
    private static final Duration UPDATE_INTERVAL = Duration.ofMillis(250);
    /** Diagnostic output for the scenario's isolated OP responses. */
    private static final String EVIDENCE_PROPERTY = "tapstate.e2e.node-history-evidence";

    @BeforeAll
    static void requireDockerAndTheRealConnector() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
    }

    @Test
    void readsTwoTransformNodesAcrossCompletedMinuteWindows() throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String sourceDatabase = "node_history_source_" + suffix;
        String targetDatabase = "node_history_target_" + suffix;
        String sourceUri = SharedMongo.replicaSetUrl(sourceDatabase);
        String targetUri = SharedMongo.replicaSetUrl(targetDatabase);
        EndpointAddress sourceAddress = EndpointAddress.uri(sourceUri);
        EndpointAddress targetAddress = EndpointAddress.uri(targetUri);

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                MongoClient source = MongoClients.create(sourceUri);
                MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = Tiers.REAL_PROCESS.launch(storage);
                HttpClient http = HttpClient.newHttpClient()) {
            mongo.seed(sourceAddress, TABLE, List.of(Map.of("id", 1L, "customer", "seeded")));
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            Map<String, String> workspace = resources(sourceUri, targetUri);
            control.apply(Map.of("node_history_source.tap.yml", workspace.get("node_history_source.tap.yml"),
                    "node_history_target.tap.yml", workspace.get("node_history_target.tap.yml")));
            control.discoverSchema(SOURCE, "mongodb", Map.of("uri", sourceUri, "database", sourceDatabase, "preImage", true));
            control.apply(workspace);
            control.lifecycle(PIPELINE, LifecycleVerb.START);

            Await.until("the two-map pipeline to become running", CONNECTOR_WAIT,
                    () -> control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent(),
                    () -> "state=" + control.state(PIPELINE) + ", logs=" + control.logs(PIPELINE));
            Await.until("the initial row to reach the target", CONNECTOR_WAIT,
                    () -> mongo.fetch(targetAddress, TABLE, Map.of("id", 1L)).isPresent(),
                    () -> "target=" + mongo.documents(targetAddress, TABLE));

            Instant measurementStart = Instant.now();
            var orders = source.getDatabase(sourceDatabase).getCollection(TABLE);
            long started = System.nanoTime();
            long sequence = 0;
            String lastValue = "seeded";
            // Pace the source independently of sink progress, without catch-up bursts after a slow write.
            try (var producer = Executors.newSingleThreadScheduledExecutor()) {
                while (System.nanoTime() - started < LOAD.toNanos()) {
                    String value = "event-" + sequence;
                    long delay = sequence++ == 0 ? 0 : UPDATE_INTERVAL.toMillis();
                    var next = producer.schedule(() -> {
                        if (System.nanoTime() - started >= LOAD.toNanos()) return false;
                        assertThat(orders.updateOne(Filters.eq("id", 1L), Updates.set("customer", value))
                                .getMatchedCount()).isOne();
                        return true;
                    }, delay, TimeUnit.MILLISECONDS);
                    if (!next.get(CONNECTOR_WAIT.toMillis(), TimeUnit.MILLISECONDS)) break;
                    lastValue = value;
                }
            }
            assertThat(lastValue).startsWith("event-");

            String expectedLastValue = lastValue;
            Await.until("the final source update to reach the target", CONNECTOR_WAIT,
                    () -> mongo.fetch(targetAddress, TABLE, Map.of("id", 1L))
                            .map(row -> expectedLastValue.equals(row.get("stage_two"))).orElse(false),
                    () -> "expected=" + expectedLastValue + ", target=" + mongo.fetch(targetAddress, TABLE,
                            Map.of("id", 1L)));

            String readToken = control.mintToken("read");
            String path = historyPath(measurementStart.minusSeconds(120), Instant.now());
            var anonymous = http.send(HttpRequest.newBuilder(server.baseUrl().resolve(path)).GET().build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            assertThat(anonymous.statusCode()).as("node-history remains behind authentication").isEqualTo(401);

            Path evidence = evidencePath();
            var response = Await.answered("two completed node-history minute windows from the read-scoped API",
                    HISTORY_WAIT, () -> {
                        try {
                            String currentPath = historyPath(measurementStart.minusSeconds(120), Instant.now());
                            var current = http.send(HttpRequest.newBuilder(server.baseUrl().resolve(currentPath))
                                    .header("Authorization", "Bearer " + readToken).GET().build(),
                                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                            if (current.statusCode() != 200) return Optional.empty();
                            Map<?, ?> view = (Map<?, ?>) JsonReader.parse(current.body());
                            if (evidence != null) {
                                assertThat(current.body()).isNotBlank().doesNotContain(readToken);
                                Files.writeString(evidence, current.body() + System.lineSeparator(), StandardCharsets.UTF_8);
                            }
                            if (!hasTwoTransformWindows(view) || !hasSourceAndSinkSamples(view)) {
                                return Optional.empty();
                            }
                            return Optional.of(view);
                        } catch (java.io.IOException failure) {
                            throw new java.io.UncheckedIOException(failure);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError("interrupted while reading node history", interrupted);
                        }
                    });

            assertThat(response.get("status")).isEqualTo("AVAILABLE");
            assertThat(response.get("resolution")).isEqualTo("PT1M");
            assertThat(response.get("selectedExecution")).as("the read selects an observed execution").isNotNull();
            assertThat(executionContainsTwoMaps(response)).isTrue();
            assertThat(twoTransformWindowStarts(response)).hasSizeGreaterThanOrEqualTo(2);
            assertThat(targetValue(mongo, targetAddress)).isEqualTo(expectedLastValue);
            assertDetailedNodeFacts(response);
        }
    }

    private static Map<String, String> resources(String sourceUri, String targetUri) {
        String sourceYaml = """
                version: tapstate/v1
                kind: source
                id: node_history_source
                connector: mongodb
                config: { uri: "%s", preImage: true }
                mode: cdc
                tables: [ orders ]
                """.formatted(sourceUri);
        String targetYaml = """
                version: tapstate/v1
                kind: source
                id: node_history_target
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(targetUri);
        String pipelineYaml = """
                version: tapstate/v1
                kind: pipeline
                id: node_history_smoke
                source: { id: node_history_source, nodeConfig: { preImage: true } }
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: first_map, from: [orders], type: map, fields: { stage_one: "=after.customer" } }
                  - { id: second_map, from: [first_map], type: map, fields: { stage_two: "=after.stage_one" } }
                serve:
                  from: second_map
                  sync: [ { id: output, source: node_history_target, write_mode: upsert, on_full_load: clear } ]
                """;
        return Map.of("node_history_source.tap.yml", sourceYaml,
                "node_history_target.tap.yml", targetYaml,
                "node_history_pipeline.tap.yml", pipelineYaml);
    }

    private static boolean hasTwoTransformWindows(Map<?, ?> view) {
        return "AVAILABLE".equals(view.get("status"))
                && hasTwoWindowsForNode(view, "first_map")
                && hasTwoWindowsForNode(view, "second_map")
                && executionContainsTwoMaps(view)
                && List.of("first_map", "second_map").stream()
                        .allMatch(node -> hasSuccessfulProcessingPoint(view, node));
    }

    private static boolean executionContainsTwoMaps(Map<?, ?> view) {
        Object executions = view.get("executions");
        if (!(executions instanceof List<?> graphs)) return false;
        return graphs.stream().filter(Map.class::isInstance).map(Map.class::cast)
                .anyMatch(graph -> graphNodesContainMaps(graph.get("nodes")));
    }

    private static boolean graphNodesContainMaps(Object nodes) {
        if (!(nodes instanceof List<?> values)) return false;
        Map<String, String> kinds = new java.util.HashMap<>();
        for (Object value : values) {
            if (value instanceof Map<?, ?> node && node.get("id") instanceof String id
                    && node.get("kind") instanceof String kind) kinds.put(id, kind);
        }
        return "TRANSFORM".equals(kinds.get("first_map")) && "TRANSFORM".equals(kinds.get("second_map"));
    }

    private static boolean hasSuccessfulProcessingPoint(Map<?, ?> view, String nodeId) {
        Object points = view.get("points");
        if (!(points instanceof List<?> values)) return false;
        return values.stream().filter(Map.class::isInstance).map(Map.class::cast)
                .filter(point -> nodeId.equals(point.get("node")))
                .anyMatch(point -> {
                    Object counts = point.get("counts");
                    if (!(counts instanceof Map<?, ?> row) || !(row.get("successfulInputs") instanceof Number count)
                            || count.longValue() <= 0) return false;
                    Object timings = point.get("timings");
                    if (!(timings instanceof List<?> series)) return false;
                    return series.stream().filter(Map.class::isInstance).map(Map.class::cast)
                            .anyMatch(timing -> "PROCESSING".equals(timing.get("metric"))
                                    && "EVENT".equals(timing.get("unit"))
                                    && "SUCCESS".equals(timing.get("outcome"))
                                    && timing.get("count") instanceof Number samples
                                    && samples.longValue() > 0
                                    && timing.get("sumNanos") instanceof Number elapsed
                                    && elapsed.longValue() > 0);
                });
    }

    private static boolean hasSourceAndSinkSamples(Map<?, ?> view) {
        var points = maps(view.get("points"));
        return points.stream().anyMatch(point -> ("source:" + SOURCE).equals(point.get("node"))
                        && number(map(point.get("counts")).get("outputRecords")) > 0)
                && points.stream().anyMatch(point -> SINK_NODE.equals(point.get("node"))
                        && number(map(point.get("counts")).get("confirmedRecords")) > 0);
    }

    private static void assertDetailedNodeFacts(Map<?, ?> view) {
        assertThat(view.get("status")).isEqualTo("AVAILABLE");
        assertThat(view.get("resolution")).isEqualTo("PT1M");

        Map<?, ?> graph = selectedGraph(view);
        assertThat(graphNodesContainPipelineNodes(graph.get("nodes"))).isTrue();
        assertThat(graphEdgesContainPipelinePath(graph.get("edges"))).isTrue();

        List<Map<?, ?>> points = maps(view.get("points"));
        List<Map<?, ?>> sourcePoints = points.stream()
                .filter(point -> ("source:" + SOURCE).equals(point.get("node"))).toList();
        assertThat(sourcePoints).as("source node minute rows").isNotEmpty();
        assertThat(sourcePoints).anySatisfy(point -> {
            Map<?, ?> counts = map(point.get("counts"));
            assertThat(number(counts.get("outputRecords"))).as("source output records in this minute").isPositive();
            assertThat(number(counts.get("successfulInputs"))).as("successful source emissions in this minute")
                    .isPositive();
            assertPositiveTiming(point, "PROCESSING", "BATCH", "SUCCESS");
        });

        List<Map<?, ?>> sinkPoints = points.stream().filter(point -> SINK_NODE.equals(point.get("node"))).toList();
        assertThat(sinkPoints).as("sink node minute rows").isNotEmpty();
        assertThat(sinkPoints).anySatisfy(point -> {
            Map<?, ?> counts = map(point.get("counts"));
            assertThat(number(counts.get("confirmedRecords"))).as("confirmed sink records in this minute")
                    .isPositive();
            assertThat(number(counts.get("confirmedBatches"))).as("confirmed sink batches in this minute")
                    .isPositive();
            assertPositiveTiming(point, "ACKNOWLEDGEMENT", "BATCH", "SUCCESS");
        });
        assertThat(sinkPoints).anySatisfy(point -> assertThat(
                number(timing(point, "QUEUE", "EVENT", "NOT_APPLICABLE").get("count"))).isPositive());
        assertThat(sinkPoints).allSatisfy(point -> {
            Map<?, ?> queue = timing(point, "QUEUE", "EVENT", "NOT_APPLICABLE");
            long waits = number(queue.get("count"));
            long elapsed = number(queue.get("sumNanos"));
            assertThat(waits).as("queue wait samples are a measured quantity, including a measured zero")
                    .isGreaterThanOrEqualTo(0);
            assertThat(elapsed).as("queue wait duration is a measured quantity, including a measured zero")
                    .isGreaterThanOrEqualTo(0);
            if (waits == 0) {
                assertThat(elapsed).as("zero queue waits do not claim observed backpressure").isZero();
            }
        });
    }

    private static Map<?, ?> selectedGraph(Map<?, ?> view) {
        String selected = (String) view.get("selectedExecution");
        return maps(view.get("executions")).stream()
                .filter(graph -> selected.equals(graph.get("execution"))).findFirst().orElseThrow();
    }

    private static boolean graphNodesContainPipelineNodes(Object value) {
        Map<String, String> kinds = new java.util.HashMap<>();
        for (Map<?, ?> node : maps(value)) {
            if (node.get("id") instanceof String id && node.get("kind") instanceof String kind) {
                kinds.put(id, kind);
            }
        }
        return "SOURCE".equals(kinds.get("source:" + SOURCE))
                && "TRANSFORM".equals(kinds.get("first_map"))
                && "TRANSFORM".equals(kinds.get("second_map"))
                && "SINK".equals(kinds.get(SINK_NODE));
    }

    private static boolean graphEdgesContainPipelinePath(Object value) {
        List<Map<?, ?>> edges = maps(value);
        return hasEdge(edges, "source:" + SOURCE, "first_map")
                && hasEdge(edges, "first_map", "second_map")
                && hasEdge(edges, "second_map", SINK_NODE);
    }

    private static boolean hasEdge(List<Map<?, ?>> edges, String from, String to) {
        return edges.stream().anyMatch(edge -> from.equals(edge.get("from")) && to.equals(edge.get("to")));
    }

    private static void assertPositiveTiming(Map<?, ?> point, String metric, String unit, String outcome) {
        Map<?, ?> found = timing(point, metric, unit, outcome);
        long count = number(found.get("count"));
        long sumNanos = number(found.get("sumNanos"));
        assertThat(count).as(metric + " " + unit + " successful samples").isPositive();
        assertThat(sumNanos).as(metric + " " + unit + " elapsed time").isPositive();
    }

    private static Map<?, ?> timing(Map<?, ?> point, String metric, String unit, String outcome) {
        return maps(point.get("timings")).stream()
                .filter(row -> metric.equals(row.get("metric")) && unit.equals(row.get("unit"))
                        && outcome.equals(row.get("outcome")))
                .findFirst().orElseThrow(() -> new AssertionError(
                        "missing timing " + metric + "/" + unit + "/" + outcome + " on " + point.get("node")));
    }

    private static List<Map<?, ?>> maps(Object value) {
        if (!(value instanceof List<?> list)) return List.of();
        return list.stream().filter(Map.class::isInstance).<Map<?, ?>>map(item -> (Map<?, ?>) item).toList();
    }

    private static Map<?, ?> map(Object value) {
        if (value instanceof Map<?, ?> result) return result;
        throw new AssertionError("expected a JSON object");
    }

    private static long number(Object value) {
        if (value instanceof Number numeric) return numeric.longValue();
        throw new AssertionError("expected a JSON number");
    }

    private static Path evidencePath() throws Exception {
        String configured = System.getProperty(EVIDENCE_PROPERTY);
        if (configured == null || configured.isBlank()) return null;
        Path path = Path.of(configured).toAbsolutePath().normalize();
        Path parent = path.getParent();
        if (parent == null || !path.getFileName().toString().endsWith(".json")) {
            throw new IllegalArgumentException("node-history evidence must name a JSON file under a temp directory");
        }
        Path repository = Path.of("").toAbsolutePath().normalize().toRealPath();
        Path systemTemp = Path.of(System.getProperty("java.io.tmpdir")).toRealPath();
        boolean temporary = path.startsWith(systemTemp) || path.startsWith(Path.of("/tmp"))
                || path.startsWith(Path.of("/private/tmp"));
        if (!temporary || path.startsWith(repository)) {
            throw new IllegalArgumentException("node-history evidence must be outside the checkout under a temp path");
        }
        Files.createDirectories(parent);
        Path realPath = parent.toRealPath().resolve(path.getFileName());
        if (realPath.startsWith(repository) || !(realPath.startsWith(systemTemp)
                || startsWithRealTemp(realPath, Path.of("/tmp"))
                || startsWithRealTemp(realPath, Path.of("/private/tmp")))) {
            throw new IllegalArgumentException(
                    "node-history evidence must resolve outside the checkout under a temp path");
        }
        return realPath;
    }

    private static boolean startsWithRealTemp(Path path, Path root) {
        try {
            return path.startsWith(root.toRealPath());
        } catch (java.io.IOException unavailable) {
            return false;
        }
    }

    private static List<String> twoTransformWindowStarts(Map<?, ?> view) {
        Object points = view.get("points");
        if (!(points instanceof List<?> values)) return List.of();
        return values.stream().filter(Map.class::isInstance).map(Map.class::cast)
                .filter(point -> "first_map".equals(point.get("node")) || "second_map".equals(point.get("node")))
                .filter(point -> point.get("from") instanceof String)
                .map(point -> (String) point.get("from")).distinct().toList();
    }

    private static boolean hasTwoWindowsForNode(Map<?, ?> view, String nodeId) {
        Object points = view.get("points");
        if (!(points instanceof List<?> values)) return false;
        return values.stream().filter(Map.class::isInstance).map(Map.class::cast)
                .filter(point -> nodeId.equals(point.get("node")))
                .filter(point -> point.get("from") instanceof String)
                .map(point -> (String) point.get("from")).distinct().count() >= 2;
    }

    private static String targetValue(MongoEndpoints mongo, EndpointAddress target) {
        return mongo.fetch(target, TABLE, Map.of("id", 1L)).map(row -> (String) row.get("stage_two")).orElse(null);
    }

    private static String historyPath(Instant from, Instant to) {
        return "/api/pipelines/" + PIPELINE + "/metrics/node-history?from="
                + URLEncoder.encode(from.toString(), StandardCharsets.UTF_8) + "&to="
                + URLEncoder.encode(to.toString(), StandardCharsets.UTF_8);
    }
}
