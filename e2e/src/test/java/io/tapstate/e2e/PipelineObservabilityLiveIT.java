package io.tapstate.e2e;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.MonitorError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A shipped server, real MySQL source and real Mongo target witnessed through REST, CLI and MCP.
 *
 * <p>The history interval is shortened only to keep this acceptance bounded. Its reset and gap rules
 * still come from that interval: a stop/start is kept below twice the interval, while the process is
 * deliberately absent for longer than that before it is restarted. The final target refusal uses the
 * same real Mongo connector through a case-owned relay that is closed without changing the target
 * configuration, so the coded failure is produced by the running product rather than a fixture.
 *
 * <p>Run with a packaged app and MCP sidecar, Docker, and real connector jars:
 *
 * <pre>
 *   mvn -pl e2e -am verify -Dapi.version=1.44 \
 *     -Dtapstate.e2e.connectors-dir=/path/to/connectors \
 *     -Dit.test=PipelineObservabilityLiveIT -Dfailsafe.failIfNoSpecifiedTests=false
 * </pre>
 */
class PipelineObservabilityLiveIT {

    private static final String USER = "e2e";
    private static final String PASSWORD = "e2e-password";
    private static final String TABLE = "orders";
    private static final String PIPELINE_ID = "mysql2mongo_observed";
    private static final Duration SAMPLE_INTERVAL = Duration.ofSeconds(10);
    private static final Duration DELIBERATE_GAP = Duration.ofSeconds(22);
    private static final Duration REAL_CONNECTOR_WAIT = Duration.ofMinutes(2);
    private static final String MCP_BOOT_JAR_PROPERTY = "tapstate.e2e.mcp-boot-jar";

    @TempDir
    private Path temporaryDirectory;

    @BeforeAll
    static void requireDockerAndRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test
    void confirmedCdcWritesProduceDeliveryHistoryAfterSnapshot() throws Exception {
        Instant from = Instant.now().minusSeconds(5);
        try (MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"));
                MongoEndpoints mongo = new MongoEndpoints();
                PreparedNativeStore storage = PreparedNativeStore.create(USER, PASSWORD);
                RealProcessServer server = start(storage, List.of(
                        "--tapstate.metrics.history.sample-interval=" + SAMPLE_INTERVAL.toSeconds() + "s"))) {
            mysql.start();
            SharedMySql.grantReplication(mysql);
            seed(mysql);
            String targetUri = SharedMongo.replicaSetUrl("observability_cdc_delivery_target");
            EndpointAddress target = EndpointAddress.uri(targetUri);
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

            Map<String, Object> mysqlConfig = mysqlConfig(mysql);
            control.apply(resources(mysqlConfig, targetUri));
            control.discoverSchema("src_mysql", "mysql", mysqlConfig);
            control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
            awaitState(control, PipelineState.RUNNING);
            awaitCustomer(mongo, target, "seeded", "the snapshot to reach the real Mongo target");

            var snapshot = awaitHistory(server.baseUrl(), control.credential(), from,
                    history -> !lagReadings(history).isEmpty(), "a retained snapshot acknowledgement");
            assertThat(points(snapshot)).noneMatch(point -> point.containsKey("cdcDelivery"));
            update(mysql, "moving");
            awaitCustomer(mongo, target, "moving", "the first CDC update to reach the target");
            awaitHistory(server.baseUrl(), control.credential(), from,
                    PipelineObservabilityLiveIT::hasCdcDelivery, "the first confirmed CDC history reading");
            Instant secondChange = Instant.now();
            update(mysql, "moving-again");
            awaitCustomer(mongo, target, "moving-again", "the second CDC update to reach the target");

            var moving = awaitHistory(server.baseUrl(), control.credential(), from,
                    history -> points(history).stream().anyMatch(point -> positiveOutputDelta(point)
                            && Instant.parse((String) point.get("intervalEnd")).isAfter(secondChange)),
                    "a positive output interval after the second CDC update");
            assertThat(points(moving)).anySatisfy(point -> {
                assertThat(point.get("cdcDelivery")).isInstanceOf(Map.class);
                Map<?, ?> delivery = (Map<?, ?>) point.get("cdcDelivery");
                assertThat(((Number) delivery.get("sampleCount")).longValue()).isPositive();
                assertThat(((Number) delivery.get("averageMillis")).doubleValue()).isNotNegative();
            });
        }
    }

    @Test
    void cdcOnlyHistoryCountsTheFirstAcknowledgementInRestAndCli() throws Exception {
        try (MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"));
                MongoEndpoints mongo = new MongoEndpoints();
                PreparedNativeStore storage = PreparedNativeStore.create(USER, PASSWORD);
                RealProcessServer server = start(storage, List.of(
                        "--tapstate.metrics.history.sample-interval=" + SAMPLE_INTERVAL.toSeconds() + "s"))) {
            mysql.start();
            SharedMySql.grantReplication(mysql);
            seed(mysql);
            String targetUri = SharedMongo.replicaSetUrl("observability_cdc_only_target");
            EndpointAddress target = EndpointAddress.uri(targetUri);
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            Map<String, Object> mysqlConfig = mysqlConfig(mysql);
            var resources = resources(mysqlConfig, targetUri);
            resources.computeIfPresent("pipeline.tap.yml",
                    (name, yaml) -> yaml.replace("snapshot_and_cdc", "cdc_only"));
            control.apply(resources);
            control.discoverSchema("src_mysql", "mysql", mysqlConfig);
            control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
            awaitState(control, PipelineState.RUNNING);

            // Take a fresh window after the sink has initialized, and wait for observations in it.
            Instant launchedAt = Instant.now().minus(REAL_CONNECTOR_WAIT);
            awaitHistory(server.baseUrl(), control.credential(), launchedAt,
                    history -> pointCount(history) >= 2, "idle sink observations");
            Instant from = Instant.now();
            var idle = awaitHistory(server.baseUrl(), control.credential(), from,
                    history -> pointCount(history) >= 2, "a zero baseline inside the selected window");
            assertThat(points(idle)).noneMatch(point -> point.containsKey("cdcDelivery"));
            assertThat(mongo.documents(target, TABLE)).isEmpty();

            try (Connection connection = DriverManager.getConnection(
                    mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                    Statement statement = connection.createStatement()) {
                statement.execute("INSERT INTO orders (id, customer) VALUES (2, 'first-cdc')");
            }
            awaitCustomer(mongo, target, "first-cdc", "the first CDC insert to reach Mongo");
            var first = awaitHistory(server.baseUrl(), control.credential(), from,
                    PipelineObservabilityLiveIT::hasCdcDelivery, "the first acknowledgement in CDC-only history");
            var deliveries = points(first).stream().map(point -> point.get("cdcDelivery"))
                    .filter(Map.class::isInstance).map(Map.class::cast).toList();
            assertThat(deliveries).hasSize(1);
            Map<?, ?> delivery = deliveries.getFirst();
            assertThat(((Number) delivery.get("sampleCount")).longValue()).isEqualTo(1);
            Number averageMillis = (Number) delivery.get("averageMillis");
            assertThat(averageMillis.doubleValue()).isNotNegative();

            CliOnce.Run cliHistory = CliOnce.runWithPassword(PASSWORD,
                    "-c", server.baseUrl().toString(), "-u", USER, "metrics", PIPELINE_ID,
                    "--from", from.toString(), "--to", (String) first.get("effectiveTo"),
                    "--resolution", "raw", "--limit", "1000", "--table", TABLE);
            assertThat(cliHistory.exitCode()).isZero();
            assertThat(cliHistory.stdout()).contains("cdc.delivery.avg=" + averageMillis + "ms samples=1");
        }
    }

    @Test
    void realRunRestartGapAndCodedFailureAgreeAcrossRestCliAndMcp() throws Exception {
        Instant from = Instant.now().minusSeconds(5);
        try (MySQLContainer<?> mysql = new MySQLContainer<>(DockerImageName.parse("mysql:8.0"));
                MongoEndpoints mongo = new MongoEndpoints()) {
            mysql.start();
            SharedMySql.grantReplication(mysql);
            seed(mysql);

            String targetUri = SharedMongo.replicaSetUrl("observability_live_target");
            EndpointAddress target = EndpointAddress.uri(targetUri);
            URI targetAddress = URI.create(targetUri);
            int targetLinkPort;
            try (ServerSocket reservation = new ServerSocket(0)) {
                targetLinkPort = reservation.getLocalPort();
            }
            String query = targetAddress.getQuery();
            String connectorTargetUri = new URI(targetAddress.getScheme(), targetAddress.getUserInfo(),
                    "127.0.0.1", targetLinkPort, targetAddress.getPath(),
                    (query == null || query.isEmpty() ? "" : query + "&")
                            + "directConnection=true&serverSelectionTimeoutMS=500&connectTimeoutMS=500",
                    targetAddress.getFragment()).toString();
            List<String> serverSettings = List.of(
                    "--tapstate.metrics.history.sample-interval=" + SAMPLE_INTERVAL.toSeconds() + "s");

            // Both processes represent a restart of the same installation.
            Path connectorStaging = Files.createDirectory(temporaryDirectory.resolve("connector-staging"));
            RealProcessServer first = null;
            RealProcessServer second = null;
            try (CuttableLink targetLink = CuttableLink.open(targetLinkPort, targetAddress.getHost(),
                    targetAddress.getPort() < 0 ? 27017 : targetAddress.getPort(),
                    Map.of("target", new int[] {0, 65535}));
                    PreparedNativeStore storage = PreparedNativeStore.create(USER, PASSWORD)) {
                try {
                    first = start(storage, serverSettings, connectorStaging);
                    ControlPlane control = new ControlPlane(first.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
                    control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

                    Map<String, Object> mysqlConfig = mysqlConfig(mysql);
                    control.apply(resources(mysqlConfig, connectorTargetUri));
                    control.discoverSchema("src_mysql", "mysql", mysqlConfig);
                    control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
                    awaitState(control, PipelineState.RUNNING);
                    awaitCustomer(mongo, target, "seeded", "the snapshot to reach the real Mongo target");

                    awaitHistory(first.baseUrl(), control.credential(), from,
                            history -> !lagReadings(history).isEmpty(), "a retained snapshot acknowledgement");
                    update(mysql, "moving");
                    awaitCustomer(mongo, target, "moving", "a CDC update before the restart");
                    awaitHistory(first.baseUrl(), control.credential(), from,
                            PipelineObservabilityLiveIT::hasCdcDelivery, "the first confirmed CDC history reading");
                    Instant secondChange = Instant.now();
                    update(mysql, "moving-again");
                    awaitCustomer(mongo, target, "moving-again", "a second CDC update before the restart");
                    Map<String, Object> moving = awaitHistory(first.baseUrl(), control.credential(), from,
                            history -> points(history).stream().anyMatch(point -> positiveOutputDelta(point)
                                    && Instant.parse((String) point.get("intervalEnd")).isAfter(secondChange)),
                            "a positive output interval after the second CDC update");
                    int resetsBeforeRestart = reasonCount(moving, "COUNTER_RESET");
                    assertThat(lagReadings(moving)).isNotEmpty();

                    Map<String, Object> normal = awaitExplanation(first.baseUrl(), control.credential(),
                            kind -> !"OBSERVATION_STALE".equals(kind) && !"CODED_FAILURE".equals(kind),
                            "a current non-failure explanation");
                    assertThat(normal).containsEntry("state", "RUNNING");

                    ControlPlane restartingControl = control;
                    String previousAck = restartingControl.durablePosition(PIPELINE_ID, TABLE).orElseThrow();
                    control.stop(PIPELINE_ID, false);
                    awaitState(control, PipelineState.STOPPED);
                    Instant restarting = Instant.now();
                    control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
                    awaitState(control, PipelineState.RUNNING);
                    update(mysql, "after-counter-reset");
                    awaitCustomer(mongo, target, "after-counter-reset", "a CDC update after the run reset");
                    awaitHistory(first.baseUrl(), control.credential(), from,
                            history -> reasonCount(history, "COUNTER_RESET") > resetsBeforeRestart,
                            "a counter-reset segment after stop/start");
                    String resetAck = Await.answered("the durable ACK of the first post-reset change", REAL_CONNECTOR_WAIT,
                            () -> restartingControl.durablePosition(PIPELINE_ID, TABLE)
                                    .filter(ack -> !ack.equals(previousAck)));
                    Instant resetConfirmedAt = Instant.now();
                    awaitHistory(first.baseUrl(), control.credential(), from,
                            history -> resetPoints(history, restarting).stream().anyMatch(point ->
                                    intervalEnd(point).isAfter(resetConfirmedAt)
                                            && point.get("recordsOut") instanceof Map<?, ?> rate
                                            && rate.get("delta") instanceof Number delta && delta.doubleValue() == 0),
                            "a settled output baseline after the reset and its first durable ACK");

                    Instant postResetChange = Instant.now();
                    update(mysql, "ack-after-reset-baseline");
                    awaitHistory(first.baseUrl(), control.credential(), from,
                            history -> "ack-after-reset-baseline".equals(customer(mongo, target))
                                    && restartingControl.durablePosition(PIPELINE_ID, TABLE)
                                            .filter(ack -> !ack.equals(resetAck)).isPresent()
                                    && resetPoints(history, restarting).stream().anyMatch(point ->
                                            intervalEnd(point).isAfter(postResetChange) && positiveOutputDelta(point)),
                            "a new durable ACK and positive output delta in the reset segment");

                    first.close();
                    first = null;
                    awaitMissingSampleInterval();

                    second = start(storage, serverSettings, connectorStaging);
                    control = new ControlPlane(second.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    awaitState(control, PipelineState.RUNNING);
                    update(mysql, "after-server-restart");
                    awaitCustomer(mongo, target, "after-server-restart", "a CDC update after server restart");
                    awaitHistory(second.baseUrl(), control.credential(), from,
                            history -> startReasons(history).contains("GAP"),
                            "an explicit sample gap across process downtime");

                    control.stop(PIPELINE_ID, false);
                    awaitState(control, PipelineState.STOPPED);
                    assertThat(targetLink.carried()).as("the real Mongo target was reached through the relay")
                            .isPositive();
                    assertThat(targetLink.unattributed()).isZero();
                    targetLink.close();
                    control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
                    update(mysql, "target-refused");
                    Map<String, Object> coded = awaitExplanation(second.baseUrl(), control.credential(),
                            kind -> "CODED_FAILURE".equals(kind), "the real target refusal to become coded");
                    assertThat(coded).containsEntry("state", "FAILED");

                    // Put the comparison window firmly in the past. A future bound is clipped independently
                    // by each request's serverNow, so two correct sequential readers would freeze different
                    // effectiveTo values and there would be no single window to compare.
                    Instant to = Instant.now().minusSeconds(1);
                    Map<String, Object> restHistory = history(
                            second.baseUrl(), control.credential(), from, to);
                    Map<String, Object> restExplain = explanation(second.baseUrl(), control.credential());
                    McpReads mcp = readThroughMcp(second.baseUrl(), control.mintToken("read"), from, to);

                    CliOnce.Run cliExplain = CliOnce.runWithPassword(PASSWORD,
                            "-c", second.baseUrl().toString(), "-u", USER, "explain", PIPELINE_ID);
                    CliOnce.Run cliHistory = CliOnce.runWithPassword(PASSWORD,
                            "-c", second.baseUrl().toString(), "-u", USER,
                            "metrics", PIPELINE_ID,
                            "--from", from.toString(), "--to", to.toString(),
                            "--resolution", "raw", "--limit", "1000", "--table", TABLE);

                    assertThat(cliExplain.exitCode()).isZero();
                    assertThat(cliExplain.stdout()).contains("kind       CODED_FAILURE", "TS0440008");
                    assertThat(cliHistory.exitCode()).isZero();
                    assertThat(cliHistory.stdout()).contains(
                            "counter_reset", "gap", "consistency eventual", "lag.orders=");

                    assertThat(explanationContract(mcp.explanation()))
                            .isEqualTo(explanationContract(restExplain));
                    assertThat(historyContract(mcp.history())).isEqualTo(historyContract(restHistory));
                    assertThat(startReasons(restHistory)).contains("COUNTER_RESET", "GAP");
                    assertThat(lagReadings(restHistory)).isNotEmpty();

                    writeEvidence(control.version(), from, to, restHistory, restExplain, mcp,
                            cliHistory, cliExplain);
                } finally {
                    if (first != null) {
                        first.close();
                    }
                    if (second != null) {
                        second.close();
                    }
                }
            }
        }
    }

    private static RealProcessServer start(PreparedNativeStore storage, List<String> settings) {
        return start(storage, settings, null);
    }

    private static RealProcessServer start(PreparedNativeStore storage, List<String> settings, Path connectorStaging) {
        return RealProcessServer.startPrepared(storage.configurationUri(), "127.0.0.1", connectorStaging, port -> {
            var arguments = new ArrayList<>(settings);
            arguments.add("--tapstate.cluster.id=" + storage.clusterId());
            arguments.add("--tapstate.hz.member-port=0");
            arguments.add("--tapstate.hz.jet.cooperative-thread-count=2");
            return arguments;
        });
    }

    private static Map<String, String> resources(Map<String, Object> mysql, String targetUri) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put("src_mysql.tap.yml", sourceYaml(mysql));
        resources.put("tgt_mongo.tap.yml", targetYaml(targetUri));
        resources.put("pipeline.tap.yml", pipelineYaml());
        return resources;
    }

    private static String sourceYaml(Map<String, Object> config) {
        return """
                version: tapstate/v1
                kind: source
                id: src_mysql
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ orders ]
                """.formatted(config.get("host"), config.get("port"), config.get("database"),
                config.get("username"), config.get("password"));
    }

    private static String targetYaml(String targetUri) {
        return """
                version: tapstate/v1
                kind: source
                id: tgt_mongo
                connector: mongodb
                config: { uri: "%s" }
                """.formatted(targetUri);
    }

    private static String pipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: mysql2mongo_observed
                source: src_mysql
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: all_rows, from: [orders], type: filter, expr: "true" }
                serve:
                  from: all_rows
                  sync:
                    - source: tgt_mongo
                """;
    }

    private static Map<String, Object> mysqlConfig(MySQLContainer<?> mysql) {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("host", mysql.getHost());
        config.put("port", mysql.getMappedPort(MySQLContainer.MYSQL_PORT));
        config.put("database", mysql.getDatabaseName());
        config.put("username", mysql.getUsername());
        config.put("password", mysql.getPassword());
        return config;
    }

    private static void seed(MySQLContainer<?> mysql) throws Exception {
        try (Connection connection = DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer VARCHAR(64))");
            statement.execute("INSERT INTO orders (id, customer) VALUES (1, 'seeded')");
        }
    }

    private static void update(MySQLContainer<?> mysql, String value) throws Exception {
        try (Connection connection = DriverManager.getConnection(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
                Statement statement = connection.createStatement()) {
            statement.execute("UPDATE orders SET customer = '" + value + "' WHERE id = 1");
        }
    }

    private static void awaitState(ControlPlane control, PipelineState expected) {
        Await.until("pipeline " + PIPELINE_ID + " to become " + expected,
                REAL_CONNECTOR_WAIT,
                () -> control.state(PIPELINE_ID).filter(expected::equals).isPresent(),
                () -> String.valueOf(control.state(PIPELINE_ID)));
    }

    private static void awaitCustomer(
            MongoEndpoints mongo, EndpointAddress target, String expected, String what) {
        Await.until(what, REAL_CONNECTOR_WAIT,
                () -> expected.equals(customer(mongo, target)),
                () -> String.valueOf(customer(mongo, target)));
    }

    private static String customer(MongoEndpoints mongo, EndpointAddress target) {
        List<Document> documents = mongo.documents(target, TABLE);
        return Optional.ofNullable(documents.isEmpty() ? null : documents.getFirst())
                .map(document -> document.getString("customer"))
                .orElse(null);
    }

    private static Map<String, Object> awaitHistory(
            URI base, String token, Instant from,
            java.util.function.Predicate<Map<String, Object>> condition, String what) {
        AtomicReference<Map<String, Object>> last = new AtomicReference<>(Map.of());
        Await.until(what, REAL_CONNECTOR_WAIT, () -> {
            Map<String, Object> value = get(base, token, historyPath(from, Instant.now().plusSeconds(1)),
                    503, ControlError.STORAGE_UNAVAILABLE.code());
            last.set(value);
            return !ControlError.STORAGE_UNAVAILABLE.code().equals(value.get("code")) && condition.test(value);
        }, () -> String.valueOf(last.get()));
        return last.get();
    }

    private static Map<String, Object> awaitExplanation(
            URI base, String token, java.util.function.Predicate<String> kind, String what) {
        AtomicReference<Map<String, Object>> last = new AtomicReference<>(Map.of());
        Await.until(what, REAL_CONNECTOR_WAIT, () -> {
            Map<String, Object> value = get(base, token, "/api/pipelines/" + PIPELINE_ID + "/explain",
                    404, MonitorError.NO_OBSERVATION.code());
            last.set(value);
            return kind.test(String.valueOf(value.get("kind")));
        }, () -> String.valueOf(last.get()));
        return last.get();
    }

    private static Map<String, Object> history(URI base, String token, Instant from, Instant to) {
        return get(base, token, historyPath(from, to));
    }

    private static String historyPath(Instant from, Instant to) {
        return "/api/pipelines/" + PIPELINE_ID + "/metrics/history?from=" + encoded(from.toString())
                + "&to=" + encoded(to.toString()) + "&resolution=raw&limit=1000&table=" + TABLE;
    }

    private static Map<String, Object> explanation(URI base, String token) {
        return get(base, token, "/api/pipelines/" + PIPELINE_ID + "/explain");
    }

    private static Map<String, Object> get(URI base, String token, String path) {
        return get(base, token, path, -1, "");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> get(
            URI base, String token, String path, int retryStatus, String retryCode) {
        HttpRequest request = HttpRequest.newBuilder(base.resolve(path))
                .timeout(Duration.ofSeconds(20))
                .header("Authorization", "Bearer " + token)
                .GET()
                .build();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient()
                    .send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == retryStatus
                    && JsonReader.parse(response.body()) instanceof Map<?, ?> refusal
                    && retryCode.equals(refusal.get("code"))) {
                return (Map<String, Object>) refusal;
            }
            if (response.statusCode() != 200) {
                throw new AssertionError("GET " + path + " returned " + response.statusCode()
                        + ": " + response.body());
            }
            if (!(JsonReader.parse(response.body()) instanceof Map<?, ?> body)) {
                throw new AssertionError("GET " + path + " did not return an object: " + response.body());
            }
            return (Map<String, Object>) body;
        } catch (IOException error) {
            throw new UncheckedIOException("could not GET " + path, error);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new AssertionError("interrupted while GETting " + path, error);
        }
    }

    private static String encoded(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> points(Map<String, Object> history) {
        return ((List<Map<String, Object>>) history.get("segments")).stream()
                .flatMap(segment -> ((List<Map<String, Object>>) segment.get("points")).stream())
                .toList();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> resetPoints(Map<String, Object> history, Instant restarting) {
        return ((List<Map<String, Object>>) history.get("segments")).stream()
                .filter(segment -> "COUNTER_RESET".equals(segment.get("startReason")))
                .map(segment -> (List<Map<String, Object>>) segment.get("points"))
                .filter(points -> !points.isEmpty() && intervalEnd(points.getFirst()).isAfter(restarting))
                .flatMap(List::stream)
                .toList();
    }

    private static Instant intervalEnd(Map<String, Object> point) {
        return Instant.parse((String) point.get("intervalEnd"));
    }

    private static int pointCount(Map<String, Object> history) {
        return points(history).size();
    }

    @SuppressWarnings("unchecked")
    private static List<String> startReasons(Map<String, Object> history) {
        return ((List<Map<String, Object>>) history.get("segments")).stream()
                .map(segment -> String.valueOf(segment.get("startReason")))
                .toList();
    }

    private static int reasonCount(Map<String, Object> history, String reason) {
        return (int) startReasons(history).stream().filter(reason::equals).count();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> lagReadings(Map<String, Object> history) {
        return points(history).stream()
                .flatMap(point -> ((List<Map<String, Object>>) point.get("lag")).stream())
                .toList();
    }

    private static boolean hasCdcDelivery(Map<String, Object> history) {
        return points(history).stream().anyMatch(point -> point.containsKey("cdcDelivery"));
    }

    private static boolean positiveOutputDelta(Map<String, Object> point) {
        return point.get("recordsOut") instanceof Map<?, ?> rate
                && rate.get("delta") instanceof Number delta
                && delta.doubleValue() > 0;
    }

    private static Map<String, Object> explanationContract(Map<String, Object> value) {
        return selected(value, List.of("state", "kind", "message", "freshness",
                "evidence", "cannotSay", "next", "pending"));
    }

    private static Map<String, Object> historyContract(Map<String, Object> value) {
        return selected(value, List.of("from", "to", "effectiveFrom", "effectiveTo",
                "effectiveResolution", "status", "consistency", "segments", "gaps",
                "unavailable", "nextCursor"));
    }

    private static Map<String, Object> selected(Map<String, Object> value, List<String> names) {
        Map<String, Object> selected = new LinkedHashMap<>();
        names.stream().filter(value::containsKey).forEach(name -> selected.put(name, value.get(name)));
        return selected;
    }

    private McpReads readThroughMcp(URI server, String token, Instant from, Instant to) throws Exception {
        Path stderr = temporaryDirectory.resolve("observability-mcp.stderr");
        Process process = startMcp(server, token, stderr);
        try (Writer input = new OutputStreamWriter(process.getOutputStream(), StandardCharsets.UTF_8);
                BufferedReader output = process.inputReader(StandardCharsets.UTF_8)) {
            send(input, Map.of(
                    "jsonrpc", "2.0", "id", 1, "method", "initialize",
                    "params", Map.of(
                            "protocolVersion", "2025-06-18",
                            "capabilities", Map.of(),
                            "clientInfo", Map.of("name", "observability-live", "version", "1"))));
            receive(output);
            send(input, Map.of("jsonrpc", "2.0", "method", "notifications/initialized"));

            Map<String, Object> historyArgs = new LinkedHashMap<>();
            historyArgs.put("id", PIPELINE_ID);
            historyArgs.put("from", from.toString());
            historyArgs.put("to", to.toString());
            historyArgs.put("resolution", "raw");
            historyArgs.put("limit", 1000);
            historyArgs.put("table", List.of(TABLE));
            send(input, toolCall(2, "pipeline_metrics_history", historyArgs));
            Map<String, Object> history = structured(receive(output), "pipeline_metrics_history");

            send(input, toolCall(3, "pipeline_explain", Map.of("id", PIPELINE_ID)));
            Map<String, Object> explain = structured(receive(output), "pipeline_explain");
            return new McpReads(history, explain);
        } finally {
            process.getOutputStream().close();
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                assertThat(process.waitFor(10, TimeUnit.SECONDS)).isTrue();
            }
            assertThat(process.exitValue()).isZero();
            assertThat(Files.readString(stderr)).doesNotContain(token);
        }
    }

    private static Map<String, Object> toolCall(int id, String name, Map<String, Object> arguments) {
        return Map.of(
                "jsonrpc", "2.0", "id", id, "method", "tools/call",
                "params", Map.of("name", name, "arguments", arguments));
    }

    private static Process startMcp(URI server, String token, Path stderr) throws IOException {
        Path jar = Path.of(System.getProperty(MCP_BOOT_JAR_PROPERTY));
        assertThat(jar).isRegularFile();
        ProcessBuilder builder = new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", jar.toString());
        builder.environment().put("TAPSTATE_SERVER_URL", server.toString());
        builder.environment().put("TAPSTATE_TOKEN", token);
        builder.redirectError(stderr.toFile());
        return builder.start();
    }

    private static void send(Writer input, Map<String, Object> message) throws IOException {
        input.write(JsonWriter.write(message));
        input.write('\n');
        input.flush();
    }

    private static Map<?, ?> receive(BufferedReader output) throws Exception {
        CompletableFuture<String> line = CompletableFuture.supplyAsync(() -> {
            try {
                return output.readLine();
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
        });
        String response = line.get(20, TimeUnit.SECONDS);
        assertThat(response).isNotBlank();
        return (Map<?, ?>) JsonReader.parse(response);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> structured(Map<?, ?> response, String tool) {
        assertThat(response.get("result")).as(tool).isInstanceOf(Map.class);
        Map<?, ?> result = (Map<?, ?>) response.get("result");
        assertThat(result.get("isError")).as(tool).isEqualTo(false);
        assertThat(result.get("structuredContent")).as(tool).isInstanceOf(Map.class);
        return (Map<String, Object>) result.get("structuredContent");
    }

    private static void awaitMissingSampleInterval() {
        long startedAt = System.nanoTime();
        Await.until("the server process to remain absent long enough to create a missing sample interval",
                DELIBERATE_GAP.plusSeconds(2),
                () -> System.nanoTime() - startedAt >= DELIBERATE_GAP.toNanos(),
                () -> Duration.ofNanos(Math.max(0L, System.nanoTime() - startedAt)) + " elapsed");
    }

    private static void writeEvidence(String version, Instant from, Instant to,
            Map<String, Object> restHistory, Map<String, Object> restExplain, McpReads mcp,
            CliOnce.Run cliHistory, CliOnce.Run cliExplain) throws IOException {
        String buildDirectory = System.getProperty("tapstate.e2e.build-directory");
        Path evidence = Path.of(buildDirectory).resolve("observability-live-evidence.json");
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("recordedAt", Instant.now().toString());
        record.put("productVersion", version);
        record.put("from", from.toString());
        record.put("to", to.toString());
        record.put("restHistory", restHistory);
        record.put("restExplain", restExplain);
        record.put("mcpHistory", mcp.history());
        record.put("mcpExplain", mcp.explanation());
        record.put("cliHistory", cliHistory.stdout());
        record.put("cliExplain", cliExplain.stdout());
        Files.createDirectories(evidence.getParent());
        Files.writeString(evidence, JsonWriter.write(record) + System.lineSeparator(), StandardCharsets.UTF_8);
    }

    private record McpReads(Map<String, Object> history, Map<String, Object> explanation) {
    }
}
