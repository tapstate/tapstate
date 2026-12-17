package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.internal.util.executor.HazelcastManagedThread;
import com.mongodb.client.MongoClients;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.tapstate.core.alerting.AlertSnapshot;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.testsupport.MongoRenewedTopology;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Real idle member, CONFIG/CACHE admission and the production independent node observer. */
@RequiresDocker
class NodeEngineAlertSourceIT {
    @Container static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    @TempDir Path work;

    @ParameterizedTest
    @EnumSource(value = NodeEngineObservations.Reason.class, names = {"OUT_OF_MEMORY", "UNEXPECTED_STOP"})
    void anIdleReadyEngineStopUsesItsOriginalNodeAndConfirmedCause(NodeEngineObservations.Reason reason) throws Exception {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "engine_alert", "engine-admin", "engine-fixture-password");
        try (var receiver = receiver(); var observer = MongoClients.create(storage.configurationUri())) {
            var config = observer.getDatabase(storage.configurationDatabase());
            try (var app = start(storage, null, null, 0)) {
                NativeAppStorage.awaitBusiness(app);
                var child = NativeAppStorage.business(app);
                var member = child.getBean(HazelcastInstance.class);
                var source = child.getBean(NodeEngineAlertSource.class);
                var fence = child.getBean(NodeSessionLease.class).currentFence().orElseThrow();
                saveRoute(app, saveRule(app), receiver);
                await().atMost(Duration.ofSeconds(30)).until(() -> config.getCollection("alert_node_lifecycles")
                        .countDocuments(new Document("nodeId", fence.owner().nodeId()).append("bootId", fence.owner().bootId())) == 1);
                assertThat(member.getJet().getJobs()).isEmpty();
                if (reason == NodeEngineObservations.Reason.OUT_OF_MEMORY) {
                    var thread = new HazelcastManagedThread(() -> { throw new OutOfMemoryError("GC overhead limit exceeded"); }, "engine-alert-oom");
                    thread.start();
                    assertThat(thread.join(Duration.ofSeconds(60))).isTrue();
                } else member.shutdown();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    assertThat(member.getLifecycleService().isRunning()).isFalse();
                    assertThat(source.stop()).isPresent();
                    var stop = source.stop().orElseThrow();
                    assertThat(stop.original()).isEqualTo(fence);
                    assertThat(stop.reason()).isEqualTo(reason);
                    var fault = config.getCollection("alert_instances").find(new Document("_id.typeId", "cluster.engine-unavailable")
                            .append("_id.resourceId", fence.owner().nodeId()).append("_id.resourceIncarnation", fence.owner().bootId())).first();
                    assertThat(fault).isNotNull();
                    assertThat(fault.getString("status")).isEqualTo(AlertSnapshot.Status.FIRING.name());
                    var episode=config.getCollection("alert_episodes").find(new Document("_id.alarm",fault.get("_id"))).first();
                    assertThat(episode).isNotNull();
                    assertThat(episode.get("diagnostics",Document.class).toJson()).contains(reason.id());
                });
                var faults = config.getCollection("alert_episodes").countDocuments();
                source.tick();
                source.tick();
                assertThat(config.getCollection("alert_episodes").countDocuments()).isEqualTo(faults);
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    assertThat(receiver.problems()).isEmpty();
                    assertThat(receiver.received()).singleElement().satisfies(body ->
                            assertEngineReceipt(body, "fault", fence.owner().nodeId(), reason.id()));
                    assertThat(child.getBean(PipelineAlertRuntime.class).managementServices().store().deliveries(
                            null, 100, null, io.tapstate.core.alerting.DeliveryEvidence.Outcome.ACCEPTED,
                            new io.tapstate.spi.store.AlertStore.ReadAccess(true, Set.of(), () -> {})).rows()).hasSize(1);
                });
            }
        } finally { cleanup(storage); }
    }

    @Test void aLostRealSessionCanRecordTheEngineFaultAndAReadySameNodeSuccessorRecoversIt() throws Exception {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "engine_lease", "engine-admin", "engine-fixture-password");
        var topology = new MongoRenewedTopology(storage.clusterId());
        String originalNode;
        String originalBoot;
        try (var receiver = receiver(); var observer = MongoClients.create(storage.configurationUri())) {
            var config = observer.getDatabase(storage.configurationDatabase());
            var admin = observer.getDatabase("admin");
            try (var app = start(storage, topology, MongoRenewedTopology.ORIGINAL, 0)) {
                var child = NativeAppStorage.business(app);
                var member = child.getBean(HazelcastInstance.class);
                try (var peer = start(storage, topology, MongoRenewedTopology.PEER,
                        member.getCluster().getLocalMember().getAddress().getPort())) {
                    NativeAppStorage.awaitBusiness(app);
                    assertThat(member.getCluster().getMembers()).hasSize(2);
                }
                await().atMost(Duration.ofSeconds(15)).until(() -> member.getCluster().getMembers().size() == 1);
                var source = child.getBean(NodeEngineAlertSource.class);
                var session = child.getBean(NodeSessionLease.class);
                var original = session.currentFence().orElseThrow();
                originalNode = original.owner().nodeId();
                originalBoot = original.owner().bootId();
                var token = saveRule(app);
                saveRoute(app, token, receiver);
                await().atMost(Duration.ofSeconds(30)).until(() -> config.getCollection("alert_node_lifecycles")
                        .countDocuments(new Document("nodeId", original.owner().nodeId()).append("bootId", original.owner().bootId())) == 1);
                var renewalFilter = new Document("resourceType", "NODE_SESSION").append("resourceId", original.owner().nodeId());
                var claims = observer.getDatabase(storage.cacheDatabase()).getCollection("workload_claims");
                var before = claims.find(renewalFilter).first().getDate("leaseUntil");
                var failure = new Document("namespace", storage.cacheDatabase() + ".workload_claims")
                        .append("appName", "tapstate/" + original.owner().bootId())
                        .append("failCommands", List.of("findAndModify")).append("errorCode", 8);
                long attempts = ((Number) admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1)).append("data", failure)).get("count")).longValue();
                admin.runCommand(new Document("waitForFailPoint", "failCommand").append("timesEntered", attempts + 1).append("maxTimeMS", 5000));
                await().atMost(Duration.ofSeconds(5)).until(() -> claims.find(renewalFilter).first().getDate("leaseUntil").after(before));
                assertThat(session.active()).isTrue();
                assertThat(member.getLifecycleService().isRunning()).isTrue();
                assertThat(source.stop()).isEmpty();
                assertThat(config.getCollection("alert_instances").countDocuments(new Document("_id.typeId", "cluster.engine-unavailable")
                        .append("status", "FIRING"))).isZero();
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn").append("data", failure));
                try {
                    await().atMost(Duration.ofSeconds(15)).until(() -> !session.active() && !member.getLifecycleService().isRunning());
                    await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                        assertThat(source.stop()).isPresent();
                        var stop = source.stop().orElseThrow();
                        assertThat(stop.original()).isEqualTo(original);
                        assertThat(stop.reason()).isEqualTo(NodeEngineObservations.Reason.NODE_SESSION_LOST);
                        var raw = config.getCollection("alert_instances").find(new Document("_id.typeId", "cluster.engine-unavailable")
                                .append("_id.resourceId", original.owner().nodeId()).append("_id.resourceIncarnation", original.owner().bootId())).first();
                        assertThat(raw).isNotNull();
                        assertThat(raw.getString("status")).isEqualTo("FIRING");
                        var episode=config.getCollection("alert_episodes").find(new Document("_id.alarm",raw.get("_id"))).first();
                        assertThat(episode).isNotNull();
                        assertThat(episode.get("diagnostics",Document.class).toJson()).contains("node-session-lost");
                    });
                    await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                        assertThat(receiver.problems()).isEmpty();
                        assertThat(receiver.received()).singleElement().satisfies(body ->
                                assertEngineReceipt(body, "fault", original.owner().nodeId(), "node-session-lost"));
                        var accepted = child.getBean(PipelineAlertRuntime.class).managementServices().store().deliveries(
                                null, 100, null, io.tapstate.core.alerting.DeliveryEvidence.Outcome.ACCEPTED,
                                new io.tapstate.spi.store.AlertStore.ReadAccess(true, Set.of(), () -> {}));
                        assertThat(accepted.rows()).hasSize(1);
                    });
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
            }
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                var claim = observer.getDatabase(storage.cacheDatabase()).getCollection("workload_claims")
                        .find(new Document("resourceType", "NODE_SESSION").append("resourceId", originalNode)).first();
                return claim == null || claim.getDate("leaseUntil").before(java.util.Date.from(java.time.Instant.now()));
            });
            try (var restarted = start(storage, topology, MongoRenewedTopology.ORIGINAL, 0)) {
                NativeAppStorage.awaitBusiness(restarted);
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    var raw = config.getCollection("alert_instances").find(new Document("_id.typeId", "cluster.engine-unavailable")
                            .append("_id.resourceId", originalNode).append("_id.resourceIncarnation", originalBoot)).first();
                    assertThat(raw).isNotNull();
                    assertThat(raw.getString("status")).isEqualTo("RESOLVED");
                });
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                    assertThat(receiver.problems()).isEmpty();
                    assertThat(receiver.received()).extracting(body -> body.get("kind")).containsExactly("fault", "recovery");
                    assertThat(receiver.received()).extracting(body -> body.get("deliveryId")).doesNotHaveDuplicates();
                    assertEngineReceipt(receiver.received().getLast(), "recovery", originalNode, "node-session-lost");
                });
            }
        } finally { cleanup(storage); }
    }

    @Test void anOrderlyApplicationStopProducesNoEngineFault() throws Exception {
        var storage = NativeAppStorage.createOnPremWithAdmin(MONGO, "engine_orderly", "engine-admin", "engine-fixture-password");
        try (var observer = MongoClients.create(storage.configurationUri())) {
            var config = observer.getDatabase(storage.configurationDatabase());
            try (var app = start(storage, null, null, 0)) {
                NativeAppStorage.awaitBusiness(app);
                saveRule(app);
                await().atMost(Duration.ofSeconds(30)).until(() -> config.getCollection("alert_node_lifecycles").countDocuments() == 1);
            }
            assertThat(config.getCollection("alert_instances").countDocuments(new Document("_id.typeId", "cluster.engine-unavailable")
                    .append("status", "FIRING"))).isZero();
        } finally { cleanup(storage); }
    }

    private static void assertEngineReceipt(Map<String, Object> body, String kind, String nodeId, String reason) {
        assertThat(body).containsEntry("kind", kind);
        assertThat(body.get("deliveryId")).isInstanceOf(String.class);
        assertThat((List<?>) body.get("items")).singleElement().satisfies(value ->
                assertThat(AlertHttpModel.object(value)).containsEntry("alarmTypeId", "cluster.engine-unavailable")
                        .containsEntry("nodeId", nodeId).containsEntry("reason", reason)
                        .containsEntry("severity", "major").containsEntry("state", kind.equals("fault") ? "firing" : "resolved"));
        assertThat(JsonWriter.write(body)).doesNotContain("engine-fixture-password", "Hazelcast", "hazelcast", "Jet");
    }

    private ConfigurableApplicationContext start(NativeAppStorage storage, MongoRenewedTopology topology, String node, int seedPort) {
        var args = new ArrayList<>(List.of("--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=WARN",
                "--tapstate.store.mongo.uri=" + storage.configurationUri(), "--tapstate.hz.member-port=0",
                "--tapstate.hz.jet.cooperative-thread-count=2", "--tapstate.cluster.node-session-ttl=6s",
                "--tapstate.cluster.node-session-renew-interval=1s", "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds"),
                "--tapstate.connectors.plugins-dir=" + work.resolve(node == null ? "single" : node),
                "--tapstate.control.auth.jwt-secret=engine-alert-fixture-signing"));
        if (topology != null) {
            args.removeIf(value -> value.startsWith("--server.") || value.startsWith("--tapstate.hz.member-port="));
            args.addAll(topology.arguments(node, seedPort));
        }
        return new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated())
                .listeners(NativeAppStorage.boundControlAdvertisement()).run(args.toArray(String[]::new));
    }

    private static String saveRule(ConfigurableApplicationContext app) throws Exception {
        var client = HttpClient.newHttpClient();
        var base = NativeAppStorage.advertisedControl(app).toString();
        var login = post(client, base, "/auth/login", null, Map.of("username", "engine-admin", "password", "engine-fixture-password"));
        var token = String.valueOf(login.get("token"));
        post(client, base, "/api/alerts/configuration/save", token,
                Map.of("kind", "RULE", "id", "node-engine", "etag", "0", "form", Map.of("name", "Node engine",
                        "typeId", "cluster.engine-unavailable", "resourceKinds", List.of("cluster-node"),
                        "allResources", true, "resources", List.of(), "parameters", Map.of(), "enabled", true)));
        return token;
    }

    private static void saveRoute(ConfigurableApplicationContext app, String token, Receiver receiver) throws Exception {
        var client = HttpClient.newHttpClient();
        var base = NativeAppStorage.advertisedControl(app).toString();
        post(client, base, "/api/alerts/configuration/save", token, Map.of("kind", "RECEIVER", "id", "engine-peer",
                "etag", "0", "form", Map.of("name", "Local engine receiver", "enabled", true,
                        "transport", Map.of("channelType", "webhook", "authentication", "NONE", "trust", "PRIVATE_CA"),
                        "endpoint", receiver.endpoint(), "privateCa", new String(AlertDeliveryNetworkIT.pem, StandardCharsets.US_ASCII))));
        post(client, base, "/api/alerts/configuration/save", token, Map.of("kind", "SUBSCRIPTION", "id", "engine-route",
                "etag", "0", "form", Map.of("name", "Engine events", "enabled", true, "resourceKinds", List.of("cluster-node"),
                        "allResources", true, "resources", List.of(), "typeIds", List.of("cluster.engine-unavailable"),
                        "groupBy", List.of("TYPE"), "initialWaitSeconds", 0,
                        "channels", List.of(Map.of("channelType", "webhook", "receivers", List.of("engine-peer"))))));
    }

    private Receiver receiver() throws Exception {
        AlertDeliveryNetworkIT.temp = Files.createDirectories(work.resolve("engine-receiver"));
        AlertDeliveryNetworkIT.tls();
        var peer = HttpsServer.create(new InetSocketAddress("localhost", 0), 0);
        peer.setHttpsConfigurator(new HttpsConfigurator(AlertDeliveryNetworkIT.serverTls));
        var received = new CopyOnWriteArrayList<Map<String, Object>>();
        var problems = new CopyOnWriteArrayList<String>();
        peer.createContext("/engine", exchange -> {
            try (exchange) {
                var body = AlertHttpModel.object(JsonReader.parse(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8)));
                received.add(body);
                var response = "{}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, response.length);
                exchange.getResponseBody().write(response);
            } catch (Exception failure) {
                problems.add(failure.getClass().getSimpleName());
            }
        });
        peer.start();
        return new Receiver(peer, received, problems);
    }

    private record Receiver(HttpsServer server, List<Map<String, Object>> received, List<String> problems) implements AutoCloseable {
        String endpoint() { return "https://localhost:" + server.getAddress().getPort() + "/engine"; }
        @Override public void close() { server.stop(0); }
    }

    private static Map<String, Object> post(HttpClient client, String base, String path, String token, Map<String, ?> value) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(base + path)).header("Content-Type", "application/json");
        if (token != null) request.header("Authorization", "Bearer " + token);
        var response = client.send(request.POST(HttpRequest.BodyPublishers.ofString(JsonWriter.write(value))).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(path + " " + response.body()).isEqualTo(200);
        return AlertHttpModel.object(JsonReader.parse(response.body()));
    }

    private static void cleanup(NativeAppStorage storage) {
        try (var client = MongoClients.create(storage.configurationUri())) {
            for (var name : Set.of(storage.configurationDatabase(), storage.cacheDatabase(), storage.masterDatabase()))
                client.getDatabase(name).drop();
        }
    }
}
