package io.tapstate.app;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.tapstate.control.core.StartCheckCode;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.core.common.TapstateType;
import io.tapstate.spi.store.StorePort;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.testsupport.RequiresDocker;
import io.tapstate.testsupport.RequiresCloudReleaseInputs;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Signed native Join admission and counted output use the released MongoDB connector end to end. */
@RequiresDocker
@RequiresCloudReleaseInputs
class NativeReplicaJoinCdcIT {
    private static final org.bson.types.ObjectId ORDER_REF = new org.bson.types.ObjectId("0123456789abcdef01234567");
    @TempDir Path work;

    private enum Scenario { CDC, FIRST_EXPORT, PEER_EXPORT }

    @Test void signedCountedJoinKeepsDuplicateResultsThroughCdcAndRestart() throws Exception {
        exerciseSignedJoin(Scenario.CDC);
    }

    @Test void firstStatementSurvivesSavedSourceLogPreparation() throws Exception {
        exerciseSignedJoin(Scenario.FIRST_EXPORT);
    }

    @Test void peerStatementPreservesTheFirstReceiptDuringSavedSourceLogPreparation() throws Exception {
        exerciseSignedJoin(Scenario.PEER_EXPORT);
    }

    private void exerciseSignedJoin(Scenario scenario) throws Exception {
        boolean overlapPreparation = scenario != Scenario.CDC;
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw", "/data/configdb", "rw"))) {
            String owner = System.getenv("TAPSTATE_TEST_CONTAINER_OWNER");
            if (owner != null) mongo.withLabel("io.tapstate.issue-loop.owner", owner);
            mongo.start();
            var storage = NativeAppStorage.createOnPremWithAdmin(mongo, "signed_join", "admin", "fixture-password");
            try (var raw = MongoClients.create(storage.configurationUri());
                 var app = new SpringApplicationBuilder(Bootstrap.class).environment(CloudFixtureEnvironment.isolated()).run(
                         "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=ERROR",
                         "--tapstate.store.mongo.uri=" + storage.configurationUri(), "--tapstate.hz.member-port=0",
                         "--tapstate.hz.jet.cooperative-thread-count=2",
                         "--tapstate.connectors.seed-dir=" + CloudConnectorTestInputs.seedDirectory(),
                         "--tapstate.connectors.plugins-dir=" + work.resolve("plugins"),
                         "--tapstate.control.auth.jwt-secret=signed-join-fixture-key",
                         "--tapstate.join.target-public-key=" + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()));
                 var http = HttpClient.newHttpClient()) {
                NativeAppStorage.awaitBusiness(app);
                String base = "http://127.0.0.1:" + ((WebServerApplicationContext) app).getWebServer().getPort();
                String token = (String) request(http, base, null, "/auth/login",
                        Map.of("username", "admin", "password", "fixture-password"), 200).get("token");
                var database = raw.getDatabase(storage.masterDatabase());
                var facts = database.getCollection("orders");
                var dimensions = database.getCollection("customers");
                facts.insertOne(new Document("_id", 101L).append("code", "C7").append("amount", 45L).append("native_ref", ORDER_REF));
                dimensions.insertMany(List.of(new Document("_id", 7L).append("code", "C7").append("name", "Alice"),
                        new Document("_id", 8L).append("code", "C7").append("name", "Alice")));
                for (String table : List.of("orders", "customers")) database.runCommand(new Document("collMod", table)
                        .append("changeStreamPreAndPostImages", new Document("enabled", true)));
                String source = """
                        version: tapstate/v1
                        kind: source
                        id: join_input
                        connector: mongodb
                        config: %s
                        mode: cdc
                        tables: [orders, customers]
                        """.formatted(JsonWriter.write(Map.of("isUri", true, "uri", storage.masterUri(), "preImage", true)));
                var child = NativeAppStorage.business(app);
                if (overlapPreparation) {
                    var capture = child.getBean(PipelineCaptureCoordinator.class);
                    maintenance(capture).submit(() -> ReflectionTestUtils.setField(capture, "nextSourceReconcile",
                            System.nanoTime() + Duration.ofMinutes(2).toNanos())).get(10, TimeUnit.SECONDS);
                }
                apply(http, base, token, Map.of("input.tap.yml", source));
                var port = child.getBean(StorePort.class);
                var id = new SourceField("_id", "long", TapstateType.INT64);
                var code = new SourceField("code", "string", TapstateType.STRING);
                port.schemas().save(new DiscoveredSourceModel("join_input", "mongodb", System.currentTimeMillis(),
                        new SourceModel(List.of(new SourceTable("orders", List.of(id, code,
                                new SourceField("native_ref", "OBJECT_ID", TapstateType.STRING),
                                new SourceField("amount", "long", TapstateType.INT64)), List.of("_id"), List.of()),
                                new SourceTable("customers", List.of(id, code,
                                        new SourceField("name", "string", TapstateType.STRING)), List.of("_id"), List.of())))));
                String pipeline = """
                        version: tapstate/v1
                        kind: pipeline
                        id: native_join
                        source: [{id: join_input, srs: true}]
                        settings: {read_mode: snapshot_and_cdc}
                        transforms:
                          - id: joined
                            type: join
                            from: {o: orders, c: customers}
                            engine: builtin
                            sql: SELECT o.amount AS amount, o.native_ref AS order_ref, c.name AS customer_name FROM o LEFT JOIN c ON o.code = c.code
                        serve:
                          from: joined
                          sync:
                            - {id: out, source: views, rename: {prefix: result_}}
                            - {id: peer, source: views, rename: {prefix: peer_}}
                        """;
                apply(http, base, token, Map.of("pipeline.tap.yml", pipeline));
                database.createCollection("result_orders");
                database.createCollection("peer_orders");
                if (overlapPreparation) {
                    requestDuringPreparation(child, raw, storage, http, base, token, keys, scenario);
                    return;
                }
                sign(http, base, token, keys, storage.masterDatabase());
                start(http, base, token);
                var targets = List.of(database.getCollection("result_orders"), database.getCollection("peer_orders"));
                expectRows(targets, List.of(row(45L, "Alice"), row(45L, "Alice")));
                var progress = raw.getDatabase(storage.cacheDatabase()).getCollection("join_progress");
                var scope = new Document("_id.scope.pipelineId", "native_join");
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(progress.find(scope).into(new ArrayList<>())).hasSize(2)
                                .allSatisfy(checkpoint -> assertThat(checkpoint).containsEntry("complete", true)));
                long originalScan = progress.find(scope).first().getLong("scan");
                facts.updateOne(new Document("_id", 101L), new Document("$set", new Document("amount", 46L)));
                expectRows(targets, List.of(row(46L, "Alice"), row(46L, "Alice")));
                dimensions.updateOne(new Document("_id", 8L), new Document("$set", new Document("name", "Bob")));
                expectRows(targets, List.of(row(46L, "Alice"), row(46L, "Bob")));
                dimensions.deleteOne(new Document("_id", 7L));
                expectRows(targets, List.of(row(46L, "Bob")));
                request(http, base, token, "/api/pipelines/native_join:stop", Map.of("purgeState", false), 200);
                await().atMost(Duration.ofSeconds(30)).until(() -> status(http, base, token).equals("STOPPED"));
                sign(http, base, token, keys, storage.masterDatabase());
                start(http, base, token);
                dimensions.insertOne(new Document("_id", 9L).append("code", "C7").append("name", "Carol"));
                expectRows(targets, List.of(row(46L, "Bob"), row(46L, "Carol")));
                facts.deleteOne(new Document("_id", 101L));
                expectRows(targets, List.of());
                facts.insertOne(new Document("_id", 102L).append("code", "missing").append("amount", 99L).append("native_ref", ORDER_REF));
                expectRows(targets, List.of(row(99L, null)));
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                        assertThat(progress.find(scope).into(new ArrayList<>())).hasSize(2).allSatisfy(checkpoint ->
                                assertThat(checkpoint).containsEntry("complete", true).containsEntry("scan", originalScan)
                                        .doesNotContainKeys("pending", "event", "fact")));
            }
        }
    }

    private static void requestDuringPreparation(org.springframework.context.ConfigurableApplicationContext child,
            com.mongodb.client.MongoClient raw, NativeAppStorage storage, HttpClient http, String base, String token,
            KeyPair keys, Scenario scenario) throws Exception {
        var capture = child.getBean(PipelineCaptureCoordinator.class);
        var prepared = raw.getDatabase(storage.configurationDatabase()).getCollection("capture_preparations");
        var pending = raw.getDatabase(storage.cacheDatabase()).getCollection("join_target_owners");
        var nativePort = (ThreeLayerStorePort) child.getBean(StorePort.class);
        var lease = child.getBean(NodeSessionLease.class);
        var original = lease.currentFence().orElseThrow();
        var scope = nativePort.draftAuthoringScope("native_join").orElseThrow();
        var revision = nativePort.observationRevision();
        assertThat(prepared.countDocuments()).isZero();
        assertThat(pending.countDocuments()).isZero();
        boolean peer = scenario == Scenario.PEER_EXPORT;
        var first = allocation(storage.masterDatabase(), "out", "result_orders");
        var firstId = new Document("_id", first.get("destination"));
        if (peer) signTarget(http, base, token, keys, first);
        var signed = pending.find(firstId).first();
        if (peer) assertThat(signed.get("application", Document.class)).containsKey("signature");

        // Run the normal saved-Source tick between the inventory read and statement export.
        var tracking = child.getBean(ArtifactStore.class);
        var store = (ArtifactStore) ReflectionTestUtils.getField(tracking, "delegate");
        var timed = org.mockito.Mockito.mock(ArtifactStore.class, org.mockito.AdditionalAnswers.delegatesTo(store));
        var once = new AtomicBoolean();
        org.mockito.Mockito.doAnswer(call -> {
            var inventory = store.runtimeStartInventory("native_join");
            if (once.compareAndSet(false, true)) {
                maintenance(capture).submit(() -> {
                    ReflectionTestUtils.setField(capture, "nextSourceReconcile", 0L);
                    ReflectionTestUtils.invokeMethod(capture, "reconcileSavedSources");
                }).get(20, TimeUnit.SECONDS);
                assertThat(store.runtimeStartInventory("native_join").orElseThrow().resources())
                        .isEqualTo(inventory.orElseThrow().resources());
            }
            return inventory;
        }).when(timed).runtimeStartInventory("native_join");
        ReflectionTestUtils.setField(tracking, "delegate", timed);
        try {
            if (peer) {
                signTarget(http, base, token, keys, allocation(storage.masterDatabase(), "peer", "peer_orders"));
                assertThat(pending.find(firstId).first()).isEqualTo(signed);
            } else {
                var result = request(http, base, token, "/api/pipelines/native_join:request-join-target", first, 200);
                assertThat((String) result.get("statement")).isNotBlank();
            }
        } finally {
            ReflectionTestUtils.setField(tracking, "delegate", store);
            assertThat(once).isTrue();
            assertThat(raw.getDatabase(storage.configurationDatabase()).getCollection("pipeline_intents").countDocuments()).isZero();
            assertThat(raw.getDatabase(storage.cacheDatabase()).getCollection("pipeline_state").countDocuments()).isZero();
            assertThat(prepared.countDocuments()).isOne();
            assertThat(nativePort.observationRevision()).isEqualTo(revision + 1);
            assertThat(nativePort.draftAuthoringScope("native_join")).contains(scope);
            assertThat(lease.currentFence()).contains(original);
            var current = nativePort.workloadClaims().read(original.key()).orElseThrow();
            assertThat(current.leased()).isTrue();
            assertThat(WorkloadClaimFence.from(current.claim())).isEqualTo(original);
            System.out.printf("Join before START: revision %d -> %d, scope %s, owner %s, pending %d%n",
                    revision, nativePort.observationRevision(), scope, original, pending.countDocuments());
        }
        assertThat(pending.countDocuments()).isEqualTo(peer ? 2 : 1);
    }

    private static ScheduledExecutorService maintenance(PipelineCaptureCoordinator capture) {
        return (ScheduledExecutorService) ReflectionTestUtils.getField(capture, "maintenance");
    }

    private static Document row(long amount, String name) {
        return new Document("amount", amount).append("order_ref", ORDER_REF).append("customer_name", name);
    }

    private static void expectRows(List<MongoCollection<Document>> targets, List<Document> expected) {
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            for (var target : targets) {
                var actual = target.find().into(new ArrayList<>());
                actual.forEach(row -> row.remove("_id"));
                assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            }
        });
    }

    private static void start(HttpClient http, String base, String token) {
        String path = "/api/pipelines/native_join:start";
        var response = await("the signed Join start checks to finish").atMost(Duration.ofSeconds(30))
                .until(() -> post(http, base, token, path, Map.of()), result -> !retryableJoinTargetCheck(result));
        assertThat(response.statusCode()).as("%s response %s", path, response.body()).isEqualTo(200);
    }

    private static boolean retryableJoinTargetCheck(HttpResponse<String> response) {
        if (response.statusCode() != 409) return false;
        var refusal = (Map<?, ?>) JsonReader.parse(response.body());
        if (!(refusal.get("startChecks") instanceof Map<?, ?> report)) return false;
        var blocks = ((List<?>) report.get("findings")).stream().map(row -> (Map<?, ?>) row)
                .filter(row -> "BLOCK".equals(row.get("behavior"))).toList();
        if (blocks.size() != 1) return false;
        var block = blocks.getFirst();
        if (!"join-target-identity".equals(block.get("check"))
                || !StartCheckCode.UNAVAILABLE.code().equals(block.get("code"))) return false;
        // Both refusals happened before START wrote the intent or consumed a signed receipt.
        var params = (Map<?, ?>) block.get("params");
        return IoError.WORKLOAD_CLAIM_FENCED.code().equals(params.get("reasonCode"))
                || params.get("reason") instanceof String reason
                        && reason.startsWith("it did not answer during the remaining ");
    }

    private static String status(HttpClient http, String base, String token) throws Exception {
        var response = http.send(HttpRequest.newBuilder(URI.create(base + "/api/pipelines/native_join/status"))
                .header("Authorization", "Bearer " + token).GET().build(), HttpResponse.BodyHandlers.ofString());
        return String.valueOf(((Map<?, ?>) JsonReader.parse(response.body())).get("state"));
    }

    private static void apply(HttpClient http, String base, String token, Map<String, String> files) throws Exception {
        request(http, base, token, "/api/artifacts:apply", Map.of("resolveStored", true, "drafts", files.entrySet().stream()
                .map(file -> Map.of("source", file.getKey(), "content", file.getValue())).toList()), 200);
    }

    private static Map<String, Object> allocation(String database, String node, String table) {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("step", "joined");
        fields.put("node", node);
        fields.put("destination", database + "/" + table);
        fields.put("principal", "fixture-writer");
        fields.put("allocation", database);
        fields.put("expiresAt", Instant.now().plusSeconds(300).getEpochSecond());
        return fields;
    }

    private static void sign(HttpClient http, String base, String token, KeyPair keys, String database) throws Exception {
        signTarget(http, base, token, keys, allocation(database, "out", "result_orders"));
        signTarget(http, base, token, keys, allocation(database, "peer", "peer_orders"));
    }

    private static void signTarget(HttpClient http, String base, String token, KeyPair keys,
            Map<String, Object> fields) throws Exception {
        var exported = request(http, base, token, "/api/pipelines/native_join:request-join-target", fields, 200);
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(((String) exported.get("statement")).getBytes(StandardCharsets.UTF_8));
        fields.remove("allocation");
        fields.remove("expiresAt");
        fields.put("signature", Base64.getEncoder().encodeToString(signer.sign()));
        request(http, base, token, "/api/pipelines/native_join:submit-join-receipt", fields, 204);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> request(HttpClient http, String base, String token, String path,
            Object body, int expected) throws Exception {
        var response = post(http, base, token, path, body);
        assertThat(response.statusCode()).as("%s response %s", path, response.body()).isEqualTo(expected);
        return response.body().isBlank() ? Map.of() : (Map<String, Object>) JsonReader.parse(response.body());
    }

    private static HttpResponse<String> post(HttpClient http, String base, String token, String path, Object body)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(base + path)).timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json");
        if (token != null) builder.header("Authorization", "Bearer " + token);
        return http.send(builder.POST(HttpRequest.BodyPublishers.ofString(JsonWriter.write(body))).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
