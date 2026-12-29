package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.alerting.ValidationFaultEvidence;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.scheduler.CaptureMeasurements;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.containers.MongoDBContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.MAP;

@RequiresDocker
class ValidationAdmissionKeepsPipelineObservationIT {
    private static final String PIPELINE = "validation_flow";
    private static final List<String> TABLES = List.of("orders", "customers", "order_items");
    private static final Duration WAIT = Duration.ofSeconds(25);

    @Test @Timeout(150)
    void eachValidationMethodLeavesTheOriginalCdcObservationPublishable() throws Exception {
        RealConnectorGate.require("mongodb");
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String sourceName = "validation_src_" + suffix;
        String targetName = "validation_tgt_" + suffix;
        String sourceUri = SharedMongo.replicaSetUrl(sourceName);
        String targetUri = SharedMongo.replicaSetUrl(targetName);
        try (var storage = PreparedNativeStore.create(); var mongo = MongoClients.create(sourceUri)) {
            prepareValidation(storage);
            var source = mongo.getDatabase(sourceName);
            var target = mongo.getDatabase(targetName);
            var ids = TABLES.stream().collect(Collectors.toMap(Function.identity(), table -> new ObjectId()));
            try (var server = InProcessServer.startPrepared(storage); var http = HttpClient.newHttpClient()) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                TABLES.forEach(table -> source.getCollection(table).insertOne(new Document("_id", ids.get(table)).append("value", 0)));
                control.apply(Map.of("source.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: validation_source
                        connector: mongodb
                        config: { isUri: true, uri: "%s" }
                        mode: cdc
                        tables: [orders, customers, order_items]
                        """.formatted(sourceUri), "target.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: validation_target
                        connector: mongodb
                        config: { isUri: true, uri: "%s" }
                        """.formatted(targetUri), "pipeline.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: validation_flow
                        source: [{id: validation_source, srs: true}]
                        settings: {read_mode: snapshot_and_cdc}
                        serve:
                          from: [validation_source.orders, validation_source.customers, validation_source.order_items]
                          sync: [{id: out, source: validation_target, write_mode: upsert}]
                        """));
                control.discoverSchema("validation_source", "mongodb", Map.of("isUri", true, "uri", sourceUri));
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                awaitTarget(target, ids, 0);
                var observations = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(mongo.getDatabase(storage.cacheDatabase()));
                Await.answered("the first confirmed positions", WAIT, () -> reading(observations)
                        .filter(frame -> frame.get("positions", Document.class).keySet().containsAll(TABLES)));
                var execution = Await.answered("the original execution generation", WAIT, () -> control.executionGenerationOf(PIPELINE));
                var owner = control.pipelineControllerOf(PIPELINE).orElseThrow();
                var revisions = SystemCollections.CONFIGURATION_VERSION.on(mongo.getDatabase(storage.configurationDatabase()));
                String token = control.mintToken("write");
                var endpoint = server.baseUrl();
                var operations = List.of("COUNT", "UNIQUE_KEY", "FULL_COLUMN").stream()
                        .map(method -> save(http, endpoint, token, method)).toList();
                assertThat(server.stopPublishingObservations()).isOne();
                server.awaitObservationWorkersIdle();
                int value = 0;
                for (var operation : operations) {
                    writeAndAwaitEachTable(source, target, ids, ++value);
                    var prior = reading(observations).orElseThrow().getDate("observedAt");
                    server.forgetCombinedObservation(PIPELINE);
                    Map<String, Object> start;
                    try (var held = new PositionSample(server.observationPublisher())) {
                        assertThat(server.publishObservationsOnce()).isOne();
                        assertThat(held.entered.await(WAIT.toSeconds(), TimeUnit.SECONDS)).isTrue();
                        long before = revisions.find().first().getLong("revision");
                        start = request(http, endpoint, token, "/api/validation:start", operation);
                        assertThat(start.get("outcome")).isIn("ACCEPTED", "PENDING");
                        var progress = new AtomicReference<Map<String, Object>>(Map.of());
                        Await.until("validation admission", WAIT, () -> {
                            var current = request(http, endpoint, token, "/api/validation:progress", operation);
                            progress.set(current);
                            return Boolean.TRUE.equals(current.get("admitted"));
                        }, () -> operation.get("task") + ": outcome=" + progress.get().get("outcome")
                                + ", state=" + progress.get().get("state") + ", waiting=" + progress.get().get("waiting")
                                + ", controlUnknown=" + progress.get().get("controlUnknown")
                                + ", reason=" + progress.get().get("reason"));
                        long after = revisions.find().first().getLong("revision");
                        assertThat(after).isGreaterThan(before);
                        var baseline = held.confirmed();
                        writeAndAwaitEachTable(source, target, ids, ++value);
                        held.awaitAdvancement(baseline);
                        held.release.countDown();
                        var positions = held.sample.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                        assertThat(positions).containsKeys(TABLES.toArray(String[]::new));
                        var published = Await.answered("the held sample to publish", WAIT, () -> reading(observations)
                                .filter(frame -> frame.getDate("observedAt").after(prior)));
                        assertThat(published.get("positions", Document.class)).containsAllEntriesOf(positions);
                        assertThat(published.get("metrics", Document.class)).doesNotContainKey("reconcileFailuresInARow");
                        System.out.printf("%s published all three positions at CONFIG revision %d -> %d%n", operation.get("task"), before, after);
                    }
                    String report = "/api/pipelines/" + PIPELINE + "/validation-tasks/" + operation.get("task") + "/reports/"
                            + start.get("run") + "?generation=" + operation.get("taskGeneration") + "&sequence=1";
                    var result = Await.answered("the completed validation report", WAIT, () ->
                            Optional.of(request(http, endpoint, token, report, null))
                                    .filter(row -> Boolean.TRUE.equals(row.get("closed")) && row.get("terminal") != null));
                    assertThat(result).containsEntry("terminal", "COMPLETED");
                    assertThat((List<?>) result.get("mappings")).hasSize(TABLES.size());
                    assertThat((List<?>) result.get("tableFailures")).isEmpty();
                    assertOrdersHealth(http, endpoint, token, operation, start);
                    writeAndAwaitEachTable(source, target, ids, ++value);
                    assertThat(control.state(PIPELINE)).contains(PipelineState.RUNNING);
                    assertThat(control.pipelineControllerOf(PIPELINE)).contains(owner);
                    assertThat(control.executionGenerationOf(PIPELINE)).contains(execution);
                }
            } finally {
                source.drop();
                target.drop();
            }
        }
    }

    private static void assertOrdersHealth(HttpClient http, URI endpoint, String token,
                                           Map<String, Object> operation, Map<String, Object> start) {
        var health = request(http, endpoint, token, "/api/views/health?pipeline=" + PIPELINE
                + "&view=" + PIPELINE + ":out:orders&task=" + operation.get("task"), null);
        var history = (List<?>) health.get("history");
        assertThat(history).hasSize(1);
        var row = (Map<?, ?>) history.getFirst();
        assertThat(row.get("reference")).asInstanceOf(MAP).containsEntry("run", start.get("run"));
        assertThat(row).asInstanceOf(MAP).containsEntry("mapping", "orders");
        if ("task_full_column".equals(operation.get("task"))) {
            // CDC may change the value between reads, but the single order key stays present.
            assertThat(row.get("aggregates")).asInstanceOf(MAP)
                    .containsEntry("expectedRoots", "1")
                    .containsEntry("presentExpectedRoots", "1");
        } else {
            assertThat(row.get("aggregates")).isNull();
        }
    }

    @Test @Timeout(105)
    void filteredOutputCannotSaveAnUnverifiedCountDuringCompatibleReadOnlyRollout() throws Exception {
        RealConnectorGate.require("mongodb");
        try (var storage = PreparedNativeStore.create()) {
            prepareValidation(storage);
            String targetName = "validation_target_" + UUID.randomUUID().toString().replace("-", "");
            String destination = SharedMongo.replicaSetUrl(targetName);
            try (var target = MongoClients.create(destination);
                    var server = InProcessServer.startPrepared(storage); var http = HttpClient.newHttpClient()) {
                var database = target.getDatabase(targetName);
                database.createCollection("orders");
                try {
                    var control = new ControlPlane(server.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                    var resources = new java.util.LinkedHashMap<>(Map.of("source.tap.yml", """
                            version: tapstate/v1
                            kind: source
                            id: validation_source
                            connector: mongodb
                            config: { isUri: true, uri: "%s" }
                            mode: snapshot
                            tables: [orders]
                            """.formatted(storage.masterUri()), "target.tap.yml", """
                            version: tapstate/v1
                            kind: source
                            id: validation_target
                            connector: mongodb
                            config: { isUri: true, uri: "%s" }
                            """.formatted(destination)));
                    control.apply(resources);
                    try (var mongo = MongoClients.create(storage.masterUri())) {
                        mongo.getDatabase(storage.masterDatabase()).getCollection("orders").insertOne(new Document("amount", 10L));
                    }
                    control.discoverSchema("validation_source", "mongodb", Map.of("isUri", true, "uri", storage.masterUri()));
                    resources.put("pipeline.tap.yml", """
                            version: tapstate/v1
                            kind: pipeline
                            id: validation_flow
                            source: validation_source
                            transforms: [{id: eligible, type: filter, from: validation_source.orders, expr: 'after.amount >= 10'}]
                            serve: {from: eligible, sync: [{id: out, source: validation_target}]}
                            """);
                    control.apply(resources);
                    var input = Map.of("pipelineId", PIPELINE, "taskId", "filtered", "expectedRevision", "0",
                            "method", "COUNT", "inspectMetadata", false, "confirmations", Map.of(),
                            "mappings", List.of(Map.of("mappingId", "orders", "outputId", "out",
                                    "sourceId", "validation_source", "table", "orders")));
                    var token = control.mintToken("write");
                    var endpoint = server.baseUrl();
                    var evaluated = request(http, endpoint, token, "/api/validation:evaluate", input);
                    assertThat(evaluated).containsEntry("fingerprint", null).containsEntry("comparisonFingerprint", null);
                    var mapping = (Map<?, ?>) ((List<?>) evaluated.get("mappings")).getFirst();
                    assertThat(mapping.get("readiness")).isEqualTo("WRITE_DISABLED");
                    var reason = Map.of("code", "TS0300028", "params", Map.of("pipeline", PIPELINE));
                    assertThat(((List<?>) mapping.get("findings")).contains(reason)).isTrue();

                    var body = Map.of("input", input, "fingerprint", "a".repeat(64), "commandId", UUID.randomUUID().toString(),
                            "historyLimit", 10, "scheduleEnabled", false);
                    var save = HttpRequest.newBuilder(endpoint.resolve("/api/validation:save")).timeout(WAIT)
                            .header("Authorization", "Bearer " + token).header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(JsonWriter.write(body))).build();
                    var response = http.send(save, HttpResponse.BodyHandlers.ofString());
                    assertThat(response.statusCode()).isEqualTo(409);
                    var refused = (Map<?, ?>) JsonReader.parse(response.body());
                    assertThat(refused.get("outcome")).isEqualTo("PRECHECK_REQUIRED");
                    assertThat(refused.get("finding")).isEqualTo(reason);
                    try (var mongo = MongoClients.create(storage.configurationUri())) {
                        var config = mongo.getDatabase(storage.configurationDatabase());
                        assertThat(SystemCollections.VALIDATION_TASKS.on(config).countDocuments()).isZero();
                        assertThat(SystemCollections.VALIDATION_REPORTS.on(config).countDocuments()).isZero();
                    }
                } finally {
                    database.drop();
                }
            }
        }
    }

    @Test @Timeout(105)
    void aStaleValidationScheduleOpensAFaultWithoutAdmittingARun() throws Exception {
        RealConnectorGate.require("mongodb");
        verifyScheduledCount(null, false);
    }

    @Test @Timeout(150)
    void scheduledCountSurvivesSlowSourceMetadata() throws Exception {
        RealConnectorGate.require("mongodb");
        // Keep the one-shot command delay off the shared CONFIG, CACHE and target replica set.
        try (var source = new MongoDBContainer(SharedMongo.IMAGE)
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            source.start();
            verifyScheduledCount(source.getReplicaSetUrl("slow_source"), false);
        }
    }

    @Test @Timeout(120)
    void reclaimedScheduledCountIsSkippedWithoutConsumingASequence() throws Exception {
        RealConnectorGate.require("mongodb");
        verifyScheduledCount(null, true);
    }

    private static void verifyScheduledCount(String slowSource, boolean reclaim) throws Exception {
        try (var storage = PreparedNativeStore.create()) {
            prepareValidation(storage);
            String targetName = "validation_target_" + UUID.randomUUID().toString().replace("-", "");
            String targetUri = SharedMongo.replicaSetUrl(targetName);
            try (var server = InProcessServer.startPrepared(storage); var http = HttpClient.newHttpClient()) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                String source = """
                        version: tapstate/v1
                        kind: source
                        id: validation_source
                        connector: mongodb
                        config: { isUri: true, uri: "%s" }
                        mode: snapshot
                        tables: %s
                        """;
                String sourceUri = slowSource == null ? storage.masterUri() : slowSource;
                // The original configuration must be executable before its source definition changes.
                try (var mongo = MongoClients.create(sourceUri); var target = MongoClients.create(targetUri)) {
                    mongo.getDatabase(slowSource == null ? storage.masterDatabase() : "slow_source").createCollection("orders");
                    target.getDatabase(targetName).createCollection("orders");
                }
                control.apply(Map.of("source.tap.yml", source.formatted(sourceUri, "[orders]"), "target.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: validation_target
                        connector: mongodb
                        config: { isUri: true, uri: "%s" }
                        """.formatted(targetUri), "pipeline.tap.yml", """
                        version: tapstate/v1
                        kind: pipeline
                        id: validation_flow
                        source: validation_source
                        serve:
                          from: [validation_source.orders]
                          sync: [{id: out, source: validation_target, write_mode: upsert}]
                        """));
                String task = "scheduled_count";
                var input = Map.of("pipelineId", PIPELINE, "taskId", task, "expectedRevision", "0",
                        "method", "COUNT", "inspectMetadata", false, "confirmations", Map.of(),
                        "mappings", List.of(Map.of("mappingId", "orders", "outputId", "out",
                                "sourceId", "validation_source", "table", "orders")));
                String token = control.mintToken("write");
                var endpoint = server.baseUrl();
                var evaluated = request(http, endpoint, token, "/api/validation:evaluate", input);
                var schedule = Map.of("kind", "INTERVAL", "every", "1", "unit", "MINUTES", "zoneId", "UTC",
                        "anchor", Instant.now().minusSeconds(35).toString());
                var saved = request(http, endpoint, token, "/api/validation:save", Map.of("input", input,
                        "fingerprint", evaluated.get("fingerprint"), "commandId", UUID.randomUUID().toString(),
                        "historyLimit", 10, "schedule", schedule, "scheduleEnabled", true));
                assertThat(saved).containsEntry("outcome", "APPLIED");
                String taskPath = "/api/pipelines/" + PIPELINE + "/validation-tasks/" + task;
                if (reclaim) {
                    var reclaimed = new AtomicBoolean();
                    try (var barrier = server.awaitValidationReclamation(reclaimed)) {
                        var row = Await.answered("the first scheduled count result", Duration.ofSeconds(70), () ->
                                Optional.of(request(http, endpoint, token, taskPath, null))
                                        .filter(value -> value.get("scheduleObservation") instanceof Map<?, ?> observation
                                                && observation.get("lastDue") != null));
                        assertThat(reclaimed).isTrue();
                        assertThat(row).containsEntry("nextStartSequence", "1").containsEntry("permission", null);
                        var observation = (Map<?, ?>) row.get("scheduleObservation");
                        assertThat(observation.get("state")).isEqualTo("SKIPPED_LATE");
                        assertThat(observation.get("reason")).isNull();
                        assertThat(observation.get("run")).isNull();
                        assertThat(observation.get("sequence")).isNull();
                    }
                    return;
                }
                if (slowSource != null) {
                    verifySlowCount(http, endpoint, token, taskPath, slowSource);
                    return;
                }
                control.apply(Map.of("source.tap.yml", source.formatted(sourceUri, "[orders, unused]")));

                var failed = Await.answered("the scheduler to refuse the stale definition", Duration.ofSeconds(65), () ->
                        Optional.of(request(http, endpoint, token, taskPath, null))
                                .filter(row -> row.get("scheduleObservation") instanceof Map<?, ?> observation
                                        && "FAILED".equals(observation.get("state"))));
                assertThat(failed).containsEntry("nextStartSequence", "1").containsEntry("permission", null);
                String resourceId = ValidationFaultEvidence.digest(List.of(PIPELINE, task));
                var fault = Await.answered("the original validation fault to appear in the alert center", WAIT, () ->
                        ((List<?>) control.alert("center", Map.of()).get("rows")).stream()
                                .map(row -> (Map<?, ?>) row)
                                .filter(row -> "validation.failed".equals(row.get("typeId"))
                                        && row.get("resource") instanceof Map<?, ?> resource
                                        && resourceId.equals(resource.get("id")))
                                .findFirst());
                assertThat(fault.get("status")).isEqualTo("ACTIVE");
                assertThat(fault.get("severity")).isEqualTo("MAJOR");
                assertThat(fault.get("firedAt"))
                    .isEqualTo(((Map<?, ?>) failed.get("scheduleObservation")).get("observedAt"));
            } finally {
                try (var mongo = MongoClients.create(targetUri)) {
                    mongo.getDatabase(targetName).drop();
                }
            }
        }
    }

    private static void verifySlowCount(HttpClient http, URI endpoint, String token, String path, String sourceUri) {
        try (var client = MongoClients.create(sourceUri)) {
            var admin = client.getDatabase("admin");
            var gate = admin.runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("listCollections"))
                            .append("blockConnection", true).append("blockTimeMS", 6000)));
            admin.runCommand(new Document("waitForFailPoint", "failCommand")
                    .append("timesEntered", ((Number) gate.get("count")).longValue() + 1).append("maxTimeMS", 45000));
            var task = Await.answered("admission and the first scheduled start observation", Duration.ofSeconds(35), () ->
                    Optional.of(request(http, endpoint, token, path, null))
                            .filter(row -> "2".equals(row.get("nextStartSequence"))
                                    && row.get("scheduleObservation") instanceof Map<?, ?> scheduled
                                    && "START_REQUESTED".equals(scheduled.get("state"))
                                    && "1".equals(scheduled.get("sequence"))));
            @SuppressWarnings("unchecked")
            var observation = (Map<String, Object>) task.get("scheduleObservation");
            assertThat(observation).containsEntry("state", "START_REQUESTED").containsEntry("sequence", "1");
            Await.answered("the original permission to create its report", WAIT, () ->
                    Optional.of(request(http, endpoint, token, path, null))
                            .filter(row -> row.get("permission") instanceof Map<?, ?> permission
                                    && observation.get("run").equals(permission.get("run"))
                                    && ("BORN".equals(permission.get("phase")) || "CLOSED".equals(permission.get("phase")))));
            String report = path + "/reports/" + observation.get("run") + "?generation=" + task.get("taskGeneration") + "&sequence=1";
            var result = Await.answered("the delayed count report to close", WAIT, () ->
                    Optional.of(request(http, endpoint, token, report, null))
                            .filter(row -> Boolean.TRUE.equals(row.get("closed")) && row.get("terminal") != null));
            assertThat(result).containsEntry("terminal", "COMPLETED");
            assertThat((List<?>) result.get("mappings")).hasSize(1);
            assertThat((List<?>) result.get("tableFailures")).isEmpty();
        }
    }

    private static void prepareValidation(PreparedNativeStore storage) {
        var settings = new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5));
        var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, storage.cacheUri(), storage.cacheDatabase(), null);
        try (var schema = MongoConfigurationDomain.prepareValidationSchema(settings, storage.clusterId(), UUID.randomUUID());
             var cache = MongoCacheDomain.connect(endpoint, Duration.ofSeconds(5), "validation-observation-fixture")) {
            schema.prepareCache(cache);
            while (!schema.advance(20).ready()) { }
        }
        assertThat(MongoConfigurationDomain.prepareValidationAlerts(settings, storage.clusterId(),
                "installation", StorageBinding.Mode.OP, UUID.randomUUID()).ready()).isTrue();
    }

    private static Map<String, Object> save(HttpClient http, URI endpoint, String token, String method) {
        String task = "task_" + method.toLowerCase(java.util.Locale.ROOT);
        var mappings = TABLES.stream().map(table -> Map.of("mappingId", table, "outputId", "out",
                "sourceId", "validation_source", "table", table)).toList();
        var keys = method.equals("COUNT") ? Map.of() : TABLES.stream().collect(Collectors.toMap(Function.identity(),
                table -> Map.of("id", UUID.randomUUID().toString(), "fields", List.of(Map.of("source", "_id", "target", "_id")))));
        var input = Map.of("pipelineId", PIPELINE, "taskId", task, "taskGeneration", UUID.randomUUID().toString(),
                "expectedRevision", "0", "method", method, "mappings", mappings, "confirmations", keys);
        var checked = request(http, endpoint, token, "/api/validation:evaluate", input);
        var saved = request(http, endpoint, token, "/api/validation:save", Map.of("input", input,
                "fingerprint", checked.get("fingerprint"), "commandId", UUID.randomUUID().toString(), "historyLimit", 10, "scheduleEnabled", false));
        assertThat(saved).containsEntry("outcome", "APPLIED");
        return Map.of("context", checked.get("context"), "pipeline", PIPELINE, "task", task, "taskGeneration", saved.get("taskGeneration"),
                "revision", "1", "sequence", "1", "command", UUID.randomUUID().toString());
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> request(HttpClient http, URI endpoint, String token, String path, Map<String, ?> body) {
        var request = HttpRequest.newBuilder(endpoint.resolve(path)).header("Authorization", "Bearer " + token).timeout(WAIT);
        if (body == null) request.GET();
        else request.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(JsonWriter.write(body)));
        try {
            var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).as("%s: %s", path, response.body()).isEqualTo(200);
            return (Map<String, Object>) JsonReader.parse(response.body());
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private static Optional<Document> reading(MongoCollection<Document> observations) {
        return Optional.ofNullable(observations.find(new Document("pipelineId", PIPELINE).append("state", "RUNNING"))
                .sort(new Document("observedAt", -1)).first());
    }

    private static void writeAndAwaitEachTable(MongoDatabase source, MongoDatabase target,
                                               Map<String, ObjectId> ids, int value) {
        // Only the last event of a connector batch carries its resume token. Separate the three
        // writes so every table has a token to sample across the validation admission.
        for (var table : TABLES) {
            var id = ids.get(table);
            source.getCollection(table).updateOne(new Document("_id", id), new Document("$set", new Document("value", value)));
            awaitTarget(target, Map.of(table, id), value);
        }
        awaitTarget(target, ids, value);
    }

    private static void awaitTarget(MongoDatabase target, Map<String, ObjectId> ids, int value) {
        Await.until("CDC delivery to " + ids.keySet(), WAIT, () -> ids.entrySet().stream().allMatch(entry ->
                target.getCollection(entry.getKey()).find(new Document("_id", entry.getValue()).append("value", value)).first() != null),
                () -> "expected value " + value);
    }

    private static final class PositionSample implements AutoCloseable {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CompletableFuture<Map<String, String>> sample = new CompletableFuture<>();
        private final Object publisher;
        private final java.lang.reflect.Field positions;
        private final java.lang.reflect.Field measurements;
        private final Function<String, Map<String, String>> originalPositions;
        private final Object originalMeasurements;

        @SuppressWarnings("unchecked")
        PositionSample(Object publisher) throws ReflectiveOperationException {
            this.publisher = publisher;
            positions = io.tapstate.runtime.scheduler.ObservationPublisher.class.getDeclaredField("positions");
            measurements = io.tapstate.runtime.scheduler.ObservationPublisher.class.getDeclaredField("captureMeasurements");
            positions.setAccessible(true);
            measurements.setAccessible(true);
            originalPositions = (Function<String, Map<String, String>>) positions.get(publisher);
            originalMeasurements = measurements.get(publisher);
            var measured = (BiFunction<String, Instant, CaptureMeasurements>) originalMeasurements;
            var collections = Class.forName("io.tapstate.adapters.mongostore.MongoCommandObservation").getDeclaredField("COLLECTIONS");
            collections.setAccessible(true);
            var commands = (ThreadLocal<BiConsumer<String, String>>) collections.get(null);
            var armed = new AtomicBoolean(true);
            positions.set(publisher, (Function<String, Map<String, String>>) id -> {
                if (!id.equals(PIPELINE) || !armed.compareAndSet(true, false)) return originalPositions.apply(id);
                var previous = commands.get();
                int[] reads = {0};
                commands.set((name, collection) -> {
                    if (previous != null) previous.accept(name, collection);
                    if ("find".equals(name) && "configuration_version".equals(collection) && ++reads[0] == 2) {
                        entered.countDown();
                        try {
                            if (!release.await(WAIT.toSeconds(), TimeUnit.SECONDS)) throw new AssertionError("Position sample was not released");
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        }
                    }
                });
                try {
                    var result = originalPositions.apply(id);
                    sample.complete(result);
                    return result;
                } catch (RuntimeException | Error failure) {
                    sample.completeExceptionally(failure);
                    throw failure;
                } finally {
                    if (previous == null) commands.remove(); else commands.set(previous);
                }
            });
            measurements.set(publisher, (BiFunction<String, Instant, CaptureMeasurements>) (id, at) -> {
                var result = measured.apply(id, at);
                return id.equals(PIPELINE) ? new CaptureMeasurements(result.snapshot(), result.runSnapshot(), result.initialLoad(), Optional.empty()) : result;
            });
        }

        Map<String, String> confirmed() {
            return originalPositions.apply(PIPELINE);
        }

        void awaitAdvancement(Map<String, String> before) {
            // Target visibility can precede the durable per-table acknowledgements read by the publisher.
            Await.until("confirmed positions for all three updates", WAIT, () -> {
                var current = confirmed();
                return TABLES.stream().allMatch(table -> current.containsKey(table)
                        && !current.get(table).equals(before.get(table)));
            }, () -> "confirmed tables: " + confirmed().keySet());
        }

        @Override public void close() throws IllegalAccessException {
            release.countDown();
            measurements.set(publisher, originalMeasurements);
            positions.set(publisher, originalPositions);
        }
    }
}
