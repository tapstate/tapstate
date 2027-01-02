package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.control.core.ControlError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.ContentHash;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

/** The original connector bytes and explicit full reads reconstruct lost native models and operators. */
@RequiresDocker
class ThreeLayerCacheReconstructionIT {
    @Container private static final MongoDBContainer CONFIG = mongo();
    @Container private static final MongoDBContainer CACHE = mongo();
    @Container private static final MongoDBContainer DATA = mongo();
    private static final Duration BOUND = Duration.ofSeconds(90);
    private static final List<String> PIPELINES = List.of("join_rebuild", "nest_rebuild");
    @TempDir Path work;

    @BeforeAll static void requireConnector() { RealConnectorGate.require("mongodb"); }

    @Test @Timeout(420)
    void originalJarDiscoveryAndConfirmedFullReconstructTheWholeNestAndJoinResultsAfterCacheLoss() throws Exception {
        reconstruct(CacheLoss.WHOLE_DATABASE);
    }

    @Test @Timeout(420)
    void missingClusterHistoryRequiresAnIsolatedResetBeforeConfirmedFullReconstruction() throws Exception {
        reconstruct(CacheLoss.RECOVERY_QUEUE);
    }

    @Test @Timeout(420)
    void managedNodeHistoryAllowsPlanningAfterQueueLoss() throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String configDb = "history_cfg_" + suffix, cacheDb = "history_cache_" + suffix;
        String sourceDb = "history_source_" + suffix, targetDb = "history_target_" + suffix;
        String cluster = "history-" + suffix;
        String configUri = CONFIG.getReplicaSetUrl(configDb);
        String sourceUri = DATA.getReplicaSetUrl(sourceDb);
        try (var configClient = MongoClients.create(CONFIG.getReplicaSetUrl());
                var cacheClient = MongoClients.create(CACHE.getReplicaSetUrl());
                var dataClient = MongoClients.create(DATA.getReplicaSetUrl());
                var cleanup = ownTestDatabases(Map.of(configClient, List.of(configDb),
                        cacheClient, List.of(cacheDb), dataClient, List.of(sourceDb, targetDb)))) {
            var cache = cacheClient.getDatabase(cacheDb);
            var source = dataClient.getDatabase(sourceDb);
            NativeMongoStorageFixture.prepare(configUri, new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    CACHE.getReplicaSetUrl(cacheDb), cacheDb, null), DATA.getReplicaSetUrl(targetDb), cluster);
            source.getCollection("orders").insertOne(row(100).append("customer_id", 1L).append("qty", 3L));
            source.getCollection("customers").insertOne(row(1).append("name", "Ada"));
            source.getCollection("order_items").insertOne(row(11).append("order_id", 100L));
            var first = start(configUri, cluster, work.resolve("first-plugins"));
            try (first) {
                var control = login(first);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var definitions = resources(sourceUri, null);
                definitions.remove("nest_rebuild.tap.yml");
                definitions.put("views.tap.yml", control.artifact("views").orElseThrow().canonicalForm());
                control.apply(definitions);
                control.discoverSchema("input", "mongodb", Map.of("isUri", true, "uri", sourceUri));
                control.lifecycle("join_rebuild", LifecycleVerb.START);
                completed(control, "join_rebuild");
                Await.until("the first server to publish both node history collections", BOUND,
                        () -> cache.listCollectionNames().into(new ArrayList<>())
                                .containsAll(List.of("pipeline_node_minutes", "pipeline_execution_graphs")),
                        () -> "cache collections=" + cache.listCollectionNames().into(new ArrayList<>()));
            }
            assertThat(first.isAlive()).isFalse();
            assertThat(cache.listCollectionNames().into(new ArrayList<>()))
                    .contains("pipeline_node_minutes", "pipeline_execution_graphs");
            var queue = cache.getCollection("cluster_recovery_queue");
            assertThat(queue.deleteOne(new Document("state", "IDLE")).getDeletedCount()).isEqualTo(1);
            try (var replacement = start(configUri, cluster, work.resolve("replacement-plugins"))) {
                var control = login(replacement);
                var selection = Map.of("scope", "CLUSTER_HISTORY_RESET", "pipelineIds", List.of());
                var probe = cache.getCollection("unmanaged_history_reset_probe");
                var marker = new Document("_id", "retained");
                probe.insertOne(marker);
                var refusal = control.sourceRequest("POST", "/api/storage/recovery/plan", selection, null, 503);
                assertThat(((Map<?, ?>) JsonReader.parse(refusal.body())).get("code"))
                        .isEqualTo(ControlError.STORAGE_UNAVAILABLE.code());
                assertThat(probe.find().first()).isEqualTo(marker);
                probe.drop();
                var plan = recovery(control, "plan", selection);
                assertThat(plan.get("phase")).isEqualTo("PLANNED");
                assertThat(plan.get("missingResources")).isEqualTo(List.of("cluster_recovery_queue"));
                assertThat(plan.get("affectedPipelineIds")).isEqualTo(List.of("join_rebuild"));
            }
        }
    }

    private enum CacheLoss { WHOLE_DATABASE, RECOVERY_QUEUE }

    private void reconstruct(CacheLoss fault) throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String cluster = "reconstruct-" + suffix, configDb = "reconstruct_cfg_" + suffix;
        String cacheDb = "reconstruct_cache_" + suffix, sourceDb = "reconstruct_source_" + suffix;
        String targetDb = "reconstruct_target_" + suffix;
        String nestDb = fault == CacheLoss.RECOVERY_QUEUE ? "reconstruct_nest_" + suffix : cacheDb;
        String configUri = CONFIG.getReplicaSetUrl(configDb), sourceUri = DATA.getReplicaSetUrl(sourceDb);
        byte[] originalJar = ConnectorJars.bytesFor("mongodb");
        String originalHash = ContentHash.of(originalJar);
        Path firstPlugins = work.resolve("first-plugins");
        Path replacementPlugins = work.resolve("replacement-plugins");
        try (var configClient = MongoClients.create(CONFIG.getReplicaSetUrl());
                var cacheClient = MongoClients.create(CACHE.getReplicaSetUrl());
                var dataClient = MongoClients.create(DATA.getReplicaSetUrl());
                var cleanup = ownTestDatabases(Map.of(configClient, List.of(configDb),
                        cacheClient, nestDb.equals(cacheDb) ? List.of(cacheDb) : List.of(cacheDb, nestDb),
                        dataClient, List.of(sourceDb, targetDb)))) {
            var configuration = configClient.getDatabase(configDb);
            var cache = cacheClient.getDatabase(cacheDb);
            var nest = cacheClient.getDatabase(nestDb);
            var source = dataClient.getDatabase(sourceDb); var target = dataClient.getDatabase(targetDb);
            NativeMongoStorageFixture.prepare(configUri, new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    CACHE.getReplicaSetUrl(cacheDb), cacheDb, null), DATA.getReplicaSetUrl(targetDb), cluster);
            source.getCollection("customers").insertMany(List.of(row(1).append("name", "Ada"), row(2).append("name", "Bo")));
            source.getCollection("orders").insertMany(List.of(row(100).append("customer_id", 1L).append("qty", 3L),
                    row(200).append("customer_id", 2L).append("qty", 4L)));
            source.getCollection("order_items").insertMany(List.of(row(11).append("order_id", 100L).append("sku", "first"),
                    row(12).append("order_id", 100L).append("sku", "second"), row(21).append("order_id", 200L).append("sku", "third")));
            var first = start(configUri, cluster, firstPlugins);
            try (first) {
                var control = login(first); control.registerConnector("mongodb", originalJar);
                var resources = resources(sourceUri, nestDb.equals(cacheDb) ? null : nestDb);
                resources.put("views.tap.yml", control.artifact("views").orElseThrow().canonicalForm());
                control.apply(resources);
                control.discoverSchema("input", "mongodb", Map.of("isUri", true, "uri", sourceUri));
                for (String pipeline : PIPELINES) { control.lifecycle(pipeline, LifecycleVerb.START); completed(control, pipeline); }
                awaitResults(source, target);
                assertThat(cache.getCollection("source_schemas").countDocuments()).isPositive();
                assertThat(cache.getCollection("derived_schemas").countDocuments()).isPositive();
                assertThat(nest.getCollection("nest_state").countDocuments()).isPositive();
                assertThat(cache.getCollection("join_facts").countDocuments()).isPositive();
                assertJarHash(firstPlugins, originalHash);
            }
            assertThat(first.isAlive()).as("all original members exit before this fixture's destructive fault").isFalse();
            var authority = configurationAuthority(configuration);
            var oldIdentity = cache.getCollection("cache_identity").find(new Document("_id", "cluster")).first();
            assertThat(oldIdentity).isNotNull();
            QueueLoss queueLoss = null;
            if (fault == CacheLoss.RECOVERY_QUEUE) {
                queueLoss = loseOneQueueRoot(cache);
            } else {
                cache.drop();
                assertThat(cache.listCollectionNames().into(new ArrayList<>())).isEmpty();
            }
            source.getCollection("customers").updateOne(new Document("id", 1L), new Document("$set", new Document("name", "Ada updated")));
            source.getCollection("order_items").updateOne(new Document("id", 11L), new Document("$set", new Document("sku", "updated")));
            source.getCollection("order_items").insertOne(row(22).append("order_id", 200L).append("sku", "new"));
            target.getCollection("orders").insertOne(row(999).append("qty", -1L));
            target.getCollection("joined_orders").insertOne(row(999).append("order_id", 999L).append("customer_name", "stale"));
            try (var replacement = start(configUri, cluster, replacementPlugins)) {
                var originalControl = login(replacement);
                var beforeConfirmation = rows(configuration, "pipeline_intents");
                var targetBeforeFull = targetRows(target, "orders", "id");
                String resetOperation = null;
                ControlPlane control = originalControl;
                if (queueLoss != null) {
                    resetOperation = resetHistory(originalControl, configuration, cache, nest, source, target, oldIdentity, queueLoss);
                    control = login(replacement);
                    var refused = originalControl.sourceRequest("POST", "/api/storage/recovery/status",
                            Map.of("operationId", resetOperation), null, 401);
                    assertThat(((Map<?, ?>) JsonReader.parse(refused.body())).get("code"))
                            .isEqualTo(ControlError.UNAUTHENTICATED.code());
                    var resetStatus = recovery(control, "status", Map.of("operationId", resetOperation));
                    assertThat(resetStatus.get("operationId")).isEqualTo(resetOperation);
                    assertThat(resetStatus.get("phase")).isEqualTo("COMPLETE");
                    assertThat(rows(configuration, "pipeline_intents")).containsExactlyInAnyOrderElementsOf(beforeConfirmation);
                    assertThat(configurationAuthority(configuration)).isEqualTo(authority);
                }
                var replacementIdentity = cache.getCollection("cache_identity").find(new Document("_id", "cluster")).first();
                assertThat(replacementIdentity).containsEntry("authGeneration", oldIdentity.getLong("authGeneration") + 1);
                assertThat(replacementIdentity.getString("cacheIncarnation")).isNotEqualTo(oldIdentity.getString("cacheIncarnation"));
                assertThat(cache.getCollection("pipeline_state").countDocuments()).isZero();
                assertJarHash(firstPlugins, originalHash);
                assertThat(replacementPlugins.resolve(originalHash + ".jar")).doesNotExist();
                var selection = new LinkedHashMap<String, Object>();
                selection.put("scope", "CLUSTER");
                selection.put("pipelineIds", List.of());
                if (resetOperation != null) selection.put("previousOperationId", resetOperation);
                var plan = recovery(control, "plan", selection);
                assertThat(rows(configuration, "pipeline_intents")).containsExactlyInAnyOrderElementsOf(beforeConfirmation);
                assertThat(plan.get("affectedPipelineIds")).isEqualTo(PIPELINES);
                assertThat(plan.get("cacheIncarnation")).isEqualTo(replacementIdentity.getString("cacheIncarnation"));
                confirm(control, plan); recoveryComplete(control, plan);
                if (resetOperation != null) {
                    var business = cache.getCollection("schema_migrations").find(new Document("_id", "business")).first();
                    assertThat(business).containsEntry("installedVersion", 3).containsEntry("phase", "READY");
                    assertThat(business.get("clusterRecoveryPreparation", Document.class)).containsEntry("origin", "HISTORY_RESET");
                }
                for (String pipeline : PIPELINES) {
                    assertThat(configuration.getCollection("pipeline_intents").find(new Document("_id", pipeline)).first())
                            .containsEntry("targetState", "STOPPED");
                    assertThat(control.state(pipeline)).isEmpty();
                }
                assertThat(nest.getCollection("nest_state").countDocuments()).isZero();
                assertThat(cache.getCollection("join_facts").countDocuments()).isZero();
                control.registerConnector("mongodb", originalJar); assertJarHash(replacementPlugins, originalHash);
                control.discoverSchema("input", "mongodb", Map.of("isUri", true, "uri", sourceUri));
                String predecessor = (String) plan.get("operationId");
                for (String pipeline : PIPELINES) {
                    var full = recovery(control, "plan", Map.of("scope", "PIPELINE", "pipelineIds", List.of(pipeline),
                            "previousOperationId", predecessor));
                    assertThat(full.get("preflightCurrent")).isEqualTo(true);
                    var policies = (List<?>) full.get("targetPolicies"); assertThat(policies).hasSize(1);
                    assertThat(((Map<?, ?>) policies.getFirst()).get("policy")).isEqualTo("CLEAR");
                    confirm(control, full); recoveryComplete(control, full); completed(control, pipeline);
                    if (pipeline.equals(PIPELINES.getFirst())) {
                        String waiting = PIPELINES.getLast();
                        assertThat(control.state(waiting)).isEmpty();
                        assertThat(configuration.getCollection("pipeline_intents").find(new Document("_id", waiting)).first())
                                .containsEntry("targetState", "STOPPED");
                        assertThat(targetRows(target, "orders", "id")).isEqualTo(targetBeforeFull);
                    }
                    predecessor = (String) full.get("operationId");
                }
                awaitResults(source, target);
                assertThat(cache.getCollection("source_schemas").countDocuments()).isPositive();
                assertThat(cache.getCollection("derived_schemas").countDocuments()).isPositive();
                assertThat(nest.getCollection("nest_state").countDocuments()).isPositive();
                assertThat(cache.getCollection("join_facts").countDocuments()).isPositive();
                assertJarHash(replacementPlugins, originalHash);
                assertThat(configurationAuthority(configuration)).isEqualTo(authority);
            }
        }
    }

    private record QueueLoss(Document missing, Document survivor) {}

    private static QueueLoss loseOneQueueRoot(MongoDatabase cache) {
        var business = cache.getCollection("schema_migrations").find(new Document("_id", "business")).first();
        assertThat(business).containsEntry("installedVersion", 3).containsEntry("phase", "READY");
        var queue = cache.getCollection("cluster_recovery_queue");
        var original = queue.find(new Document("state", "IDLE")).sort(new Document("_id", 1)).into(new ArrayList<>());
        assertThat(original).hasSize(2);
        var missing = new Document("_id", original.getFirst().get("_id"));
        assertThat(queue.deleteOne(missing).getDeletedCount()).isEqualTo(1);
        return new QueueLoss(missing, original.getLast());
    }

    private static String resetHistory(ControlPlane control, MongoDatabase configuration, MongoDatabase cache,
            MongoDatabase nest, MongoDatabase source, MongoDatabase target, Document oldIdentity, QueueLoss loss) {
        var originalIntents = rows(configuration, "pipeline_intents");
        var originalState = rows(cache, "pipeline_state");
        var sources = dataset(source, "customers", "orders", "order_items");
        var targets = dataset(target, "orders", "joined_orders");
        var ordinary = control.sourceRequest("POST", "/api/storage/recovery/plan",
                Map.of("scope", "CLUSTER", "pipelineIds", List.of()), null, 503);
        assertThat(((Map<?, ?>) JsonReader.parse(ordinary.body())).get("code"))
                .isEqualTo(ControlError.STORAGE_UNAVAILABLE.code());
        var selection = Map.of("scope", "CLUSTER_HISTORY_RESET", "pipelineIds", List.of());
        var unmanaged = cache.getCollection("unmanaged_history_reset_probe");
        var marker = new Document("_id", "retained");
        unmanaged.insertOne(marker);
        var unowned = control.sourceResponse("POST", "/api/storage/recovery/plan", selection, null);
        assertThat(unowned.statusCode()).as("an unknown CACHE namespace prevents reset planning").isBetween(400, 599);
        assertThat(unmanaged.find().first()).isEqualTo(marker);
        unmanaged.drop();
        var originalCacheCatalog = collectionIdentities(cache);
        var originalNestCatalog = collectionIdentities(nest);
        var nestIdentity = nest.getCollection("cache_identity").find(new Document("_id", "operator")).first();
        assertThat(nestIdentity).containsEntry("cacheIncarnation", oldIdentity.getString("cacheIncarnation"));

        var reset = recovery(control, "plan", selection);
        assertThat(reset.get("scope")).isEqualTo("CLUSTER_HISTORY_RESET");
        assertThat(reset.get("phase")).isEqualTo("PLANNED");
        assertThat(reset.get("missingResources")).isEqualTo(List.of("cluster_recovery_queue"));
        assertThat(reset.get("affectedPipelineIds")).isEqualTo(PIPELINES);
        assertThat(((Number) reset.get("cacheDatabaseCount")).intValue()).isEqualTo(2);
        String operation = (String) reset.get("operationId");
        var confirmation = new LinkedHashMap<String, Object>();
        confirmation.put("operationId", operation);
        confirmation.put("planHash", reset.get("planHash"));
        confirmation.put("controlRevision", reset.get("controlRevision"));
        confirmation.put("confirmed", true);
        var withoutIsolation = control.sourceResponse("POST", "/api/storage/recovery/confirm", confirmation, null);
        assertThat(withoutIsolation.statusCode()).as("reset requires explicit old-writer isolation").isBetween(400, 599);
        assertThat(recovery(control, "status", Map.of("operationId", operation)).get("phase")).isEqualTo("PLANNED");
        var queue = cache.getCollection("cluster_recovery_queue");
        assertThat(queue.find(loss.missing()).first()).isNull();
        assertThat(queue.find(new Document("_id", loss.survivor().get("_id"))).first()).isEqualTo(loss.survivor());
        assertThat(rows(configuration, "pipeline_intents")).containsExactlyInAnyOrderElementsOf(originalIntents);
        assertThat(rows(cache, "pipeline_state")).containsExactlyInAnyOrderElementsOf(originalState);
        assertThat(nest.getCollection("nest_state").countDocuments()).isPositive();

        confirmation.put("oldWritersIsolated", true);
        var response = control.sourceResponse("POST", "/api/storage/recovery/confirm", confirmation, null);
        var confirmed = (Map<?, ?>) JsonReader.parse(response.body());
        if (response.statusCode() == 200) {
            assertThat(confirmed.get("operationId")).isEqualTo(operation);
            assertThat(confirmed.get("phase")).isIn("CONFIRMED", "RUNNING", "COMPLETE");
        } else {
            // The exact durable receipt below also covers retirement of the session before the response returns.
            assertThat(response.statusCode()).isIn(401, 503);
            assertThat(confirmed.get("code")).isIn(ControlError.UNAUTHENTICATED.code(), ControlError.STORAGE_UNAVAILABLE.code());
        }
        var configurationRecovery = configuration.getCollection("storage_recovery");
        Await.until("the original reset to publish a new authentication scope", BOUND, () -> {
            var retained = configurationRecovery.find(new Document("_id", "cluster")).first();
            return retained != null && "AUTH_RECOVERY_READY".equals(retained.get("phase"))
                    && Long.valueOf(oldIdentity.getLong("authGeneration") + 1).equals(retained.get("authGeneration"));
        }, () -> String.valueOf(configurationRecovery.find(new Document("_id", "cluster")).first()));
        var retained = configurationRecovery.find(new Document("_id", "cluster")).first();
        var receipt = retained.get("clusterHistoryReset", Document.class);
        assertThat(receipt).containsEntry("step", "COMPLETE");
        assertThat(receipt.get("plan", Document.class)).containsEntry("operationId", operation)
                .containsEntry("planHash", reset.get("planHash")).containsEntry("controlRevision", ((Number) reset.get("controlRevision")).longValue());
        String newIncarnation = retained.getString("cacheIncarnation");
        var replacementNest = nest.getCollection("cache_identity").find(new Document("_id", "operator")).first();
        assertThat(replacementNest).containsEntry("cacheIncarnation", newIncarnation);
        var replacementNestSchema = nest.getCollection("schema_migrations").find(new Document("_id", "operator")).first();
        assertThat(replacementNestSchema).containsEntry("installedVersion", 1).containsEntry("epoch", 1L)
                .containsEntry("operationId", operation).containsEntry("phase", "READY");
        assertThat(collectionIdentities(cache)).isEqualTo(originalCacheCatalog);
        assertThat(collectionIdentities(nest)).isEqualTo(originalNestCatalog);
        assertThat(nest.getCollection("nest_state").countDocuments()).isZero();
        assertThat(dataset(source, "customers", "orders", "order_items")).isEqualTo(sources);
        assertThat(dataset(target, "orders", "joined_orders")).isEqualTo(targets);
        return operation;
    }

    private static Map<String, Object> collectionIdentities(MongoDatabase database) {
        var result = new TreeMap<String, Object>();
        for (var collection : database.listCollections())
            result.put(collection.getString("name"), collection.get("info", Document.class).get("uuid"));
        assertThat(result).isNotEmpty();
        assertThat(result.values()).doesNotContainNull();
        return result;
    }

    private static Map<String, List<Document>> dataset(MongoDatabase database, String... names) {
        var result = new TreeMap<String, List<Document>>();
        for (String name : names)
            result.put(name, database.getCollection(name).find().sort(new Document("_id", 1)).into(new ArrayList<>()));
        return result;
    }

    private static AutoCloseable ownTestDatabases(Map<MongoClient, List<String>> databases) {
        databases.forEach((client, names) -> {
            for (String name : names)
                assertThat(client.getDatabase(name).listCollectionNames().into(new ArrayList<>())).isEmpty();
        });
        return () -> databases.forEach((client, names) -> {
            for (String name : names) client.getDatabase(name).drop();
            assertThat(client.listDatabaseNames().into(new ArrayList<>())).doesNotContainAnyElementsOf(names);
        });
    }

    private RealProcessServer start(String configUri, String cluster, Path plugins) {
        return RealProcessServer.startPrepared(configUri, "127.0.0.1", plugins, port -> List.of(
                "--tapstate.cluster.id=" + cluster, "--tapstate.cluster.node-id=reconstruction-node",
                "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2",
                "--SDK_STATUS_SENDER_ENABLED=false", "--tapstate.connectors.seed-dir=" + work.resolve("no-seeds")));
    }
    private static ControlPlane login(RealProcessServer server) {
        var control = new ControlPlane(server.baseUrl()); control.login(NativeMongoStorageFixture.USER, NativeMongoStorageFixture.PASSWORD);
        return control;
    }
    private static void completed(ControlPlane control, String pipeline) {
        Await.until("the reconstructed bounded run to complete: " + pipeline, BOUND,
                () -> {
                    var state = control.state(pipeline);
                    if (state.filter(PipelineState.FAILED::equals).isPresent())
                        throw new AssertionError("bounded run failed: " + pipeline + " " + control.failure(pipeline));
                    return state.filter(PipelineState.COMPLETED::equals).isPresent();
                },
                () -> "state=" + control.state(pipeline) + ", failure=" + control.failure(pipeline) + ", logs=" + control.logs(pipeline));
    }
    private static Map<?, ?> recovery(ControlPlane control, String action, Map<String, ?> body) {
        return (Map<?, ?>) JsonReader.parse(control.sourceRequest("POST", "/api/storage/recovery/" + action, body, null, 200).body());
    }
    private static void confirm(ControlPlane control, Map<?, ?> plan) {
        recovery(control, "confirm", Map.of("operationId", plan.get("operationId"), "planHash", plan.get("planHash"),
                "controlRevision", plan.get("controlRevision"), "confirmed", true));
    }
    private static void recoveryComplete(ControlPlane control, Map<?, ?> plan) {
        Await.until("the original recovery operation to complete", BOUND,
                () -> "COMPLETE".equals(recovery(control, "status", Map.of("operationId", plan.get("operationId"))).get("phase")),
                () -> recovery(control, "status", Map.of("operationId", plan.get("operationId"))).toString());
    }
    private static void assertJarHash(Path plugins, String hash) throws IOException {
        Path installed = plugins.resolve(hash + ".jar");
        assertThat(installed).isRegularFile();
        try (var input = Files.newInputStream(installed)) {
            assertThat(ContentHash.of(input)).isEqualTo(hash);
        }
    }
    private static Document row(long id) { return new Document("_id", id).append("id", id); }
    private static Map<String, List<Document>> configurationAuthority(MongoDatabase configuration) {
        var result = new TreeMap<String, List<Document>>();
        for (String collection : List.of("storage_binding", "storage_setup", "op_bootstrap", "cluster_identity", "cluster_keys", "users")) {
            var records = configuration.getCollection(collection).find().sort(new Document("_id", 1)).into(new ArrayList<>());
            assertThat(records).isNotEmpty();
            if (collection.equals("cluster_keys")) for (var key : records) {
                assertThat(key.getString("keyId")).isNotBlank();
                assertThat(key.getString("material")).isNotBlank();
                assertThat(key.remove("sourceWriteFence")).isInstanceOf(Long.class);
            }
            result.put(collection, records);
        }
        return result;
    }
    private static List<Document> rows(MongoDatabase database, String table) {
        return database.getCollection(table).find().into(new ArrayList<>());
    }
    private static void awaitResults(MongoDatabase source, MongoDatabase target) {
        var expectedNest = new TreeMap<Long, Object>(); var expectedJoin = new TreeMap<Long, Object>();
        for (var order : rows(source, "orders")) {
            var document = new Document(order);
            document.put("items", rows(source, "order_items").stream().filter(item -> item.getLong("order_id").equals(order.getLong("id"))).toList());
            expectedNest.put(order.getLong("id"), normalized(document));
            var customer = source.getCollection("customers").find(new Document("id", order.getLong("customer_id"))).first();
            expectedJoin.put(order.getLong("id"), normalized(new Document("order_id", order.getLong("id"))
                    .append("customer_name", customer.getString("name")).append("qty", order.getLong("qty"))));
        }
        Await.until("all reconstructed Nest fields and joined values to match current source data", BOUND,
                () -> targetRows(target, "orders", "id").equals(expectedNest)
                        && targetRows(target, "joined_orders", "order_id").equals(expectedJoin),
                () -> "nest=" + targetRows(target, "orders", "id") + ", join=" + targetRows(target, "joined_orders", "order_id"));
    }
    private static Map<Long, Object> targetRows(MongoDatabase target, String table, String key) {
        var result = new TreeMap<Long, Object>();
        for (var row : rows(target, table)) {
            if (!(row.get(key) instanceof Number number)) throw new AssertionError("target row lacks its declared key: " + row);
            assertThat(result.put(number.longValue(), normalized(row))).isNull();
        }
        return result;
    }
    private static Object normalized(Object value) {
        if (value instanceof Map<?, ?> map) {
            var result = new TreeMap<String, Object>();
            map.forEach((key, item) -> { if (!"_id".equals(key)) result.put(String.valueOf(key), normalized(item)); });
            return result;
        }
        if (value instanceof List<?> list) return list.stream().map(ThreeLayerCacheReconstructionIT::normalized)
                .sorted(Comparator.comparing(Object::toString)).toList();
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long)
            return ((Number) value).longValue();
        return value;
    }
    private static Map<String, String> resources(String sourceUri, String nestDatabase) {
        var result = new LinkedHashMap<String, String>();
        result.put("input.tap.yml", """
                version: tapstate/v1
                kind: source
                id: input
                connector: mongodb
                config: { isUri: true, uri: "%s" }
                mode: cdc
                tables: [ orders, order_items, customers ]
                """.formatted(sourceUri));
        result.put("nest_rebuild.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: nest_rebuild
                source: [ { id: input, srs: true } ]
                settings: { read_mode: snapshot_only }
                transforms:
                  - id: order_doc
                    type: nest
                    from: { o: orders, i: order_items }
                    %sroot:
                      from: o
                      key: [ id ]
                      embed:
                        - { from: i, on: { order_id: id }, as: array, path: items, arrayKey: [ id ] }
                serve:
                  from: order_doc
                  sync:
                    - source: views
                      on_full_load: clear
                """.formatted(nestDatabase == null ? "" : "state: { database: " + nestDatabase + " }\n    "));
        result.put("join_rebuild.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: join_rebuild
                source: [ { id: input, srs: false } ]
                settings: { read_mode: snapshot_only }
                transforms:
                  - id: widened
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      SELECT o._id AS order_id, c.name AS customer_name, o.qty AS qty
                      FROM o JOIN c ON o.customer_id = c._id
                view:
                  id: joined_orders
                  from: widened
                  primary_key: order_id
                  on_full_load: clear
                """);
        return result;
    }
    private static MongoDBContainer mongo() {
        return new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withCreateContainerCmdModifier(command -> command.getHostConfig().withMemory(768L * 1024 * 1024).withNanoCPUs(1_000_000_000L));
    }
}
