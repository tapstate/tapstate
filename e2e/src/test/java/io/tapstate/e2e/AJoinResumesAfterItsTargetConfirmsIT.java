package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.spi.store.IoError;
import org.bson.Document;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** The specification vocabulary cannot read load confirmations or the restarted run's snapshot count. */
class AJoinResumesAfterItsTargetConfirmsIT {

    private static final String PIPELINE = "join_resume";
    private static final Duration BOUND = Duration.ofSeconds(60);

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aRestartSkipsBothJoinedTablesOnceTheirRowsHaveLanded(Tiers tier, @TempDir Path directory)
            throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n");
        FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,7\n");
        try (PreparedNativeStore storage = PreparedNativeStore.create();
             ServerHandle server = tier.launch(storage); FileEndpoints files = new FileEndpoints()) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(workspace(source, target));
            control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            EndpointAddress destination = EndpointAddress.uri(target.toString());
            awaitJoined(files, destination, 7L);
            Await.until("both joined loads to be confirmed by the target", BOUND,
                    () -> control.snapshotTables(PIPELINE).keySet().containsAll(List.of("orders", "customers"))
                            && control.snapshotTables(PIPELINE).values().stream().allMatch(reading -> reading.landed()),
                    () -> "snapshot=" + control.snapshotTables(PIPELINE)
                            + ", position=" + control.positionReading(PIPELINE));
            control.stop(PIPELINE, false);
            Await.until("the pipeline to stop with its positions kept", BOUND,
                    () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> String.valueOf(control.state(PIPELINE)));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the replacement run to start", BOUND,
                    () -> control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent(),
                    () -> String.valueOf(control.state(PIPELINE)));

            // This connector's tail emits inserts. New rows on both inputs prove the replacement is live.
            FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,7\n2,8\n");
            FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n12,2\n");
            Await.until("a new order to join a customer inserted after the restart", BOUND,
                    () -> files.count(destination, "orders") == 3
                            && files.fetch(destination, "orders", Map.of("id", 12L))
                                    .map(row -> row.get("seq") instanceof Number number && number.longValue() == 8L)
                                    .orElse(false),
                    () -> "new order=" + files.fetch(destination, "orders", Map.of("id", 12L)));
            Await.until("the replacement's snapshot reading to be published", BOUND,
                    () -> control.snapshotRowsRead(PIPELINE).keySet().containsAll(List.of("orders", "customers")),
                    () -> String.valueOf(control.snapshotRowsRead(PIPELINE)));
            assertThat(control.snapshotRowsRead(PIPELINE))
                    .as("the replacement reads neither joined table's completed snapshot again")
                    .containsEntry("orders", 0L).containsEntry("customers", 0L);
        }
    }

    @org.junit.jupiter.api.Test
    void refuseOnlyAmbiguousRetainedJoinKeysBeforeRestart(@TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n");
        FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,7\n");
        try (var storage = PreparedNativeStore.create(); var files = new FileEndpoints();
                var client = com.mongodb.client.MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            var resources = workspace(source, target);
            resources.compute("src.tap.yml", (key, yaml) -> yaml.replace("config: {", "config: { orders_double: seq, customers_double: id,"));
            control.apply(resources);
            control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID,
                    Map.of("uri", source.toString(), "orders_double", "seq", "customers_double", "id"));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            var destination = EndpointAddress.uri(target.toString());
            awaitJoined(files, destination, 7L);
            Await.until("both snapshots to land", BOUND, () -> {
                var tables = control.snapshotTables(PIPELINE);
                return tables.size() == 2 && tables.values().stream().allMatch(t -> t.landed());
            }, () -> control.snapshotTables(PIPELINE).toString());
            control.stop(PIPELINE, false);
            Await.until("the writer to stop", BOUND, () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> control.failure(PIPELINE).toString());
            var scope = NativePipelineScopes.current(storage, PIPELINE);
            var db = client.getDatabase(storage.cacheDatabase());
            var facts = SystemCollections.CACHE_JOIN_FACTS.on(db);
            var filter = new Document("_id.placement.scope", NativePipelineScopes.document(scope));
            var legacy = legacyNumber();
            var raw = new Document("type", "converted")
                    .append("value", java.util.Arrays.asList(legacy, null, "TapRawValue", null, null));
            // A legacy value in a non-key field must not prevent resuming real Double keys.
            assertThat(facts.updateOne(filter, new Document("$push",
                    new Document("state.payload.fields", new Document("$each", List.of(
                            List.of("unrelated", legacy), List.of("wrapped", raw)))))).getModifiedCount()).isOne();
            for (int restart = 0; restart < 2; restart++) {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the typed keys to resume", BOUND, () -> control.state(PIPELINE).filter(PipelineState.RUNNING::equals).isPresent(),
                        () -> control.failure(PIPELINE).toString());
                control.stop(PIPELINE, false);
                Await.until("the resumed writer to stop", BOUND, () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.failure(PIPELINE).toString());
                assertThat(NativePipelineScopes.current(storage, PIPELINE)).isEqualTo(scope);
            }
            var rows = facts.find(filter).into(new java.util.ArrayList<>());
            assertThat(rows).hasSize(2);
            var row = rows.getLast();
            var payload = row.get("state", Document.class).get("payload", Document.class);
            var fields = payload.getList("fields", List.class);
            var foreign = fields.stream().filter(field -> field.getFirst().equals("seq")).findFirst().orElseThrow();
            int index = fields.indexOf(foreign);
            assertThat(((Document) foreign.getLast()).getList("value", Object.class).get(2)).isEqualTo("ExactNumber");
            var nested = new Document("type", "map").append("value", List.of(List.of("key", List.of(legacy))));
            for (var value : List.of(raw, legacy, nested)) {
                assertThat(facts.updateOne(new Document("_id", row.get("_id")), new Document("$set",
                        new Document("state.payload.fields." + index + ".1", value))).getModifiedCount()).isOne();
                assertRefusedWithoutProgress(control, storage, db);
            }
            assertThat(files.count(destination, "orders")).isEqualTo(2);

            // Only the placement version is old. Restore the original, unambiguous key.
            var key = new Document("_id", row.get("_id"));
            var old = new Document(row).append("formatVersion", 3);
            assertThat(facts.replaceOne(key, old).getModifiedCount()).isOne();
            assertRefusedWithoutProgress(control, storage, db);
            assertThat(facts.find(key).first()).isEqualTo(old);
            awaitJoined(files, destination, 7L);

            control.stop(PIPELINE, true);
            var next = NativePipelineScopes.awaitCleared(control, storage, scope, BOUND);
            awaitJoined(files, destination, 7L);
            FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,17\n");
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            awaitJoined(files, destination, 17L);
            assertThat(NativePipelineScopes.current(storage, PIPELINE)).isEqualTo(next);
            var rebuilt = new Document("_id.placement.scope", NativePipelineScopes.document(next));
            Await.until("the new generation to retain both rebuilt facts", BOUND,
                    () -> facts.countDocuments(new Document(rebuilt).append("formatVersion", 4)) == 2,
                    () -> control.failure(PIPELINE).toString());
        }
    }

    private static Document legacyNumber() {
        return new Document("type", "converted")
                .append("value", java.util.Arrays.asList(1d, null, "TapNumberValue", null, null));
    }

    private static void assertRefusedWithoutProgress(ControlPlane control, PreparedNativeStore storage,
            com.mongodb.client.MongoDatabase db) {
        var before = NativePipelineScopes.intent(storage, PIPELINE);
        var checkpoint = SystemCollections.CACHE_PIPELINE_STATE.on(db);
        var saved = new Document("_id", PIPELINE);
        var position = checkpoint.find(saved).first();
        assertThat(position).isNotNull();
        var refused = control.startExpectingRefusal(PIPELINE);
        assertThat(refused.status()).isEqualTo(409);
        assertThat(refused.code()).isEqualTo(IoError.JOIN_STATE_REBUILD_REQUIRED.code());
        assertThat(refused.params()).containsExactly(Map.entry("pipeline", PIPELINE));
        assertThat(NativePipelineScopes.intent(storage, PIPELINE)).isEqualTo(before);
        // A concurrent observation can advance the write fence without committing a checkpoint.
        var current = checkpoint.find(saved).first();
        assertThat(current).isNotNull();
        assertThat(current.getLong("runtimeWriteFence")).isGreaterThanOrEqualTo(position.getLong("runtimeWriteFence"));
        position.remove("runtimeWriteFence");
        current.remove("runtimeWriteFence");
        assertThat(current).isEqualTo(position);
    }

    enum RetainedState { OLD_FORMAT, AMBIGUOUS_KEY, INVALID_VERSION }

    // Keep a RUNNING intent across process death. The old writer has exited before state is replaced.
    @ParameterizedTest
    @EnumSource(RetainedState.class)
    void takeoverRefusesLegacyJoinStateBeforeAdvancingTheConsumer(RetainedState retained, @TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        Path plugins = Files.createDirectory(directory.resolve("plugins"));
        FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n");
        FileEndpoints.replaceTable(source.resolve("customers.csv"), "id,seq\n1,7\n");
        var destination = EndpointAddress.uri(target.toString());
        try (var storage = PreparedNativeStore.create(); var files = new FileEndpoints();
                var client = com.mongodb.client.MongoClients.create(storage.cacheUri());
                var documents = new NativeSrsDocuments(storage)) {
            try (var server = Tiers.REAL_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
                control.apply(workspace(source, target));
                control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                awaitJoined(files, destination, 7L);
                Await.until("both snapshot positions to be durable", BOUND, () -> {
                    var tables = control.snapshotTables(PIPELINE);
                    return tables.size() == 2 && tables.values().stream().allMatch(t -> t.landed());
                }, () -> control.snapshotTables(PIPELINE).toString());
            }
            var scope = NativePipelineScopes.current(storage, PIPELINE);
            var key = documents.pipelineMembership(PIPELINE, "src").get("_id", Document.class);
            String chain = key.getString("chain");
            String consumer = key.getString("consumer");
            var before = documents.consumerOffset(chain, consumer);
            assertThat(before).isNotNull();
            boolean ambiguousKey = retained == RetainedState.AMBIGUOUS_KEY;
            var resource = ambiguousKey ? SystemCollections.CACHE_JOIN_DIMENSIONS : SystemCollections.CACHE_JOIN_WRITERS;
            var table = resource.on(client.getDatabase(storage.cacheDatabase()));
            var filter = new Document("_id.placement.scope", NativePipelineScopes.document(scope));
            Document legacy;
            if (retained == RetainedState.INVALID_VERSION) {
                legacy = new Document("formatVersion", 4L);
            } else if (ambiguousKey) {
                legacy = new Document("state.payload.fields", List.of(List.of("id", legacyNumber()), List.of("seq", 7L)));
            } else {
                var stream = new java.io.ByteArrayOutputStream();
                try (var out = new java.io.ObjectOutputStream(stream)) { out.writeObject(1L); }
                legacy = new Document("formatVersion", 1).append("state", new org.bson.types.Binary(stream.toByteArray()));
            }
            long replaced = table.updateMany(filter, new Document("$set", legacy)).getModifiedCount();
            assertThat(replaced).isPositive();
            FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n12,1\n");
            try (var server = Tiers.REAL_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the replacement to report the retained format", BOUND,
                        () -> control.failure(PIPELINE).isPresent(), () -> control.state(PIPELINE).toString());
                var failure = control.failure(PIPELINE).orElseThrow();
                if (retained == RetainedState.INVALID_VERSION) {
                    assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
                    assertThat(failure.params()).containsOnly(Map.entry("id", PIPELINE), Map.entry("field", "join-state-version"));
                } else {
                    assertThat(failure.code()).isEqualTo(IoError.JOIN_STATE_REBUILD_REQUIRED.code());
                    assertThat(failure.params()).containsExactly(Map.entry("pipeline", PIPELINE));
                }
                assertThat(documents.consumerOffset(chain, consumer)).isEqualTo(before);
                var unchanged = new Document(filter);
                unchanged.putAll(legacy);
                assertThat(table.countDocuments(unchanged)).isEqualTo(replaced);
                assertThat(NativePipelineScopes.current(storage, PIPELINE)).isEqualTo(scope);
                assertThat(files.count(destination, "orders")).isEqualTo(2);
            }
        }
    }

    static void awaitJoined(FileEndpoints files, EndpointAddress destination, long sequence) {
        Await.until("both orders to carry the current customer value", BOUND,
                () -> files.count(destination, "orders") == 2
                        && List.of(10L, 11L).stream().allMatch(id -> files.fetch(destination, "orders", Map.of("id", id))
                                .map(row -> row.get("seq") instanceof Number number && number.longValue() == sequence)
                                .orElse(false)),
                () -> "order 10=" + files.fetch(destination, "orders", Map.of("id", 10L))
                        + ", order 11=" + files.fetch(destination, "orders", Map.of("id", 11L)));
    }

    static Map<String, String> workspace(Path source, Path target) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put("src.tap.yml", """
                version: tapstate/v1
                kind: source
                id: src
                connector: %s
                config: { uri: "%s" }
                mode: cdc
                tables: [ orders, customers ]
                """.formatted(E2eConnectorJar.CONNECTOR_ID, source));
        resources.put("target.tap.yml", Workspaces.targetYaml("target", target));
        resources.put("pipeline.tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: join_resume
                source: [ { id: src, srs: true } ]
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: joined
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      SELECT o.id AS id, c.seq AS seq
                      FROM o JOIN c ON o.seq = c.id
                serve:
                  from: joined
                  sync: [ { id: out, source: target } ]
                """);
        return resources;
    }
}
