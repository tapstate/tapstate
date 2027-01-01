package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Filters;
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
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

/** The specification vocabulary cannot read load confirmations or the restarted run's snapshot count. */
class AJoinResumesAfterItsTargetConfirmsIT {

    private static final String PIPELINE = "join_resume";
    private static final Duration BOUND = Duration.ofSeconds(60);

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    // Endpoint matchers cannot tell whether each new fact required a separate CACHE commit.
    @Test
    void aSingleWriterSnapshotCommitsNewFactsInBatches(@TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        int facts = 32;
        try (var storage = PreparedNativeStore.create(); var server = Tiers.IN_PROCESS.launch(storage);
                var files = new FileEndpoints(); var client = MongoClients.create(storage.cacheUri())) {
            var input = EndpointAddress.uri(source.toString());
            files.seed(input, "orders", SeedRows.generated(facts));
            var customers = SeedRows.generated(facts - 1);
            customers.forEach(row -> row.put("seq", 100L + (long) row.get("id")));
            files.seed(input, "customers", customers);
            var control = prepareSnapshot(directory, storage, server, workspace(source, target),
                    Map.of("uri", source.toString()));

            var mirrors = SystemCollections.CACHE_JOIN_FACTS.on(client.getDatabase(storage.cacheDatabase()));
            var inserts = Aggregates.match(Filters.eq("operationType", "insert"));
            try (var changes = mirrors.watch(List.of(inserts)).maxAwaitTime(250, TimeUnit.MILLISECONDS).cursor()) {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the snapshot Join to complete", BOUND,
                        () -> control.state(PIPELINE).filter(PipelineState.COMPLETED::equals).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
                var destination = EndpointAddress.uri(target.toString());
                assertThat(files.count(destination, "orders")).isEqualTo(customers.size());
                for (var customer : customers) {
                    assertThat(files.fetch(destination, "orders", Map.of("id", customer.get("id")))).contains(customer);
                }

                var commits = new LinkedHashMap<List<Object>, Integer>();
                for (var change = changes.tryNext(); change != null; change = changes.tryNext()) {
                    commits.merge(List.of(change.getLsid(), change.getTxnNumber()), 1, Integer::sum);
                }
                assertThat(commits.values().stream().mapToInt(Integer::intValue).sum()).isEqualTo(facts);
                assertThat(commits.size()).as("CACHE transactions for %d new facts", facts).isLessThan(facts);
            }
        }
    }

    // The specification cannot refuse one CACHE batch or inspect the writer's confirmation.
    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void aRefusedIndexBatchKeepsItsStorageDiagnosticAndLeavesFactsUnconfirmed(
            int batchSize, @TempDir Path directory) throws Exception {
        Path source = Files.createDirectory(directory.resolve("source"));
        Path target = Files.createDirectory(directory.resolve("target"));
        try (var mongo = NetworkedMongo.startForHostWithTestCommands(); var storage = PreparedNativeStore.createOn(mongo);
                var server = Tiers.IN_PROCESS.launch(storage); var files = new FileEndpoints();
                var client = MongoClients.create(storage.cacheUri())) {
            var input = EndpointAddress.uri(source.toString());
            files.seed(input, "orders", SeedRows.generated(32));
            files.seed(input, "customers", SeedRows.generated(32));
            // Keep customer rows from splitting the first order batch. A left join can still emit unmatched orders.
            var holds = new Holds(directory.resolve("holds"));
            var resources = workspace(source, target);
            resources.compute("src.tap.yml", (key, yaml) -> yaml.replace("config: {",
                    "config: { hold: \"%s\",".formatted(holds.directory())));
            resources.compute("pipeline.tap.yml", (key, yaml) -> yaml
                    .replace("FROM o JOIN c", "FROM o LEFT JOIN c")
                    .replace("type: join", "type: join\n    execution: { batch: { max_records: %d, max_wait: 60s } }"
                            .formatted(batchSize)));
            var control = prepareSnapshot(directory, storage, server, resources,
                    Map.of("uri", source.toString(), "hold", holds.directory().toString()));
            var cache = client.getDatabase(storage.cacheDatabase());
            var indexes = SystemCollections.CACHE_JOIN_INDEXES.on(cache);
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("update"))
                            .append("namespace", indexes.getNamespace().getFullName()).append("errorCode", 2)));

            holds.read("customers");
            try {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the snapshot Join to report the refused index write", BOUND,
                        () -> control.state(PIPELINE).filter(PipelineState.FAILED::equals).isPresent(),
                        () -> control.pipelineStatus(PIPELINE).toString());
            } finally {
                holds.releaseRead("customers");
            }
            assertThat(SystemCollections.CACHE_JOIN_FACTS.on(cache).countDocuments())
                    .as("facts saved before the first index write").isEqualTo(batchSize);
            assertThat(indexes.countDocuments()).isZero();
            assertThat(SystemCollections.CACHE_JOIN_WRITERS.on(cache).countDocuments()).isZero();
            assertThat(files.count(EndpointAddress.uri(target.toString()), "orders")).isZero();
            assertThat(control.failure(PIPELINE)).contains(new ControlPlane.Failure(
                    IoError.STORE_UNAVAILABLE.code(), Map.of("detail", "MongoCommandException code=2")));
        }
    }

    private static ControlPlane prepareSnapshot(Path directory, PreparedNativeStore storage, ServerHandle server,
            Map<String, String> resources, Map<String, Object> sourceSettings) throws Exception {
        var control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
        resources.compute("pipeline.tap.yml", (key, yaml) -> yaml
                .replace("[ { id: src, srs: true } ]", "src")
                .replace("snapshot_and_cdc", "snapshot_only"));
        control.apply(resources);
        control.discoverSchema("src", E2eConnectorJar.CONNECTOR_ID, sourceSettings);
        return control;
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

    // Keep a RUNNING intent across process death. The old writer has exited before state is replaced.
    @org.junit.jupiter.api.Test
    void takeoverRefusesLegacyJoinStateBeforeAdvancingTheConsumer(@TempDir Path directory) throws Exception {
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
            var table = SystemCollections.CACHE_JOIN_WRITERS.on(client.getDatabase(storage.cacheDatabase()));
            var filter = new Document("_id.placement.scope", NativePipelineScopes.document(scope));
            var stream = new java.io.ByteArrayOutputStream();
            try (var out = new java.io.ObjectOutputStream(stream)) { out.writeObject(1L); }
            var legacy = new Document("formatVersion", 1).append("state", new org.bson.types.Binary(stream.toByteArray()));
            long replaced = table.updateMany(filter, new Document("$set", legacy)).getModifiedCount();
            assertThat(replaced).isPositive();
            FileEndpoints.replaceTable(source.resolve("orders.csv"), "id,seq\n10,1\n11,1\n12,1\n");
            try (var server = Tiers.REAL_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the replacement to report the retained format", BOUND,
                        () -> control.failure(PIPELINE).isPresent(), () -> control.state(PIPELINE).toString());
                assertThat(control.failure(PIPELINE).orElseThrow().code()).isEqualTo(IoError.JOIN_STATE_REBUILD_REQUIRED.code());
                assertThat(documents.consumerOffset(chain, consumer)).isEqualTo(before);
                assertThat(table.countDocuments(new Document(filter).append("formatVersion", 1))).isEqualTo(replaced);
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
