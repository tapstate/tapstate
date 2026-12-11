package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** A server restart over a MongoDB NEST pipeline whose quiet table saved an old epoch boundary. */
class AQuietNestTableResumesAfterRestartIT {
    private static final String PIPELINE = "quiet_nest";
    private static final String SOURCE = "quiet_nest_source";
    private static final String VIEW = "quiet_nest_orders";
    private static final String QUIET = "items";
    private static final long OLD_BOUNDARY_SEQUENCE = 140737488355326L;
    private static final Duration WAIT = Duration.ofSeconds(60);

    @BeforeAll
    static void prerequisites() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
    }

    @Test
    void aQuietTablesFirstChangeReachesTheNestAfterServerRestart(@TempDir Path plugins) throws Exception {
        String uri = SharedMongo.replicaSetUrl("quiet_nest_input");
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var documents = new NativeSrsDocuments(storage)) {
            var target = EndpointAddress.uri(storage.masterUri());
            String chain;
            String consumer;
            try (var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                mongo.seed(input, "orders", List.of(Map.of("id", 1, "customer", "seed")));
                mongo.seed(input, QUIET, List.of(Map.of("id", 1, "order_id", 1, "sku", "snapshot")));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = workspace(uri);
                control.apply(Map.of(SOURCE + ".tap.yml", resources.get(SOURCE + ".tap.yml")));
                control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri));
                control.apply(resources);
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("both NEST snapshots to land", WAIT, () -> {
                    var snapshots = control.snapshotTables(PIPELINE);
                    return snapshots.size() == 2 && snapshots.values().stream().allMatch(TableSnapshot::landed)
                            && items(mongo, target).equals(List.of("snapshot"));
                }, () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                var key = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                chain = key.getString("chain");
                consumer = key.getString("consumer");
            }

            assertThat(documents.largestSequence(chain, QUIET)).isEqualTo(-1L);
            assertThat(documents.consumerReadSeq(chain, consumer, QUIET)).isEqualTo(-1L);
            restoreOldEpochBoundary(storage, documents.consumerOffset(chain, consumer));
            try (var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the restarted NEST to resume or report its failure", WAIT,
                        () -> control.state(PIPELINE).filter(state -> state == PipelineState.RUNNING
                                || state == PipelineState.FAILED).isPresent(), () -> control.failure(PIPELINE).toString());
                assertThat(control.state(PIPELINE)).as("recovery outcome: %s", control.failure(PIPELINE))
                        .contains(PipelineState.RUNNING);
                assertThat(items(mongo, target)).containsExactly("snapshot");
                mongo.insert(input, QUIET, List.of(Map.of("id", 2, "order_id", 1, "sku", "first-cdc")));
                Await.until("the quiet table's first CDC change to reach the existing document", WAIT,
                        () -> items(mongo, target).contains("first-cdc"),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(items(mongo, target)).containsExactlyInAnyOrder("snapshot", "first-cdc");
                assertThat(control.state(PIPELINE)).contains(PipelineState.RUNNING);
            }
        }
    }


    @Test
    void appendRootRendersOrderedSharedLogChangesAndContinuesFromColdState(@TempDir Path plugins) throws Exception {
        String uri = SharedMongo.replicaSetUrl("append_nest_input");
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var documents = new NativeSrsDocuments(storage)) {
            var target = EndpointAddress.uri(storage.masterUri());
            String chain;
            String consumer;
            try (var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                mongo.seed(input, "orders", List.of(Map.of("id", 101, "note", "original")));
                mongo.seed(input, QUIET, List.of(Map.of("id", 42, "order_id", 101, "sku", "one")));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = new java.util.LinkedHashMap<>(workspace(uri));
                resources.compute(PIPELINE + ".tap.yml", (file, yaml) -> yaml.replace(
                        "      from: o\n", "      from: o\n      mode: append\n"));
                control.apply(Map.of(SOURCE + ".tap.yml", resources.get(SOURCE + ".tap.yml")));
                control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri));
                control.apply(resources);
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the snapshot root and child to land", WAIT, () -> {
                    var snapshots = control.snapshotTables(PIPELINE);
                    return snapshots.size() == 2 && snapshots.values().stream().allMatch(TableSnapshot::landed)
                            && items(mongo, target).equals(List.of("one"));
                }, () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                var membership = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                chain = membership.getString("chain");
                consumer = membership.getString("consumer");

                mongo.update(input, "orders", Map.of("id", 101), Map.of("note", "edited"));
                Await.until("the first shared-log change to render the old child", WAIT, () ->
                        onlyRoot(mongo, target).getString("note").equals("edited")
                        && items(mongo, target).equals(List.of("one"))
                        && documents.consumerReadSeq(chain, consumer, "orders") >= 0,
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));

                mongo.update(input, QUIET, Map.of("id", 42), Map.of("sku", "two"));
                Await.until("the next shared-log change to render the new child", WAIT, () ->
                        items(mongo, target).equals(List.of("two"))
                        && documents.consumerReadSeq(chain, consumer, QUIET) >= 0,
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(onlyRoot(mongo, target).getString("note")).isEqualTo("edited");
            }
            try (var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the append root to resume", WAIT,
                        () -> control.state(PIPELINE).filter(state -> state == PipelineState.RUNNING
                                || state == PipelineState.FAILED).isPresent(), () -> control.failure(PIPELINE).toString());
                assertThat(control.state(PIPELINE)).as("recovery outcome: %s", control.failure(PIPELINE))
                        .contains(PipelineState.RUNNING);
                mongo.update(input, QUIET, Map.of("id", 42), Map.of("sku", "three"));
                Await.until("the restarted NEST to update the retained root", WAIT, () ->
                        items(mongo, target).equals(List.of("three"))
                        && documents.consumerReadSeq(chain, consumer, QUIET) >= 1,
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(onlyRoot(mongo, target).getString("note")).isEqualTo("edited");
            }
        }
    }

    @Test
    void sharedLookupKeepsTheExistingWinnerAndDeletionForTheSameRelation(@TempDir Path plugins) throws Exception {
        String uri = SharedMongo.replicaSetUrl("nest_lookup_winner");
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var documents = new NativeSrsDocuments(storage); var client = MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
            var target = EndpointAddress.uri(storage.masterUri());
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            mongo.seed(input, "orders", List.of(Map.of("id", 1, "customer_code", "X", "customer_id", 41, "fallback_id", 99)));
            mongo.seed(input, "customers", List.of(Map.of("_id", 41, "id", 41, "code", "X", "name", "A")));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var source = workspace(uri).get(SOURCE + ".tap.yml")
                    .replace("isUri: true,", "isUri: true, preImage: true,")
                    .replace("tables: [ orders, items ]", "tables: [ orders, customers ]");
            var pipeline = workspace(uri).get(PIPELINE + ".tap.yml")
                    .replace("srs: true", "srs: true, nodeConfig: { preImage: true }")
                    .replace("i: items", "c: customers")
                    .replace("- { from: i, on: { order_id: id }, as: array, path: items, arrayKey: [ id ] }", """
                            - { from: c, on: { _id: customer_id }, as: object, path: by_id }
                                    - { from: c, on: { code: customer_code }, as: object, path: by_code, orOn: [ { _id: fallback_id } ] }""");
            control.apply(Map.of(SOURCE + ".tap.yml", source));
            control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri, "preImage", true));
            control.apply(Map.of(SOURCE + ".tap.yml", source, PIPELINE + ".tap.yml", pipeline));

            var cache = client.getDatabase(storage.cacheDatabase());
            var replicaReads = new Document("command.find", new Document("$regex", "^sr_"))
                    .append("command.hint._id", 1);
            cache.runCommand(new Document("profile", 1).append("filter", replicaReads));
            try {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                awaitCustomer(control, mongo, target, "by_id", "A");
                awaitCustomer(control, mongo, target, "by_code", "A");

                var key = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                String chain = key.getString("chain");
                String consumer = key.getString("consumer");
                mongo.insert(input, "customers", List.of(Map.of("_id", 42, "id", 42, "code", "X", "name", "B")));
                awaitCustomer(control, mongo, target, "by_code", "B");
                assertThat(customer(mongo, target, "by_id")).isEqualTo("A");

                mongo.delete(input, "customers", Map.of("id", 42));
                awaitCustomer(control, mongo, target, "by_code", null);
                Await.until("the delete to be durably consumed", WAIT,
                        () -> documents.consumerOffset(chain, consumer).getList("ringDoneThrough", Document.class).stream()
                                .anyMatch(row -> "customers".equals(row.getString("table"))
                                        && row.get("sequence", Number.class).longValue() >= 1),
                        () -> control.failure(PIPELINE).toString());
                assertThat(customer(mongo, target, "by_id")).isEqualTo("A");
                assertThat(mongo.documents(input, "customers")).singleElement()
                        .satisfies(row -> assertThat(row).containsEntry("name", "A"));

                mongo.update(input, "customers", Map.of("id", 41), Map.of("name", "A2"));
                awaitCustomer(control, mongo, target, "by_code", "A2");
                awaitCustomer(control, mongo, target, "by_id", "A2");
                long lookups = cache.getCollection("system.profile").find(replicaReads).into(new java.util.ArrayList<>()).stream()
                        .map(row -> row.get("command", Document.class).get("filter", Document.class))
                        .filter(filter -> filter.get("_id") instanceof Document predicate && predicate.containsKey("$eq"))
                        .count();
                System.out.printf("Indexed SRS lookup commands: %d%n", lookups);
                assertThat(lookups).isPositive();
            } finally {
                cache.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    private static String customer(MongoEndpoints mongo, EndpointAddress target, String path) {
        var rows = mongo.documents(target, VIEW);
        if (rows.isEmpty()) return null;
        var row = rows.getFirst().get(path, Document.class);
        return row == null ? null : row.getString("name");
    }

    private static void awaitCustomer(ControlPlane control, MongoEndpoints mongo, EndpointAddress target,
            String path, String expected) throws Exception {
        Await.until(path + " to show " + expected, WAIT,
                () -> java.util.Objects.equals(customer(mongo, target, path), expected),
                () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
    }

    private static Document onlyRoot(MongoEndpoints mongo, EndpointAddress target) {
        var rows = mongo.documents(target, VIEW);
        assertThat(rows).hasSize(1);
        return rows.getFirst();
    }

    private static void restoreOldEpochBoundary(PreparedNativeStore storage, Document row) {
        // Replay the previous writer's version-one BSON output after the original server has stopped.
        var progress = row.get("progress", Document.class);
        long epoch = progress.getLong("snapshotEpoch");
        var boundary = new Document("epoch", epoch).append("sequence", OLD_BOUNDARY_SEQUENCE);
        tableEntry(progress, "sinkAckedByTable").put("position", new Document(boundary).append("token", null));
        tableEntry(row, "ringDoneThrough").put("sequence", OLD_BOUNDARY_SEQUENCE);
        var writers = tableEntry(row.get("writerRun", Document.class), "progress").getList("writers", Document.class);
        for (var writer : writers) writer.put("durableThrough", boundary);
        row.remove("contentHash");
        row.put("contentHash", CanonicalHash.ofText(row.toJson()));
        try (var client = MongoClients.create(storage.cacheUri())) {
            assertThat(SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(client.getDatabase(storage.cacheDatabase()))
                    .replaceOne(new Document("_id", row.get("_id")), row).getMatchedCount()).isOne();
        }
    }

    private static Document tableEntry(Document row, String field) {
        return row.getList(field, Document.class).stream().filter(entry -> QUIET.equals(entry.getString("table")))
                .findFirst().orElseThrow();
    }

    private static List<String> items(MongoEndpoints mongo, EndpointAddress target) {
        var rows = mongo.documents(target, VIEW);
        if (rows.isEmpty()) return List.of();
        assertThat(rows).hasSize(1);
        return rows.getFirst().getList("items", Document.class, List.of()).stream().map(item -> item.getString("sku")).toList();
    }

    private static Map<String, String> workspace(String uri) {
        return Map.of(SOURCE + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: quiet_nest_source
                connector: mongodb
                config: { isUri: true, uri: "%s" }
                mode: cdc
                tables: [ orders, items ]
                """.formatted(uri), PIPELINE + ".tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: quiet_nest
                source: [ { id: quiet_nest_source, srs: true } ]
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: order_doc
                    type: nest
                    from: { o: orders, i: items }
                    root:
                      from: o
                      key: [ id ]
                      embed:
                        - { from: i, on: { order_id: id }, as: array, path: items, arrayKey: [ id ] }
                view:
                  id: quiet_nest_orders
                  from: order_doc
                  primary_key: id
                """);
    }
}
