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
                }, () -> {
                    var membership = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                    var offset = documents.consumerOffset(membership.getString("chain"), membership.getString("consumer"));
                    try (var client = MongoClients.create(storage.cacheUri())) {
                        var counts = SystemCollections.CACHE_SNAPSHOT_COUNTS.on(client.getDatabase(storage.cacheDatabase()));
                        return control.failure(PIPELINE) + " " + mongo.documents(target, VIEW) + " " + control.snapshotTables(PIPELINE)
                                + " durable=" + offset.get("progress", Document.class).get("snapshotCompletedTables")
                                + " counts=" + counts.find().into(new java.util.ArrayList<>());
                    }
                });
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
                var profile = cache.getCollection("system.profile");
                long before = profile.countDocuments(replicaReads);
                mongo.update(input, "orders", Map.of("id", 1), Map.of("note", "redrawn"));
                Await.until("the root edit using both references to be acknowledged", WAIT,
                        () -> "redrawn".equals(onlyRoot(mongo, target).getString("note"))
                                && documents.consumerOffset(chain, consumer).getList("ringDoneThrough", Document.class).stream()
                                        .anyMatch(entry -> "orders".equals(entry.getString("table"))
                                                && entry.getLong("sequence") >= 0),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(customer(mongo, target, "by_id")).isEqualTo("A");
                assertThat(customer(mongo, target, "by_code")).isEqualTo("A");
                // The replica writer also probes its predecessor with an unrelated $in query.
                var reads = profile.find(replicaReads).skip(Math.toIntExact(before)).into(new java.util.ArrayList<>()).stream()
                        .map(command -> command.get("command", Document.class).get("filter", Document.class))
                        .filter(filter -> filter.containsKey("$or") || filter.get("_id") instanceof Document predicate
                                && predicate.containsKey("$eq")).toList();
                assertThat(reads).as("one physical customer for two relation keys").singleElement().satisfies(predicate -> {
                    assertThat(predicate.get("_id", Document.class).get("$eq", Number.class).longValue()).isEqualTo(41L);
                });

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
                control.stop(PIPELINE, false);
                Await.until("lookup pipeline to stop", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.STOPPED,
                        () -> control.failure(PIPELINE).toString());
            } finally {
                cache.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    @Test
    void aSharedProductAndNestedDiscountsUseTheSamePreparedTree(@TempDir Path plugins) throws Exception {
        String database = "nest_tree_input";
        String uri = SharedMongo.replicaSetUrl(database);
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var sourceClient = MongoClients.create(uri); var cacheClient = MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            var target = EndpointAddress.uri(storage.masterUri());
            var db = sourceClient.getDatabase(database);
            var cache = cacheClient.getDatabase(storage.cacheDatabase());
            mongo.seed(input, "orders", List.of(Map.of("_id", 1, "id", 1), Map.of("_id", 2, "id", 2)));
            mongo.seed(input, "items", List.of(
                    Map.of("_id", 41, "id", 41, "order_id", 1, "product_id", 9, "sku", "one"),
                    Map.of("_id", 42, "id", 42, "order_id", 2, "product_id", 9, "sku", "two")));
            mongo.seed(input, "discounts", List.of(
                    Map.of("_id", 61, "id", 61, "item_id", 41, "line", 1, "amount", 7),
                    Map.of("_id", 62, "id", 62, "item_id", 42, "line", 1, "amount", 8)));
            mongo.seed(input, "products", List.of(Map.of("_id", 9, "id", 9, "name", "apple"),
                    Map.of("_id", 10, "id", 10, "name", "grape")));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var source = workspace(uri).get(SOURCE + ".tap.yml").replace("isUri: true,", "isUri: true, preImage: true,")
                    .replace("[ orders, items ]", "[ orders, items, discounts, products ]");
            var pipeline = """
                    version: tapstate/v1
                    kind: pipeline
                    id: quiet_nest
                    source: [ { id: quiet_nest_source, srs: true, nodeConfig: { preImage: true } } ]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: order_doc
                        type: nest
                        execution: { parallelism: 3 }
                        from: { o: orders, i: items, d: discounts, p: products }
                        root:
                          from: o
                          key: [ _id ]
                          embed:
                            - from: i
                              on: { order_id: _id }
                              as: array
                              path: items
                              arrayKey: [ id ]
                              embed:
                                - { from: d, on: { item_id: _id }, as: array, path: discounts, arrayKey: [ line ] }
                                - { from: p, on: { _id: product_id }, as: object, path: product }
                    view:
                      id: quiet_nest_orders
                      from: order_doc
                      primary_key: _id
                    """;
            control.apply(Map.of(SOURCE + ".tap.yml", source));
            control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri, "preImage", true));
            control.apply(Map.of(SOURCE + ".tap.yml", source, PIPELINE + ".tap.yml", pipeline));
            var sources = List.of("items", "discounts", "products");
            db.runCommand(new Document("profile", 1).append("filter", new Document("command.find", new Document("$in", sources))));
            try {
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                awaitTree(control, mongo, target, "apple", 7);
                var landed = control.snapshotTables(PIPELINE);
                assertThat(landed.values().stream().mapToLong(TableSnapshot::rowsDone).sum()).isEqualTo(2);
                for (var table : sources) {
                    assertThat(db.getCollection("system.profile").countDocuments(new Document("command.find", table)))
                            .as("only SRS backfills %s", table).isOne();
                }
                var state = SystemCollections.CACHE_NEST_STATE.on(cache);
                assertThat(state.countDocuments(new Document("state.kind", "resolver"))).isEqualTo(2);
                assertThat(state.countDocuments(new Document("state.kind", "references"))).isPositive();
                var rootStates = state.find(new Document("state.kind", "root")).into(new java.util.ArrayList<>());
                assertThat(rootStates).hasSize(2);
                for (var record : rootStates) {
                    assertThat(record.toJson()).contains("product_id", "order_id", "item_id");
                    var nodes = record.get("state", Document.class).get("payload", Document.class).getList("nodes", Document.class);
                    assertThat(nodes).hasSize(2).allSatisfy(node -> {
                        assertThat(node.getBoolean("replicaKey")).isTrue();
                        assertThat(node.toJson()).doesNotContain("amount", "sku", "apple");
                    });
                }
                mongo.update(input, "products", Map.of("id", 9), Map.of("name", "pear"));
                awaitTree(control, mongo, target, "pear", 7);
                mongo.update(input, "discounts", Map.of("id", 61), Map.of("amount", 12));
                awaitTree(control, mongo, target, "pear", 12);
                var offsets = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cache);
                Await.until("the two independent changes to be durably confirmed", WAIT,
                        () -> offsets.find().first().getList("ringDoneThrough", Document.class).stream()
                                .filter(entry -> List.of("products", "discounts").contains(entry.getString("table")))
                                .filter(entry -> entry.getLong("sequence") >= 0).count() == 2,
                        () -> control.failure(PIPELINE).toString());
                // No root named product 10 during the snapshot. A later reference must discover it.
                mongo.update(input, "items", Map.of("id", 41), Map.of("product_id", 10));
                Await.until("reassigned item to land", WAIT,
                        () -> tableEntry(offsets.find().first(), "ringDoneThrough").getLong("sequence") >= 0,
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                var productTable = SystemCollections.SRS_REPLICA_CONTROL.on(cache)
                        .find(new Document("_id.table", "products")).first().getString("collection");
                assertThat(cache.getCollection(productTable).find(new Document("_id", 10L)).first().getString("name")).isEqualTo("grape");
                assertThat(productOf(mongo, target, 1L))
                        .as("selection entries %s, orders %s", state.countDocuments(new Document("state.kind", "lookup")),
                                mongo.documents(target, VIEW)).isEqualTo("grape");
                assertThat(productOf(mongo, target, 2L)).isEqualTo("pear");
                mongo.update(input, "products", Map.of("id", 10), Map.of("name", "plum"));
                Await.until("the replacement product alone to update its referrer", WAIT,
                        () -> "plum".equals(productOf(mongo, target, 1L)),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(productOf(mongo, target, 2L)).isEqualTo("pear");
                assertThat(state.find(new Document("state.kind", "lookup")).into(new java.util.ArrayList<>()))
                        .hasSize(2).allSatisfy(row -> assertThat(row.toJson()).doesNotContain("apple", "pear", "grape", "plum"));
                control.stop(PIPELINE, false);
                Await.until("nested pipeline to stop", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.STOPPED,
                        () -> control.failure(PIPELINE).toString());
            } finally {
                db.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    private static String productOf(MongoEndpoints mongo, EndpointAddress target, long order) {
        return mongo.documents(target, VIEW).stream().filter(root -> Long.valueOf(order).equals(root.get("id")))
                .map(root -> root.getList("items", Document.class).getFirst().get("product", Document.class))
                .filter(java.util.Objects::nonNull).map(product -> product.getString("name")).findFirst().orElse(null);
    }

    private static void awaitTree(ControlPlane control, MongoEndpoints mongo, EndpointAddress target, String name, long first) {
        Await.until("complete nested documents for " + name + " and discount " + first, WAIT, () -> {
            var snapshots = control.snapshotTables(PIPELINE);
            if (snapshots.size() != 4 || !snapshots.values().stream().allMatch(TableSnapshot::landed)) return false;
            var roots = mongo.documents(target, VIEW);
            if (roots.size() != 2) return false;
            for (var root : roots) {
                var lines = root.getList("items", Document.class, List.of());
                if (lines.size() != 1) return false;
                var line = lines.getFirst();
                var product = line.get("product", Document.class);
                var discounts = line.getList("discounts", Document.class, List.of());
                boolean one = Long.valueOf(1L).equals(root.get("id"));
                if (product == null || !name.equals(product.getString("name"))
                        || !line.getString("sku").equals(one ? "one" : "two")
                        || discounts.size() != 1 || discounts.getFirst().get("amount", Number.class).longValue() != (one ? first : 8)) return false;
            }
            return true;
        }, () -> control.failure(PIPELINE) + " " + control.snapshotTables(PIPELINE) + " " + mongo.documents(target, VIEW));
    }

    @Test
    void replicaBackedFullLoadsReuseTheChildScanBeforeAndAfterReadiness(@TempDir Path plugins) throws Exception {
        String inputDatabase = "nest_t4_full_input";
        String uri = SharedMongo.replicaSetUrl(inputDatabase);
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var sourceClient = MongoClients.create(uri); var cacheClient = MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            var sourceDb = sourceClient.getDatabase(inputDatabase);
            var cache = cacheClient.getDatabase(storage.cacheDatabase());
            var replicaId = new Document("_id.sourceId", SOURCE).append("_id.table", QUIET);
            var controls = SystemCollections.SRS_REPLICA_CONTROL.on(cache);
            mongo.seed(input, "orders", List.of(Map.of("_id", 1, "id", 1, "customer", "seed")));
            mongo.seed(input, QUIET, List.of(
                    Map.of("_id", 20, "id", 20, "order_id", 1, "sku", "twenty"),
                    Map.of("_id", 10, "id", 10, "order_id", 1, "sku", "ten"),
                    Map.of("_id", 40, "id", 40, "order_id", 2, "sku", "before-parent")));
            sourceDb.getCollection(QUIET).createIndex(new Document("order_id", 1));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var resources = new java.util.LinkedHashMap<>(workspace(uri));
            resources.computeIfPresent(SOURCE + ".tap.yml", (file, yaml) ->
                    yaml.replace("isUri: true,", "isUri: true, preImage: true,"));
            String definition = resources.get(PIPELINE + ".tap.yml")
                    .replace("srs: true", "srs: true, nodeConfig: { preImage: true }")
                    .replace("key: [ id ]", "key: [ _id ]").replace("primary_key: id", "primary_key: _id")
                    .replace("order_id: id", "order_id: _id");
            String readyPipeline = "nest_t4_ready";
            String readyView = "nest_t4_ready_orders";
            control.apply(Map.of(SOURCE + ".tap.yml", resources.get(SOURCE + ".tap.yml")));
            control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri, "preImage", true));
            control.apply(Map.of(SOURCE + ".tap.yml", resources.get(SOURCE + ".tap.yml"),
                    PIPELINE + ".tap.yml", definition, readyPipeline + ".tap.yml",
                    definition.replace("id: " + VIEW, "id: " + readyView)
                            .replace("id: " + PIPELINE + "\n", "id: " + readyPipeline + "\n")));
            var childReads = new Document("command.find", QUIET);
            var relationReads = new Document("command.find", new Document("$regex", "^sr_"));
            var target = EndpointAddress.uri(storage.masterUri());
            sourceDb.runCommand(new Document("profile", 1).append("filter", childReads));
            cache.runCommand(new Document("profile", 1).append("filter", relationReads));
            try {
                assertThat(controls.countDocuments(replicaId)).isZero();
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("cold child replica to become readable", WAIT,
                        () -> controls.countDocuments(new Document(replicaId).append("phase", "READY")) == 1,
                        () -> control.failure(PIPELINE) + " " + controls.find(replicaId).first());
                awaitNestedLoad(control, mongo, target, PIPELINE, VIEW);
                var held = controls.find(replicaId).first();
                long afterFirstLoad = sourceDb.getCollection("system.profile").countDocuments(childReads);

                control.lifecycle(readyPipeline, LifecycleVerb.START);
                awaitNestedLoad(control, mongo, target, readyPipeline, readyView);
                long afterReadyLoad = sourceDb.getCollection("system.profile").countDocuments(childReads);
                var after = controls.find(replicaId).first();
                assertThat(after.get("generation")).isEqualTo(held.get("generation"));
                assertThat(after.get("collection")).isEqualTo(held.get("collection"));

                long relationFinds = cache.getCollection("system.profile").find(relationReads)
                        .into(new java.util.ArrayList<>()).stream()
                        .map(row -> row.get("command", Document.class).get("hint", Document.class))
                        .filter(hint -> hint != null && hint.containsKey("order_id")).count();
                var expected = cache.getCollection(held.getString("collection"))
                        .find(new Document("order_id", new Document("$eq", 1))).hint(new Document("order_id", 1))
                        .map(row -> row.getString("sku")).into(new java.util.ArrayList<>());
                System.out.printf("NEST child source finds: initial=%d, already ready=%d, relation finds=%d%n",
                        afterFirstLoad, afterReadyLoad - afterFirstLoad, relationFinds);
                org.assertj.core.api.SoftAssertions.assertSoftly(checks -> {
                    checks.assertThat(afterFirstLoad).as("one child source scan for the SRS build").isOne();
                    checks.assertThat(afterReadyLoad - afterFirstLoad).as("child source reads with a ready replica").isZero();
                    checks.assertThat(relationFinds).as("indexed relationship queries on the cache replica").isGreaterThanOrEqualTo(2);
                    checks.assertThat(nestedItems(mongo, target, VIEW)).containsExactlyElementsOf(expected);
                    checks.assertThat(nestedItems(mongo, target, readyView)).containsExactlyElementsOf(expected);
                });
                var pins = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(cache).find().into(new java.util.ArrayList<>());
                assertThat(pins).hasSize(2).allSatisfy(pin -> {
                    assertThat(pin.getLong("registered")).isOne();
                    assertThat(pin.getLong("settled")).isOne();
                    assertThat(pin.getList("pending", String.class)).isEmpty();
                    assertThat(pin.getList("cutoffs", Document.class)).extracting(row -> row.getString("table"))
                            .containsExactlyInAnyOrder("orders", QUIET);
                    assertThat(tableEntry(pin.get("binding", Document.class), "tables").getLong("generation"))
                            .isEqualTo(held.getLong("generation"));
                });
                var roots = SystemCollections.CACHE_NEST_STATE.on(cache).find(new Document("state.kind", "root"))
                        .into(new java.util.ArrayList<>());
                assertThat(roots).hasSize(2).allSatisfy(row -> {
                    var nodes = row.get("state", Document.class).get("payload", Document.class).getList("nodes", Document.class);
                    assertThat(nodes).hasSize(2).allSatisfy(node -> {
                        assertThat(node.getBoolean("replicaKey")).isTrue();
                        assertThat(node.toJson()).contains("order_id", "_id").doesNotContain("sku", "twenty", "ten");
                    });
                });
                mongo.insert(input, QUIET, List.of(Map.of("_id", 30, "id", 30, "order_id", 1, "sku", "third")));
                var changed = new java.util.ArrayList<>(expected);
                changed.add("third");
                Await.until("both consumers to render the new child with their compact siblings", WAIT,
                        () -> nestedItems(mongo, target, VIEW).equals(changed) && nestedItems(mongo, target, readyView).equals(changed),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                mongo.insert(input, "orders", List.of(Map.of("_id", 2, "id", 2, "customer", "late")));
                for (String view : List.of(VIEW, readyView)) {
                    Await.until("preexisting item on a new CDC parent in " + view, WAIT,
                            () -> mongo.documents(target, view).stream().anyMatch(row -> Long.valueOf(2L).equals(row.get("id"))
                                    && row.getList("items", Document.class, List.of()).stream()
                                            .map(item -> item.getString("sku")).toList().equals(List.of("before-parent"))),
                            () -> control.failure(PIPELINE) + " " + mongo.documents(target, view));
                }
                var consumers = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cache);
                Await.until("both consumers to durably acknowledge the child insert", WAIT,
                        () -> consumers.find().into(new java.util.ArrayList<>()).stream()
                                .filter(row -> row.getList("ringDoneThrough", Document.class).stream()
                                        .allMatch(table -> table.getLong("sequence") >= 0)).count() == 2,
                        () -> control.failure(PIPELINE).toString());
                var table = held.getString("collection");
                var profile = cache.getCollection("system.profile");
                var selected = new Document("command.find", table).append("command.hint._id", 1);
                long start = profile.countDocuments(selected);
                mongo.update(input, QUIET, Map.of("id", 40), Map.of("sku", "changed"));
                Await.until("both roots to retain the unchanged fields and confirm the child update", WAIT,
                        () -> consumers.find().into(new java.util.ArrayList<>()).stream()
                                .filter(offset -> tableEntry(offset, "ringDoneThrough").getLong("sequence") >= 1).count() == 2
                                && List.of(VIEW, readyView).stream().allMatch(view -> mongo.documents(target, view).stream()
                                        .anyMatch(order -> "late".equals(order.getString("customer"))
                                                && order.getList("items", Document.class).size() == 1
                                                && "changed".equals(order.getList("items", Document.class).getFirst().getString("sku"))
                                                && Long.valueOf(40L).equals(order.getList("items", Document.class).getFirst().get("id")))),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                var filters = profile.find(selected).skip(Math.toIntExact(start)).into(new java.util.ArrayList<>()).stream()
                        .map(entry -> entry.get("command", Document.class).get("filter", Document.class)).toList();
                assertThat(filters).as("only the replica writer may read the predecessor of an already complete child")
                        .allSatisfy(filter -> assertThat(filter.get("_id", Document.class)).containsKey("$in"));
                System.out.printf("NEST single child CDC: selected=0, predecessor probes=%d, consumers=2%n", filters.size());
                for (String pipeline : List.of(PIPELINE, readyPipeline)) {
                    control.stop(pipeline, false);
                    Await.until("stop " + pipeline, WAIT,
                            () -> control.state(pipeline).orElse(null) == PipelineState.STOPPED,
                            () -> control.failure(pipeline).toString());
                }
            } finally {
                sourceDb.runCommand(new Document("profile", 0).append("filter", "unset"));
                cache.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
        }
    }

    private static void awaitNestedLoad(ControlPlane control, MongoEndpoints mongo, EndpointAddress target,
            String pipeline, String view) {
        Await.until("nested full load for " + pipeline, WAIT, () -> {
            var snapshots = control.snapshotTables(pipeline);
            return snapshots.size() == 2 && snapshots.values().stream().allMatch(TableSnapshot::landed)
                    && snapshots.values().stream().mapToLong(TableSnapshot::rowsDone).sum() == 1
                    && nestedItems(mongo, target, view).size() == 2;
        }, () -> control.failure(pipeline) + " " + mongo.documents(target, view));
    }

    private static List<String> nestedItems(MongoEndpoints mongo, EndpointAddress target, String view) {
        var rows = mongo.documents(target, view);
        if (rows.isEmpty()) return List.of();
        assertThat(rows).hasSize(1);
        return rows.getFirst().getList("items", Document.class, List.of()).stream().map(item -> item.getString("sku")).toList();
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
