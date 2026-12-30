package io.tapstate.e2e;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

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
    void retiredAppendRootIsRefusedAndTargetAppendStillReceivesTheFinalState() throws Exception {
        String uri = SharedMongo.replicaSetUrl("ahead_input");
        var input = EndpointAddress.uri(uri);
        try (var mongo = new MongoEndpoints(); var storage = PreparedNativeStore.create().retainingConnectorDirectory();
                var client = MongoClients.create(storage.cacheUri()); var documents = new NativeSrsDocuments(storage)) {
            mongo.seed(input, "orders", List.of(Map.of("_id", 101, "id", 101, "note", "original")));
            mongo.seed(input, QUIET, List.of(Map.of("_id", 42, "id", 42, "order_id", 101, "qty", 1)));
            var target = client.getDatabase(storage.masterDatabase()).getCollection(VIEW);
            var cache = client.getDatabase(storage.cacheDatabase());
            String chain;
            String consumer;
            try (var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var source = workspace(uri).get(SOURCE + ".tap.yml").replace("isUri: true,", "isUri: true, preImage: true,");
                var definition = workspace(uri).get(PIPELINE + ".tap.yml")
                        .replace("srs: true", "srs: true, nodeConfig: { preImage: true }");
                var pipeline = definition.replace("      from: o\n", "      from: o\n      mode: append\n")
                        .replace("view:\n", "  - { id: versions, from: order_doc, type: map, fields: { id: $id, note: $note, items: $items } }\nview:\n")
                        .replace("  from: order_doc\n", "  from: versions\n")
                        .replace("  primary_key: id", "  primary_key: id\n  write_mode: append");
                control.apply(Map.of(SOURCE + ".tap.yml", source));
                control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri, "preImage", true));
                var refused = control.applyExpectingRefusal(Map.of(SOURCE + ".tap.yml", source, PIPELINE + ".tap.yml", pipeline));
                assertThat(refused.status()).isEqualTo(400);
                assertThat(refused.code()).isEqualTo("TS0490045");
                assertThat(refused.params()).containsEntry("rootAlias", "o");
                assertThat(target.countDocuments()).isZero();
                pipeline = pipeline.replace("      mode: append\n", "");
                assertThat(pipeline).contains("write_mode: append");
                String peer = "retaining_nest";
                String peerView = "retaining_view";
                var retained = definition
                        .replace("id: " + VIEW, "id: " + peerView)
                        .replace("id: " + PIPELINE + "\n", "id: " + peer + "\n");
                control.apply(Map.of(SOURCE + ".tap.yml", source, PIPELINE + ".tap.yml", pipeline, peer + ".tap.yml", retained));
                control.lifecycle(peer, LifecycleVerb.START);
                Await.until("the other consumer to hold the same capture", WAIT, () -> control.snapshotTables(peer).size() == 2
                        && control.snapshotTables(peer).values().stream().allMatch(TableSnapshot::landed),
                        () -> control.failure(peer).toString());
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                Await.until("the initial target snapshot", WAIT, () -> target.countDocuments() >= 1
                        && control.snapshotTables(PIPELINE).size() == 2
                        && control.snapshotTables(PIPELINE).values().stream().allMatch(TableSnapshot::landed),
                        () -> control.failure(PIPELINE) + " " + target.find().into(new java.util.ArrayList<>()));
                var membership = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                chain = membership.getString("chain");
                consumer = membership.getString("consumer");
                var peerId = documents.pipelineMembership(peer, SOURCE).get("_id", Document.class);
                assertThat(peerId.getString("chain")).isEqualTo(chain);
                var initial = target.find().into(new java.util.ArrayList<>());
                assertThat(initial.getLast()).containsEntry("note", "original");
                assertThat(initial.getLast().getList("items", Document.class)).singleElement()
                        .satisfies(item -> assertThat(item).containsEntry("qty", 1L));
                control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
                Await.until("the consumer to stop before the edits", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.PAUSED,
                        () -> control.failure(PIPELINE).toString());
                mongo.update(input, "orders", Map.of("id", 101), Map.of("note", "edited"));
                mongo.update(input, QUIET, Map.of("id", 42), Map.of("qty", 2));
                var replicas = SystemCollections.SRS_REPLICA_CONTROL.on(cache);
                Await.until("both edits to reach the replicas before resuming the consumer", WAIT,
                        () -> replicas.countDocuments(new Document("_id.sourceId", SOURCE).append("phase", "READY")
                                .append("acknowledgedThrough", new Document("$gte", 0L))) == 2,
                        () -> control.failure(PIPELINE) + " " + replicas.find().into(new java.util.ArrayList<>()));
                Await.until("the active peer to acknowledge both edits", WAIT, () -> documents.consumerOffset(chain,
                        peerId.getString("consumer")).getList("ringDoneThrough", Document.class).stream()
                        .allMatch(entry -> entry.getLong("sequence") >= 0), () -> control.failure(peer).toString());
                assertThat(target.find().into(new java.util.ArrayList<>())).isEqualTo(initial);
                assertThat(documents.consumerReadSeq(chain, consumer, "orders")).isEqualTo(-1);
                assertThat(documents.consumerReadSeq(chain, consumer, QUIET)).isEqualTo(-1);
                var master = client.getDatabase(storage.masterDatabase());
                master.runCommand(new Document("profile", 1).append("filter", new Document("ns",
                        storage.masterDatabase() + "." + VIEW).append("op", new Document("$in", List.of("insert", "update")))));
                control.lifecycle(PIPELINE, LifecycleVerb.RESUME);
                Await.until("both original inputs to be confirmed", WAIT,
                        () -> documents.consumerOffset(chain, consumer).getList("ringDoneThrough", Document.class)
                                .stream().allMatch(entry -> entry.getLong("sequence") >= 0),
                        () -> control.failure(PIPELINE) + " " + target.find().into(new java.util.ArrayList<>()));
                // This connector can upsert multiple append operations into the same physical row.
                // Read each committed operation in profile order before checking the final row.
                var observed = master.getCollection("system.profile").find().sort(new Document("$natural", 1))
                        .map(doc -> doc.get("command", Document.class)).into(new java.util.ArrayList<>());
                var changes = observed.stream().map(row -> row.get("u") instanceof Document u ? u : row)
                        .map(row -> row.get("$set") instanceof Document changeset ? changeset : row).toList();
                // A final-state root may fold intermediate versions or read an advanced replica.
                assertThat(changes).isNotEmpty();
                assertThat(changes.getLast()).containsEntry("id", 101L).containsEntry("note", "edited");
                assertThat(changes.getLast().getList("items", Document.class)).singleElement()
                        .satisfies(item -> assertThat(item).containsEntry("id", 42L).containsEntry("qty", 2L));
                assertThat(initial).hasSize(1);
                assertThat(target.find().first().getList("items", Document.class).getFirst()).containsEntry("qty", 2L);
            }
            var log = client.getDatabase(storage.masterDatabase()).getCollection("system.profile");
            long count = log.countDocuments();
            try (var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the append target to resume from cold state", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.RUNNING, () -> control.failure(PIPELINE).toString());
                mongo.update(input, QUIET, Map.of("id", 42), Map.of("qty", 3));
                Await.until("the next version to land once", WAIT, () -> log.countDocuments() > count
                        && documents.consumerReadSeq(chain, consumer, QUIET) >= 1, () -> control.failure(PIPELINE).toString());
                var appended = log.find().sort(new Document("$natural", 1)).skip(Math.toIntExact(count))
                        .map(doc -> doc.get("command", Document.class))
                        .map(row -> row.get("u") instanceof Document u ? u : row)
                        .map(row -> row.get("$set") instanceof Document changeset ? changeset : row).into(new java.util.ArrayList<>());
                assertThat(appended).singleElement().satisfies(row -> {
                    assertThat(row).containsEntry("note", "edited");
                    assertThat(row.getList("items", Document.class).getFirst()).containsEntry("qty", 3L);
                });
                assertThat(target.find().first().getList("items", Document.class).getFirst()).containsEntry("qty", 3L);
            }
        }
    }

    @Test
    void anAheadChildRetainsOnlyItsNewLookupMembership() throws Exception {
        try (var db = new org.testcontainers.containers.MongoDBContainer(SharedMongo.IMAGE)
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            db.start();
            try (var storage = PreparedNativeStore.createOn(db); var mongo = new MongoEndpoints();
                    var client = MongoClients.create(storage.cacheUri()); var documents = new NativeSrsDocuments(storage);
                    var server = Tiers.REAL_PROCESS.launch(storage)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                var cache = client.getDatabase(storage.cacheDatabase());
                var target = EndpointAddress.uri(storage.masterUri());
                String uri = db.getReplicaSetUrl("ahead_item");
                var input = EndpointAddress.uri(uri);
                mongo.seed(input, "orders", List.of(Map.of("_id", 101, "id", 101)));
                mongo.seed(input, QUIET, List.of(Map.of("_id", 42, "id", 42, "order_id", 101, "product_id", 9)));
                mongo.seed(input, "products", List.of(Map.of("_id", 9, "id", 9, "name", "first"),
                        Map.of("_id", 10, "id", 10, "name", "next")));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                String source = workspace(uri).get(SOURCE + ".tap.yml").replace("isUri: true,", "isUri: true, preImage: true,")
                        .replace("[ orders, items ]", "[ orders, items, products ]");
                String pipeline = """
                        version: tapstate/v1
                        kind: pipeline
                        id: quiet_nest
                        source: [ { id: quiet_nest_source, srs: true, nodeConfig: { preImage: true } } ]
                        settings: { read_mode: snapshot_and_cdc }
                        transforms:
                          - id: order_doc
                            type: nest
                            from: { o: orders, i: items, p: products }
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
                                    - { from: p, on: { _id: product_id }, as: object, path: product }
                        view:
                          id: quiet_nest_orders
                          from: order_doc
                          primary_key: _id
                        """;
                String peer = "active_orders";
                String other = pipeline.replace("id: quiet_nest_orders", "id: active_view").replace("id: quiet_nest\n","id: active_orders\n");
                control.apply(Map.of(SOURCE + ".tap.yml", source));
                control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri, "preImage", true));
                control.apply(Map.of(SOURCE + ".tap.yml", source, PIPELINE + ".tap.yml", pipeline, peer + ".tap.yml", other));
                control.lifecycle(peer, LifecycleVerb.START);
                Await.until("a settled peer before the second full load", WAIT,
                        () -> control.snapshotTables(peer).size() == 3
                                && control.snapshotTables(peer).values().stream().allMatch(TableSnapshot::landed),
                        () -> control.failure(peer).toString());
                var replicas = SystemCollections.SRS_REPLICA_CONTROL.on(cache);
                var id = new Document("_id.table", QUIET);
                String child = replicas.find(id).first().getString("collection");
                var admin = client.getDatabase("admin");
                var gate = admin.runCommand(new Document("configureFailPoint", "failCommand")
                        .append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("find"))
                                .append("namespace", storage.cacheDatabase() + "." + child)
                                .append("blockConnection", true).append("blockTimeMS", 18000)));
                try {
                    control.lifecycle(PIPELINE, LifecycleVerb.START);
                    admin.runCommand(new Document("waitForFailPoint", "failCommand")
                            .append("timesEntered", gate.get("count", Number.class).longValue() + 1).append("maxTimeMS", 60000));
                    mongo.update(input, QUIET, Map.of("id", 42), Map.of("product_id", 10));
                    Await.until("the new reference to reach the replica before the first root", Duration.ofSeconds(14),
                            () -> replicas.countDocuments(new Document(id).append("acknowledgedThrough", 0L)) == 1
                                    && cache.getCollection(child).countDocuments(new Document("_id", 42L).append("product_id", 10L)) == 1,
                            () -> control.failure(PIPELINE) + " " + replicas.find(id).first());
                    assertThat(mongo.documents(target, VIEW)).isEmpty();
                    var original = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(cache)
                            .find(new Document("_id.scope.pipelineId", PIPELINE)).first();
                    assertThat(tableEntry(original, "cutoffs").getLong("through")).isEqualTo(-1L);
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
                var membership = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                var key = membership.getString("consumer");
                var chain = membership.getString("chain");
                Await.until("the new product to be rendered and the original move consumed", WAIT,
                        () -> "next".equals(productOf(mongo, target, 101L)) && tableEntry(documents.consumerOffset(chain, key),
                                "ringDoneThrough").getLong("sequence") == 0,
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                mongo.update(input, "products", Map.of("id", 10), Map.of("name", "changed"));
                Await.until("the new product edit alone to reach order 101", WAIT,
                        () -> "changed".equals(productOf(mongo, target, 101L))
                                && documents.consumerOffset(chain, key).getList("ringDoneThrough", Document.class).stream()
                                    .anyMatch(entry -> "products".equals(entry.getString("table")) && entry.getLong("sequence") == 0),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                var refs = SystemCollections.CACHE_NEST_STATE.on(cache)
                        .find(new Document("state.kind", "references").append("_id.placement.scope.pipelineId", PIPELINE))
                        .into(new java.util.ArrayList<>());
                assertThat(refs).singleElement().satisfies(ref -> {
                    String address = new String(java.util.Base64.getUrlDecoder().decode(
                            ref.get("_id", Document.class).getString("key")), java.nio.charset.StandardCharsets.UTF_16BE);
                    int bucket = io.tapstate.runtime.engine.nest.NestLookup.bucketOf(List.of(42L));
                    assertThat(address).isEqualTo("[10," + bucket + "]~li");
                    assertThat(ref.get("state", Document.class).get("payload")).isEqualTo(List.of(List.of(42L)));
                });
                var root = onlyRoot(mongo, target);
                assertThat(root).containsEntry("id", 101L);
                assertThat(root.getList("items", Document.class)).singleElement().satisfies(item ->
                        assertThat(item).containsEntry("id", 42L).containsEntry("product_id", 10L));
                control.stop(PIPELINE, false);
                control.stop(peer, false);
                Await.until("the shared readers to stop", WAIT, () -> List.of(PIPELINE, peer).stream()
                        .allMatch(name -> control.state(name).orElse(null) == PipelineState.STOPPED),
                        () -> control.failure(PIPELINE) + " " + control.failure(peer));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3, 4})
    void oneExplicitClearRebuildsLegacyStateAndResumesTheNewGeneration(int format, @TempDir Path plugins) throws Exception {
        String uri = SharedMongo.replicaSetUrl("nest_upgrade_input_" + format);
        String previous = switch (format) {
            case 3 -> System.getProperty("tapstate.e2e.nest-predecessor-jar");
            case 4 -> System.getProperty("tapstate.e2e.nest-interim-jar");
            default -> null;
        };
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var documents = new NativeSrsDocuments(storage); var client = MongoClients.create(storage.cacheUri())) {
            var target = EndpointAddress.uri(storage.masterUri());
            var cache = client.getDatabase(storage.cacheDatabase());
            var states = SystemCollections.CACHE_NEST_STATE.on(cache);
            var progress = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(cache);
            var generations = client.getDatabase(storage.configurationDatabase()).getCollection("operator_generations");
            var generation = new Document("_id", PIPELINE);
            var identity = new Document("_id.sourceId", SOURCE).append("_id.table", QUIET);
            var replicas = SystemCollections.SRS_REPLICA_CONTROL.on(cache);
            String chain;
            String consumer;
            long checkpoint;
            long rebuilt;
            String published;
            try (var server = previous == null ? Tiers.IN_PROCESS.launch(storage, plugins)
                    : RealProcessServer.startPrepared(storage.configurationUri(), Path.of(previous), plugins,
                            port -> List.of("--tapstate.cluster.id=" + storage.clusterId(), "--tapstate.hz.member-port=0",
                                    "--tapstate.hz.jet.cooperative-thread-count=2"))) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                mongo.seed(input, "orders", List.of(Map.of("_id", 101, "id", 101, "note", "before")));
                mongo.seed(input, QUIET, List.of(Map.of("_id", 42, "id", 42, "order_id", 101, "sku", "one")));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                var resources = new java.util.LinkedHashMap<>(workspace(uri));
                resources.compute(SOURCE + ".tap.yml", (file, yaml) -> yaml.replace("isUri: true,", "isUri: true, preImage: true,"));
                resources.compute(PIPELINE + ".tap.yml", (file, yaml) -> yaml.replace("key: [ id ]", "key: [ _id ]")
                        .replace("primary_key: id", "primary_key: _id").replace("order_id: id", "order_id: _id")
                        .replace("srs: true", "srs: true, nodeConfig: { preImage: true }"));
                control.apply(Map.of(SOURCE + ".tap.yml", resources.get(SOURCE + ".tap.yml")));
                control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri, "preImage", true));
                control.apply(resources);
                published = control.contentHash(PIPELINE);
                assertThat(control.artifact(PIPELINE).orElseThrow().canonicalForm()).contains("arrayKey");
                control.lifecycle(PIPELINE, LifecycleVerb.START);
                awaitVersion(control, mongo, target, "one");
                var key = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                chain = key.getString("chain");
                consumer = key.getString("consumer");
                mongo.update(input, QUIET, Map.of("id", 42), Map.of("sku", "two"));
                awaitVersion(control, mongo, target, "two");
                Await.until("the old task to save its child offset", WAIT,
                        () -> documents.consumerReadSeq(chain, consumer, QUIET) >= 0, () -> control.failure(PIPELINE).toString());
                control.stop(PIPELINE, false);
                Await.until("the original run to stop", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.STOPPED, () -> control.failure(PIPELINE).toString());
            }
            try (var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                assertThat(control.contentHash(PIPELINE)).isEqualTo(published);
                var held = replicas.find(identity).first();
                var old = states.find(new Document("state.kind", "root")).first();
                var oldId = new Document("_id", old.get("_id"));
                // An explicit predecessor must supply the real cache. Only the self-contained
                // fixtures replace the header or provide a retired Java stream.
                if (previous == null) {
                    var fixture = new Document(old).append("formatVersion", format);
                    if (format == 2) fixture.append("state", legacyRoot());
                    assertThat(states.replaceOne(oldId, fixture).getMatchedCount()).isOne();
                }
                var legacy = states.find(oldId).first();
                assertThat(legacy).containsEntry("formatVersion", format);
                if (previous != null) assertThat(legacy.get("state", Document.class).toJson()).contains("before");
                var keptState = states.find().into(new java.util.ArrayList<>());
                var keptTarget = mongo.documents(target, VIEW);
                System.out.println("Nest upgrade format=" + format + " predecessor=" + (previous != null));
                var retained = documents.consumerOffset(chain, consumer);
                var expected = io.tapstate.spi.store.IoError.NEST_STATE_REBUILD_REQUIRED.code();
                for (int attempt = 0; attempt < 2; attempt++) {
                    var checks = control.sourceResponse("GET", "/api/pipelines/" + PIPELINE + "/start-checks", null, null);
                    assertThat(checks.statusCode()).isEqualTo(409);
                    assertThat(checks.body()).contains(expected, PIPELINE, "solution", "stop " + PIPELINE, "start " + PIPELINE);
                    var refused = control.start(PIPELINE, List.of(), null);
                    assertThat(refused.status()).isEqualTo(409);
                    assertThat(refused.body()).containsEntry("code", expected);
                    assertThat(refused.body().get("solution").toString())
                            .containsSubsequence("stop " + PIPELINE, "--keep-state", "start " + PIPELINE);
                    assertThat(control.contentHash(PIPELINE)).isEqualTo(published);
                    assertThat(states.find(oldId).first()).isEqualTo(legacy);
                    assertThat(documents.consumerOffset(chain, consumer)).isEqualTo(retained);
                    assertThat(control.state(PIPELINE)).contains(PipelineState.STOPPED);
                    assertThat(items(mongo, target)).containsExactly("two");
                    assertThat(states.find().into(new java.util.ArrayList<>()))
                            .containsExactlyInAnyOrderElementsOf(keptState);
                    assertThat(mongo.documents(target, VIEW)).containsExactlyInAnyOrderElementsOf(keptTarget);
                }

                control.stop(PIPELINE, true);
                Await.until("the requested clear to publish a new generation", WAIT,
                        () -> generations.countDocuments(new Document(generation).append("stateGeneration", 2L).append("phase", "ACTIVE")) == 1
                                && control.state(PIPELINE).orElse(null) == PipelineState.STOPPED,
                        () -> String.valueOf(generations.find(generation).first()));
                mongo.update(input, "orders", Map.of("id", 101), Map.of("note", "rebuilt"));
                mongo.insert(target, VIEW, List.of(Map.of("_id", 99, "id", 99, "note", "obsolete")));
                var beforeDecision = mongo.documents(target, VIEW);
                var blocked = control.start(PIPELINE, List.of(), null);
                assertThat(blocked.status()).isEqualTo(409);
                assertThat(blocked.findings()).extracting(finding -> finding.get("check")).contains("target-not-empty");
                assertThat(control.state(PIPELINE)).contains(PipelineState.STOPPED);
                assertThat(progress.countDocuments(new Document("_id.scope.stateGeneration", 2L))).isZero();
                assertThat(mongo.documents(target, VIEW)).containsExactlyInAnyOrderElementsOf(beforeDecision);
                control.startAnswering(PIPELINE, "target-not-empty", "clear");
                awaitVersion(control, mongo, target, "two");
                Await.until("the new root to come from the new scan", WAIT,
                        () -> "rebuilt".equals(onlyRoot(mongo, target).getString("note")),
                        () -> mongo.documents(target, VIEW).toString());
                assertThat(replicas.find(identity).first()).containsEntry("generation", held.get("generation"))
                        .containsEntry("collection", held.get("collection"));
                // Choosing clear for a non-empty target edits the definition after the completed clear.
                rebuilt = generations.find(generation).first().getLong("stateGeneration");
                assertThat(rebuilt).isEqualTo(3L);
                assertThat(progress.countDocuments(new Document("_id.scope.stateGeneration", 2L))).isZero();
                Await.until("the rebuilt root and target to settle together", WAIT,
                        () -> progress.countDocuments(new Document("_id.scope.stateGeneration", rebuilt)
                                .append("registered", 1L).append("settled", 1L)) == 1,
                        () -> control.failure(PIPELINE).toString());
                var newRoot = states.find(new Document("state.kind", "root")
                        .append("_id.placement.scope.stateGeneration", rebuilt)).first();
                assertThat(newRoot).containsEntry("formatVersion", 5);
                assertThat(newRoot.get("state", Document.class).toJson()).doesNotContain("rebuilt", "two", "before");
                assertThat(newRoot.get("state", Document.class).get("payload", Document.class))
                        .containsEntry("rootKeyOnly", true);
                assertThat(control.state(PIPELINE)).contains(PipelineState.RUNNING);
                assertThat(control.artifact(PIPELINE).orElseThrow().canonicalForm()).contains("arrayKey");
                mongo.update(input, QUIET, Map.of("id", 42), Map.of("sku", "three"));
                awaitVersion(control, mongo, target, "three");
                Await.until("the rebuilt consumer to confirm its new position", WAIT,
                        () -> documents.consumerReadSeq(chain, consumer, QUIET) >= 1,
                        () -> control.failure(PIPELINE).toString());
                checkpoint = documents.consumerReadSeq(chain, consumer, QUIET);
            }
            try (var server = Tiers.IN_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                Await.until("the rebuilt task to resume", WAIT,
                        () -> control.state(PIPELINE).orElse(null) == PipelineState.RUNNING, () -> control.failure(PIPELINE).toString());
                mongo.update(input, QUIET, Map.of("id", 42), Map.of("sku", "four"));
                awaitVersion(control, mongo, target, "four");
                Await.until("the cold consumer to advance", WAIT, () -> documents.consumerReadSeq(chain, consumer, QUIET) > checkpoint,
                        () -> control.failure(PIPELINE).toString());
                assertThat(onlyRoot(mongo, target)).containsEntry("note", "rebuilt").containsEntry("id", 101L);
                assertThat(generations.find(generation).first()).containsEntry("stateGeneration", rebuilt);
                assertThat(progress.find(new Document("_id.scope.stateGeneration", rebuilt)).first())
                        .containsEntry("registered", 1L).containsEntry("settled", 1L);
            }
        }
    }

    private static org.bson.types.Binary legacyRoot() throws java.io.IOException {
        var root = new io.tapstate.runtime.engine.nest.RootAssembly();
        root.applyRoot(Map.of("_id", 101L, "id", 101L, "note", "legacy"), io.tapstate.core.event.SourceOrder.snapshotRow(1));
        var bytes = new java.io.ByteArrayOutputStream();
        try (var stream = new java.io.ObjectOutputStream(bytes)) { stream.writeObject(root); }
        return new org.bson.types.Binary(bytes.toByteArray());
    }

    private static void awaitVersion(ControlPlane control, MongoEndpoints mongo, EndpointAddress target, String sku) {
        Await.until("the complete document with " + sku, WAIT, () -> {
            var snapshots = control.snapshotTables(PIPELINE);
            return snapshots.size() == 2 && snapshots.values().stream().allMatch(TableSnapshot::landed)
                    && items(mongo, target).equals(List.of(sku));
        }, () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
    }

    @Test
    void aRootDeletedDuringAStateGapIsRemovedAfterAProcessCrash(@TempDir Path plugins) throws Exception {
        try (var db = new org.testcontainers.containers.MongoDBContainer(SharedMongo.IMAGE)
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            db.start();
            try (var storage = PreparedNativeStore.createOn(db); var mongo = new MongoEndpoints();
                    var documents = new NativeSrsDocuments(storage); var client = MongoClients.create(storage.cacheUri())) {
                String uri = db.getReplicaSetUrl("nest_crash_source");
                var input = EndpointAddress.uri(uri);
                var target = EndpointAddress.uri(storage.masterUri());
                var admin = client.getDatabase("admin");
                var cache = client.getDatabase(storage.cacheDatabase());
                var batches = SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY.on(cache);
                var progress = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(cache);
                var states = SystemCollections.CACHE_NEST_STATE.on(cache);
                var firstBatch = new Document("_id.ordinal", 1L);
                Document original;
                String chain;
                String consumer;
                try (var first = (RealProcessServer) Tiers.REAL_PROCESS.launch(storage, plugins)) {
                    var control = new ControlPlane(first.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    mongo.seed(input, "orders", List.of(Map.of("_id", 101, "id", 101, "note", "original")));
                    mongo.seed(input, QUIET, List.of(Map.of("_id", 42, "id", 42, "order_id", 101, "sku", "one")));
                    control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                    var resources = new java.util.LinkedHashMap<>(workspace(uri));
                    resources.compute(PIPELINE + ".tap.yml", (file, yaml) -> yaml.replace("key: [ id ]", "key: [ _id ]")
                            .replace("primary_key: id", "primary_key: _id").replace("order_id: id", "order_id: _id"));
                    control.apply(Map.of(SOURCE + ".tap.yml", resources.get(SOURCE + ".tap.yml")));
                    control.discoverSchema(SOURCE, "mongodb", Map.of("isUri", true, "uri", uri));
                    control.apply(resources);
                    var hold = admin.runCommand(new Document("configureFailPoint", "failCommand")
                            .append("mode", new Document("times", 1))
                            .append("data", new Document("failCommands", List.of("update"))
                                    .append("namespace", states.getNamespace().getFullName())
                                    .append("blockConnection", true).append("blockTimeMS", 25000)));
                    try {
                        control.lifecycle(PIPELINE, LifecycleVerb.START);
                        admin.runCommand(new Document("waitForFailPoint", "failCommand")
                                .append("timesEntered", hold.get("count", Number.class).longValue() + 1)
                                .append("maxTimeMS", 45000));
                        Await.until("the protected document and receipt while the root write is held", Duration.ofSeconds(12),
                                () -> batches.countDocuments(new Document(firstBatch).append("state", false)
                                        .append("confirmed.0", new Document("$exists", true))) == 1
                                        && items(mongo, target).equals(List.of("one")),
                                () -> control.failure(PIPELINE) + " " + batches.find(firstBatch).first()
                                        + " target=" + mongo.documents(target, VIEW) + " states=" + states.countDocuments());
                        original = progress.find().first();
                        assertThat(original.getLong("settled")).isZero();
                        assertThat(states.countDocuments(new Document("state.kind", "root"))).isZero();
                        var membership = documents.pipelineMembership(PIPELINE, SOURCE).get("_id", Document.class);
                        chain = membership.getString("chain");
                        consumer = membership.getString("consumer");
                        assertThat(documents.consumerOffset(chain, consumer).get("progress", Document.class)
                                .getList("snapshotCompletedTables", String.class)).doesNotContain("orders");
                        first.kill();
                    } finally {
                        admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                    }
                }
                mongo.delete(input, "orders", Map.of("id", 101));
                assertThat(mongo.documents(input, "orders")).isEmpty();
                assertThat(items(mongo, target)).containsExactly("one");
                assertThat(states.countDocuments(new Document("state.kind", "root"))).as("no late root after process exit").isZero();
                assertThat(batches.find(firstBatch).first().getBoolean("state")).isFalse();
                assertThat(progress.find().first()).isEqualTo(original);
                try (var second = Tiers.REAL_PROCESS.launch(storage, plugins)) {
                    var control = new ControlPlane(second.baseUrl());
                    storage.loginAndAwaitBusiness(control);
                    Await.until("the delete alone to retire the original evidence after cold recovery", WAIT,
                            () -> mongo.documents(target, VIEW).isEmpty() && batches.countDocuments(firstBatch) == 0
                                    && documents.largestSequence(chain, "orders") >= 0
                                    && documents.consumerReadSeq(chain, consumer, "orders") == documents.largestSequence(chain, "orders"),
                            () -> control.failure(PIPELINE) + " " + progress.find().first()
                                    + " target=" + mongo.documents(target, VIEW) + " sequence=" + documents.largestSequence(chain, "orders")
                                    + " offset=" + documents.consumerOffset(chain, consumer));
                    var delivered = documents.consumerOffset(chain, consumer);
                    long deletedAt = documents.largestSequence(chain, "orders");
                    var rootFloor = original.getList("cutoffs", Document.class).stream()
                            .filter(row -> "orders".equals(row.getString("table"))).findFirst().orElseThrow().getLong("through");
                    assertThat(deletedAt).isEqualTo(rootFloor + 1);
                    assertThat(delivered.getList("ringDoneThrough", Document.class))
                            .filteredOn(row -> "orders".equals(row.getString("table"))).singleElement()
                            .satisfies(row -> assertThat(row).containsEntry("sequence", deletedAt));
                    var cursor = delivered.get("progress", Document.class);
                    assertThat(cursor.getList("snapshotCompletedTables", String.class)).contains("orders", QUIET);
                    assertThat(cursor.getList("sinkAckedByTable", Document.class))
                            .filteredOn(row -> "orders".equals(row.getString("table"))).singleElement()
                            .satisfies(row -> assertThat(row.get("position", Document.class).getLong("sequence")).isGreaterThanOrEqualTo(deletedAt));
                    var resumed = progress.find().first();
                    assertThat(resumed).containsEntry("_id", original.get("_id")).containsEntry("cutoffs", original.get("cutoffs"))
                            .containsEntry("binding", original.get("binding")).containsEntry("settled", 1L);
                    assertThat(control.state(PIPELINE)).contains(PipelineState.RUNNING);
                }
            }
        }
    }

    @Test
    void aQuietTablesFirstChangeReachesTheNestAfterServerRestart(@TempDir Path plugins) throws Exception {
        restart(plugins, false);
    }

    @Test
    void anActivePeriodicReadingDrainsOnRestart(@TempDir Path plugins) throws Exception {
        restart(plugins, true);
    }

    private static void restart(Path plugins, boolean duringReading) throws Exception {
        String uri = SharedMongo.replicaSetUrl(duringReading ? "quiet_nest_drain" : "quiet_nest_input");
        var input = EndpointAddress.uri(uri);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var documents = new NativeSrsDocuments(storage)) {
            var target = EndpointAddress.uri(storage.masterUri());
            String chain;
            String consumer;
            var failures = new ListAppender<ILoggingEvent>();
            var interruptedWhileReading = new AtomicBoolean();
            var shutdown = (Logger) LoggerFactory.getLogger("io.tapstate.app.ShutdownAwait");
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
                if (duringReading) {
                    var landedAt = Await.answered("the snapshot observation", WAIT, () -> control.observedAt(PIPELINE));
                    Await.answered("a fresh observation after both snapshots landed", WAIT,
                            () -> control.observedAt(PIPELINE).filter(landedAt::isBefore));
                    failures.start();
                    shutdown.addAppender(failures);
                    awaitPeriodicReading((InProcessServer) server, interruptedWhileReading);
                }
            } finally {
                shutdown.detachAppender(failures);
                failures.stop();
            }
            if (duringReading) {
                assertThat(interruptedWhileReading.get()).as("shutdown interrupted the periodic reading").isTrue();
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
            // Spring logs bean destruction failures and can still let the next server start.
            for (var event : failures.list) {
                if ("Shutdown stage failed [business worker drain]".equals(event.getFormattedMessage())) {
                    throw new AssertionError("First close failed to drain business workers: "
                            + ThrowableProxyUtil.asString(event.getThrowableProxy()));
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static void awaitPeriodicReading(InProcessServer server, AtomicBoolean interrupted) throws Exception {
        var publisher = server.observationPublisher();
        var field = publisher.getClass().getDeclaredField("nestStateReadings");
        field.setAccessible(true);
        var read = (Function<String, ?>) field.get(publisher);
        var entered = new CompletableFuture<Void>();
        field.set(publisher, (Function<String, Object>) id -> {
            if (PIPELINE.equals(id) && Thread.currentThread().getName().startsWith("tapstate-periodic-observation-")
                    && entered.complete(null)) {
                // Wait for the real shutdown interrupt instead of guessing a gap, then preserve it for the read.
                var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (!Thread.currentThread().isInterrupted() && System.nanoTime() < deadline) {
                    try {
                        Await.pauseBeforeNextPoll(Duration.ofMillis(10));
                    } catch (InterruptedException shutdownInterrupt) {
                        Thread.currentThread().interrupt();
                    }
                }
                interrupted.set(Thread.currentThread().isInterrupted());
            }
            return read.apply(id);
        });
        entered.get(15, TimeUnit.SECONDS);
    }

    @Test
    void removingTheRetiredRootModeAllowsSharedLogChangesAndColdRestart(@TempDir Path plugins) throws Exception {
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
                var refusal = control.applyExpectingRefusal(resources);
                assertThat(refusal.status()).isEqualTo(400);
                assertThat(refusal.code()).isEqualTo("TS0490045");
                assertThat(refusal.params()).containsEntry("rootAlias", "o");
                resources.put(PIPELINE + ".tap.yml", workspace(uri).get(PIPELINE + ".tap.yml"));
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
                Await.until("the corrected root to resume", WAIT,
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

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void sharedLookupKeepsTheExistingWinnerAndDeletionForTheSameRelation(boolean physicalRoot,
            @TempDir Path plugins) throws Exception {
        String uri = SharedMongo.replicaSetUrl(physicalRoot ? "nest_lookup_physical" : "nest_lookup_winner");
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
            // The independent business identity uses the registration writer.
            // Both routes must read the selected customer once per redraw.
            if (physicalRoot) {
                pipeline = pipeline.replace("key: [ id ]", "key: [ _id ]").replace("primary_key: id", "primary_key: _id");
            }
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
                assertThat(reads).as("one physical customer for two relation keys").singleElement().satisfies(predicate ->
                        assertThat(predicate.get("_id", Document.class).get("$eq", Number.class).longValue())
                                .isEqualTo(41L));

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
                    Map.of("_id", 42, "id", 42, "order_id", 2, "product_id", 9, "sku", "two"),
                    Map.of("_id", 43, "id", 43, "order_id", 3, "product_id", 9, "sku", "early")));
            mongo.seed(input, "discounts", List.of(
                    Map.of("_id", 61, "id", 61, "item_id", 41, "line", 1, "amount", 7),
                    Map.of("_id", 62, "id", 62, "item_id", 42, "line", 1, "amount", 8),
                    Map.of("_id", 63, "id", 63, "item_id", 43, "line", 1, "amount", 9)));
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
                // Local array keys use membership records. Check the two routes and their common product.
                var members = state.find(new Document("state.kind", "member")).into(new java.util.ArrayList<>());
                assertThat(members).hasSize(7).allSatisfy(member ->
                        assertThat(member.toJson()).doesNotContain("apple", "amount", "sku"));
                assertThat(members).extracting(member -> {
                    var payload = member.get("state", Document.class).get("payload", Document.class);
                    return payload.getString("chain") + payload.getList("owner", Number.class);
                }).containsExactlyInAnyOrder("orders[1]", "orders[2]", "items[41]", "items[42]",
                        "discounts[61]", "discounts[62]", "products[9]");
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
                // A new root needs rows that existed before the original scan, including their routes.
                var delivery = SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS.on(cache);
                var beforeInsert = delivery.find().first();
                mongo.insert(input, "orders", List.of(Map.of("_id", 3, "id", 3)));
                Await.until("late order with its earlier item and current product", WAIT,
                        () -> "pear".equals(productOf(mongo, target, 3L))
                                && offsets.find().first().getList("ringDoneThrough", Document.class).stream()
                                        .anyMatch(entry -> "orders".equals(entry.getString("table")) && entry.getLong("sequence") >= 0),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(delivery.find().first().getLong("registered")).isEqualTo(beforeInsert.getLong("registered"));
                mongo.update(input, "discounts", Map.of("id", 63), Map.of("amount", 19));
                Await.until("discount update routed to the late order", WAIT, () ->
                        mongo.documents(target, VIEW).stream().anyMatch(order -> Long.valueOf(3).equals(order.get("id"))
                                && order.getList("items", Document.class).getFirst().getList("discounts", Document.class, List.of())
                                        .stream().anyMatch(d -> d.get("amount", Number.class).longValue() == 19)),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));

                // A readable miss after the full load must not hold the order until a product exists.
                mongo.update(input, "items", Map.of("id", 42), Map.of("product_id", 11));
                Await.until("order to settle without the missing product", WAIT, () ->
                        tableEntry(offsets.find().first(), "ringDoneThrough").getLong("sequence") >= 1
                                && mongo.documents(target, VIEW).stream().anyMatch(order -> Long.valueOf(2).equals(order.get("id"))
                                        && order.getList("items", Document.class).stream().anyMatch(line ->
                                                Long.valueOf(11).equals(line.get("product_id")) && !line.containsKey("product"))),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                mongo.insert(input, "products", List.of(Map.of("_id", 11, "id", 11, "name", "mango")));
                Await.until("product arrival alone to complete the order", WAIT,
                        () -> "mango".equals(productOf(mongo, target, 2L)),
                        () -> control.failure(PIPELINE) + " " + mongo.documents(target, VIEW));
                assertThat(productOf(mongo, target, 1L)).isEqualTo("plum");
                assertThat(productOf(mongo, target, 3L)).isEqualTo("pear");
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
