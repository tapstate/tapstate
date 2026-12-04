package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Qualifies the saved Source, actual CACHE replica, and ordinary copy against the pinned MongoDB PDK. */
class SrsReplicaRuntimeQualificationIT {
    private static final Duration WAIT = Duration.ofSeconds(45);
    private static final String SOURCE = "qual_source";
    private static final String TARGET = "qual_target";
    private static final String PIPELINE = "qual_copy";
    private static final String ORDERS = "orders";
    private static final String ITEMS = "items";

    @BeforeAll
    static void requireConnector() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
    }

    @Test
    void discoveredReplicaCatchesUpAndAnUnprovenKeylessRequestLeavesTheOriginalCopyRunning() throws Exception {
        String inputDatabase = "srs_replica_t5_source";
        String outputDatabase = "srs_replica_t5_target";
        String inputUri = SharedMongo.replicaSetUrl(inputDatabase);
        String outputUri = SharedMongo.replicaSetUrl(outputDatabase);
        try (var storage = PreparedNativeStore.create();
                var input = MongoClients.create(inputUri);
                var target = MongoClients.create(outputUri);
                var cache = MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage)) {
            var orders = input.getDatabase(inputDatabase).getCollection(ORDERS);
            var items = input.getDatabase(inputDatabase).getCollection(ITEMS);
            var targetOrders = target.getDatabase(outputDatabase).getCollection(ORDERS);
            var cacheDatabase = cache.getDatabase(new com.mongodb.ConnectionString(storage.cacheUri()).getDatabase());
            orders.drop();
            items.drop();
            orders.insertOne(row(1, "before-copy"));
            items.insertOne(row(1, "independent-table"));

            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            Map<String, String> definitions = workspace(inputUri, inputDatabase, outputUri, outputDatabase);
            control.apply(definitions);
            control.discoverSchema(SOURCE, "mongodb", Map.of("uri", inputUri, "database", inputDatabase));
            String capture = (String) control.srsDetails(SOURCE, "").get("capture");
            String tablePath = path(ORDERS, capture);
            Await.until("saved Source capture without a started business pipeline", WAIT,
                    () -> control.sourceResponse("GET", tablePath, Map.of(), null).statusCode() == 200,
                    () -> control.srsDetails(SOURCE, "").toString());
            var admitted = control.sourceResponse("PUT", tablePath, Map.of("enabled", true), null);
            assertThat(admitted.statusCode()).as(admitted.body()).isEqualTo(200);
            var held = Await.answered("discovered replica built in CACHE", WAIT, () -> {
                var replica = control.srsDetails(SOURCE, suffix(ORDERS, capture));
                assertThat(replica.get("failure")).isNull();
                return "READY".equals(replica.get("state")) ? java.util.Optional.of(replica) : java.util.Optional.empty();
            });
            assertThat(held).containsEntry("rowKey", Map.of("kind", "DISCOVERED", "fields", List.of("_id")));
            assertThat(held.get("dependents")).isInstanceOf(Number.class);
            String collection = (String) held.get("collection");
            assertThat(collection).startsWith("sr_").hasSize(29);
            var replicaRows = cacheDatabase.getCollection(collection);
            assertThat(replicaRows.find(new Document("_id", 1)).first()).containsEntry("name", "before-copy");

            var refused = control.sourceResponse("PUT", path(ITEMS, capture),
                    Map.of("enabled", true, "rowKey", Map.of("kind", "KEYLESS", "fields", List.of())), null);
            assertThat(refused.statusCode()).isGreaterThanOrEqualTo(400);
            var refusal = (Map<?, ?>) JsonReader.parse(refused.body());
            assertThat(refusal.get("code")).isEqualTo("TS0480054");
            assertThat(refusal.get("params")).isEqualTo(Map.of("source", SOURCE, "table", ITEMS));
            System.out.printf("SRS T5 keyless admission HTTP %d, code %s%n", refused.statusCode(), refusal.get("code"));
            var excluded = control.srsDetails(SOURCE, suffix(ITEMS, capture));
            assertThat(excluded).containsEntry("state", "EXCLUDED");
            assertThat(excluded.get("collection")).isNull();

            var siblingAdmission = control.sourceResponse("PUT", path(ITEMS, capture), Map.of("enabled", true), null);
            assertThat(siblingAdmission.statusCode()).as(siblingAdmission.body()).isEqualTo(200);
            var sibling = Await.answered("independent table replica to be ready", WAIT, () -> {
                var result = control.srsDetails(SOURCE, suffix(ITEMS, capture));
                return "READY".equals(result.get("state")) ? java.util.Optional.of(result) : java.util.Optional.empty();
            });
            assertThat(sibling.get("collection")).isNotEqualTo(collection);

            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("copy to finish initial load", WAIT,
                    () -> targetOrders.countDocuments() == 1L, () -> String.valueOf(targetOrders.countDocuments()));
            orders.insertOne(row(2, "after-copy"));
            items.insertOne(row(2, "second-table-log"));
            Await.until("replica and target to apply the same inserted row", WAIT,
                    () -> replicaRows.countDocuments(new Document("_id", 2)) == 1
                            && targetOrders.countDocuments(new Document("oid", 2)) == 1,
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            var current = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(current).containsEntry("collection", collection).containsEntry("state", "READY");
            assertThat(((Number) current.get("appliedThrough")).longValue()).isNotNegative();
            assertThat(((Number) ((Map<?, ?>) current.get("statistics")).get("numOfRows")).longValue()).isEqualTo(2L);
            var log = control.srsDetails(SOURCE, "/logs/" + ORDERS + "?capture=" + capture);
            assertThat(log).containsEntry("collection", "srs_events");
            assertThat(((Number) log.get("largestWritten")).longValue()).isNotNegative();
            assertThat(log.get("lastEventTime")).isNotNull();
            verifyBoundedStatistics(control, cacheDatabase, capture, collection);

            long confirmedInsert = ((Number) log.get("largestWritten")).longValue();
            Await.until("replica to durably apply the initial insert", WAIT,
                    () -> applied(control.srsDetails(SOURCE, suffix(ORDERS, capture))) >= confirmedInsert,
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            long beforeUpdates = applied(control.srsDetails(SOURCE, suffix(ORDERS, capture)));
            try (var changes = orders.watch(List.of(new Document("$match",
                    new Document("operationType", "update").append("documentKey._id", 2)))).cursor()) {
                assertThat(orders.updateOne(new Document("_id", 2),
                        new Document("$set", new Document("name", "first-update"))).getModifiedCount()).isEqualTo(1);
                assertThat(orders.updateOne(new Document("_id", 2),
                        new Document("$set", new Document("stage", "second-update"))).getModifiedCount()).isEqualTo(1);
                var first = Await.answered("first server change event", WAIT,
                        () -> java.util.Optional.ofNullable(changes.tryNext()));
                var second = Await.answered("second server change event", WAIT,
                        () -> java.util.Optional.ofNullable(changes.tryNext()));
                assertThat(first.getFullDocumentBeforeChange()).isNull();
                assertThat(first.getUpdateDescription().getUpdatedFields().keySet()).containsExactly("name");
                assertThat(second.getUpdateDescription().getUpdatedFields().keySet()).containsExactly("stage");
            }
            var persisted = SystemCollections.SRS_EVENTS.on(cacheDatabase);
            var updates = new Document("op", "u").append("after._id", 2);
            Await.until("both rapid updates durably logged", WAIT,
                    () -> persisted.countDocuments(updates) == 2, () -> "updates " + persisted.countDocuments(updates));
            var events = persisted.find(updates).sort(new Document("_id", 1)).into(new java.util.ArrayList<>());
            assertThat(events.getFirst().get("after", Document.class)).containsEntry("name", "first-update").doesNotContainKey("stage");
            assertThat(events.getLast().get("after", Document.class)).containsEntry("stage", "second-update");
            var before = events.getFirst().get("before", Document.class);
            if (before != null) assertThat(before).doesNotContainKeys("name", "stage");

            var failed = Await.answered("unproven replica update diagnosed", WAIT, () -> {
                var replica = control.srsDetails(SOURCE, suffix(ORDERS, capture));
                return "FAILED".equals(replica.get("state")) ? java.util.Optional.of(replica) : java.util.Optional.empty();
            });
            var diagnostic = (Map<?, ?>) failed.get("failure");
            assertThat(diagnostic.get("code")).isEqualTo("TS0480057");
            var parameters = (Map<?, ?>) diagnostic.get("params");
            assertThat(parameters.get("table")).isEqualTo(ORDERS);
            assertThat(parameters.get("sequence")).isEqualTo(String.valueOf(beforeUpdates + 1));
            assertThat(applied(failed)).isEqualTo(beforeUpdates);

            Await.until("independent Copy to catch up with both update events", WAIT, () -> {
                var row = targetOrders.find(new Document("oid", 2)).first();
                return row != null && "first-update".equals(row.getString("name"))
                        && "second-update".equals(row.getString("stage"));
            }, () -> String.valueOf(targetOrders.find(new Document("oid", 2)).first()));

            long lastUpdate = SrsLogJobRecoveryIT.logSequence(events.getLast());
            var durableThroughUpdate = new Document("captureId", capture).append("checkpoint.tables",
                    new Document("$elemMatch", new Document("table", ORDERS)
                            .append("sequence", new Document("$gte", lastUpdate))));
            var chains = SystemCollections.SRS_CHAINS.on(cacheDatabase);
            Await.until("the source checkpoint to cover both updates before the fresh snapshot", WAIT,
                    () -> chains.countDocuments(durableThroughUpdate) == 1,
                    () -> String.valueOf(chains.find(new Document("captureId", capture)).first()));

            var rebuild = control.sourceResponse("POST", "/api/sources/" + SOURCE + "/srs/replicas/"
                    + ORDERS + "/rebuild?capture=" + capture, Map.of("expectedKeyVersion", failed.get("keyVersion"),
                            "expectedGeneration", failed.get("generation"),
                            "configurationRevision", failed.get("configurationRevision")), null);
            assertThat(rebuild.statusCode()).as(rebuild.body()).isEqualTo(200);
            items.insertOne(row(3, "independent-during-rebuild"));
            Await.until("the requested table to recover in its original collection", WAIT, () -> {
                var rebuilt = control.srsDetails(SOURCE, suffix(ORDERS, capture));
                var row = replicaRows.find(new Document("_id", 2)).first();
                return "READY".equals(rebuilt.get("state")) && collection.equals(rebuilt.get("collection"))
                        && !failed.get("generation").equals(rebuilt.get("generation"))
                        && row != null && "first-update".equals(row.getString("name"))
                        && "second-update".equals(row.getString("stage"));
            }, () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)) + " CACHE control "
                    + SystemCollections.SRS_REPLICA_CONTROL.on(cacheDatabase).find(
                            new Document("_id.sourceId", SOURCE).append("_id.table", ORDERS)).first());
            var independentRows = cacheDatabase.getCollection((String) sibling.get("collection"));
            Await.until("independent replica to apply its change", WAIT,
                    () -> independentRows.countDocuments(new Document("_id", 3)) == 1,
                    () -> control.srsDetails(SOURCE, suffix(ITEMS, capture)).toString());
            assertThat(control.srsDetails(SOURCE, suffix(ITEMS, capture)).get("generation"))
                    .isEqualTo(sibling.get("generation"));

        }
    }

    @Test
    void aggregateAutomaticallyAdmitsTheReplicaAndKeepsItsExistingResultsThroughResume() throws Exception {
        String inputDatabase = "srs_aggregate_t5_source";
        String outputDatabase = "srs_aggregate_t5_target";
        String inputUri = SharedMongo.replicaSetUrl(inputDatabase);
        String outputUri = SharedMongo.replicaSetUrl(outputDatabase);
        try (var storage = PreparedNativeStore.create();
                var input = MongoClients.create(inputUri);
                var output = MongoClients.create(outputUri);
                var cache = MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage)) {
            var orders = input.getDatabase(inputDatabase).getCollection(ORDERS);
            var items = input.getDatabase(inputDatabase).getCollection(ITEMS);
            var target = output.getDatabase(outputDatabase).getCollection("totals");
            orders.drop();
            items.drop();
            orders.insertOne(row(1, "first").append("region", "EU").append("amount", 2));
            items.insertOne(row(1, "quiet"));
            var definitions = workspace(inputUri, inputDatabase, outputUri, outputDatabase);
            definitions.put(PIPELINE + ".tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: %s, srs: true }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: totals
                        from: [orders]
                        type: aggregate
                        key: [oid]
                        groupBy: { region: $region }
                        fields:
                          order_count: { count: true }
                          revenue: { sum: $amount, default: 0 }
                    serve:
                      from: totals
                      sync: [{ source: %s, write_mode: upsert, on_full_load: clear }]
                    """.formatted(PIPELINE, SOURCE, TARGET));
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            control.apply(definitions);
            control.discoverSchema(SOURCE, "mongodb", Map.of("uri", inputUri, "database", inputDatabase));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            var european = new Document("region", "EU");
            Await.until("first aggregate result", WAIT, () -> group(target.find(european).first(), 1, 2),
                    () -> control.failure(PIPELINE) + " target " + target.find(european).first());
            var capture = (String) control.srsDetails(SOURCE, "").get("capture");
            Await.until("automatically enabled aggregate input replica", WAIT,
                    () -> "READY".equals(control.srsDetails(SOURCE, suffix(ORDERS, capture)).get("state")),
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            assertThat(((Number) control.srsDetails(SOURCE, suffix(ORDERS, capture)).get("dependents")).intValue())
                    .isEqualTo(1);

            orders.insertOne(row(2, "cdc").append("region", "EU").append("amount", 5));
            Await.until("aggregate CDC result", WAIT, () -> group(target.find(european).first(), 2, 7),
                    () -> String.valueOf(target.find(european).first()));
            control.lifecycle(PIPELINE, LifecycleVerb.PAUSE);
            Await.until("aggregate pause to be observed", WAIT,
                    () -> control.state(PIPELINE).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.state(PIPELINE).toString());
            orders.insertOne(row(3, "during-pause").append("region", "EU").append("amount", 7));
            control.lifecycle(PIPELINE, LifecycleVerb.RESUME);
            Await.until("aggregate result after catch-up", WAIT, () -> group(target.find(european).first(), 3, 14),
                    () -> control.failure(PIPELINE) + " target " + target.find(european).first());

            var status = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            String collection = (String) status.get("collection");
            var rows = cache.getDatabase(storage.cacheDatabase()).getCollection(collection);
            Await.until("the replica to apply the same three source rows", WAIT, () -> rows.countDocuments() == 3,
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            long keyVersion = ((Number) status.get("keyVersion")).longValue();
            String replicaPath = path(ORDERS, capture);
            var disabled = Map.of("enabled", false, "expectedKeyVersion", keyVersion);
            var activeBlock = control.sourceResponse("PUT", replicaPath, disabled, null);
            assertThat(activeBlock.body()).contains("TS0480052", PIPELINE);
            var retained = rows.find().into(new java.util.ArrayList<>());

            control.stop(PIPELINE, false);
            Await.until("the dependent to stop before replica disablement", WAIT,
                    () -> control.state(PIPELINE).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> control.state(PIPELINE).toString());
            var disable = control.sourceResponse("PUT", replicaPath, disabled, null);
            assertThat(disable.statusCode()).as(disable.body()).isEqualTo(200);
            var disabledStatus = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(disabledStatus).containsEntry("state", "DISABLED").containsEntry("collection", collection);
            assertThat(rows.find().into(new java.util.ArrayList<>())).containsExactlyInAnyOrderElementsOf(retained);
            var change = control.sourceResponse("PUT", replicaPath,
                    Map.of("enabled", false, "expectedKeyVersion", keyVersion,
                            "rowKey", Map.of("kind", "SELECTED", "fields", List.of("oid"))), null);
            assertThat(change.body()).contains("TS0480052", PIPELINE);
            var preserved = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(preserved.get("rowKey")).isEqualTo(status.get("rowKey"));
            assertThat(((Number) preserved.get("keyVersion")).longValue()).isEqualTo(keyVersion);
        }
    }

    private static boolean group(Document result, long count, long total) {
        return result != null && result.get("order_count") instanceof Number actualCount && actualCount.longValue() == count
                && result.get("revenue") instanceof Number actualTotal && actualTotal.longValue() == total;
    }

    private static void verifyBoundedStatistics(ControlPlane control, MongoDatabase cache, String capture, String collection) {
        var tracked = List.of("srs_events", collection);
        var commands = new Document("$or", List.of(
                new Document("command.collStats", new Document("$in", tracked)),
                new Document("command.find", "srs_events").append("command.projection.ts", 1),
                new Document("command.count", new Document("$in", tracked))));
        cache.runCommand(new Document("profile", 1).append("filter", commands));
        try {
            control.srsDetails(SOURCE, suffix(ORDERS, capture));
            control.srsDetails(SOURCE, "/logs/" + ORDERS + "?capture=" + capture + "&days=30");
        } finally {
            cache.runCommand(new Document("profile", 0).append("filter", "unset"));
        }
        var profile = cache.getCollection("system.profile").find(commands).into(new java.util.ArrayList<>());
        assertThat(profile.stream()
                .map(row -> row.get("command", Document.class).get("collStats")).filter(java.util.Objects::nonNull).toList())
                .containsExactlyInAnyOrderElementsOf(tracked);
        assertThat(profile).noneMatch(row -> row.get("command", Document.class).containsKey("count"));
        var endpoints = profile.stream().filter(row -> {
            var command = row.get("command", Document.class);
            return command.containsKey("find") && command.get("filter", Document.class)
                    .get("_id", Document.class).containsKey("$in");
        }).toList();
        assertThat(endpoints).singleElement().satisfies(row -> {
                    assertThat(((Number) row.get("docsExamined")).intValue()).isLessThanOrEqualTo(2);
                    assertThat(row.getString("planSummary")).doesNotContain("COLLSCAN");
                });
        System.out.printf("SRS T5 statistics commands: %d collection stats + %d sequence query%n",
                tracked.size(), endpoints.size());
    }

    @Test
    void pinnedPreImageModeRefusesAnAfterImageThatContainsALaterUpdate() throws Exception {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
        String name = "srs_preimage_" + java.util.UUID.randomUUID().toString().substring(0, 8);
        String input = SharedMongo.replicaSetUrl(name);
        String output = SharedMongo.replicaSetUrl(name + "_out");
        try (var storage = PreparedNativeStore.create();
                var source = MongoClients.create(input);
                var target = MongoClients.create(output);
                var cache = MongoClients.create(storage.cacheUri());
                var server = Tiers.REAL_PROCESS.launch(storage)) {
            var database = source.getDatabase(name);
            database.runCommand(new Document("create", ORDERS)
                    .append("changeStreamPreAndPostImages", new Document("enabled", true)));
            var orders = database.getCollection(ORDERS);
            orders.insertOne(row(1, "before").append("stage", "initial"));
            database.getCollection(ITEMS).insertOne(row(1, "sibling"));
            var targets = target.getDatabase(name + "_out").getCollection(ORDERS);
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var definitions = workspace(input, name, output, name + "_out");
            definitions.computeIfPresent(SOURCE + ".tap.yml", (file, yaml) -> yaml.replace("preImage: false", "preImage: true"));
            control.apply(definitions);
            control.discoverSchema(SOURCE, "mongodb", Map.of("uri", input, "database", name, "preImage", true));
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            Await.until("the original Copy to finish its snapshot", WAIT, () -> targets.countDocuments() == 1,
                    () -> control.failure(PIPELINE).toString());
            String capture = (String) control.srsDetails(SOURCE, "").get("capture");
            var enabled = control.sourceResponse("PUT", path(ORDERS, capture), Map.of("enabled", true), null);
            assertThat(enabled.statusCode()).as(enabled.body()).isEqualTo(200);
            var keyless = control.sourceResponse("PUT", path(ITEMS, capture),
                    Map.of("enabled", true, "rowKey", Map.of("kind", "KEYLESS", "fields", List.of())), null);
            assertThat(keyless.body()).contains("TS0480054");
            Await.until("the discovered-key replica to finish its scan", WAIT,
                    () -> "READY".equals(control.srsDetails(SOURCE, suffix(ORDERS, capture)).get("state")),
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            long before = applied(control.srsDetails(SOURCE, suffix(ORDERS, capture)));

            try (var changes = orders.watch(List.of(new Document("$match", new Document("operationType", "update"))))
                    .fullDocumentBeforeChange(com.mongodb.client.model.changestream.FullDocumentBeforeChange.REQUIRED).cursor();
                    var session = source.startSession()) {
                session.withTransaction(() -> {
                    assertThat(orders.updateOne(session, new Document("_id", 1), new Document("$set", new Document("name", "first")))
                            .getModifiedCount()).isOne();
                    assertThat(orders.updateOne(session, new Document("_id", 1), new Document("$set", new Document("stage", "later")))
                            .getModifiedCount()).isOne();
                    return null;
                });
                var first = Await.answered("the server's first update", WAIT, () -> java.util.Optional.ofNullable(changes.tryNext()));
                var second = Await.answered("the server's second update", WAIT, () -> java.util.Optional.ofNullable(changes.tryNext()));
                assertThat(first.getUpdateDescription().getUpdatedFields().keySet()).containsExactly("name");
                assertThat(first.getFullDocumentBeforeChange()).containsEntry("name", "before").containsEntry("stage", "initial");
                assertThat(second.getUpdateDescription().getUpdatedFields().keySet()).containsExactly("stage");
                assertThat(second.getFullDocumentBeforeChange()).containsEntry("name", "first").containsEntry("stage", "initial");
            }

            var events = SystemCollections.SRS_EVENTS.on(cache.getDatabase(storage.cacheDatabase()));
            var updates = new Document("op", "u").append("after._id", 1);
            Await.until("both pinned PDK updates to land in the durable log", WAIT,
                    () -> events.countDocuments(updates) == 2, () -> String.valueOf(events.countDocuments(updates)));
            var stored = events.find(updates).sort(new Document("_id.seq", 1)).into(new java.util.ArrayList<>());
            var first = stored.getFirst();
            assertThat(first.get("before", Document.class)).containsEntry("name", "before").containsEntry("stage", "initial");
            assertThat(first.get("after", Document.class)).containsEntry("name", "first").containsEntry("stage", "later");
            var failure = Await.answered("the replica to refuse the unproved first update", WAIT, () -> {
                var state = control.srsDetails(SOURCE, suffix(ORDERS, capture));
                return "FAILED".equals(state.get("state")) ? java.util.Optional.of(state) : java.util.Optional.empty();
            });
            assertThat(((Map<?, ?>) failure.get("failure")).get("code")).isEqualTo("TS0480057");
            assertThat(applied(failure)).isEqualTo(before);
            Await.until("ordinary Copy to catch up with the final source row", WAIT, () -> {
                var row = targets.find(new Document("oid", 1)).first();
                return row != null && "first".equals(row.getString("name")) && "later".equals(row.getString("stage"));
            }, () -> String.valueOf(targets.find().first()));
        }
    }

    private static long applied(Map<String, Object> status) {
        return status.get("appliedThrough") instanceof Number position ? position.longValue() : -1;
    }

    private static String path(String table, String capture) {
        return "/api/sources/" + SOURCE + "/srs" + suffix(table, capture);
    }

    private static String suffix(String table, String capture) {
        return "/replicas/" + table + "?capture=" + capture;
    }

    private static Document row(int id, String name) {
        return new Document("_id", id).append("oid", id).append("name", name);
    }

    private static Map<String, String> workspace(String in, String inDb, String out, String outDb) {
        var definitions = new LinkedHashMap<String, String>();
        definitions.put(SOURCE + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s, preImage: false }
                mode: cdc
                tables: [orders, items]
                """.formatted(SOURCE, in, inDb));
        definitions.put(TARGET + ".tap.yml", """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s }
                """.formatted(TARGET, out, outDb));
        definitions.put(PIPELINE + ".tap.yml", """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{ id: %s, srs: true }]
                settings: { read_mode: snapshot_and_cdc }
                serve:
                  from: orders
                  sync: [{ source: %s, execution: { parallelism: 1 } }]
                """.formatted(PIPELINE, SOURCE, TARGET));
        return definitions;
    }
}
