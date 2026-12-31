package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.CaptureCreationResult;
import io.tapstate.spi.store.CapturePreparationRequest;
import io.tapstate.spi.store.FirstPipelineCreationResult;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparationInputs;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.SrsConsumerContext;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.DockerGate;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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

            var siblingAdmission = control.sourceResponse("PUT", path(ITEMS, capture),
                    Map.of("enabled", true, "rowKey", Map.of("kind", "SELECTED", "fields", List.of("oid", "name"))), null);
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
            var updates = new Document("op", "u").append("after._id", SrsLogJobRecoveryIT.storedInt32(2));
            Await.until("both rapid updates durably logged", WAIT,
                    () -> persisted.countDocuments(updates) == 2, () -> "updates " + persisted.countDocuments(updates));
            var events = persisted.find(updates).sort(new Document("_id", 1)).into(new java.util.ArrayList<>());
            assertThat(events.getFirst().get("after", Document.class)).containsEntry("name", "first-update");
            assertThat(events.getFirst().get("rowDelta", Document.class).getList("set", String.class)).containsExactly("name");
            assertThat(events.getLast().get("after", Document.class)).containsEntry("stage", "second-update");
            var before = events.getFirst().get("before", Document.class);
            if (before != null) assertThat(before).doesNotContainKeys("name", "stage");

            long appliedAssignments = SrsLogJobRecoveryIT.logSequence(events.getLast());
            Await.until("both verified assignments to advance the replica", WAIT,
                    () -> applied(control.srsDetails(SOURCE, suffix(ORDERS, capture))) == appliedAssignments,
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            assertThat(appliedAssignments).isEqualTo(beforeUpdates + 2);
            assertThat(replicaRows.find(new Document("_id", 2)).first())
                    .containsEntry("name", "first-update").containsEntry("stage", "second-update");

            assertThat(orders.replaceOne(new Document("_id", 2),
                    row(2, "replacement").append("stage", "second-update")).getModifiedCount()).isOne();
            var failed = Await.answered("an unproved full replacement is diagnosed", WAIT, () -> {
                var replica = control.srsDetails(SOURCE, suffix(ORDERS, capture));
                return "FAILED".equals(replica.get("state")) ? java.util.Optional.of(replica) : java.util.Optional.empty();
            });
            var diagnostic = (Map<?, ?>) failed.get("failure");
            assertThat(diagnostic.get("code")).isEqualTo("TS0480060");
            var parameters = (Map<?, ?>) diagnostic.get("params");
            assertThat(parameters.get("table")).isEqualTo(ORDERS);
            assertThat(parameters.get("fields")).isEqualTo("_id");
            assertThat(parameters.get("sequence")).isEqualTo(String.valueOf(appliedAssignments + 1));
            assertThat(applied(failed)).isEqualTo(appliedAssignments);

            Await.until("independent Copy to catch up with the replacement", WAIT, () -> {
                var row = targetOrders.find(new Document("oid", 2)).first();
                return row != null && "replacement".equals(row.getString("name"))
                        && "second-update".equals(row.getString("stage"));
            }, () -> String.valueOf(targetOrders.find(new Document("oid", 2)).first()));

            long lastUpdate = appliedAssignments + 1;
            var durableThroughUpdate = new Document("captureId", capture).append("checkpoint.tables",
                    new Document("$elemMatch", new Document("table", ORDERS)
                            .append("sequence", new Document("$gte", lastUpdate))));
            var chains = SystemCollections.SRS_CHAINS.on(cacheDatabase);
            Await.until("the source checkpoint to cover the replacement before the fresh snapshot", WAIT,
                    () -> chains.countDocuments(durableThroughUpdate) == 1,
                    () -> String.valueOf(chains.find(new Document("captureId", capture)).first()));

            String chain = chains.find(new Document("captureId", capture)).first().getString("_id");
            var copyOffsets = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cacheDatabase);
            String consumer = io.tapstate.spi.store.SrsConsumerId.of(PIPELINE, SOURCE).value();
            var copyIdentity = new Document("_id.chain", chain).append("_id.consumer", consumer);
            var copyAtReplacement = new Document(copyIdentity).append("ringDoneThrough", new Document("$elemMatch",
                    new Document("table", ORDERS).append("sequence", lastUpdate)));
            Await.until("independent Copy to durably confirm the rejected replacement", WAIT,
                    () -> copyOffsets.countDocuments(copyAtReplacement) == 1,
                    () -> String.valueOf(copyOffsets.find(copyIdentity).first()));

            int burstSize = 128;
            int firstId = 1000;
            int markerId = firstId + burstSize - 1;
            String marker = "after-replica-refusal-tail";
            var burst = java.util.stream.IntStream.rangeClosed(firstId, markerId)
                    .mapToObj(id -> row(id, id == markerId ? marker : "after-replica-refusal")).toList();
            orders.insertMany(burst);
            long burstEnd = lastUpdate + burstSize;
            var loggedBurst = new Document("_id.ring", io.tapstate.runtime.srs.SrsRingbuffer.ringName(chain, ORDERS))
                    .append("_id.seq", new Document("$gt", lastUpdate).append("$lte", burstEnd)).append("op", "i");
            var capturedBurst = new Document("captureId", capture).append("checkpoint.tables", new Document("$elemMatch",
                    new Document("table", ORDERS).append("sequence", burstEnd)));
            var copyAtBurstEnd = new Document(copyIdentity).append("ringDoneThrough", new Document("$elemMatch",
                    new Document("table", ORDERS).append("sequence", burstEnd)));
            Await.until("shared capture and independent Copy to durably reach the burst tail", WAIT,
                    () -> chains.countDocuments(capturedBurst) == 1 && copyOffsets.countDocuments(copyAtBurstEnd) == 1
                            && targetOrders.countDocuments(new Document("oid", markerId).append("name", marker)) == 1,
                    () -> chains.find(new Document("captureId", capture)).first() + " " + copyOffsets.find(copyIdentity).first());
            var logged = persisted.find(loggedBurst).sort(new Document("_id.seq", 1)).into(new java.util.ArrayList<>());
            assertThat(logged).extracting(SrsLogJobRecoveryIT::logSequence).containsExactlyElementsOf(
                    java.util.stream.LongStream.rangeClosed(lastUpdate + 1, burstEnd).boxed().toList());
            var expectedBurst = burst.stream().map(row -> new Document("oid", row.getInteger("oid"))
                    .append("name", row.getString("name"))).toList();
            assertThat(logged).extracting(entry -> entry.get("after", Document.class)).extracting(row ->
                    new Document("oid", SrsLogJobRecoveryIT.readInt32(row, "oid")).append("name", row.getString("name")))
                    .containsExactlyElementsOf(expectedBurst);
            var targetBurst = new Document("oid", new Document("$gte", firstId).append("$lte", markerId));
            assertThat(targetOrders.find(targetBurst).sort(new Document("oid", 1))
                    .map(row -> new Document("oid", row.get("oid", Number.class).intValue()).append("name", row.getString("name")))
                    .into(new java.util.ArrayList<>())).containsExactlyElementsOf(expectedBurst);
            assertThat(replicaRows.countDocuments(new Document("_id", new Document("$gte", firstId).append("$lte", markerId)))).isZero();

            var stillFailed = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(stillFailed).containsEntry("state", "FAILED").containsEntry("collection", collection)
                    .containsEntry("generation", failed.get("generation")).containsEntry("keyVersion", failed.get("keyVersion"));
            var sameDiagnostic = (Map<?, ?>) stillFailed.get("failure");
            assertThat(sameDiagnostic.get("code")).isEqualTo(diagnostic.get("code"));
            assertThat(sameDiagnostic.get("params")).isEqualTo(parameters);
            assertThat(applied(stillFailed)).isEqualTo(appliedAssignments);
            var heldFailure = SystemCollections.SRS_REPLICA_CONTROL.on(cacheDatabase).find(
                    new Document("_id.sourceId", SOURCE).append("_id.table", ORDERS)).first();
            assertThat(heldFailure).containsEntry("collection", collection)
                    .containsEntry("generation", ((Number) failed.get("generation")).longValue())
                    .containsEntry("acknowledgedThrough", appliedAssignments);
            System.out.printf("SRS replica diagnostic held after %d follow-on events code=%s replicaACK=%d copyACK=%d%n",
                    burstSize, sameDiagnostic.get("code"), appliedAssignments, burstEnd);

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
                        && row != null && "replacement".equals(row.getString("name"))
                        && "second-update".equals(row.getString("stage"));
            }, () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)) + " CACHE control "
                    + SystemCollections.SRS_REPLICA_CONTROL.on(cacheDatabase).find(
                            new Document("_id.sourceId", SOURCE).append("_id.table", ORDERS)).first());
            var independentRows = cacheDatabase.getCollection((String) sibling.get("collection"));
            Await.until("independent replica to apply its change", WAIT,
                    () -> independentRows.countDocuments(new Document("oid", 3)) == 1,
                    () -> control.srsDetails(SOURCE, suffix(ITEMS, capture)).toString());
            assertThat(control.srsDetails(SOURCE, suffix(ITEMS, capture)).get("generation"))
                    .isEqualTo(sibling.get("generation"));

            var itemsLog = control.srsDetails(SOURCE, "/logs/" + ITEMS + "?capture=" + capture);
            long beforeDelete = ((Number) itemsLog.get("largestWritten")).longValue();
            Await.until("the selected-key replica to confirm its last insert", WAIT,
                    () -> applied(control.srsDetails(SOURCE, suffix(ITEMS, capture))) == beforeDelete,
                    () -> control.srsDetails(SOURCE, suffix(ITEMS, capture)).toString());
            assertThat(items.deleteOne(new Document("_id", 3)).getDeletedCount()).isOne();
            var rejectedDelete = Await.answered("a delete without a complete selected key is diagnosed", WAIT, () -> {
                var replica = control.srsDetails(SOURCE, suffix(ITEMS, capture));
                return "FAILED".equals(replica.get("state")) ? java.util.Optional.of(replica) : java.util.Optional.empty();
            });
            var deleteDiagnostic = (Map<?, ?>) rejectedDelete.get("failure");
            var deleteParams = (Map<?, ?>) deleteDiagnostic.get("params");
            assertThat(deleteDiagnostic.get("code")).isEqualTo("TS0480062");
            assertThat(deleteParams.get("table")).isEqualTo(ITEMS);
            assertThat(deleteParams.get("fields")).isEqualTo("oid, name");
            assertThat(applied(rejectedDelete)).isEqualTo(beforeDelete);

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
            String sourceNode = "orders_input";
            var definitions = workspace(inputUri, inputDatabase, outputUri, outputDatabase);
            definitions.put(PIPELINE + ".tap.yml", """
                    version: tapstate/v1
                    kind: pipeline
                    id: %s
                    source: [{ id: %s, as: %s, srs: true }]
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: totals
                        from: [%s.orders]
                        type: aggregate
                        key: [oid]
                        groupBy: { region: $region }
                        fields:
                          order_count: { count: true }
                          revenue: { sum: $amount, default: 0 }
                    serve:
                      from: totals
                      sync: [{ source: %s, write_mode: upsert, on_full_load: clear }]
                    """.formatted(PIPELINE, SOURCE, sourceNode, sourceNode, TARGET));
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var sourceFile = SOURCE + ".tap.yml";
            var blockedDefinitions = new LinkedHashMap<>(definitions);
            blockedDefinitions.put(sourceFile, definitions.get(sourceFile) + "srs: { enabled: false }\n");
            var publication = control.applyExpectingRefusal(blockedDefinitions);
            assertThat(publication.status()).isEqualTo(400);
            assertThat(publication.code()).isEqualTo("TS0350019");
            assertThat(publication.params()).isEqualTo(Map.of("pipeline", PIPELINE, "source", SOURCE,
                    "node", sourceNode, "operator", "aggregate"));
            // A previously published aggregate can still encounter a disabled Source at start.
            control.apply(definitions);
            control.apply(Map.of(sourceFile, blockedDefinitions.get(sourceFile)));
            control.discoverSchema(SOURCE, "mongodb", Map.of("uri", inputUri, "database", inputDatabase));
            String sourcePath = "/api/sources/" + SOURCE;
            var configuration = control.sourceResponse("GET", sourcePath, Map.of(), null);
            assertThat(configuration.statusCode()).isEqualTo(200);
            var blockedSource = control.sourceResponse("POST", "/api/pipelines/" + PIPELINE + ":start", Map.of(), null);
            assertThat(blockedSource.statusCode()).as(blockedSource.body()).isGreaterThanOrEqualTo(400);
            var refused = (Map<?, ?>) JsonReader.parse(blockedSource.body());
            assertThat(refused.get("code")).isEqualTo("TS0480056");
            assertThat(refused.get("params")).isEqualTo(Map.of("pipeline", PIPELINE, "source", SOURCE));
            assertThat(target.countDocuments()).isZero();
            assertThat(control.srsDetails(SOURCE, "")).containsEntry("logsEnabled", false);
            assertThat(control.sourceResponse("GET", sourcePath, Map.of(), null).headers().firstValue("ETag"))
                    .isEqualTo(configuration.headers().firstValue("ETag"));
            assertThat(SystemCollections.SRS_REPLICA_CONTROL.on(cache.getDatabase(storage.cacheDatabase()))
                    .countDocuments(new Document("_id.sourceId", SOURCE))).isZero();

            definitions.put(sourceFile, definitions.get(sourceFile) + "srs: { enabled: true }\n");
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
            var beforePeer = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(((Number) beforePeer.get("dependents")).intValue()).isEqualTo(1);

            String peerPipeline = PIPELINE + "_peer";
            String peerResult = "totals_peer";
            definitions.put(peerPipeline + ".tap.yml", definitions.get(PIPELINE + ".tap.yml")
                    .replace("id: " + PIPELINE, "id: " + peerPipeline)
                    .replace("id: totals", "id: " + peerResult)
                    .replace("from: totals", "from: " + peerResult));
            control.apply(definitions);
            control.lifecycle(peerPipeline, LifecycleVerb.START);
            var peerTarget = output.getDatabase(outputDatabase).getCollection(peerResult);
            Await.until("the second aggregate to deliver its first result", WAIT,
                    () -> group(peerTarget.find(european).first(), 1, 2),
                    () -> control.failure(peerPipeline) + " target " + peerTarget.find(european).first());
            var shared = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(shared).containsEntry("collection", beforePeer.get("collection"))
                    .containsEntry("generation", beforePeer.get("generation"));
            assertThat(((Number) shared.get("dependents")).intValue()).isEqualTo(2);
            assertThat(SystemCollections.SRS_REPLICA_CONTROL.on(cache.getDatabase(storage.cacheDatabase()))
                    .countDocuments(new Document("_id.sourceId", SOURCE)
                            .append("_id.captureBinding", capture).append("_id.table", ORDERS))).isOne();
            control.lifecycle(peerPipeline, LifecycleVerb.PAUSE);
            Await.until("the peer aggregate to pause", WAIT,
                    () -> control.state(peerPipeline).filter(PipelineState.PAUSED::equals).isPresent(),
                    () -> control.state(peerPipeline).toString());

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

            control.lifecycle(peerPipeline, LifecycleVerb.RESUME);
            Await.until("the peer aggregate to apply the same result after catch-up", WAIT,
                    () -> group(peerTarget.find(european).first(), 3, 14),
                    () -> control.failure(peerPipeline) + " target " + peerTarget.find(european).first());
            control.stop(peerPipeline, false);
            Await.until("the peer aggregate to stop without changing the shared replica", WAIT,
                    () -> control.state(peerPipeline).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> control.state(peerPipeline).toString());

            var status = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(status).containsEntry("collection", beforePeer.get("collection"))
                    .containsEntry("generation", beforePeer.get("generation"));
            String collection = (String) status.get("collection");
            var rows = cache.getDatabase(storage.cacheDatabase()).getCollection(collection);
            Await.until("the replica to apply the same three source rows", WAIT, () -> rows.countDocuments() == 3,
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            long keyVersion = ((Number) status.get("keyVersion")).longValue();
            String replicaPath = path(ORDERS, capture);
            var disabled = Map.of("enabled", false, "expectedKeyVersion", keyVersion);
            var activeBlock = control.sourceResponse("PUT", replicaPath, disabled, null);
            assertThat(activeBlock.body()).contains("TS0480052", PIPELINE);
            var runningKeyChange = control.sourceResponse("PUT", replicaPath,
                    Map.of("enabled", true, "expectedKeyVersion", keyVersion,
                            "rowKey", Map.of("kind", "SELECTED", "fields", List.of("oid"))), null);
            assertThat(runningKeyChange.body()).contains("TS0480052", PIPELINE);
            var afterRefusal = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(afterRefusal).containsEntry("rowKey", status.get("rowKey"))
                    .containsEntry("keyVersion", status.get("keyVersion"))
                    .containsEntry("generation", status.get("generation"))
                    .containsEntry("collection", collection).containsEntry("state", "READY");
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
        String logCollection = SystemCollections.SRS_EVENTS.collectionName();
        var tracked = List.of(logCollection, collection);
        var controls = SystemCollections.SRS_REPLICA_CONTROL.on(cache);
        var controlKey = new Document("collection", collection);
        var before = Await.answered("the replica to durably acknowledge its inserted row", WAIT, () ->
                java.util.Optional.ofNullable(controls.find(controlKey).first())
                        .filter(row -> row.getLong("acknowledgedThrough") >= 0));
        var logs = SystemCollections.SRS_EVENTS.on(cache);
        Await.until("records from both fixture rings in the physical shared log", WAIT,
                () -> logs.distinct("_id.ring", String.class).into(new java.util.ArrayList<>()).size() >= 2,
                () -> logs.distinct("_id.ring", String.class).into(new java.util.ArrayList<>()).toString());

        // The observers run with profiling disabled so the command evidence covers only the HTTP reads.
        var expectedLog = cache.runCommand(new Document("collStats", logCollection));
        var expectedReplica = cache.runCommand(new Document("collStats", collection));
        var commands = new Document("$or", List.of(
                new Document("command.collStats", new Document("$in", tracked)),
                new Document("command.find", logCollection).append("command.projection.ts", 1),
                new Document("command.count", new Document("$in", tracked))));
        Map<String, Object> replica;
        Map<String, Object> log;
        cache.runCommand(new Document("profile", 1).append("filter", commands));
        try {
            replica = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            log = control.srsDetails(SOURCE, "/logs/" + ORDERS + "?capture=" + capture + "&days=30");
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
        assertThat(log).containsEntry("collection", logCollection);
        assertThat(((Number) log.get("collectionRows")).longValue()).isEqualTo(expectedLog.get("count", Number.class).longValue());
        assertThat(((Number) log.get("collectionBytes")).longValue()).isEqualTo(expectedLog.get("size", Number.class).longValue());

        assertThat(replica).containsEntry("collection", collection).containsEntry("state", "READY");
        var statistics = (Map<?, ?>) replica.get("statistics");
        assertThat(((Number) statistics.get("numOfRows")).longValue()).isEqualTo(expectedReplica.get("count", Number.class).longValue());
        assertThat(((Number) statistics.get("storageSize")).longValue()).isEqualTo(expectedReplica.get("size", Number.class).longValue());
        assertThat(controls.find(controlKey).first()).isEqualTo(before);
        System.out.printf("SRS T5 statistics commands: %d collection stats + %d sequence query%n",
                tracked.size(), endpoints.size());
        System.out.printf("SRS statistics match MongoDB: shared log %s rows/%s bytes, replica %s rows/%s bytes%n",
                expectedLog.get("count"), expectedLog.get("size"), expectedReplica.get("count"), expectedReplica.get("size"));
    }

    @Test
    void pinnedPreImageModeAppliesOnlyTheFieldsAssignedByTheOriginalEvent() throws Exception {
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

            var updateFilter = List.of(new Document("$match", new Document("operationType", "update")));
            try (var changes = orders.watch(updateFilter)
                    .fullDocument(com.mongodb.client.model.changestream.FullDocument.REQUIRED)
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
                assertThat(first.getFullDocument()).containsEntry("name", "first").containsEntry("stage", "initial");
                assertThat(second.getFullDocument()).containsEntry("name", "first").containsEntry("stage", "later");
                assertThat(first.getDocumentKey()).isEqualTo(second.getDocumentKey());
                assertThat(first.getClusterTime()).isEqualTo(second.getClusterTime());
                assertThat(first.getResumeToken()).isNotNull().isNotEqualTo(second.getResumeToken());
                try (var replay = orders.watch(updateFilter)
                        .fullDocument(com.mongodb.client.model.changestream.FullDocument.REQUIRED)
                        .fullDocumentBeforeChange(com.mongodb.client.model.changestream.FullDocumentBeforeChange.REQUIRED)
                        .resumeAfter(first.getResumeToken()).cursor()) {
                    var next = Await.answered("the exact native post-image after reopening the cursor", WAIT,
                            () -> java.util.Optional.ofNullable(replay.tryNext()));
                    assertThat(next.getResumeToken()).isEqualTo(second.getResumeToken());
                    assertThat(next.getFullDocument()).isEqualTo(second.getFullDocument());
                }
            }

            var events = SystemCollections.SRS_EVENTS.on(cache.getDatabase(storage.cacheDatabase()));
            var updates = new Document("op", "u").append("after._id", SrsLogJobRecoveryIT.storedInt32(1));
            Await.until("both pinned PDK updates to land in the durable log", WAIT,
                    () -> events.countDocuments(updates) == 2, () -> String.valueOf(events.countDocuments(updates)));
            var stored = events.find(updates).sort(new Document("_id.seq", 1)).into(new java.util.ArrayList<>());
            var first = stored.getFirst();
            assertThat(first.get("before", Document.class)).containsEntry("name", "before").containsEntry("stage", "initial");
            assertThat(first.get("after", Document.class)).containsEntry("name", "first").containsEntry("stage", "later");
            assertThat(first.get("rowDelta", Document.class).getList("set", String.class)).containsExactly("name");
            assertThat(stored.getLast().get("rowDelta", Document.class).getList("set", String.class)).containsExactly("stage");
            long last = SrsLogJobRecoveryIT.logSequence(stored.getLast());
            Await.until("the replica to durably confirm both exact assignments", WAIT,
                    () -> applied(control.srsDetails(SOURCE, suffix(ORDERS, capture))) == last,
                    () -> control.srsDetails(SOURCE, suffix(ORDERS, capture)).toString());
            var status = control.srsDetails(SOURCE, suffix(ORDERS, capture));
            assertThat(status).containsEntry("state", "READY");
            assertThat(cache.getDatabase(storage.cacheDatabase()).getCollection((String) status.get("collection"))
                    .find(new Document("_id", 1)).first()).containsEntry("name", "first").containsEntry("stage", "later");
            Await.until("ordinary Copy to catch up with the final source row", WAIT, () -> {
                var row = targets.find(new Document("oid", 1)).first();
                return row != null && "first".equals(row.getString("name")) && "later".equals(row.getString("stage"));
            }, () -> String.valueOf(targets.find().first()));
        }
    }


    @Test
    void pinnedDeltaModePersistsReportedRemovalsAndExplicitNull() throws Exception {
        String databaseName = "srs_delta_" + java.util.UUID.randomUUID().toString().substring(0, 8);
        String input = SharedMongo.replicaSetUrl(databaseName);
        String output = SharedMongo.replicaSetUrl(databaseName + "_out");
        var definitions = workspace(input, databaseName, output, databaseName + "_out");
        definitions.computeIfPresent(PIPELINE + ".tap.yml", (file, yaml) -> yaml.replace("srs: true }",
                "srs: true, nodeConfig: {preImage: false, enableFillingModifiedData: false} }"));
        try (var storage = PreparedNativeStore.create();
                var source = MongoClients.create(input);
                var target = MongoClients.create(output);
                var cache = MongoClients.create(storage.cacheUri());
                var server = launchWithDeltaReader(storage, definitions)) {
            var database = source.getDatabase(databaseName);
            var orders = database.getCollection(ORDERS);
            var labels = java.util.stream.IntStream.rangeClosed(1, 24).boxed().toList();
            orders.insertMany(List.of(
                    row(1, "before").append("optional", "keep").append("labels", labels),
                    row(2, "before").append("optional", "keep").append("labels", labels),
                    row(3, "before").append("optional", "keep").append("labels", labels),
                    row(4, "before").append("optional", "keep").append("labels", labels)));
            database.getCollection(ITEMS).insertOne(row(1, "sibling"));
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            String peer = "fresh_delta";
            definitions.put(peer + ".tap.yml", definitions.get(PIPELINE + ".tap.yml").replace(PIPELINE, peer));
            control.apply(definitions);
            control.discoverSchema(SOURCE, "mongodb", Map.of("uri", input, "database", databaseName, "preImage", false));

            String defaultCapture = (String) control.srsDetails(SOURCE, "").get("capture");
            var cacheDatabase = cache.getDatabase(storage.cacheDatabase());
            var chains = SystemCollections.SRS_CHAINS.on(cacheDatabase);
            var otherCaptures = new Document("captureId", new Document("$ne", defaultCapture));
            var chain = chains.find(otherCaptures).first();
            assertThat(chain).isNotNull();
            control.lifecycle(peer, LifecycleVerb.START);
            Await.until("a fresh delta-only subscription to be rejected", WAIT,
                    () -> control.state(peer).orElse(null) == PipelineState.FAILED, () -> control.failure(peer).toString());
            assertThat(control.failure(peer).orElseThrow().code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT.code());
            assertThat(chains.countDocuments(otherCaptures)).isOne();
            assertThat(SystemCollections.SRS_CONSUMERS.on(cacheDatabase).countDocuments()).isOne();
            control.lifecycle(PIPELINE, LifecycleVerb.START);
            var targets = target.getDatabase(databaseName + "_out").getCollection(ORDERS);
            Await.until("the Copy on the explicit binding to finish its snapshot", WAIT,
                    () -> targets.countDocuments() == 4, () -> control.failure(PIPELINE).toString());

            var assignment = new Document("$set", new Document("name", "same"));
            try (var changes = orders.watch(List.of(new Document("$match", new Document("operationType", "update")))).cursor()) {
                assertThat(orders.updateOne(new Document("_id", 1), assignment).getModifiedCount()).isOne();
                var assignmentAndRemoval = new Document(assignment).append("$unset", new Document("optional", ""));
                assertThat(orders.updateOne(new Document("_id", 2), assignmentAndRemoval).getModifiedCount()).isOne();
                assertThat(orders.updateOne(new Document("_id", 3),
                        new Document("$set", new Document("optional", null))).getModifiedCount()).isOne();
                var assignmentAndTruncation = new Document("$set", new Document("name", "same")
                        .append("labels", new Document("$slice", List.of("$labels", 23))));
                assertThat(orders.updateOne(new Document("_id", 4),
                        List.of(assignmentAndTruncation)).getModifiedCount()).isOne();
                var first = Await.answered("the server's assignment", WAIT, () -> java.util.Optional.ofNullable(changes.tryNext()));
                var second = Await.answered("the server's assignment with removal", WAIT,
                        () -> java.util.Optional.ofNullable(changes.tryNext()));
                var explicitNull = Await.answered("the server's explicit null", WAIT,
                        () -> java.util.Optional.ofNullable(changes.tryNext()));
                var truncation = Await.answered("the server's assignment with array truncation", WAIT,
                        () -> java.util.Optional.ofNullable(changes.tryNext()));
                assertThat(first.getUpdateDescription().getUpdatedFields()).isEqualTo(second.getUpdateDescription().getUpdatedFields());
                assertThat(first.getUpdateDescription().getRemovedFields()).isEmpty();
                assertThat(second.getUpdateDescription().getRemovedFields()).containsExactly("optional");
                assertThat(explicitNull.getUpdateDescription().getUpdatedFields().get("optional").isNull()).isTrue();
                assertThat(truncation.getUpdateDescription().getUpdatedFields()).isEqualTo(first.getUpdateDescription().getUpdatedFields());
                assertThat(truncation.getUpdateDescription().getRemovedFields()).isEmpty();
                assertThat(truncation.getUpdateDescription().getTruncatedArrays())
                        .singleElement().satisfies(change -> {
                            assertThat(change.getField()).isEqualTo("labels");
                            assertThat(change.getNewSize()).isEqualTo(23);
                        });
            }

            var events = SystemCollections.SRS_EVENTS.on(cacheDatabase);
            var ring = io.tapstate.runtime.srs.SrsRingbuffer.ringName(chain.getString("_id"), ORDERS);
            var updates = new Document("op", "u").append("_id.ring", ring);
            Await.until("all four updates in durable SRS", WAIT, () -> events.countDocuments(updates) == 4,
                    () -> String.valueOf(events.countDocuments(updates)));
            List<Document> stored = events.find(updates).sort(new Document("_id.seq", 1)).into(new java.util.ArrayList<>());
            assertThat(stored).hasSize(4);
            var log = new io.tapstate.adapters.mongostore.MongoSrsLogStore(events);
            var codecs = new io.tapdata.entity.codec.TapCodecsRegistry();
            for (int id : List.of(1, 2, 4)) {
                var event = stored.get(id - 1);
                var carried = SrsLogJobRecoveryIT.storedInt32(id);
                assertThat(event.get("after", Document.class)).containsOnly(
                        Map.entry("_id", carried), Map.entry("name", "same"));
                long sequence = event.get("_id", Document.class).getLong("seq");
                var saved = log.load(ring, sequence).orElseThrow();
                var image = io.tapstate.core.event.Envelope.update(saved.ts(), ORDERS, saved.before(), saved.after(), null);
                var replay = (io.tapdata.entity.event.dml.TapUpdateRecordEvent)
                        io.tapstate.adapters.pdk.TapEventCodec.encode(image, codecs);
                assertThat(replay.getAfter()).containsOnly(Map.entry("_id", id), Map.entry("name", "same"));
            }
            assertThat(stored.get(0).get("before")).isEqualTo(stored.get(1).get("before"));
            assertThat(stored.get(0).get("before")).isEqualTo(stored.get(3).get("before"));
            assertThat(stored.get(2).get("after", Document.class)).containsEntry("optional", null);
            var simple = stored.get(0).get("rowDelta", Document.class);
            assertThat(simple.getList("set", String.class)).containsExactly("name");
            assertThat(simple.getList("unset", String.class)).isEmpty();
            assertThat(stored.get(1).get("rowDelta", Document.class).getList("unset", String.class)).containsExactly("optional");
            assertThat(stored.get(2).get("rowDelta", Document.class).getList("set", String.class)).containsExactly("optional");
            assertThat(stored.get(3).get("rowDelta", Document.class)).isEqualTo(simple);
            assertThat(orders.find(new Document("_id", 1)).first()).containsEntry("optional", "keep");
            assertThat(orders.find(new Document("_id", 2)).first()).doesNotContainKey("optional");
            assertThat(orders.find(new Document("_id", 3)).first()).containsEntry("optional", null);
            assertThat(orders.find(new Document("_id", 1)).first().getList("labels", Integer.class)).hasSize(24);
            assertThat(orders.find(new Document("_id", 4)).first().getList("labels", Integer.class)).hasSize(23);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"FULL", "DEFAULT"})
    void fixedColumnReplayPatchesOneCompositeRowAndRefusesAMissingPredecessor(String identity) throws Exception {
        RealConnectorGate.require("postgres");
        var pg = SharedPostgres.settings("srs_fields_" + java.util.UUID.randomUUID().toString().substring(0, 8));
        try (var connection = SharedPostgres.connect(pg); var sql = connection.createStatement();
                var storage = PreparedNativeStore.create(); var cache = MongoClients.create(storage.cacheUri());
                var server = Tiers.IN_PROCESS.launch(storage)) {
            sql.execute("CREATE TABLE hospitals (patient varchar, hospital varchar, note varchar, wide text,"
                    + " PRIMARY KEY(patient,hospital))");
            sql.execute("ALTER TABLE hospitals ALTER COLUMN wide SET STORAGE EXTERNAL");
            sql.execute("ALTER TABLE hospitals REPLICA IDENTITY " + identity);
            sql.execute("INSERT INTO hospitals VALUES ('P1','H7','initial',repeat('wide',4096)),"
                    + "('P1','H8','keep','left'),('P2','H7','keep','right')");
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("postgres", ConnectorJars.bytesFor("postgres"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
            var config = new LinkedHashMap<>(pg);
            config.put("user", config.remove("username"));
            config.put("schema", "public");
            control.apply(Map.of(SOURCE + ".tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: %s
                    connector: postgres
                    config: {host: %s, port: %s, database: %s, schema: public, user: %s, password: %s}
                    mode: cdc
                    tables: [hospitals]
                    """.formatted(SOURCE, pg.get("host"), pg.get("port"), pg.get("database"),
                            pg.get("username"), pg.get("password"))));
            control.discoverSchema(SOURCE, "postgres", config);
            var capture = (String) control.srsDetails(SOURCE, "").get("capture");
            var path = path("hospitals", capture);
            Await.until("capture to admit hospitals", WAIT,
                    () -> control.sourceResponse("GET", path, null, null).statusCode() == 200,
                    () -> control.srsDetails(SOURCE, "").toString());
            control.sourceRequest("PUT", path, Map.of("enabled", true), null, 200);
            var suffix = suffix("hospitals", capture);
            var ready = Await.answered("the hospital snapshot", WAIT, () -> {
                var status = control.srsDetails(SOURCE, suffix);
                assertThat(status.get("failure")).isNull();
                return "READY".equals(status.get("state")) ? java.util.Optional.of(status) : java.util.Optional.empty();
            });
            var database = cache.getDatabase(storage.cacheDatabase());
            var replica = database.getCollection((String) ready.get("collection"));
            var key = new Document("_id", new Document("patient", "P1").append("hospital", "H7"));
            assertThat(replica.find(key).first()).containsEntry("note", "initial");
            var writes = new Document("ns", replica.getNamespace().getFullName())
                    .append("op", new Document("$in", List.of("update", "insert", "remove")));
            var profile = database.getCollection("system.profile");
            var start = applied(ready);
            var where = " WHERE patient='P1' AND hospital='H7'";
            database.runCommand(new Document("profile", 1).append("filter", writes));
            try {
                for (String value : List.of("'corrected'", "'corrected'", "NULL")) {
                    assertThat(sql.executeUpdate("UPDATE hospitals SET note=" + value + where)).isOne();
                    long expected = ++start;
                    Await.until("confirmed hospital update " + expected, WAIT, () -> {
                        var current = control.srsDetails(SOURCE, suffix);
                        assertThat(current.get("failure")).as("status %s", current).isNull();
                        return "READY".equals(current.get("state")) && applied(current) == expected;
                    }, () -> control.srsDetails(SOURCE, suffix).toString());
                    assertThat(replica.find(key).first()).containsEntry("note", value.equals("NULL") ? null : "corrected")
                            .containsEntry("wide", "wide".repeat(4096));
                }
                assertThat(replica.countDocuments(new Document("note", "keep"))).isEqualTo(2);
                assertThat(replica.countDocuments()).isEqualTo(3);
                // An out-of-band loss must be detected before the next PDK write is issued.
                database.runCommand(new Document("profile", 0).append("filter", "unset"));
                assertThat(replica.deleteOne(key).getDeletedCount()).isOne();
                database.runCommand(new Document("profile", 1).append("filter", writes));
                assertThat(sql.executeUpdate("UPDATE hospitals SET note='missing'" + where)).isOne();
                var stopped = Await.answered("the missing row to stop only its replica", WAIT, () -> {
                    var status = control.srsDetails(SOURCE, suffix);
                    return "FAILED".equals(status.get("state")) ? java.util.Optional.of(status) : java.util.Optional.empty();
                });
                assertThat(((Map<?, ?>) stopped.get("failure")).get("code")).isEqualTo("TS0480066");
                assertThat(applied(stopped)).isEqualTo(start);
                assertThat(replica.countDocuments(key)).isZero();
            } finally {
                database.runCommand(new Document("profile", 0).append("filter", "unset"));
            }
            var commands = profile.find(writes).sort(new Document("$natural", 1)).into(new java.util.ArrayList<>());
            assertThat(commands).hasSize(3);
            for (var row : commands) {
                var command = row.get("command", Document.class);
                assertThat(command.get("q")).isEqualTo(key);
                assertThat(command.getBoolean("upsert", false)).isFalse();
                var update = command.get("u", Document.class);
                assertThat(update).containsOnlyKeys("$set");
                var assigned = update.get("$set", Document.class);
                assertThat(assigned).containsKey("note").doesNotContainKeys("_id", "patient", "hospital");
                if ("DEFAULT".equals(identity)) assertThat(assigned).containsOnlyKeys("note");
                assertThat(row.get("nMatched", Number.class).intValue()).isOne();
            }
            assertThat(commands.get(1).get("nModified", Number.class).intValue()).isZero();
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

    // Seed a stopped pre-upgrade reader through the storage contracts. Only that member can
    // reopen its node-specific log. A fresh reader must use the Source capabilities.
    private static ServerHandle launchWithDeltaReader(PreparedNativeStore storage, Map<String, String> definitions)
            throws Exception {
        var parser = new io.tapstate.core.dsl.DslParser();
        var source = (SourceResource) parser.parse(definitions.get(SOURCE + ".tap.yml"));
        var pipeline = (PipelineResource) parser.parse(definitions.get(PIPELINE + ".tap.yml"));
        var connection = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                storage.cacheUri(), storage.cacheDatabase(), null);
        var ttl = Duration.ofMinutes(2);
        try (var config = MongoConfigurationDomain.openExisting(new MongoConnectionSettings(
                storage.configurationUri(), null, Duration.ofSeconds(5)));
                var cache = MongoCacheDomain.connect(connection, Duration.ofSeconds(5), "delta-reader")) {
            config.artifacts().create(source);
            config.artifacts().create(parser.parse(definitions.get(TARGET + ".tap.yml")));
            config.artifacts().create(pipeline);
            var preparation = config.bindings().cachePreparation().orElseThrow();
            var business = preparation.businessScope();
            config.prepareClusterRecoveryStorage(preparation, cache, () -> {});
            var claims = cache.workloadClaims(business);
            var owner = new WorkloadOwner("prior-node", "prior-boot");
            var node = claims.acquire(new WorkloadClaimKey(storage.clusterId(), WorkloadClaimType.NODE_SESSION,
                    owner.nodeId()), owner, 1, ttl).claim();
            var scope = new PipelineIntentScope(storage.clusterId(), business.bindingVersion(),
                    business.cacheIncarnation(), PIPELINE, 1);
            var inputs = PipelinePreparationInputs.of(scope, pipeline, Map.of(SOURCE, source), Map.of(SOURCE, Set.of(ORDERS)));
            assertThat(config.intents().compareAndSet(scope, 0, new DesiredState(PIPELINE, PipelineState.RUNNING,
                    inputs.pipelineHash(), false))).isTrue();
            var fence = WorkloadClaimFence.from(node);
            var grant = (FirstPipelineCreationResult.Issued) config.preparations().issueFirstCreate(scope, fence, inputs);
            var preparations = cache.pipelinePreparations(business, () -> {});
            config.preparations().complete(preparations.seed(preparations.reserveFirst(grant.creation(), ttl),
                    config.preparations(), java.time.Instant.now()));
            var held = claims.acquirePipeline(scope, owner, 1, ttl).claim();
            var running = claims.advanceExecution(held, 1, Set.of(owner.nodeId())).orElseThrow();
            var reader = WorkloadClaimFence.from(running);
            var issued = (CaptureCreationResult.Issued) config.capturePreparations().issueFirstCreate(
                    new CapturePreparationRequest(scope, reader, fence, SOURCE, inputs));
            var birth = cache.capturePreparations(business, () -> {}).createFirst(issued.creation());
            String chain = birth.preparation().chainId();
            var notes = config.requiredNotes();
            var token = notes.open(new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain,
                    RequiredNoteOwner.Kind.CHAIN, chain, 0));
            var hash = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                    .digest(ConnectorJars.bytesFor("mongodb")));
            notes.prepareOrigin(token, ConnectorNoteOrigin.capture("mongodb", hash, PipelineSourceConfig.settings(pipeline, source)));
            var context = new SrsConsumerContext(new SrsConsumerKey(chain, PIPELINE, SOURCE), 1);
            cache.srs(business, () -> {}).consumers().attach(context, 0, Set.of(ORDERS), reader).orElseThrow();
            assertThat(config.intents().compareAndSet(scope, 1, new DesiredState(PIPELINE, PipelineState.STOPPED,
                    inputs.pipelineHash(), false))).isTrue();
            assertThat(claims.release(running)).isTrue();
            assertThat(claims.release(node)).isTrue();
        }
        return Tiers.REAL_PROCESS.launch(storage);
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
