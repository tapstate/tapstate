package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.testsupport.DockerGate;

import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Transfers a paused MongoDB consumer to direct reading from a verifiable acknowledged boundary. */
class ASrsSwitchWhilePausedCarriesOnFromTheRecordedPositionIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(90);

    private static final long SEEDED_ROWS = 5;
    private static final String COLLECTION = "orders";
    private static final String SOURCE_ID = "src_mongo";
    private static final String TARGET_ID = "tgt_mongo";
    private static final String BEFORE_PAUSE = "changed-while-buffering";
    private static final int CHANGED_BEFORE = 1;
    private static final int DELETED_WHILE_PAUSED = 2;
    private static final int ADDED_WHILE_PAUSED = 6;
    private static final String ADDED_NAME = "added-while-paused";

    @BeforeAll
    static void requireDockerAndTheRealConnector() {
        DockerGate.require();
        RealConnectorGate.require("mongodb");
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void switchingToDirectResumesFromTheAcknowledgedSharedBoundary(Tiers tier) throws Exception {
        switchToDirect(tier, false);
    }

    @Test
    void stoppingSourceLogsReassemblesAnEligiblePausedReader() throws Exception {
        switchToDirect(Tiers.IN_PROCESS, true);
    }

    private static void switchToDirect(Tiers tier, boolean sourceShutdown) throws Exception {
        String suffix = "srs_switch_paused_" + tier.name().toLowerCase(Locale.ROOT) + (sourceShutdown ? "_shutdown" : "");
        String database = suffix + "_src";
        String sourceUri = SharedMongo.replicaSetUrl(database);
        String targetUri = SharedMongo.replicaSetUrl(suffix + "_tgt");
        EndpointAddress target = EndpointAddress.uri(targetUri);

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                MongoClient source = MongoClients.create(new ConnectionString(sourceUri));
                MongoClient cache = MongoClients.create(storage.cacheUri());
                StoreDocuments documents = StoreDocuments.nativeSrsAt(storage.cacheUri());
                MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = tier.launch(storage)) {

            seed(source, database);
            ControlPlane control = start(server, storage, suffix, sourceUri, targetUri);

            awaitCount(mongo, target, "the full load of the seeded documents");
            // A change while it is running and buffering, so the held run has confirmed something past its
            // load, and so this pipeline is seen carrying a change when it runs.
            rename(source, database, CHANGED_BEFORE, BEFORE_PAUSE);
            awaitName(mongo, target, CHANGED_BEFORE, BEFORE_PAUSE, "the change the buffered tail captured");

            control.lifecycle(suffix, LifecycleVerb.PAUSE);
            awaitState(control, suffix, PipelineState.PAUSED);

            String chain = sharedCapture(documents);
            String capture = documents.chain(chain).getString("captureId");
            var summary = control.srsDetails(SOURCE_ID, "");
            assertThat(summary).containsEntry("capture", capture).containsEntry("logsEnabled", true);
            var status = control.srsDetails(SOURCE_ID, "/logs/" + COLLECTION + "?capture=" + capture);
            assertThat(status).containsEntry("collection", "srs_events").containsKeys("dailyCounts", "lastDurableTime");

            // The independent shared log can capture these while the business pipeline is paused.
            delete(source, database, DELETED_WHILE_PAUSED);
            insert(source, database, ADDED_WHILE_PAUSED, ADDED_NAME);

            var edited = workspace(suffix, sourceUri, targetUri, sourceShutdown);
            if (sourceShutdown) edited.compute(SOURCE_ID + ".tap.yml", (id, yaml) -> yaml + "srs: { enabled: false }\n");
            control.apply(edited);

            String consumer = SrsConsumerId.of(suffix, SOURCE_ID).value();
            Document recorded = documents.consumerOffset(chain, consumer);
            assertThat(recorded).isNotNull();
            long pausedAcknowledgement = acknowledgedThrough(recorded);
            var acknowledged = recorded.get("progress", Document.class).get("sinkAcked", Document.class);
            assertThat(acknowledged).isNotNull();
            String token = acknowledged.getString("token");
            var cacheDb = cache.getDatabase(new ConnectionString(storage.cacheUri()).getDatabase());
            var index = SystemCollections.SRS_BATCH_CHECKPOINTS.on(cacheDb);
            Await.until("the committed shared checkpoint covering the paused target", TIMEOUT,
                    () -> index.find(new Document("chain", chain).append("token", token)
                            .append("tables", new Document("$elemMatch", new Document("table", COLLECTION)
                                .append("sequence", pausedAcknowledgement)))).first() != null,
                    () -> "shared checkpoint index did not cover the paused acknowledgement");

            control.lifecycle(suffix, LifecycleVerb.RESUME);
            awaitState(control, suffix, PipelineState.RUNNING);
            awaitName(mongo, target, ADDED_WHILE_PAUSED, ADDED_NAME, "the insert replayed by direct reading");
            Await.until("the paused delete to reach the target", TIMEOUT,
                    () -> namesOf(mongo, target, DELETED_WHILE_PAUSED).isEmpty(),
                    () -> namesOf(mongo, target, DELETED_WHILE_PAUSED).toString());
            var direct = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(cacheDb);
            Await.until("direct target acknowledgements to settle replay", TIMEOUT,
                    () -> {
                        var progress = direct.find(new Document("_id.scope.pipelineId", suffix)).first();
                        if (progress == null) return false;
                        assertThat(progress.get("_id", Document.class).get("scope", Document.class).getLong("stateGeneration"))
                                .isEqualTo(1L);
                        var current = progress.get("current", Document.class);
                        return current != null && current.getLong("settledThrough") > 0;
                    },
                    () -> "direct progress has not settled a source batch");
            assertThat(documents.consumerOffset(chain, consumer)).isEqualTo(recorded);
            assertThat(namesOf(mongo, target, CHANGED_BEFORE)).containsExactly(BEFORE_PAUSE);
            awaitCount(mongo, target, "the target row count after the insert and delete have both settled");
            if (sourceShutdown) {
                control.apply(workspace(suffix, sourceUri, targetUri, true));
                rename(source, database, ADDED_WHILE_PAUSED, "after-reenable");
                awaitName(mongo, target, ADDED_WHILE_PAUSED, "after-reenable", "the direct change after re-enabling Source logs");
                control.apply(edited);
                assertThat(control.srsDetails(SOURCE_ID, "")).containsEntry("logsEnabled", false);
                assertThat(documents.consumerOffset(chain, consumer)).isEqualTo(recorded);
            }
        }
    }

    /** Everything up to and including the start. The pipeline begins with the buffer on. */
    private static ControlPlane start(
            ServerHandle server, PreparedNativeStore storage, String pipelineId, String sourceUri, String targetUri) {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

        control.apply(workspace(pipelineId, sourceUri, targetUri, true));
        control.discoverSchema(SOURCE_ID, "mongodb",
                Map.of("uri", sourceUri, "database", pipelineId + "_src"));
        control.lifecycle(pipelineId, LifecycleVerb.START);
        return control;
    }

    /**
     * The whole workspace, with the buffering switch set as asked.
     *
     * <p>Built as a whole both times it is sent. An apply is a replacement of what the workspace holds,
     * so the second one has to carry the source and the target it does not change, or they stop existing
     * and the pipeline that refers to them is refused.
     */
    private static Map<String, String> workspace(
            String pipelineId, String sourceUri, String targetUri, boolean srs) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(SOURCE_ID + ".tap.yml", sourceYaml(sourceUri, pipelineId + "_src"));
        resources.put(TARGET_ID + ".tap.yml", targetYaml(targetUri, pipelineId + "_tgt"));
        resources.put("pipeline.tap.yml", pipelineYaml(pipelineId, srs));
        return resources;
    }

    /** The same pipeline either way; {@code srs} is the only thing that differs between the two runs. */
    private static String pipelineYaml(String pipelineId, boolean srs) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source:
                  - { id: %s, srs: %s }
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: all_rows, from: [%s], type: filter, expr: "true" }
                serve:
                  from: all_rows
                  sync:
                    - source: %s
                """
                .formatted(pipelineId, SOURCE_ID, srs, COLLECTION, TARGET_ID);
    }

    private static String sourceYaml(String uri, String database) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s }
                mode: cdc
                tables: [ %s ]
                """
                .formatted(SOURCE_ID, uri, database, COLLECTION);
    }

    private static String targetYaml(String uri, String database) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s }
                """
                .formatted(TARGET_ID, uri, database);
    }

    /** The shared capture before the direct channel opens. */
    private static String sharedCapture(StoreDocuments documents) {
        Set<String> chains = documents.miningChainIds();
        assertThat(chains).as("the captures this case's store holds").hasSize(1);
        return chains.iterator().next();
    }

    /** The target-acknowledged table boundary before switching readers. */
    private static long acknowledgedThrough(Document cursor) {
        if (cursor == null) return -1L;
        return cursor.getList("ringDoneThrough", Document.class).stream()
                .filter(position -> COLLECTION.equals(position.getString("table")))
                .mapToLong(position -> position.getLong("sequence")).findFirst().orElse(-1L);
    }

    /** Written by a driver of the database rather than through any face of the product. */
    private static void seed(MongoClient client, String database) {
        client.getDatabase(database).getCollection(COLLECTION).drop();
        for (int id = 1; id <= SEEDED_ROWS; id++) {
            insert(client, database, id, "order-" + id);
        }
    }

    private static void insert(MongoClient client, String database, int id, String name) {
        client.getDatabase(database).getCollection(COLLECTION)
                .insertOne(new Document("_id", id).append("oid", id).append("name", name));
    }

    private static void rename(MongoClient client, String database, int id, String name) {
        client.getDatabase(database).getCollection(COLLECTION)
                .updateOne(new Document("_id", id), new Document("$set", new Document("name", name)));
    }

    /** Checked, because a delete that matched nothing would leave the target agreeing for no reason. */
    private static void delete(MongoClient client, String database, int id) {
        assertThat(client.getDatabase(database).getCollection(COLLECTION)
                        .deleteOne(new Document("_id", id)).getDeletedCount())
                .as("the source to have deleted document %d", id)
                .isEqualTo(1L);
    }

    private static void awaitState(ControlPlane control, String pipelineId, PipelineState expected) {
        Await.until("%s to reach %s".formatted(pipelineId, expected), TIMEOUT,
                () -> {
                    var actual = control.state(pipelineId);
                    if (actual.orElse(null) == PipelineState.FAILED)
                        throw new AssertionError("Pipeline failed with " + control.failureCode(pipelineId));
                    return actual.filter(expected::equals).isPresent();
                },
                () -> control.state(pipelineId) + ", failure " + control.failureCode(pipelineId));
    }

    private static void awaitCount(MongoEndpoints mongo, EndpointAddress target, String what) {
        Await.until("the target to hold %d documents after %s".formatted(SEEDED_ROWS, what), TIMEOUT,
                () -> mongo.count(target, COLLECTION) == SEEDED_ROWS,
                () -> "%d documents".formatted(mongo.count(target, COLLECTION)));
    }

    private static void awaitName(
            MongoEndpoints mongo, EndpointAddress target, int id, String expected, String what) {
        Await.until("%s, read back from the target".formatted(what), TIMEOUT,
                () -> namesOf(mongo, target, id).contains(expected),
                () -> namesOf(mongo, target, id).toString());
    }

    private static List<String> namesOf(MongoEndpoints mongo, EndpointAddress target, int id) {
        return mongo.documents(target, COLLECTION).stream()
                .filter(document -> document.get("oid") instanceof Number found && found.intValue() == id)
                .map(document -> String.valueOf(document.get("name")))
                .toList();
    }
}
