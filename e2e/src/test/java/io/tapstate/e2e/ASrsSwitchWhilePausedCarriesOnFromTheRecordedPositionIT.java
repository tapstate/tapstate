package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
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
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Transfers a paused MongoDB consumer to direct reading from a verifiable acknowledged boundary. */
class ASrsSwitchWhilePausedCarriesOnFromTheRecordedPositionIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(90);
    private static final int INDEX_SAMPLE_ROWS = 240;

    private static final long SEEDED_ROWS = 5;
    private static final String COLLECTION = "orders";
    private static final String QUIET = "quiet";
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

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void realMongoCheckpointsSupportTheRoundTripWithoutResettingTheTarget(Tiers tier) throws Exception {
        roundTripOnIsolatedSource(tier, List.of(COLLECTION));
    }

    @Test
    void realMongoRoundTripIncludesAQuietTableInItsSubscription() throws Exception {
        roundTripOnIsolatedSource(Tiers.REAL_PROCESS, List.of(COLLECTION, QUIET));
    }

    private static void roundTripOnIsolatedSource(Tiers tier, List<String> tables) throws Exception {
        String pipeline = "srs_roundtrip_" + tier.name().toLowerCase(Locale.ROOT) + "_t" + tables.size();
        String database = pipeline + "_src";
        try (var sourceMongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw,size=512m", "/data/configdb", "rw,size=16m"))) {
            sourceMongo.start();
            roundTrip(tier, pipeline, database, sourceMongo.getReplicaSetUrl(database), tables);
        }
    }

    private static void roundTrip(Tiers tier, String pipeline, String database, String sourceUri, List<String> tables)
            throws Exception {
        String targetUri = SharedMongo.replicaSetUrl(pipeline + "_tgt");
        EndpointAddress target = EndpointAddress.uri(targetUri);

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                MongoClient source = MongoClients.create(sourceUri);
                MongoClient cache = MongoClients.create(storage.cacheUri());
                StoreDocuments documents = StoreDocuments.nativeSrsAt(storage.cacheUri());
                MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = tier.launch(storage)) {
            seed(source, database);
            if (tables.contains(QUIET)) {
                source.getDatabase(database).getCollection(QUIET)
                        .insertOne(new Document("_id", 99).append("oid", 99).append("name", "quiet-row"));
            }
            ControlPlane control = start(server, storage, pipeline, sourceUri,
                    workspace(pipeline, sourceUri, targetUri, false, tables));
            awaitCount(mongo, target, "direct full load");
            Await.until("independent shared capture", TIMEOUT,
                    () -> !documents.miningChainIds().isEmpty(), () -> documents.miningChainIds().toString());
            String chain = sharedCapture(documents);
            MongoDatabase stored = cache.getDatabase(new ConnectionString(storage.cacheUri()).getDatabase());
            MongoCollection<Document> direct = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(stored);
            MongoCollection<Document> index = SystemCollections.SRS_BATCH_CHECKPOINTS.on(stored);
            Document directFilter = new Document("_id.scope.pipelineId", pipeline);

            Await.until("both physical source change streams to open before the direct marker", TIMEOUT,
                    () -> sourceChangeStreams(source, database) >= 2,
                    () -> "open source change streams: " + sourceChangeStreams(source, database));
            rename(source, database, 1, "acknowledged-direct");
            awaitName(mongo, target, 1, "acknowledged-direct", "direct marker");
            Await.until("natural direct receipt", TIMEOUT,
                    () -> directToken(direct.find(directFilter).first()) != null,
                    () -> "the direct sink still has no receipt");
            control.lifecycle(pipeline, LifecycleVerb.PAUSE);
            awaitState(control, pipeline, PipelineState.PAUSED);

            Document original = direct.find(directFilter).first();
            String directAck = directToken(original);
            assertThat(directAck).isNotBlank();
            assertThat(original.getList("tables", String.class)).containsExactlyInAnyOrderElementsOf(tables);
            Document directBoundary = new Document("chain", chain).append("token", directAck);
            Await.until("the real direct receipt to match the shared index", TIMEOUT,
                    () -> index.find(directBoundary).first() != null,
                    () -> "the direct receipt has no matching shared commit");
            var positions = index.find(directBoundary).first().getList("tables", Document.class);
            assertThat(positions).extracting(row -> row.getString("table")).containsAll(tables);
            long alreadyApplied = positions.stream()
                    .filter(row -> COLLECTION.equals(row.getString("table")))
                    .findFirst().orElseThrow().getLong("sequence");
            String consumer = SrsConsumerId.of(pipeline, SOURCE_ID).value();

            control.apply(workspace(pipeline, sourceUri, targetUri, true, tables));
            long sharedResume = System.nanoTime();
            control.lifecycle(pipeline, LifecycleVerb.RESUME);
            try {
                awaitState(control, pipeline, PipelineState.RUNNING);
            } catch (AssertionError refused) {
                var matching = index.find(directBoundary)
                        .projection(new Document("token", 0).append("tokenHash", 0)).into(new java.util.ArrayList<>());
                var remaining = direct.find(directFilter).first();
                var latestToken = directToken(remaining);
                long latestMatches = latestToken == null ? 0 : index.countDocuments(
                        new Document("chain", chain).append("token", latestToken));
                System.out.printf(Locale.ROOT,
                        "SRS T5 refused: tier=%s chain=%s capture=%s sameDirectToken=%s originalMatches=%s latestMatches=%d failure=%s%n",
                        tier, chain, documents.chain(chain).getString("captureId"),
                        directAck.equals(latestToken), matching.stream().map(row -> row.get("tables")).distinct().toList(),
                        latestMatches, control.failure(pipeline));
                throw refused;
            }
            Await.until("the translated shared start without new source events", TIMEOUT,
                    () -> acknowledgedThrough(documents.consumerOffset(chain, consumer)) == alreadyApplied,
                    () -> "consumer did not adopt the exact shared position " + alreadyApplied);
            long toSharedMillis = Duration.ofNanos(System.nanoTime() - sharedResume).toMillis();
            var previousRoute = direct.find(directFilter).first();
            assertThat(previousRoute.get("_id")).isEqualTo(original.get("_id"));
            assertThat(previousRoute.get("writerRun")).isEqualTo(original.get("writerRun"));

            delete(source, database, 2);
            insert(source, database, 6, "shared-insert");
            awaitName(mongo, target, 6, "shared-insert", "first shared records following the cut");
            Await.until("shared target to acknowledge the two new table records", TIMEOUT,
                    () -> acknowledgedThrough(documents.consumerOffset(chain, consumer)) == alreadyApplied + 2,
                    () -> "shared acknowledgement: " + acknowledgedThrough(documents.consumerOffset(chain, consumer)));
            control.lifecycle(pipeline, LifecycleVerb.PAUSE);
            awaitState(control, pipeline, PipelineState.PAUSED);
            Document savedShared = documents.consumerOffset(chain, consumer);
            String sharedAck = savedShared.get("progress", Document.class).get("sinkAcked", Document.class).getString("token");

            control.apply(workspace(pipeline, sourceUri, targetUri, false, tables));
            long directResume = System.nanoTime();
            control.lifecycle(pipeline, LifecycleVerb.RESUME);
            awaitState(control, pipeline, PipelineState.RUNNING);
            long toDirectMillis = Duration.ofNanos(System.nanoTime() - directResume).toMillis();
            rename(source, database, 6, "direct-after-shared");
            awaitName(mongo, target, 6, "direct-after-shared", "first direct record following the return cut");
            Await.until("new direct target receipt", TIMEOUT,
                    () -> {
                        var point = directToken(direct.find(directFilter).first());
                        return point != null && !directAck.equals(point) && !sharedAck.equals(point);
                    }, () -> "the direct sink did not publish a new receipt");
            assertThat(direct.find(directFilter).first().get("_id", Document.class)
                    .get("scope", Document.class).getLong("stateGeneration")).isEqualTo(1L);
            assertThat(documents.consumerOffset(chain, consumer)).isEqualTo(savedShared);
            for (String table : tables) {
                assertThat(mongo.documents(target, table))
                        .extracting(row -> ((Number) row.get("oid")).longValue(), row -> row.getString("name"))
                        .containsExactlyInAnyOrderElementsOf(source.getDatabase(database).getCollection(table).find()
                                .map(row -> org.assertj.core.groups.Tuple.tuple(
                                        ((Number) row.get("oid")).longValue(), row.getString("name")))
                                .into(new java.util.ArrayList<>()));
            }
            System.out.printf(Locale.ROOT,
                    "SRS T5 tier=%s tables=%s direct-to-shared=%dms shared-to-direct=%dms start=%d settled=%d%n",
                    tier, tables, toSharedMillis, toDirectMillis, alreadyApplied, acknowledgedThrough(savedShared));
        }
    }

    @Test
    void stalledCheckpointIndexRefusesTheLatestBoundaryAndTheOriginalDirectRouteRecovers() throws Exception {
        String pipeline = "srs_no_latest_match";
        String database = pipeline + "_src";
        String sourceUri = SharedMongo.replicaSetUrl(database);
        String targetUri = SharedMongo.replicaSetUrl(pipeline + "_tgt");
        EndpointAddress target = EndpointAddress.uri(targetUri);
        try (var stateMongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            stateMongo.start();
            try (var storage = PreparedNativeStore.createOn(stateMongo);
                    var source = MongoClients.create(sourceUri);
                    var cache = MongoClients.create(storage.cacheUri());
                    var documents = StoreDocuments.nativeSrsAt(storage.cacheUri());
                    var mongo = new MongoEndpoints();
                    var server = Tiers.IN_PROCESS.launch(storage)) {
                seed(source, database);
                var directDefinition = workspace(pipeline, sourceUri, targetUri, false);
                var control = start(server, storage, pipeline, sourceUri, directDefinition);
                awaitCount(mongo, target, "direct full load before the failed switch");
                Await.until("shared capture beside the original copy", TIMEOUT,
                        () -> !documents.miningChainIds().isEmpty(), () -> documents.miningChainIds().toString());
                String chain = sharedCapture(documents);
                var stored = cache.getDatabase(storage.cacheDatabase());
                var direct = SystemCollections.DIRECT_CHANNEL_OFFSETS.on(stored);
                var index = SystemCollections.SRS_BATCH_CHECKPOINTS.on(stored);
                var events = SystemCollections.SRS_EVENTS.on(stored);
                var directFilter = new Document("_id.scope.pipelineId", pipeline);

                Await.until("the original connector to open both physical source change streams", TIMEOUT,
                        () -> sourceChangeStreams(source, database) >= 2,
                        () -> "open source change streams: " + sourceChangeStreams(source, database));
                rename(source, database, 1, "older-match");
                awaitName(mongo, target, 1, "older-match", "original marker before stalling the index");
                var marker = Await.answered("older-match in the shared event log", TIMEOUT, () ->
                        java.util.Optional.ofNullable(events.find(new Document("$or", List.of(
                                new Document("after.name", "older-match"),
                                new Document("rowDelta.set.name", "older-match")))).first()));
                long committedBeforeFault = marker.get("_id", Document.class).getLong("seq");
                Await.until("the committed shared index to cover older-match", TIMEOUT,
                        () -> indexedTableCheckpoint(documents, chain, index, committedBeforeFault),
                        () -> "shared table frontier: " + committedTableSequence(documents, chain));
                String older = documents.sourceReadOffset(chain);
                String olderDirect = Await.answered("the direct receipt for older-match", TIMEOUT, () ->
                        java.util.Optional.ofNullable(directToken(direct.find(directFilter).first())));
                var admin = cache.getDatabase("admin");
                long entered = rejectCheckpointInserts(admin, index);
                try {
                    rename(source, database, 1, "latest-direct");
                    awaitName(mongo, target, 1, "latest-direct", "the marker missing from the stalled index");
                    awaitRejectedCheckpointInsert(admin, entered);
                    Await.until("new direct checkpoint with no equivalent index record", TIMEOUT, () -> {
                        String token = directToken(direct.find(directFilter).first());
                        return token != null && !olderDirect.equals(token)
                                && index.find(new Document("chain", chain).append("token", token)).first() == null;
                    }, () -> "the newest direct checkpoint did not leave the older indexed boundary");
                    control.lifecycle(pipeline, LifecycleVerb.PAUSE);
                    awaitState(control, pipeline, PipelineState.PAUSED);
                    var original = direct.find(directFilter).first();
                    insert(source, database, 6, "withheld-until-direct-recovery");
                    assertThat(committedTableSequence(documents, chain)).as("a rejected index write cannot publish this table's new position")
                            .isEqualTo(committedBeforeFault);
                    control.apply(workspace(pipeline, sourceUri, targetUri, true));
                    control.lifecycle(pipeline, LifecycleVerb.RESUME);
                    var failure = Await.answered("a coded refusal before starting a shared reader", TIMEOUT,
                            () -> control.failure(pipeline));
                    assertThat(failure.code()).isEqualTo("TS0480067");
                    assertThat(failure.params()).containsEntry("source", SOURCE_ID)
                            .containsEntry("reason", "latest direct token has no unique committed shared boundary");
                    assertThat(index.find(new Document("chain", chain).append("token", older)).first()).isNotNull();
                    assertThat(direct.find(directFilter).first().get("writerRun")).isEqualTo(original.get("writerRun"));
                    assertThat(documents.consumerOffset(chain, SrsConsumerId.of(pipeline, SOURCE_ID).value())).isNull();
                    assertThat(namesOf(mongo, target, 6)).isEmpty();
                    assertThat(committedTableSequence(documents, chain)).isEqualTo(committedBeforeFault);
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }

                control.stop(pipeline, false);
                Await.until("the refused pipeline to stop while retaining its state", TIMEOUT,
                        () -> control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent(),
                        () -> control.state(pipeline).toString());
                control.apply(directDefinition);
                control.lifecycle(pipeline, LifecycleVerb.START);
                awaitState(control, pipeline, PipelineState.RUNNING);
                awaitName(mongo, target, 6, "withheld-until-direct-recovery", "replay on the unchanged direct route");
                assertThat(direct.find(directFilter).first().get("_id", Document.class)
                        .get("scope", Document.class).getLong("stateGeneration")).isEqualTo(1L);
            }
        }
    }

    private static long sourceChangeStreams(MongoClient source, String database) {
        var streams = source.getDatabase("admin").aggregate(List.of(
                new Document("$currentOp", new Document("allUsers", true).append("idleCursors", true)),
                new Document("$match", new Document("$or", List.of(
                        new Document("cursor.originatingCommand.$db", database)
                                .append("cursor.originatingCommand.pipeline.0.$changeStream", new Document("$exists", true)),
                        new Document("originatingCommand.$db", database)
                                .append("originatingCommand.pipeline.0.$changeStream", new Document("$exists", true)))))));
        var ids = new java.util.HashSet<Long>();
        for (Document stream : streams) {
            Document cursor = stream.get("cursor", Document.class);
            Document command = stream.get("command", Document.class);
            Number id = cursor != null ? cursor.get("cursorId", Number.class)
                    : command == null ? null : command.get("getMore", Number.class);
            if (id != null) ids.add(id.longValue());
        }
        return ids.size();
    }

    private static String directToken(Document offset) {
        if (offset == null) return null;
        Document ack = offset.get("cursor", Document.class).get("sinkAcked", Document.class);
        return ack == null ? null : ack.getString("token");
    }

    private static long rejectCheckpointInserts(MongoDatabase admin, MongoCollection<Document> index) {
        var fault = admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                .append("data", new Document("failCommands", List.of("insert")).append("errorCode", 112)
                        .append("errorLabels", List.of("TransientTransactionError"))
                        .append("namespace", index.getNamespace().getFullName())));
        return fault.get("count", Number.class).longValue();
    }

    private static void awaitRejectedCheckpointInsert(MongoDatabase admin, long entered) {
        admin.runCommand(new Document("waitForFailPoint", "failCommand").append("timesEntered", entered + 1)
                .append("maxTimeMS", TIMEOUT.toMillis()));
    }

    private static long committedTableSequence(StoreDocuments documents, String chain) {
        return tableSequence(documents.chain(chain).get("checkpoint", Document.class));
    }

    private static long tableSequence(Document checkpoint) {
        if (checkpoint == null) return -1;
        return checkpoint.getList("tables", Document.class).stream()
                .filter(table -> COLLECTION.equals(table.getString("table")))
                .mapToLong(table -> table.getLong("sequence")).findFirst().orElse(-1);
    }

    private static boolean indexedTableCheckpoint(StoreDocuments documents, String chain,
            MongoCollection<Document> index, long expectedSequence) {
        var checkpoint = documents.chain(chain).get("checkpoint", Document.class);
        if (tableSequence(checkpoint) != expectedSequence) return false;
        var batch = new Document("chain", chain).append("epoch", checkpoint.getLong("epoch"))
                .append("batch", checkpoint.getLong("sequence"));
        return index.countDocuments(new Document("_id", batch).append("token", checkpoint.getString("token"))
                .append("tables", new Document("$elemMatch", new Document("table", COLLECTION)
                        .append("sequence", expectedSequence)))) == 1;
    }

    /** Opens the saved Source and starts a Pipeline with the requested initial read route. */
    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "tapstate.e2e.srs-index-sample", matches = "true")
    void externalMongoObserversMeasureLogAndTargetLatencyWithTheOriginalConnector() throws Exception {
        String pipeline = "srs_index_sample";
        String database = pipeline + "_src";
        String output = pipeline + "_tgt";
        String sourceUri = SharedMongo.replicaSetUrl(database);
        String targetUri = SharedMongo.replicaSetUrl(output);
        byte[] connector = ConnectorJars.srsReleaseMongoBytes();
        assertThat(java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(connector)))
                .isEqualTo("7fbdbf1ef2965053c9c5e6d28c0c21c3aa2818938ab758b965cc278d61e0c7b4");
        try (var stateMongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
                .withTmpFs(Map.of("/data/db", "rw,size=1g", "/data/configdb", "rw,size=16m"))
                .withCommand("--replSet", "docker-rs", "--bind_ip_all", "--setParameter", "enableTestCommands=1")) {
            stateMongo.start();
            try (var storage = PreparedNativeStore.createOn(stateMongo);
                    var source = MongoClients.create(sourceUri);
                    var cache = MongoClients.create(storage.cacheUri());
                    var target = MongoClients.create(targetUri);
                    var documents = StoreDocuments.nativeSrsAt(storage.cacheUri());
                    var server = Tiers.REAL_PROCESS.launch(storage)) {
                seed(source, database);
                var targetRows = target.getDatabase(output).getCollection(COLLECTION);
                targetRows.drop();
                var control = start(server, storage, pipeline, sourceUri, workspace(pipeline, sourceUri, targetUri, true), connector);
                var sourceRows = source.getDatabase(database).getCollection(COLLECTION);
                Await.until("the shared Copy to finish its baseline snapshot", TIMEOUT,
                        () -> targetRows.countDocuments() == SEEDED_ROWS, () -> control.failure(pipeline).toString());
                String chain = sharedCapture(documents);
                var state = cache.getDatabase(storage.cacheDatabase());
                var index = SystemCollections.SRS_BATCH_CHECKPOINTS.on(state);
                var events = SystemCollections.SRS_EVENTS.on(state);
                insert(source, database, 50, "warmup");
                Await.until("the ordinary index to publish its warmup batch", TIMEOUT, () -> {
                    long frontier = committedTableSequence(documents, chain);
                    return frontier >= 0 && indexedTableCheckpoint(documents, chain, index, frontier)
                            && targetRows.countDocuments(new Document("oid", 50)) == 1;
                }, () -> control.srsDetails(SOURCE_ID, "").toString());
                long committedBeforeFault = committedTableSequence(documents, chain) + INDEX_SAMPLE_ROWS;
                measureExternally(sourceRows, events, targetRows, "normal", 1000, () -> {});
                Await.until("the normal sample to commit its entire table frontier", TIMEOUT,
                        () -> committedTableSequence(documents, chain) == committedBeforeFault,
                        () -> "committed table sequence: " + committedTableSequence(documents, chain));
                var admin = cache.getDatabase("admin");
                long entered = rejectCheckpointInserts(admin, index);
                try {
                    measureExternally(sourceRows, events, targetRows, "index-stalled", 2000, () -> {
                        awaitRejectedCheckpointInsert(admin, entered);
                        assertThat(committedTableSequence(documents, chain)).isEqualTo(committedBeforeFault);
                        admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                    });
                } finally {
                    admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
                }
                Await.until("the recovered sample frontier and its index entry to commit", TIMEOUT,
                        () -> indexedTableCheckpoint(documents, chain, index, committedBeforeFault + INDEX_SAMPLE_ROWS),
                        () -> "committed table sequence " + committedTableSequence(documents, chain)
                                + ", expected " + (committedBeforeFault + INDEX_SAMPLE_ROWS));
                var sourceValues = sourceRows.find().map(row -> row.getString("name")).into(new java.util.ArrayList<>());
                assertThat(targetRows.find().map(row -> row.getString("name")).into(new java.util.ArrayList<>()))
                        .containsExactlyInAnyOrderElementsOf(sourceValues);
            }
        }
    }

    private static void measureExternally(com.mongodb.client.MongoCollection<Document> source,
            com.mongodb.client.MongoCollection<Document> log, com.mongodb.client.MongoCollection<Document> target,
            String label, int firstId, Runnable afterWrites) throws InterruptedException {
        int count = INDEX_SAMPLE_ROWS;
        var match = new Document("$match", new Document("fullDocument.name", label));
        var logMatch = new Document("$match", new Document("fullDocument.after.name", label));
        try (var sourceChanges = source.watch(List.of(match)).maxAwaitTime(200, java.util.concurrent.TimeUnit.MILLISECONDS).cursor();
                var logChanges = log.watch(List.of(logMatch)).maxAwaitTime(200, java.util.concurrent.TimeUnit.MILLISECONDS).cursor();
                var targetChanges = target.watch(List.of(match)).maxAwaitTime(200, java.util.concurrent.TimeUnit.MILLISECONDS).cursor()) {
            long started = System.nanoTime();
            for (int i = 0; i < count; i++) {
                int id = firstId + i;
                source.insertOne(new Document("_id", id).append("oid", id).append("name", label));
                SourceTrafficPacing.waitUntil(started + (i + 1) * 50_000_000L);
            }
            afterWrites.run();
            var sourceTimes = observedWallTimes(sourceChanges, count, false);
            var logTimes = observedWallTimes(logChanges, count, true);
            var targetTimes = observedWallTimes(targetChanges, count, false);
            assertThat(logTimes.keySet()).containsExactlyInAnyOrderElementsOf(sourceTimes.keySet());
            assertThat(targetTimes.keySet()).containsExactlyInAnyOrderElementsOf(sourceTimes.keySet());
            var logMillis = sourceTimes.keySet().stream().map(id -> logTimes.get(id) - sourceTimes.get(id)).sorted().toList();
            var targetMillis = sourceTimes.keySet().stream().map(id -> targetTimes.get(id) - sourceTimes.get(id)).sorted().toList();
            assertThat(logMillis.getFirst()).isNotNegative();
            assertThat(targetMillis.getFirst()).isNotNegative();
            int p99 = (int) Math.ceil(count * 0.99) - 1;
            var commits = logTimes.values().stream().sorted().toList();
            var emission = sourceTimes.values().stream().sorted().toList();
            System.out.printf(Locale.ROOT,
                    "SRS index sample %s n=%d source=%.2f/s log=%.2f/s log p99=%dms max=%dms target p99=%dms max=%dms%n",
                    label, count, (count - 1) * 1000.0 / (emission.getLast() - emission.getFirst()),
                    (count - 1) * 1000.0 / (commits.getLast() - commits.getFirst()),
                    logMillis.get(p99), logMillis.getLast(), targetMillis.get(p99), targetMillis.getLast());
        }
    }

    private static Map<Long, Long> observedWallTimes(
            com.mongodb.client.MongoChangeStreamCursor<com.mongodb.client.model.changestream.ChangeStreamDocument<Document>> cursor,
            int count, boolean logged) {
        var times = new java.util.HashMap<Long, Long>();
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (times.size() < count && System.nanoTime() < deadline) {
            var change = cursor.tryNext();
            if (change == null) continue;
            var full = change.getFullDocument();
            var row = logged ? full.get("after", Document.class) : full;
            assertThat(times.put(((Number) row.get("oid")).longValue(), change.getWallTime().getValue())).isNull();
        }
        assertThat(times).as("distinct MongoDB change stream observations").hasSize(count);
        return times;
    }

    private static ControlPlane start(
            ServerHandle server, PreparedNativeStore storage, String pipelineId, String sourceUri, String targetUri) {
        return start(server, storage, pipelineId, sourceUri, workspace(pipelineId, sourceUri, targetUri, true));
    }

    private static ControlPlane start(
            ServerHandle server, PreparedNativeStore storage, String pipelineId, String sourceUri,
            Map<String, String> definitions) {
        return start(server, storage, pipelineId, sourceUri, definitions, ConnectorJars.bytesFor("mongodb"));
    }

    private static ControlPlane start(
            ServerHandle server, PreparedNativeStore storage, String pipelineId, String sourceUri,
            Map<String, String> definitions, byte[] connector) {
        ControlPlane control = new ControlPlane(server.baseUrl());
        storage.loginAndAwaitBusiness(control);
        control.registerConnector("mongodb", connector);

        control.apply(definitions);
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
        return workspace(pipelineId, sourceUri, targetUri, srs, List.of(COLLECTION));
    }

    private static Map<String, String> workspace(
            String pipelineId, String sourceUri, String targetUri, boolean srs, List<String> tables) {
        Map<String, String> resources = new LinkedHashMap<>();
        resources.put(SOURCE_ID + ".tap.yml", sourceYaml(sourceUri, pipelineId + "_src", tables));
        resources.put(TARGET_ID + ".tap.yml", targetYaml(targetUri, pipelineId + "_tgt"));
        resources.put("pipeline.tap.yml", pipelineYaml(pipelineId, srs, tables));
        return resources;
    }

    /** The same pipeline either way; {@code srs} is the only thing that differs between the two runs. */
    private static String pipelineYaml(String pipelineId, boolean srs, List<String> tables) {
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
                .formatted(pipelineId, SOURCE_ID, srs, String.join(", ", tables), TARGET_ID);
    }

    private static String sourceYaml(String uri, String database, List<String> tables) {
        return """
                version: tapstate/v1
                kind: source
                id: %s
                connector: mongodb
                config: { uri: "%s", database: %s }
                mode: cdc
                tables: [ %s ]
                """
                .formatted(SOURCE_ID, uri, database, String.join(", ", tables));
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
