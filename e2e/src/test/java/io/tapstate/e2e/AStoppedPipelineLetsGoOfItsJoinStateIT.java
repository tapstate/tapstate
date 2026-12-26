package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.runtime.engine.OperatorMapCoordinates;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.testsupport.DockerGate;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.bson.Document;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A stopped pipeline lets go of the state its join kept, and comes back working afterwards.
 *
 * <p>The state a join keeps is not a cache: the mirrors hold each dimension row as it last was, and the
 * reverse index holds which driving rows referenced which key. Left behind by a takedown they are
 * inherited by whatever is applied under the same id next, and that run then widens fresh driving rows
 * with dimension values the source no longer holds. Nothing reports it - the pipeline runs, the row count
 * is right, every row is present, and each column reads as plausible - so the only thing that finds it is
 * comparing the target against the source by hand.
 *
 * <p><b>Why the store is read directly rather than the target.</b> The symptom needs a rebuilt run that
 * starts from a fresh snapshot, which means the pipeline being removed and a new one applied under the
 * same id; the specification vocabulary has {@code stop} and {@code start} but no word for removing a
 * pipeline and applying another over it, so the sequence is out of reach declaratively. What is under
 * test is anyway one step earlier and is exact: whether the takedown named those namespaces at all. The
 * store has no way to list what it holds, deliberately, so a namespace a stop does not name is state
 * nothing will ever name again.
 *
 * <p>What each assertion has to discriminate:
 *
 * <ul>
 *   <li><b>The namespaces are read while the pipeline is still up.</b> Without this, every reading after
 *       the stop is one that also holds against a run that never wrote any state - and the fact mirror
 *       alone would pass while the dimension side, which is what carries the stale values, was missed.
 *   <li><b>A neighbouring pipeline's namespace is seeded and read again afterwards.</b> A takedown that
 *       swept everything under the {@code join.} prefix would satisfy every other reading here and would
 *       take a working pipeline's state with it.
 *   <li><b>The pipeline is started again and made to rebuild.</b> Letting go of the mirrors is only right
 *       because a run re-reads its sources as it starts; if it did not, this change would trade a stale
 *       target for a silently empty index, where a dimension change finds none of the rows that reference
 *       it. The dimension edit at the end is what tells those two apart, and it is made on a driving row
 *       written before the stop, so nothing but a rebuilt index can carry it.
 * </ul>
 *
 * Signed Join needs the locked release pair alongside the ordinary connector bundle.
 * Run from the repository root with a fresh output directory.
 * <pre>
 *   release=$(mktemp -d)
 *   python3 deploy/cloud/prepare-test-inputs.py --mongodb-only --include-connector mysql \
 *     --output "$release/connectors"
 *   TAPSTATE_TEST_CLOUD_RELEASE_DIR="$release" ./mvnw -pl e2e -am verify -Dapi.version=1.44 \
 *     -Dtapstate.e2e.connectors-dir=/path/to/connectors \
 *     -Dit.test=AStoppedPipelineLetsGoOfItsJoinStateIT \
 *     -Dfailsafe.failIfNoSpecifiedTests=false
 * </pre>
 */
class AStoppedPipelineLetsGoOfItsJoinStateIT {

    private static final String DATABASE = "join_teardown_db";
    private static final String PIPELINE_ID = "order_pipeline";
    private static final String STEP_ID = "widen";
    private static final String TARGET = "order_state";

    private static final String OTHER_PIPELINE = "other_pipeline";

    private static final byte[] HELD = """
            {"fields":[["name","a-neighbour-mid-run"]]}
            """.getBytes(StandardCharsets.UTF_8);
    private static final String KEY = "held-1";

    @BeforeAll
    static void requireDockerAndRealConnectors() {
        DockerGate.require();
        RealConnectorGate.require("mysql", "mongodb");
    }

    @Test
    void stoppingLetsGoOfEveryNamespaceTheJoinKeptAndTheNextRunStillRebuilds() throws Exception {
        Map<String, Object> mysql = SharedMySql.settings(DATABASE);
        seed(mysql);

        try (PreparedNativeStore storage = PreparedNativeStore.create();
                MongoEndpoints mongo = new MongoEndpoints();
                ServerHandle server = Tiers.IN_PROCESS.launch(storage);
                MongoConfigurationDomain configuration = MongoConfigurationDomain.openExisting(
                        new MongoConnectionSettings(storage.configurationUri(), null, Duration.ofSeconds(5)));
                MongoCacheDomain cache = MongoCacheDomain.connect(configuration.bindings().load().orElseThrow().cache(),
                        Duration.ofSeconds(5), "join-teardown-witness");
                var reader = MongoClients.create(storage.cacheUri())) {
            EndpointAddress target = EndpointAddress.uri(storage.masterUri());
            MongoDatabase database = reader.getDatabase(storage.cacheDatabase());

            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
            control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));

            Map<String, String> resources = new LinkedHashMap<>();
            resources.put("shop_db.tap.yml", sourceYaml(mysql));
            resources.put("join_pipeline.tap.yml", pipelineYaml(PIPELINE_ID, "order_state"));
            resources.put("neighbor.tap.yml", pipelineYaml(OTHER_PIPELINE, "neighbor_state"));
            control.apply(resources);
            control.discoverSchema("shop_db", "mysql", mysql);
            control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
            control.lifecycle(OTHER_PIPELINE, LifecycleVerb.START);

            awaitName(mongo, target, 10, "ada", "the snapshot to reach the target");
            awaitName(mongo, target, 11, "bo", "the second order to reach the target");

            // Belongs to nobody this stop is about. Seeded while the run is up, so what is read back
            // afterwards is a difference the stop did not make rather than an entry written after it.
            Await.until("the neighboring pipeline to retain its own dimension state", () ->
                    SystemCollections.CACHE_JOIN_DIMENSIONS.on(database).countDocuments(
                            new Document("_id.placement.scope.pipelineId", OTHER_PIPELINE)) > 0,
                    () -> control.state(OTHER_PIPELINE).toString());
            var business = configuration.bindings().cachePreparation().orElseThrow().businessScope();
            var mapping = configuration.pipelineStates().read(OTHER_PIPELINE).orElseThrow();
            var scope = new PipelineIntentScope(business.clusterId(), business.bindingVersion(), business.cacheIncarnation(),
                    OTHER_PIPELINE, mapping.stateGeneration());
            var neighborPlacement = OperatorMapCoordinates.join(scope, storage.cacheDatabase(), STEP_ID,
                    OperatorPlacement.Resource.JOIN_DIMENSIONS, "c");
            var claim = cache.workloadClaims(business).read(new WorkloadClaimKey(business.clusterId(),
                    WorkloadClaimType.PIPELINE_ACTUATION, OTHER_PIPELINE))
                    .filter(reading -> reading.leased()).orElseThrow().claim();
            var neighbor = cache.operatorState(neighborPlacement, WorkloadClaimFence.from(claim), () -> {});
            neighbor.save(neighborPlacement.mapName(), KEY, HELD);

            // Read before the stop: "gone afterwards" means nothing at all unless something was there.
            // Each namespace separately, because the dimension side is what carries a stale value and a
            // reading over the fact mirror alone would pass with the other two untouched.
            var original = NativePipelineScopes.current(storage, PIPELINE_ID);
            awaitHeld(database, SystemCollections.CACHE_JOIN_FACTS, original, "the fact mirror to hold the driving rows");
            awaitHeld(database, SystemCollections.CACHE_JOIN_DIMENSIONS, original, "the dimension mirror to hold the customers");
            awaitHeld(database, SystemCollections.CACHE_JOIN_INDEXES, original, "the reverse index to hold a bucket per customer");

            // Asked to clear. A stop that was asked to keep leaves all of this standing, which is the
            // point of the flag; what is under test here is that clearing reaches the join at all.
            control.stop(PIPELINE_ID, true);
            var successor = NativePipelineScopes.awaitCleared(control, storage, original, Duration.ofSeconds(60));

            assertThat(held(database, SystemCollections.CACHE_JOIN_FACTS, successor))
                    .as("the fact mirror after the stop")
                    .isZero();
            assertThat(held(database, SystemCollections.CACHE_JOIN_DIMENSIONS, successor))
                    .as("the dimension mirror after the stop - the one that serves a rebuilt run values "
                            + "its source no longer holds")
                    .isZero();
            assertThat(held(database, SystemCollections.CACHE_JOIN_INDEXES, successor))
                    .as("the reverse index after the stop")
                    .isZero();
            assertThat(neighbor.load(neighborPlacement.mapName(), KEY))
                    .as("a stop lets go of this pipeline's placements, never a neighboring pipeline's")
                    .isPresent();

            // Everything above is still satisfied by a takedown that broke the join outright. What
            // separates that from letting go of state a run rebuilds for itself is the run after it. Its
            // new full load goes into the rows the first run published, so the start asks first; keeping
            // them is the answer, as the run rewrites each of them by its key.
            control.startAnswering(PIPELINE_ID, "target-not-empty", "keep");
            awaitName(mongo, target, 10, "ada", "the restarted run to re-read the driving rows");

            // On a row written before the stop, so only a reverse index built again from the source can
            // find it. A run whose index stayed empty leaves this row on its old name, silently.
            execute(mysql, "UPDATE customers SET name = 'adelaide' WHERE id = 1");
            awaitName(mongo, target, 10, "adelaide",
                    "a dimension change to reach a row published before the stop");
        }
    }

    // A declarative restart cannot discard the member's hot maps and examine the retained state.
    @Test
    void aColdMemberRecomputesExistingOrdersAfterADimensionUpdate(@org.junit.jupiter.api.io.TempDir java.nio.file.Path plugins)
            throws Exception {
        var mysql = SharedMySql.settings("join_cold");
        seed(mysql);
        try (var storage = PreparedNativeStore.create(); var mongo = new MongoEndpoints();
                var reader = MongoClients.create(storage.cacheUri())) {
            var target = EndpointAddress.uri(storage.masterUri());
            var database = reader.getDatabase(storage.cacheDatabase());
            PipelineIntentScope scope;
            try (var server = Tiers.REAL_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mysql", ConnectorJars.bytesFor("mysql"));
                control.registerConnector("mongodb", ConnectorJars.bytesFor("mongodb"));
                control.apply(Map.of("shop_db.tap.yml", sourceYaml(mysql),
                        "join_pipeline.tap.yml", pipelineYaml(PIPELINE_ID, TARGET)));
                control.discoverSchema("shop_db", "mysql", mysql);
                control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
                awaitName(mongo, target, 10, "ada", "the original order");
                awaitName(mongo, target, 11, "bo", "the unaffected order");
                Await.until("both Join snapshots to land", Duration.ofSeconds(60), () -> {
                    var tables = control.snapshotTables(PIPELINE_ID);
                    return tables.size() == 2 && tables.values().stream().allMatch(t -> t.landed());
                }, () -> control.snapshotTables(PIPELINE_ID).toString());
                scope = NativePipelineScopes.current(storage, PIPELINE_ID);
                control.stop(PIPELINE_ID, false);
                Await.until("the original writer to stop", Duration.ofSeconds(60),
                        () -> control.state(PIPELINE_ID).filter(io.tapstate.core.lifecycle.PipelineState.STOPPED::equals).isPresent(),
                        () -> control.failure(PIPELINE_ID).toString());
            }
            for (var table : java.util.List.of(SystemCollections.CACHE_JOIN_FACTS, SystemCollections.CACHE_JOIN_DIMENSIONS,
                    SystemCollections.CACHE_JOIN_INDEXES, SystemCollections.CACHE_JOIN_WRITERS)) {
                assertThat(held(database, table, scope)).as(table.collectionName()).isPositive();
                var row = table.on(database).find(new Document("_id.placement.scope", NativePipelineScopes.document(scope))).first();
                assertThat(row.get("formatVersion")).isEqualTo(4);
                var state = row.get("state", Document.class);
                assertThat(state).containsEntry("payloadVersion", 1);
                assertThat(state.get("payload")).isInstanceOf(Document.class);
            }
            try (var server = Tiers.REAL_PROCESS.launch(storage, plugins)) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.lifecycle(PIPELINE_ID, LifecycleVerb.START);
                Await.until("the second process to resume", Duration.ofSeconds(60),
                        () -> control.state(PIPELINE_ID).filter(io.tapstate.core.lifecycle.PipelineState.RUNNING::equals).isPresent(),
                        () -> control.failure(PIPELINE_ID).toString());
                assertThat(NativePipelineScopes.current(storage, PIPELINE_ID)).isEqualTo(scope);
                execute(mysql, "UPDATE customers SET name = 'adelaide' WHERE id = 1");
                awaitName(mongo, target, 10, "adelaide", "the restored index to reach the original order");
                assertThat(nameOf(mongo, target, 11)).isEqualTo("bo");
                assertThat(control.snapshotRowsRead(PIPELINE_ID)).containsEntry("orders", 0L).containsEntry("customers", 0L);
                control.stop(PIPELINE_ID, false);
                Await.until("the resumed writer to stop", Duration.ofSeconds(60),
                        () -> control.state(PIPELINE_ID).filter(io.tapstate.core.lifecycle.PipelineState.STOPPED::equals).isPresent(),
                        () -> control.failure(PIPELINE_ID).toString());
                var facts = SystemCollections.CACHE_JOIN_FACTS.on(database);
                var filter = new Document("_id.placement.scope", NativePipelineScopes.document(scope));
                var stream = new java.io.ByteArrayOutputStream();
                try (var out = new java.io.ObjectOutputStream(stream)) { out.writeObject(Map.of("id", 10)); }
                var legacy = new Document("formatVersion", 1).append("state", new org.bson.types.Binary(stream.toByteArray()));
                assertThat(facts.updateMany(filter, new Document("$set", legacy)).getModifiedCount()).isEqualTo(2);
                var before = NativePipelineScopes.intent(storage, PIPELINE_ID);
                var checkpoint = SystemCollections.CACHE_PIPELINE_STATE.on(database);
                var identity = new Document("_id", PIPELINE_ID);
                var position = checkpoint.find(identity).first();
                assertThat(position).isNotNull();
                var refused = control.startExpectingRefusal(PIPELINE_ID);
                assertThat(refused.status()).isEqualTo(409);
                assertThat(refused.code()).isEqualTo(io.tapstate.spi.store.IoError.JOIN_STATE_REBUILD_REQUIRED.code());
                assertThat(refused.params()).containsExactly(Map.entry("pipeline", PIPELINE_ID));
                assertThat(NativePipelineScopes.intent(storage, PIPELINE_ID)).isEqualTo(before);
                // The write fence can advance while stopped without a checkpoint change.
                var current = checkpoint.find(identity).first();
                assertThat(current).isNotNull();
                assertThat(current.getLong("runtimeWriteFence")).isGreaterThanOrEqualTo(position.getLong("runtimeWriteFence"));
                assertThat(current).containsExactlyInAnyOrderEntriesOf(new Document(position)
                        .append("runtimeWriteFence", current.getLong("runtimeWriteFence")));
                assertThat(facts.countDocuments(new Document(filter).append("formatVersion", 1))).isEqualTo(2);
                assertThat(nameOf(mongo, target, 10)).isEqualTo("adelaide");
                control.stop(PIPELINE_ID, true);
                NativePipelineScopes.awaitCleared(control, storage, scope, Duration.ofSeconds(60));
                assertThat(nameOf(mongo, target, 10)).isEqualTo("adelaide");
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void signedReplicaSnapshotSettlesEveryOccurrenceBeforePublishingEitherInput(boolean keyed) throws Exception {
        verifySignedSnapshot(keyed, Restart.NONE);
    }

    @Test void interruptedReplicaSnapshotReconcilesAnAbsentFactBeforeAck() throws Exception {
        verifySignedSnapshot(false, Restart.DELETED);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void interruptedSnapshotReplacesAReinsertedFactBeforeAck(boolean keyed) throws Exception {
        verifySignedSnapshot(keyed, Restart.REINSERTED);
    }

    @Test void oneFactSettlesMoreThanOneCandidatePageBeforeAck() throws Exception {
        try (var fixture = new ReplicaJoinFixture("candidate_pages")) {
            fixture.verifyCandidatePages();
        }
    }

    @Test void appendBlocksEveryJoinTargetBeforeTheFirstWrite() throws Exception {
        try (var fixture = new ReplicaJoinFixture("append_rejection")) {
            fixture.verifyAppendRejected();
        }
    }

    @Test void twoUpsertTargetsShareOneConfirmedChange() throws Exception {
        verifySignedSnapshot(true, Restart.MIXED);
    }

    @Test void anExplicitProjectedKeyOnTheOnlyDestinationIsAppliedAfterJoinProjection() throws Exception {
        verifySignedSnapshot(true, Restart.MANUAL);
    }

    @Test void aLostDeletionReceiptKeepsExactlyOneOfTwoEqualSqlRows() throws Exception {
        try (var fixture = new ReplicaJoinFixture("equal")) {
            fixture.verifyDeletionReplay();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void overlappingBranchesMatchSqlAfterTheLastCustomerLeaves(boolean names) throws Exception {
        try (var fixture = new ReplicaJoinFixture(names ? "names" : "duplicates")) {
            fixture.verifyOuterJoin(names);
        }
    }

    @Test void oneSelectedReplicaKeyCanRetainOnlyTheLastOfSeveralSourceRows() throws Exception {
        try (var fixture = new ReplicaJoinFixture("selected")) {
            fixture.verifySelectedKey();
        }
    }

    @Test void oneExplicitRebuildReplacesLegacyFirstMatchAndResumesAtTheNewPosition() throws Exception {
        try (var fixture = new ReplicaJoinFixture("upgrade")) {
            fixture.verifyUpgrade();
        }
    }

    @Test void aCompositeMatchExcludesNullAndRecomputesAcrossIntegerWidths() throws Exception {
        try (var fixture = new ReplicaJoinFixture("composite")) {
            fixture.verifyComposite();
        }
    }

    @Test void aManualKeyCollisionDuringLoadPreservesTheFirstBatch() throws Exception {
        try (var fixture = new ReplicaJoinFixture("conflict")) {
            fixture.verifyCollision(true);
        }
    }

    @Test void aManualKeyCollisionDuringChangePreservesBothResults() throws Exception {
        try (var fixture = new ReplicaJoinFixture("conflict_cdc")) {
            fixture.verifyCollision(false);
        }
    }

    @Test void highFanoutResumesWithinTheRemainingGenerationBudget() throws Exception {
        try (var fixture = new ReplicaJoinFixture("fanout")) {
            fixture.verifyFanout();
        }
    }

    @Test void anotherJoinCannotClaimTheSamePhysicalRows() throws Exception {
        try (var fixture = new ReplicaJoinFixture("owner")) {
            fixture.verifyOwner();
        }
    }

    @Test void aRebuildingJoinCannotBorrowTheFasterReadersPosition() throws Exception {
        try (var fixture = new ReplicaJoinFixture("shared")) {
            fixture.verifyIndependentPositions();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aSignedJoinConfirmsProjectedTimestampsBeforeAck(boolean keyed) throws Exception {
        try (var fixture = new ReplicaJoinFixture("timestamps_" + keyed)) {
            fixture.verifyTimestamps(keyed);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aSignedJoinPreservesBinaryPayloadsAndTheirSubtypes(boolean keyed) throws Exception {
        try (var fixture = new ReplicaJoinFixture("binary_" + keyed)) {
            fixture.verifyBinaryProjection(keyed);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(ReplicaJoinFixture.BinaryShape.class)
    void aSignedJoinPreservesTypedBinaryAcrossCurrentRowUpdates(ReplicaJoinFixture.BinaryShape shape) throws Exception {
        try (var fixture = new ReplicaJoinFixture("history_" + shape.name().toLowerCase(java.util.Locale.ROOT))) {
            fixture.verifyBinaryHistory(shape);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aSignedJoinConfirmsMySqlTimestampsAtMicrosecondPrecision(boolean keyed) throws Exception {
        try (var fixture = new ReplicaJoinFixture("mysql_timestamp_" + keyed)) {
            fixture.verifyMySqlTimestamps(keyed);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,+00:00", "false,+00:00", "true,+08:00", "false,+08:00"})
    void aSignedJoinConfirmsLocalDateTimesUsingTheDestinationOffset(boolean keyed, String zone) throws Exception {
        try (var fixture = new ReplicaJoinFixture("datetime_" + keyed + "_" + zone.substring(1, 3))) {
            fixture.verifyDateTimeTarget(keyed, zone);
        }
    }

    @Test void aJoinRefusesFractionalMySqlOffsetsAtPublication() throws Exception {
        try (var fixture = new ReplicaJoinFixture("fractional_offsets")) {
            fixture.verifyFractionalOffsetsRefused();
        }
    }

    @Test void aSignedJoinRejectsLossyTimestampsBeforeWriting() throws Exception {
        try (var fixture = new ReplicaJoinFixture("micros")) {
            fixture.verifyTimeLoss();
        }
    }

    @Test void aSignedJoinConfirmsNonFiniteDoubles() throws Exception {
        try (var fixture = new ReplicaJoinFixture("special")) {
            fixture.verifySpecialDoubles();
        }
    }

    @Test void aCountedJoinIgnoresUnprojectedBinarySamples() throws Exception {
        try (var fixture = new ReplicaJoinFixture("counted_binary")) {
            fixture.verifyCountedBinary();
        }
    }

    @Test void aSignedJoinKeepsNestedObjectIdsDistinctFromTheirText() throws Exception {
        try (var fixture = new ReplicaJoinFixture("object_id")) {
            fixture.verifyObjectIdHistory();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void aCountedJoinKeepsDistinctArrayShapes(boolean nativeId) throws Exception {
        try (var fixture = new ReplicaJoinFixture("arrays_" + nativeId)) {
            fixture.verifyArrayShapes(nativeId);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aCountedJoinRestoresTypesAbsentFromTheLookup(boolean scalar) throws Exception {
        try (var fixture = new ReplicaJoinFixture("mixed_array_" + scalar)) {
            fixture.verifyMixedArray(scalar);
        }
    }

    @Test void mongoSourceAndTargetMatchSqlAcrossAColdProcess() throws Exception {
        try (var fixture = new ReplicaJoinFixture("mongo")) {
            fixture.verifyMongoSource();
        }
    }

    @Test void caseInsensitiveTargetKeepsDistinctSqlCounts() throws Exception {
        try (var fixture = new ReplicaJoinFixture("relational")) {
            fixture.verifyRelationalTarget();
        }
    }

    @Test void theMissingFactIsRetractedBeforeTheOriginalConsumerCanAcknowledge() throws Exception {
        try (var fixture = new ReplicaJoinFixture("missing")) {
            fixture.verifyMissing(false, false);
        }
    }

    @Test void anEarlierKeyOnlyDeleteCannotRetractTheReplacement() throws Exception {
        try (var fixture = new ReplicaJoinFixture("reused")) {
            fixture.verifyMissing(false, true);
        }
    }

    @Test void aSavedKeyRetractsOnlyTheMissingFactsResults() throws Exception {
        try (var fixture = new ReplicaJoinFixture("missing_key")) {
            fixture.verifyMissing(true, false);
        }
    }

    @Test void aDeletedDimensionRetractsAnInterruptedKeyBeforeCleanupFinishes() throws Exception {
        try (var fixture = new ReplicaJoinFixture("dimension")) {
            fixture.verifyInterruptedDimension();
        }
    }

    @Test void aDelayedDeleteAndInterruptedMoveAgreeWithUninterruptedDelivery() throws Exception {
        try (var fixture = new ReplicaJoinFixture("move")) {
            fixture.verifyDelayedMove();
        }
    }

    private enum Restart { NONE, DELETED, REINSERTED, MIXED, MANUAL }

    private static void verifySignedSnapshot(boolean keyed, Restart restart) throws Exception {
        boolean mixed = restart == Restart.MIXED;
        boolean manual = restart == Restart.MANUAL;
        boolean interrupt = restart == Restart.DELETED || restart == Restart.REINSERTED;
        long originalRows = keyed ? 1 : 2;
        var mysql = SharedMySql.settings("join_" + restart.name().toLowerCase(java.util.Locale.ROOT)
                + (keyed ? "_keyed" : "_counted"));
        seed(mysql);
        execute(mysql, "INSERT INTO customers (id, name) VALUES (3, 'ada')");
        if (interrupt) {
            var rows = java.util.stream.IntStream.range(20, 44).mapToObj(id -> "(" + id + ",2,5)")
                    .collect(java.util.stream.Collectors.joining(","));
            execute(mysql, "INSERT INTO orders (id, customer_id, qty) VALUES " + rows);
        }
        var keys = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        var base64 = java.util.Base64.getEncoder();
        var out = "join_result_" + java.util.UUID.randomUUID().toString().substring(0, 8);
        var uri = SharedMongo.replicaSetUrl(out);
        try (var storage = PreparedNativeStore.create().retainingConnectorDirectory();
             var client = MongoClients.create(uri);
             var reader = MongoClients.create(storage.cacheUri())) {
            var db = client.getDatabase(out);
            db.createCollection("orders");
            if (mixed) {
                db.createCollection("copy_orders");
            }
            var orders = db.getCollection("orders");
            var cache = reader.getDatabase(storage.cacheDatabase());
            var trust = "--tapstate.join.target-public-key=" + base64.encodeToString(keys.getPublic().getEncoded());
            try (var server = InProcessServer.startPrepared(storage, java.util.List.of(trust))) {
                var control = new ControlPlane(server.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.registerConnector("mysql", ConnectorJars.signedJoinBytes("mysql"));
                control.registerConnector("mongodb", ConnectorJars.signedJoinBytes("mongodb"));
                execute(mysql, "ALTER TABLE customers ADD COLUMN match_id INT");
                execute(mysql, "UPDATE customers SET match_id = IF(id = 3, 1, id)");
                if (mixed || manual) {
                    if (mixed) execute(mysql, "ALTER TABLE orders ADD COLUMN detail INT");
                    control.apply(Map.of("shop_db.tap.yml", sourceYaml(mysql), "join_output.tap.yml", targetYaml(uri, out)));
                    control.discoverSchema("shop_db", "mysql", mysql);
                }
                control.apply(Map.of("shop_db.tap.yml", sourceYaml(mysql),
                        "join_output.tap.yml", targetYaml(uri, out),
                        "pipeline.tap.yml", """
                                version: tapstate/v1
                                kind: pipeline
                                id: replica_load
                                source: [{ id: shop_db, srs: true }]
                                settings: { read_mode: snapshot_and_cdc }
                                transforms:
                                  - id: widen
                                    type: join
                                    from: { o: orders, c: customers }
                                    engine: builtin
                                    sql: |
                                      SELECT %so.qty AS qty, c.name AS customer_name
                                      FROM o JOIN c ON o.customer_id = c.%s
                                serve:
                                  from: widen
                                  sync: %s
                                """.formatted(keyed ? "o.id AS order_id, " : "", keyed ? "id" : "match_id",
                                        mixed ? "[{ id: out, source: join_output }, "
                                                + "{ id: duplicate, source: join_output, rename: { prefix: copy_ }, "
                                                + "match_fields: [order_id], match_fields_by_table: { copy_orders: [customer_name] } }]"
                                                : manual ? "[{ id: out, source: join_output, match_fields: [order_id] }]"
                                                : "[{ id: out, source: join_output }]")));
                if (!mixed && !manual) control.discoverSchema("shop_db", "mysql", mysql);
                signTarget(control, keys, out);
                if (mixed) signTarget(control, keys, out, "duplicate", "copy_orders", false);
                // Shut down the setup server only after the independent shared origin has
                // established its first checkpoint. The Join itself still starts cold.
                var capture = (String) control.srsDetails("shop_db", "").get("capture");
                var chains = SystemCollections.SRS_CHAINS.on(cache);
                var bound = new Document("captureId", capture);
                Await.until("the shared source to publish its first checkpoint", Duration.ofSeconds(75), () -> {
                    var chain = chains.find(bound).first();
                    return chain != null && chain.get("checkpoint") != null
                            && chain.getList("servingTables", String.class).containsAll(java.util.List.of("customers", "orders"));
                }, () -> "capture=" + capture + " registered=" + chains.countDocuments(bound));
                assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).countDocuments()).isZero();
            }
            if (interrupt) {
                try (var interrupted = startSignedProcess(storage, trust)) {
                    var first = new ControlPlane(interrupted.baseUrl());
                    storage.loginAndAwaitBusiness(first);
                    first.lifecycle("replica_load", LifecycleVerb.START);
                    Await.until("a committed contribution before the fact scan closes", Duration.ofSeconds(75), () -> {
                        var head = SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first();
                        return head != null && !head.getBoolean("complete") && head.getLong("prefix") > 0
                                && orders.countDocuments(new Document("qty", 2)) == originalRows;
                    }, () -> first.failureCode("replica_load").toString());
                    interrupted.kill();
                }
                var original = SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first();
                assertThat(original.getBoolean("complete")).isFalse();
                assertThat(orders.countDocuments(new Document("qty", 2))).isEqualTo(originalRows);
                execute(mysql, "DELETE FROM orders WHERE id=10");
                if (restart == Restart.REINSERTED) {
                    execute(mysql, "INSERT INTO orders (id, customer_id, qty) VALUES (10, 2, 91)");
                }
            }
            try (var inserted = restart == Restart.REINSERTED ? orders.watch(java.util.List.of(
                        new Document("$match", new Document("operationType", "insert").append("fullDocument.qty", 91))))
                        .cursor() : null;
                 var restarted = startSignedProcess(storage, trust)) {
                var control = new ControlPlane(restarted.baseUrl());
                storage.loginAndAwaitBusiness(control);
                if (interrupt) {
                    var priorHead = SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first();
                    Await.until("automatic takeover to refuse the already consumed receipt", Duration.ofSeconds(90),
                            () -> control.failureCode("replica_load").isPresent(),
                            () -> "state=" + control.state("replica_load"));
                    var failure = control.failure("replica_load").orElseThrow();
                    assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.JOIN_TARGET_UNPROVEN.code());
                    assertThat(failure.params()).containsEntry("pipeline", "replica_load");
                    assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first()).isEqualTo(priorHead);
                    assertThat(orders.countDocuments(new Document("qty", 2))).isEqualTo(originalRows);
                    control.stop("replica_load", false);
                    var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(cache);
                    var key = new Document("_id", "replica_load");
                    Await.until("the retained execution to commit Stop before requesting a new receipt",
                            () -> "STOPPED".equals(checkpoints.find(key).first().getString("stateJson")),
                            () -> "checkpoint=" + checkpoints.find(key).first().getString("stateJson")
                                    + " observed=" + control.state("replica_load") + " failure=" + control.failureCode("replica_load"));
                    assertThat(orders.countDocuments(new Document("qty", 2))).isEqualTo(originalRows);
                    signTarget(control, keys, out);
                }
                if (mixed) {
                    var copy = db.getCollection("copy_orders");
                    var legacy = copy.createIndex(new Document("order_id", 1),
                            new com.mongodb.client.model.IndexOptions().unique(true));
                    var report = joinChecks(control);
                    assertThat(report.get("outcome")).isEqualTo("BLOCKED");
                    assertThat(report.get("findings").toString()).contains("TS0060003", "migrate", "copy_orders");
                    assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).countDocuments()).isZero();
                    assertThat(orders.countDocuments()).isZero();
                    copy.dropIndex(legacy);
                    copy.insertOne(new Document("order_id", 999).append("customer_name", "legacy"));
                    var stale = joinChecks(control);
                    assertThat(stale.get("outcome")).isEqualTo("BLOCKED");
                    assertThat(stale.get("findings").toString()).contains("existing Join rows");
                    assertThat(copy.deleteOne(new Document("order_id", 999)).getDeletedCount()).isOne();
                }
                control.lifecycle("replica_load", LifecycleVerb.START);
                Await.until("both input bounds and the complete Join receipt", Duration.ofSeconds(75), () -> {
                    var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first();
                    if (restart == Restart.REINSERTED) {
                        // The next change can arrive before the live snapshot view is polled.
                        // Observe the original consumer's durable bounds across that transition.
                        var consumer = io.tapstate.spi.store.SrsConsumerId.of("replica_load", "shop_db").value();
                        var offset = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cache)
                                .find(new Document("_id.consumer", consumer)).first();
                        return progress != null && progress.getBoolean("complete") && offset != null
                                && offset.get("progress", Document.class)
                                        .getList("snapshotCompletedTables", String.class, java.util.List.of())
                                        .containsAll(java.util.List.of("orders", "customers"));
                    }
                    if (control.state("replica_load").filter(io.tapstate.core.lifecycle.PipelineState.FAILED::equals).isPresent()) {
                        throw new AssertionError("Join start failed " + control.failureCode("replica_load")
                                + ", complete=" + (progress == null ? null : progress.get("complete"))
                                + ", prefix=" + (progress == null ? null : progress.get("prefix"))
                                + ", remaining=" + orders.countDocuments(new Document("qty", 2))
                                + ", tables=" + control.snapshotTables("replica_load"));
                    }
                    var tables = control.snapshotTables("replica_load");
                    return progress != null && progress.getBoolean("complete") && tables.size() == 2
                            && tables.values().stream().allMatch(t -> t.landed());
                }, () -> "state=" + control.state("replica_load") + " rows=" + orders.countDocuments()
                        + " snapshot=" + control.snapshotTables("replica_load"));
                long expectedAda = interrupt ? 0 : keyed ? 1 : 2;
                long expectedBo = interrupt ? 25 : 1;
                long replacement = restart == Restart.REINSERTED ? 1 : 0;
                assertThat(orders.countDocuments()).isEqualTo(expectedAda + expectedBo + replacement);
                assertThat(orders.countDocuments(new Document("qty", 91).append("customer_name", "bo")))
                        .isEqualTo(replacement);
                if (interrupt) {
                    var head = SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first();
                    assertThat(head.getLong("scan")).isGreaterThan(1);
                    var results = SystemCollections.CACHE_JOIN_RESULTS.on(cache);
                    assertThat(results.countDocuments(new Document("coverage", true)
                            .append("scan", head.getLong("scan")))).isEqualTo(expectedBo + replacement);
                    assertThat(results.countDocuments(new Document("active", true)
                            .append("scan", new Document("$ne", head.getLong("scan"))))).isZero();
                }
                if (keyed) assertThat(orders.countDocuments(new Document("order_id", 10))).isOne();
                assertThat(orders.countDocuments(new Document("qty", 2).append("customer_name", "ada"))).isEqualTo(expectedAda);
                assertThat(orders.countDocuments(new Document("qty", 5).append("customer_name", "bo"))).isEqualTo(expectedBo);
                assertThat(SystemCollections.CACHE_JOIN_TARGET_OWNERS.on(cache).find().first())
                        .containsKey("writer").doesNotContainKey("application");
                assertThat(SystemCollections.CACHE_JOIN_DIMENSIONS.on(cache).countDocuments()).isZero();
                if (interrupt) {
                    awaitJoinAck(control, cache, "orders", replacement);
                    if (inserted != null) {
                        var first = Await.answered("the first replacement insert", Duration.ofSeconds(10),
                                () -> java.util.Optional.ofNullable(inserted.tryNext()));
                        assertThat(orders.find(new Document("qty", 91)).first().get("_id"))
                                .as("the earlier delete must not remove and recreate the replacement")
                                .isEqualTo(first.getFullDocument().get("_id"));
                    }
                    assertThat(orders.countDocuments()).isEqualTo(expectedBo + replacement);
                    assertThat(orders.countDocuments(new Document("qty", 91))).isEqualTo(replacement);
                } else {
                    execute(mysql, "DELETE FROM customers WHERE id=3");
                    awaitJoinAck(control, cache, "customers", 0);
                    assertThat(orders.countDocuments(new Document("qty", 2).append("customer_name", "ada"))).isOne();
                    execute(mysql, "UPDATE customers SET name='bea' WHERE id=2");
                    awaitJoinAck(control, cache, "customers", 1);
                    assertThat(orders.countDocuments(new Document("qty", 5).append("customer_name", "bea"))).isOne();
                    assertThat(orders.countDocuments()).isEqualTo(2);
                }
                if (mixed) {
                    var copy = db.getCollection("copy_orders");
                    assertThat(copy.countDocuments()).isEqualTo(2);
                    assertThat(copy.countDocuments(new Document("customer_name", "bo"))).isZero();
                    assertThat(copy.countDocuments(new Document("customer_name", "bea"))).isOne();
                    var completed = new Document("settledThrough", new Document("$elemMatch",
                            new Document("stream", "customers").append("sequence", 1L)));
                    assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).countDocuments(completed)).isEqualTo(2);
                    var roster = SystemCollections.CACHE_SINK_PREPARATIONS.on(cache);
                    assertThat(roster.countDocuments()).isEqualTo(2);
                    execute(mysql, "UPDATE orders SET detail=1 WHERE id=11");
                    awaitJoinAck(control, cache, "orders", 0);
                    assertThat(orders.countDocuments()).isEqualTo(2);
                    assertThat(copy.countDocuments()).isEqualTo(2);
                    assertThat(copy.countDocuments(new Document("customer_name", "bea"))).isOne();
                }
                if (!mixed && (restart != Restart.REINSERTED || keyed)) return;
                control.stop("replica_load", false);
                Await.until("a retained stop after the replacement was confirmed", () ->
                        "STOPPED".equals(SystemCollections.CACHE_PIPELINE_STATE.on(cache)
                                .find(new Document("_id", "replica_load")).first().getString("stateJson")),
                        () -> "state=" + control.state("replica_load"));
                // Hand over while the stopped owner can still prove its original scope.
                signTarget(control, keys, out);
                if (mixed) signTarget(control, keys, out, "duplicate", "copy_orders", false);
            }
            long previousScan = SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first().getLong("scan");
            try (var resumed = startSignedProcess(storage, trust)) {
                var control = new ControlPlane(resumed.baseUrl());
                storage.loginAndAwaitBusiness(control);
                control.lifecycle("replica_load", LifecycleVerb.START);
                if (mixed) {
                    execute(mysql, "UPDATE customers SET name='carol' WHERE id=2");
                    awaitJoinAck(control, cache, "customers", 2);
                    var copy = db.getCollection("copy_orders");
                    assertThat(copy.countDocuments()).isEqualTo(2);
                    assertThat(copy.countDocuments(new Document("customer_name", "bea"))).isZero();
                    assertThat(copy.countDocuments(new Document("customer_name", "carol"))).isOne();
                    assertThat(orders.countDocuments(new Document("customer_name", "carol"))).isOne();
                    var positions = SystemCollections.CACHE_JOIN_PROGRESS.on(cache);
                    assertThat(positions.countDocuments(new Document("scan", previousScan))).isEqualTo(2);
                    control.stop("replica_load", false);
                    Await.until("the recovered writer to stop before retirement", () ->
                            "STOPPED".equals(SystemCollections.CACHE_PIPELINE_STATE.on(cache)
                                    .find(new Document("_id", "replica_load")).first().getString("stateJson")),
                            () -> "state=" + control.state("replica_load"));
                    var old = NativePipelineScopes.current(storage, "replica_load");
                    signTarget(control, keys, out, "out", "orders", true);
                    var blocked = control.sourceResponse("POST", "/api/pipelines/replica_load:stop",
                            Map.of("purgeState", true), null);
                    assertThat(blocked.statusCode()).as(blocked.body()).isEqualTo(409);
                    assertThat(blocked.body()).contains("TS0480071");
                    assertThat(NativePipelineScopes.current(storage, "replica_load")).isEqualTo(old);
                    assertThat(positions.countDocuments(new Document("scan", previousScan))).isEqualTo(2);
                    signTarget(control, keys, out, "duplicate", "copy_orders", true);
                    control.stop("replica_load", true);
                    var successor = NativePipelineScopes.awaitCleared(control, storage, old, Duration.ofSeconds(90));
                    assertThat(SystemCollections.CACHE_JOIN_TARGET_OWNERS.on(cache).countDocuments()).isZero();
                    assertThat(copy.countDocuments()).isEqualTo(2);
                    assertThat(orders.countDocuments()).isEqualTo(2);
                    // The administrator prepares both tables. Clearing private state alone left them intact.
                    orders.deleteMany(new Document());
                    copy.deleteMany(new Document());
                    signTarget(control, keys, out);
                    signTarget(control, keys, out, "duplicate", "copy_orders", false);
                    control.startAnswering("replica_load", "target-not-empty", "keep");
                    var rebuilt = new Document("_id.scope", NativePipelineScopes.document(successor))
                            .append("complete", true).append("scan", 1L);
                    Await.until("one fresh load into both prepared tables", Duration.ofSeconds(90), () -> {
                        if (control.failureCode("replica_load").isPresent())
                            throw new AssertionError("Rebuild failed " + control.failureCode("replica_load"));
                        return positions.countDocuments(rebuilt) == 2 && orders.countDocuments() == 2 && copy.countDocuments() == 2;
                    }, () -> "state=" + control.state("replica_load") + " completed=" + positions.countDocuments(rebuilt));
                    assertThat(copy.countDocuments(new Document("customer_name", "carol"))).isOne();
                    execute(mysql, "UPDATE customers SET name='dana' WHERE id=2");
                    awaitJoinAck(control, cache, "customers", 3);
                    assertThat(copy.countDocuments(new Document("customer_name", "carol"))).isZero();
                    assertThat(copy.countDocuments(new Document("customer_name", "dana"))).isOne();
                    assertThat(orders.countDocuments(new Document("customer_name", "dana"))).isOne();
                    return;
                }
                execute(mysql, "UPDATE orders SET qty=92 WHERE id=10");
                awaitJoinAck(control, cache, "orders", 2);
                assertThat(orders.countDocuments()).isEqualTo(26);
                assertThat(orders.countDocuments(new Document("qty", 91))).isZero();
                assertThat(orders.countDocuments(new Document("qty", 92).append("customer_name", "bo"))).isOne();
                assertThat(SystemCollections.CACHE_JOIN_PROGRESS.on(cache).find().first().getLong("scan"))
                        .isEqualTo(previousScan);
            }
        }
    }

    static Map<String, Object> joinChecks(ControlPlane control) {
        // Cold connector initialization can outlast the check budget. Only a transient
        // timeout may be retried, and it must keep the pipeline blocked throughout.
        return Await.answered("a completed Join catalog check", Duration.ofSeconds(90), () -> {
            var report = control.startChecks("replica_load");
            return onlyJoinDeadline(report) ? java.util.Optional.empty() : java.util.Optional.of(report);
        });
    }

    static boolean onlyJoinDeadline(Map<String, Object> report) {
        if (!"BLOCKED".equals(report.get("outcome")) || !(report.get("findings") instanceof java.util.List<?> findings))
            return false;
        boolean timedOut = false;
        for (var item : findings) {
            if (!(item instanceof Map<?, ?> finding)) return false;
            if (!"BLOCK".equals(finding.get("behavior"))) continue;
            if (!"join-target-identity".equals(finding.get("check")) || !"TS0290010".equals(finding.get("code"))
                    || !(finding.get("params") instanceof Map<?, ?> params) || params.containsKey("reasonCode")
                    || !(params.get("reason") instanceof String reason) || !reason.startsWith("it did not answer during "))
                return false;
            timedOut = true;
        }
        return timedOut;
    }

    static void awaitJoinAck(ControlPlane control, MongoDatabase cache, String table, long sequence) {
        var consumer = io.tapstate.spi.store.SrsConsumerId.of("replica_load", "shop_db").value();
        var offsets = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(cache);
        var filter = new Document("_id.consumer", consumer);
        var progress = SystemCollections.CACHE_JOIN_PROGRESS.on(cache);
        Await.until("Join settlement and original " + table + " ACK through " + sequence, Duration.ofSeconds(90), () -> {
            var cursor = offsets.find(filter).first();
            var head = progress.find().sort(new Document("_id.scope.stateGeneration", -1)).first();
            if (control.state("replica_load").filter(io.tapstate.core.lifecycle.PipelineState.FAILED::equals).isPresent())
                throw new AssertionError("CDC failed " + control.failureCode("replica_load")
                        + " interrupted=" + head.get("event") + " through=" + head.get("settledThrough"));
            if (cursor == null || head == null || head.containsKey("event") || head.containsKey("pending") || head.containsKey("fact"))
                return false;
            return cursor.getList("ringDoneThrough", Document.class).stream().anyMatch(row ->
                    table.equals(row.getString("table")) && row.getLong("sequence") >= sequence)
                    && head.getList("settledThrough", Document.class, java.util.List.of()).stream().anyMatch(row ->
                            table.equals(row.getString("stream")) && row.getLong("sequence") >= sequence);
        }, () -> "state=" + control.state("replica_load") + " through=" + progress.find().first().get("settledThrough")
                + " event=" + progress.find().first().get("event") + " ack=" + offsets.find(filter).first().get("ringDoneThrough"));
    }

    static RealProcessServer startSignedProcess(PreparedNativeStore storage, String trust) {
        return RealProcessServer.startPrepared(storage.configurationUri(), "127.0.0.1", storage.connectorDirectory(),
                port -> java.util.List.of(trust, "--tapstate.cluster.id=" + storage.clusterId(),
                        "--tapstate.hz.member-port=0", "--tapstate.hz.jet.cooperative-thread-count=2"));
    }

    static void signTarget(ControlPlane control, java.security.KeyPair keys, String out) throws Exception {
        signTarget(control, keys, out, "out", "orders", false);
    }

    static void signTarget(ControlPlane control, java.security.KeyPair keys, String out, String node,
            String table, boolean retire) throws Exception {
        var base64 = java.util.Base64.getEncoder();
        var endpoint = "/api/pipelines/replica_load:";
        var request = new LinkedHashMap<String, Object>();
        request.put("step", "widen");
        request.put("node", node);
        if (retire) request.put("retire", true);
        request.put("destination", out + "/" + table);
        request.put("principal", "fixture-writer");
        request.put("allocation", out);
        request.put("expiresAt", java.time.Instant.now().plusSeconds(300).getEpochSecond());
        var export = control.sourceResponse("POST", endpoint + "request-join-target", request, null);
        assertThat(export.statusCode()).as(export.body()).isEqualTo(200);
        var statement = (String) ((Map<?, ?>) io.tapstate.core.common.JsonReader.parse(export.body())).get("statement");
        var signer = java.security.Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        signer.update(statement.getBytes(StandardCharsets.UTF_8));
        request.remove("allocation");
        request.remove("expiresAt");
        request.put("signature", base64.encodeToString(signer.sign()));
        var submit = control.sourceResponse("POST", endpoint + "submit-join-receipt", request, null);
        assertThat(submit.statusCode()).as(submit.body()).isEqualTo(204);
    }

    private static void seed(Map<String, Object> settings) throws Exception {
        try (Connection connection = SharedMySql.connect(settings);
                Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS orders");
            statement.execute("DROP TABLE IF EXISTS customers");
            statement.execute("CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64))");
            statement.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, qty INT)");
            statement.execute("INSERT INTO customers (id, name) VALUES (1, 'ada'), (2, 'bo')");
            statement.execute("INSERT INTO orders (id, customer_id, qty) VALUES (10, 1, 2), (11, 2, 5)");
        }
    }

    static void execute(Map<String, Object> settings, String sql) throws Exception {
        try (Connection connection = SharedMySql.connect(settings);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * Waits for a namespace to hold something. Polled rather than read once: the target row reaching Mongo
     * says the join emitted, and the write through to the layer behind the map is a separate journey.
     */
    private static void awaitHeld(
            MongoDatabase database, SystemCollections table, PipelineIntentScope scope, String what) {
        Await.until(what, () -> held(database, table, scope) > 0,
                () -> table.collectionName() + " holds 0 entries in " + scope);
    }

    private static long held(MongoDatabase database, SystemCollections table, PipelineIntentScope scope) {
        return table.on(database).countDocuments(
                new Document("_id.placement.scope", NativePipelineScopes.document(scope)));
    }

    private static void awaitName(
            MongoEndpoints mongo, EndpointAddress target, int orderId, String expected, String what) {
        Await.until(what, () -> expected.equals(nameOf(mongo, target, orderId)),
                () -> String.valueOf(nameOf(mongo, target, orderId)));
    }

    /** One target row's published customer name, or null before the row is there. Read from Mongo. */
    private static String nameOf(MongoEndpoints mongo, EndpointAddress target, int orderId) {
        return mongo.fetch(target, TARGET, Map.of("order_id", orderId))
                .map(document -> document.get("customer_name"))
                .map(String::valueOf)
                .orElse(null);
    }

    static String sourceYaml(Map<String, Object> config) {
        return """
                version: tapstate/v1
                kind: source
                id: shop_db
                connector: mysql
                config: { host: %s, port: %s, database: %s, username: %s, password: %s }
                mode: cdc
                tables: [ orders, customers ]
                """
                .formatted(config.get("host"), config.get("port"), config.get("database"),
                        config.get("username"), config.get("password"));
    }

    static String targetYaml(String targetUri, String database) {
        return """
                version: tapstate/v1
                kind: source
                id: join_output
                connector: mongodb
                config: { uri: "%s", database: %s }
                """
                .formatted(targetUri, database);
    }

    /** One join step, one dimension, aliased c - which is the alias the namespaces above are named for. */
    private static String pipelineYaml(String pipeline, String view) {
        return """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: shop_db
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: widen
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      SELECT o.id AS order_id, o.qty AS qty, c.name AS customer_name
                      FROM o JOIN c ON o.customer_id = c.id
                view:
                  id: %s
                  from: widen
                  primary_key: order_id
                """.formatted(pipeline, view);
    }
}
