package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Op;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.assertj.core.api.Assertions.*;

/** Native preparation and actual SRS facets share the cache owner, never the configuration client. */
@RequiresDocker
class MongoCacheSrsStoresIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final Runnable ACTIVE = () -> {};
    private static final String CHAIN = "chain", RING = "ring";
    private static final List<SystemCollections> TABLES = List.of(SystemCollections.SRS_CHAINS,SystemCollections.SRS_MODELS,
            SystemCollections.SRS_MODEL_CONTEXTS,SystemCollections.SRS_EVENTS,SystemCollections.SRS_LOG_BOUNDS,
            SystemCollections.SRS_CONSUMERS,SystemCollections.CACHE_SRS_CONSUMER_OFFSETS,SystemCollections.CACHE_WORKLOAD_CLAIMS);

    @Test void replicaMappingAndPendingWriteSurviveReopeningTheStore() {
        withFixture(f -> {
            f.domain.prepareSrsReplicaControls(f.scope, ACTIVE);
            var first = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "first-source", CHAIN, "sales", "", "orders");
            var other = new SrsReplicaId(f.scope, "second-source", CHAIN, "sales", "", "orders");
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = first.reserveFirst(id, 1);
            var unrelated = first.reserveFirst(other, 1);
            assertThat(unrelated.collection()).isNotEqualTo(reserved.collection());

            var running = reserved.startBuild("original-job", 1, anchor);
            assertThat(first.replace(reserved, running)).isTrue();
            var write = new SrsReplicaControl.Write("snapshot-batch", -1);
            var pending = running.beginWrite("original-job", write);
            assertThat(first.replace(running, pending)).isTrue();

            var reopened = f.domain.srsReplicaControls(f.scope, ACTIVE);
            assertThat(reopened.load(id)).contains(pending);
            assertThat(reopened.reserveFirst(id, 1)).isEqualTo(pending);
            assertThat(reopened.replace(running, running.release("original-job"))).isFalse();
            assertThat(reopened.replace(running, pending)).isTrue();
            assertThat(reopened.load(other)).contains(unrelated);
            assertThat(f.database.listCollectionNames()).doesNotContain(reserved.collection(), unrelated.collection());
        });
    }

    @Test void cacheRetirementCannotCommitBetweenReplicaAdmissionAndWriteIntent() {
        withFixture(f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = store.reserveFirst(id, 1);
            var running = reserved.startBuild("job", 1, anchor);
            assertThat(store.replace(reserved, running)).isTrue();
            var pending = running.beginWrite("job", new SrsReplicaControl.Write("write", -1));
            var attempted = new AtomicBoolean();
            var retiredBeforeIntent = new AtomicBoolean();
            var timed = f.database.withTimeout(1, java.util.concurrent.TimeUnit.SECONDS);
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> {
                if (!"find".equals(command) || !"srs_replica_control".equals(collection)
                        || !attempted.compareAndSet(false, true)) return;
                try {
                    retiredBeforeIntent.set(SystemCollections.CACHE_IDENTITY.on(timed)
                            .updateOne(new Document("_id", "cluster"),
                                    new Document("$set", new Document("businessPhase", "RETIRED")))
                            .getModifiedCount() == 1);
                } catch (com.mongodb.MongoOperationTimeoutException writesCompete) {
                    // Retirement must wait while the replica holds CACHE admission in this transaction.
                }
            });
            try {
                assertThat(store.replace(running, pending)).isTrue();
            } finally {
                MongoCommandObservation.COLLECTIONS.remove();
            }
            assertThat(attempted).isTrue();
            assertThat(retiredBeforeIntent).as("retirement cannot overtake a replica admission transaction").isFalse();
        });
    }

    @Test void replicaLookupUsesOriginalGenerationAndAllIndexedMatches() {
        withFixture(f -> {
            var store = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var lookup = f.domain.srsReplicaLookup(f.scope, ACTIVE);
            var id = new SrsReplicaId(f.scope, "source", CHAIN, "sales", "", "orders");
            var point = new SrsTableCheckpoint(new SrsModelKey(CHAIN, "orders", f.scope.cacheIncarnation(), 1, 0), -1);
            var reserved = store.reserveFirst(id, 1);
            var building = reserved.startBuild("job", 1, point);
            assertThat(store.replace(reserved, building)).isTrue();
            var catchingUp = building.finishScan("job", point);
            assertThat(store.replace(building, catchingUp)).isTrue();
            var physical = f.database.getCollection(reserved.collection());
            physical.createIndex(new Document("category", 1));
            physical.insertMany(List.of(new Document("_id", "a").append("category", 10),
                    new Document("_id", "b").append("category", 10), new Document("_id", "c").append("category", 20)));
            var ready = catchingUp.publishReady("job");
            assertThat(store.replace(catchingUp, ready)).isTrue();

            var found = lookup.matching(id, 1, 1, -1, List.of("category"), List.of(Map.of("category", 10)));
            assertThat(found.orElseThrow()).extracting(row -> row.get("_id")).containsExactlyInAnyOrder("a", "b");
            assertThat(lookup.matching(id, 2, 1, -1, List.of("_id"), List.of(Map.of("_id", "a")))).isEmpty();
            assertThat(lookup.matching(id, 1, 1, -1, List.of("_id"), List.of(Map.of("_id", "missing"))))
                    .contains(List.of());
            physical.drop();
            assertThat(lookup.matching(id, 1, 1, -1, List.of("_id"), List.of(Map.of("_id", "a")))).isEmpty();
        });
    }

    @Test void replicaBuildKeepsUnreadLogUntilItsDurableAcknowledgementAdvances() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope, ACTIVE);
            var model = f.model();
            stores.chains().prepare(CHAIN, "retention", f.capture);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            stores.models().publish(model, f.capture);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            stores.log().store(RING, 0, new SrsLogRecord("first", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1));
            stores.log().store(RING, 1, new SrsLogRecord("second", Op.INSERT, 2, null, Map.of("id", 2), 0, f.capture, 1));
            var controls = f.domain.srsReplicaControls(f.scope, ACTIVE);
            var replica = new SrsReplicaId(f.scope, "source", "capture", "sales", "", "orders");
            var reserved = controls.reserveFirst(replica, 1);
            var building = reserved.startBuild("job", 1, new SrsTableCheckpoint(model.key(), -1));
            assertThat(controls.beginBuild(reserved, building)).isTrue();
            stores.log().trim(RING, 1, f.capture);
            assertThat(stores.log().load(RING, 0)).isPresent();

            var chasing = building.finishScan("job", new SrsTableCheckpoint(model.key(), 1));
            assertThat(controls.replace(building, chasing)).isTrue();
            var write = new SrsReplicaControl.Write("first-replay", 0);
            var pending = chasing.beginWrite("job", write);
            assertThat(controls.replace(chasing, pending)).isTrue();
            assertThat(controls.replace(pending, pending.confirmWrite("job", write))).isTrue();
            stores.log().trim(RING, 1, f.capture);

            assertThat(stores.log().bounds(RING).trimmedThrough()).isZero();
            assertThat(stores.log().load(RING, 0)).isEmpty();
            assertThat(stores.log().load(RING, 1)).isPresent();
        });
    }

    @Test void admittedReadersDoNotRepeatTheBusinessIndexAudit() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            f.domain.verifyBusinessReady(f.scope);
            var states = f.domain.pipelineStates(prepared.scope(), prepared.fence(), ACTIVE);
            var observations = f.domain.pipelineObservations(prepared.scope(), prepared.fence(), ACTIVE);
            var at = java.time.Instant.parse("2026-11-16T00:00:00Z");
            var checkpoint = states.read("pipeline").orElseThrow();
            assertThat(states.compareAndSwap("pipeline", checkpoint.epoch(), "STOPPED", at))
                    .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
            var stopped = new io.tapstate.core.lifecycle.Observation("pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED,
                    Map.of(), Map.of(), Map.of(), null, at, List.of());
            observations.save(stopped, checkpoint.epoch() + 1);
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(states.read("pipeline")).isPresent();
                assertThat(commands).containsExactly("aggregate:cache_identity");
                commands.clear();
                assertThat(observations.read("pipeline")).contains(stopped);
                assertReadBudget(commands, 5);
                commands.clear();
                assertThat(observations.refreshTerminal(stopped, checkpoint.epoch() + 1, at.plusSeconds(1))).isPresent();
                assertReadBudget(commands, 6);
                commands.clear();
                assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
                assertThat(commands.stream().filter(c -> c.startsWith("listIndexes:"))).isEmpty();
                assertThat(commands.stream().filter(c -> c.startsWith("listCollections:"))).isEmpty();
                assertThat(commands.stream().filter(c -> c.startsWith("commitTransaction:"))).hasSize(1);
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    private static void assertReadBudget(List<String> commands, int count) {
        assertThat(commands).hasSize(count);
        assertThat(commands.stream().filter(c -> c.startsWith("listIndexes:"))).isEmpty();
        assertThat(commands.stream().filter(c -> c.startsWith("listCollections:"))).isEmpty();
        assertThat(commands.stream().filter(c -> c.startsWith("commitTransaction:"))).hasSize(1);
    }

    @ParameterizedTest @ValueSource(strings = {"observation-drop", "state-view", "cursor-drop", "retired", "generation", "claim", "guard"})
    void admittedReadersKeepNamespaceAndAuthorityChecks(String damage) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            var active = new AtomicBoolean(true);
            Runnable guard = () -> { if (!active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); };
            var states = f.domain.pipelineStates(prepared.scope(), prepared.fence(), guard);
            var observations = f.domain.pipelineObservations(prepared.scope(), prepared.fence(), guard);
            f.domain.verifyBusinessReady(f.scope);
            assertThat(states.read("pipeline")).isPresent();
            assertThat(f.domain.observationCursor(f.scope, context, guard)).isPresent();
            Runnable read = () -> states.read("pipeline");
            IoError expected = IoError.DOCUMENT_UNREADABLE;
            switch (damage) {
                case "observation-drop" -> {
                    SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database).drop();
                    assertThat(observations.read("pipeline")).isEmpty();
                    return;
                }
                case "state-view" -> {
                    var state = SystemCollections.CACHE_PIPELINE_STATE.on(f.database);
                    f.database.getCollection("state_copy").insertOne(state.find().first());
                    state.drop();
                    f.database.createView(SystemCollections.CACHE_PIPELINE_STATE.collectionName(), "state_copy", List.of());
                    var checkpoint = states.read("pipeline").orElseThrow();
                    assertThatThrownBy(() -> states.compareAndSwap("pipeline", checkpoint.epoch(), "RUNNING", java.time.Instant.now()))
                            .isInstanceOfSatisfying(TapstateException.class, error -> {
                                assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                                assertThat(error.args().get("detail").toString()).contains("pipeline_state", "COLLECTION_TYPE");
                            });
                    assertThat(states.read("pipeline")).contains(checkpoint);
                    return;
                }
                case "cursor-drop" -> {
                    SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database).drop();
                    read = () -> f.domain.observationCursor(f.scope, context, guard);
                }
                case "retired" -> {
                    SystemCollections.CACHE_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                            new Document("$set", new Document("businessPhase", "RETIRED")));
                    expected = IoError.CACHE_BUSINESS_FENCED;
                    code(() -> f.domain.observationCursor(f.scope, context, guard), expected);
                }
                case "generation" -> {
                    SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id", "pipeline"),
                            new Document("$set", new Document("scope.stateGeneration", 2L)));
                    expected = IoError.CACHE_BUSINESS_FENCED;
                }
                case "claim" -> {
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database).updateOne(
                            new Document("_id", MongoWorkloadClaimStore.id(prepared.fence().key())),
                            new Document("$set", new Document("pipelineScope.stateGeneration", 2L)));
                    expected = IoError.WORKLOAD_CLAIM_FENCED;
                }
                default -> {
                    active.set(false);
                    expected = IoError.WORKLOAD_CLAIM_FENCED;
                    code(() -> f.domain.observationCursor(f.scope, context, guard), expected);
                }
            }
            code(read::run, expected);
        });
    }

    @Test void checkpointWritesLeaveIndexDriftToInspection() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            f.domain.verifyBusinessReady(f.scope);
            var states = f.domain.pipelineStates(prepared.scope(), prepared.fence(), ACTIVE);
            var checkpoint = states.read("pipeline").orElseThrow();
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).createIndex(new Document("touchMillis", 1),
                    new IndexOptions().name("unexpected_ttl").expireAfter(10L, java.util.concurrent.TimeUnit.SECONDS));
            SystemCollections.SRS_CONSUMERS.on(f.database).dropIndex(SystemCollections.SRS_CONSUMERS.indexes().getFirst().indexName());
            assertThat(states.read("pipeline")).contains(checkpoint);
            assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
            assertThat(states.compareAndSwap("pipeline", checkpoint.epoch(), "RUNNING", java.time.Instant.now()))
                    .isInstanceOf(io.tapstate.core.lifecycle.CasOutcome.Applied.class);
            code(() -> f.domain.verifyBusinessReady(f.scope), IoError.DOCUMENT_UNREADABLE);
            assertThat(states.read("pipeline").orElseThrow().epoch()).isEqualTo(checkpoint.epoch() + 1);
            assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
        });
    }

    @Test void coherentRetentionUsesOneNativeTransactionAndKeepsItsCallerGuard() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope, ACTIVE);
            var active = new AtomicBoolean(true);
            var consumers = stores.consumers().guardedBy(() -> {
                if (!active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            });
            var fallback = (SrsChainStore) java.lang.reflect.Proxy.newProxyInstance(SrsChainStore.class.getClassLoader(),
                    new Class<?>[]{SrsChainStore.class}, (proxy, method, arguments) -> { throw new AssertionError("native retention must not reopen its chain"); });
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                var read = consumers.retentionSnapshot(CHAIN, fallback);
                assertThat(read.chain().miningChainId()).isEqualTo(CHAIN);
                assertThat(read.topology().scope()).isEqualTo(f.scope);
                assertThat(commands.stream().filter(("find:" + SystemCollections.SRS_CHAINS.collectionName())::equals)).hasSize(1);
                assertThat(commands.stream().filter(value -> value.startsWith("commitTransaction:"))).hasSize(1);
                int before = commands.size();
                active.set(false);
                code(() -> consumers.retentionSnapshot(CHAIN, fallback), IoError.WORKLOAD_CLAIM_FENCED);
                assertThat(commands).hasSize(before);
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    @Test void retentionFloorsUseOneSnapshotWithoutCatalogQueries() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            var first = new SrsConsumerContext(f.consumer(), 1);
            var second = new SrsConsumerContext(new SrsConsumerKey(CHAIN, "pipeline", "second"), 1);
            stores.consumers().attach(first, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            stores.consumers().attach(second, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            assertThat(stores.consumers().startReadingAfter(first, 1, 0, "orders", 12, prepared.fence())).isTrue();
            assertThat(stores.consumers().startReadingAfter(second, 1, 0, "orders", 4, prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceReadSequence(first, 1, "orders", 99, prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceReadSequence(second, 1, "orders", 100, prepared.fence())).isTrue();
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(stores.consumers().retentionFloors(CHAIN, stores.chains())).hasValue(Map.of("orders", 4L));
                assertThat(commands.stream().filter(value -> value.startsWith("commitTransaction:")))
                        .as("topology and every confirmed floor share the original native snapshot").hasSize(1);
                assertThat(commands).noneMatch(value -> value.startsWith("listCollections:") || value.startsWith("listIndexes:"));
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    @Test void coherentRetentionKeepsItsMissingRootDiagnosis() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope, ACTIVE);
            var root = SystemCollections.SRS_CHAINS.on(f.database).find(new Document("_id", CHAIN)).first();
            assertThat(root).isNotNull();
            SystemCollections.SRS_CHAINS.on(f.database).deleteOne(new Document("_id", CHAIN));
            code(() -> stores.consumers().retentionSnapshot(CHAIN, stores.chains()), IoError.SRS_CHECKPOINT_UNPROVEN);
            SystemCollections.SRS_CHAINS.on(f.database).insertOne(root);
            SystemCollections.SRS_CONSUMERS.on(f.database).dropIndex(SystemCollections.SRS_CONSUMERS.indexes().getFirst().indexName());
            var original = stores.consumers().attached(CHAIN);
            assertThat(stores.consumers().retentionSnapshot(CHAIN, stores.chains()).topology()).isEqualTo(original);
        });
    }

    @Test void admittedObservationChecksAuthorityInOneTransactionWithoutCatalog() {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            var commands = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((command, collection) -> commands.add(command + ":" + collection));
            try {
                assertThat(f.domain.observationCursor(f.scope, context, ACTIVE)).isPresent();
                assertThat(commands.stream().filter(value -> value.startsWith("commitTransaction:")))
                        .as("admission and cursor proof belong to one snapshot").hasSize(1);
                assertThat(commands).noneMatch(value -> value.startsWith("listCollections:") || value.startsWith("listIndexes:"));
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
        });
    }

    @ParameterizedTest @ValueSource(strings = {"admission", "retired", "guard"})
    void combinedObservationKeepsFreshAdmissionAndCallerChecks(String damage) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            var context = new SrsConsumerContext(f.consumer(), 1);
            stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            var active = new AtomicBoolean(true);
            Runnable guard = () -> { if (!active.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); };
            assertThat(f.domain.observationCursor(f.scope, context, guard)).isPresent();
            IoError expected = switch (damage) {
                case "admission" -> {
                    SystemCollections.CACHE_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                            new Document("$unset", new Document("claimAdmissionFence", "")));
                    yield IoError.DOCUMENT_UNREADABLE;
                }
                case "retired" -> {
                    SystemCollections.CACHE_IDENTITY.on(f.database).updateOne(new Document("_id", "cluster"),
                            new Document("$set", new Document("businessPhase", "RETIRED")));
                    yield IoError.CACHE_BUSINESS_FENCED;
                }

                default -> { active.set(false); yield IoError.WORKLOAD_CLAIM_FENCED; }
            };
            code(() -> f.domain.observationCursor(f.scope, context, guard), expected);
        });
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void combinedRetentionRefusesMissingCursorOrPinnedModel(boolean missingModel) {
        withFixture(f -> {
            var prepared = f.pipeline();
            var stores = f.domain.srs(f.scope, ACTIVE);
            stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
            assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
            assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
            stores.models().publish(f.model(), f.capture);
            var context = new SrsConsumerContext(f.consumer(), 1);
            var member = stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
            assertThat(stores.consumers().pinSnapshot(context, member.revision(), 0,
                    new SrsSnapshotPin(1, "seam", Map.of("orders", f.model().key())), prepared.fence())).isTrue();
            assertThat(stores.consumers().retentionFloors(CHAIN, stores.chains())).hasValue(Map.of("orders", -1L));
            if (missingModel) SystemCollections.SRS_MODELS.on(f.database).deleteMany(new Document());
            else SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(f.database).deleteMany(new Document());
            var before = f.snapshot();
            assertThatThrownBy(() -> stores.consumers().retentionFloors(CHAIN, stores.chains()))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @ParameterizedTest @ValueSource(booleans = {true, false})
    void scopedSrsKeepsModelAndLogWritesWithoutCatalogQueries(boolean runtime) {
        withFixture(f -> {
            var prepared = f.pipeline();
            f.domain.verifyBusinessReady(f.scope);
            var index = SystemCollections.SRS_MODELS.indexes().getFirst();
            SystemCollections.SRS_MODELS.on(f.database).dropIndex(index.indexName());
            try (var diagnostics = MongoHttpDiagnosticsScope.open()) {
                var stores = runtime ? f.domain.runtimeSrs(f.scope, ACTIVE) : f.domain.srs(f.scope, ACTIVE);
                var model = f.model();
                stores.chains().requestTables(CHAIN, Set.of("orders"), f.capture);
                assertThat(stores.chains().openEpoch(CHAIN, 0, f.capture)).hasValue(1);
                assertThat(stores.models().publish(model, f.capture)).isEqualTo(model);
                assertThat(stores.chains().publishServingTables(CHAIN, 1, Set.of("orders"), f.capture)).isTrue();
                var event = new SrsLogRecord("token", Op.INSERT, 1, null, Map.of("id", 1), 0, f.capture, 1);
                stores.log().store(RING, 0, event);
                assertThat(stores.log().load(RING, 0)).contains(event);
                var context = new SrsConsumerContext(f.consumer(), 1);
                var member = stores.consumers().attach(context, 0, Set.of("orders"), prepared.fence()).orElseThrow();
                assertThat(stores.consumers().pinSnapshot(context, member.revision(), 0,
                        new SrsSnapshotPin(1, "seam", Map.of("orders", model.key())), prepared.fence())).isTrue();
                var snapshot = diagnostics.snapshot();
                assertThat(snapshot).containsEntry("complete", true);
                assertThat((List<?>) snapshot.get("mongo_groups")).noneSatisfy(group ->
                        assertThat(((Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
            }
            assertThat(f.domain.inspectStructure(f.auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(difference -> {
                        assertThat(difference.index()).isEqualTo(index.indexName());
                        assertThat(difference.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                    });
        });
    }

    @Test void actualModelPublicationAndLogReadsSurviveReopeningOnlyTheCacheOwner() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); var model = f.model();
            stores.chains().prepare(CHAIN,"retention",f.capture); stores.chains().requestTables(CHAIN,Set.of("orders"),f.capture);
            assertThat(stores.chains().openEpoch(CHAIN,0,f.capture)).hasValue(1);
            assertThat(stores.models().publish(model,f.capture)).isEqualTo(model);
            assertThat(stores.chains().publishServingTables(CHAIN,1,Set.of("orders"),f.capture)).isTrue();
            var event = new SrsLogRecord("token",Op.INSERT,1,null,Map.of("id",1),0,f.capture,1);
            stores.log().store(RING,0,event); assertThat(stores.log().load(RING,0)).contains(event);
            assertThat(stores.consumers().find(f.consumer())).isEmpty();
            try (var reopened = MongoCacheDomain.connect(f.endpoint,Duration.ofSeconds(5),"srs-reopen")) {
                var views = reopened.srs(f.scope,ACTIVE);
                assertThat(views.models().require(model.key())).isEqualTo(model);
                assertThat(views.log().load(RING,0)).contains(event); assertThat(views.chains().load(CHAIN).orElseThrow().epoch()).isEqualTo(1);
            }
            assertThat(f.configDatabase.listCollectionNames().into(new ArrayList<>())).doesNotContainAnyElementsOf(TABLES.stream().map(SystemCollections::collectionName).toList());
            code(() -> stores.log().store(RING,1,new SrsLogRecord("wrong-model",Op.INSERT,2,null,Map.of("id",2),1,f.capture,1)),IoError.SRS_EVENT_MODEL_UNAVAILABLE);
            assertThat(stores.log().load(RING,1)).isEmpty();
        });
    }

    @Test void aConsumerCannotInventAStateGenerationDifferentFromItsNativelyPreparedPipeline() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            var wrong = new SrsConsumerContext(f.consumer(),2); var before = f.snapshot();
            assertThatThrownBy(() -> stores.consumers().attach(wrong,0,Set.of("orders"),prepared.fence())).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aRetainedConsumerCannotBorrowANewClaimAfterTheCurrentPipelineScopeChanged() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            var old = new SrsConsumerContext(f.consumer(),1); var held = stores.consumers().attach(old,0,Set.of("orders"),prepared.fence()).orElseThrow();
            var nextScope = new PipelineIntentScope(f.scope.clusterId(),f.scope.bindingVersion(),f.scope.cacheIncarnation(),"pipeline",2);
            // Simulate an already published CACHE generation replacement; this is not a recovery-entrypoint test.
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database).updateOne(new Document("_id","pipeline"),
                    new Document("$set",new Document("scope",MongoPipelinePreparationFacts.scope(nextScope))));
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database).updateOne(new Document("_id",MongoWorkloadClaimStore.id(prepared.fence().key())),
                    new Document("$set",new Document("pipelineScope",MongoPipelinePreparationFacts.scope(nextScope))));
            var claims = f.domain.workloadClaims(f.scope); var current = claims.acquirePipeline(nextScope,f.node.owner(),1,Duration.ofMinutes(2)).claim();
            var advanced = claims.advanceExecution(current,1,Set.of(f.node.owner().nodeId())).orElseThrow();
            var next = WorkloadClaimFence.from(advanced); assertThat(next.executionGeneration()).isGreaterThan(prepared.fence().executionGeneration());
            assertThat(f.domain.pipelineStates(nextScope).read("pipeline")).isPresent(); var before = f.snapshot();
            assertThatThrownBy(() -> stores.consumers().attach(old,held.revision(),Set.of("orders"),next)).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aNewExecutionOfTheSamePreparedScopeCanReassertItsConsumerWithoutResettingProgress() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            var context = new SrsConsumerContext(f.consumer(),1);
            var first = stores.consumers().attach(context,0,Set.of("orders"),prepared.fence()).orElseThrow();
            assertThat(stores.consumers().beginWriterRun(context,first.revision(),"old-run",Map.of("orders",List.of("writer")),prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceWriter(context,first.revision(),"old-run","orders","writer",
                    new WriterProgress(new io.tapstate.core.event.SourceOrder(1,4),new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1,4),"saved")),prepared.fence())).isTrue();
            assertThat(stores.consumers().advanceReadSequence(context,first.revision(),"orders",7,prepared.fence())).isTrue();
            var before = stores.consumers().progress(context).orElseThrow();
            var claims = f.domain.workloadClaims(f.scope); var retained = claims.acquirePipeline(prepared.scope(),f.node.owner(),1,Duration.ofMinutes(2)).claim();
            var current = WorkloadClaimFence.from(claims.advanceExecution(retained,1,Set.of(f.node.owner().nodeId())).orElseThrow());
            var next = stores.consumers().attach(context,first.revision(),Set.of("orders"),current).orElseThrow();
            assertThat(next.commandFence()).isEqualTo(current); assertThat(next.revision()).isEqualTo(first.revision()+1);
            var progress = stores.consumers().progress(context).orElseThrow();
            assertThat(progress.revision()).isEqualTo(before.revision()); assertThat(progress.cursor()).isEqualTo(before.cursor());
            assertThat(progress.writerRun()).isEqualTo(before.writerRun());
            assertThat(stores.consumers().advanceWriter(context,first.revision(),"old-run","orders","writer",
                    new WriterProgress(new io.tapstate.core.event.SourceOrder(1,9),null),current)).isFalse();
            assertThat(stores.consumers().beginWriterRun(context,next.revision(),"new-run",Map.of("orders",List.of("writer")),current)).isTrue();
            assertThat(stores.consumers().progress(context).orElseThrow().cursor()).isEqualTo(before.cursor());
        });
    }

    @Test void everyConsumerMutationWritesTheOriginalCurrentCheckpointFenceExactlyOnce() {
        withFixture(f -> {
            var prepared = f.pipeline(); var stores = f.domain.srs(f.scope,ACTIVE); stores.chains().prepare(CHAIN,"retention",f.capture);
            assertThat(stores.chains().openEpoch(CHAIN,0,f.capture)).hasValue(1); stores.models().publish(f.model(),f.capture);
            var context = new SrsConsumerContext(f.consumer(),1);
            long before = checkpointFence(f);
            var member = stores.consumers().attach(context,0,Set.of("orders"),prepared.fence()).orElseThrow();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            var pin = new SrsSnapshotPin(1,"seam",Map.of("orders",f.model().key()));
            assertThat(stores.consumers().pinSnapshot(context,member.revision(),0,pin,prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().beginWriterRun(context,member.revision(),"run",Map.of("orders",List.of("writer")),prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().advanceWriter(context,member.revision(),"run","orders","writer",
                    new WriterProgress(io.tapstate.core.event.SourceOrder.snapshotRow(1),null),prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().startReadingAfter(context,member.revision(),stores.consumers().progress(context).orElseThrow().revision(),"orders",-1,prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().advanceReadSequence(context,member.revision(),"orders",0,prepared.fence())).isTrue();
            assertThat(checkpointFence(f)).isEqualTo(before+1); before = checkpointFence(f);
            assertThat(stores.consumers().detach(context,member.revision(),prepared.fence())).isPresent();
            assertThat(checkpointFence(f)).isEqualTo(before+1);
        });
    }
    private static long checkpointFence(Fixture f) {
        return SystemCollections.CACHE_PIPELINE_STATE.on(f.database).find(new Document("_id","pipeline")).first().getLong("runtimeWriteFence");
    }

    @Test void allCapturedFacetsAndFurtherFactoriesRefuseAClosedOwner() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); f.domain.close();
            refuseReads(f,stores,IoError.CACHE_BUSINESS_FENCED);
            code(() -> f.domain.srs(f.scope,ACTIVE),IoError.CACHE_BUSINESS_FENCED);
        });
    }

    @Test void callerLossIsRetainedAcrossEveryFacetAndAdditionalGuard() {
        withFixture(f -> {
            var alive = new AtomicBoolean(true);
            var stores = f.domain.srs(f.scope,() -> { if (!alive.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); });
            var models = stores.models().guardedBy(ACTIVE); var before = f.snapshot(); alive.set(false);
            refuseReads(f,stores,IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> models.load(f.model().key()),IoError.WORKLOAD_CLAIM_FENCED);
            code(() -> stores.chains().prepare(CHAIN,"retention",f.capture),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void retirementFencesRetainedViewsWithoutRetiringAuthentication() {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); f.domain.retireBusiness(f.scope,"retire",ACTIVE);
            refuseReads(f,stores,IoError.CACHE_BUSINESS_FENCED);
            code(() -> f.domain.srs(f.scope,ACTIVE),IoError.CACHE_BUSINESS_FENCED);
            assertThat(f.domain.loadAuthScope(f.auth)).isEqualTo(f.auth);
        });
    }

    @ParameterizedTest @ValueSource(strings={"srs_chains","srs_models","srs_model_contexts","srs_events","srs_log_bounds","srs_consumers","srs_consumer_offsets","workload_claims"})
    void ordinaryViewsOpenWhileInspectionReportsMissingSrsCollections(String table) {
        withFixture(f -> {
            f.database.getCollection(table).drop();
            var before = f.snapshot();
            assertThat(f.domain.srs(f.scope, ACTIVE)).isNotNull();
            assertThat(f.domain.inspectStructure(f.auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.collection()).isEqualTo(table);
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.COLLECTION_MISSING);
                    });
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @ParameterizedTest @ValueSource(strings={"missing","hidden","ttl","keys"})
    void changedIndexesAreReportedWithoutBlockingOrdinarySrsReads(String fault) {
        withFixture(f -> {
            var stores = f.domain.srs(f.scope,ACTIVE); var table = SystemCollections.SRS_MODELS.on(f.database);
            var declared = SystemCollections.SRS_MODELS.indexes().getFirst(); table.dropIndex(declared.indexName());
            var keys = new Document(); for (String key : declared.keys()) keys.put(key,1);
            if (fault.equals("keys")) keys = new Document("wrong",1);
            if (!fault.equals("missing")) {
                var options = new IndexOptions().name(declared.indexName()).unique(declared.unique());
                if (fault.equals("hidden")) options.hidden(true);
                if (fault.equals("ttl")) { keys = new Document("expiresAt",1); options.expireAfter(60L,java.util.concurrent.TimeUnit.SECONDS); }
                table.createIndex(keys,options);
            }
            var before = table.listIndexes().into(new ArrayList<>());
            assertThat(stores.chains().load(CHAIN)).isPresent();
            assertThat(f.domain.srs(f.scope, ACTIVE)).isNotNull();
            assertThat(f.domain.inspectStructure(f.auth, new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> assertThat(issue.index()).isEqualTo(declared.indexName()));
            assertThat(table.listIndexes().into(new ArrayList<>())).isEqualTo(before);
        });
    }

    private static void refuseReads(Fixture f,SrsStores stores,IoError expected) {
        code(() -> stores.chains().load(CHAIN),expected); code(() -> stores.models().load(f.model().key()),expected);
        code(() -> stores.log().bounds(RING),expected); code(() -> stores.consumers().find(f.consumer()),expected);
    }
    private static void code(org.assertj.core.api.ThrowableAssert.ThrowingCallable action,IoError expected) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class,failure -> assertThat(failure.code()).isEqualTo(expected));
    }
    private static void withFixture(java.util.function.Consumer<Fixture> action) {
        String suffix = UUID.randomUUID().toString().replace("-","");
        try (var observer = MongoClients.create(MONGO.getReplicaSetUrl())) {
            var database = observer.getDatabase("srs_cache_"+suffix); var configDatabase = observer.getDatabase("srs_config_"+suffix);
            var endpoint = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,MONGO.getReplicaSetUrl(),database.getName(),null);
            var settings = new MongoConnectionSettings(MONGO.getReplicaSetUrl(configDatabase.getName()),null,Duration.ofSeconds(5));
            try (var configuration = MongoConfigurationBootstrap.prepare(settings,"cluster","installation","setup",1);
                 var domain = MongoCacheDomain.connect(endpoint,Duration.ofSeconds(5),"srs-facets")) {
                var source = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP),null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                var committed = configuration.bindings().commitWithFirstCache(new StorageSetupScope("cluster","installation","setup",1),StorageBinding.Mode.OP,endpoint,source);
                domain.prepareFirstAuth(committed.firstCreation().orElseThrow()); var scope = domain.prepareInitialBusiness(committed.preparation(),ACTIVE);
                var claims = domain.workloadClaims(scope); var owner = new WorkloadOwner("node","boot");
                var node = claims.acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),owner,1,Duration.ofMinutes(2)).claim();
                var initial=CaptureHistoryFixture.expired(database,scope,"capture",CHAIN,owner,1,Duration.ofMinutes(2));
                CaptureHistoryFixture.shared(database,scope,initial,CHAIN,"retention");
                var capture = claims.acquire(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,"capture"),owner,1,Duration.ofMinutes(2)).claim();
                action.accept(new Fixture(configuration,domain,database,configDatabase,endpoint,scope,committed.preparation().authScope(),WorkloadClaimFence.from(capture),WorkloadClaimFence.from(node)));
            } finally { database.drop(); configDatabase.drop(); }
        }
    }
    private record PreparedPipeline(PipelineIntentScope scope,WorkloadClaimFence fence) {}
    private record Fixture(MongoConfigurationDomain configuration,MongoCacheDomain domain,MongoDatabase database,MongoDatabase configDatabase,
            StorageBinding.Connection endpoint,CacheBusinessScope scope,CacheAuthScope auth,WorkloadClaimFence capture,WorkloadClaimFence node) {
        PreparedPipeline pipeline() {
            var pipeline = new io.tapstate.core.model.PipelineResource("pipeline",null,List.of(),null,null,null,null,null);
            configuration.artifacts().create(pipeline);
            var physical = new PipelineIntentScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation(),pipeline.id(),1);
            configuration.intents().compareAndSet(physical,0,new io.tapstate.core.lifecycle.DesiredState(pipeline.id(),io.tapstate.core.lifecycle.PipelineState.RUNNING,
                    io.tapstate.core.model.canonical.CanonicalHash.of(pipeline),false));
            var grant = ((FirstPipelineCreationResult.Issued)configuration.preparations().issueFirstCreate(physical,node)).creation();
            var preparations = domain.pipelinePreparations(scope,ACTIVE); var reservation = preparations.reserveFirst(grant,Duration.ofMinutes(2));
            var receipt = preparations.seed(reservation,configuration.preparations(),java.time.Instant.parse("2026-10-19T00:00:00Z"));
            configuration.preparations().complete(receipt);
            var claims = domain.workloadClaims(scope); var retained = claims.acquirePipeline(physical,node.owner(),1,Duration.ofMinutes(2)).claim();
            var running = claims.advanceExecution(retained,1,Set.of(node.owner().nodeId())).orElseThrow();
            return new PreparedPipeline(physical,WorkloadClaimFence.from(running));
        }
        SrsModel model() { return new SrsModel(new SrsModelKey(CHAIN,"orders",scope.cacheIncarnation(),1,0),RING,
                new SourceTable("orders",List.of(new SourceField("id","integer")),List.of("id"),List.of()),0); }
        SrsConsumerKey consumer() { return new SrsConsumerKey(CHAIN,"pipeline","source"); }
        Map<String,List<Document>> snapshot() {
            var rows = new TreeMap<String,List<Document>>();
            for (String table : database.listCollectionNames()) rows.put(table,database.getCollection(table).find().sort(new Document("_id",1)).into(new ArrayList<>()));
            return rows;
        }
    }
}
