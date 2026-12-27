package io.tapstate.adapters.mongostore;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.connection.ClusterDescription;
import com.mongodb.connection.ClusterType;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import com.mongodb.event.CommandFailedEvent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.DeadlineWorkloadClaimStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import io.tapstate.testsupport.RequiresDocker;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/** Explicit business and checkpoint fixtures witness load/write views, not controlled preparation. */
@RequiresDocker
class MongoCachePipelineStoresIT {
    @Container private static final MongoDBContainer MONGO = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster-a", 1, "incarnation-a", "orders", 1);
    private static final CacheBusinessScope BUSINESS = new CacheBusinessScope(SCOPE.clusterId(), 1, SCOPE.cacheIncarnation());
    private static final WorkloadClaimKey KEY = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, SCOPE.pipelineId());
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-a", "boot-a");
    private static final Runnable ACTIVE = () -> {};
    private static final Instant AT = Instant.parse("2026-10-18T00:00:00Z");

    @Test void sharedStartupOrderReadsFreshLeaseAndCounterInOneCommand() {
        withFixture(f -> {
            try (var session = f.admin().startSession()) {
                SystemCollections.CACHE_SNAPSHOT_ORDERS.prepareCollectionOn(f.database(), session);
                MongoSnapshotStateStore.seedInitial(session, f.database(), SCOPE);
            }
            var commands = new ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var observed = client(listener)) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                commands.clear();
                var store = new MongoSnapshotStateStore(new MongoCachePipelineAccess(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, f.fence(), ACTIVE));
                assertThat(store.startupOrder()).isZero();
                assertThat(commands).containsExactly("aggregate");

                var state = SystemCollections.CACHE_PIPELINE_STATE.on(f.database());
                var stateId = new Document("_id", "orders");
                assertThat(state.updateOne(stateId, new Document("$set",
                        new Document("padding", "x".repeat(64 * 1024)))).getModifiedCount()).isOne();
                commands.clear();
                assertThat(store.startupOrder()).isZero();
                assertThat(commands).startsWith("aggregate").contains("find").endsWith("commitTransaction");
                assertThat(state.updateOne(stateId, new Document("$unset",
                        new Document("padding", ""))).getModifiedCount()).isOne();

                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("leaseUntil", new java.util.Date(0))));
                assertCode(store::startupOrder, IoError.WORKLOAD_CLAIM_FENCED);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("leaseUntil", new java.util.Date(System.currentTimeMillis() + 30000))
                                .append("ownerBootId", "other-boot")));
                assertCode(store::startupOrder, IoError.WORKLOAD_CLAIM_FENCED);
            }
        });
    }

    @Test void sharedStartupOrderRequiresTheOriginalLiveNodeForANodeBackedPipeline() {
        withFixture(f -> {
            try (var session = f.admin().startSession()) {
                SystemCollections.CACHE_SNAPSHOT_ORDERS.prepareCollectionOn(f.database(), session);
                MongoSnapshotStateStore.seedInitial(session, f.database(), SCOPE);
            }
            var owner = new WorkloadOwner(SCOPE.clusterId(), "node-backed-boot");
            var key = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, owner.nodeId());
            var node = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()))
                    .acquire(key, owner, 1, Duration.ofSeconds(30)).claim();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                    new Document("$set", new Document("ownerNodeId", owner.nodeId()).append("ownerBootId", owner.bootId())
                            .append("leaseUntil", new java.util.Date(-1)).append(MongoWorkloadClaimStore.NODE_LEASE_GENERATION, node.claimGeneration())));
            var original = new WorkloadClaimFence(KEY, owner, f.fence().claimGeneration(),
                    f.fence().executionGeneration(), f.fence().topologyRevision());
            var store = new MongoSnapshotStateStore(new MongoCachePipelineAccess(f.admin(), f.database(), SCOPE, original, ACTIVE));
            assertThat(store.startupOrder()).isZero();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(key)),
                    new Document("$set", new Document("leaseUntil", new java.util.Date(0))));
            assertCode(store::startupOrder, IoError.WORKLOAD_CLAIM_FENCED);
        });
    }

    @Test void preparedMetadataReadsKeepTheSameSnapshotAndWriteFences() {
        withFixture(f -> {
            var commands = new java.util.ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var observed = client(listener)) {
                var database = observed.getDatabase(f.database().getName());
                database.runCommand(new Document("ping", 1));
                var access = new MongoCachePipelineAccess(observed, database, SCOPE, f.fence(), ACTIVE);
                var store = new MongoCacheDerivedSchemaStore(access);
                commands.clear();
                assertThat(store.latestMany(SCOPE.pipelineId(), java.util.Set.of("source.orders"))).isEmpty();
                var read = java.util.List.copyOf(commands);
                commands.clear();
                store.record(SCOPE.pipelineId(), "source.orders", java.util.Map.of("id", "bigint"), "sql", "input", "source");
                var write = java.util.List.copyOf(commands);
                System.out.println("PREPARED_METADATA read=" + read + " write=" + write);
                assertThat(read).containsExactly("aggregate", "find", "commitTransaction");
                assertThat(write).containsExactly("aggregate", "update", "update", "find", "update", "commitTransaction");
                SystemCollections.CACHE_IDENTITY.on(database).updateOne(new Document("_id", "cluster"),
                        new Document("$set", new Document("businessPhase", "RETIRED")));
                assertCode(() -> store.latestMany(SCOPE.pipelineId(), java.util.Set.of("source.orders")),
                        IoError.CACHE_BUSINESS_FENCED);
            }
        });
    }

    @Test void startCheckpointReadsAdmissionStateAndClaimTogether() {
        withFixture(f -> {
            var expected = f.domain().pipelineStates(SCOPE).read(SCOPE.pipelineId()).orElseThrow();
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getDatabaseName().equals(f.database().getName()) || event.getCommandName().equals("commitTransaction"))
                        commands.add(event.getCommandName());
                }
            };
            try (var observed = client(listener)) {
                var access = new MongoCachePipelineAccess(observed, observed.getDatabase(f.database().getName()), SCOPE, null, ACTIVE);
                assertThat(access.startCheckpoint()).isEqualTo(expected);
                assertThat(commands).containsExactly("aggregate", "commitTransaction");
            }
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).deleteOne(new Document("_id", SCOPE.pipelineId()));
            assertCode(() -> f.domain().startCheckpoint(SCOPE, ACTIVE), IoError.DOCUMENT_UNREADABLE);
        });
    }

    @Test void startCheckpointRequiresItsPreparedClaimAndOriginalCache() {
        withFixture(f -> {
            var wrong = new PipelineIntentScope(SCOPE.clusterId(), SCOPE.bindingVersion(), "other-incarnation", SCOPE.pipelineId(), SCOPE.stateGeneration());
            assertCode(() -> f.domain().startCheckpoint(wrong, ACTIVE), IoError.CACHE_BUSINESS_FENCED);
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).deleteOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)));
            assertCode(() -> f.domain().startCheckpoint(SCOPE, ACTIVE), IoError.PIPELINE_STATE_REBUILD_REQUIRED);
        });
    }

    @Test void terminalRefreshUsesOneCoherentCheckpointAndProjectionRead() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var original = new Observation("orders", PipelineState.FAILED, Map.of("recordCount", 8L), Map.of(),
                    Map.of("orders", "position"), new io.tapstate.core.lifecycle.ObservationFailure("test.failure", Map.of()),
                    AT, List.of());
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(original, 1);
            var commands = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent e) {
                    if (e.getDatabaseName().equals(f.database().getName()) || e.getCommandName().equals("commitTransaction"))
                        commands.add(e.getCommandName());
                }
            };
            try (var observed = client(listener)) {
                var store = new MongoCachePipelineObservationStore(new MongoCachePipelineAccess(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, f.fence(), ACTIVE));
                var refreshed = store.refreshTerminal(original, 1, AT.plusSeconds(1)).orElseThrow();
                assertThat(refreshed.observedAt()).isEqualTo(AT.plusSeconds(1));
                assertThat(refreshed.metrics()).isEqualTo(original.metrics());
                assertThat(refreshed.positions()).isEqualTo(original.positions());
                assertThat(refreshed.failure()).isEqualTo(original.failure());
                assertThat(commands).hasSize(6).doesNotContain("listCollections", "listIndexes");
                assertThat(java.util.Collections.frequency(commands, "commitTransaction")).isEqualTo(1);
                assertThat(java.util.Collections.frequency(commands, "find")).isEqualTo(2);
                assertThat(store.read("orders")).contains(refreshed);
                assertThat(store.refreshTerminal(original, 1, AT.plusSeconds(2))).isEmpty();
                assertThat(states.compareAndSwap("orders", 1, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
                assertThat(store.refreshTerminal(refreshed, 1, AT.plusSeconds(2))).isEmpty();
                assertThat(store.read("orders")).isEmpty();
            }
        });
    }

    @Test void terminalRefreshDoesNotHideADelayedFailureFromThePreviousClaim() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var previous = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var claims = f.domain().workloadClaims(BUSINESS);
            var next = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                    1, Set.of("node-a")).orElseThrow());
            var replacement = f.domain().pipelineObservations(SCOPE, next, ACTIVE);
            var noReason = observation(PipelineState.FAILED);
            replacement.save(noReason, 1);
            var reason = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure("test.failure", Map.of()), AT, List.of());
            previous.save(reason, 1);
            assertThat(replacement.read("orders")).contains(reason);
            assertThat(replacement.refreshTerminal(noReason, 1, AT.plusSeconds(1))).isEmpty();
            assertThat(replacement.read("orders")).contains(reason);
        });
    }

    @Test void terminalRefreshNeverAdoptsAnotherClaimOrOverwritesANewerSample() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var original = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure("test.failure", Map.of()), AT, List.of());
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            observations.save(original, 1);
            var claims = f.domain().workloadClaims(BUSINESS);
            var next = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                    1, Set.of("node-a")).orElseThrow());
            assertThat(observations.refreshTerminal(original, 1, AT.plusSeconds(1))).isEmpty();
            var replacement = f.domain().pipelineObservations(SCOPE, next, ACTIVE);
            assertThat(replacement.refreshTerminal(original, 1, AT.plusSeconds(1))).isEmpty();
            replacement.save(original, 1);
            var entered = new CountDownLatch(1); var release = new CountDownLatch(1); var once = new AtomicBoolean();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent e) {
                    if (isUpdate(e, SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName()) && once.compareAndSet(false, true)) {
                        entered.countDown(); await(release);
                    }
                }
            };
            try (var observed = client(listener); var worker = Executors.newSingleThreadExecutor()) {
                var store = new MongoCachePipelineObservationStore(new MongoCachePipelineAccess(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, next, ACTIVE));
                var refresh = worker.submit(() -> store.refreshTerminal(original, 1, AT.plusSeconds(1)));
                try {
                    await(entered);
                    var newer = new Observation("orders", PipelineState.FAILED, Map.of("recordCount", 9L), Map.of(),
                            Map.of(), original.failure(), AT.plusSeconds(2), List.of());
                    replacement.save(newer, 1);
                    release.countDown();
                    assertThat(refresh.get(10, TimeUnit.SECONDS)).isEmpty();
                    assertThat(replacement.read("orders")).contains(newer);
                } finally { release.countDown(); }
            }
        });
    }

    @Test void initialLoadDisplayRoundTripsAndNewRunReplacesOnlyItsOwnCurrentFacts() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            var load = new io.tapstate.core.lifecycle.InitialLoad("execution:orders:2:at", AT, "snapshot_and_cdc", Map.of(
                    "orders", new io.tapstate.core.lifecycle.InitialLoad.Table(io.tapstate.core.lifecycle.InitialLoad.Stage.READING, 3L, null)));
            var first = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, AT, List.of(), load);
            observations.save(first, 1);
            assertThat(observations.read("orders")).contains(first);
            var next = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, AT.plusSeconds(1), List.of(),
                    new io.tapstate.core.lifecycle.InitialLoad("execution:orders:3:next", AT.plusSeconds(1), "snapshot_and_cdc", Map.of(
                            "orders", new io.tapstate.core.lifecycle.InitialLoad.Table(io.tapstate.core.lifecycle.InitialLoad.Stage.PENDING, null, null))));
            observations.save(next, 1);
            observations.save(first, 1);
            assertThat(collection.countDocuments()).isEqualTo(1);
            assertThat(observations.read("orders")).contains(next);
            collection.updateOne(new Document("_id", collection.find().first().get("_id")), new Document("$unset", new Document("initialLoad", "")));
            assertThat(observations.read("orders").orElseThrow().initialLoad()).isNull();
        });
    }

    @Test void existingObservationUpdatesDoNotCreateOrReplaceAnotherExecutionsProjection() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var observations = (MongoCachePipelineObservationStore) f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var first = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, AT, List.of());
            var later = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null, AT.plusSeconds(1), List.of());
            var table = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            assertThat(observations.updateExisting(first, 1)).isFalse();
            observations.save(first, 1);
            assertThat(observations.updateExisting(later, 1)).isTrue();
            assertThat(observations.updateExisting(first, 1)).isTrue();
            assertThat(observations.read("orders")).contains(later);
            assertThat(observations.updateExisting(later, 2)).isFalse();
            var other = new WorkloadClaimFence(f.fence().key(), f.fence().owner(), f.fence().claimGeneration(),
                    f.fence().executionGeneration() + 1, f.fence().topologyRevision());
            var replacement = (MongoCachePipelineObservationStore) f.domain().pipelineObservations(SCOPE, other, ACTIVE);
            assertThat(replacement.updateExisting(later, 1)).isFalse();
            assertThat(table.countDocuments()).isOne();
            table.drop();
            assertThat(observations.updateExisting(later, 1)).isFalse();
            assertThat(f.database().listCollectionNames().into(new ArrayList<>())).doesNotContain("pipeline_observation");
        });
    }

    @Test void aBulkObservationPreservesTheSuccessfulEntryAndReportsBothFailuresInOrder() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE)
                    .compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var accepted = observation(PipelineState.RUNNING);
            var rejected = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null,
                    AT.plusSeconds(1), List.of());
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            f.database().runCommand(new Document("collMod", collection.getNamespace().getCollectionName())
                    .append("validator", new Document("observedAt", new Document("$ne", Date.from(rejected.observedAt())))));
            var lostClaim = MongoCachePipelineAccess.fenced();

            var failures = f.domain().writeObservations(List.of(
                    new MongoCacheDomain.ObservationWrite(SCOPE, f.fence(), () -> { throw lostClaim; }, accepted, 1),
                    new MongoCacheDomain.ObservationWrite(SCOPE, f.fence(), ACTIVE, accepted, 1),
                    new MongoCacheDomain.ObservationWrite(SCOPE, f.fence(), ACTIVE, rejected, 1)));

            assertThat(failures).hasSize(3);
            assertThat(failures.get(0)).isSameAs(lostClaim);
            assertThat(failures.get(1)).isNull();
            assertThat(failures.get(2)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE));
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(accepted);
            assertThat(collection.countDocuments()).isOne();
        });
    }

    @Test void bulkObservationRetainsTheStorageDiagnosticWhenItsWriteFails() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE)
                    .compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var sample = observation(PipelineState.RUNNING);
            var entry = new MongoCacheDomain.ObservationWrite(SCOPE, f.fence(), ACTIVE, sample, 1);
            var admin = f.admin().getDatabase("admin");
            admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                    .append("data", new Document("failCommands", List.of("update")).append("errorCode", 2)));
            try {
                assertThatThrownBy(() -> f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(sample, 1))
                        .isInstanceOfSatisfying(TapstateException.class, failure ->
                                assertThat(failure.code().code()).isEqualTo("TS0480001"));
                assertThat(f.domain().writeObservations(List.of(entry)).getFirst())
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code().code()).isEqualTo("TS0480001");
                            assertThat(failure.args()).containsExactly(Map.entry("detail", "MongoCommandException code=2"));
                            assertThat(failure.getCause()).isNull();
                        });
            } finally {
                admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
        });
    }

    @Test void checkpointsAndProjectionsUseTheOriginalScopeAndLiveClaimInOneCacheDomain() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            assertThat(states.read("orders").orElseThrow().epoch()).isZero();
            assertThat(observations.read("orders")).isEmpty();
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var before = state(f.database());
            assertThat(states.compareAndSwap("orders", 0, "PAUSED", AT)).isEqualTo(new CasOutcome.Fenced(1));
            assertThat(state(f.database())).isEqualTo(before);
            var observation = observation(PipelineState.RUNNING);
            observations.save(observation, 1);
            assertThat(observations.read("orders")).contains(observation);
            assertThat(f.domain().pipelineStates(SCOPE).read("orders").orElseThrow().stateJson()).isEqualTo("RUNNING");
            assertThat(state(f.database())).isEqualTo(before);
            assertThat(identity(f.database()).getLong("claimAdmissionFence")).isEqualTo(1);
            f.domain().advanceAuthGeneration(new CacheAuthScope("cluster-a", 1, StorageBinding.Mode.OP, "incarnation-a", 1), 2, "reset-auth", ACTIVE);
            assertThat(states.compareAndSwap("orders", 1, "PAUSED", AT)).isInstanceOf(CasOutcome.Applied.class);
            observations.save(observation(PipelineState.PAUSED), 2);
            assertThat(observations.read("orders").orElseThrow().state()).isEqualTo(PipelineState.PAUSED);
        });
    }

    @Test void aStopReservationSurvivesTakeoverUntilItsExactCompletionIsRetired() {
        withFixture(f -> {
            var id = SCOPE.pipelineId();
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap(id, 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var reservationStore = (StateStore.StopReservations) states;
            var old = reservationStore.readStop(id);
            var permit = new io.tapstate.spi.store.StopReservation.StopPermit(5, 2, UUID.randomUUID());
            var subject = new io.tapstate.spi.store.StopReservation.Subject(123L, SCOPE, f.fence());
            var reservation = new io.tapstate.spi.store.StopReservation(permit, subject, 1L, false);
            assertThat(reservationStore.reserveStop(id, old, reservation)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(states.read(id).orElseThrow().stateJson()).isEqualTo("RUNNING");
            assertThat(states.compareAndSwap(id, 2, "STOPPED", AT)).isEqualTo(new CasOutcome.Fenced(2));

            var claims = f.domain().workloadClaims(BUSINESS);
            claims.release(claims.read(KEY).orElseThrow().claim());
            var owner = new WorkloadOwner("node-b", "boot-b");
            var next = WorkloadClaimFence.from(claims.acquirePipeline(SCOPE, owner, 1, Duration.ofSeconds(30)).claim());
            assertCode(() -> reservationStore.completeStop(id, permit, AT), IoError.WORKLOAD_CLAIM_FENCED);
            var takeover = (StateStore.StopReservations) f.domain().pipelineStates(SCOPE, next, ACTIVE);
            assertThat(takeover.readStop(id).reservation()).isEqualTo(reservation);
            var wrong = new io.tapstate.spi.store.StopReservation.StopPermit(5, 2, UUID.randomUUID());
            assertThat(takeover.completeStop(id, wrong, AT)).isEqualTo(new CasOutcome.Fenced(2));
            var settled = takeover.completeStop(id, permit, AT.plusSeconds(1));
            assertThat(settled).isInstanceOf(CasOutcome.Applied.class);
            assertThat(takeover.completeStop(id, permit, AT.plusSeconds(2))).isEqualTo(settled);
            assertThat(takeover.readStop(id).checkpoint().stateJson()).isEqualTo("STOPPED");
            var completed = takeover.readStop(id).reservation();
            assertThat(completed.completed()).isTrue();
            assertThat(takeover.retireStop(id, completed)).isTrue();
            assertThat(takeover.completeStop(id, permit, AT)).isEqualTo(new CasOutcome.Fenced(3));
        });
    }

    @Test void replacementRequiresTheExactCompletedStopReservation() {
        withFixture(f -> {
            var id = SCOPE.pipelineId();
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var stops = (StateStore.StopReservations) states;
            assertThat(states.compareAndSwap(id, 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var before = stops.readStop(id);
            var subject = new StopReservation.Subject(123L, SCOPE, f.fence());
            var permit = new StopReservation.StopPermit(5, 2, UUID.randomUUID());
            var reservation = new StopReservation(permit, subject, 1L, false);
            assertThat(stops.reserveStop(id, before, reservation)).isInstanceOf(CasOutcome.Applied.class);

            var competing = new StopReservation(new StopReservation.StopPermit(6, 2, UUID.randomUUID()), subject, 1L, false);
            assertThat(stops.reserveStop(id, before, competing)).isEqualTo(new CasOutcome.Fenced(2));
            assertThatThrownBy(() -> stops.startAfterStop(id, reservation, AT)).isInstanceOf(IllegalArgumentException.class);
            assertThat(stops.retireStop(id, competing)).isFalse();
            assertThat(stops.readStop(id).reservation()).isEqualTo(reservation);
            assertThat(stops.completeStop(id, permit, AT.plusSeconds(1))).isInstanceOf(CasOutcome.Applied.class);

            var completed = stops.readStop(id);
            var forged = new StopReservation(competing.permit(), subject, 1L, true);
            var attempt = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(2), null);
            assertThat(attempt.tracksStartup()).isTrue();
            var replacement = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE, attempt);
            var writer = (StateStore.StopReservations) replacement;
            assertThat(writer.startAfterStop(id, forged, AT)).isEqualTo(new CasOutcome.Fenced(3));
            assertThat(stops.readStop(id)).isEqualTo(completed);
            assertThat(writer.startAfterStop(id, completed.reservation(), AT.plusSeconds(2)))
                    .isInstanceOfSatisfying(CasOutcome.Applied.class, moved -> {
                        assertThat(moved.next().epoch()).isEqualTo(4);
                        assertThat(moved.next().stateJson()).isEqualTo("RUNNING");
                    });
            assertThat(stops.readStop(id).reservation()).isNull();
            assertThat(stops.completeStop(id, permit, AT)).isEqualTo(new CasOutcome.Fenced(4));

            var refusal = new ObservationFailure("test.refused", Map.of());
            assertThat(replacement.fail(id, 4, AT.plusSeconds(3), refusal)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, replacement.read(id).orElseThrow(), ACTIVE))
                    .contains(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, refusal.code(), "starting", null));
        });
    }

    @Test void aFailedCheckpointSuppliesItsCauseEvenWhenTheFirstObservationWriteFails() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var cause = new ObservationFailure("test.original", Map.of("pipeline", "orders"), Map.of("truncated", true));
            var admin = f.admin().getDatabase("admin");
            var command = new Document("failCommands", List.of("update")).append("errorCode", 2);
            var fail = new Document("configureFailPoint", "failCommand").append("mode", "alwaysOn")
                    .append("data", command);
            var stop = new Document("configureFailPoint", "failCommand").append("mode", "off");

            command.put("namespace", f.database().getName() + "." + SystemCollections.CACHE_PIPELINE_STATE.collectionName());
            admin.runCommand(fail);
            try {
                assertThatThrownBy(() -> states.fail("orders", 0, AT, cause)).isInstanceOf(TapstateException.class);
            } finally {
                admin.runCommand(stop);
            }
            assertThat(states.read("orders").orElseThrow().stateJson()).isEqualTo("NEW");
            assertThat(state(f.database())).doesNotContainKey(MongoTerminalFailure.FIELD);

            assertThat(states.fail("orders", 0, AT, cause)).isInstanceOf(CasOutcome.Applied.class);
            var codeFree = observation(PipelineState.FAILED);
            command.put("namespace", f.database().getName() + "." + SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName());
            admin.runCommand(fail);
            try {
                assertThatThrownBy(() -> observations.save(codeFree, 1)).isInstanceOf(TapstateException.class);
                var pending = observations.read("orders").orElseThrow();
                assertThat(pending.failure()).isEqualTo(cause);
                assertThat(pending.observedAt()).isNull();
                var pendingBatch = f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true);
                assertThat(pendingBatch.get("orders").observation()).contains(pending);
            } finally {
                admin.runCommand(stop);
            }

            observations.save(codeFree, 1);
            var combined = observations.read("orders").orElseThrow();
            assertThat(combined.failure()).isEqualTo(cause);
            assertThat(combined.observedAt()).isEqualTo(codeFree.observedAt());
            assertThat(combined.metrics()).isEqualTo(codeFree.metrics());
            var batch = f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true);
            assertThat(batch.get("orders").observation()).contains(combined);
        });
    }

    @Test void startupProofIsStableForOneAttemptAndCannotArriveAfterItsFailure() {
        withFixture(f -> {
            var attempt = io.tapstate.spi.store.PipelineRunAttempt.started(AT.minusSeconds(5), null);
            var claims = f.domain().workloadClaims(BUSINESS);
            var fence = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                    1, Set.of("node-a")).orElseThrow());
            var state = f.domain().pipelineStates(SCOPE, fence, ACTIVE, attempt);
            assertThat(state.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            f.domain().preparePipelineRunProgress(BUSINESS, ACTIVE);
            var progress = f.domain().pipelineRunProgress(SCOPE, fence, ACTIVE);
            var seed = io.tapstate.core.lifecycle.PipelineRunProgress.empty("test-start");
            var bind = MongoCachePipelineRunProgressStore.Execution.BIND;
            var bound = MongoCachePipelineRunProgressStore.Execution.REQUIRE_BOUND;
            assertThat(progress.update(4, seed, bind, x -> x)).isTrue();
            verifyProjectionOnly(f, progress, seed, attempt);
            var stage = io.tapstate.core.lifecycle.PipelineRunStage.ENGINE_RUNNING;
            // An ordinary projection update and a cold reader must preserve the first confirmation.
            assertThat(progress.update(4, seed, bound, x -> x.reach(
                    io.tapstate.core.lifecycle.PipelineRunStage.CDC_READY, AT.plusSeconds(1)))).isTrue();
            f.domain().retainPipelineObservations(Set.of());
            var failure = new ObservationFailure("test.failed", Map.of());
            var result = state.fail("orders", 1, AT.plusSeconds(2), failure);
            assertThat(result).isInstanceOf(CasOutcome.Applied.class);
            var committed = ((CasOutcome.Applied) result).next();
            var expected = new MongoCacheDomain.PipelineTerminalAnalytics(attempt, failure.code(), "running", AT);
            verifyTerminalSnapshots(f.domain(), state, committed, expected);
            var claimRows = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var filter = new Document("_id", MongoWorkloadClaimStore.id(KEY));
            var before = claimRows.find(filter).first();
            assertThat(progress.confirmStartup(4, seed, bound, x -> x, attempt, AT.plusSeconds(3)))
                    .isEqualTo(new MongoCachePipelineRunProgressStore.Update(true, null));
            var after = claimRows.find(filter).first();
            assertThat(progress.confirmStartup(4, seed, bound, x -> x.reach(stage, AT), attempt, AT.plusSeconds(3)))
                    .isEqualTo(new MongoCachePipelineRunProgressStore.Update(true, null));
            org.assertj.core.api.SoftAssertions.assertSoftly(soft -> {
                soft.assertThat(after).as("a refused no-op leaves the claim untouched").isEqualTo(before);
                soft.assertThat(progress.latest().orElseThrow().progress().milestones())
                        .contains(new io.tapstate.core.lifecycle.PipelineRunProgress.Milestone(stage, AT));
            });
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, state.read("orders").orElseThrow(), ACTIVE))
                    .contains(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, failure.code(), "running", AT));

            // A distinct display projection can still record a late milestone after failure.
            var late = io.tapstate.core.lifecycle.PipelineRunProgress.empty("late");
            assertThat(progress.update(5, late, bind, x -> x)).isTrue();
            assertThat(progress.confirmStartup(5, late, bound, x -> x.reach(stage, AT), attempt, AT.plusSeconds(3)))
                    .isEqualTo(new MongoCachePipelineRunProgressStore.Update(true, null));
            assertThat(progress.latest().orElseThrow().progress().milestones())
                    .contains(new io.tapstate.core.lifecycle.PipelineRunProgress.Milestone(stage, AT));
            verifyTerminalSnapshots(f.domain(), state, committed, expected);

            var retry = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(4), attempt);
            // An old observation must not be inherited by a later attempt.
            f.domain().observePipelineRunning(SCOPE, fence, attempt, AT);
            var next = f.domain().pipelineStates(SCOPE, fence, ACTIVE, retry);
            assertThat(next.fail("orders", 2, AT.plusSeconds(5), failure)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, next.read("orders").orElseThrow(), ACTIVE))
                    .contains(new MongoCacheDomain.PipelineTerminalAnalytics(retry, failure.code(), "starting", null));

            var fast = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(6), retry);
            var writer = f.domain().pipelineStates(SCOPE, fence, ACTIVE, fast);
            assertThat(writer.compareAndSwap("orders", 3, "RUNNING", AT.plusSeconds(6))).isInstanceOf(CasOutcome.Applied.class);
            f.domain().observePipelineRunning(SCOPE, fence, fast, AT.plusSeconds(7));
            f.domain().observePipelineRunning(SCOPE, fence, fast, AT.plusSeconds(8));
            // Failure wins the race against the progress writer. Reopen the state view as a new pass would.
            var failing = f.domain().pipelineStates(SCOPE, fence, ACTIVE, fast);
            assertThat(failing.fail("orders", 4, AT.plusSeconds(9), failure)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, failing.read("orders").orElseThrow(), ACTIVE))
                    .contains(new MongoCacheDomain.PipelineTerminalAnalytics(fast, failure.code(), "running", AT.plusSeconds(7)));
        });
        withFixture(f -> verifyAdmissionAcrossSubmission(f.domain(), f.domain().workloadClaims(BUSINESS), f.fence()));
        withFixture(f -> verifyUnconfirmedStartAcrossTransfer(f.domain(), f.domain().workloadClaims(BUSINESS), f.fence()));
    }

    private static void verifyProjectionOnly(Fixture f, MongoCachePipelineRunProgressStore progress,
            io.tapstate.core.lifecycle.PipelineRunProgress seed, io.tapstate.spi.store.PipelineRunAttempt attempt) {
        var bound = MongoCachePipelineRunProgressStore.Execution.REQUIRE_BOUND;
        var checkpoints = SystemCollections.CACHE_PIPELINE_STATE.on(f.database());
        var key = new Document("_id", "orders");
        var admitted = checkpoints.find(key).first();
        assertThat(admitted).isNotNull();
        var progressRows = SystemCollections.CACHE_PIPELINE_RUN_PROGRESS.on(f.database());
        var initial = progressRows.find().first();
        assertThat(initial).isNotNull();
        progress.confirmStartup(4, seed, bound, x -> x, attempt, AT);
        assertThat(progressRows.find().first()).as("no progress change means no analytics-only write").isEqualTo(initial);
        var stage = io.tapstate.core.lifecycle.PipelineRunStage.ENGINE_RUNNING;
        assertThat(progress.confirmStartup(4, seed, bound, x -> x.reach(stage, AT), attempt, AT))
                .isEqualTo(new MongoCachePipelineRunProgressStore.Update(true, AT));
        assertThat(progress.confirmStartup(4, seed, bound, x -> x, attempt, AT.plusSeconds(1)))
                .isEqualTo(new MongoCachePipelineRunProgressStore.Update(true, AT));
        assertThat(checkpoints.find(key).first()).as("startup reporting leaves the scheduling checkpoint untouched")
                .isEqualTo(admitted);
    }

    private static void verifyTerminalSnapshots(MongoCacheDomain domain, StateStore state, CheckpointDoc committed,
            MongoCacheDomain.PipelineTerminalAnalytics expected) {
        var view = (io.tapstate.spi.store.PipelineRunAttempt.TerminalSource) state;
        assertThat(view.terminalFor(committed)).isEqualTo(expected);
        var replay = domain.pipelineStates(SCOPE);
        var restored = ((StateStore.MetricReader) replay).readForMetrics("orders").orElseThrow().state();
        assertThat(restored).isEqualTo(committed).isNotSameAs(committed);
        assertThat(view.terminalFor(restored)).isNull();
        assertThat(((io.tapstate.spi.store.PipelineRunAttempt.TerminalSource) replay).terminalFor(restored)).isEqualTo(expected);
        assertThat(domain.pipelineTerminalAnalytics(SCOPE, state.read("orders").orElseThrow(), ACTIVE)).contains(expected);
    }

    private static void verifyAdmissionAcrossSubmission(MongoCacheDomain domain,
            io.tapstate.spi.store.WorkloadClaimStore claims, WorkloadClaimFence fence) {
        var failure = new ObservationFailure("test.failed", Map.of());
        var local = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(10), null);
        var owner = domain.pipelineStates(SCOPE, fence, ACTIVE, local);
        assertThat(owner.compareAndSwap("orders", 0, "RUNNING", AT.plusSeconds(10))).isInstanceOf(CasOutcome.Applied.class);
        // Submission advances execution after admission, before operator preparation can refuse the start.
        var advanced = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                1, Set.of("node-a")).orElseThrow());
        assertThat(advanced.executionGeneration()).isEqualTo(fence.executionGeneration() + 1);
        var submitted = domain.pipelineStates(SCOPE, advanced, ACTIVE, local);
        assertThat(submitted.fail("orders", 1, AT.plusSeconds(11), failure)).isInstanceOf(CasOutcome.Applied.class);
        assertThat(domain.pipelineTerminalAnalytics(SCOPE, submitted.read("orders").orElseThrow(), ACTIVE))
                .contains(new MongoCacheDomain.PipelineTerminalAnalytics(local, failure.code(), "starting", null));

        // The engine observation arrives after fail() starts, before the transaction records its terminal evidence.
        var retry = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(12), local);
        var writer = domain.pipelineStates(SCOPE, advanced, ACTIVE, retry);
        assertThat(writer.compareAndSwap("orders", 2, "RUNNING", AT.plusSeconds(12))).isInstanceOf(CasOutcome.Applied.class);
        var observed = AT.plusSeconds(13);
        var signal = new java.util.concurrent.atomic.AtomicBoolean();
        var failing = domain.pipelineStates(SCOPE, advanced, () -> {
            if (signal.compareAndSet(false, true)) domain.observePipelineRunning(SCOPE, advanced, retry, observed);
        }, retry);
        assertThat(failing.fail("orders", 3, AT.plusSeconds(14), failure)).isInstanceOf(CasOutcome.Applied.class);
        assertThat(domain.pipelineTerminalAnalytics(SCOPE, writer.read("orders").orElseThrow(), ACTIVE))
                .contains(new MongoCacheDomain.PipelineTerminalAnalytics(retry, failure.code(), "running", observed));
    }

    private static void verifyUnconfirmedStartAcrossTransfer(MongoCacheDomain domain,
            io.tapstate.spi.store.WorkloadClaimStore claims, WorkloadClaimFence fence) {
        var failure = new ObservationFailure("test.failed", Map.of());
        var local = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(10), null);
        var owner = domain.pipelineStates(SCOPE, fence, ACTIVE, local);
        assertThat(owner.compareAndSwap("orders", 0, "RUNNING", AT.plusSeconds(10))).isInstanceOf(CasOutcome.Applied.class);
        assertThat(owner.fail("orders", 1, AT.plusSeconds(11), failure)).isInstanceOf(CasOutcome.Applied.class);
        assertThat(domain.pipelineTerminalAnalytics(SCOPE, owner.read("orders").orElseThrow(), ACTIVE))
                .contains(new MongoCacheDomain.PipelineTerminalAnalytics(local, failure.code(), "starting", null));

        var moving = io.tapstate.spi.store.PipelineRunAttempt.started(AT.plusSeconds(12), local);
        var source = domain.pipelineStates(SCOPE, fence, ACTIVE, moving);
        assertThat(source.compareAndSwap("orders", 2, "RUNNING", AT.plusSeconds(12))).isInstanceOf(CasOutcome.Applied.class);
        domain.observePipelineRunning(SCOPE, fence, moving, AT.plusSeconds(13));
        assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
        var granted = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30));
        var successor = domain.pipelineStates(SCOPE, WorkloadClaimFence.from(granted.claim()), ACTIVE, moving);
        assertThat(successor.fail("orders", 3, AT.plusSeconds(14), failure)).isInstanceOf(CasOutcome.Applied.class);
        assertThat(domain.pipelineTerminalAnalytics(SCOPE, successor.read("orders").orElseThrow(), ACTIVE))
                .contains(new MongoCacheDomain.PipelineTerminalAnalytics(moving, failure.code(), "unknown", null));
    }

    @Test void aTerminalCauseSurvivesClaimTransferButNeverCrossesAnEpochOrExecution() {
        withFixture(f -> {
            var attempt = io.tapstate.spi.store.PipelineRunAttempt.started(AT.minusSeconds(5), null);
            var original = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE, attempt);
            var cause = new ObservationFailure("test.original", Map.of("pipeline", "orders"));
            var stale = new ObservationFailure("test.stale", Map.of());
            assertThat(original.fail("orders", 0, AT, cause)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(original.fail("orders", 0, AT, stale)).isEqualTo(new CasOutcome.Fenced(1));
            var failed = original.read("orders").orElseThrow();
            var observations = f.domain().pipelineObservations(SCOPE);
            assertThat(observations.read("orders").orElseThrow().failure()).isEqualTo(cause);
            var measured = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    cause, AT, List.of());
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(measured, 1);
            assertThat(observations.read("orders")).contains(measured);

            var claims = f.domain().workloadClaims(BUSINESS);
            assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
            var granted = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30));
            var next = WorkloadClaimFence.from(granted.claim());
            assertThat(next.executionGeneration()).isEqualTo(f.fence().executionGeneration());
            assertThat(observations.read("orders")).contains(measured);
            assertThat(f.domain().pipelineTerminalFailureCode(SCOPE, failed, ACTIVE)).contains(cause.code());
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, failed, ACTIVE))
                    .contains(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, cause.code(), "starting", null));
            assertCode(() -> original.fail("orders", 1, AT, stale), IoError.WORKLOAD_CLAIM_FENCED);

            // An older writer advances the checkpoint without clearing the new optional field.
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("_id", "orders"),
                    new Document("$inc", new Document("epoch", 2L).append("runtimeWriteFence", 2L)));
            assertThat(state(f.database())).containsKey(MongoTerminalFailure.FIELD);
            assertThat(observations.read("orders").orElseThrow().failure()).isNull();
            assertThat(f.domain().pipelineTerminalFailureCode(SCOPE, failed, ACTIVE)).isEmpty();
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, failed, ACTIVE)).isEmpty();
            assertThat(f.domain().pipelineTerminalFailureCode(SCOPE, original.read("orders").orElseThrow(), ACTIVE)).isEmpty();

            assertThat(f.domain().pipelineStates(SCOPE, next, ACTIVE, attempt).fail("orders", 3, AT, cause))
                    .isInstanceOf(CasOutcome.Applied.class);
            var current = original.read("orders").orElseThrow();
            assertThat(f.domain().pipelineTerminalFailureCode(SCOPE, current, ACTIVE)).contains(cause.code());
            var advanced = WorkloadClaimFence.from(claims.advanceExecution(granted.claim(), 1, Set.of("node-b")).orElseThrow());
            assertThat(observations.read("orders").orElseThrow().failure()).isNull();
            assertThat(f.domain().pipelineTerminalFailureCode(SCOPE, current, ACTIVE)).isEmpty();
            assertThat(f.domain().pipelineTerminalAnalytics(SCOPE, current, ACTIVE)).isEmpty();
            assertThat(f.domain().pipelineStates(SCOPE, advanced, ACTIVE).compareAndSwap("orders", 4, "RUNNING", AT))
                    .isInstanceOf(CasOutcome.Applied.class);
            assertThat(state(f.database()).get(MongoTerminalFailure.FIELD)).isNull();
        });
    }

    @Test void anUncertainCommitAcknowledgementDoesNotAdvanceTheFailureEpochTwice() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var cause = new ObservationFailure("test.original", Map.of("pipeline", "orders"));
            var admin = f.admin().getDatabase("admin");
            var enabled = admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("commitTransaction"))
                            .append("writeConcernError", new Document("code", 64).append("errmsg", "test acknowledgement"))
                            .append("errorLabels", List.of("UnknownTransactionCommitResult"))));
            Document disabled;
            try {
                assertThat(states.fail("orders", 0, AT, cause)).isInstanceOf(CasOutcome.Applied.class);
            } finally {
                disabled = admin.runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off"));
            }
            assertThat(disabled.get("count", Number.class).longValue()).isEqualTo(enabled.get("count", Number.class).longValue() + 1);
            assertThat(states.read("orders").orElseThrow().epoch()).isEqualTo(1L);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders").orElseThrow().failure()).isEqualTo(cause);
        });
    }

    @Test void claimReadsKeepTheirScopeWithAndWithoutSnapshotSessions() {
        withFixture(f -> {
            var claims = (DeadlineWorkloadClaimStore) f.domain().workloadClaims(BUSINESS);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            var expected = claims.withDeadline(deadline, () -> claims.readPipeline(SCOPE)).orElseThrow();
            assertThat(WorkloadClaimFence.from(expected.claim())).isEqualTo(f.fence());

            var olderTopology = mock(ClusterDescription.class);
            doReturn(ClusterType.UNKNOWN).when(olderTopology).getType();
            var legacyClient = mock(MongoClient.class, delegatesTo(f.admin()));
            doReturn(olderTopology).when(legacyClient).getClusterDescription();
            var legacy = new MongoCacheWorkloadClaimStore(legacyClient, f.database(), BUSINESS, ACTIVE);
            assertThat(legacy.readPipeline(SCOPE).orElseThrow().claim()).isEqualTo(expected.claim());
            assertCode(() -> legacy.readPipeline(scope(2)), IoError.CACHE_BUSINESS_FENCED);
        });
    }

    @Test void aCurrentRunInitialLoadSurvivesTheStrictCacheCodec() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            observations.save(observation(PipelineState.RUNNING), 1);
            Document load = new Document("runKey", "run-1").append("observedAt", java.util.Date.from(AT))
                    .append("readMode", "snapshot_and_cdc")
                    .append("tables", new Document("orders", new Document("stage", "READING")
                            .append("rowsRead", 7L).append("rowsTotalEstimate", 10L))
                            .append("customers", new Document("stage", "PENDING")));
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            collection.updateOne(new Document("_id", collection.find().first().get("_id")), new Document("$set", new Document("initialLoad", load)));
            Observation decoded = observations.read("orders").orElseThrow();
            observations.save(decoded, 1);
            assertThat(collection.find().first().get("initialLoad")).isEqualTo(load);
        });
    }

    @Test void malformedInitialLoadCannotBeCoercedOrRepairedByARead() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            observations.save(observation(PipelineState.RUNNING), 1);
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            Document original = collection.find().first();
            for (var mutation : List.of(new Document("initialLoad.tables.orders.rowsRead", 7.5d),
                    new Document("initialLoad.tables.orders.rowsRead", -1L),
                    new Document("initialLoad.tables.orders.stage", "UNRECOGNIZED"),
                    new Document("initialLoad.unexpected", "private-sentinel"))) {
                collection.updateOne(new Document("_id", collection.find().first().get("_id")), new Document("$set", mutation));
                var before = snapshot(f.database());
                assertCode(() -> observations.read("orders"), IoError.DOCUMENT_UNREADABLE);
                assertThat(snapshot(f.database())).isEqualTo(before);
                collection.replaceOne(new Document("_id", original.get("_id")), original);
            }
        });
    }

    @Test void readViewsAndOrdinaryCreateOrDeleteCannotSeedResetOrRetireState() {
        withFixture(f -> {
            var before = snapshot(f.database());
            var read = f.domain().pipelineStates(SCOPE); var observations = f.domain().pipelineObservations(SCOPE);
            assertCode(() -> read.compareAndSwap("orders", 0, "RUNNING", AT), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> observations.save(observation(PipelineState.RUNNING), 1), IoError.CACHE_BUSINESS_FENCED);
            var writer = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertCode(() -> writer.create("orders", "NEW", AT), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> writer.delete("orders"), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> observations.delete("orders"), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> writer.read("another"), IoError.CACHE_BUSINESS_FENCED);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void aKnownMissingCheckpointRefusesInsteadOfBeingSeededOrProjected() {
        withFixture(f -> {
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).deleteOne(new Document("_id", "orders"));
            var before = snapshot(f.database());
            var writer = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertCode(() -> writer.read("orders"), IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> writer.compareAndSwap("orders", 0, "RUNNING", AT), IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> writer.create("orders", "NEW", AT), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> f.domain().pipelineObservations(SCOPE).read("orders"), IoError.DOCUMENT_UNREADABLE);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void oldScopeWithAFreshClaimCannotWriteOrReadTheReplacementGeneration() {
        withFixture(f -> {
            var claims = f.domain().workloadClaims(BUSINESS);
            var held = claims.read(KEY).orElseThrow().claim();
            assertThat(claims.release(held)).isTrue();
            replaceScope(f.database(), scope(2));
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                    new Document("$set", new Document("pipelineScope", header(scope(2))).append("pipelinePreparation",
                            MongoCachePipelinePreparations.marker(UUID.randomUUID().toString(), io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED))));
            var fresh = WorkloadClaimFence.from(claims.acquirePipeline(scope(2), OWNER, 1, Duration.ofSeconds(30)).claim());
            assertThat(fresh.claimGeneration()).isGreaterThan(f.fence().claimGeneration());
            var before = snapshot(f.database());
            var stale = f.domain().pipelineStates(SCOPE, fresh, ACTIVE);
            assertCode(() -> stale.read("orders"), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> stale.compareAndSwap("orders", 0, "RUNNING", AT), IoError.CACHE_BUSINESS_FENCED);
            assertCode(() -> f.domain().pipelineObservations(SCOPE).read("orders"), IoError.CACHE_BUSINESS_FENCED);
            assertThat(snapshot(f.database())).isEqualTo(before);
            assertThat(f.domain().pipelineStates(scope(2), fresh, ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT))
                    .isInstanceOf(CasOutcome.Applied.class);
        });
    }

    @Test void advancingExecutionFencesThePreviousPassAndTheNextViewUsesOnlyTheReturnedClaim() {
        withFixture(f -> {
            var oldStates = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var oldObservations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var claims = f.domain().workloadClaims(BUSINESS);
            var advanced = claims.advanceExecution(claims.read(KEY).orElseThrow().claim(), 1, Set.of("node-a")).orElseThrow();
            var before = snapshot(f.database());
            assertCode(() -> oldStates.compareAndSwap("orders", 0, "RUNNING", AT), IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(snapshot(f.database())).isEqualTo(before);
            var next = WorkloadClaimFence.from(advanced);
            var states = f.domain().pipelineStates(SCOPE, next, ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            oldObservations.save(observation(PipelineState.RUNNING), 1);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).isEmpty();
            assertThat(states.compareAndSwap("orders", 1, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            f.domain().pipelineObservations(SCOPE, next, ACTIVE).save(observation(PipelineState.FAILED), 2);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders").orElseThrow().state()).isEqualTo(PipelineState.FAILED);
        });
    }

    @Test void wrongRolePipelineOrBusinessCoordinatesNeverUseAnotherAuthority() {
        withFixture(f -> {
            var before = snapshot(f.database());
            for (var key : List.of(new WorkloadClaimKey("cluster-a", WorkloadClaimType.CAPTURE, "orders"),
                    new WorkloadClaimKey("cluster-a", WorkloadClaimType.PIPELINE_ACTUATION, "other"),
                    new WorkloadClaimKey("another", WorkloadClaimType.PIPELINE_ACTUATION, "orders"))) {
                var wrong = new WorkloadClaimFence(key, OWNER, 1, 0, 1);
                assertCode(() -> f.domain().pipelineStates(SCOPE, wrong, ACTIVE), IoError.CACHE_BUSINESS_FENCED);
            }
            var wrong = new PipelineIntentScope("cluster-a", 1, "other-incarnation", "orders", 1);
            assertCode(() -> f.domain().pipelineStates(wrong, f.fence(), ACTIVE).read("orders"), IoError.CACHE_BUSINESS_FENCED);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void twoSameEpochWritersHaveOneWinnerAndNeitherResetsTheCheckpoint() {
        withFixture(f -> {
            try (var workers = Executors.newFixedThreadPool(2)) {
                var writer = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE); var start = new CountDownLatch(1);
                var a = workers.submit(() -> { start.await(); return writer.compareAndSwap("orders", 0, "RUNNING", AT); });
                var b = workers.submit(() -> { start.await(); return writer.compareAndSwap("orders", 0, "PAUSED", AT); });
                start.countDown();
                var results = List.of(a.get(15, TimeUnit.SECONDS), b.get(15, TimeUnit.SECONDS));
                assertThat(results).filteredOn(result -> result instanceof CasOutcome.Applied).hasSize(1);
                assertThat(results).filteredOn(result -> result instanceof CasOutcome.Fenced).containsExactly(new CasOutcome.Fenced(1));
                assertThat(state(f.database())).containsEntry("epoch", 1L).containsEntry("runtimeWriteFence", 3L);
            }
        });
    }

    @Test void anUnrelatedPipelineCheckpointCommitsWhileAnotherPipelineWaitsOnTheSameClient() {
        withFixture(f -> {
            var healthyScope = new PipelineIntentScope(SCOPE.clusterId(), SCOPE.bindingVersion(),
                    SCOPE.cacheIncarnation(), "shipments", SCOPE.stateGeneration());
            var healthyKey = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION,
                    healthyScope.pipelineId());
            var healthyFence = new WorkloadClaimFence(healthyKey, f.fence().owner(), f.fence().claimGeneration(),
                    f.fence().executionGeneration(), f.fence().topologyRevision());
            var checkpoint = new Document(state(f.database()));
            checkpoint.put("_id", healthyScope.pipelineId());
            checkpoint.put("scope", header(healthyScope));
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).insertOne(checkpoint);
            var healthyClaim = new Document(claim(f.database()));
            healthyClaim.put("_id", MongoWorkloadClaimStore.id(healthyKey));
            healthyClaim.put("resourceId", healthyScope.pipelineId());
            healthyClaim.put("pipelineScope", header(healthyScope));
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).insertOne(healthyClaim);

            var held = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var stalled = new AtomicBoolean();
            var healthyEntered = new CountDownLatch(1);
            var healthyCompleted = new CountDownLatch(1);
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (isUpdate(event, "pipeline_state") && SCOPE.pipelineId().equals(event.getCommand()
                            .getArray("updates").get(0).asDocument().getDocument("q").getString("_id").getValue())
                            && stalled.compareAndSet(false, true)) {
                        held.countDown();
                        await(release);
                    }
                }
            };
            try (var observed = client(listener); var workers = Executors.newFixedThreadPool(2)) {
                var database = observed.getDatabase(f.database().getName());
                var slowStates = new MongoCachePipelineStateStore(
                        new MongoCachePipelineAccess(observed, database, SCOPE, f.fence(), ACTIVE), new MongoStructureProof());
                var healthyStates = new MongoCachePipelineStateStore(
                        new MongoCachePipelineAccess(observed, database, healthyScope, healthyFence, ACTIVE), new MongoStructureProof());
                var slow = workers.submit(() -> slowStates.compareAndSwap(SCOPE.pipelineId(), 0, "RUNNING", AT));
                try {
                    assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();
                    var healthy = workers.submit(() -> {
                        healthyEntered.countDown();
                        try { return healthyStates.compareAndSwap(healthyScope.pipelineId(), 0, "RUNNING", AT); }
                        finally { healthyCompleted.countDown(); }
                    });
                    try {
                        assertThat(healthyEntered.await(5, TimeUnit.SECONDS)).isTrue();
                        boolean completedBeforeRelease = healthyCompleted.await(2, TimeUnit.SECONDS);
                        System.out.println("CHECKPOINT_PIPELINE_ISOLATION healthyCompletedBeforeRelease=" + completedBeforeRelease);
                        assertThat(completedBeforeRelease)
                                .as("an independent Pipeline checkpoint must commit while the other Pipeline remains stalled")
                                .isTrue();
                        assertThat(healthy.get(5, TimeUnit.SECONDS)).isInstanceOf(CasOutcome.Applied.class);
                        assertThat(SystemCollections.CACHE_PIPELINE_STATE.on(f.database())
                                .find(new Document("_id", healthyScope.pipelineId())).first()).containsEntry("stateJson", "RUNNING");
                    } finally {
                        release.countDown();
                        assertThat(healthy.get(15, TimeUnit.SECONDS)).isInstanceOf(CasOutcome.Applied.class);
                        System.out.println("CHECKPOINT_PIPELINE_ISOLATION healthyCommittedAfterRelease=true");
                    }
                } finally {
                    release.countDown();
                    assertThat(slow.get(15, TimeUnit.SECONDS)).isInstanceOf(CasOutcome.Applied.class);
                }
            }
        });
    }

    @Test void aMultiPipelineWaitUsesStableOrderAndReleasesItsLanesWhenInterrupted() throws Exception {
        var client = mock(MongoClient.class);
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var waitingThread = new AtomicReference<Thread>();
        try (var workers = Executors.newFixedThreadPool(3)) {
            var owner = workers.submit(() -> MongoCachePipelineStateStore.writeTransaction(client, "orders", () -> {
                held.countDown(); await(release); return true;
            }));
            Future<Boolean> waiting = null;
            try {
                assertThat(held.await(5, TimeUnit.SECONDS)).isTrue();
                waiting = waitForBothCheckpointLanes(workers, client, waitingThread);
                Thread waiter = awaitCheckpointLaneWait(waitingThread);
                var independent = workers.submit(() -> MongoCachePipelineStateStore.writeTransaction(client, "shipments", () -> true));
                assertThat(independent.get(2, TimeUnit.SECONDS)).isTrue();
                waiter.interrupt();
                assertThat(waiting.get(5, TimeUnit.SECONDS)).isFalse();
                var afterInterruption = workers.submit(() -> MongoCachePipelineStateStore.writeTransaction(client, "shipments", () -> true));
                assertThat(afterInterruption.get(2, TimeUnit.SECONDS)).isTrue();
            } finally {
                if (waiting != null) waiting.cancel(true);
                release.countDown();
                assertThat(owner.get(15, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test void interruptingAMultiPipelineWaitReleasesItsAlreadyAcquiredLane() throws Exception {
        var client = mock(MongoClient.class);
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var waitingThread = new AtomicReference<Thread>();
        var contenderThread = new AtomicReference<Thread>();
        try (var workers = Executors.newFixedThreadPool(3)) {
            var owner = workers.submit(() -> MongoCachePipelineStateStore.writeTransaction(client, "shipments", () -> {
                held.countDown(); await(release); return true;
            }));
            Future<Boolean> waiting = null;
            Future<Boolean> contender = null;
            try {
                assertThat(held.await(5, TimeUnit.SECONDS)).isTrue();
                waiting = waitForBothCheckpointLanes(workers, client, waitingThread);
                Thread waiter = awaitCheckpointLaneWait(waitingThread);
                contender = workers.submit(() -> {
                    contenderThread.set(Thread.currentThread());
                    return MongoCachePipelineStateStore.writeTransaction(client, "orders", () -> true);
                });
                awaitCheckpointLaneWait(contenderThread);
                assertThat(contender.isDone()).as("the multi-Pipeline caller already holds orders").isFalse();
                waiter.interrupt();
                assertThat(waiting.get(5, TimeUnit.SECONDS)).isFalse();
                assertThat(contender.get(2, TimeUnit.SECONDS)).isTrue();
            } finally {
                if (waiting != null) waiting.cancel(true);
                if (contender != null) contender.cancel(true);
                release.countDown();
                assertThat(owner.get(15, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    private static Future<Boolean> waitForBothCheckpointLanes(ExecutorService workers, MongoClient client,
            AtomicReference<Thread> waitingThread) {
        return workers.submit(() -> {
            waitingThread.set(Thread.currentThread());
            try {
                return MongoCachePipelineStateStore.writeTransaction(client,
                        List.of("shipments", "orders", "shipments"), () -> true);
            } catch (TapstateException failure) {
                assertThat(failure.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
                return false;
            }
        });
    }

    private static Thread awaitCheckpointLaneWait(AtomicReference<Thread> thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        Thread waiting;
        while ((waiting = thread.get()) == null || waiting.getState() != Thread.State.WAITING) {
            if (System.nanoTime() >= deadline) throw new AssertionError("caller did not wait for the held checkpoint lane");
            Thread.sleep(1);
        }
        return waiting;
    }

    @Test void delayedObservationCanWriteItsOwnRecordButCannotCrossAStopOrReplacement() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var paused = new CountDownLatch(1); var proceed = new CountDownLatch(1);
            var writes = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (event.getCommandName().equals("update")) {
                        writes.add(event.getCommand().getString("update").getValue());
                        if (isUpdate(event, "pipeline_observation")) { paused.countDown(); await(proceed); }
                    }
                }
            };
            try (var observed = client(listener); var workers = Executors.newSingleThreadExecutor()) {
                var store = new MongoCachePipelineObservationStore(new MongoCachePipelineAccess(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, f.fence(), ACTIVE));
                var result = workers.submit(() -> store.save(observation(PipelineState.RUNNING), 1));
                try {
                    assertThat(paused.await(10, TimeUnit.SECONDS)).isTrue();
                    assertThat(states.compareAndSwap("orders", 1, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
                } finally { proceed.countDown(); }
                result.get(15, TimeUnit.SECONDS);
                assertThat(writes).containsExactly("pipeline_observation");
                assertThat(store.read("orders")).isEmpty();
                assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation()).isEmpty();
                store.save(observation(PipelineState.STOPPED), 2);
                assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation().orElseThrow().state())
                        .isEqualTo(PipelineState.STOPPED);
                replaceScope(f.database(), scope(2));
                assertCode(() -> store.read("orders"), IoError.CACHE_BUSINESS_FENCED);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("pipelineScope", header(scope(2)))));
                store.save(observation(PipelineState.RUNNING), 1);
                assertThat(f.domain().pipelineObservations(scope(2)).read("orders")).isEmpty();
                assertThat(SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).countDocuments()).isEqualTo(2);
            }
        });
    }

    @Test void observationHousekeepingHasOneBoundedBatchAndCannotEraseARecreatedScope() {
        withFixture(f -> {
            var rows = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            for (long epoch = 1; epoch <= 64; epoch++) {
                rows.insertOne(new Document("_id", new Document("scope", header(SCOPE)).append("epoch", epoch)));
            }
            replaceScope(f.database(), scope(2));
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                    new Document("$set", new Document("pipelineScope", header(scope(2)))));
            var paused = new CountDownLatch(1);
            var proceed = new CountDownLatch(1);
            var firstDelete = new AtomicBoolean(true);
            var finds = new AtomicInteger();
            var batches = new java.util.concurrent.CopyOnWriteArrayList<Integer>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    if (!event.getDatabaseName().equals(f.database().getName())
                            || !Thread.currentThread().getName().equals("tapstate-observation-reap")) return;
                    var command = event.getCommand();
                    if (event.getCommandName().equals("find")) {
                        assertThat(command.getNumber("limit").intValue()).isEqualTo(32);
                        finds.incrementAndGet();
                    } else if (event.getCommandName().equals("delete")) {
                        batches.add(command.getArray("deletes").getFirst().asDocument().getDocument("q")
                                .getDocument("_id").getArray("$in").size());
                        if (firstDelete.compareAndSet(true, false)) { paused.countDown(); await(proceed); }
                    }
                }
            };
            try (var observed = client(listener)) {
                var database = observed.getDatabase(f.database().getName());
                var predecessor = new MongoCachePipelineObservationStore(new MongoCachePipelineAccess(observed,
                        database, scope(2), f.fence(), ACTIVE));
                try {
                    // The cadence counter is process-wide. Each attempt advances a full 64-save interval.
                    awaitCleanup(() -> {
                        for (int i = 0; i < 64; i++) predecessor.save(observation(PipelineState.RUNNING), 1);
                        return paused.getCount() == 0;
                    });
                    assertThat(finds).hasValue(1);
                    var stale = new Document("_id.scope", header(SCOPE));
                    for (int i = 0; i < 10; i++) MongoCachePipelineObservationStore.reap(database, stale);
                    assertThat(finds).hasValue(1);
                    var current = rows.find(new Document("_id.scope", header(scope(2)))).first();
                    assertThat(current).isNotNull();
                    var successor = Document.parse(current.toJson());
                    successor.get("_id", Document.class).put("scope", header(scope(3)));
                    var neighbor = Document.parse(current.toJson());
                    neighbor.get("_id", Document.class).get("scope", Document.class).put("pipelineId", "neighbor");
                    neighbor.put("pipelineId", "neighbor");
                    rows.insertMany(List.of(successor, neighbor));
                    replaceScope(f.database(), scope(3));
                    SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database()).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                            new Document("$set", new Document("pipelineScope", header(scope(3)))));
                    proceed.countDown();
                    awaitCleanup(() ->
                            rows.countDocuments(new Document("_id.scope", header(SCOPE))) == 32);
                    assertThat(batches).containsExactly(32);
                    assertThat(rows.find(new Document("_id", successor.get("_id"))).first()).isEqualTo(successor);
                    assertThat(rows.find(new Document("_id", neighbor.get("_id"))).first()).isEqualTo(neighbor);
                    var writer = new MongoCachePipelineObservationStore(new MongoCachePipelineAccess(observed,
                            database, scope(3), f.fence(), ACTIVE));
                    awaitCleanup(() -> {
                        for (int i = 0; i < 64; i++) writer.save(observation(PipelineState.RUNNING), 1);
                        return rows.countDocuments(new Document("_id.scope.pipelineId", "orders")
                                .append("_id.scope.stateGeneration", new Document("$lt", 3))) == 0;
                    });
                    assertThat(batches).containsExactly(32, 32, 1);
                    System.out.println("OBSERVATION_CLEANUP batches=" + batches + " successorKept=true neighborKept=true singleFlight=true");
                    assertThat(rows.countDocuments()).isEqualTo(2);
                    assertThat(rows.find(new Document("_id", successor.get("_id"))).first()).isEqualTo(successor);
                    assertThat(rows.find(new Document("_id", neighbor.get("_id"))).first()).isEqualTo(neighbor);
                } finally { proceed.countDown(); }
            }
        });
    }

    @Test void anInactiveLocalOwnerCannotOpenANewObservationWrite() {
        withFixture(f -> {
            var before = snapshot(f.database());
            var store = f.domain().pipelineObservations(SCOPE, f.fence(), () -> { throw MongoCachePipelineAccess.fenced(); });
            assertCode(() -> store.save(observation(PipelineState.RUNNING), 1), IoError.CACHE_BUSINESS_FENCED);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void aMissingCurrentObservationKeepsOnlyTheRunningWitnessInTheSameEpoch() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var first = f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders");
            assertThat(first.observation()).isEmpty();
            assertThat(first.runningObservationUnavailable()).isFalse();

            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(observation(PipelineState.RUNNING), 1);
            var claims = f.domain().workloadClaims(BUSINESS);
            var next = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                    1, Set.of("node-a")).orElseThrow());
            var replaced = f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders");
            assertThat(replaced.observation()).isEmpty();
            assertThat(replaced.runningObservationUnavailable()).isTrue();

            var nextStates = f.domain().pipelineStates(SCOPE, next, ACTIVE);
            assertThat(nextStates.compareAndSwap("orders", 1, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(nextStates.compareAndSwap("orders", 2, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var restarted = f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders");
            assertThat(restarted.observation()).isEmpty();
            assertThat(restarted.runningObservationUnavailable()).isFalse();
        });
    }

    @Test void aSettledStopCanBeRepublishedOnlyForTheSameCheckpointAndExecution() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var checkpoint = states.read("orders").orElseThrow();
            var original = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            assertThat(original.republishStopped(checkpoint)).isEmpty();
            var stopped = observation(PipelineState.STOPPED);
            original.save(stopped, checkpoint.epoch());

            var claims = f.domain().workloadClaims(BUSINESS);
            assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
            assertThat(original.republishStopped(checkpoint)).isEmpty();
            var granted = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30));
            assertThat(granted.acquired()).isTrue();
            var next = WorkloadClaimFence.from(granted.claim());
            assertThat(next.executionGeneration()).isEqualTo(f.fence().executionGeneration());
            assertThat(next.claimGeneration()).isGreaterThan(f.fence().claimGeneration());
            var resumed = f.domain().pipelineObservations(SCOPE, next, ACTIVE);
            assertThat(resumed.read("orders")).isEmpty();
            assertThat(original.republishStopped(checkpoint)).isEmpty();
            assertThat(resumed.republishStopped(checkpoint)).contains(stopped);
            assertThat(resumed.read("orders")).contains(stopped);
            var later = new Observation("orders", PipelineState.STOPPED, Map.of(), Map.of(),
                    Map.of("source.orders", "later-position"), null, AT.plusSeconds(1), List.of());
            resumed.save(later, checkpoint.epoch());
            assertThat(resumed.republishStopped(checkpoint)).contains(later);
            assertThat(resumed.read("orders")).contains(later);

            var advanced = claims.advanceExecution(granted.claim(), 1, Set.of("node-b")).orElseThrow();
            var successor = WorkloadClaimFence.from(advanced);
            var newObservations = f.domain().pipelineObservations(SCOPE, successor, ACTIVE);
            assertThat(newObservations.republishStopped(checkpoint)).isEmpty();
            var successorStates = f.domain().pipelineStates(SCOPE, successor, ACTIVE);
            assertThat(successorStates.compareAndSwap("orders", checkpoint.epoch(), "RUNNING", AT))
                    .isInstanceOf(CasOutcome.Applied.class);
            assertThat(newObservations.republishStopped(checkpoint)).isEmpty();
            assertThat(newObservations.republishStopped(successorStates.read("orders").orElseThrow())).isEmpty();
            assertThat(newObservations.read("orders")).isEmpty();
        });
    }

    @Test void aStoppedObservationCanFollowTheSameClaimToItsCurrentTopology() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var checkpoint = states.read("orders").orElseThrow();
            var original = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var stopped = observation(PipelineState.STOPPED);
            original.save(stopped, checkpoint.epoch());

            var table = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            var future = table.find().first();
            var futureId = future.get("_id", Document.class);
            futureId.put("topologyRevision", f.fence().topologyRevision() + 2);
            future.put("observedAt", Date.from(AT.plusSeconds(2)));
            table.insertOne(future);

            var claims = f.domain().workloadClaims(BUSINESS);
            var reacquired = claims.acquirePipeline(SCOPE, OWNER, f.fence().topologyRevision() + 1, Duration.ofSeconds(30));
            assertThat(reacquired.acquired()).isTrue();
            var current = WorkloadClaimFence.from(reacquired.claim());
            assertThat(current.claimGeneration()).isEqualTo(f.fence().claimGeneration());
            assertThat(current.executionGeneration()).isEqualTo(f.fence().executionGeneration());
            assertThat(current.topologyRevision()).isEqualTo(f.fence().topologyRevision() + 1);
            var observations = f.domain().pipelineObservations(SCOPE, current, ACTIVE);
            assertThat(original.republishStopped(checkpoint)).isEmpty();
            assertThat(observations.read("orders")).isEmpty();
            assertThat(observations.republishStopped(checkpoint)).contains(stopped);
            assertThat(observations.read("orders")).contains(stopped);
        });
    }

    @Test void terminalPayloadStaysVisibleAcrossAClaimChangeAndNeverCrossesTheNextEpoch() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            var running = observation(PipelineState.RUNNING);
            observations.save(running, 1);
            assertThat(states.compareAndSwap("orders", 1, "COMPLETED", AT)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(observations.beforeCompletion("orders", 2)).contains(running);
            var completed = observation(PipelineState.COMPLETED);
            observations.save(completed, 2);
            var claims = f.domain().workloadClaims(BUSINESS);
            var next = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                    1, Set.of("node-a")).orElseThrow());
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(completed);
            var nextStates = f.domain().pipelineStates(SCOPE, next, ACTIVE);
            assertThat(nextStates.compareAndSwap("orders", 2, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var failed = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure("test.failure", Map.of()), AT, List.of());
            f.domain().pipelineObservations(SCOPE, next, ACTIVE).save(failed, 3);
            assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation()).contains(failed);
            var takeover = WorkloadClaimFence.from(claims.advanceExecution(claims.read(KEY).orElseThrow().claim(),
                    1, Set.of("node-a")).orElseThrow());
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(failed);
            assertThat(f.domain().pipelineStates(SCOPE, takeover, ACTIVE).compareAndSwap("orders", 3, "STOPPED", AT))
                    .isInstanceOf(CasOutcome.Applied.class);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).isEmpty();
            f.domain().pipelineObservations(SCOPE, takeover, ACTIVE).save(observation(PipelineState.STOPPED), 4);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(observation(PipelineState.STOPPED));
        });
    }

    @Test void stoppedReadUsesOneCommandAndPrefersTheExactClaimOverRetainedDetails() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var retained = observation(PipelineState.STOPPED);
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(retained, 1);
            var claims = f.domain().workloadClaims(BUSINESS);
            assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
            var next = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30));
            assertThat(next.acquired()).isTrue();
            var writer = f.domain().pipelineObservations(SCOPE, WorkloadClaimFence.from(next.claim()), ACTIVE);
            assertThat(writer.read("orders")).isEmpty();

            var commands = new ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    var name = event.getCommandName();
                    if (event.getCommand().get(name) instanceof org.bson.BsonString collection
                            && collection.getValue().equals("pipeline_observation")) commands.add(name);
                }
            };
            try (var observed = client(listener)) {
                var reader = new MongoCachePipelineObservationStore(new MongoCachePipelineAccess(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, null, ACTIVE));
                assertThat(reader.read("orders")).contains(retained);
                assertThat(commands).hasSize(1);
                commands.clear();
                var exact = new Observation("orders", PipelineState.STOPPED, Map.of(), Map.of(), Map.of(),
                        new ObservationFailure("TS0440009", Map.of("pipeline", "orders")), AT, List.of());
                writer.save(exact, 1);
                assertThat(reader.read("orders")).contains(exact);
                assertThat(commands).hasSize(1);
                assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation())
                        .contains(exact);
            }
        });
    }

    @Test void stoppedObservationStaysVisibleAcrossClaimChangesOnReadViewsButNotActiveStopReservation() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var watermark = new io.tapstate.core.lifecycle.LastIncrementalEvent(AT, Map.of("input", AT));
            var stopped = new Observation("orders", PipelineState.STOPPED, Map.of(), Map.of(),
                    Map.of("input", "pos-1"), null, AT, List.of(), null, watermark);
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(stopped, 1);

            var claims = f.domain().workloadClaims(BUSINESS);
            assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
            var reacquired = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30));
            assertThat(reacquired.acquired()).isTrue();
            var next = WorkloadClaimFence.from(reacquired.claim());
            assertThat(next.claimGeneration()).isGreaterThan(f.fence().claimGeneration());

            // Read-only catalog batch and unfenced reads keep the confirmed STOPPED observation across claim changes.
            assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation())
                    .contains(stopped);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(stopped);
            // Fenced writer reads stay exact-key so republishStopped keeps its original copy semantics.
            assertThat(f.domain().pipelineObservations(SCOPE, next, ACTIVE).read("orders")).isEmpty();

            // A higher claimGeneration, executionGeneration, or topologyRevision row on the same epoch is excluded.
            var table = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            var baseDoc = table.find().first();
            var futureExecDoc = new Document(baseDoc);
            futureExecDoc.put("_id", new Document(baseDoc.get("_id", Document.class))
                    .append("claimGeneration", next.claimGeneration() + 2)
                    .append("executionGeneration", next.executionGeneration() + 2));
            futureExecDoc.put("observedAt", Date.from(AT.plusSeconds(30)));
            futureExecDoc.put("positions", new Document("input", "future-exec"));
            var futureClaimDoc = new Document(baseDoc);
            futureClaimDoc.put("_id", new Document(baseDoc.get("_id", Document.class))
                    .append("claimGeneration", next.claimGeneration() + 1)
                    .append("executionGeneration", next.executionGeneration())
                    .append("topologyRevision", next.topologyRevision() + 2));
            futureClaimDoc.put("observedAt", Date.from(AT.plusSeconds(25)));
            futureClaimDoc.put("positions", new Document("input", "future-claim"));
            // A stop-refusal STOPPED row carrying a failure must not be reused across a claim change.
            var refusalDoc = new Document(baseDoc);
            refusalDoc.put("_id", new Document(baseDoc.get("_id", Document.class))
                    .append("claimGeneration", next.claimGeneration())
                    .append("executionGeneration", next.executionGeneration())
                    .append("topologyRevision", next.topologyRevision())
                    .append("boot", "prior-boot"));
            refusalDoc.put("observedAt", Date.from(AT.plusSeconds(20)));
            refusalDoc.put("failure", new Document("code", "TS0440009").append("params", new Document("pipeline", "orders")));
            table.insertMany(List.of(futureExecDoc, futureClaimDoc, refusalDoc));
            assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation())
                    .contains(stopped);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(stopped);

            // On a (claimGeneration, executionGeneration) tie, newer observedAt wins over higher topologyRevision.
            var lowerTopoNewer = new Observation("orders", PipelineState.STOPPED, Map.of(), Map.of(),
                    Map.of("input", "pos-newer"), null, AT.plusSeconds(10), List.of(), null, watermark);
            var higherTopoOlderDoc = new Document(baseDoc);
            higherTopoOlderDoc.put("_id", new Document(baseDoc.get("_id", Document.class))
                    .append("claimGeneration", next.claimGeneration())
                    .append("executionGeneration", next.executionGeneration())
                    .append("topologyRevision", next.topologyRevision() + 1)
                    .append("boot", "older-topo-boot"));
            higherTopoOlderDoc.put("observedAt", Date.from(AT.plusSeconds(2)));
            higherTopoOlderDoc.put("positions", new Document("input", "pos-older-higher-topo"));
            var lowerTopoNewerDoc = new Document(baseDoc);
            lowerTopoNewerDoc.put("_id", new Document(baseDoc.get("_id", Document.class))
                    .append("claimGeneration", next.claimGeneration())
                    .append("executionGeneration", next.executionGeneration())
                    .append("topologyRevision", next.topologyRevision())
                    .append("boot", "newer-topo-boot"));
            lowerTopoNewerDoc.put("observedAt", Date.from(AT.plusSeconds(10)));
            lowerTopoNewerDoc.put("positions", new Document("input", "pos-newer"));
            var higherTopoClaim = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 2, Duration.ofSeconds(30));
            assertThat(higherTopoClaim.acquired()).isTrue();
            table.insertMany(List.of(higherTopoOlderDoc, lowerTopoNewerDoc));
            assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation())
                    .contains(lowerTopoNewer);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(lowerTopoNewer);

            // Restore topologyRevision=1 so the higher-topology row stays excluded after re-acquire.
            var restoredClaim = claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30));
            assertThat(restoredClaim.acquired()).isTrue();
            assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation())
                    .contains(lowerTopoNewer);

            // Advancing execution generation before leaving STOPPED still reuses the epoch's STOPPED observation.
            var refusedStart = WorkloadClaimFence.from(claims.advanceExecution(restoredClaim.claim(), 1, Set.of("node-b")).orElseThrow());
            assertThat(f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation())
                    .contains(lowerTopoNewer);
            assertThat(f.domain().pipelineObservations(SCOPE, refusedStart, ACTIVE).read("orders")).isEmpty();

            // An active (uncompleted) stop reservation suppresses reuse of a pre-reservation STOPPED observation.
            var nextStates = (StateStore.StopReservations) f.domain().pipelineStates(SCOPE, refusedStart, ACTIVE);
            var expectedStop = nextStates.readStop("orders");
            var permit = new StopReservation.StopPermit(1, 2, UUID.randomUUID());
            var reservation = new StopReservation(permit, new StopReservation.Subject(1L, SCOPE, refusedStart), 0L, false);
            assertThat(nextStates.reserveStop("orders", expectedStop, reservation)).isInstanceOf(CasOutcome.Applied.class);
            var closingDoc = new Document(baseDoc);
            closingDoc.put("_id", new Document(baseDoc.get("_id", Document.class))
                    .append("epoch", 2L)
                    .append("claimGeneration", next.claimGeneration()));
            closingDoc.put("observedAt", Date.from(AT.plusSeconds(5)));
            closingDoc.put("positions", new Document("input", "pos-before-close"));
            table.insertOne(closingDoc);
            var closingReading = f.domain().pipelineObservationBatch(List.of(SCOPE), ACTIVE, true).get("orders").observation().orElseThrow();
            assertThat(closingReading.state()).isEqualTo(PipelineState.STOPPED);
            assertThat(closingReading.observedAt()).isNull();
            assertThat(closingReading.positions()).isEmpty();
            assertThat(closingReading.lastIncrementalEvent()).isNull();
        });
    }

    @Test void aTransientRetryRetainsTheOriginalGuardAndDoesNotCommitAfterRevocation() {
        withFixture(f -> {
            var active = new AtomicBoolean(true); var failed = new AtomicInteger(); var writes = new AtomicInteger();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { if (event.getCommandName().equals("update")) writes.incrementAndGet(); }
                @Override public void commandFailed(CommandFailedEvent event) { if (event.getCommandName().equals("update")) { failed.incrementAndGet(); active.set(false); } }
            };
            var before = snapshot(f.database());
            try (var observed = client(listener)) {
                var store = new MongoCachePipelineStateStore(new MongoCachePipelineAccess(observed,
                        observed.getDatabase(f.database().getName()), SCOPE, f.fence(), () -> { if (!active.get()) throw MongoCachePipelineAccess.fenced(); }),
                        new MongoStructureProof());
                f.admin().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", new Document("times", 1))
                        .append("data", new Document("failCommands", List.of("update")).append("errorCode", 112).append("errorLabels", List.of("TransientTransactionError"))));
                try { assertCode(() -> store.compareAndSwap("orders", 0, "RUNNING", AT), IoError.CACHE_BUSINESS_FENCED); }
                finally { f.admin().getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand").append("mode", "off")); }
                assertThat(failed).hasValue(1); assertThat(writes).hasValue(1);
            }
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void missingCollectionsAndTtlIndexesAreNotRepairedByNormalReads() {
        withFixture(f -> {
            SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).drop();
            assertThat(f.domain().pipelineStates(SCOPE).read("orders")).isPresent();
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).isEmpty();
            assertThat(f.database().listCollectionNames().into(new ArrayList<>())).doesNotContain("pipeline_observation");
            f.database().createCollection("pipeline_observation");
            var nanos = new java.util.concurrent.atomic.AtomicLong();
            var states = new MongoCachePipelineStateStore(
                    new MongoCachePipelineAccess(f.admin(), f.database(), SCOPE, null, ACTIVE),
                    new MongoStructureProof(nanos::get));
            assertThat(states.read("orders")).isPresent();
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).createIndex(new Document("touchMillis", 1),
                    new com.mongodb.client.model.IndexOptions().expireAfter(60L, TimeUnit.SECONDS));
            assertThat(f.domain().pipelineStates(SCOPE).read("orders")).isPresent();
            assertThat(f.domain().inspectStructure(new io.tapstate.spi.store.CacheAuthScope(SCOPE.clusterId(), SCOPE.bindingVersion(),
                    io.tapstate.spi.store.StorageBinding.Mode.OP, SCOPE.cacheIncarnation(), 1), new MongoReadBudget(Duration.ofSeconds(5))))
                    .anySatisfy(issue -> {
                        assertThat(issue.collection()).isEqualTo("pipeline_state");
                        assertThat(issue.problem()).isEqualTo(MongoStructureInspection.Problem.UNEXPECTED_CONSTRAINT);
                    });
        });
    }

    @Test void malformedScopeAndCheckpointNumbersFailWithDiagnosticsAndNoRepair() {
        withFixture(f -> {
            var original = state(f.database());
            for (var mutation : List.of(new Document("epoch", 0), new Document("runtimeWriteFence", 0),
                    new Document("epoch", -1L), new Document("stateJson", 7), new Document("touchMillis", "bad"),
                    new Document("scope.bindingVersion", 1), new Document("scope.stateGeneration", 1))) {
                SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("_id", "orders"), new Document("$set", mutation));
                var before = snapshot(f.database());
                assertCode(() -> f.domain().pipelineStates(SCOPE).read("orders"), IoError.DOCUMENT_UNREADABLE);
                assertThat(snapshot(f.database())).isEqualTo(before);
                SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).replaceOne(new Document("_id", "orders"), original);
            }
        });
    }

    @Test void observationsFromAnotherScopeAreInvisibleAndCannotBlockTheCurrentProjection() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            f.domain().pipelineObservations(scope(2), f.fence(), ACTIVE).save(observation(PipelineState.RUNNING), 1);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).isEmpty();
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(observation(PipelineState.RUNNING), 1);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(observation(PipelineState.RUNNING));
            assertThat(SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).countDocuments()).isEqualTo(2);
        });
    }

    @Test void saturatedRetiredAndClosedStateRefusesBusinessAccessAndHidesOldObservations() {
        withFixture(f -> {
            var writer = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var observations = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            SystemCollections.CACHE_PIPELINE_STATE.on(f.database()).updateOne(new Document("_id", "orders"), new Document("$set", new Document("runtimeWriteFence", Long.MAX_VALUE - 1)));
            var before = snapshot(f.database());
            assertCode(() -> writer.compareAndSwap("orders", 0, "RUNNING", AT), IoError.CACHE_BUSINESS_FENCED);
            assertThat(snapshot(f.database())).isEqualTo(before);
            f.domain().retireBusiness(BUSINESS, "retire-business", ACTIVE);
            assertCode(() -> writer.read("orders"), IoError.CACHE_BUSINESS_FENCED);
            observations.save(observation(PipelineState.RUNNING), 1);
            assertCode(() -> observations.read("orders"), IoError.CACHE_BUSINESS_FENCED);
            f.domain().close();
            assertCode(() -> writer.read("orders"), IoError.CACHE_BUSINESS_FENCED);
        });
    }

    @Test void fractionalStoredMetricsAreDiagnosedInsteadOfTruncated() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(observation(PipelineState.RUNNING), 1);
            SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).updateOne(new Document("pipelineId", "orders"),
                    new Document("$set", new Document("metrics.rows", 1.75d)));
            var before = snapshot(f.database());
            assertCode(() -> f.domain().pipelineObservations(SCOPE).read("orders"), IoError.DOCUMENT_UNREADABLE);
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

    @Test void malformedStoredStateNeverRetainsItsRawTextInAnExceptionCause() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(observation(PipelineState.RUNNING), 1);
            SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).updateOne(new Document("pipelineId", "orders"),
                    new Document("$set", new Document("state", "private-sentinel-state")));
            assertThatThrownBy(() -> f.domain().pipelineObservations(SCOPE).read("orders"))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                        assertThat(error.getCause()).isNull();
                        assertThat(error.getMessage()).doesNotContain("private-sentinel-state");
                    });
        });
    }

    @Test void appliedCheckpointUsesTheSameTimePrecisionAsItsPersistedValue() {
        withFixture(f -> {
            var writer = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            var result = (CasOutcome.Applied) writer.compareAndSwap("orders", 0, "RUNNING", AT.plusNanos(123456789));
            assertThat(result.next()).isEqualTo(writer.read("orders").orElseThrow());
        });
    }

    @Test void currentTypedObservationRoundTripsFactsProgressFailureAndPositions() {
        withFixture(f -> {
            var point = io.tapstate.core.lifecycle.MetricPoint.reading(Map.of(), AT, 2L);
            var fact = io.tapstate.core.lifecycle.MetricFact.single("recordCount", io.tapstate.core.lifecycle.MetricType.GAUGE, "{record}", point);
            var expected = new Observation("orders", PipelineState.FAILED, Map.of("rows", 2L),
                    Map.of("table-a", new io.tapstate.core.lifecycle.TableSnapshot(2L, 2L, 100, true)), Map.of("table-a", "position-a"),
                    new io.tapstate.core.lifecycle.ObservationFailure("TS0440008", Map.of("pipeline", "orders")), AT, List.of(fact));
            var writer = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            writer.save(expected, 1);
            assertThat(writer.read("orders")).contains(expected);
        });
    }

    @Test void legacyAndProductFailureIdentitiesUseTheSameLatestObservationContract() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var writer = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            var params = Map.of("captureId", "capture-a");
            var legacy = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure("capture.claim-lost", params), AT, List.of());
            writer.save(legacy, 1);
            var oldBytes = collection.find().first();
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(legacy);
            assertThat(collection.find().first()).isEqualTo(oldBytes);

            var current = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure(
                            io.tapstate.core.common.CaptureErrorDefinitions.CLAIM_LOST.code(), params),
                    AT.plusSeconds(1), List.of());
            writer.save(current, 1);
            writer.save(legacy, 1);
            assertThat(collection.countDocuments()).isEqualTo(1);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(current);
            var row = collection.find().first();
            assertThat(row.keySet()).isEqualTo(oldBytes.keySet());
            assertThat(row.get("failure", Document.class).keySet())
                    .isEqualTo(oldBytes.get("failure", Document.class).keySet());
            assertThat(row.get("failure", Document.class).getString("code")).isEqualTo("TS0350003");
            assertThat(collection.find().first()).isEqualTo(row);

            assertThat(states.compareAndSwap("orders", 1, "RUNNING", AT.plusSeconds(2)))
                    .isInstanceOf(CasOutcome.Applied.class);
            var recovered = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(),
                    null, AT.plusSeconds(2), List.of());
            writer.save(recovered, 2);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(recovered);
        });
    }

    @Test void runtimeDiagnosticSurvivesIndependentReaderAndPreservesLatestFailure() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var writer = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE);
            var failure = new io.tapstate.core.lifecycle.ObservationFailure("TS0060027",
                    Map.of("connector", "fixture", "detail", "refused"), Map.of("message", "safe cause"));
            var expected = new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    failure, AT.plusSeconds(1), List.of());
            writer.save(expected, 1);
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            var before = collection.find().first();
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(expected);
            String readerClasspath = System.getProperty("runtime.recovery.classpath", System.getProperty("java.class.path"));
            var process = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp", readerClasspath,
                    RuntimeObservationReaderProcess.class.getName(), MONGO.getReplicaSetUrl(), f.database().getName(), "read")
                    .redirectErrorStream(true).start();
            String output = readerOutput(process);
            assertThat(output).contains("RUNTIME_DIAGNOSTIC_RECOVERED");
            String oldClasspath = System.getProperty("runtime.legacy.classpath");
            if (oldClasspath != null) {
                var oldReader = new ProcessBuilder(System.getProperty("java.home") + "/bin/java", "-cp", oldClasspath,
                        RuntimeObservationReaderProcess.class.getName(), MONGO.getReplicaSetUrl(), f.database().getName(), "unreadable")
                        .redirectErrorStream(true).start();
                String oldOutput = readerOutput(oldReader);
                assertThat(oldOutput).contains("OLD_RUNTIME_READER_REFUSED_EXTENSION");
                assertThat(collection.find().first()).isEqualTo(before);
            }
            writer.save(new Observation("orders", PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    new io.tapstate.core.lifecycle.ObservationFailure("connector.write-failed", Map.of()), AT, List.of()), 1);
            assertThat(collection.find().first()).isEqualTo(before);
            assertThat(collection.countDocuments()).isEqualTo(1);
            assertThat(states.compareAndSwap("orders", 1, "RUNNING", AT.plusSeconds(2))).isInstanceOf(CasOutcome.Applied.class);
            var recovered = new Observation("orders", PipelineState.RUNNING, Map.of(), Map.of(), Map.of(), null,
                    AT.plusSeconds(2), List.of());
            writer.save(recovered, 2);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).contains(recovered);
        });
    }

    @Test void unknownRuntimeDiagnosticVersionIsRefusedWithoutRepair() {
        withFixture(f -> {
            assertThat(f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE).compareAndSwap("orders", 0, "FAILED", AT))
                    .isInstanceOf(CasOutcome.Applied.class);
            f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).save(new Observation("orders", PipelineState.FAILED,
                    Map.of(), Map.of(), Map.of(), new io.tapstate.core.lifecycle.ObservationFailure("TS0060027",
                    Map.of("connector", "fixture", "detail", "refused"), Map.of("message", "safe cause")), AT, List.of()), 1);
            var collection = SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database());
            collection.updateOne(new Document(), new Document("$set", new Document("failure.diagnostic.formatVersion", 99)));
            var damaged = collection.find().first();
            assertCode(() -> f.domain().pipelineObservations(SCOPE).read("orders"), IoError.DOCUMENT_UNREADABLE);
            assertThat(collection.find().first()).isEqualTo(damaged);
        });
    }

    @Test void losingOnlyTheProjectionCollectionDoesNotDisableCheckpointAccess() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).drop();
            assertThat(org.assertj.core.api.Assertions.catchThrowable(() -> states.read("orders")))
                    .as("a derived projection is not a prerequisite of the retained checkpoint").isNull();
            assertThat(states.compareAndSwap("orders", 0, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
            assertThat(f.domain().pipelineObservations(SCOPE).read("orders")).isEmpty();
            assertThat(f.database().listCollectionNames().into(new ArrayList<>())).doesNotContain("pipeline_observation");
        });
    }

    private static void awaitCleanup(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) throw new AssertionError("Observation cleanup did not finish within its test budget");
            Thread.sleep(20);
        }
    }

    private static String readerOutput(Process process) throws Exception {
        try {
            assertThat(process.waitFor(20, TimeUnit.SECONDS)).isTrue();
            String output = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
            assertThat(process.exitValue()).as(output).isZero();
            return output;
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    private static Observation observation(PipelineState state) {
        return new Observation("orders", state, Map.of(), Map.of(), Map.of(), null, AT, List.of(),
                new io.tapstate.core.lifecycle.InitialLoad("run-1", AT, "snapshot_and_cdc", Map.of(
                        "orders", new io.tapstate.core.lifecycle.InitialLoad.Table(io.tapstate.core.lifecycle.InitialLoad.Stage.READING, 7L, null))));
    }
    private static PipelineIntentScope scope(long generation) { return new PipelineIntentScope(SCOPE.clusterId(), 1, SCOPE.cacheIncarnation(), "orders", generation); }
    private static Document header(PipelineIntentScope scope) { return new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
            .append("cacheIncarnation", scope.cacheIncarnation()).append("pipelineId", scope.pipelineId()).append("stateGeneration", scope.stateGeneration()); }
    private static void replaceScope(MongoDatabase database, PipelineIntentScope scope) { SystemCollections.CACHE_PIPELINE_STATE.on(database)
            .updateOne(new Document("_id", "orders"), new Document("$set", new Document("scope", header(scope)))); }
    private static Document state(MongoDatabase database) { return SystemCollections.CACHE_PIPELINE_STATE.on(database).find().first(); }
    private static Document identity(MongoDatabase database) { return SystemCollections.CACHE_IDENTITY.on(database).find().first(); }
    private static Document claim(MongoDatabase database) { return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find().first(); }
    private static Map<String, List<Document>> snapshot(MongoDatabase database) {
        var out = new java.util.TreeMap<String, List<Document>>();
        for (var table : List.of(SystemCollections.CACHE_PIPELINE_STATE, SystemCollections.CACHE_PIPELINE_OBSERVATION, SystemCollections.CACHE_WORKLOAD_CLAIMS))
            out.put(table.collectionName(), table.on(database).find().sort(new Document("_id", 1)).into(new ArrayList<>()));
        return out;
    }
    private static boolean isUpdate(CommandStartedEvent event, String collection) { return event.getCommandName().equals("update") && event.getCommand().getString("update").getValue().equals(collection); }
    private static MongoClient client(CommandListener listener) { return MongoClients.create(MongoClientSettings.builder()
            .applyConnectionString(new ConnectionString(MONGO.getReplicaSetUrl())).addCommandListener(listener).build()); }
    private static void await(CountDownLatch latch) {
        try { if (!latch.await(15, TimeUnit.SECONDS)) throw new AssertionError("test barrier did not open"); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
    }
    private static void assertCode(org.assertj.core.api.ThrowableAssert.ThrowingCallable action, IoError code) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class, error -> assertThat(error.code()).isEqualTo(code));
    }
    private static void withFixture(Scenario scenario) {
        withFixture(MONGO.getReplicaSetUrl(), scenario);
    }

    static void withFixture(String uri, Scenario scenario) {
        String name = "cache_pipeline_" + UUID.randomUUID().toString().replace("-", "");
        var binding = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, uri, name, null);
        try (var admin = MongoClients.create(uri); var domain = MongoCacheDomain.connect(binding, Duration.ofSeconds(5), "pipeline-test")) {
            var database = admin.getDatabase(name);
            try {
                domain.prepareAuth(new CacheAuthScope(SCOPE.clusterId(), 1, StorageBinding.Mode.OP, SCOPE.cacheIncarnation(), 1), "auth-a", ACTIVE);
                try (var session = admin.startSession()) {
                    for (var table : List.of(SystemCollections.CACHE_WORKLOAD_CLAIMS, SystemCollections.CACHE_PIPELINE_STATE, SystemCollections.CACHE_PIPELINE_OBSERVATION)) table.prepareCollectionOn(database, session);
                }
                SystemCollections.CACHE_IDENTITY.on(database).updateOne(new Document("_id", "cluster"), new Document("$set", new Document("businessPhase", "READY")
                        .append("businessPreparationId", "business-a").append("claimAdmissionFence", 0L)));
                SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).insertOne(new Document("_id", "business").append("installedVersion", 1)
                        .append("phase", "READY").append("epoch", 1L).append("operationId", "business-a"));
                SystemCollections.CACHE_PIPELINE_STATE.on(database).insertOne(new Document("_id", "orders").append("scope", header(SCOPE))
                        .append("stateJson", "NEW").append("epoch", 0L).append("touchMillis", AT.toEpochMilli()).append("runtimeWriteFence", 1L));
                var raw = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database));
                var retained = raw.acquire(KEY, OWNER, 1, Duration.ofSeconds(30)).claim();
                raw.release(retained);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("pipelineScope", header(SCOPE)).append("pipelinePreparation",
                                MongoCachePipelinePreparations.marker(UUID.randomUUID().toString(), io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED))));
                var claim = domain.workloadClaims(BUSINESS).acquirePipeline(SCOPE, OWNER, 1, Duration.ofSeconds(30)).claim();
                scenario.run(new Fixture(admin, database, domain, WorkloadClaimFence.from(claim)));
            } finally { database.drop(); }
        } catch (RuntimeException | Error failure) { throw failure; }
        catch (Exception failure) { throw new AssertionError(failure); }
    }
    record Fixture(MongoClient admin, MongoDatabase database, MongoCacheDomain domain, WorkloadClaimFence fence) {}
    @FunctionalInterface interface Scenario { void run(Fixture fixture) throws Exception; }
    @Test void exhaustedLeaseRecoveryProjectsTheCurrentEngineIdentityWithoutWritingAnObservation() {
        withFixture(f -> {
            var states = f.domain().pipelineStates(SCOPE, f.fence(), ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "FAILED", AT)).isInstanceOf(CasOutcome.Applied.class);
            var collection = SystemCollections.CACHE_PIPELINE_STATE.on(f.database());
            for (int attempts : List.of(2, 3)) {
                collection.updateOne(new Document("_id", "orders"), new Document("$set", new Document("leaseRecovery",
                        new Document("intentRevision", 1L).append("failedExecution", 1L)
                                .append("attempts", attempts).append("retryAfter", AT.toEpochMilli()))));
                var observed = f.domain().pipelineObservations(SCOPE, f.fence(), ACTIVE).read("orders").orElseThrow();
                assertThat(observed.state()).isEqualTo(PipelineState.FAILED);
                if (attempts < 3) assertThat(observed.failure()).isNull();
                else {
                    assertThat(observed.failure().code()).isEqualTo("TS0440003");
                    assertThat(observed.failure().params()).containsExactly(Map.entry("pipeline", "orders"));
                }
                assertThat(SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).countDocuments()).isZero();
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"held", "ended", "expired", "takeover", "checkpoint", "scope", "missing-projection", "retired", "node-held", "node-ended", "node-expired"})
    void stoppedTerminalRecheckIsReadOnlyAndRequiresTheOriginalDurableEvidence(String scenario) {
        withFixture(f -> {
            var claimTable = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            var nodeOwner = new WorkloadOwner(SCOPE.clusterId(), "node-backed-boot");
            var nodeKey = new WorkloadClaimKey(SCOPE.clusterId(), WorkloadClaimType.NODE_SESSION, nodeOwner.nodeId());
            boolean nodeBacked = scenario.startsWith("node-");
            if (nodeBacked) {
                var node = new MongoWorkloadClaimStore(claimTable).acquire(nodeKey, nodeOwner, 1, Duration.ofSeconds(30)).claim();
                claimTable.updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)), new Document("$set",
                        new Document("ownerNodeId", nodeOwner.nodeId()).append("ownerBootId", nodeOwner.bootId())
                                .append("leaseUntil", new Date(-1)).append(MongoWorkloadClaimStore.NODE_LEASE_GENERATION, node.claimGeneration())));
            }
            var original = nodeBacked ? new WorkloadClaimFence(KEY, nodeOwner, f.fence().claimGeneration(),
                    f.fence().executionGeneration(), f.fence().topologyRevision()) : f.fence();
            var states = f.domain().pipelineStates(SCOPE, original, ACTIVE);
            assertThat(states.compareAndSwap("orders", 0, "STOPPED", AT)).isInstanceOf(CasOutcome.Applied.class);
            f.domain().pipelineObservations(SCOPE, original, ACTIVE).save(observation(PipelineState.STOPPED), 1);
            var checkpoint = states.read("orders").orElseThrow();
            var claims = f.domain().workloadClaims(BUSINESS);
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.database());
            boolean ended = scenario.equals("ended") || scenario.equals("node-ended");
            switch (scenario) {
                case "ended", "node-ended" -> assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
                case "node-expired" -> table.updateOne(new Document("_id", MongoWorkloadClaimStore.id(nodeKey)),
                        new Document("$set", new Document("leaseUntil", new Date(1))));
                case "expired" -> table.updateOne(new Document("_id", MongoWorkloadClaimStore.id(KEY)),
                        new Document("$set", new Document("leaseUntil", new Date(1))));
                case "takeover" -> {
                    assertThat(claims.release(claims.read(KEY).orElseThrow().claim())).isTrue();
                    assertThat(claims.acquirePipeline(SCOPE, new WorkloadOwner("node-b", "boot-b"), 1, Duration.ofSeconds(30)).acquired()).isTrue();
                }
                case "checkpoint" -> assertThat(states.compareAndSwap("orders", 1, "RUNNING", AT)).isInstanceOf(CasOutcome.Applied.class);
                case "scope" -> replaceScope(f.database(), scope(2));
                case "missing-projection" -> SystemCollections.CACHE_PIPELINE_OBSERVATION.on(f.database()).deleteMany(new Document());
                case "retired" -> f.domain().retireBusiness(BUSINESS, "retire-terminal-test", ACTIVE);
                default -> { }
            }
            var before = snapshot(f.database());
            if (scenario.equals("scope") || scenario.equals("retired")) {
                assertCode(() -> f.domain().stoppedCheckpointUnchanged(SCOPE, checkpoint, original, ended, ACTIVE), IoError.CACHE_BUSINESS_FENCED);
            } else {
                assertThat(f.domain().stoppedCheckpointUnchanged(SCOPE, checkpoint, original, ended, ACTIVE))
                        .isEqualTo(scenario.equals("held") || scenario.equals("ended") || scenario.equals("node-held") || scenario.equals("node-ended"));
                if (scenario.equals("held") || scenario.equals("node-held") || scenario.equals("node-expired"))
                    assertThat(f.domain().stoppedCheckpointUnchanged(SCOPE, checkpoint, original, true, ACTIVE)).isFalse();
                if (scenario.equals("ended") || scenario.equals("node-ended"))
                    assertThat(f.domain().stoppedCheckpointUnchanged(SCOPE, checkpoint, original, false, ACTIVE)).isFalse();
            }
            assertThat(snapshot(f.database())).isEqualTo(before);
        });
    }

}
