package io.tapstate.app;

import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoCachePipelineRunProgressStore.Execution;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.control.core.ArtifactQueryService;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.PipelineCatalogItem;
import io.tapstate.control.core.PipelineCatalogService;
import io.tapstate.control.core.PipelineDraftService;
import io.tapstate.control.core.PipelineError;
import io.tapstate.control.core.PipelineLifecycleService;
import io.tapstate.control.core.PipelineObservationQueryService;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineRunProgress;
import io.tapstate.core.lifecycle.PipelineRunStage;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.FirstPipelineCreationResult;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraftStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelinePreparationInputs;
import io.tapstate.spi.store.PipelineRebuildRequest;
import io.tapstate.spi.store.PipelineRetirementRequest;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Concrete app orchestration over isolated CONFIG/CACHE replica sets. */
@RequiresDocker
class PipelineFirstStatePreparerIT {
    @Container private static final MongoDBContainer CONFIG = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    @Container private static final MongoDBContainer CACHE = new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final Runnable ACTIVE = () -> {};
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-10-18T08:00:00Z"), ZoneOffset.UTC);
    private static final WorkloadOwner OWNER = new WorkloadOwner("node-a", "boot-a");

    @Test void runProgressTracksTheStoredStartBeforeAnyCheckpointOrMetrics() {
        withFixture(false, f -> {
            var id = f.scope.pipelineId();
            var intents = f.configuration.intents();
            var preparations = f.configuration.preparations();
            var query = new NativePipelineRunProgressQuery(f.business(), intents, preparations, () -> true);
            String hash = CanonicalHash.of(f.configuration.artifacts().get(id).orElseThrow());
            var start = new DesiredState(id, PipelineState.RUNNING, hash);
            var inputs = new PipelinePreparationInputs(hash, Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, 0, start, inputs)).isTrue();

            var queued = query.find(id).orElseThrow().progress();
            assertThat(queued.active()).containsExactly(
                    new PipelineRunProgress.Activity(PipelineRunStage.WAITING_FOR_SCHEDULER, null));
            assertThat(f.state()).isNull();

            var pending = intents.pendingStart(id).orElseThrow();
            var issued = (FirstPipelineCreationResult.Issued) preparations.issueDeferred(pending, f.node);
            var preparing = query.find(id).orElseThrow().progress();
            assertThat(preparing.runId()).isEqualTo(queued.runId());
            assertThat(preparing.version()).isGreaterThan(queued.version());
            assertThat(preparing.active()).containsExactly(
                    new PipelineRunProgress.Activity(PipelineRunStage.RUN_RESOURCES_PREPARING, null));
            assertThat(f.state()).isNull();

            var cache = f.cache.admittedPipelinePreparations(f.business(), ACTIVE);
            var reservation = cache.reserveFirst(issued.creation(), TTL);
            var receipt = cache.seedDeferred(reservation, preparations, pending, CLOCK.instant());
            preparations.completeDeferred(pending, receipt);

            var prepared = query.find(id).orElseThrow().progress();
            assertThat(prepared.runId()).isEqualTo(queued.runId());
            assertThat(prepared.version()).isGreaterThan(preparing.version());
            assertThat(prepared.active()).isEmpty();
            assertThat(prepared.milestones()).containsExactly(
                    new PipelineRunProgress.Milestone(PipelineRunStage.START_ACCEPTED, null));
        });
    }

    @Test void runProgressRecoveryReadsTheSharedRowAndRejectsDelayedExecutionWrites() {
        withFixture(f -> {
            f.preparer(f.configuration, f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var owned = claims.acquirePipeline(f.scope, OWNER, 1, TTL).claim();
            var firstClaim = claims.advanceExecution(owned, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var firstFence = WorkloadClaimFence.from(firstClaim);
            var first = f.cache.pipelineRunProgress(f.scope, firstFence, ACTIVE);
            var seed = PipelineRunProgress.empty("first");
            var bind = Execution.BIND;
            var requireBound = Execution.REQUIRE_BOUND;
            assertThat(first.update(1, seed, bind, p -> p.reach(PipelineRunStage.ENGINE_RUNNING, CLOCK.instant()))).isTrue();
            try (var secondMember = MongoCacheDomain.connect(f.cacheConnection, Duration.ofSeconds(5), "run-progress-member-b")) {
                var reader = secondMember.pipelineRunProgress(f.scope, null, ACTIVE);
                assertThat(reader.latest().orElseThrow().progress().runId()).isEqualTo("first");
                assertThat(first.update(1, seed, requireBound, PipelineRunProgress::markRunFailed)).isTrue();
                var failed = reader.latest().orElseThrow().progress();
                assertThat(failed.awaitingMilestones()).isFalse();
                assertThat(failed.milestones()).extracting(PipelineRunProgress.Milestone::stage)
                        .containsExactly(PipelineRunStage.ENGINE_RUNNING);
                var secondClaim = claims.advanceExecution(firstClaim, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
                var secondFence = WorkloadClaimFence.from(secondClaim);
                var second = secondMember.pipelineRunProgress(f.scope, secondFence, ACTIVE);
                assertCode(() -> first.update(1, seed, requireBound,
                        p -> p.reach(PipelineRunStage.CDC_READY, CLOCK.instant())), IoError.WORKLOAD_CLAIM_FENCED);
                var secondSeed = PipelineRunProgress.empty("second");
                var waiting = PipelineRunStage.WAITING_FOR_CAPTURE;
                assertThat(second.update(2, secondSeed, bind, p -> p.enter(waiting, CLOCK.instant()))).isTrue();
                assertThat(first.update(1, seed, requireBound,
                        p -> p.reach(PipelineRunStage.INITIAL_LOAD_COMPLETED, CLOCK.instant()))).isFalse();
                var openAt = CLOCK.instant().plusSeconds(5);
                var desired = new DesiredState(f.scope.pipelineId(), PipelineState.RUNNING, "a".repeat(64));
                var lateOpen = new PipelineRunProgressEvents.Event(new PipelineIntentSnapshot(f.scope, 1, desired),
                        firstFence, waiting, PipelineRunProgressEvents.Edge.LEFT, openAt, 1);
                assertThat(first.update(1, seed, Execution.KEEP, lateOpen::applyTo)).isFalse();
                var latest = reader.latest().orElseThrow();
                assertThat(latest.startRevision()).isEqualTo(2);
                assertThat(latest.progress().runId()).isEqualTo("second");
                assertThat(latest.progress().milestones()).isEmpty();
                assertThat(latest.progress().active()).containsExactly(
                        new PipelineRunProgress.Activity(waiting, CLOCK.instant()));

                var open = new PipelineRunProgressEvents.Event(new PipelineIntentSnapshot(f.scope, 2, desired),
                        secondFence, waiting, PipelineRunProgressEvents.Edge.LEFT, openAt, 2);
                assertThat(second.update(2, secondSeed, Execution.KEEP, open::applyTo)).isTrue();
                var opened = reader.latest().orElseThrow().progress();
                assertThat(opened.active()).isEmpty();
                assertThat(opened.version()).isEqualTo(latest.progress().version() + 1);
                assertThat(second.update(2, secondSeed, Execution.KEEP, open::applyTo)).isTrue();
                assertThat(reader.latest().orElseThrow().progress()).isEqualTo(opened);
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"issued-live", "issued-expired", "unassigned", "complete-missing"})
    void keepingStopCanCancelDeferredPreparationBeforeTheCheckpointExists(String situation) {
        withFixture(false, f -> {
            var id = f.scope.pipelineId();
            var intentStore = f.configuration.intents();
            String hash = CanonicalHash.of(f.configuration.artifacts().get(id).orElseThrow());
            var start = new DesiredState(id, PipelineState.RUNNING, hash);
            var inputs = new PipelinePreparationInputs(hash, Map.of(), Map.of(), List.of());
            assertThat(intentStore.compareAndSetStart(f.scope, 0, start, inputs)).isTrue();
            var pending = intentStore.pendingStart(id).orElseThrow();
            var nodeClaims = f.cache.workloadClaims(f.business());
            var node = nodeClaims.read(f.node.key()).orElseThrow().claim();
            if (situation.equals("complete-missing")) {
                var preparer = new PipelineFirstStatePreparer(f.business(), f.configuration.preparations(),
                        f.cache.admittedPipelinePreparations(f.business(), ACTIVE), () -> Optional.of(f.node), ACTIVE, CLOCK, TTL);
                preparer.prepareDeferred(pending);
                assertThat(f.state()).isNotNull();
                assertThat(f.cacheDatabase.getCollection("pipeline_state").deleteOne(new Document("_id", id)).getDeletedCount()).isOne();
            } else if (situation.startsWith("issued")) {
                var issuance = (FirstPipelineCreationResult.Issued) f.configuration.preparations().issueDeferred(pending, f.node);
                var reservation = f.cache.admittedPipelinePreparations(f.business(), ACTIVE).reserveFirst(issuance.creation(), TTL);
                assertThat(reservation.phase()).isEqualTo(io.tapstate.spi.store.PipelineCachePreparations.Phase.RESERVED);
                assertThat(f.claim()).isNotNull();
            }
            if (situation.equals("issued-expired")) assertThat(nodeClaims.release(node)).isTrue();
            boolean leased = nodeClaims.read(f.node.key()).orElseThrow().leased();
            assertThat(leased).isEqualTo(!situation.equals("issued-expired"));
            assertThat(f.state()).isNull();
            var preparation = f.configuration.preparations().read(id).orElseThrow().phase();

            var bound = org.mockito.Mockito.mock(StorageRuntime.Bound.class);
            org.mockito.Mockito.when(bound.cache()).thenReturn(f.cache);
            org.mockito.Mockito.when(bound.preparation()).thenReturn(f.configuration.bindings().cachePreparation().orElseThrow());
            var port = new ThreeLayerStorePort(f.configuration, bound,
                    ignored -> {throw new AssertionError("Stop cannot issue preparation");},
                    (scope, captured) -> {throw new AssertionError("Stop cannot issue preparation");}, true);
            var service = new io.tapstate.control.core.PipelineLifecycleService(
                    new io.tapstate.control.core.ArtifactQueryService(port.artifacts()),
                    port.desired(), new io.tapstate.control.core.AuditGate(f.configuration.audit(), CLOCK), port.state()::read);
            var before = intentStore.load(id).orElseThrow();
            assertThat(before.intentRevision()).isOne();
            if (!situation.equals("complete-missing")) {
                assertThat(preparation).isEqualTo(situation.equals("unassigned")
                        ? PipelinePreparation.Phase.UNASSIGNED : PipelinePreparation.Phase.ISSUED);
                var stopped=service.stop("operator",id,false);
                assertThat(stopped.targetState()).isEqualTo(PipelineState.STOPPED);
                assertThat(intentStore.load(id).orElseThrow().intentRevision()).isEqualTo(2);
                assertThat(intentStore.pendingStart(id)).isEmpty();
                assertThat(f.state()).isNull();
                var artifacts = new io.tapstate.control.core.ArtifactQueryService(port.artifacts());
                var catalog = new io.tapstate.control.core.PipelineCatalogService(artifacts,
                        new io.tapstate.control.core.PipelineDraftService(org.mockito.Mockito.mock(io.tapstate.spi.store.PipelineDraftStore.class)),
                        new io.tapstate.control.core.PipelineObservationQueryService(artifacts, port.observations()), port);
                var detail = catalog.find(id).orElseThrow();
                assertThat(detail.status().displayState()).isEqualTo(io.tapstate.control.core.PipelineCatalogItem.UiState.NOT_STARTED);
                assertThat(detail.status().state()).isEqualTo(io.tapstate.control.core.PipelineCatalogItem.DisplayState.NEW);
                assertThat(detail.status().stopState()).isNull();
                assertThat(catalog.list()).containsExactly(detail);
            } else {
                assertThat(preparation).isEqualTo(PipelinePreparation.Phase.COMPLETE);
                Throwable cause=org.assertj.core.api.Assertions.catchThrowable(() -> service.stop("operator",id,false));
                assertThat(cause).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(error.args()).containsEntry("id",id).containsEntry("field","checkpoint");
                });
                assertThat(intentStore.load(id)).contains(before);
                assertThat(f.state()).isNull();
            }
        });
    }

    @Test void writerObtainsFreshProofWhenItsMatchingMongoReadingIsSpentInFlight() {
        withFixture(f -> {
            f.preparer(f.configuration, f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var shortClaim = claims.acquirePipeline(f.scope, OWNER, 1, Duration.ofSeconds(8)).claim();
            var original = claims.advanceExecution(shortClaim, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var fence = new ExecutionFence(f.scope, WorkloadClaimFence.from(original));
            var clock = new java.util.concurrent.atomic.AtomicLong();
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            var delayed = org.mockito.Mockito.mock(io.tapstate.spi.store.WorkloadClaimStore.class);
            org.mockito.Mockito.when(delayed.readPipeline(f.scope)).thenAnswer(call -> {
                var received = claims.readPipeline(f.scope).orElseThrow();
                int attempt = reads.incrementAndGet();
                assertThat(WorkloadClaimFence.from(received.claim())).isEqualTo(WorkloadClaimFence.from(original));
                if (attempt == 1) {
                    assertThat(received.leaseRemaining()).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(8));
                    var renewed = claims.renew(original, TTL).orElseThrow();
                    assertThat(WorkloadClaimFence.from(renewed)).isEqualTo(WorkloadClaimFence.from(original));
                    assertThat(renewed.leaseUntil()).isAfter(received.claim().leaseUntil());
                    clock.addAndGet(received.leaseRemaining().toNanos() + 1);
                }
                return Optional.of(received);
            });
            try (var authorization = ExecutionAuthorization.scoped(f.business(), delayed,
                    Duration.ofSeconds(10), clock::get, () -> true)) {
                assertThat(authorization.require(fence)).isEqualTo(WorkloadClaimFence.from(original));
                assertThat(reads).hasValue(2);
            }
        });
    }

    @Test void unpreparedAuthoringModelsAreRetiredWithoutInventingExecutionHistory() {
        withFixture(f -> {
            var models = f.cache.unpreparedPipelineDerivedSchemas(f.scope, f.node, () -> {
                if (f.configuration.pipelineStates().read("flow").orElseThrow().phase() != io.tapstate.spi.store.PipelineStateMapping.Phase.ACTIVE
                        || f.configuration.preparations().read("flow").orElseThrow().phase() != PipelinePreparation.Phase.UNASSIGNED) throw fenced();
            });
            models.record("flow", "source.orders", Map.of("id", "INT64 NULL"), "source", "discovery", "test");
            var old = f.configuration.intents().load("flow").orElseThrow();
            f.configuration.intents().compareAndSet(f.scope, old.intentRevision(), new DesiredState("flow", PipelineState.STOPPED, old.desired().revision()));
            var pipeline = f.configuration.artifacts().get("flow").orElseThrow();
            var request = new io.tapstate.spi.store.PipelineRetirementRequest(UUID.randomUUID().toString(), f.scope, CanonicalHash.of(pipeline), Optional.empty());
            var original = f.configuration.retirements().begin(request);
            var receipt = f.cache.pipelineRetirements(f.business(), ACTIVE).retire(original, f.node, Optional.empty());
            f.configuration.retirements().complete(receipt);
            assertThat(f.configuration.artifacts().get("flow")).isEmpty();
            assertThat(f.cacheDatabase.getCollection("derived_schemas").countDocuments()).isZero();
            assertThat(f.claim()).isNull(); assertThat(f.state()).isNull();
            f.configuration.artifacts().create(pipeline);
            var next = new PipelineIntentScope(f.scope.clusterId(), f.scope.bindingVersion(), f.scope.cacheIncarnation(), "flow", 2);
            var proof = f.configuration.authoringModels(next);
            var reused = f.cache.unpreparedPipelineDerivedSchemas(proof, f.node, ACTIVE);
            reused.record("flow", "source.orders", Map.of("id", "INT64 NULL"), "source", "discovery", "test");
            assertThat(reused.latest("flow", "source.orders")).isPresent();
            assertThat(f.claim()).isNull(); assertThat(f.state()).isNull();
            assertCode(() -> f.cache.unpreparedPipelineDerivedSchemas(next, f.node, ACTIVE)
                    .record("flow", "other", Map.of("id", "INT64 NULL"), "source", "discovery", "test"), IoError.CACHE_BUSINESS_FENCED);
            f.preparer(f.configuration, f.cache).prepare(next);
            assertThat(f.cache.pipelineDerivedSchemas(next).latest("flow", "source.orders")).isPresent();
            assertThatThrownBy(() -> reused.record("flow", "late", Map.of(), "source", "discovery", "test")).isInstanceOf(TapstateException.class);
        });
    }

    @Test void anotherNodesRetirementCannotPassTheLastAuthoringGuardAndLeaveALateModel() {
        withFixture(f -> {
            var old = f.configuration.intents().load("flow").orElseThrow();
            f.configuration.intents().compareAndSet(f.scope, old.intentRevision(), new DesiredState("flow", PipelineState.STOPPED, old.desired().revision()));
            var owner = new WorkloadOwner("node-b", "boot-b");
            var other = WorkloadClaimFence.from(f.cache.workloadClaims(f.business()).acquire(
                    new WorkloadClaimKey(f.scope.clusterId(), WorkloadClaimType.NODE_SESSION, owner.nodeId()), owner, 1, TTL).claim());
            var staged = new java.util.concurrent.CountDownLatch(1); var release = new java.util.concurrent.CountDownLatch(1);
            var begun = new java.util.concurrent.CountDownLatch(1); var checks = new java.util.concurrent.atomic.AtomicInteger();
            var models = f.cache.unpreparedPipelineDerivedSchemas(f.scope, f.node, () -> {
                if (f.configuration.pipelineStates().read("flow").orElseThrow().phase() != io.tapstate.spi.store.PipelineStateMapping.Phase.ACTIVE
                        || f.configuration.preparations().read("flow").orElseThrow().phase() != PipelinePreparation.Phase.UNASSIGNED) throw fenced();
                if (checks.incrementAndGet() == 3) {
                    staged.countDown();
                    try { if (!release.await(15, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("authoring cut timed out"); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                }
            });
            var request = new io.tapstate.spi.store.PipelineRetirementRequest(UUID.randomUUID().toString(), f.scope,
                    CanonicalHash.of(f.configuration.artifacts().get("flow").orElseThrow()), Optional.empty());
            try (var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
                var writing = workers.submit(() -> models.record("flow", "source.orders", Map.of("id", "INT64 NULL"), "source", "discovery", "test"));
                try {
                    assertThat(staged.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    var retiring = workers.submit(() -> {
                        var original = f.configuration.retirements().begin(request); begun.countDown();
                        return f.cache.pipelineRetirements(f.business(), ACTIVE).retire(original, other, Optional.empty());
                    });
                    assertThat(begun.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                    assertThatThrownBy(() -> retiring.get(2, java.util.concurrent.TimeUnit.SECONDS)).isInstanceOf(java.util.concurrent.TimeoutException.class);
                    release.countDown();
                    assertThatThrownBy(() -> writing.get(5, java.util.concurrent.TimeUnit.SECONDS)).isInstanceOf(java.util.concurrent.ExecutionException.class);
                    var receipt = retiring.get(10, java.util.concurrent.TimeUnit.SECONDS);
                    f.configuration.retirements().complete(receipt);
                    assertThat(f.cacheDatabase.getCollection("derived_schemas").countDocuments()).isZero();
                    assertThat(f.claim()).isNull(); assertThat(f.state()).isNull();
                } finally { release.countDown(); }
            }
        });
    }

    @Test void theAppPreparerConsumesConcretePrivateGrantAndReceiptAcrossTwoInstances() {
        withFixture(f -> {
            long revision = f.version();
            var complete = f.preparer(f.configuration, f.cache).prepare(f.scope);
            assertThat(complete.phase()).isEqualTo(PipelinePreparation.Phase.COMPLETE);
            assertThat(f.configuration.intents().loadForActuation("flow")).isPresent();
            assertThat(f.cache.pipelineStates(f.scope).read("flow").orElseThrow().stateJson()).isEqualTo("NEW");
            assertThat(f.state()).containsEntry("epoch", 0L).containsEntry("runtimeWriteFence", 1L);
            assertThat(f.claim()).containsEntry("claimGeneration", 1L).containsEntry("executionGeneration", 0L);
            assertThat(f.version()).isEqualTo(revision);
            assertThat(f.configDatabase.listCollectionNames().into(new ArrayList<>())).doesNotContain("pipeline_state", "workload_claims");
            assertThat(f.cacheDatabase.listCollectionNames().into(new ArrayList<>())).doesNotContain("operator_generations", "pipeline_intents");
            // COMPLETE is historical preparation status, never proof that lost CACHE state is healthy.
            f.cacheDatabase.getCollection("pipeline_state").deleteMany(new Document());
            f.cacheDatabase.getCollection("workload_claims").deleteOne(f.pipelineFilter());
            var missing = f.snapshot();
            assertThat(f.preparer(f.configuration, f.cache).prepare(f.scope)).isEqualTo(complete);
            assertCode(() -> f.cache.workloadClaims(f.business()).acquirePipeline(f.scope, OWNER, 1, TTL), IoError.DOCUMENT_UNREADABLE);
            assertThat(f.snapshot()).isEqualTo(missing);
        });
    }

    @Test void aDeferredStartResumesAfterIssuanceWithoutAnInMemoryGrant() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var original = intents.load("flow").orElseThrow();
            var inputs = new PipelinePreparationInputs(original.desired().revision(), Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, original.intentRevision(), original.desired(), inputs)).isTrue();
            var pending = intents.pendingStart("flow").orElseThrow();
            assertThat(intents.loadForActuation("flow")).isEmpty();
            var abandoned = ((FirstPipelineCreationResult.Issued) f.configuration.preparations().issueDeferred(pending, f.node)).creation().preparation();
            assertThat(f.claim()).isNull();
            assertThat(f.state()).isNull();

            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster-a")) {
                var other = new WorkloadOwner("node-b", "boot-b");
                var lease = f.cache.workloadClaims(f.business()).acquire(
                        new WorkloadClaimKey("cluster-a", WorkloadClaimType.NODE_SESSION, other.nodeId()), other, 1, TTL).claim();
                var preparer = new PipelineFirstStatePreparer(f.business(), reopened.preparations(),
                        f.cache.admittedPipelinePreparations(f.business(), ACTIVE),
                        () -> Optional.of(WorkloadClaimFence.from(lease)), ACTIVE, CLOCK, TTL);
                var recovered = reopened.intents().pendingStart("flow").orElseThrow();
                preparer.prepareDeferred(recovered);
                assertThat(reopened.preparations().read("flow").orElseThrow().preparationId()).isEqualTo(abandoned.preparationId());
                assertThat(reopened.intents().loadForActuation("flow")).contains(recovered.intent());
                assertThat(f.state()).isNotNull();
            }
        });
    }

    @Test void aSupersededDeferredIntentCannotIssueOrReportAgainstItsReplacement() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var original = intents.load("flow").orElseThrow();
            var inputs = new PipelinePreparationInputs(original.desired().revision(), Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, original.intentRevision(), original.desired(), inputs)).isTrue();
            var pending = intents.pendingStart("flow").orElseThrow();
            assertThat(intents.compareAndSet(f.scope, pending.intent().intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, inputs.pipelineHash()))).isTrue();
            assertCode(() -> f.configuration.preparations().issueDeferred(pending, f.node), IoError.PIPELINE_INTENT_FENCED);
            intents.failStart(pending, IoError.DOCUMENT_UNREADABLE);
            assertThat(intents.pendingStart("flow")).isEmpty();
            assertThat(intents.loadForActuation("flow")).isEmpty();
            assertThat(f.configuration.pipelineDisplayHeaders(List.of("flow"), true).get("flow").startFailure()).isEmpty();
            assertThat(f.claim()).isNull();
        });
    }

    @Test void aCancelledDeferredStartCannotSeedItsAlreadyReservedCheckpoint() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var original = intents.load("flow").orElseThrow();
            var inputs = new PipelinePreparationInputs(original.desired().revision(), Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, original.intentRevision(), original.desired(), inputs)).isTrue();
            var pending = intents.pendingStart("flow").orElseThrow();
            var config = f.configuration.preparations();
            var cache = f.cache.admittedPipelinePreparations(f.business(), ACTIVE);
            var issued = (FirstPipelineCreationResult.Issued) config.issueDeferred(pending, f.node);
            var reservation = cache.reserveFirst(issued.creation(), TTL);
            assertThat(intents.compareAndSet(f.scope, pending.intent().intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, inputs.pipelineHash()))).isTrue();
            assertCode(() -> cache.seedDeferred(reservation, config, pending, CLOCK.instant()), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.state()).isNull();
            assertThat(intents.loadForActuation("flow")).isEmpty();
        });
    }

    @Test void aFailedDeferredStartIsVisibleAndCannotBeActuated() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var original = intents.load("flow").orElseThrow();
            var inputs = new PipelinePreparationInputs(original.desired().revision(), Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, original.intentRevision(), original.desired(), inputs)).isTrue();
            var pending = intents.pendingStart("flow").orElseThrow();
            intents.failStart(pending, IoError.DOCUMENT_UNREADABLE);
            assertThat(f.configuration.pipelineDisplayHeaders(List.of("flow"), true).get("flow").startFailure())
                    .contains(IoError.DOCUMENT_UNREADABLE);
            assertThat(intents.pendingStart("flow")).isEmpty();
            assertThat(intents.loadForActuation("flow")).isEmpty();
        });
    }

    @Test void deferredStartDiagnosticsSurviveReopenAndDoNotCarryOverToRetry() {
        withFixture(f -> {
            var intents = f.configuration.intents();
            var original = intents.load("flow").orElseThrow();
            var inputs = new PipelinePreparationInputs(original.desired().revision(), Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, original.intentRevision(), original.desired(), inputs)).isTrue();
            var pending = intents.pendingStart("flow").orElseThrow();
            var fields = Map.<String, Object>of("id", "doc-42", "field", "revision");
            var driver = ConvergenceDriver.scoped(null,
                    org.mockito.Mockito.mock(io.tapstate.runtime.scheduler.ObservationPublisher.class),
                    null, null, () -> true, PipelineActuationOwnership.single(),
                    new ConvergenceDriver.ScopedPorts(intents, f.cache, ACTIVE, pass -> null, pass -> null,
                            ignored -> {}, PipelineAlertFeed.none(), start -> {
                                throw new TapstateException(IoError.DOCUMENT_UNREADABLE, fields, null);
                            }, null));
            driver.reconcile();
            var rows = f.configDatabase.getCollection("pipeline_intents");
            var filter = new Document("_id", "flow");
            assertThat(rows.find(filter).first()).containsEntry("startFailureParams", new Document(fields));

            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster-a")) {
                var bound = org.mockito.Mockito.mock(StorageRuntime.Bound.class);
                org.mockito.Mockito.when(bound.preparation()).thenReturn(reopened.bindings().cachePreparation().orElseThrow());
                var port = new ThreeLayerStorePort(reopened, bound, ignored -> {}, (scope, captured) -> {}, true);
                var failure = port.observations().read("flow").orElseThrow().failure();
                assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
                assertThat(failure.params()).isEqualTo(fields);
                assertThat(port.pipelineCatalogStates(List.of("flow")).get("flow").observation().orElseThrow().failure())
                        .isEqualTo(failure);

                var retry = reopened.intents();
                var failed = retry.load("flow").orElseThrow();
                assertThat(retry.compareAndSetStart(f.scope, failed.intentRevision(), failed.desired(), inputs)).isTrue();
                assertThat(rows.find(filter).first()).doesNotContainKeys("startFailure", "startFailureParams");
                assertThat(port.observations().read("flow")).isEmpty();
                intents.failStart(pending, IoError.DOCUMENT_UNREADABLE, fields);
                assertThat(retry.pendingStart("flow")).isPresent();
                retry.failStart(retry.pendingStart("flow").orElseThrow(), IoError.DOCUMENT_UNREADABLE);
                assertThat(rows.find(filter).first()).containsEntry("startFailure", "DOCUMENT_UNREADABLE")
                        .doesNotContainKey("startFailureParams");
                var historical = port.observations().read("flow").orElseThrow().failure();
                assertThat(historical.code()).isEqualTo(failure.code());
                assertThat(historical.params()).isEmpty();
            }
        });
    }

    @Test void aCarriedStartReportsVersionConflictAfterItsClearCommits() {
        withFixture(f -> {
            var scope = f.scope;
            String id = scope.pipelineId();
            f.preparer(f.configuration, f.cache).prepare(scope);
            var claims = f.cache.workloadClaims(f.business());
            var originalClaim = claims.readPipeline(scope).orElseThrow().claim();
            var execution = claims.advanceExecution(originalClaim, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var bound = mock(StorageRuntime.Bound.class);
            when(bound.cache()).thenReturn(f.cache);
            when(bound.preparation()).thenReturn(f.configuration.bindings().cachePreparation().orElseThrow());
            var port = new ThreeLayerStorePort(f.configuration, bound, (fixed, revision, inputs) -> {
                throw new AssertionError("The carried Start must finish the clear before preparing");
            });
            var desired = port.desired();
            var artifacts = port.artifacts();
            var intents = f.configuration.intents();
            var rebuilds = f.configuration.rebuilds();
            var original = intents.load(id).orElseThrow();
            long epoch = port.state().readForArtifactChange(id, id).orElseThrow().epoch();
            var replacement = new PipelineResource(id, new Metadata(Map.of(), "Edited after the clear"), List.of(),
                    null, null, null, null, null);
            String originalHash = original.desired().revision();
            String replacementHash = CanonicalHash.of(replacement);
            var pipeline = (PipelineResource) artifacts.get(id).orElseThrow();

            var beforeClear = desired.readForClearingStop(id);
            assertThat(beforeClear.prepared()).isTrue();
            assertThat(rebuilds.isUnstartedClearSuccessor(original)).isFalse();
            assertThatThrownBy(() -> desired.commitClearingStop(
                    new DesiredState(id, PipelineState.STOPPED, replacementHash, true), beforeClear))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(PipelineError.VERSION_CONFLICT));
            var clear = new DesiredState(id, PipelineState.STOPPED, originalHash, true);
            assertThat(desired.commitClearingStop(clear, beforeClear)).isTrue();
            assertCode(() -> desired.commitClearingStop(clear, beforeClear), IoError.WORKLOAD_CLAIM_FENCED);
            var stopped = desired.readForStart(id);
            var driftedStart = new DesiredState(id, PipelineState.RUNNING, replacementHash, true, null, true, epoch);
            assertThatThrownBy(() -> desired.saveStart(driftedStart, stopped)).isInstanceOfSatisfying(
                    TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(PipelineError.VERSION_CONFLICT));
            var start = new DesiredState(id, PipelineState.RUNNING, originalHash, true, null, true, epoch);
            desired.saveStart(start, stopped);
            var carried = intents.load(id).orElseThrow();
            assertThat(carried.desired()).isEqualTo(start);
            var target = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(),
                    id, scope.stateGeneration() + 1);
            var pending = rebuilds.begin(new PipelineRebuildRequest("clear-before-start", carried,
                    WorkloadClaimFence.from(execution), epoch, PipelinePreparationInputs.of(target, pipeline, Map.of(), Map.of())));
            assertCode(() -> desired.startEntry(id), IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertCode(() -> desired.readForRetainedTransition(id), IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertCode(() -> port.state().readForArtifactChange(id, "source"), IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
            assertCode(() -> desired.readForClearingStop(id), IoError.WORKLOAD_CLAIM_FENCED);
            assertCode(() -> artifacts.replace(id, originalHash, replacement), IoError.CLEARING_PIPELINE_INPUT_CONFLICT);

            var receipt = f.cache.pipelineRebuilds(f.business(), ACTIVE).prepare(pending, f.node, TTL, CLOCK.instant());
            var completion = rebuilds.complete(receipt);
            assertThat(completion.scope()).isEqualTo(target);
            var successor = intents.load(id).orElseThrow();
            assertThat(successor.scope()).isEqualTo(target);
            assertThat(successor.desired().purgeState()).isFalse();
            assertThat(rebuilds.isUnstartedClearSuccessor(original)).isFalse();
            assertThat(artifacts.replace(id, originalHash, replacement)).isEqualTo(ArtifactMutation.REPLACED);
            var pass = new PipelineConvergencePass(successor, receipt.claim(), f.cache, ACTIVE);
            var dag = new StoreBackedDagSource(port);
            assertThatThrownBy(() -> dag.prepareStart(pass, "default")).isInstanceOfSatisfying(
                    TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.CLEARED_PIPELINE_START_VERSION_CONFLICT);
                        assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(
                                Map.of("pipeline", id, "requested", originalHash, "latest", replacementHash));
                    });
            assertThat(intents.load(id)).contains(successor);
            assertThat(rebuilds.completed(pending.request())).contains(completion);
        });
    }

    @Test void clearingStopSettlesAfterFailedUnassignedFirstStart() {
        withFixture(false, f -> {
            var id = f.scope.pipelineId();
            var intents = f.configuration.intents();
            var bound = mock(StorageRuntime.Bound.class);
            when(bound.cache()).thenReturn(f.cache);
            when(bound.preparation()).thenReturn(f.configuration.bindings().cachePreparation().orElseThrow());
            var port = new ThreeLayerStorePort(f.configuration, bound,
                    ignored -> { throw new AssertionError("Unexpected synchronous preparation"); },
                    (scope, inputs) -> { throw new AssertionError("Unexpected synchronous preparation"); }, true);
            var artifacts = new ArtifactQueryService(port.artifacts());
            var observations = new PipelineObservationQueryService(artifacts, port.observations());
            var catalog = new PipelineCatalogService(artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)),
                    observations, port);
            var lifecycle = new PipelineLifecycleService(artifacts, port.desired(),
                    new AuditGate(f.configuration.audit(), CLOCK), port.state()::read);

            var rebuildStore = f.configuration.rebuilds();
            var noteRetirement = new PipelinePrivateNoteRetirement(f.configuration.requiredNotes(), rebuildStore,
                    (notes, config, purpose, cluster, guard) -> { throw new AssertionError("Unexpected connector release"); });
            var rebuilds = new PipelineRebuildCoordinator(new PipelineRebuildCoordinator.Stores(
                    f.configuration.artifacts(), f.cache.schemas(f.business(), ACTIVE), f.cache,
                    f.cache.srs(f.business(), ACTIVE).consumers(), rebuildStore, f.cache.pipelineRebuilds(f.business(), ACTIVE), f.configuration.keyMoveWindows()),
                    noteRetirement, () -> f.node, ACTIVE, (request, manifest) -> {}, TTL, CLOCK);
            var resumeResults = new ArrayList<Boolean>();
            var membership = mock(ClusterMembershipGate.class);
            when(membership.businessEligible()).thenReturn(true);
            var ownership = PipelineActuationOwnership.nodeBacked(f.business(), f.node, membership,
                    new ClusterWorkloadClaims(f.cache.workloadClaims(f.business()), membership),
                    TTL, Duration.ofSeconds(10), System::nanoTime);
            var ports = new ConvergenceDriver.ScopedPorts(intents, f.cache, ACTIVE,
                    pass -> { throw new AssertionError("Unexpected runtime actuation"); }, pass -> null,
                    ignored -> {}, PipelineAlertFeed.none(), pending -> {
                        throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", id, "field", "revision"), null);
                    }, pipelineId -> intents.load(pipelineId)
                            .filter(intent -> !intent.deleted() && PipelineRebuildCoordinator.clearsPrivateCapture(intent.desired()))
                            .ifPresent(intent -> {
                                try (var ignored = ownership.enterPass(intent.scope())) {
                                    resumeResults.add(rebuilds.resume(intent.scope(), Optional.empty()).isPresent());
                                }
                            }));
            try (var driver = ConvergenceDriver.scoped(null, mock(ObservationPublisher.class), null, null,
                    () -> true, ownership, ports)) {
                var entry = port.desired().startEntry(id).orElseThrow();
                String hash = CanonicalHash.of(entry.pipeline());
                var captured = new DesiredStore.StartPreparation(f.scope,
                        new PipelinePreparationInputs(hash, Map.of(), Map.of(), List.of()));
                port.desired().saveStart(new DesiredState(id, PipelineState.RUNNING, hash), entry.intent(), Optional.of(captured));
                driver.reconcile();
                assertThat(port.observations().read(id).orElseThrow().failure().code())
                        .isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
                assertThat(f.configuration.preparations().read(id).orElseThrow().phase())
                        .isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
                assertThat(f.state()).isNull();

                var prior = intents.load(id).orElseThrow();
                assertThat(lifecycle.stop("operator", id, true).targetState()).isEqualTo(PipelineState.STOPPED);
                var clearing = intents.load(id).orElseThrow();
                assertCode(() -> f.configuration.preparations().issueFirstCreate(f.scope, f.node, captured.inputs(),
                        prior.intentRevision()), IoError.PIPELINE_INTENT_FENCED);
                assertCode(() -> f.configuration.preparations().issueFirstCreate(f.scope, f.node, captured.inputs(),
                        clearing.intentRevision()), IoError.PIPELINE_INTENT_FENCED);
                driver.reconcile();
                driver.reconcile();

                var detail = catalog.find(id).orElseThrow();
                assertThat(catalog.list()).containsExactly(detail);
                var intent = intents.load(id).orElseThrow();
                var preparation = f.configuration.preparations().read(id).orElseThrow();
                var mapping = f.configuration.pipelineStates().read(id).orElseThrow();
                assertThat(detail.status())
                        .as("Clearing Stop after two reconciliation passes: purgeState=%s, preparation=%s, mapping=%s, "
                                        + "checkpointExists=%s, actuationAdmitted=%s, pendingStart=%s, resumedRebuilds=%s",
                                intent.desired().purgeState(), preparation.phase(), mapping.phase(), f.state() != null,
                                intents.loadForActuation(id).isPresent(), intents.pendingStart(id).isPresent(), resumeResults)
                        .matches(status -> status.displayState() != PipelineCatalogItem.UiState.STOPPING
                                        && status.stopState() != PipelineCatalogItem.StopState.CLEARING,
                                "the clearing Stop has settled");
                assertThat(detail.status().displayState()).isEqualTo(PipelineCatalogItem.UiState.STOPPED);
                assertThat(detail.status().stopState()).isEqualTo(PipelineCatalogItem.StopState.CLEARED);
                assertThat(detail.status().state()).isEqualTo(PipelineCatalogItem.DisplayState.NEW);
                assertThat(detail.status().failure()).isNull();
                assertThat(intent.intentRevision()).isEqualTo(clearing.intentRevision() + 1);
                assertThat(intent.desired().purgeState()).isFalse();
                assertThat(mapping.stateGeneration()).isEqualTo(clearing.scope().stateGeneration());
                assertThat(preparation.phase()).isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
                assertThat(f.state()).isNull();
                assertThat(f.claim()).isNull();
                try (var reopened = MongoConfigurationDomain.open(f.settings, f.scope.clusterId())) {
                    assertThat(reopened.intents().firstClearResult(clearing, Duration.ofSeconds(5)))
                            .contains(io.tapstate.spi.store.PipelineIntentStore.FirstClearResult.CLEARED);
                    assertThat(reopened.preparations().issueFirstCreate(f.scope, f.node, captured.inputs(), intent.intentRevision()))
                            .isInstanceOf(FirstPipelineCreationResult.Issued.class);
                }
            }
        });
    }

    @Test void anIssuedFirstStartCannotBeClearedAsNeverPrepared() {
        withFixture(false, f -> {
            var id = f.scope.pipelineId();
            var intents = f.configuration.intents();
            String hash = CanonicalHash.of(f.configuration.artifacts().get(id).orElseThrow());
            var start = new DesiredState(id, PipelineState.RUNNING, hash);
            var inputs = new PipelinePreparationInputs(hash, Map.of(), Map.of(), List.of());
            assertThat(intents.compareAndSetStart(f.scope, 0, start, inputs)).isTrue();
            var pending = intents.pendingStart(id).orElseThrow();
            var preparation = f.configuration.preparations();
            assertThat(preparation.issueDeferred(pending, f.node)).isInstanceOf(FirstPipelineCreationResult.Issued.class);
            var retained = preparation.read(id).orElseThrow();
            var stop = new DesiredState(id, PipelineState.STOPPED, hash, true);
            assertCode(() -> intents.compareAndSet(f.scope, pending.intent().intentRevision(), stop),
                    IoError.PIPELINE_CLEAR_UNPROVEN);
            assertThat(preparation.read(id)).contains(retained);
            assertThat(intents.load(id)).contains(pending.intent());
            assertThat(f.state()).isNull();

            // Model an accepted Stop left by a writer from before the feature was enabled.
            var schemas = f.configDatabase.getCollection("schema_migrations");
            var schema = schemas.find(new Document("_id", "config")).first();
            schemas.updateOne(new Document("_id", "config"), new Document("$set", new Document("installedVersion", 2))
                    .append("$unset", new Document("firstClearingStop", "").append("componentVersion", "")
                                .append("builderConversations", "").append("conversationBaseVersion", "")));
            assertThat(intents.compareAndSet(f.scope, pending.intent().intentRevision(), stop)).isTrue();
            var historical = intents.load(id).orElseThrow();
            assertThat(intents.pendingFirstClear(id)).isEmpty();
            schemas.replaceOne(new Document("_id", "config"), schema);
            assertThat(intents.pendingFirstClear(id).orElseThrow().issued()).isTrue();
            intents.completeFirstClear(historical, true);
            assertThat(intents.firstClearResult(historical, Duration.ofSeconds(5)))
                    .contains(io.tapstate.spi.store.PipelineIntentStore.FirstClearResult.UNPROVEN);
            assertThat(preparation.read(id)).contains(retained);
            assertThat(intents.load(id)).contains(historical);
        });
    }

    @Test void contradictoryCacheStateLeavesTheFirstClearUnproven() {
        withFixture(f -> {
            var id = f.scope.pipelineId();
            var intents = f.configuration.intents();
            var initial = intents.load(id).orElseThrow();
            var stop = new DesiredState(id, PipelineState.STOPPED, initial.desired().revision(), true);
            assertThat(intents.compareAndSet(f.scope, initial.intentRevision(), stop)).isTrue();
            var clearing = intents.load(id).orElseThrow();
            var states = SystemCollections.CACHE_PIPELINE_STATE.on(f.cacheDatabase);
            var contradictory = new Document("_id", id);
            states.insertOne(contradictory);
            var ports = new ConvergenceDriver.ScopedPorts(intents, f.cache, ACTIVE,
                    pass -> { throw new AssertionError("Unexpected runtime actuation"); }, pass -> null, ignored -> {});
            var membership = mock(ClusterMembershipGate.class);
            when(membership.businessEligible()).thenReturn(true);
            var ownership = PipelineActuationOwnership.nodeBacked(f.business(), f.node, membership,
                    new ClusterWorkloadClaims(f.cache.workloadClaims(f.business()), membership),
                    TTL, Duration.ofSeconds(10), System::nanoTime);
            try (var driver = ConvergenceDriver.scoped(null, mock(ObservationPublisher.class), null, null,
                    () -> true, ownership, ports)) {
                driver.reconcile();
                driver.reconcile();
            }

            assertThat(intents.firstClearResult(clearing, Duration.ofSeconds(5)))
                    .contains(PipelineIntentStore.FirstClearResult.UNPROVEN);
            assertThat(intents.load(id)).contains(clearing);
            assertThat(states.find(contradictory).first()).isEqualTo(contradictory);
            assertThat(f.configuration.preparations().read(id).orElseThrow().phase())
                    .isEqualTo(PipelinePreparation.Phase.UNASSIGNED);
            assertCode(() -> intents.compareAndSet(f.scope, clearing.intentRevision(), initial.desired()),
                    IoError.PIPELINE_CLEAR_UNPROVEN);
            var bound = mock(StorageRuntime.Bound.class);
            when(bound.cache()).thenReturn(f.cache);
            when(bound.preparation()).thenReturn(f.configuration.bindings().cachePreparation().orElseThrow());
            var port = new ThreeLayerStorePort(f.configuration, bound, (scope, revision, inputs) -> {
                throw new AssertionError("Unexpected synchronous preparation");
            });
            var artifacts = new ArtifactQueryService(port.artifacts());
            var observations = new PipelineObservationQueryService(artifacts, port.observations());
            var catalog = new PipelineCatalogService(artifacts, new PipelineDraftService(mock(PipelineDraftStore.class)),
                    observations, port);
            var status = catalog.find(id).orElseThrow().status();
            assertThat(status.displayState()).isEqualTo(PipelineCatalogItem.UiState.FAILED);
            assertThat(status.failure().code()).isEqualTo(IoError.PIPELINE_CLEAR_UNPROVEN.code());
        });
    }

    @Test void aFirstClearReceiptOnlyAdmitsDeletionForItsOriginalStop() {
        withFixture(f -> {
            var id = f.scope.pipelineId();
            var intents = f.configuration.intents();
            var initial = intents.load(id).orElseThrow();
            var stop = new DesiredState(id, PipelineState.STOPPED, initial.desired().revision(), true);
            assertThat(intents.compareAndSet(f.scope, initial.intentRevision(), stop)).isTrue();
            var clearing = intents.load(id).orElseThrow();
            var request = new PipelineRetirementRequest("delete-after-clear", f.scope, stop.revision(), Optional.empty());
            f.cache.requireUnpreparedPipelineAbsent(f.scope, ACTIVE);
            intents.completeFirstClear(clearing, true);
            var settled = intents.load(id).orElseThrow();
            assertThat(intents.firstClearResult(clearing, Duration.ofSeconds(5)))
                    .contains(PipelineIntentStore.FirstClearResult.CLEARED);

            var anotherStop = new PipelineIntentSnapshot(f.scope, initial.intentRevision(), stop);
            assertCode(() -> f.configuration.retirements().beginAfterFirstClear(request, settled, anotherStop),
                    IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.configuration.pipelineStates().read(id).orElseThrow().phase())
                    .isEqualTo(PipelineStateMapping.Phase.ACTIVE);
            assertThat(f.configuration.retirements().beginAfterFirstClear(request, settled, clearing).request())
                    .isEqualTo(request);
            assertThat(f.configuration.pipelineStates().read(id).orElseThrow().phase())
                    .isEqualTo(PipelineStateMapping.Phase.RETIRING);
        });
    }

    @Test void reopeningClientsCannotReissueAnAuthorityWhoseCacheHistoryIsAbsent() {
        withFixture(f -> {
            var issued = f.configuration.preparations().issueFirstCreate(f.scope, f.node);
            assertThat(issued).isInstanceOf(FirstPipelineCreationResult.Issued.class);
            var before = f.snapshot(); var mapping = f.configDatabase.getCollection("operator_generations").find().first();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster-a");
                 var cache = MongoCacheDomain.connect(f.cacheConnection, Duration.ofSeconds(5), "reopened-test")) {
                assertCode(() -> f.preparer(reopened, cache).prepare(f.scope), IoError.PIPELINE_STATE_REBUILD_REQUIRED);
                assertThat(reopened.preparations().issueFirstCreate(f.scope, f.node)).isInstanceOf(FirstPipelineCreationResult.AlreadyIssued.class);
            }
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(f.configDatabase.getCollection("operator_generations").find().first()).isEqualTo(mapping);
        });
    }

    @Test void reopeningAfterSeedCompletesFromTheConcreteReceiptWithoutAnyCacheMutation() {
        withFixture(f -> {
            var grant = ((FirstPipelineCreationResult.Issued) f.configuration.preparations().issueFirstCreate(f.scope, f.node)).creation();
            var preparer = f.cache.pipelinePreparations(f.business(), ACTIVE);
            preparer.seed(preparer.reserveFirst(grant, TTL), f.configuration.preparations(), CLOCK.instant());
            var before = f.snapshot();
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster-a");
                 var cache = MongoCacheDomain.connect(f.cacheConnection, Duration.ofSeconds(5), "reopened-test")) {
                assertThat(f.preparer(reopened, cache).prepare(f.scope).phase()).isEqualTo(PipelinePreparation.Phase.COMPLETE);
                assertThat(reopened.intents().loadForActuation("flow")).isPresent();
            }
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void aScopedRunCannotWriteWithTheTopologyOfALaterSameOwnerAcquisition() {
        withFixture(f -> {
            f.preparer(f.configuration,f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var owned = claims.acquirePipeline(f.scope,OWNER,1,TTL).claim();
            var run = claims.advanceExecution(owned,1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var original = new ExecutionFence(f.scope,WorkloadClaimFence.from(run));
            var later = claims.acquirePipeline(f.scope,OWNER,2,TTL).claim();
            assertThat(later.claimGeneration()).isEqualTo(run.claimGeneration());
            assertThat(later.executionGeneration()).isEqualTo(run.executionGeneration());
            assertThat(later.topologyRevision()).isEqualTo(2);
            var before = f.state();
            try (var guard = ExecutionAuthorization.scoped(f.business(),claims,Duration.ofSeconds(10),System::nanoTime,() -> true)) {
                assertThatThrownBy(() -> {
                    var borrowed = guard.require(original);
                    f.cache.pipelineStates(f.scope,borrowed,ACTIVE).compareAndSwap("flow",0,"RUNNING",CLOCK.instant());
                }).isInstanceOfSatisfying(TapstateException.class,failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED));
                assertThat(f.state()).isEqualTo(before);
                assertCode(() -> f.cache.pipelineStates(f.scope,WorkloadClaimFence.from(run),ACTIVE)
                        .compareAndSwap("flow",0,"RUNNING",CLOCK.instant()),IoError.WORKLOAD_CLAIM_FENCED);
                guard.recordSinkWriteFailure(original);
                assertThat(claims.readPipeline(f.scope).orElseThrow().claim().failureClaimGeneration()).isZero();
                var actual = guard.require(new ExecutionFence(f.scope,WorkloadClaimFence.from(later)));
                f.cache.pipelineStates(f.scope,actual,ACTIVE).compareAndSwap("flow",0,"RUNNING",CLOCK.instant());
                assertThat(f.state().getLong("epoch")).isEqualTo(1);
            }
        });
    }

    @Test void actualMapStoreFactoriesKeepTheirOriginalClaimsOverTheControlledCacheAssembly() {
        withFixture(f -> {
            f.preparer(f.configuration,f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business()); var owned = claims.acquirePipeline(f.scope,OWNER,1,TTL).claim();
            var first = claims.advanceExecution(owned,1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var topology = literalRootTopology();
            var placement = io.tapstate.runtime.engine.OperatorMapCoordinates.nest(f.scope,f.cacheDatabase.getName(),"step",List.of(),
                    io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,null);
            var embeddedPlacement = io.tapstate.runtime.engine.OperatorMapCoordinates.nest(f.scope,f.cacheDatabase.getName(),"step",List.of("$root"),
                    io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,null);
            assertThat(placement.mapName()).isNotEqualTo(embeddedPlacement.mapName());
            f.cache.nestShapes(f.scope,f.cacheDatabase.getName(),WorkloadClaimFence.from(first),ACTIVE).recordIfAbsent("step",topology.stateIdentityPaths());
            var member = org.mockito.Mockito.mock(com.hazelcast.core.HazelcastInstance.class);
            org.mockito.Mockito.when(member.getUserContext()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
            org.mockito.Mockito.when(member.getDistributedObjects()).thenReturn(List.of());
            try (var authorization = ExecutionAuthorization.scoped(f.business(),claims,Duration.ofSeconds(10),System::nanoTime,() -> true);
                 var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member,new ScopedOperatorStateProvider(f.cache,authorization))) {
                var originalFence = new ExecutionFence(f.scope,WorkloadClaimFence.from(first));
                var original = new io.tapstate.runtime.engine.OperatorMapBinding(placement,originalFence,originalFence.operatorExecutionKey());
                var embeddedOriginal = new io.tapstate.runtime.engine.OperatorMapBinding(embeddedPlacement,originalFence,originalFence.operatorExecutionKey());
                registry.install(List.of(original,embeddedOriginal)); var old = mapStore(member,original); var embeddedOld = mapStore(member,embeddedOriginal);
                Object key = List.of("key"); old.store(key, rootState("before")); embeddedOld.store(key, resolverState("embedded-before"));
                var nextClaim = claims.advanceExecution(first,1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
                var nextFence = new ExecutionFence(f.scope,WorkloadClaimFence.from(nextClaim));
                var next = new io.tapstate.runtime.engine.OperatorMapBinding(placement,nextFence,nextFence.operatorExecutionKey());
                var embeddedNext = new io.tapstate.runtime.engine.OperatorMapBinding(embeddedPlacement,nextFence,nextFence.operatorExecutionKey());
                registry.install(List.of(next,embeddedNext)); var current = mapStore(member,next); var embeddedCurrent = mapStore(member,embeddedNext);
                assertThat(stateValue(current.load(key))).isEqualTo("before"); assertThat(stateValue(embeddedCurrent.load(key))).isEqualTo("embedded-before");
                current.store(key, rootState("after")); embeddedCurrent.store(key, resolverState("embedded-after")); var before = f.state();
                assertCode(() -> old.store(key, rootState("late")),IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> old.storeAll(Map.of(key, rootState("late"))),IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> old.delete(key),IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> old.deleteAll(List.of(key)),IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> embeddedOld.deleteAll(List.of(key)),IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> f.cache.operatorState(placement,WorkloadClaimFence.from(first),ACTIVE)
                        .save(placement.mapName(),"late",new byte[]{1}),IoError.WORKLOAD_CLAIM_FENCED);
                assertThat(f.state()).isEqualTo(before); assertThat(stateValue(current.load(key))).isEqualTo("after");
                assertThat(registry.release(original)).isFalse(); assertThat(stateValue(current.load(key))).isEqualTo("after");
                assertThat(registry.release(embeddedOriginal)).isFalse(); assertThat(stateValue(embeddedCurrent.load(key))).isEqualTo("embedded-after");
                var encoded = new java.io.ByteArrayOutputStream();
                try (var output = new java.io.ObjectOutputStream(encoded)) { output.writeObject(key); }
                var rows = f.cacheDatabase.getCollection("nest_state");
                rows.updateMany(new Document(),new Document("$set",new Document("state",new org.bson.types.Binary(new byte[]{1}))
                        .append("pendingRelease",true).append("releaseKey",new org.bson.types.Binary(encoded.toByteArray()))));
                var damaged = rows.find().into(new ArrayList<>());
                assertCode(() -> current.load(key),IoError.DOCUMENT_UNREADABLE);
                assertCode(() -> current.loadAll(List.of(key)),IoError.DOCUMENT_UNREADABLE);
                assertThat(rows.find().into(new ArrayList<>())).isEqualTo(damaged);
            }
        });
    }

    @Test void aDeletedParentAndItsOriginalChildReloadThroughTheScopedMongoMapStore() {
        withFixture(f -> {
            f.preparer(f.configuration, f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var owned = claims.acquirePipeline(f.scope, OWNER, 1, TTL).claim();
            var run = claims.advanceExecution(owned, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var topology = literalRootTopology();
            f.cache.nestShapes(f.scope, f.cacheDatabase.getName(), WorkloadClaimFence.from(run), ACTIVE)
                    .recordIfAbsent("step", topology.stateIdentityPaths());
            var placement = io.tapstate.runtime.engine.OperatorMapCoordinates.nest(f.scope, f.cacheDatabase.getName(), "step",
                    List.of("$root"), io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE, null);
            var fence = new ExecutionFence(f.scope, WorkloadClaimFence.from(run));
            var binding = new io.tapstate.runtime.engine.OperatorMapBinding(placement, fence, fence.operatorExecutionKey());
            var config = new com.hazelcast.config.Config();
            config.setProperty("hazelcast.phone.home.enabled", "false");
            config.setProperty("hazelcast.shutdownhook.enabled", "false");
            config.setProperty("hazelcast.operation.thread.count", "2");
            config.setProperty("hazelcast.operation.generic.thread.count", "2");
            var join = config.getNetworkConfig().getJoin();
            join.getMulticastConfig().setEnabled(false); join.getTcpIpConfig().setEnabled(false);
            join.getAutoDetectionConfig().setEnabled(false);
            config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
            config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
            var mapConfig = io.tapstate.runtime.engine.nest.NestSettings.defaults().backedStateMaps(binding.mapName());
            mapConfig.getMapStoreConfig().getProperties().setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY, "true");
            config.addMapConfig(mapConfig);
            var member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
            try (var authorization = ExecutionAuthorization.scoped(f.business(), claims, Duration.ofSeconds(10), System::nanoTime, () -> true);
                 var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member, new ScopedOperatorStateProvider(f.cache, authorization))) {
                registry.install(List.of(binding));
                var map = member.<Object, io.tapstate.runtime.engine.nest.ResolverState>getMap(binding.mapName());
                var state = new io.tapstate.runtime.engine.nest.ResolverState();
                state.deleteMapping(new io.tapstate.core.event.SourceOrder(1, 1));
                var child = new io.tapstate.runtime.engine.nest.NestElement(
                        new io.tapstate.runtime.engine.nest.ElementRef(List.of("$root", "child"), List.of("P1"), List.of("K1"), null),
                        Map.of("claim_id", "K1", "value", 1, "payload", new byte[]{1, 2}), new io.tapstate.core.event.SourceOrder(1, 3),
                        Map.of("claims", new io.tapstate.core.event.ChainPosition(new io.tapstate.core.event.SourceOrder(1, 3), "original-opaque-token")));
                state.resolve(child, 1); map.set(List.of("P1"), state);
                assertThat(f.cacheDatabase.getCollection("nest_state").countDocuments()).isEqualTo(1);
                assertThat(f.configDatabase.listCollectionNames().into(new ArrayList<>())).doesNotContain("nest_state");
                assertThat(map.evict(List.of("P1"))).isTrue();
                assertThat(map.getLocalMapStats().getOwnedEntryCount()).isZero();
                var cold = map.get(List.of("P1"));
                assertThat(cold.deleted()).isTrue(); assertThat(cold.pending()).isEqualTo(1);
                map.destroy();
                var reopened = member.<Object, io.tapstate.runtime.engine.nest.ResolverState>getMap(binding.mapName());
                var restored = reopened.get(List.of("P1"));
                restored.resolve(child, 2);
                assertThat(restored.pending()).isEqualTo(1);
                var released = restored.declare(List.of("C1"), new io.tapstate.core.event.SourceOrder(1, 2));
                assertThat(released).singleElement().satisfies(value -> {
                    assertThat(value.fields()).containsEntry("value", 1);
                    assertThat((byte[]) value.fields().get("payload")).containsExactly((byte) 1, (byte) 2);
                    assertThat(value.positions().get("claims").token()).isEqualTo("original-opaque-token");
                    assertThat(value.order()).isEqualTo(new io.tapstate.core.event.SourceOrder(1, 3));
                });
            } finally { member.shutdown(); }
        });
    }

    @Test void queuedCallbacksForEveryOperatorResourceCannotReachTheSuccessor() {
        withFixture(f -> {
            f.preparer(f.configuration, f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var held = claims.advanceExecution(claims.readPipeline(f.scope).orElseThrow().claim(), 1,
                    java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var original = new ExecutionFence(f.scope, WorkloadClaimFence.from(held));
            var placements = new ArrayList<io.tapstate.spi.store.OperatorPlacement>();
            placements.add(io.tapstate.runtime.engine.OperatorMapCoordinates.nest(f.scope, f.cacheDatabase.getName(),
                    "step", List.of(), io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE, null));
            for (var resource : List.of(io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_FACTS,
                    io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_DIMENSIONS,
                    io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_INDEXES,
                    io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_WRITERS))
                placements.add(io.tapstate.runtime.engine.OperatorMapCoordinates.join(f.scope, f.cacheDatabase.getName(), "joined", resource, "dimension"));
            var originals = placements.stream().map(at -> new io.tapstate.runtime.engine.OperatorMapBinding(at, original, original.operatorExecutionKey())).toList();
            var manifest = new io.tapstate.runtime.engine.OperatorRunManifest("flow", original, originals);
            f.cache.nestShapes(f.scope, f.cacheDatabase.getName(), WorkloadClaimFence.from(held), ACTIVE)
                    .recordIfAbsent("step", literalRootTopology().stateIdentityPaths());
            var config = isolatedNestMember();
            config.getMemberAttributeConfig().setAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE, OWNER.nodeId())
                    .setAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE, OWNER.bootId());
            originals.forEach(binding -> config.addMapConfig(scopedMapConfiguration(binding)));
            var entered = new java.util.concurrent.CountDownLatch(originals.size() * 4);
            var release = new java.util.concurrent.CountDownLatch(1);
            var callbackThread = ThreadLocal.withInitial(() -> false);
            var member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
            try (var authorization = ExecutionAuthorization.scoped(f.business(), claims, Duration.ofSeconds(10), System::nanoTime, () -> true)) {
                var actualProvider = new ScopedOperatorStateProvider(f.cache, authorization);
                io.tapstate.runtime.engine.OperatorMapBindings.Provider delayed = (binding, active) -> actualProvider.open(binding, () -> {
                    active.run();
                    if (binding.placement().scope().equals(f.scope) && callbackThread.get()) {
                        entered.countDown();
                        try { if (!release.await(20, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("old callback was not released"); }
                        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                    }
                });
                try (var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member, delayed);
                     var workers = java.util.concurrent.Executors.newFixedThreadPool(originals.size() * 4)) {
                    registry.install(originals);
                    for (var binding : originals) {
                        var map = member.<Object, Object>getMap(binding.mapName());
                        map.set("key", operatorValue(binding, 1)); map.evict("key");
                        assertThat(stateValue(map.get("key"))).isEqualTo(stateValue(operatorValue(binding, 1)));
                    }
                    var pending = new ArrayList<java.util.concurrent.Future<?>>();
                    try {
                        for (var binding : originals) {
                            for (var action : List.<java.util.function.Consumer<com.hazelcast.map.MapStore<Object, Object>>>of(
                                    callbacks -> callbacks.store("key", operatorValue(binding, 3)), callbacks -> callbacks.storeAll(Map.of("key", operatorValue(binding, 3))),
                                    callbacks -> callbacks.delete("key"), callbacks -> callbacks.deleteAll(List.of("key")))) {
                                // Independent loaders let every callback cross the original guard. Calls on one
                                // Nest loader intentionally queue behind its in-flight backend write.
                                var callbacks = mapStore(member, binding);
                                pending.add(workers.submit(() -> {
                                    callbackThread.set(true);
                                    try { assertThatThrownBy(() -> action.accept(callbacks)).isInstanceOfSatisfying(TapstateException.class, failure ->
                                            assertThat(failure.code()).isIn(IoError.WORKLOAD_CLAIM_FENCED, io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED)); }
                                    finally { callbackThread.remove(); }
                                }));
                            }
                        }
                        assertThat(entered.await(10, java.util.concurrent.TimeUnit.SECONDS)).as("all twenty actual MapStore callbacks have passed their original binding guard").isTrue();
                        var hot = new HazelcastOperatorReadiness(member, Duration.ofSeconds(10)); hot.releaseHot(manifest);
                        assertThat(registry.originals(f.scope)).isEmpty();
                        var current = f.configuration.intents().load("flow").orElseThrow();
                        f.configuration.intents().compareAndSet(f.scope, current.intentRevision(), new DesiredState("flow", PipelineState.STOPPED, current.desired().revision(), true));
                        var pass = new PipelineConvergencePass(f.configuration.intents().load("flow").orElseThrow(), WorkloadClaimFence.from(held), f.cache, ACTIVE);
                        var actual = f.cache.pipelineRebuilds(f.business(), ACTIVE);
                        var receipt = new java.util.concurrent.atomic.AtomicReference<io.tapstate.spi.store.PipelineRebuildReceipt>();
                        io.tapstate.spi.store.PipelineCacheRebuilds recording = (preparation, node, ttl, time) -> {
                            var result = actual.prepare(preparation, node, ttl, time); receipt.set(result); return result;
                        };
                        var changes = f.configuration.rebuilds();
                        var rebuilds = new PipelineRebuildCoordinator(new PipelineRebuildCoordinator.Stores(f.configuration.artifacts(), f.cache.schemas(f.business(), ACTIVE),
                                f.cache, f.cache.srs(f.business(), ACTIVE).consumers(), changes, recording, f.configuration.keyMoveWindows()),
                                new PipelinePrivateNoteRetirement(f.configuration.requiredNotes(), changes,
                                        (notes, capture, purpose, cluster, guard) -> { throw new AssertionError("no external source exists"); }),
                                () -> f.node, ACTIVE, (request, captured) -> {
                                    assertThat(captured).contains(manifest); assertThat(registry.originals(f.scope)).isEmpty();
                                }, TTL, CLOCK);
                        assertThat(rebuilds.rebuild(pass, Optional.of(manifest)).stateGeneration()).isEqualTo(2);
                        var scope = receipt.get().preparation().request().targetScope();
                        var nextClaim = claims.advanceExecution(claims.readPipeline(scope).orElseThrow().claim(), 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
                        var next = new ExecutionFence(scope, WorkloadClaimFence.from(nextClaim));
                        f.cache.nestShapes(scope, f.cacheDatabase.getName(), WorkloadClaimFence.from(nextClaim), ACTIVE)
                                .recordIfAbsent("step", literalRootTopology().stateIdentityPaths());
                        var successors = placements.stream().map(at -> new io.tapstate.spi.store.OperatorPlacement(scope, at.database(), at.resource(), at.stepId(), at.pathId(), at.namespace()))
                                .map(at -> new io.tapstate.runtime.engine.OperatorMapBinding(at, next, next.operatorExecutionKey())).toList();
                        successors.forEach(binding -> member.getConfig().addMapConfig(scopedMapConfiguration(binding))); registry.install(successors);
                        for (var binding : successors) {
                            assertThat(originals).noneMatch(old -> old.mapName().equals(binding.mapName()));
                            var map = member.<Object, Object>getMap(binding.mapName()); assertThat(map.get("key")).isNull(); map.set("key", operatorValue(binding, 2));
                        }
                        var successorState = f.state(); var successorClaim = f.claim();
                        release.countDown();
                        for (var callback : pending) callback.get(10, java.util.concurrent.TimeUnit.SECONDS);
                        assertThat(actual.reclaim(receipt.get(), f.node)).isPositive(); hot.releaseRetiredHot(manifest);
                        assertThat(registry.originals(scope)).containsExactlyInAnyOrderElementsOf(successors);
                        for (var binding : successors) {
                            var map = member.<Object, Object>getMap(binding.mapName()); assertThat(map.localKeySet()).contains("key");
                            assertThat(stateValue(map.get("key"))).isEqualTo(stateValue(operatorValue(binding, 2))); map.evict("key"); assertThat(stateValue(map.get("key"))).isEqualTo(stateValue(operatorValue(binding, 2)));
                        }
                        for (String table : List.of("nest_state", "join_facts", "join_dimensions", "join_indexes", "join_writers"))
                            assertThat(f.cacheDatabase.getCollection(table).countDocuments()).as(table).isOne();
                        assertThat(f.state()).isEqualTo(successorState); assertThat(f.claim()).isEqualTo(successorClaim);
                        assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().stateGeneration()).isEqualTo(2);
                    } finally { release.countDown(); }
                }
            } finally { release.countDown(); member.shutdown(); }
        });
    }

    private static Object operatorValue(io.tapstate.runtime.engine.OperatorMapBinding binding, int version) {
        return switch (binding.placement().resource()) {
            case NEST_STATE -> rootState("generation-" + version);
            case JOIN_INDEXES -> new io.tapstate.runtime.engine.join.ReverseBucket(List.of("key"), version);
            case JOIN_WRITERS -> (long) version;
            default -> Map.of("id", version);
        };
    }

    private static com.hazelcast.config.MapConfig scopedMapConfiguration(io.tapstate.runtime.engine.OperatorMapBinding binding) {
        var config = binding.placement().resource() == io.tapstate.spi.store.OperatorPlacement.Resource.NEST_STATE
                ? io.tapstate.runtime.engine.nest.NestSettings.defaults().backedStateMaps(binding.mapName())
                : io.tapstate.runtime.engine.join.JoinMaps.backedStateMaps(binding.mapName(), 100);
        config.getMapStoreConfig().getProperties().setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY, "true");
        return config;
    }

    @Test void aRetiredGenerationCannotReachItsSuccessorsHotOrColdState() {
        withFixture(f -> {
            f.preparer(f.configuration, f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var held = claims.advanceExecution(claims.readPipeline(f.scope).orElseThrow().claim(), 1,
                    java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var original = new ExecutionFence(f.scope, WorkloadClaimFence.from(held));
            var placement = io.tapstate.runtime.engine.OperatorMapCoordinates.nest(f.scope, f.cacheDatabase.getName(),
                    "step", List.of(), io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE, null);
            var oldBinding = new io.tapstate.runtime.engine.OperatorMapBinding(placement, original, original.operatorExecutionKey());
            var manifest = new io.tapstate.runtime.engine.OperatorRunManifest("flow", original, List.of(oldBinding));
            f.cache.nestShapes(f.scope, f.cacheDatabase.getName(), WorkloadClaimFence.from(held), ACTIVE)
                    .recordIfAbsent("step", literalRootTopology().stateIdentityPaths());
            var config = isolatedNestMember();
            config.getMemberAttributeConfig().setAttribute(ClusterMembershipGate.NODE_ID_ATTRIBUTE, OWNER.nodeId())
                    .setAttribute(ClusterMembershipGate.BOOT_ID_ATTRIBUTE, OWNER.bootId());
            var oldMapConfig = io.tapstate.runtime.engine.nest.NestSettings.defaults().backedStateMaps(oldBinding.mapName());
            oldMapConfig.getMapStoreConfig().getProperties().setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY, "true");
            config.addMapConfig(oldMapConfig);
            var member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
            try (var authorization = ExecutionAuthorization.scoped(f.business(), claims, Duration.ofSeconds(10), System::nanoTime, () -> true);
                 var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member, new ScopedOperatorStateProvider(f.cache, authorization))) {
                registry.install(List.of(oldBinding));
                var oldCallbacks = mapStore(member, oldBinding);
                var oldMap = member.<Object, Object>getMap(oldBinding.mapName());
                Object key = List.of("key"); oldMap.set(key, rootState("generation-one")); oldMap.evict(key);
                assertThat(stateValue(oldMap.get(key))).isEqualTo("generation-one");
                var hot = new HazelcastOperatorReadiness(member, Duration.ofSeconds(10));
                hot.releaseHot(manifest);
                assertThat(registry.originals(f.scope)).isEmpty();
                var current = f.configuration.intents().load("flow").orElseThrow();
                f.configuration.intents().compareAndSet(f.scope, current.intentRevision(),
                        new DesiredState("flow", PipelineState.STOPPED, current.desired().revision(), true));
                var pass = new PipelineConvergencePass(f.configuration.intents().load("flow").orElseThrow(),
                        WorkloadClaimFence.from(held), f.cache, ACTIVE);
                var actual = f.cache.pipelineRebuilds(f.business(), ACTIVE);
                var receipt = new java.util.concurrent.atomic.AtomicReference<io.tapstate.spi.store.PipelineRebuildReceipt>();
                io.tapstate.spi.store.PipelineCacheRebuilds recording = (preparation, node, ttl, time) -> {
                    var result = actual.prepare(preparation, node, ttl, time); receipt.set(result); return result;
                };
                var changes = f.configuration.rebuilds();
                var rebuilds = new PipelineRebuildCoordinator(new PipelineRebuildCoordinator.Stores(f.configuration.artifacts(),
                        f.cache.schemas(f.business(), ACTIVE), f.cache, f.cache.srs(f.business(), ACTIVE).consumers(), changes, recording, f.configuration.keyMoveWindows()),
                        new PipelinePrivateNoteRetirement(f.configuration.requiredNotes(), changes,
                                (notes, capture, purpose, cluster, guard) -> { throw new AssertionError("no external source exists"); }),
                        () -> f.node, ACTIVE, (request, captured) -> {
                            assertThat(captured).contains(manifest); assertThat(registry.originals(f.scope)).isEmpty();
                        }, TTL, CLOCK);
                var rebuilt = rebuilds.rebuild(pass, Optional.of(manifest));
                assertThat(rebuilt.stateGeneration()).isEqualTo(2);
                var scope = receipt.get().preparation().request().targetScope();
                var nextClaim = claims.advanceExecution(claims.readPipeline(scope).orElseThrow().claim(), 1,
                        java.util.Set.of(OWNER.nodeId())).orElseThrow();
                var next = new ExecutionFence(scope, WorkloadClaimFence.from(nextClaim));
                var nextPlacement = io.tapstate.runtime.engine.OperatorMapCoordinates.nest(scope, f.cacheDatabase.getName(),
                        "step", List.of(), io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE, null);
                var nextBinding = new io.tapstate.runtime.engine.OperatorMapBinding(nextPlacement, next, next.operatorExecutionKey());
                assertThat(nextBinding.mapName()).isNotEqualTo(oldBinding.mapName());
                assertThat(nextPlacement.mapName()).isNotEqualTo(placement.mapName());
                f.cache.nestShapes(scope, f.cacheDatabase.getName(), WorkloadClaimFence.from(nextClaim), ACTIVE)
                        .recordIfAbsent("step", literalRootTopology().stateIdentityPaths());
                var nextMapConfig = io.tapstate.runtime.engine.nest.NestSettings.defaults().backedStateMaps(nextBinding.mapName());
                nextMapConfig.getMapStoreConfig().getProperties().setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY, "true");
                member.getConfig().addMapConfig(nextMapConfig); registry.install(List.of(nextBinding));
                var nextMap = member.<Object, Object>getMap(nextBinding.mapName());
                assertThat(nextMap.get(key)).isNull(); nextMap.set(key, rootState("generation-two"));
                assertCode(() -> oldCallbacks.store(key, rootState("late")), IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> oldCallbacks.storeAll(Map.of(key, rootState("late"))), IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> oldCallbacks.delete(key), IoError.WORKLOAD_CLAIM_FENCED);
                assertCode(() -> oldCallbacks.deleteAll(List.of(key)), IoError.WORKLOAD_CLAIM_FENCED);
                var successorState = f.state(); var successorClaim = f.claim();
                var identity = f.cacheDatabase.getCollection("cache_identity").find().first();
                var nodeFilter = new Document("_id.resourceType", "NODE_SESSION");
                var nodeBefore = f.cacheDatabase.getCollection("workload_claims").find(nodeFilter).first();
                assertThat(actual.reclaim(receipt.get(), f.node)).isPositive().isLessThanOrEqualTo(256);
                assertThat(actual.reclaim(receipt.get(), f.node)).isZero();
                hot.releaseRetiredHot(manifest);
                assertThat(member.getDistributedObjects()).extracting(com.hazelcast.core.DistributedObject::getName)
                        .contains(nextBinding.mapName()).doesNotContain(oldBinding.mapName());
                assertThat(registry.originals(scope)).containsExactly(nextBinding);
                assertThat(nextMap.localKeySet()).contains(key);
                assertThat(f.state()).isEqualTo(successorState); assertThat(f.claim()).isEqualTo(successorClaim);
                assertThat(f.cacheDatabase.getCollection("cache_identity").find().first()).isEqualTo(identity);
                assertThat(f.cacheDatabase.getCollection("workload_claims").find(nodeFilter).first()).isEqualTo(
                        new Document(nodeBefore).append("fencedPreparationWrites", nodeBefore.getLong("fencedPreparationWrites") + 2));
                assertThat(stateValue(nextMap.get(key))).isEqualTo("generation-two"); nextMap.evict(key);
                assertThat(stateValue(nextMap.get(key))).isEqualTo("generation-two");
                assertThat(f.cacheDatabase.getCollection("nest_state").countDocuments()).isOne();
                assertThat(f.cacheDatabase.getCollection("nest_shapes").countDocuments()).isOne();
                assertThat(f.cache.retiredPipelinePayloads(f.business(), ACTIVE).find(f.scope)).isPresent();
            } finally { member.shutdown(); }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void deletionAdmissionFencesTheExactStoppedIntentInsideConfig(boolean newerPurge) {
        withFixture(f -> {
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var initial=f.configuration.intents().load("flow").orElseThrow();
            assertThat(f.configuration.intents().compareAndSet(f.scope,initial.intentRevision(),
                    new DesiredState("flow",PipelineState.STOPPED,initial.desired().revision()))).isTrue();
            var expected=f.configuration.intents().load("flow").orElseThrow();
            var request=new io.tapstate.spi.store.PipelineRetirementRequest("exact-stop-delete",f.scope,CanonicalHash.of(pipeline),Optional.empty());
            if (newerPurge) {
                assertThat(f.configuration.intents().compareAndSet(f.scope,expected.intentRevision(),
                        new DesiredState("flow",PipelineState.STOPPED,expected.desired().revision(),true))).isTrue();
                var accepted=f.configuration.intents().load("flow").orElseThrow();
                assertCode(() -> f.configuration.retirements().begin(request,expected),IoError.PIPELINE_INTENT_FENCED);
                assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);
                assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase())
                        .isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.ACTIVE);
                assertThat(f.configuration.intents().load("flow")).contains(accepted);
            } else {
                assertThat(f.configuration.retirements().begin(request,expected).request()).isEqualTo(request);
                assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase())
                        .isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.RETIRING);
            }
        });
    }

    @Test
    void deletionAdmissionFencesConsumedRunningIntentAgainstConcurrentRestart() {
        for (String mode : List.of("unchanged", "concurrent-start", "pending-restart")) {
            assertConsumedRunningAdmission(mode);
        }
    }

    private void assertConsumedRunningAdmission(String mode) {
        withFixture(f -> {
            f.preparer(f.configuration,f.cache).prepare(f.scope);
            var run=f.cache.workloadClaims(f.business()).readPipeline(f.scope).orElseThrow().claim();
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var hash=CanonicalHash.of(pipeline);
            var consumed=f.configuration.intents().load("flow").orElseThrow();
            assertThat(consumed.desired().targetState()).isEqualTo(PipelineState.RUNNING);
            var request=new io.tapstate.spi.store.PipelineRetirementRequest("consumed-running-delete",f.scope,hash,
                    Optional.of(new io.tapstate.spi.store.PipelineRetirementRequest.CacheOriginal(WorkloadClaimFence.from(run),2L)));
            if (mode.equals("unchanged")) {
                assertThat(f.configuration.retirements().begin(request,consumed).request()).isEqualTo(request);
                assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase())
                        .isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.RETIRING);
                return;
            }
            assertThat(f.configuration.intents().compareAndSet(f.scope,consumed.intentRevision(),
                    new DesiredState("flow",PipelineState.RUNNING,hash,false,hash,true,2L))).isTrue();
            var pendingRestart=f.configuration.intents().load("flow").orElseThrow();
            var supplied=mode.equals("concurrent-start") ? consumed : pendingRestart;
            assertCode(() -> f.configuration.retirements().begin(request,supplied),IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);
            assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase())
                    .isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.ACTIVE);
            assertThat(f.configuration.intents().load("flow")).contains(pendingRestart);
        });
    }

    @Test void anExpiredNodeRejectsTheActualCacheReceiptBeforeConnectorRelease() {
        withFixture(f -> {
            f.preparer(f.configuration,f.cache).prepare(f.scope);
            var run=f.cache.workloadClaims(f.business()).readPipeline(f.scope).orElseThrow().claim();
            var store=f.configuration.requiredNotes();
            var token=store.initialize(io.tapstate.spi.store.RequiredNoteOwner.forNode(1,
                    new io.tapstate.core.model.PipelineNode("flow","source"),io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,1));
            store.prepareOrigin(token,io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture("fixture","c".repeat(64),Map.of()));
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new io.tapstate.spi.store.PipelineRetirementRequest("expired-receipt",f.scope,CanonicalHash.of(pipeline),
                    Optional.of(new io.tapstate.spi.store.PipelineRetirementRequest.CacheOriginal(WorkloadClaimFence.from(run),0)));
            var actual=f.cache.pipelineRetirements(f.business(),ACTIVE);
            var boundary=org.mockito.Mockito.mock(io.tapstate.spi.store.PipelineCacheRetirements.class,
                    org.mockito.AdditionalAnswers.delegatesTo(actual));
            org.mockito.Mockito.doAnswer(call -> {
                var receipt=actual.retire(call.getArgument(0),call.getArgument(1),call.getArgument(2));
                f.cacheDatabase.getCollection("workload_claims").updateOne(
                        new Document("_id",new Document("clusterId","cluster-a").append("resourceType","NODE_SESSION").append("resourceId",OWNER.nodeId())),
                        new Document("$set",new Document("leaseUntil",new java.util.Date(0))));
                return receipt;
            }).when(boundary).retire(org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any());
            var releases=new java.util.concurrent.atomic.AtomicInteger();
            var notes=new PipelinePrivateNoteRetirement(store,f.configuration.rebuilds(),(retirement,config,purpose,cluster,guard) -> {
                releases.incrementAndGet(); return Optional.empty();
            });
            var coordinator=new PipelineDeletionCoordinator(f.configuration.retirements(),boundary,f.cache.srs(f.business(),ACTIVE).consumers(),notes,
                    () -> f.node,ACTIVE,(original,manifest) -> new PipelineDeletionCoordinator.Isolated(original.cache(),ACTIVE,ACTIVE,
                            receipt -> f.cache.requireCurrentPipelineRetirement(receipt,f.node)));

            assertCode(() -> coordinator.delete(request,Optional.empty()),IoError.WORKLOAD_CLAIM_FENCED);
            assertThat(releases).hasValue(0);
            assertThat(f.claim()).containsKey("pipelineRetirement");
            assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);
            assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase())
                    .isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.RETIRING);
            assertThat(store.retirement(token,request.operationId()).completed()).isFalse();
        });
    }

    @Test void deletionKeepsOriginalIdentityAndBlocksReuseUntilReleaseIsConfirmed() {
        withFixture(f -> {
            f.preparer(f.configuration,f.cache).prepare(f.scope);var claims=f.cache.workloadClaims(f.business());
            var run=claims.advanceExecution(claims.readPipeline(f.scope).orElseThrow().claim(),1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var store=f.configuration.requiredNotes();
            var token=store.initialize(io.tapstate.spi.store.RequiredNoteOwner.forNode(1,new io.tapstate.core.model.PipelineNode("flow","original-source"),io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,1));
            var origin=io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture("original-connector","c".repeat(64),Map.of("uri","original-database"));
            store.prepareOrigin(token,origin);store.compareAndSet(token,"slot",0,new byte[]{7},false);
            var global=store.initialize(new io.tapstate.spi.store.RequiredNoteOwner(1,"pdk.global-state",io.tapstate.spi.store.RequiredNoteOwner.Kind.GLOBAL,"cluster-a",0));
            store.compareAndSet(global,"keep",0,new byte[]{8},false);
            var pipeline=f.configuration.artifacts().get("flow").orElseThrow();
            var request=new io.tapstate.spi.store.PipelineRetirementRequest("app-delete",f.scope,CanonicalHash.of(pipeline),Optional.of(new io.tapstate.spi.store.PipelineRetirementRequest.CacheOriginal(WorkloadClaimFence.from(run),0)));
            var failed=new java.util.concurrent.atomic.AtomicBoolean(true);var releases=new java.util.concurrent.atomic.AtomicInteger();
            var notes=new PipelinePrivateNoteRetirement(store,f.configuration.rebuilds(),(retirement,config,purpose,cluster,guard) -> {
                releases.incrementAndGet();guard.run();assertThat(retirement.origin()).contains(origin);
                assertThat(config.connectorId()).isEqualTo("original-connector");assertThat(purpose).isEqualTo(io.tapstate.core.model.PipelineNode.Purpose.CAPTURE);
                assertThat(retirement.notes().read(token,"slot").bytes()).containsExactly(7);
                return failed.get()?Optional.of(new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE,Map.of(),null)):Optional.empty();
            });
            var coordinator=new PipelineDeletionCoordinator(f.configuration.retirements(),f.cache.pipelineRetirements(f.business(),ACTIVE),f.cache.srs(f.business(),ACTIVE).consumers(),notes,
                    () -> f.node,ACTIVE,(original,manifest) -> new PipelineDeletionCoordinator.Isolated(original.cache(),ACTIVE,ACTIVE,
                            receipt -> f.cache.requireCurrentPipelineRetirement(receipt,f.node)));
            assertThatThrownBy(() -> coordinator.delete(request,Optional.empty())).isInstanceOf(TapstateException.class);
            assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().phase()).isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.RETIRING);
            var beforeLateRelease=f.claim();
            assertThat(claims.release(run)).isFalse();
            assertThat(f.claim()).isEqualTo(beforeLateRelease);
            var malformedScope=new Document(beforeLateRelease).append("pipelineScope","broken");
            f.cacheDatabase.getCollection("workload_claims").replaceOne(f.pipelineFilter(),malformedScope);
            assertThatThrownBy(() -> claims.release(run)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
            assertThat(f.claim()).isEqualTo(malformedScope);
            f.cacheDatabase.getCollection("workload_claims").replaceOne(f.pipelineFilter(),beforeLateRelease);
            assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);assertThat(releases).hasValue(1);assertThat(store.retirement(token,request.operationId()).origin()).contains(origin);
            assertThat(f.configuration.artifacts().create(pipeline)).isEqualTo(io.tapstate.spi.store.ArtifactMutation.ALREADY_EXISTS);
            var retiredClaim=f.claim();failed.set(false);var result=coordinator.resume(f.scope,request.operationId(),Optional.empty()).orElseThrow();
            assertThat(releases).hasValue(2);assertThat(f.configuration.artifacts().get("flow")).isEmpty();
            assertThat(coordinator.delete(request,Optional.empty())).isEqualTo(result);assertThat(releases).hasValue(2);
            assertThat(f.claim().get("claimGeneration")).isEqualTo(retiredClaim.get("claimGeneration"));
            assertThat(store.read(global,"keep").bytes()).containsExactly(8);
            f.configuration.artifacts().create(pipeline);var next=new PipelineIntentScope(f.scope.clusterId(),1,f.scope.cacheIncarnation(),"flow",2);
            f.preparer(f.configuration,f.cache).prepare(next);
            assertThat(f.claim().getLong("claimGeneration")).isGreaterThan(retiredClaim.getLong("claimGeneration"));
            assertThat(coordinator.delete(request,Optional.empty())).isEqualTo(result);assertThat(f.configuration.artifacts().get("flow")).contains(pipeline);
        });
    }

    @Test void actualStopPortResumesTheSameRebuildAfterTheCacheCommitResponseIsLost() {
        withFixture(f -> {
            f.preparer(f.configuration,f.cache).prepare(f.scope);var claims=f.cache.workloadClaims(f.business());
            var original=claims.advanceExecution(claims.readPipeline(f.scope).orElseThrow().claim(),1,java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var originalNotes=f.configuration.requiredNotes();
            var originalNoteOwner=io.tapstate.spi.store.RequiredNoteOwner.forNode(1,new io.tapstate.core.model.PipelineNode("flow","original-source"),io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,1);
            var originalNoteToken=originalNotes.initialize(originalNoteOwner);
            var originalOrigin=io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture("mongodb","c".repeat(64),Map.of("uri","original-database"));
            originalNotes.prepareOrigin(originalNoteToken,originalOrigin);originalNotes.compareAndSet(originalNoteToken,"slot",0,new byte[]{1,2},false);
            var fence=WorkloadClaimFence.from(original);var current=f.configuration.intents().load("flow").orElseThrow();
            f.configuration.intents().compareAndSet(f.scope,current.intentRevision(),new DesiredState("flow",PipelineState.STOPPED,current.desired().revision(),true));
            var intent=f.configuration.intents().load("flow").orElseThrow();var pass=new PipelineConvergencePass(intent,fence,f.cache,ACTIVE);
            var manifest=new io.tapstate.runtime.engine.OperatorRunManifest("flow",new ExecutionFence(f.scope,fence),List.of());
            var engine=org.mockito.Mockito.mock(io.tapstate.runtime.engine.Engine.class);var run=org.mockito.Mockito.mock(io.tapstate.runtime.engine.Engine.Run.class);
            var captures=org.mockito.Mockito.mock(PipelineCaptureCoordinator.class);var fixedCapture=org.mockito.Mockito.mock(PipelineCaptureCoordinator.class);
            var ownership=org.mockito.Mockito.mock(PipelineActuationOwnership.class);
            var cancelled=new java.util.concurrent.atomic.AtomicBoolean();var captureStopped=new java.util.concurrent.atomic.AtomicBoolean();var hotRetired=new java.util.concurrent.atomic.AtomicBoolean();
            org.mockito.Mockito.when(engine.captureRun("flow")).thenReturn(Optional.of(run));org.mockito.Mockito.when(run.operatorManifest()).thenReturn(manifest);
            org.mockito.Mockito.doAnswer(call -> {cancelled.set(true);return null;}).when(run).cancel();
            org.mockito.Mockito.when(run.awaitTerminal()).thenAnswer(call -> cancelled.get());
            org.mockito.Mockito.when(captures.forRun(org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any(),org.mockito.ArgumentMatchers.any())).thenReturn(fixedCapture);
            org.mockito.Mockito.doAnswer(call -> {captureStopped.set(true);return null;}).when(fixedCapture).stopCapture("flow",false);
            org.mockito.Mockito.when(ownership.proveClaim(f.scope,fence)).thenReturn(true);
            PipelineRebuildCoordinator.RetiredExecution retired=(request,held) -> {
                assertThat(held).contains(manifest);assertThat(cancelled).isTrue();assertThat(captureStopped).isTrue();assertThat(hotRetired).isTrue();
            };
            var actual=f.cache.pipelineRebuilds(f.business(),ACTIVE);var lost=new IllegalStateException("simulated lost cache response");
            var fault=new io.tapstate.spi.store.PipelineCacheRebuilds() {
                public io.tapstate.spi.store.PipelineRebuildReceipt prepare(io.tapstate.spi.store.PipelineRebuildPreparation prepared,WorkloadClaimFence node,Duration ttl,Instant time) {
                    actual.prepare(prepared,node,ttl,time);throw lost;
                }
            };
            var noteRetirement=new PipelinePrivateNoteRetirement(f.configuration.requiredNotes(),f.configuration.rebuilds(),
                    (notes,config,purpose,cluster,guard) -> {throw new AssertionError("no connector was opened");});
            var consumerStore=f.cache.srs(f.business(),ACTIVE).consumers();
            var faulty=new PipelineRebuildCoordinator(new PipelineRebuildCoordinator.Stores(f.configuration.artifacts(),f.cache.schemas(f.business(),ACTIVE),f.cache,consumerStore,f.configuration.rebuilds(),fault, f.configuration.keyMoveWindows()),
                    noteRetirement,() -> f.node,ACTIVE,retired,TTL,CLOCK);
            var ports=new ScopedEngineLifecycleActuator.Ports((m,c,n,g) -> {},m -> {assertThat(m).isEqualTo(manifest);hotRetired.set(true);},faulty::rebuild,(r,c) -> ExecutionPlanRecorder.NONE);
            var actor=new ScopedEngineLifecycleActuator(pass,engine,org.mockito.Mockito.mock(DagSource.class),captures,ownership,f.cacheDatabase.getName(),ConnectorReadiness.NONE,CLOCK,ports,new ScopedEngineLifecycleActuator.Submissions());
            assertThatThrownBy(() -> actor.stop("flow",true)).isSameAs(lost);
            var pending=f.configuration.pipelineStates().read("flow").orElseThrow();assertThat(pending.phase()).isEqualTo(io.tapstate.spi.store.PipelineStateMapping.Phase.REBUILDING);assertThat(pending.stateGeneration()).isOne();
            var committed=f.cacheDatabase.getCollection("workload_claims").find(new Document("_id.resourceId","flow")).first();
            var resumed=new PipelineRebuildCoordinator(new PipelineRebuildCoordinator.Stores(f.configuration.artifacts(),f.cache.schemas(f.business(),ACTIVE),f.cache,consumerStore,f.configuration.rebuilds(),actual, f.configuration.keyMoveWindows()),
                    noteRetirement,() -> f.node,ACTIVE,retired,TTL,CLOCK);
            var result=resumed.resume(f.scope,Optional.of(manifest)).orElseThrow();assertThat(result.stateGeneration()).isEqualTo(2);
            assertThat(f.configuration.pipelineStates().read("flow").orElseThrow().operationId()).isEqualTo(pending.operationId());
            var after=f.cacheDatabase.getCollection("workload_claims").find(new Document("_id.resourceId","flow")).first();
            for(String field:List.of("claimGeneration","executionGeneration","topologyRevision","pipelinePreparation"))assertThat(after.get(field)).isEqualTo(committed.get(field));
            var nextNoteOwner=io.tapstate.spi.store.RequiredNoteOwner.forNode(1,new io.tapstate.core.model.PipelineNode("flow","original-source"),io.tapstate.core.model.PipelineNode.Purpose.CAPTURE,2);
            var nextToken=originalNotes.open(nextNoteOwner);assertThat(nextToken.generation()).isEqualTo(originalNoteToken.generation());
            assertThat(originalNotes.origin(nextToken)).isEqualTo(originalOrigin);assertThat(originalNotes.read(nextToken,"slot").bytes()).containsExactly(1,2);
            assertThat(resumed.resume(f.scope,Optional.of(manifest))).isEmpty();
            assertThatThrownBy(() -> actor.stop("flow",true)).isInstanceOf(TapstateException.class);
        });
    }

    @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void theActualGraphFindsColdHandoffsWithoutAnyNewSourceRows(boolean killedWorkerJvm) {
        withFixture(f -> {
            f.preparer(f.configuration, f.cache).prepare(f.scope);
            var claims = f.cache.workloadClaims(f.business());
            var owned = claims.acquirePipeline(f.scope, OWNER, 1, TTL).claim();
            var run = claims.advanceExecution(owned, 1, java.util.Set.of(OWNER.nodeId())).orElseThrow();
            var fence = new ExecutionFence(f.scope, WorkloadClaimFence.from(run));
            var topology = literalRootTopology();
            f.cache.nestShapes(f.scope, f.cacheDatabase.getName(), WorkloadClaimFence.from(run), ACTIVE)
                    .recordIfAbsent("step", topology.stateIdentityPaths());
            var bindings = new ArrayList<io.tapstate.runtime.engine.OperatorMapBinding>();
            for (var vertex : topology.vertices()) for (var kind : List.of(
                    io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,
                    io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.PARKING)) {
                var at = io.tapstate.runtime.engine.OperatorMapCoordinates.nest(f.scope, f.cacheDatabase.getName(), "step", vertex.pathId(), kind, null);
                bindings.add(new io.tapstate.runtime.engine.OperatorMapBinding(at, fence, fence.operatorExecutionKey()));
            }
            var manifest = new io.tapstate.runtime.engine.OperatorRunManifest("flow", fence, bindings);
            var config = isolatedNestMember();
            for (var binding : bindings) {
                var mapConfig = io.tapstate.runtime.engine.nest.NestSettings.defaults().backedStateMaps(binding.mapName());
                mapConfig.getMapStoreConfig().getProperties().setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY,"true");
                config.addMapConfig(mapConfig);
            }
            var member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
            try (var authorization = ExecutionAuthorization.scoped(f.business(), claims, Duration.ofSeconds(10), System::nanoTime, () -> true);
                 var registry = io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member,new ScopedOperatorStateProvider(f.cache,authorization))) {
                registry.install(bindings);
                var names = manifest.forStep("flow","step");
                var rootName = names.nest(List.of(),io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,null).mapName();
                var resolverName = names.nest(List.of("$root"),io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,null).mapName();
                var roots = member.<Object,io.tapstate.runtime.engine.nest.RootAssembly>getMap(rootName);
                var states = member.<Object,io.tapstate.runtime.engine.nest.ResolverState>getMap(resolverName);
                if(killedWorkerJvm) seedInKilledWorker(f,manifest);
                else seedHandoffs(member,manifest);
                assertThat(f.cacheDatabase.getCollection("nest_state").countDocuments(new Document("pendingRelease",true))).isEqualTo(2);
                roots.destroy(); states.destroy();
                var stores = io.tapstate.runtime.engine.nest.NestBinding.onMap(manifest).forStep("flow","step");
                var binding = new io.tapstate.runtime.engine.nest.NestBinding(alias -> null,stores,(from,child) -> {},
                        ignored -> chain -> Optional.of(new io.tapstate.core.event.SourceOrder(1,50)));
                var dag = new com.hazelcast.jet.core.DAG();
                var inputs = new java.util.HashMap<String,com.hazelcast.jet.core.Vertex>();
                for (String alias : List.of("customer","policy","claim")) inputs.put(alias,dag.newVertex(alias+"-empty",
                        com.hazelcast.jet.core.ProcessorMetaSupplier.of(com.hazelcast.jet.core.ProcessorSupplier.of(EmptyNestInput::new))).localParallelism(1));
                var ordinal = new java.util.HashMap<com.hazelcast.jet.core.Vertex,Integer>();
                var assembled = io.tapstate.runtime.engine.nest.NestDag.attach(dag,topology,"step","customer","out",
                        alias -> List.of(inputs.get(alias)),binding,vertex -> ordinal.merge(vertex,1,Integer::sum)-1,null,
                        new io.tapstate.runtime.engine.NodeWidth("step",2,1,null));
                var sink = dag.newVertex("collected",RecoveredNestDocuments.sink("recovered-documents"));
                dag.edge(com.hazelcast.jet.core.Edge.between(assembled,sink)
                        .partitioned((io.tapstate.core.event.Envelope event) -> RecoveredNestDocuments.key(event)));
                member.getJet().newJob(dag).getFuture().toCompletableFuture().get(20,java.util.concurrent.TimeUnit.SECONDS);
                for (int key = 1; key <= 2; key++) {
                    var restored = member.<Object,io.tapstate.runtime.engine.nest.RootAssembly>getMap(rootName).get(List.of("C"+key));
                    var document = restored.render(topology.slots()).orElseThrow();
                    var parents = (List<?>) document.get("$root");
                    assertThat(parents).hasSize(1);
                    var children = (List<?>) ((Map<?,?>)parents.getFirst()).get("child");
                    assertThat(children).hasSize(1);
                    assertThat(((Map<?,?>)children.getFirst()).get("value")).isEqualTo(1);
                }
                RecoveredNestDocuments.assertRecovered(member,"recovered-documents");
            } finally { member.shutdown(); }
        });
    }

    private static void seedHandoffs(com.hazelcast.core.HazelcastInstance member,io.tapstate.runtime.engine.OperatorRunManifest manifest) throws Exception {
        var topology=literalRootTopology();var names=manifest.forStep("flow","step");
        var roots=member.<Object,io.tapstate.runtime.engine.nest.RootAssembly>getMap(names.nest(List.of(),io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,null).mapName());
        var states=member.<Object,io.tapstate.runtime.engine.nest.ResolverState>getMap(names.nest(List.of("$root"),io.tapstate.runtime.engine.OperatorMapCoordinates.NestMap.STATE,null).mapName());
                var spec = topology.vertexAt(List.of("$root"));
                var axes = io.tapstate.runtime.engine.ChainAxes.assign(List.of("policy","claim"));
                for (int key = 1; key <= 2; key++) {
                    String parentId = "P"+key, customer = "C"+key;
                    var parent = Map.<String,Object>of("policy_id",parentId,"customer_id",customer,"policy_no","PN"+key);
                    var assembly = new io.tapstate.runtime.engine.nest.RootAssembly();
                    assembly.applyRoot(Map.of("customer_id",customer),new io.tapstate.core.event.SourceOrder(1,io.tapstate.core.event.SourceOrder.SNAPSHOT_SEQ));
                    assembly.applyElement(new io.tapstate.runtime.engine.nest.ElementRef(List.of("$root"),null,List.of("PN"+key),List.of(parentId)),
                            parent,new io.tapstate.core.event.SourceOrder(1,2),Map.of());
                    roots.set(List.of(customer),assembly);
                    io.tapstate.runtime.engine.nest.NestStore<io.tapstate.runtime.engine.nest.ResolverState> state = new io.tapstate.runtime.engine.nest.NestStore<>() {
                        @Override public io.tapstate.runtime.engine.nest.ResolverState load(Object at) { return states.get(at); }
                        @Override public void save(Object at,io.tapstate.runtime.engine.nest.ResolverState value) { states.set(at,value); }
                        @Override public void remove(Object at) { states.delete(at); }
                        @Override public long count() { return states.size(); }
                    };
                    var receiver = new io.tapstate.runtime.engine.nest.ResolverProcessor(spec,state,(from,child) -> {},axes,
                            Map.of(0,List.of("policy"),1,List.of("claim")));
                    var remaining = new java.util.concurrent.atomic.AtomicInteger(1);
                    var out = org.mockito.Mockito.mock(com.hazelcast.jet.core.Outbox.class, invocation -> {
                        if (invocation.getMethod().getName().equals("bucketCount")) return 1;
                        if (invocation.getMethod().getName().equals("offer")) {
                            Object value = invocation.getArguments()[invocation.getArguments().length-1];
                            return value instanceof com.hazelcast.jet.core.Watermark || remaining.getAndDecrement() > 0;
                        }
                        return org.mockito.Mockito.RETURNS_DEFAULTS.answer(invocation);
                    });
                    receiver.init(out,org.mockito.Mockito.mock(com.hazelcast.jet.core.Processor.Context.class));
                    feedNest(receiver,0,io.tapstate.core.event.Envelope.delete(1,"policy",parent,null).withOrder(new io.tapstate.core.event.SourceOrder(1,1)));
                    receiver.tryProcessWatermark(0,new com.hazelcast.jet.core.Watermark(
                            io.tapstate.runtime.engine.FrontierOrders.pack("policy",new io.tapstate.core.event.SourceOrder(1,50)),axes.axisOf("policy")));
                    feedNest(receiver,1,io.tapstate.core.event.Envelope.insert(3,"claim",Map.of("claim_id","K"+key,"policy_id",parentId,"value",1),null)
                            .withOrder(new io.tapstate.core.event.SourceOrder(1,3)).withSrcPos("original-child-"+key));
                    remaining.set(1);
                    feedNest(receiver,0,io.tapstate.core.event.Envelope.insert(2,"policy",parent,null).withOrder(new io.tapstate.core.event.SourceOrder(1,2)));
                    assertThat(states.get(List.of(parentId)).pending()).isEqualTo(1);
                }
    }
    /** Only the owned worker JVM is killed; the original controller claim and CACHE remain intact. */
    private static void seedInKilledWorker(Fixture f,io.tapstate.runtime.engine.OperatorRunManifest manifest) throws Exception {
        var directory=java.nio.file.Files.createTempDirectory("tapstate-held-worker-");
        var descriptor=directory.resolve("manifest.bin");var ready=directory.resolve("ready");var log=directory.resolve("worker.log");
        try(var out=new java.io.ObjectOutputStream(java.nio.file.Files.newOutputStream(descriptor))){out.writeObject(manifest);}
        Process child=null;
        try {
            String classpath=System.getProperty("surefire.test.class.path",System.getProperty("java.class.path"));
            child=new ProcessBuilder(System.getProperty("java.home")+"/bin/java","-Xmx384m","-cp",classpath,HeldWorker.class.getName(),
                    f.cacheConnection.uri(),f.cacheDatabase.getName(),descriptor.toString(),ready.toString()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
            long deadline=System.nanoTime()+Duration.ofSeconds(30).toNanos();
            while(!java.nio.file.Files.exists(ready) && child.isAlive() && System.nanoTime()<deadline)Thread.sleep(20);
            assertThat(java.nio.file.Files.exists(ready)).withFailMessage("worker did not durably hold its output: %s",java.nio.file.Files.readString(log)).isTrue();
            assertThat(child.isAlive()).isTrue();child.destroyForcibly();assertThat(child.waitFor(10,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(child.exitValue()).isNotZero();
        } finally {
            if(child!=null && child.isAlive()){child.destroyForcibly();child.waitFor(10,java.util.concurrent.TimeUnit.SECONDS);}
            java.nio.file.Files.deleteIfExists(ready);java.nio.file.Files.deleteIfExists(descriptor);java.nio.file.Files.deleteIfExists(log);java.nio.file.Files.deleteIfExists(directory);
        }
    }
    public static final class HeldWorker {
        public static void main(String[] arguments) throws Exception {
            io.tapstate.runtime.engine.OperatorRunManifest manifest;
            try(var input=new java.io.ObjectInputStream(java.nio.file.Files.newInputStream(java.nio.file.Path.of(arguments[2])))){
                manifest=(io.tapstate.runtime.engine.OperatorRunManifest)input.readObject();
            }
            var original=(ExecutionFence)manifest.executionIdentity();var scope=original.scope();
            var business=new CacheBusinessScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation());
            var connection=new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,arguments[0],arguments[1],null);
            try(var cache=MongoCacheDomain.connect(connection,Duration.ofSeconds(5),"held-worker")) {
                var claims=cache.workloadClaims(business);var config=isolatedNestMember();
                for(var binding:manifest.bindings()){
                    var map=io.tapstate.runtime.engine.nest.NestSettings.defaults().backedStateMaps(binding.mapName());
                    map.getMapStoreConfig().getProperties().setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY,"true");config.addMapConfig(map);
                }
                var member=com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
                try(var authorization=ExecutionAuthorization.scoped(business,claims,Duration.ofSeconds(10),System::nanoTime,() -> true);
                    var registry=io.tapstate.runtime.engine.OperatorMapBindings.bindTo(member,new ScopedOperatorStateProvider(cache,authorization))) {
                    registry.install(manifest.bindings());seedHandoffs(member,manifest);
                    java.nio.file.Files.writeString(java.nio.file.Path.of(arguments[3]),"durable-held");
                    new java.util.concurrent.CountDownLatch(1).await();
                } finally {member.shutdown();}
            }
        }
    }

    private static com.hazelcast.config.Config isolatedNestMember() {
        var config = new com.hazelcast.config.Config();
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.getSerializationConfig().addSerializerConfig(new com.hazelcast.config.SerializerConfig()
                .setTypeClass(io.tapstate.core.event.Envelope.class).setImplementation(new io.tapstate.runtime.engine.EnvelopeSerializer()));
        config.setProperty("hazelcast.phone.home.enabled","false"); config.setProperty("hazelcast.shutdownhook.enabled","false");
        config.setProperty("hazelcast.operation.thread.count","2"); config.setProperty("hazelcast.operation.generic.thread.count","2");
        var join = config.getNetworkConfig().getJoin(); join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(false); join.getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        return config;
    }
    private static void feedNest(io.tapstate.runtime.engine.nest.ResolverProcessor receiver,int ordinal,Object value) {
        var queue = new java.util.ArrayDeque<>(); queue.add(value);
        var inbox = org.mockito.Mockito.mock(com.hazelcast.jet.core.Inbox.class);
        org.mockito.Mockito.when(inbox.peek()).thenAnswer(ignored -> queue.peek());
        org.mockito.Mockito.doAnswer(ignored -> { queue.remove(); return null; }).when(inbox).remove();
        receiver.process(ordinal,inbox);
    }
    private static final class EmptyNestInput extends com.hazelcast.jet.core.AbstractProcessor {}

    private static io.tapstate.runtime.engine.nest.NestTopology literalRootTopology() {
        var child = new io.tapstate.core.model.Embed("claim",Map.of("policy_id","policy_id"),io.tapstate.core.model.EmbedAs.ARRAY,"child",List.of("claim_id"),null,null,null);
        var parent = new io.tapstate.core.model.Embed("policy",Map.of("customer_id","customer_id"),io.tapstate.core.model.EmbedAs.ARRAY,"$root",List.of("policy_no"),null,null,List.of(child));
        var tree = new io.tapstate.core.model.TransformBody.Nest(null,null,new io.tapstate.core.model.NestRoot("customer",List.of("customer_id"),null,null,List.of(parent)));
        var tables = Map.of("customer",new io.tapstate.runtime.engine.nest.NestTable("customers",List.of("customer_id")),
                "policy",new io.tapstate.runtime.engine.nest.NestTable("policies",List.of("policy_id")),"claim",new io.tapstate.runtime.engine.nest.NestTable("claims",List.of("claim_id")));
        return io.tapstate.runtime.engine.nest.NestTopology.compile("flow","step",tree,tables::get);
    }

    private static io.tapstate.runtime.engine.nest.RootAssembly rootState(String value) {
        var root = new io.tapstate.runtime.engine.nest.RootAssembly();
        root.applyRoot(Map.of("value", value), new io.tapstate.core.event.SourceOrder(1, 1));
        return root;
    }

    private static io.tapstate.runtime.engine.nest.ResolverState resolverState(String value) {
        var resolver = new io.tapstate.runtime.engine.nest.ResolverState();
        resolver.declare(value, new io.tapstate.core.event.SourceOrder(1, 1));
        return resolver;
    }

    private static Object stateValue(Object state) {
        return switch (state) {
            case io.tapstate.runtime.engine.nest.RootAssembly root -> root.render(List.of()).orElseThrow().get("value");
            case io.tapstate.runtime.engine.nest.ResolverState resolver -> resolver.parentKey();
            case null, default -> state;
        };
    }

    @SuppressWarnings("unchecked") private static com.hazelcast.map.MapStore<Object,Object> mapStore(com.hazelcast.core.HazelcastInstance member,
            io.tapstate.runtime.engine.OperatorMapBinding binding) {
        var properties = new java.util.Properties(); properties.setProperty(io.tapstate.runtime.engine.OperatorMapBindings.SCOPED_PROPERTY,"true");
        var loader = binding.placement().resource() == io.tapstate.spi.store.OperatorPlacement.Resource.NEST_STATE
                ? new io.tapstate.runtime.engine.nest.NestStateMapStoreFactory().newMapStore(binding.mapName(),properties)
                : new io.tapstate.runtime.engine.join.JoinStateMapStoreFactory().newMapStore(binding.mapName(),properties);
        ((com.hazelcast.map.MapLoaderLifecycleSupport)loader).init(member,properties,binding.mapName());
        return (com.hazelcast.map.MapStore<Object,Object>)loader;
    }

    private static TapstateException fenced() { return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null); }
    private static void assertCode(org.assertj.core.api.ThrowableAssert.ThrowingCallable action, IoError code) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(code));
    }
    private static void withFixture(Scenario scenario) {
        withFixture(true, scenario);
    }

    private static void withFixture(boolean seedIntent, Scenario scenario) {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String configName = "app_first_cfg_" + suffix; String cacheName = "app_first_cache_" + suffix;
        try (var configClient = MongoClients.create(CONFIG.getReplicaSetUrl()); var cacheClient = MongoClients.create(CACHE.getReplicaSetUrl())) {
            var configDb = configClient.getDatabase(configName); var cacheDb = cacheClient.getDatabase(cacheName);
            var settings = new MongoConnectionSettings(CONFIG.getReplicaSetUrl(configName), null, Duration.ofSeconds(5));
            var cacheConnection = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, CACHE.getReplicaSetUrl(cacheName), cacheName, null);
            try (var configuration = MongoConfigurationBootstrap.prepare(settings, "cluster-a", "installation-a", "setup-a", 1);
                 var cache = MongoCacheDomain.connect(cacheConnection, Duration.ofSeconds(5), "app-preparation-test")) {
                var master = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.OP), null, "mongodb", Map.of("uri", "mongodb://master.invalid/master"), null, null, null, null);
                var committed = configuration.bindings().commitWithFirstCache(new StorageSetupScope("cluster-a", "installation-a", "setup-a", 1), StorageBinding.Mode.OP, cacheConnection, master);
                var business = committed.preparation().businessScope();
                cache.prepareFirstAuth(committed.firstCreation().orElseThrow());
                cache.prepareInitialBusiness(committed.preparation(),ACTIVE);
                var pipeline = new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: flow\nsource: []\n");
                configuration.artifacts().create(pipeline);
                var scope = new PipelineIntentScope(business.clusterId(), business.bindingVersion(), business.cacheIncarnation(), "flow", 1);
                if (seedIntent) configuration.intents().compareAndSet(scope, 0, new DesiredState("flow", PipelineState.RUNNING, CanonicalHash.of(pipeline)));
                var node = cache.workloadClaims(business).acquire(new WorkloadClaimKey("cluster-a", WorkloadClaimType.NODE_SESSION, "node-a"), OWNER, 1, TTL).claim();
                scenario.run(new Fixture(configuration, cache, configDb, cacheDb, settings, cacheConnection, scope, WorkloadClaimFence.from(node)));
            } finally { configDb.drop(); cacheDb.drop(); }
        } catch (RuntimeException | Error failure) { throw failure; }
        catch (Exception failure) { throw new AssertionError(failure); }
    }
    private record Fixture(MongoConfigurationDomain configuration, MongoCacheDomain cache, MongoDatabase configDatabase,
            MongoDatabase cacheDatabase, MongoConnectionSettings settings, StorageBinding.Connection cacheConnection,
            PipelineIntentScope scope, WorkloadClaimFence node) {
        CacheBusinessScope business() { return new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation()); }
        PipelineFirstStatePreparer preparer(MongoConfigurationDomain configuration, MongoCacheDomain cache) {
            return new PipelineFirstStatePreparer(business(), configuration.preparations(), cache.pipelinePreparations(business(), ACTIVE),
                    () -> Optional.of(node), ACTIVE, CLOCK, TTL);
        }
        long version() { return configDatabase.getCollection("configuration_version").find().first().getLong("revision"); }
        Document pipelineFilter() { return new Document("_id", new Document("clusterId", scope.clusterId()).append("resourceType", "PIPELINE_ACTUATION").append("resourceId", scope.pipelineId())); }
        Document claim() { return cacheDatabase.getCollection("workload_claims").find(pipelineFilter()).first(); }
        Document state() { return cacheDatabase.getCollection("pipeline_state").find().first(); }
        Map<String, List<Document>> snapshot() {
            var out = new java.util.TreeMap<String, List<Document>>();
            for (String table : List.of("workload_claims", "pipeline_state", "cache_identity")) out.put(table, cacheDatabase.getCollection(table).find().sort(new Document("_id", 1)).into(new ArrayList<>()));
            return out;
        }
    }
    @FunctionalInterface private interface Scenario { void run(Fixture fixture) throws Exception; }
}
