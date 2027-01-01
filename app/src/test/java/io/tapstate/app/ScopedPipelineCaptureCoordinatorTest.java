package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.*;
import io.tapstate.core.lifecycle.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.scheduler.ConvergeStatus;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.runtime.scheduler.PipelineConverger;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.runtime.srs.*;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class ScopedPipelineCaptureCoordinatorTest {
    @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings = {"baseline", "guard", "authorization", "disabled", "mapping"})
    void positionEditPostDrainRefusalRestoresOnlyAnAuthorizedCurrentSource(String changed) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            stopPositionEditTimer(f);
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var expected = positionStates(f, held);
            var original = expected.get(held.preparation().captureId());
            var model = new SourceModel(List.of(new SourceTable("orders", List.of(), List.of(), List.of())));
            f.memory.schemas().save(new DiscoveredSourceModel("input", f.source.connector(), 1, model));
            var artifacts = mock(ArtifactStore.class);
            when(artifacts.get("input")).thenReturn(Optional.of(f.source));
            f.coordinator.withSavedSources(artifacts, f.memory.schemas());
            when(f.configuration.readForSource(BUSINESS, "input", held.preparation().captureId())).thenReturn(Optional.of(held.preparation()));
            var configured = mock(ConfiguredCaptureRun.class);
            when(configured.port(any(), any(), any(), any())).thenReturn(mock(PdkCapturePort.class));
            org.springframework.test.util.ReflectionTestUtils.setField(ownerOf(f, held), "configured", configured);
            var replicas = mock(NativeSrsReplicaCoordinator.class);
            f.coordinator.withReplicas(replicas);
            var valid = new AtomicBoolean(true);
            var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            Runnable guard = () -> { if (!valid.get()) throw failure; };
            doAnswer(call -> {
                if (changed.equals("baseline")) when(f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain()))
                        .thenReturn(Optional.of(changedCheckpoint(original, "checkpoint")));
                if (changed.equals("guard")) valid.set(false);
                if (changed.equals("authorization")) when(f.authorization.requireCapture(BUSINESS, WorkloadClaimFence.from(held.claim()))).thenThrow(failure);
                if (changed.equals("disabled")) when(artifacts.get("input")).thenReturn(Optional.empty());
                if (changed.equals("mapping")) when(f.configuration.readForSource(BUSINESS, "input", held.preparation().captureId()))
                        .thenReturn(Optional.empty());
                if (changed.equals("disabled") || changed.equals("mapping")) valid.set(false);
                return null;
            }).when(replicas).drainCaptureForPosition(held.preparation().captureId(), held.chain());
            assertThatThrownBy(() -> f.coordinator.isolatePositions(expected, guard)).isInstanceOf(TapstateException.class);
            if (changed.equals("baseline") || changed.equals("guard")) {
                verify(replicas).reconcile(eq(f.source), eq(held.preparation()), any(), eq(model), any(), any());
            } else {
                verify(replicas, never()).reconcile(any(), any(), any(), any(), any(), any());
            }
            verify(held.tail(), never()).close();
        }
    }

    private static Map<String, SrsChainState> unrelatedPositionState(Fixture f) {
        var state = new SrsChainState("unrelated-chain", "unrelated-capture", null, 0, Set.of(), Set.of(), 0, null, null, 0, 0);
        when(f.sources.srs(BUSINESS, () -> {}).chains().load(state.miningChainId())).thenReturn(Optional.of(state));
        return Map.of(state.captureId(), state);
    }

    @Test @SuppressWarnings("unchecked")
    void positionEditConfigurationIsCheckedAgainAfterTheOwnerWait() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var calls = Executors.newSingleThreadExecutor()) {
            stopPositionEditTimer(f);
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var expected = positionStates(f, held);
            var original = expected.get(held.preparation().captureId());
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            when(chains.load(held.chain())).thenAnswer(call -> {
                entered.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return Optional.of(original);
            });
            var owner = ownerOf(f, held);
            synchronized (f.coordinator) {
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleOwnerOperation", owner,
                        (Runnable) () -> org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintainOwner", owner));
            }
            var valid = new AtomicBoolean(true);
            var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            Runnable guard = () -> { if (!valid.get()) throw failure; };
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                var editing = calls.submit(() -> f.coordinator.isolatePositions(expected, guard));
                var gates = (Set<String>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "positionEdits");
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(() -> gates.contains(held.preparation().captureId()));
                valid.set(false);
                release.countDown();
                assertThatThrownBy(() -> editing.get(3, TimeUnit.SECONDS)).hasCause(failure);
                verify(held.tail(), never()).close();
            } finally { release.countDown(); }
        }
    }

    private record PositionEditRestore(OwnedShared held, Map<String, SrsChainState> expected,
            ArtifactStore artifacts, WorkloadClaim successor, NativeSrsCaptureRunUnit.Tail tail) {}

    private static PositionEditRestore preparePositionEditRestore(Fixture f) throws Exception {
        stopPositionEditTimer(f);
        var held = ownedShared(f);
        retainSourceLog(f, held, "input");
        held.run().stopCapture("flow", false);
        var baseline = changedCheckpoint(positionStates(f, held).get(held.preparation().captureId()), "checkpoint");
        when(f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain())).thenReturn(Optional.of(baseline));
        var expected = Map.of(held.preparation().captureId(), baseline);
        var artifacts = mock(ArtifactStore.class);
        when(artifacts.get("input")).thenReturn(Optional.of(f.source));
        var model = new SourceModel(List.of(new SourceTable("orders", List.of(), List.of(), List.of())));
        f.memory.schemas().save(new DiscoveredSourceModel("input", f.source.connector(), 1, model));
        f.coordinator.withSavedSources(artifacts, f.memory.schemas());
        when(f.configuration.readForSource(BUSINESS, "input", held.preparation().captureId())).thenReturn(Optional.of(held.preparation()));
        when(f.configuration.issueForSource(eq(BUSINESS), eq("input"), anyString(), anyString(), any()))
                .thenReturn(new CaptureCreationResult.AlreadyIssued(held.preparation()));
        var artifact = f.connectors.resolve("fixture");
        when(f.connectors.resolveCaptureStartup("fixture")).thenReturn(artifact);
        when(f.notes.openCaptureScopes(any(), any())).thenCallRealMethod();
        when(f.notes.prepareSharedOrigin(any(), any())).thenCallRealMethod();
        var old = held.claim();
        var successor = new WorkloadClaim(old.key(), old.owner(), old.claimGeneration() + 1,
                old.executionGeneration(), old.topologyRevision(), old.leaseUntil());
        when(f.ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(true, successor));
        var tail = mock(NativeSrsCaptureRunUnit.Tail.class);
        when(tail.health()).thenReturn(new CaptureHealth());
        var chains = f.sources.srs(BUSINESS, () -> {}).chains();
        var current = new AtomicReference<>(baseline);
        when(chains.load(held.chain())).thenAnswer(call -> Optional.of(current.get()));
        var opened = new SrsChainState(baseline.miningChainId(), baseline.captureId(), baseline.retention(), baseline.epoch() + 1,
                baseline.requestedTables(), baseline.servingTables(), baseline.checkpointRevision(), baseline.checkpoint(),
                baseline.checkpointAt(), baseline.consumerCount(), baseline.consumerRevision(), baseline.resumeOverride(), baseline.pendingFreshFull());
        when(chains.openServingEpochForStartup(eq(held.chain()), anyLong(), anyLong(), anySet(), any())).thenAnswer(call -> {
            current.set(opened); return Optional.of(opened);
        });
        when(chains.requestTables(eq(held.chain()), anySet(), any())).thenAnswer(call -> current.get());
        when(chains.openEpoch(eq(held.chain()), eq(baseline.epoch()), any())).thenAnswer(call -> {
            current.set(opened); return OptionalLong.of(opened.epoch());
        });
        when(chains.publishServingTables(eq(held.chain()), eq(opened.epoch()), anySet(), any())).thenReturn(true);
        doReturn(tail).when(f.runtime).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        doReturn(tail).when(f.runtime).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean(), anyBoolean());
        return new PositionEditRestore(held, expected, artifacts, successor, tail);
    }

    @Test void positionEditConfigurationChangeDuringCheckpointingCompletesRetirement() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var setup = preparePositionEditRestore(f);
            var current = new AtomicBoolean(true);
            var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            doAnswer(call -> { current.set(false); return null; }).when(setup.held().tail()).finishCheckpointing();
            var edit = f.coordinator.isolatePositions(setup.expected(), () -> { if (!current.get()) throw failure; });
            verify(setup.held().tail()).close();
            var owners = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "owners");
            assertThat(owners.containsKey(setup.held().preparation().captureId())).isFalse();
            edit.close();
            edit.restoreAfterFailure(failure);
            assertThat(failure.getSuppressed()).isEmpty();
            var replacement = ownerOf(f, setup.held());
            assertThat(org.springframework.test.util.ReflectionTestUtils.getField(replacement, "fence"))
                    .isEqualTo(WorkloadClaimFence.from(setup.successor()));
        }
    }

    @Test void positionEditRetiredSourceRestartsWithAFreshClaimAfterFailure() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var setup = preparePositionEditRestore(f);
            var oldOwner = ownerOf(f, setup.held());
            var edit = f.coordinator.isolatePositions(setup.expected());
            verify(setup.held().tail()).close();
            var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            edit.close();
            edit.restoreAfterFailure(failure);
            assertThat(failure.getSuppressed()).isEmpty();
            verify(setup.artifacts()).get("input");
            verify(f.ownership, atLeastOnce()).acquireInitial(any());
            verify(f.ownership, times(2)).acquireInitial(new CaptureId(setup.held().preparation().captureId()));

            var replacement = ownerOf(f, setup.held());
            assertThat(replacement).isNotNull().isNotSameAs(oldOwner);
            assertThat(org.springframework.test.util.ReflectionTestUtils.getField(replacement, "fence"))
                    .isEqualTo(WorkloadClaimFence.from(setup.successor()));
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(replacement, "physical");
            assertThat(physical).isNotNull();
            assertThat(org.springframework.test.util.ReflectionTestUtils.getField(physical, "tail")).isSameAs(setup.tail());
        }
    }

    @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings = {"deleted", "disabled", "changed", "claim", "authorization"})
    void positionEditRestorationCannotReuseAnInvalidSourceOrClaim(String changed) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var setup = preparePositionEditRestore(f);
            var edit = f.coordinator.isolatePositions(setup.expected());
            if (changed.equals("deleted")) when(setup.artifacts().get("input")).thenReturn(Optional.empty());
            if (changed.equals("disabled")) when(setup.artifacts().get("input")).thenReturn(Optional.of(new SourceResource(
                    f.source.id(), null, f.source.connector(), f.source.config(), SourceMode.CDC, f.source.tables(),
                    new Srs("key", null, null, null, false), null)));
            if (changed.equals("changed")) when(f.configuration.readForSource(BUSINESS, "input", setup.held().preparation().captureId()))
                    .thenReturn(Optional.empty());
            if (changed.equals("claim")) when(f.ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(false, null));
            if (changed.equals("authorization")) when(f.authorization.requireCapture(BUSINESS, WorkloadClaimFence.from(setup.successor())))
                    .thenThrow(new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null));
            clearInvocations(f.ownership);
            var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            edit.close();
            edit.restoreAfterFailure(failure);
            var owners = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "owners");
            assertThat(owners.containsKey(setup.held().preparation().captureId())).isFalse();
            verify(f.runtime, never()).startTail(any(), any(), eq(WorkloadClaimFence.from(setup.successor())), any(), any(), any(), any(), anyBoolean(), anyBoolean());
            verify(f.runtime, never()).startTail(any(), any(), eq(WorkloadClaimFence.from(setup.successor())), any(), any(), any(), any(), anyBoolean());
            if (!changed.equals("claim") && !changed.equals("authorization")) verify(f.ownership, never()).acquire(any());
        }
    }

    private static void stopPositionEditTimer(Fixture f) throws Exception {
        var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
        timer.shutdownNow();
        assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
        awaitOwnerOperations(f);
    }

    @Test void positionEditStaleChainCannotPauseReplicaWriters() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            stopPositionEditTimer(f);
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var expected = positionStates(f, held);
            var original = expected.get(held.preparation().captureId());
            when(f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain())).thenReturn(Optional.of(changedCheckpoint(original, "checkpoint")));
            var replicas = mock(NativeSrsReplicaCoordinator.class);
            f.coordinator.withReplicas(replicas);
            assertThatThrownBy(() -> f.coordinator.isolatePositions(expected)).isInstanceOf(TapstateException.class);
            verifyNoInteractions(replicas);
        }
    }

    @Test void positionEditNoOwnerStillRejectsAChangedChainBaseline() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            stopPositionEditTimer(f);
            var held = ownedShared(f);
            var expected = positionStates(f, held);
            held.run().stopCapture("flow", false);
            var original = expected.get(held.preparation().captureId());
            when(f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain())).thenReturn(Optional.of(changedCheckpoint(original, "checkpoint")));
            assertThatThrownBy(() -> f.coordinator.isolatePositions(expected))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        }
    }

    @Test void positionEditPendingFailureReportsKeepTheirOriginalProof() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report = pendingTailFailure(f);
            report.held().run().stopCapture("flow", false);
            var expected = positionStates(f, report.held());
            assertThatCode(report.original()::run).doesNotThrowAnyException();
            try {
                var failure = catchThrowable(() -> f.coordinator.isolatePositions(expected));
                assertThatCode(report.original()::run).doesNotThrowAnyException();
                assertThatCode(report.local()::run).doesNotThrowAnyException();
                assertThat(failure).isInstanceOf(TapstateException.class);
            } finally { report.settled().run(); }
        }
    }

    @Test void positionEditFailedReplicaDrainReconcilesTheStillValidOwner() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            stopPositionEditTimer(f);
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var expected = positionStates(f, held);
            var model = new SourceModel(List.of(new SourceTable("orders", List.of(), List.of(), List.of())));
            f.memory.schemas().save(new DiscoveredSourceModel("input", f.source.connector(), 1, model));
            f.coordinator.withSavedSources(f.memory.artifacts(), f.memory.schemas());
            when(f.configuration.readForSource(BUSINESS, "input", held.preparation().captureId())).thenReturn(Optional.of(held.preparation()));
            var configured = mock(ConfiguredCaptureRun.class);
            when(configured.port(any(), any(), any(), any())).thenReturn(mock(PdkCapturePort.class));
            org.springframework.test.util.ReflectionTestUtils.setField(ownerOf(f, held), "configured", configured);
            var replicas = mock(NativeSrsReplicaCoordinator.class);
            f.coordinator.withReplicas(replicas);
            var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "pause receipt"), null);
            doThrow(failure).when(replicas).drainCaptureForPosition(held.preparation().captureId(), held.chain());
            assertThatThrownBy(() -> f.coordinator.isolatePositions(expected)).isSameAs(failure);
            verify(replicas).reconcile(eq(f.source), eq(held.preparation()), any(), eq(model), any(), any());
            verify(held.tail(), never()).close();
        }
    }

    @Test
    void positionEditingAcceptsOnlyItsOwnRetirementCheckpointFlush() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var expected = positionStates(f, held);
            var original = expected.get(held.preparation().captureId());
            var flushed = changedCheckpoint(original, "checkpoint");
            var current = new AtomicReference<>(original);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            when(chains.load(held.chain())).thenAnswer(call -> Optional.of(current.get()));
            doAnswer(call -> { current.set(flushed); return null; }).when(held.tail()).finishCheckpointing();
            try (var edit = f.coordinator.isolatePositions(expected)) {
                assertThat(edit.flushed(original)).isEqualTo(flushed);
            }
        }
    }

    @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings = {"revision", "epoch", "consumers", "tables", "override"})
    void aCheckpointFlushCannotRefreshUnrelatedOrUnversionedChanges(String change) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var original = changedCheckpoint(positionStates(f, held).get(held.preparation().captureId()), "checkpoint");
            assertThatThrownBy(() -> ScopedPipelineCaptureCoordinator.requireCheckpointFlush(original, changedCheckpoint(original, change)))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        }
    }

    @Test
    void aCheckpointChangedBeforeRetirementCannotBecomeTheEditBaseline() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var expected = positionStates(f, held);
            var original = expected.get(held.preparation().captureId());
            when(f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain())).thenReturn(Optional.of(changedCheckpoint(original, "checkpoint")));
            clearInvocations(held.tail());
            assertThatThrownBy(() -> f.coordinator.isolatePositions(expected)).isInstanceOf(TapstateException.class);
            verify(held.tail(), never()).finishCheckpointing();
            verify(held.tail(), never()).close();
        }
    }

    private static SrsChainState changedCheckpoint(SrsChainState original, String change) {
        var tables = change.equals("tables") ? Set.of("different") : original.requestedTables();
        var override = change.equals("override") ? new SourceResumeOverride("changed", original.epoch(), Instant.EPOCH) : original.resumeOverride();
        return new SrsChainState(original.miningChainId(), original.captureId(), original.retention(),
                original.epoch() + (change.equals("epoch") ? 1 : 0), tables, original.servingTables(),
                original.checkpointRevision() + (change.equals("revision") ? 0 : 1),
                original.checkpoint() == null ? new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(original.epoch(), 0), "before"),
                        original.servingTables().stream().collect(java.util.stream.Collectors.toMap(table -> table,
                                table -> new SrsTableCheckpoint(new SrsModelKey(original.miningChainId(), table,
                                        BUSINESS.cacheIncarnation(), original.epoch(), 0), -1)))) : original.checkpoint(),
                (original.checkpointAt() == null ? Instant.EPOCH : original.checkpointAt()).plusNanos(1), original.consumerCount() + (change.equals("consumers") ? 1 : 0),
                original.consumerRevision() + (change.equals("consumers") ? 1 : 0), override, original.pendingFreshFull());
    }

    private static Map<String, SrsChainState> positionStates(Fixture f, OwnedShared held) {
        return Map.of(held.preparation().captureId(), f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain()).orElseThrow());
    }

    @Test @SuppressWarnings("unchecked")
    void positionEditingWaitsForOnlyItsCapturePruneBeforeAdmittingAnotherReader() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var calls = Executors.newFixedThreadPool(2)) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            held.run().stopCapture("flow", false);
            String capture = held.preparation().captureId();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var policy = new SrsRetentionPolicy(1, Map.of("orders", 1), true);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            when(chains.trimOnlyChains(null, 8)).thenReturn(new SrsChainStore.TrimOnlyPage(
                    List.of(new SrsChainStore.TrimOnlyChain(held.chain(), capture, policy)), null));
            when(f.ownership.acquireInitial(new CaptureId(capture))).thenAnswer(call -> {
                entered.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return new CaptureOwnership.Permit(true, held.claim());
            });
            var pruning = calls.submit(f.coordinator::pruneStoppedLogs);
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
                assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models()))
                        .isInstanceOf(RingNotOpenYet.class);
                try (var unrelated = f.coordinator.isolatePositions(unrelatedPositionState(f))) {
                    assertThat(pruning).isNotDone();
                }
                var editing = calls.submit(() -> f.coordinator.isolatePositions(positionStates(f, held)));
                var gates = (Set<String>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "positionEdits");
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(() -> gates.contains(capture));
                assertThat(editing).isNotDone();
                release.countDown();
                pruning.get(3, TimeUnit.SECONDS);
                editing.get(3, TimeUnit.SECONDS).close();
            } finally { release.countDown(); }
        }
    }

    @Test @SuppressWarnings("unchecked")
    void anInterruptedPositionWaitRetainsItsCauseAndReleasesAdmission() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            held.run().stopCapture("flow", false);
            String capture = held.preparation().captureId();
            var operations = (Map<String, CompletableFuture<Void>>) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "captureOperations");
            var pending = new CompletableFuture<Void>();
            synchronized (f.coordinator) { operations.put(capture, pending); }
            var failure = new CompletableFuture<Throwable>();
            var interrupted = new AtomicBoolean();
            var started = new CountDownLatch(1);
            Thread waiter = new Thread(() -> {
                started.countDown();
                try { f.coordinator.isolatePositions(positionStates(f, held)).close(); }
                catch (RuntimeException | Error caught) { interrupted.set(Thread.currentThread().isInterrupted()); failure.complete(caught); }
            });
            try {
                waiter.start();
                assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
                waiter.interrupt();
                assertThat(failure.get(3, TimeUnit.SECONDS)).isInstanceOfSatisfying(TapstateException.class,
                        caught -> {
                            assertThat(caught.code()).isEqualTo(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE);
                            assertThat(caught.getCause()).isInstanceOf(InterruptedException.class);
                        });
                assertThat(interrupted).isTrue();
            } finally {
                synchronized (f.coordinator) { operations.remove(capture, pending); }
                pending.complete(null);
                waiter.interrupt();
                waiter.join(3000);
            }
            try (var edit = f.coordinator.isolatePositions(positionStates(f, held))) {
                assertThat(waiter.isAlive()).isFalse();
            }
        }
    }

    @Test @SuppressWarnings("unchecked")
    void positionEditingDrainsARealOwnerOperationWithoutHoldingTheRegistry() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var calls = Executors.newSingleThreadExecutor()) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var owner = ownerOf(f, held);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            var original = chains.load(held.chain());
            var expected = Map.of(held.preparation().captureId(), original.orElseThrow());
            when(chains.load(held.chain())).thenAnswer(call -> {
                entered.countDown();
                assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                return original;
            });
            synchronized (f.coordinator) {
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleOwnerOperation", owner,
                        (Runnable) () -> org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintainOwner", owner));
            }
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                String capture = held.preparation().captureId();
                var editing = calls.submit(() -> f.coordinator.isolatePositions(expected));
                var gates = (Set<String>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "positionEdits");
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(() -> gates.contains(capture));
                assertThat(editing).isNotDone();
                try (var unrelated = f.coordinator.isolatePositions(unrelatedPositionState(f))) {
                    verify(held.tail(), never()).close();
                }
                release.countDown();
                editing.get(3, TimeUnit.SECONDS).close();
                verify(held.tail()).close();
            } finally { release.countDown(); }
        }
    }

    @Test void aFailedPositionRetirementCanRetryItsOriginalPhysicalClose() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "close"), null);
            doThrow(failure).doNothing().when(held.tail()).close();
            assertThatThrownBy(() -> f.coordinator.isolatePositions(positionStates(f, held)))
                    .isSameAs(failure);
            try (var edit = f.coordinator.isolatePositions(positionStates(f, held))) {
                verify(held.tail(), times(2)).close();
            }
        }
    }

    @Test void positionEditingRetiresTheDemandedReaderAndExcludesItsNextAttachment() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            verify(held.tail(), never()).close();
            try (var edit = f.coordinator.isolatePositions(positionStates(f, held))) {
                verify(held.tail()).close();
                assertThatThrownBy(() -> f.coordinator.isolatePositions(positionStates(f, held)))
                        .isInstanceOf(TapstateException.class);
                var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
                assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models()))
                        .isInstanceOf(RingNotOpenYet.class);
            }
            assertThatCode(() -> f.coordinator.isolatePositions(positionStates(f, held)).close())
                    .doesNotThrowAnyException();
        }
    }

    @Test void positionEditingCannotRetireAnAttachedReaderAndReleasesFailedExclusion() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            assertThatThrownBy(() -> f.coordinator.isolatePositions(positionStates(f, held)))
                    .isInstanceOf(TapstateException.class);
            verify(held.tail(), never()).close();
            held.run().stopCapture("flow", false);
            assertThatCode(() -> f.coordinator.isolatePositions(positionStates(f, held)).close())
                    .doesNotThrowAnyException();
        }
    }

    @Test void repeatedDisableHintsCoalesceWithoutPostponingTheFallbackScan() {
        try (var f = new Fixture()) {
            long first = TimeUnit.SECONDS.toNanos(1);
            assertThat(f.coordinator.sourceScanDue(first)).isEqualTo(ScopedPipelineCaptureCoordinator.SourceScan.PERIODIC);
            assertThat(f.coordinator.sourceScanDue(first + 1)).isEqualTo(ScopedPipelineCaptureCoordinator.SourceScan.NONE);
            f.coordinator.sourceLogDisabled();
            f.coordinator.sourceLogDisabled();
            assertThat(f.coordinator.sourceScanDue(first + 2)).isEqualTo(ScopedPipelineCaptureCoordinator.SourceScan.REQUESTED);
            assertThat(f.coordinator.sourceScanDue(first + 3)).isEqualTo(ScopedPipelineCaptureCoordinator.SourceScan.NONE);
            assertThat(f.coordinator.sourceScanDue(first + TimeUnit.SECONDS.toNanos(10)))
                    .isEqualTo(ScopedPipelineCaptureCoordinator.SourceScan.PERIODIC);
        }
    }

    @Test void aFailedFastReadGetsOneMoreChanceBeforeThePeriodicScan() {
        try (var f = new Fixture()) {
            var artifacts = mock(ArtifactStore.class);
            when(artifacts.list()).thenReturn(List.of()).thenThrow(new IllegalStateException("unavailable"))
                    .thenReturn(List.of());
            f.coordinator.withSavedSources(artifacts, f.memory.schemas());
            verify(artifacts, timeout(4000)).list();
            f.coordinator.sourceLogDisabled();
            verify(artifacts, timeout(4000).times(3)).list();
        }
    }

    @Test void aNewHintDuringFailureKeepsItsOwnBoundedReadRetry() throws Exception {
        try (var f = new Fixture()) {
            var artifacts = mock(ArtifactStore.class);
            when(artifacts.list()).thenReturn(List.of()).thenAnswer(call -> {
                f.coordinator.sourceLogDisabled();
                throw new IllegalStateException("first read unavailable");
            }).thenThrow(new IllegalStateException("still unavailable"));
            f.coordinator.withSavedSources(artifacts, f.memory.schemas());
            runMaintenance(f);
            verify(artifacts).list();
            f.coordinator.sourceLogDisabled();
            runMaintenance(f); // The failing read queues another hint.
            runMaintenance(f); // The new hint fails independently.
            runMaintenance(f); // Its single retry must consume the request.
            verify(artifacts, times(4)).list();
            verify(artifacts, after(1500).times(4)).list();
        }
    }

    @Test void aFailedSourceListKeepsDemandUntilTheRequestedRetry() throws Exception {
        verifyFailedSourceRead(false);
    }

    @Test void aFailedSourceRemovalLookupKeepsDemandUntilTheRequestedRetry() throws Exception {
        verifyFailedSourceRead(true);
    }

    private static void verifyFailedSourceRead(boolean failLookup) throws Exception {
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(ScopedPipelineCaptureCoordinator.class);
        var previous = logger.getLevel();
        var events = new LinkedBlockingQueue<ch.qos.logback.classic.spi.ILoggingEvent>();
        var appender = new ch.qos.logback.core.AppenderBase<ch.qos.logback.classic.spi.ILoggingEvent>() {
            @Override protected void append(ch.qos.logback.classic.spi.ILoggingEvent event) {
                if ("Could not read enabled SRS Sources".equals(event.getFormattedMessage())) events.add(event);
            }
        };
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var capture = held.preparation().captureId();
            when(f.sources.srs(BUSINESS, () -> {}).chains().trimOnlyChains(null, 8))
                    .thenReturn(new SrsChainStore.TrimOnlyPage(List.of(), null));
            var artifacts = mock(ArtifactStore.class);
            var failure = new IllegalStateException("Source configuration unavailable");
            var allowRecovery = new CountDownLatch(1);
            var scans = new AtomicInteger();
            when(artifacts.list()).thenAnswer(call -> {
                int scan = scans.incrementAndGet();
                if (scan == 1) return List.of(f.source);
                if (scan == 2 && !failLookup) throw failure;
                if (scan == 3 && !allowRecovery.await(4, TimeUnit.SECONDS)) throw new AssertionError("Retry blocked");
                return List.of();
            });
            when(artifacts.getAll(Set.of("input"))).thenAnswer(call -> {
                if (failLookup && scans.get() == 2) throw failure;
                return Map.of();
            });
            appender.start();
            logger.addAppender(appender);
            logger.setLevel(ch.qos.logback.classic.Level.DEBUG);
            try {
                f.coordinator.withSavedSources(artifacts, f.memory.schemas());
                runMaintenance(f);
                verify(artifacts).list();
                f.coordinator.sourceLogDisabled();
                var event = events.poll(4, TimeUnit.SECONDS);
                assertThat(event).isNotNull();
                assertThat(event.getLevel()).isEqualTo(ch.qos.logback.classic.Level.DEBUG);
                assertThat(((ch.qos.logback.classic.spi.ThrowableProxy) event.getThrowableProxy()).getThrowable())
                        .isSameAs(failure);
                assertThat(f.coordinator.isSourceLogAttached("input", capture)).isTrue();
                verify(held.tail(), never()).close();
            } finally {
                allowRecovery.countDown();
            }
            runMaintenance(f);
            awaitDemandRemoval(f, "input", capture);
            verify(held.tail(), timeout(4000)).close();
            assertThat(scans).hasValue(3);
            verify(artifacts, times(failLookup ? 2 : 1)).getAll(Set.of("input"));
            assertThat(events).isEmpty();
        } finally {
            logger.detachAppender(appender);
            appender.stop();
            logger.setLevel(previous);
        }
    }

    @Test void aReenabledSourceSurvivesAStaleRemovalSnapshot() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var artifacts = mock(ArtifactStore.class);
            when(artifacts.list()).thenReturn(List.of(f.source)).thenAnswer(call -> {
                // The list has been read, but the source was enabled again before detachment.
                f.coordinator.sourceLogDisabled();
                return List.of();
            }).thenReturn(List.of(f.source));
            when(artifacts.getAll(Set.of("input"))).thenReturn(Map.of("input", f.source));
            f.coordinator.withSavedSources(artifacts, f.memory.schemas());
            runMaintenance(f);
            verify(artifacts).list();
            f.coordinator.sourceLogDisabled();
            runMaintenance(f);
            runMaintenance(f);
            verify(artifacts, times(3)).list();
            verify(artifacts).getAll(Set.of("input"));
            assertThat(f.coordinator.isSourceLogAttached("input", held.preparation().captureId())).isTrue();
            verify(held.tail(), never()).close();
        }
    }

    @Test void disablingAfterAScanRechecksOnlyTheDemandThatIsStillSaved() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            retainSourceLog(f, held, "other");
            held.run().stopCapture("flow", false);
            var other = new SourceResource("other", null, f.source.connector(), f.source.config(),
                    SourceMode.CDC, f.source.tables(), f.source.srs(), null);
            var saved = new AtomicReference<List<Resource>>(List.of(f.source, other));
            var artifacts = mock(ArtifactStore.class);
            when(artifacts.list()).thenAnswer(call -> saved.get());
            f.coordinator.withSavedSources(artifacts, f.memory.schemas());
            runMaintenance(f);
            verify(artifacts).list();
            var disabled = new SourceResource("input", null, f.source.connector(), f.source.config(),
                    SourceMode.CDC, f.source.tables(), new Srs("key", null, null, null, false), null);
            saved.set(List.of(disabled, other));
            // A late hint for a disable that has already been reversed cannot detach the live source.
            saved.set(List.of(f.source, other));
            f.coordinator.sourceLogDisabled();
            runMaintenance(f);
            verify(artifacts, times(2)).list();
            assertThat(f.coordinator.isSourceLogAttached("input", held.preparation().captureId())).isTrue();
            saved.set(List.of(disabled, other));
            f.coordinator.sourceLogDisabled();
            String capture = held.preparation().captureId();
            runMaintenance(f);
            awaitDemandRemoval(f, "input", capture);
            assertThat(f.coordinator.isSourceLogAttached("other", capture)).isTrue();
            verify(held.tail(), never()).close();
            saved.set(List.of());
            f.coordinator.sourceLogDisabled();
            runMaintenance(f);
            awaitDemandRemoval(f, "other", capture);
            verify(held.tail(), timeout(4000)).close();
        }
    }

    // Queue a complete pass on the real worker so it cannot overlap the periodic task.
    private static void runMaintenance(Fixture f) throws Exception {
        var worker = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                .getField(f.coordinator, "maintenance");
        worker.submit(() -> {
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
        }).get(4, TimeUnit.SECONDS);
    }

    private static void awaitDemandRemoval(Fixture f, String source, String capture) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(4))
                .until(() -> !f.coordinator.isSourceLogAttached(source, capture));
    }

    @Test void anExpiredCallbackDrainCancelsWithoutCheckpointOrRelease() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var readers = mock(PdkCapturePort.HostShutdown.class);
            var drain = new CompletableFuture<Void>();
            when(readers.drain()).thenReturn(drain);
            f.coordinator.withOrderlyCaptureShutdown(readers);
            var held = ownedShared(f, true);
            long expired = System.nanoTime();
            assertThatThrownBy(() -> f.coordinator.closeForOrderlyStop(expired))
                    .isInstanceOf(TapstateException.class);
            verify(readers).stop(expired);
            verify(held.tail(), never()).finishCheckpointing();
            verify(f.ownership, never()).release(held.claim());
            drain.complete(null);
            f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline());
            verify(f.ownership).release(held.claim());
        }
    }

    @Test void orderlyStopPreservesTheFirstCheckpointFailureAndStillRetiresTheOriginalReader() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var readers = mock(PdkCapturePort.HostShutdown.class);
            when(readers.drain()).thenReturn(CompletableFuture.completedFuture(null));
            f.coordinator.withOrderlyCaptureShutdown(readers);
            var held = ownedShared(f, true);
            var refused = StorageRuntime.unavailable();
            doAnswer(call -> {
                f.tailGuard.get().run();
                throw refused;
            }).when(held.tail()).finishCheckpointing();
            assertThatThrownBy(() -> f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline())).isSameAs(refused);
            var order = inOrder(readers, held.tail(), f.ownership);
            order.verify(readers).drain();
            order.verify(held.tail()).finishCheckpointing();
            order.verify(readers).stop(anyLong());
            order.verify(held.tail()).close();
            order.verify(f.ownership).release(held.claim());
        }
    }

    @Test void anUnconfirmedReaderCannotReleaseItsClaimAtOrderlyStop() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f, true);
            var timeout = StorageRuntime.unavailable();
            doThrow(timeout).doNothing().when(held.tail()).close();
            assertThatThrownBy(() -> f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline())).isSameAs(timeout);
            verify(f.ownership, never()).release(held.claim());
            f.coordinator.close();
            verify(f.ownership).release(held.claim());
            verify(held.tail()).finishCheckpointing();
        }
    }

    private static final class StartupBarrier {
        private final CountDownLatch parked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicReference<Thread> worker = new AtomicReference<>();

        void pause() {
            worker.set(Thread.currentThread());
            parked.countDown();
            try {
                if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("startup was not released");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
        }

        boolean drain(PdkCapturePort.HostShutdown host) throws Exception {
            CompletableFuture<Void> drained;
            boolean pending;
            try {
                assertThat(parked.await(5, TimeUnit.SECONDS)).isTrue();
                drained = host.drain();
                pending = !drained.isDone();
            } finally {
                release.countDown();
            }
            drained.get(3, TimeUnit.SECONDS);
            worker.get().join(3000);
            assertThat(worker.get().isAlive()).isFalse();
            return pending;
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"admitted", "late", "fenced"})
    void hostDrainAccountsForThePrivateStartAnchor(String outcome, @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
            throws Exception {
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var context = new DirectChannelContext(SCOPE, "channel", "input", "capture");
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), OWNER, 4, 0, 1);
        var cursor = new ConsumerOffset(context.consumerId(), Map.of(), null, List.of(), null, 0, Map.of(),
                ConsumerProgressKind.DIRECT_SOURCE);
        var opened = new DirectChannelProgress(context, Set.of("orders"), 1,
                new DirectCaptureWindow(1, fence, PIPELINE, null, 0, 0, null, null), null, cursor, null);
        var channels = mock(DirectChannelStore.class, RETURNS_SELF);
        var barrier = new StartupBarrier();
        boolean admitted = !outcome.equals("late");
        var refusal = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        Runnable resolving = () -> {
            if (!admitted) barrier.pause();
        };
        var anchors = new CopyOnWriteArrayList<String>();
        when(channels.confirmAnchor(eq(context), eq(1L), anyString(), isNull(), eq(fence), eq(PIPELINE))).thenAnswer(call -> {
            if (admitted) barrier.pause();
            if (outcome.equals("fenced")) throw refusal;
            anchors.add(call.getArgument(2));
            return true;
        });
        var config = new CaptureConfig("fixture", Map.of("directory", directory.toString(), "resolving", resolving),
                List.of("orders"), new PipelineNode("flow", "input"));
        var host = new PdkCapturePort.HostShutdown();
        var health = new CaptureHealth();
        try (var port = new PdkCapturePort(id -> ref);
                var writer = new DirectCaptureWriter(opened, fence, PIPELINE, channels, row -> fail("late row"), 8, () -> {})) {
            host.bind(port);
            try (var subscription = writer.start(port, config, CaptureStart.present(), health)) {
                boolean pending = barrier.drain(host);
                assertThat(pending).as("drain waits only for an admitted start").isEqualTo(admitted);
                if (outcome.equals("fenced")) assertThat(health.failure().orElseThrow()).isSameAs(refusal);
                else assertThat(health.failure()).isEmpty();
                if (outcome.equals("admitted")) assertThat(anchors).singleElement().asString().isNotBlank();
                else assertThat(anchors).isEmpty();
                verify(channels, never()).recordBatch(any(), anyLong(), any(), any());
                assertThat(directory.resolve("flush")).doesNotExist();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void hostDrainAccountsForSharedStartupWrites(boolean atCheckpoint, @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
            throws Exception {
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var config = new CaptureConfig("fixture", Map.of("directory", directory.toString()), List.of("orders"));
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), OWNER, 4, 0, 1);
        var tables = Set.of("orders");
        var opened = new SrsChainState("chain", "capture", null, 1, tables, tables, 0, null, null, 0, 0);
        var chains = mock(SrsChainStore.class, RETURNS_SELF);
        var models = mock(SrsModelStore.class, RETURNS_SELF);
        var log = mock(SrsLogStore.class);
        var stores = new SrsStores(chains, models, log, mock(SrsConsumerStore.class));
        var ring = SrsRingbuffer.ringName("chain", "orders");
        var member = sharedStartupMember("chain", fence, models, log);
        var barrier = new StartupBarrier();
        var writes = new CopyOnWriteArrayList<String>();
        when(chains.checkpoint(eq("chain"), eq(0L), any(), eq(fence))).thenAnswer(call -> {
            SrsCaptureCheckpoint checkpoint = call.getArgument(2);
            assertThat(checkpoint.position().order()).isEqualTo(SourceOrder.snapshotRow(1));
            if (atCheckpoint) barrier.pause();
            writes.add("checkpoint");
            return Optional.of(new SrsChainState("chain", "capture", null, 1, tables, tables, 1, checkpoint, Instant.EPOCH, 0, 0));
        });
        doAnswer(call -> {
            if (!atCheckpoint) barrier.pause();
            writes.add("capabilities");
            return null;
        }).when(log).declareCdcCapabilities(eq(ring), eq(1L), eq(fence), anyMap());
        var host = new PdkCapturePort.HostShutdown();
        var health = new CaptureHealth();
        try (var writer = new SrsCaptureWriter(BUSINESS, opened, fence, stores, member, () -> {});
                var port = new PdkCapturePort(id -> ref).withStreamPreparation(writer::prepare)) {
            host.bind(port);
            try (var subscription = writer.start(port, config, CaptureStart.present(), health)) {
                boolean pending = barrier.drain(host);
                assertThat(health.failure()).isEmpty();
                org.assertj.core.api.SoftAssertions.assertSoftly(check -> {
                    check.assertThat(pending).as("drain waits for the active write").isTrue();
                    check.assertThat(writes).containsExactlyElementsOf(atCheckpoint
                            ? List.of("checkpoint") : List.of("checkpoint", "capabilities"));
                    check.assertThat(directory.resolve("first-returned")).doesNotExist();
                    check.assertThat(directory.resolve("flush")).doesNotExist();
                });
            }
        }
    }

    private static HazelcastInstance sharedStartupMember(String chain, WorkloadClaimFence fence,
            SrsModelStore models, SrsLogStore log) {
        var ring = SrsRingbuffer.ringName(chain, "orders");
        var member = mock(HazelcastInstance.class);
        var hz = new com.hazelcast.config.Config();
        hz.addRingBufferConfig(new com.hazelcast.config.RingbufferConfig(ring)
                .setInMemoryFormat(com.hazelcast.config.InMemoryFormat.OBJECT)
                .setRingbufferStoreConfig(new com.hazelcast.config.RingbufferStoreConfig().setEnabled(true)
                        .setFactoryImplementation(new SrsLogRingbufferStoreFactory(log))));
        when(member.getConfig()).thenReturn(hz);
        var key = new SrsModelKey(chain, "orders", BUSINESS.cacheIncarnation(), 1, 0);
        when(models.publishObservedInitials(anyMap(), eq(fence), any())).thenAnswer(call -> {
            Map<SrsModelKey, SrsModelStore.InitialObservation> observed = call.getArgument(0);
            return Map.of(key, new SrsModel(key, ring, observed.get(key).table(), 0));
        });
        return member;
    }

    @Test void firstSharedOffsetInFlightRetainsItsCheckpointThroughDrain(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var resolving = new StartupBarrier();
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var config = new CaptureConfig("fixture", Map.of("directory", directory.toString(),
                "resolving", (Runnable) resolving::pause), List.of("orders"));
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "capture"), OWNER, 4, 0, 1);
        var tables = Set.of("orders");
        var opened = new SrsChainState("chain", "capture", null, 1, tables, tables, 0, null, null, 0, 0);
        var chains = mock(SrsChainStore.class, RETURNS_SELF);
        var models = mock(SrsModelStore.class, RETURNS_SELF);
        var log = mock(SrsLogStore.class);
        var stores = new SrsStores(chains, models, log, mock(SrsConsumerStore.class));
        var member = sharedStartupMember("chain", fence, models, log);
        when(chains.checkpoint(eq("chain"), eq(0L), any(), eq(fence))).thenAnswer(call -> {
            SrsCaptureCheckpoint checkpoint = call.getArgument(2);
            assertThat(checkpoint.position().order()).isEqualTo(SourceOrder.snapshotRow(1));
            assertThat(checkpoint.position().token()).isNotBlank();
            return Optional.of(new SrsChainState("chain", "capture", null, 1, tables, tables, 1, checkpoint, Instant.EPOCH, 0, 0));
        });
        var host = new PdkCapturePort.HostShutdown();
        var health = new CaptureHealth();
        try (var writer = new SrsCaptureWriter(BUSINESS, opened, fence, stores, member, () -> {});
                var port = new PdkCapturePort(id -> ref).withStreamPreparation(writer::prepare)) {
            host.bindFirstSharedEpoch(port);
            try (var subscription = writer.start(port, config, CaptureStart.present(), health)) {
                assertThat(resolving.drain(host)).as("first shared offset in flight").isTrue();
                assertThat(health.failure()).isEmpty();
                verify(chains).checkpoint(eq("chain"), eq(0L), any(), eq(fence));
                verify(log, never()).declareCdcCapabilities(anyString(), anyLong(), any(), anyMap());
                assertThat(directory.resolve("first-returned")).doesNotExist();
                assertThat(directory.resolve("flush")).doesNotExist();
            }
        }
    }

    @Test void cancelledFirstOffsetDoesNotHideTheOriginalPluginStopFailure(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var parked = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var reader = new AtomicReference<Thread>();
        var stops = new AtomicInteger();
        var cause = new IllegalStateException("first stop refused");
        Runnable stop = () -> {
            if (stops.incrementAndGet() == 1) throw cause;
            release.countDown();
        };
        var ref = io.tapstate.adapters.pdk.VerifiedStopFixture.withStopAction(type, stop);
        Runnable resolve = () -> {
            reader.set(Thread.currentThread());
            parked.countDown();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (release.getCount() > 0) {
                try {
                    if (!release.await(end - System.nanoTime(), TimeUnit.NANOSECONDS)) throw new AssertionError("missing retry");
                } catch (InterruptedException ignored) {
                    // Only the original plugin's successful stop unblocks this source.
                }
            }
        };
        var config = new CaptureConfig("fixture", Map.of("directory", directory.toString(),
                "resolving", resolve, "stopping", stop), List.of("orders"));
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var port = new PdkCapturePort(id -> ref)) {
            f.coordinator.withOrderlyCaptureShutdown(host);
            var held = ownedShared(f, true);
            host.bindFirstSharedEpoch(port);
            var listener = mock(CaptureStartedListener.class);
            var source = port.cdc(config, CaptureStart.present(), listener);
            doAnswer(call -> { source.close(); return null; }).when(held.tail()).close();
            doAnswer(call -> {
                assertThat(reader.get().isAlive()).isFalse();
                return null;
            }).when(f.ownership).release(held.claim());
            try {
                assertThat(parked.await(3, TimeUnit.SECONDS)).isTrue();
                assertDrainTimeout(() -> f.coordinator.closeForOrderlyStop(
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(350)));
                verify(held.tail(), never()).finishCheckpointing();
                assertThatThrownBy(f.coordinator::close).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    assertThat(failure.getCause()).isSameAs(cause);
                });
                verify(f.ownership, never()).release(held.claim());
                assertThat(stops).hasValue(1);
                f.coordinator.close();
                verify(f.ownership).release(held.claim());
                assertThat(stops).hasValue(2);
                verifyNoInteractions(listener);
                assertThat(directory.resolve("flush")).doesNotExist();
            } finally {
                release.countDown();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void firstSharedAnchorCannotStartAfterDrainOrCommitAfterExpiry(boolean alreadyResolving,
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var gate = new StartupBarrier();
        var resolutions = new AtomicInteger();
        Runnable resolve = () -> {
            resolutions.incrementAndGet();
            if (alreadyResolving) gate.pause();
        };
        var config = new CaptureConfig("fixture", Map.of("directory", directory.toString(),
                "resolving", resolve), List.of("orders"));
        var listener = mock(CaptureStartedListener.class);
        var observer = mock(CapturePort.CdcCapabilitiesObserver.class);
        try (var port = new PdkCapturePort(id -> ref)) {
            host.bindFirstSharedEpoch(port);
            if (!alreadyResolving) host.drain().get(3, TimeUnit.SECONDS);
            try (var source = port.cdc(config, CaptureStart.present(), listener, observer)) {
                if (alreadyResolving) {
                    CompletableFuture<Void> drain;
                    try {
                        assertThat(gate.parked.await(3, TimeUnit.SECONDS)).isTrue();
                        host.setDrainDeadline(System.nanoTime());
                        drain = host.drain();
                    } finally {
                        gate.release.countDown();
                    }
                    gate.worker.get().join(3000);
                    assertThat(gate.worker.get().isAlive()).isFalse();
                    assertThat(drain).isNotDone();
                    host.stop(System.nanoTime());
                    drain.get(3, TimeUnit.SECONDS);
                    host.setCloseDeadline(null);
                }
            }
            assertThat(resolutions).hasValue(alreadyResolving ? 1 : 0);
            verifyNoInteractions(listener, observer);
            assertThat(directory.resolve("flush")).doesNotExist();
        }
    }

    @Test void ordinaryCloseWaitsForCancelledSharedStartupBeforeFinalCheckpoint(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            f.coordinator.withOrderlyCaptureShutdown(host);
            var held = ownedShared(f, true);
            var fence = WorkloadClaimFence.from(held.claim());
            var chain = held.chain();
            var capture = held.preparation().captureId();
            var tables = Set.of("orders");
            var opened = new SrsChainState(chain, capture, null, 1, tables, tables, 0, null, null, 0, 0);
            var chains = mock(SrsChainStore.class, RETURNS_SELF);
            when(chains.load(chain)).thenReturn(Optional.of(opened));
            var models = mock(SrsModelStore.class, RETURNS_SELF);
            var log = mock(SrsLogStore.class);
            var stores = new SrsStores(chains, models, log, mock(SrsConsumerStore.class, RETURNS_SELF));
            var member = sharedStartupMember(chain, fence, models, log);
            var entered = new CountDownLatch(1);
            var cancelled = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var reader = new AtomicReference<Thread>();
            when(chains.checkpoint(eq(chain), eq(0L), any(), eq(fence))).thenAnswer(call -> {
                reader.set(Thread.currentThread());
                entered.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("missing cancellation");
                } catch (InterruptedException stopping) {
                    cancelled.countDown();
                    if (!release.await(4, TimeUnit.SECONDS)) throw new AssertionError("startup not released");
                }
                return Optional.of(new SrsChainState(chain, capture, null, 1, tables, tables, 1,
                        call.getArgument(2), Instant.EPOCH, 0, 0));
            });
            var type = io.tapstate.app.fixture.DirectDrainSource.class;
            var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
            var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
            var config = new CaptureConfig("fixture", Map.of("directory", directory.toString()), List.of("orders"));
            try (var runtime = new NativeSrsCaptureRunUnit(BUSINESS, stores, member);
                    var callers = Executors.newSingleThreadExecutor()) {
                var tail = runtime.startTail(BUSINESS, opened, fence, config, CaptureStart.present(), writer -> {
                    var port = new PdkCapturePort(id -> ref).withStreamPreparation(writer::prepare);
                    host.bind(port);
                    return port;
                }, () -> {}, false, true);
                doAnswer(call -> { tail.finishCheckpointing(); return null; }).when(held.tail()).finishCheckpointing();
                doAnswer(call -> { tail.close(); return null; }).when(held.tail()).close();
                doAnswer(call -> {
                    assertThat(reader.get().isAlive()).as("reader at claim release").isFalse();
                    return null;
                }).when(f.ownership).release(held.claim());
                try {
                    assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                    assertDrainTimeout(() -> f.coordinator.closeForOrderlyStop(
                            System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(350)));
                    assertThat(cancelled.await(2, TimeUnit.SECONDS)).isTrue();
                    var retry = callers.submit(() -> assertDrainTimeout(() ->
                            ShutdownAwait.within(Duration.ofMillis(350), f.coordinator::close)));
                    try {
                        retry.get(2, TimeUnit.SECONDS);
                    } finally {
                        verify(held.tail(), never()).finishCheckpointing();
                        verify(f.ownership, never()).release(held.claim());
                    }
                } finally {
                    release.countDown();
                }
                f.coordinator.close();
                verify(held.tail()).finishCheckpointing();
                verify(f.ownership).release(held.claim());
                verify(chains).checkpoint(eq(chain), eq(0L), any(), eq(fence));
                assertThat(directory.resolve("flush")).doesNotExist();
            }
        }
    }

    @Test void completedDrainStillBoundsTheOriginalReaderWait(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        var host = new PdkCapturePort.HostShutdown();
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        var resolving = new StartupBarrier();
        var config = new CaptureConfig("fixture", Map.of("directory", directory.toString(),
                "resolving", (Runnable) resolving::pause), List.of("orders"));
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var port = new PdkCapturePort(id -> ref);
                var callers = Executors.newSingleThreadExecutor()) {
            f.coordinator.withOrderlyCaptureShutdown(host);
            var held = ownedShared(f, true);
            host.bind(port);
            var source = port.cdc(config, CaptureStart.present(), (events, position) -> fail("unexpected batch"));
            doAnswer(call -> { source.close(); return null; }).when(held.tail()).close();
            try {
                assertThat(resolving.parked.await(3, TimeUnit.SECONDS)).isTrue();
                assertReaderTimeout(() -> f.coordinator.closeForOrderlyStop(
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(350)));
                verify(held.tail()).finishCheckpointing();
                var retry = callers.submit(() -> assertReaderTimeout(() ->
                        ShutdownAwait.within(Duration.ofMillis(350), f.coordinator::close)));
                retry.get(2, TimeUnit.SECONDS);
                verify(f.ownership, never()).release(held.claim());
            } finally {
                resolving.release.countDown();
            }
            f.coordinator.close();
            assertThat(resolving.worker.get().isAlive()).isFalse();
            verify(held.tail()).finishCheckpointing();
            verify(f.ownership).release(held.claim());
        }
    }

    private static void assertReaderTimeout(Runnable close) {
        assertThatThrownBy(close::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
            assertThat(failure.getCause()).isInstanceOf(TimeoutException.class);
        });
    }

    private static void assertDrainTimeout(Runnable close) {
        assertThatThrownBy(close::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE);
            assertThat(failure.getSuppressed()).singleElement().isInstanceOf(TimeoutException.class);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"complete", "timeout", "fenced"})
    void orderlyShutdownDrainsThePrivateCdcWriterUnderItsOriginalFence(
            String outcome, @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        checkDirectDrain(outcome, directory);
    }

    @ParameterizedTest
    @ValueSource(strings = {"ordinary", "renewed"})
    void closeAfterDrainTimeoutWaitsForTheOriginalReader(
            String outcome, @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
        checkDirectDrain(outcome, directory);
    }

    private void checkDirectDrain(String outcome, java.nio.file.Path directory) throws Exception {
        boolean retry = outcome.equals("ordinary") || outcome.equals("renewed");
        var cancelledReader = new CountDownLatch(1);
        var type = io.tapstate.app.fixture.DirectDrainSource.class;
        var classes = java.nio.file.Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        var ref = new ConnectorRef(List.of(classes), type.getName(), "2.0.8", null);
        try (var port = new PdkCapturePort(id -> ref); var f = new Fixture(ReadMode.CDC_ONLY)) {
            var source = new SourceResource("input", null, "fixture", Map.of("directory", directory.toString()),
                    SourceMode.CDC, f.source.tables(), new Srs("key", null, null, null, false), null);
            var pipeline = new PipelineResource("flow", null, List.of(SourceRef.spec("input", false)), null, null, null,
                    new Settings(null, null, null, null, ReadMode.CDC_ONLY, "latest"), null);
            f.memory.artifacts().save(source);
            f.memory.artifacts().save(pipeline);
            var prepared = DirectChannelPreparation.of(SCOPE, source, pipeline, ReadMode.CDC_ONLY, "latest", Set.of("orders"));
            var context = prepared.context();
            var capture = new CapturePreparation(BUSINESS, CapturePreparation.Mode.DIRECT, context.channelId(),
                    context.captureId(), prepared.sourceIdentity(), UUID.randomUUID().toString());
            var claim = new WorkloadClaim(new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, context.captureId()),
                    OWNER, 4, 0, 1, Instant.now().plusSeconds(60));
            var fence = WorkloadClaimFence.from(claim);
            when(f.configuration.issueFirstCreate(any())).thenReturn(new CaptureCreationResult.AlreadyIssued(capture));
            when(f.cache.load(capture)).thenReturn(new CaptureCacheState(capture, fence, Optional.empty()));
            when(f.ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(true, claim));
            f.portOverride.set(port);

            var channels = mock(DirectChannelStore.class, RETURNS_SELF);
            var guard = new AtomicReference<Runnable>();
            when(f.sources.directChannels(eq(BUSINESS), any())).thenAnswer(call -> {
                guard.set(call.getArgument(1));
                return channels;
            });
            var cursor = new ConsumerOffset(context.consumerId(), Map.of(), null, List.of(), null, 0, Map.of(),
                    ConsumerProgressKind.DIRECT_SOURCE);
            var before = new DirectChannelProgress(context, prepared.tables(), 0, null, null, cursor, null);
            var opened = new DirectChannelProgress(context, prepared.tables(), 1,
                    new DirectCaptureWindow(1, fence, PIPELINE, null, 0, 0, null, null), null, cursor, null);
            when(channels.load(context)).thenReturn(before, opened);
            when(channels.beginCapture(context, 0, 0, fence, PIPELINE)).thenReturn(OptionalLong.of(1));
            when(channels.confirmAnchor(eq(context), eq(1L), anyString(), isNull(), eq(fence), eq(PIPELINE))).thenReturn(true);
            var entered = new CountDownLatch(1);
            var proceed = new CountDownLatch(1);
            var worker = new AtomicReference<Thread>();
            var refusal = new AtomicReference<TapstateException>();
            var committed = new AtomicInteger();
            var revoked = new AtomicBoolean();
            when(f.authorization.requireCapture(BUSINESS, fence)).thenAnswer(call -> revoked.get() ? null : fence);
            when(channels.recordBatch(any(), eq(0L), eq(fence), eq(PIPELINE))).thenAnswer(call -> {
                worker.set(Thread.currentThread());
                entered.countDown();
                try {
                    if (!proceed.await(5, TimeUnit.SECONDS)) throw new AssertionError("direct writer stayed blocked");
                    guard.get().run();
                } catch (InterruptedException cancelled) {
                    if (retry) {
                        cancelledReader.countDown();
                        if (!proceed.await(4, TimeUnit.SECONDS)) throw new AssertionError("reader never released");
                    }
                    throw new CancellationException();
                } catch (TapstateException fenced) {
                    refusal.set(fenced);
                    throw fenced;
                }
                committed.incrementAndGet();
                return true;
            });

            var readers = spy(new PdkCapturePort.HostShutdown());
            var pendingAtDrain = new AtomicBoolean();
            doAnswer(call -> {
                var drained = (CompletableFuture<?>) call.callRealMethod();
                if (!drained.isDone()) pendingAtDrain.set(true);
                if (outcome.equals("fenced")) revoked.set(true);
                if (!retry && !outcome.equals("timeout")) proceed.countDown();
                return drained;
            }).when(readers).drain();
            f.coordinator.withOrderlyCaptureShutdown(readers);
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            try {
                run.startCapture("flow", f.snapshot(), SourceModelSnapshot.capture("flow", List.of(source), f.memory.schemas()));
                assertThat(run.captureBindings().direct().get("input").context()).isEqualTo(context);
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                var bufferKey = run.captureBindings().bufferKey("input");
                var delivered = new AtomicReference<List<Envelope>>();
                doAnswer(call -> {
                    if (!retry && !outcome.equals("timeout") && pendingAtDrain.get()) {
                        // Let the connector try the next batch before physical cancellation can mask a missing drain.
                        worker.get().join(3000);
                        assertThat(worker.get().isAlive()).isFalse();
                        delivered.set(f.buffer.drain(bufferKey, SrsRingbuffer.ringName(context.channelId(), "orders")));
                    }
                    return call.callRealMethod();
                }).when(readers).stop(anyLong());
                if (retry || outcome.equals("timeout")) {
                    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(350);
                    assertThatThrownBy(() -> f.coordinator.closeForOrderlyStop(deadline))
                            .isInstanceOfSatisfying(TapstateException.class, failure -> {
                                assertThat(failure.code()).isEqualTo(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE);
                                assertThat(failure.getSuppressed()).singleElement().isInstanceOf(TimeoutException.class);
                            });
                    verify(readers).stop(deadline);
                    verify(f.ownership, never()).release(claim);
                    if (retry) {
                        assertThat(cancelledReader.await(2, TimeUnit.SECONDS)).isTrue();
                        doAnswer(call -> {
                            assertThat(worker.get().isAlive()).as("reader at claim release").isFalse();
                            return null;
                        }).when(f.ownership).release(claim);
                        if (outcome.equals("ordinary")) {
                            assertDrainTimeout(() -> ShutdownAwait.within(Duration.ofMillis(350), f.coordinator::close));
                            verify(f.ownership, never()).release(claim);
                        }
                        var closing = new FutureTask<Void>(() -> {
                            if (outcome.equals("ordinary")) f.coordinator.close();
                            else f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline());
                            return null;
                        });
                        var caller = new Thread(closing, "retry-capture-close");
                        caller.start();
                        try {
                            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                            while (!closing.isDone() && caller.getState() != Thread.State.TIMED_WAITING
                                    && System.nanoTime() < limit) {
                                java.util.concurrent.locks.LockSupport.parkNanos(1_000_000);
                            }
                            verify(f.ownership, never()).release(claim);
                            if (closing.isDone()) closing.get();
                            assertThat(caller.getState()).isEqualTo(Thread.State.TIMED_WAITING);
                        } finally {
                            proceed.countDown();
                            caller.join(3000);
                        }
                        closing.get(1, TimeUnit.SECONDS);
                        assertThat(worker.get().isAlive()).isFalse();
                    } else {
                        worker.get().join(3000);
                        assertThat(worker.get().isAlive()).isFalse();
                        f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline());
                    }
                } else {
                    f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline());
                }
                assertThat(pendingAtDrain).as("the admitted private batch participates in host drain").isTrue();
                verify(f.ownership).release(claim);
                var batch = org.mockito.ArgumentCaptor.forClass(DirectBatch.class);
                verify(channels).recordBatch(batch.capture(), anyLong(), eq(fence), eq(PIPELINE));
                assertThat(batch.getValue().context()).isEqualTo(context);
                assertThat(batch.getValue().ordinal()).isOne();
                assertThat(directory.resolve("late-returned")).doesNotExist();
                assertThat(directory.resolve("flush")).doesNotExist();
                if (outcome.equals("complete")) {
                    assertThat(committed).hasValue(1);
                    assertThat(delivered.get()).singleElement().satisfies(row -> {
                        assertThat(row.src()).isEqualTo("orders");
                        assertThat(row.after()).containsEntry("id",
                                new io.tapstate.core.event.ConvertedValue(1L, null, "Int32", null, null));
                        assertThat(row.position().token()).isNotBlank().isEqualTo(batch.getValue().boundary().token());
                        assertThat(batch.getValue().targets()).containsExactlyEntriesOf(Map.of("orders", row.position().order().seq()));
                    });
                    assertThat(directory.resolve("first-returned")).exists();
                    assertThat(directory.resolve("late-cancelled")).exists();
                } else {
                    assertThat(committed).hasValue(0);
                    assertThat(directory.resolve("first-returned")).doesNotExist();
                    if (outcome.equals("fenced")) {
                        assertThat(refusal.get().code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED);
                        assertThat(delivered.get()).isEmpty();
                    }
                }
            } finally {
                proceed.countDown();
            }
        }
    }

    @Test void drainWaitExpiryPreservesTheTimeoutAndTheOriginalDeadline() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var readers = mock(PdkCapturePort.HostShutdown.class);
            var drain = new CompletableFuture<Void>();
            when(readers.drain()).thenReturn(drain);
            f.coordinator.withOrderlyCaptureShutdown(readers);
            var held = ownedShared(f, true);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(350);
            assertThatThrownBy(() -> f.coordinator.closeForOrderlyStop(deadline))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE);
                        assertThat(failure.getSuppressed()).singleElement().isInstanceOf(TimeoutException.class);
                    });
            verify(readers).stop(deadline);
            verify(held.tail(), never()).finishCheckpointing();
            verify(f.ownership, never()).release(held.claim());
            drain.complete(null);
            f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline());
            verify(held.tail()).finishCheckpointing();
            verify(f.ownership).release(held.claim());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "false,true", "true,true"})
    void parentClosePreservesBothFailuresAndRedactsBothDestinations(
            boolean failCheckpoint, boolean registerSecrets, @org.junit.jupiter.api.io.TempDir java.nio.file.Path logs)
            throws Exception {
        // Boot replaces the process-wide logging configuration. Keep both real appenders in a private JVM.
        var console = logs.resolve("console.log");
        var mockito = java.nio.file.Path.of(org.mockito.Mockito.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        var process = new ProcessBuilder(java.nio.file.Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-Duser.home=" + logs, "-Djava.io.tmpdir=" + logs, "-javaagent:" + mockito,
                "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                ShutdownLogging.class.getName(), Boolean.toString(failCheckpoint), Boolean.toString(registerSecrets))
                .directory(logs.toFile()).redirectOutput(console.toFile()).redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        try {
            assertThat(process.waitFor(30, TimeUnit.SECONDS)).as("shutdown fixture exited").isTrue();
            assertThat(process.exitValue()).as("shutdown assertions succeeded").isZero();
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertThat(process.waitFor(5, TimeUnit.SECONDS)).as("shutdown fixture terminated").isTrue();
            }
        }
        var output = java.nio.file.Files.readString(console);
        assertThat(output.lines()).containsOnlyOnce("Shutdown verified " + failCheckpoint + " " + registerSecrets);
        var code = io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE;
        for (var text : List.of(output, java.nio.file.Files.readString(logs.resolve("tapstate-server.log")))) {
            assertThat(text).contains("Shutdown stage failed [OP capture drain]",
                    "Orderly business shutdown could not be confirmed [" + code.code() + "]",
                    "Suppressed:", "IOException: primary", "IOException: secondary")
                    .doesNotContain("testUser", "uriMarker");
            if (registerSecrets) {
                assertThat(text).contains("primary ********", "secondary ********")
                        .doesNotContain("markerOne", "markerTwo");
            } else {
                assertThat(text).contains("primary markerOne", "secondary markerTwo");
            }
        }
    }

    @org.springframework.boot.test.context.TestConfiguration(proxyBeanMethods = false)
    static class ShutdownLogging {
        public static void main(String[] args) {
            boolean failCheckpoint = Boolean.parseBoolean(args[0]);
            boolean registerSecrets = Boolean.parseBoolean(args[1]);
            verifyParentClose(failCheckpoint, registerSecrets);
            System.out.println("Shutdown verified " + failCheckpoint + " " + registerSecrets);
        }
    }

    private static void verifyParentClose(boolean failCheckpoint, boolean registerSecrets) {
        var root = mock(StorageRoot.class, RETURNS_DEEP_STUBS);
        when(root.mode()).thenReturn(StorageBinding.Mode.OP);
        try (var parent = new org.springframework.boot.builder.SpringApplicationBuilder(ShutdownLogging.class)
                    .web(org.springframework.boot.WebApplicationType.NONE).registerShutdownHook(false)
                    .run("--tapstate.log.dir=.");
                var child = new org.springframework.context.support.GenericApplicationContext();
                var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var owner = new NativeBusinessContext(root, null, parent);
            child.getBeanFactory().registerSingleton("pipelineCaptureCoordinator", f.coordinator);
            child.refresh();
            org.springframework.test.util.ReflectionTestUtils.setField(owner, "context", child);
            when(root.runtime().businessForLiveness()).thenReturn(Optional.of(owner));
            var listener = new StorageRootConfiguration().alertNodeOrderlyStop(root, parent);
            var readers = mock(PdkCapturePort.HostShutdown.class);
            f.coordinator.withOrderlyCaptureShutdown(readers);
            var held = ownedShared(f, true);
            var cause = new java.io.IOException("primary markerOne mongodb://testUser:uriMarker@db.example/db");
            var stopCause = new java.io.IOException("secondary markerTwo");
            var code = io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE;
            var first = new TapstateException(code, Map.of(), cause);
            var second = new TapstateException(code, Map.of(), stopCause);
            if (failCheckpoint) {
                when(readers.drain()).thenReturn(CompletableFuture.completedFuture(null));
                doThrow(first).when(held.tail()).finishCheckpointing();
            } else {
                when(readers.drain()).thenReturn(CompletableFuture.failedFuture(first))
                        .thenReturn(CompletableFuture.completedFuture(null));
            }
            doThrow(second).doNothing().when(readers).stop(anyLong());

            var errors = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(ShutdownAwait.class);
            var warnings = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(StorageRootConfiguration.class);
            var events = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
            var redactor = RedactingLogConverter.redactor(errors.getLoggerContext());
            events.start();
            errors.addAppender(events);
            warnings.addAppender(events);
            try {
                if (registerSecrets) redactor.replace("shutdown-test", List.of("markerOne", "markerTwo"));
                listener.onApplicationEvent(new org.springframework.context.event.ContextClosedEvent(parent));
            } finally {
                redactor.remove("shutdown-test");
                errors.detachAppender(events);
                warnings.detachAppender(events);
                events.stop();
            }
            assertThat(events.list).hasSize(2);
            var error = events.list.get(0);
            var warning = events.list.get(1);
            assertThat(error.getLevel()).isEqualTo(ch.qos.logback.classic.Level.ERROR);
            assertThat(error.getFormattedMessage()).isEqualTo("Shutdown stage failed [OP capture drain]");
            var logged = ((ch.qos.logback.classic.spi.ThrowableProxy) error.getThrowableProxy()).getThrowable();
            assertThat(logged).isSameAs(first);
            assertThat(logged.getCause()).isSameAs(cause);
            assertThat(logged.getSuppressed()).containsExactly(second);
            assertThat(logged.getSuppressed()[0].getCause()).isSameAs(stopCause);
            assertThat(warning.getLevel()).isEqualTo(ch.qos.logback.classic.Level.WARN);
            assertThat(warning.getFormattedMessage())
                    .isEqualTo("Orderly business shutdown could not be confirmed [" + code.code() + "]");
            assertThat(warning.getThrowableProxy()).isNull();
            verify(held.tail(), times(failCheckpoint ? 1 : 0)).finishCheckpointing();
            verify(held.tail(), times(failCheckpoint ? 1 : 0)).close();
            verify(f.ownership, times(failCheckpoint ? 1 : 0)).release(held.claim());
            f.coordinator.closeForOrderlyStop(ShutdownAwait.deadline());
            verify(held.tail()).finishCheckpointing();
            verify(held.tail()).close();
            verify(f.ownership).release(held.claim());
        }
    }

    private static final String BOUNDED_CHAIN = "mck-key";
    private static final String SHARED_CHAIN = SourceCaptureIdentity.pipelineShared("fixture", Map.of(), "key", Map.of());

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void firstSharedEpochRetriesAConsumerRevisionOnlyIfTheSelectionStillMatches(boolean expanded) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            ownedShared(f, false, run -> {
                var issued = (CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null);
                var preparation = issued.preparation();
                var chain = preparation.chainId();
                var capture = preparation.captureId();
                var tables = Set.of("orders");
                var stores = f.sources.srs(BUSINESS, () -> {});
                var chains = stores.chains();
                var consumers = stores.consumers();
                var unopened = chains.load(chain).orElseThrow();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), 7);
                var member = consumers.find(context.key()).orElseThrow();
                var progress = consumers.progress(context).orElseThrow();
                var topology = consumers.attached(chain);
                var initial = new SrsConsumerStore.StartupSnapshot(unopened, progress, Optional.empty(), Map.of());
                var attachment = new SrsConsumerStore.StartupAttachment(member,
                        Optional.of(new SrsConsumerStore.StartupPreparation(initial, topology)));
                when(f.sources.supportsAdmittedCaptureStartup()).thenReturn(true);
                when(f.sources.withCaptureStartup(eq(BUSINESS), any())).thenCallRealMethod();
                when(f.configuration.issueForStartup(any(), anyString())).thenReturn(issued);
                when(f.configuration.inspectSharedHistory(eq(preparation), anyString(), anyString(), anyString(), anyString()))
                        .thenReturn(new CaptureSharedHistory(preparation, false));
                when(consumers.attachAndPrepareForStartup(context, tables, PIPELINE, null)).thenReturn(Optional.of(attachment));
                when(f.notes.openCaptureScopes(any(), any())).thenCallRealMethod();
                when(f.notes.prepareSharedOrigin(any(), any())).thenCallRealMethod();
                var artifact = f.connectors.resolve("fixture");
                when(f.connectors.resolveCaptureStartup("fixture")).thenReturn(artifact);

                var demand = expanded ? Set.of("orders", "customers") : tables;
                var peer = new SrsConsumerContext(new SrsConsumerKey(chain, "peer", "input"), 7);
                var peerFence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                        "peer"), OWNER, 5, 6, 1);
                var peerMember = new SrsConsumerMembership(peer, 1, false, demand, peerFence);
                var revisedTopology = new SrsConsumerTopology(BUSINESS, chain, 2, List.of(member, peerMember));
                var revised = new SrsChainState(chain, capture, "1h", 0, demand, Set.of(), 0, null, null, 2, 2);
                when(chains.openServingEpochForStartup(eq(chain), eq(0L), eq(1L), eq(tables), any())).thenReturn(Optional.empty());
                when(consumers.attachedWithChain(chain)).thenReturn(new SrsConsumerStore.AttachedChain(revisedTopology, revised));
                var opened = new SrsChainState(chain, capture, "1h", 1, tables, tables, 0, null, null, 2, 2);
                when(chains.openServingEpochForStartup(eq(chain), eq(0L), eq(2L), eq(tables), any())).thenReturn(Optional.of(opened));
                var tail = mock(NativeSrsCaptureRunUnit.Tail.class);
                when(tail.health()).thenReturn(new CaptureHealth());
                doAnswer(call -> {
                    var first = call.getArgument(1, NativeSrsCaptureRunUnit.FirstEpoch.class);
                    assertThat(first.unopened()).isEqualTo(unopened);
                    assertThat(call.getArgument(3, CaptureConfig.class).streams()).containsExactly("orders");
                    assertThat(first.publish().get()).isEqualTo(opened);
                    return tail;
                }).when(f.runtime).startFirstTail(any(), any(), any(), any(), any(), any(), anyBoolean());

                if (expanded) {
                    assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isInstanceOf(RingNotOpenYet.class);
                    verify(chains, never()).openServingEpochForStartup(eq(chain), eq(0L), eq(2L), anySet(), any());
                } else {
                    var ring = SrsRingbuffer.ringName(chain, "orders");
                    var models = stores.models().publishedForNewSnapshot(chain, Map.of("orders", ring));
                    when(consumers.startupSnapshot(eq(context), anyMap())).thenReturn(Optional.of(
                            new SrsConsumerStore.StartupSnapshot(opened, progress, models, Map.of(ring, new SrsLogBounds(-1, -1)))));
                    var arrived = new SrsConsumerProgress(context, 1, 1, progress.cursor(), null, null, Map.of("orders", -1L));
                    when(consumers.startReadingAfterAndGet(context, 1, 0, Map.of("orders", -1L), PIPELINE))
                            .thenReturn(Optional.of(arrived));
                    run.startCapture("flow", f.snapshot(), f.models());
                    verify(chains).openServingEpochForStartup(eq(chain), eq(0L), eq(2L), eq(tables), any());
                    assertThat(run.captureBindings().logged().get("input").snapshotEpoch()).isOne();
                }
                verify(chains).openServingEpochForStartup(eq(chain), eq(0L), eq(1L), eq(tables), any());
            }, () -> {});
        }
    }

    @Test void aFirstSharedSnapshotUsesTheExactPostArrivalConsumerReceipt() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var old = f.streamingProgress.get();
            var cursor = old.cursor();
            var unpinned = new ConsumerOffset(cursor.pipelineId(), cursor.perTableSeq(), cursor.sinkAcked(),
                    List.of(), null, 0, cursor.sinkAckedByTable(), cursor.progressKind());
            f.streamingProgress.set(new SrsConsumerProgress(old.context(), old.membershipRevision(), old.revision(),
                    unpinned, null, old.writerRun(), old.ringDoneThrough()));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            var supplied = org.mockito.ArgumentCaptor.forClass(SrsConsumerProgress.class);
            verify(f.runtime).resumeSnapshot(any(), any(), anyLong(), any(), any(), any(), supplied.capture());
            assertThat(supplied.getValue()).isEqualTo(f.streamingProgress.get());
            assertThat(supplied.getValue().snapshot()).isNull();
            verify(f.runtime, never()).beginSnapshot(any(), any(), anyLong(), any(), any(), any());
        }
    }

    @Test void sharedTakeoverKeepsOneOpenerWhenAnotherPipelineAddsDemand() throws Exception {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            f.checkPortIdentity.set(true);
            var authored = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            f.memory.artifacts().create(new PipelineResource("peer", null, authored.sources(), authored.transforms(),
                    authored.view(), authored.serve(), authored.settings(), authored.experimental()));
            var peerScope = new PipelineIntentScope("cluster", 1, "cache", "peer", 11);
            var peerClaim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "peer"), OWNER, 5, 6, 1);
            var peer = new ExecutionFence(peerScope, peerClaim);
            when(f.authorization.require(peer)).thenReturn(peerClaim);
            when(f.authorization.authorized(peer)).thenReturn(true);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var consumers = stores.consumers();
            var peerContext = new SrsConsumerContext(new SrsConsumerKey(SHARED_CHAIN, "peer", "input"), 11);
            var first = new SrsConsumerMembership(f.streamingContext, 1, false, Set.of("orders"), PIPELINE);
            var second = new SrsConsumerMembership(peerContext, 1, false, Set.of("orders"), peerClaim);
            var members = new ArrayList<>(List.of(first, second));
            when(consumers.find(peerContext.key())).thenReturn(Optional.of(second));
            for (var member : members) {
                var cursor = new ConsumerOffset(member.context().key().consumerId(), Map.of("orders", 0L), null,
                        List.of(), null, 0, Map.of(), ConsumerProgressKind.SRS);
                when(consumers.progress(member.context())).thenReturn(Optional.of(new SrsConsumerProgress(
                        member.context(), 1, 1, cursor, null, null, Map.of("orders", 0L))));
            }
            when(consumers.attached(SHARED_CHAIN)).thenAnswer(call -> new SrsConsumerTopology(BUSINESS, SHARED_CHAIN, members.size(), List.copyOf(members)));
            var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 0), "retained"),
                    Map.of("orders", new SrsTableCheckpoint(new SrsModelKey(SHARED_CHAIN, "orders", "cache", 1, 0), 0)));
            var chain = new AtomicReference<>(new SrsChainState(SHARED_CHAIN, SHARED_CHAIN, "1h", 1,
                    Set.of("orders"), Set.of("orders"), 1, checkpoint, Instant.EPOCH, 2, 2));
            when(stores.chains().load(SHARED_CHAIN)).thenAnswer(call -> Optional.of(chain.get()));
            when(stores.chains().requestTables(eq(SHARED_CHAIN), anySet(), any())).thenAnswer(call -> {
                var old = chain.get();
                chain.set(new SrsChainState(old.miningChainId(), old.captureId(), old.retention(), old.epoch(),
                        call.getArgument(1), old.servingTables(), 1, checkpoint, Instant.EPOCH, members.size(), members.size()));
                return chain.get();
            });
            when(stores.chains().openEpoch(eq(SHARED_CHAIN), anyLong(), any())).thenAnswer(call -> {
                var old = chain.get();
                chain.set(new SrsChainState(old.miningChainId(), old.captureId(), old.retention(), old.epoch() + 1,
                        old.requestedTables(), old.requestedTables(), 1, checkpoint, Instant.EPOCH, members.size(), members.size()));
                return OptionalLong.of(chain.get().epoch());
            });
            when(stores.chains().publishServingTables(anyString(), anyLong(), anySet(), any())).thenReturn(true);
            var tail = mock(NativeSrsCaptureRunUnit.Tail.class);
            when(tail.health()).thenReturn(new CaptureHealth());
            doAnswer(call -> {
                java.util.function.Function<SrsCaptureWriter, CapturePort> open = call.getArgument(5);
                open.apply(mock(SrsCaptureWriter.class));
                return tail;
            }).when(f.runtime).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
            doNothing().when(f.runtime).retain(any(), anyString(), any(), any());
            var flow = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var other = f.coordinator.forRun(peerScope, peerClaim, peer);
            flow.startCapture("flow", f.snapshot(), f.models());
            other.startCapture("peer", f.snapshot(), SourceModelSnapshot.capture("peer", f.definitions, f.memory.schemas()));
            var local = new WorkloadClaim(f.capture.key(), OWNER, 2, 0, 1, Instant.now().plusSeconds(60));
            var prepared = ((CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null)).preparation();
            when(f.cache.load(prepared)).thenAnswer(call -> new CaptureCacheState(prepared, WorkloadClaimFence.from(local), Optional.of(chain.get())));
            org.mockito.Mockito.doAnswer(call -> f.ownership.acquire(call.getArgument(0))).when(f.ownership).acquireInitial(any());
            when(f.ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(true, local));
            doAnswer(call -> {
                var expected = call.getArgument(1, WorkloadClaimFence.class);
                if (expected.owner().nodeId().equals("remote")) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
                return expected;
            }).when(f.authorization).requireCapture(any(), any());
            org.mockito.Mockito.clearInvocations(f.ownership);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            verify(f.ownership,never()).acquireInitial(any());verify(f.ownership,atLeastOnce()).acquire(any());
            assertThat(flow.captureFailure("flow")).as("the first takeover opens its original tail").isEmpty();
            assertThat(other.captureFailure("peer")).as("the follower keeps the same capture").isEmpty();
            awaitOwnerOperations(f);
            assertThat(f.checkedConfigurations).hasSize(1);
            var opener = f.checkedConfigurations.getFirst();
            assertThat(opener.node()).isEqualTo(new PipelineNode("flow", "input"));
            assertThat(opener.original()).isEqualTo(ORIGINAL);
            assertThat(opener.primary().owner().namespace()).isEqualTo("pdk.chain." + SHARED_CHAIN);
            var extraContext = new SrsConsumerContext(new SrsConsumerKey(SHARED_CHAIN, "expander", "input"), 1);
            var extraClaim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "expander"), OWNER, 5, 6, 1);
            members.add(new SrsConsumerMembership(extraContext, 1, false, Set.of("customers"), extraClaim));
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            assertThat(flow.captureFailure("flow")).isEmpty();
            assertThat(other.captureFailure("peer")).isEmpty();
            awaitOwnerOperations(f);
            assertThat(f.checkedConfigurations).hasSize(2).allSatisfy(opened -> {
                assertThat(opened.node()).isEqualTo(opener.node());
                assertThat(opened.primary()).isEqualTo(opener.primary());
                assertThat(opened.artifactHash()).isEqualTo(opener.artifactHash());
            });
            verify(f.runtime, times(2)).startTail(eq(BUSINESS), any(), eq(WorkloadClaimFence.from(local)),
                    any(), any(), any(), any(), anyBoolean());
        }
    }

    @Test void combinedBoundedMeasurementsKeepStoredPositionsAndRetainedCountsSeparate() throws Exception {
        try (var f = new Fixture()) {
            var physical = observeBoundedReader(f);
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            assertThat(physical.get().awaitLoaded(Duration.ofSeconds(3))).isTrue();
            assertThat(physical.get().failure()).isEmpty();
            verify(f.snapshots).recordCount("input", "orders", 1, 1);
            when(f.snapshots.count("input", "orders", 1)).thenReturn(OptionalLong.of(20));
            when(f.boundedLoads.complete(ORIGINAL)).thenReturn(true);
            clearInvocations(f.boundedLoads);
            var at = Instant.now();
            var sample = run.measurements("flow", new ExecutionPlan("flow", 2L, 3L, 1L, List.of(), List.of(), at), at);
            assertThat(sample.positions()).isEmpty();
            assertThat(sample.snapshot().byTable().get("orders").rowsDone()).isEqualTo(20);
            assertThat(sample.runSnapshot().byTable().get("orders").rowsDone()).isOne();
            assertThat(sample.initialLoad().tables().get("orders").rowsRead()).isOne();
            assertThat(sample.initialLoad().tables().get("orders").stage()).isEqualTo(InitialLoad.Stage.LANDED);
            verify(f.boundedLoads, times(1)).complete(ORIGINAL);
        }
    }

    @Test void combinedCdcOnlyMeasurementsPublishOnlyTheirOwnDurableTargetPositions() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            var progress = f.streamingProgress.get();
            var ack = new ChainPosition(new SourceOrder(1, 3), "cdc-target-confirmed");
            var cursor = new ConsumerOffset(progress.cursor().pipelineId(), Map.of("orders", 3L), ack,
                    List.of(), null, 0L, Map.of("orders", ack), ConsumerProgressKind.SRS);
            f.streamingProgress.set(new SrsConsumerProgress(progress.context(), 1, 1, cursor, null));
            var at = Instant.now();
            var sample = run.measurements("flow", new ExecutionPlan("flow", 2L, 3L, 1L, List.of(), List.of(), at), at);
            assertThat(sample.snapshot()).isEqualTo(SnapshotReading.NONE);
            assertThat(sample.runSnapshot()).isEqualTo(SnapshotReading.NONE);
            assertThat(sample.initialLoad().tables()).isEmpty();
            assertThat(sample.positions()).contains(Map.of("orders", "cdc-target-confirmed"));
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void rediscoveryPreservesACompletedSnapshotAndItsCdcPosition(boolean local) throws Exception {
        var nativeStores = new SrsStores(mock(SrsChainStore.class, RETURNS_SELF),
                mock(SrsModelStore.class, RETURNS_SELF), mock(SrsLogStore.class),
                mock(SrsConsumerStore.class, RETURNS_SELF));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10), "fixture", nativeStores)) {
            var held = local ? ownedShared(f) : null;
            if (held != null) {
                retainSourceLog(f, held, "input");
                held.run().stopCapture("flow", false);
                when(held.tail().differsFrom(anyMap())).thenReturn(true);
            }
            var chain = held == null ? SHARED_CHAIN : held.chain();
            var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), 7);
            var key = new SrsModelKey(chain, "orders", "cache", 1, 0);
            var pin = new SrsSnapshotPin(1, "original-cut", Map.of("orders", key));
            var position = new ChainPosition(new SourceOrder(1, 9), "confirmed");
            var cursor = new ConsumerOffset(context.key().consumerId(), Map.of("orders", 9L), position,
                    List.of("orders"), "original-cut", 1, Map.of("orders", position), ConsumerProgressKind.SRS);
            var saved = new SrsConsumerProgress(context, 1, 3, cursor, pin, null, Map.of("orders", 9L));
            var stores = f.sources.srs(BUSINESS, () -> {});
            var consumers = stores.consumers();
            when(consumers.progress(context)).thenReturn(Optional.of(saved));
            when(nativeStores.consumers().snapshotResumeProgress(context)).thenReturn(Optional.of(saved));
            var resumed = new AtomicReference<CaptureRun>();
            doAnswer(call -> {
                var run = (CaptureRun) call.callRealMethod();
                resumed.set(run);
                return run;
            }).when(f.runtime).beginSnapshot(any(), any(), anyLong(), any(), any(), any());
            clearInvocations(consumers, stores.chains());
            var changed = new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input", "fixture", 1, new SourceModel(List.of(changed))));

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            restart.startCapture("flow", f.snapshot(), f.models());

            assertThat(resumed.get().awaitLoaded(Duration.ofSeconds(3))).isTrue();
            assertThat(resumed.get().failure()).isEmpty();
            assertThat(resumed.get().snapshotCount()).isZero();
            var binding = restart.captureBindings().logged().get("input");
            assertThat(binding.snapshotEpoch()).isEqualTo(pin.snapshotEpoch());
            assertThat(binding.recoveryAfter()).isEqualTo(saved.ringDoneThrough());
            verify(nativeStores.consumers()).snapshotResumeProgress(context);
            verify(nativeStores.consumers(), never()).pinSnapshot(any(), anyLong(), anyLong(), any(), any());
            verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
            verify(consumers, never()).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
            verify(stores.chains(), never()).openEpoch(anyString(), anyLong(), any());
            if (held != null) verify(held.tail(), never()).close();
            assertThat(f.readRows).hasValue(0);
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aRemotePeerKeepsItsEpochAndTheIncompatibleReaderKeepsAnEmptyCursor(boolean admitted) {
        remoteRestart(admitted, "fixture", true, false);
    }

    @ParameterizedTest @ValueSource(strings = {"fixture", "mongodb"})
    void aRemoteReaderCanUseCompatiblePublishedModels(String connector) {
        remoteRestart(false, connector, false, false);
    }

    @Test void admittedRemoteSnapshotKeepsTheVerifiedSamplePolicy() {
        remoteRestart(true, "mongodb", false, false);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aRemoteReaderChecksThePendingBaselineBeforeSavingItsFloor(boolean admitted) {
        remoteRestart(admitted, "fixture", true, true);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aCompatibleRemoteReaderUsesThePendingModelFloor(boolean admitted) {
        remoteRestart(admitted, "fixture", false, true);
    }

    private static SrsChainState remotePendingFull(SrsStores stores, SourceTable discovered) {
        var ring = SrsRingbuffer.ringName(SHARED_CHAIN, "orders");
        var original = new SrsModelKey(SHARED_CHAIN, "orders", "cache", 1, 0);
        var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 13), "last"),
                Map.of("orders", new SrsTableCheckpoint(original, 13)));
        var key = new SrsModelKey(SHARED_CHAIN, "orders", "cache", 2, 0);
        var origin = new SrsFreshFullOrigin("clear", SCOPE, "earlier-full", "a".repeat(64), "input");
        var pending = new SrsFreshFull(origin, 2, Map.of("orders", key));
        when(stores.models().require(key)).thenReturn(new SrsModel(key, ring,
                new SourceTable("orders", List.of(), List.of(), List.of()), 14));
        // The currently published head alone would accept the rediscovered column.
        var head = new SrsModelKey(SHARED_CHAIN, "orders", "cache", 3, 0);
        when(stores.models().publishedForNewSnapshot(anyString(), anyMap()))
                .thenReturn(Optional.of(Map.of("orders", new SrsModel(head, ring, discovered, 14))));
        return new SrsChainState(SHARED_CHAIN, SHARED_CHAIN, "1h", 3, Set.of("orders"), Set.of("orders"),
                1, checkpoint, Instant.EPOCH, 2, 2, new SourceResumeOverride("cut", 1, Instant.EPOCH), pending);
    }

    private static void remoteRestart(boolean admitted, String connector, boolean incompatible, boolean pending) {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10), connector)) {
            var fields = incompatible || connector.equals("mongodb") ? List.of(new SourceField("note", "string"))
                    : List.<SourceField>of();
            var table = new SourceTable("orders", fields, List.of(), List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input", connector, 1, new SourceModel(List.of(table))));
            var stores = f.sources.srs(BUSINESS, () -> {});
            var consumers = stores.consumers();
            var context = f.streamingContext;
            var cursor = new ConsumerOffset(context.key().consumerId(), Map.of("orders", -1L), null,
                    List.of(), null, 0, Map.of(), ConsumerProgressKind.SRS);
            var empty = new SrsConsumerProgress(context, 1, 0, cursor, null);
            f.streamingProgress.set(empty);
            var live = pending ? remotePendingFull(stores, table) : new SrsChainState(SHARED_CHAIN, SHARED_CHAIN, "1h", 1, Set.of("orders"), Set.of("orders"),
                    0, null, null, 2, 2);
            when(stores.chains().load(SHARED_CHAIN)).thenReturn(Optional.of(live));
            doReturn(-1L).when(f.runtime).initialReadAfter(any(), anyString(), anyString(), any(), anyString(), any());
            var floors = Map.of("orders", pending ? 13L : -1L);
            when(consumers.startReadingAfter(context, 1, 0, floors, PIPELINE)).thenAnswer(call -> {
                f.streamingProgress.set(new SrsConsumerProgress(context, 1, 1, cursor, null, null, floors));
                return true;
            });
            if (admitted) {
                var issued = f.configuration.issueFirstCreate(null);
                when(f.configuration.issueForStartup(any(), anyString())).thenReturn(issued);
                when(f.sources.supportsAdmittedCaptureStartup()).thenReturn(true);
                when(f.sources.withCaptureStartup(eq(BUSINESS), any())).thenCallRealMethod();
                when(f.notes.openCaptureScopes(any(), any())).thenCallRealMethod();
                when(f.notes.prepareSharedOrigin(any(), any())).thenCallRealMethod();
                var artifact = f.connectors.resolve(connector);
                when(f.connectors.resolveCaptureStartup(connector)).thenReturn(artifact);
                var ring = SrsRingbuffer.ringName(SHARED_CHAIN, "orders");
                var models = stores.models().publishedForNewSnapshot(SHARED_CHAIN, Map.of("orders", ring));
                var sampled = Optional.of(new SrsConsumerStore.StartupSnapshot(live, empty, models, Map.of(ring, new SrsLogBounds(-1, -1))));
                when(consumers.startReadingAfterAndGet(context, 1, 0, floors, PIPELINE)).thenAnswer(call -> {
                    consumers.startReadingAfter(context, 1, 0, floors, PIPELINE);
                    return Optional.of(f.streamingProgress.get());
                });
                when(consumers.startupSnapshot(eq(context), anyMap(), anyBoolean())).thenReturn(sampled);
                when(consumers.startupSnapshot(eq(context), anyMap())).thenReturn(sampled);
            }
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            if (incompatible) {
                assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models()))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(IoError.SRS_FULL_PREPARATION_UNPROVEN));
                verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
                verify(consumers, never()).startReadingAfterAndGet(any(), anyLong(), anyLong(), anyMap(), any());
                assertThat(f.streamingProgress.get()).isEqualTo(empty);
                assertThat(f.opened).hasValue(0);
            } else {
                run.startCapture("flow", f.snapshot(), f.models());
                assertThat(run.captureBindings().logged().get("input").snapshotEpoch()).isEqualTo(pending ? 2 : 1);
                assertThat(f.streamingProgress.get().ringDoneThrough()).isEqualTo(floors);
            }
            verify(stores.chains(), never()).openEpoch(anyString(), anyLong(), any());
            verify(f.ownership, never()).release(any());
        }
    }

    @Test void recoveryIncludesTheDottedCaptureAlongsideBothQualifiedTables() {
        try (var f = new Fixture(List.of("src", "other", "third"), 8, ReadMode.CDC_ONLY)) {
            var third = new SourceResource("third", null, "fixture", Map.of("database", "x"), SourceMode.CDC,
                    List.of(TableRef.literal("src.orders")), new Srs("key", null, null, null, true), null);
            f.definitions.set(2, third);
            f.memory.artifacts().save(third);
            var original = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var serve = ((PipelineResource) new io.tapstate.core.dsl.DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [src, other, third]
                    serve: {from: [src.orders, other.orders], sync: [{source: dest}]}
                    """)).serve();
            f.memory.artifacts().save(new PipelineResource("flow", null, original.sources(), null, null, serve,
                    original.settings(), null));
            var stores = f.sources.srs(BUSINESS, () -> {});
            var all = Set.of("orders", "src.orders");
            when(stores.chains().load(SHARED_CHAIN)).thenReturn(Optional.of(
                    new SrsChainState(SHARED_CHAIN, SHARED_CHAIN, "1h", 1, all, all, 0, null, null, 1, 1)));
            for (String id : original.sourceBindings()) {
                var context = new SrsConsumerContext(new SrsConsumerKey(SHARED_CHAIN, "flow", id), 7);
                var table = id.equals("third") ? "src.orders" : "orders";
                when(stores.consumers().find(context.key())).thenReturn(Optional.of(
                        new SrsConsumerMembership(context, 1, false, Set.of(table), PIPELINE)));
                var cursor = new ConsumerOffset(context.key().consumerId(), Map.of(table, 0L), null,
                        List.of(), "seam", 1, Map.of(), ConsumerProgressKind.SRS);
                var key = new SrsModelKey(SHARED_CHAIN, table, "cache", 1, 0);
                when(stores.consumers().progress(context)).thenReturn(Optional.of(new SrsConsumerProgress(
                        context, 1, 1, cursor, new SrsSnapshotPin(1, "seam", Map.of(table, key)), null, Map.of(table, 0L))));
            }
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            assertThat(run.recoveryStreams("flow")).containsExactlyInAnyOrder("src.orders", "other.orders", "third.src.orders");
        }
    }

    @Test void aRemoteSharedSourceProvesReadinessThroughItsOriginalDurableCaptureFence() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            var remote = WorkloadClaimFence.from(f.capture);

            assertThat(run.recoveryStreams("flow")).containsExactly("orders");
            assertThat(run.recoverySourcesAccepted("flow")).isFalse();
            when(chains.hasAcceptedPosition(SHARED_CHAIN, remote)).thenReturn(true);

            assertThat(run.recoverySourcesAccepted("flow")).isTrue();
            verify(chains, times(2)).hasAcceptedPosition(SHARED_CHAIN, remote);
        }
    }

    @Test void aLocalSharedTailNeedsAPositionEvenWhenItAlreadyHasAnActiveHandle() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var owned = ownedShared(f);
            var listener = owned.tail().health().recording(mock(CaptureListener.class));
            assertThat(owned.run().recoveryStreams("flow")).containsExactly("orders");

            listener.onBatch(List.of(), Optional.empty());
            assertThat(owned.run().recoverySourcesAccepted("flow")).isFalse();
            listener.onBatch(List.of(), Optional.of(new SourcePosition("original-seam")));

            assertThat(owned.run().recoverySourcesAccepted("flow")).isTrue();
            markLogRestarted(ownerOf(f, owned));
            assertThat(owned.run().recoverySourcesAccepted("flow")).isFalse();
        }
    }

    private static void markLogRestarted(Object owner) {
        var physical = org.springframework.test.util.ReflectionTestUtils.getField(owner, "physical");
        var log = mock(SrsLogJob.class);
        var job = mock(com.hazelcast.jet.Job.class);
        when(log.job()).thenReturn(job);
        when(log.restarted()).thenReturn(true);
        when(job.getFuture()).thenReturn(CompletableFuture.completedFuture(null));
        org.springframework.test.util.ReflectionTestUtils.setField(physical, "logJob", log);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void healthyMaintenanceNeverChecksRemoteAuthorizationUnderTheCoordinatorMonitor(boolean localOwner) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            if (localOwner) ownedShared(f);
            else f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL).startCapture("flow", f.snapshot(), f.models());
            var underMonitor = new AtomicBoolean();
            var calls = new AtomicInteger();
            doAnswer(call -> {
                calls.incrementAndGet();
                if (Thread.holdsLock(f.coordinator)) underMonitor.set(true);
                return call.getArgument(1);
            }).when(f.authorization).requireCapture(any(), any());

            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");

            awaitOwnerOperations(f);
            assertThat(calls).hasPositiveValue();
            assertThat(underMonitor).as("a healthy remote fence read must not block unrelated start planning").isFalse();
        }
    }
    @Test void healthyMaintenanceReusesTheChainValidatedWithAttachedConsumers() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var topology = stores.consumers().attached(held.chain());
            var chain = stores.chains().load(held.chain()).orElseThrow();
            when(stores.consumers().attachedWithChain(eq(held.chain()), any(SrsChainStore.class)))
                    .thenReturn(new SrsConsumerStore.AttachedChain(topology, chain));
            clearInvocations(stores.chains(), stores.consumers());
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitOwnerOperations(f);
            verify(stores.chains(), never()).load(held.chain());
            verify(stores.consumers()).attachedWithChain(eq(held.chain()), any(SrsChainStore.class));
        }
    }

    @Test void onePublicationSharesOneOriginalCursorAcrossAllCaptureProjections() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            var progress = f.progress(true, 1, 1);
            var ack = new ChainPosition(new SourceOrder(1, 3), "target-confirmed");
            var cursor = new ConsumerOffset(progress.cursor().pipelineId(), Map.of("orders", 3L), ack,
                    List.of("orders"), "seam", 1L, Map.of("orders", ack), ConsumerProgressKind.SRS);
            f.streamingProgress.set(new SrsConsumerProgress(progress.context(), 1, 1, cursor, progress.snapshot()));
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            clearInvocations(consumers);
            var observations = new InMemoryStorePort();
            observations.state().create("flow", StateJson.of(PipelineState.RUNNING), Instant.now());
            var plan = new ExecutionPlan("flow", 2L, 3L, 1L, List.of("node"), List.of(), Instant.now());
            var publisher = new RuntimeConvergenceConfiguration().observationPublisher(observations,
                    mock(io.tapstate.runtime.engine.Engine.class), run, ids -> Map.of("flow", plan));

            var observed = publisher.publish("flow").orElseThrow();

            verify(consumers, times(1)).progress(f.streamingContext);
            assertThat(observed.positions()).containsOnly(entry("orders", "target-confirmed"));
            assertThat(observed.snapshot().get("orders").landed()).isTrue();
            assertThat(observed.initialLoad().tables().get("orders").stage()).isEqualTo(InitialLoad.Stage.LANDED);
            f.streamingProgress.set(f.progress(false, 1, 1));
            var next = publisher.publish("flow").orElseThrow();
            assertThat(next.positions()).isEmpty();
            assertThat(next.snapshot().get("orders").landed()).isFalse();
            assertThat(next.initialLoad().tables().get("orders").stage()).isNotEqualTo(InitialLoad.Stage.LANDED);
            verify(consumers, times(2)).progress(f.streamingContext);
        }
    }
    @org.junit.jupiter.api.RepeatedTest(2)
    void stopCanRetireItsOriginalSharedCaptureWhenHandoffStartsDuringTheFinalDemandRead() {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofHours(1))) {
            var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"), OWNER, 1, 0, 1);
            when(f.ownership.parentNode()).thenReturn(node);
            var held = ownedShared(f);
            var owner = ownerOf(f, held);
            var lease = (CaptureClaimLease) org.springframework.test.util.ReflectionTestUtils.getField(owner, "lease");
            var stores = f.sources.srs(BUSINESS, () -> {});
            var guarded = mock(SrsConsumerStore.class);
            var guard = new AtomicReference<Runnable>();
            doAnswer(call -> {
                guard.set(call.getArgument(1));
                return new SrsStores(stores.chains(), stores.models(), stores.log(), guarded);
            }).when(f.sources).srs(eq(BUSINESS), any());
            doAnswer(call -> {
                // The checkout was already in flight when the original capture lost its proof.
                doThrow(new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null))
                        .when(f.authorization).requireCapture(eq(BUSINESS), eq(WorkloadClaimFence.from(held.claim())));
                lease.renew();
                guard.get().run();
                throw new AssertionError("the ended capture still authorized a consumer read");
            }).when(guarded).attached(held.chain());
            doAnswer(call -> {
                guard.get().run();
                throw new AssertionError("the ended capture still authorized recovery inspection");
            }).when(guarded).inspectSharedRecovery(held.preparation());

            held.run().stopCapture("flow", false);
            verify(guarded).attached(held.chain());
            verify(held.tail()).close();
            verify(f.ownership).release(held.claim());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @SuppressWarnings("unchecked")
    void movingSourceDemandRetiresOnlyTheLastUnneededOwner(boolean shared) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var selected = SourceCaptureResolution.of(f.source);
            var prepared = ((CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null)).preparation();
            var held = ownedShared(f);
            var artifact = f.connectors.resolve("fixture");
            when(f.connectors.resolveCaptureStartup("fixture")).thenReturn(artifact);
            when(f.configuration.issueForSource(eq(BUSINESS), eq(f.source.id()), anyString(), anyString(), any()))
                    .thenReturn(new CaptureCreationResult.AlreadyIssued(prepared));
            var coordinator = f.coordinator;
            synchronized (coordinator) {
                Object former = ownerOf(f, held);
                Object replacement = org.springframework.test.util.ReflectionTestUtils.invokeMethod(coordinator,
                        "newOwner", prepared, new CaptureOwnership.Permit(true, f.capture));
                var demand = (Map<String, ScopedPipelineCaptureCoordinator.SourceLogDemand>)
                        org.springframework.test.util.ReflectionTestUtils.getField(former, "sourceDemand");
                var original = new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), 7);
                demand.put(f.source.id(), original);
                if (shared) demand.put("sibling", original);
                held.run().stopCapture("flow", false);
                verify(held.tail(), never()).close();
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(coordinator, "admitSourceLog", f.source, selected);
                assertThat(demand).doesNotContainKey(f.source.id());
                assertThat(org.springframework.test.util.ReflectionTestUtils.getField(replacement, "sourceDemand"))
                        .asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP).containsKey(f.source.id());
                if (shared) {
                    assertThat(demand).containsEntry("sibling", original);
                    assertThat(org.springframework.test.util.ReflectionTestUtils.getField(former, "retireToTrim")).isEqualTo(false);
                    verify(f.ownership, never()).release(held.claim());
                } else {
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(coordinator, "maintainOwner", former);
                    verify(held.tail()).close();
                    verify(f.ownership).release(held.claim());
                }
                verify(f.ownership, never()).release(f.capture);
            }
        }
    }

    private static Object ownerOf(Fixture fixture, OwnedShared held) {
        synchronized (fixture.coordinator) {
            var owners = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(fixture.coordinator, "owners");
            return java.util.Objects.requireNonNull(owners.get(held.preparation().captureId()));
        }
    }

    private static void awaitOwnerOperations(Fixture fixture) throws Exception {
        var attempts = new ArrayList<CompletableFuture<?>>();
        synchronized (fixture.coordinator) {
            var owners = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(fixture.coordinator, "owners");
            for (Object owner : owners.values()) {
                var attempt = (CompletableFuture<?>) org.springframework.test.util.ReflectionTestUtils.getField(owner, "operationAttempt");
                if (attempt != null) attempts.add(attempt);
                var read = (CompletableFuture<?>) org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionRead");
                if (read != null) attempts.add(read);
            }
        }
        for (var attempt : attempts) attempt.get(3, TimeUnit.SECONDS);
    }

    private static CaptureRun healthyCaptureRun() {
        var run = mock(CaptureRun.class);
        when(run.health()).thenReturn(new io.tapstate.runtime.srs.CaptureHealth());
        return run;
    }

    @Test void validationRouteUsesTheOriginalAliasMembershipAndCurrentRemoteCapture() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)){
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            var route=run.validationRoute("input","orders");
            assertThat(route.execution()).isEqualTo(ORIGINAL);assertThat(route.alias()).isEqualTo("input");
            assertThat(route.capture()).isEqualTo(WorkloadClaimFence.from(f.capture));assertThat(route.epoch()).isOne();
            assertThat(route.membershipRevision()).isOne();assertThat(route.preparation().birth().captureId()).isEqualTo(f.capture.key().resourceId());
            var opening=new CaptureObservation.Context(route.preparation().captureId(),UUID.randomUUID().toString(),route.channel(),
                    "another-alias","another-pipeline","physical-consumer",route.epoch(),0,route.capture(),List.of("orders"));
            route.requireOpening(opening);
            assertThatThrownBy(()->run.validationRoute("wrong","orders")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(()->run.validationRoute("input","wrong")).isInstanceOf(TapstateException.class);
            var old=route.capture();var replaced=new WorkloadClaimFence(old.key(),old.owner(),old.claimGeneration()+1,old.executionGeneration(),old.topologyRevision());
            when(f.cache.load(route.preparation())).thenReturn(new CaptureCacheState(route.preparation(),replaced,Optional.of(Fixture.streamingChain())));
            assertThatThrownBy(()->run.validationRoute("input","orders")).isInstanceOf(TapstateException.class);
        }
    }
    @Test void aRetiredOrSnapshotOnlySessionCannotSupplyACdcValidationRoute() throws Exception {
        try (var f = new Fixture()) {
            var physical = new AtomicReference<CaptureRun>();
            doAnswer(call -> {
                var started = (CaptureRun) call.callRealMethod();
                physical.set(started);
                return started;
            }).when(f.runtime).beginSnapshotOnly(any(), anyLong(), any(), any(), any());
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            assertThat(run.recoveryStreams("flow")).isEmpty();
            assertThat(run.recoverySourcesAccepted("flow")).isFalse();
            assertThatThrownBy(() -> run.validationRoute("input", "orders")).isInstanceOf(TapstateException.class);
            assertThat(physical.get().awaitLoaded(Duration.ofSeconds(3))).isTrue();
            assertThat(physical.get().failure()).isEmpty();
            run.stopCapture("flow", false);
            assertThatThrownBy(() -> run.validationRoute("input", "orders")).isInstanceOf(TapstateException.class);
        }
    }
    private static final CacheBusinessScope BUSINESS=new CacheBusinessScope("cluster",1,"cache");
    private static final PipelineIntentScope SCOPE=new PipelineIntentScope("cluster",1,"cache","flow",7);
    private static final WorkloadOwner OWNER=new WorkloadOwner("node","boot");
    private static final WorkloadClaimFence PIPELINE=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.PIPELINE_ACTUATION,"flow"),OWNER,2,3,1);
    private static final ExecutionFence ORIGINAL=new ExecutionFence(SCOPE,PIPELINE);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void stopClosesTheDisplacedCaptureWhenTheJetJobIsAbsent(boolean retainedStop) throws Exception {
        try (var f = new Fixture()) {
            var physical = observeBoundedReader(f);
            var original = startDisplacedCapture(f);
            assertThat(physical.get().awaitLoaded(Duration.ofSeconds(5))).isTrue();
            assertThat(physical.get().failure()).isEmpty();
            assertThat(f.closedPorts).hasValue(1);

            var stop = displacedStop(f, retainedStop, Clock.systemUTC());
            stop.actuator().bindStopSubject("flow", stop.subject());
            assertThat(original.isCapturing("flow")).isTrue();
            assertThat(stop.actuator().closeForStop("flow", false)).isTrue();
            assertThat(original.isCapturing("flow")).as("the displaced local capture must close before Stop completes").isFalse();
        }
    }

    @Test void retainedStopRemainsPendingWhenTheDisplacedReaderExitsDuringClose() throws Exception {
        var closeEntered = new CountDownLatch(1);
        var releaseClose = new CountDownLatch(1);
        var pendingClose = new AtomicReference<SnapshotSession.PendingClose>();
        var clock = Clock.fixed(Instant.now(), ZoneOffset.UTC);
        try (var f = new Fixture()) {
            var physical = observeBoundedReader(f);
            var port = spy(new Port("input", () -> {}, f.closedPorts, f.readRows, 1, f.closeFailure, null));
            doAnswer(open -> {
                var batch = spy((CaptureBatch) open.callRealMethod());
                doAnswer(close -> {
                    closeEntered.countDown();
                    try {
                        assertThat(releaseClose.await(15, TimeUnit.SECONDS)).as("batch close was released").isTrue();
                    } catch (InterruptedException stopObservedPending) {
                        // Stop interrupts the reader after observing its in-flight batch close.
                    }
                    return close.callRealMethod();
                }).when(batch).close();
                return batch;
            }).when(port).snapshotOnly(any());
            f.portOverride.set(port);
            doAnswer(call -> {
                try {
                    return call.callRealMethod();
                } catch (SnapshotSession.PendingClose pending) {
                    pendingClose.set(pending);
                    throw pending;
                }
            }).when(f.runtime).stopSnapshot(any());

            try {
                var original = startDisplacedCapture(f);
                var stop = displacedStop(f, true, clock);
                var intent = stop.pass().intent();
                var running = new CheckpointDoc("flow", "RUNNING", 4, clock.instant());
                var stopped = new CheckpointDoc("flow", "STOPPED", 5, clock.instant());
                var permit = new StopReservation.StopPermit(intent.intentRevision(), running.epoch(), UUID.randomUUID());
                var reservation = new StopReservation(permit, stop.subject(), null, false);
                var completed = new StopReservation(permit, stop.subject(), null, true);
                var state = mock(StateStore.class, withSettings().extraInterfaces(
                        StateStore.MetricReader.class, StateStore.StopReservations.class));
                var reads = (StateStore.MetricReader) state;
                var writes = (StateStore.StopReservations) state;
                var intents = mock(PipelineIntentStore.class);
                when(f.pipelines.pipelineStates(SCOPE)).thenReturn(state);
                when(f.pipelines.pipelineStates(eq(SCOPE), eq(stop.pass().claim()), any())).thenReturn(state);
                when(reads.readForMetrics("flow")).thenReturn(Optional.of(
                        new ResumeMetrics.Checkpoint(running, null, 0, null, null, reservation)));
                when(intents.acquireStopCompletion(intent, permit)).thenReturn(true);
                when(writes.completeStop("flow", permit, clock.instant())).thenAnswer(call -> {
                    assertThat(original.isCapturing("flow"))
                            .as("the displaced capture must retire before committing STOPPED").isFalse();
                    return new CasOutcome.Applied(stopped);
                });
                when(writes.retireStop("flow", completed)).thenReturn(true);
                var converger = new PipelineConverger(new InMemoryDesiredStore(), stop.pass().state(), stop.actuator(), clock);

                assertThat(closeEntered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(f.closedPorts).hasValue(0);
                var first = converger.convergeScoped(intent, stop.pass().state(), stop.actuator(),
                        RebuildAdmission.never(), ignored -> {}, () -> true, true, ignored -> null, intents);
                assertThat(physical.get().awaitLoaded(Duration.ZERO)).isTrue();
                assertThat(physical.get().failure()).isEmpty();
                assertThat(pendingClose.get()).isNotNull();
                assertThat(pendingClose.get().completion().toCompletableFuture()).isCompleted();
                assertThat(first.status()).isEqualTo(ConvergeStatus.STOP_PENDING);
                assertThat(first.checkpoint()).contains(running);
                assertThat(first.failure()).isEmpty();
                assertThat(original.isCapturing("flow")).isTrue();
                verify(intents, never()).acquireStopCompletion(any(), any());
                verify(writes, never()).reserveStop(any(), any(), any(), any());
                verify(writes, never()).completeStop(any(), any(), any());
                verify(writes, never()).retireStop(any(), any());

                var retry = converger.convergeScoped(intent, stop.pass().state(), stop.actuator(),
                        RebuildAdmission.never(), ignored -> {}, () -> true, true, ignored -> null, intents);
                assertThat(retry.status()).isEqualTo(ConvergeStatus.CONVERGED);
                assertThat(retry.checkpoint()).contains(stopped);
                assertThat(original.isCapturing("flow")).isFalse();
                assertThat(f.closedPorts).hasValue(1);
                var completion = inOrder(intents, state);
                completion.verify(intents).acquireStopCompletion(intent, permit);
                completion.verify(writes).completeStop("flow", permit, clock.instant());
                completion.verify(intents).releaseStopCompletion(intent, permit);
                completion.verify(writes).retireStop("flow", completed);
                verify(writes, never()).reserveStop(any(), any(), any(), any());
            } finally {
                releaseClose.countDown();
            }
        }
    }

    private static AtomicReference<CaptureRun> observeBoundedReader(Fixture f) {
        var physical = new AtomicReference<CaptureRun>();
        doAnswer(call -> {
            var started = (CaptureRun) call.callRealMethod();
            physical.set(started);
            return started;
        }).when(f.runtime).beginSnapshotOnly(any(), anyLong(), any(), any(), any());
        return physical;
    }

    private static PipelineCaptureCoordinator startDisplacedCapture(Fixture f) {
        var original = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
        original.startCapture("flow", f.snapshot(), f.models());
        assertThat(original.isCapturing("flow")).isTrue();
        return original;
    }

    private record DisplacedStop(PipelineConvergencePass pass, ScopedEngineLifecycleActuator actuator,
            StopReservation.Subject subject) {}

    private static DisplacedStop displacedStop(Fixture f, boolean retainedStop, Clock clock) {
        long firstSuccessor = PIPELINE.claimGeneration() + 1;
        var successor = new WorkloadClaim(PIPELINE.key(), OWNER, retainedStop ? firstSuccessor + 1 : firstSuccessor,
                PIPELINE.executionGeneration(), PIPELINE.topologyRevision(), clock.instant().plusSeconds(60),
                PIPELINE.executionGeneration(), PIPELINE.claimGeneration(), Set.of(OWNER.nodeId()), 0, false);
        var intent = new PipelineIntentSnapshot(SCOPE, 2, new DesiredState("flow", PipelineState.STOPPED, "hash", false));
        var pass = new PipelineConvergencePass(intent, successor, f.pipelines, () -> {}, ignored -> {});
        var engine = mock(io.tapstate.runtime.engine.Engine.class);
        when(engine.captureRun("flow")).thenReturn(Optional.empty());
        var ownership = mock(PipelineActuationOwnership.class);
        when(ownership.proveClaim(SCOPE, WorkloadClaimFence.from(successor))).thenReturn(true);
        var ports = new ScopedEngineLifecycleActuator.Ports((manifest, capacities, members, guard) -> {},
                ignored -> {}, (stopped, manifest) -> {}, (fixed, command) -> ExecutionPlanRecorder.NONE);
        var actuator = new ScopedEngineLifecycleActuator(pass, engine, mock(DagSource.class), f.coordinator,
                ownership, "cache", ConnectorReadiness.NONE, clock, ports, new ScopedEngineLifecycleActuator.Submissions());
        if (retainedStop) {
            var reservedFence = new WorkloadClaimFence(PIPELINE.key(), OWNER, firstSuccessor,
                    PIPELINE.executionGeneration(), PIPELINE.topologyRevision());
            return new DisplacedStop(pass, actuator, new StopReservation.Subject(null, SCOPE, reservedFence));
        }
        return new DisplacedStop(pass, actuator, actuator.stopSubject("flow"));
    }

    @Test void aCrossOwnerStopWaitsForTheOriginalCaptureClose() throws Exception {
        var closeEntered = new CountDownLatch(1);
        var releaseClose = new CountDownLatch(1);
        var capture = healthyCaptureRun();
        var successor = new WorkloadOwner("successor", "boot-successor");
        try (var f = new Fixture(); var members = new HazelcastOperatorReadinessTest.RealMembers(false, OWNER, successor);
                var worker = Executors.newSingleThreadExecutor()) {
            doReturn(capture).when(f.runtime).beginSnapshotOnly(any(), anyLong(), any(), any(), any());
            doAnswer(call -> {
                closeEntered.countDown();
                assertThat(releaseClose.await(15, TimeUnit.SECONDS)).isTrue();
                return null;
            }).when(f.runtime).stopSnapshot(same(capture));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());

            var next = new WorkloadClaimFence(PIPELINE.key(), successor,
                    PIPELINE.claimGeneration() + 1, PIPELINE.executionGeneration(), PIPELINE.topologyRevision());
            var intent = new PipelineIntentSnapshot(SCOPE, 2, new DesiredState("flow", PipelineState.STOPPED, "hash", false));
            var pass = new PipelineConvergencePass(intent, next, f.pipelines, () -> {});
            var engine = mock(io.tapstate.runtime.engine.Engine.class);
            var ownership = mock(PipelineActuationOwnership.class);
            when(ownership.proveClaim(SCOPE, next)).thenReturn(true);
            var local = mock(ScopedPipelineCaptureCoordinator.class);
            when(local.forRun(eq(SCOPE), eq(next), any())).thenReturn(mock(PipelineCaptureCoordinator.class));
            var refused = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            when(local.retireExact(ORIGINAL, next)).thenReturn(true).thenThrow(refused).thenReturn(true);
            HazelcastOperatorReadiness.bindRetirement(members.a, f.coordinator, () -> {});
            HazelcastOperatorReadiness.bindRetirement(members.b, local, () -> {});
            var readiness = new HazelcastOperatorReadiness(members.b, Duration.ofSeconds(5));
            var plans = mock(ExecutionPlanRecorder.class);
            var ports = new ScopedEngineLifecycleActuator.Ports((manifest, capacities, roster, guard) -> {},
                    ignored -> {}, (stopped, manifest) -> {}, (fixed, command) -> plans,
                    ignored -> false, null, null, null, ignored -> false, readiness::closeOriginalCapture);
            var actuator = new ScopedEngineLifecycleActuator(pass, engine, mock(DagSource.class), local,
                    ownership, "cache", ConnectorReadiness.NONE, Clock.systemUTC(), ports,
                    new ScopedEngineLifecycleActuator.Submissions());
            actuator.bindStopSubject("flow", new StopReservation.Subject(null, SCOPE, PIPELINE));

            var closing = worker.submit(() -> run.stopCapture("flow", false));
            try {
                assertThat(closeEntered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(actuator.closeForStop("flow", false)).isFalse();
                assertThatThrownBy(() -> actuator.closeForStop("flow", false))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(ActuationError.OPERATOR_STATE_UNAVAILABLE_ON_MEMBER);
                            assertThat(failure.args()).containsEntry("member", successor.nodeId())
                                    .containsEntry("reason", refused.code().code());
                        });
                assertThat(run.isCapturing("flow")).isTrue();
                verifyNoInteractions(plans);
            } finally {
                releaseClose.countDown();
            }
            closing.get(5, TimeUnit.SECONDS);
            assertThat(actuator.closeForStop("flow", false)).isTrue();
            assertThat(run.isCapturing("flow")).isFalse();
            verify(plans).forgetIfPresent("flow");
        }
    }

    @Test void aLostCaptureReleasesItsOriginalClaimOnlyAfterItsPhysicalReaderClosed() {
        try(var f=new Fixture(List.of("input"),1,ReadMode.SNAPSHOT_ONLY,Duration.ofMillis(100))) {
            f.rowCount.set(32);var unavailable=new TapstateException(IoError.SRS_MODEL_UNAVAILABLE,
                    Map.of("chain",SHARED_CHAIN,"table","orders"),null);
            var failRenewal=new AtomicBoolean();
            doAnswer(call -> {
                if(failRenewal.get())throw unavailable;
                return Optional.of(call.getArgument(0));
            }).when(f.ownership).renew(any());
            doAnswer(call -> {assertThat(f.closedPorts).hasPositiveValue();return null;}).when(f.ownership).release(f.capture);
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            failRenewal.set(true);
            verify(f.ownership,timeout(3000)).release(f.capture);
            assertThat(f.closedPorts).hasPositiveValue();
        }
    }
    @Test void aLostReadersFailedCloseKeepsTheOriginalReleaseForTheExplicitRetry() throws Exception {
        try(var f=new Fixture(List.of("input"),1,ReadMode.SNAPSHOT_ONLY,Duration.ofMillis(100));var paused=f.pauseSecondRead()) {
            var originalCloseFailure=new IllegalStateException("original reader close pending");
            f.rowCount.set(32);f.closeFailure.set(originalCloseFailure);
            var failRenewal=new AtomicBoolean();var firstCloseReturned=new CountDownLatch(1);
            var observedCloseFailure=new AtomicReference<Throwable>();
            doAnswer(call -> {
                try {return call.callRealMethod();}
                catch(RuntimeException|Error failed){observedCloseFailure.set(failed);throw failed;}
                finally {firstCloseReturned.countDown();}
            }).when(f.runtime).stopSnapshot(any());
            doAnswer(call -> {
                if(failRenewal.get())throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);
                return Optional.of(call.getArgument(0));
            }).when(f.ownership).renew(any());
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            paused.awaitEntered();failRenewal.set(true);assertThat(firstCloseReturned.await(3,TimeUnit.SECONDS)).isTrue();
            assertThat(observedCloseFailure.get()).isSameAs(originalCloseFailure);
            verify(f.ownership,never()).release(f.capture);
            f.closeFailure.set(null);f.coordinator.retireScope(SCOPE,PIPELINE);
            verify(f.ownership).release(f.capture);
        }
    }
    @Test void anAbsentLocalOwnerDoesNotProveItsExactCaptureTenureEnded() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var properties=new ClusterProperties();properties.setProfile(ClusterProperties.Profile.PRODUCTION_HA);
            var gate=new ClusterMembershipGate(properties);gate.observeNodeSession(() -> true);gate.install(new ClusterMembership("cluster",1,Set.of("node","node-b","node-c")));
            gate.canCommit(Set.of("node","node-b"));var raw=new InMemoryWorkloadClaimStore();
            var ownership=new CaptureOwnership("cluster",OWNER,gate,new ClusterWorkloadClaims(raw,gate),Duration.ofSeconds(60));
            var permit=ownership.acquire(new CaptureId(SHARED_CHAIN));
            var prepared=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,SHARED_CHAIN,SHARED_CHAIN,
                    SourceCaptureIdentity.physical(f.source.connector(),f.source.config()),UUID.randomUUID().toString());
            var node=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),OWNER,1,0,1);
            try(var coordinator=new ScopedPipelineCaptureCoordinator(new ScopedPipelineCaptureCoordinator.Stores(BUSINESS,f.pipelines,f.sources,
                    f.configuration,f.cache,f.notes),new ScopedPipelineCaptureCoordinator.Execution(() -> Optional.of(node),f.authorization,
                    ownership,Duration.ofSeconds(10),() -> {},Clock.systemUTC()),f.runtime,f.buffer,f.connectors,
                    (original,config,guard,preparation,stream) -> {throw new AssertionError("no capture may open");})) {
                coordinator.stopSharedLocally(prepared,permit.fence());
                assertThatThrownBy(() -> coordinator.retireShared(prepared,permit.fence())).isInstanceOf(TapstateException.class);
                assertThatThrownBy(() -> coordinator.requireSharedRetired(prepared,permit.fence())).isInstanceOf(TapstateException.class);
                assertThat(raw.read(permit.claim().key()).orElseThrow().leased()).isTrue();
                assertThat(raw.release(permit.claim())).isTrue();
                coordinator.retireShared(prepared,permit.fence());coordinator.requireSharedRetired(prepared,permit.fence());
                assertThat(raw.read(permit.claim().key()).orElseThrow().claim().claimGeneration()).isEqualTo(permit.claim().claimGeneration());
            }
        }
    }
    @Test void failedOriginalCaptureProofReleasesOnlyTheLeaseTakenByThisStart() {
        try(var f=new Fixture()) {
            when(f.authorization.requireCapture(any(),any())).thenThrow(new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null));
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow",f.snapshot(),f.models())).isInstanceOf(TapstateException.class);
            verify(f.ownership).release(f.capture);
            verify(f.snapshots,never()).advanceOrder(anyLong(),anyLong(),anyMap());
            assertThat(run.isCapturing("flow")).isFalse();
        }
    }
    @Test void originalBoundedStartUsesPreparedFactsAndStopKeepsDurableStateAndNotes() throws Exception {
        try(var f=new Fixture()) {
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL); run.startCapture("flow",f.snapshot(),f.models());
            var bindings=run.captureBindings(); assertThat(bindings.snapshots().get("input").epoch()).isOne();
            verify(f.snapshots,timeout(3000)).recordCount("input","orders",1,1);
            var rows=f.buffer.drain(bindings.bufferKey("input"),SrsRingbuffer.ringName(BOUNDED_CHAIN,"orders"));
            assertThat(rows).singleElement().satisfies(row -> {
                assertThat(row.after()).containsEntry("source","input"); assertThat(row.position().order()).isEqualTo(SourceOrder.snapshotRow(1));
            });
            long deadline=System.nanoTime()+Duration.ofSeconds(3).toNanos();
            while(run.snapshotProgress("flow").byTable().isEmpty() && System.nanoTime()<deadline)Thread.sleep(5);
            assertThat(run.snapshotProgress("flow").byTable().get("orders").rowsDone()).isOne();
            assertThat(run.loadDelivered("flow")).isFalse();
            run.startCapture("flow",f.snapshot(),f.models()); assertThat(f.opened).hasValue(1);
            verify(f.configuration).issueFirstCreate(any()); verify(f.snapshots).advanceOrder(eq(0L),eq(0L),anyMap());
            verify(f.notes).open(RequiredNoteOwner.forNode(1,new PipelineNode("flow","input"),PipelineNode.Purpose.CAPTURE,7));
            run.stopCapture("flow",false); run.stopCapture("flow",false);
            verify(f.ownership).release(f.capture); verify(f.notes,never()).clear(any(),anyBoolean());
            assertThat(f.closedPorts).hasValue(1); assertThat(run.isCapturing("flow")).isFalse();
            assertThat(run.snapshotProgress("flow")).isEqualTo(SnapshotReading.NONE);
            assertThat(run.capturedRows("flow")).isEqualTo(CaptureReading.NONE);
        }
    }

    @Test void nativeInitialLoadUsesCurrentRunRowsAndTheOriginalLandingProof() throws Exception {
        try (var f = new Fixture()) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            verify(f.snapshots, timeout(3000)).recordCount("input", "orders", 1, 1);
            var at = Instant.now();
            var plan = new ExecutionPlan("flow", 2L, 3L, 1L, List.of("node"), List.of(), at);
            var pending = run.initialLoad("flow", plan, at);
            assertThat(pending).isNotNull();
            assertThat(pending.runKey()).isEqualTo(InitialLoad.executionKey(plan));
            assertThat(pending.tables().get("orders").rowsRead()).isOne();
            assertThat(pending.tables().get("orders").stage()).isNotEqualTo(InitialLoad.Stage.LANDED);
            when(f.snapshots.count("input", "orders", 1)).thenReturn(OptionalLong.of(20));
            when(f.boundedLoads.complete(ORIGINAL)).thenReturn(true);
            var completed = run.initialLoad("flow", plan, at);
            assertThat(completed.tables().get("orders")).isEqualTo(new InitialLoad.Table(InitialLoad.Stage.LANDED, 1L, null));
            assertThat(completed.phase(PipelineState.COMPLETED)).isEqualTo(InitialLoad.Phase.COMPLETED);
            assertThat(run.initialLoad("flow", new ExecutionPlan("flow", 2L, 4L, 1L, List.of(), List.of(), at), at)).isNull();
            run.stopCapture("flow", false);
            assertThat(run.initialLoad("flow", plan, at)).isNull();
        }
    }

    @Test void streamingSnapshotProgressRequiresItsOwnDurableCompletionMarker() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            assertThat(run.loadDelivered("flow")).isFalse();
            assertThat(run.snapshotProgress("flow").byTable().get("orders"))
                    .isEqualTo(new TableSnapshot(0, null, null, false));
            var at = Instant.now();
            var plan = new ExecutionPlan("flow", 2L, 3L, 1L, List.of("node"), List.of(), at);
            assertThat(run.initialLoad("flow", plan, at).tables().get("orders").stage()).isNotEqualTo(InitialLoad.Stage.LANDED);
            f.streamingProgress.set(f.progress(true, 1, 1));
            assertThat(run.loadDelivered("flow")).isTrue();
            var load = run.initialLoad("flow", plan, at);
            assertThat(load.readMode()).isEqualTo("snapshot_and_cdc");
            assertThat(load.tables().get("orders").stage()).isEqualTo(InitialLoad.Stage.LANDED);
            assertThat(load.phase(PipelineState.RUNNING)).isEqualTo(InitialLoad.Phase.STREAMING);
            assertThat(run.snapshotProgress("flow").byTable().get("orders"))
                    .isEqualTo(new TableSnapshot(0, 0L, 100, true));
            assertThat(run.runSnapshotProgress("flow").byTable().get("orders"))
                    .isEqualTo(new TableSnapshot(0, 0L, 100, true));
        }
    }

    @Test void cdcOnlyLoadReportsNoInventedSnapshotTables() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            var at = Instant.now();
            var load = run.initialLoad("flow", new ExecutionPlan("flow", 2L, 3L, 1L, List.of("node"), List.of(), at), at);
            assertThat(load.readMode()).isEqualTo("cdc_only");
            assertThat(load.tables()).isEmpty();
            assertThat(load.phase(PipelineState.RUNNING)).isEqualTo(InitialLoad.Phase.STREAMING);
        }
    }

    @ParameterizedTest @ValueSource(strings = {"missing", "membership", "snapshot"})
    void streamingSnapshotReadCannotBorrowAnotherProgressIdentity(String damage) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            f.streamingProgress.set("missing".equals(damage) ? null
                    : f.progress(true, "membership".equals(damage) ? 2 : 1, "snapshot".equals(damage) ? 2 : 1));
            assertThatThrownBy(() -> run.snapshotProgress("flow")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> run.runSnapshotProgress("flow")).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> run.measurements("flow", null, Instant.now())).isInstanceOf(TapstateException.class);
            assertThatThrownBy(() -> run.initialLoad("flow",
                    new ExecutionPlan("flow", 2L, 3L, 1L, List.of("node"), List.of(), Instant.now()), Instant.now()))
                    .isInstanceOf(TapstateException.class);
        }
    }

    @Test void currentRunCountsDoNotAdoptTheRetainedSnapshotTotal() throws Exception {
        try(var f=new Fixture()) {
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL); run.startCapture("flow",f.snapshot(),f.models());
            verify(f.snapshots,timeout(3000)).recordCount("input","orders",1,1);
            long deadline=System.nanoTime()+Duration.ofSeconds(3).toNanos();
            while(run.snapshotProgress("flow").byTable().isEmpty() && System.nanoTime()<deadline)Thread.sleep(5);
            assertThat(run.snapshotProgress("flow").byTable()).containsKey("orders");
            when(f.snapshots.count("input","orders",1)).thenReturn(OptionalLong.of(20));
            assertThat(run.runSnapshotProgress("flow").byTable().get("orders").rowsDone()).isOne();
            assertThat(run.snapshotProgress("flow").byTable().get("orders").rowsDone()).isEqualTo(20);
        }
    }
    @Test void twoSourceNodesSharingOneCaptureKeepSeparatePrivateRowsAndOneLease() throws Exception {
        try(var f=new Fixture(List.of("left","right"))) {
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL); run.startCapture("flow",f.snapshot(),f.models()); var bindings=run.captureBindings();
            verify(f.snapshots,timeout(3000)).recordCount("left","orders",1,1);
            verify(f.snapshots,timeout(3000)).recordCount("right","orders",1,1);
            String ring=SrsRingbuffer.ringName(BOUNDED_CHAIN,"orders");
            assertThat(f.buffer.drain(bindings.bufferKey("left"),ring)).singleElement().satisfies(row -> assertThat(row.after()).containsEntry("source","left"));
            assertThat(f.buffer.drain(bindings.bufferKey("right"),ring)).singleElement().satisfies(row -> assertThat(row.after()).containsEntry("source","right"));
            verify(f.ownership).acquireInitial(any());verify(f.ownership).acquire(any()); assertThat(f.opened).hasValue(2);
            run.stopCapture("flow",false); verify(f.ownership).release(f.capture); assertThat(f.closedPorts).hasValue(2);
        }
    }
    @Test void anotherCommandCannotStartTheOriginalRunOrReadArtifactsOnItsBehalf() {
        try(var f=new Fixture()) {
            var other=new PipelineIntentScope("cluster",1,"cache","flow",8);
            var run=f.coordinator.forRun(other,PIPELINE,ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow",f.snapshot(),f.models())).isInstanceOf(TapstateException.class);
            verifyNoInteractions(f.configuration,f.snapshots,f.ownership);
        }
    }
    @Test void anOldCallbackResumedAfterReleaseCannotRecreateItsHandoff() throws Exception {
        try(var f=new Fixture()) {
            var output=new AtomicReference<CaptureHandoff>();
            doAnswer(call -> { output.set(call.getArgument(3));return healthyCaptureRun(); }).when(f.runtime).beginSnapshotOnly(any(),anyLong(),any(),any(),any());
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL); run.startCapture("flow",f.snapshot(),f.models());
            var bindings=run.captureBindings(); var entered=new CountDownLatch(1); var resume=new CountDownLatch(1);
            when(f.authorization.requireCapture(any(),any())).thenAnswer(call -> {
                if(Thread.currentThread().getName().equals("old-source-callback")) { entered.countDown();if(!resume.await(3,TimeUnit.SECONDS))throw new AssertionError("resume not released"); }
                return call.getArgument(1);
            });
            try(var executor=Executors.newSingleThreadExecutor(task -> new Thread(task,"old-source-callback"))) {
                var pending=executor.submit(() -> output.get().accept(Envelope.read(1,"orders",Map.of("id",1),null)));
                try {
                    assertThat(entered.await(3,TimeUnit.SECONDS)).isTrue();
                    run.stopCapture("flow", false);
                    resume.countDown();
                    assertThatThrownBy(() -> pending.get(3, TimeUnit.SECONDS))
                            .isInstanceOfSatisfying(java.util.concurrent.ExecutionException.class, failure ->
                                    assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class,
                                            refused -> assertThat(refused.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED)));
                    assertThat(f.buffer.drain(bindings.bufferKey("input"),SrsRingbuffer.ringName(BOUNDED_CHAIN,"orders"))).isEmpty();
                } finally { resume.countDown(); }
            }
        }
    }
    @ParameterizedTest @ValueSource(booleans={false,true})
    void aSourceCloseFailureRetainsTheOriginalSessionAndLeaseForRetry(boolean error) throws Exception {
        try(var f=new Fixture(List.of("input"),1);var paused=f.pauseSecondRead()) {
            Throwable failure=error?new AssertionError("close invariant"):new IllegalStateException("close invariant");
            f.closeFailure.set(failure);f.rowCount.set(3);
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());var bindings=run.captureBindings();
            String key=bindings.bufferKey("input"),ring=SrsRingbuffer.ringName(BOUNDED_CHAIN,"orders");
            try {
                paused.awaitEntered();
                assertThat(f.readRows).hasValue(2);
                assertThatThrownBy(() -> run.stopCapture("flow",false)).isSameAs(failure);
                assertThat(paused.closer.get()).isSameAs(Thread.currentThread());
                verify(f.ownership,never()).release(f.capture);assertThat(run.isCapturing("flow")).isTrue();
                run.stopCapture("flow",false);verify(f.ownership).release(f.capture);assertThat(run.isCapturing("flow")).isFalse();
                assertThat(f.buffer.snapshotState(key,ring).declared()).isFalse();
            } finally { f.buffer.release(key); }
        }
    }
    @ParameterizedTest @ValueSource(booleans={false,true})
    void aReaderCloseFailureAlreadyCleanedUpDoesNotNeedToBeThrownAgainByStop(boolean error) throws Exception {
        try(var f=new Fixture(List.of("input"),1)) {
            Throwable failure=error?new AssertionError("reader close invariant"):new IllegalStateException("reader close invariant");
            f.closeFailure.set(failure);f.rowCount.set(3);
            var physical=new AtomicReference<CaptureRun>();
            doAnswer(call -> {
                var started=(CaptureRun)call.callRealMethod();physical.set(started);return started;
            }).when(f.runtime).beginSnapshotOnly(any(),anyLong(),any(),any(),any());
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            var bindings=run.captureBindings();String key=bindings.bufferKey("input"),ring=SrsRingbuffer.ringName(BOUNDED_CHAIN,"orders");
            long deadline=System.nanoTime()+Duration.ofSeconds(3).toNanos();
            while(f.readRows.get()<2 && System.nanoTime()<deadline)Thread.sleep(5);
            assertThat(f.readRows).hasValue(2);
            // Release the handoff before stopping, so the reader performs the first close and final cleanup.
            f.buffer.release(key);
            assertThat(physical.get().awaitLoaded(Duration.ofSeconds(3))).isTrue();
            assertThat(physical.get().failure()).contains(failure);
            verify(f.ownership,never()).release(f.capture);assertThat(run.isCapturing("flow")).isTrue();
            doAnswer(call -> {
                assertThat(physical.get().awaitLoaded(Duration.ZERO)).isTrue();
                assertThat(f.closedPorts).hasValue(1);return null;
            }).when(f.ownership).release(f.capture);
            assertThatCode(() -> run.stopCapture("flow",false)).doesNotThrowAnyException();
            verify(f.ownership).release(f.capture);assertThat(run.isCapturing("flow")).isFalse();
            assertThat(f.buffer.snapshotState(key,ring).declared()).isFalse();
        }
    }
    @Test void wholeCoordinatorCloseRetainsUnclosedOriginalSessionsForRetry() throws Exception {
        try(var f=new Fixture(List.of("input"),1);var paused=f.pauseSecondRead()) {
            f.rowCount.set(3);var failure=new IllegalStateException("original reader close pending");f.closeFailure.set(failure);
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            paused.awaitEntered();
            assertThatThrownBy(f.coordinator::close).isSameAs(failure);verify(f.ownership,never()).release(f.capture);
            f.coordinator.close();verify(f.ownership).release(f.capture);
        }
    }

    @Test void aSupersededLocalExecutionCannotRetainItsPhysicalReader() throws Exception {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofMillis(100))) {
            var authorized = new AtomicBoolean(true);
            when(f.authorization.authorized(ORIGINAL)).thenAnswer(call -> authorized.get());
            when(f.authorization.require(ORIGINAL)).thenAnswer(call -> {
                if (!authorized.get()) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
                return PIPELINE;
            });
            var held = ownedShared(f);
            var retentionEntered = new CountDownLatch(1);
            var resumeRetention = new CountDownLatch(1);
            var readerClosed = new CountDownLatch(1);
            doAnswer(call -> { readerClosed.countDown(); return null; }).when(held.tail()).close();
            f.coordinator.runOnlyWhileDriving(id -> {
                assertThat(id).isEqualTo("flow");
                retentionEntered.countDown();
                try {
                    resumeRetention.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return true;
            });
            try {
                assertThat(retentionEntered.await(3, TimeUnit.SECONDS))
                        .as("the live local capture reaches its retention decision").isTrue();
                verify(held.tail(), never()).close();
                authorized.set(false);
                assertThat(f.authorization.authorized(ORIGINAL)).isFalse();
                resumeRetention.countDown();
                assertThat(readerClosed.await(3, TimeUnit.SECONDS))
                        .as("the superseded original execution releases its physical reader despite a locally driving same-name pipeline")
                        .isTrue();
                verify(f.ownership, timeout(3000).atLeastOnce()).release(held.claim());
                verify(f.notes, never()).clear(any(), anyBoolean());
            } finally {
                resumeRetention.countDown();
            }
        }
    }

    enum RemoteOpening { PUBLISHED, REVOKED, REPLACED, REATTACHED, TIMEOUT, ORDINARY_START }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(RemoteOpening.class)
    void onlyRecoveryWaitsForTheRemoteReaderToPublishItsCurrentModel(RemoteOpening outcome) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var issued = (CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null);
            var preparation = issued.preparation();
            when(f.configuration.issueForStartup(any(), anyString())).thenReturn(issued);
            when(f.sources.supportsAdmittedCaptureStartup()).thenReturn(true);
            when(f.sources.withCaptureStartup(eq(BUSINESS), any())).thenCallRealMethod();
            var stores = f.sources.srs(BUSINESS, () -> {});
            var context = f.streamingContext;
            var ring = SrsRingbuffer.ringName(SHARED_CHAIN, "orders");
            var rings = Map.of("orders", ring);
            var previous = stores.models().publishedForNewSnapshot(SHARED_CHAIN, rings).orElseThrow().get("orders");
            var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 3), "saved"),
                    Map.of("orders", new SrsTableCheckpoint(previous.key(), 3)));
            var chain = new SrsChainState(SHARED_CHAIN, SHARED_CHAIN, "1h", 2, Set.of("orders"), Set.of("orders"),
                    1, checkpoint, Instant.EPOCH, 1, 1);
            var cursor = new ConsumerOffset(context.key().consumerId(), Map.of("orders", 3L), null,
                    List.of(), null, 0, Map.of(), ConsumerProgressKind.SRS);
            var progress = new SrsConsumerProgress(context, 1, 1, cursor, null, null, Map.of("orders", 3L));
            var next = new SrsModel(new SrsModelKey(SHARED_CHAIN, "orders", "cache", 2, 0), ring,
                    new SourceTable("orders", List.of(), List.of(), List.of()), 0);
            var sampled = new AtomicInteger();
            var fence = WorkloadClaimFence.from(f.capture);
            when(f.cache.load(preparation)).thenAnswer(call -> {
                var claim = outcome == RemoteOpening.REPLACED && sampled.get() > 0
                        ? new WorkloadClaimFence(fence.key(), fence.owner(), fence.claimGeneration() + 1,
                                fence.executionGeneration(), fence.topologyRevision()) : fence;
                return new CaptureCacheState(preparation, claim, Optional.of(chain));
            });
            when(stores.consumers().startupSnapshot(eq(context), eq(Map.of()), anyBoolean())).thenReturn(
                    Optional.of(new SrsConsumerStore.StartupSnapshot(chain, progress, Optional.empty(), Map.of())));
            when(stores.consumers().startupSnapshot(context, rings)).thenAnswer(call -> {
                var model = sampled.incrementAndGet() == 1 || outcome == RemoteOpening.TIMEOUT ? previous : next;
                var receipt = outcome == RemoteOpening.REATTACHED && sampled.get() > 1
                        ? new SrsConsumerProgress(context, 2, 1, cursor, null, null, Map.of("orders", 3L)) : progress;
                return Optional.of(new SrsConsumerStore.StartupSnapshot(chain, receipt,
                        Optional.of(Map.of("orders", model)), Map.of()));
            });
            when(f.ownership.ttl()).thenReturn(Duration.ofMillis(outcome == RemoteOpening.TIMEOUT ? 250 : 3000));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var stale = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            var start = run.prepareRecoveryCaptureStart("flow", f.snapshot(), f.models(), List.of(), () -> {
                if (outcome == RemoteOpening.REVOKED && sampled.get() > 0) throw stale;
            });
            switch (outcome) {
                case PUBLISHED -> {
                    start.run();
                    var logged = run.captureBindings().logged().get("input");
                    assertThat(logged.snapshotEpoch()).isEqualTo(2);
                    assertThat(logged.recoveryAfter()).containsExactly(entry("orders", 3L));
                    verify(f.authorization, atLeastOnce()).requireCapture(BUSINESS, fence);
                }
                case REVOKED -> assertThatThrownBy(start::run).isSameAs(stale);
                case REPLACED, REATTACHED -> assertThatThrownBy(start::run).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
                case TIMEOUT -> assertThatThrownBy(start::run).isInstanceOf(RingNotOpenYet.class);
                case ORDINARY_START -> {
                    assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOf(RingNotOpenYet.class);
                    assertThat(sampled).hasValue(1);
                }
            }
            if (outcome != RemoteOpening.PUBLISHED) assertThat(run.isCapturing("flow")).isFalse();
            verify(f.ownership).acquireInitial(any());
            verify(stores.consumers(), never()).startReadingAfterAndGet(any(), anyLong(), anyLong(), anyMap(), any());
        }
    }

    enum OpeningOutcome { READY, REVOKED, TIMEOUT, REVOKED_AT_TIMEOUT, CLAIM_CHANGED, RESTARTED }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(OpeningOutcome.class)
    void recoveryJoinsTheSavedSourceOpeningOnlyWhileAuthorized(OpeningOutcome outcome) throws Exception {
        boolean revoked = outcome == OpeningOutcome.REVOKED || outcome == OpeningOutcome.REVOKED_AT_TIMEOUT;
        boolean timeout = outcome == OpeningOutcome.TIMEOUT || outcome == OpeningOutcome.REVOKED_AT_TIMEOUT;
        try (var f = new Fixture(ReadMode.CDC_ONLY); var calls = Executors.newFixedThreadPool(2)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f, false, run -> {}, () -> {});
            var opening = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var attaching = new CountDownLatch(1);
            var active = new AtomicBoolean(true);
            var revalidated = new AtomicBoolean();
            var stale = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            holdSourceOpening(f, f.source, held, opening, release);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            try {
                assertThat(opening.await(3, TimeUnit.SECONDS)).as("saved Source opened its reader").isTrue();
                var cached = f.cache.load(held.preparation());
                when(f.cache.load(held.preparation())).thenAnswer(call -> {
                    attaching.countDown();
                    if (outcome == OpeningOutcome.CLAIM_CHANGED && revalidated.get()) {
                        var old = cached.claim();
                        var changed = new WorkloadClaimFence(old.key(), old.owner(), old.claimGeneration() + 1,
                                old.executionGeneration(), old.topologyRevision());
                        return new CaptureCacheState(held.preparation(), changed, cached.chain());
                    }
                    return cached;
                });
                var owner = ownerOf(f, held);
                if (timeout) when(f.ownership.ttl()).thenReturn(Duration.ofMillis(500));
                var start = held.run().prepareRecoveryCaptureStart("flow", f.snapshot(), f.models(), List.of(), () -> {
                    // Force a second maintenance tick between opening and attachment.
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleMaintenance", owner);
                    assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionRead"))
                            .as("maintenance cannot reserve the reader ahead of the waiting recovery").isNull();
                    if (!active.get()) throw stale;
                    revalidated.set(true);
                });
                var binding = calls.submit(start);
                assertThat(attaching.await(3, TimeUnit.SECONDS)).isTrue();
                // An observer can take the coordinator monitor while the opening is still in flight.
                assertThat(calls.submit(() -> held.run().isCapturing("flow")).get(3, TimeUnit.SECONDS)).isTrue();
                assertThat(binding.isDone()).isFalse();
                if (revoked) active.set(false);
                if (outcome == OpeningOutcome.RESTARTED) markLogRestarted(owner);
                if (!timeout) release.countDown();
                if (revoked) {
                    assertThatThrownBy(() -> binding.get(3, TimeUnit.SECONDS)).hasCause(stale);
                    assertThat(held.run().isCapturing("flow")).isFalse();
                } else if (outcome == OpeningOutcome.CLAIM_CHANGED) {
                    assertThatThrownBy(() -> binding.get(3, TimeUnit.SECONDS)).cause()
                            .isInstanceOfSatisfying(TapstateException.class,
                                    failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
                    assertThat(revalidated).isTrue();
                    assertThat(held.run().isCapturing("flow")).isFalse();
                } else if (timeout || outcome == OpeningOutcome.RESTARTED) {
                    assertThatThrownBy(() -> binding.get(3, TimeUnit.SECONDS)).hasCauseInstanceOf(RingNotOpenYet.class);
                    assertThat(revalidated).isTrue();
                    assertThat(held.run().isCapturing("flow")).isFalse();
                } else {
                    binding.get(3, TimeUnit.SECONDS);
                    assertThat(revalidated).isTrue();
                    assertThat(held.run().captureBindings().original()).isEqualTo(ORIGINAL);
                    assertThat(held.run().captureBindings().logged().get("input").captureId())
                            .isEqualTo(held.preparation().captureId());
                }
                if (timeout) {
                    release.countDown();
                    awaitOwnerOperations(f);
                }
                if (outcome != OpeningOutcome.RESTARTED) {
                    synchronized (f.coordinator) {
                        org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleMaintenance", owner);
                        assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionRead"))
                                .as("maintenance resumes after recovery completes or is fenced").isNotNull();
                    }
                    awaitOwnerOperations(f);
                }
                verify(f.ownership).acquireInitial(any());
                verify(held.tail(), never()).close();
            } finally {
                release.countDown();
            }
        }
    }

    private static void holdSourceOpening(Fixture f, SourceResource definition, OwnedShared held,
            CountDownLatch opening, CountDownLatch release) {
        var artifact = f.connectors.resolve("fixture");
        when(f.connectors.resolveCaptureStartup("fixture")).thenReturn(artifact);
        when(f.configuration.issueForSource(eq(BUSINESS), eq(definition.id()), anyString(), anyString(), any()))
                .thenReturn(new CaptureCreationResult.AlreadyIssued(held.preparation()));
        when(f.notes.openCaptureScopes(any(), any())).thenCallRealMethod();
        when(f.notes.prepareSharedOrigin(any(), any())).thenCallRealMethod();
        doAnswer(call -> {
            opening.countDown();
            assertThat(release.await(8, TimeUnit.SECONDS)).isTrue();
            return held.tail();
        }).when(f.runtime).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean(), anyBoolean());
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "admitSourceLog",
                definition, SourceCaptureResolution.of(definition));
    }

    @Test void recoveryKeepsTheFirstReaderFreeWhileWaitingForAnotherSource() throws Exception {
        try (var f = new Fixture(ReadMode.CDC_ONLY); var calls = Executors.newSingleThreadExecutor()) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var first = ownedShared(f);
            retainForPeer(f, first, PipelineState.RUNNING);
            first.run().stopCapture("flow", false);
            var owner = ownerOf(f, first);
            assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "opener")).isNotNull();

            var other = new SourceResource("other", null, "fixture", f.source.config(), SourceMode.CDC,
                    f.source.tables(), new Srs("other", null, null, null, true), null);
            f.memory.artifacts().create(other);
            f.definitions.add(other);
            f.memory.artifacts().save(new PipelineResource("flow", null,
                    List.of(SourceRef.spec("input", true), SourceRef.spec("other", true)), null, null, null,
                    new Settings(null, null, null, null, ReadMode.CDC_ONLY, "latest"), null));
            var second = prepareMismatchedTail(f, "other",
                    SourceCaptureIdentity.pipelineShared("fixture", Map.of(), "other", Map.of()));
            var opening = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var attaching = new CountDownLatch(1);
            holdSourceOpening(f, other, second, opening, release);
            synchronized (f.coordinator) {
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleMaintenance", ownerOf(f, second));
            }
            try {
                assertThat(opening.await(3, TimeUnit.SECONDS)).isTrue();
                var cached = f.cache.load(second.preparation());
                when(f.cache.load(second.preparation())).thenAnswer(call -> {
                    attaching.countDown();
                    return cached;
                });
                var fenced = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
                var start = second.run().prepareRecoveryCaptureStart("flow", f.snapshot(), f.models(), List.of(),
                        () -> { throw fenced; });
                var binding = calls.submit(start);
                assertThat(attaching.await(3, TimeUnit.SECONDS)).isTrue();
                synchronized (f.coordinator) {
                    assertThat(binding.isDone()).isFalse();
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleMaintenance", owner);
                    assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionRead"))
                            .as("the first reader is reserved for this startup").isNull();
                }
                release.countDown();
                assertThatThrownBy(() -> binding.get(3, TimeUnit.SECONDS)).hasCause(fenced);
                synchronized (f.coordinator) {
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleMaintenance", owner);
                    assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionRead")).isNotNull();
                }
                awaitOwnerOperations(f);
                verify(first.tail(), never()).close();
            } finally {
                release.countDown();
            }
        }
    }

    @Test void aBlockedMaintenanceChainReadDoesNotDelayCaptureBindings() throws Exception {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofMillis(100));
                var callers = Executors.newSingleThreadExecutor()) {
            var held = ownedShared(f);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            var original = chains.load(held.chain()).orElseThrow();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            doAnswer(call -> {
                if (Thread.currentThread().getName().startsWith("tapstate-capture-owner-")) {
                    entered.countDown();
                    release.await();
                }
                return Optional.of(original);
            }).when(chains).load(held.chain());
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).as("maintenance reaches the chain read").isTrue();
                var bindings = callers.submit(held.run()::captureBindings);
                assertThat(bindings.get(1, TimeUnit.SECONDS)).isNotNull();
                assertThat(release.getCount()).as("the store read is still withheld").isEqualTo(1);
            } finally { release.countDown(); }
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aFailedMaintenanceReadCannotRetireAReplacementOwner(boolean fatal) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var callers = Executors.newSingleThreadExecutor()) {
            var held = ownedShared(f);
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            awaitOwnerOperations(f);
            var owner = ownerOf(f, held);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            var original = chains.load(held.chain()).orElseThrow();
            var reading = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            Throwable failure = fatal ? new AssertionError("old owner read failed") : new IllegalStateException("old owner read failed");
            doAnswer(call -> {
                reading.countDown();
                assertThat(release.await(3, TimeUnit.SECONDS)).isTrue();
                if (failure instanceof Error error) throw error;
                throw (RuntimeException) failure;
            }).when(chains).load(held.chain());
            try {
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleOwnerOperation", owner,
                        (Runnable) () -> org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintainOwner", owner));
                assertThat(reading.await(3, TimeUnit.SECONDS)).isTrue();
                var stopping = callers.submit(() -> held.run().stopCapture("flow", false));
                assertThatThrownBy(() -> stopping.get(100, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
                release.countDown();
                stopping.get(3, TimeUnit.SECONDS);
                doReturn(Optional.of(original)).when(chains).load(held.chain());
                var replacement = ownedShared(f);
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintainOwner", owner);
                assertThat(ownerOf(f, replacement)).isNotSameAs(owner);
                assertThat(replacement.run().isCapturing("flow")).isTrue();
                assertThat(replacement.run().captureFailure("flow")).isEmpty();
                verify(replacement.tail(), never()).close();
            } finally { release.countDown(); }
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aFailedMaintenanceReadStillFailsItsOriginalOwner(boolean fatal) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            Throwable failure = fatal ? new AssertionError("original owner read failed") : new IllegalStateException("original owner read failed");
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            doAnswer(call -> { if (failure instanceof Error error) throw error; throw (RuntimeException) failure; })
                    .when(chains).load(held.chain());
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintainOwner", ownerOf(f, held));
            assertThat(held.run().captureFailure("flow")).contains(failure);
            verify(held.tail()).close();
        }
    }

    @Test void anAlreadyFailedTailIsHandledBeforeAnyServingStateRead() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var failure = new IllegalStateException("physical tail failed");
            held.tail().health().recording(mock(CaptureListener.class)).onError(failure);
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            clearInvocations(chains);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitOwnerOperations(f);
            assertThat(held.run().captureFailure("flow")).contains(failure);
            verify(held.tail()).close();
            verify(chains, never()).load(anyString());
        }
    }

    @Test void aBlockedDemandReadDoesNotDelayCaptureRenewal() throws Exception {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofMillis(100))) {
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var renewedDuringRead = new CountDownLatch(1);
            var held = ownedShared(f);
            when(f.authorization.authorized(ORIGINAL)).thenAnswer(call -> {
                entered.countDown();
                if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("demand read was not released");
                return true;
            });
            doAnswer(call -> {
                if (entered.getCount() == 0 && release.getCount() != 0) renewedDuringRead.countDown();
                return Optional.of(call.getArgument(0));
            }).when(f.ownership).renew(held.claim());
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(renewedDuringRead.await(2, TimeUnit.SECONDS)).isTrue();
                verify(f.ownership, never()).release(held.claim());
            } finally {
                release.countDown();
            }
        }
    }

    @Test void anAuthorizedLocalExecutionRetainsItsPhysicalReader() throws Exception {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofMillis(100))) {
            var held = ownedShared(f);
            var renewed = new CountDownLatch(2);
            doAnswer(call -> {
                renewed.countDown();
                return Optional.of(call.getArgument(0));
            }).when(f.ownership).renew(held.claim());
            assertThat(renewed.await(3, TimeUnit.SECONDS)).isTrue();
            verify(f.authorization, timeout(3000).atLeast(2)).authorized(ORIGINAL);
            verify(held.tail(), never()).close();
            verify(f.ownership, never()).release(held.claim());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = PipelineState.class, names = {"RUNNING", "PAUSED"})
    void anAuthorizedPeerRetainsThePhysicalReaderAfterTheLocalExecutionIsSuperseded(PipelineState state) throws Exception {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofMillis(100))) {
            var held = ownedShared(f);
            var peer = retainForPeer(f, held, state);
            var peerAuthorized = new AtomicBoolean(true);
            var peerChecked = new AtomicBoolean();
            when(f.authorization.authorized(peer)).thenAnswer(call -> {
                peerChecked.set(true);
                return peerAuthorized.get();
            });
            var renewed = new CountDownLatch(2);
            doAnswer(call -> {
                if (peerChecked.get()) renewed.countDown();
                return Optional.of(call.getArgument(0));
            }).when(f.ownership).renew(held.claim());
            var readerClosed = new CountDownLatch(1);
            doAnswer(call -> { readerClosed.countDown(); return null; }).when(held.tail()).close();
            when(f.authorization.authorized(ORIGINAL)).thenReturn(false);
            assertThat(renewed.await(3, TimeUnit.SECONDS)).isTrue();
            verify(f.authorization, timeout(3000).atLeast(2)).authorized(peer);
            verify(f.pipelines, timeout(3000).atLeast(2)).pipelineStates(peer.scope());
            verify(held.tail(), never()).close();
            verify(f.ownership, never()).release(held.claim());
            peerAuthorized.set(false);
            assertThat(readerClosed.await(3, TimeUnit.SECONDS)).isTrue();
            verify(f.ownership, timeout(3000).atLeastOnce()).release(held.claim());
            verify(f.notes, never()).clear(any(), anyBoolean());
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void stoppedMaintenanceCannotReleaseAReopenedCapture(boolean savedSource) throws Exception {
        try (var f = new Fixture(ReadMode.CDC_ONLY); var worker = Executors.newSingleThreadExecutor()) {
            var other = (CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null);
            var held = ownedShared(f, false, run -> {}, () -> {});
            var id = held.preparation().captureId();
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            var policy = new SrsRetentionPolicy(1, Map.of("orders", 7), true);
            var retained = new SrsChainStore.TrimOnlyChain(held.chain(), id, policy);
            when(chains.trimOnlyChains(isNull(), anyInt())).thenReturn(new SrsChainStore.TrimOnlyPage(List.of(retained), null));
            when(chains.setRetentionPolicy(eq(held.chain()), eq(1L), eq(policy.daysByTable()), eq(true), any()))
                    .thenReturn(Optional.of(policy));
            when(chains.retentionPolicy(held.chain())).thenReturn(Optional.of(policy));
            when(chains.setRetentionPolicy(eq(held.chain()), eq(1L), eq(policy.daysByTable()), eq(false), any()))
                    .thenReturn(Optional.of(new SrsRetentionPolicy(2, policy.daysByTable(), false)));
            when(f.notes.openCaptureScopes(any(), any())).thenCallRealMethod();
            when(f.notes.prepareSharedOrigin(any(), any())).thenCallRealMethod();
            var artifact = f.connectors.resolve("fixture");
            when(f.connectors.resolveCaptureStartup("fixture")).thenReturn(artifact);
            when(f.configuration.issueForSource(eq(BUSINESS), eq(f.source.id()), anyString(), anyString(), any()))
                    .thenReturn(new CaptureCreationResult.AlreadyIssued(held.preparation()));
            var entered = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            org.mockito.stubbing.Answer<Void> pause = call -> {
                entered.countDown();
                assertThat(resume.await(10, TimeUnit.SECONDS)).isTrue();
                return null;
            };
            if (savedSource) {
                doThrow(new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null)).when(f.runtime)
                        .retainStopped(eq(BUSINESS), eq(held.chain()), eq(policy), any(), any());
                doAnswer(pause).doNothing().when(f.ownership).release(held.claim());
            } else {
                doAnswer(pause).when(f.runtime).retainStopped(eq(BUSINESS), eq(held.chain()), eq(policy), any(), any());
            }
            var unrelated = new SourceResource("other", null, "fixture", f.source.config(), f.source.mode(),
                    f.source.tables(), f.source.srs(), null);
            var otherId = new CaptureId(other.preparation().captureId());
            when(f.configuration.issueForSource(eq(BUSINESS), eq(unrelated.id()), anyString(), anyString(), any()))
                    .thenReturn(other);
            doReturn(CaptureOwnership.Permit.denied()).when(f.ownership).acquireInitial(otherId);
            var cleanup = worker.submit(f.coordinator::pruneStoppedLogs);
            Runnable start = savedSource
                    ? () -> f.coordinator.admitSourceLog(f.source, SourceCaptureResolution.of(f.source))
                    : () -> held.run().startCapture("flow", f.snapshot(), f.models());
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                if (savedSource) {
                    start.run();
                    assertThat(f.coordinator.isSourceLogAttached(f.source.id(), id)).isFalse();
                } else {
                    assertThatThrownBy(start::run).isInstanceOf(RingNotOpenYet.class);
                }
                verify(f.ownership, times(1)).acquireInitial(new CaptureId(id));
                verify(f.ownership, times(savedSource ? 1 : 0)).release(held.claim());
                f.coordinator.admitSourceLog(unrelated, SourceCaptureResolution.of(unrelated));
                verify(f.ownership).acquireInitial(otherId);
            } finally {
                resume.countDown();
                cleanup.get(5, TimeUnit.SECONDS);
            }
            verify(f.ownership).release(held.claim());
            if (!savedSource) when(chains.retentionPolicy(held.chain())).thenReturn(Optional.empty());
            start.run();
            verify(f.ownership, times(2)).acquireInitial(new CaptureId(id));
            if (savedSource) assertThat(f.coordinator.isSourceLogAttached(f.source.id(), id)).isTrue();
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aFailedStoppedInventoryBacksOffAndRetriesTheSamePage(boolean continuation) throws Exception {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            String cursor = continuation ? "next" : null;
            if (continuation) {
                when(chains.trimOnlyChains(null, 8)).thenReturn(new SrsChainStore.TrimOnlyPage(List.of(), cursor));
            }
            var attempts = new LinkedBlockingQueue<Long>();
            when(chains.trimOnlyChains(cursor, 8)).thenAnswer(call -> {
                attempts.add(System.nanoTime());
                throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
            }).thenAnswer(call -> {
                attempts.add(System.nanoTime());
                return new SrsChainStore.TrimOnlyPage(List.of(), null);
            });
            f.coordinator.withSavedSources(mock(ArtifactStore.class), f.memory.schemas());
            var failed = attempts.poll(5, TimeUnit.SECONDS);
            assertThat(failed).isNotNull();
            var retried = attempts.poll(9, TimeUnit.SECONDS);
            assertThat(retried).isNotNull();
            assertThat(retried - failed).isGreaterThanOrEqualTo(TimeUnit.SECONDS.toNanos(5));
            verify(f.runtime, timeout(3000)).completeStoppedScan();
            if (continuation) verify(chains).trimOnlyChains(null, 8);
        }
    }

    @Test void stoppedInventoryEndsOnlyAfterTheLastPage() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var chains = f.sources.srs(BUSINESS, () -> {}).chains();
            when(chains.trimOnlyChains(null, 8)).thenReturn(new SrsChainStore.TrimOnlyPage(List.of(), "next"));
            when(chains.trimOnlyChains("next", 8)).thenReturn(new SrsChainStore.TrimOnlyPage(List.of(), null));
            f.coordinator.pruneStoppedLogs();
            verify(f.runtime, never()).completeStoppedScan();
            f.coordinator.pruneStoppedLogs();
            verify(f.runtime).completeStoppedScan();
        }
    }

    @Test void theDefaultLogCannotProveAStoppedRingIsCaughtUp() {
        var log = mock(SrsLogStore.class, CALLS_REAL_METHODS);
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class), log, mock(SrsConsumerStore.class));
        when(stores.chains().guardedBy(any())).thenReturn(stores.chains());
        when(stores.models().guardedBy(any())).thenReturn(stores.models());
        when(stores.consumers().guardedBy(any())).thenReturn(stores.consumers());
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_ONLY, Duration.ofSeconds(10), "fixture", stores)) {
            var policy = new SrsRetentionPolicy(1, Map.of("orders", 7), true);
            f.runtime.retainStopped(BUSINESS, BOUNDED_CHAIN, policy, WorkloadClaimFence.from(f.capture), () -> {});
            assertThat(f.runtime.expiryDelayNanos(BUSINESS, BOUNDED_CHAIN, policy)).isZero();
        }
    }

    @Test void aFailedStoppedRingYieldsToTheNextRingOnAShortRetry() {
        var chains = mock(SrsChainStore.class);
        var log = mock(SrsLogStore.class);
        var stores = new SrsStores(chains, mock(SrsModelStore.class), log, mock(SrsConsumerStore.class));
        when(chains.guardedBy(any())).thenReturn(chains);
        when(stores.models().guardedBy(any())).thenReturn(stores.models());
        when(stores.consumers().guardedBy(any())).thenReturn(stores.consumers());
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_ONLY, Duration.ofSeconds(10), "fixture", stores)) {
            var fence = WorkloadClaimFence.from(f.capture);
            var policy = new SrsRetentionPolicy(1, Map.of("a", 7, "b", 7), true);
            var retained = new SrsChainStore.TrimOnlyChain(BOUNDED_CHAIN, fence.key().resourceId(), policy);
            when(f.sources.srs(eq(BUSINESS), any())).thenReturn(stores);
            when(chains.trimOnlyChains(isNull(), anyInt())).thenReturn(new SrsChainStore.TrimOnlyPage(List.of(retained), null));
            when(chains.setRetentionPolicy(BOUNDED_CHAIN, 1, policy.daysByTable(), true, fence)).thenReturn(Optional.of(policy));
            var scans = new ArrayList<String>();
            when(log.trimExpired(eq(BOUNDED_CHAIN), anyString(), anyString(), eq(1L), any(), eq(fence))).thenAnswer(call -> {
                String table = call.getArgument(2);
                scans.add(table);
                if ("a".equals(table)) throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
                return false;
            });
            long retry = f.coordinator.pruneStoppedLogs() - System.nanoTime();
            assertThat(scans).containsExactly("a");
            assertThat(retry).isPositive().isLessThanOrEqualTo(TimeUnit.SECONDS.toNanos(5));
            f.coordinator.pruneStoppedLogs();
            assertThat(scans).startsWith("a", "b");
            verify(f.ownership, times(2)).release(f.capture);
        }
    }

    @Test void slowRetentionDoesNotHoldTheMonitorNeededByStartPlanning() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var retaining = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var planned = new CountDownLatch(1);
            doAnswer(call -> {
                retaining.countDown();
                if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("retention was not released");
                return null;
            }).when(f.runtime).retain(any(), anyString(), any(), any());
            var pass = mock(PipelineConvergencePass.class);
            when(pass.scope()).thenReturn(SCOPE);
            try (var worker = Executors.newSingleThreadExecutor()) {
                java.util.concurrent.Future<?> planning = null;
                try {
                    assertThat(retaining.await(3, TimeUnit.SECONDS)).isTrue();
                    planning = worker.submit(() -> {
                        f.coordinator.retainedPlanningModels(pass, f.snapshot(), f.models(), guard -> { guard.run(); return true; });
                        planned.countDown();
                    });
                    assertThat(planned.await(1, TimeUnit.SECONDS))
                            .as("start planning must not wait for unrelated SRS retention I/O")
                            .isTrue();
                } finally {
                    release.countDown();
                    if (planning != null) planning.get(3, TimeUnit.SECONDS);
                }
            }
            assertThat(held.run().captureFailure("flow")).isEmpty();
        }
    }

    @Test void aRetiredSharedTailKeepsItsOriginalSafeFailureFact() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report = pendingTailFailure(f, null, true);
            var fact = report.held().tail().health().failureFact().orElseThrow();
            assertThat(fact.publicFailure()).isNotNull();
            assertThat(report.held().run().captureFailureFact("flow")).get().isSameAs(fact);
        }
    }

    @Test void steadySharedMaintenanceUsesOneRetentionSnapshotForTheTailCheck() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var chain = stores.chains().load(held.chain()).orElseThrow();
            var topology = stores.consumers().attached(held.chain());
            var snapshot = new SrsConsumerStore.RetentionSnapshot(chain, topology.consumers().stream()
                    .map(member -> new SrsConsumerStore.RetentionConsumer(member, Map.of())).toList());
            when(stores.consumers().supportsControlSnapshot()).thenReturn(true);
            when(stores.consumers().controlSnapshot(held.chain()))
                    .thenReturn(Optional.of(new SrsConsumerStore.ControlSnapshot(topology, chain, List.of())));
            when(stores.consumers().retentionSnapshot(held.chain())).thenReturn(Optional.of(snapshot));

            verify(f.runtime, timeout(4000)).retain(eq(BUSINESS), eq(held.chain()),
                    eq(WorkloadClaimFence.from(held.claim())), any(), same(snapshot));
            verify(stores.consumers(), never()).controlSnapshot(held.chain());
            verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        }
    }

    @Test void steadySharedMaintenanceBacksOffWhenUnchangedAndResetsOnDemandChange() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var chain = stores.chains().load(held.chain()).orElseThrow();
            var topology = stores.consumers().attached(held.chain());
            var snapshot = new SrsConsumerStore.RetentionSnapshot(chain, topology.consumers().stream()
                    .map(member -> new SrsConsumerStore.RetentionConsumer(member, Map.of("orders", 0L))).toList(), null, "tok-1");
            when(stores.consumers().retentionSnapshot(held.chain())).thenReturn(Optional.of(snapshot));
            var retained = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(call -> { retained.incrementAndGet(); return null; })
                    .when(f.runtime).retain(eq(BUSINESS), eq(held.chain()),
                            eq(WorkloadClaimFence.from(held.claim())), any(), same(snapshot));

            // First tick runs immediately and records the settled snapshot.
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            var owner = ownerOf(f, held);
            awaitRetentionIdle(owner, retained, 1);
            verify(stores.consumers(), times(1)).retentionSnapshot(held.chain());

            // Control the backoff deadline explicitly before asserting the second tick skips retentionSnapshot.
            synchronized (f.coordinator) {
                org.springframework.test.util.ReflectionTestUtils.setField(owner, "nextRetentionCheck",
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(60));
            }
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            verify(stores.consumers(), times(1)).retentionSnapshot(held.chain());

            // Advancing demandRevision (e.g., local attach/detach) bypasses backoff on the very next tick.
            long demand = (Long) org.springframework.test.util.ReflectionTestUtils.getField(owner, "demandRevision");
            org.springframework.test.util.ReflectionTestUtils.setField(owner, "demandRevision", demand + 1);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitRetentionIdle(owner, retained, 2);
            verify(stores.consumers(), times(2)).retentionSnapshot(held.chain());

            // Expiring nextRetentionCheck with identical snapshot doubles backoff up to 5s cap.
            org.springframework.test.util.ReflectionTestUtils.setField(owner, "nextRetentionCheck", System.nanoTime() - 1L);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitRetentionIdle(owner, retained, 3);
            long backoff = (Long) org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionBackoffNanos");
            assertThat(backoff).isEqualTo(TimeUnit.SECONDS.toNanos(2));
        }
    }

    private static void awaitRetentionIdle(Object owner, java.util.concurrent.atomic.AtomicInteger retained, int expected) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            if (retained.get() >= expected
                    && org.springframework.test.util.ReflectionTestUtils.getField(owner, "retentionRead") == null
                    && !Boolean.TRUE.equals(org.springframework.test.util.ReflectionTestUtils.getField(owner, "stopping"))) {
                return;
            }
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
        throw new AssertionError("timed out waiting for maintenance pass " + expected + ", saw " + retained.get());
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aPendingRetentionReadIsSingleFlightAndCannotAffectAReplacement(boolean readFails) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var snapshot = new SrsConsumerStore.RetentionSnapshot(stores.chains().load(held.chain()).orElseThrow(), List.of());
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            doAnswer(call -> {
                entered.countDown();
                if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("retention read was not released");
                if (readFails) throw new IllegalStateException("old owner read failed");
                return Optional.of(snapshot);
            }).when(stores.consumers()).retentionSnapshot(held.chain());
            try {
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                var reading = (CompletableFuture<?>) org.springframework.test.util.ReflectionTestUtils.getField(ownerOf(f, held), "retentionRead");
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
                verify(stores.consumers(), times(1)).retentionSnapshot(held.chain());
                held.run().stopCapture("flow", false);
                var replacement = ownedShared(f);
                release.countDown();
                reading.get(3, TimeUnit.SECONDS);
                verify(f.runtime, never()).retain(any(), anyString(), any(), any(), same(snapshot));
                assertThat(replacement.run().captureFailure("flow")).isEmpty();
                verify(replacement.tail(), never()).close();
            } finally { release.countDown(); }
        }
    }

    @Test void openingANewSharedEpochDiscardsTheMaintenanceRetentionSnapshot() throws InterruptedException {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var fence = WorkloadClaimFence.from(held.claim());
            var stores = f.sources.srs(BUSINESS, () -> {});
            var currentMember = stores.consumers().attached(held.chain()).consumers().getFirst();
            var peerClaim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "peer"),
                    OWNER, 1, 1, 1);
            var peer = new SrsConsumerMembership(new SrsConsumerContext(new SrsConsumerKey(held.chain(), "peer", "input"), 1),
                    1, false, Set.of("lines"), peerClaim);
            var tables = Set.of("orders", "lines");
            var model = new SrsModelKey(held.chain(), "orders", "cache", 1, 0);
            var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 0), "cut"),
                    Map.of("orders", new SrsTableCheckpoint(model, 0)));
            var old = new SrsChainState(held.chain(), held.preparation().captureId(), "1h", 1, tables, Set.of("orders"),
                    1, checkpoint, Instant.EPOCH, 2, 2);
            var opened = new SrsChainState(held.chain(), held.preparation().captureId(), "1h", 2, tables, tables,
                    1, checkpoint, Instant.EPOCH, 2, 2);
            var chain = new AtomicReference<>(old);
            when(stores.chains().load(held.chain())).thenAnswer(call -> Optional.of(chain.get()));
            when(stores.chains().requestTables(held.chain(), tables, fence)).thenReturn(old);
            when(stores.chains().openEpoch(held.chain(), 1, fence)).thenAnswer(call -> {
                chain.set(opened);
                return OptionalLong.of(2);
            });
            when(stores.chains().publishServingTables(held.chain(), 2, tables, fence)).thenReturn(true);
            var members = List.of(new SrsConsumerStore.RetentionConsumer(currentMember, Map.of("orders", 0L)),
                    new SrsConsumerStore.RetentionConsumer(peer, Map.of()));
            var oldSnapshot = new SrsConsumerStore.RetentionSnapshot(old, members);
            var newSnapshot = new SrsConsumerStore.RetentionSnapshot(opened, members);
            var refreshed = new CountDownLatch(1);
            doAnswer(call -> {
                if (chain.get() == opened) refreshed.countDown();
                return null;
            }).when(f.runtime).retain(eq(BUSINESS), eq(held.chain()), eq(fence), any());
            when(stores.consumers().retentionSnapshot(held.chain()))
                    .thenAnswer(call -> Optional.of(chain.get() == old ? oldSnapshot : newSnapshot));

            assertThat(refreshed.await(5, TimeUnit.SECONDS)).isTrue();
            verify(f.runtime).startTail(eq(BUSINESS), eq(opened), eq(fence), any(), any(), any(), any(), anyBoolean());
            verify(f.runtime, never()).retain(eq(BUSINESS), eq(held.chain()), eq(fence), any(), same(oldSnapshot));
        }
    }

    @Test void unavailableRetentionSnapshotKeepsTheHealthyTailAndRetriesCleanup() throws InterruptedException {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var failures = new AtomicInteger();
            var retained = new CountDownLatch(2);
            doAnswer(call -> {
                if (failures.get() > 0) retained.countDown();
                return null;
            }).when(f.runtime).retain(eq(BUSINESS), eq(held.chain()),
                    eq(WorkloadClaimFence.from(held.claim())), any());
            when(stores.consumers().retentionSnapshot(held.chain())).thenAnswer(call -> {
                failures.incrementAndGet();
                throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "snapshot unavailable"), null);
            });

            assertThat(retained.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(failures).hasValueGreaterThanOrEqualTo(2);
            assertThat(held.run().captureFailure("flow")).isEmpty();
            verify(f.ownership, never()).release(held.claim());
            verify(held.tail(), never()).close();
            verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        }
    }

    @Test void unavailableRetentionSnapshotStillRejectsALostCaptureOwner() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            when(stores.consumers().retentionSnapshot(held.chain())).thenAnswer(call -> {
                when(f.authorization.requireCapture(any(), any())).thenThrow(fenced);
                throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "snapshot unavailable"), null);
            });

            verify(f.ownership, timeout(3000)).release(held.claim());
            assertThat(held.run().captureFailure("flow")).contains(fenced);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = IoError.class,
            names = {"WORKLOAD_CLAIM_FENCED", "CACHE_BUSINESS_FENCED", "DOCUMENT_UNREADABLE"})
    void retentionSnapshotFencesAndDamagedFactsStillEndTheCapture(IoError code) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var stores = f.sources.srs(BUSINESS, () -> {});
            var failure = new TapstateException(code, Map.of(), null);
            when(stores.consumers().retentionSnapshot(held.chain())).thenThrow(failure);

            verify(f.ownership, timeout(3000)).release(held.claim());
            assertThat(held.run().captureFailure("flow")).contains(failure);
        }
    }

    @Test void unavailableRetentionRetriesWithoutEndingTheOriginalCapture() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var temporary = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "controlled conflict"), null);
            doThrow(temporary).doNothing().when(f.runtime).retain(any(), anyString(), any(), any());
            verify(f.runtime, timeout(4000).atLeast(2)).retain(eq(BUSINESS), eq(held.chain()), eq(WorkloadClaimFence.from(held.claim())), any());
            assertThat(held.run().captureFailure("flow")).isEmpty();
            verify(f.ownership, never()).release(held.claim());
            verify(held.tail(), never()).close();
            verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = IoError.class,
            names = {"WORKLOAD_CLAIM_FENCED", "CACHE_BUSINESS_FENCED", "DOCUMENT_UNREADABLE"})
    void retentionFencesAndCorruptStateStillEndTheCapture(IoError code) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var failure = new TapstateException(code, Map.of(), null);
            doThrow(failure).when(f.runtime).retain(any(), anyString(), any(), any());
            verify(f.ownership, timeout(3000)).release(held.claim());
            assertThat(held.run().captureFailure("flow")).contains(failure);
            verify(held.tail()).close();
        }
    }

    @Test void unavailableRetentionCannotHideOwnershipLostDuringTheAttempt() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            doAnswer(call -> {
                when(f.authorization.requireCapture(any(), any())).thenThrow(fenced);
                throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "controlled conflict"), null);
            }).when(f.runtime).retain(any(), anyString(), any(), any());
            verify(f.ownership, timeout(3000)).release(held.claim());
            assertThat(held.run().captureFailure("flow")).contains(fenced);
        }
    }

    private record OwnedShared(PipelineCaptureCoordinator run, WorkloadClaim claim,
            NativeSrsCaptureRunUnit.Tail tail, String chain,CapturePreparation preparation) { }

    private record PendingReport(OwnedShared held,Runnable original,Runnable local,Runnable settled,Throwable failure) { }
    private static PendingReport pendingTailFailure(Fixture f) {
        return pendingTailFailure(f,null);
    }
    private static PendingReport pendingTailFailure(Fixture f,CountDownLatch allowClose) {
        return pendingTailFailure(f, allowClose, false);
    }
    private static PendingReport pendingTailFailure(Fixture f,CountDownLatch allowClose,boolean typedFact) {
    var port=mock(PdkCapturePort.class,RETURNS_SELF);f.portOverride.set(port);
    var runtime=mock(PipelineAlertRuntime.class);var storage=mock(StorageBinding.class);
    when(storage.defaultSourceId()).thenReturn("other");
    var signals=new BuiltinResourceSignals(()->runtime,()->storage,
            new CacheAuthScope("cluster",1,StorageBinding.Mode.OP,"cache",1),()->{},Clock.systemUTC());
    var source=new SourceBindingSnapshot(f.source,io.tapstate.core.model.canonical.CanonicalHash.of(f.source),
            new SourceBindingIdentity("input","e6e8d616-985e-49cc-a0f4-9802897abf95",1));
    var observers=new ConcurrentHashMap<String,SourceOperationObserver>();
    f.coordinator.withSourceOperations(id->Optional.of(source),(identity,domain,guard,local)->{
        var observer=signals.source(identity,domain,guard,local);observers.put(domain,observer);return observer;
    });
    var held=ownedShared(f,true);
    var observer=observers.entrySet().stream().filter(e->e.getKey().endsWith(":stream")).findFirst().orElseThrow().getValue();
    var drive=observer.fork("stream");
    drive.completed("orders",SourceOperationObserver.Capability.STREAM_READ,new java.net.ConnectException("connection failed"));
    var original=org.mockito.ArgumentCaptor.forClass(Runnable.class);
    var local=org.mockito.ArgumentCaptor.forClass(Runnable.class);
    var settled=org.mockito.ArgumentCaptor.forClass(Runnable.class);
    verify(runtime).resourceInput(any(),eq("source.connection-failed"),eq(1L),anyString(),original.capture(),local.capture(),
            argThat(v->v instanceof io.tapstate.core.alerting.AlertInput.Operational op&&!op.succeeded()),settled.capture());
    var ioClosed=new CountDownLatch(1);
    doAnswer(call->{observer.close();drive.close();ioClosed.countDown();if(allowClose!=null)allowClose.await();return null;}).when(held.tail()).close();
    var failure=new TapstateException(ConnectorError.CAPTURE_FAILED,Map.of("connector","fixture","detail","connection failed"),null);
    var health=held.tail().health();
    if (typedFact) health.recording(mock(CaptureListener.class)).onFailure(new io.tapstate.core.common.FailureFact(
            failure, Map.of("code", failure.code().code(), "rawMessage", "redacted original"),
            new io.tapstate.core.common.FailureFact.PublicFailure(failure.code().code(),
                    Map.of("connector", "fixture", "detail", "connection failed"))));
    else health.recording(mock(CaptureListener.class)).onError(failure);
    assertThat(health.failure()).contains(failure);
    try {assertThat(ioClosed.await(3,TimeUnit.SECONDS)).isTrue();}
    catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new AssertionError(interrupted);}
    if(allowClose==null)verify(held.tail()).close();
        return new PendingReport(held,original.getValue(),local.getValue(),settled.getValue(),failure);
    }
    @Test void tailFailureClosesIoButKeepsCapturedReportProofUntilSettlement() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report=pendingTailFailure(f);
            assertThat(report.held().run().captureFailure("flow")).contains(report.failure());
            assertThatThrownBy(()->f.tailGuard.get().run()).isInstanceOf(TapstateException.class);
            assertThatCode(report.original()::run).doesNotThrowAnyException();
            assertThatCode(report.local()::run).doesNotThrowAnyException();
            verify(f.ownership,never()).release(report.held().claim());
            report.held().run().stopCapture("flow",false);
            assertThatCode(report.local()::run).doesNotThrowAnyException();
            report.settled().run();
            verify(f.ownership,timeout(3000)).release(report.held().claim());
            assertThatThrownBy(report.original()::run).isInstanceOf(TapstateException.class);
        }
    }
    @Test void aReportDrainDeadlineCannotBeExtendedByAnotherMaintenancePass() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report=pendingTailFailure(f);assertThatCode(report.local()::run).doesNotThrowAnyException();
            f.reportNanos.addAndGet(Duration.ofSeconds(16).toNanos());
            assertThatThrownBy(report.original()::run).isInstanceOf(TapstateException.class);
            assertThatThrownBy(report.local()::run).isInstanceOf(TapstateException.class);
            verify(f.ownership,timeout(3000)).release(report.held().claim());report.settled().run();
        }
    }
    @Test void independentLeaseLossStillInvalidatesCapturedReportsImmediately() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report=pendingTailFailure(f);var lost=new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);
            when(f.authorization.requireCapture(any(),any())).thenThrow(lost);
            doThrow(lost).when(f.authorization).requireCaptureLocal(any(),any());
            assertThatThrownBy(report.original()::run).isSameAs(lost);assertThatThrownBy(report.local()::run).isSameAs(lost);
            verify(f.ownership,timeout(3000)).release(report.held().claim());report.settled().run();
        }
    }
    @Test void hostCloseDoesNotKeepReportAuthorityAliveForItsDrainWindow() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report=pendingTailFailure(f);f.coordinator.close();
            assertThatThrownBy(report.original()::run).isInstanceOf(TapstateException.class);
            assertThatThrownBy(report.local()::run).isInstanceOf(TapstateException.class);
            verify(f.ownership).release(report.held().claim());report.settled().run();
        }
    }
    @Test void aDrainingCaptureCannotReserveAnotherAttachment() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report=pendingTailFailure(f);report.held().run().stopCapture("flow",false);
            clearInvocations(f.ownership);
            assertThatThrownBy(()->report.held().run().startCapture("flow",f.snapshot(),f.models()))
                    .isInstanceOf(RingNotOpenYet.class);
            verify(f.ownership,never()).acquire(any());
            assertThatCode(report.local()::run).doesNotThrowAnyException();report.settled().run();
            verify(f.ownership,timeout(3000)).release(report.held().claim());
        }
    }
    @Test void pendingReportsKeepTheOriginalClaimNeededAcrossSessionCleanupAndRenewal() {
        try(var f=new Fixture(List.of("input"),8,ReadMode.SNAPSHOT_AND_CDC,Duration.ofMillis(100))) {
            var renewals=new AtomicInteger();
            doAnswer(call->{renewals.incrementAndGet();return Optional.of(call.getArgument(0));}).when(f.ownership).renew(any());
            var report=pendingTailFailure(f);report.held().run().stopCapture("flow",false);int before=renewals.get();
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(()->renewals.get()>=before+2);
            assertThatCode(report.original()::run).doesNotThrowAnyException();
            assertThatCode(report.local()::run).doesNotThrowAnyException();verify(f.ownership,never()).release(report.held().claim());
            report.settled().run();verify(f.ownership,timeout(3000).atLeastOnce()).release(report.held().claim());
        }
    }
    @Test void explicitRetirementDoesNotWaitForAnUnsettledReport() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report=pendingTailFailure(f);report.held().run().stopCapture("flow",false);
            f.coordinator.retireShared(report.held().preparation(),WorkloadClaimFence.from(report.held().claim()));
            assertThatThrownBy(report.original()::run).isInstanceOf(TapstateException.class);
            assertThatThrownBy(report.local()::run).isInstanceOf(TapstateException.class);
            verify(f.ownership).release(report.held().claim());report.settled().run();
        }
    }
    @Test void anExpiredReportDrainCannotReleaseBeforeBlockedPhysicalCleanupExits() {
        var allowClose=new CountDownLatch(1);
        try(var f=new Fixture(List.of("input"),8,ReadMode.SNAPSHOT_AND_CDC,Duration.ofMillis(100))) {
            try {
                var renewals=new AtomicInteger();var released=new AtomicBoolean();
                doAnswer(call->{renewals.incrementAndGet();return Optional.of(call.getArgument(0));}).when(f.ownership).renew(any());
                doAnswer(call->{released.set(true);return null;}).when(f.ownership).release(any());
                var report=pendingTailFailure(f,allowClose);int before=renewals.get();
                report.settled().run();f.reportNanos.addAndGet(Duration.ofSeconds(16).toNanos());
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(()->released.get()||renewals.get()>=before+2);
                assertThat(released).as("the original claim remains held while physical cleanup is unproved").isFalse();
            }finally{allowClose.countDown();}
        }
    }

    private static SrsConsumerStore consumerStore() {
        var consumers = mock(SrsConsumerStore.class);
        when(consumers.attachedWithChain(anyString(), any(SrsChainStore.class))).thenCallRealMethod();
        return consumers;
    }

    @Test void aMaintenanceCloseDoesNotBlockAccessToAnIndependentPipeline() throws Exception {
        var allowClose = new CountDownLatch(1);
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofMillis(100));
                var calls = Executors.newSingleThreadExecutor()) {
            try {
                pendingTailFailure(f, allowClose);
                var other = new PipelineIntentScope("cluster", BUSINESS.bindingVersion(), BUSINESS.cacheIncarnation(), "independent", 1);
                var checked = calls.submit(() -> f.coordinator.hasScope(other));
                assertThat(checked.get(1, TimeUnit.SECONDS)).isFalse();
            } finally { allowClose.countDown(); }
        }
    }

    @Test void aDeferredSecondSourceRetainsTheFirstUntilItsCleanupSucceeds() throws Exception {
        var waiting = new RingNotOpenYet(new CaptureId("right"));
        var cleanup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "first source close unavailable"), null);
        var captured = healthyCaptureRun();
        try (var f = new Fixture(List.of("left", "right"), 2)) {
            doReturn(captured).doThrow(waiting).when(f.runtime).beginSnapshotOnly(any(), anyLong(), any(), any(), any());
            doThrow(cleanup).doNothing().when(f.runtime).stopSnapshot(same(captured));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(waiting);
            assertThat(waiting.getSuppressed()).isEmpty();
            assertThat(run.isCapturing("flow")).isTrue();
            assertThat(run.stopCaptureIfPresent("flow", false)).isTrue();
            assertThat(run.isCapturing("flow")).isFalse();
            verify(f.runtime, times(2)).stopSnapshot(same(captured));
        }
    }

    @Test void failedStartCleanupLeavesTheSharedCaptureRegistryAvailable() throws Exception {
        var closeEntered = new CountDownLatch(1);
        var allowClose = new CountDownLatch(1);
        var refused = new IllegalStateException("original second source refused its opening");
        var captured = healthyCaptureRun();
        try (var f = new Fixture(List.of("left", "right"), 2); var calls = Executors.newFixedThreadPool(2)) {
            doReturn(captured).doThrow(refused).when(f.runtime).beginSnapshotOnly(any(), anyLong(), any(), any(), any());
            doAnswer(call -> {
                closeEntered.countDown();
                assertThat(allowClose.await(5, TimeUnit.SECONDS)).isTrue();
                return null;
            }).when(f.runtime).stopSnapshot(same(captured));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var original = calls.submit(() -> run.startCapture("flow", f.snapshot(), f.models()));
            try {
                assertThat(closeEntered.await(5, TimeUnit.SECONDS)).isTrue();
                var other = new PipelineIntentScope("cluster", BUSINESS.bindingVersion(), BUSINESS.cacheIncarnation(), "independent", 1);
                assertThat(calls.submit(() -> f.coordinator.hasScope(other)).get(1, TimeUnit.SECONDS)).isFalse();
                assertThat(original).isNotDone();
            } finally { allowClose.countDown(); }
            assertThatThrownBy(() -> original.get(5, TimeUnit.SECONDS)).hasCause(refused);
            assertThat(run.isCapturing("flow")).isFalse();
        }
    }

    @Test void aRetryCannotReportAnOriginalSessionWhileFailedStartCleanupIsStillRunning() throws Exception {
        var closeEntered = new CountDownLatch(1);
        var allowClose = new CountDownLatch(1);
        var refused = new IllegalStateException("original second source refused its opening");
        var captured = healthyCaptureRun();
        try (var f = new Fixture(List.of("left", "right"), 2);
                var calls = Executors.newFixedThreadPool(2)) {
            doReturn(captured).doThrow(refused).when(f.runtime).beginSnapshotOnly(any(), anyLong(), any(), any(), any());
            doAnswer(call -> {
                closeEntered.countDown();
                assertThat(allowClose.await(10, TimeUnit.SECONDS)).isTrue();
                return null;
            }).when(f.runtime).stopSnapshot(same(captured));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var artifacts = f.snapshot();
            var models = f.models();
            var original = calls.submit(() -> run.startCapture("flow", artifacts, models));
            try {
                assertThat(closeEntered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(run.isCapturing("flow")).as("the original session is still registered for cleanup").isTrue();
                var retry = calls.submit(() -> run.startCapture("flow", artifacts, models));
                assertThatThrownBy(() -> retry.get(1, TimeUnit.SECONDS))
                        .as("the same-fence start cannot report an already ended session as ready")
                        .hasCauseInstanceOf(TapstateException.class);
            } finally { allowClose.countDown(); }
            assertThatThrownBy(() -> original.get(5, TimeUnit.SECONDS)).hasCause(refused);
            assertThat(run.isCapturing("flow")).isFalse();
        }
    }

    @Test void baselineMismatchCleanupLeavesTheSharedCaptureRegistryAvailable() throws Exception {
        var closeEntered = new CountDownLatch(1);
        var allowClose = new CountDownLatch(1);
        var nativeStores = new SrsStores(mock(SrsChainStore.class, RETURNS_SELF),
                mock(SrsModelStore.class, RETURNS_SELF), mock(SrsLogStore.class),
                mock(SrsConsumerStore.class, RETURNS_SELF));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", nativeStores);
                var calls = Executors.newFixedThreadPool(2)) {
            OwnedShared held = ownedShared(f, false, ignored -> {}, () -> {}, true);
            var constructor = SrsBaselineModelMismatch.class.getDeclaredConstructor(String.class, String.class);
            constructor.setAccessible(true);
            var mismatch = constructor.newInstance(held.chain(), "orders");
            class MismatchedPort implements CapturePort, AutoCloseable {
                @Override public Subscription cdc(CaptureConfig config, CaptureStart start, CaptureListener listener) {
                    throw mismatch;
                }
                @Override public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError("unexpected snapshot"); }
                @Override public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError("unexpected discovery"); }
                @Override public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError("unexpected probe"); }
                @Override public void close() {
                    closeEntered.countDown();
                    try { assertThat(allowClose.await(10, TimeUnit.SECONDS)).isTrue(); }
                    catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new AssertionError(interrupted); }
                }
            }
            f.portOverride.set(new MismatchedPort());
            var starting = calls.submit(() -> held.run().startCapture("flow", f.snapshot(), f.models()));
            try {
                assertThat(closeEntered.await(5, TimeUnit.SECONDS)).isTrue();
                var other = new PipelineIntentScope("cluster", BUSINESS.bindingVersion(), BUSINESS.cacheIncarnation(), "independent", 1);
                var checked = calls.submit(() -> f.coordinator.hasScope(other));
                assertThat(checked.get(1, TimeUnit.SECONDS)).isFalse();
            } finally { allowClose.countDown(); }
            assertThatThrownBy(() -> starting.get(5, TimeUnit.SECONDS)).hasCause(mismatch);
        }
    }

    @Test void maintenanceRetriesOriginalRetirementAfterBothReleaseAttemptsFail() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var report = pendingTailFailure(f);
            WorkloadClaim original = report.held().claim();
            report.held().run().stopCapture("flow", false);
            var attempted = new CountDownLatch(2);
            var released = new CountDownLatch(1);
            var calls = new AtomicInteger();
            var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "temporary release failure"), null);
            doAnswer(call -> {
                if (calls.incrementAndGet() <= 2) {
                    attempted.countDown();
                    throw unavailable;
                }
                released.countDown();
                return null;
            }).when(f.ownership).release(original);
            report.settled().run();
            assertThat(attempted.await(5, TimeUnit.SECONDS)).as("both initial release attempts failed").isTrue();
            assertThat(released.await(3, TimeUnit.SECONDS))
                    .as("subsequent maintenance retries the retained original owner after storage recovers")
                    .isTrue();
            verify(f.ownership, times(3)).release(original);
        }
    }

    @Test void shutdownWaitsForExplicitRetirementStartedAfterItsOwnerSnapshot() throws Exception {
        var ownerWorkerEntered = new CountDownLatch(1);
        var releaseOwnerWorker = new CountDownLatch(1);
        var endingTenure = new CountDownLatch(1);
        var releaseTenure = new CountDownLatch(1);
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var calls = Executors.newFixedThreadPool(2)) {
            var report = pendingTailFailure(f);
            var held = report.held();
            held.run().stopCapture("flow", false);
            WorkloadClaimFence fence = WorkloadClaimFence.from(held.claim());
            doAnswer(call -> {
                endingTenure.countDown();
                assertThat(releaseTenure.await(10, TimeUnit.SECONDS)).isTrue();
                return null;
            }).when(f.ownership).endTenure(fence);
            var field = ScopedPipelineCaptureCoordinator.class.getDeclaredField("ownerOperations");
            field.setAccessible(true);
            var worker = (ExecutorService) field.get(f.coordinator);
            worker.submit(() -> {
                ownerWorkerEntered.countDown();
                return releaseOwnerWorker.await(10, TimeUnit.SECONDS);
            });
            assertThat(ownerWorkerEntered.await(5, TimeUnit.SECONDS)).isTrue();
            var shutdown = calls.submit(f.coordinator::close);
            try {
                org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3)).until(worker::isShutdown);
                var retirement = calls.submit(() -> f.coordinator.retireShared(held.preparation(), fence));
                assertThat(endingTenure.await(5, TimeUnit.SECONDS)).isTrue();
                releaseOwnerWorker.countDown();
                assertThatThrownBy(() -> shutdown.get(1, TimeUnit.SECONDS))
                        .as("the original explicit retirement must finish before host close returns")
                        .isInstanceOf(TimeoutException.class);
                releaseTenure.countDown();
                retirement.get(5, TimeUnit.SECONDS);
                shutdown.get(5, TimeUnit.SECONDS);
                verify(f.ownership).release(held.claim());
                verify(f.ownership).endTenure(fence);
            } finally {
                releaseOwnerWorker.countDown();
                releaseTenure.countDown();
                report.settled().run();
            }
        }
    }

    @Test void anExpiredLocalProofFallsBackWhileFullAuthorityStillStands() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            assertThat(f.coordinator.observationSelection(ORIGINAL)).isPresent();
            var pass = mock(PipelineConvergencePass.class);
            when(pass.scope()).thenReturn(SCOPE);
            when(pass.claim()).thenReturn(PIPELINE);
            var state = mock(StateStore.class);
            var observations = mock(ObservationStore.class);
            when(pass.state()).thenReturn(state);
            when(pass.observationSample()).thenReturn(observations);
            var result = mock(io.tapstate.runtime.scheduler.ConvergeResult.class);
            when(result.checkpoint()).thenReturn(Optional.of(CheckpointDoc.initial("flow", "RUNNING", Instant.now())));
            var observation = mock(Observation.class);
            when(observation.state()).thenReturn(PipelineState.RUNNING);
            var publisher = mock(io.tapstate.runtime.scheduler.ObservationPublisher.class);
            when(publisher.publishScopedReading(SCOPE, state, observations, null, false)).thenAnswer(call -> {
                f.authorization.require(ORIGINAL);
                return Optional.of(new io.tapstate.runtime.scheduler.ObservationPublisher.Publication(observation, true));
            });
            var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
            var sampling = new NativeObservationSampling(
                    mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class), cache, f.coordinator,
                    id -> Optional.of(ORIGINAL), id -> null, "views", Clock.systemUTC());
            var config = new PipelineIntentStore.ActuationReading(null, OptionalLong.of(1));
            assertThat(sampling.publish(publisher, pass, result, config, null))
                    .map(io.tapstate.runtime.scheduler.ObservationPublisher.Publication::observation).contains(observation);
            when(f.authorization.requireLocal(ORIGINAL)).thenThrow(new TapstateException(
                    io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", "flow"), null));
            assertThat(f.authorization.require(ORIGINAL)).isEqualTo(PIPELINE);
            clearInvocations(f.authorization);
            assertThat(sampling.publish(publisher, pass, result, config, null))
                    .map(io.tapstate.runtime.scheduler.ObservationPublisher.Publication::observation).contains(observation);
            verify(f.authorization).requireLocal(ORIGINAL);
            verify(publisher, times(2)).publishScopedReading(SCOPE, state, observations, null, false);
            verifyNoInteractions(cache);
            assertThat(f.coordinator.observationSelection(ORIGINAL)).isEmpty();
            var fenced = new TapstateException(io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED,
                    Map.of("pipeline", "flow"), null);
            when(f.authorization.require(ORIGINAL)).thenThrow(fenced);
            assertThatThrownBy(() -> sampling.publish(publisher, pass, result, config, null)).isSameAs(fenced);
            assertThatThrownBy(() -> run.snapshotProgress("flow")).isSameAs(fenced);
        }
    }
    @ParameterizedTest
    @ValueSource(strings = {"surviving-owner", "fenced", "missing-checkpoint", "cancelled", "source-failed",
            "restarted", "completed", "unrelated-failure", "uncoded-failure", "source-and-job-failed", "owner-stop", "running", "restart-running", "restart-cancelled"})
    void onlyTheCurrentAuthorizedLogJobCanReopenAfterATopologyChange(String scenario) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            var owner = ownerOf(f, held);
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(owner, "physical");
            var log = mock(SrsLogJob.class);
            var job = mock(com.hazelcast.jet.Job.class);
            var completion = new CompletableFuture<Void>();
            when(log.job()).thenReturn(job);
            when(job.getFuture()).thenReturn(completion);
            org.springframework.test.util.ReflectionTestUtils.setField(physical, "logJob", log);
            var fence = WorkloadClaimFence.from(held.claim());
            var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            var sourceFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
            if (scenario.equals("fenced")) when(f.authorization.requireCapture(BUSINESS, fence)).thenThrow(fenced);
            var jobFailure = new IllegalStateException("private driver detail");
            if (scenario.equals("source-failed") || scenario.equals("source-and-job-failed"))
                held.tail().health().fail(sourceFailure);
            var resume = scenario.equals("surviving-owner") || scenario.equals("restarted") || scenario.equals("restart-running")
                    ? expectSharedReopen(f, held, "saved-cut") : null;
            when(log.restarted()).thenReturn(scenario.startsWith("restart"));
            if (scenario.equals("owner-stop")) {
                doAnswer(call -> {
                    completion.cancel(false);
                    Optional<?> observed = org.springframework.test.util.ReflectionTestUtils.invokeMethod(physical, "failureFact");
                    assertThat(observed).isEmpty();
                    return null;
                }).when(log).stop();
                f.coordinator.close();
                verify(log).stop();
                verify(held.tail()).close();
                return;
            }
            var listener = held.tail().health().recording(mock(CaptureListener.class));
            listener.onBatch(List.of(), Optional.of(new SourcePosition("saved-cut")));
            if (scenario.equals("running")) {
                assertThat(held.run().recoverySourcesAccepted("flow")).isTrue();
                assertThat(held.run().captureFailure("flow")).isEmpty();
                return;
            }
            switch (scenario) {
                case "cancelled", "restart-cancelled" -> completion.cancel(false);
                case "restart-running" -> { }
                case "completed", "restarted" -> completion.complete(null);
                case "unrelated-failure" -> completion.completeExceptionally(sourceFailure);
                case "uncoded-failure", "source-and-job-failed" -> completion.completeExceptionally(jobFailure);
                default -> completion.completeExceptionally(new com.hazelcast.jet.core.TopologyChangedException());
            }

            assertThat(held.run().recoverySourcesAccepted("flow")).isFalse();
            if (scenario.equals("completed")) {
                var observed = held.run().captureFailureFact("flow").orElseThrow();
                assertThat(held.run().captureFailureFact("flow")).get().isSameAs(observed);
            }
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitOwnerOperations(f);
            var failure = held.run().captureFailure("flow");
            if (resume != null) {
                assertThat(failure).isEmpty();
                assertThat(resume.get()).isEqualTo(CaptureStart.resume(new SourcePosition("saved-cut")));
                verify(log).stop();
                verify(held.tail()).close();
                verify(f.ownership, never()).release(held.claim());
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
                awaitOwnerOperations(f);
                verify(f.runtime, times(2)).startTail(eq(BUSINESS), any(), eq(fence), any(), any(), any(), any(), anyBoolean());
            } else {
                verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
                switch (scenario) {
                    case "fenced" -> assertThat(failure).contains(fenced);
                    case "source-failed", "source-and-job-failed", "unrelated-failure" -> {
                        assertThat(failure).contains(sourceFailure);
                        verify(log).stop();
                        verify(held.tail()).close();
                    }
                    case "cancelled", "completed", "uncoded-failure", "restart-cancelled" ->
                            assertUnexpectedLogTermination(scenario, completion, jobFailure, held, log, failure);
                    case "missing-checkpoint" -> assertThat(failure).hasValueSatisfying(error ->
                            assertThat(error).isInstanceOfSatisfying(TapstateException.class, coded ->
                                    assertThat(coded.code()).isEqualTo(IoError.SHARED_CDC_START_CHECKPOINT_UNPROVEN)));
                    default -> assertThat(failure).isEmpty();
                }
            }
        }
    }

    private static void assertUnexpectedLogTermination(String scenario, CompletableFuture<Void> completion,
            Throwable jobFailure, OwnedShared held, SrsLogJob log, Optional<Throwable> failure) {
        assertThat(failure).isPresent();
        if (scenario.endsWith("cancelled"))
            assertThat(failure.orElseThrow()).isInstanceOf(CancellationException.class);
        if (scenario.equals("uncoded-failure"))
            assertThat(failure).contains(jobFailure);
        var fact = held.run().captureFailureFact("flow").orElseThrow();
        var publicFailure = PipelineFailures.of("flow", fact.cause(), fact.diagnostic(), fact.publicFailure());
        assertThat(publicFailure.code()).isEqualTo(io.tapstate.runtime.engine.EngineError.JOB_FAILED.code());
        String description = scenario.equals("completed") ? "Jet log job ended unexpectedly"
                : "Jet log job " + completion.state().name();
        assertThat(publicFailure.params()).containsEntry("cause", description);
        assertThat(publicFailure.params().toString()).doesNotContain("private driver detail");
        assertThat(held.run().recoverySourcesAccepted("flow")).isFalse();
        verify(log).stop();
        verify(held.tail()).close();
    }

    @Test void aRestartedFirstLogOpeningCannotCompletePipelineStartup() throws Exception {
        var member = localLogMember();
        var opened = new CountDownLatch(1);
        var completed = new AtomicBoolean();
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var jet = member.getJet();
            var returningAfterRestart = (com.hazelcast.jet.JetService) java.lang.reflect.Proxy.newProxyInstance(
                    jet.getClass().getClassLoader(), new Class<?>[]{com.hazelcast.jet.JetService.class}, (proxy, method, args) -> {
                        var result = invokeLogMember(jet, method, args);
                        if ("newJobIfAbsent".equals(method.getName())) {
                            var job = (com.hazelcast.jet.Job) result;
                            assertThat(opened.await(10, TimeUnit.SECONDS)).isTrue();
                            job.restart();
                            job.getFuture().get(15, TimeUnit.SECONDS);
                            completed.set(true);
                        }
                        return result;
                    });
            var proxy = (HazelcastInstance) java.lang.reflect.Proxy.newProxyInstance(member.getClass().getClassLoader(),
                    new Class<?>[]{HazelcastInstance.class}, (ignored, method, args) ->
                            "getJet".equals(method.getName()) ? returningAfterRestart : invokeLogMember(member, method, args));
            f.coordinator.withLogJobs(proxy);
            var held = ownedShared(f, true, run -> {
                var snapshot = f.snapshot();
                var models = f.models();
                assertThatThrownBy(() -> run.startCapture("flow", snapshot, models))
                        .isInstanceOf(RingNotOpenYet.class);
                assertThat(run.isCapturing("flow")).isFalse();
            }, opened::countDown);
            assertThat(completed).isTrue();
            awaitOwnerOperations(f);
            verify(held.tail(), atLeastOnce()).close();
            verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        } finally {
            member.shutdown();
        }
    }

    private static Object invokeLogMember(Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (java.lang.reflect.InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    private static HazelcastInstance localLogMember() {
        var config = new com.hazelcast.config.Config().setClusterName("shared-log-terminal-" + UUID.randomUUID());
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.operation.thread.count", "2");
        config.setProperty("hazelcast.operation.generic.thread.count", "2");
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        return com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
    }

    @Test void cancellingTheLiveJetLogJobReportsTheFailureAndRejectsItsPosition() throws Exception {
        var member = localLogMember();
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            f.coordinator.withLogJobs(member);
            var held = ownedShared(f);
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(ownerOf(f, held), "physical");
            var log = (SrsLogJob) org.springframework.test.util.ReflectionTestUtils.getField(physical, "logJob");
            var job = log.job();
            // Each Jet proxy observes job completion on its own future. Wait on the owner's proxy.
            var cancelling = member.getJet().getJob(job.getId());
            assertThat(cancelling).isNotNull();
            assertThat(job).isNotNull();
            var listener = held.tail().health().recording(mock(CaptureListener.class));
            listener.onBatch(List.of(), Optional.of(new SourcePosition("saved-cut")));
            assertThat(held.run().recoverySourcesAccepted("flow")).isTrue();
            assertThat(held.run().captureFailure("flow")).isEmpty();

            cancelling.cancel();
            var cause = job.getFuture().handle((ignored, failure) -> failure).get(15, TimeUnit.SECONDS);
            assertThat(cause).isNotNull();
            assertThat(held.run().captureFailure("flow")).contains(cause);
            assertThat(held.run().recoverySourcesAccepted("flow")).isFalse();
            verify(held.tail(), atLeastOnce()).close();
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitOwnerOperations(f);
            verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
            assertThat(held.run().captureFailure("flow")).contains(cause);
        } finally {
            member.shutdown();
        }
    }

    @ParameterizedTest @ValueSource(strings = {"job-failed", "source-failed", "job-fails-during-check", "retired-job"})
    void artifactHandoffReportsTheTerminalFailureBeforeWaitingForAReplacement(String outcome) throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(ownerOf(f, held), "physical");
            var log = mock(SrsLogJob.class);
            var job = mock(com.hazelcast.jet.Job.class);
            var jobFailure = new IllegalStateException("private driver detail");
            var sourceFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
            boolean sourceFailed = outcome.equals("source-failed");
            if (sourceFailed) held.tail().health().fail(sourceFailure);
            when(log.job()).thenReturn(job);
            if (outcome.equals("job-fails-during-check")) {
                var completion = new CompletableFuture<Void>();
                var reads = new AtomicInteger();
                when(job.getFuture()).thenAnswer(call -> {
                    if (reads.incrementAndGet() == 2) completion.completeExceptionally(jobFailure);
                    return completion;
                });
            } else {
                when(job.getFuture()).thenReturn(CompletableFuture.failedFuture(jobFailure));
            }
            org.springframework.test.util.ReflectionTestUtils.setField(physical, "logJob", log);
            var sessions = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "sessions");
            var session = sessions.get(ORIGINAL);
            var sources = (Map<?, ?>) org.springframework.test.util.ReflectionTestUtils.getField(session, "sources");
            var source = sources.get("input");
            var prepared = f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain()).orElseThrow();
            assertThat(prepared.checkpoint()).isNull();
            var expected = sourceFailed ? sourceFailure : jobFailure;
            if (outcome.equals("retired-job")) {
                assertThat(held.run().captureFailure("flow")).contains(expected);
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(physical, "closeIo");
            }
            assertThatThrownBy(() -> org.springframework.test.util.ReflectionTestUtils
                    .invokeMethod(f.coordinator, "finishArtifactHandoff", session, source, prepared)).isSameAs(expected);
            var fact = held.run().openingFailureFact("flow", expected);
            assertThat(fact.cause()).isSameAs(expected);
            if (!sourceFailed) {
                var publicFailure = PipelineFailures.of("flow", fact.cause(), fact.diagnostic(), fact.publicFailure());
                assertThat(publicFailure.params()).containsEntry("cause", "Jet log job FAILED");
            }
        }
    }

    @Test void aFailedLogJobKeepsItsSourceDiagnosticWhenClosingTheTailAlsoFails() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(ownerOf(f, held), "physical");
            var log = mock(SrsLogJob.class);
            var job = mock(com.hazelcast.jet.Job.class);
            var primary = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
            var cleanup = new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
            primary.addSuppressed(cleanup);
            when(log.job()).thenReturn(job);
            when(job.getFuture()).thenReturn(CompletableFuture.failedFuture(primary));
            org.springframework.test.util.ReflectionTestUtils.setField(physical, "logJob", log);
            doThrow(cleanup).doNothing().when(held.tail()).close();

            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitOwnerOperations(f);
            assertThat(held.run().captureFailure("flow")).contains(primary);
            var observed = f.coordinator.logFailure("input", held.preparation().captureId());
            assertThat(observed).isNotNull();
            assertThat(observed.stopped()).isTrue();
            assertThat(observed.failure().code()).isEqualTo(IoError.STORE_UNAVAILABLE.code());
            assertThat(primary.getSuppressed()).containsExactly(cleanup);
            verify(log).stop();
            verify(f.runtime, times(1)).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        }
    }

    @Test void expectedHandoffFencingDoesNotBecomeASuppressedCleanupFailure() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var maintenance = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            maintenance.shutdownNow();
            assertThat(maintenance.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            var owner = ownerOf(f, held);
            var primary = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
            var fenced = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            var fact = new io.tapstate.core.common.FailureFact(primary);
            org.springframework.test.util.ReflectionTestUtils.setField(owner, "handingOff", true);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "retireAfterMaintenanceFailure",
                    owner, fenced, fact, null);
            assertThat(primary.getSuppressed()).isEmpty();
            verify(held.tail(), never()).close();
        }
    }

    private static AtomicReference<CaptureStart> expectSharedReopen(Fixture f, OwnedShared held, String persistedToken) {
        var checkpoint = new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1, 7), persistedToken),
                Map.of("orders", new SrsTableCheckpoint(new SrsModelKey(held.chain(), "orders", "cache", 1, 0), 0)));
        String capture = held.preparation().captureId();
        var old = new SrsChainState(held.chain(), capture, "1h", 1, Set.of("orders"), Set.of("orders"),
                1, checkpoint, Instant.EPOCH, 1, 1);
        var next = new SrsChainState(held.chain(), capture, "1h", 2, Set.of("orders"), Set.of("orders"),
                1, checkpoint, Instant.EPOCH, 1, 1);
        var stored = new AtomicReference<>(old);
        var chains = f.sources.srs(BUSINESS, () -> {}).chains();
        var fence = WorkloadClaimFence.from(held.claim());
        when(chains.load(held.chain())).thenAnswer(call -> Optional.of(stored.get()));
        when(chains.requestTables(held.chain(), Set.of("orders"), fence)).thenAnswer(call -> stored.get());
        when(chains.openEpoch(held.chain(), 1, fence)).thenAnswer(call -> {
            stored.set(next);
            return OptionalLong.of(2);
        });
        when(chains.publishServingTables(held.chain(), 2, Set.of("orders"), fence)).thenReturn(true);
        var replacement = mock(NativeSrsCaptureRunUnit.Tail.class);
        when(replacement.health()).thenReturn(new CaptureHealth());
        var resume = new AtomicReference<CaptureStart>();
        doAnswer(call -> {
            resume.set(call.getArgument(4));
            return replacement;
        }).when(f.runtime).startTail(eq(BUSINESS), eq(next), eq(fence), any(), any(), any(), any(), anyBoolean());
        return resume;
    }

    @Test void retryReopensFromThePersistedCutWhenThePendingCutCannotBeFlushed() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            f.coordinator.withReadRetries(operation -> new io.tapstate.core.common.RetryPolicy(
                    true, Duration.ofMillis(1), Duration.ofSeconds(30)));
            var port = mock(PdkCapturePort.class, RETURNS_SELF);
            var interrupted = new AtomicReference<java.util.function.Consumer<io.tapstate.core.common.FailureFact>>();
            doAnswer(call -> { interrupted.set(call.getArgument(0)); return port; })
                    .when(port).withStreamRecovery(any(), any(), any());
            f.portOverride.set(port);
            var held = ownedShared(f, true);
            var persistedToken = "proved-durable-cut";
            var resume = expectSharedReopen(f, held, persistedToken);
            var blockedFlush = new TapstateException(IoError.SRS_MODEL_UNAVAILABLE,
                    Map.of("chain", held.chain(), "table", "orders", "version", "0"), null);
            doThrow(blockedFlush).when(held.tail()).finishCheckpointing();

            interrupted.get().accept(new io.tapstate.core.common.FailureFact(new java.io.IOException("source link failed")));
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).until(() ->
                    resume.get() != null || held.run().captureFailure("flow").isPresent());
            assertThat(held.run().captureFailure("flow")).isEmpty();
            assertThat(resume.get()).isEqualTo(CaptureStart.resume(new SourcePosition(persistedToken)));
            verify(held.tail()).finishCheckpointing();
            verify(held.tail()).close();
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void allSelectedWindowsAreCheckedBeforeTheFirstSharedReservation(boolean invalidFirst) {
        try (var f = new Fixture(List.of("left", "right"), 8, ReadMode.CDC_ONLY)) {
            var latest = SourceRef.of("left", true, Map.of(), null, "latest");
            var past = SourceRef.spec("right", true);
            String requested = Instant.EPOCH.toString();
            f.memory.artifacts().save(new PipelineResource("flow", null,
                    invalidFirst ? List.of(past, latest) : List.of(latest, past), null, null, null,
                    new Settings(null, null, null, null, ReadMode.CDC_ONLY, requested), null));
            when(f.configuration.isNewSharedCapture(any(), anyString())).thenReturn(true);
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models()))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW);
                        assertThat(failure.args()).containsEntry("requested", requested).containsEntry("retention", "unset");
                    });
            verify(f.configuration).isNewSharedCapture(argThat(request -> request.sourceId().equals("right")),
                    eq(SourceCaptureIdentity.sharedCapture(SHARED_CHAIN)));
            verify(f.configuration, never()).issueFirstCreate(any());
            verify(f.configuration, never()).issueForStartup(any(), anyString());
            verifyNoInteractions(f.cache);
            assertThat(f.opened).hasValue(0);
        }
    }

    @Test void pastTimeRecognizesTheRetainedVersionedReaderBeforeCheckingTheFreshWindow() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var pipeline = new PipelineResource("flow", null, List.of(SourceRef.spec("input", true)),
                    null, null, null, new Settings(null, null, null, null, ReadMode.CDC_ONLY, Instant.EPOCH.toString()), null);
            f.memory.artifacts().save(pipeline);
            var source = new SourceBindingSnapshot(f.source, io.tapstate.core.model.canonical.CanonicalHash.of(f.source),
                    new SourceBindingIdentity("input", UUID.randomUUID().toString(), 1));
            f.coordinator.withSharedStartupSourceIdentities(id -> Optional.of(source));
            var origin = ConnectorNoteOrigin.capturePipeline(f.source.connector(), f.connectors.resolve(f.source.connector()),
                    f.source.config(), Map.of());
            String chain = SourceCaptureIdentity.versionedSharedChain(PipelineSourceConfig.chain(pipeline, f.source),
                    origin.artifactHash(), PipelineConnectorExecutions.discriminator(SCOPE, 1));
            var sink = new ConnectorRunBindings.Binding("output", PipelineNode.Purpose.SYNC, f.source.connector(), "1.0",
                    origin.artifactHash(), new RequiredNoteScope(RequiredNoteOwner.forNode(1, new PipelineNode("flow", "output"),
                            PipelineNode.Purpose.SYNC, SCOPE.stateGeneration()), 1), null, null);
            var executions = mock(PipelineConnectorExecutions.class);
            when(executions.selection(eq(SCOPE), any()))
                    .thenReturn(new PipelineConnectorExecutions.Selection(2, List.of(sink), List.of()));
            f.coordinator.withConnectorExecutions(executions);
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            when(f.notes.originIfPresent(token)).thenReturn(Optional.of(origin));
            var prepared = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain,
                    SourceCaptureIdentity.sharedCapture(chain), SourceCaptureIdentity.physical(f.source.connector(), f.source.config()),
                    UUID.randomUUID().toString());
            when(f.configuration.read(BUSINESS, prepared.captureId())).thenReturn(Optional.of(prepared));
            var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
            var member = new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE, source.identity());
            var readers = f.sources.srs(BUSINESS, () -> {}).consumers();
            when(readers.forPipeline(SCOPE)).thenReturn(List.of(member));
            when(readers.findMembership(context.key())).thenReturn(Optional.of(member));
            when(f.configuration.isNewSharedCapture(any(), anyString())).thenReturn(true);
            var lookup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "retained preparation"), null);
            when(f.cache.load(prepared)).thenThrow(lookup);
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(lookup);
            verify(f.configuration, never()).isNewSharedCapture(any(), anyString());
        }
    }

    @Test void pastTimeChecksTheCurrentVersionedCaptureBeforeReservingIt() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var pipeline = new PipelineResource("flow", null, List.of(SourceRef.spec("input", true)),
                    null, null, null, new Settings(null, null, null, null, ReadMode.CDC_ONLY, Instant.EPOCH.toString()), null);
            f.memory.artifacts().save(pipeline);
            var base = PipelineSourceConfig.chain(pipeline, f.source);
            var binding = versionedBinding(f, base, base);
            var artifact = new CapturePreparationRequest.SharedArtifact(binding.sha256(), null);
            when(f.configuration.isNewSharedCapture(argThat(request -> artifact.equals(request.sharedArtifact())),
                    eq(binding.captureId()))).thenReturn(true);

            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models()))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(CaptureError.START_FROM_OUTSIDE_WINDOW));
            verify(f.configuration, never()).issueFirstCreate(any());
            verify(f.configuration, never()).issueForStartup(any(), anyString());
            verifyNoInteractions(f.cache);
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void pastTimeLeavesLegacyAndHandoffBindingsToTheOriginalLookup(boolean handoff) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            f.memory.artifacts().save(new PipelineResource("flow", null, List.of(SourceRef.spec("input", true)),
                    null, null, null, new Settings(null, null, null, null, ReadMode.CDC_ONLY, Instant.EPOCH.toString()), null));
            var previous = versionedBinding(f, BOUNDED_CHAIN, null);
            var current = handoff ? versionedBinding(f, SHARED_CHAIN, SHARED_CHAIN) : previous;
            var executions = mock(PipelineConnectorExecutions.class);
            when(executions.selection(eq(SCOPE), any())).thenReturn(new PipelineConnectorExecutions.Selection(
                    2, List.of(current), handoff ? List.of(previous) : List.of()));
            f.coordinator.withConnectorExecutions(executions);
            var lookup = new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            when(f.configuration.read(BUSINESS, current.captureId())).thenThrow(lookup);
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(lookup);
            verify(f.configuration, never()).isNewSharedCapture(any(), anyString());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aCurrentVersionedBindingDoesNotProbeLegacyNotesBeforeOpening(boolean reserved) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            String base = SourceCaptureResolution.forPipeline(pipeline, f.source, null).orElseThrow()
                    .forNativeScope(pipeline, f.source).chainId().value();
            var binding = versionedBinding(f, base, base);
            var missing = new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            when(f.notes.originIfPresent(binding.notes())).thenThrow(missing);
            var expected = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "preparation reached"), null);
            if (reserved) {
                var prepared = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, binding.chainId(),
                        binding.captureId(), SourceCaptureIdentity.physical(f.source.connector(), f.source.config()), UUID.randomUUID().toString());
                when(f.configuration.read(BUSINESS, binding.captureId())).thenReturn(Optional.of(prepared));
                when(f.cache.load(prepared)).thenThrow(expected);
            } else {
                when(f.configuration.issueFirstCreate(any())).thenThrow(expected);
            }

            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(expected);
            verify(f.notes, never()).originIfPresent(binding.notes());
            if (reserved) verify(f.configuration, never()).issueFirstCreate(any());
            else verify(f.configuration).issueFirstCreate(any());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aLegacyVersionedBindingStillRefusesUnavailableNotes(boolean hasLegacyBase) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var binding = versionedBinding(f, BOUNDED_CHAIN, hasLegacyBase ? BOUNDED_CHAIN : null);
            var missing = new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, Map.of(), null);
            when(f.notes.originIfPresent(binding.notes())).thenThrow(missing);

            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(missing);
            verify(f.configuration, never()).issueFirstCreate(any());
        }
    }

    private static ConnectorRunBindings.Binding versionedBinding(Fixture fixture, String chainBase, String recordedBase) {
        String hash = "a".repeat(64);
        String chain = SourceCaptureIdentity.versionedSharedChain(chainBase, hash, null);
        var binding = new ConnectorRunBindings.Binding(fixture.source.id(), PipelineNode.Purpose.CAPTURE,
                fixture.source.connector(), "1.0", hash,
                new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1),
                SourceCaptureIdentity.sharedCapture(chain), chain, recordedBase);
        var executions = mock(PipelineConnectorExecutions.class);
        when(executions.selection(eq(SCOPE), any()))
                .thenReturn(new PipelineConnectorExecutions.Selection(1, List.of(binding), List.of()));
        fixture.coordinator.withConnectorExecutions(executions);
        return binding;
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void legacySharedStartResumesTheExistingMembershipAfterAClaimChanges(boolean claimChanged) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var prior = claimChanged
                    ? new WorkloadClaimFence(PIPELINE.key(), PIPELINE.owner(), PIPELINE.claimGeneration() - 1,
                            PIPELINE.executionGeneration(), PIPELINE.topologyRevision())
                    : PIPELINE;
            var held = ownedShared(f, false, run -> run.startCapture("flow", f.snapshot(), f.models()),
                    () -> {}, false, prior);
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            var context = new SrsConsumerContext(new SrsConsumerKey(held.chain(), "flow", "input"), 7);
            verify(f.configuration, never()).issueFirstCreate(any());
            verify(consumers).findMembership(context.key());
            verify(consumers, times(claimChanged ? 1 : 0)).attach(context, 1, Set.of("orders"), PIPELINE, null);
            verify(consumers, never()).attach(eq(context), eq(0L), anySet(), any(), nullable(SourceBindingIdentity.class));
            assertThat(held.run().captureBindings().logged().get("input").run().context()).isEqualTo(context);
        }
    }

    @Test void aPublishedAuthoredReplacementCanKeepOnlyTheRemainingTable() {
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", stores, true)) {
            var flow = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var base = PipelineSourceConfig.authoredChain(flow.sourceReference("input"), f.source);
            var previous = new WorkloadClaimFence(PIPELINE.key(), PIPELINE.owner(), PIPELINE.claimGeneration() - 1,
                    PIPELINE.executionGeneration(), PIPELINE.topologyRevision());
            var held = ownedShared(f, false, run -> run.startCapture("flow", f.snapshot(), f.models()),
                    () -> {}, false, previous, null, base, true);
            var logged = held.run().captureBindings().logged().get("input");
            assertThat(logged.run().miningChainId()).isEqualTo(held.chain()).startsWith("srs-recovery-");
            assertThat(logged.recoveryAfter()).containsExactly(entry("orders", 9L));
            verify(f.configuration, never()).issueFirstCreate(any());
        }
    }

    @Test void aLegacyVersionedBindingStillResumesItsExistingMembership() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var binding = versionedBinding(f, BOUNDED_CHAIN, null);
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var origin = ConnectorNoteOrigin.capture(f.source.connector(), binding.sha256(),
                    PipelineSourceConfig.settings(pipeline, f.source));
            when(f.notes.originIfPresent(binding.notes())).thenReturn(Optional.of(origin));
            var held = ownedShared(f, false, run -> run.startCapture("flow", f.snapshot(), f.models()),
                    () -> {}, false, PIPELINE, binding);

            var context = new SrsConsumerContext(new SrsConsumerKey(binding.chainId(), "flow", "input"), 7);
            assertThat(held.run().captureBindings().logged().get("input").run().context()).isEqualTo(context);
            verify(f.configuration, never()).issueFirstCreate(any());
            verify(f.sources.srs(BUSINESS, () -> {}).consumers(), never()).attach(eq(context), eq(0L), anySet(), any(), nullable(SourceBindingIdentity.class));
        }
    }

    @ParameterizedTest @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void aPreviousDirectBindingCanOnlyJoinAMatchingReplacement(boolean compatible, boolean legacy) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var token = new RequiredNoteScope(RequiredNoteOwner.forNode(1, new PipelineNode("flow", "input"),
                    PipelineNode.Purpose.CAPTURE, SCOPE.stateGeneration()), 1);
            var direct = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, "fixture", "1.0",
                    "a".repeat(64), token, null, null);
            var executions = mock(PipelineConnectorExecutions.class);
            when(executions.selection(eq(SCOPE), any())).thenReturn(new PipelineConnectorExecutions.Selection(
                    2, List.of(), List.of(direct)));
            f.coordinator.withConnectorExecutions(executions);
            var owner = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, legacy ? BOUNDED_CHAIN : SHARED_CHAIN), 1);
            when(f.sources.supportsAdmittedCaptureStartup()).thenReturn(true);
            var origin = ConnectorNoteOrigin.capture("fixture", compatible ? direct.sha256() : "b".repeat(64), f.source.config());
            when(f.notes.origin(owner)).thenReturn(origin);
            when(f.notes.originIfPresent(owner)).thenReturn(Optional.of(origin));
            when(f.notes.openCaptureScopes(any(), any())).thenCallRealMethod();
            when(f.notes.prepareSharedOrigin(any(), any())).thenCallRealMethod();
            var artifact = f.connectors.resolve("fixture");
            when(f.connectors.resolveRetained(f.notes, owner, origin)).thenReturn(artifact);
            var prior = legacy ? new WorkloadClaimFence(PIPELINE.key(), PIPELINE.owner(), PIPELINE.claimGeneration() - 1,
                    PIPELINE.executionGeneration(), PIPELINE.topologyRevision()) : null;
            if (!compatible) {
                assertThatThrownBy(() -> ownedShared(f, false, run -> run.startCapture("flow", f.snapshot(), f.models()),
                        () -> {}, false, prior)).isInstanceOf(TapstateException.class);
                verifyNoInteractions(f.cache);
                return;
            }
            var held = ownedShared(f, false, run -> run.startCapture("flow", f.snapshot(), f.models()),
                    () -> {}, false, prior);
            if (legacy) {
                var readers = f.sources.srs(BUSINESS, () -> {}).consumers();
                verify(readers, never()).attach(any(), eq(1L), anySet(), any(), nullable(SourceBindingIdentity.class));
            }
            verify(f.cache).commitRoutes(eq(SCOPE), any(), eq(PIPELINE),
                    argThat(values -> values.get("input").preparation().chainId().equals(held.chain())), eq(false));
            var logged = held.run().captureBindings().logged().get("input");
            assertThat(logged.run().miningChainId()).isEqualTo(held.chain());
            assertThat(logged.recoveryAfter()).containsEntry("orders", 9L);
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aCompletedRecoveryOpensTheOriginalAuthoredRingWithoutRunBindings(boolean versioned) {
        openRecoveredRing(versioned, false, false, true);
    }

    @Test void fullRecoveryOpensLegacySourceNotesWithAnEquivalentPrivateOrigin() {
        openRecoveredRing(false, true, false, true);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void interruptedFullJoinsTheSourceWithAnAuthoredPrivateOrigin(boolean published) {
        openRecoveredRing(false, true, true, published);
    }

    @ParameterizedTest
    @ValueSource(strings = {"preimage", "preimage-ready", "physical",
            "local", "conflict", "timeout", "fresh-local", "fresh-conflict", "fresh-timeout", "fresh-published",
            "retry-local", "retry-conflict", "retry-timeout", "cancel-timeout", "generation-timeout"})
    void aPreparedReaderWaitsForTheRemoteOriginBeforeRequestingReplicas(String outcome) {
        boolean local = outcome.endsWith("local");
        boolean preImage = outcome.startsWith("preimage");
        boolean physical = outcome.equals("physical");
        var mockStores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", mockStores, preImage, false)) {
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var aggregate = Step.inline("counts", FromClause.list(FromRef.literal("input.orders")),
                    new TransformBody.Aggregate(List.of("id"), null, Map.of(),
                            Map.of("count", RollupField.of(RollupFunction.COUNT, true, null, null, null))), null);
            f.memory.artifacts().save(new PipelineResource("flow", null, List.of(SourceRef.spec("input", true)), List.of(aggregate),
                    null, null, pipeline.settings(), null));
            var table = new SourceTable("orders", List.of(new SourceField("id", "INTEGER")), List.of("id"), List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input", "fixture", 1, new SourceModel(List.of(table))));
            var chain = PipelineSourceConfig.chain(pipeline, f.source);
            var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            var artifact = f.connectors.resolve("fixture");
            var binding = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE,
                    "fixture", "1.0", physical || preImage || local || outcome.endsWith("timeout") ? artifact.contentHash() : "b".repeat(64), notes,
                    SourceCaptureIdentity.sharedCapture(chain), chain, chain);
            if (preImage) {
                artifact = new ConnectorRef(List.of(), "fixture.Connector", "2.0.8", null,
                        "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", artifact.contentHash(), false);
            }
            var settingsAtOpen = physical ? Map.<String, Object>of("database", "archive") : f.source.config();
            var origin = outcome.equals("preimage") ? new RequiredNoteOrigin("fixture", artifact.contentHash(), """
                    ["pipeline-source-settings-v2",["map",{"database":["string","x"],"preImage":["boolean",true]}],\
                    ["map",{}],["map",{"database":["string","x"]}],["map",{}]]
                    """.getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    : ConnectorNoteOrigin.capturePipeline("fixture", artifact, settingsAtOpen, Map.of());
            when(f.connectors.resolveRetained(f.notes, notes, origin)).thenReturn(artifact);
            var direct = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, "fixture", "1.0",
                    artifact.contentHash(), new RequiredNoteScope(RequiredNoteOwner.forNode(1, new PipelineNode("flow", "input"),
                            PipelineNode.Purpose.CAPTURE, SCOPE.stateGeneration()), 1), null, null);
            when(f.notes.originIfPresent(notes)).thenReturn(Optional.empty());
            var executions = mock(PipelineConnectorExecutions.class);
            when(executions.selection(eq(SCOPE), any())).thenReturn(
                    new PipelineConnectorExecutions.Selection(1, outcome.startsWith("retry-") ? List.of() : List.of(binding),
                            preImage ? List.of(direct) : List.of(), true));
            var configuration = mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class);
            var settings = mock(SrsReplicaSettingsStore.class);
            when(configuration.srsReplicaSettings()).thenReturn(settings);
            var id = NativeSrsManagement.identity(f.source, binding.captureId(), "orders");
            var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("id"));
            when(settings.compareAndSave(id, 0, true, key)).thenReturn(Optional.of(
                    new SrsReplicaSettingsStore.Settings(id, true, key, 1)));
            var replicas = new NativeSrsReplicaCoordinator(configuration, null, null, null, f.connectors, () -> {});
            f.coordinator.withConnectorExecutions(executions).withReplicas(replicas);
            ownedShared(f, false, run -> {
                if (outcome.startsWith("retry-")) run.retryBindings(Map.of("input", binding));
                if (outcome.startsWith("fresh-")) {
                    var existing = (CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null);
                    var preparation = existing.preparation();
                    var created = f.cache.load(preparation);
                    var first = mock(io.tapstate.spi.store.FirstCaptureCreation.class);
                    when(first.preparation()).thenReturn(preparation);
                    when(f.configuration.read(BUSINESS, preparation.captureId())).thenReturn(Optional.empty(), Optional.of(preparation));
                    when(f.configuration.issueFirstCreate(any())).thenReturn(new CaptureCreationResult.Issued(first), existing);
                    when(f.cache.createFirst(first)).thenReturn(created);
                }
                var readers = f.sources.srs(BUSINESS, () -> {}).consumers();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
                when(readers.find(context.key())).thenReturn(Optional.empty());
                when(readers.attach(eq(context), eq(0L), eq(Set.of("orders")), eq(PIPELINE), nullable(SourceBindingIdentity.class)))
                        .thenReturn(Optional.of(new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE)));
                if (local) {
                    run.startCapture("flow", f.snapshot(), f.models());
                    if (outcome.equals("retry-local"))
                        verify(executions).joinedShared(eq(SCOPE), eq(1L), eq(binding.captureId()), isNull(),
                                eq(new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE)));
                    verify(settings).compareAndSave(id, 0, true, key);
                    return;
                }
                boolean timeout = outcome.endsWith("timeout");
                if (timeout) when(f.ownership.ttl()).thenReturn(Duration.ofNanos(1));
                when(f.ownership.acquire(any())).thenReturn(CaptureOwnership.Permit.denied());
                if (physical) {
                    var prepared = f.configuration.read(BUSINESS, binding.captureId()).orElseThrow();
                    var state = f.cache.load(prepared);
                    var other = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain, binding.captureId(),
                            SourceCaptureIdentity.physical("fixture", settingsAtOpen), UUID.randomUUID().toString());
                    when(f.configuration.read(BUSINESS, binding.captureId())).thenReturn(Optional.of(other));
                    when(f.cache.load(other)).thenReturn(new CaptureCacheState(other, state.claim(), state.chain()));
                }
                if (physical || preImage || outcome.equals("fresh-published")) {
                    when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(origin));
                    var failure = org.assertj.core.api.Assertions.catchThrowable(() -> run.startCapture("flow", f.snapshot(), f.models()));
                    if (outcome.equals("preimage-ready")) {
                        verify(settings).compareAndSave(id, 0, true, key);
                        assertThat(failure).isInstanceOf(RingNotOpenYet.class);
                        return;
                    }
                    verify(settings, never()).compareAndSave(any(), anyLong(), anyBoolean(), any());
                    verify(readers, never()).attach(any(), anyLong(), anySet(), any(), nullable(SourceBindingIdentity.class));
                    assertThat(failure).isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                        assertThat(error.args()).isEqualTo(Map.of("source", "input", "capture", binding.captureId(), "pipelines", "flow"));
                    });
                    return;
                }
                assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isInstanceOf(RingNotOpenYet.class);
                verify(settings, never()).compareAndSave(any(), anyLong(), anyBoolean(), any());
                if (!timeout) when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(origin));
                if (!outcome.equals("cancel-timeout")) {
                    var next = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
                    if (outcome.startsWith("retry-")) next.retryBindings(Map.of("input", binding));
                    assertThatThrownBy(() -> next.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOfSatisfying(TapstateException.class, error ->
                                    assertThat(error.code()).isEqualTo(timeout ? CaptureError.NO_RING_TO_ATTACH
                                            : IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
                    verify(settings, never()).compareAndSave(any(), anyLong(), anyBoolean(), any());
                    verify(readers, never()).attach(any(), anyLong(), anySet(), any(), nullable(SourceBindingIdentity.class));
                }
                if (outcome.equals("generation-timeout")) {
                    var cleared = new PipelineIntentScope("cluster", 1, "cache", "flow", SCOPE.stateGeneration() + 1);
                    var opening = new ExecutionFence(cleared, PIPELINE);
                    when(executions.selection(eq(cleared), any())).thenReturn(
                            new PipelineConnectorExecutions.Selection(1, List.of(binding), List.of(), true));
                    var restart = f.coordinator.forRun(cleared, PIPELINE, opening);
                    assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOf(RingNotOpenYet.class);
                    when(f.authorization.require(ORIGINAL)).thenReturn(null);
                    var delayed = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
                    assertThatThrownBy(() -> delayed.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
                    var retry = f.coordinator.forRun(cleared, PIPELINE, opening);
                    assertThatThrownBy(() -> retry.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOfSatisfying(TapstateException.class, error ->
                                    assertThat(error.code()).isEqualTo(CaptureError.NO_RING_TO_ATTACH));
                    verify(settings, never()).compareAndSave(any(), anyLong(), anyBoolean(), any());
                    return;
                }
                if (timeout) {
                    when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(origin));
                    when(executions.selection(eq(SCOPE), any())).thenReturn(
                            new PipelineConnectorExecutions.Selection(3, List.of(binding), List.of(), true));
                    var stores = f.sources.srs(BUSINESS, () -> {});
                    var tables = Set.of("orders");
                    when(stores.chains().load(chain)).thenReturn(Optional.of(new SrsChainState(chain,
                            binding.captureId(), "1h", 1, tables, tables, 0, null, null, 1, 1)));
                    when(stores.models().publishedForNewSnapshot(anyString(), anyMap())).thenReturn(Optional.empty());
                    var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
                    assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOf(RingNotOpenYet.class);
                    verify(stores.models()).publishedForNewSnapshot(eq(chain), anyMap());
                    verify(settings).compareAndSave(id, 0, true, key);
                }
            }, () -> {}, false, null, null, chain);
        }
    }

    @Test void aPreparedReaderCannotAttachToANewerSourceArtifact() {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var chain = PipelineSourceConfig.chain(pipeline, f.source);
            var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            var binding = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE,
                    "fixture", "1.0", "b".repeat(64), notes, SourceCaptureIdentity.sharedCapture(chain), chain, chain);
            var origin = ConnectorNoteOrigin.capturePipeline("fixture", f.connectors.resolve("fixture"), f.source.config(), Map.of());
            when(f.notes.origin(notes)).thenReturn(origin);
            when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(origin));
            var executions = mock(PipelineConnectorExecutions.class);
            when(executions.selection(eq(SCOPE), any())).thenReturn(
                    new PipelineConnectorExecutions.Selection(1, List.of(binding), List.of(), true));
            f.coordinator.withConnectorExecutions(executions);
            assertThatThrownBy(() -> ownedShared(f, false, run -> {
                var readers = f.sources.srs(BUSINESS, () -> {}).consumers();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
                when(readers.find(context.key())).thenReturn(Optional.empty());
                when(readers.attach(eq(context), eq(0L), eq(Set.of("orders")), eq(PIPELINE), nullable(SourceBindingIdentity.class)))
                        .thenReturn(Optional.of(new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE)));
                run.startCapture("flow", f.snapshot(), f.models());
            }, () -> {}, false, null, null, chain)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                assertThat(error.args()).isEqualTo(Map.of("source", "input", "capture", binding.captureId(), "pipelines", "flow"));
            });
            verify(f.sources.srs(BUSINESS, () -> {}).consumers(), never()).attach(any(), anyLong(), anySet(),
                    any(), nullable(SourceBindingIdentity.class));
            verify(f.cache, never()).commitRoutes(any(), any(), any(), anyMap(), anyBoolean());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"peer", "prior-generation", "other-table", "retained"})
    void anUnpublishedAuthoredCandidateRequiresItsOwnMembership(String owner) {
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", stores, true)) {
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var ref = pipeline.sourceReference("input");
            var chain = PipelineSourceConfig.authoredChain(ref, f.source);
            assertThat(chain).isNotEqualTo(PipelineSourceConfig.chain(ref, f.source));
            var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            var artifact = f.connectors.resolve("fixture");
            var origin = ConnectorNoteOrigin.capturePipeline("fixture", artifact, f.source.config(), ref.nodeConfig());
            when(f.notes.origin(notes)).thenReturn(origin);
            when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(origin));
            when(f.connectors.resolveRetained(f.notes, notes, origin)).thenReturn(artifact);
            var binding = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE,
                    "fixture", "1.0", artifact.contentHash(), notes, SourceCaptureIdentity.sharedCapture(chain), chain, chain);
            var executions = mock(PipelineConnectorExecutions.class);
            when(executions.selection(eq(SCOPE), any())).thenReturn(
                    new PipelineConnectorExecutions.Selection(1, List.of(binding), List.of(), true));
            f.coordinator.withConnectorExecutions(executions);
            if (owner.equals("retained")) {
                var held = ownedShared(f, false, run -> run.startCapture("flow", f.snapshot(), f.models()),
                        () -> {}, false, PIPELINE, null, chain);
                var logged = held.run().captureBindings().logged().get("input");
                assertThat(logged.run().miningChainId()).isEqualTo(chain);
                assertThat(logged.recoveryAfter()).containsEntry("orders", 9L);
                return;
            }
            assertThatThrownBy(() -> ownedShared(f, false, run -> {
                var readers = f.sources.srs(BUSINESS, () -> {}).consumers();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
                var peer = new SrsConsumerContext(new SrsConsumerKey(chain, "peer", "input"), SCOPE.stateGeneration());
                var peerFence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                        "peer"), PIPELINE.owner(), 1, 1, 1);
                when(readers.attached(chain)).thenReturn(new SrsConsumerTopology(BUSINESS, chain, 1, List.of(
                        new SrsConsumerMembership(peer, 1, false, Set.of("orders"), peerFence))));
                if (!owner.equals("peer")) {
                    var prior = owner.equals("prior-generation")
                            ? new SrsConsumerContext(context.key(), SCOPE.stateGeneration() - 1) : context;
                    when(readers.findMembership(context.key())).thenReturn(Optional.of(new SrsConsumerMembership(
                            prior, 1, false, Set.of(owner.equals("other-table") ? "customers" : "orders"), PIPELINE)));
                }
                when(readers.find(context.key())).thenReturn(Optional.empty());
                when(readers.attach(eq(context), eq(0L), eq(Set.of("orders")), eq(PIPELINE), nullable(SourceBindingIdentity.class)))
                        .thenReturn(Optional.of(new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE)));
                run.startCapture("flow", f.snapshot(), f.models());
            }, () -> {}, false, null, null, chain)).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(owner.equals("other-table")
                            ? IoError.PIPELINE_INTENT_FENCED : IoError.SHARED_CAPTURE_SETTINGS_CONFLICT));
            verify(f.cache, never()).commitRoutes(any(), any(), any(), anyMap(), anyBoolean());
        }
    }

    @ParameterizedTest @ValueSource(booleans = {true, false})
    void unboundHandoffRestartsWithTheRetainedSourceDefault(boolean discriminated) {
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", stores, true, false)) {
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var ref = pipeline.sourceReference("input");
            var artifact = new ConnectorRef(List.of(), "fixture.Connector", "2.0.8", null,
                    "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", "a".repeat(64), false);
            when(f.connectors.resolve("fixture", artifact.contentHash())).thenReturn(artifact);
            var chain = SourceCaptureIdentity.versionedSharedChain(PipelineSourceConfig.chain(ref, f.source),
                    artifact.contentHash(), discriminated ? PipelineConnectorExecutions.discriminator(SCOPE, 2) : null);
            var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            var origin = ConnectorNoteOrigin.capturePipeline("fixture", artifact, f.source.config(), Map.of());
            when(f.notes.originIfPresent(notes)).thenReturn(Optional.of(origin));
            when(f.notes.origin(notes)).thenReturn(origin);
            when(f.connectors.resolveRetained(f.notes, notes, origin)).thenReturn(artifact);
            var saved = new SourceBindingSnapshot(f.source, io.tapstate.core.model.canonical.CanonicalHash.of(f.source),
                    new SourceBindingIdentity("input", UUID.randomUUID().toString(), 1));
            f.coordinator.withSharedStartupSourceIdentities(id -> Optional.of(saved));
            var held = ownedShared(f, false, run -> {
                var readers = f.sources.srs(BUSINESS, () -> {}).consumers();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
                var member = new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE, discriminated ? saved.identity() : null);
                when(readers.findMembership(context.key())).thenReturn(Optional.of(member));
                when(readers.find(context.key())).thenReturn(Optional.of(member));
                when(readers.forPipeline(SCOPE)).thenReturn(List.of(member));
                run.startCapture("flow", f.snapshot(), f.models());
            }, () -> {}, false, PIPELINE, null, chain);
            var logged = held.run().captureBindings().logged().get("input");
            assertThat(logged.run().miningChainId()).isEqualTo(chain);
            assertThat(logged.recoveryAfter()).containsEntry("orders", 9L);
        }
    }

    private void openRecoveredRing(boolean versioned, boolean legacy, boolean interrupted, boolean published) {
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", stores, true)) {
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var ref = pipeline.sourceReference("input");
            String base = legacy ? PipelineSourceConfig.chain(ref, f.source) : PipelineSourceConfig.authoredChain(ref, f.source);
            String chain = versioned ? SourceCaptureIdentity.versionedSharedChain(base, "a".repeat(64), null) : base;
            var notes = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            var privateNotes = new RequiredNoteScope(RequiredNoteOwner.forNode(1, new PipelineNode("flow", "input"),
                    PipelineNode.Purpose.CAPTURE, SCOPE.stateGeneration()), 1);
            var artifact = f.connectors.resolve("fixture");
            if (interrupted) {
                artifact = new ConnectorRef(List.of(), "fixture.Connector", "2.0.8", null,
                        "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", artifact.contentHash(), false);
                when(f.connectors.resolve("fixture", artifact.contentHash())).thenReturn(artifact);
            }
            var origin = interrupted ? ConnectorNoteOrigin.capturePipeline("fixture", artifact, f.source.config(), Map.of())
                    : legacy ? ConnectorNoteOrigin.capture("fixture", artifact.contentHash(), f.source.config())
                    : ConnectorNoteOrigin.capturePipeline("fixture", artifact, f.source.config(), ref.nodeConfig());
            var inherited = ConnectorNoteOrigin.capturePipeline("fixture", artifact, f.source.config(), Map.of());
            var required = interrupted ? ConnectorNoteOrigin.capturePipeline("fixture", artifact, f.source.config(), ref.nodeConfig())
                    : legacy ? inherited : origin;
            when(f.notes.origin(privateNotes)).thenReturn(required);
            when(f.notes.origin(notes)).thenReturn(origin);
            when(f.notes.originIfPresent(notes)).thenReturn(published ? Optional.of(origin) : Optional.empty());
            when(f.configuration.guardedBy(any())).thenReturn(f.configuration);
            when(f.configuration.inspectSharedOrigin(eq(BUSINESS), eq("input"), anyString(), anyString(), anyString()))
                    .thenReturn(published ? Optional.of(legacy ? origin : inherited) : Optional.empty());
            var intents = mock(PipelineIntentStore.class);
            when(intents.guardedBy(any())).thenReturn(intents);
            var local = mock(LocalConnectorArtifacts.class);
            when(local.resolveRetained(eq(f.notes), any(), eq(origin))).thenReturn(artifact);
            when(local.resolveRetained(eq(f.notes), any(), eq(inherited))).thenReturn(artifact);
            when(local.resolveRetained(eq(f.notes), any(), eq(required))).thenReturn(artifact);
            when(f.connectors.resolveRetained(eq(f.notes), any(), eq(required))).thenReturn(artifact);
            when(local.artifactVersion("fixture", artifact.contentHash())).thenReturn(Optional.of("1.0"));
            when(f.connectors.resolveRetained(eq(f.notes), any(), eq(origin))).thenReturn(artifact);
            var executions = new PipelineConnectorExecutions(intents, f.configuration, f.notes, f.sources,
                    local, ignored -> true, Duration.ofSeconds(30));
            f.coordinator.withConnectorExecutions(executions);
            var held = ownedShared(f, false, run -> {
                if (!legacy) {
                    var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
                    var original = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
                    var other = new SrsConsumerContext(new SrsConsumerKey(PipelineSourceConfig.chain(ref, f.source),
                            "flow", "input"), SCOPE.stateGeneration());
                    assertThat(other).isNotEqualTo(original);
                    var retained = consumers.findMembership(original.key()).orElseThrow();
                    var duplicate = new SrsConsumerMembership(other, 1, false, Set.of("orders"), PIPELINE);
                    var offset = new ConsumerOffset(other.key().consumerId(), Map.of("orders", 3L), null, List.of(),
                            null, 0, Map.of(), ConsumerProgressKind.SRS);
                    when(consumers.progress(other)).thenReturn(Optional.of(
                            new SrsConsumerProgress(other, 1, 1, offset, null, null, Map.of("orders", 3L))));
                    when(consumers.findMembership(other.key())).thenReturn(Optional.of(duplicate));
                    when(consumers.find(other.key())).thenReturn(Optional.of(duplicate));
                    when(consumers.forPipeline(SCOPE)).thenReturn(List.of(retained, duplicate));
                    assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models()))
                            .isInstanceOfSatisfying(TapstateException.class,
                                    error -> assertThat(error.code()).isEqualTo(IoError.PIPELINE_STATE_REBUILD_REQUIRED));
                    verify(consumers, never()).attach(any(), anyLong(), anySet(), any(), nullable(SourceBindingIdentity.class));
                    verify(consumers, never()).detach(any(), anyLong(), any());
                    assertThat(consumers.progress(original).orElseThrow().ringDoneThrough()).containsEntry("orders", 9L);
                    assertThat(consumers.progress(other).orElseThrow().ringDoneThrough()).containsEntry("orders", 3L);
                    when(consumers.findMembership(other.key())).thenReturn(Optional.empty());
                    when(consumers.find(other.key())).thenReturn(Optional.empty());
                    when(consumers.forPipeline(SCOPE)).thenReturn(List.of(retained));
                }
                run.startCapture("flow", f.snapshot(), f.models());
            }, () -> {}, false, legacy ? null : PIPELINE, null, chain);
            var logged = held.run().captureBindings().logged().get("input");
            assertThat(logged.run().miningChainId()).isEqualTo(chain);
            assertThat(logged.run().context().stateGeneration()).isEqualTo(SCOPE.stateGeneration());
            if (interrupted) verify(f.notes).prepareOrigin(notes, origin);
            if (!legacy) {
                assertThat(logged.recoveryAfter()).containsExactly(entry("orders", 9L));
                verify(f.configuration, never()).issueFirstCreate(any());
            }
        }
    }

    private static OwnedShared ownedShared(Fixture f) {
        return ownedShared(f,false);
    }
    private static OwnedShared ownedShared(Fixture f,boolean openPort) {
        return ownedShared(f, openPort, run -> run.startCapture("flow", f.snapshot(), f.models()), () -> {});
    }
    private static OwnedShared ownedShared(Fixture f, boolean openPort,
            java.util.function.Consumer<PipelineCaptureCoordinator> start, Runnable afterPort) {
        return ownedShared(f, openPort, start, afterPort, false);
    }
    private static OwnedShared ownedShared(Fixture f, boolean openPort,
            java.util.function.Consumer<PipelineCaptureCoordinator> start, Runnable afterPort, boolean realTail) {
        return ownedShared(f, openPort, start, afterPort, realTail, null);
    }

    private static OwnedShared ownedShared(Fixture f, boolean openPort,
            java.util.function.Consumer<PipelineCaptureCoordinator> start, Runnable afterPort, boolean realTail,
            WorkloadClaimFence legacyFence) {
        return ownedShared(f, openPort, start, afterPort, realTail, legacyFence, null);
    }

    private static OwnedShared ownedShared(Fixture f, boolean openPort,
            java.util.function.Consumer<PipelineCaptureCoordinator> start, Runnable afterPort, boolean realTail,
            WorkloadClaimFence legacyFence, ConnectorRunBindings.Binding versioned) {
        return ownedShared(f, openPort, start, afterPort, realTail, legacyFence, versioned, null);
    }

    private static OwnedShared ownedShared(Fixture f, boolean openPort,
            java.util.function.Consumer<PipelineCaptureCoordinator> start, Runnable afterPort, boolean realTail,
            WorkloadClaimFence legacyFence, ConnectorRunBindings.Binding versioned, String recoveredChain) {
        return ownedShared(f, openPort, start, afterPort, realTail, legacyFence, versioned, recoveredChain, false);
    }

    private static OwnedShared ownedShared(Fixture f, boolean openPort,
            java.util.function.Consumer<PipelineCaptureCoordinator> start, Runnable afterPort, boolean realTail,
            WorkloadClaimFence legacyFence, ConnectorRunBindings.Binding versioned, String recoveredChain, boolean narrower) {
        String canonical = versioned == null ? (legacyFence == null ? SHARED_CHAIN : BOUNDED_CHAIN) : versioned.chainId();
        if (recoveredChain != null) canonical = recoveredChain;
        String physical = versioned == null && (narrower || recoveredChain == null) ? "srs-recovery-" + "b".repeat(64) : canonical;
        String operation = UUID.randomUUID().toString();
        String captureId=SourceCaptureIdentity.sharedCapture(canonical);
        var prepared=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,physical,captureId,
                SourceCaptureIdentity.physical(f.source.connector(),f.source.config()),operation,canonical,
                versioned == null && (narrower || recoveredChain == null) ? UUID.randomUUID().toString() : operation);
        var capture=new WorkloadClaim(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,captureId),OWNER,4,2,1,Instant.now().plusSeconds(60));
        var context=new SrsConsumerContext(new SrsConsumerKey(physical,"flow","input"),7);
        long revision = legacyFence != null && !legacyFence.equals(PIPELINE) ? 2 : 1;
        var membership=new SrsConsumerMembership(context,revision,false,Set.of("orders"),PIPELINE);
        var chains=mock(SrsChainStore.class);var models=mock(SrsModelStore.class);var consumers=consumerStore();
        var chain=new AtomicReference<>(new SrsChainState(physical,captureId,"1h",0,Set.of("orders"),Set.of(),0,null,null,1,revision));
        boolean recovered = recoveredChain != null && legacyFence != null;
        var cursor=new ConsumerOffset(context.key().consumerId(),Map.of("orders", recovered ? 9L : -1L),null,List.of(),null,0,Map.of(),ConsumerProgressKind.SRS);
        var progress=new AtomicReference<>(recovered
                ? new SrsConsumerProgress(context, revision, 1, cursor, null, null, Map.of("orders", 9L))
                : new SrsConsumerProgress(context,revision,0,cursor,null));
        when(f.configuration.issueFirstCreate(any())).thenReturn(new CaptureCreationResult.AlreadyIssued(prepared));
        when(f.configuration.read(BUSINESS, captureId)).thenReturn(Optional.of(prepared));
        when(f.configuration.inspectSharedHistory(eq(prepared),anyString(),anyString(),anyString(),anyString())).thenReturn(new CaptureSharedHistory(prepared,true));
        when(f.cache.load(prepared)).thenReturn(new CaptureCacheState(prepared,WorkloadClaimFence.from(capture),Optional.of(chain.get())));
        org.mockito.Mockito.doAnswer(call -> f.ownership.acquire(call.getArgument(0))).when(f.ownership).acquireInitial(any());
        when(f.ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(true,capture));
        when(consumers.find(context.key())).thenReturn(Optional.of(membership));
        when(consumers.attach(eq(context), eq(revision), eq(Set.of("orders")), eq(PIPELINE), any(SourceBindingIdentity.class)))
                .thenAnswer(call -> Optional.of(new SrsConsumerMembership(context, revision, false,
                        Set.of("orders"), PIPELINE, call.getArgument(4))));
        if (legacyFence != null) {
            var original = new SrsConsumerMembership(context, 1, false, narrower ? Set.of("orders", "customers") : Set.of("orders"), legacyFence);
            when(f.configuration.read(BUSINESS, captureId)).thenReturn(Optional.of(prepared));
            when(consumers.findMembership(context.key())).thenReturn(Optional.of(original));
            when(consumers.attach(context, 1, Set.of("orders"), PIPELINE, null)).thenReturn(Optional.of(membership));
        }
        when(consumers.progress(context)).thenAnswer(ignored -> Optional.of(progress.get()));
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,1,List.of(membership)));
        when(consumers.startReadingAfter(eq(context),eq(revision),eq(0L),anyMap(),eq(PIPELINE))).thenAnswer(call -> {
            progress.set(new SrsConsumerProgress(context,revision,1,cursor,null,null,call.getArgument(3)));return true;
        });
        when(chains.load(physical)).thenAnswer(ignored -> Optional.of(chain.get()));
        when(chains.requestTables(eq(physical),anySet(),any())).thenAnswer(ignored -> chain.get());
        when(chains.openEpoch(eq(physical),eq(0L),any())).thenAnswer(ignored -> {
            chain.set(new SrsChainState(physical,captureId,"1h",1,Set.of("orders"),Set.of("orders"),0,null,null,1,revision));
            return OptionalLong.of(1);
        });
        when(chains.publishServingTables(eq(physical),eq(1L),anySet(),any())).thenReturn(true);
        var model=new SrsModel(new SrsModelKey(physical,"orders","cache",1,0),SrsRingbuffer.ringName(physical,"orders"),
                new SourceTable("orders",List.of(),List.of(),List.of()),0);
        if (f.sources.supportsAdmittedCaptureStartup()) {
            when(chains.openServingEpoch(eq(physical), eq(0L), eq(Set.of("orders")), any())).thenAnswer(call -> {
                chain.set(new SrsChainState(physical, captureId, "1h", 1, Set.of("orders"), Set.of("orders"), 0, null, null, 1, revision));
                return Optional.of(chain.get());
            });
            when(f.sources.withCaptureStartup(eq(BUSINESS), any())).thenCallRealMethod();
            when(f.cache.commitRoutes(eq(SCOPE), any(), eq(PIPELINE), anyMap(), eq(false))).thenAnswer(call -> {
                progress.set(new SrsConsumerProgress(context, revision, 1, cursor, null, null, Map.of("orders", 9L)));
                return Set.of("input");
            });
            when(consumers.startupSnapshot(eq(context), eq(Map.of()), anyBoolean())).thenAnswer(call -> Optional.of(
                    new SrsConsumerStore.StartupSnapshot(chain.get(), progress.get(), Optional.empty(), Map.of())));
            when(consumers.startupSnapshot(eq(context), anyMap())).thenAnswer(call -> Optional.of(
                    new SrsConsumerStore.StartupSnapshot(chain.get(), progress.get(), Optional.of(Map.of("orders", model)), Map.of())));
        }
        when(models.publishedForNewSnapshot(anyString(),anyMap())).thenReturn(Optional.of(Map.of("orders",model)));
        when(f.sources.srs(any(),any())).thenReturn(new SrsStores(chains,models,mock(SrsLogStore.class),consumers));
        doReturn(-1L).when(f.runtime).initialReadAfter(any(),anyString(),anyString(),any(),anyString(),any());
        doNothing().when(f.runtime).retain(any(),anyString(),any(),any());
        var tail=mock(NativeSrsCaptureRunUnit.Tail.class);when(tail.health()).thenReturn(new CaptureHealth());
        if (f.sources.supportsAdmittedCaptureStartup())
            doReturn(tail).when(f.runtime).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean(), anyBoolean());
        if (!realTail) doAnswer(call->{
            if(openPort){f.tailGuard.set(call.getArgument(6));java.util.function.Function<SrsCaptureWriter,CapturePort> factory=call.getArgument(5);factory.apply(mock(SrsCaptureWriter.class));afterPort.run();}
            return tail;
        }).when(f.runtime).startTail(any(),any(),any(),any(),any(),any(),any(),anyBoolean());
        var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);start.accept(run);
        return new OwnedShared(run, capture, tail, physical,prepared);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void stopRetainsAnOpeningSessionUntilItsFailedPhysicalCloseSucceeds(boolean byScope) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var opening = new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of("connector", "fixture", "detail", "opening failed"), null);
            var cleanup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of(), null);
            var closeBlocked = new java.util.concurrent.atomic.AtomicBoolean(true);
            doAnswer(call -> {
                if (call.getArgument(0) == f.tailGuard.get() && closeBlocked.get()) throw cleanup;
                return null;
            }).when(f.runtime).stopOpenings(any());
            var held = ownedShared(f, true,
                    run -> assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(opening),
                    () -> { throw opening; });
            assertThat(opening.getSuppressed()).contains(cleanup);

            var retire = (java.util.function.BooleanSupplier) () -> byScope
                    ? f.coordinator.retireScopeForStop(SCOPE, PIPELINE) : f.coordinator.retireExact(ORIGINAL, PIPELINE);
            try {
                assertThatThrownBy(retire::getAsBoolean).isSameAs(cleanup);
                assertThat(f.coordinator.hasScope(SCOPE)).isTrue();
                verify(f.ownership, never()).release(held.claim());
            } finally {
                closeBlocked.set(false);
            }
            assertThat(retire.getAsBoolean()).isTrue();
            assertThat(f.coordinator.hasScope(SCOPE)).isFalse();
            verify(f.ownership).release(held.claim());
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void hostCloseRetainsTheClaimUntilTheOriginalPluginStops(boolean timeout) throws Exception {
        var refused = new IllegalStateException("private plugin detail");
        var stops = new AtomicInteger();
        var opened = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var resume = new CountDownLatch(1);
        var rejected = new CompletableFuture<TapstateException>();
        java.util.function.Supplier<Runnable> acquire = () -> {
            opened.incrementAndGet();
            return () -> { if (stops.incrementAndGet() == 1 && !timeout) throw refused; };
        };
        var ref = io.tapstate.adapters.pdk.VerifiedStopFixture.reference(acquire);
        var config = new CaptureConfig("fixture", Map.of("acquire", acquire), List.of("t1"));
        var stores = new SrsStores(mock(SrsChainStore.class, RETURNS_SELF),
                mock(SrsModelStore.class, RETURNS_SELF), mock(SrsLogStore.class),
                mock(SrsConsumerStore.class, RETURNS_SELF));
        try (var port = new PdkCapturePort(id -> ref);
                var f = new Fixture(List.of("input"), 8, ReadMode.CDC_ONLY, Duration.ofSeconds(10), "fixture", stores)) {
            var held = ownedShared(f, false, ignored -> {}, () -> {}, true);
            var source = mock(CapturePort.class);
            when(source.cdc(any(), any(), any(), any())).thenAnswer(call -> {
                CaptureListener writer = call.getArgument(2);
                return port.cdc(config, CaptureStart.present(), (events, position) -> {
                    assertThat(events).hasSize(1);
                    assertThat(position).isPresent();
                    entered.countDown();
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (resume.getCount() != 0) {
                        try {
                            if (!resume.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                                throw new AssertionError("the admitted batch was never resumed");
                            }
                        } catch (InterruptedException ignored) {
                            // Keep the admitted callback parked until the close outcome is observable.
                        }
                    }
                    try {
                        writer.onBatch(events, position);
                        rejected.completeExceptionally(new AssertionError("late position accepted"));
                    } catch (TapstateException failure) {
                        rejected.complete(failure);
                        throw failure;
                    }
                });
            });
            f.portOverride.set(source);
            held.run().startCapture("flow", f.snapshot(), f.models());
            try {
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                long start = System.nanoTime();
                assertThatThrownBy(f.coordinator::close).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ConnectorError.CAPTURE_FAILED);
                    if (timeout) {
                        assertThat(failure.getCause()).isInstanceOf(TimeoutException.class);
                        assertThat(Duration.ofNanos(System.nanoTime() - start))
                                .isBetween(Duration.ofSeconds(7), Duration.ofSeconds(9));
                    } else {
                        assertThat(failure.getCause()).isSameAs(refused);
                    }
                    assertThat(failure.getMessage()).contains("stop").doesNotContain(refused.getMessage());
                });
                verify(f.ownership, never()).release(held.claim());
                assertThat(stops).hasValue(1);
            } finally {
                resume.countDown();
            }
            assertThat(rejected.get(5, TimeUnit.SECONDS).code()).isEqualTo(IoError.CACHE_BUSINESS_FENCED);
            f.coordinator.close();
            verify(stores.chains(), never()).checkpoint(anyString(), anyLong(), any(), any());
            verify(stores.chains(), never()).checkpointWithIndex(anyString(), anyLong(), any(), any());
            verify(f.ownership).release(held.claim());
            assertThat(opened).hasValue(1);
            assertThat(stops).hasValue(timeout ? 1 : 2);
        }
    }

    @Test void aSharedTailOpeningFailureBelongsOnlyToTheRunThatOpenedIt() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var failure = new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of("connector", "fixture", "detail", "refused"), null);
            var fact = io.tapstate.core.common.FailureFact.unavailable(failure);
            var receiver = new AtomicReference<java.util.function.Consumer<io.tapstate.core.common.FailureFact>>();
            var port = mock(PdkCapturePort.class, RETURNS_SELF);
            doAnswer(call -> { receiver.set(call.getArgument(0)); return port; }).when(port).withOpeningFailure(any());
            f.portOverride.set(port);
            var held = ownedShared(f, true,
                    run -> assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isSameAs(failure),
                    () -> { receiver.get().accept(fact); throw failure; });
            var other = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThat(other.openingFailureFact("flow", failure).diagnostic()).isEmpty();
            assertThat(held.run().openingFailureFact("flow", failure)).isSameAs(fact);
            assertThat(held.run().openingFailureFact("flow", failure).diagnostic()).isEmpty();
        }
    }

    @Test void aTrustedReplacementUsesPhysicalRingsWhileKeepingCanonicalCaptureNotesAndHistory() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            String canonical=SHARED_CHAIN,physical="srs-recovery-"+"b".repeat(64),operation=UUID.randomUUID().toString();
            String captureId=SourceCaptureIdentity.sharedCapture(canonical);
            var prepared=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,physical,captureId,
                    SourceCaptureIdentity.physical(f.source.connector(),f.source.config()),operation,canonical,UUID.randomUUID().toString());
            var capture=new WorkloadClaim(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,captureId),OWNER,4,2,1,Instant.now().plusSeconds(60));
            var context=new SrsConsumerContext(new SrsConsumerKey(physical,"flow","input"),7);
            var membership=new SrsConsumerMembership(context,1,false,Set.of("orders"),PIPELINE);
            var chains=mock(SrsChainStore.class);var models=mock(SrsModelStore.class);var consumers=consumerStore();
            var chain=new AtomicReference<>(new SrsChainState(physical,captureId,"1h",0,Set.of("orders"),Set.of(),0,null,null,1,1));
            var cursor=new ConsumerOffset(context.key().consumerId(),Map.of("orders",-1L),null,List.of(),null,0,Map.of(),ConsumerProgressKind.SRS);
            var progress=new AtomicReference<>(new SrsConsumerProgress(context,1,0,cursor,null));
            when(f.configuration.issueFirstCreate(any())).thenReturn(new CaptureCreationResult.AlreadyIssued(prepared));
            when(f.configuration.inspectSharedHistory(eq(prepared),anyString(),anyString(),anyString(),anyString())).thenReturn(new CaptureSharedHistory(prepared,true));
            when(f.cache.load(prepared)).thenReturn(new CaptureCacheState(prepared,WorkloadClaimFence.from(capture),Optional.of(chain.get())));
            org.mockito.Mockito.doAnswer(call -> f.ownership.acquire(call.getArgument(0))).when(f.ownership).acquireInitial(any());
            when(f.ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(true,capture));
            when(consumers.find(context.key())).thenReturn(Optional.of(membership));
            when(consumers.progress(context)).thenAnswer(ignored -> Optional.of(progress.get()));
            when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,1,List.of(membership)));
            when(consumers.startReadingAfter(eq(context),eq(1L),eq(0L),anyMap(),eq(PIPELINE))).thenAnswer(call -> {
                progress.set(new SrsConsumerProgress(context,1,1,cursor,null,null,call.getArgument(3)));return true;
            });
            when(chains.load(physical)).thenAnswer(ignored -> Optional.of(chain.get()));
            when(chains.requestTables(eq(physical),anySet(),any())).thenAnswer(ignored -> chain.get());
            when(chains.openEpoch(eq(physical),eq(0L),any())).thenAnswer(ignored -> {
                chain.set(new SrsChainState(physical,captureId,"1h",1,Set.of("orders"),Set.of("orders"),0,null,null,1,1));
                return OptionalLong.of(1);
            });
            when(chains.publishServingTables(eq(physical),eq(1L),anySet(),any())).thenReturn(true);
            var model=new SrsModel(new SrsModelKey(physical,"orders","cache",1,0),SrsRingbuffer.ringName(physical,"orders"),
                    new SourceTable("orders",List.of(),List.of(),List.of()),0);
            when(models.publishedForNewSnapshot(anyString(),anyMap())).thenReturn(Optional.of(Map.of("orders",model)));
            when(f.sources.srs(any(),any())).thenReturn(new SrsStores(chains,models,mock(SrsLogStore.class),consumers));
            doReturn(-1L).when(f.runtime).initialReadAfter(any(),anyString(),anyString(),any(),anyString(),any());
            doNothing().when(f.runtime).retain(any(),anyString(),any(),any());
            var tail=mock(NativeSrsCaptureRunUnit.Tail.class);when(tail.health()).thenReturn(new CaptureHealth());
            doReturn(tail).when(f.runtime).startTail(any(),any(),any(),any(),any(),any(),any(),anyBoolean());
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            var bindings=run.captureBindings();String ring=SrsRingbuffer.ringName(physical,"orders");
            assertThat(bindings.logged().get("input").run().miningChainId()).isEqualTo(physical);
            verify(models).publishedForNewSnapshot(physical,Map.of("orders",ring));
            verify(f.runtime).initialReadAfter(eq(BUSINESS),eq(physical),eq("orders"),any(),eq("1h"),any());
            assertThat(f.buffer.snapshotState(bindings.bufferKey("input"),ring).declared()).isTrue();
            assertThat(f.buffer.snapshotState(bindings.bufferKey("input"),SrsRingbuffer.ringName(canonical,"orders")).declared()).isFalse();
            verify(f.notes,atLeastOnce()).open(new RequiredNoteOwner(1,"pdk.chain."+canonical,RequiredNoteOwner.Kind.CHAIN,canonical,0));
            verify(f.notes,never()).open(new RequiredNoteOwner(1,"pdk.chain."+physical,RequiredNoteOwner.Kind.CHAIN,physical,0));
            verify(f.ownership).acquire(new CaptureId(captureId));
            verify(f.runtime).startTail(eq(BUSINESS),any(),eq(WorkloadClaimFence.from(capture)),any(),any(),any(),any(),eq(true));
            verify(f.configuration).inspectSharedHistory(eq(prepared),eq("input"),anyString(),eq("flow"),anyString());
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void onlyASupersededTailClosesWhenReplacementStartupFails(boolean committed) {
        failedReplacement(committed, false);
    }

    @Test void aLateCommitRetiresTheTailAfterStartupIsInterrupted() {
        failedReplacement(true, true);
    }

    private static void failedReplacement(boolean committed, boolean interrupted) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            verify(held.tail(), never()).close();
            var full = prepareLiveChange(f, held, "input");
            var unwound = new CountDownLatch(1);
            when(held.tail().cancelReplacement(full)).thenAnswer(call -> {
                if (interrupted) assertThat(unwound.await(3, TimeUnit.SECONDS)).isTrue();
                return committed;
            });
            var failed = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "publication failed"), null);
            doAnswer(call -> {
                if (interrupted) Thread.currentThread().interrupt();
                throw failed;
            }).when(f.runtime).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            try {
                assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models())).isSameAs(failed);
            } finally {
                if (interrupted) Thread.interrupted();
                unwound.countDown();
            }
            if (interrupted) verify(held.tail(), timeout(3000)).close();
            else verify(held.tail(), times(committed ? 1 : 0)).close();
        }
    }

    @SuppressWarnings("unchecked")
    private static void retainSourceLog(Fixture f, OwnedShared held, String sourceId) {
        var owner = ownerOf(f, held);
        var demand = (Map<String, ScopedPipelineCaptureCoordinator.SourceLogDemand>)
                org.springframework.test.util.ReflectionTestUtils.getField(owner, "sourceDemand");
        demand.put(sourceId, new ScopedPipelineCaptureCoordinator.SourceLogDemand(Set.of("orders"), 7));
    }

    private static SrsFreshFullPreparation prepareLiveChange(Fixture f, OwnedShared held, String sourceId) {
        var stores = f.sources.srs(BUSINESS, () -> {});
        var changed = new SourceTable("orders", List.of(new SourceField("note", "string")), List.of(), List.of());
        f.memory.schemas().save(new DiscoveredSourceModel(sourceId, f.source.connector(), 1, new SourceModel(List.of(changed))));
        // A clearing stop discards the previous run's initial offsets as well as its pin.
        var context = new SrsConsumerContext(new SrsConsumerKey(held.chain(), "flow", sourceId), SCOPE.stateGeneration());
        var empty = new ConsumerOffset(context.key().consumerId(), Map.of("orders", -1L), null,
                List.of(), null, 0, Map.of(), ConsumerProgressKind.SRS);
        when(stores.consumers().progress(context)).thenReturn(Optional.of(new SrsConsumerProgress(context, 1, 0, empty, null)));
        var live = stores.chains().load(held.chain()).orElseThrow();
        var full = mock(SrsFreshFullPreparation.class);
        when(full.originalChain()).thenReturn(new SrsChainState(held.chain(), live.captureId(), "1h", 2,
                live.requestedTables(), live.servingTables(), 0, null, null, 1, 1));
        var completed = mock(CompletedPipelineFull.class);
        when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenReturn(Optional.of(completed));
        when(stores.consumers().inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), eq(live))).thenReturn(full);
        when(held.tail().differsFrom(anyMap())).thenReturn(true);
        when(held.tail().replaceOnPublication(full)).thenReturn(full);
        return full;
    }

    private static void allowInitialRead(SrsConsumerStore consumers, OwnedShared held) {
        var context = new SrsConsumerContext(new SrsConsumerKey(held.chain(), "flow", "input"), SCOPE.stateGeneration());
        var cursor = consumers.progress(context).orElseThrow().cursor();
        when(consumers.startReadingAfter(eq(context), eq(1L), eq(0L), anyMap(), eq(PIPELINE))).thenAnswer(call -> {
            var started = new SrsConsumerProgress(context, 1, 1, cursor, null, null, call.getArgument(3));
            when(consumers.progress(context)).thenReturn(Optional.of(started));
            return true;
        });
    }

    @ParameterizedTest @ValueSource(strings = {"ordinary", "shared", "sibling", "unchanged", "resume", "extra-table", "replica"})
    void aSampledReaderKeepsTheLiveLogWithoutAnExclusiveChangedFull(String scenario) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            prepareLiveChange(f, held, "input");
            var stores = f.sources.srs(BUSINESS, () -> {});
            var live = stores.chains().load(held.chain()).orElseThrow();
            allowInitialRead(stores.consumers(), held);
            when(held.tail().usesSampledModels()).thenReturn(true);
            switch (scenario) {
                case "ordinary" -> {
                    when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenReturn(Optional.empty());
                    unavailableReplicaLookup(f);
                }
                case "sibling" -> retainSourceLog(f, held, "other");
                case "unchanged" -> when(held.tail().differsFrom(anyMap())).thenReturn(false);
                case "replica" -> withReplica(f, live.captureId(), "input", true);
                case "shared", "resume", "extra-table" -> {
                    long readers = "shared".equals(scenario) ? 2 : 1;
                    var tables = "extra-table".equals(scenario) ? Set.of("orders", "quiet") : live.servingTables();
                    var resume = "resume".equals(scenario) ? new SourceResumeOverride("cut", live.epoch(), Instant.EPOCH) : null;
                    var chain = new SrsChainState(held.chain(), live.captureId(), live.retention(), live.epoch(),
                            tables, tables, 0, null, null, readers, readers, resume);
                    when(stores.chains().load(held.chain())).thenReturn(Optional.of(chain));
                    unavailableReplicaLookup(f);
                }
                default -> throw new AssertionError(scenario);
            }
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            restart.startCapture("flow", f.snapshot(), f.models());
            assertThat(restart.captureBindings().logged().get("input").snapshotEpoch()).isEqualTo(live.epoch());
            verify(stores.consumers(), never()).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(held.tail(), never()).close();
        }
    }

    private static void unavailableReplicaLookup(Fixture f) {
        var replicas = mock(NativeSrsReplicaCoordinator.class);
        when(replicas.retainsLog(anyString(), anyString())).thenThrow(
                new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "replica lookup"), null));
        f.coordinator.withReplicas(replicas);
    }

    @ParameterizedTest @ValueSource(strings = {"input", "other"})
    void aDisabledReplicaWithRetainedProgressKeepsTheSampledLog(String source) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var live = f.sources.srs(BUSINESS, () -> {}).chains().load(held.chain()).orElseThrow();
            var cache = withReplica(f, live.captureId(), source, false);
            when(cache.hasSrsReplicaControl(eq(BUSINESS), eq(live.captureId()), any())).thenReturn(true);
            prepareLiveChange(f, held, "input");
            when(held.tail().usesSampledModels()).thenReturn(true);
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            // A successor cannot take the binding of an existing replica, even after its writer drains.
            doThrow(new TapstateException(IoError.SRS_FULL_PREPARATION_UNPROVEN, Map.of("chain", held.chain()), null))
                    .when(consumers).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
            allowInitialRead(consumers, held);

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            restart.startCapture("flow", f.snapshot(), f.models());
            assertThat(restart.captureBindings().logged().get("input").snapshotEpoch()).isEqualTo(live.epoch());
            verify(consumers, never()).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(held.tail(), never()).close();
            verify(cache).hasSrsReplicaControl(eq(BUSINESS), eq(live.captureId()), any());
            verify(cache, never()).srsReplicaControls(any(), any());
        }
    }

    private static MongoCacheDomain withReplica(Fixture f, String capture, String source, boolean enabled) {
        return withReplica(f, capture, source, new AtomicBoolean(enabled));
    }

    private static MongoCacheDomain withReplica(Fixture f, String capture, String source, AtomicBoolean enabled) {
        var config = mock(MongoConfigurationDomain.class);
        var settings = mock(SrsReplicaSettingsStore.class);
        var identity = new SrsReplicaSettingsStore.Identity(source, capture, "db", "", "orders");
        var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("_id"));
        var saved = new SrsReplicaSettingsStore.Settings(identity, true, key, 1);
        var disabled = new SrsReplicaSettingsStore.Settings(identity, false, key, 1);
        when(config.srsReplicaSettings()).thenReturn(settings);
        when(settings.configured(source, capture)).thenAnswer(call -> List.of(enabled.get() ? saved : disabled));
        when(settings.enabled(source, capture)).thenAnswer(call -> enabled.get() ? List.of(saved) : List.of());
        var bound = mock(StorageRuntime.Bound.class);
        var cache = mock(MongoCacheDomain.class);
        when(bound.cache()).thenReturn(cache);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        f.coordinator.withReplicas(new NativeSrsReplicaCoordinator(config, bound, mock(ThreeLayerStorePort.class),
                mock(HazelcastInstance.class), f.connectors, () -> {}));
        return cache;
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aDeclaredChangeStillRequiresAnExclusiveProvenClear(boolean shared) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            prepareLiveChange(f, held, "input");
            if (shared) retainSourceLog(f, held, "other");
            else when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenReturn(Optional.empty());
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            clearInvocations(consumers);

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models()))
                    .isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(IoError.SRS_FULL_PREPARATION_UNPROVEN));
            verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
            verify(consumers, never()).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(held.tail(), never()).close();
        }
    }

    private static SrsFreshFullPreparation prepareSampledChange(Fixture f, OwnedShared held) {
        retainSourceLog(f, held, "input");
        held.run().stopCapture("flow", false);
        var full = prepareLiveChange(f, held, "input");
        when(held.tail().usesSampledModels()).thenReturn(true);
        return full;
    }

    @ParameterizedTest @ValueSource(strings = {"inspection", "control-read", "capture-authorization"})
    void aReplicaEnabledAfterInspectionPreventsPausingTheSampledTail(String phase) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var full = prepareSampledChange(f, held);
            var enabled = new AtomicBoolean();
            var capture = held.preparation().captureId();
            var cache = withReplica(f, capture, "input", enabled);
            if ("inspection".equals(phase)) {
                var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
                when(consumers.inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any())).thenAnswer(call -> {
                    enabled.set(true);
                    return full;
                });
            } else {
                when(cache.hasSrsReplicaControl(eq(BUSINESS), eq(capture), any())).thenReturn(false).thenAnswer(call -> {
                    if ("control-read".equals(phase)) enabled.set(true);
                    else duringCaptureAuthorization(f, () -> enabled.set(true));
                    return false;
                });
            }

            doThrow(new AssertionError("replacement snapshot opened with an enabled replica")).when(f.runtime)
                    .beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var failure = catchThrowable(() -> restart.startCapture("flow", f.snapshot(), f.models()));
            assertThat(enabled).isTrue();
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(f.runtime, never()).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            verify(held.tail(), never()).close();
            assertThat(failure).isInstanceOfSatisfying(TapstateException.class,
                    error -> assertThat(error.code()).isEqualTo(IoError.SRS_FULL_PREPARATION_UNPROVEN));
        }
    }

    private static void duringCaptureAuthorization(Fixture f, Runnable transition) {
        doAnswer(check -> {
            transition.run();
            return check.getArgument(1);
        }).when(f.authorization).requireCapture(any(), any());
    }

    private static void markOwnerLost(Object owner) {
        // lost() publishes this flag before acquiring the coordinator monitor.
        var ended = (AtomicBoolean) org.springframework.test.util.ReflectionTestUtils.getField(owner, "ended");
        ended.set(true);
    }

    @ParameterizedTest @ValueSource(strings = {"lost", "retry", "fenced", "retry-during-authorization",
            "lost-during-authorization", "lost-and-fenced", "pipeline-revoked"})
    void aChangedOwnerDuringTheFinalReplicaReadCannotPauseTheWriter(String transition) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var full = prepareSampledChange(f, held);
            var owner = ownerOf(f, held);
            var capture = held.preparation().captureId();
            var cache = withReplica(f, capture, "input", false);
            var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            var revoked = new TapstateException(io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED,
                    Map.of("pipeline", "flow"), null);
            when(cache.hasSrsReplicaControl(eq(BUSINESS), eq(capture), any())).thenReturn(false).thenAnswer(call -> {
                switch (transition) {
                    case "lost" -> markOwnerLost(owner);
                    case "retry" -> interruptStream(owner);
                    case "fenced" -> doThrow(fenced).when(f.authorization).requireCapture(any(), any());
                    case "retry-during-authorization" -> duringCaptureAuthorization(f, () -> interruptStream(owner));
                    case "lost-during-authorization" -> duringCaptureAuthorization(f, () -> markOwnerLost(owner));
                    case "lost-and-fenced" -> duringCaptureAuthorization(f, () -> {
                        markOwnerLost(owner);
                        throw fenced;
                    });
                    case "pipeline-revoked" -> duringCaptureAuthorization(f,
                            () -> doThrow(revoked).when(f.authorization).requireLocal(ORIGINAL));
                    default -> throw new AssertionError(transition);
                }
                return false;
            });
            doThrow(new AssertionError("snapshot started after the owner changed")).when(f.runtime)
                    .beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var failure = catchThrowable(() -> restart.startCapture("flow", f.snapshot(), f.models()));
            verify(cache, times(2)).hasSrsReplicaControl(eq(BUSINESS), eq(capture), any());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(f.runtime, never()).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            switch (transition) {
                case "fenced", "lost-and-fenced" -> assertThat(failure).isSameAs(fenced);
                case "pipeline-revoked" -> assertThat(failure).isSameAs(revoked);
                default -> assertThat(failure).isInstanceOf(RingNotOpenYet.class);
            }
        }
    }

    @ParameterizedTest @ValueSource(strings = {"settings", "pipeline", "capture", "retry"})
    void theFinalSettingsReadCannotMaskAChangedClaimOrAReadFailure(String transition) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var full = prepareSampledChange(f, held);
            var owner = ownerOf(f, held);
            var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "replica settings"), null);
            var revoked = new TapstateException(io.tapstate.runtime.engine.EngineError.EXECUTION_NOT_AUTHORIZED,
                    Map.of("pipeline", "flow"), null);
            var fenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            var replicas = mock(NativeSrsReplicaCoordinator.class);
            f.coordinator.withReplicas(replicas);
            when(replicas.enabledTables("input", held.preparation().captureId())).thenReturn(Set.of()).thenAnswer(call -> {
                switch (transition) {
                    case "settings" -> throw unavailable;
                    case "pipeline" -> doThrow(revoked).when(f.authorization).requireLocal(ORIGINAL);
                    case "capture" -> doThrow(fenced).when(f.authorization).requireCaptureLocal(eq(BUSINESS), any());
                    case "retry" -> interruptStream(owner);
                    default -> throw new AssertionError(transition);
                }
                return Set.of();
            });

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var failure = catchThrowable(() -> restart.startCapture("flow", f.snapshot(), f.models()));
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(f.runtime, never()).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            switch (transition) {
                case "settings" -> assertThat(failure).isSameAs(unavailable);
                case "pipeline" -> assertThat(failure).isSameAs(revoked);
                case "capture" -> assertThat(failure).isSameAs(fenced);
                default -> assertThat(failure).isInstanceOf(RingNotOpenYet.class);
            }
        }
    }

    @ParameterizedTest @ValueSource(strings = {"clear", "replica", "final-replica"})
    void aFailedLookupCannotStartASampledReaderOnTheOldModel(String lookup) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            prepareLiveChange(f, held, "input");
            when(held.tail().usesSampledModels()).thenReturn(true);
            var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", lookup + " lookup"), null);
            boolean afterInspection = "final-replica".equals(lookup);
            if ("clear".equals(lookup)) {
                when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenThrow(unavailable);
            } else {
                var capture = held.preparation().captureId();
                var cache = withReplica(f, capture, "input", false);
                var read = when(cache.hasSrsReplicaControl(eq(BUSINESS), eq(capture), any()));
                if (afterInspection) read.thenReturn(false).thenThrow(unavailable);
                else read.thenThrow(unavailable);
            }
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            clearInvocations(consumers);

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models())).isSameAs(unavailable);
            verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
            verify(consumers, times(afterInspection ? 1 : 0)).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
            verify(f.runtime, never()).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), any(), any(), any());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(held.tail(), never()).close();
        }
    }

    @Test void aCommittedReplacementReportsTheActualFailureClosingTheOldTail() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var full = prepareLiveChange(f, held, "input");
            var timeout = new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of("connector", "fixture", "detail", "stop timeout"), null);
            doThrow(timeout).doNothing().when(held.tail()).close();
            doAnswer(call -> {
                java.util.function.Consumer<SrsFreshFullReceipt> callback = call.getArgument(8);
                callback.accept(mock(SrsFreshFullReceipt.class));
                throw new AssertionError("no rows before retirement");
            }).when(f.runtime).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var desired = new InMemoryDesiredStore();
            var state = new InMemoryStateStore();
            var observations = new InMemoryObservationStore();
            var actuator = mock(LifecycleActuator.class, CALLS_REAL_METHODS);
            var startupFailure = new AtomicReference<RuntimeException>();
            doAnswer(call -> {
                try {
                    restart.startCapture("flow", f.snapshot(), f.models());
                    return null;
                } catch (RuntimeException failure) {
                    startupFailure.set(failure);
                    throw failure;
                }
            }).when(actuator).start("flow");
            var converger = new PipelineConverger(desired, state, actuator, Clock.systemUTC());
            desired.save(new DesiredState("flow", PipelineState.RUNNING, "rev-1"));
            new ConvergenceDriver(converger, desired, new ObservationPublisher(state, observations)).reconcile();
            var published = observations.read("flow").orElseThrow();
            assertThat(published.state()).isEqualTo(PipelineState.FAILED);
            assertThat(published.failure().code()).isEqualTo(ConnectorError.CAPTURE_FAILED.code());
            assertThat(startupFailure.get()).isSameAs(timeout);
            verify(held.tail(), atLeastOnce()).close();
        }
    }

    @Test void maintenanceOnTheSecondLiveSourcePreventsPausingItsAcknowledgements() throws Exception {
        secondOwnerChangesDuringRetirement("maintenance");
    }

    @ParameterizedTest @ValueSource(strings = {"lost", "retry"})
    void anUnavailableSecondOwnerLeavesTheNextReplacementForRetry(String transition) throws Exception {
        secondOwnerChangesDuringRetirement(transition);
    }

    private static CaptureReadRetry interruptStream(Object owner) {
        var retry = (CaptureReadRetry) org.springframework.test.util.ReflectionTestUtils.getField(owner, "retry");
        retry.interrupted(new io.tapstate.core.common.FailureFact(new TapstateException(ConnectorError.CAPTURE_FAILED,
                Map.of("connector", "fixture", "detail", "retryable interruption"), null)));
        return retry;
    }

    @Test void aDisabledReplicaWithoutAControlAllowsTheNewSampledModel() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            var full = prepareSampledChange(f, held);
            var capture = held.preparation().captureId();
            var cache = withReplica(f, capture, "input", false);
            publishLiveReplacement(f, held, full, () -> {});

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            restart.startCapture("flow", f.snapshot(), f.models());
            assertThat(restart.captureBindings().logged().get("input").snapshotEpoch()).isEqualTo(2);
            verify(cache, times(2)).hasSrsReplicaControl(eq(BUSINESS), eq(capture), any());
            verify(held.tail()).replaceOnPublication(full);
            verify(held.tail()).close();
        }
    }

    private static NativeSrsCaptureRunUnit.Tail publishLiveReplacement(Fixture f, OwnedShared held,
            SrsFreshFullPreparation full, Runnable onPublication) {
        var next = mock(NativeSrsCaptureRunUnit.Tail.class);
        when(next.health()).thenReturn(new CaptureHealth());
        doReturn(next).when(f.runtime).startTail(any(), any(), any(), any(), any(), any(), any(), anyBoolean());
        var progress = mock(SrsConsumerProgress.class);
        var model = new SrsModelKey(held.chain(), "orders", "cache", 2, 0);
        when(progress.snapshot()).thenReturn(new SrsSnapshotPin(2, "new-cut", Map.of("orders", model)));
        when(progress.ringDoneThrough()).thenReturn(Map.of("orders", 13L));
        var receipt = mock(SrsFreshFullReceipt.class);
        doReturn(full.originalChain()).when(receipt).chain();
        when(receipt.progress()).thenReturn(progress);
        doAnswer(call -> {
            onPublication.run();
            java.util.function.Consumer<SrsFreshFullReceipt> callback = call.getArgument(8);
            callback.accept(receipt);
            return healthyCaptureRun();
        }).when(f.runtime).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
        return next;
    }

    @Test void anInterruptionDuringPublicationCannotRetireTheSuccessor() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var port = mock(PdkCapturePort.class, RETURNS_SELF);
            var interrupted = new AtomicReference<java.util.function.Consumer<io.tapstate.core.common.FailureFact>>();
            doAnswer(call -> { interrupted.set(call.getArgument(0)); return port; })
                    .when(port).withStreamRecovery(any(), any(), any());
            f.portOverride.set(port);
            var held = ownedShared(f, true);
            var interruption = new io.tapstate.core.common.FailureFact(new TapstateException(ConnectorError.CAPTURE_FAILED,
                    Map.of("connector", "fixture", "detail", "retiring stream interrupted"), null));
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var full = prepareLiveChange(f, held, "input");
            var owner = ownerOf(f, held);
            var next = publishLiveReplacement(f, held, full, () -> interrupted.get().accept(interruption));
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            restart.startCapture("flow", f.snapshot(), f.models());
            verify(held.tail()).close();
            assertThat(restart.captureBindings().logged().get("input").snapshotEpoch()).isEqualTo(2);
            interrupted.get().accept(interruption);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintainOwner", owner);
            verify(next, never()).finishCheckpointing();
            verify(next, never()).close();
        }
    }

    @Test void changedDemandDuringAnEmptyProofReadDefersTheReader() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            prepareSampledChange(f, held);
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            clearInvocations(consumers);
            var owner = ownerOf(f, held);
            when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenAnswer(call -> {
                synchronized (f.coordinator) {
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(owner, "sourceDemandRemoved");
                }
                return Optional.empty();
            });
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var artifacts = f.snapshot();
            var models = f.models();
            assertThatThrownBy(() -> restart.startCapture("flow", artifacts, models)).isInstanceOf(RingNotOpenYet.class);
            verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
            verify(held.tail(), never()).replaceOnPublication(any());
        }
    }

    @Test void aTopologyFailureDuringTheClearLookupDefersTheSampledReader() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f);
            prepareSampledChange(f, held);
            var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
            clearInvocations(consumers);
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(ownerOf(f, held), "physical");
            var log = mock(SrsLogJob.class);
            var job = mock(com.hazelcast.jet.Job.class);
            var completion = new CompletableFuture<Void>();
            when(log.job()).thenReturn(job);
            when(job.getFuture()).thenReturn(completion);
            org.springframework.test.util.ReflectionTestUtils.setField(physical, "logJob", log);
            when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenAnswer(call -> {
                completion.completeExceptionally(new com.hazelcast.jet.core.TopologyChangedException());
                doThrow(new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null))
                        .when(held.tail()).usesSampledModels();
                return Optional.empty();
            });
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var artifacts = f.snapshot();
            var models = f.models();
            assertThatThrownBy(() -> restart.startCapture("flow", artifacts, models)).isInstanceOf(RingNotOpenYet.class);
            assertThat(completion).isCompletedExceptionally();
            verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(f.runtime, never()).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), any(), any(), any());
        }
    }

    private static PipelineCaptureCoordinator startIndependentPipeline(Fixture f) {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "peer", 11);
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION,
                "peer"), OWNER, 5, 6, 1);
        var peer = new ExecutionFence(scope, claim);
        when(f.authorization.require(peer)).thenReturn(claim);
        when(f.authorization.authorized(peer)).thenReturn(true);
        f.memory.artifacts().create(new PipelineResource("peer", null, List.of(), null, null, null, null, null));
        var run = f.coordinator.forRun(scope, claim, peer);
        run.startCapture("peer", f.snapshot(), SourceModelSnapshot.capture("peer", List.of(), f.memory.schemas()));
        return run;
    }

    @ParameterizedTest @ValueSource(strings = {"clear", "control", "inspection", "authorization", "settings"})
    void replacementReadsLeaveAnotherPipelineAvailable(String phase) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC); var calls = Executors.newFixedThreadPool(2)) {
            var held = ownedShared(f);
            prepareSampledChange(f, held);
            var peer = startIndependentPipeline(f);
            var bindings = peer.captureBindings();
            var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", phase), null);
            var replicas = mock(NativeSrsReplicaCoordinator.class);
            f.coordinator.withReplicas(replicas);
            org.mockito.stubbing.Answer<Object> blocked = call -> {
                entered.countDown();
                if (!release.await(8, TimeUnit.SECONDS)) throw new AssertionError("lookup was not released");
                throw unavailable;
            };
            switch (phase) {
                case "clear" -> doAnswer(blocked).when(f.completedFull).find(eq(SCOPE), any(), anyMap());
                case "control" -> doReturn(false).doAnswer(blocked).when(replicas).retainsLog(any(), any());
                case "inspection" -> {
                    var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
                    doAnswer(blocked).when(consumers).inspectLiveFreshFull(any(), any(), anyLong(), any(), any(), any());
                }
                case "authorization" -> when(replicas.retainsLog(any(), any())).thenReturn(false).thenAnswer(call -> {
                    doAnswer(blocked).when(f.authorization).requireCapture(any(), any());
                    return false;
                });
                case "settings" -> doReturn(Set.of()).doAnswer(blocked).when(replicas).enabledTables(any(), any());
                default -> throw new AssertionError(phase);
            }
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var start = calls.submit(() -> catchThrowable(() -> restart.startCapture("flow", f.snapshot(), f.models())));
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(calls.submit(peer::captureBindings).get(2, TimeUnit.SECONDS)).isSameAs(bindings);
            } finally {
                release.countDown();
            }
            assertThat(start.get(3, TimeUnit.SECONDS)).isSameAs(unavailable);
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(f.runtime, never()).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), any(), any(), any());
        }
    }

    @Test void aTopologyFailureDefersTheClearedReaderBeforeInspectingTheClosedWriter() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            prepareLiveChange(f, held, "input");
            var physical = org.springframework.test.util.ReflectionTestUtils.getField(ownerOf(f, held), "physical");
            var log = mock(SrsLogJob.class);
            var job = mock(com.hazelcast.jet.Job.class);
            when(log.job()).thenReturn(job);
            when(job.getFuture()).thenReturn(CompletableFuture.failedFuture(new com.hazelcast.jet.core.TopologyChangedException()));
            org.springframework.test.util.ReflectionTestUtils.setField(physical, "logJob", log);
            doThrow(new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null))
                    .when(held.tail()).differsFrom(anyMap());

            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models())).isInstanceOf(RingNotOpenYet.class);
            verify(held.tail(), never()).differsFrom(anyMap());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(log, never()).stop();
        }
    }

    @Test void aRecoveringStreamDefersTheClearedReaderBeforeInspection() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var held = ownedShared(f);
            retainSourceLog(f, held, "input");
            held.run().stopCapture("flow", false);
            var full = prepareLiveChange(f, held, "input");
            var retry = interruptStream(ownerOf(f, held));
            doAnswer(call -> {
                if (retry.waiting()) throw new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
                return true;
            }).when(held.tail()).differsFrom(anyMap());
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models())).isInstanceOf(RingNotOpenYet.class);
            verify(held.tail(), never()).differsFrom(anyMap());
            verify(held.tail(), never()).replaceOnPublication(any());
            verify(held.tail(), never()).close();
            retry.recovered();
            var boundary = new TapstateException(IoError.SRS_FULL_PREPARATION_UNPROVEN, Map.of("chain", held.chain()), null);
            doThrow(boundary).when(f.runtime).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(full), any(), any());
            assertThatThrownBy(() -> restart.startCapture("flow", f.snapshot(), f.models())).isSameAs(boundary);
            verify(held.tail()).replaceOnPublication(full);
            verify(held.tail()).cancelReplacement(full);
        }
    }

    private static void secondOwnerChangesDuringRetirement(String transition) throws Exception {
        try (var f = new Fixture(List.of("changed", "input"), 8, ReadMode.SNAPSHOT_AND_CDC);
                var calls = Executors.newSingleThreadExecutor()) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();
            var changed = new SourceResource("changed", null, "fixture", f.source.config(), SourceMode.CDC,
                    f.source.tables(), new Srs("changed", null, null, null, true), null);
            f.memory.artifacts().save(changed);
            f.definitions.set(0, changed);
            var second = ownedShared(f, false, ignored -> {}, () -> {});
            var first = prepareMismatchedTail(f, "changed",
                    SourceCaptureIdentity.pipelineShared("fixture", Map.of(), "changed", Map.of()));
            first.run().startCapture("flow", f.snapshot(), f.models());
            retainSourceLog(f, first, "changed");
            retainSourceLog(f, second, "input");
            first.run().stopCapture("flow", false);
            var initial = prepareLiveChange(f, first, "changed");
            var next = prepareLiveChange(f, second, "input");
            var owner = ownerOf(f, second);
            var cleaningUp = new CountDownLatch(1);
            doAnswer(call -> {
                if (!(call.getArgument(0) instanceof NativeSrsCaptureRunUnit.RetainedTailOpening)) cleaningUp.countDown();
                return null;
            }).when(f.runtime).stopOpenings(any());
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            doAnswer(call -> {
                if (transition.equals("lost")) {
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "lost", owner);
                    entered.countDown();
                    return null;
                }
                if (transition.equals("retry")) {
                    interruptStream(owner);
                    entered.countDown();
                    return null;
                }
                synchronized (f.coordinator) {
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "scheduleOwnerOperation", owner,
                            (Runnable) () -> {
                                entered.countDown();
                                try { assertThat(release.await(8, TimeUnit.SECONDS)).isTrue(); }
                                catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new AssertionError(e); }
                            });
                }
                return null;
            }).when(first.tail()).close();
            doAnswer(call -> {
                var receipt = mock(SrsFreshFullReceipt.class);
                doReturn(initial.originalChain()).when(receipt).chain();
                var progress = mock(SrsConsumerProgress.class);
                var pin = mock(SrsSnapshotPin.class);
                when(pin.snapshotEpoch()).thenReturn(2L);
                when(progress.snapshot()).thenReturn(pin);
                when(progress.ringDoneThrough()).thenReturn(Map.of("orders", 13L));
                when(receipt.progress()).thenReturn(progress);
                java.util.function.Consumer<SrsFreshFullReceipt> callback = call.getArgument(8);
                callback.accept(receipt);
                return healthyCaptureRun();
            }).when(f.runtime).beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(initial), any(), any());
            doThrow(new AssertionError("second source started while reserved")).when(f.runtime)
                    .beginSnapshot(any(), any(), eq(2L), any(), any(), any(), eq(next), any(), any());
            var restart = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            var start = calls.submit(() -> restart.startCapture("flow", f.snapshot(), f.models()));
            try {
                if (!entered.await(3, TimeUnit.SECONDS)) start.get(1, TimeUnit.SECONDS);
                assertThat(cleaningUp.await(3, TimeUnit.SECONDS)).isTrue();
            } finally { release.countDown(); }
            verify(second.tail(), never()).replaceOnPublication(any());
            assertThatThrownBy(() -> start.get(4, TimeUnit.SECONDS)).hasCauseInstanceOf(RingNotOpenYet.class);
        }
    }

    @Test void aReplacementFreshFullCallbackKeepsItsCanonicalIdentityInThePublishedCaptureBinding() {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = prepareMismatchedTail(f, "input", SHARED_CHAIN);
            held.run().startCapture("flow", f.snapshot(), f.models());
            var binding = held.run().captureBindings().logged().get("input");
            assertThat(binding.canonicalChainId()).isEqualTo(SHARED_CHAIN);
            assertThat(binding.run().miningChainId()).isEqualTo(held.chain());
            assertThat(binding.run().scope()).isEqualTo(SCOPE);
            assertThat(binding.snapshotEpoch()).isEqualTo(2);
            assertThat(binding.recoveryAfter()).containsExactly(Map.entry("orders", 13L));
            verify(f.runtime, times(2)).startTail(eq(BUSINESS), any(), eq(WorkloadClaimFence.from(held.claim())),
                    any(), any(), any(), any(), eq(true));
        }
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aFencedOpeningRetiresOnlyAnUnneededReplacementTail(boolean demanded) {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var fenced = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            var held = prepareMismatchedTail(f, "input", SHARED_CHAIN, () -> { throw fenced; });
            if (demanded) {
                var capture = held.preparation().captureId();
                doAnswer(call -> {
                    retainSourceLog(f, held, "input");
                    return held.tail();
                }).when(f.runtime).startTail(eq(BUSINESS), argThat(chain -> chain != null
                        && chain.captureId().equals(capture) && chain.pendingFreshFull() != null),
                        eq(WorkloadClaimFence.from(held.claim())), any(), any(), any(), any(), anyBoolean());
            }
            assertThatThrownBy(() -> held.run().startCapture("flow", f.snapshot(), f.models())).isSameAs(fenced);
            verify(f.runtime, times(2)).startTail(eq(BUSINESS), any(), eq(WorkloadClaimFence.from(held.claim())),
                    any(), any(), any(), any(), eq(true));
            verify(held.tail(), times(demanded ? 0 : 1)).close();
            verify(f.ownership, times(demanded ? 0 : 1)).release(held.claim());
        }
    }

    private static OwnedShared prepareMismatchedTail(Fixture f, String binding, String canonical) {
        return prepareMismatchedTail(f, binding, canonical, () -> {});
    }

    private static OwnedShared prepareMismatchedTail(Fixture f, String binding, String canonical, Runnable afterTail) {
        String physical="srs-recovery-"+"c".repeat(64),captureId=SourceCaptureIdentity.sharedCapture(canonical);
        var prepared=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,physical,captureId,
                SourceCaptureIdentity.physical(f.source.connector(),f.source.config()),UUID.randomUUID().toString(),canonical,UUID.randomUUID().toString());
        var capture=new WorkloadClaim(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,captureId),OWNER,4,2,1,Instant.now().plusSeconds(60));
        var context=new SrsConsumerContext(new SrsConsumerKey(physical,"flow",binding),7);
        var membership=new SrsConsumerMembership(context,1,false,Set.of("orders"),PIPELINE);
        var oldModel=new SrsModelKey(physical,"orders","cache",1,0);
        var checkpoint=new SrsCaptureCheckpoint(new ChainPosition(new SourceOrder(1,13),"fixed-cut"),Map.of("orders",new SrsTableCheckpoint(oldModel,13)));
        var originalChain=new SrsChainState(physical,captureId,"1h",1,Set.of("orders"),Set.of("orders"),1,checkpoint,Instant.EPOCH,1,1);
        var openedChain=new SrsChainState(physical,captureId,"1h",2,Set.of("orders"),Set.of("orders"),1,checkpoint,Instant.EPOCH,1,1);
        var cursor=new ConsumerOffset(context.key().consumerId(),Map.of("orders",13L),null,List.of(),null,0,Map.of(),ConsumerProgressKind.SRS);
        var retained=new SrsConsumerProgress(context,1,1,cursor,null);
        var stores = f.sources.srs(BUSINESS, () -> {});
        var consumers = stores.consumers();
        var chains = stores.chains();
        doReturn(new CaptureCreationResult.AlreadyIssued(prepared)).when(f.configuration)
                .issueFirstCreate(argThat(request -> request != null && binding.equals(request.sourceId())));
        when(f.configuration.inspectSharedHistory(eq(prepared),anyString(),anyString(),anyString(),anyString())).thenReturn(new CaptureSharedHistory(prepared,true));
        when(f.cache.load(prepared)).thenReturn(new CaptureCacheState(prepared,WorkloadClaimFence.from(capture),Optional.of(originalChain)));
        org.mockito.Mockito.doAnswer(call -> f.ownership.acquire(call.getArgument(0))).when(f.ownership).acquireInitial(any());
        when(f.ownership.acquire(new CaptureId(captureId))).thenReturn(new CaptureOwnership.Permit(true,capture));
        when(consumers.find(context.key())).thenReturn(Optional.of(membership));
        when(consumers.progress(context)).thenReturn(Optional.of(retained));
        when(consumers.attached(physical)).thenReturn(new SrsConsumerTopology(BUSINESS,physical,1,List.of(membership)));
        var current=new AtomicReference<>(originalChain);
        when(chains.load(physical)).thenAnswer(ignored -> Optional.of(current.get()));
        when(chains.requestTables(eq(physical),anySet(),any())).thenAnswer(ignored -> current.get());
        when(chains.openEpoch(eq(physical),eq(1L),any())).thenAnswer(ignored -> {current.set(openedChain);return OptionalLong.of(2);});
        when(chains.publishServingTables(eq(physical),eq(2L),anySet(),any())).thenReturn(true);
        var completed=mock(CompletedPipelineFull.class);
        when(f.completedFull.find(eq(SCOPE),any(),anyMap())).thenReturn(Optional.of(completed));
        var full=mock(SrsFreshFullPreparation.class);when(full.originalChain()).thenReturn(openedChain);
        when(consumers.inspectFreshFull(eq(completed),any(),eq(1L),any(),eq(WorkloadClaimFence.from(capture)))).thenReturn(full);
        var origin=new SrsFreshFullOrigin("clear-full",SCOPE,"full-preparation","a".repeat(64),binding);
        var nextModel=new SrsModelKey(physical,"orders","cache",2,0);
        var pending=new SrsFreshFull(origin,2,Map.of("orders",nextModel));
        var published=new SrsChainState(physical,captureId,"1h",2,Set.of("orders"),Set.of("orders"),1,checkpoint,Instant.EPOCH,1,1,
                new SourceResumeOverride("fixed-cut",1,Instant.EPOCH),pending);
        var nextCursor=new ConsumerOffset(context.key().consumerId(),Map.of("orders",13L),null,List.of(),"fixed-cut",2,Map.of(),ConsumerProgressKind.SRS);
        var progress=new SrsConsumerProgress(context,1,2,nextCursor,new SrsSnapshotPin(2,"fixed-cut",Map.of("orders",nextModel)),null,Map.of("orders",13L));
        var receipt=new SrsFreshFullReceipt(published,progress);
        var mismatch=mock(SrsBaselineModelMismatch.class);when(mismatch.chainId()).thenReturn(physical);when(mismatch.getSuppressed()).thenReturn(new Throwable[0]);
        var tail=mock(NativeSrsCaptureRunUnit.Tail.class);when(tail.health()).thenReturn(new CaptureHealth());
        doThrow(mismatch).doReturn(tail).when(f.runtime).startTail(any(),any(),eq(WorkloadClaimFence.from(capture)),any(),any(),any(),any(),anyBoolean());
        doNothing().when(f.runtime).retain(any(),anyString(),any(),any());
        doAnswer(call -> {
            Runnable guard=call.getArgument(5);guard.run();
            java.util.function.Consumer<SrsFreshFullReceipt> callback=call.getArgument(8);callback.accept(receipt);
            afterTail.run();
            return healthyCaptureRun();
        }).when(f.runtime).beginSnapshot(any(),any(),eq(2L),any(),any(),any(),eq(full),any(),any());
        return new OwnedShared(f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL), capture, tail, physical, prepared);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void maintenanceDuringMismatchCloseLeavesTheNextClaimForStartupOrCleanup(boolean abandon) throws Exception {
        try (var f = new Fixture(List.of("changed", "input"), 8, ReadMode.SNAPSHOT_AND_CDC);
                var calls = Executors.newSingleThreadExecutor()) {
            var timer = (ScheduledExecutorService) org.springframework.test.util.ReflectionTestUtils
                    .getField(f.coordinator, "maintenance");
            timer.shutdownNow();
            assertThat(timer.awaitTermination(3, TimeUnit.SECONDS)).isTrue();

            var changed = new SourceResource("changed", null, "fixture", f.source.config(), SourceMode.CDC,
                    f.source.tables(), new Srs("changed", null, null, null, true), null);
            f.memory.artifacts().save(changed);
            f.definitions.set(0, changed);
            var next = ownedShared(f, false, ignored -> {}, () -> {});
            var first = prepareMismatchedTail(f, "changed",
                    SourceCaptureIdentity.pipelineShared("fixture", Map.of(), "changed", Map.of()));
            var peer = retainForPeer(f, next, PipelineState.RUNNING);
            if (abandon) {
                when(f.completedFull.find(eq(SCOPE), any(), anyMap())).thenReturn(Optional.empty());
            }

            var closing = new CountDownLatch(1);
            var resume = new CountDownLatch(1);
            doAnswer(call -> {
                closing.countDown();
                assertThat(resume.await(10, TimeUnit.SECONDS)).isTrue();
                return null;
            }).doNothing().when(f.runtime).stopOpenings(any());

            var run = first.run();
            var start = calls.submit(() -> run.startCapture("flow", f.snapshot(), f.models()));
            try {
                assertThat(closing.await(5, TimeUnit.SECONDS)).isTrue();
                synchronized (f.coordinator) {
                    var owner = ownerOf(f, next);
                    assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "opener")).isNull();
                    org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
                    assertThat(org.springframework.test.util.ReflectionTestUtils.getField(owner, "operationAttempt"))
                            .as("maintenance must leave the unbound second owner to its opening session").isNull();
                }
                verify(f.ownership, never()).release(next.claim());
            } finally {
                resume.countDown();
            }
            if (abandon) {
                assertThatThrownBy(() -> start.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(SrsBaselineModelMismatch.class);
                assertThat(run.isCapturing("flow")).isFalse();
                verify(f.pipelines, atLeastOnce()).pipelineStates(peer.scope());
                verify(f.ownership, never()).release(next.claim());
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
                verify(f.ownership, timeout(3000)).release(next.claim());
            } else {
                start.get(5, TimeUnit.SECONDS);
                assertThat(run.captureBindings().logged()).containsKeys("changed", "input");
                verify(f.runtime).startTail(eq(BUSINESS), any(), eq(WorkloadClaimFence.from(next.claim())),
                        any(), any(), any(), any(), anyBoolean());
                verify(f.ownership, never()).release(next.claim());
            }
        }
    }

    @Test void maintenanceReleasesAnUnboundClaimWhileFailedStartupCleanupIsPending() throws Exception {
        try (var f = new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var held = ownedShared(f, false, ignored -> {}, () -> {});
            var opening = new IllegalStateException("shared history unavailable");
            var cleanup = new IllegalStateException("cleanup interrupted before detaching the session");
            doThrow(opening).when(f.configuration).inspectSharedHistory(eq(held.preparation()),
                    anyString(), anyString(), anyString(), anyString());
            doThrow(cleanup).doNothing().when(f.boundedLoads).forget(ORIGINAL);

            assertThatThrownBy(() -> held.run().startCapture("flow", f.snapshot(), f.models()))
                    .isSameAs(opening).hasSuppressedException(cleanup);
            assertThat(held.run().isCapturing("flow")).isTrue();
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "maintenanceTick");
            awaitOwnerOperations(f);
            verify(f.ownership).release(held.claim());

            held.run().stopCapture("flow", false);
            assertThat(held.run().isCapturing("flow")).isFalse();
            verify(f.ownership, times(1)).release(held.claim());
        }
    }

    private static ExecutionFence retainForPeer(Fixture f, OwnedShared held, PipelineState state) {
        var peer = new PipelineIntentScope("cluster", 1, "cache", "peer", 11);
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "peer"),
                new WorkloadOwner("peer-node", "peer-boot"), 5, 6, 1);
        var context = new SrsConsumerContext(new SrsConsumerKey(held.chain(), "peer", "input"), 11);
        var consumers = f.sources.srs(BUSINESS, () -> {}).consumers();
        var members = new ArrayList<>(consumers.attached(held.chain()).consumers());
        members.add(new SrsConsumerMembership(context, 1, false, Set.of("orders"), claim));
        when(consumers.attached(held.chain())).thenReturn(new SrsConsumerTopology(BUSINESS, held.chain(), 2, members));
        var states = new InMemoryStorePort().state();
        states.create("peer", StateJson.of(state), Instant.EPOCH);
        when(f.pipelines.pipelineStates(peer)).thenReturn(states);
        var original = new ExecutionFence(peer, claim);
        when(f.authorization.authorized(original)).thenReturn(true);
        return original;
    }

    @Test void aReservedTrustedMappingRefusesBeforeTakingCaptureOwnershipOrOpeningPorts() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            when(f.configuration.issueFirstCreate(any())).thenThrow(new TapstateException(IoError.CAPTURE_STATE_REBUILD_REQUIRED,Map.of("capture","canonical"),null));
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow",f.snapshot(),f.models())).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.CAPTURE_STATE_REBUILD_REQUIRED));
            verifyNoInteractions(f.ownership);assertThat(f.opened).hasValue(0);verify(f.cache,never()).load(any());
            assertThat(run.isCapturing("flow")).isFalse();
        }
    }

    @Test void aPreparedReplacementForAnotherCanonicalSourceRefusesBeforeCaptureOwnership() {
        try(var f=new Fixture(ReadMode.SNAPSHOT_AND_CDC)) {
            var prepared=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,"srs-recovery-"+"b".repeat(64),"foreign-capture",
                    SourceCaptureIdentity.physical(f.source.connector(),f.source.config()),UUID.randomUUID().toString(),"foreign-canonical",UUID.randomUUID().toString());
            var claim=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,prepared.captureId()),OWNER,1,0,1);
            var chain=new SrsChainState(prepared.chainId(),prepared.captureId(),"1h",1,Set.of("orders"),Set.of("orders"),0,null,null,1,1);
            var cached=new CaptureCacheState(prepared,claim,Optional.of(chain));
            when(f.configuration.issueFirstCreate(any())).thenReturn(new CaptureCreationResult.AlreadyIssued(prepared));
            when(f.cache.load(prepared)).thenReturn(cached);
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);
            assertThatThrownBy(() -> run.startCapture("flow",f.snapshot(),f.models())).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
            verifyNoInteractions(f.ownership);assertThat(f.opened).hasValue(0);assertThat(run.isCapturing("flow")).isFalse();
        }
    }

    /** Holds the reader inside next() until the explicit closer has consumed the one-shot failure. */
    private static final class PausedRead implements AutoCloseable {
        final CountDownLatch entered=new CountDownLatch(1),resume=new CountDownLatch(1);
        final AtomicReference<Thread> closer=new AtomicReference<>();
        void beforeRow(int row) {
            if(row!=2)return;
            entered.countDown();
            try {if(!resume.await(3,TimeUnit.SECONDS))throw new AssertionError("reader pause was not released");}
            catch(InterruptedException interrupted) {Thread.currentThread().interrupt();throw new AssertionError(interrupted);}
        }
        void awaitEntered() throws InterruptedException {assertThat(entered.await(3,TimeUnit.SECONDS)).isTrue();}
        void closed() {closer.compareAndSet(null,Thread.currentThread());close();}
        @Override public void close() {resume.countDown();}
    }
    private static final class Port implements CapturePort,SnapshotOnlyCapture {
        final String source; final Runnable guard; final AtomicInteger closed,read; final int count; final AtomicReference<Throwable> closeFailure;
        final PausedRead pausedRead;
        Port(String source,Runnable guard,AtomicInteger closed,AtomicInteger read,int count,AtomicReference<Throwable> closeFailure,PausedRead pausedRead) {
            this.source=source;this.guard=guard;this.closed=closed;this.read=read;this.count=count;this.closeFailure=closeFailure;this.pausedRead=pausedRead;
        }
        public CaptureBatch snapshotOnly(CaptureConfig config) {
            guard.run(); var rows=java.util.stream.IntStream.range(0,count).mapToObj(i -> Envelope.read(1,"orders",Map.of("source",source,"id",i),null)).iterator(); var ended=new AtomicBoolean();
            return new CaptureBatch() {
                public boolean hasNext() { guard.run(); return rows.hasNext(); }
                public Envelope next() { guard.run();int row=read.incrementAndGet();if(pausedRead!=null)pausedRead.beforeRow(row);return rows.next(); }
                public Optional<SourcePosition> seam() { throw new AssertionError("bounded reads have no seam"); }
                public void close() { if(ended.compareAndSet(false,true)) {
                    try {closed.incrementAndGet();var failure=closeFailure.get();if(failure instanceof RuntimeException runtime)throw runtime;if(failure instanceof Error error)throw error;}
                    finally {if(pausedRead!=null)pausedRead.closed();}
                } }
            };
        }
        public CaptureBatch snapshot(CaptureConfig config) { throw new AssertionError(); }
        public Subscription cdc(CaptureConfig config,CaptureStart start,CaptureListener listener) { throw new AssertionError(); }
        public ConnectionReport testConnection(CaptureConfig config) { throw new AssertionError(); }
        public DiscoveredSchema discoverSchema(CaptureConfig config) { throw new AssertionError(); }
    }
    @Test void aCompletedSnapshotCannotReuseTheOpeningModelForALateCallback() {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10), "mongodb")) {
            f.remainingTables = List.of();
            var table = new SourceTable("orders", List.of(new SourceField("sample", "INT32")), List.of(), List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input", f.source.connector(), 1L, new SourceModel(List.of(table))));
            var run = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
            run.startCapture("flow", f.snapshot(), f.models());
            var request = f.preparation.get().request();
            assertThatThrownBy(() -> f.snapshotCallback.get().prepare(request,
                    new SourcePosition("late"), Map.of("orders", table)))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(IoError.SRS_FULL_PREPARATION_UNPROVEN));
            verify(f.preparation.get(), never()).prepare(any(), any(), anyMap(), any());
        }
    }

    @ParameterizedTest @ValueSource(booleans={false,true})
    void snapshotCallbacksUseTheVerifiedSourcePolicyWithoutChangingTheFrozenModel(boolean sampled) {
        try(var f=new Fixture(List.of("input"),8,ReadMode.SNAPSHOT_AND_CDC,Duration.ofSeconds(10),sampled?"mongodb":"fixture")) {
            var frozen=new SourceTable("orders",List.of(new SourceField("old-sample","STRING(100)")),List.of(),List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input",f.source.connector(),1L,new SourceModel(List.of(frozen))));
            var run=f.coordinator.forRun(SCOPE,PIPELINE,ORIGINAL);run.startCapture("flow",f.snapshot(),f.models());
            var request=f.preparation.get().request();var seam=new SourcePosition("current-sample");
            var observed=Map.of("orders",new SourceTable("orders",List.of(new SourceField("new-sample","INT32")),List.of(),List.of()));
            if(sampled) {
                f.snapshotCallback.get().prepare(request,seam,observed);
                verify(f.preparation.get()).prepare(request,seam,observed,SourceModelComparison.SAMPLED_DOCUMENT);
            } else {
                assertThatThrownBy(() -> f.snapshotCallback.get().prepare(request,seam,observed))
                        .isInstanceOfSatisfying(TapstateException.class,error -> assertThat(error.code()).isEqualTo(IoError.SRS_FULL_PREPARATION_UNPROVEN));
                verify(f.preparation.get(),never()).prepare(any(),any(),anyMap(),any());
            }
            assertThat(f.models().model(f.source).tables()).containsExactly(frozen);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void planningDistinguishesKeyReuseFromAnInvalidReservation(boolean invalid) {
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10),
                "mongodb", stores, true, false)) {
            when(f.sources.srs(any(), any())).thenReturn(stores);
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var canonical = PipelineSourceConfig.chain(pipeline, f.source);
            var capture = SourceCaptureIdentity.sharedCapture(canonical);
            var other = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS,
                    invalid ? "mck-other" : canonical, capture,
                    SourceCaptureIdentity.physical("mongodb", Map.of("database", "archive", "preImage", true)),
                    UUID.randomUUID().toString());
            when(f.configuration.read(BUSINESS, capture)).thenReturn(Optional.of(other));
            var pass = mock(PipelineConvergencePass.class);
            when(pass.scope()).thenReturn(SCOPE);
            assertThatThrownBy(() -> f.coordinator.retainedPlanningModels(pass, f.snapshot(), f.models(), guard -> false))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(invalid ? IoError.PIPELINE_INTENT_FENCED : IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                        if (!invalid) assertThat(failure.args()).isEqualTo(Map.of("source", "input", "capture", capture, "pipelines", "flow"));
                    });
            verify(f.configuration, never()).inspectSharedOrigin(any(), anyString(), anyString(), anyString(), anyString());
        }
    }

    @Test void retainedPlanningWaitsOnlyForTheSameReservedFirstOrigin() {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10), "mongodb")) {
            var captureId = SourceCaptureIdentity.sharedCapture(SHARED_CHAIN);
            var prepared = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, SHARED_CHAIN, captureId,
                    SourceCaptureIdentity.physical(f.source.connector(), f.source.config()), UUID.randomUUID().toString());
            var pass = mock(PipelineConvergencePass.class);
            when(pass.scope()).thenReturn(SCOPE);
            var guarded = mock(CaptureStatePreparations.class);
            when(f.configuration.guardedBy(any())).thenReturn(guarded);
            when(f.configuration.read(BUSINESS, captureId)).thenReturn(Optional.of(prepared));
            when(guarded.read(BUSINESS, captureId)).thenReturn(Optional.of(prepared));
            var artifacts = f.snapshot();
            var discovered = f.models();
            Runnable inspect = () -> f.coordinator.retainedPlanningModels(pass, artifacts, discovered, guard -> false);

            assertThatThrownBy(inspect::run).isInstanceOf(PipelineConnectorExecutions.OriginPending.class);

            when(guarded.read(BUSINESS, captureId)).thenReturn(Optional.empty());
            assertThatThrownBy(inspect::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));

            var owner = PipelineConnectorExecutions.chainOwner(SCOPE, SHARED_CHAIN);
            when(f.notes.open(owner)).thenReturn(new RequiredNoteScope(owner, 2));
            when(guarded.read(BUSINESS, captureId)).thenReturn(Optional.of(prepared));
            assertThatThrownBy(inspect::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.NOTE_SCOPE_UNAVAILABLE));

            var originalFailure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
            when(f.configuration.inspectSharedOrigin(eq(BUSINESS), eq("input"), anyString(), anyString(), anyString()))
                    .thenThrow(originalFailure);
            assertThatThrownBy(inspect::run).isSameAs(originalFailure);
        }
    }

    @Test void planningCanRetryWhenTheOriginPublishedBetweenTheEmptyReadAndExpiryDecision() {
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10), "mongodb")) {
            var captureId = SourceCaptureIdentity.sharedCapture(SHARED_CHAIN);
            var prepared = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, SHARED_CHAIN, captureId,
                    SourceCaptureIdentity.physical(f.source.connector(), f.source.config()), UUID.randomUUID().toString());
            when(f.configuration.guardedBy(any())).thenReturn(f.configuration);
            when(f.configuration.read(BUSINESS, captureId)).thenReturn(Optional.of(prepared));

            var pass = mock(PipelineConvergencePass.class);
            when(pass.scope()).thenReturn(SCOPE);
            var intent = mock(PipelineIntentSnapshot.class);
            when(intent.scope()).thenReturn(SCOPE);
            var intentStore = mock(PipelineIntentStore.class);
            when(intentStore.guardedBy(any())).thenReturn(intentStore);
            var elapsed = new AtomicLong();
            var captureWait = Duration.ofSeconds(30);
            var executions = new PipelineConnectorExecutions(intentStore, f.configuration, f.notes, f.sources,
                    f.connectors, ignored -> false, captureWait, elapsed::get);
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, SHARED_CHAIN), 1);
            var origin = ConnectorNoteOrigin.capture("mongodb", "a".repeat(64), f.source.config());
            var published = new AtomicReference<RequiredNoteOrigin>();
            when(f.configuration.inspectSharedOrigin(eq(BUSINESS), eq("input"), anyString(), anyString(), anyString()))
                    .thenAnswer(call -> Optional.ofNullable(published.get()));
            when(f.notes.originIfPresent(token)).thenAnswer(call -> Optional.ofNullable(published.get()));
            when(f.connectors.resolveRetained(f.notes, token, origin)).thenCallRealMethod();
            var srs = f.sources.srs(BUSINESS, () -> {});
            when(srs.consumers().find(f.streamingContext.key())).thenReturn(Optional.empty());

            var artifacts = f.snapshot();
            var discovered = f.models();
            Runnable plan = () -> f.coordinator.retainedPlanningModels(pass, artifacts, discovered, guard -> false);
            Runnable converge = () -> {
                try {
                    plan.run();
                } catch (PipelineConnectorExecutions.OriginPending pending) {
                    throw executions.waitForPlanningOrigin(intent, pending, () -> {});
                }
            };
            when(intentStore.loadForActuation(SCOPE.pipelineId())).thenReturn(Optional.of(intent));
            assertThatThrownBy(converge::run).isInstanceOf(RingNotOpenYet.class);

            elapsed.set(captureWait.toNanos() - 1);
            when(intentStore.loadForActuation(SCOPE.pipelineId())).thenAnswer(call -> {
                published.set(origin);
                elapsed.incrementAndGet();
                return Optional.of(intent);
            });
            assertThatThrownBy(converge::run).isInstanceOf(RingNotOpenYet.class);
            plan.run();
            verify(f.connectors).resolveRetained(f.notes, token, origin);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "false,false,false,false", "true,false,false,false",
            "false,true,false,false", "true,true,false,false", "false,true,false,true", "true,true,false,true",
            "false,true,true,false", "true,true,true,false", "false,true,true,true", "true,true,true,true"})
    void replacementWaitRetiresOnlyAProvenFirstAttachment(boolean existing, boolean restart, boolean withSync, boolean stop) {
        try (var f = new Fixture(ReadMode.CDC_ONLY)) {
            var intents = mock(PipelineIntentStore.class);
            var bindings = mock(ConnectorBindingStore.class);
            when(intents.guardedBy(any())).thenReturn(intents);
            when(intents.connectorBindings()).thenReturn(bindings);
            var sink = new ConnectorRunBindings.Binding("output", PipelineNode.Purpose.SYNC, f.source.connector(), "1.0",
                    "a".repeat(64), new RequiredNoteScope(RequiredNoteOwner.forNode(1, new PipelineNode("flow", "output"),
                            PipelineNode.Purpose.SYNC, SCOPE.stateGeneration()), 1), null, null);
            var pending = new ConnectorRunBindings.Handoff(2, ConnectorRunBindings.Phase.PREPARED, List.of(sink), List.of());
            var state = new ConnectorRunBindings(SCOPE, withSync ? 1 : 0, withSync ? List.of(sink) : List.of(), pending);
            when(bindings.load(SCOPE)).thenReturn(Optional.of(state));
            when(intents.executionBindings(SCOPE)).thenReturn(Optional.of(new PipelineIntentStore.ExecutionBindings(state, 2)));
            var local = mock(LocalConnectorArtifacts.class);
            java.util.function.Supplier<PipelineConnectorExecutions> create = () -> new PipelineConnectorExecutions(
                    intents, f.configuration, f.notes, f.sources, local,
                    scope -> false, Duration.ofSeconds(30));
            var executions = create.get();
            f.coordinator.withConnectorExecutions(executions);
            ownedShared(f, false, run -> {
                var configured = (CaptureCreationResult.AlreadyIssued) f.configuration.issueFirstCreate(null);
                var chain = configured.preparation().chainId();
                var stores = f.sources.srs(BUSINESS, () -> {});
                var consumers = stores.consumers();
                var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), 7);
                var member = consumers.find(context.key()).orElseThrow();
                if (!existing) {
                    when(consumers.find(context.key())).thenReturn(Optional.empty(), Optional.of(member));
                    when(consumers.attach(context, 0, member.tables(), PIPELINE, null)).thenReturn(Optional.of(member));
                }
                var owner = f.ownership.acquire(null);
                when(f.ownership.acquire(any())).thenReturn(CaptureOwnership.Permit.denied(), owner);
                when(stores.models().publishedForNewSnapshot(anyString(), anyMap())).thenReturn(Optional.empty());
                assertThatThrownBy(() -> run.startCapture("flow", f.snapshot(), f.models())).isInstanceOf(RingNotOpenYet.class);
                when(consumers.forPipeline(SCOPE)).thenReturn(List.of(member));
                when(consumers.findMembership(context.key())).thenReturn(Optional.of(member));
                var retry = f.coordinator.forRun(SCOPE, PIPELINE, ORIGINAL);
                assertThatThrownBy(() -> retry.startCapture("flow", f.snapshot(), f.models())).isInstanceOf(RingNotOpenYet.class);
                var resumed = restart ? create.get() : executions;
                f.coordinator.withConnectorExecutions(resumed);
                var successor = new WorkloadClaimFence(PIPELINE.key(), OWNER, PIPELINE.claimGeneration(),
                        PIPELINE.executionGeneration() + 1, PIPELINE.topologyRevision());
                var renewed = new SrsConsumerMembership(context, member.revision() + 1, false, member.tables(), successor);
                when(consumers.attach(context, member.revision(), member.tables(), successor, null)).thenReturn(Optional.of(renewed));
                when(f.authorization.require(new ExecutionFence(SCOPE, successor))).thenReturn(successor);
                var next = f.coordinator.forRun(SCOPE, successor, new ExecutionFence(SCOPE, successor));
                assertThatThrownBy(() -> next.startCapture("flow", f.snapshot(), f.models()))
                        .isInstanceOfSatisfying(TapstateException.class, error ->
                                assertThat(error.code()).isEqualTo(IoError.SHARED_CDC_START_CHECKPOINT_UNPROVEN));
                when(consumers.find(context.key())).thenReturn(Optional.of(renewed));
                when(consumers.detach(context, renewed.revision(), successor)).thenReturn(Optional.of(renewed));
                if (stop) {
                    resumed.stopped(new PipelineIntentSnapshot(SCOPE, 3,
                            new DesiredState("flow", PipelineState.STOPPED, "stop", false)), successor, () -> {});
                } else {
                    resumed.abandon(new PipelineIntentSnapshot(SCOPE, 2,
                            new DesiredState("flow", PipelineState.RUNNING, "pinned")), successor, () -> {});
                }
                // An effective sink does not establish when this replacement reader first joined.
                if (existing || restart) verify(consumers, never()).detach(any(), anyLong(), any());
                else verify(consumers).detach(context, renewed.revision(), successor);
                verify(consumers, never()).startReadingAfter(any(), anyLong(), anyLong(), anyMap(), any());
                verify(consumers, never()).attach(argThat(value -> !context.equals(value)), anyLong(), any(), any(), any());
                assertThat(f.opened).hasValue(0);
                verify(bindings).abort(SCOPE, 2);
                if (restart && stop && withSync) {
                    when(f.configuration.guardedBy(any())).thenReturn(f.configuration);
                    var aborted = new ConnectorRunBindings(SCOPE, 1, List.of(sink), null);
                    when(intents.load("flow")).thenReturn(Optional.of(new PipelineIntentSnapshot(SCOPE, 3,
                            new DesiredState("flow", PipelineState.STOPPED, "stop", false))));
                    when(consumers.forPipeline(SCOPE)).thenReturn(List.of(renewed));
                    when(consumers.findMembership(context.key())).thenReturn(Optional.of(renewed));
                    var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE,
                            configured.preparation().canonicalChainId()), 1);
                    var hash = "b".repeat(64);
                    when(f.notes.originIfPresent(token)).thenReturn(Optional.of(
                            ConnectorNoteOrigin.capture("fixture", hash, f.source.config())));
                    when(local.artifactVersion("fixture", hash)).thenReturn(Optional.of("1.0"));
                    var usage = new PipelineConnectorUsage(intents, mock(io.tapstate.spi.store.PipelineDraftStore.class),
                            () -> {}, resumed);
                    var saved = mock(SrsConsumerProgress.class);
                    when(saved.context()).thenReturn(context);
                    when(saved.membershipRevision()).thenReturn(renewed.revision());
                    when(consumers.progress(context)).thenReturn(Optional.of(saved));
                    var requested = new ConnectorRunBindings(SCOPE, 1, List.of(sink),
                            new ConnectorRunBindings.Handoff(4, ConnectorRunBindings.Phase.REQUESTED, List.of(), List.of()));
                    for (var roster : List.of(aborted, requested)) {
                        when(bindings.loadCurrent("flow")).thenReturn(Optional.of(roster));
                        when(bindings.loadAll()).thenReturn(Map.of("flow", roster));
                        if (roster == requested) when(intents.load("flow")).thenReturn(Optional.of(new PipelineIntentSnapshot(
                                SCOPE, 4, new DesiredState("flow", PipelineState.RUNNING, "next"))));
                        when(saved.writerRun()).thenReturn(null);
                        var purposes = usage.forPipeline("flow").stream().map(value -> value.purpose()).toList();
                        var count = usage.usages("fixture", hash, null, 1, 10).total();
                        assertThat(count).as("reported purposes %s", purposes).isZero();
                        assertThat(purposes).containsExactly(PipelineNode.Purpose.SYNC);
                        when(saved.writerRun()).thenReturn(mock(io.tapstate.spi.store.SrsConsumerWriterRun.class));
                        assertThat(usage.forPipeline("flow")).extracting(value -> value.purpose())
                                .containsExactlyInAnyOrder(PipelineNode.Purpose.CAPTURE, PipelineNode.Purpose.SYNC);
                        assertThat(usage.usages("fixture", hash, null, 1, 10).total()).isOne();
                    }
                }
            }, () -> {});
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"recovery", "default", "authored", "unbound-default", "reproducible-default",
            "unsupported-default", "unsupported-reproducible-default"})
    void retainedPlanningUsesTheSnapshotOnTheVersionedRecoveryMember(String scenario) {
        var stores = new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class),
                mock(SrsLogStore.class), mock(SrsConsumerStore.class));
        boolean unsupported = scenario.startsWith("unsupported-");
        boolean reproducible = scenario.endsWith("reproducible-default");
        boolean unbound = unsupported || reproducible || scenario.equals("unbound-default");
        try (var f = new Fixture(List.of("input"), 8, ReadMode.SNAPSHOT_AND_CDC, Duration.ofSeconds(10), "mongodb", stores, true, !unbound)) {
            when(f.sources.srs(any(), any())).thenReturn(stores);
            var sample = new SourceTable("orders", List.of(new SourceField("current", "STRING(100)")), List.of(), List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input", "mongodb", 1, new SourceModel(List.of(sample))));
            var pipeline = (PipelineResource) f.memory.artifacts().get("flow").orElseThrow();
            var ref = pipeline.sourceReference("input");
            boolean handoff = !scenario.equals("recovery");
            boolean normalized = scenario.endsWith("default");
            if (unbound) {
                var refWithOption = new ConnectorRef(List.of(), "io.tapdata.mongodb.MongodbConnector", "2.0.8", null,
                        unsupported ? null : "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", "a".repeat(64), false);
                when(f.connectors.resolve("mongodb")).thenReturn(refWithOption);
                when(f.connectors.resolve("mongodb", refWithOption.contentHash())).thenReturn(refWithOption);
            }
            var origin = ConnectorNoteOrigin.capturePipeline("mongodb", f.connectors.resolve("mongodb"), f.source.config(),
                    normalized ? Map.of() : ref.nodeConfig());
            var base = normalized ? PipelineSourceConfig.chain(ref, f.source) : PipelineSourceConfig.authoredChain(ref, f.source);
            var chain = SourceCaptureIdentity.versionedSharedChain(base, origin.artifactHash(),
                    handoff && !reproducible ? PipelineConnectorExecutions.discriminator(SCOPE, 2) : null);
            var token = new RequiredNoteScope(PipelineConnectorExecutions.chainOwner(SCOPE, chain), 1);
            if (handoff && !unbound) {
                var binding = new ConnectorRunBindings.Binding(ref.binding(), PipelineNode.Purpose.CAPTURE,
                        "mongodb", "1.0", origin.artifactHash(), token, SourceCaptureIdentity.sharedCapture(chain), chain, base);
                var executions = mock(PipelineConnectorExecutions.class);
                when(executions.effective(eq(SCOPE), any())).thenReturn(
                        new PipelineConnectorExecutions.Selection(2, List.of(binding), List.of()));
                f.coordinator.withConnectorExecutions(executions);
            }
            var privateNotes = new RequiredNoteScope(RequiredNoteOwner.forNode(1, new PipelineNode("flow", "input"),
                    PipelineNode.Purpose.CAPTURE, SCOPE.stateGeneration()), 1);
            when(f.notes.originIfPresent(privateNotes)).thenReturn(Optional.of(origin));
            when(f.notes.originIfPresent(token)).thenReturn(Optional.of(origin));
            when(f.notes.origin(token)).thenReturn(origin);
            when(f.connectors.resolveRetained(any(), any(), eq(origin))).thenCallRealMethod();
            var prepared = new CapturePreparation(BUSINESS, CapturePreparation.Mode.SHARED_SRS, chain,
                    SourceCaptureIdentity.sharedCapture(chain), SourceCaptureIdentity.physical("mongodb", f.source.config()),
                    UUID.randomUUID().toString());
            when(f.configuration.read(BUSINESS, prepared.captureId())).thenReturn(Optional.of(prepared));
            var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), SCOPE.stateGeneration());
            var member = new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE);
            if (unbound) {
                var saved = new SourceBindingSnapshot(f.source, io.tapstate.core.model.canonical.CanonicalHash.of(f.source),
                        new SourceBindingIdentity("input", UUID.randomUUID().toString(), 1));
                f.coordinator.withSharedStartupSourceIdentities(id -> Optional.of(saved));
                member = new SrsConsumerMembership(context, 1, false, Set.of("orders"), PIPELINE, reproducible ? null : saved.identity());
                when(stores.consumers().forPipeline(SCOPE)).thenReturn(List.of(member));
            }
            when(stores.consumers().findMembership(context.key())).thenReturn(Optional.of(member));
            when(stores.consumers().find(context.key())).thenReturn(Optional.of(member));
            var key = new SrsModelKey(chain, "orders", "cache", 1, 0);
            var snapshot = new SrsSnapshotPin(1, "seam", Map.of("orders", key));
            var progress = new SrsConsumerProgress(context, 1, 1, f.streamingProgress.get().cursor(), snapshot);
            when(stores.consumers().progress(context)).thenReturn(Optional.of(progress));
            var pinned = new SourceTable("orders", List.of(new SourceField("previous", "STRING(100)")), List.of(), List.of());
            when(stores.models().require(key)).thenReturn(new SrsModel(key, SrsRingbuffer.ringName(chain, "orders"), pinned, 0));
            var pass = mock(PipelineConvergencePass.class);
            when(pass.scope()).thenReturn(SCOPE);
            when(pass.claim()).thenReturn(PIPELINE);
            if (handoff && !unsupported) {
                var planned = f.coordinator.retainedPlanningModels(pass, f.snapshot(), f.models(), guard -> false);
                assertThat(planned.modelForBinding("input", f.source).tables()).containsExactly(pinned);
                assertThat(stores.consumers().progress(context)).contains(progress);
                verify(stores.consumers(), never()).attach(any(), anyLong(), anySet(), any(), nullable(SourceBindingIdentity.class));
                return;
            }
            var configuration = mock(io.tapstate.adapters.mongostore.MongoConfigurationDomain.class);
            var recoveries = mock(CacheRecoveryStore.class);
            when(configuration.cacheRecoveries()).thenReturn(recoveries);
            when(recoveries.readForCaptureStartup("flow")).thenReturn(Optional.of(
                    new PipelineCacheRecovery(UUID.randomUUID().toString(), null, SCOPE)));
            when(configuration.keyMoveWindows()).thenReturn(mock(PipelineKeyMoveWindows.class));
            when(configuration.requiredNotes()).thenReturn(f.notes);
            when(f.notes.origin(privateNotes)).thenReturn(origin);
            when(configuration.recoveryCommands()).thenReturn(mock(StorageRecoveryCommands.class));
            var preparer = mock(PipelineFirstStatePreparer.class);
            when(preparer.verifyRetainedSourcesAndInspectSinks(eq(SCOPE), any(), eq(ReadMode.SNAPSHOT_AND_CDC), eq(PIPELINE), any()))
                    .thenReturn(new PipelineCachePreparations.RetainedSinks(false, List.of()));
            var auth = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1);
            var recovery = new NativePipelineRecovery(configuration, new CachePreparation("operation", auth), f.memory,
                    preparer, f.connectors, mock(io.tapstate.runtime.engine.Engine.class), f.coordinator, f.authorization,
                    () -> {}, () -> true, f.pipelines);
            if (unsupported) {
                when(recoveries.readForCaptureStartup("flow")).thenReturn(Optional.empty());
                assertThatThrownBy(() -> recovery.inspectCaptured(pass,
                        ReadOnlyArtifactSnapshot.capture(f.memory.artifacts()), f.models()))
                        .isInstanceOfSatisfying(TapstateException.class, failure -> {
                            assertThat(failure.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                            assertThat(failure.args()).containsExactlyInAnyOrderEntriesOf(Map.of(
                                    "source", "input", "capture", SourceCaptureIdentity.sharedCapture(base), "pipelines", "flow"));
                        });
                assertThat(stores.consumers().find(context.key())).contains(member);
                assertThat(stores.consumers().progress(context)).contains(progress);
                verify(stores.consumers(), never()).detach(any(), anyLong(), any());
                verify(stores.consumers(), never()).attach(any(), anyLong(), anySet(), any(), nullable(SourceBindingIdentity.class));
                return;
            }
            var plan = recovery.inspectCaptured(pass, ReadOnlyArtifactSnapshot.capture(f.memory.artifacts()), f.models()).models();
            assertThat(plan.modelForBinding("input", f.source).tables()).containsExactly(pinned);
            when(preparer.verifyRetainedSourcesAndInspectSinks(eq(SCOPE), any(), eq(ReadMode.SNAPSHOT_AND_CDC), eq(PIPELINE), any()))
                    .thenReturn(new PipelineCachePreparations.RetainedSinks(true, List.of()));
            var discovered = f.models();
            assertThat(recovery.inspectCaptured(pass, ReadOnlyArtifactSnapshot.capture(f.memory.artifacts()), discovered).models())
                    .isSameAs(discovered);
        }
    }

    @Test void retainedPlanningUsesOnlyThisConsumersExactPinAndNeverReplacesItsTargetInputsWithNewSamples() {
        try(var f=new Fixture(List.of("input"),8,ReadMode.SNAPSHOT_AND_CDC,Duration.ofSeconds(10),"mongodb")) {
            var observed=new SourceTable("orders",List.of(new SourceField("new-sample","STRING(20480)")),List.of(),List.of());
            f.memory.schemas().save(new DiscoveredSourceModel("input","mongodb",1,new SourceModel(List.of(observed))));
            String canonical=SHARED_CHAIN;String captureId=SourceCaptureIdentity.sharedCapture(canonical);
            var prepared=new CapturePreparation(BUSINESS,CapturePreparation.Mode.SHARED_SRS,canonical,captureId,
                    SourceCaptureIdentity.physical(f.source.connector(),f.source.config()),UUID.randomUUID().toString());
            when(f.configuration.read(BUSINESS,captureId)).thenReturn(Optional.of(prepared));
            var origin=ConnectorNoteOrigin.capture("mongodb","a".repeat(64),f.source.config());
            when(f.configuration.inspectSharedOrigin(eq(BUSINESS),eq("input"),anyString(),anyString(),anyString())).thenReturn(Optional.of(origin));
            when(f.connectors.resolveRetained(any(),any(),eq(origin))).thenCallRealMethod();
            var key=f.streamingProgress.get().snapshot().models().get("orders");
            var pinned=new SourceTable("orders",List.of(new SourceField("old-sample","STRING(100)")),List.of(),List.of());
            var srs=f.sources.srs(BUSINESS,() -> {});
            when(srs.models().require(key)).thenReturn(new SrsModel(key,SrsRingbuffer.ringName(canonical,"orders"),pinned,0));
            var pass=mock(PipelineConvergencePass.class);when(pass.scope()).thenReturn(SCOPE);
            var captured=f.models();
            var planning=f.coordinator.retainedPlanningModels(pass, f.snapshot(), captured, guard -> false);
            assertThat(planning.modelForBinding("input", f.source).tables()).containsExactly(pinned);
            assertThat(captured.model(f.source).tables()).containsExactly(observed);
            assertThat(f.models().model(f.source).tables()).containsExactly(observed);
            verify(srs.models(),never()).publishedForNewSnapshot(anyString(),anyMap());
            var missing=new TapstateException(IoError.SRS_MODEL_UNAVAILABLE,Map.of("chain",canonical,"table","orders","version","0"),null);
            when(srs.models().require(key)).thenThrow(missing);
            assertThatThrownBy(() -> f.coordinator.retainedPlanningModels(pass, f.snapshot(), captured, guard -> false)).isSameAs(missing);
        }
    }

    private static final class Fixture implements AutoCloseable {
        final InMemoryStorePort memory=new InMemoryStorePort();
        final PipelineStoreViews pipelines=mock(PipelineStoreViews.class);
        final SrsStoreViews sources=mock(SrsStoreViews.class);
        final CaptureStatePreparations configuration=mock(CaptureStatePreparations.class);
        final CaptureCachePreparations cache=mock(CaptureCachePreparations.class);
        final RequiredNoteStore notes=mock(RequiredNoteStore.class);
        final SnapshotStateStore snapshots=mock(SnapshotStateStore.class);
        final ExecutionAuthorization authorization=mock(ExecutionAuthorization.class);
        final CaptureOwnership ownership=mock(CaptureOwnership.class);
        final ConnectorProvisioner connectors=mock(ConnectorProvisioner.class);
        List<String> remainingTables = List.of("orders");
        final AtomicReference<io.tapstate.adapters.pdk.PdkCapturePort.SnapshotPreparer> snapshotCallback=new AtomicReference<>();
        final AtomicReference<SrsSnapshotPreparation> preparation=new AtomicReference<>();
        final ScopedPipelineCaptureCoordinator.BoundedLoads boundedLoads=mock(ScopedPipelineCaptureCoordinator.BoundedLoads.class);
        final ScopedPipelineCaptureCoordinator.CompletedFullLookup completedFull=mock(ScopedPipelineCaptureCoordinator.CompletedFullLookup.class);
        final SnapshotBuffer buffer;
        final NativeSrsCaptureRunUnit runtime;
        final ScopedPipelineCaptureCoordinator coordinator;
        final SourceResource source;
        final List<SourceResource> definitions=new ArrayList<>();
        final AtomicInteger opened=new AtomicInteger(),closedPorts=new AtomicInteger(),readRows=new AtomicInteger(),rowCount=new AtomicInteger(1);
        final AtomicReference<Throwable> closeFailure=new AtomicReference<>();
        final AtomicReference<CapturePort> portOverride=new AtomicReference<>();
        final AtomicBoolean checkPortIdentity = new AtomicBoolean();
        final List<ConfiguredCaptureRun> checkedConfigurations = new CopyOnWriteArrayList<>();
        final AtomicReference<Runnable> tailGuard=new AtomicReference<>();
        final AtomicLong reportNanos=new AtomicLong();
        PausedRead pausedRead;
        PausedRead pauseSecondRead() {pausedRead=new PausedRead();return pausedRead;}
        final WorkloadClaim capture;
        final SrsConsumerContext streamingContext = new SrsConsumerContext(new SrsConsumerKey(SHARED_CHAIN, "flow", "input"), 7);
        final AtomicReference<SrsConsumerProgress> streamingProgress = new AtomicReference<>();
        Fixture(ReadMode mode) { this(List.of("input"), 8, mode); }
        Fixture() { this(List.of("input")); }
        Fixture(List<String> ids) { this(ids,8); }
        Fixture(List<String> ids,int capacity) { this(ids, capacity, ReadMode.SNAPSHOT_ONLY); }
        Fixture(List<String> ids,int capacity,ReadMode mode) {this(ids,capacity,mode,Duration.ofSeconds(10));}
        Fixture(List<String> ids,int capacity,ReadMode mode,Duration renewal) {
            this(ids,capacity,mode,renewal,"fixture");
        }
        Fixture(List<String> ids,int capacity,ReadMode mode,Duration renewal,String connector) {
            this(ids, capacity, mode, renewal, connector, new SrsStores(mock(SrsChainStore.class),
                    mock(SrsModelStore.class), mock(SrsLogStore.class), mock(SrsConsumerStore.class)));
        }
        Fixture(List<String> ids,int capacity,ReadMode mode,Duration renewal,String connector,SrsStores nativeStores) {
            this(ids, capacity, mode, renewal, connector, nativeStores, false);
        }
        Fixture(List<String> ids,int capacity,ReadMode mode,Duration renewal,String connector,SrsStores nativeStores,boolean recovered) {
            this(ids,capacity,mode,renewal,connector,nativeStores,recovered,recovered);
        }
        Fixture(List<String> ids,int capacity,ReadMode mode,Duration renewal,String connector,SrsStores nativeStores,
                boolean recovered, boolean pinned) {
            buffer=new SnapshotBuffer(capacity);
            for(String id:ids) {
                Map<String, Object> settings = recovered ? Map.of("database", "x", "preImage", true) : Map.of("database","x");
                var definition=new SourceResource(id,null,connector,settings,SourceMode.CDC,List.of(TableRef.literal("orders")),new Srs("key",null,null,null,true),null);
                definitions.add(definition); memory.artifacts().create(definition);
            }
            source=definitions.getFirst();
            var pipeline=new PipelineResource("flow",null,ids.stream().<SourceRef>map(id -> recovered ? new SourceRef.Spec(id, true, Map.of("preImage", true), null) : SourceRef.spec(id,true)).toList(),null,null,null,
                    new Settings(null,null,null,null,mode,"latest"),null);
            memory.artifacts().create(pipeline);
            boolean bounded = mode == ReadMode.SNAPSHOT_ONLY;
            String id = bounded ? SourceCaptureIdentity.snapshotCapture(BOUNDED_CHAIN, Set.of("orders")) : SHARED_CHAIN;
            var prepared=new CapturePreparation(BUSINESS,bounded?CapturePreparation.Mode.SNAPSHOT_ONLY:CapturePreparation.Mode.SHARED_SRS,bounded ? BOUNDED_CHAIN : SHARED_CHAIN,id,SourceCaptureIdentity.physical(source.connector(),source.config()),UUID.randomUUID().toString());
            capture=new WorkloadClaim(new WorkloadClaimKey("cluster",WorkloadClaimType.CAPTURE,id),bounded?OWNER:new WorkloadOwner("remote","remote-boot"),1,0,1,Instant.now().plusSeconds(60));
            when(configuration.issueFirstCreate(any())).thenReturn(new CaptureCreationResult.AlreadyIssued(prepared));
            if (!bounded) when(configuration.inspectSharedHistory(eq(prepared),anyString(),anyString(),anyString(),anyString())).thenReturn(new CaptureSharedHistory(prepared,false));
            var cached = new CaptureCacheState(prepared, WorkloadClaimFence.from(capture),
                    bounded ? Optional.empty() : Optional.of(streamingChain()));
            when(cache.load(prepared)).thenReturn(cached);
            when(cache.control(any(),anyString())).thenAnswer(call->{var held=cache.load(call.getArgument(0));return new CaptureCachePreparations.Control(held.preparation(),held.claim(),held.chain().map(SrsChainState::epoch).orElse(0L),held.chain().map(value->value.servingTables().contains(call.getArgument(1,String.class))).orElse(false));});
            when(pipelines.snapshotStates(any(),any(),any())).thenReturn(snapshots);
            when(snapshots.advanceOrder(anyLong(),anyLong(),anyMap())).thenReturn(1L);
            when(snapshots.count(anyString(),anyString(),anyLong())).thenReturn(OptionalLong.of(1));
            when(authorization.require(any())).thenReturn(PIPELINE);
            when(authorization.authorized(ORIGINAL)).thenReturn(true);
            when(authorization.requireCapture(any(),any())).thenAnswer(call -> call.getArgument(1));
            org.mockito.Mockito.doAnswer(call -> ownership.acquire(call.getArgument(0))).when(ownership).acquireInitial(any());
            when(ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(true,capture));
            when(ownership.renew(any())).thenAnswer(call -> Optional.of(call.getArgument(0)));
            when(ownership.ttl()).thenReturn(Duration.ofSeconds(60));
            when(notes.guardedBy(any())).thenReturn(notes);
            when(pipelines.sinkPreparations(any(),any(),any())).thenReturn(mock(SinkPreparationStore.class));
            when(notes.open(any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0),1));
            var noteOrigins=new java.util.HashMap<RequiredNoteScope,RequiredNoteOrigin>();
            when(notes.prepareOrigin(any(),any())).thenAnswer(call -> {
                RequiredNoteOrigin origin=call.getArgument(1);
                noteOrigins.put(call.getArgument(0),origin);return origin;
            });
            when(notes.origin(any())).thenAnswer(call -> noteOrigins.get(call.getArgument(0)));
            var artifact=new ConnectorRef(List.of(),connector.equals("mongodb")
                    ?"io.tapdata.mongodb.MongodbConnector":"not.loaded","2.0.8",null,null,"a".repeat(64),false);
            doCallRealMethod().when(connectors).withArtifactRetention(any());
            when(connectors.resolve(connector)).thenReturn(artifact);
            when(connectors.resolve(connector,"a".repeat(64))).thenReturn(artifact);
            runtime=spy(new NativeSrsCaptureRunUnit(BUSINESS,nativeStores,mock(HazelcastInstance.class)));
            var node=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),OWNER,1,0,1);
            coordinator=new ScopedPipelineCaptureCoordinator(new ScopedPipelineCaptureCoordinator.Stores(BUSINESS,pipelines,sources,configuration,cache,notes,ignored -> pinned,
                            boundedLoads,completedFull),
                    new ScopedPipelineCaptureCoordinator.Execution(() -> Optional.of(node),authorization,ownership,renewal,() -> {},Clock.systemUTC()),
                    runtime,buffer,connectors,(original,config,guard,preparation,stream) -> {
                        guard.run();if(preparation!=null)snapshotCallback.set(preparation);opened.incrementAndGet();
                        if (checkPortIdentity.get()) {
                            original.port(config, notes, connectors, guard);
                            checkedConfigurations.add(original);
                        }
                        if(portOverride.get()!=null)return portOverride.get();
                        return new Port(config.node().nodeId(),guard,closedPorts,readRows,rowCount.get(),closeFailure,pausedRead);
                    },reportNanos::get);
            if (!bounded) streaming();
        }
        private SrsConsumerProgress progress(boolean complete, long membership, long epoch) {
            var key = new SrsModelKey(SHARED_CHAIN, "orders", "cache", 1, 0);
            var cursor = new ConsumerOffset(streamingContext.key().consumerId(), Map.of("orders", 0L), null,
                    complete ? List.of("orders") : List.of(), "seam", epoch, Map.of(), ConsumerProgressKind.SRS);
            return new SrsConsumerProgress(streamingContext, membership, 1, cursor,
                    new SrsSnapshotPin(epoch, "seam", Map.of("orders", key)), null, Map.of("orders", 0L));
        }

        private static SrsChainState streamingChain() {
            return new SrsChainState(SHARED_CHAIN, SHARED_CHAIN, "1h", 1, Set.of("orders"), Set.of("orders"),
                    0, null, null, 1, 1);
        }

        private void streaming() {
            org.mockito.Mockito.doAnswer(call -> ownership.acquire(call.getArgument(0))).when(ownership).acquireInitial(any());
            when(ownership.acquire(any())).thenReturn(new CaptureOwnership.Permit(false, capture));
            when(snapshots.count(anyString(), anyString(), anyLong())).thenReturn(OptionalLong.of(0));
            var consumers = consumerStore();
            when(consumers.attached(any(),anyString())).thenAnswer(call->{var run=call.getArgument(0,SrsConsumerRun.class);var member=consumers.find(run.context().key()).orElse(null);return member!=null&&!member.detached()&&member.context().equals(run.context())&&member.revision()==run.membershipRevision()&&member.commandFence().equals(run.originalClaim())&&member.tables().contains(call.getArgument(1,String.class));});
            streamingProgress.set(progress(false, 1, 1));
            when(consumers.find(streamingContext.key())).thenReturn(Optional.of(
                    new SrsConsumerMembership(streamingContext, 1, false, Set.of("orders"), PIPELINE)));
            when(consumers.progress(streamingContext)).thenAnswer(ignored -> Optional.ofNullable(streamingProgress.get()));
            var chains = mock(SrsChainStore.class);
            when(chains.load(SHARED_CHAIN)).thenReturn(Optional.of(streamingChain()));
            var models = mock(SrsModelStore.class);
            var key = new SrsModelKey(SHARED_CHAIN, "orders", "cache", 1, 0);
            when(models.publishedForNewSnapshot(anyString(), anyMap())).thenReturn(Optional.of(Map.of("orders",
                    new SrsModel(key, SrsRingbuffer.ringName(SHARED_CHAIN, "orders"), new SourceTable("orders", List.of(), List.of(), List.of()), 0))));
            when(sources.srs(any(), any())).thenReturn(new SrsStores(chains, models, mock(SrsLogStore.class), consumers));
            org.mockito.stubbing.Answer<CaptureRun> snapshot = call -> {
                var preparation = mock(SrsSnapshotPreparation.class);
                this.preparation.set(preparation);
                when(preparation.request()).thenReturn(new SnapshotPreparation(1, new SourcePosition("seam")));
                when(preparation.stillOwed()).thenReturn(remainingTables);
                java.util.function.Function<SrsSnapshotPreparation, CapturePort> ports = call.getArgument(3);
                ports.apply(preparation);
                CaptureHandoff output = call.getArgument(4); output.loaded("orders");
                return healthyCaptureRun();
            };
            doAnswer(snapshot).when(runtime).beginSnapshot(any(), any(), anyLong(), any(), any(), any());
            doAnswer(snapshot).when(runtime).resumeSnapshot(any(), any(), anyLong(), any(), any(), any(), any());
        }

        ArtifactStore snapshot() { return ReadOnlyArtifactSnapshot.capture(memory.artifacts()); }
        SourceModelSnapshot models() { return SourceModelSnapshot.capture("flow",definitions,memory.schemas()); }
        @Override public void close() { try { coordinator.close(); } finally { runtime.close(); } }
    }
}
