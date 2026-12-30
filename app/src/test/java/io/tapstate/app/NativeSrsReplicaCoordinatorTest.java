package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsReplicaTableRun.ReplayEvent;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.store.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.*;

class NativeSrsReplicaCoordinatorTest {
    private static final CachePreparation CACHE = new CachePreparation("setup",
            new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1));
    private static final String SOURCE = "input";
    private static final String CAPTURE = "capture";
    private static final String CHAIN = "chain";
    private static final String TABLE = "orders";
    private static final SrsReplicaControl.Placement HOME = new SrsReplicaControl.Placement("a".repeat(64), "a".repeat(64));
    private static final SrsReplicaId ID = new SrsReplicaId(CACHE.businessScope(), SOURCE, CAPTURE, "db", "", TABLE);
    private static final SrsTableCheckpoint ANCHOR = new SrsTableCheckpoint(new SrsModelKey(CHAIN, TABLE, "cache", 1, 1), 0);
    private static final Runnable ACTIVE = () -> {};

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @SuppressWarnings("unchecked")
    void aFailedReplicaSlotDrainsOnlyWithCurrentReleasedControl(boolean sharedJob) {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "running");
        var retained = new SrsReplicaId(CACHE.businessScope(), SOURCE, "other-capture", "db", "", TABLE);
        if (sharedJob) running.put(retained, job);
        var failure = new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null);
        var refused = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        when(job.failure(TABLE)).thenReturn(java.util.Optional.of(failure));
        when(job.pause(TABLE)).thenReturn(java.util.concurrent.CompletableFuture.failedFuture(refused));
        var drained = new SrsReplicaControl(ID, ID.shortName(0), 4, 1, 1,
                SrsReplicaControl.Phase.READY, null, null, ANCHOR, 0L, 2, HOME);
        var writer = drained.resume("writer", 1);
        for (var unavailable : List.of(java.util.Optional.<SrsReplicaControl>empty(), java.util.Optional.of(writer),
                java.util.Optional.of(writer.beginWrite("writer", new SrsReplicaControl.Write("pending", 3))))) {
            when(f.controls.load(ID)).thenReturn(unavailable);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN))
                    .isSameAs(refused);
            assertThat(running).containsEntry(ID, job);
            verify(live, never()).cancel();
        }
        when(f.controls.load(ID)).thenReturn(java.util.Optional.of(drained));
        when(job.failure(TABLE)).thenReturn(java.util.Optional.empty());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN))
                .isSameAs(refused);
        verify(job, times(4)).pause(TABLE);
        when(job.failure(TABLE)).thenReturn(java.util.Optional.of(failure));
        f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN);
        assertThat(running).doesNotContainKey(ID);
        verify(f.controls, times(4)).load(ID);
        verify(job, times(4)).pause(TABLE);
        verify(job, never()).attach(anyString(), any());
        if (sharedJob) {
            assertThat(running).containsEntry(retained, job);
            verify(live, never()).cancel();
        } else verify(live).cancel();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    @SuppressWarnings("unchecked")
    void aCompletedPositionPauseCannotParkAnUnusedJobBeforeAdmission(boolean legacyWriter) {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var jobs = (Map<String, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "jobs");
        var homes = (Map<SrsReplicaId, String>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "homes");
        var handoffs = (Map<SrsReplicaId, java.util.concurrent.CompletableFuture<SrsReplicaControl>>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "handoffs");
        jobs.put(HOME.homeJob(), job);
        homes.put(ID, HOME.homeJob());
        if (legacyWriter) handoffs.put(ID, java.util.concurrent.CompletableFuture.completedFuture(null));
        when(job.pause(TABLE)).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "cancel"), null);
        doThrow(failure).doNothing().when(live).cancel();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN))
                .isSameAs(failure);
        if (legacyWriter) {
            f.held(new SrsReplicaControl(ID, ID.shortName(0), 1, 1, 1,
                    SrsReplicaControl.Phase.READY, "legacy", null, ANCHOR, 0L, 2));
            f.reconcile();
        } else {
            f.held(new SrsReplicaControl(ID, ID.shortName(0), 4, 1, 1,
                    SrsReplicaControl.Phase.READY, null, null, ANCHOR, 0L, 2, HOME));
            var config = new CaptureConfig("mongodb", f.source.config(), List.of(TABLE), new PipelineNode("flow", SOURCE), null);
            f.coordinator.reconcile(f.source, f.capture, config, new SourceModel(List.of()), f.sourcePort, ACTIVE);
        }
        verify(live, times(2)).cancel();
        assertThat(jobs).doesNotContainKey(HOME.homeJob());
        assertThat(homes).doesNotContainKey(ID);
        assertThat(handoffs).doesNotContainKey(ID);
        verify(job, times(legacyWriter ? 0 : 1)).pause(TABLE);
        verifyNoInteractions(f.member);
    }

    @Test @SuppressWarnings("unchecked")
    void aLatePositionPauseRetainsItsJobUntilCancellationCanFinish() throws Exception {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "running");
        var jobs = (Map<String, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "jobs");
        var homes = (Map<SrsReplicaId, String>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "homes");
        jobs.put(HOME.homeJob(), job);
        homes.put(ID, HOME.homeJob());
        f.held(new SrsReplicaControl(ID, ID.shortName(0), 4, 1, 1,
                SrsReplicaControl.Phase.READY, null, null, ANCHOR, 0L, 2, HOME));
        var paused = new java.util.concurrent.CompletableFuture<SrsReplicaControl>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        when(job.pause(TABLE)).thenAnswer(call -> { entered.countDown(); return paused; });
        var result = new java.util.concurrent.CompletableFuture<Throwable>();
        Thread waiter = new Thread(() -> {
            try { f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN); }
            catch (RuntimeException failed) { result.complete(failed); }
        });
        try {
            waiter.start();
            assertThat(entered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            waiter.interrupt();
            assertThat(result.get(3, java.util.concurrent.TimeUnit.SECONDS))
                    .isInstanceOf(TapstateException.class).hasCauseInstanceOf(InterruptedException.class);
            var config = new CaptureConfig("mongodb", f.source.config(), List.of(TABLE), new PipelineNode("flow", SOURCE), null);
            Runnable reconcile = () -> f.coordinator.reconcile(f.source, f.capture, config,
                    new SourceModel(List.of()), f.sourcePort, ACTIVE);
            reconcile.run();
            assertThat(running).containsEntry(ID, job);
            verify(live, never()).cancel();
            verify(job, never()).attach(anyString(), any());
            paused.complete(null);
            var cleanup = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "cancel"), null);
            doThrow(cleanup).doNothing().when(live).cancel();
            org.assertj.core.api.Assertions.assertThatThrownBy(reconcile::run).isSameAs(cleanup);
            assertThat(running).containsEntry(ID, job);
            assertThat(jobs).containsEntry(HOME.homeJob(), job);
            assertThat(homes).containsEntry(ID, HOME.homeJob());
            reconcile.run();
            assertThat(running).doesNotContainKey(ID);
            assertThat(jobs).doesNotContainKey(HOME.homeJob());
            assertThat(homes).doesNotContainKey(ID);
            verify(live, times(2)).cancel();
            verify(job).pause(TABLE);
        } finally { paused.complete(null); waiter.interrupt(); waiter.join(3000); }
    }

    @Test @SuppressWarnings("unchecked")
    void aPauseCompletingDuringAnotherJobsCancellationKeepsItsReceipt() throws Exception {
        var f = new Fixture();
        var first = f.runningJob();
        var second = mock(io.tapstate.runtime.srs.SrsReplicaJob.class);
        var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "running");
        var other = new SrsReplicaId(CACHE.businessScope(), SOURCE, CAPTURE, "db", "", "customers");
        running.put(other, second);
        var pauses = (Map<SrsReplicaId, ?>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "positionPauses");
        var pending = new java.util.concurrent.CompletableFuture<SrsReplicaControl>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var requests = new java.util.concurrent.atomic.AtomicInteger();
        var completed = new java.util.concurrent.atomic.AtomicReference<io.tapstate.runtime.srs.SrsReplicaJob>();
        for (var job : List.of(first, second)) {
            var live = mock(com.hazelcast.jet.Job.class);
            when(job.job()).thenReturn(live);
            when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
            when(job.pause(anyString())).thenAnswer(call -> {
                if (requests.incrementAndGet() == 1) {
                    completed.set(job);
                    return java.util.concurrent.CompletableFuture.completedFuture(null);
                }
                entered.countDown();
                return pending;
            });
            doAnswer(call -> { pending.complete(null); return null; }).when(live).cancel();
        }
        var result = new java.util.concurrent.CompletableFuture<Throwable>();
        Thread waiter = new Thread(() -> {
            try { f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN); }
            catch (RuntimeException failed) { result.complete(failed); }
        });
        try {
            waiter.start();
            assertThat(entered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            waiter.interrupt();
            assertThat(result.get(3, java.util.concurrent.TimeUnit.SECONDS))
                    .isInstanceOf(TapstateException.class).hasCauseInstanceOf(InterruptedException.class);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "resumePositionPauses", CAPTURE);
            assertThat(pending).isCompleted();
            var delayed = completed.get() == first ? second : first;
            assertThat(running).containsValue(delayed).hasSize(1);
            assertThat(pauses).hasSize(1);
            verify(completed.get().job()).cancel();
            verify(delayed.job(), never()).cancel();
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "resumePositionPauses", CAPTURE);
            assertThat(running).isEmpty();
            assertThat(pauses).isEmpty();
            verify(delayed.job()).cancel();
        } finally { pending.complete(null); waiter.interrupt(); waiter.join(3000); }
    }

    @Test @SuppressWarnings("unchecked")
    void recoveryAfterAPartialPositionPauseReattachesOnlyItsDrainedTable() {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "running");
        var jobs = (Map<String, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "jobs");
        var homes = (Map<SrsReplicaId, String>)
                org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "homes");
        var other = new SrsReplicaId(CACHE.businessScope(), SOURCE, CAPTURE, "db", "", "customers");
        running.put(other, job);
        jobs.put(HOME.homeJob(), job);
        homes.put(ID, HOME.homeJob());
        homes.put(other, HOME.homeJob());
        var calls = new java.util.ArrayList<String>();
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "pause"), null);
        when(job.pause(anyString())).thenAnswer(call -> {
            calls.add(call.getArgument(0));
            return calls.size() == 1 ? java.util.concurrent.CompletableFuture.completedFuture(null)
                    : java.util.concurrent.CompletableFuture.failedFuture(failure);
        });
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN))
                .isSameAs(failure);
        String paused = calls.getFirst();
        var settings = new java.util.ArrayList<SrsReplicaSettingsStore.Settings>();
        var controls = new java.util.HashMap<SrsReplicaId, SrsReplicaControl>();
        var checkpoints = new java.util.HashMap<String, SrsTableCheckpoint>();
        var models = new java.util.ArrayList<SourceTable>();
        for (var id : List.of(ID, other)) {
            var identity = new SrsReplicaSettingsStore.Identity(SOURCE, CAPTURE, "db", "", id.table());
            var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("_id"));
            settings.add(new SrsReplicaSettingsStore.Settings(identity, true, key, 1));
            var anchor = new SrsTableCheckpoint(new SrsModelKey(CHAIN, id.table(), "cache", 1, 1), 0);
            checkpoints.put(id.table(), anchor);
            controls.put(id, new SrsReplicaControl(id, id.shortName(0), 4, 1, 1, SrsReplicaControl.Phase.READY,
                    id.table().equals(paused) ? null : "existing", null, anchor, 0L, 2, HOME));
            models.add(new SourceTable(id.table(), List.of(new SourceField("_id", "objectId")), List.of("_id"), List.of()));
        }
        when(f.settings.configured(SOURCE, CAPTURE)).thenReturn(settings);
        when(f.controls.loadAll(anyList())).thenReturn(controls);
        when(f.log.bounds(anyString())).thenReturn(new SrsLogBounds(8, -1));
        var chain = mock(SrsChainState.class);
        when(chain.captureId()).thenReturn(CAPTURE);
        when(chain.servingTables()).thenReturn(checkpoints.keySet());
        when(chain.epoch()).thenReturn(1L);
        when(chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                new io.tapstate.core.event.SourceOrder(1, 0), "offset"), checkpoints));
        when(f.chains.load(CHAIN)).thenReturn(java.util.Optional.of(chain));
        var config = new CaptureConfig("mongodb", f.source.config(), List.of(TABLE, "customers"), new PipelineNode("flow", SOURCE), null);
        f.coordinator.reconcile(f.source, f.capture, config, new SourceModel(models), f.sourcePort, ACTIVE);
        verify(job).attach(eq(paused), any());
        verify(job, times(1)).attach(anyString(), any());
        verify(live, never()).cancel();
        assertThat(running).hasSize(2);
        assertThat(calls).hasSize(2);
    }

    @Test
    void positionRetirementRetriesTheOriginalReplicaAfterAPauseFailure() {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "pause receipt"), null);
        when(job.pause(TABLE)).thenThrow(failure).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN)).isSameAs(failure);
        f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN);
        verify(job, times(2)).pause(TABLE);
    }

    @Test
    void positionRetirementWaitsOutsideTheRegistryForItsOriginalPause() throws Exception {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var paused = new java.util.concurrent.CompletableFuture<SrsReplicaControl>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        when(job.pause(TABLE)).thenAnswer(call -> { entered.countDown(); return paused; });
        try (var calls = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var stopping = calls.submit(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN));
            try {
                assertThat(entered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
                assertThat(stopping).isNotDone();
                calls.submit(() -> f.coordinator.stopCapture("unrelated-capture")).get(3, java.util.concurrent.TimeUnit.SECONDS);
                verify(live, never()).cancel();
            } finally { paused.complete(null); }
            stopping.get(3, java.util.concurrent.TimeUnit.SECONDS);
            verify(live).cancel();
            verify(job).pause(TABLE);
        }
    }

    @Test
    void positionRetirementContinuesTheSameReceiptAfterInterruption() throws Exception {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var paused = new java.util.concurrent.CompletableFuture<SrsReplicaControl>();
        var entered = new java.util.concurrent.CountDownLatch(1);
        when(job.pause(TABLE)).thenAnswer(call -> { entered.countDown(); return paused; });
        var failure = new java.util.concurrent.CompletableFuture<RuntimeException>();
        var interrupted = new java.util.concurrent.atomic.AtomicBoolean();
        Thread waiter = new Thread(() -> {
            try { f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN); }
            catch (RuntimeException caught) { interrupted.set(Thread.currentThread().isInterrupted()); failure.complete(caught); }
        });
        try {
            waiter.start();
            assertThat(entered.await(3, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            waiter.interrupt();
            assertThat(failure.get(3, java.util.concurrent.TimeUnit.SECONDS)).isInstanceOfSatisfying(TapstateException.class, caught -> {
                assertThat(caught.code()).isEqualTo(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE);
                assertThat(caught.getCause()).isInstanceOf(InterruptedException.class);
            });
            assertThat(interrupted).isTrue();
            assertThat(paused).isNotDone();
            paused.complete(null);
            f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN);
            verify(job).pause(TABLE);
        } finally { paused.complete(null); waiter.interrupt(); waiter.join(3000); }
    }

    @Test @SuppressWarnings("unchecked")
    void aPartiallyPausedCaptureRetriesOnlyItsUnacknowledgedTable() {
        var f = new Fixture();
        var job = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "running");
        running.put(new SrsReplicaId(CACHE.businessScope(), SOURCE, CAPTURE, "db", "", "customers"), job);
        var requests = new java.util.concurrent.atomic.AtomicInteger();
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "pause receipt"), null);
        when(job.pause(anyString())).thenAnswer(call -> requests.incrementAndGet() == 2
                ? java.util.concurrent.CompletableFuture.failedFuture(failure) : java.util.concurrent.CompletableFuture.completedFuture(null));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN)).isSameAs(failure);
        assertThat(running).hasSize(2);
        f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN);
        assertThat(requests).hasValue(3);
        assertThat(running).isEmpty();
    }

    @Test @SuppressWarnings("unchecked")
    void ordinaryRecoveryDiscardsAPausedHandleBeforeTheReplacementJob() {
        var f = new Fixture();
        var former = f.runningJob();
        var live = mock(com.hazelcast.jet.Job.class);
        when(former.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "cancel"), null);
        when(former.pause(TABLE)).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        doThrow(failure).doNothing().when(live).cancel();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN)).isSameAs(failure);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "resumePositionPauses", CAPTURE);
        var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>) org.springframework.test.util.ReflectionTestUtils.getField(f.coordinator, "running");
        assertThat(running).doesNotContainKey(ID);
        var replacement = f.runningJob();
        var next = mock(com.hazelcast.jet.Job.class);
        when(replacement.job()).thenReturn(next);
        when(next.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        when(replacement.pause(TABLE)).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(f.coordinator, "assignJob", ID, replacement);
        f.coordinator.drainCaptureForPosition(CAPTURE, CHAIN);
        verify(replacement).pause(TABLE);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void requestEnablesMissingAndDisabledReplicasForACdcSource(boolean configured) {
        var f = new Fixture();
        var table = new SourceTable(TABLE, List.of(new SourceField("_id", "objectId")), List.of("_id"), List.of());
        var id = NativeSrsManagement.identity(f.source, CAPTURE, TABLE);
        var key = new SrsReplicaSettingsStore.RowKey(configured ? SrsReplicaSettingsStore.KeyKind.SELECTED
                : SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("_id"));
        when(f.settings.get(id)).thenReturn(configured
                ? java.util.Optional.of(new SrsReplicaSettingsStore.Settings(id, false, key, 1))
                : java.util.Optional.empty());
        when(f.settings.configurationRevision()).thenReturn(3L);
        when(f.settings.compareAndSave(id, 3L, true, key))
                .thenReturn(java.util.Optional.of(new SrsReplicaSettingsStore.Settings(id, true, key, 1)));
        f.coordinator.request(f.source, f.capture, table);
        verify(f.settings).compareAndSave(id, 3L, true, key);
    }

    @Test
    void aReadyReplicaCannotReleaseTheRootAtAnEarlierHandoff() {
        var fixture = new Fixture();
        var behind = new SrsReplicaControl(ID, ID.shortName(0), 1, 1, 1,
                SrsReplicaControl.Phase.READY, "writer", null, ANCHOR, 0L, 90, HOME);
        var caughtUp = new SrsReplicaControl(ID, ID.shortName(0), 2, 1, 1,
                SrsReplicaControl.Phase.READY, "writer", null, ANCHOR, 0L, 100, HOME);
        when(fixture.controls.load(ID)).thenReturn(java.util.Optional.of(behind), java.util.Optional.of(caughtUp));
        var run = new SrsConsumerRun(new PipelineIntentScope("cluster", 1, "cache", "flow", 1),
                CHAIN, SOURCE, 1, "owner", "boot", 1, 1, 0);
        var logged = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of(TABLE, 100L), CHAIN, CAPTURE);
        var table = new SourceTable(TABLE, List.of(new SourceField("_id", "objectId")), List.of("_id"), List.of());
        var child = new OperatorCoordinatePlan.SnapshotChild("step", "assembler", SOURCE, "customers", TABLE,
                TABLE, 1, List.of("_id"), 100);
        var read = fixture.coordinator.prepareSnapshot(child, fixture.source, table, logged, ACTIVE);
        verify(fixture.controls, times(2)).load(ID);
        assertThat(read.replica().floor()).isEqualTo(100);
        assertThat(read.generation()).isEqualTo(caughtUp.generation());
    }

    @Test
    void snapshotPreparationStopsWaitingForAReplicaWithAKnownPlacementFailure() {
        var fixture = new Fixture();
        when(fixture.controls.reserveFirst(ID, 1)).thenThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", TABLE, "field", "collection"), null));
        fixture.reconcile();
        var run = new SrsConsumerRun(new PipelineIntentScope("cluster", 1, "cache", "flow", 1),
                CHAIN, SOURCE, 1, "owner", "boot", 1, 1, 0);
        var logged = new PipelineCaptureBindings.LoggedSource(run, 1, Map.of(TABLE, 100L), CHAIN, CAPTURE);
        var table = new SourceTable(TABLE, List.of(new SourceField("_id", "objectId")), List.of("_id"), List.of());
        var child = new OperatorCoordinatePlan.SnapshotChild("step", "assembler", SOURCE, "customers", TABLE,
                TABLE, 1, List.of("_id"), 100);
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        Runnable guard = () -> {
            if (attempts.incrementAndGet() > 1) throw new AssertionError("waited again after the placement failure");
        };
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> fixture.coordinator.prepareSnapshot(child, fixture.source, table, logged, guard))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test
    void anIncompleteSnapshotRowRetainsTheRegisteredReplicaDiagnostic() {
        var control = new SrsReplicaControl(ID, ID.shortName(0), 1, 1, 1,
                SrsReplicaControl.Phase.BUILDING, "writer", null, ANCHOR, null, -1, HOME);
        var rows = new io.tapstate.runtime.srs.SrsReplicaRows(control.collection(), List.of("_id"), "_id", "source_id");
        var row = new io.tapstate.core.event.Envelope(io.tapstate.core.event.Op.READ, 0L, TABLE, null,
                Map.of("code", 7), null);
        var failure = org.assertj.core.api.Assertions.catchThrowableOfType(
                io.tapstate.runtime.srs.SrsReplicaRows.Failure.class, () -> rows.snapshot(row));
        var fixture = new Fixture();
        fixture.recordJobFailure(failure.diagnostic(control.id(), ANCHOR.sequence()));
        var diagnostic = fixture.coordinator.failure(ID);
        assertThat(diagnostic.code()).isEqualTo(IoError.SRS_REPLICA_INSERT_AFTER_INCOMPLETE.code());
        assertThat(diagnostic.params()).containsEntry("source", SOURCE).containsEntry("table", TABLE)
                .containsEntry("sequence", Long.toString(ANCHOR.sequence())).containsEntry("fields", "_id");
    }

    @Test
    void aLegacyWriterBlocksPlacementUntilItDrains() {
        var fixture = new Fixture();
        var legacy = new SrsReplicaControl(ID, ID.shortName(0), 1, 1, 1, SrsReplicaControl.Phase.READY,
                "legacy", null, ANCHOR, 0L, 2);
        fixture.held(legacy);
        fixture.reconcile();
        verify(fixture.controls, never()).placeDrained(anyMap());
        verify(fixture.controls, never()).replace(any(), any());
        verifyNoInteractions(fixture.member);
    }

    @Test
    void aDepartedClearingWriterCanBeFencedOnlyBeforeItsClearIntent() {
        var original = new SrsReplicaControl(ID, ID.shortName(0), 2, 2, 1, SrsReplicaControl.Phase.CLEARING,
                "writer", null, ANCHOR, null, -1, HOME);
        var departed = new Fixture();
        departed.held(original);
        when(departed.controls.replace(original, original.release("writer"))).thenReturn(true);
        departed.reconcile();
        var recovery = inOrder(departed.controls, departed.chains);
        recovery.verify(departed.controls).replace(original, original.release("writer"));
        recovery.verify(departed.chains).load(CHAIN);
        verify(departed.controls, never()).beginBuild(any(), any());

        var clearing = new Fixture();
        clearing.held(original.beginWrite("writer", new SrsReplicaControl.Write("clear", -1)));
        clearing.reconcile();
        verify(clearing.controls, never()).replace(any(), any());
        verifyNoInteractions(clearing.member);
    }

    @Test
    void anUnresolvedWriteHoldsItsOriginalAuthorityAfterLogExpiry() {
        var fixture = new Fixture();
        var pending = new SrsReplicaControl.Write("unresolved", 3);
        var original = new SrsReplicaControl(ID, ID.shortName(0), 1, 1, 1, SrsReplicaControl.Phase.READY,
                "writer", pending, ANCHOR, 0L, 2, HOME);
        fixture.held(original);
        when(fixture.log.bounds(SrsRingbuffer.ringName(CHAIN, TABLE))).thenReturn(new SrsLogBounds(8, 3));
        fixture.reconcile();
        verify(fixture.controls, never()).replace(any(), any());
        verify(fixture.controls, never()).beginBuild(any(), any());
        verifyNoInteractions(fixture.member);
        when(fixture.controls.load(ID)).thenReturn(java.util.Optional.of(original));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> fixture.coordinator.requireHealthy(ID, CHAIN))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE));
        assertThat(fixture.coordinator.failure(ID).code()).isEqualTo(IoError.SRS_CONSUMER_UNAVAILABLE.code());
        when(fixture.controls.load(ID)).thenReturn(java.util.Optional.of(original.confirmWrite("writer", pending)));
        org.assertj.core.api.Assertions.assertThatCode(() -> fixture.coordinator.requireHealthy(ID, CHAIN))
                .doesNotThrowAnyException();
    }

    @Test
    void retryableFactoryFailuresLetWaitersWaitForReattachment() {
        var fixture = new Fixture();
        var cause = new IllegalStateException("temporary target opening failure");
        fixture.recordFactoryFailure(cause);
        org.assertj.core.api.Assertions.assertThatCode(() -> fixture.coordinator.requireHealthy(ID, CHAIN))
                .doesNotThrowAnyException();
    }

    @Test
    void missingTargetDuringFactoryOpeningRemainsTerminal() {
        var fixture = new Fixture();
        var cause = new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", TABLE, "field", "collection"), null);
        fixture.recordFactoryFailure(cause);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> fixture.coordinator.requireHealthy(ID, CHAIN)).isSameAs(cause);
    }

    @Test
    void aReplacedWriterCannotBeginARebuildAfterLosingItsAuthorityCheck() {
        var fixture = new Fixture();
        var original = new SrsReplicaControl(ID, ID.shortName(0), 1, 1, 1, SrsReplicaControl.Phase.READY,
                "writer", null, ANCHOR, 0L, 2, HOME);
        fixture.held(original);
        when(fixture.log.bounds(SrsRingbuffer.ringName(CHAIN, TABLE))).thenReturn(new SrsLogBounds(8, 3));
        fixture.reconcile();
        verify(fixture.controls).replace(original, original.release("writer"));
        verify(fixture.controls, never()).beginBuild(any(), any());
        verifyNoInteractions(fixture.member);
    }

    @Test
    void anUnprovedPhysicalNameReportsItsDiagnosticWithoutOpeningATarget() {
        var fixture = new Fixture();
        when(fixture.controls.reserveFirst(ID, 1)).thenThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", TABLE, "field", "collection"), null));
        fixture.reconcile();
        assertThat(fixture.coordinator.failure(ID).code()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
        verify(fixture.controls, never()).beginBuild(any(), any());
        verifyNoInteractions(fixture.member);
    }

    @Test
    void aLostInitialBuildRaceDefersToFreshControlWithoutWriting() {
        var fixture = new Fixture();
        var reserved = SrsReplicaControl.reserved(ID, ID.shortName(0), 1).place(HOME);
        var table = new NativeSrsReplicaTable(fixture.member, mock(SrsStores.class), fixture.controls,
                fixture.sourcePort, mock(io.tapstate.adapters.pdk.PdkSinkPort.class));
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        when(fixture.controls.beginInitialBuild(reserved, "owner", 1, CHAIN)).thenReturn(java.util.Optional.empty());
        var failure = org.assertj.core.api.Assertions.catchThrowable(() -> table.beginBuild(reserved, "owner", 1, input));
        assertThat(failure).isInstanceOf(SrsReplicaControlStore.InitialBuildDeferred.class);
        fixture.recordJobFailure(failure);
        fixture.coordinator.requireHealthy(ID, CHAIN);
        verify(fixture.controls, never()).replace(any(), any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void aDrainedRejectedWriteDoesNotLeaveAnIdleLiveVertexStuck() {
        var fixture = new Fixture();
        var drained = new SrsReplicaControl(ID, ID.shortName(0), 4, 1, 1, SrsReplicaControl.Phase.READY,
                null, null, ANCHOR, 0L, 2, HOME);
        fixture.held(drained);
        when(fixture.log.bounds(anyString())).thenReturn(new SrsLogBounds(8, -1));
        var chain = mock(SrsChainState.class);
        when(chain.captureId()).thenReturn(CAPTURE);
        when(chain.servingTables()).thenReturn(java.util.Set.of(TABLE));
        when(chain.epoch()).thenReturn(1L);
        when(chain.checkpoint()).thenReturn(new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                new io.tapstate.core.event.SourceOrder(1, 0), "offset"), Map.of(TABLE, ANCHOR)));
        when(fixture.chains.load(CHAIN)).thenReturn(java.util.Optional.of(chain));
        var job = fixture.recordJobFailure(new io.tapstate.spi.sink.SinkWriteNotApplied(
                new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", CHAIN), null)));
        when(job.retryableRejection(TABLE)).thenReturn(java.util.Optional.of(drained));
        fixture.coordinator.requireHealthy(ID, CHAIN);
        var live = mock(com.hazelcast.jet.Job.class);
        when(job.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        var jobs = (Map<String, io.tapstate.runtime.srs.SrsReplicaJob>)
                org.springframework.test.util.ReflectionTestUtils.getField(fixture.coordinator, "jobs");
        jobs.put(HOME.homeJob(), job);
        fixture.reconcile();
        when(job.retryableRejection(TABLE)).thenReturn(java.util.Optional.empty());
        fixture.reconcile();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> fixture.coordinator.requireHealthy(ID, CHAIN))
                .isInstanceOf(io.tapstate.spi.sink.SinkWriteNotApplied.class);
        verify(job).attach(eq(TABLE), any());
        verify(fixture.controls, never()).beginBuild(any(), any());
        verify(live, never()).cancel();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void anUnclaimedHandoffCanBeSupersededByARebuild(boolean keyChange) {
        var f = new Fixture();
        var prior = new SrsReplicaControl(ID, ID.shortName(0), 4, 1, 1, SrsReplicaControl.Phase.READY,
                "rebuild", null, ANCHOR, 0L, 2, new SrsReplicaControl.Placement(HOME.homeJob(), "b".repeat(64)));
        var grant = prior.transfer("rebuild", "handoff:home", 2);
        f.held(grant);
        if (keyChange) {
            var saved = f.settings.configured(SOURCE, CAPTURE).getFirst();
            when(f.settings.configured(SOURCE, CAPTURE)).thenReturn(List.of(
                    new SrsReplicaSettingsStore.Settings(saved.identity(), true, saved.rowKey(), 2)));
        }
        when(f.log.bounds(anyString())).thenReturn(new SrsLogBounds(8, keyChange ? -1 : 3));
        var drained = grant.release(grant.writer());
        var live = mock(com.hazelcast.jet.Job.class);
        var previous = f.runningJob();
        when(previous.job()).thenReturn(live);
        when(live.getFuture()).thenReturn(new java.util.concurrent.CompletableFuture<>());
        when(f.controls.replace(grant, drained)).thenReturn(true);
        when(f.controls.replace(eq(drained), any())).thenReturn(true);
        f.reconcile();
        var ordered = inOrder(f.controls, f.chains);
        ordered.verify(f.controls).replace(grant, drained);
        ordered.verify(f.controls).replace(eq(drained), argThat(assigned -> assigned.placement().rebuilding()
                && assigned.placement().homeJob().equals(HOME.homeJob()) && assigned.writer() == null
                && assigned.acknowledgedThrough() == 2 && assigned.generation() == grant.generation()));
        ordered.verify(f.chains).load(CHAIN);
        verify(live, never()).cancel();
        verifyNoInteractions(f.member);
    }

    @Test
    void aFailedFactoryReleasesOnlyTheNewWriterWithoutMovingItsAck() {
        var fixture = new Fixture();
        var owned = new SrsReplicaControl(ID, ID.shortName(0), 2, 1, 1, SrsReplicaControl.Phase.READY,
                "new", null, ANCHOR, 0L, 2, HOME);
        var failure = new IllegalStateException("failed to open target");
        var drained = owned.release("new");

        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeSrsReplicaCoordinator.openOwned(fixture.controls, owned, () -> { throw failure; }))
                .hasCause(failure);

        verify(fixture.controls).replace(owned, drained);
        assertThat(drained.acknowledgedThrough()).isEqualTo(owned.acknowledgedThrough());
        assertThat(drained.collection()).isEqualTo(owned.collection());
        assertThat(drained.writer()).isNull();
    }

    @Test
    void anUnknownReleaseKeepsTheOriginalInitializationFailure() {
        var fixture = new Fixture();
        var owned = new SrsReplicaControl(ID, ID.shortName(0), 2, 1, 1, SrsReplicaControl.Phase.BUILDING,
                "new", null, ANCHOR, null, -1, HOME);
        var failure = new IllegalStateException("target preparation failed");
        var cleanup = new IllegalStateException("release outcome is unknown");
        when(fixture.controls.replace(owned, owned.release("new"))).thenThrow(cleanup);

        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NativeSrsReplicaCoordinator.openOwned(fixture.controls, owned, () -> { throw failure; }))
                .hasCause(failure);
        assertThat(failure.getSuppressed()).containsExactly(cleanup);
    }

    private static final Map<String, Object> H7 = Map.of("patient", "P1", "hospital", "H7");
    private static final Map<String, Object> H8 = Map.of("patient", "P1", "hospital", "H8");

    private static ReplayEvent change(long sequence, Op op, Map<String, Object> before, Map<String, Object> after) {
        return new ReplayEvent(new SrsItem(null, op, 1, before, after, 1, null, 1), sequence);
    }

    private static final class Replay {
        final SrsReplicaControlStore controls = mock(SrsReplicaControlStore.class);
        final SrsModelStore models = mock(SrsModelStore.class);
        final SrsLogStore log = mock(SrsLogStore.class);
        final NativeSrsReplicaTable table = new NativeSrsReplicaTable(mock(HazelcastInstance.class),
                new SrsStores(mock(SrsChainStore.class), models, log, mock(SrsConsumerStore.class)),
                controls, mock(PdkCapturePort.class), mock(io.tapstate.adapters.pdk.PdkSinkPort.class));
        final SrsReplicaControl held = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.READY, "writer", null, ANCHOR, 0L, 0, HOME);
        final NativeSrsReplicaTable.PhysicalTarget target;

        Replay(SrsReplicaSettingsStore.KeyKind kind) {
            this(kind, kind == SrsReplicaSettingsStore.KeyKind.SELECTED ? List.of() : List.of("patient", "hospital"));
        }

        Replay(SrsReplicaSettingsStore.KeyKind kind, List<String> primaryKey) {
            var key = List.of("patient", "hospital");
            var fields = List.of("patient", "hospital", "note", "other", "_id").stream()
                    .map(name -> new SourceField(name, "varchar")).toList();
            var schema = new SourceTable(TABLE, fields, primaryKey, List.of());
            var model = new SrsModel(ANCHOR.model(), SrsRingbuffer.ringName(CHAIN, TABLE), schema, 0);
            when(models.requireEvent(eq(ANCHOR.model()), eq(model.ringName()), anyLong(), isNull())).thenReturn(model);
            target = NativeSrsReplicaCoordinator.target(schema, new SrsReplicaSettingsStore.RowKey(kind, key), held.collection());
        }

        List<List<Envelope>> project(boolean fixed, ReplayEvent... changes) {
            return table.replayBatch(held, new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null),
                    target.rows(), fixed, List.of(changes));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = SrsReplicaSettingsStore.KeyKind.class, names = {"DISCOVERED", "SELECTED"})
    void retainedLogsUseTheCompleteBoundKeyAndNeverWriteAnOmittedColumn(SrsReplicaSettingsStore.KeyKind kind) {
        var f = new Replay(kind);
        when(f.controls.precedingKeys(f.held, List.of(H7))).thenReturn(List.of(H7));
        var full = Map.<String, Object>of("patient", "P1", "hospital", "H7", "note", "corrected", "other", "keep");
        var results = f.project(true, change(1, Op.UPDATE, H7, Map.of("note", "corrected")),
                change(2, Op.UPDATE, H7, full),
                change(3, Op.UPDATE, H7, java.util.Collections.singletonMap("other", null)),
                change(4, Op.UPDATE, H7, Map.of("_id", "source")));
        verify(f.controls).precedingKeys(f.held, List.of(H7));
        verifyNoMoreInteractions(f.controls);
        verify(f.models).requireEvent(ANCHOR.model(), SrsRingbuffer.ringName(CHAIN, TABLE), 1, null);
        verify(f.models).requireEvent(ANCHOR.model(), SrsRingbuffer.ringName(CHAIN, TABLE), 4, null);
        verifyNoMoreInteractions(f.models);
        for (var group : results) {
            assertThat(group).singleElement().satisfies(write -> {
                assertThat(write.op()).isEqualTo(Op.UPDATE);
                assertThat(write.before()).isEqualTo(Map.of("_id", H7));
                assertThat(write.removed()).isEmpty();
            });
        }
        assertThat(results.getFirst().getFirst().after()).isEqualTo(Map.of("_id", H7, "note", "corrected"));
        assertThat(results.get(1).getFirst().after()).isEqualTo(Map.of("_id", H7, "note", "corrected", "other", "keep"));
        assertThat(results.get(2).getFirst().after()).containsOnlyKeys("_id", "other").containsEntry("other", null);
        assertThat(results.getLast().getFirst().after()).isEqualTo(Map.of("_id", H7, "_srs_source_id", "source"));
    }

    @Test void aMoveSeesEarlierAssignmentsAndADeleteAllowsTheSameKeyToBeReused() {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.SELECTED);
        var inserted = Map.<String, Object>of("patient", "P1", "hospital", "H7", "note", "old", "other", "old");
        var batch = f.project(true, change(1, Op.INSERT, null, inserted),
                change(2, Op.UPDATE, H7, Map.of("note", "first")), change(3, Op.UPDATE, H7, Map.of("other", "second")),
                change(4, Op.UPDATE, H7, Map.of("hospital", "H8")), change(5, Op.DELETE, H8, null),
                change(6, Op.INSERT, null, inserted), change(7, Op.UPDATE, H7, Map.of("note", "third")));
        assertThat(batch.get(3)).extracting(Envelope::op).containsExactly(Op.DELETE, Op.INSERT);
        assertThat(batch.get(3).getFirst().before()).isEqualTo(Map.of("_id", H7));
        assertThat(batch.get(3).getLast().after()).isEqualTo(Map.of("_id", H8, "patient", "P1", "hospital", "H8",
                "note", "first", "other", "second"));
        assertThat(batch.getLast().getFirst().after()).isEqualTo(Map.of("_id", H7, "note", "third"));
        verify(f.controls).precedingRows(f.held, List.of(H7, H8));
    }

    private static String givenScannedMove(Replay f, SrsReplicaControl scan, ReplayEvent move,
            Map<String, Object> scanned) {
        long last = move.sequence();
        var item = move.item();
        var stored = f.target.rows().snapshot(Envelope.read(1, TABLE, scanned, null)).after();
        when(f.controls.precedingRows(eq(scan), anyList())).thenAnswer(call ->
                ((List<?>) call.getArgument(1)).contains(H8) ? List.of(stored) : List.of());
        return scanTail(f, item, last);
    }

    private static String scanTail(Replay f, SrsItem item, long last) {
        var ring = SrsRingbuffer.ringName(CHAIN, TABLE);
        when(f.log.readBatch(eq(ring), anyLong(), anyInt())).thenAnswer(call -> {
            long first = call.getArgument(1);
            int count = call.getArgument(2);
            assertThat(count).isBetween(1, 128);
            assertThat(first + count - 1).isLessThanOrEqualTo(last);
            var records = new java.util.LinkedHashMap<Long, SrsLogRecord>();
            for (long i = first; i < first + count; i++) {
                records.put(i, i == last ? new SrsLogRecord(null, item.op(), 1, item.before(), item.after(), 1, null, 1, item.rowDelta())
                        : new SrsLogRecord(null, Op.INSERT, 1, null, Map.of("patient", "P2", "hospital", "H" + i), 1, null, 1));
            }
            return new SrsLogBatch(new SrsLogBounds(last, -1), records);
        });
        return ring;
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"1,converted", "130,converted", "1,wrongTime", "130,wrongTime",
            "1,otherOwner", "130,otherOwner", "1,sameOwner", "130,sameOwner"})
    void scanEvidenceChecksAllSourceKeyFieldsAndPortableValues(int distance, String scenario) {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("patient", "other"));
        long last = distance + 1L;
        var scan = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.CATCHING_UP, "writer", null, ANCHOR, last, 0, HOME);
        var instant = java.time.Instant.parse("2026-12-01T12:00:00Z");
        boolean converted = scenario.equals("converted") || scenario.equals("wrongTime");
        Object note = converted ? new io.tapstate.core.event.ConvertedValue(instant, "DATETIME") : "changed";
        var before = Map.<String, Object>of("patient", "P1", "hospital", "H7", "other", 9, "note", note);
        var after = Map.<String, Object>of("patient", "P1", "hospital", "H8", "other", 9, "note", note);
        var delta = new io.tapstate.core.event.RowDelta("patient", List.of("other", "hospital", "note"), List.of(), true);
        var patch = change(1, Op.UPDATE, Map.of("patient", "P1", "hospital", "H7",
                "other", scenario.equals("otherOwner") ? 8 : 9), Map.of("note", note));
        var move = new ReplayEvent(new SrsItem(null, Op.UPDATE, 1, before, after, 1, null, 1, delta), last);
        var scanned = new java.util.LinkedHashMap<>(after);
        if (converted) scanned.put("note", scenario.equals("converted") ? instant : instant.plusMillis(1));
        givenScannedMove(f, scan, move, scanned);
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        var events = distance == 1 ? List.of(patch, move) : List.of(patch);
        if (scenario.equals("converted") || scenario.equals("sameOwner")) {
            var result = f.table.replayBatch(scan, input, f.target.rows(), true, events);
            assertThat(result).hasSize(events.size()).allSatisfy(batch -> assertThat(batch).isEmpty());
        } else {
            rejected(() -> f.table.replayBatch(scan, input, f.target.rows(), true, events),
                    IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        }
        verify(f.controls, never()).replace(any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"1,true", "2,true", "130,true", "1,false", "2,false", "130,false"})
    void aScanMayAlreadyContainTheMoveAfterAnEarlierPatch(int distance, boolean sameOwner) {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.SELECTED);
        long last = 1L + distance;
        var scan = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.CATCHING_UP, "writer", null, ANCHOR, last, 0, HOME);
        var before = Map.<String, Object>of("patient", "P1", "hospital", "H7", "other", 8, "note", "changed");
        var after = Map.<String, Object>of("patient", "P1", "hospital", "H8", "other", 8, "note", "changed");
        var delta = new io.tapstate.core.event.RowDelta("other", List.of("patient", "hospital", "note"), List.of(), true);
        var patch = change(1, Op.UPDATE, H7, Map.of("note", "changed"));
        var move = new ReplayEvent(new SrsItem(null, Op.UPDATE, 1, before, after, 1, null, 1, delta), last);
        var scanned = new java.util.LinkedHashMap<>(after);
        if (!sameOwner) scanned.put("other", 9);
        var ring = givenScannedMove(f, scan, move, scanned);
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        var events = distance == 1 ? List.of(patch, move) : List.of(patch, change(2, Op.UPDATE, H7, Map.of("note", "changed")));
        if (sameOwner) {
            var result = f.table.replayBatch(scan, input, f.target.rows(), true, events);
            assertThat(result).hasSize(events.size()).allSatisfy(batch -> assertThat(batch).isEmpty());
        } else {
            rejected(() -> f.table.replayBatch(scan, input, f.target.rows(), true, events),
                    IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        }
        verify(f.log, times((distance - 1 + 127) / 128)).readBatch(eq(ring), anyLong(), anyInt());
        verify(f.controls, never()).replace(any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"1,9", "130,9", "1,8", "130,8"})
    void aScannedDeletionCannotCoverAnUpdateOfADifferentSourceOwner(int distance, int owner) {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.SELECTED, List.of("patient", "other"));
        long last = distance + 1L;
        var scan = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.CATCHING_UP, "writer", null, ANCHOR, last, 0, HOME);
        var patch = change(1, Op.UPDATE, Map.of("patient", "P1", "hospital", "H7", "other", owner),
                Map.of("note", "changed"));
        var deleted = change(last, Op.DELETE, Map.of("patient", "P1", "hospital", "H7", "other", 9), null);
        scanTail(f, deleted.item(), last);
        var events = distance == 1 ? List.of(patch, deleted) : List.of(patch);
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        if (owner == 9) {
            var writes = f.table.replayBatch(scan, input, f.target.rows(), true, events);
            assertThat(writes).hasSize(events.size());
            assertThat(writes.getFirst()).isEmpty();
            if (distance == 1) assertThat(writes.getLast()).extracting(Envelope::op).containsExactly(Op.DELETE);
        } else {
            rejected(() -> f.table.replayBatch(scan, input, f.target.rows(), true, events),
                    IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        }
        verify(f.controls, never()).replace(any(), any());
    }

    @Test void aReusedKeyCannotJustifyAnEarlierMissingPatch() {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.SELECTED);
        var scan = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.CATCHING_UP, "writer", null, ANCHOR, 3L, 0, HOME);
        var events = List.of(change(1, Op.UPDATE, H7, Map.of("note", "missing")),
                change(2, Op.INSERT, null, H7), change(3, Op.DELETE, H7, null));
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        rejected(() -> f.table.replayBatch(scan, input, f.target.rows(), true, events),
                IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        verifyNoInteractions(f.log);
        verify(f.controls, never()).replace(any(), any());
    }

    @Test void onlyTheExactScannedPostMoveImageCanExplainAnAlreadyOccupiedDestination() {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.SELECTED);
        var duringScan = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.CATCHING_UP, "writer", null, ANCHOR, 1L, 0, HOME);
        var before = Map.<String, Object>of("patient", "P1", "hospital", "H7", "other", 8);
        var after = Map.<String, Object>of("patient", "P1", "hospital", "H8", "other", 8);
        var delta = new io.tapstate.core.event.RowDelta("other", List.of("patient", "hospital"), List.of(), true);
        var event = new ReplayEvent(new SrsItem(null, Op.UPDATE, 1, before, after, 1, null, 1, delta), 1);
        var exact = f.target.rows().snapshot(Envelope.read(1, TABLE, after, null)).after();
        var other = new java.util.LinkedHashMap<>(exact);
        other.put("other", 9);
        when(f.controls.precedingRows(duringScan, List.of(H7, H8))).thenReturn(List.of(exact)).thenReturn(List.of(other));
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        assertThat(f.table.replayBatch(duringScan, input, f.target.rows(), true, List.of(event))).containsExactly(List.of());
        rejected(() -> f.table.replayBatch(duringScan, input, f.target.rows(), true, List.of(event)),
                IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        when(f.controls.precedingRows(f.held, List.of(H7, H8))).thenReturn(List.of(exact));
        rejected(() -> f.project(true, event), IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
    }

    @Test void ambiguousOperationsLostPredecessorsAndOccupiedDestinationsStopAtTheirOwnSequence() {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.DISCOVERED);
        var update = change(1, Op.UPDATE, H7, Map.of("note", "corrected"));
        rejected(() -> f.project(false, update), IoError.SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN, 1);
        rejected(() -> f.project(true, change(1, Op.UPDATE, H7, Map.of("$inc", 2))),
                IoError.SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN, 1);
        rejected(() -> f.project(true, change(1, Op.UPDATE, Map.of("patient", "P1"), H7)),
                IoError.SRS_REPLICA_UPDATE_KEY_UNPROVEN, 1);
        rejected(() -> f.project(true, update), IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        when(f.controls.precedingKeys(f.held, List.of(H7))).thenReturn(List.of(H7));
        rejected(() -> f.project(true, change(1, Op.DELETE, H7, null), change(2, Op.UPDATE, H7, Map.of("note", "x"))),
                IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 2);
        when(f.controls.precedingRows(f.held, List.of(H7, H8))).thenReturn(List.of(Map.of("_id", H7), Map.of("_id", H8)));
        rejected(() -> f.project(true, change(1, Op.UPDATE, H7, Map.of("hospital", "H8"))),
                IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, 1);
        verify(f.controls, never()).replace(any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"move", "pair", "split", "differentRow", "wrongOwner",
            "missing", "unconfirmed", "sameEpoch", "newToken", "differentPatch", "differentTime", "intervening"})
    void onlyAnAcknowledgedMoveRepeatedAtTheCaptureBoundaryCanExplainAMissingKey(String scenario) {
        var f = new Replay(SrsReplicaSettingsStore.KeyKind.DISCOVERED);
        var input = new NativeSrsReplicaTable.ReplicaSource(CHAIN, TABLE, null);
        var from = Map.<String, Object>of("patient", "P1", "hospital", "H7", "note", "original");
        var edited = Map.<String, Object>of("patient", "P1", "hospital", "H7", "note", "edited");
        var moved = Map.<String, Object>of("patient", "P1", "hospital", "H8", "note", "edited");
        var replacement = Map.<String, Object>of("patient", "P1", "hospital", "H7", "note", "new");
        var stored = f.target.rows().snapshot(Envelope.read(1, TABLE, moved, null)).after();
        when(f.controls.precedingRows(any(), anyList())).thenAnswer(call ->
                ((List<?>) call.getArgument(1)).contains(H8) ? List.of(scenario.equals("differentRow")
                        ? Map.of("_id", H8, "patient", "P1", "hospital", "H8", "note", "other") : stored) : List.of());
        var key = new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, CAPTURE);
        var previous = new WorkloadClaimFence(scenario.equals("wrongOwner")
                ? new WorkloadClaimKey("cluster", WorkloadClaimType.CAPTURE, "another") : key,
                new WorkloadOwner("node", "first"), 2, 0, 1);
        var next = new WorkloadClaimFence(key, new WorkloadOwner("node", "second"), 3, 0, 1);
        long epoch = scenario.equals("sameEpoch") ? 1 : 2;
        var model = new SrsModelKey(CHAIN, TABLE, "cache", epoch, 1);
        String ring = SrsRingbuffer.ringName(CHAIN, TABLE);
        var schema = new SourceTable(TABLE, List.of("patient", "hospital", "note").stream()
                .map(column -> new SourceField(column, "varchar")).toList(), List.of("patient", "hospital"), List.of());
        when(f.models.requireEvent(eq(model), eq(ring), anyLong(), eq(next))).thenReturn(new SrsModel(model, ring, schema, 3));
        var records = new java.util.LinkedHashMap<Long, SrsLogRecord>();
        var delta = new io.tapstate.core.event.RowDelta("patient", List.of("hospital", "note"), List.of(), true);
        records.put(1L, new SrsLogRecord("patch", Op.UPDATE, 11, scenario.equals("differentPatch") ? replacement : from,
                edited, 1, previous, 1, delta));
        if (!scenario.equals("missing")) records.put(2L, new SrsLogRecord("move", Op.UPDATE,
                scenario.equals("differentTime") ? 10 : 12, edited, moved, 1, previous, 1));
        boolean pair = !scenario.equals("move");
        if (pair) records.put(3L, new SrsLogRecord(null, Op.UPDATE, 11, from, edited, 1, next, epoch, delta));
        if (scenario.equals("intervening")) records.put(3L, new SrsLogRecord(null, Op.INSERT, 11, null, from, 1, next, epoch));
        long last = pair ? 4 : 3;
        records.put(last, new SrsLogRecord(scenario.equals("newToken") ? "unrelated" : null,
                Op.UPDATE, 12, edited, moved, 1, next, epoch));
        when(f.log.readBatch(eq(ring), anyLong(), anyInt())).thenAnswer(call -> {
            long first = call.getArgument(1);
            int size = call.getArgument(2);
            assertThat(size).isBetween(1, 128);
            return new SrsLogBatch(new SrsLogBounds(last, -1), new java.util.TreeMap<>(records)
                    .subMap(first, first + size));
        });
        var events = new java.util.ArrayList<ReplayEvent>();
        records.forEach((seq, r) -> {
            if (seq >= 3) events.add(new ReplayEvent(new SrsItem(r.srcToken() == null ? null
                    : new io.tapstate.spi.capture.SourcePosition(r.srcToken()), r.op(), r.ts(), r.before(),
                    r.after(), 1, next, epoch, r.rowDelta()), seq));
        });
        var control = new SrsReplicaControl(ID, ID.shortName(0), 3, 2, 4,
                SrsReplicaControl.Phase.READY, "writer", null, ANCHOR, 0L, scenario.equals("unconfirmed") ? 1 : 2, HOME);
        if (scenario.equals("split")) {
            assertThat(f.table.replayBatch(control, input, f.target.rows(), true, List.of(events.getFirst())))
                    .containsExactly(List.of());
            var advanced = new SrsReplicaControl(ID, ID.shortName(0), 4, 2, 4,
                    SrsReplicaControl.Phase.READY, "writer", null, ANCHOR, 0L, 3, HOME);
            assertThat(f.table.replayBatch(advanced, input, f.target.rows(), true, List.of(events.getLast())))
                    .containsExactly(List.of());
        } else if (scenario.equals("move") || scenario.equals("pair")) {
            events.add(new ReplayEvent(new SrsItem(null, Op.INSERT, 13, null, replacement, 1, next, epoch), last + 1));
            var writes = f.table.replayBatch(control, input, f.target.rows(), true, events);
            assertThat(writes).hasSize(events.size());
            assertThat(writes.subList(0, events.size() - 1)).allSatisfy(batch -> assertThat(batch).isEmpty());
            assertThat(writes.getLast()).singleElement().satisfies(row ->
                    assertThat(row.after()).containsEntry("_id", H7).containsEntry("note", "new"));
        } else {
            if (scenario.equals("intervening")) events.removeFirst();
            rejected(() -> f.table.replayBatch(control, input, f.target.rows(), true, events),
                    IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE, events.getFirst().sequence());
        }
        verify(f.controls, never()).replace(any(), any());
    }

    private static void rejected(Runnable attempt, IoError code, long sequence) {
        org.assertj.core.api.Assertions.assertThatThrownBy(attempt::run).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(code);
            assertThat(error.args()).containsEntry("sequence", sequence).containsEntry("table", TABLE);
        });
    }

    private static final class Fixture {
        final SrsReplicaControlStore controls = mock(SrsReplicaControlStore.class);
        final SrsChainStore chains = mock(SrsChainStore.class);
        final SrsLogStore log = mock(SrsLogStore.class);
        final HazelcastInstance member = mock(HazelcastInstance.class);
        final PdkCapturePort sourcePort = mock(PdkCapturePort.class);
        final CapturePreparation capture = mock(CapturePreparation.class);
        final SourceResource source = new SourceResource(SOURCE, null, "mongodb", Map.of("database", "db"),
                SourceMode.CDC, null, null, null);
        final SrsReplicaSettingsStore settings = mock(SrsReplicaSettingsStore.class);
        final NativeSrsReplicaCoordinator coordinator;

        Fixture() {
            var configuration = mock(MongoConfigurationDomain.class);
            when(configuration.srsReplicaSettings()).thenReturn(settings);
            var identity = new SrsReplicaSettingsStore.Identity(SOURCE, CAPTURE, "db", "", TABLE);
            var key = new SrsReplicaSettingsStore.RowKey(SrsReplicaSettingsStore.KeyKind.DISCOVERED, List.of("_id"));
            when(settings.get(identity)).thenReturn(java.util.Optional.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
            when(settings.configured(SOURCE, CAPTURE)).thenReturn(List.of(new SrsReplicaSettingsStore.Settings(identity, true, key, 1)));
            when(capture.captureId()).thenReturn(CAPTURE);
            when(capture.chainId()).thenReturn(CHAIN);
            var bound = mock(StorageRuntime.Bound.class);
            var cache = mock(MongoCacheDomain.class);
            when(bound.cache()).thenReturn(cache);
            when(bound.preparation()).thenReturn(CACHE);
            when(cache.srsReplicaControls(eq(CACHE.businessScope()), any(Runnable.class))).thenReturn(controls);
            when(controls.placeDrained(anyMap())).thenReturn(true);
            var stores = new SrsStores(chains, mock(SrsModelStore.class), log, mock(SrsConsumerStore.class));
            when(cache.runtimeSrs(CACHE.businessScope(), ACTIVE)).thenReturn(stores);
            var port = mock(ThreeLayerStorePort.class);
            var management = mock(NativeSrsManagement.class);
            when(port.srsManagement()).thenReturn(management);
            when(management.cacheConnection()).thenReturn(new ConnectionConfig("cache", "mongodb", Map.of()));
            coordinator = new NativeSrsReplicaCoordinator(configuration, bound, port, member, mock(ConnectorProvisioner.class), ACTIVE);
        }

        void recordFactoryFailure(RuntimeException cause) {
            var control = new SrsReplicaControl(ID, ID.shortName(0), 2, 1, 1,
                    SrsReplicaControl.Phase.BUILDING, "writer", null, ANCHOR, null, -1, HOME);
            var failure = org.assertj.core.api.Assertions.catchThrowable(() ->
                    NativeSrsReplicaCoordinator.openOwned(controls, control, () -> { throw cause; }));
            recordJobFailure(failure);
        }

        io.tapstate.runtime.srs.SrsReplicaJob recordJobFailure(Throwable failure) {
            var job = runningJob();
            when(job.failure(TABLE)).thenReturn(java.util.Optional.of(failure));
            return job;
        }

        @SuppressWarnings("unchecked")
        io.tapstate.runtime.srs.SrsReplicaJob runningJob() {
            var job = mock(io.tapstate.runtime.srs.SrsReplicaJob.class);
            var running = (Map<SrsReplicaId, io.tapstate.runtime.srs.SrsReplicaJob>)
                    org.springframework.test.util.ReflectionTestUtils.getField(coordinator, "running");
            running.put(ID, job);
            return job;
        }

        void held(SrsReplicaControl original) {
            when(controls.loadAll(List.of(ID))).thenReturn(Map.of(ID, original));
        }

        void reconcile() {
            var model = new SourceModel(List.of(new SourceTable(TABLE, List.of(new SourceField("_id", "objectId")),
                    List.of("_id"), List.of())));
            var config = new CaptureConfig("mongodb", source.config(), List.of(TABLE), new PipelineNode("flow", SOURCE), null);
            coordinator.reconcile(source, capture, config, model, sourcePort, ACTIVE);
        }
    }
}
