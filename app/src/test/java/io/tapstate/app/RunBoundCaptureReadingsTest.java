package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.JetService;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.JobStatus;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CaptureReading;
import io.tapstate.core.lifecycle.ExecutionPlan;
import io.tapstate.core.lifecycle.InitialLoad;
import io.tapstate.core.lifecycle.SnapshotReading;
import io.tapstate.core.lifecycle.TableSnapshot;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RunBoundCaptureReadingsTest {
    @Test void oneSampleKeepsTheOriginalRunAndRejectsReplacementWithoutReusingFacts() {
        var captures = mock(PipelineCaptureCoordinator.class);
        var run = mock(PipelineCaptureCoordinator.class);
        var selected = new AtomicReference<>(Optional.of(ORIGINAL));
        when(captures.forRun(SCOPE, CLAIM, ORIGINAL)).thenReturn(run);
        var sample = new io.tapstate.runtime.scheduler.CaptureMeasurements(
                SnapshotReading.NONE, SnapshotReading.NONE, null, Optional.of(Map.of("orders", "acked")));
        when(run.measurements("flow", null, BEGAN)).thenReturn(sample);
        var readings = new RunBoundCaptureReadings(captures, ignored -> selected.get(), ignored -> CaptureReading.NONE);
        assertThat(readings.measurements("flow", null, BEGAN)).isSameAs(sample);
        when(run.measurements("flow", null, BEGAN)).thenAnswer(call -> {
            selected.set(Optional.empty());
            return sample;
        });
        assertThatThrownBy(() -> readings.measurements("flow", null, BEGAN)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(readings.measurements("flow", null, BEGAN)).isSameAs(io.tapstate.runtime.scheduler.CaptureMeasurements.NONE);
        verify(run, times(2)).measurements("flow", null, BEGAN);
    }
    private static final PipelineIntentScope SCOPE = new PipelineIntentScope("cluster", 1, "cache", "flow", 7);
    private static final WorkloadClaimFence CLAIM = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
            new WorkloadOwner("node", "boot"), 2, 3, 1);
    private static final ExecutionFence ORIGINAL = new ExecutionFence(SCOPE, CLAIM);
    private static final Instant BEGAN = Instant.parse("2026-01-01T00:00:00Z");

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void revokedSampleStopsBeforeArrivalsOrTheFinalIdentityLookup(boolean interruptDuringArrivals) {
        var readings = new RunBoundCaptureReadings(new NoOpCaptureCoordinator(), id -> {
            assertThat(Thread.currentThread().isInterrupted()).as("identity lookup after interruption").isFalse();
            if (!interruptDuringArrivals) Thread.currentThread().interrupt();
            return Optional.of(ORIGINAL);
        }, id -> {
            assertThat(Thread.currentThread().isInterrupted()).as("arrival lookup after interruption").isFalse();
            Thread.currentThread().interrupt();
            return CaptureReading.NONE;
        });
        assertRevoked(() -> readings.capturedRows("flow"));
    }

    @ParameterizedTest @ValueSource(strings = {"config", "status", "metrics"})
    void revokedSampleStopsBeforeTheNextJobRead(String nextRead) {
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new java.util.concurrent.ConcurrentHashMap<>());
        var jet = mock(JetService.class);
        when(member.getJet()).thenReturn(jet);
        var engine = new Engine(member);
        var job = mock(Job.class);
        when(job.getConfig()).thenThrow(new AssertionError("config read after interruption"));
        when(job.getMetrics()).thenThrow(new AssertionError("metrics read after interruption"));
        when(jet.getJob("flow")).thenAnswer(call -> {
            if (!nextRead.equals("metrics")) Thread.currentThread().interrupt();
            return job;
        });
        when(job.getStatus()).thenAnswer(call -> {
            assertThat(Thread.currentThread().isInterrupted()).as("status read after interruption").isFalse();
            Thread.currentThread().interrupt();
            return JobStatus.RUNNING;
        });
        if (nextRead.equals("config")) assertRevoked(() -> engine.captureRun("flow"));
        else assertRevoked(() -> engine.capturedRows("flow"));
    }

    private static void assertRevoked(java.util.function.Supplier<?> read) {
        var refusal = ThreeLayerStorePort.refused();
        try {
            assertThatThrownBy(() -> ConvergenceDriver.measurePeriodic("flow", () -> { throw refusal; }, read))
                    .isSameAs(refusal);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test void noCurrentEngineRunReportsAbsenceWithoutReadingAnOldCapture() {
        var captures = mock(PipelineCaptureCoordinator.class);
        var readings = new RunBoundCaptureReadings(captures, ignored -> Optional.empty(), ignored -> { throw new AssertionError("no current run"); });
        assertThat(readings.snapshotProgress("flow")).isEqualTo(SnapshotReading.NONE);
        assertThat(readings.runSnapshotProgress("flow")).isEqualTo(SnapshotReading.NONE);
        assertThat(readings.capturedRows("flow")).isEqualTo(CaptureReading.NONE);
        verifyNoInteractions(captures);
    }

    @Test void allThreeReadingsUseTheExactOriginalRunAndKeepTheirDifferentMeanings() {
        var captures = mock(PipelineCaptureCoordinator.class);
        var run = mock(PipelineCaptureCoordinator.class);
        when(captures.forRun(SCOPE, CLAIM, ORIGINAL)).thenReturn(run);
        var completed = new SnapshotReading(Map.of("orders", new TableSnapshot(20, null, null)), BEGAN);
        var current = new SnapshotReading(Map.of("orders", new TableSnapshot(1, null, null)), BEGAN);
        var received = new CaptureReading(Map.of("orders", Map.of("r", 1L, "u", 3L)), Map.of("orders", 40L), BEGAN);
        when(run.snapshotProgress("flow")).thenReturn(completed);
        when(run.runSnapshotProgress("flow")).thenReturn(current);
        var readings = new RunBoundCaptureReadings(captures, ignored -> Optional.of(ORIGINAL), ignored -> received);
        assertThat(readings.snapshotProgress("flow")).isEqualTo(completed);
        assertThat(readings.runSnapshotProgress("flow")).isEqualTo(current);
        assertThat(readings.capturedRows("flow")).isEqualTo(received);
        verify(captures, times(2)).forRun(SCOPE, CLAIM, ORIGINAL);
        verify(captures, never()).snapshotProgress(anyString());
        verify(captures, never()).runSnapshotProgress(anyString());
        verify(captures, never()).capturedRows(anyString());
        verify(run, never()).capturedRows(anyString());
    }

    @Test void initialLoadUsesTheOriginalRunAndRefusesReplacementDuringTheRead() {
        var captures = mock(PipelineCaptureCoordinator.class);
        var run = mock(PipelineCaptureCoordinator.class);
        when(captures.forRun(SCOPE, CLAIM, ORIGINAL)).thenReturn(run);
        var selected = new AtomicReference<>(Optional.of(ORIGINAL));
        var plan = new ExecutionPlan("flow", 2L, 3L, 1L, java.util.List.of("node"), java.util.List.of(), BEGAN);
        var load = new InitialLoad(InitialLoad.executionKey(plan), BEGAN, "snapshot_only", Map.of());
        when(run.initialLoad("flow", plan, BEGAN)).thenReturn(load);
        var readings = new RunBoundCaptureReadings(captures, ignored -> selected.get(), ignored -> CaptureReading.NONE);
        assertThat(readings.initialLoad("flow", plan, BEGAN)).isSameAs(load);
        when(run.initialLoad("flow", plan, BEGAN)).thenAnswer(call -> { selected.set(Optional.empty()); return load; });
        assertThatThrownBy(() -> readings.initialLoad("flow", plan, BEGAN)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        assertThat(readings.initialLoad("flow", plan, BEGAN)).isNull();
        verify(run, times(2)).initialLoad("flow", plan, BEGAN);
        verify(captures, never()).initialLoad(anyString(), any(), any());
    }

    @Test void jobReplacementDuringArrivalCollectionRefusesItsCounters() {
        var captures = mock(PipelineCaptureCoordinator.class);
        var selected = new AtomicReference<>(Optional.of(ORIGINAL));
        var readings = new RunBoundCaptureReadings(captures, ignored -> selected.get(), ignored -> {
            selected.set(Optional.empty());
            return new CaptureReading(Map.of("orders", Map.of("i", 10L)), Map.of(), BEGAN);
        });
        assertThatThrownBy(() -> readings.capturedRows("flow")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        verifyNoInteractions(captures);
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void replacementOrRemovalDuringAReadRefusesTheOldResult(boolean replaced) {
        var captures = mock(PipelineCaptureCoordinator.class);
        var run = mock(PipelineCaptureCoordinator.class);
        when(captures.forRun(SCOPE, CLAIM, ORIGINAL)).thenReturn(run);
        var selected = new AtomicReference<>(Optional.of(ORIGINAL));
        when(run.snapshotProgress("flow")).thenAnswer(call -> {
            selected.set(replaced ? Optional.of(new ExecutionFence(new PipelineIntentScope("cluster", 1, "cache", "flow", 8),
                    new WorkloadClaimFence(CLAIM.key(), new WorkloadOwner("node", "replacement"), 3, 4, 2))) : Optional.empty());
            return new SnapshotReading(Map.of("orders", new TableSnapshot(20, null, null)), BEGAN);
        });
        var readings = new RunBoundCaptureReadings(captures, ignored -> selected.get(), ignored -> CaptureReading.NONE);
        assertThatThrownBy(() -> readings.snapshotProgress("flow")).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
    }
}
