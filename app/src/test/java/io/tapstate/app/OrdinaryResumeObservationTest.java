package io.tapstate.app;

import io.tapstate.core.lifecycle.CaptureReading;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DeliveryReading;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.SnapshotReading;
import io.tapstate.core.lifecycle.StageReading;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.StorePort;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

class OrdinaryResumeObservationTest {
    @Test
    void publicationUsesTheConfirmedBaselineOnlyForTheMatchingSuccessor() {
        String id = "orders";
        var scope = new PipelineIntentScope("cluster", 1, "cache", id, 1);
        var fence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, id),
                new WorkloadOwner("owner", "boot"), 1, 1, 1);
        long job = 8;
        var checkpoint = new CheckpointDoc(id, StateJson.of(PipelineState.RUNNING), 3, Instant.ofEpochMilli(5000));
        var state = mock(ScopedPipelineStateStore.class);
        var engine = mock(Engine.class);
        var run = mock(Engine.Run.class);
        var resume = mock(Engine.OrdinaryResume.class);
        var store = mock(StorePort.class);
        var observations = mock(ObservationStore.class);
        var captures = mock(PipelineCaptureCoordinator.class);
        var snapshot = new ObservationPublisher.CaptureSample(SnapshotReading.NONE, SnapshotReading.NONE, Map.of(), null);
        when(store.state()).thenReturn(mock(StateStore.class));
        when(store.observations()).thenReturn(observations);
        when(captures.capturedRows(id)).thenReturn(CaptureReading.NONE);
        when(engine.stageDurations(id)).thenReturn(StageReading.NONE);
        var original = Instant.ofEpochMilli(1000);
        var resumed = Instant.ofEpochMilli(2000);
        var raw = new DeliveryReading(Map.of(id, Map.of("insert", 2L)), Map.of(), Map.of(), resumed, Map.of());
        when(engine.deliveryReading(id)).thenReturn(raw);
        var publisher = new RuntimeConvergenceConfiguration().observationPublisher(store, engine, captures);
        assertThat(publisher.publishRunning(scope, checkpoint, observations, snapshot, () -> true, state)
                .orElseThrow().observation().metrics()).containsEntry("records.out", 2L);

        var before = new DeliveryReading(Map.of(id, Map.of("insert", 7L)), Map.of(), Map.of(), original, Map.of());
        var saved = ObservationPublisher.NativeSample.from(job, id, original, CaptureReading.NONE, before, StageReading.NONE);
        var binding = new ResumeMetrics.Binding(new ResumeMetrics.Baseline(2, 1, fence, job, saved.facts(), false), 3, fence);
        when(engine.hasOrdinaryResume(id)).thenReturn(true);
        when(engine.captureRun(id)).thenReturn(Optional.of(run));
        when(run.metricResume()).thenReturn(resume);
        when(resume.binding()).thenReturn(binding);
        when(state.matchesOrdinaryResume(checkpoint, binding)).thenReturn(true);
        assertThat(publisher.publishRunning(scope, checkpoint, observations, snapshot, () -> true, state)).isEmpty();

        var manifest = new OperatorRunManifest(id, "job-manifest", List.of());
        when(run.metrics()).thenReturn(Optional.of(new Engine.RunMetrics(job, manifest, CaptureReading.NONE, raw,
                StageReading.NONE, 11L)));
        when(run.matchMetricResume(resume, 11L)).thenReturn(Engine.MetricResumeMatch.AWAITING_ORDER);
        assertThat(publisher.publishRunning(scope, checkpoint, observations, snapshot, () -> true, state)).isEmpty();

        when(run.matchMetricResume(resume, 11L)).thenReturn(Engine.MetricResumeMatch.CARRY);
        var output = ResumeMetrics.Producer.OUT;
        when(resume.window(job, Map.of(output, resumed.toEpochMilli()))).thenReturn(
                new ResumeMetrics.Window(3, job, Map.of(output, new ResumeMetrics.Slot(resumed.toEpochMilli(), true))));
        var continued = publisher.publishRunning(scope, checkpoint, observations, snapshot, () -> true, state)
                .orElseThrow().observation();
        assertThat(continued.metrics()).containsEntry("records.out", 9L);
        assertThat(continued.facts()).filteredOn(fact -> fact.name().equals("tapstate.pipeline.records"))
                .singleElement().satisfies(fact -> assertThat(fact.points()).singleElement()
                        .satisfies(point -> assertThat(point.startTime()).isEqualTo(original)));

        when(run.matchMetricResume(resume, 11L)).thenReturn(Engine.MetricResumeMatch.RAW);
        assertThat(publisher.publishRunning(scope, checkpoint, observations, snapshot, () -> true, state)
                .orElseThrow().observation().metrics()).containsEntry("records.out", 2L);
    }

    @Test
    void anOrdinaryResumeCanUseOnlyThePausedCandidateForItsClaimJobAndIntent() {
        String id = "orders";
        var scope = new PipelineIntentScope("cluster", 1, "cache", id, 1);
        var key = new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, id);
        var fence = new WorkloadClaimFence(key, new WorkloadOwner("owner", "boot"), 1, 1, 1);
        var other = new WorkloadClaimFence(key, new WorkloadOwner("owner", "different-boot"), 2, 1, 1);
        var paused = new CheckpointDoc(id, StateJson.of(PipelineState.PAUSED), 2, Instant.EPOCH);
        var running = new CheckpointDoc(id, StateJson.of(PipelineState.RUNNING), 3, Instant.EPOCH);
        var backing = mock(StateStore.class, withSettings().extraInterfaces(StateStore.MetricReader.class));
        var views = mock(PipelineStoreViews.class);
        when(views.pipelineStates(scope)).thenReturn(backing);
        var intent = new PipelineIntentSnapshot(scope, 3, new DesiredState(id, PipelineState.RUNNING, "revision"));
        var state = new ScopedPipelineStateStore(intent, () -> fence, views, () -> {});
        var reader = (StateStore.MetricReader) backing;
        var baseline = new ResumeMetrics.Baseline(2, 1, fence, 8, List.of(), false);

        assertThat(state.pauseCandidate(8)).isEmpty();
        when(reader.readForMetrics(id)).thenReturn(Optional.of(new ResumeMetrics.Checkpoint(paused, null, 0, null, baseline)));
        assertThat(state.read(id)).contains(paused);
        assertThat(state.pauseCandidate(8)).contains(baseline);
        assertThat(state.pauseCandidate(9)).isEmpty();
        assertThat(state.matchesOrdinaryResume(running, new ResumeMetrics.Binding(baseline, 3, fence))).isTrue();
        assertThat(state.matchesOrdinaryResume(running, new ResumeMetrics.Binding(baseline, 4, fence))).isFalse();
        assertThat(state.matchesOrdinaryResume(running, new ResumeMetrics.Binding(baseline, 3, other))).isFalse();
        assertThat(state.matchesOrdinaryResume(paused, new ResumeMetrics.Binding(baseline, 3, fence))).isFalse();

        var staleCandidates = List.of(new ResumeMetrics.Baseline(2, 1, other, 8, List.of(), false),
                new ResumeMetrics.Baseline(2, 0, fence, 8, List.of(), false),
                new ResumeMetrics.Baseline(1, 1, fence, 8, List.of(), false),
                new ResumeMetrics.Baseline(2, 1, fence, 8, List.of(), true));
        for (var stale : staleCandidates) {
            when(reader.readForMetrics(id)).thenReturn(Optional.of(new ResumeMetrics.Checkpoint(paused, null, 0, null, stale)));
            state.read(id);
            assertThat(state.pauseCandidate(8)).isEmpty();
        }
        when(reader.readForMetrics(id)).thenReturn(Optional.of(new ResumeMetrics.Checkpoint(running, null, 0, null, baseline)));
        state.read(id);
        assertThat(state.pauseCandidate(8)).isEmpty();
    }

}
