package io.tapstate.runtime.scheduler;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.*;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** The converge loop's fixed physical state view; the original claim is captured before each write's callbacks. */
public final class ScopedPipelineStateStore implements StateStore {
    private final PipelineIntentScope scope;
    private final long intentRevision;
    private final Supplier<WorkloadClaimFence> originalClaim;
    private final PipelineStoreViews views;
    private final Runnable requireActive;
    private final AtomicReference<ResumeMetrics.Checkpoint> measured = new AtomicReference<>();
    private Consumer<CheckpointDoc> checkpointListener;

    public void onCommittedCheckpoint(Consumer<CheckpointDoc> listener) {
        checkpointListener = Objects.requireNonNull(listener);
    }

    private CasOutcome committed(CasOutcome outcome) {
        if (checkpointListener != null && outcome instanceof CasOutcome.Applied applied) {
            checkpointListener.accept(applied.next());
        }
        return outcome;
    }

    public ScopedPipelineStateStore(PipelineIntentScope scope,Supplier<WorkloadClaimFence> originalClaim,PipelineStoreViews views,Runnable requireActive) {
        this(scope, 0L, originalClaim, views, requireActive);
    }

    public ScopedPipelineStateStore(PipelineIntentSnapshot intent, Supplier<WorkloadClaimFence> claim,
            PipelineStoreViews views, Runnable requireActive) {
        this(intent.scope(), intent.intentRevision(), claim, views, requireActive);
    }

    private ScopedPipelineStateStore(PipelineIntentScope scope, long revision, Supplier<WorkloadClaimFence> originalClaim,
            PipelineStoreViews views, Runnable requireActive) {
        this.intentRevision = revision;
        this.scope = Objects.requireNonNull(scope,"scope"); this.originalClaim = Objects.requireNonNull(originalClaim,"originalClaim");
        this.views = Objects.requireNonNull(views,"views"); this.requireActive = Objects.requireNonNull(requireActive,"requireActive");
    }
    public boolean unavailable() {
        var current = measured.get();
        return intentRevision > 0 && current != null && current.unavailableRevision() == intentRevision;
    }

    public Optional<ResumeMetrics.Baseline> pauseCandidate(long jobId) {
        var current = measured.get();
        if (current == null || StateJson.parse(current.state().stateJson()) != PipelineState.PAUSED) return Optional.empty();
        var candidate = current.pauseCandidate();
        return Optional.ofNullable(candidate).filter(value -> !value.unavailable()
                && value.origin().equals(originalClaim.get()) && value.jobId() == jobId
                && value.epoch() + 1 == current.state().epoch() && value.pauseRevision() + 1 == intentRevision);
    }

    public boolean matchesOrdinaryResume(CheckpointDoc expected, ResumeMetrics.Binding binding) {
        return binding.revision() == intentRevision && binding.fence().equals(originalClaim.get())
                && binding.baseline().epoch() + 2 == expected.epoch();
    }

    public ResumeMetrics.Binding latestBinding() {
        var current = measured.get();
        return current == null ? null : current.applied();
    }

    public ResumeMetrics.Checkpoint resumeCheckpoint(CheckpointDoc expected) {
        var current = measured.get();
        if (current == null || !current.state().equals(expected)) return null;
        var applied = current.applied();
        return applied != null && applied.revision() == intentRevision && applied.fence().equals(originalClaim.get())
                && !applied.fence().equals(applied.baseline().origin()) ? current : null;
    }

    @Override public CasOutcome transitionMetrics(String id, long epoch, String next, Instant at,
            ResumeMetrics.Transition transition) {
        var original = originalClaim.get();
        requirePipeline(id);
        return committed(views.pipelineStates(scope, original, requireActive).transitionMetrics(id, epoch, next, at, transition));
    }

    @Override public CasOutcome acceptResume(String id, long epoch, Instant at, ResumeMetrics.Transition metrics,
            io.tapstate.spi.store.PendingPipelineResume resume) {
        requirePipeline(id);
        return committed(views.pipelineStates(scope, requireOriginalClaim(), requireActive)
                .acceptResume(id, epoch, at, metrics, resume));
    }

    @Override public Optional<io.tapstate.spi.store.PendingPipelineResume> pendingResume(CheckpointDoc expected) {
        var current = measured.get();
        return current != null && current.state().equals(expected) ? Optional.ofNullable(current.resume()) : Optional.empty();
    }

    @Override public boolean acknowledgeResume(String id, io.tapstate.spi.store.PendingPipelineResume resume) {
        requirePipeline(id);
        return views.pipelineStates(scope, requireOriginalClaim(), requireActive).acknowledgeResume(id, resume);
    }

    @Override public Optional<CheckpointDoc> read(String pipelineId) {
        requirePipeline(pipelineId);
        var store = views.pipelineStates(scope);
        Optional<CheckpointDoc> checkpoint;
        if (store instanceof StateStore.MetricReader reader) {
            var reading = reader.readForMetrics(pipelineId);
            measured.set(reading.orElse(null));
            checkpoint = reading.map(ResumeMetrics.Checkpoint::state);
        } else {
            checkpoint = store.read(pipelineId);
        }
        // A replacement owner can observe a terminal write that committed before its predecessor sent the receipt.
        if (checkpointListener != null) checkpoint.ifPresent(checkpointListener);
        return checkpoint;
    }
    @Override public CasOutcome compareAndSwap(String pipelineId,long epoch,String next,Instant at) {
        WorkloadClaimFence original = requireOriginalClaim();
        requirePipeline(pipelineId); return committed(views.pipelineStates(scope,original,requireActive).compareAndSwap(pipelineId,epoch,next,at));
    }
    @Override public CasOutcome compareAndSwap(String pipelineId,long epoch,String next,Instant at,WorkloadClaimFence supplied) {
        WorkloadClaimFence original = requireOriginalClaim();
        if (!original.equals(supplied)) throw fenced();
        requirePipeline(pipelineId);
        return committed(views.pipelineStates(scope,original,requireActive).compareAndSwap(pipelineId,epoch,next,at));
    }
    @Override public CasOutcome recordLeaseRecovery(String pipelineId, CheckpointDoc expected,
            CheckpointDoc.LeaseRecovery recovery, Instant at) {
        requirePipeline(pipelineId);
        WorkloadClaimFence original = requireOriginalClaim();
        return views.pipelineStates(scope, original, requireActive).recordLeaseRecovery(pipelineId, expected, recovery, at);
    }
    @Override public CasOutcome fail(String pipelineId, long expectedEpoch, Instant at, ObservationFailure failure) {
        var original = requireOriginalClaim();
        requirePipeline(pipelineId);
        return committed(views.pipelineStates(scope, original, requireActive).fail(pipelineId, expectedEpoch, at, failure));
    }
    private WorkloadClaimFence requireOriginalClaim() {
        return Objects.requireNonNull(originalClaim.get(), "originalClaim");
    }
    @Override public void create(String pipelineId,String next,Instant at) { throw fenced(); }
    @Override public void delete(String pipelineId) { throw fenced(); }
    private void requirePipeline(String pipelineId) { if (!scope.pipelineId().equals(pipelineId)) throw fenced(); requireActive.run(); }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); }
}
