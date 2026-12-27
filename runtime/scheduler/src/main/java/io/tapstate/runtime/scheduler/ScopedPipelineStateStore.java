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
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** The converge loop's fixed physical state view; the original claim is captured before each write's callbacks. */
public final class ScopedPipelineStateStore implements StateStore, StateStore.StopReservations {
    private final PipelineIntentScope scope;
    private final long intentRevision;
    private final PipelineRunAttempt runAttempt;
    private final Supplier<WorkloadClaimFence> originalClaim;
    private final PipelineStoreViews views;
    private final Runnable requireActive;
    private final AtomicReference<ResumeMetrics.Checkpoint> measured = new AtomicReference<>();
    private BiConsumer<CheckpointDoc, ObservationFailure> checkpointListener;
    private Consumer<CheckpointDoc> checkpointReadListener;
    private CheckpointDoc stoppedStart;
    private PipelineRunAttempt.TerminalSource terminalSource;

    public PipelineRunAttempt.Terminal terminalFor(CheckpointDoc checkpoint) {
        return terminalSource == null ? null : terminalSource.terminalFor(checkpoint);
    }

    private void notifyCheckpoint(StateStore store, Runnable callback) {
        // The borrowed view is valid only while notifying this pass, including on exceptional exit.
        terminalSource = store instanceof PipelineRunAttempt.TerminalSource source ? source : null;
        try {
            callback.run();
        } finally {
            terminalSource = null;
        }
    }

    // Only the pass which won the ordinary STOPPED -> RUNNING transition may replace retained keys.
    void recordStoppedStart(CheckpointDoc applied) {
        stoppedStart = applied;
    }

    public Optional<CheckpointDoc> stoppedStart() {
        return Optional.ofNullable(stoppedStart);
    }

    public void onCommittedCheckpoint(Consumer<CheckpointDoc> listener) {
        observeCheckpoints((checkpoint, failure) -> listener.accept(checkpoint), listener);
    }

    public void observeCheckpoints(BiConsumer<CheckpointDoc, ObservationFailure> written, Consumer<CheckpointDoc> read) {
        checkpointListener = Objects.requireNonNull(written);
        checkpointReadListener = Objects.requireNonNull(read);
    }

    private CasOutcome committed(StateStore store, CasOutcome outcome, ObservationFailure failure) {
        if (checkpointListener != null && outcome instanceof CasOutcome.Applied applied) {
            notifyCheckpoint(store, () -> checkpointListener.accept(applied.next(), failure));
        }
        return outcome;
    }

    public ScopedPipelineStateStore(PipelineIntentScope scope,Supplier<WorkloadClaimFence> originalClaim,PipelineStoreViews views,Runnable requireActive) {
        this(scope, 0L, null, originalClaim, views, requireActive);
    }

    public ScopedPipelineStateStore(PipelineIntentSnapshot intent, Supplier<WorkloadClaimFence> claim,
            PipelineStoreViews views, Runnable requireActive) {
        this(intent.scope(), intent.intentRevision(), intent.runAttempt(), claim, views, requireActive);
    }

    private ScopedPipelineStateStore(PipelineIntentScope scope, long revision, PipelineRunAttempt runAttempt,
            Supplier<WorkloadClaimFence> originalClaim,
            PipelineStoreViews views, Runnable requireActive) {
        this.intentRevision = revision;
        this.runAttempt = runAttempt;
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

    public StopReservation retainedStop(CheckpointDoc checkpoint) {
        var reading = measured.get();
        return reading != null && reading.state().equals(checkpoint) ? reading.stopReservation() : null;
    }

    @Override public Reading readStop(String id) {
        requirePipeline(id);
        return ((StopReservations) views.pipelineStates(scope)).readStop(id);
    }

    @Override public CasOutcome reserveStop(String id, Reading expected, StopReservation reservation,
            ResumeMetrics.Transition continuation) {
        return stopWriter(id).reserveStop(id, expected, reservation, continuation);
    }

    @Override public CasOutcome completeStop(String id, StopReservation.StopPermit permit, Instant at) {
        return stopWriter(id).completeStop(id, permit, at);
    }

    @Override public boolean retireStop(String id, StopReservation expected) {
        return stopWriter(id).retireStop(id, expected);
    }

    @Override public CasOutcome startAfterStop(String id, StopReservation expected, Instant at) {
        return stopWriter(id).startAfterStop(id, expected, at);
    }

    private StopReservations stopWriter(String id) {
        var claim = requireOriginalClaim();
        requirePipeline(id);
        return (StopReservations) writeStore(claim);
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
        var store = writeStore(original);
        return committed(store, store.transitionMetrics(id, epoch, next, at, transition), null);
    }

    @Override public CasOutcome acceptResume(String id, long epoch, Instant at, ResumeMetrics.Transition metrics,
            io.tapstate.spi.store.PendingPipelineResume resume) {
        requirePipeline(id);
        var store = writeStore(requireOriginalClaim());
        return committed(store, store.acceptResume(id, epoch, at, metrics, resume), null);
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
        if (checkpointReadListener != null && checkpoint.isPresent()) {
            notifyCheckpoint(store, () -> checkpointReadListener.accept(checkpoint.orElseThrow()));
        }
        return checkpoint;
    }
    @Override public CasOutcome compareAndSwap(String pipelineId,long epoch,String next,Instant at) {
        return applyTransition(pipelineId, epoch, next, at, requireOriginalClaim());
    }
    @Override public CasOutcome compareAndSwap(String pipelineId,long epoch,String next,Instant at,WorkloadClaimFence supplied) {
        WorkloadClaimFence original = requireOriginalClaim();
        if (!original.equals(supplied)) throw fenced();
        return applyTransition(pipelineId, epoch, next, at, original);
    }
    private CasOutcome applyTransition(String pipelineId, long epoch, String next, Instant at, WorkloadClaimFence original) {
        requirePipeline(pipelineId);
        var store = writeStore(original);
        return committed(store, store.compareAndSwap(pipelineId, epoch, next, at), null);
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
        var store = writeStore(original);
        return committed(store, store.fail(pipelineId, expectedEpoch, at, failure), failure);
    }
    private StateStore writeStore(WorkloadClaimFence original) {
        return runAttempt == null ? views.pipelineStates(scope, original, requireActive)
                : views.pipelineStates(scope, original, requireActive, runAttempt);
    }

    private WorkloadClaimFence requireOriginalClaim() {
        return Objects.requireNonNull(originalClaim.get(), "originalClaim");
    }
    @Override public void create(String pipelineId,String next,Instant at) { throw fenced(); }
    @Override public void delete(String pipelineId) { throw fenced(); }
    private void requirePipeline(String pipelineId) { if (!scope.pipelineId().equals(pipelineId)) throw fenced(); requireActive.run(); }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); }
}
