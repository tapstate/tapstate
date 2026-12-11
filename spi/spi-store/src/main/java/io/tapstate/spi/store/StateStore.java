package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import java.time.Instant;
import java.util.Optional;

/**
 * The pipeline state store: persists one checkpoint per pipeline, whose transitions land only
 * through the epoch-fencing compare-and-swap. A pure interface over the checkpoint model in the
 * core ring (rule R2); it exposes the persistence surface only and does not define the state machine.
 *
 * <p>{@link #create} seeds a pipeline's first checkpoint at epoch 0 — the compare-and-swap cannot
 * bootstrap from an absent checkpoint. It is insert-only: it must not overwrite an existing
 * checkpoint, because doing so would reset the fencing epoch that {@link #compareAndSwap} maintains.
 * Seeding a pipeline that already has a checkpoint is a programmer / ordering error; a caller that
 * needs to know can {@link #read} first. It takes no epoch, so a seed is always epoch 0.
 *
 * <p>{@link #compareAndSwap} is the single legal transition write: it succeeds only when
 * {@code expectedEpoch} equals the stored epoch, incrementing the epoch on success and fencing any
 * stale writer otherwise, so two owners that both believe they hold the pipeline can never both
 * write. The state carrier is the opaque {@code stateJson}; the fencing decision is made on the
 * epoch alone, never on the state, so a lagging clock or a stale state view can never corrupt it.
 *
 * <p>A scope-bound business view additionally checks the fixed physical state and original live claim.
 * Its initial checkpoint is prepared by a controlled lifecycle operation; ordinary views refuse
 * {@code create} and {@code delete}, and a missing known checkpoint is a recovery diagnosis.
 */
public interface StateStore {

    /** Returns the current checkpoint for a pipeline, or empty if none exists. */
    Optional<CheckpointDoc> read(String pipelineId);

    /** Checks the current checkpoint for an authored artifact change affecting this pipeline. */
    default Optional<CheckpointDoc> readForArtifactChange(String pipelineId, String artifactId) {
        return read(pipelineId);
    }

    /** Whether an otherwise shared node can still depend on this Source's log during execution. */
    default boolean mayReadSharedSource(String pipelineId, String sourceId) { return true; }

    /**
     * Seeds a pipeline's first checkpoint, at epoch 0, before any compare-and-swap has run.
     * Insert-only: it must not overwrite an existing checkpoint (which would reset the fencing
     * epoch that {@link #compareAndSwap} maintains).
     */
    void create(String pipelineId, String stateJson, Instant touchTime);

    /**
     * Attempts the fencing swap. On a matching {@code expectedEpoch} the stored state becomes
     * {@code nextStateJson}, the epoch increments, and the touch time refreshes; otherwise the
     * store is left untouched. Returns {@link CasOutcome.Applied} with the new checkpoint, or
     * {@link CasOutcome.Fenced} carrying the stored epoch that superseded the writer.
     */
    CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime);

    /**
     * Applies a transition only while the expected workload owner and execution are still live, in the
     * same atomic operation as the checkpoint CAS. A store without that boundary must refuse support.
     */
    default CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson,
            Instant touchTime, WorkloadClaimFence fence) {
        throw new UnsupportedOperationException("atomic workload-fenced checkpoint transitions are not implemented");
    }

    /** The legacy checkpoint store can distinguish Stop admission from a completed transition. */
    interface UnscopedStopAdmissions {
        record Reading(CheckpointDoc checkpoint, Long firstAdmissionEpoch) {
            public boolean covers(long stampedEpoch) {
                return firstAdmissionEpoch != null && stampedEpoch >= firstAdmissionEpoch
                        && stampedEpoch < checkpoint.epoch();
            }
        }

        Optional<Reading> readForStopAdmission(String pipelineId);

        /** Reserves one Stop attempt under the current epoch while preserving the preceding actual state. */
        CasOutcome admitStop(Reading original, Instant at);
    }

    /** Scoped CACHE readers can carry the private field in the same physical read. */
    interface MetricReader {
        Optional<ResumeMetrics.Checkpoint> readForMetrics(String pipelineId);
    }

    /** CACHE Stop admission and completion under the original physical scope and current claim. */
    interface StopReservations {
        record Reading(CheckpointDoc checkpoint, StopReservation reservation) { }

        Reading readStop(String pipelineId);

        default CasOutcome reserveStop(String pipelineId, Reading expected, StopReservation reservation) {
            return reserveStop(pipelineId, expected, reservation, null);
        }

        CasOutcome reserveStop(String pipelineId, Reading expected, StopReservation reservation,
                ResumeMetrics.Transition continuation);

        CasOutcome completeStop(String pipelineId, StopReservation.StopPermit permit, Instant at);

        boolean retireStop(String pipelineId, StopReservation expected);

        CasOutcome startAfterStop(String pipelineId, StopReservation expected, Instant at);
    }

    default CasOutcome transitionMetrics(String id, long epoch, String next, Instant at,
            ResumeMetrics.Transition transition) {
        throw new UnsupportedOperationException("metric transitions require a scoped checkpoint");
    }

    /** Accepts a resume and its exact origin in the same scoped epoch CAS. */
    default CasOutcome acceptResume(String id, long epoch, Instant at, ResumeMetrics.Transition metrics,
            PendingPipelineResume resume) {
        throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_INTENT_FENCED, java.util.Map.of(), null);
    }

    default Optional<PendingPipelineResume> pendingResume(CheckpointDoc expected) { return Optional.empty(); }

    /** Acknowledges only the still-current accepted resume, without consuming another public epoch. */
    default boolean acknowledgeResume(String id, PendingPipelineResume resume) { return false; }

    /** Atomically records a terminal failure where the scoped checkpoint supports a cause. */
    default CasOutcome fail(String pipelineId, long expectedEpoch, Instant at, ObservationFailure failure) {
        return compareAndSwap(pipelineId, expectedEpoch, StateJson.of(PipelineState.FAILED), at);
    }

    /** Records one bounded recovery attempt under the original live checkpoint fence. */
    default CasOutcome recordLeaseRecovery(String pipelineId, CheckpointDoc expected,
            CheckpointDoc.LeaseRecovery recovery, Instant at) {
        throw new UnsupportedOperationException("lease recovery requires a scoped state store");
    }

    /**
     * Removes a pipeline's checkpoint, discarding its fencing epoch along with it. That discard is the
     * point rather than a side effect: an id whose pipeline is gone must not hand a later pipeline of the
     * same id an epoch — and a state — accumulated by something else entirely. It is legal only once the
     * pipeline itself no longer exists, which is why no transition path offers it.
     *
     * <p>Removing a checkpoint that is not there is a no-op, not an error: a pipeline that never ran was
     * never seeded, and the caller reclaiming after a removal should not have to ask first — nor should a
     * second attempt behave differently from the first.
     */
    void delete(String pipelineId);
}
