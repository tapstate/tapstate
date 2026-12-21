package io.tapstate.runtime.scheduler;

import io.tapstate.core.lifecycle.DeliveryReading;
import java.util.Optional;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.WorkloadClaimFence;

/**
 * Turns a converged lifecycle transition into the matching data-plane job operation. The converge
 * side owns the state decision and calls the verb here that the transition implies; the binding drives
 * the execution engine. Kept an interface so the converge loop stays free of the engine and its
 * framework — the data-plane binding is wired in at assembly and the loop is unit-tested against a
 * recording double.
 *
 * <p>Each verb is named by the pipeline id alone: the actuator owns the mapping from a pipeline to its
 * job and, for a start, the topology that job runs. Start begins a fresh run; resume continues a
 * paused one; pause holds a running one; stop ends it. Stop alone takes a second argument, because it
 * is the only verb that can also be asked to throw away what the pipeline has.
 */
public interface LifecycleActuator {
    default io.tapstate.spi.store.ResumeMetrics.Transition resumeMetricTransition(
            io.tapstate.core.lifecycle.PipelineState from, io.tapstate.core.lifecycle.PipelineState to) {
        return null;
    }

    default Optional<PendingPipelineResume> prepareResume(CheckpointDoc paused) { return Optional.empty(); }

    enum ResumeProgress { WAITING, PROVED, YIELD }

    /** Applies a persisted resume without replacing a still-unresolved allocated execution. */
    default ResumeProgress continueResume(PendingPipelineResume resume) { return ResumeProgress.YIELD; }

    /** Continues an accepted stamped start when its predecessor still carries the recorded job. */
    default boolean continueStampedStart(CheckpointDoc accepted) { return false; }

    record SourceRecovery(io.tapstate.core.common.FailureFact failure) {}

    /** Handles a recoverable source exit while the original running intent remains current. */
    default Optional<SourceRecovery> recoverSource(String pipeline, java.util.function.BooleanSupplier currentIntent) {
        return Optional.empty();
    }


    /** Begins a fresh run of the pipeline: submits its topology as the pipeline's one job. */
    void start(String pipelineId);

    /** Reserve a recovery attempt before submission. Waiting for capture may return before calling the reservation. */
    default void startLeaseRecovery(String pipelineId, Runnable reserveAttempt) {
        reserveAttempt.run();
        start(pipelineId);
    }

    /** False while the durable request still awaits a permit or a usable start plan. */
    default boolean startRecovery(String pipelineId) {
        start(pipelineId);
        return true;
    }

    /** Holds the pipeline's running job so it can be resumed later. */
    void pause(String pipelineId);

    /** Continues the pipeline's paused job, re-reading its start position from the store. */
    void resume(String pipelineId);

    /**
     * Ends the pipeline's job, and clears what the pipeline has accumulated when {@code purgeState} says
     * to. Clearing is what makes the next run read its whole source again; keeping is what lets it carry
     * on, so the two are different outcomes rather than a tidiness setting.
     *
     * <p>{@code false} has to mean nothing is touched at all, not "cleared and then put back": the
     * clearing is written down before it is carried out so that it survives a process dying mid-way, and
     * a stop that wrote that down and then declined to act on it would have the next start finish the job
     * on a pipeline whose owner asked for it to be left alone.
     */
    void stop(String pipelineId, boolean purgeState);

    /** Returns only after the job and its capture are closed, or reports that teardown is still pending. */
    default boolean closeForStop(String pipelineId, boolean purgeState) {
        stop(pipelineId, purgeState);
        return true;
    }

    default io.tapstate.spi.store.StopReservation.Subject stopSubject(String pipelineId) {
        throw new UnsupportedOperationException("durable Stop requires an exact execution identity");
    }

    default void bindStopSubject(String pipelineId, io.tapstate.spi.store.StopReservation.Subject subject) {
        throw new UnsupportedOperationException("durable Stop requires an exact execution identity");
    }

    default boolean requiresResumeTeardown(String pipelineId) { return false; }

    /** Confirmed delivery read from the original live execution before this pass stopped it. */
    default Optional<DeliveryReading> stoppedDelivery() { return Optional.empty(); }

    /** Clears an original execution whose physical stop has already been confirmed. */
    default void clearStopped(String pipelineId) { stop(pipelineId, true); }

    /**
     * The failure of the pipeline's job if it died on its own, or empty while it runs, has no job, or
     * was ended by a stop. This is how the converge loop observes a job that failed after it started:
     * a stop's own cancellation is not a failure and must not be reported as one.
     */
    Optional<Throwable> failure(String pipelineId);

    /** Reads the cause and safe attachment atomically from the same run owner. */
    default Optional<io.tapstate.core.common.FailureFact> failureFact(String pipelineId) {
        return failure(pipelineId).map(io.tapstate.core.common.FailureFact::new);
    }

    /** Reads a synchronous refusal before driving FAILED can retire its original owner. */
    default io.tapstate.core.common.FailureFact actuationFailureFact(String pipelineId, Throwable failure) {
        return new io.tapstate.core.common.FailureFact(failure);
    }

    /** A terminal Jet execution that was rejected by its original lease fence. */
    record LeaseLoss(long executionGeneration, Throwable cause) {}

    default Optional<Throwable> terminalLeaseFailure(String pipelineId) { return Optional.empty(); }

    default Optional<LeaseLoss> leaseLoss(String pipelineId) { return Optional.empty(); }

    /** An accepted scoped execution whose business Job is absent. */
    default long missingRunExecution(String pipelineId) { return 0; }

    default boolean recoveredJobRunning(String pipelineId) { return isCarryingAJob(pipelineId); }

    /**
     * Whether this exact bounded execution ended successfully, including every target write. A quiet
     * stream, an absent job, and an earlier execution's terminal job never establish completion.
     */
    default boolean completed(String pipelineId) {
        return false;
    }

    /** The exact successful execution and its store-side fence; null fence means an unfenced single node. */
    record Completion(String executionId, WorkloadClaimFence fence) { }

    default Optional<Completion> completion(String pipelineId) {
        return completed(pipelineId) ? Optional.of(new Completion("unfenced", null)) : Optional.empty();
    }

    /** Releases a successful bounded run without cancelling a replacement that now shares its name. */
    default void complete(String pipelineId) {
        stop(pipelineId, false);
    }

    default void complete(String pipelineId, Completion completion) {
        complete(pipelineId);
    }

    /** Retries cleanup still owed by a successful local submission; never cancels a newer run. */
    default void retryCompletion(String pipelineId) {
    }

    /**
     * Why nothing here can hold this pipeline's job any more, or empty while something can.
     *
     * <p>Asked of a paused pipeline, which {@link #failure} is not asked of: its job is held rather than run,
     * so it does not die on its own, and anything else that goes wrong behind it is found once it is meant to
     * run again. Losing the data plane that holds the job is different. The job goes with it, so there is
     * nothing left to resume.
     */
    Optional<Throwable> lost(String pipelineId);

    /**
     * Whether a job is running this pipeline right now, as this actuator sees it.
     *
     * <p>Asked because {@link #failure} cannot answer it. That query reports empty for a job that is
     * running, for a pipeline that has no job at all, and for one a stop ended - three states that a
     * pipeline believed to be RUNNING has to tell apart. The one they hide is a process that has come
     * up to a checkpoint an earlier one wrote: nothing failed, from this actuator's point of view
     * nothing has happened at all, and the pipeline's recorded state already matches its intent, so
     * without this query there is nothing left to notice that no job is carrying it.
     */
    boolean isCarryingAJob(String pipelineId);

    /** Finishes the original terminal run's cleanup even when cancellation already made its job terminal. */
    default void settleCompleted(String pipelineId) {if(isCarryingAJob(pipelineId))stop(pipelineId,false);}

}
