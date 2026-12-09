package io.tapstate.runtime.scheduler;

import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.WorkloadClaimFence;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * A {@link LifecycleActuator} double that records the verb calls the converge loop makes, in order,
 * as {@code "<verb>:<pipelineId>"} strings — so a test can assert exactly which data-plane operation
 * each transition drove without a real execution engine. A test can also arm a job failure, which the
 * failure() query reports without recording a call (it is a health read, not a verb).
 *
 * <p>A stop records what it was asked to do about the pipeline's state as well, {@code :purge} or
 * {@code :keep}. Every road to a stopped job drives the same verb — the user's own stop, a source that
 * ran out, a job that died — and without the suffix an assertion cannot tell the one that throws work
 * away from the two that must not.
 */
final class RecordingActuator implements LifecycleActuator {

    private final List<String> calls = new ArrayList<>();
    private Throwable failure;
    private Throwable lost;
    private boolean completed;
    private Completion completion;
    private PendingPipelineResume preparedResume;
    private Function<PendingPipelineResume, ResumeProgress> resumeContinuation = ignored -> ResumeProgress.YIELD;
    Runnable onComplete = () -> { };

    /**
     * Whether a job is carrying the pipeline. True by default, which is the state every existing case
     * was written against - a converge loop driving a pipeline it has itself been running.
     */
    private boolean carryingAJob = true;
    private boolean completionCleanupPending;

    /** Armed to make start() throw, as if building the job refused before any job existed. */
    private RuntimeException refuseStartWith;
    private RuntimeException refuseStopWith;
    void refuseStopWith(RuntimeException failure){refuseStopWith=failure;}

    @Override
    public void start(String pipelineId) {
        calls.add("start:" + pipelineId);
        if (refuseStartWith != null) {
            throw refuseStartWith;
        }
        carryingAJob = true;
        completed = false;
        completionCleanupPending = false;
    }

    @Override
    public void pause(String pipelineId) {
        calls.add("pause:" + pipelineId);
    }

    @Override
    public void resume(String pipelineId) {
        calls.add("resume:" + pipelineId);
    }

    void resumeWith(PendingPipelineResume prepared, Function<PendingPipelineResume, ResumeProgress> continuation) {
        preparedResume = prepared;
        resumeContinuation = continuation;
    }

    @Override public Optional<PendingPipelineResume> prepareResume(CheckpointDoc paused) {
        return Optional.ofNullable(preparedResume);
    }

    @Override public ResumeProgress continueResume(PendingPipelineResume resume) {
        return resumeContinuation.apply(resume);
    }

    @Override
    public void stop(String pipelineId, boolean purgeState) {
        calls.add("stop:" + pipelineId + (purgeState ? ":purge" : ":keep"));
        carryingAJob=false;
        if(refuseStopWith!=null)throw refuseStopWith;
        completionCleanupPending = false;
    }

    @Override
    public Optional<Throwable> failure(String pipelineId) {
        return Optional.ofNullable(failure);
    }

    @Override
    public Optional<Throwable> lost(String pipelineId) {
        return Optional.ofNullable(lost);
    }

    @Override
    public boolean isCarryingAJob(String pipelineId) {
        return carryingAJob;
    }
    void completeLoad(){finishBoundedRun();}

    @Override
    public boolean completed(String pipelineId) {
        return completed;
    }

    void finishBoundedRun() {
        carryingAJob = false;
        completed = true;
        completionCleanupPending = true;
    }

    void finishBoundedRun(WorkloadClaimFence fence) {
        finishBoundedRun();
        completion = new Completion("job-1", fence);
    }

    @Override
    public Optional<Completion> completion(String pipelineId) {
        return completion == null ? LifecycleActuator.super.completion(pipelineId)
                : completed ? Optional.of(completion) : Optional.empty();
    }

    @Override
    public void complete(String pipelineId) {
        onComplete.run();
        stop(pipelineId, false);
    }

    @Override public void retryCompletion(String pipelineId) {
        if (completionCleanupPending) complete(pipelineId);
    }

    /** The verbs actuated so far, in order. */
    List<String> calls() {
        return List.copyOf(calls);
    }

    /**
     * Arms start() to throw. Distinct from {@link #failWith} on purpose: that arms a job that ran and
     * died, this one refuses before there is a job at all, and the two reach the converge loop by
     * completely different paths.
     */
    void refuseStartWith(RuntimeException cause) {
        this.refuseStartWith = cause;
    }

    /** Disarms {@link #refuseStartWith}, so a refusal a test armed can be made a passing one. */
    void stopRefusingStart() {
        this.refuseStartWith = null;
    }

    /** Arms failure() to report this cause, as if the pipeline's job had died on its own. */
    void failWith(Throwable cause) {
        this.failure = cause;
    }

    /** Arms lost() to report this cause, as if the data plane holding the pipeline's job had gone. */
    void loseWith(Throwable cause) {
        this.lost = cause;
    }

    /**
     * Puts this double in the state a freshly started process is in: it has never run this pipeline, so
     * no job of its is carrying it and it has no failure to report about one either.
     */
    void carryingNothing() {
        this.carryingAJob = false;
        this.failure = null;
    }

    /** Forgets the calls recorded so far, so a test can assert only what a later step actuates. */
    void reset() {
        calls.clear();
    }
}
