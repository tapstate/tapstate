package io.tapstate.runtime.scheduler;

/** The outcome of a single convergence pass over one pipeline. */
public enum ConvergeStatus {

    /** The actual state is at the target — either this pass drove it there or it was already there. */
    CONVERGED,

    /** There was nothing to converge: no desired intent, or no checkpoint to complete. */
    NOTHING_TO_DO,

    /** An automatic replacement has yet to publish a live execution. */
    RECOVERING,

    /** The original execution still needs to close, including after a retryable refusal. */
    STOP_PENDING,

    /**
     * A newer checkpoint or intent superseded the work in this pass. The next pass reads them again.
     */
    SUPERSEDED,

    /**
     * An execution or lifecycle action failed. The result carries the cause and the winning checkpoint.
     */
    FAILED
}
