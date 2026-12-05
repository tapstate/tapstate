package io.tapstate.runtime.scheduler;

import io.tapstate.core.lifecycle.CheckpointDoc;
import java.util.Collection;

/**
 * Whether a run that has died may be rebuilt, asked once per pipeline per pass while its recorded state
 * is failed and its intent is still to run.
 *
 * <p>The converge loop cannot answer this itself, and deliberately does not try. What makes a death
 * worth rebuilding is that the cluster changed underneath the run -- a fact about members and claims,
 * which lives outside this ring. Nor can the engine answer it: a run ended by a member leaving and a run
 * ended by a connector giving up arrive at this loop as the same class with the same empty cause, so
 * branching on the failure itself would be branching on the wording of somebody else's message.
 *
 * <p>Everything else about a failed run is unchanged by this seam. The failure is recorded and published
 * first, on the pass that observed it, so nothing waits in silence while this is being decided; and a
 * refusal here leaves the pipeline exactly where the old behaviour left it, failed until a person says
 * otherwise. Bounding the attempts is the implementation's business, because an unbounded yes is how an
 * automatic recovery turns into a restart loop.
 */
@FunctionalInterface
public interface RebuildAdmission {

    /** Whether this pipeline's failed run may be replaced now. Called only while it is failed. */
    boolean admits(String pipelineId);

    enum Orphan { ORDINARY, WAIT, REBUILD }

    /** A profiled cluster resolves the orphan against durable execution history. */
    default Orphan orphan(String pipelineId) { return Orphan.ORDINARY; }

    default Orphan orphan(String pipelineId, CheckpointDoc checkpoint) { return orphan(pipelineId); }

    default boolean durable() { return false; }

    default boolean observingSuccessor(String pipelineId) { return false; }

    default void recordFailure(String pipelineId, Throwable cause) { recordFailure(pipelineId); }

    /** Whether membership or a timer can admit a later retry without a new user intent. */
    default boolean mayAdmitLater() { return true; }

    /** Records failure context after the checkpoint first enters FAILED. */
    default void recordFailure(String pipelineId) {}

    /**
     * Forgets whatever is kept for pipelines outside {@code pipelineIds}, which are the pipelines still
     * desired. Kept past a delete, what a pipeline spent would be handed to the next one created under its id.
     */
    default void retain(Collection<String> pipelineIds) {}

    /** The answer for a run nothing can rebuild: a single node, where no member left to change anything. */
    static RebuildAdmission never() {
        return new RebuildAdmission() {
            @Override public boolean admits(String pipelineId) { return false; }
            @Override public boolean mayAdmitLater() { return false; }
        };
    }
}
