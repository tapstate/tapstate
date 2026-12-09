package io.tapstate.spi.store;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Shared capacity reservation for a frozen execution, anchored to the original Pipeline claim. */
public interface ClusterCapacityStore {
    record Refusal(String pipeline, String member, String dimension) { }

    record Submitted(long intentRevision, io.tapstate.core.lifecycle.DesiredState intent, WorkloadClaimFence execution,
                     long profileGeneration, long jobId, List<ClusterMembershipStore.NativeMember> members,
                     boolean jobRetired, boolean authorizationRetired) {
        public Submitted { members = List.copyOf(members); }
    }

    record View(long profileGeneration, String profileHash, Map<String, String> inputs,
                ClusterCapacity limits, Map<String, ClusterCapacity> used, Refusal lastRefusal) {
        public View {
            inputs = Map.copyOf(inputs);
            used = Map.copyOf(used);
        }
    }

    Optional<Refusal> reserve(PipelineIntentScope scope, WorkloadClaimFence command, long execution,
                              List<String> members, ClusterCapacity demand);

    default Optional<Refusal> reserve(PipelineIntentSnapshot intent, WorkloadClaimFence command, long execution,
                                     List<String> members, ClusterCapacity demand) {
        return reserve(intent.scope(), command, execution, members, demand);
    }

    /** Records an actual Job against the immutable intent that won this reservation. */
    default void recordSubmitted(PipelineIntentSnapshot intent, WorkloadClaimFence execution, long jobId) {}

    /** Unknown, incomplete and foreign submission evidence is never ordinary admission. */
    default Optional<Submitted> submitted(PipelineIntentScope scope, WorkloadClaimFence command) {
        return Optional.empty();
    }

    /** Checks or adopts the already allocated, still unsubmitted resume without advancing its generation. */
    default boolean prepareResumeSuccessor(PipelineIntentScope scope, WorkloadClaimFence command,
            PendingPipelineResume accepted, List<String> members) { return false; }

    default boolean resumeSuccessorUnissued(PipelineIntentScope scope, WorkloadClaimFence command,
            PendingPipelineResume accepted) { return false; }

    /** Wins the durable right to invoke native submission for this allocated resume once. */
    default boolean issueResumeSubmission(PipelineIntentScope scope, WorkloadClaimFence command,
            PendingPipelineResume accepted) { return false; }

    /** Recovers the original submission identity from the concrete Job observed by a replacement holder. */
    default boolean repairResumeSubmission(PipelineIntentScope scope, WorkloadClaimFence reader,
            PendingPipelineResume accepted, WorkloadClaimFence issuer, long jobId) { return false; }

    /** The original native Job reached RUNNING under this exact execution fence. */
    default void recordRunning(PipelineIntentScope scope, WorkloadClaimFence execution, long jobId) {}

    void recordUnknownDemand(PipelineIntentScope scope, WorkloadClaimFence command);

    /** The retained run's job and capture must have retired before the caller releases its reservation. */
    void release(PipelineIntentScope scope, WorkloadClaimFence command, long execution);

    Optional<View> view();
}
