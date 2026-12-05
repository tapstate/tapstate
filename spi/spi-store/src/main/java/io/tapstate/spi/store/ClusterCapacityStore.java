package io.tapstate.spi.store;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Shared capacity reservation for a frozen execution, anchored to the original Pipeline claim. */
public interface ClusterCapacityStore {
    record Refusal(String pipeline, String member, String dimension) { }

    record View(long profileGeneration, String profileHash, Map<String, String> inputs,
                ClusterCapacity limits, Map<String, ClusterCapacity> used, Refusal lastRefusal) {
        public View {
            inputs = Map.copyOf(inputs);
            used = Map.copyOf(used);
        }
    }

    Optional<Refusal> reserve(PipelineIntentScope scope, WorkloadClaimFence command, long execution,
                              List<String> members, ClusterCapacity demand);

    /** The original native Job reached RUNNING under this exact execution fence. */
    default void recordRunning(PipelineIntentScope scope, WorkloadClaimFence execution, long jobId) {}

    void recordUnknownDemand(PipelineIntentScope scope, WorkloadClaimFence command);

    /** The retained run's job and capture must have retired before the caller releases its reservation. */
    void release(PipelineIntentScope scope, WorkloadClaimFence command, long execution);

    Optional<View> view();
}
