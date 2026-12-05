package io.tapstate.spi.store;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Durable recovery admission for the native Pipeline actuator. */
public interface ClusterRecoveryStore {
    enum Cause { MEMBER_LOSS, FULL_CLUSTER_RESTART }

    enum State {
        WAITING_PERMIT, RETRY_BACKOFF, PERMITTED, STARTING, OUTCOME_UNKNOWN, REBUILD_FAILED, RECOVERED, CANCELLED;

        public boolean terminal() {
            return this == REBUILD_FAILED || this == RECOVERED || this == CANCELLED;
        }
    }

    record Item(Cause cause, State state, long intentRevision, long originalExecution, long successor,
                long sequence, int attempts, String reason) { }

    record Reading(Item item, Long profileGeneration, java.time.Instant eligibleAt, Map<String, Object> reasonParams) {
        public Reading {
            reasonParams = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(reasonParams));
        }
    }

    /** Reads current queue facts by exact physical scope. Unprepared intents have no queue row. */
    default Map<PipelineIntentScope, Reading> readAll(Set<PipelineIntentScope> scopes) {
        return Map.of();
    }

    /** Called for an actual orphan or classified topology failure under the Pipeline claim. */
    Optional<Item> discover(PipelineIntentSnapshot intent, WorkloadClaimFence pipeline, Cause cause);

    /** Publishes compiled demand. A missing demand stays visible without a cold-start attempt. */
    boolean ready(PipelineIntentSnapshot intent, WorkloadClaimFence pipeline, List<String> members,
                  Optional<ClusterCapacity> demand);

    /** Visits eligible items in enqueue order under the current recovery claim. */
    void coordinate(WorkloadClaimFence recovery, Set<String> qualifiedNodes, int maxConcurrent, Duration backoff);

    /** Freezes the sources of the exact successor before native submission. */
    void expectSources(PipelineIntentSnapshot intent, WorkloadClaimFence execution, Set<String> streams);

    /** Acknowledges one qualified source's original startup fact. */
    boolean sourceReady(PipelineIntentSnapshot intent, WorkloadClaimFence execution, long job, long nativeExecution, String stream);

    /** Records matching native startup evidence or a confirmed failure of the allocated execution. */
    boolean result(PipelineIntentSnapshot intent, WorkloadClaimFence execution, boolean started, String reason, Duration backoff);

    default boolean result(PipelineIntentSnapshot intent, WorkloadClaimFence execution, boolean started, String reason,
            Map<String, Object> reasonParams, Duration backoff) {
        return result(intent, execution, started, reason, backoff);
    }

    /** Reconciles a durable item when the exact original intent has been replaced. */
    void cancelObsolete(PipelineIntentSnapshot intent, WorkloadClaimFence pipeline);

    Optional<Item> read(PipelineIntentScope scope);
}
