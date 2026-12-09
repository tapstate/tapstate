package io.tapstate.cli;

import java.util.Map;

/** Observations carried from the cluster endpoint for machine output. */
record RemoteClusterDetails(Long profileGeneration, String profileHash, Capacity capacity, Observation observation,
        Recovery recovery, ProfileRejection lastProfileRejection) {
    record Capacity(Long profileGeneration, String profileHash, Map<String, String> inputs, Map<String, Long> limits,
            Map<String, Map<String, Long>> used, Refusal lastRefusal) {}

    record Refusal(String pipeline, String member, String dimension) {}

    record Observation(String revision, String measuredAt, Boolean quorumPresent, Boolean qualified, String source) {}

    record Recovery(String status, String cause) {}

    record ProfileRejection(String nodeId, String bootId, String candidateProfileHash, String observedAt,
            String state, String code) {}

    record QueueItem(String cause, String status, String phase, Long sequence, Long queuePosition, Long attempt,
            Long intentRevision, Long profileGeneration, Long oldExecutionGeneration, Long newExecutionGeneration,
            String retryEligibleAt, Reason reason, String source) {}

    record Reason(String kind, String code, Map<String, Object> params) {}
}
