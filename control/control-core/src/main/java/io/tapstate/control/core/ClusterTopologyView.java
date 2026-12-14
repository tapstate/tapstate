package io.tapstate.control.core;

import io.tapstate.spi.store.ClusterCapacityStore;
import io.tapstate.spi.store.ClusterRecoveryStore;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * What one control-plane node answers when asked what the cluster looks like.
 *
 * <p>Every node answers the same, because everything in here is either durable or asked of the engine,
 * which every member can ask equally. That is a promise the read face has to keep rather than a happy
 * accident: a reader who has to know which node they reached in order to read the answer has not been
 * given a cluster, they have been given a node.
 *
 * @param clusterId         the stable cluster identity; null on a build with no cluster behind it
 * @param topologyRevision  the committed membership revision these members were judged against, or null
 *                          when nothing is committed -- a single-node build, or a cluster whose
 *                          coordination store has not answered yet. Null is "cannot say", and a reader
 *                          must not print it as zero
 * @param members           every member the answering node sees, ordered by stable id
 * @param pipelines         every pipeline the cluster has been asked to run, ordered by id
 */
public record ClusterTopologyView(
        String clusterId,
        Long topologyRevision,
        List<ClusterMemberView> members,
        List<ClusterPipelineView> pipelines,
        ClusterCapacityStore.View capacity,
        Long profileGeneration,
        String profileHash,
        MembershipObservation observation,
        Recovery recovery,
        ProfileRejection lastProfileRejection) {

    public record MembershipObservation(String revision, Instant measuredAt, Boolean quorumPresent, Boolean qualified, Source source) {
        public enum Source { HAZELCAST, QUALIFIED_NATIVE_VIEW }
    }

    public record Recovery(Status status, ClusterRecoveryStore.Cause cause) {
        public enum Status { RECOVERING }
    }

    public record ProfileRejection(String nodeId, String bootId, String candidateProfileHash, Instant observedAt,
            ClusterMemberState state, String code) {}

    public ClusterTopologyView(String clusterId, Long topologyRevision, List<ClusterMemberView> members,
            List<ClusterPipelineView> pipelines) {
        this(clusterId, topologyRevision, members, pipelines, null, null, null, null, null, null);
    }

    public ClusterTopologyView(String clusterId, Long topologyRevision, List<ClusterMemberView> members,
            List<ClusterPipelineView> pipelines, ClusterCapacityStore.View capacity) {
        this(clusterId, topologyRevision, members, pipelines, capacity, null, null, null, null, null);
    }

    public ClusterTopologyView {
        members = List.copyOf(Objects.requireNonNull(members, "members"));
        pipelines = List.copyOf(Objects.requireNonNull(pipelines, "pipelines"));
    }
}
