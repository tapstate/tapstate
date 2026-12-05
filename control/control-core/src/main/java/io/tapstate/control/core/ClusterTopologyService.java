package io.tapstate.control.core;

import io.tapstate.spi.store.ClusterCapacityStore;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.ClusterMembershipStore.RegisteredNode;
import io.tapstate.spi.store.ClusterRecoveryStore;
import io.tapstate.spi.store.ClusterMembershipStore;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Joins live Hazelcast membership, durable identity, and the existing pipeline read model. */
public final class ClusterTopologyService {

    private final LiveClusterMembers live;
    private final ClusterMembershipStore committed;
    private final ClusterPipelineTopologyService pipelines;
    private final String clusterId;
    private final ClusterCapacityStore capacity;

    /**
     * @param committed the committed-membership store, or null on a build that keeps no membership --
     *                  a single node is the whole cluster, and there is nothing for it to be outside of
     */
    public ClusterTopologyService(
            LiveClusterMembers live,
            ClusterMembershipStore committed,
            ClusterPipelineTopologyService pipelines,
            String clusterId) {
        this(live, committed, pipelines, clusterId, null);
    }

    public ClusterTopologyService(LiveClusterMembers live, ClusterMembershipStore committed,
            ClusterPipelineTopologyService pipelines, String clusterId, ClusterCapacityStore capacity) {
        this.live = Objects.requireNonNull(live, "live");
        this.committed = committed;
        this.pipelines = Objects.requireNonNull(pipelines, "pipelines");
        this.clusterId = clusterId;
        this.capacity = capacity;
    }

    /** The cluster as the answering node can see it right now. */
    public ClusterTopologyView topology() {
        List<LiveClusterMember> liveMembers = live.members();
        var local = liveMembers.stream()
                .filter(member -> member.nodeId() != null && member.bootId() != null
                        && member.memberUuid() != null && member.hzAddress() != null)
                .map(member -> new ClusterMembershipStore.NativeMember(member.nodeId(), member.bootId(),
                        member.memberUuid(), member.hzAddress(), member.controlUrl())).toList();
        var observed = committed == null || clusterId == null
                ? new ClusterMembershipStore.Observation(null, List.of(), null, null, null)
                : committed.observe(clusterId, local, local.size() == liveMembers.size());
        ClusterMembership membership = observed.membership();
        ClusterCapacityStore.View limits = observed.capacity();
        if (limits == null && capacity != null) limits = capacity.view().orElse(null);
        var nativeView = observed.nativeView();
        var memberObservation = nativeView == null
                ? new ClusterTopologyView.MembershipObservation(null, null, null, null,
                        ClusterTopologyView.MembershipObservation.Source.HAZELCAST)
                : new ClusterTopologyView.MembershipObservation(nativeView.revision(), nativeView.measuredAt(),
                        nativeView.quorumPresent(), nativeView.qualified(), nativeView.qualified()
                                ? ClusterTopologyView.MembershipObservation.Source.QUALIFIED_NATIVE_VIEW
                                : ClusterTopologyView.MembershipObservation.Source.HAZELCAST);
        var members = members(liveMembers, observed.nodes(), membership, limits);
        var pipelineViews = pipelines.pipelines(members, nativeView != null && !nativeView.quorumPresent());
        boolean recovering = pipelineViews.stream().map(ClusterPipelineView::recovery).filter(Objects::nonNull)
                .anyMatch(item -> item.cause() == ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART && !item.phase().terminal());
        var rejected = observed.lastProfileRejection();
        var diagnostic = rejected == null ? null : new ClusterTopologyView.ProfileRejection(rejected.nodeId(),
                rejected.bootId(), rejected.candidateProfileHash(), rejected.observedAt(), ClusterMemberState.INCOMPATIBLE,
                io.tapstate.core.common.BootErrorDefinitions.CLUSTER_PROFILE_INVALID.code());
        return new ClusterTopologyView(clusterId, membership == null ? null : membership.revision(), members, pipelineViews,
                limits, limits == null ? null : limits.profileGeneration(), limits == null ? null : limits.profileHash(),
                memberObservation, recovering ? new ClusterTopologyView.Recovery(
                        ClusterTopologyView.Recovery.Status.RECOVERING, ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART) : null,
                diagnostic);
    }

    private static List<ClusterMemberView> members(List<LiveClusterMember> live, List<RegisteredNode> registered,
            ClusterMembership membership, ClusterCapacityStore.View profile) {
        Set<String> active = membership == null ? null : membership.activeNodeIds();
        Map<String, RegisteredNode> remaining = new HashMap<>();
        registered.forEach(node -> remaining.put(node.nodeId(), node));
        List<ClusterMemberView> members = new ArrayList<>();
        for (var member : live) {
            var node = remaining.get(member.nodeId());
            if (node != null && node.bootId().equals(member.bootId())) {
                remaining.remove(member.nodeId());
            } else {
                node = null;
            }
            var state = stateOf(member, active, profile);
            members.add(new ClusterMemberView(member.nodeId(), member.memberUuid(), member.bootId(), member.hzAddress(),
                    member.controlUrl(), state, node == null ? null : node.leaseUntil(), node == null ? null : node.leased(),
                    ClusterMemberView.Source.HAZELCAST));
        }
        for (var node : remaining.values()) {
            var joined = node.joined();
            if (joined == null && !Boolean.TRUE.equals(node.leased())) continue;
            members.add(new ClusterMemberView(node.nodeId(), joined == null ? null : joined.uuid(), node.bootId(),
                    joined == null ? null : joined.address(), joined == null ? null : joined.controlUrl(),
                    joined == null ? ClusterMemberState.JOINING : ClusterMemberState.LOST, node.leaseUntil(), node.leased(),
                    ClusterMemberView.Source.CACHE_NODE_REGISTRY));
        }
        members.sort(Comparator.comparing(ClusterMemberView::nodeId, Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparing(ClusterMemberView::bootId, Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparing(ClusterMemberView::memberUuid, Comparator.nullsLast(Comparator.naturalOrder())));
        return List.copyOf(members);
    }

    private static ClusterMemberState stateOf(LiveClusterMember member, Set<String> active, ClusterCapacityStore.View profile) {
        if (profile != null && (!profile.profileHash().equals(member.profileHash())
                || !Long.toString(profile.profileGeneration()).equals(member.profileGeneration()))) {
            return ClusterMemberState.INCOMPATIBLE;
        }
        if (active == null) return profile == null ? ClusterMemberState.ACTIVE : ClusterMemberState.JOINING;
        return member.nodeId() != null && active.contains(member.nodeId())
                ? ClusterMemberState.ACTIVE : ClusterMemberState.JOINING;
    }
}
