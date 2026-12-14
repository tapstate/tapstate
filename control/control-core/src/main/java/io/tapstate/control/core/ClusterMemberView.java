package io.tapstate.control.core;

import java.util.Objects;
import java.time.Instant;

/** One member of the cluster, as a control-plane reader sees it. */
public record ClusterMemberView(
        String nodeId,
        String memberUuid,
        String bootId,
        String hzAddress,
        String controlUrl,
        ClusterMemberState state,
        Instant heartbeatDeadline,
        Boolean sessionLeased,
        Source source) {

    public enum Source { HAZELCAST, CACHE_NODE_REGISTRY }

    public ClusterMemberView(String nodeId, String memberUuid, String bootId, String hzAddress, String controlUrl,
            ClusterMemberState state) {
        this(nodeId, memberUuid, bootId, hzAddress, controlUrl, state, null, null, null);
    }

    public ClusterMemberView {
        Objects.requireNonNull(state, "state");
    }
}
