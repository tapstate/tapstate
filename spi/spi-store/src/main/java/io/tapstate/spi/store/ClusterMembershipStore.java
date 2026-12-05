package io.tapstate.spi.store;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Atomic durable registry of the last ACTIVE membership agreed by the prior committed majority. */
public interface ClusterMembershipStore {

    record NativeMember(String nodeId, String bootId, String uuid, String address) {
        public NativeMember {
            if (List.of(nodeId, bootId, uuid, address).stream().anyMatch(String::isBlank))
                throw new IllegalArgumentException("incomplete native member identity");
        }
    }

    /** Reports one entire native data-plane view for this store's exact NODE session. */
    default void publishNativeView(ClusterMembership membership, List<NativeMember> members, Duration ttl) {}

    Optional<ClusterMembership> read(String clusterId);

    /** Creates revision one only when absent and returns the stored winner. */
    ClusterMembership createIfAbsent(String clusterId, Set<String> activeNodeIds);

    /** Replaces exactly {@code expectedRevision} with the next revision. */
    Optional<ClusterMembership> compareAndSet(
            String clusterId, long expectedRevision, Set<String> activeNodeIds);
}
