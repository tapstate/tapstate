package io.tapstate.spi.store;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Atomic durable registry of the last ACTIVE membership agreed by the prior committed majority. */
public interface ClusterMembershipStore {

    record NativeMember(String nodeId, String bootId, String uuid, String address, String controlUrl) {
        public NativeMember(String nodeId, String bootId, String uuid, String address) {
            this(nodeId, bootId, uuid, address, null);
        }

        public NativeMember {
            if (List.of(nodeId, bootId, uuid, address).stream().anyMatch(String::isBlank))
                throw new IllegalArgumentException("incomplete native member identity");
        }
    }

    /** The latest accepted identity for one stable node, independent of its current visibility. */
    record RegisteredNode(String nodeId, String bootId, long profileGeneration, NativeMember joined,
            Instant leaseUntil, Boolean leased) {}

    record NativeObservation(String revision, Instant measuredAt, boolean quorumPresent, boolean qualified) {}

    /** A recent profile rejection, without NODE admission or native member identity. */
    record ProfileRejection(String nodeId, String bootId, String candidateProfileHash, Instant observedAt) {}

    record Observation(ClusterMembership membership, List<RegisteredNode> nodes, NativeObservation nativeView,
            ClusterCapacityStore.View capacity, ProfileRejection lastProfileRejection) {
        public Observation {
            nodes = List.copyOf(nodes);
        }
    }

    /** Captures durable identity facts alongside the committed denominator for an observational read. */
    default Observation observe(String clusterId, List<NativeMember> local, boolean completeSample) {
        return new Observation(read(clusterId).orElse(null), List.of(), null, null, null);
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
