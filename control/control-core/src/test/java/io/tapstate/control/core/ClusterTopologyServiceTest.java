package io.tapstate.control.core;

import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.ClusterMembershipStore;
import io.tapstate.spi.store.ClusterCapacity;
import io.tapstate.spi.store.ClusterCapacityStore;
import io.tapstate.spi.store.ClusterRecoveryStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * The topology is neither of its two halves. What the engine sees includes a node that has just arrived
 * and that nobody has committed; what the cluster has committed includes a node that has gone and whose
 * removal nobody has committed yet. The answer has to say which is which, because the gap between them is
 * exactly what a reader is looking at when something is wrong.
 */
class ClusterTopologyServiceTest {

    @Test
    void queueStateAndAdmissionReasonRemainIndependentOfQuorum() {
        var cold = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART,
                ClusterRecoveryStore.State.WAITING_PERMIT, 4, 7, 0, 11, 0, null);
        var held = new ClusterRecoveryStore.Reading(cold, 2L, Instant.EPOCH, Map.of());
        assertThat(ClusterRecoveryView.of(held, 2, true).status()).isEqualTo(ClusterRecoveryView.Status.WAITING_QUORUM);
        assertThat(ClusterRecoveryView.of(held, 2, false).status()).isEqualTo(ClusterRecoveryView.Status.WAITING_PERMIT);

        var retry = new ClusterRecoveryStore.Item(ClusterRecoveryStore.Cause.MEMBER_LOSS,
                ClusterRecoveryStore.State.RETRY_BACKOFF, 3, 8, 0, 4, 2, "processors");
        var view = ClusterRecoveryView.of(new ClusterRecoveryStore.Reading(retry, 2L, Instant.EPOCH, Map.of()), 1, true);
        assertThat(view.status()).isEqualTo(ClusterRecoveryView.Status.RETRY_BACKOFF);
        assertThat(view.attempt()).isEqualTo(2);
        assertThat(view.reason()).isEqualTo(new ClusterRecoveryView.Reason(ClusterRecoveryView.ReasonKind.CAPACITY_REFUSED,
                "TS0370002", Map.of("dimension", "processors")));
    }

    @Test
    void theTopologyCarriesTheStoresProfileBudgetAndLatestCapacityRefusal() {
        var limit = new ClusterCapacity(10, 8, 4, 4, 100, 100);
        var occupied = new ClusterCapacity(6, 3, 2, 2, 40, 35);
        var capacity = new ClusterCapacityStore.View(2, "profile", Map.of("deployment", "PRODUCTION_HA"),
                limit, Map.of("node-a", occupied), new ClusterCapacityStore.Refusal("orders", "node-a", "processors"));
        ClusterCapacityStore store = new ClusterCapacityStore() {
            @Override public Optional<View> view() { return Optional.of(capacity); }
            @Override public Optional<Refusal> reserve(PipelineIntentScope scope, WorkloadClaimFence fence,
                    long execution, List<String> members, ClusterCapacity demand) { throw new AssertionError(); }
            @Override public void recordUnknownDemand(PipelineIntentScope scope, WorkloadClaimFence fence) { throw new AssertionError(); }
            @Override public void release(PipelineIntentScope scope, WorkloadClaimFence fence, long execution) { throw new AssertionError(); }
        };
        var service = new ClusterTopologyService(() -> List.of(NODE_A), committed(4, "node-a"), noPipelines(), "cluster-a", store);

        assertThat(service.topology().capacity()).isEqualTo(capacity);
    }

    private static final LiveClusterMember NODE_A = new LiveClusterMember(
            "node-a", "uuid-a", "boot-a", "[127.0.0.1]:5701", "https://a.example:8443");
    private static final LiveClusterMember NODE_B = new LiveClusterMember(
            "node-b", "uuid-b", "boot-b", "[127.0.0.1]:5702", "https://b.example:8443");

    @Test
    void aMemberTheClusterHasCommittedIsActive() {
        ClusterTopologyService topology = new ClusterTopologyService(
                () -> List.of(NODE_A, NODE_B), committed(4, "node-a", "node-b"), noPipelines(),
                "cluster-a");

        ClusterTopologyView view = topology.topology();

        assertThat(view.topologyRevision())
                .as("the revision these members were judged against, so a reader knows what the "
                        + "judgement was made from")
                .isEqualTo(4L);
        assertThat(view.members())
                .extracting(ClusterMemberView::nodeId, ClusterMemberView::state)
                .containsExactly(
                        tuple("node-a", ClusterMemberState.ACTIVE),
                        tuple("node-b", ClusterMemberState.ACTIVE));
    }

    @Test
    void aMemberTheEngineSeesButNobodyHasCommittedIsStillJoining() {
        ClusterTopologyService topology = new ClusterTopologyService(
                () -> List.of(NODE_A, NODE_B), committed(4, "node-a"), noPipelines(), "cluster-a");

        assertThat(topology.topology().members())
                .extracting(ClusterMemberView::nodeId, ClusterMemberView::state)
                .as("reachable is not the same as entitled to work, and reporting the second as the "
                        + "first is how a member that never gets committed goes unnoticed")
                .containsExactly(
                        tuple("node-a", ClusterMemberState.ACTIVE),
                        tuple("node-b", ClusterMemberState.JOINING));
    }

    @Test
    void aMemberTheClusterCommittedButTheEngineCannotSeeIsNotListed() {
        ClusterTopologyService topology = new ClusterTopologyService(
                () -> List.of(NODE_A), committed(4, "node-a", "node-b"), noPipelines(), "cluster-a");

        assertThat(topology.topology().members())
                .extracting(ClusterMemberView::nodeId)
                .as("this answers what is here; a member that is gone is absent from it, and that it "
                        + "was committed is readable from the claims that outlive it")
                .containsExactly("node-a");
    }

    @Test
    void withNothingCommittedNobodyIsReportedAsJoiningSomething() {
        ClusterTopologyService topology =
                new ClusterTopologyService(() -> List.of(NODE_A), null, noPipelines(), "cluster-a");

        ClusterTopologyView view = topology.topology();

        assertThat(view.topologyRevision())
                .as("null is 'cannot say'; printed as zero it would read as a cluster at revision zero")
                .isNull();
        assertThat(view.members())
                .extracting(ClusterMemberView::state)
                .as("with no committed set there is nothing to be outside of")
                .containsExactly(ClusterMemberState.ACTIVE);
    }

    @Test
    void membersComeBackInAStableOrder() {
        ClusterTopologyService topology = new ClusterTopologyService(
                () -> List.of(NODE_B, NODE_A), committed(4, "node-a", "node-b"), noPipelines(),
                "cluster-a");

        assertThat(topology.topology().members())
                .extracting(ClusterMemberView::nodeId)
                .as("the engine's own order is not one; a list that reshuffles between reads cannot be "
                        + "diffed by anybody")
                .containsExactly("node-a", "node-b");
    }

    /** This case is about the member half; the pipeline half has nothing to enumerate from. */
    private static ClusterPipelineTopologyService noPipelines() {
        return new ClusterPipelineTopologyService(
                LivePipelineRuns.none(), PipelineCaptures.none(), null, null, "cluster-a");
    }

    private static ClusterMembershipStore committed(long revision, String... nodeIds) {
        ClusterMembership membership = new ClusterMembership("cluster-a", revision, Set.of(nodeIds));
        return new ClusterMembershipStore() {
            @Override
            public Optional<ClusterMembership> read(String clusterId) {
                return Optional.of(membership);
            }

            @Override
            public ClusterMembership createIfAbsent(String clusterId, Set<String> activeNodeIds) {
                throw new UnsupportedOperationException("a read face commits nothing");
            }

            @Override
            public Optional<ClusterMembership> compareAndSet(
                    String clusterId, long expectedRevision, Set<String> activeNodeIds) {
                throw new UnsupportedOperationException("a read face commits nothing");
            }
        };
    }
}
