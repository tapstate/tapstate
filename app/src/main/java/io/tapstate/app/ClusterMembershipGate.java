package io.tapstate.app;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.splitbrainprotection.SplitBrainProtectionFunction;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/** Non-blocking local view of the durable membership predicate used by data structures and controllers. */
final class ClusterMembershipGate implements SplitBrainProtectionFunction {

    static final String PROTECTION_NAME = "tapstate-committed-membership";
    static final String NODE_ID_ATTRIBUTE = "tapstate.node-id";
    static final String BOOT_ID_ATTRIBUTE = "tapstate.boot-id";
    static final String CONTROL_URL_ATTRIBUTE = "tapstate.control-url";
    static final String PROFILE_HASH_ATTRIBUTE = "tapstate.cluster.profile-hash";
    static final String PROFILE_GENERATION_ATTRIBUTE = "tapstate.cluster.profile-generation";

    private final ClusterProperties.Profile profile;
    private final int bootstrapMinMembers;
    private final AtomicReference<ExecutionPool> executionPool = new AtomicReference<>();
    private record ExecutionPool(String hash, String generation) { }
    private final AtomicReference<ClusterMembership> committed = new AtomicReference<>();
    private final AtomicReference<VisibleSnapshot> visible =
            new AtomicReference<>(new VisibleSnapshot(0, Set.of(), false));

    /** A publication changes the revision even when the visible members have not changed. */
    record VisibleSnapshot(long revision, Set<String> nodeIds, boolean originalSingleVisible) {}
    // The single member bootstrap publishes one immutable owner identity.
    @SuppressWarnings("java:S3077")
    private volatile WorkloadOwner singleOwner;
    private final AtomicReference<BooleanSupplier> nodeSession = new AtomicReference<>(() -> false);

    /** A fixed deployment predicate, not a persisted majority decision or recovery epoch. */
    void bindSingle(WorkloadClaim original) {
        if (profile != ClusterProperties.Profile.SINGLE || singleOwner != null || original.key().type() != WorkloadClaimType.NODE_SESSION
                || !original.key().clusterId().equals(original.owner().nodeId()) || !original.key().resourceId().equals(original.owner().nodeId())) {
            throw new IllegalArgumentException("invalid single-node admission");
        }
        nodeSession.set(() -> false);
        singleOwner = original.owner();
        committed.set(new ClusterMembership(original.key().clusterId(), 1, Set.of(original.owner().nodeId())));
    }


    /**
     * The data plane's own answer to this same predicate. Until a member binds one, nothing is asked -
     * a build with no member has no data plane to disagree with.
     */
    private final AtomicReference<BooleanSupplier> dataPlane = new AtomicReference<>(() -> true);


    ClusterMembershipGate(ClusterProperties properties) {
        this.profile = properties.getProfile();
        this.bootstrapMinMembers = properties.getBootstrapMinMembers();
    }

    /** A member by the stable id it joined under, or by its engine identity where it names none. */
    static String stableIdOf(Member member) {
        String nodeId = member.getAttribute(NODE_ID_ATTRIBUTE);
        return nodeId != null ? nodeId : member.getUuid().toString();
    }

    /**
     * The members of {@code member}'s cluster a run submitted now would take part on, by stable id and in order:
     * every member that holds data, which in this product is every member - none joins as a lite member.
     */
    static List<String> dataMembers(HazelcastInstance member) {
        var cluster = member.getCluster();
        var sample = cluster.getMembers();
        if (sample.stream().anyMatch(peer -> peer.getAttribute(PROFILE_HASH_ATTRIBUTE) != null)) {
            var local = cluster.getLocalMember();
            requireCompatibleProfile(new ExecutionPool(local.getAttribute(PROFILE_HASH_ATTRIBUTE),
                    local.getAttribute(PROFILE_GENERATION_ATTRIBUTE)), sample);
        }
        return sample.stream()
                .filter(candidate -> !candidate.isLiteMember())
                .map(ClusterMembershipGate::stableIdOf)
                .sorted()
                .toList();
    }

    void bindProfile(String hash, long generation) {
        executionPool.set(new ExecutionPool(Objects.requireNonNull(hash), Long.toString(generation)));
    }

    void requireCompatibleProfile(Collection<Member> members) {
        var current = executionPool.get();
        if (current != null) requireCompatibleProfile(current, members);
    }

    private static void requireCompatibleProfile(ExecutionPool current, Collection<Member> members) {
        if (current.hash() == null || current.generation() == null || members.isEmpty() || nodeIds(members).size() != members.size()
                || members.stream().anyMatch(peer -> peer.isLiteMember()
                    || !current.hash().equals(peer.getAttribute(PROFILE_HASH_ATTRIBUTE))
                    || !current.generation().equals(peer.getAttribute(PROFILE_GENERATION_ATTRIBUTE))
                    || peer.getAttribute(BOOT_ID_ATTRIBUTE) == null)) {
            throw new TapstateException(BootError.CLUSTER_PROFILE_INVALID, Map.of(), null);
        }
    }

    /**
     * {@link #dataMembers}, or none while {@code member}'s engine cannot be asked - down, or its cluster changing under
     * the read. For the read faces, which leave out what only a running engine knows rather than failing the part of
     * their answer the store holds; a run being planned asks {@link #dataMembers}, and fails with it.
     */
    static List<String> dataMembersIfReadable(HazelcastInstance member) {
        try {
            return dataMembers(member);
        } catch (RuntimeException failed) {
            if (!HazelcastLivePipelineRuns.theClusterIsChanging(failed)) {
                throw failed;
            }
            return List.of();
        }
    }

    @Override
    public boolean apply(Collection<Member> members) {
        try { requireCompatibleProfile(members); }
        catch (TapstateException incompatible) { return false; }
        WorkloadOwner original = singleOwner;
        boolean matches = original != null && members.size() == 1 && members.stream().allMatch(member -> !member.isLiteMember()
                && original.nodeId().equals(member.getAttribute(NODE_ID_ATTRIBUTE)) && original.bootId().equals(member.getAttribute(BOOT_ID_ATTRIBUTE)));
        return eligible(rememberVisible(nodeIds(members), matches));
    }

    /**
     * Whether this member may take work on, which requires the data plane to agree that it may.
     *
     * <p>Both sides read this one predicate, and they do not read it at the same moment. This side is
     * computed on the spot; the cluster library caches its side and recomputes it when the membership
     * changes and on a timer of its own - so for up to one heartbeat interval after a cluster forms,
     * this side says yes while every ring and map the work would touch still refuses. Work admitted in
     * that window is admitted onto a data plane that will not accept a single write, and what the
     * operator sees is a pipeline that reaches RUNNING and dies, permanently, for a condition that
     * cleared itself seconds later.
     *
     * <p>So admission waits for the slower of the two. It can only ever delay work by the length of
     * that window - the answer this side would have given is still required - and the rest of this
     * class is what makes that answer fail closed. The direction matters: disagreeing by refusing is a
     * pause, and disagreeing by admitting is a dead run.
     */
    boolean businessEligible() {
        return eligible(visible.get()) && dataPlane.get().getAsBoolean();
    }

    /** Only the original single process may keep an already-held lifecycle claim for failure reporting. */
    boolean singleControlEligible(WorkloadClaim expected) {
        ClusterMembership fixed = committed.get();
        WorkloadOwner original = singleOwner;
        return profile == ClusterProperties.Profile.SINGLE && original != null && fixed != null
                && expected.key().type() == WorkloadClaimType.PIPELINE_ACTUATION
                && expected.owner().equals(original) && expected.key().clusterId().equals(fixed.clusterId())
                && fixed.activeNodeIds().equals(Set.of(original.nodeId())) && fixed.revision() == 1
                && expected.topologyRevision() == fixed.revision() && nodeSession.get().getAsBoolean();
    }

    /**
     * Binds the data plane's answer, once the member whose answer it is exists.
     *
     * <p>Bound afterwards rather than taken in the constructor because this gate is handed to the
     * member's own configuration: it has to exist before the member it then asks.
     */
    void observeDataPlane(BooleanSupplier admits) {
        dataPlane.set(Objects.requireNonNull(admits, "admits"));
    }

    /** The pre-join identity must remain proved while the member is starting or carrying work. */
    void observeNodeSession(BooleanSupplier current) {
        nodeSession.set(Objects.requireNonNull(current, "current"));
    }

    boolean canCommit(Set<String> visibleNodeIds) {
        rememberVisible(visibleNodeIds);
        if (!nodeSession.get().getAsBoolean()) return false;
        ClusterMembership current = committed.get();
        if (profile == ClusterProperties.Profile.SINGLE) {
            return singleOwner == null;
        }
        if (current == null) {
            return visibleNodeIds.size() >= bootstrapMinMembers;
        }
        return profile == ClusterProperties.Profile.PRODUCTION_HA
                ? strictMajority(current.activeNodeIds().size(), overlap(current.activeNodeIds(), visibleNodeIds))
                : overlap(current.activeNodeIds(), visibleNodeIds) >= 1;
    }

    void install(ClusterMembership membership) {
        committed.set(membership);
    }

    void failClosed() {
        if (profile != ClusterProperties.Profile.SINGLE || singleOwner != null) {
            committed.set(null);
        }
    }

    ClusterMembership committed() {
        return committed.get();
    }

    /**
     * The members this one last saw in the cluster, by stable node id, whether committed or not.
     *
     * <p>This is where a member that goes away shows. The committed set only ever grows -- a member that
     * stops answering keeps its place in it, so that the majority it counts toward cannot shrink behind a
     * minority's back -- and so an absence is never visible there. Empty until the first look.
     */
    Set<String> visibleNodeIds() {
        return visible.get().nodeIds();
    }

    VisibleSnapshot visibleSnapshot() {
        return visible.get();
    }

    static boolean strictMajority(int committedSize, int visibleCommittedMembers) {
        if (committedSize < 1 || visibleCommittedMembers < 0) {
            throw new IllegalArgumentException("membership counts are out of range");
        }
        return visibleCommittedMembers >= committedSize / 2 + 1;
    }

    static Set<String> nodeIds(Collection<Member> members) {
        Set<String> ids = new HashSet<>();
        for (Member member : members) {
            String nodeId = member.getAttribute(NODE_ID_ATTRIBUTE);
            if (nodeId != null && !nodeId.isBlank()) {
                ids.add(nodeId);
            }
        }
        return Set.copyOf(ids);
    }

    private boolean eligible(VisibleSnapshot snapshot) {
        Set<String> visibleNodeIds = snapshot.nodeIds();
        if (!nodeSession.get().getAsBoolean()) return false;
        if (profile == ClusterProperties.Profile.SINGLE) {
            return singleOwner == null || singleEligible(snapshot);
        }
        ClusterMembership current = committed.get();
        if (current == null) {
            return false;
        }
        int present = overlap(current.activeNodeIds(), visibleNodeIds);
        return profile == ClusterProperties.Profile.PRODUCTION_HA
                ? strictMajority(current.activeNodeIds().size(), present)
                : present >= 1;
    }

    private boolean singleEligible(VisibleSnapshot snapshot) {
        ClusterMembership fixed = committed.get();
        return fixed != null && snapshot.originalSingleVisible() && snapshot.nodeIds().equals(fixed.activeNodeIds()) && nodeSession.get().getAsBoolean();
    }
    private VisibleSnapshot rememberVisible(Set<String> visibleNodeIds) { return rememberVisible(visibleNodeIds, false); }
    private VisibleSnapshot rememberVisible(Set<String> visibleNodeIds, boolean originalSingleVisible) {
        Set<String> snapshot = Set.copyOf(visibleNodeIds);
        return visible.updateAndGet(previous -> new VisibleSnapshot(previous.revision() + 1, snapshot, originalSingleVisible));
    }

    private static int overlap(Set<String> committed, Set<String> visible) {
        int count = 0;
        for (String node : committed) {
            if (visible.contains(node)) {
                count++;
            }
        }
        return count;
    }
}
