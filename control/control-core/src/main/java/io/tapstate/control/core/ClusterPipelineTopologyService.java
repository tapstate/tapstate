package io.tapstate.control.core;

import io.tapstate.core.lifecycle.ExecutionPlans;
import io.tapstate.core.lifecycle.ExecutionPlan;
import io.tapstate.spi.store.ClusterRecoveryStore;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentStore.ScanCandidate;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.WorkloadClaimType;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.Objects;
import java.util.TreeSet;

/**
 * The pipeline half of the topology: for each pipeline the cluster has been asked to run, who owns it,
 * who reads its sources, and where the work of its current run is happening.
 *
 * <p>The pipelines come from the desired intent rather than from what is executing, so a pipeline that is
 * supposed to be running and is not still appears -- with a claim, perhaps, and no vertices. That is the
 * first case anybody reads this face for, and a list built from live runs is exactly the list it is
 * missing from.
 *
 * <p>Ownership is read from the durable claims, so every node answers the same without asking anyone.
 * The vertices are asked of the engine, which every member can ask equally.
 */
public final class ClusterPipelineTopologyService {

    private final LivePipelineRuns runs;
    private final PipelineCaptures captures;
    private final WorkloadClaimStore claims;
    private final DesiredStore desired;
    private final String clusterId;
    private final ExecutionPlans plans;
    private final ClusterRecoveryStore recovery;

    /**
     * @param claims    the workload-claim store, or null on a build that fences nothing -- a single node
     *                  owns everything it runs, and there is nobody to take it from
     * @param desired   the desired-intent store, or null when there is none to enumerate
     * @param clusterId the cluster claims are filed under; with none, no claim can be looked up
     */
    public ClusterPipelineTopologyService(
            LivePipelineRuns runs,
            PipelineCaptures captures,
            WorkloadClaimStore claims,
            DesiredStore desired,
            String clusterId) {
        this(runs, captures, claims, desired, clusterId, ExecutionPlans.NONE);
    }

    /**
     * As above, reading how wide each run was planned to run from {@code plans}: a vertex that runs at its node's
     * width then says the target that node was given and the per-member count worked out for it.
     */
    public ClusterPipelineTopologyService(
            LivePipelineRuns runs,
            PipelineCaptures captures,
            WorkloadClaimStore claims,
            DesiredStore desired,
            String clusterId,
            ExecutionPlans plans) {
        this(runs, captures, claims, desired, clusterId, plans, null);
    }

    public ClusterPipelineTopologyService(LivePipelineRuns runs, PipelineCaptures captures, WorkloadClaimStore claims,
            DesiredStore desired, String clusterId, ExecutionPlans plans, ClusterRecoveryStore recovery) {
        this.runs = Objects.requireNonNull(runs, "runs");
        this.captures = Objects.requireNonNull(captures, "captures");
        this.claims = claims;
        this.desired = desired;
        this.clusterId = clusterId;
        this.plans = Objects.requireNonNull(plans, "plans");
        this.recovery = recovery;
    }

    /**
     * Every pipeline the cluster holds, ordered by id.
     *
     * @param members the member half's answer. A processor is reported under the engine's identity for
     *                this run of a member, and a claim names the stable one, so the pairing has to come
     *                from here for the two halves to be joined at all. It is also what says which
     *                members a run is carrying no part of
     */
    public List<ClusterPipelineView> pipelines(List<ClusterMemberView> members) {
        return pipelines(members, false);
    }

    public List<ClusterPipelineView> pipelines(List<ClusterMemberView> members, boolean waitingForQuorum) {
        if (desired == null) {
            return List.of();
        }
        Map<String, String> nodeIdByMemberUuid = new HashMap<>();
        for (ClusterMemberView member : members) {
            if (member.memberUuid() != null && member.nodeId() != null) {
                nodeIdByMemberUuid.put(member.memberUuid(), member.nodeId());
            }
        }
        Map<String, LivePipelineRun> runById = new HashMap<>();
        for (LivePipelineRun run : runs.runs()) {
            runById.put(run.pipelineId(), run);
        }
        // Sorted, for the same reason the members are: a list that reshuffles between reads cannot be
        // diffed by anybody.
        Map<String, ScanCandidate> intents = new java.util.TreeMap<>();
        for (var intent : desired.topologyIntents()) intents.put(intent.pipelineId(), intent);
        Set<String> pipelineIds = intents.keySet();
        Map<String, Set<String>> captureIds = captureIds(pipelineIds);
        Map<WorkloadClaimKey, WorkloadClaimReading> readings = readings(pipelineIds, captureIds);
        // Every pipeline's plan in one read, for the reason the claims are: a face listing every pipeline must
        // not ask the cluster once per pipeline.
        Map<String, ExecutionPlan> planById = runById.isEmpty() ? Map.of() : plans.current(runById.keySet());
        var recovered = recoveryReadings(intents, waitingForQuorum);
        List<ClusterPipelineView> views = new ArrayList<>();
        for (String pipelineId : pipelineIds) {
            LivePipelineRun run = runById.get(pipelineId);
            if (run != null && run.scope() != null && !run.scope().equals(intents.get(pipelineId).scope())) run = null;
            ClusterClaimView controller = claimOver(readings, WorkloadClaimType.PIPELINE_ACTUATION, pipelineId);
            var plan = run == null ? null : sameExecutionPlan(planById.get(pipelineId), controller, run);
            List<String> participants = participation(run, plan, nodeIdByMemberUuid);
            views.add(new ClusterPipelineView(
                    pipelineId,
                    controller,
                    captureClaims(readings, captureIds.getOrDefault(pipelineId, Set.of())),
                    run == null ? null : run.measuredAt(),
                    run == null ? List.of() : List.copyOf(new TreeSet<>(run.measuredFrom())),
                    run == null ? List.of() : awaitingRebalance(run, plan, members),
                    run == null ? List.of()
                            : vertices(run, nodeIdByMemberUuid, plannedNodes(plan)),
                    participants,
                    plan != null ? ClusterPipelineView.ParticipationSource.COMPILED_PLAN
                            : run != null && run.measuredAt() != null ? ClusterPipelineView.ParticipationSource.HAZELCAST_JOB_METRICS : null,
                    run == null ? null : run.executionGeneration(), recovered.get(pipelineId)));
        }
        return views;
    }

    private Map<String, ClusterRecoveryView> recoveryReadings(Map<String, ScanCandidate> intents, boolean waitingForQuorum) {
        if (recovery == null) return Map.of();
        Set<PipelineIntentScope> scopes = new LinkedHashSet<>();
        for (var intent : intents.values()) if (intent.scope() != null) scopes.add(intent.scope());
        var items = recovery.readAll(scopes).entrySet().stream()
                .filter(entry -> {
                    var item = entry.getValue().item();
                    long revision = intents.get(entry.getKey().pipelineId()).intentRevision();
                    return item.intentRevision() == revision
                            || item.state() == ClusterRecoveryStore.State.CANCELLED && item.intentRevision() < revision;
                })
                .sorted(Comparator.comparingLong(entry -> entry.getValue().item().sequence())).toList();
        Map<String, ClusterRecoveryView> result = new HashMap<>();
        int position = 0;
        for (var entry : items) {
            var reading = entry.getValue();
            result.put(entry.getKey().pipelineId(), ClusterRecoveryView.of(reading,
                    reading.item().state().terminal() ? null : ++position, waitingForQuorum));
        }
        return result;
    }

    /**
     * The node each vertex of a run runs the width of, from the plan the run was submitted on - and only that
     * plan. One written for an earlier execution than the claim now names says nothing about the run executing:
     * its widths were worked out for another run, and reporting them would put an old answer beside a new run.
     */
    private static ExecutionPlan sameExecutionPlan(ExecutionPlan plan, ClusterClaimView controller, LivePipelineRun run) {
        if (plan == null) return null;
        if (controller != null && !Objects.equals(plan.executionGeneration(), controller.executionGeneration())) {
            return null;
        }
        if (run.executionGeneration() != null && (!run.executionGeneration().equals(plan.executionGeneration())
                || !run.claimGeneration().equals(plan.claimGeneration()))) return null;
        return plan;
    }

    private static Map<String, ExecutionPlan.Node> plannedNodes(ExecutionPlan plan) {
        if (plan == null) return Map.of();
        Map<String, ExecutionPlan.Node> byVertex = new HashMap<>();
        for (ExecutionPlan.Node node : plan.nodes()) {
            for (String vertex : node.vertices()) {
                byVertex.put(vertex, node);
            }
        }
        return byVertex;
    }

    /**
     * The members of this cluster that carry no part of this run.
     *
     * <p>Read off the run itself rather than off anything the owner remembers, because only the owner
     * remembers it and every node has to answer this the same. The engine gives a run an instance of
     * every vertex on every member it planned the run over -- a working one, or a placeholder where the
     * vertex is pinned elsewhere -- so a member with no instance at all is a member the run was not
     * planned over. That is what a member which joined after the run started looks like.
     *
     * <p>Only members the cluster has committed are judged: one that is still joining has not been given
     * work because it is not yet entitled to any, which is a different thing and the member half says it.
     */
    private static List<String> awaitingRebalance(LivePipelineRun run, ExecutionPlan plan, List<ClusterMemberView> members) {
        if (plan != null) {
            return members.stream().filter(member -> member.state() == ClusterMemberState.ACTIVE && member.nodeId() != null
                    && !plan.members().contains(member.nodeId())).map(ClusterMemberView::nodeId).distinct().sorted().toList();
        }
        if (run.scope() != null) return List.of();
        if (run.measuredAt() == null) {
            return List.of();
        }
        Set<String> carrying = new HashSet<>();
        for (LivePipelineVertex vertex : run.vertices()) {
            for (LivePipelineProcessor processor : vertex.processors()) {
                carrying.add(processor.memberUuid());
            }
        }
        List<String> awaiting = new ArrayList<>();
        for (ClusterMemberView member : members) {
            if (member.state() == ClusterMemberState.ACTIVE
                    && member.nodeId() != null
                    && !carrying.contains(member.memberUuid())) {
                awaiting.add(member.nodeId());
            }
        }
        awaiting.sort(Comparator.naturalOrder());
        return List.copyOf(awaiting);
    }

    private static List<String> participation(LivePipelineRun run, ExecutionPlan plan, Map<String, String> nodeIds) {
        if (plan != null) return plan.members().stream().distinct().sorted().toList();
        if (run == null) return List.of();
        return run.vertices().stream().flatMap(vertex -> vertex.processors().stream())
                .map(processor -> nodeIds.get(processor.memberUuid())).filter(Objects::nonNull).distinct().sorted().toList();
    }

    /** Whether there is anything to look a claim up in: a claim store, and a cluster to name claims in. */
    private boolean fenced() {
        return claims != null && clusterId != null;
    }

    /**
     * The captures of every pipeline listed, sorted, asked of the port as one question so that the sources
     * the pipelines share are read once rather than once for every pipeline naming them.
     *
     * <p>Not worked out at all when nothing fences them. A capture is reported by its claim, so with no
     * claim to look up every one of them would be read off the store only to be dropped.
     */
    private Map<String, Set<String>> captureIds(Set<String> pipelineIds) {
        if (!fenced()) {
            return Map.of();
        }
        Map<String, Set<String>> sorted = new HashMap<>();
        captures.captureIdsByPipeline(pipelineIds)
                .forEach((pipelineId, ids) -> sorted.put(pipelineId, new TreeSet<>(ids)));
        return sorted;
    }

    /**
     * Every claim this answer reports -- each pipeline's controller and each of its captures -- asked of the
     * store as one question. The face answers for the whole cluster, from a store that is also carrying
     * every renewal in it: a round trip per claim, one after the other, is a cost that grows with the
     * cluster and that nothing would report but the clock.
     */
    private Map<WorkloadClaimKey, WorkloadClaimReading> readings(
            Set<String> pipelineIds, Map<String, Set<String>> captureIds) {
        if (!fenced()) {
            return Map.of();
        }
        Set<WorkloadClaimKey> keys = new LinkedHashSet<>();
        for (String pipelineId : pipelineIds) {
            keys.add(new WorkloadClaimKey(clusterId, WorkloadClaimType.PIPELINE_ACTUATION, pipelineId));
        }
        for (Set<String> ids : captureIds.values()) {
            for (String captureId : ids) {
                keys.add(new WorkloadClaimKey(clusterId, WorkloadClaimType.CAPTURE, captureId));
            }
        }
        return claims.readAll(keys);
    }

    private List<ClusterClaimView> captureClaims(
            Map<WorkloadClaimKey, WorkloadClaimReading> readings, Set<String> captureIds) {
        List<ClusterClaimView> views = new ArrayList<>();
        for (String captureId : captureIds) {
            ClusterClaimView claim = claimOver(readings, WorkloadClaimType.CAPTURE, captureId);
            if (claim != null) {
                views.add(claim);
            }
        }
        return views;
    }

    /** The claim over one resource, or null when nothing fences it and when nobody has taken it. */
    private ClusterClaimView claimOver(
            Map<WorkloadClaimKey, WorkloadClaimReading> readings, WorkloadClaimType type, String resourceId) {
        if (!fenced()) {
            return null;
        }
        WorkloadClaimReading reading = readings.get(new WorkloadClaimKey(clusterId, type, resourceId));
        if (reading == null) {
            return null;
        }
        WorkloadClaim claim = reading.claim();
        return new ClusterClaimView(
                claim.key().resourceId(),
                claim.owner().nodeId(),
                claim.owner().bootId(),
                claim.claimGeneration(),
                claim.executionGeneration(),
                claim.topologyRevision(),
                reading.leased(),
                claim.leaseUntil().isBefore(java.time.Instant.EPOCH) ? null : claim.leaseUntil());
    }

    private static List<ClusterVertexView> vertices(
            LivePipelineRun run, Map<String, String> nodeIdByMemberUuid, Map<String, ExecutionPlan.Node> planned) {
        List<ClusterVertexView> views = new ArrayList<>();
        for (LivePipelineVertex vertex : run.vertices()) {
            List<LivePipelineProcessor> working = vertex.processors().stream()
                    .filter(LivePipelineProcessor::working)
                    .sorted((left, right) -> Integer.compare(left.index(), right.index()))
                    .toList();
            // A processor's index on its member is its place among the vertex's processors there, in the
            // cluster-wide order: the engine numbers each member's processors of a vertex in one run.
            Map<String, Integer> nextOnMember = new HashMap<>();
            List<ClusterProcessorView> processors = new ArrayList<>();
            for (LivePipelineProcessor processor : working) {
                processors.add(new ClusterProcessorView(
                        processor.index(),
                        nextOnMember.merge(String.valueOf(processor.memberUuid()), 1, Integer::sum) - 1,
                        processor.memberUuid(),
                        nodeIdByMemberUuid.get(processor.memberUuid()),
                        processor.backlog(),
                        processor.frontierGaps(),
                        processor.frontierStalledMillis(),
                        processor.queuedByStream(),
                        processor.inFlightByTable(),
                        new ClusterProcessorView.Context(ClusterProcessorView.Context.Source.HAZELCAST_JOB_METRICS,
                                processor.measuredAt(), processor.memberUuid() == null ? List.of() : List.of(processor.memberUuid()),
                                ClusterProcessorView.Context.LocalIndexSource.OBSERVED_WORKING_ORDER)));
            }
            // What the plan says of the vertex's node, where the vertex runs at its node's width: a vertex the plan
            // does not name - one gathering several producers into one, or any vertex of a run with no plan
            // recorded - asked for nothing, and says so by leaving both absent.
            ExecutionPlan.Node node = planned.get(vertex.name());
            views.add(new ClusterVertexView(
                    vertex.name(),
                    node == null ? null : node.requested(),
                    processors.size(),
                    node == null ? null : node.computedLocal(),
                    run.executionId(),
                    processors));
        }
        return views;
    }
}
