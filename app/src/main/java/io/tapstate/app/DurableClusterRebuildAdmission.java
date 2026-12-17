package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.spi.store.ClusterRecoveryStore;
import io.tapstate.spi.store.ClusterRecoveryStore.Cause;
import io.tapstate.spi.store.ClusterRecoveryStore.Item;
import io.tapstate.spi.store.ClusterRecoveryStore.State;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimAttempt;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import java.time.Duration;
import java.util.Optional;
import java.util.Set;
import org.springframework.scheduling.annotation.Scheduled;

/** The native implementation of the existing convergence admission seam. */
final class DurableClusterRebuildAdmission implements RebuildAdmission {
    private static final System.Logger LOG = System.getLogger(DurableClusterRebuildAdmission.class.getName());
    private final ClusterRecoveryStore queue;
    private final ClusterProperties properties;
    private final ClusterMembershipGate membership;
    private final ClusterWorkloadClaims claims;
    private final NodeSessionLease node;
    private final PipelineActuationOwnership ownership;
    private final Engine engine;
    private final long detectionNanos;
    private final java.util.concurrent.ConcurrentMap<io.tapstate.spi.store.PipelineIntentScope, WorkloadClaimFence> starting =
            new java.util.concurrent.ConcurrentHashMap<>();
    private WorkloadClaim coordinator;
    private long renewedAt;

    DurableClusterRebuildAdmission(ClusterRecoveryStore queue, ClusterProperties properties, ClusterMembershipGate membership,
            ClusterWorkloadClaims claims, NodeSessionLease node, PipelineActuationOwnership ownership, Engine engine, Duration detection) {
        this.queue = queue;
        this.properties = properties;
        this.membership = membership;
        this.claims = claims;
        this.node = node;
        this.ownership = ownership;
        this.engine = engine;
        this.detectionNanos = detection.toNanos();
    }

    ClusterRecoveryStore queue() { return queue; }

    Duration backoff() { return properties.getWorkloadClaimTtl(); }

    @Override public boolean admits(String pipelineId) { return false; }

    void awaitingStartup(PipelineConvergencePass pass) { starting.put(pass.scope(), pass.claim()); }

    boolean awaitingProof(PipelineConvergencePass pass) { return pass.claim().equals(starting.get(pass.scope())); }

    /** A same-intent recovery item keeps its admission even when a caller reaches ordinary start directly. */
    boolean permitsOrdinaryStart(PipelineConvergencePass pass) {
        pass.requireCurrentIntent();
        if (queue.read(pass.scope()).filter(item -> item.intentRevision() == pass.intent().intentRevision()
                && item.state() != State.RECOVERED).isPresent()) return false;
        queue.cancelObsolete(pass.intent(), pass.claim());
        return true;
    }

    void startupProved(PipelineConvergencePass pass) {
        if (queue.result(pass.intent(), pass.claim(), true, null, backoff()))
            starting.remove(pass.scope(), pass.claim());
    }

    @Override public void retain(java.util.Collection<String> pipelines) {
        starting.keySet().removeIf(scope -> !pipelines.contains(scope.pipelineId()));
    }

    RebuildAdmission forPass(PipelineConvergencePass pass) {
        return new RebuildAdmission() {
            @Override public boolean durable() { return true; }

            @Override public boolean observingSuccessor(String pipelineId) {
                return current(pass).filter(item -> item.successor() == pass.claim().executionGeneration())
                        .filter(item -> item.state() == State.STARTING
                                || item.state() == State.RECOVERED && currentJobRunning(pass)).isPresent();
            }

            @Override public boolean admits(String pipelineId) {
                Optional<Item> item = current(pass);
                if ((item.isEmpty() || item.orElseThrow().state() == State.RECOVERED) && memberLoss(pass))
                    item = queue.discover(pass.intent(), pass.claim(), Cause.MEMBER_LOSS);
                return item.filter(DurableClusterRebuildAdmission::awaitsStart).map(value -> {
                    pass.recovering(value);
                    return true;
                }).orElse(false);
            }

            @Override public Orphan orphan(String pipelineId, CheckpointDoc checkpoint) {
                if (pass.claim().executionGeneration() == 0) return Orphan.ORDINARY;
                var item = current(pass);
                if (item.isEmpty() || item.orElseThrow().state() == State.RECOVERED) {
                    item = queue.discover(pass.intent(), pass.claim(), Cause.FULL_CLUSTER_RESTART);
                    if (item.isEmpty() && memberLoss(pass)) item = queue.discover(pass.intent(), pass.claim(), Cause.MEMBER_LOSS);
                }
                if (item.isEmpty()) return pass.displacedExecution() == 0 || acceptedStampedStart(pass, checkpoint)
                        ? Orphan.ORDINARY : Orphan.WAIT;
                var value = item.orElseThrow();
                if (!awaitsStart(value)) return Orphan.WAIT;
                pass.recovering(value);
                return Orphan.REBUILD;
            }

            @Override public void recordFailure(String pipelineId, Throwable failure) {
                ownership.recordFailure(pass.scope(), pass.claim(), backoff().toNanos() * 3, detectionNanos);
                var item = current(pass);
                if (item.filter(value -> value.state() == State.STARTING && value.successor() == pass.claim().executionGeneration()).isPresent())
                    queue.result(pass.intent(), pass.claim(), false, code(failure), publicParams(failure), backoff());
                starting.remove(pass.scope(), pass.claim());
            }
        };
    }

    static boolean acceptedStampedStart(PipelineConvergencePass pass, CheckpointDoc checkpoint) {
        var desired = pass.intent().desired();
        Long stamp = desired.rebuiltAtStateEpoch();
        return desired.targetState() == PipelineState.RUNNING && desired.reassemble() && !desired.purgeState()
                && stamp != null && checkpoint.epoch() > 0 && stamp == checkpoint.epoch() - 1
                && io.tapstate.core.lifecycle.StateJson.parse(checkpoint.stateJson()) == PipelineState.RUNNING;
    }

    private boolean currentJobRunning(PipelineConvergencePass pass) {
        var original = new ExecutionFence(pass.scope(), pass.claim());
        return engine.findRun(pass.scope().pipelineId(), original)
                .filter(run -> run.status() == com.hazelcast.jet.core.JobStatus.RUNNING).isPresent();
    }

    private Optional<Item> current(PipelineConvergencePass pass) {
        return queue.read(pass.scope()).filter(item -> item.intentRevision() == pass.intent().intentRevision()
                && (item.originalExecution() == pass.claim().executionGeneration() || item.successor() == pass.claim().executionGeneration()));
    }

    private boolean memberLoss(PipelineConvergencePass pass) {
        long settling = backoff().toNanos() * 3;
        ownership.recordFailure(pass.scope(), pass.claim(), settling, detectionNanos);
        var why = ownership.departure(pass.scope().pipelineId(), settling);
        if (why == PipelineActuationOwnership.Departure.A_MEMBER_LEFT) return true;
        if (why == PipelineActuationOwnership.Departure.INHERITED) {
            return pass.priorClaim().filter(claim -> claim.contextExecutionGeneration() == claim.executionGeneration())
                    .filter(claim -> claim.failureAfterMemberLoss() || departed(claim.executionNodeIds())).isPresent();
        }
        return why != PipelineActuationOwnership.Departure.START_REFUSED
                && why != PipelineActuationOwnership.Departure.ITS_OWN_FAILURE
                && engine.failureOf(pass.scope().pipelineId()).map(ClusterRebuildAdmission::isMembershipChangedBeforeStart).orElse(false);
    }

    private boolean departed(Set<String> original) {
        return !membership.visibleNodeIds().containsAll(original);
    }

    private static boolean awaitsStart(Item item) {
        return switch (item.state()) {
            case WAITING_PERMIT, RETRY_BACKOFF, PERMITTED -> true;
            default -> false;
        };
    }

    static String code(Throwable failure) {
        return failure instanceof TapstateException coded ? coded.code().code() : failure.getClass().getName();
    }

    private static java.util.Map<String, Object> publicParams(Throwable failure) {
        if (!(failure instanceof TapstateException coded)) return java.util.Map.of();
        var params = new java.util.TreeMap<String, Object>();
        for (String name : coded.code().placeholders()) {
            Object value = coded.args().get(name);
            if (value instanceof String || value instanceof Integer || value instanceof Long
                    || value instanceof Boolean || value instanceof Double) params.put(name, value);
        }
        return params;
    }

    @Scheduled(fixedDelayString = "${tapstate.converge.interval-ms:1000}")
    void distribute() {
        if (!node.active() || !membership.businessEligible()) return;
        var topology = membership.committed();
        var local = node.currentFence();
        if (topology == null || local.isEmpty()) return;
        var owner = local.orElseThrow().owner();
        try {
            long now = System.nanoTime();
            if (coordinator != null && coordinator.topologyRevision() != topology.revision()) {
                claims.release(coordinator);
                coordinator = null;
            }
            if (coordinator == null) {
                var key = new WorkloadClaimKey(topology.clusterId(), WorkloadClaimType.CLUSTER_RECOVERY, topology.clusterId());
                coordinator = claims.acquire(key, owner, topology.revision(), properties.getWorkloadClaimTtl())
                        .filter(WorkloadClaimAttempt::acquired).map(WorkloadClaimAttempt::claim).orElse(null);
                renewedAt = now;
            } else if (now - renewedAt >= properties.getWorkloadClaimRenewInterval().toNanos()) {
                coordinator = claims.renew(coordinator, properties.getWorkloadClaimTtl()).orElse(null);
                renewedAt = now;
            }
            if (coordinator != null && membership.businessEligible()) {
                queue.coordinate(WorkloadClaimFence.from(coordinator), membership.visibleNodeIds(),
                        properties.getMaxConcurrentRebuilds(), backoff());
            }
        } catch (TapstateException refused) {
            coordinator = null;
            LOG.log(System.Logger.Level.DEBUG, "Recovery distribution deferred", refused);
        }
    }
}
