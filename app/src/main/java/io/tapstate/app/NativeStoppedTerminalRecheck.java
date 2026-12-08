package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineKeyMoveWindows;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/** Checks terminal runtime state for Stop completion and explicit stopped-state inspection. */
final class NativeStoppedTerminalRecheck implements StoppedTerminalRecheck {
    private final MongoConfigurationDomain configuration;
    private final MongoCacheDomain cache;
    private final Engine engine;
    private final HazelcastExecutionPlans plans;
    private final HazelcastOperatorReadiness operators;
    private final Runnable active;

    NativeStoppedTerminalRecheck(MongoConfigurationDomain configuration, MongoCacheDomain cache, Engine engine,
            HazelcastExecutionPlans plans, HazelcastOperatorReadiness operators, Runnable active) {
        this.configuration = Objects.requireNonNull(configuration); this.cache = Objects.requireNonNull(cache);
        this.engine = Objects.requireNonNull(engine); this.plans = Objects.requireNonNull(plans);
        this.operators = Objects.requireNonNull(operators); this.active = Objects.requireNonNull(active);
    }

    static boolean localEvidence(com.hazelcast.core.HazelcastInstance member, ClusterMembershipGate membership,
            io.tapstate.spi.store.WorkloadClaimFence original) {
        var committed = membership.committed();
        if (committed == null || !committed.clusterId().equals(original.key().clusterId()) || committed.revision() != original.topologyRevision()
                || !committed.activeNodeIds().equals(java.util.Set.of(original.owner().nodeId()))) return false;
        var data = member.getCluster().getMembers().stream().filter(candidate -> !candidate.isLiteMember()).toList();
        return data.size() == 1 && data.getFirst().localMember()
                && original.owner().nodeId().equals(ClusterMembershipGate.stableIdOf(data.getFirst()));
    }

    @Override public boolean unchanged(PipelineIntentSnapshot processed, CheckpointDoc checkpoint,
            WorkloadClaimFence original, Tenure tenure) {
        Objects.requireNonNull(processed); Objects.requireNonNull(checkpoint); Objects.requireNonNull(original); Objects.requireNonNull(tenure);
        var desired = processed.desired();
        if (desired == null || desired.targetState() != PipelineState.STOPPED || desired.purgeState()
                || desired.reassemble() || desired.rebuildOwedAt(checkpoint)) return false;
        active.run();
        if (configuration.intents().loadForActuation(processed.scope().pipelineId()).filter(processed::equals).isEmpty()
                || !cache.stoppedCheckpointUnchanged(processed.scope(), checkpoint, original, tenure == Tenure.ENDED, active)) return false;
        if (!terminal(processed.scope(), original)) return false;
        return cache.stoppedCheckpointUnchanged(processed.scope(), checkpoint, original, tenure == Tenure.ENDED, active)
                && configuration.intents().loadForActuation(processed.scope().pipelineId()).filter(processed::equals).isPresent()
                && !engine.isLost();
    }

    interface Scan {
        Map<OperatorPlacement, Long> read(PipelineStoreViews.NestVisitor visitor);
    }

    interface Inspection<T> {
        T inspect(WorkloadClaimFence claim, Runnable guard, Scan scan, Runnable requireStopped);
    }

    /** The caller may use visited rows only after the same stopped intent and checkpoint pass both checks. */
    <T> T inspectStopped(PipelineActuationOwnership ownership, PipelineIntentSnapshot intent,
            long epoch, Inspection<T> inspection) {
        Objects.requireNonNull(inspection);
        var scope = intent.scope();
        var pipeline = scope.pipelineId();
        active.run();
        long revision = configuration.configurationRevision();
        var checkpoint = cache.pipelineStates(scope).read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
        var desired = intent.desired();
        if (desired == null || desired.targetState() != PipelineState.STOPPED || desired.purgeState()
                || desired.reassemble() || desired.rebuildOwedAt(checkpoint) || checkpoint.epoch() != epoch
                || StateJson.parse(checkpoint.stateJson()) != PipelineState.STOPPED) throw ThreeLayerStorePort.refused();
        var preparation = configuration.preparations().read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
        if (preparation.phase() != PipelinePreparation.Phase.COMPLETE || !scope.equals(preparation.scope())) {
            throw ThreeLayerStorePort.refused();
        }
        requireCurrent(intent, preparation, revision, checkpoint);
        try (var command = ownership.controlAfterPass(scope, false, Duration.ofSeconds(30))) {
            command.requireActive();
            if (!terminal(scope, command.claim())) throw ThreeLayerStorePort.refused();
            requireCurrent(intent, preparation, revision, checkpoint);
            if (!command.ownsLastExecution()) {
                return inspectUnderControl(command, intent, preparation, revision, checkpoint, inspection);
            }
            // End the exact writer tenure through the normal release transaction. It revokes
            // local placement fences as well as the claim used by distributed writers.
            var retired = command.claim();
            command.requireActive();
            try (var successor = command.replaceWriterTenure()) {
                var claim = successor.claim();
                if (claim.claimGeneration() <= retired.claimGeneration()
                        || claim.executionGeneration() != retired.executionGeneration()) throw ThreeLayerStorePort.refused();
                successor.requireActive();
                if (!terminal(scope, claim)) throw ThreeLayerStorePort.refused();
                requireCurrent(intent, preparation, revision, checkpoint);
                return inspectUnderControl(successor, intent, preparation, revision, checkpoint, inspection);
            }
        }
    }

    private <T> T inspectUnderControl(PipelineActuationOwnership.Control command,
            PipelineIntentSnapshot intent, PipelinePreparation preparation, long revision, CheckpointDoc checkpoint,
            Inspection<T> inspection) {
        var scope = intent.scope();
        Runnable guard = () -> {
            active.run();
            command.requireHeld();
            if (Thread.currentThread().isInterrupted()) throw ThreeLayerStorePort.refused();
        };
        var boundaries = new java.util.ArrayList<Runnable>();
        Scan scan = visitor -> {
            var reading = cache.readStoppedNest(scope, command.claim(), checkpoint.epoch(), guard,
                    (placement, key, state, pending) -> {
                        if (pending) throw PipelineKeyMoveWindows.unresolved(scope.pipelineId());
                        visitor.accept(placement, key, state, false);
                    });
            boundaries.add(reading.requireCurrent());
            return reading.counts();
        };
        Runnable requireStopped = () -> {
            guard.run();
            if (!terminal(scope, command.claim())) throw ThreeLayerStorePort.refused();
            boundaries.forEach(Runnable::run);
            command.requireActive();
            requireCurrent(intent, preparation, revision, checkpoint);
        };
        var result = inspection.inspect(command.claim(), guard, scan, requireStopped);
        requireStopped.run();
        return result;
    }

    private void requireCurrent(PipelineIntentSnapshot intent, PipelinePreparation preparation, long revision,
            CheckpointDoc checkpoint) {
        active.run();
        String pipeline = intent.scope().pipelineId();
        configuration.keyMoveWindows().requireClear(pipeline);
        if (cache.pipelineStates(intent.scope()).read(pipeline).filter(checkpoint::equals).isEmpty()
                || configuration.intents().loadForActuation(pipeline).filter(intent::equals).isEmpty()
                || configuration.preparations().read(pipeline).filter(preparation::equals).isEmpty()
                || configuration.configurationRevision() != revision) throw ThreeLayerStorePort.refused();
    }

    private boolean terminal(PipelineIntentScope scope, WorkloadClaimFence original) {
        return terminal(scope, original, null);
    }

    boolean terminal(PipelineIntentScope scope, WorkloadClaimFence original, WorkloadClaimFence opening) {
        if (engine.isLost()) return false;
        var run = engine.captureRun(scope.pipelineId());
        if (run.isPresent()) {
            if (!run.get().status().isTerminal()) return false;
            var identity = run.get().operatorManifest().executionIdentity();
            if (!(identity instanceof ExecutionFence fence)
                    || !HazelcastExecutionPlans.originalOrPrior(fence, scope, original)) return false;
        }
        if (!plans.terminalAt(scope, original)) return false;
        if (opening == null) operators.requireTerminal(scope, original, active);
        else operators.requireTerminal(scope, original, active, opening);
        active.run();
        return !engine.isLost();
    }
}
