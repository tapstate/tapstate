package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.control.core.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.util.*;
import java.util.function.Supplier;

/** Original lifecycle retirement behind the common artifact API, including a pending operation after restart. */
final class NativePipelineDeletion implements ArtifactMutationService.PipelineDeletion {
    private static final Duration LOCAL_PASS_WAIT = Duration.ofSeconds(5);
    private static final Duration PURGE_HANDOFF_WAIT = Duration.ofSeconds(12);
    private final MongoConfigurationDomain configuration;
    private final MongoCacheDomain cache;
    private final CacheBusinessScope business;
    private final PipelineActuationOwnership ownership;
    private final Supplier<WorkloadClaimFence> node;
    private final Runnable active;
    private final Engine engine;
    private final EngineLifecycleActuator actuator;
    private final HazelcastOperatorReadiness operators;
    private final HazelcastExecutionPlans plans;
    private final PipelineRetirements lifecycle;
    private final PipelineCacheRetirements retirement;
    private final SrsConsumerStore consumers;
    private final PipelinePrivateNoteRetirement notes;

    NativePipelineDeletion(MongoConfigurationDomain configuration, MongoCacheDomain cache, CacheBusinessScope business,
            PipelineActuationOwnership ownership, Supplier<WorkloadClaimFence> node, Runnable active,
            Engine engine, EngineLifecycleActuator actuator, HazelcastOperatorReadiness operators,
            HazelcastExecutionPlans plans, ConnectorProvisioner connectors) {
        this.configuration=configuration; this.cache=cache; this.business=business; this.ownership=ownership;
        this.node=node; this.active=active; this.engine=engine; this.actuator=actuator; this.operators=operators; this.plans=plans;
        lifecycle=configuration.retirements(); retirement=cache.pipelineRetirements(business,active);
        consumers=cache.srs(business,active).consumers();
        notes=new PipelinePrivateNoteRetirement(configuration.requiredNotes(),configuration.rebuilds(),connectors);
    }

    @Override public Runnable prepare(PipelineResource original, String expectedHash) {
        active.run();
        var initialSnap = trySnapshot(original.id(), false);
        var initial = initialSnap != null ? initialSnap.mapping() : mapping(original.id());
        var handoff = resolvePurgeHandoff(initial, initialSnap, original.id());
        var mapping = handoff == null ? initial : awaitPurge(initial, handoff, expectedHash);
        var settledSnap = handoff == null ? initialSnap : trySnapshot(original.id(), false);
        var scope = scope(mapping);
        String operation = verifyPreparedOperation(original, mapping, scope, settledSnap);
        return () -> delete(original, expectedHash, scope, operation, handoff);
    }

    private PurgeHandoff resolvePurgeHandoff(PipelineStateMapping initial,
            MongoConfigurationDomain.PipelineDeletionSnapshot initialSnap, String pipelineId) {
        if (initial.phase() == PipelineStateMapping.Phase.RETIRING) return null;
        var initialIntent = initialSnap != null ? initialSnap.intent() : configuration.intents().load(pipelineId);
        var purge = initialIntent.filter(intent -> !intent.deleted()
                && intent.desired().purgeState() && intent.desired().targetState() == PipelineState.STOPPED).orElse(null);
        return purge == null ? null : new PurgeHandoff(purge, node.get());
    }

    private String verifyPreparedOperation(PipelineResource original, PipelineStateMapping mapping,
            PipelineIntentScope scope, MongoConfigurationDomain.PipelineDeletionSnapshot settledSnap) {
        if (mapping.phase() == PipelineStateMapping.Phase.RETIRING) {
            var pending = lifecycle.pending(scope, mapping.operationId()).orElseThrow(NativePipelineDeletion::fenced);
            if (!pending.request().definitionHash().equals(CanonicalHash.of(original))) throw fenced();
            return mapping.operationId();
        }
        if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE) throw fenced();
        requireRest(scope, settledSnap != null ? settledSnap.preparation() : null,
                settledSnap != null ? settledSnap.intent() : null, null);
        return UUID.randomUUID().toString();
    }

    private record PurgeHandoff(PipelineIntentSnapshot intent, WorkloadClaimFence node) {}

    private record InitialDeleteState(PipelineStateMapping mapping, Optional<PipelineRetirementPreparation> pending,
            PipelinePreparation preparation, boolean firstClear, boolean alreadyRetired) {
        boolean unprepared() {
            return alreadyRetired || preparation.phase() == PipelinePreparation.Phase.UNASSIGNED;
        }
    }

    private record HeldDeleteState(PipelineIntentSnapshot successor,
            Optional<PipelineRetirementRequest.CacheOriginal> isolated, PipelineRetirementRequest request) {}

    private record CapturedRun(Optional<Engine.Run> predecessor, Optional<Engine.Run> captured,
            Optional<OperatorRunManifest> manifest) {}

    private record DeleteExecution(PipelineIntentScope scope, PipelineActuationOwnership.Control control,
            InitialDeleteState state, HeldDeleteState held, CapturedRun run, Runnable proof) {}

    private PipelineStateMapping awaitPurge(PipelineStateMapping initial, PurgeHandoff handoff, String hash) {
        var purge = handoff.intent();
        if (!scope(initial).equals(purge.scope())) throw fenced();
        String operation = PipelineRebuildCoordinator.operationId(purge);
        var mapping = initial;
        long deadline = System.nanoTime() + PURGE_HANDOFF_WAIT.toNanos();
        while (scope(mapping).equals(purge.scope())) {
            if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE
                    && !(mapping.phase() == PipelineStateMapping.Phase.REBUILDING && operation.equals(mapping.operationId()))) throw fenced();
            if (mapping.phase() == PipelineStateMapping.Phase.ACTIVE
                    && firstClearCompleted(purge, Duration.ofNanos(purgeRemaining(deadline)))) {
                requireHash(initial.pipelineId(), hash);
                requirePurgeSuccessor(purge.scope(), handoff);
                purgeRemaining(deadline);
                return mapping;
            }
            long remaining = purgeRemaining(deadline);
            java.util.concurrent.locks.LockSupport.parkNanos(Math.min(Duration.ofMillis(50).toNanos(),remaining));
            remaining = purgeRemaining(deadline);
            active.run();
            mapping = configuration.pipelineState(initial.pipelineId(),Duration.ofNanos(remaining))
                    .orElseThrow(NativePipelineDeletion::fenced);
            purgeRemaining(deadline);
        }
        purgeRemaining(deadline);
        if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE || !operation.equals(mapping.operationId())
                || mapping.stateGeneration() != initial.stateGeneration() + 1) throw fenced();
        requireHash(initial.pipelineId(), hash);
        configuration.requireCompletedStopPurge(purge, operation, handoff.node());
        requirePurgeSuccessor(scope(mapping), handoff);
        purgeRemaining(deadline);
        return mapping;
    }

    private boolean firstClearCompleted(PipelineIntentSnapshot original, Duration budget) {
        var result = configuration.intents().firstClearResult(original, budget).orElse(null);
        if (result == PipelineIntentStore.FirstClearResult.UNPROVEN) {
            throw new TapstateException(IoError.PIPELINE_CLEAR_UNPROVEN,
                    Map.of("pipeline", original.scope().pipelineId()), null);
        }
        return result == PipelineIntentStore.FirstClearResult.CLEARED;
    }

    private static long purgeRemaining(long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0 || Thread.currentThread().isInterrupted()) throw fenced();
        return remaining;
    }

    private PipelineIntentSnapshot requirePurgeSuccessor(PipelineIntentScope target, PurgeHandoff handoff) {
        return requirePurgeSuccessor(target, handoff, null);
    }

    private PipelineIntentSnapshot requirePurgeSuccessor(PipelineIntentScope target, PurgeHandoff handoff,
            Optional<PipelineIntentSnapshot> preloadedIntent) {
        if (handoff == null) return null;
        if (!handoff.node().equals(node.get())) throw fenced();
        var purge = handoff.intent();
        var current = (preloadedIntent != null ? preloadedIntent : configuration.intents().load(target.pipelineId()))
                .orElseThrow(NativePipelineDeletion::fenced);
        if (current.deleted() || !current.scope().equals(target) || current.intentRevision() != purge.intentRevision() + 1
                || current.desired().purgeState() || current.desired().targetState() != PipelineState.STOPPED) throw fenced();
        return current;
    }

    private void delete(PipelineResource original, String expectedHash, PipelineIntentScope scope, String operation, PurgeHandoff handoff) {
        active.run();
        var state = loadInitialDeleteState(original, expectedHash, scope, operation, handoff);
        try (var control = ownership.controlAfterPass(scope, state.unprepared(), LOCAL_PASS_WAIT)) {
            var held = revalidateHeldDeleteState(original, expectedHash, scope, operation, state, handoff, control);
            var run = captureAndValidateRun(original.id(), scope, held.isolated());
            Runnable proof = () -> verifyDeletionProof(original.id(), scope, control, held.request(), state.alreadyRetired());
            var execution = new DeleteExecution(scope, control, state, held, run, proof);
            var coordinator = new PipelineDeletionCoordinator(lifecycle, retirement, consumers, notes, node, active,
                    (fixed, ignored) -> isolateRuntime(execution, fixed),
                    (fixed, current, local) -> configuration.retireValidation(fixed, cache, current, local));
            executeDeletion(coordinator, state, held, run.manifest(), handoff, original, expectedHash);
        }
    }

    private InitialDeleteState loadInitialDeleteState(PipelineResource original, String expectedHash,
            PipelineIntentScope scope, String operation, PurgeHandoff handoff) {
        var beforeSnap = trySnapshot(original.id(), true);
        var mapping = beforeSnap != null ? beforeSnap.mapping() : mapping(original.id());
        if (!scope.equals(scope(mapping)) || mapping.phase() == PipelineStateMapping.Phase.RETIRING && !operation.equals(mapping.operationId())) {
            throw fenced();
        }
        requireHash(original.id(), expectedHash, beforeSnap != null ? beforeSnap.artifact() : null);
        var pending = mapping.phase() == PipelineStateMapping.Phase.RETIRING
                ? lifecycle.pending(scope, mapping.operationId()) : Optional.<PipelineRetirementPreparation>empty();
        if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE && pending.isEmpty()) throw fenced();
        boolean firstClear = validatePurgeHandoff(scope, mapping, handoff);
        if (pending.isPresent() && !pending.orElseThrow().request().definitionHash().equals(expectedHash)) throw conflict(original.id());
        var preparation = beforeSnap != null ? beforeSnap.preparation()
                : configuration.preparations().read(original.id()).orElseThrow(NativePipelineDeletion::fenced);
        validatePreparationForDeletion(scope, preparation, handoff, firstClear);
        boolean alreadyRetired = pending.isPresent() && pending.orElseThrow().request().cache().isPresent()
                && retirement.completed(pending.orElseThrow(), node.get()).isPresent();
        return new InitialDeleteState(mapping, pending, preparation, firstClear, alreadyRetired);
    }

    private boolean validatePurgeHandoff(PipelineIntentScope scope, PipelineStateMapping mapping, PurgeHandoff handoff) {
        if (handoff == null) return false;
        if (scope.equals(handoff.intent().scope())) {
            if (!firstClearCompleted(handoff.intent(), LOCAL_PASS_WAIT)) throw fenced();
            return true;
        }
        if (!PipelineRebuildCoordinator.operationId(handoff.intent()).equals(mapping.operationId())) throw fenced();
        return false;
    }

    private static void validatePreparationForDeletion(PipelineIntentScope scope, PipelinePreparation preparation,
            PurgeHandoff handoff, boolean firstClear) {
        if (preparation.phase() == PipelinePreparation.Phase.ISSUED) throw fenced();
        if (handoff == null) return;
        boolean expectedPhase = firstClear
                ? preparation.phase() == PipelinePreparation.Phase.UNASSIGNED
                : preparation.phase() == PipelinePreparation.Phase.COMPLETE && scope.equals(preparation.scope());
        if (!expectedPhase) throw fenced();
    }

    private HeldDeleteState revalidateHeldDeleteState(PipelineResource original, String expectedHash,
            PipelineIntentScope scope, String operation, InitialDeleteState state, PurgeHandoff handoff,
            PipelineActuationOwnership.Control control) {
        control.requireHeld();
        active.run();
        // Waiting never adopts a successor scope, definition, preparation or newly running intent.
        var heldSnap = trySnapshot(original.id(), true);
        var heldMapping = heldSnap != null ? heldSnap.mapping() : mapping(original.id());
        if (!state.mapping().equals(heldMapping)) throw fenced();
        var successor = requirePurgeSuccessor(scope, handoff, heldSnap != null ? heldSnap.intent() : null);
        requireHash(original.id(), expectedHash, heldSnap != null ? heldSnap.artifact() : null);
        var heldPrep = heldSnap != null ? heldSnap.preparation()
                : configuration.preparations().read(original.id()).orElseThrow(NativePipelineDeletion::fenced);
        if (!state.preparation().equals(heldPrep)) throw fenced();
        CheckpointDoc checkpoint = state.unprepared() ? null : state(scope);
        if (state.mapping().phase() == PipelineStateMapping.Phase.ACTIVE) {
            requireRest(scope, state.preparation(), heldSnap != null ? heldSnap.intent() : null, checkpoint);
        }
        var isolated = resolveIsolatedOriginal(state, scope, control, checkpoint);
        var request = state.pending().map(PipelineRetirementPreparation::request)
                .orElseGet(() -> new PipelineRetirementRequest(operation, scope, expectedHash, isolated));
        return new HeldDeleteState(successor, isolated, request);
    }

    private Optional<PipelineRetirementRequest.CacheOriginal> resolveIsolatedOriginal(InitialDeleteState state,
            PipelineIntentScope scope, PipelineActuationOwnership.Control control, CheckpointDoc checkpoint) {
        if (state.alreadyRetired()) return state.pending().orElseThrow().request().cache();
        if (state.preparation().phase() == PipelinePreparation.Phase.UNASSIGNED) return Optional.empty();
        var current = checkpoint != null ? checkpoint : state(scope);
        return Optional.of(new PipelineRetirementRequest.CacheOriginal(control.claim(), current.epoch()));
    }

    private CapturedRun captureAndValidateRun(String pipelineId, PipelineIntentScope scope,
            Optional<PipelineRetirementRequest.CacheOriginal> isolated) {
        var found = engine.captureRun(pipelineId);
        Optional<Engine.Run> predecessor = found.filter(run -> run.operatorManifest().executionIdentity() instanceof ExecutionFence fixed
                && fixed.scope() != null && fixed.scope().stateGeneration() < scope.stateGeneration());
        if (predecessor.isPresent()) {
            var previous = predecessor.orElseThrow();
            if (previous.isCarryingAJob()) throw fenced();
            configuration.requireRetiredPipelinePredecessor(scope, ((ExecutionFence) previous.operatorManifest().executionIdentity()).scope());
        }
        var captured = predecessor.isPresent() ? Optional.<Engine.Run>empty() : found;
        var manifest = captured.map(Engine.Run::operatorManifest);
        actuator.requireResolvedSubmission(pipelineId, manifest);
        if (manifest.isPresent()) {
            if (isolated.isEmpty() || !(manifest.orElseThrow().executionIdentity() instanceof ExecutionFence execution)
                    || !scope.equals(execution.scope())) throw fenced();
            ScopedPipelineCaptureCoordinator.requireNotLater(execution, isolated.orElseThrow().claim());
        }
        return new CapturedRun(predecessor, captured, manifest);
    }

    private void verifyDeletionProof(String pipelineId, PipelineIntentScope scope,
            PipelineActuationOwnership.Control control, PipelineRetirementRequest request, boolean alreadyRetired) {
        active.run();
        control.requireHeld();
        var proofSnap = trySnapshot(pipelineId, false);
        var current = proofSnap != null ? proofSnap.mapping() : mapping(pipelineId);
        var currentIntent = proofSnap != null ? proofSnap.intent() : null;
        if (current.stateGeneration() != scope.stateGeneration()) throw fenced();
        if (current.phase() == PipelineStateMapping.Phase.ACTIVE) {
            if (alreadyRetired) throw fenced();
            control.requireActive();
            requireRest(scope, proofSnap != null ? proofSnap.preparation() : null, currentIntent, null);
        } else if (current.phase() == PipelineStateMapping.Phase.RETIRING && request.operationId().equals(current.operationId())) {
            verifyRetiringProof(scope, control, request, alreadyRetired, currentIntent);
        } else {
            throw fenced();
        }
    }

    private void verifyRetiringProof(PipelineIntentScope scope, PipelineActuationOwnership.Control control,
            PipelineRetirementRequest request, boolean alreadyRetired, Optional<PipelineIntentSnapshot> currentIntent) {
        var held = lifecycle.pending(scope, request.operationId()).orElseThrow(NativePipelineDeletion::fenced);
        if (!held.request().equals(request)) throw fenced();
        // Empty original history never has a CACHE receipt. Prove the held local actuation lease
        // first and only probe CACHE completion when resuming an already-retired deletion or after lease loss.
        if (alreadyRetired && held.request().cache().isPresent() && retirement.completed(held, node.get()).isPresent()) {
            return;
        }
        try {
            control.requireActive();
            requireRest(scope, held.previousPreparation(), currentIntent, null);
        } catch (TapstateException lost) {
            if (held.request().cache().isEmpty() || alreadyRetired
                    || retirement.completed(held, node.get()).isEmpty()) throw lost;
        }
    }

    private PipelineDeletionCoordinator.Isolated isolateRuntime(DeleteExecution execution,
            PipelineRetirementRequest fixed) {
        var request = execution.held().request();
        if (!fixed.equals(request)) throw fenced();
        var proof = execution.proof();
        proof.run();
        Runnable local = () -> { active.run(); execution.control().requireHeld(); };
        cancelCapturedRun(execution.scope(), execution.run().captured(), proof);
        WorkloadClaimFence ceiling = execution.held().isolated().map(PipelineRetirementRequest.CacheOriginal::claim).orElse(null);
        releaseOperatorsAndPlans(execution.scope(), ceiling, execution.state().alreadyRetired(),
                execution.run().manifest(), proof, local);
        Runnable retired = () -> verifyRuntimeRetired(execution.scope(), ceiling, execution.run(), proof, local);
        return new PipelineDeletionCoordinator.Isolated(execution.held().isolated(), retired, local, receipt -> {
            if (execution.held().isolated().isEmpty()) {
                retired.run();
                return;
            }
            if (!request.equals(receipt.preparation().request())) throw fenced();
            verifyRuntimeRetired(execution.scope(), ceiling, execution.run(), local, local);
            cache.requireCurrentPipelineRetirement(receipt, node.get());
            local.run();
        });
    }

    private void cancelCapturedRun(PipelineIntentScope scope, Optional<Engine.Run> captured, Runnable proof) {
        if (captured.isEmpty()) return;
        var run = captured.orElseThrow();
        run.cancel();
        proof.run();
        if (!run.awaitTerminal(Duration.ofSeconds(30))) {
            throw new TapstateException(EngineError.JOB_STILL_ENDING,
                    Map.of("pipeline", scope.pipelineId(), "seconds", 30), null);
        }
        proof.run();
    }

    private void releaseOperatorsAndPlans(PipelineIntentScope scope, WorkloadClaimFence ceiling, boolean alreadyRetired,
            Optional<OperatorRunManifest> manifest, Runnable proof, Runnable local) {
        var retained = operators.isolate(scope, ceiling, local);
        var all = new LinkedHashSet<OperatorRunManifest>(retained);
        manifest.ifPresent(all::add);
        for (var fixedManifest : all) {
            proof.run();
            if (alreadyRetired) operators.releaseRetiredHot(fixedManifest);
            else operators.releaseHot(fixedManifest);
        }
        for (var fixedManifest : all) {
            var execution = (ExecutionFence) fixedManifest.executionIdentity();
            plans.forRun(execution, local).forget(scope.pipelineId());
        }
    }

    private void verifyRuntimeRetired(PipelineIntentScope scope, WorkloadClaimFence ceiling, CapturedRun run,
            Runnable check, Runnable local) {
        check.run();
        if (run.captured().filter(Engine.Run::isCarryingAJob).isPresent()) throw fenced();
        var observed = engine.captureRun(scope.pipelineId());
        if (observed.isPresent()) {
            var known = run.captured().or(run::predecessor);
            if (known.isEmpty() || observed.orElseThrow().jobId() != known.orElseThrow().jobId()
                    || !observed.orElseThrow().operatorManifest().equals(known.orElseThrow().operatorManifest())
                    || observed.orElseThrow().isCarryingAJob()) throw fenced();
        }
        operators.requireRetired(scope, ceiling, local);
        local.run();
    }

    private void executeDeletion(PipelineDeletionCoordinator coordinator, InitialDeleteState state,
            HeldDeleteState held, Optional<OperatorRunManifest> manifest, PurgeHandoff handoff,
            PipelineResource original, String expectedHash) {
        try {
            if (state.pending().isPresent()) {
                if (coordinator.resume(held.request().scope(), held.request().operationId(), manifest).isEmpty()) throw fenced();
            } else if (state.firstClear()) {
                coordinator.deleteAfterFirstClear(held.request(), manifest, held.successor(), handoff.intent());
            } else {
                coordinator.delete(held.request(), manifest, held.successor());
            }
        } catch (TapstateException failed) {
            var current = configuration.artifacts().get(original.id());
            if (current.isPresent() && !CanonicalHash.of(current.orElseThrow()).equals(expectedHash)) throw conflict(original.id());
            throw failed;
        }
    }

    private MongoConfigurationDomain.PipelineDeletionSnapshot trySnapshot(String pipeline, boolean includeArtifact) {
        active.run();
        var snapshot = configuration.pipelineDeletionSnapshot(pipeline, includeArtifact);
        return snapshot != null && snapshot.mapping() != null && pipeline.equals(snapshot.mapping().pipelineId())
                ? snapshot : null;
    }

    private PipelineStateMapping mapping(String pipeline) { active.run(); return configuration.pipelineStates().read(pipeline).orElseThrow(NativePipelineDeletion::fenced); }
    private PipelineIntentScope scope(PipelineStateMapping mapping) {
        return new PipelineIntentScope(business.clusterId(),business.bindingVersion(),business.cacheIncarnation(),mapping.pipelineId(),mapping.stateGeneration());
    }
    private CheckpointDoc state(PipelineIntentScope scope) { return cache.pipelineStates(scope).read(scope.pipelineId()).orElseThrow(NativePipelineDeletion::fenced); }

    private void requireRest(PipelineIntentScope scope, PipelinePreparation preparation,
            Optional<PipelineIntentSnapshot> preloadedIntent, CheckpointDoc preloadedState) {
        var resolved = preparation != null ? preparation
                : configuration.preparations().read(scope.pipelineId()).orElseThrow(NativePipelineDeletion::fenced);
        PipelineState actual = resolveActualState(scope, resolved, preloadedState);
        var intent = (preloadedIntent != null ? preloadedIntent : configuration.intents().load(scope.pipelineId()))
                .filter(value -> !value.deleted());
        if (intent.isPresent() && !intent.orElseThrow().scope().equals(scope)) throw fenced();
        var desired=intent.map(value -> value.desired().targetState()).orElse(PipelineState.NEW);
        if (!LivePipelines.isAtRest(actual,desired)) throw new TapstateException(ArtifactError.PIPELINE_NOT_STOPPED,
                Map.of("id",scope.pipelineId(),"actual",actual.name(),"desired",desired.name()),null);
    }

    private PipelineState resolveActualState(PipelineIntentScope scope, PipelinePreparation resolved,
            CheckpointDoc preloadedState) {
        if (resolved.phase() == PipelinePreparation.Phase.UNASSIGNED) return PipelineState.NEW;
        var checkpoint = preloadedState != null ? preloadedState : state(scope);
        return StateJson.parse(checkpoint.stateJson());
    }
    private void requireHash(String pipeline, String expected) {
        requireHash(pipeline, expected, null);
    }

    private void requireHash(String pipeline, String expected, Optional<io.tapstate.core.model.Resource> preloaded) {
        var current = (preloaded != null ? preloaded : configuration.artifacts().get(pipeline))
                .orElseThrow(() -> new TapstateException(ArtifactError.NOT_FOUND, Map.of("id", pipeline), null));
        if (!CanonicalHash.of(current).equals(expected)) throw conflict(pipeline);
    }
    private static TapstateException conflict(String pipeline) { return new TapstateException(ArtifactError.VERSION_CONFLICT,Map.of("id",pipeline),null); }
    private static TapstateException fenced() { return ThreeLayerStorePort.refused(); }
}
