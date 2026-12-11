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
        var initial = mapping(original.id());
        var purge = initial.phase() == PipelineStateMapping.Phase.RETIRING ? null
                : configuration.intents().load(original.id()).filter(intent -> !intent.deleted()
                        && intent.desired().purgeState() && intent.desired().targetState() == PipelineState.STOPPED).orElse(null);
        var handoff = purge == null ? null : new PurgeHandoff(purge, node.get());
        var mapping = handoff == null ? initial : awaitPurge(initial, handoff, expectedHash);
        var scope = scope(mapping);
        if (mapping.phase()==PipelineStateMapping.Phase.RETIRING) {
            var pending=lifecycle.pending(scope,mapping.operationId()).orElseThrow(NativePipelineDeletion::fenced);
            if (!pending.request().definitionHash().equals(CanonicalHash.of(original))) throw fenced();
        } else {
            if (mapping.phase()!=PipelineStateMapping.Phase.ACTIVE) throw fenced();
            requireRest(scope);
        }
        String operation=mapping.phase()==PipelineStateMapping.Phase.RETIRING?mapping.operationId():UUID.randomUUID().toString();
        return () -> delete(original,expectedHash,scope,operation,handoff);
    }

    private record PurgeHandoff(PipelineIntentSnapshot intent, WorkloadClaimFence node) {}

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
        if (handoff == null) return null;
        if (!handoff.node().equals(node.get())) throw fenced();
        var purge = handoff.intent();
        var current = configuration.intents().load(target.pipelineId()).orElseThrow(NativePipelineDeletion::fenced);
        if (current.deleted() || !current.scope().equals(target) || current.intentRevision() != purge.intentRevision() + 1
                || current.desired().purgeState() || current.desired().targetState() != PipelineState.STOPPED) throw fenced();
        return current;
    }

    private record DeletionContext(PipelineResource original, String expectedHash, PipelineIntentScope scope,
            PipelineStateMapping mapping, Optional<PipelineRetirementPreparation> pending,
            PipelinePreparation preparation, boolean firstClear, boolean alreadyRetired, PurgeHandoff handoff) {}

    private record CapturedRuntime(Optional<Engine.Run> predecessor, Optional<Engine.Run> captured,
            Optional<OperatorRunManifest> manifest) {}

    private record ActiveDeletion(DeletionContext ctx, PipelineRetirementRequest request,
            Optional<PipelineRetirementRequest.CacheOriginal> isolated, CapturedRuntime runtime,
            PipelineActuationOwnership.Control control, WorkloadClaimFence ceiling) {}

    private void delete(PipelineResource original, String expectedHash, PipelineIntentScope scope, String operation, PurgeHandoff handoff) {
        var ctx = loadDeletionContext(original, expectedHash, scope, operation, handoff);
        boolean unprepared = ctx.alreadyRetired() || ctx.preparation().phase() == PipelinePreparation.Phase.UNASSIGNED;
        try (var control = ownership.controlAfterPass(scope, unprepared, LOCAL_PASS_WAIT)) {
            deleteUnderControl(ctx, operation, control);
        }
    }

    private DeletionContext loadDeletionContext(PipelineResource original, String expectedHash,
            PipelineIntentScope scope, String operation, PurgeHandoff handoff) {
        active.run();
        var mapping = mapping(original.id());
        requireMatchingMapping(mapping, scope, operation);
        requireHash(original.id(), expectedHash);
        var pending = loadPendingRetirement(mapping, scope);
        boolean firstClear = validateHandoffBeforeControl(handoff, scope, mapping);
        if (pending.isPresent() && !pending.orElseThrow().request().definitionHash().equals(expectedHash)) {
            throw conflict(original.id());
        }
        var preparation = configuration.preparations().read(original.id()).orElseThrow(NativePipelineDeletion::fenced);
        validatePreparationBeforeControl(preparation, handoff, firstClear, scope);
        boolean alreadyRetired = isAlreadyRetired(pending);
        return new DeletionContext(original, expectedHash, scope, mapping, pending, preparation, firstClear, alreadyRetired, handoff);
    }

    private void requireMatchingMapping(PipelineStateMapping mapping, PipelineIntentScope scope, String operation) {
        if (!scope.equals(scope(mapping))) throw fenced();
        if (mapping.phase() == PipelineStateMapping.Phase.RETIRING && !operation.equals(mapping.operationId())) throw fenced();
    }

    private Optional<PipelineRetirementPreparation> loadPendingRetirement(PipelineStateMapping mapping, PipelineIntentScope scope) {
        if (mapping.phase() != PipelineStateMapping.Phase.RETIRING) {
            if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE) throw fenced();
            return Optional.empty();
        }
        return Optional.of(lifecycle.pending(scope, mapping.operationId()).orElseThrow(NativePipelineDeletion::fenced));
    }

    private boolean validateHandoffBeforeControl(PurgeHandoff handoff, PipelineIntentScope scope, PipelineStateMapping mapping) {
        if (handoff == null) return false;
        boolean firstClear = scope.equals(handoff.intent().scope());
        if (firstClear) {
            if (!firstClearCompleted(handoff.intent(), LOCAL_PASS_WAIT)) throw fenced();
        } else if (!PipelineRebuildCoordinator.operationId(handoff.intent()).equals(mapping.operationId())) {
            throw fenced();
        }
        return firstClear;
    }

    private void validatePreparationBeforeControl(PipelinePreparation preparation, PurgeHandoff handoff,
            boolean firstClear, PipelineIntentScope scope) {
        if (preparation.phase() == PipelinePreparation.Phase.ISSUED) throw fenced();
        if (handoff == null) return;
        if (firstClear) {
            if (preparation.phase() != PipelinePreparation.Phase.UNASSIGNED) throw fenced();
        } else if (preparation.phase() != PipelinePreparation.Phase.COMPLETE || !scope.equals(preparation.scope())) {
            throw fenced();
        }
    }

    private boolean isAlreadyRetired(Optional<PipelineRetirementPreparation> pending) {
        return pending.isPresent()
                && pending.orElseThrow().request().cache().isPresent()
                && retirement.completed(pending.orElseThrow(), node.get()).isPresent();
    }

    private void deleteUnderControl(DeletionContext ctx, String operation, PipelineActuationOwnership.Control control) {
        control.requireHeld();
        active.run();
        // Waiting never adopts a successor scope, definition, preparation or newly running intent.
        if (!ctx.mapping().equals(mapping(ctx.original().id()))) throw fenced();
        var successor = requirePurgeSuccessor(ctx.scope(), ctx.handoff());
        requireHash(ctx.original().id(), ctx.expectedHash());
        if (!ctx.preparation().equals(configuration.preparations().read(ctx.original().id()).orElseThrow(NativePipelineDeletion::fenced))) {
            throw fenced();
        }
        var admittedIntent = new java.util.concurrent.atomic.AtomicReference<PipelineIntentSnapshot>();
        if (ctx.mapping().phase() == PipelineStateMapping.Phase.ACTIVE) {
            admittedIntent.set(requireRest(ctx.scope()).orElse(null));
        }
        var isolated = resolveCacheOriginal(ctx, control);
        var request = ctx.pending().map(PipelineRetirementPreparation::request)
                .orElseGet(() -> new PipelineRetirementRequest(operation, ctx.scope(), ctx.expectedHash(), isolated));
        var runtime = captureRuntime(ctx.original().id(), ctx.scope(), isolated);
        var activeDeletion = new ActiveDeletion(ctx, request, isolated, runtime, control,
                isolated.map(PipelineRetirementRequest.CacheOriginal::claim).orElse(null));
        Runnable proof = () -> verifyDeletionProof(activeDeletion, successor, admittedIntent);
        var coordinator = new PipelineDeletionCoordinator(lifecycle, retirement, consumers, notes, node, active,
                (fixed, ignored) -> isolateForDeletion(activeDeletion, proof, fixed),
                (fixed, current, local) -> configuration.retireValidation(fixed, cache, current, local));
        executeDeletion(activeDeletion, coordinator, successor, admittedIntent);
    }

    private Optional<PipelineRetirementRequest.CacheOriginal> resolveCacheOriginal(
            DeletionContext ctx, PipelineActuationOwnership.Control control) {
        if (ctx.alreadyRetired()) return ctx.pending().orElseThrow().request().cache();
        if (ctx.preparation().phase() == PipelinePreparation.Phase.UNASSIGNED) return Optional.empty();
        return Optional.of(new PipelineRetirementRequest.CacheOriginal(control.claim(), state(ctx.scope()).epoch()));
    }

    private CapturedRuntime captureRuntime(String pipelineId, PipelineIntentScope scope,
            Optional<PipelineRetirementRequest.CacheOriginal> isolated) {
        var found = engine.captureRun(pipelineId);
        Optional<Engine.Run> predecessor = found.filter(run -> isPriorGenerationRun(run, scope));
        if (predecessor.isPresent()) {
            var previous = predecessor.orElseThrow();
            if (previous.isCarryingAJob()) throw fenced();
            configuration.requireRetiredPipelinePredecessor(scope,
                    ((ExecutionFence) previous.operatorManifest().executionIdentity()).scope());
        }
        var captured = predecessor.isPresent() ? Optional.<Engine.Run>empty() : found;
        var manifest = captured.map(Engine.Run::operatorManifest);
        actuator.requireResolvedSubmission(pipelineId, manifest);
        if (manifest.isPresent()) validateCapturedManifest(manifest.orElseThrow(), scope, isolated);
        return new CapturedRuntime(predecessor, captured, manifest);
    }

    private static boolean isPriorGenerationRun(Engine.Run run, PipelineIntentScope scope) {
        return run.operatorManifest().executionIdentity() instanceof ExecutionFence fixed
                && fixed.scope() != null
                && fixed.scope().stateGeneration() < scope.stateGeneration();
    }

    private static void validateCapturedManifest(OperatorRunManifest manifest, PipelineIntentScope scope,
            Optional<PipelineRetirementRequest.CacheOriginal> isolated) {
        if (isolated.isEmpty() || !(manifest.executionIdentity() instanceof ExecutionFence execution)
                || !scope.equals(execution.scope())) throw fenced();
        ScopedPipelineCaptureCoordinator.requireNotLater(execution, isolated.orElseThrow().claim());
    }

    private void verifyDeletionProof(ActiveDeletion activeDeletion, PipelineIntentSnapshot successor,
            java.util.concurrent.atomic.AtomicReference<PipelineIntentSnapshot> admittedIntent) {
        var ctx = activeDeletion.ctx();
        active.run();
        activeDeletion.control().requireHeld();
        var current = mapping(ctx.original().id());
        if (current.stateGeneration() != ctx.scope().stateGeneration()) throw fenced();
        if (current.phase() == PipelineStateMapping.Phase.ACTIVE) {
            verifyActiveProof(activeDeletion, successor, admittedIntent);
        } else if (current.phase() == PipelineStateMapping.Phase.RETIRING
                && activeDeletion.request().operationId().equals(current.operationId())) {
            verifyRetiringProof(ctx.scope(), activeDeletion.request(), activeDeletion.control());
        } else {
            throw fenced();
        }
    }

    private void verifyActiveProof(ActiveDeletion activeDeletion, PipelineIntentSnapshot successor,
            java.util.concurrent.atomic.AtomicReference<PipelineIntentSnapshot> admittedIntent) {
        var ctx = activeDeletion.ctx();
        if (ctx.alreadyRetired()) throw fenced();
        activeDeletion.control().requireActive();
        var observed = requireRest(ctx.scope()).orElse(null);
        if (successor != null && !successor.equals(observed)) throw fenced();
        admittedIntent.set(observed);
    }

    private void verifyRetiringProof(PipelineIntentScope scope, PipelineRetirementRequest request,
            PipelineActuationOwnership.Control control) {
        var held = lifecycle.pending(scope, request.operationId()).orElseThrow(NativePipelineDeletion::fenced);
        if (!held.request().equals(request)) throw fenced();
        // Empty original history never has a CACHE receipt. The actual retirement still proves
        // the live node and absence of unexpected history in its own CACHE transaction.
        if (held.request().cache().isEmpty() || retirement.completed(held, node.get()).isEmpty()) {
            control.requireActive();
            requireRest(scope);
        }
    }

    private PipelineDeletionCoordinator.Isolated isolateForDeletion(ActiveDeletion activeDeletion,
            Runnable proof, PipelineRetirementRequest fixed) {
        if (!fixed.equals(activeDeletion.request())) throw fenced();
        proof.run();
        var ctx = activeDeletion.ctx();
        cancelCapturedRun(activeDeletion.runtime().captured(), ctx.scope(), proof);
        proof.run();
        var all = new LinkedHashSet<OperatorRunManifest>(operators.isolate(ctx.scope(), activeDeletion.ceiling(), proof));
        activeDeletion.runtime().manifest().ifPresent(all::add);
        releaseIsolatedOperators(all, ctx.scope(), ctx.alreadyRetired(), proof);
        Runnable local = () -> { active.run(); activeDeletion.control().requireHeld(); };
        Runnable retired = () -> verifyRuntimeRetired(activeDeletion, proof);
        return new PipelineDeletionCoordinator.Isolated(activeDeletion.isolated(), retired, local,
                receipt -> verifyIsolatedReceipt(activeDeletion, retired, local, receipt));
    }

    private void cancelCapturedRun(Optional<Engine.Run> captured, PipelineIntentScope scope, Runnable proof) {
        if (captured.isEmpty()) return;
        var run = captured.orElseThrow();
        run.cancel();
        proof.run();
        if (!run.awaitTerminal(Duration.ofSeconds(30))) {
            throw new TapstateException(EngineError.JOB_STILL_ENDING,
                    Map.of("pipeline", scope.pipelineId(), "seconds", 30), null);
        }
    }

    private void releaseIsolatedOperators(Set<OperatorRunManifest> manifests, PipelineIntentScope scope,
            boolean alreadyRetired, Runnable proof) {
        for (var fixedManifest : manifests) {
            proof.run();
            if (alreadyRetired) operators.releaseRetiredHot(fixedManifest);
            else operators.releaseHot(fixedManifest);
        }
        for (var fixedManifest : manifests) {
            var execution = (ExecutionFence) fixedManifest.executionIdentity();
            plans.forRun(execution, proof).forget(scope.pipelineId());
        }
    }

    private void verifyRuntimeRetired(ActiveDeletion activeDeletion, Runnable check) {
        var scope = activeDeletion.ctx().scope();
        var runtime = activeDeletion.runtime();
        check.run();
        if (runtime.captured().filter(Engine.Run::isCarryingAJob).isPresent()) throw fenced();
        var observed = engine.captureRun(scope.pipelineId());
        if (observed.isPresent()) requireExpectedTerminalRun(observed.orElseThrow(), runtime);
        operators.requireRetired(scope, activeDeletion.ceiling(), check);
        check.run();
    }

    private static void requireExpectedTerminalRun(Engine.Run observed, CapturedRuntime runtime) {
        var known = runtime.captured().or(runtime::predecessor);
        if (known.isEmpty() || observed.jobId() != known.orElseThrow().jobId()
                || !observed.operatorManifest().equals(known.orElseThrow().operatorManifest())
                || observed.isCarryingAJob()) {
            throw fenced();
        }
    }

    private void verifyIsolatedReceipt(ActiveDeletion activeDeletion, Runnable retired,
            Runnable local, PipelineRetirementReceipt receipt) {
        if (activeDeletion.isolated().isEmpty()) {
            retired.run();
            return;
        }
        if (!activeDeletion.request().equals(receipt.preparation().request())) throw fenced();
        verifyRuntimeRetired(activeDeletion, local);
        lifecycle.requirePending(receipt.preparation());
        cache.requireCurrentPipelineRetirement(receipt, node.get());
        local.run();
    }

    private void executeDeletion(ActiveDeletion activeDeletion, PipelineDeletionCoordinator coordinator,
            PipelineIntentSnapshot successor,
            java.util.concurrent.atomic.AtomicReference<PipelineIntentSnapshot> admittedIntent) {
        var ctx = activeDeletion.ctx();
        var manifest = activeDeletion.runtime().manifest();
        try {
            if (ctx.pending().isPresent()) {
                if (coordinator.resume(ctx.scope(), activeDeletion.request().operationId(), manifest).isEmpty()) throw fenced();
            } else if (ctx.firstClear()) {
                coordinator.deleteAfterFirstClear(activeDeletion.request(), manifest, successor, ctx.handoff().intent());
            } else {
                Supplier<PipelineIntentSnapshot> expectedIntent = successor != null ? () -> successor : admittedIntent::get;
                coordinator.delete(activeDeletion.request(), manifest, expectedIntent);
            }
        } catch (TapstateException failed) {
            var current = configuration.artifacts().get(ctx.original().id());
            if (current.isPresent() && !CanonicalHash.of(current.orElseThrow()).equals(ctx.expectedHash())) {
                throw conflict(ctx.original().id());
            }
            throw failed;
        }
    }

    private PipelineStateMapping mapping(String pipeline) { active.run(); return configuration.pipelineStates().read(pipeline).orElseThrow(NativePipelineDeletion::fenced); }
    private PipelineIntentScope scope(PipelineStateMapping mapping) {
        return new PipelineIntentScope(business.clusterId(),business.bindingVersion(),business.cacheIncarnation(),mapping.pipelineId(),mapping.stateGeneration());
    }
    private CheckpointDoc state(PipelineIntentScope scope) { return cache.pipelineStates(scope).read(scope.pipelineId()).orElseThrow(NativePipelineDeletion::fenced); }
    private Optional<PipelineIntentSnapshot> requireRest(PipelineIntentScope scope) {
        var preparation = configuration.preparations().read(scope.pipelineId()).orElseThrow(NativePipelineDeletion::fenced);
        CheckpointDoc checkpoint = preparation.phase() == PipelinePreparation.Phase.UNASSIGNED ? null : state(scope);
        var intent = configuration.intents().load(scope.pipelineId()).filter(value -> !value.deleted());
        if (intent.isPresent() && !intent.orElseThrow().scope().equals(scope)) throw fenced();
        DesiredState desired = intent.map(PipelineIntentSnapshot::desired).orElse(null);
        if (!LivePipelines.isAtRest(checkpoint, desired)) {
            PipelineState actual = checkpoint == null ? PipelineState.NEW : StateJson.parse(checkpoint.stateJson());
            PipelineState target = desired == null ? PipelineState.NEW : desired.targetStateAt(checkpoint);
            throw new TapstateException(ArtifactError.PIPELINE_NOT_STOPPED,
                    Map.of("id", scope.pipelineId(), "actual", actual.name(), "desired", target.name()), null);
        }
        return intent;
    }
    private void requireHash(String pipeline, String expected) {
        var current=configuration.artifacts().get(pipeline).orElseThrow(() -> new TapstateException(ArtifactError.NOT_FOUND,Map.of("id",pipeline),null));
        if (!CanonicalHash.of(current).equals(expected)) throw conflict(pipeline);
    }
    private static TapstateException conflict(String pipeline) { return new TapstateException(ArtifactError.VERSION_CONFLICT,Map.of("id",pipeline),null); }
    private static TapstateException fenced() { return ThreeLayerStorePort.refused(); }
}
