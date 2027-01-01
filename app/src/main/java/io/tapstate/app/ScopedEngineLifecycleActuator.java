package io.tapstate.app;

import io.tapstate.core.lifecycle.DeliveryReading;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.PipelineRunStage;
import io.tapstate.core.lifecycle.PipelineRunProgress;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.engine.OperatorMapCapacity;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.ClusterMembershipStore.NativeMember;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import java.util.List;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.time.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.Phase;

/** One fixed convergence command and its captured concrete job, never a later same-name execution. */
final class ScopedEngineLifecycleActuator implements LifecycleActuator {
    @FunctionalInterface interface Operators {
        void prepare(OperatorRunManifest original, Collection<OperatorMapCapacity> capacities,
                Collection<String> members, Runnable requireActive);
    }
    @FunctionalInterface interface OriginalCaptureStop {
        void close(io.tapstate.spi.store.PipelineIntentScope scope, ExecutionFence original,
                WorkloadClaimFence command, Runnable requireActive);
    }
    record Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
            BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
            BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans,
            java.util.function.Predicate<ExecutionFence> capturePreparationLease, PipelineConnectorExecutions connectorExecutions,
            io.tapstate.spi.store.ClusterCapacityStore capacity, DurableClusterRebuildAdmission recovery,
            java.util.function.Predicate<List<NativeMember>> sameCohort, OriginalCaptureStop originalCaptureStop) {
        Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
                BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
                BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans,
                java.util.function.Predicate<ExecutionFence> capturePreparationLease,
                PipelineConnectorExecutions connectorExecutions, io.tapstate.spi.store.ClusterCapacityStore capacity,
                DurableClusterRebuildAdmission recovery) {
            this(operators, releaseHot, rebuild, plans, capturePreparationLease, connectorExecutions, capacity, recovery,
                    ignored -> false, null);
        }
        Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
                BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
                BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans,
                java.util.function.Predicate<ExecutionFence> capturePreparationLease,
                PipelineConnectorExecutions connectorExecutions, io.tapstate.spi.store.ClusterCapacityStore capacity) {
            this(operators, releaseHot, rebuild, plans, capturePreparationLease, connectorExecutions, capacity, null);
        }
        Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
                BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
                BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans,
                java.util.function.Predicate<ExecutionFence> capturePreparationLease,
                PipelineConnectorExecutions connectorExecutions, io.tapstate.spi.store.ClusterCapacityStore capacity,
                DurableClusterRebuildAdmission recovery, java.util.function.Predicate<List<NativeMember>> sameCohort) {
            this(operators, releaseHot, rebuild, plans, capturePreparationLease, connectorExecutions, capacity, recovery,
                    sameCohort, null);
        }
        Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
                BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
                BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans,
                java.util.function.Predicate<ExecutionFence> capturePreparationLease, PipelineConnectorExecutions connectorExecutions) {
            this(operators, releaseHot, rebuild, plans, capturePreparationLease, connectorExecutions, null);
        }
        Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
                BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
                BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans) {
            this(operators, releaseHot, rebuild, plans, ignored -> false, null);
        }
        Ports(Operators operators, Consumer<OperatorRunManifest> releaseHot,
                BiConsumer<PipelineConvergencePass,Optional<OperatorRunManifest>> rebuild,
                BiFunction<ExecutionFence,WorkloadClaimFence,ExecutionPlanRecorder> plans,
                java.util.function.Predicate<ExecutionFence> capturePreparationLease) {
            this(operators, releaseHot, rebuild, plans, capturePreparationLease, null);
        }
        Ports {
            Objects.requireNonNull(operators,"operators"); Objects.requireNonNull(releaseHot,"releaseHot");
            Objects.requireNonNull(rebuild,"rebuild"); Objects.requireNonNull(plans,"plans");
            Objects.requireNonNull(capturePreparationLease,"capturePreparationLease");
            Objects.requireNonNull(sameCohort, "sameCohort");
        }
    }
    /** Tracks unresolved submissions and positively unsubmitted starts in this assembly; timeouts prove no absence. */
    static final class Submissions {
        private record UnsubmittedStart(PipelineIntentSnapshot intent, WorkloadClaimFence execution) {
            boolean matches(UnsubmittedStart next) {
                var before = intent.runAttempt();
                var after = next.intent.runAttempt();
                boolean sameAttempt = before == null ? after == null : after != null
                        && before.operationId().equals(after.operationId()) && before.attemptId().equals(after.attemptId());
                var admission = intent.startAdmission();
                var nextAdmission = next.intent.startAdmission();
                boolean sameAdmission = Objects.equals(admission, nextAdmission)
                        || admission != null && nextAdmission != null
                        && admission.phase() == io.tapstate.spi.store.StartAdmission.Phase.WAITING
                        && nextAdmission.phase() == io.tapstate.spi.store.StartAdmission.Phase.EFFECTS_POSSIBLE;
                return intent.equals(next.intent) && execution.equals(next.execution) && sameAttempt && sameAdmission;
            }
        }
        private final java.util.concurrent.ConcurrentMap<String,OperatorRunManifest> pending = new java.util.concurrent.ConcurrentHashMap<>();
        private final java.util.concurrent.ConcurrentMap<String,WorkloadClaimFence> running = new java.util.concurrent.ConcurrentHashMap<>();
        private final java.util.concurrent.ConcurrentMap<String,UnsubmittedStart> unsubmitted = new java.util.concurrent.ConcurrentHashMap<>();
        private record DeferredPipeline(io.tapstate.spi.store.CacheBusinessScope business, String pipeline) {
            static DeferredPipeline of(io.tapstate.spi.store.PipelineIntentScope scope) {
                return new DeferredPipeline(new io.tapstate.spi.store.CacheBusinessScope(scope.clusterId(),
                        scope.bindingVersion(), scope.cacheIncarnation()), scope.pipelineId());
            }
        }
        private final java.util.concurrent.ConcurrentMap<DeferredPipeline,Set<ExecutionFence>> deferredCaptures = new java.util.concurrent.ConcurrentHashMap<>();
        void deferStart(PipelineIntentSnapshot intent, WorkloadClaimFence execution) {
            unsubmitted.put(intent.scope().pipelineId(), new UnsubmittedStart(intent, execution));
            deferredCaptures.compute(DeferredPipeline.of(intent.scope()), (key, saved) -> {
                var next = new java.util.HashSet<>(saved == null ? Set.<ExecutionFence>of() : saved);
                next.add(new ExecutionFence(intent.scope(), execution));
                return Set.copyOf(next);
            });
        }
        boolean canRetryStart(PipelineIntentSnapshot intent, WorkloadClaimFence execution) {
            var expected = new UnsubmittedStart(intent, execution);
            return unsubmitted.computeIfPresent(intent.scope().pipelineId(),
                    (pipeline, saved) -> saved.matches(expected) ? expected : null) != null;
        }
        Set<ExecutionFence> deferredCaptures(io.tapstate.spi.store.PipelineIntentScope scope) {
            return deferredCaptures.getOrDefault(DeferredPipeline.of(scope), Set.of());
        }
        void retired(ExecutionFence execution) {
            deferredCaptures.computeIfPresent(DeferredPipeline.of(execution.scope()), (key, saved) -> {
                var next = new java.util.HashSet<>(saved);
                next.remove(execution);
                return next.isEmpty() ? null : Set.copyOf(next);
            });
        }
        void forgetUnsubmitted(String pipeline) { unsubmitted.remove(pipeline); }
        void proveRunning(String pipeline, WorkloadClaimFence execution, Runnable persist) {
            if (execution.equals(running.get(pipeline))) return;
            persist.run();
            running.put(pipeline, execution);
        }
        void forgetRunning(String pipeline, WorkloadClaimFence execution) { running.remove(pipeline, execution); }
        void attempting(OperatorRunManifest original) {
            if (pending.putIfAbsent(original.pipelineId(),original) != null) throw fenced();
            forgetUnsubmitted(original.pipelineId());
        }
        boolean hasPending(String pipeline) { return pending.containsKey(pipeline); }
        void returned(OperatorRunManifest original) { pending.remove(original.pipelineId(),original); }
        void observed(String pipeline,OperatorRunManifest actual) {
            var original = pending.get(pipeline);
            if (original == null) return;
            if (!original.equals(actual)) throw fenced();
            pending.remove(pipeline,original);
        }
    }
    private static final Duration STOP_BUDGET = Duration.ofSeconds(30);
    private final PipelineConvergencePass pass;
    private final Engine engine;
    private final DagSource dags;
    private final PipelineCaptureCoordinator captures;
    private final PipelineActuationOwnership ownership;
    private final String defaultDatabase;
    private final ConnectorReadiness connectors;
    private final Clock clock;
    private final Ports ports;
    private final Submissions submissions;
    private final PipelineRunProgressEvents progress;
    private boolean invalidated;
    private WorkloadClaimFence command;
    private Engine.Run run;
    private Optional<DeliveryReading> stoppedDelivery = Optional.empty();
    private OperatorRunManifest manifest;
    private ExecutionFence original;
    private PipelineCaptureCoordinator capture;
    private PipelineConvergencePass.RetainedSwitch openingNest;
    private boolean checkingStart;
    private boolean recoveringSource;
    private long progressStartRevision;
    private Boolean coldResume;
    private boolean stoppedForStampedStart;
    private PendingPipelineResume activeResume;
    private Engine.OrdinaryResume ordinaryResume;
    private boolean reservedStop;

    ScopedEngineLifecycleActuator(PipelineConvergencePass pass,Engine engine,DagSource dags,
            PipelineCaptureCoordinator captures,PipelineActuationOwnership ownership,String defaultDatabase,
            ConnectorReadiness connectors,Clock clock,Ports ports,Submissions submissions) {
        this(pass, engine, dags, captures, ownership, defaultDatabase, connectors, clock, ports, submissions,
                PipelineRunProgressEvents.NONE);
    }

    ScopedEngineLifecycleActuator(PipelineConvergencePass pass,Engine engine,DagSource dags,
            PipelineCaptureCoordinator captures,PipelineActuationOwnership ownership,String defaultDatabase,
            ConnectorReadiness connectors,Clock clock,Ports ports,Submissions submissions,
            PipelineRunProgressEvents progress) {
        this.pass = Objects.requireNonNull(pass,"pass"); this.engine = Objects.requireNonNull(engine,"engine");
        this.dags = Objects.requireNonNull(dags,"dags"); this.captures = Objects.requireNonNull(captures,"captures");
        this.ownership = Objects.requireNonNull(ownership,"ownership"); this.defaultDatabase = Objects.requireNonNull(defaultDatabase,"defaultDatabase");
        this.connectors = Objects.requireNonNull(connectors,"connectors"); this.clock = Objects.requireNonNull(clock,"clock");
        this.ports = Objects.requireNonNull(ports,"ports"); this.submissions = Objects.requireNonNull(submissions,"submissions");
        this.progress = Objects.requireNonNull(progress, "progress");
        this.command = pass.claim(); requireRead(id());
        run = engine.captureRun(id()).orElse(null); requireLocal();
        if (run != null) {
            manifest = run.operatorManifest();
            if (!(manifest.executionIdentity() instanceof ExecutionFence fixed)) throw fenced();
            requireEarlier(fixed); original = fixed;
        } else if (command.executionGeneration() > 0) original = new ExecutionFence(pass.scope(),command);
        submissions.observed(id(),manifest);
        if (run != null && !isCurrentRun() && original.scope().equals(pass.scope())
                && command.executionGeneration() > 0 && captures instanceof ScopedPipelineCaptureCoordinator scoped) {
            require();
            var attempted = new ExecutionFence(pass.scope(), command);
            if (scoped.directRetry(attempted).isPresent() && run.status().isTerminal()) {
                // A failed replacement can leave its cancelled predecessor discoverable by name.
                // Its pending retry and partial capture belong to the attempted execution.
                run = null;
                manifest = null;
                original = attempted;
            }
        }
        if (original != null && !engine.isLost()) capture = boundCapture(original);
        requireLocal();
    }

    private String id() { return pass.scope().pipelineId(); }
    private void requireId(String pipeline) { if (!id().equals(pipeline)) throw fenced(); require(); }
    private void requireLocal() {
        if (invalidated) throw fenced();
        pass.requirePipeline(id());
        if (!command.equals(pass.claim())) throw fenced();
    }
    private void require() {
        requireLocal();
        boolean proved = checkingStart ? ownership.proveStartClaim(pass.scope(), command)
                : ownership.proveClaim(pass.scope(), command);
        if (!proved) throw fenced();
        requireLocal();
    }
    /** Inspecting the existing Jet handle does not grant a new engine action or a storage write. */
    private void requireRead(String pipeline) {
        if (!id().equals(pipeline)) throw fenced();
        if (!ownership.processOwnsClaims()) {
            require();
            return;
        }
        requireLocal();
        if (!ownership.proveStartClaim(pass.scope(), command)) throw fenced();
        requireLocal();
    }
    /** Preparation may use this process's confirmed lease; later reads and durable writes retain their fences. */
    private void requireCapturePreparation() {
        requireLocal();
        if (original != null && isCurrentRun() && ports.capturePreparationLease().test(original)) {
            requireLocal();
            return;
        }
        require();
    }
    private void requireEarlier(ExecutionFence fixed) {
        var scope = fixed.scope(); var current = pass.scope();
        if (scope == null || !scope.clusterId().equals(current.clusterId()) || scope.bindingVersion() != current.bindingVersion()
                || !scope.cacheIncarnation().equals(current.cacheIncarnation()) || !scope.pipelineId().equals(current.pipelineId())
                || scope.stateGeneration() > current.stateGeneration() || fixed.topologyRevision() > command.topologyRevision()
                || fixed.claimGeneration() > command.claimGeneration()
                || (fixed.claimGeneration() == command.claimGeneration() && (fixed.executionGeneration() > command.executionGeneration()
                        || !fixed.ownerNodeId().equals(command.owner().nodeId()) || !fixed.ownerBootId().equals(command.owner().bootId())))) throw fenced();
    }
    private boolean isCurrentRun() {
        return original != null && command.executionGeneration() > 0
                && original.equals(new ExecutionFence(pass.scope(),command));
    }
    private PipelineCaptureCoordinator boundCapture(ExecutionFence fixed) {
        requireLocal();
        var bound = Objects.requireNonNull(captures.forRun(pass.scope(),command,fixed),"fixed capture view");
        requireLocal();
        return bound;
    }

    private io.tapstate.core.common.FailureFact openingFailure;

    @Override public synchronized io.tapstate.core.common.FailureFact actuationFailureFact(String pipeline, Throwable failure) {
        // Reading a captured fact does not authorize another actuation after an uncertain submission.
        if (!id().equals(pipeline)) throw fenced();
        var fact = openingFailure;
        openingFailure = null;
        return fact != null && fact.cause() == failure ? fact : new io.tapstate.core.common.FailureFact(failure);
    }

    @Override public synchronized boolean startRecovery(String pipeline) {
        start(pipeline);
        return run != null && isCurrentRun();
    }

    @Override public void start(String pipeline) {
        startLeaseRecovery(pipeline, () -> {});
    }

    @SuppressWarnings("java:S1181") // A failed attempt must discard its local continuation proof before propagating the original failure.
    @Override public synchronized void startLeaseRecovery(String pipeline, Runnable reserveAttempt) {
        if (!id().equals(pipeline)) throw fenced();
        openingFailure = null;
        checkingStart = true;
        try {
            PipelineDiagnostics.measure(pipeline, Phase.PIPELINE_START, () -> { startOwned(pipeline, reserveAttempt); return null; });
        } catch (RuntimeException | Error failure) {
            submissions.forgetUnsubmitted(id());
            throw failure;
        } finally {
            checkingStart = false;
        }
    }

    @SuppressWarnings("java:S1181") // Preserve startup cleanup and uncertain submission tracking before rethrowing the original error.
    private void startOwned(String pipeline, Runnable reserveAttempt) {
        requireId(pipeline); engine.refuseIfLost(id());
        var recovery = ports.recovery();
        var item = pass.recovery();
        if (recovery != null) {
            var aligned = ownership.alignStartClaim(pass.scope(), command).orElseThrow(ScopedEngineLifecycleActuator::fenced);
            pass.rebasedForStart(aligned);
            command = aligned;
        }
        if (recovery != null && item == null && (!recovery.permitsOrdinaryStart(pass) || !qualifiedStampedStart())) return;
        boolean continuingAllocation = activeResume != null && activeResume.successor() != 0;
        progressStartRevision = progress.startRevision(pass.intent());
        StartupPrerequisites startup;
        DagSource.PlannedStart capacityPlan;
        try {
            startup = checkStartupPrerequisites(item == null);
            capacityPlan = ports.capacity() == null ? null : startup.prepared().plan();
            if (item == null && capacityPlan != null && capacityPlan.capacityDemand().isEmpty()) {
                ports.capacity().recordUnknownDemand(pass.scope(), command);
                throw capacityRefused("unknown-demand");
            }
        } catch (RingNotOpenYet waiting) {
            waitForCapture();
            return;
        } catch (TapstateException refused) {
            throw refusedBeforeRun(refused);
        }
        var prepared = startup.prepared();
        var originalBeforeStart = original;
        long reservedExecution = 0;
        if (item != null) {
            if (item.state() != io.tapstate.spi.store.ClusterRecoveryStore.State.PERMITTED) {
                stopPreviousStart();
                if (original != null) releaseCapacity();
            }
            pass.requireCurrentIntent();
            if (!recovery.queue().ready(pass.intent(), command, capacityPlan.members(), capacityPlan.capacityDemand())) return;
            pass.requireCurrentIntent();
        } else if (!continuingAllocation && !stoppedForStampedStart) {
            stopPreviousStart();
        }
        if (continuingAllocation && !ports.capacity().prepareResumeSuccessor(pass.scope(), command, activeResume,
                Objects.requireNonNull(capacityPlan, "resume capacity plan").members())) return;
        if (capacityPlan != null && item == null && !continuingAllocation) {
            reservedExecution = Math.incrementExact(command.executionGeneration());
            var demand = capacityPlan.capacityDemand().orElseThrow();
            var refusal = recovery == null
                    ? ports.capacity().reserve(pass.scope(), command, reservedExecution, capacityPlan.members(), demand)
                    : ports.capacity().reserve(pass.intent(), command, reservedExecution, capacityPlan.members(), demand);
            if (refusal.isPresent()) {
                if (Set.of("native-view-unproven", "resume-authorization-pending")
                        .contains(refusal.orElseThrow().dimension())) return;
                throw refusedBeforeRun(capacityRefused(refusal.orElseThrow().dimension()));
            }
        }
        PipelineActuationOwnership.Execution execution;
        try {
            if (continuingAllocation) {
                execution = new PipelineActuationOwnership.Execution(
                        true, new ExecutionFence(pass.scope(), command), command.topologyRevision(), command);
                bindExecution(prepared, originalBeforeStart, execution, command);
            } else {
                execution = advanceStartClaim(prepared, originalBeforeStart);
                if (activeResume != null) activeResume = activeResume.withSuccessor(command.executionGeneration());
            }
        } catch (RuntimeException | Error failure) {
            if (reservedExecution != 0 && command.executionGeneration() < reservedExecution) {
                try { ports.capacity().release(pass.scope(), command, reservedExecution); }
                catch (RuntimeException cleanup) { if (cleanup != failure) failure.addSuppressed(cleanup); }
            }
            throw failure;
        }
        boolean submissionAttempted = false;
        try {
            if (item != null) {
                recovery.awaitingStartup(pass);
                pass.requireCurrentIntent();
                var shared = checkPreparedConnectors(prepared);
                startup = new StartupPrerequisites(prepared, shared, startup.planReady(), clock.instant());
            }
            bindStartProgress(pipeline, startup);
            if (!prepareConnectorBindings(prepared)) {
                if (item != null) throw recoveryPrerequisiteLost();
                if (activeResume == null) releaseCapacity();
                rememberUnsubmittedStart();
                return;
            }
            prepareOperatorDatabases(prepared);
            var planned = capacityPlan == null ? prepared.plan() : capacityPlan;
            planned.publishModels(); requireLocal();
            var members = planned.members();
            if (!openCapture(prepared, members)) {
                if (item != null) throw recoveryPrerequisiteLost();
                if (activeResume == null) releaseCapacity();
                rememberUnsubmittedStart();
                return;
            }
            var built = buildAndRecordPlan(prepared, planned, members, execution, startup.shared());
            if (item != null) recovery.queue().expectSources(pass.intent(), command, capture.recoveryStreams(pipeline));
            if (item != null) pass.requireCurrentIntent();
            checkingStart = false;
            try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_JET_SUBMIT)) {
                require();
                if (activeResume != null) {
                    pass.requireCurrentIntent();
                    if (!ports.capacity().issueResumeSubmission(pass.scope(), command, activeResume)) return;
                }
                reserveAttempt.run();
                submissions.attempting(manifest); submissionAttempted = true;
                var definition = built.planned().metricsDefinition();
                boolean finiteSnapshot = prepared.artifactSnapshot()
                        .flatMap(snapshot -> snapshot.get(id()))
                        .filter(io.tapstate.core.model.PipelineResource.class::isInstance)
                        .map(io.tapstate.core.model.PipelineResource.class::cast)
                        .map(snapshotPipeline -> snapshotPipeline.settings() != null
                                && snapshotPipeline.settings().readMode() == io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY)
                        .orElse(false);
                String monitorDefinition = prepared.artifactSnapshot()
                        .map(snapshot -> ValidationMonitor.definition(id(), snapshot)).orElse(null);
                run = during(PipelineRunStage.ENGINE_JOB_SUBMITTING, () -> definition == null && monitorDefinition == null
                        ? engine.submitRun(id(), built.dag(), prepared.capacity().mapDatabases(),
                                prepared.capacity().settings(), manifest)
                        : engine.submitRun(id(), built.dag(), prepared.capacity().mapDatabases(),
                                prepared.capacity().settings(), manifest, definition, finiteSnapshot, monitorDefinition));
                submissions.returned(manifest); require();
                signal(PipelineRunStage.WAITING_FOR_ENGINE, PipelineRunProgressEvents.Edge.ENTERED);
                PipelineDiagnostics.job(run.jobId());
                PipelineDiagnostics.event("jet_submission_returned");
            }
        } catch (RuntimeException | Error failed) {
            handleStartFailure(pipeline, failed, submissionAttempted);
            if (item != null && !submissionAttempted && failed instanceof TapstateException coded
                    && coded.code() != IoError.STORE_UNAVAILABLE && coded.code() != IoError.WORKLOAD_CLAIM_FENCED) {
                // A superseded start must not publish a failure on the former intent's recovery item.
                pass.requireCurrentIntent();
                recovery.queue().result(pass.intent(), command, false, coded.code().code(), recovery.backoff());
            }
            throw failed;
        }
        if (ports.capacity() != null && recovery != null) {
            try {
                ports.capacity().recordSubmitted(pass.intent(), command, run.jobId());
            } catch (TapstateException unavailable) {
                // This Job already exists and may be serving. Re-observation can repair an unknown receipt.
                if (unavailable.code() != IoError.STORE_UNAVAILABLE) throw unavailable;
            }
        }
    }

    private boolean qualifiedStampedStart() {
        boolean unsubmitted = submissions.canRetryStart(pass.intent(), command);
        retireDeferredCapture();
        if (unsubmitted) {
            stoppedForStampedStart = true;
            return true;
        }
        if (ports.capacity() == null || command.executionGeneration() == 0 || stoppedForStampedStart) return true;
        var intent = pass.intent().desired();
        if (intent.rebuiltAtStateEpoch() == null || !intent.reassemble() || intent.purgeState()) return true;
        if (pass.state().read(id()).filter(checkpoint -> DurableClusterRebuildAdmission.acceptedStampedStart(pass, checkpoint))
                .isEmpty()) return true;
        var previous = ports.capacity().submitted(pass.scope(), command)
                .orElseThrow(() -> capacityRefused("submitted-execution-unproven"));
        return !previous.intent().equals(intent) && previous.authorizationRetired();
    }

    private Set<ExecutionFence> deferredCapturesForPass() {
        return submissions.deferredCaptures(pass.scope()).stream()
                .filter(fence -> fence.scope().stateGeneration() <= pass.scope().stateGeneration())
                .filter(fence -> fence.claimGeneration() <= command.claimGeneration())
                .filter(fence -> !fence.scope().equals(pass.scope())
                        || fence.executionGeneration() <= command.executionGeneration())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private void retireDeferredCapture() { retireDeferredCapture(deferredCapturesForPass()); }

    private void retireDeferredCapture(Set<ExecutionFence> deferredCaptures) {
        for (var deferred : deferredCaptures) {
            boundCapture(deferred).stopCaptureIfPresent(id(), false);
            submissions.retired(deferred);
        }
    }

    private void rememberUnsubmittedStart() {
        var intent = pass.intent().desired();
        if (intent.rebuiltAtStateEpoch() != null && intent.reassemble() && !intent.purgeState()
                && ports.recovery() != null && pass.recovery() == null && activeResume == null) {
            submissions.deferStart(pass.intent(), command);
            stoppedForStampedStart = false;
        }
    }

    @Override public synchronized boolean continueStampedStart(io.tapstate.core.lifecycle.CheckpointDoc accepted) {
        if (ports.capacity() == null || ports.recovery() == null || run == null || !isCurrentRun()
                || !DurableClusterRebuildAdmission.acceptedStampedStart(pass, accepted)) return false;
        var previous = ports.capacity().submitted(pass.scope(), command)
                .filter(receipt -> receipt.jobId() == run.jobId()
                        && original.equals(new ExecutionFence(pass.scope(), receipt.execution())))
                .orElseThrow(() -> capacityRefused("submitted-execution-unproven"));
        if (previous.intent().equals(pass.intent().desired()) || !ports.recovery().permitsOrdinaryStart(pass)) return false;
        stop(id(), false);
        start(id());
        return true;
    }

    private TapstateException refusedBeforeRun(TapstateException refusal) {
        ownership.startRefusedBeforeItsRun(pass.scope(), command);
        if (ports.connectorExecutions() != null) {
            try {
                ports.connectorExecutions().refusedBeforeRun(pass.intent(), command, this::require);
            } catch (RuntimeException cleanup) {
                if (cleanup != refusal) refusal.addSuppressed(cleanup);
            }
        }
        return refusal;
    }

    private TapstateException capacityRefused(String dimension) {
        return new TapstateException(io.tapstate.core.lifecycle.LifecycleError.START_BLOCKED,
                Map.of("pipeline", id(), "count", 1, "check", "cluster-capacity", "subject", dimension), null);
    }

    private record StartupPrerequisites(DagSource.StartPreparation prepared, Set<String> shared,
            java.time.Instant planReady, java.time.Instant connectorsReady) {}

    private TapstateException recoveryPrerequisiteLost() {
        return new TapstateException(io.tapstate.core.lifecycle.LifecycleError.START_BLOCKED,
                Map.of("pipeline", id(), "count", 1, "check", "recovery", "subject", "capture-preparation"), null);
    }

    private StartupPrerequisites checkStartupPrerequisites(boolean checkReadiness) {
        DagSource.StartPreparation prepared;
        Set<String> shared;
        java.time.Instant planReady;
        java.time.Instant connectorsReady;
        try (var readiness = new PipelineStartWork<Set<String>>()) {
            try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_DAG_PREPARE)) {
                prepared = during(PipelineRunStage.EXECUTION_PLAN_PREPARING, () -> dags.prepareStart(pass, defaultDatabase, (ids, hashes) -> {
                    if (checkReadiness && !ids.isEmpty()
                            && (!hashes.isEmpty() || original == null || ports.connectorExecutions() == null)) {
                        var connectorClaim = command;
                        readiness.tryStart(PipelineDiagnostics.branch(Phase.PIPELINE_CONNECTORS,
                                () -> during(PipelineRunStage.CONNECTORS_CHECKING, connectorClaim,
                                        () -> checkConnectors(ids, hashes))));
                    }
                }));
                requireLocal();
                if (prepared.operatorPlan().isEmpty() || prepared.artifactSnapshot().isEmpty() || prepared.sourceModels().isEmpty()) throw fenced();
                planReady = progress == PipelineRunProgressEvents.NONE ? null : clock.instant();
                signal(PipelineRunStage.EXECUTION_PLAN_PREPARED, PipelineRunProgressEvents.Edge.REACHED);
            }
            if (!checkReadiness) return new StartupPrerequisites(prepared, Set.of(), planReady, null);
            shared = readiness.awaitOrRun(() -> checkPreparedConnectors(prepared));
            requireLocal();
            connectorsReady = progress == PipelineRunProgressEvents.NONE ? null : clock.instant();
            signal(PipelineRunStage.CONNECTORS_READY, PipelineRunProgressEvents.Edge.REACHED);
        } catch (PipelineConnectorExecutions.OriginPending pending) {
            var executions = ports.connectorExecutions();
            if (executions == null || recoveringSource || (run != null && run.isCarryingAJob()))
                throw PipelineConnectorExecutions.noteScopeUnavailable();
            require();
            throw executions.waitForPlanningOrigin(pass.intent(), pending, this::requireLocal);
        }
        return new StartupPrerequisites(prepared, shared, planReady, connectorsReady);
    }

    private Set<String> checkPreparedConnectors(DagSource.StartPreparation prepared) {
        return PipelineDiagnostics.measure(id(), Phase.PIPELINE_CONNECTORS,
                () -> during(PipelineRunStage.CONNECTORS_CHECKING, () -> {
                    var hashes = prepared.connectorHashes();
                    if (hashes.isEmpty() && original != null && ports.connectorExecutions() != null)
                        hashes = ports.connectorExecutions().retainedSinkHashes(pass.intent(), prepared.connectorNodes(), this::require);
                    return checkConnectors(Set.copyOf(prepared.sinkConnectors().values()), hashes);
                }));
    }

    private void stopPreviousStart() {
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_STOP_PREVIOUS)) {
            if (run != null || capture != null || manifest != null || original != null || pass.displacedExecution() > 0) {
                during(PipelineRunStage.WAITING_FOR_PREVIOUS_RUN, () -> { stopOriginal(); return null; });
            }
        }
    }

    private PipelineActuationOwnership.Execution advanceStartClaim(DagSource.StartPreparation prepared,
            ExecutionFence originalBeforeStart) {
        PipelineActuationOwnership.Execution execution;
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_EXECUTION_CLAIM)) {
            var prior = command;
            boolean resumeExecution = shouldResumeExecution();
            execution = during(PipelineRunStage.RUN_RESOURCES_PREPARING, () -> resumeExecution
                    ? ownership.beginExecution(pass.scope(), command, pass.intent().intentRevision())
                    : ownership.beginExecution(pass.scope(), command));
            if (!execution.allowed()) throw fenced();
            pass.advancedSubmission(execution); command = execution.claimFence(); requireLocal();
            bindExecution(prepared, originalBeforeStart, execution, prior);
        }
        return execution;
    }

    private void bindExecution(DagSource.StartPreparation prepared, ExecutionFence originalBeforeStart,
            PipelineActuationOwnership.Execution execution, WorkloadClaimFence prior) {
        original = execution.fence(); manifest = prepared.operatorPlan().orElseThrow().bind(original);
        if (captures instanceof ScopedPipelineCaptureCoordinator scoped) {
            if (recoveringSource) scoped.carryDirectRetries(originalBeforeStart, original);
            else scoped.clearDirectRetries(pass.scope());
        }
        run = null;
        var change = pass.takeRetainedSwitch(prior);
        if (change == null) capture = boundCapture(original);
        else if (change.prepareNest() != null) {
            openingNest = change;
            capture = null;
        }
        else if (captures instanceof ScopedPipelineCaptureCoordinator scoped) {
            capture = scoped.forRetainedRun(original, change.change(), change.stopped(),
                    change.requireCurrent(), change.verifyTargets(), Duration.ofSeconds(30));
        } else throw fenced();
        PipelineDiagnostics.execution(original);
    }

    private boolean shouldResumeExecution() {
        var metrics = pass.metricState();
        var binding = metrics == null ? null : metrics.latestBinding();
        boolean retryingResume = binding != null && binding.revision() == pass.intent().intentRevision()
                && binding.fence().equals(command) && (run == null || !isCurrentRun()
                        || run.jobId() == binding.baseline().jobId());
        return Boolean.TRUE.equals(coldResume) || retryingResume || (metrics != null && metrics.unavailable());
    }

    private void bindStartProgress(String pipeline, StartupPrerequisites startup) {
        var prepared = startup.prepared();
        if (progress != PipelineRunProgressEvents.NONE) {
            var definition = prepared.artifactSnapshot().orElseThrow().get(pipeline)
                    .filter(io.tapstate.core.model.PipelineResource.class::isInstance)
                    .map(io.tapstate.core.model.PipelineResource.class::cast).orElse(null);
            var settings = definition == null ? null : definition.settings();
            var mode = definition == null ? null : settings == null || settings.readMode() == null
                    ? PipelineRunProgress.Mode.SNAPSHOT_AND_CDC : PipelineRunProgress.Mode.valueOf(settings.readMode().name());
            progress.bind(pass.intent(), command, progressStartRevision, mode, startup.planReady(), startup.connectorsReady());
        }
    }

    private Map<String, io.tapstate.spi.store.ConnectorRunBindings.Binding> retryBindings = Map.of();

    private boolean prepareConnectorBindings(DagSource.StartPreparation prepared) {
        if (ports.connectorExecutions() == null) return true;
        try {
            retryBindings = ports.connectorExecutions().prepare(pass.intent(), prepared.connectorNodes(), command, this::require);
            return true;
        } catch (RingNotOpenYet waiting) {
            manifest = null;
            waitForCapture();
            return false;
        }
    }

    private void prepareOperatorDatabases(DagSource.StartPreparation prepared) {
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_OPERATOR_DATABASES)) {
            var databases = prepared.operatorPlan().orElseThrow().nestDatabases().values();
            if (!databases.isEmpty()) pass.prepareOperatorDatabases(command, databases, this::require);
        }
    }

    private void prepareOperatorMaps(DagSource.StartPreparation prepared, List<String> members) {
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_OPERATOR_MAPS)) {
            during(PipelineRunStage.RUN_RESOURCES_PREPARING, () -> {
                ports.operators().prepare(manifest, prepared.operatorPlan().orElseThrow().capacities(), members, this::require);
                return null;
            });
        }
    }

    private boolean openCapture(DagSource.StartPreparation prepared, List<String> members) {
        if (openingNest == null) return openCapture(prepared, members, false);
        var change = openingNest;
        openingNest = null;
        if (!(captures instanceof ScopedPipelineCaptureCoordinator scoped)) throw fenced();
        // The prior execution is fenced. Acquire the new map leases only after the root image,
        // target receipts and capture windows have committed together.
        try (var image = change.prepareNest().get()) {
            capture = scoped.forRetainedRun(original, change.change().withNest(image.replacement()), change.stopped(),
                    change.requireCurrent(), change.verifyTargets(), Duration.ofSeconds(30));
            return openCapture(prepared, members, true);
        }
    }

    private boolean openCapture(DagSource.StartPreparation prepared, List<String> members, boolean deferMaps) {
        capture.retryBindings(retryBindings);
        Runnable openCapture;
        try (var captureInputs = new PipelineStartWork<Runnable>()) {
            var captureClaim = command;
            java.util.function.Supplier<Runnable> prepareCapture = () -> during(PipelineRunStage.SOURCE_CAPTURE_PREPARING,
                    captureClaim, () -> {
                        var snapshot = prepared.artifactSnapshot().orElseThrow();
                        var models = prepared.sourceModels().orElseThrow();
                        var children = prepared.operatorPlan().orElseThrow().snapshotChildren();
                        if (pass.recovery() != null)
                            return capture.prepareRecoveryCaptureStart(id(), snapshot, models, children, () -> {
                                pass.requireCurrentIntent();
                                require();
                            });
                        return children.isEmpty() ? capture.prepareCaptureStart(id(), snapshot, models)
                                : capture.prepareCaptureStart(id(), snapshot, models, children);
                    });
            captureInputs.tryStart(PipelineDiagnostics.branch(Phase.PIPELINE_CAPTURE_INPUTS, prepareCapture));
            if (!deferMaps) prepareOperatorMaps(prepared, members);
            openCapture = captureInputs.awaitOrRun(() ->
                    PipelineDiagnostics.measure(id(), Phase.PIPELINE_CAPTURE_INPUTS, prepareCapture));
        }
        boolean captureOpened = during(PipelineRunStage.SOURCE_CAPTURE_PREPARING, () -> {
            try {
                requireCapturePreparation();
                PipelineDiagnostics.measure(id(), Phase.PIPELINE_CAPTURE_START, () -> {
                    openCapture.run();
                    return null;
                });
                return true;
            } catch (RingNotOpenYet waiting) {
                return false;
            }
        });
        if (!captureOpened) {
            ports.releaseHot().accept(manifest);
            manifest = null;
            waitForCapture();
            return false;
        }
        if (deferMaps) prepareOperatorMaps(prepared, members);
        signal(PipelineRunStage.WAITING_FOR_CAPTURE, PipelineRunProgressEvents.Edge.LEFT);
        return true;
    }

    private DagSource.StartPlan buildAndRecordPlan(DagSource.StartPreparation prepared, DagSource.PlannedStart planned,
            List<String> members, PipelineActuationOwnership.Execution execution, Set<String> shared) {
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_CAPTURE_BIND)) {
            var bindings = capture.captureBindings();
            require();
            pass.bindCapture(command, bindings);
        }
        DagSource.StartPlan built;
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_DAG_BUILD)) {
            built = during(PipelineRunStage.ENGINE_JOB_SUBMITTING, () -> planned.build(original));
            requireLocal();
        }
        if (!members.equals(built.planned().members())) throw new IllegalStateException("topology changed its prepared members");
        if (ports.connectorExecutions() != null)
            ports.connectorExecutions().publish(pass.intent(), prepared.connectorNodes(), command, this::require);
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_PLAN_RECORD)) {
            var recorder = Objects.requireNonNull(ports.plans().apply(original,command),"fixed plan recorder");
            var previous = recorder.last(id());
            var plan = EngineLifecycleActuator.planOf(id(),execution,built.planned(),clock.instant(),prepared.sinkConnectors(),shared)
                    .replacing(previous);
            require();
            recorder.record(plan);
        }
        return built;
    }

    private void handleStartFailure(String pipeline, Throwable failed, boolean submissionAttempted) {
        if (!(failed instanceof VirtualMachineError) && capture != null) {
            openingFailure = capture.openingFailureFact(pipeline, failed);
        }
        if (submissionAttempted && run == null) {
            // The original writer may exist. A later pass must observe this exact manifest before proceeding.
            invalidated = true;
        } else {
            try {
                cleanupThenRetireDeferred(() -> {
                    cleanupFailedStart();
                    if (ports.connectorExecutions() != null)
                        ports.connectorExecutions().abandon(pass.intent(), command, this::require);
                }, failed);
            } catch (RuntimeException | Error cleanup) { if (cleanup != failed) failed.addSuppressed(cleanup); }
        }
    }

    private void waitForCapture() {
        PipelineDiagnostics.event("waiting_for_capture_ring");
        signal(PipelineRunStage.WAITING_FOR_CAPTURE, PipelineRunProgressEvents.Edge.ENTERED);
    }

    private PipelineRunProgressEvents.Event event(WorkloadClaimFence originalClaim, PipelineRunStage stage,
            PipelineRunProgressEvents.Edge edge) {
        return new PipelineRunProgressEvents.Event(pass.intent(), originalClaim, stage, edge, clock.instant(), progressStartRevision);
    }

    private void signal(PipelineRunStage stage, PipelineRunProgressEvents.Edge edge) {
        if (progress != PipelineRunProgressEvents.NONE) progress.publish(event(command, stage, edge));
    }

    private <T> T during(PipelineRunStage stage, Supplier<T> work) {
        return during(stage, command, work);
    }

    private <T> T during(PipelineRunStage stage, WorkloadClaimFence originalClaim, Supplier<T> work) {
        return progress.during(() -> event(originalClaim, stage, PipelineRunProgressEvents.Edge.ENTERED), work);
    }

    private Set<String> checkConnectors(Set<String> ids, java.util.Map<String, String> hashes) {
        return Set.copyOf(hashes.isEmpty() ? connectors.requireEveryMemberCanLoad(id(), ids)
                : connectors.requireEveryMemberCanLoad(id(), ids, hashes));
    }

    private void cleanupThenRetireDeferred(Runnable cleanup, Throwable primary) {
        var deferredCaptures = deferredCapturesForPass();
        try {
            cleanup.run();
        } catch (RuntimeException | Error failed) {
            if (!(failed instanceof VirtualMachineError)) {
                try { retireDeferredCapture(deferredCaptures); }
                catch (RuntimeException | Error retirement) {
                    if (retirement != failed && retirement != primary) failed.addSuppressed(retirement);
                }
            }
            throw failed;
        }
        retireDeferredCapture(deferredCaptures);
    }

    /** Failed-start cleanup uses only the handles captured by that start, even after command revocation. */
    private void cleanupFailedStart() {
        boolean over = run == null;
        if (run != null) { run.cancel(); over = run.awaitTerminal(STOP_BUDGET); }
        if (!over || engine.isLost()) return;
        if (capture != null) capture.stopCapture(id(),false);
        if (manifest != null) ports.releaseHot().accept(manifest);
        releaseCapacity();
        if (original != null) ports.plans().apply(original, command).forget(id());
    }

    private void stopOriginal() { stopOriginal(false); }

    private void stopOriginal(boolean trackOnStopWorker) {
        require();
        cleanupThenRetireDeferred(() -> stopCurrentOriginal(trackOnStopWorker), null);
    }

    private void stopCurrentOriginal(boolean trackOnStopWorker) {
        if (ports.recovery() != null && pass.intent().desired().targetState() != PipelineState.RUNNING)
            ports.recovery().queue().cancelObsolete(pass.intent(), command);
        stoppedDelivery = Optional.empty();
        if (run != null) {
            var desired = pass.intent().desired();
            if (trackOnStopWorker && !desired.purgeState() && !desired.reassemble() && isCurrentRun()) {
                try {
                    stoppedDelivery = run.deliveryBeforeStop()
                            .filter(reading -> reading.startupEvidence() != null && reading.startupEvidence().zeroAt() != null)
                            .filter(reading -> !reading.bytesByTable().isEmpty()
                                    && reading.rowsByTableAndOp().values().stream()
                                            .anyMatch(rows -> rows.values().stream().anyMatch(count -> count > 0)));
                } catch (RuntimeException unavailable) {
                    System.getLogger(ScopedEngineLifecycleActuator.class.getName()).log(System.Logger.Level.DEBUG,
                            "Could not sample confirmed delivery before stopping " + id(), unavailable);
                }
                require();
            }
            stopStep(trackOnStopWorker, "Engine.RunHandle.cancel", run::cancel);
            require();
            stopStep(trackOnStopWorker, "Engine.RunHandle.awaitTerminal", () -> {
                boolean ended = trackOnStopWorker ? run.awaitTerminal() : run.awaitTerminal(STOP_BUDGET);
                if (!ended) throw new TapstateException(EngineError.JOB_STILL_ENDING,
                        Map.of("pipeline",id(),"seconds",STOP_BUDGET.toSeconds()),null);
            });
            require();
        }
        if (pass.intent().desired().targetState() == PipelineState.STOPPED) {
            // Loss of a cleanup proof leaves the interlock intact; capture still needs to stop.
            try {
                dags.retireCoveredKeyMoves(pass);
            } catch (TapstateException unavailable) {
                System.getLogger(ScopedEngineLifecycleActuator.class.getName()).log(System.Logger.Level.WARNING,
                        "Could not reconcile the key move interval before stopping {0}: {1}", id(), unavailable.code().code());
            }
        }
        boolean displacedCapture = run == null && pass.displacedCaptureFenceUnknown(original);
        if (displacedCapture && reservedStop && ports.originalCaptureStop() != null) {
            // With no exact owner, each member checks this scope within the admitted command's fence.
            ports.originalCaptureStop().close(pass.scope(), null, command, this::require);
        } else if (displacedCapture && captures instanceof ScopedPipelineCaptureCoordinator scoped) {
            stopStep(trackOnStopWorker, "ScopedPipelineCaptureCoordinator.retireScope",
                    () -> scoped.retireScope(pass.scope(), command));
            require();
        } else if (capture != null) {
            if (trackOnStopWorker) {
                stopStep(true, "PipelineCaptureCoordinator.stopCapture", this::awaitCaptureClose);
                require();
            } else if (capture.stopCaptureIfPresent(id(), false) || !checkingStart) require();
        }
        if (reservedStop && !displacedCapture && original != null && ports.originalCaptureStop() != null
                && (!command.owner().nodeId().equals(original.ownerNodeId())
                    || !command.owner().bootId().equals(original.ownerBootId()))) {
            ports.originalCaptureStop().close(original.scope(), original, command, this::require);
        }
        if (manifest != null && !engine.isLost()) {
            stopStep(trackOnStopWorker, "releaseHot", () -> ports.releaseHot().accept(manifest));
            require();
        }
        if (run != null ? !run.isCarryingAJob()
                : reservedStop && original != null && pass.scope().equals(original.scope())) releaseCapacity();
        if (original != null) {
            if (ports.plans().apply(original, command).forgetIfPresent(id()) || !checkingStart) require();
        }
    }

    private void awaitCaptureClose() {
        for (;;) {
            require();
            try {
                capture.stopCapture(id(), false);
                return;
            } catch (io.tapstate.spi.capture.SnapshotSession.PendingClose pending) {
                awaitOriginalClose(pending);
            } catch (TapstateException pending) {
                boolean captureStillEnding = pending.code() == io.tapstate.runtime.srs.CaptureError.STILL_ENDING;
                boolean connectorStillEnding = pending.code() == io.tapstate.adapters.pdk.ConnectorError.CAPTURE_FAILED
                        && pending.getCause() instanceof java.util.concurrent.TimeoutException;
                if (Thread.currentThread().isInterrupted() || (!captureStillEnding && !connectorStillEnding)) throw pending;
                try { Thread.sleep(100); }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw pending;
                }
            }
        }
    }

    private static void awaitOriginalClose(io.tapstate.spi.capture.SnapshotSession.PendingClose pending) {
        try {
            pending.completion().toCompletableFuture().get();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw pending;
        } catch (java.util.concurrent.ExecutionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failure.getCause() instanceof Error error) throw error;
            throw pending;
        }
    }

    private void stopStep(boolean track, String operation, Runnable step) {
        if (!track) { step.run(); return; }
        String node = operation.equals("Engine.RunHandle.awaitTerminal") ? "unknown" : command.owner().nodeId();
        var site = new io.tapstate.runtime.engine.StopWaitLog.Site(id(),
                run == null ? Long.toString(command.executionGeneration()) : Long.toString(run.jobId()), node, operation);
        io.tapstate.runtime.engine.StopWaitLog.around(site, step);
    }

    @Override public void stop(String pipeline,boolean purge) {
        try {
            stopAndRelease(pipeline, purge);
        } catch (HazelcastOperatorReadiness.OriginalCapturePendingException pending) {
            throw pending.asRefusal();
        }
    }

    private void stopAndRelease(String pipeline, boolean purge) {
        requireId(pipeline);
        submissions.forgetUnsubmitted(pipeline);
        if (captures instanceof ScopedPipelineCaptureCoordinator scoped) scoped.clearDirectRetries(pass.scope());
        boolean requestedStop = pass.intent().desired().targetState() == PipelineState.STOPPED;
        try {
            stopOriginal(requestedStop);
            stoppedForStampedStart = !requestedStop && !purge && pass.intent().desired().rebuiltAtStateEpoch() != null;
            if (ports.connectorExecutions() != null) ports.connectorExecutions().stopped(pass.intent(), command, this::require);
        } finally { if (purge) invalidated = true; }
        if (purge) rebuildStopped();
    }

    @Override public boolean closeForStop(String pipeline, boolean purge) {
        try {
            stopAndRelease(pipeline, purge);
            return true;
        } catch (io.tapstate.spi.capture.SnapshotSession.PendingClose
                | HazelcastOperatorReadiness.OriginalCapturePendingException pending) {
            return false;
        } catch (TapstateException pending) {
            if (pending.code() == EngineError.JOB_STILL_ENDING || pending.code() == io.tapstate.runtime.srs.CaptureError.STILL_ENDING
                    || pending.code() == io.tapstate.adapters.pdk.ConnectorError.CAPTURE_FAILED
                            && pending.getCause() instanceof java.util.concurrent.TimeoutException) return false;
            throw pending;
        }
    }

    @Override public io.tapstate.spi.store.StopReservation.Subject stopSubject(String pipeline) {
        requireId(pipeline);
        engine.refuseIfLost(pipeline);
        if (original == null) return new io.tapstate.spi.store.StopReservation.Subject(null, pass.scope(), null);
        var key = new io.tapstate.spi.store.WorkloadClaimKey(original.scope().clusterId(),
                io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, id());
        var owner = new io.tapstate.spi.store.WorkloadOwner(original.ownerNodeId(), original.ownerBootId());
        var fence = new WorkloadClaimFence(key, owner, original.claimGeneration(),
                original.executionGeneration(), original.topologyRevision());
        return new io.tapstate.spi.store.StopReservation.Subject(run == null ? null : run.jobId(), original.scope(), fence);
    }

    @Override public void bindStopSubject(String pipeline, io.tapstate.spi.store.StopReservation.Subject subject) {
        requireId(pipeline);
        reservedStop = true;
        if (subject.equals(stopSubject(pipeline))) return;
        var fixed = subject.execution() == null ? null : new ExecutionFence(subject.scope(), subject.execution());
        if (fixed != null) requireEarlier(fixed);
        // A live replacement is never closed by a reservation for its predecessor.
        if (run != null && run.isCarryingAJob() && !Objects.equals(original, fixed)) throw fenced();
        run = subject.jobId() == null ? null : engine.captureRun(id(), subject.jobId(), fixed).orElse(null);
        manifest = run == null ? null : run.operatorManifest();
        original = fixed;
        capture = fixed == null ? null : boundCapture(fixed);
    }

    @Override public Optional<DeliveryReading> stoppedDelivery() { return stoppedDelivery; }

    @Override public void clearStopped(String pipeline) {
        requireId(pipeline);
        invalidated = true;
        rebuildStopped();
    }

    private void rebuildStopped() {
        ports.rebuild().accept(pass, Optional.ofNullable(manifest));
        // A changed physical generation must be loaded by a new pass, never adopted by this command.
        throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }
    @Override public synchronized ResumeMetrics.Transition resumeMetricTransition(
            PipelineState from, PipelineState to) {
        if (run == null || !isCurrentRun()) return null;
        if (to == PipelineState.PAUSED) {
            var sample = run.metrics();
            if (sample.isEmpty()) return null;
            var reading = sample.orElseThrow();
            requireLocal();
            var nativeSample = ObservationPublisher.NativeSample.from(reading.jobId(), id(), clock.instant(),
                    reading.captured(), reading.delivered(), reading.stages());
            run.rememberMetricPause(pass.intent().intentRevision(), reading.executionId(), nativeSample.starts());
            return new ResumeMetrics.Transition(ResumeMetrics.Action.PAUSE,
                    pass.intent().intentRevision(), nativeSample.jobId(), nativeSample.facts(), nativeSample.starts(),
                    run.metricPauseProjection(reading.executionId(), nativeSample.starts()));
        }
        var desired = pass.intent().desired();
        if (desired.reassemble() || desired.rebuiltAtStateEpoch() != null) return null;
        requireLocal();
        boolean rebuild = coldResume != null ? coldResume : capture == null || !capture.loadDelivered(id());
        coldResume = rebuild;
        ordinaryResume = rebuild ? null : pass.metricState().pauseCandidate(run.jobId())
                .map(candidate -> run.prepareMetricResume(
                        new ResumeMetrics.Binding(candidate, pass.intent().intentRevision(), command)))
                .orElse(null);
        return new ResumeMetrics.Transition(rebuild
                ? ResumeMetrics.Action.REBUILD : ResumeMetrics.Action.IN_PLACE,
                pass.intent().intentRevision(), run.jobId(), List.of());
    }

    @Override public synchronized void pause(String pipeline) {
        requireId(pipeline);
        if (ports.recovery() != null) ports.recovery().queue().cancelObsolete(pass.intent(), command);
        if (run == null || !isCurrentRun()) throw fenced();
        run.suspend();
        require();
    }
    @Override public boolean requiresResumeTeardown(String pipeline) {
        requireId(pipeline);
        return !isCurrentRun() || run == null || capture == null
                || (coldResume != null ? coldResume : !capture.loadDelivered(pipeline));
    }

    @Override public synchronized void resume(String pipeline) {
        requireId(pipeline);
        if (!isCurrentRun() || run == null || capture == null ||
                (coldResume != null ? coldResume : !capture.loadDelivered(id()))) {
            require(); start(id()); return;
        }
        require();
        run.activateMetricResume(ordinaryResume);
        run.resume();
        require();
    }

    @Override public synchronized Optional<PendingPipelineResume> prepareResume(
            io.tapstate.core.lifecycle.CheckpointDoc paused) {
        var intent = pass.intent().desired();
        if (ports.recovery() == null || ports.capacity() == null || intent.purgeState()
                || intent.rebuiltAtStateEpoch() != null) return Optional.empty();
        requireRead(id());
        if (run == null) {
            pass.requireCurrentIntent();
            var cold = io.tapstate.spi.store.ClusterRecoveryStore.Cause.FULL_CLUSTER_RESTART;
            var queue = ports.recovery().queue();
            boolean obsolete = queue.read(pass.scope()).filter(item -> item.cause() == cold
                    && item.state() == io.tapstate.spi.store.ClusterRecoveryStore.State.WAITING_PERMIT
                    && item.successor() == 0 && item.intentRevision() < pass.intent().intentRevision()).isPresent();
            if (obsolete) {
                queue.cancelObsolete(pass.intent(), command);
                pass.requireCurrentIntent();
            }
            var item = queue.discover(pass.intent(), command, cold)
                    .filter(recovery -> recovery.cause() == cold && recovery.originalExecution() == command.executionGeneration()
                            && recovery.successor() == 0 && !recovery.state().terminal());
            if (item.isPresent()) {
                pass.recovering(item.orElseThrow());
                return Optional.empty();
            }
        }
        if (run == null || !isCurrentRun()) throw capacityRefused("submitted-execution-unproven");
        var previous = ports.capacity().submitted(pass.scope(), command)
                .filter(receipt -> receipt.jobId() == run.jobId()
                        && original.equals(new ExecutionFence(pass.scope(), receipt.execution())))
                .orElseThrow(() -> capacityRefused("submitted-execution-unproven"));
        var nativeExecution = run.suspendedNativeExecution();
        if (nativeExecution.isEmpty()) throw capacityRefused("paused-execution-unproven");
        boolean recompile = intent.reassemble() || capture == null || !capture.loadDelivered(id())
                || !ports.sameCohort().test(previous.members());
        coldResume = recompile;
        return Optional.of(new PendingPipelineResume(Math.incrementExact(paused.epoch()),
                pass.intent().intentRevision(), intent, previous.execution(), previous.intent().revision(), previous.profileGeneration(),
                previous.jobId(), nativeExecution.orElseThrow(), previous.members(), recompile, 0));
    }

    @Override public synchronized ResumeProgress continueResume(PendingPipelineResume accepted) {
        requireId(id());
        pass.requireCurrentIntent();
        var profile = ports.capacity().view();
        if (profile.isEmpty()) return ResumeProgress.WAITING;
        if (profile.orElseThrow().profileGeneration() != accepted.profileGeneration()) return ResumeProgress.YIELD;
        if (accepted.successor() > 0) return resumedSuccessor(accepted);
        if (command.executionGeneration() != accepted.original().executionGeneration()) return ResumeProgress.YIELD;
        boolean sameAuthority = command.owner().equals(accepted.original().owner())
                && command.claimGeneration() == accepted.original().claimGeneration();
        boolean exactJob = run != null && run.jobId() == accepted.jobId()
                && new ExecutionFence(pass.scope(), accepted.original()).equals(original);
        if (!exactJob || !command.equals(accepted.original()) || accepted.rebuild()
                || !ports.sameCohort().test(accepted.members())) {
            var previous = ports.capacity().submitted(pass.scope(), command)
                    .filter(receipt -> receipt.execution().equals(accepted.original())
                            && receipt.intent().revision().equals(accepted.originalRevision())
                            && receipt.jobId() == accepted.jobId());
            if (sameAuthority) {
                if (exactJob) stopOriginal();
                else if (previous.filter(io.tapstate.spi.store.ClusterCapacityStore.Submitted::jobRetired).isEmpty())
                    return ResumeProgress.WAITING;
                ownership.relinquishResumeOrigin(pass.scope(), command);
                return ResumeProgress.WAITING;
            }
            if (previous.filter(io.tapstate.spi.store.ClusterCapacityStore.Submitted::authorizationRetired).isEmpty())
                return ResumeProgress.WAITING;
            if (run != null && !exactJob) throw capacityRefused("paused-execution-unproven");
            coldResume = true;
            activeResume = accepted;
            start(id());
            return ResumeProgress.WAITING;
        }
        if (run.status() == com.hazelcast.jet.core.JobStatus.SUSPENDED) {
            if (run.suspendedNativeExecution().orElse(0) != accepted.nativeExecution())
                throw capacityRefused("paused-execution-unproven");
            if (ordinaryResume == null) {
                var metrics = pass.metricState();
                var binding = metrics.latestBinding();
                if (binding != null && binding.revision() == accepted.intentRevision() && binding.fence().equals(command))
                    ordinaryResume = run.prepareMetricResume(binding);
            }
            coldResume = false;
            resume(id());
            return ResumeProgress.WAITING;
        }
        return resumeProof(accepted, accepted.members(), true);
    }

    private ResumeProgress resumedSuccessor(PendingPipelineResume accepted) {
        if (command.executionGeneration() != accepted.successor()) return ResumeProgress.YIELD;
        var submitted = resumeSubmission(accepted);
        if (run == null || !isCurrentRun()) {
            if (submitted.isPresent()) return ResumeProgress.YIELD;
            if (run != null && original != null && pass.scope().equals(original.scope())
                    && original.executionGeneration() == accepted.successor()) {
                var issuer = new WorkloadClaimFence(command.key(), new io.tapstate.spi.store.WorkloadOwner(
                        original.ownerNodeId(), original.ownerBootId()), original.claimGeneration(),
                        original.executionGeneration(), original.topologyRevision());
                return ports.capacity().repairResumeSubmission(pass.scope(), command, accepted, issuer, run.jobId())
                        ? ResumeProgress.YIELD : ResumeProgress.WAITING;
            }
            if (run != null && run.isCarryingAJob()) return ResumeProgress.WAITING;
            if (!ports.capacity().resumeSuccessorUnissued(pass.scope(), command, accepted))
                return ResumeProgress.WAITING;
            activeResume = accepted;
            start(id());
            return ResumeProgress.WAITING;
        }
        if (submitted.isEmpty()) {
            ports.capacity().recordSubmitted(pass.intent(), command, run.jobId());
            submitted = resumeSubmission(accepted);
        }
        return submitted.filter(receipt -> receipt.jobId() == run.jobId())
                .map(receipt -> resumeProof(accepted, receipt.members(), false)).orElse(ResumeProgress.WAITING);
    }

    private Optional<io.tapstate.spi.store.ClusterCapacityStore.Submitted> resumeSubmission(PendingPipelineResume accepted) {
        return ports.capacity().submitted(pass.scope(), command)
                .filter(receipt -> receipt.intentRevision() == accepted.intentRevision()
                        && receipt.intent().equals(accepted.intent()) && receipt.profileGeneration() == accepted.profileGeneration());
    }

    private ResumeProgress resumeProof(PendingPipelineResume accepted, List<NativeMember> members, boolean sameJob) {
        // The existing terminal path confirms bounded delivery and clears the marker with its own exact CAS.
        if (run.failureFact().isPresent() || successfulBoundedJob(id())
                || capture != null && capture.captureFailure(id()).isPresent()) return ResumeProgress.YIELD;
        var expected = members.stream().map(NativeMember::address).collect(java.util.stream.Collectors.toUnmodifiableSet());
        boolean nativeReady = run.initializedAfter(accepted.nativeExecution(), sameJob, expected);
        boolean ready = nativeReady && capture != null
                && (capture.recoveryStreams(id()).isEmpty() || capture.recoverySourcesAccepted(id()));
        return ready ? ResumeProgress.PROVED : ResumeProgress.WAITING;
    }
    @Override public synchronized Optional<SourceRecovery> recoverSource(
            String pipeline, java.util.function.BooleanSupplier currentIntent) {
        requireRead(pipeline);
        if (original == null || !isCurrentRun() || !(captures instanceof ScopedPipelineCaptureCoordinator scoped)) {
            return Optional.empty();
        }
        var episode = scoped.directRetry(original);
        if (episode.isEmpty()) return Optional.empty();
        // A missing local retry is only an observation. Reprove storage authority before driving a real episode.
        if (ownership.processOwnsClaims()) require();
        var retry = episode.orElseThrow();
        var pending = retry.decision(scoped.streamRetryPolicy());
        if (pending == null) return Optional.empty();
        if (pending.delay() == null) {
            scoped.clearDirectRetries(pass.scope());
            return Optional.of(new SourceRecovery(pending.failure()));
        }
        if (!pending.delay().isZero() || !currentIntent.getAsBoolean()) return Optional.of(new SourceRecovery(null));
        retry.attempting();
        recoveringSource = true;
        try {
            start(pipeline);
            // A shared source can defer submission before the replacement Direct reader is created.
            if (run == null) retry.interrupted(pending.failure());
            return Optional.of(new SourceRecovery(null));
        } catch (TapstateException failure) {
            if (invalidated) throw failure;
            if (original != null && scoped.hasDirectRetryFor(original, failure)) return Optional.of(new SourceRecovery(null));
            scoped.clearDirectRetries(pass.scope());
            return Optional.of(new SourceRecovery(actuationFailureFact(pipeline, failure)));
        } finally {
            recoveringSource = false;
        }
    }

    @Override public synchronized Optional<Throwable> terminalLeaseFailure(String pipeline) {
        requireRead(pipeline);
        return pass.renewalFailure().map(Throwable.class::cast);
    }

    @Override public synchronized Optional<LeaseLoss> leaseLoss(String pipeline) {
        long displaced = pass.displacedExecution();
        if (displaced > 0 && displaced == command.executionGeneration()
                && (run == null || original != null && pass.scope().equals(original.scope()) && !run.completed())) {
            requireRead(pipeline);
            return Optional.of(new LeaseLoss(displaced,
                    new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", pipeline), null)));
        }
        if (run == null || original == null || !pass.scope().equals(original.scope())) return Optional.empty();
        if (run.isCarryingAJob()) {
            if (original.claimGeneration() >= command.claimGeneration()) return Optional.empty();
            requireRead(pipeline);
            // The successor can fence this old execution even before its Jet tasks notice the loss.
            return Optional.of(new LeaseLoss(original.executionGeneration(),
                    new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", pipeline), null)));
        }
        var failure = run.failure();
        for (Throwable cause = failure.orElse(null); cause != null; cause = cause.getCause()) {
            if (cause instanceof TapstateException coded && coded.code() == EngineError.EXECUTION_NOT_AUTHORIZED) {
                requireRead(pipeline);
                return Optional.of(new LeaseLoss(original.executionGeneration(), coded));
            }
        }
        return Optional.empty();
    }

    @Override public synchronized long missingRunExecution(String pipeline) {
        requireRead(pipeline);
        return command.executionGeneration();
    }

    @Override public synchronized boolean recoveredJobRunning(String pipeline) {
        requireRead(pipeline);
        boolean running = run != null && isCurrentRun() && run.status() == com.hazelcast.jet.core.JobStatus.RUNNING;
        if (running) proveNativeStartup(pipeline);
        return running;
    }

    private void proveNativeStartup(String pipeline) {
        if (ports.capacity() != null) submissions.proveRunning(pipeline, command,
                () -> ports.capacity().recordRunning(pass.scope(), command, run.jobId()));
        var recovery = ports.recovery();
        if (recovery != null && recovery.awaitingProof(pass) && capture != null
                && capture.recoverySourcesAccepted(pipeline) && capture.captureFailure(pipeline).isEmpty())
            recovery.startupProved(pass);
    }

    @Override public synchronized Optional<Throwable> failure(String pipeline) {
        return failureFact(pipeline).map(io.tapstate.core.common.FailureFact::cause);
    }
    @Override public synchronized Optional<io.tapstate.core.common.FailureFact> failureFact(String pipeline) {
        requireRead(pipeline);
        if (engine.isLost()) { var lost = engine.lost(id()).map(io.tapstate.core.common.FailureFact::new); requireRead(pipeline); return lost; }
        Optional<io.tapstate.core.common.FailureFact> failure = run != null && isCurrentRun() ? run.failureFact() : Optional.empty(); requireRead(pipeline);
        // An earlier capture stays bound for cleanup, not for the current run's failure diagnosis.
        if (failure.isPresent() || capture == null || !isCurrentRun()) return failure;
        var captured = capture.captureFailureFact(id()); requireRead(pipeline); return captured;
    }
    @Override public synchronized Optional<Throwable> lost(String pipeline) {
        requireRead(pipeline); var lost = engine.lost(id()).map(Throwable.class::cast); requireRead(pipeline); return lost;
    }
    @Override public synchronized boolean isCarryingAJob(String pipeline) {
        requireRead(pipeline);
        var state = pass.metricState();
        var binding = state == null ? null : state.latestBinding();
        if (binding != null && binding.revision() == pass.intent().intentRevision() && binding.fence().equals(command)
                && binding.baseline().origin().equals(command) && run != null && run.jobId() == binding.baseline().jobId())
            return false;
        // A successful bounded job still owns completion while its target receipts arrive.
        boolean carrying = (run != null && isCurrentRun() && run.isCarryingAJob()) || successfulBoundedJob(pipeline);
        requireRead(pipeline);
        if (carrying && run != null && isCurrentRun() && run.status() == com.hazelcast.jet.core.JobStatus.RUNNING)
            proveNativeStartup(pipeline);
        if (progress != PipelineRunProgressEvents.NONE && carrying && run != null && isCurrentRun()
                && run.status() == com.hazelcast.jet.core.JobStatus.RUNNING) {
            signal(PipelineRunStage.ENGINE_RUNNING, PipelineRunProgressEvents.Edge.REACHED);
        }
        return carrying;
    }
    @Override public synchronized void settleCompleted(String pipeline) { retryCompletion(pipeline); }
    @Override public synchronized boolean completed(String pipeline) {
        requireRead(pipeline);
        if (!successfulBoundedJob(pipeline)) {
            return false;
        }
        if (progress != PipelineRunProgressEvents.NONE) {
            // Jet completion proves the original job ran, even if its RUNNING transition was missed.
            progress.publish(new PipelineRunProgressEvents.Event(pass.intent(), command, PipelineRunStage.ENGINE_RUNNING,
                    PipelineRunProgressEvents.Edge.REACHED, null, progressStartRevision));
        }
        boolean complete;
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_TARGET_CONFIRM)) {
            complete = capture.loadDelivered(pipeline) && capture.captureFailure(pipeline).isEmpty() && run.failure().isEmpty();
            requireRead(pipeline);
        }
        if (complete) {
            PipelineDiagnostics.event("bounded_confirmation_observed");
            signal(PipelineRunStage.INITIAL_LOAD_COMPLETED, PipelineRunProgressEvents.Edge.REACHED);
            var recovery = ports.recovery();
            if (recovery != null && recovery.awaitingProof(pass)) recovery.startupProved(pass);
        }
        return complete;
    }

    private boolean successfulBoundedJob(String pipeline) {
        return run != null && isCurrentRun() && run.completed() && capture != null
                && capture.isCapturing(pipeline) && capture.finiteLoad();
    }
    @Override public synchronized Optional<Completion> completion(String pipeline) {
        if (!completed(pipeline)) return Optional.empty();
        var proof = new Completion(Long.toString(run.jobId()),command); requireRead(pipeline); return Optional.of(proof);
    }
    @Override public synchronized void complete(String pipeline) {
        complete(pipeline,completion(pipeline).orElseThrow(ScopedEngineLifecycleActuator::fenced));
    }
    @Override public synchronized void complete(String pipeline,Completion proof) {
        requireId(pipeline); Objects.requireNonNull(proof,"completion");
        if (run==null || !isCurrentRun() || !run.completed() || !Long.toString(run.jobId()).equals(proof.executionId())
                || !command.equals(proof.fence())) throw fenced();
        releaseCompletedOriginal();
    }
    @Override public synchronized void retryCompletion(String pipeline) {
        requireId(pipeline);
        // The persisted terminal result authorizes retrying exact cleanup, not cancelling a live run.
        // A prior partial cleanup may already have removed its capture and target-ACK registration.
        if (run!=null && run.isCarryingAJob()) throw fenced();
        releaseCompletedOriginal();
    }
    private void releaseCompletedOriginal() {
        require();
        if (run!=null && run.isCarryingAJob()) throw fenced();
        if (capture!=null) { capture.stopCapture(id(),false); require(); }
        if (manifest!=null && !engine.isLost()) { ports.releaseHot().accept(manifest); require(); }
        releaseCapacity();
        if (original!=null) { ports.plans().apply(original,command).forget(id()); require(); }
    }
    private void releaseCapacity() {
        if (ports.capacity() != null && original != null) {
            ports.capacity().release(pass.scope(), command, original.executionGeneration());
            submissions.forgetRunning(id(), command);
        }
    }
    private static TapstateException fenced() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null); }
}
