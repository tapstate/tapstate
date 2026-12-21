package io.tapstate.app;

import io.tapstate.core.lifecycle.DeliveryReading;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.logging.SecretRedactor;
import io.tapstate.spi.store.IoError;
import io.tapstate.runtime.engine.PeriodicReading;
import io.tapstate.runtime.scheduler.ConvergeResult;
import io.tapstate.runtime.scheduler.ConvergeStatus;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.runtime.scheduler.RateSampler;
import io.tapstate.runtime.scheduler.PipelineConverger;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.StartAdmission;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.util.Objects;
import java.util.function.LongSupplier;
import io.tapstate.core.lifecycle.StateJson;
import java.util.function.Function;
import java.util.function.Predicate;
import io.tapstate.spi.metrics.MetricsExport;
import io.tapstate.spi.store.DesiredStore;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Collection;
import java.util.function.Consumer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.scheduling.annotation.Scheduled;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.Phase;

/**
 * Periodically reconciles every pipeline's actual state toward its desired intent, then publishes each
 * pipeline's observation for the read faces to serve. Spring's scheduler lives here in the assembly
 * layer, not in the runtime ring where the framework is banned, so this thin driver ticks the
 * framework-free {@link PipelineConverger} and {@link ObservationPublisher}. Each pipeline is handled
 * independently: a failure on one is logged and does not stop the pass, so one bad pipeline cannot
 * starve the rest.
 */
final class ConvergenceDriver implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ConvergenceDriver.class);

    private final PipelineConverger converger;
    private final DesiredStore desired;
    private final ObservationPublisher publisher;
    private final BooleanSupplier reconcileEligible;
    private final PipelineActuationOwnership actuation;
    private final ScopedPorts scoped;
    private final PipelinePassExecutor passes;
    private final java.util.concurrent.atomic.AtomicBoolean scanning = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean stopped = new java.util.concurrent.atomic.AtomicBoolean();
    private final java.util.concurrent.atomic.AtomicBoolean periodicPreloadInFlight = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile long periodicPreloadStartedAt;
    private final java.util.concurrent.ExecutorService periodicPreload = java.util.concurrent.Executors.newSingleThreadExecutor(task -> {
        var thread = new Thread(task, "tapstate-periodic-actuation-preload");
        thread.setDaemon(true);
        return thread;
    });
    private int nextPipeline;
    private final java.util.concurrent.atomic.AtomicInteger nextPeriodicPipeline = new java.util.concurrent.atomic.AtomicInteger();
    private final LongSupplier nanoTime;
    private static final long TERMINAL_RECHECK_NANOS = java.time.Duration.ofSeconds(30).toNanos();
    private static final long PRELOADED_READING_TTL_NANOS = java.time.Duration.ofSeconds(2).toNanos();
    private record TerminalPass(PipelineIntentScope scope, long revision, PipelineState target,
            PipelineState actual, long completedAt, StoppedEvidence stopped, PipelineActuationOwnership.StopRelease release) {
        TerminalPass checked(long now, PipelineActuationOwnership.StopRelease stoppedRelease) {
            return new TerminalPass(scope, revision, target, actual, now, stopped, stoppedRelease);
        }
    }
    private record StoppedEvidence(PipelineIntentSnapshot intent, CheckpointDoc checkpoint, WorkloadClaimFence claim,
            TerminalPublication.Receipt history, TerminalPublication.Receipt alerts) {
        TerminalPublication.Status status() {
            var first = history.status();
            var second = alerts.status();
            if (first == TerminalPublication.Status.FAILED || second == TerminalPublication.Status.FAILED)
                return TerminalPublication.Status.FAILED;
            return first == TerminalPublication.Status.COMPLETE && second == TerminalPublication.Status.COMPLETE
                    ? TerminalPublication.Status.COMPLETE : TerminalPublication.Status.PENDING;
        }
    }
    private final Map<String, TerminalPass> terminalPasses = new java.util.concurrent.ConcurrentHashMap<>();
    private final Map<String, PipelineIntentStore.ScanCandidate> waitingStarts = new ConcurrentHashMap<>();
    private final Map<String, Long> attemptedStarts = new java.util.concurrent.ConcurrentHashMap<>();

    private final PeriodicObservations periodicObservations;
    private final PipelineConvergences pipelineConvergences;
    private PipelineRunProgressEvents runProgress = PipelineRunProgressEvents.NONE;
    private Function<PipelineIntentSnapshot, Optional<ObservationFailure>> startAdmissionCheck;

    ConvergenceDriver withStartAdmissionCheck(Function<PipelineIntentSnapshot, Optional<ObservationFailure>> check) {
        this.startAdmissionCheck = Objects.requireNonNull(check, "check");
        return this;
    }

    private SecretRedactor failureRedactor = new SecretRedactor();

    ConvergenceDriver withRunProgress(PipelineRunProgressEvents events) {
        runProgress = Objects.requireNonNull(events);
        return this;
    }
    ConvergenceDriver withFailureRedactor(SecretRedactor redactor) {
        failureRedactor = Objects.requireNonNull(redactor);
        return this;
    }
    private boolean durableStopCompletion;

    ConvergenceDriver withDurableStopCompletion(boolean enabled) {
        durableStopCompletion = enabled;
        return this;
    }
    private Predicate<PipelineIntentScope> settledStopIdle;

    ConvergenceDriver withSettledStopCheck(Predicate<PipelineIntentScope> check) {
        settledStopIdle = Objects.requireNonNull(check, "check");
        return this;
    }
    private final Map<String, PipelineIntentScope> unavailableObservations = new ConcurrentHashMap<>();

    /** The fixed store root and per-pass bindings; no current-scope or current-claim lookup is supplied. */
    record ScopedPorts(PipelineIntentStore intents, PipelineStoreViews stores, Runnable requireActive,
            Function<PipelineConvergencePass, LifecycleActuator> actuators,
            Function<PipelineConvergencePass, RebuildAdmission> rebuilds,
            Consumer<Collection<String>> retainRebuilds, PipelineAlertFeed alerts,
            Consumer<PipelineIntentStore.PendingStart> prepareStart,
            Consumer<String> resumeRebuild, NativeObservationSampling observations, ProcessObservationWriter writes,
            StoppedTerminalRecheck stoppedRecheck) {
        ScopedPorts(PipelineIntentStore intents, PipelineStoreViews stores, Runnable active,
                Function<PipelineConvergencePass, LifecycleActuator> actuators,
                Function<PipelineConvergencePass, RebuildAdmission> rebuilds, Consumer<Collection<String>> retain,
                PipelineAlertFeed alerts, Consumer<PipelineIntentStore.PendingStart> prepareStart, Consumer<String> resumeRebuild,
                NativeObservationSampling observations, ProcessObservationWriter writes) {
            this(intents, stores, active, actuators, rebuilds, retain, alerts, prepareStart, resumeRebuild,
                    observations, writes, null);
        }
        ScopedPorts(PipelineIntentStore intents, PipelineStoreViews stores, Runnable active,
                Function<PipelineConvergencePass, LifecycleActuator> actuators,
                Function<PipelineConvergencePass, RebuildAdmission> rebuilds, Consumer<Collection<String>> retain,
                PipelineAlertFeed alerts, Consumer<PipelineIntentStore.PendingStart> prepareStart, Consumer<String> resumeRebuild,
                NativeObservationSampling observations) {
            this(intents, stores, active, actuators, rebuilds, retain, alerts, prepareStart, resumeRebuild, observations, null);
        }
        ScopedPorts(PipelineIntentStore intents, PipelineStoreViews stores, Runnable active,
                Function<PipelineConvergencePass, LifecycleActuator> actuators,
                Function<PipelineConvergencePass, RebuildAdmission> rebuilds, Consumer<Collection<String>> retain,
                PipelineAlertFeed alerts, Consumer<PipelineIntentStore.PendingStart> prepareStart, Consumer<String> resumeRebuild) {
            this(intents, stores, active, actuators, rebuilds, retain, alerts, prepareStart, resumeRebuild, null);
        }
        ScopedPorts(PipelineIntentStore intents, PipelineStoreViews stores, Runnable active,
                Function<PipelineConvergencePass, LifecycleActuator> actuators,
                Function<PipelineConvergencePass, RebuildAdmission> rebuilds, Consumer<Collection<String>> retain) {
            this(intents, stores, active, actuators, rebuilds, retain, PipelineAlertFeed.none());
        }
        ScopedPorts(PipelineIntentStore intents, PipelineStoreViews stores, Runnable active,
                Function<PipelineConvergencePass, LifecycleActuator> actuators,
                Function<PipelineConvergencePass, RebuildAdmission> rebuilds, Consumer<Collection<String>> retain,
                PipelineAlertFeed alerts) {
            this(intents, stores, active, actuators, rebuilds, retain, alerts, null, null);
        }
        ScopedPorts {
            Objects.requireNonNull(intents, "intents"); Objects.requireNonNull(stores, "stores");
            Objects.requireNonNull(requireActive, "requireActive"); Objects.requireNonNull(actuators, "actuators");
            Objects.requireNonNull(rebuilds, "rebuilds"); Objects.requireNonNull(retainRebuilds, "retainRebuilds");
            Objects.requireNonNull(alerts, "alerts");
        }
    }

    private record FailureStreak(PipelineIntentScope scope, long count) {}
    private record ObservationVersion(PipelineIntentSnapshot intent, WorkloadClaimFence claim,
            CheckpointDoc checkpoint) {}

    // Each Pipeline is single-flight; distinct Pipelines and retention may run concurrently.
    private final Map<String, FailureStreak> reconcileFailures = new ConcurrentHashMap<>();

    private final RateSampler sampler;

    /** The second projection of the facts, offered right after the first is stored; none() when nobody listens. */
    private final MetricsExport export;

    /** A driver that keeps no history, for the cases that are about convergence alone. */
    ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher) {
        this(converger, desired, publisher, (RateSampler) null);
    }

    ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            RateSampler sampler) {
        this(converger, desired, publisher, sampler, MetricsExport.none());
    }

    ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export) {
        this(converger, desired, publisher, sampler, export, () -> true,
                PipelineActuationOwnership.single());
    }

    /** A driver on a member that only acts while the cluster says this member may. */
    ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            BooleanSupplier reconcileEligible) {
        this(converger, desired, publisher, reconcileEligible, PipelineActuationOwnership.single());
    }

    /** The same, driving only the pipelines this member holds the actuation claim for. */
    ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            BooleanSupplier reconcileEligible, PipelineActuationOwnership actuation) {
        this(converger, desired, publisher, null, MetricsExport.none(), reconcileEligible, actuation);
    }

    ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation) {
        this(converger, desired, publisher, sampler, export, reconcileEligible, actuation, null, null, null);
    }

    static ConvergenceDriver scoped(PipelineConverger converger, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped) {
        return scoped(converger, publisher, sampler, export, reconcileEligible, actuation, scoped, (PeriodicObservations) null);
    }

    static ConvergenceDriver scoped(PipelineConverger converger, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, PeriodicObservations periodicObservations) {
        return scoped(converger, publisher, sampler, export, reconcileEligible, actuation, scoped,
                periodicObservations, null);
    }

    static ConvergenceDriver scoped(PipelineConverger converger, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, PeriodicObservations periodicObservations,
            PipelineConvergences pipelineConvergences) {
        return new ConvergenceDriver(converger, null, publisher, sampler, export, reconcileEligible,
                actuation, Objects.requireNonNull(scoped, "scoped"), periodicObservations, pipelineConvergences);
    }

    static ConvergenceDriver scoped(PipelineConverger converger, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, LongSupplier nanoTime) {
        return new ConvergenceDriver(converger, null, publisher, sampler, export, reconcileEligible,
                actuation, Objects.requireNonNull(scoped), nanoTime);
    }

    static ConvergenceDriver scoped(PipelineConverger converger, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, PeriodicObservations periodicObservations,
            PipelineConvergences pipelineConvergences, LongSupplier nanoTime) {
        return new ConvergenceDriver(converger, null, publisher, sampler, export, reconcileEligible,
                actuation, Objects.requireNonNull(scoped), periodicObservations, pipelineConvergences, nanoTime);
    }

    private ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, PeriodicObservations periodicObservations,
            PipelineConvergences pipelineConvergences) {
        this(converger, desired, publisher, sampler, export, reconcileEligible, actuation, scoped,
                periodicObservations, pipelineConvergences, System::nanoTime);
    }

    private ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, LongSupplier nanoTime) {
        this(converger, desired, publisher, sampler, export, reconcileEligible, actuation, scoped, null, null, nanoTime);
    }

    private ConvergenceDriver(PipelineConverger converger, DesiredStore desired, ObservationPublisher publisher,
            RateSampler sampler, MetricsExport export, BooleanSupplier reconcileEligible,
            PipelineActuationOwnership actuation, ScopedPorts scoped, PeriodicObservations periodicObservations,
            PipelineConvergences pipelineConvergences, LongSupplier nanoTime) {
        this.nanoTime = Objects.requireNonNull(nanoTime);
        this.scoped = scoped;
        this.periodicObservations = periodicObservations;
        this.pipelineConvergences = pipelineConvergences;
        passes = new PipelinePassExecutor(4, pipelineConvergences == null ? null
                : (pipeline, operation) -> pipelineConvergences.offer(pipeline, operation) != PipelineConvergences.Offer.REJECTED);
        this.converger = converger;
        this.desired = scoped == null ? Objects.requireNonNull(desired, "desired") : null;
        this.publisher = publisher;
        this.sampler = sampler;
        this.export = export == null ? MetricsExport.none() : export;
        this.reconcileEligible = reconcileEligible;
        this.actuation = actuation;
    }

    @Scheduled(fixedDelayString = "${tapstate.converge.interval-ms:1000}")
    void schedule() { scan(true); }

    /** Inline without an external lifecycle worker; otherwise dispatch through its bounded queue. */
    void reconcile() { scan(pipelineConvergences != null); }

    private void scan(boolean asynchronous) {
        boolean eligible = PipelineDiagnostics.measure(null, Phase.PIPELINE_ELIGIBILITY, () -> {
            boolean allowed = reconcileEligible.getAsBoolean();
            PipelineDiagnostics.event(allowed ? "member_eligible" : "member_not_eligible");
            return allowed;
        });
        if (!eligible) return;
        if (!scanning.compareAndSet(false, true)) {
            PipelineDiagnostics.measure(null, Phase.PIPELINE_SCAN, () -> {
                PipelineDiagnostics.event("scan_already_in_flight"); return null;
            });
            return;
        }
        List<PendingPeriodic> pendingPeriodic = List.of();
        try {
            boolean prioritizeStarts = asynchronous && scoped != null;
            List<PipelineIntentStore.ScanCandidate> candidates = loadScanCandidates(prioritizeStarts);
            List<String> pipelineIds = candidates.stream().map(PipelineIntentStore.ScanCandidate::pipelineId).toList();
            int size = candidates.size();
            int start = size == 0 ? 0 : Math.floorMod(nextPipeline, size);
            boolean[] periodic = dispatchScanPass(candidates, start, asynchronous, prioritizeStarts);
            if (prioritizeStarts && size > 0) pendingPeriodic = collectDuePeriodic(candidates, periodic);
            nextPipeline = size == 0 ? 0 : (start + 1) % size;
            pruneAfterScan(pipelineIds);
        } finally { scanning.set(false); }
        if (!pendingPeriodic.isEmpty()) dispatchDuePeriodic(pendingPeriodic);
    }

    private List<PipelineIntentStore.ScanCandidate> loadScanCandidates(boolean prioritizeStarts) {
        return PipelineDiagnostics.measure(null, Phase.PIPELINE_SCAN, () -> {
            if (prioritizeStarts) return scoped.intents().scanCandidates();
            Collection<String> ids = scoped == null ? desired.pipelineIds() : scoped.intents().pipelineIds();
            return ids.stream().map(id -> new PipelineIntentStore.ScanCandidate(id, 0)).toList();
        });
    }

    private boolean[] dispatchScanPass(List<PipelineIntentStore.ScanCandidate> candidates, int start,
            boolean asynchronous, boolean prioritizeStarts) {
        int size = candidates.size();
        var periodic = new boolean[size];
        for (int offset = 0; offset < size; offset++) {
            int index = (start + offset) % size;
            var candidate = candidates.get(index);
            if (!asynchronous) passes.runInline(candidate.pipelineId(), () -> reconcilePipeline(candidate));
            else if (!prioritizeStarts) passes.submit(candidate.pipelineId(), () -> reconcilePipeline(candidate));
            else if (dispatchPrioritizedCandidate(candidate)) periodic[index] = true;
        }
        return periodic;
    }

    private boolean dispatchPrioritizedCandidate(PipelineIntentStore.ScanCandidate candidate) {
        if (pipelineConvergences != null && candidate.targetState() == PipelineState.STOPPED) {
            // A blocked intent read belongs to the isolated Stop worker too. The worker
            // still reloads the current intent before admitting any Stop operation.
            if (periodicDue(candidate)) {
                pipelineConvergences.beginStop(candidate.pipelineId(), () -> scheduledStop(candidate));
            }
            return false;
        }
        if (isNewStart(candidate)) {
            passes.submitStart(candidate.pipelineId(), () -> reconcileCurrentPipeline(candidate, false, true));
            return false;
        }
        return true;
    }

    private record PendingPeriodic(int index, PipelineIntentStore.ScanCandidate candidate) {}

    private List<PendingPeriodic> collectDuePeriodic(List<PipelineIntentStore.ScanCandidate> candidates, boolean[] periodic) {
        int size = candidates.size();
        // Keep the next turn across saturated scans, independently of new-start ordering.
        int periodicStart = Math.floorMod(nextPeriodicPipeline.get(), size);
        var duePeriodic = new java.util.ArrayList<PendingPeriodic>();
        for (int offset = 0; offset < size; offset++) {
            int index = (periodicStart + offset) % size;
            if (periodic[index] && periodicDue(candidates.get(index))) {
                duePeriodic.add(new PendingPeriodic(index, candidates.get(index)));
            }
        }
        return duePeriodic;
    }

    private void dispatchDuePeriodic(List<PendingPeriodic> duePeriodic) {
        var batchable = new java.util.ArrayList<PendingPeriodic>(duePeriodic.size());
        for (var pending : duePeriodic) {
            if (pending.candidate().targetState() == PipelineState.RUNNING) {
                batchable.add(pending);
            } else {
                submitPeriodicCandidate(pending, null);
            }
        }
        if (batchable.isEmpty()) return;
        if (batchable.size() < 2 || scoped.observations() == null) {
            submitPeriodicCandidates(batchable, Map.of(), 0L);
            return;
        }
        if (stopped.get()) return;
        if (!periodicPreloadInFlight.compareAndSet(false, true)) {
            if (nanoTime.getAsLong() - periodicPreloadStartedAt > PRELOADED_READING_TTL_NANOS) {
                submitPeriodicCandidates(batchable, Map.of(), 0L);
            }
            return;
        }
        long startedAt = nanoTime.getAsLong();
        periodicPreloadStartedAt = startedAt;
        try {
            periodicPreload.execute(() -> runPeriodicPreload(batchable, startedAt));
        } catch (java.util.concurrent.RejectedExecutionException closed) {
            periodicPreloadInFlight.set(false);
        }
    }

    private void runPeriodicPreload(List<PendingPeriodic> batchable, long startedAt) {
        try {
            if (stopped.get()) return;
            Map<String, Optional<PipelineIntentStore.ActuationReading>> preloaded = preloadPeriodicActuations(batchable);
            if (stopped.get()) return;
            if (nanoTime.getAsLong() - startedAt > PRELOADED_READING_TTL_NANOS) {
                preloaded = Map.of();
            }
            submitPeriodicCandidates(batchable, preloaded, startedAt);
        } finally {
            periodicPreloadInFlight.set(false);
        }
    }

    private void submitPeriodicCandidates(List<PendingPeriodic> pendingList,
            Map<String, Optional<PipelineIntentStore.ActuationReading>> preloaded, long capturedAt) {
        for (var pending : pendingList) {
            String id = pending.candidate().pipelineId();
            PreloadedActuation reading = preloaded.containsKey(id)
                    ? new PreloadedActuation(preloaded.get(id), capturedAt)
                    : null;
            submitPeriodicCandidate(pending, reading);
        }
    }

    private void submitPeriodicCandidate(PendingPeriodic pending, PreloadedActuation reading) {
        var candidate = pending.candidate();
        if (passes.submitPeriodic(candidate.pipelineId(), () -> reconcilePipeline(candidate, reading))) {
            nextPeriodicPipeline.set(pending.index() + 1);
        }
    }

    private void pruneAfterScan(List<String> pipelineIds) {
        var retained = new java.util.HashSet<>(pipelineIds);
        retained.addAll(passes.activePipelines());
        if (pipelineConvergences != null) {
            pipelineConvergences.retain(pipelineIds);
            retained.addAll(pipelineConvergences.pipelineIds());
        }
        // No other scan admits work until this snapshot has been pruned. Workers may only
        // remove their own completed reservation, so an active claim cannot be pruned away.
        runProgress.retainPipelines(retained);
        PipelineDiagnostics.measure(null, Phase.PIPELINE_RETAIN, () -> { retain(List.copyOf(retained)); return null; });
    }

    private boolean periodicDue(PipelineIntentStore.ScanCandidate candidate) {
        var terminal = terminalPasses.get(candidate.pipelineId());
        if (terminal == null) return true;
        // This hint only delays a no-op pass. It never authorizes an operation or replaces
        // fresh admission, scope, claim and write checks when that pass runs.
        if (!terminal.scope().equals(candidate.scope()) || terminal.revision() != candidate.intentRevision()
                || terminal.target() != candidate.targetState()) {
            terminalPasses.remove(candidate.pipelineId(), terminal);
            return true;
        }
        if (terminal.stopped() != null && terminal.release() == null
                && terminal.stopped().status() == TerminalPublication.Status.COMPLETE) return true;
        return scoped.alerts().needsFrequentTerminalSamples(terminal.scope(), terminal.actual())
                || (terminal.stopped() == null && scoped.alerts().hasPendingStoppedAlert(terminal.scope()))
                || nanoTime.getAsLong() - terminal.completedAt() >= TERMINAL_RECHECK_NANOS;
    }

    private void scheduledStop(PipelineIntentStore.ScanCandidate candidate) {
        if (!reconcileEligible.getAsBoolean()) return;
        var hint = terminalPasses.get(candidate.pipelineId());
        if (hint != null && hint.stopped() != null && hint.scope().equals(candidate.scope())
                && hint.revision() == candidate.intentRevision() && !scoped.alerts().needsFrequentTerminalSamples(hint.scope(), hint.actual())
                && checkStopped(candidate.pipelineId(), hint)) return;
        if ((hint == null || hint.stopped() == null) && skipSettledStopWithoutClaim(candidate)) return;
        reconcilePipeline(candidate, true);
    }

    private boolean skipSettledStopWithoutClaim(PipelineIntentStore.ScanCandidate candidate) {
        if (settledStopIdle == null || candidate.targetState() != PipelineState.STOPPED) {
            return false;
        }
        String pipelineId = candidate.pipelineId();
        if (!settledStopLocalIdle(pipelineId, candidate.scope())) return false;
        try {
            return scoped.intents().loadForActuation(pipelineId)
                    .filter(intent -> matchesStopCandidate(candidate, intent))
                    .filter(this::rememberSettledStopWithoutClaim)
                    .isPresent();
        } catch (RuntimeException unavailable) {
            LOG.debug("Settled stop fast-path unavailable for pipeline {}", pipelineId, unavailable);
            return false;
        }
    }

    private static boolean matchesStopCandidate(PipelineIntentStore.ScanCandidate candidate,
            PipelineIntentSnapshot intent) {
        return (candidate.scope() == null || candidate.scope().equals(intent.scope()))
                && (candidate.intentRevision() <= 0 || candidate.intentRevision() == intent.intentRevision());
    }

    private boolean rememberSettledStopWithoutClaim(PipelineIntentSnapshot intent) {
        if (!isSettledStopWithoutClaim(intent)) return false;
        var pipelineId = intent.scope().pipelineId();
        var fresh = new TerminalPass(intent.scope(), intent.intentRevision(),
                PipelineState.STOPPED, PipelineState.STOPPED, nanoTime.getAsLong(), null, null);
        var existing = terminalPasses.get(pipelineId);
        if (existing == null) return terminalPasses.putIfAbsent(pipelineId, fresh) == null;
        return existing.stopped() == null && terminalPasses.replace(pipelineId, existing, fresh);
    }

    private boolean isSettledStopWithoutClaim(PipelineIntentSnapshot intent) {
        if (settledStopIdle == null || !isSettledStopIntent(intent)) return false;
        var scope = intent.scope();
        var pipelineId = scope.pipelineId();
        if (!settledStopLocalIdle(pipelineId, scope)) return false;
        try {
            return settledStopCheckpoint(scope, intent.desired())
                    && settledStopIdle.test(scope)
                    && settledStopLocalIdle(pipelineId, scope);
        } catch (RuntimeException unavailable) {
            LOG.debug("Settled stop fast-path unavailable for pipeline {}", pipelineId, unavailable);
            return false;
        }
    }

    private static boolean isSettledStopIntent(PipelineIntentSnapshot intent) {
        if (intent == null || intent.deleted()) return false;
        var desiredState = intent.desired();
        return desiredState != null && desiredState.targetState() == PipelineState.STOPPED
                && !desiredState.purgeState() && !desiredState.reassemble();
    }

    private boolean settledStopLocalIdle(String pipelineId, PipelineIntentScope scope) {
        return !actuation.hasLocalOwnershipState(pipelineId)
                && (periodicObservations == null || periodicObservations.idle(pipelineId))
                && (scope == null || sampler == null || sampler.idle(scope))
                && (scope == null || !needsStoppedAlertPass(scope));
    }

    private boolean needsStoppedAlertPass(PipelineIntentScope scope) {
        return scoped.alerts().needsFrequentTerminalSamples(scope, PipelineState.STOPPED)
                || scoped.alerts().hasPendingStoppedAlert(scope);
    }

    private boolean settledStopCheckpoint(PipelineIntentScope scope, io.tapstate.core.lifecycle.DesiredState desiredState) {
        if (!(scoped.stores().pipelineStates(scope) instanceof io.tapstate.spi.store.StateStore.StopReservations states)) {
            return false;
        }
        var reading = states.readStop(scope.pipelineId());
        if (reading == null || reading.reservation() != null || reading.checkpoint() == null) return false;
        var checkpoint = reading.checkpoint();
        if (StateJson.parse(checkpoint.stateJson()) != PipelineState.STOPPED
                || desiredState.rebuildOwedAt(checkpoint)) {
            return false;
        }
        return scoped.stores().pipelineObservations(scope).read(scope.pipelineId())
                .filter(observed -> observed.state() == PipelineState.STOPPED
                        && observed.failure() == null && observed.observedAt() != null)
                .isPresent();
    }

    private boolean checkStopped(String pipeline, TerminalPass hint) {
        var evidence = hint.stopped();
        boolean retryRejected = hint.release()==null && evidence.history().status()==TerminalPublication.Status.COMPLETE
                && evidence.alerts().status()==TerminalPublication.Status.FAILED && evidence.alerts().rejectedWithoutAdmission();
        if (evidence.status() == TerminalPublication.Status.FAILED && !retryRejected
                || periodicObservations != null && !periodicObservations.idle(pipeline)) return false;
        try (var local = actuation.enterPass(hint.scope())) {
            if (terminalPasses.get(pipeline) != hint) return false;
            if (!actuation.finishStoppedRelease(pipeline)) return true;
            var release = hint.release();
            if (release != null && release.status() != PipelineActuationOwnership.StopReleaseStatus.CONFIRMED) return false;
            var tenure = release == null ? StoppedTerminalRecheck.Tenure.HELD : StoppedTerminalRecheck.Tenure.ENDED;
            if (!scoped.stoppedRecheck().unchanged(evidence.intent(), evidence.checkpoint(), evidence.claim(), tenure)) return false;
            if(retryRejected){
                if(evidence.history().status()!=TerminalPublication.Status.COMPLETE)return false;
                var retried=evidence.alerts().retryRejected();if(retried==null)return false;
                var repaired=new StoppedEvidence(evidence.intent(),evidence.checkpoint(),evidence.claim(),evidence.history(),retried);
                terminalPasses.replace(pipeline,hint,new TerminalPass(hint.scope(),hint.revision(),hint.target(),hint.actual(),nanoTime.getAsLong(),repaired,null));
                return true;
            }
            if (release == null && evidence.status() == TerminalPublication.Status.COMPLETE) {
                if (periodicObservations != null && !periodicObservations.idle(pipeline)
                        || sampler != null && !sampler.idle(hint.scope()) || !evidence.history().seal()) return false;
                if (!evidence.alerts().seal()) {
                    evidence.history().reopen();
                    return false;
                }
                release = local.relinquishStopped(hint.scope(), evidence.claim());
                if (release == null) {
                    // No release was sent. Let the current tenure accept legitimate work again.
                    evidence.history().reopen();
                    evidence.alerts().reopen();
                    return false;
                }
                if (release.status() == PipelineActuationOwnership.StopReleaseStatus.UNPROVEN) return false;
            }
            terminalPasses.replace(pipeline, hint, hint.checked(nanoTime.getAsLong(), release));
            return true;
        } catch (RuntimeException unavailable) {
            LOG.debug("Could not confirm terminal tenure for pipeline {}", pipeline, unavailable);
            return false;
        }
    }

    private void rememberTerminal(PipelineConvergencePass pass, ConvergeResult result,
            Optional<io.tapstate.core.lifecycle.Observation> projection, LifecycleActuator actuator, RebuildAdmission rebuilds, StoppedEvidence stopped) {
        if (pass == null || result.status() != ConvergeStatus.CONVERGED || projection.isEmpty()
                || result.checkpoint().isEmpty()) return;
        var checkpoint = result.checkpoint().orElseThrow();
        var actual = StateJson.parse(checkpoint.stateJson());
        if (scoped.alerts().needsFrequentTerminalSamples(pass.scope(), actual)) return;
        var intent = pass.intent();
        var desired = intent.desired();
        if (desired.purgeState() || desired.reassemble() && desired.rebuiltAtStateEpoch() == null
                || desired.rebuildOwedAt(checkpoint)
                || projection.orElseThrow().state() != actual) return;
        boolean settled = actual == PipelineState.STOPPED && desired.targetState() == PipelineState.STOPPED;
        var recovery = checkpoint.leaseRecovery();
        if (actual == PipelineState.FAILED && (desired.targetState() == PipelineState.RUNNING
                || desired.targetState() == PipelineState.PAUSED))
            settled = !rebuilds.mayAdmitLater() || recovery != null && recovery.intentRevision() == intent.intentRevision()
                    && recovery.attempts() >= PipelineConverger.MAX_LEASE_RECOVERY_ATTEMPTS;
        if (!settled) return;
        try {
            if (actuator.isCarryingAJob(pass.scope().pipelineId())
                    || pass.state().read(pass.scope().pipelineId()).filter(checkpoint::equals).isEmpty()) return;
            terminalPasses.put(pass.scope().pipelineId(), new TerminalPass(pass.scope(), intent.intentRevision(),
                    desired.targetState(), actual, nanoTime.getAsLong(), stopped, null));
        } catch (TapstateException unavailableHint) {
            // Publication already succeeded. An optional scheduling proof must not replace it
            // with a reconcile failure; without the hint the next tick performs a full pass.
            LOG.debug("Terminal scheduling hint unavailable for pipeline {}", pass.scope().pipelineId());
        }
    }

    static boolean initialClaimMatches(PipelineIntentStore.ScanCandidate candidate, PipelineIntentSnapshot intent) {
        return candidate.pipelineId().equals(intent.scope().pipelineId())
                && candidate.startRevision() > 0 && candidate.startRevision() == candidate.intentRevision()
                && candidate.intentRevision() == intent.intentRevision() && intent.scope().equals(candidate.scope())
                && candidate.targetState() == PipelineState.RUNNING && intent.desired().targetState() == PipelineState.RUNNING;
    }

    private boolean isNewStart(PipelineIntentStore.ScanCandidate candidate) {
        return candidate.startRevision() > attemptedStarts.getOrDefault(candidate.pipelineId(), 0L);
    }

    private Map<String, Optional<PipelineIntentStore.ActuationReading>> preloadPeriodicActuations(
            List<PendingPeriodic> duePeriodic) {
        if (duePeriodic.size() < 2 || scoped.observations() == null) return Map.of();
        var ids = duePeriodic.stream().map(pending -> pending.candidate().pipelineId()).toList();
        try {
            var readings = PipelineDiagnostics.measure(null, Phase.PIPELINE_SCAN,
                    () -> scoped.intents().readForActuation(ids));
            return readings == null ? Map.of() : readings;
        } catch (RuntimeException unavailable) {
            LOG.debug("Batched actuation read unavailable; falling back to per-pipeline reads", unavailable);
            return Map.of();
        }
    }

    private void reconcilePipeline(PipelineIntentStore.ScanCandidate candidate) {
        reconcilePipeline(candidate, false);
    }

    private record PreloadedActuation(Optional<PipelineIntentStore.ActuationReading> reading, long capturedAtNanos) {}

    private void reconcilePipeline(PipelineIntentStore.ScanCandidate candidate, PreloadedActuation preloaded) {
        reconcileCurrentPipeline(candidate, false, false, preloaded);
    }

    private void reconcilePipeline(PipelineIntentStore.ScanCandidate candidate, boolean stopOperation) {
        reconcileCurrentPipeline(candidate, stopOperation);
    }

    private void retain(Collection<String> pipelineIds) {
        // Forget what is kept per pipeline for pipelines that are no longer desired, so a
        // deleted-while-failing pipeline does not leak a counter that nothing will ever clear. Both live
        // here rather than one at each end: it is one question -- which of these still exist -- and an
        // intent is removed only by the reclaim of the pipeline itself, so a merely stopped pipeline keeps
        // its intent and keeps both. The publisher's own account cannot be cleared by whoever deletes the
        // pipeline: the control ring's synchronous surface into the runtime is a closed set, and this set
        // is already crossing once a tick with the same answer in it.
        reconcileFailures.keySet().retainAll(pipelineIds);
        attemptedStarts.keySet().retainAll(pipelineIds);
        waitingStarts.keySet().retainAll(pipelineIds);
        terminalPasses.keySet().retainAll(pipelineIds);
        unavailableObservations.keySet().retainAll(pipelineIds);
        // Same for the claims: a pipeline that is gone still has this member named as its driver until the
        // lease runs out, which delays nothing but reads as an owner over something that no longer exists.
        actuation.retain(pipelineIds);
        // And the rebuilds spent on them, or a pipeline created again under a deleted one's id would start
        // with whatever the deleted one had left of its budget.
        if (scoped == null) converger.retain(pipelineIds);
        else scoped.retainRebuilds().accept(pipelineIds);
        if (scoped != null) {
            alert(() -> scoped.alerts().retain(pipelineIds));
            if (scoped.observations() != null) scoped.observations().retain(pipelineIds);
            if (scoped.writes() != null) scoped.writes().retain(pipelineIds);
        }
        publisher.forgetPipelinesOutside(pipelineIds);
        if (sampler != null) {
            sampler.forgetPipelinesOutside(pipelineIds);
        }
        if (periodicObservations != null) {
            periodicObservations.retain(pipelineIds);
        }
        export.forgetPipelinesOutside(pipelineIds);
    }

    private void reconcileCurrentPipeline(PipelineIntentStore.ScanCandidate candidate, boolean stopOperation) {
        reconcileCurrentPipeline(candidate, stopOperation, false, null);
    }

    private void reconcileCurrentPipeline(PipelineIntentStore.ScanCandidate candidate, boolean stopOperation, boolean initialStart) {
        reconcileCurrentPipeline(candidate, stopOperation, initialStart, null);
    }

    private static final class ReconcileAttempt {
        final PipelineIntentStore.ScanCandidate candidate;
        final String pipelineId;
        final boolean stopOperation;
        final boolean initialStart;
        final boolean refreshTerminal;
        final PreloadedActuation preloadedReading;
        PipelineIntentStore.ActuationReading observationOrigin;
        PipelineConvergencePass pass;
        PipelineActuationOwnership.Pass localPass;
        boolean periodic;
        boolean initialStartAwaitingProof;

        ReconcileAttempt(PipelineIntentStore.ScanCandidate candidate, boolean stopOperation,
                boolean initialStart, boolean refreshTerminal,
                PreloadedActuation preloadedReading) {
            this.candidate = candidate;
            this.pipelineId = candidate.pipelineId();
            this.stopOperation = stopOperation;
            this.initialStart = initialStart;
            this.refreshTerminal = refreshTerminal;
            this.preloadedReading = preloadedReading;
        }
    }

    private void reconcileCurrentPipeline(PipelineIntentStore.ScanCandidate candidate, boolean stopOperation,
            boolean initialStart, PreloadedActuation preloadedReading) {
        String pipelineId = candidate.pipelineId();
        if (!isReconcileEligible(pipelineId, stopOperation)) return;
        var previousTerminal = terminalPasses.remove(pipelineId);
        boolean refreshTerminal = previousTerminal != null && previousTerminal.stopped() != null;
        if (!finishStoppedReleaseIfNeeded(pipelineId)) return;
        if (awaitingInitialAcquisition(candidate, initialStart)) return;
        waitingStarts.remove(pipelineId);
        // Attribute every line logged while reconciling this pipeline to it, so the logs read face can
        // tail per pipeline. Cleared per pipeline so the slot never leaks onto the next one or an idle tick.
        MDC.put(PipelineLogAppender.PIPELINE_ID_MDC_KEY, pipelineId);
        var attempt = new ReconcileAttempt(candidate, stopOperation, initialStart, refreshTerminal, preloadedReading);
        try {
            executeReconcilePass(attempt);
        } catch (RuntimeException e) {
            handleReconcileFailure(attempt, e);
        } finally {
            finishReconcilePass(attempt);
        }
    }

    private boolean isReconcileEligible(String pipelineId, boolean stopOperation) {
        return reconcileEligible.getAsBoolean()
                && (stopOperation || pipelineConvergences == null || !pipelineConvergences.stopping(pipelineId));
    }

    private boolean finishStoppedReleaseIfNeeded(String pipelineId) {
        return scoped == null || scoped.stoppedRecheck() == null || actuation.finishStoppedRelease(pipelineId);
    }

    private boolean awaitingInitialAcquisition(PipelineIntentStore.ScanCandidate candidate, boolean initialStart) {
        return initialStart && candidate.equals(waitingStarts.get(candidate.pipelineId()))
                && actuation.awaitingNextAcquisition(candidate.scope());
    }

    private void executeReconcilePass(ReconcileAttempt attempt) {
        PipelineActuationOwnership.Permit permit = scoped == null
                ? actuation.permit(attempt.pipelineId)
                : resolveScopedPermit(attempt);
        if (permit == null || !permit.granted()) {
            // Another member drives this pipeline. Observe desired and actual; drive neither. Both
            // halves matter: converging here would call the same lifecycle verb a second time --
            // this member is carrying no job, which is exactly the condition the converge side
            // starts one in -- and publishing here would overwrite the driver's observation with
            // this member's own run statistics, which are absent because the run is not here.
            return;
        }
        PipelineConvergencePass originalPass = attempt.pass;
        if (scoped != null) {
            if (!admitStart(originalPass.intent(), true)) return;
            expectingPublication(originalPass);
        }
        LifecycleActuator actuator = scoped == null ? null : scoped.actuators().apply(originalPass);
        RebuildAdmission rebuilds = scoped == null ? null : scoped.rebuilds().apply(originalPass);
        attempt.initialStartAwaitingProof = false;
        ConvergeResult result;
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_CONVERGE)) {
            result = scoped == null
                    ? converger.converge(attempt.pipelineId)
                    : convergeScoped(originalPass, attempt.stopOperation, actuator, rebuilds);
        }
        if (result.status() == ConvergeStatus.RECOVERING) return;
        publishPassOutcome(attempt, result, actuator, rebuilds);
    }

    private PipelineActuationOwnership.Permit resolveScopedPermit(ReconcileAttempt attempt) {
        Optional<PipelineIntentSnapshot> snapshot = readScopedSnapshot(attempt);
        if (snapshot.isEmpty()) {
            snapshot = resolveEmptySnapshot(attempt);
            if (snapshot.isEmpty()) return null;
        }
        var intent = snapshot.orElseThrow();
        if (!attempt.stopOperation && !attempt.refreshTerminal
                && intent.desired() != null && intent.desired().targetState() == PipelineState.STOPPED
                && !intent.deleted() && attempt.pipelineId.equals(intent.scope().pipelineId())) {
            PipelineDiagnostics.intent(intent);
            if (rememberSettledStopWithoutClaim(intent)) return null;
        }
        if (shouldSkipScopedIntent(attempt, intent)) return null;
        return enterScopedPermit(attempt, intent);
    }

    private Optional<PipelineIntentSnapshot> readScopedSnapshot(ReconcileAttempt attempt) {
        if (scoped.observations() == null) {
            return scoped.intents().loadForActuation(attempt.pipelineId);
        }
        var reading = usablePreloadedReading(attempt.preloadedReading)
                ? attempt.preloadedReading.reading()
                : scoped.intents().readForActuation(attempt.pipelineId);
        attempt.observationOrigin = reading.orElse(null);
        return reading.map(PipelineIntentStore.ActuationReading::intent);
    }

    private boolean usablePreloadedReading(PreloadedActuation preloaded) {
        if (preloaded == null || preloaded.reading().isEmpty()) return false;
        if (nanoTime.getAsLong() - preloaded.capturedAtNanos() > PRELOADED_READING_TTL_NANOS) return false;
        var intent = preloaded.reading().orElseThrow().intent();
        var desiredState = intent.desired();
        return desiredState != null
                && !intent.deleted()
                && desiredState.targetState() == PipelineState.RUNNING
                && !desiredState.reassemble()
                && !desiredState.purgeState();
    }

    private Optional<PipelineIntentSnapshot> resolveEmptySnapshot(ReconcileAttempt attempt) {
        if ((attempt.stopOperation || pipelineConvergences == null) && reconcileFirstClear(attempt.pipelineId)) {
            return Optional.empty();
        }
        if (attempt.stopOperation) {
            resumeRebuildIfConfigured(attempt.pipelineId);
            return Optional.empty();
        }
        var pendingStart = loadPendingStart(attempt.pipelineId);
        if (pendingStart.isEmpty()) {
            resumeRebuildIfConfigured(attempt.pipelineId);
            return Optional.empty();
        }
        return preparePendingStart(attempt, pendingStart.orElseThrow());
    }

    private void resumeRebuildIfConfigured(String pipelineId) {
        if (scoped.resumeRebuild() != null && !scoped.intents().hasStartRefusal(pipelineId)) {
            scoped.resumeRebuild().accept(pipelineId);
        }
    }

    private Optional<PipelineIntentStore.PendingStart> loadPendingStart(String pipelineId) {
        if (scoped.prepareStart() == null) return Optional.empty();
        return runProgress.tracksTaskAttempts()
                ? scoped.intents().pendingStartForActuation(pipelineId)
                : scoped.intents().pendingStart(pipelineId);
    }

    private Optional<PipelineIntentSnapshot> preparePendingStart(ReconcileAttempt attempt,
            PipelineIntentStore.PendingStart pending) {
        if (pending.rejection() != null) {
            runProgress.rejectedStart(pending.intent(), pending.rejection().code().code(), pending.rejection().at());
            return Optional.empty();
        }
        runProgress.requested(pending.intent());
        MDC.put(io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY,
                Long.toString(pending.intent().scope().stateGeneration()));
        PipelineDiagnostics.intent(pending.intent());
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_PREPARATION)) {
            if (!prepareStart(pending)) return Optional.empty();
        }
        return reloadPreparedSnapshot(attempt, pending.intent());
    }

    private Optional<PipelineIntentSnapshot> reloadPreparedSnapshot(ReconcileAttempt attempt,
            PipelineIntentSnapshot expected) {
        if (scoped.observations() == null) {
            return PipelineDiagnostics.measure(attempt.pipelineId, Phase.PIPELINE_INTENT,
                    () -> scoped.intents().loadForActuation(attempt.pipelineId).filter(expected::equals));
        }
        var reading = PipelineDiagnostics.measure(attempt.pipelineId, Phase.PIPELINE_INTENT,
                () -> scoped.intents().readForActuation(attempt.pipelineId)
                        .filter(value -> expected.equals(value.intent())));
        attempt.observationOrigin = reading.orElse(null);
        return reading.map(PipelineIntentStore.ActuationReading::intent);
    }

    private boolean shouldSkipScopedIntent(ReconcileAttempt attempt, PipelineIntentSnapshot intent) {
        if (attempt.stopOperation && (intent.desired() == null
                || intent.desired().targetState() != PipelineState.STOPPED)) return true;
        PipelineDiagnostics.intent(intent);
        if (intent.deleted()) return true;
        if (!attempt.pipelineId.equals(intent.scope().pipelineId())) {
            throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        }
        if (!attempt.stopOperation && pipelineConvergences != null
                && intent.desired().targetState() == PipelineState.STOPPED) {
            pipelineConvergences.beginStop(attempt.pipelineId, () -> reconcilePipeline(attempt.candidate, true));
            return true;
        }
        return false;
    }

    private PipelineActuationOwnership.Permit enterScopedPermit(ReconcileAttempt attempt,
            PipelineIntentSnapshot intent) {
        MDC.put(io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY,
                Long.toString(intent.scope().stateGeneration()));
        PipelineActuationOwnership.Permit permit;
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_CLAIM)) {
            boolean priority = attempt.initialStart && isNewStart(attempt.candidate)
                    && initialClaimMatches(attempt.candidate, intent);
            permit = priority ? actuation.permit(intent.scope(), true) : actuation.permit(intent.scope());
            if (priority && !permit.granted() && actuation.awaitingNextAcquisition(intent.scope())) {
                waitingStarts.put(attempt.pipelineId, attempt.candidate);
            }
        }
        if (permit.granted()) {
            recordGrantedScopedPass(attempt, intent, permit);
        }
        return permit;
    }

    private void recordGrantedScopedPass(ReconcileAttempt attempt, PipelineIntentSnapshot intent,
            PipelineActuationOwnership.Permit permit) {
        if (attempt.candidate.startRevision() != 0 && intent.intentRevision() == attempt.candidate.startRevision()
                && intent.desired().targetState() == PipelineState.RUNNING) {
            attempt.initialStartAwaitingProof = isNewStart(attempt.candidate);
            attemptedStarts.merge(attempt.pipelineId, attempt.candidate.startRevision(), Math::max);
        }
        attempt.localPass = Objects.requireNonNull(actuation.enterPass(intent.scope()), "local convergence pass");
        attempt.pass = new PipelineConvergencePass(intent, permit.claim(),
                scoped.stores(), scoped.requireActive(), this::expectingPublication);
        runProgress.requested(attempt.pass.intent());
        runProgress.observeTransitions(attempt.pass.intent(), attempt.pass.metricState());
        actuation.renewalFailure(attempt.pass.scope(), permit.claim()).ifPresent(attempt.pass::renewalFailed);
    }

    private void publishPassOutcome(ReconcileAttempt attempt, ConvergeResult result,
            LifecycleActuator actuator, RebuildAdmission rebuilds) {
        if (periodicObservations != null && result.status() == ConvergeStatus.CONVERGED
                && result.checkpoint().filter(checkpoint ->
                        StateJson.parse(checkpoint.stateJson()) == PipelineState.RUNNING).isPresent()) {
            var observedPass = Objects.requireNonNull(attempt.pass);
            var original = observedPass.claim();
            var checkpoint = result.checkpoint().orElseThrow();
            // The worker owns observations only, never the local lifecycle pass.
            attempt.periodic = true;
            var config = attempt.observationOrigin;
            periodicObservations.offer(attempt.pipelineId,
                    new ObservationVersion(observedPass.intent(), original, checkpoint),
                    admitted -> publishPeriodicObservation(observedPass, original, checkpoint, config, admitted));
            reconcileFailures.remove(attempt.pipelineId);
            return;
        }
        discardPeriodic(attempt.pipelineId);
        ObservationFailure failure;
        if (result.status() == ConvergeStatus.FAILED) {
            // Only the winning transition logs and counts a new failure.
            failure = failedObservation(attempt.pipelineId, result);
        } else if (result.status() == ConvergeStatus.STOP_PENDING && result.failure().isPresent()) {
            failure = failureProjection(attempt.pipelineId,
                    new FailureFact(result.failure().orElseThrow(), result.diagnostic(), result.publicFailure()));
        } else {
            failure = null;
        }
        PipelineConvergencePass sampledPass = attempt.pass;
        var config = attempt.observationOrigin;
        writeObservationNow(attempt.pipelineId, () -> publishObservation(attempt.pipelineId, sampledPass,
                result, config, failure, actuator, rebuilds, attempt.refreshTerminal));
        // A clean pass ends the failure streak; the next throw starts counting from one again.
        reconcileFailures.remove(attempt.pipelineId);
    }

    private void handleReconcileFailure(ReconcileAttempt attempt, RuntimeException e) {
        PipelineDiagnostics.failed(e);
        if (attempt.initialStartAwaitingProof && e instanceof TapstateException failure
                && failure.code() == IoError.STORE_UNAVAILABLE) {
            attemptedStarts.remove(attempt.pipelineId, attempt.candidate.startRevision());
        }
        discardPeriodic(attempt.pipelineId);
        PipelineConvergencePass failedPass = attempt.pass;
        if (scoped != null) alert(() -> scoped.alerts().unavailable(failedPass));
        // A pass that keeps throwing never reaches publish(), so the read face would stay empty and a
        // permanently broken pipeline would look identical to a slow one. Count the consecutive
        // failures and publish them as an error observation so the failure is observable, not just
        // logged. Isolate this pipeline: one bad pipeline must not starve the rest of the pass.
        PipelineIntentScope failedScope = failedPass == null ? null : failedPass.scope();
        FailureStreak previous = reconcileFailures.get(attempt.pipelineId);
        long failures = previous != null && Objects.equals(previous.scope(), failedScope) ? previous.count() + 1 : 1;
        reconcileFailures.put(attempt.pipelineId, new FailureStreak(failedScope, failures));
        LOG.warn("Reconcile pass for pipeline {} failed {} time(s) in a row; retrying on the next tick",
                attempt.pipelineId, failures, e);
        publishReconcileFailureSafely(attempt.pipelineId, failedPass, failures);
    }

    private void publishReconcileFailureSafely(String pipelineId, PipelineConvergencePass failedPass, long failures) {
        try {
            if (scoped == null) publisher.publishReconcileFailure(pipelineId, failures);
            else if (failedPass != null) writeObservationNow(pipelineId, () -> publisher.publishReconcileFailureScoped(
                    failedPass.scope(), failedPass.state(), failedPass.observationSample(), failures));
        } catch (RuntimeException unpublishable) {
            // The read face is unreachable too (e.g. the same store backs both), so nothing can be
            // surfaced this tick; the warning above is the only record.
            LOG.warn("Could not publish the reconcile failure for pipeline {}", pipelineId, unpublishable);
        }
    }

    private void finishReconcilePass(ReconcileAttempt attempt) {
        if (!attempt.periodic) discardPeriodic(attempt.pipelineId);
        if (attempt.localPass != null) attempt.localPass.close();
        MDC.remove(io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY);
        MDC.remove(PipelineLogAppender.PIPELINE_ID_MDC_KEY);
    }

    private ConvergeResult convergeScoped(PipelineConvergencePass pass, boolean stopOperation,
            LifecycleActuator actuator, RebuildAdmission rebuilds) {
        String pipelineId = pass.scope().pipelineId();
        var state = pass.state();
        Consumer<String> beforeCompletion = ignored -> {
            discardPeriodic(pipelineId);
            if (scoped.writes() != null) {
                scoped.writes().offerTerminalNodeHistory(pass.scope(), pass.claim(), pass.guardOriginal(pass.claim()));
            }
            writeObservationNow(pipelineId, () -> publisher.publishScoped(pass.scope(),
                    pass.state(), pass.observationSample(), null)
                    .ifPresent(observed -> runProgress.observation(pass.intent(), pass.claim(), observed)));
        };
        BooleanSupplier currentIntent = () -> currentIntent(pass);
        pass.verifyIntentWith(currentIntent);
        Function<FailureFact, ObservationFailure> projectFailure = fact -> failureProjection(pipelineId, fact);
        if (!durableStopCompletion) {
            return converger.convergeScoped(pass.intent(), state, actuator, rebuilds, beforeCompletion, currentIntent,
                    stopOperation, projectFailure);
        }
        return converger.convergeScoped(pass.intent(), state, actuator, rebuilds, beforeCompletion, currentIntent,
                stopOperation, projectFailure, scoped.intents().guardedBy(pass.guardOriginal(pass.claim())));
    }

    private void expectingPublication(PipelineConvergencePass pass) {
        if (scoped.writes() != null && scoped.stoppedRecheck() != null) scoped.writes().expecting(pass);
        alert(() -> scoped.alerts().expecting(pass));
    }

    private void writeObservationNow(String pipelineId, Runnable publication) {
        if (scoped != null && scoped.writes() != null) scoped.writes().now(pipelineId, publication);
        else publication.run();
    }

    private void publishObservation(String pipelineId, PipelineConvergencePass pass, ConvergeResult result,
            PipelineIntentStore.ActuationReading config, ObservationFailure failure,
            LifecycleActuator actuator, RebuildAdmission rebuilds, boolean refreshTerminal) {
        Optional<ObservationPublisher.Publication> publication;
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_PUBLISH)) {
            publication = publishObservationReading(pipelineId, pass, result, config, failure, actuator, refreshTerminal);
        }
        StoppedEvidence evidence = null;
        if (publication.isPresent()) {
            var reading = publication.orElseThrow();
            var published = reading.observation();
            if (pass != null) runProgress.observation(pass.intent(), pass.claim(), published);
            PipelineDiagnostics.event("observation_" + published.state().name());
            if (pass == null) {
                if (reading.measured()) sample(reading, null);
            } else if (canSettleStopped(pass, result, published)) {
                evidence = recordStoppedEvidence(pipelineId, pass, result, reading);
            } else {
                notifyObservation(pass, result, reading);
            }
            if (reading.measured()) export(published);
        }
        if (pass != null) rememberTerminal(pass, result, publication.map(ObservationPublisher.Publication::observation),
                actuator, rebuilds, evidence);
    }

    private Optional<ObservationPublisher.Publication> publishObservationReading(String pipelineId, PipelineConvergencePass pass,
            ConvergeResult result, PipelineIntentStore.ActuationReading config, ObservationFailure failure,
            LifecycleActuator actuator, boolean refreshTerminal) {
        var actual = result.checkpoint().map(checkpoint -> StateJson.parse(checkpoint.stateJson())).orElse(null);
        if (scoped == null) return publisher.publish(pipelineId, failure)
                .map(value -> new ObservationPublisher.Publication(value, true));
        if (result.status() == ConvergeStatus.STOP_PENDING && failure != null) {
            if (scoped.observations() != null) scoped.observations().forget(pipelineId);
            return publisher.publishStopRefusalScoped(pass.scope(), result.checkpoint().orElseThrow(),
                    pass.state(), pass.observationSample(), failure);
        }
        boolean terminal = actual == PipelineState.STOPPED || actual == PipelineState.FAILED;
        if (scoped.observations() != null) {
            if (!terminal) return scoped.observations().publish(publisher, pass, result, config, failure);
            scoped.observations().forget(pipelineId);
        }
        boolean allowTerminalReuse = !finalStopSample(pass, actual) && !refreshTerminal
                && !scoped.alerts().needsFreshTerminalMetrics(pass.scope());
        var stoppedDelivery = actual == PipelineState.STOPPED ? actuator.stoppedDelivery().orElse(null) : null;
        return publishScopedObservation(pass, result, failure, allowTerminalReuse, stoppedDelivery);
    }

    private boolean finalStopSample(PipelineConvergencePass pass, PipelineState actual) {
        if (actual != PipelineState.STOPPED || scoped.stoppedRecheck() == null || pass == null) return false;
        var desired = pass.intent().desired();
        return desired.targetState() == PipelineState.STOPPED && !desired.purgeState() && !desired.reassemble();
    }

    private StoppedEvidence recordStoppedEvidence(String pipelineId, PipelineConvergencePass pass, ConvergeResult result,
            ObservationPublisher.Publication reading) {
        var published = reading.observation();
        var checkpoint = result.checkpoint().orElseThrow();
        var terminal = TerminalPublication.from(pass, checkpoint.epoch(), published);
        scoped.observations().terminal(terminal);
        var alertReceipt = TerminalPublication.failed();
        try {
            alertReceipt = scoped.alerts().terminalPublished(pass, terminal, published, result.failure().orElse(null), reading.measured());
        } catch (RuntimeException unavailable) {
            LOG.warn("Could not submit the final alert sample for pipeline {}", pipelineId);
        }
        var sample = reading.measured() && sampler != null ? RateSampler.sampleOf(published, reading.startupEvidence()) : null;
        var history = sample == null ? null : new ProcessObservationWriter.History(sample,
                remaining -> pass.rateHistory(remaining).append(sample));
        var historyReceipt = scoped.writes().terminalHistory(terminal,
                history == null ? null : history.guardedBy(pass.guardOriginal(pass.claim())));
        return new StoppedEvidence(pass.intent(), checkpoint, pass.claim(), historyReceipt, alertReceipt);
    }

    private void notifyObservation(PipelineConvergencePass pass, ConvergeResult result, ObservationPublisher.Publication reading) {
        var published = reading.observation();
        if (scoped != null) alert(() -> scoped.alerts().published(pass, published, result.failure().orElse(null), reading.measured()));
        if (!reading.measured()) return;
        if (scoped == null || scoped.writes() == null) {
            sample(reading, pass);
        } else {
            var history = history(reading, pass);
            if (history != null) scoped.writes().offerHistory(history.guardedBy(pass.guardOriginal(pass.claim())));
        }
    }

    private Optional<ObservationPublisher.Publication> publishScopedObservation(PipelineConvergencePass pass,
            ConvergeResult result, ObservationFailure failure, boolean allowTerminalReuse, DeliveryReading stoppedDelivery) {
        var observations = pass.observationSample();
        try {
            return stoppedDelivery == null
                    ? publisher.publishScopedReading(pass.scope(), pass.state(), observations, failure, allowTerminalReuse)
                    : publisher.publishScopedReading(pass.scope(), pass.state(), observations, failure, allowTerminalReuse, stoppedDelivery);
        } catch (TapstateException unavailable) {
            if (unavailable.code() != IoError.WORKLOAD_CLAIM_FENCED || failure != null
                    || !settledStop(pass, result) || !currentIntent(pass)) throw unavailable;
            // A stopped reader's old capture can be retired while its checkpoint and execution are still current.
            var stopped = observations.republishStopped(result.checkpoint().orElseThrow()).orElseThrow(() -> unavailable);
            return currentIntent(pass) ? Optional.of(new ObservationPublisher.Publication(stopped, false)) : Optional.empty();
        }
    }

    private boolean currentIntent(PipelineConvergencePass pass) {
        return scoped.intents().loadForActuation(pass.scope().pipelineId()).filter(pass.intent()::equals).isPresent();
    }

    private static boolean settledStop(PipelineConvergencePass pass, ConvergeResult result) {
        if (result.status() != ConvergeStatus.CONVERGED || result.checkpoint().isEmpty()) return false;
        var desired = pass.intent().desired();
        var checkpoint = result.checkpoint().orElseThrow();
        return StateJson.parse(checkpoint.stateJson()) == PipelineState.STOPPED && desired.targetState() == PipelineState.STOPPED
                && !desired.purgeState() && !desired.reassemble() && !desired.rebuildOwedAt(checkpoint);
    }

    private boolean canSettleStopped(PipelineConvergencePass pass, ConvergeResult result, Observation observation) {
        return pass != null && scoped.stoppedRecheck() != null && scoped.writes() != null && scoped.observations() != null
                && observation.state() == PipelineState.STOPPED && settledStop(pass, result)
                && !scoped.alerts().needsFrequentTerminalSamples(pass.scope(), observation.state())
                && (periodicObservations == null || periodicObservations.idle(pass.scope().pipelineId()))
                && (sampler == null || sampler.idle(pass.scope()));
    }

    private ObservationFailure failureProjection(String pipelineId, FailureFact fact) {
        var primary = PipelineFailures.of(pipelineId, fact.cause(), fact.diagnostic(), fact.publicFailure());
        var safeParams = new java.util.LinkedHashMap<String, String>();
        primary.params().forEach((name, value) -> safeParams.put(name,
                SecretRedactor.redactConnectionDiagnostic(failureRedactor.redactLog(value), List.of())));
        return new ObservationFailure(primary.code(), safeParams, primary.diagnostic());
    }

    private ObservationFailure failedObservation(String pipelineId, ConvergeResult result) {
        var original = result.failure().orElse(null);
        var failure = original == null ? PipelineFailures.of(pipelineId, null, result.diagnostic(), result.publicFailure())
                : failureProjection(pipelineId, new FailureFact(original, result.diagnostic(), result.publicFailure()));
        var logDiagnostic = original == null ? failure.diagnostic()
                : io.tapstate.core.logging.FailureLogSnapshot.of(new io.tapstate.core.common.FailureFact(
                        original, failure.diagnostic(), result.publicFailure()));
        if (PipelineFailures.isCoded(original) && !logDiagnostic.containsKey("code")) {
            // The current coded primary is an observed fact, even when no connector was opened.
            var fields = new java.util.LinkedHashMap<String, Object>(logDiagnostic);
            fields.put("code", failure.code());
            fields.put("codeSource", io.tapstate.core.common.DiagnosticCodeSource.TAPSTATE_STANDARD);
            fields.put("params", failure.params());
            var rendered = io.tapstate.messages.MessageCatalog.bundled().render(failure.code(),
                    new java.util.LinkedHashMap<String, Object>(failure.params()));
            fields.put("message", rendered.message());
            if (rendered.solution() != null && !rendered.solution().isBlank()) fields.put("solution", rendered.solution());
            logDiagnostic = io.tapstate.core.logging.LogDiagnosticProjection.fit(fields);
        }
        var logParams = PipelineFailures.isCoded(original) ? failure.params()
                : Map.of("pipeline", pipelineId, "cause", original == null ? "unknown" : original.getClass().getName());
        LOG.atError().addKeyValue("diagnostic", logDiagnostic)
                .log("Pipeline {} entered FAILED [{}]: {}", pipelineId, failure.code(), logParams);
        return failure;
    }

    private void discardPeriodic(String pipelineId) {
        if (periodicObservations != null) {
            periodicObservations.discard(pipelineId);
            if (scoped.observations() != null) scoped.observations().forget(pipelineId);
        }
    }

    // The same metric callbacks also serve lifecycle and final observations. Only a synchronous
    // periodic measurement has a ticket, and its deferred writes retain their own fences.
    static <T> T measurePeriodic(String pipelineId, Runnable requireCurrentTicket, Supplier<T> measurement) {
        return PeriodicReading.measure(requireCurrentTicket,
                () -> PipelineDiagnostics.measure(pipelineId, Phase.PIPELINE_SAMPLE, measurement));
    }

    static void checkInterruptedPeriodicReading() {
        PeriodicReading.checkInterrupted();
    }

    // An interrupted submitter can enqueue a local Jet lookup without starting a coordinator worker.
    // Recheck at each read because shutdown can revoke the sample between two measurements.
    static <T> Function<String, T> jetReading(Function<String, T> read) {
        return id -> {
            checkInterruptedPeriodicReading();
            return read.apply(id);
        };
    }

    private void publishPeriodicObservation(PipelineConvergencePass pass, WorkloadClaimFence original,
            CheckpointDoc checkpoint, PipelineIntentStore.ActuationReading config, BooleanSupplier admitted) {
        var scope = pass.scope();
        String pipelineId = scope.pipelineId();
        MDC.put(PipelineLogAppender.PIPELINE_ID_MDC_KEY, pipelineId);
        MDC.put(io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY,
                Long.toString(scope.stateGeneration()));
        try {
            BooleanSupplier current = () -> {
                if (!admitted.getAsBoolean()) return false;
                return reconcileEligible.getAsBoolean()
                        && scoped.intents().loadForActuation(pipelineId).filter(pass.intent()::equals).isPresent()
                        && pass.state().read(pipelineId).filter(checkpoint::equals).isPresent()
                        && actuation.proveObservationClaim(scope, original) && admitted.getAsBoolean();
            };
            Runnable requireCurrentTicket = () -> {
                if (!admitted.getAsBoolean()) throw ThreeLayerStorePort.refused();
            };
            var observation = scoped.stores().pipelineObservations(scope, original, () -> {
                scoped.requireActive().run();
                requireCurrentTicket.run();
            });
            var stage = scoped.writes() == null ? null : scoped.writes().stage(pass);
            UnaryOperator<ObservationStore> deferred = stage == null ? null
                    : store -> stage.wrap(NativeObservationSampling.guarded(store, () -> {
                        if (!current.getAsBoolean()) throw ThreeLayerStorePort.refused();
                    }));
            if (deferred != null && scoped.observations() != null) {
                var execution = new ExecutionFence(scope, original);
                observation = NativeObservationSampling.guarded(observation,
                        () -> scoped.observations().requireExecution(pass, execution));
            }
            var destination = deferred == null ? observation : deferred.apply(observation);
            var projection = measurePeriodic(pipelineId, requireCurrentTicket, () -> {
                if (stage != null) stage.diagnosticSampleId = PipelineDiagnostics.currentPassId();
                return scoped.observations() == null
                        ? publisher.publishRunningScoped(scope, checkpoint, destination, current, pass.metricState())
                        : scoped.observations().publishRunning(publisher, pass, checkpoint, config, current,
                                requireCurrentTicket, () -> publisher.publishRunningScoped(scope, checkpoint, destination, current, pass.metricState()), deferred);
            });
            projection.ifPresent(reading -> {
                if (stage == null) {
                    periodicCommitted(pass, original, checkpoint, reading, admitted, current);
                } else {
                    scoped.writes().submit(stage, () -> {
                        if (scoped.observations() != null) scoped.observations().recordPublishedRunning(pass, checkpoint);
                        periodicCommitted(pass, original, checkpoint, reading, admitted, current);
                    }, history(reading, pass), () -> alert(() -> scoped.alerts().unavailableIfExpected(pass)));
                }
            });
        } catch (RuntimeException unavailable) {
            // A failed measurement is not a new state reading. The last successful frame ages normally.
            if (admitted.getAsBoolean() && !scope.equals(unavailableObservations.put(pipelineId, scope))) {
                LOG.warn("Could not publish periodic observation for pipeline {}", pipelineId, unavailable);
            } else {
                LOG.debug("Periodic observation was refused or remains unavailable for pipeline {}", pipelineId, unavailable);
            }
        } finally {
            MDC.remove(io.tapstate.core.logging.PipelineAttribution.STATE_GENERATION_MDC_KEY);
            MDC.remove(PipelineLogAppender.PIPELINE_ID_MDC_KEY);
        }
    }

    private void periodicCommitted(PipelineConvergencePass pass, WorkloadClaimFence original, CheckpointDoc checkpoint,
            ObservationPublisher.Publication reading,
            BooleanSupplier admitted, BooleanSupplier current) {
        var published = reading.observation();
        runProgress.observation(pass.intent(), original, published);
        String pipelineId = pass.scope().pipelineId();
        if (unavailableObservations.remove(pipelineId, pass.scope())) {
            LOG.info("Periodic observation publication recovered for pipeline {}", pipelineId);
        }
        // The measurement worker can have already retired. The original checkpoint still fences this frame.
        BooleanSupplier alertCurrent = () -> {
            if (!admitted.getAsBoolean()) return false;
            return pass.state().read(pipelineId).filter(checkpoint::equals).isPresent() && admitted.getAsBoolean();
        };
        alert(() -> scoped.alerts().publishedPeriodic(pass, published, alertCurrent));
        if (scoped.writes() == null) {
            sample(reading, pass);
        } else if (reading.measured() && published.state() == PipelineState.RUNNING) {
            scoped.writes().offerNodeHistory(pass.scope(), original, published.observedAt(), pass.guardOriginal(original));
        }
        if (current.getAsBoolean()) export(published, admitted);
    }

    private ProcessObservationWriter.History history(ObservationPublisher.Publication reading, PipelineConvergencePass pass) {
        if (sampler == null) return null;
        var sample = RateSampler.sampleOf(reading.observation(), reading.startupEvidence());
        if (sample == null) return null;
        // The last confirmed reading cannot be sampled again after this execution stops.
        if (reading.observation().state() == PipelineState.STOPPED && reading.startupEvidence() != null) {
            return new ProcessObservationWriter.History(sample, remaining -> pass.rateHistory(remaining).append(sample));
        }
        return new ProcessObservationWriter.History(sample, remaining ->
                sampler.offerPrepared(sample, pass.scope(), pass.rateHistory(remaining)));
    }

    void stopForShutdown() {
        stopped.set(true);
        periodicPreload.shutdownNow();
        passes.stop();
    }
    void awaitStopped(long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining > 0L) {
            try {
                periodicPreload.awaitTermination(remaining, java.util.concurrent.TimeUnit.NANOSECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        passes.awaitStopped(deadline);
    }
    @Override public void close() {
        stopped.set(true);
        periodicPreload.shutdownNow();
        passes.close();
    }

    private boolean admitStart(PipelineIntentSnapshot intent, boolean prepared) {
        var admission = intent.startAdmission();
        if (admission == null || admission.phase() == StartAdmission.Phase.EFFECTS_POSSIBLE) return true;
        if (admission.phase() == StartAdmission.Phase.REFUSED || startAdmissionCheck == null) return false;
        scoped.requireActive().run();
        var refusal = startAdmissionCheck.apply(intent);
        if (refusal.isPresent()) {
            var diagnosis = refusal.orElseThrow();
            if (scoped.intents().refuseStartBeforeEffects(intent, diagnosis)) {
                runProgress.rejectedStart(intent, diagnosis.code(), java.time.Instant.now());
            }
            return false;
        }
        // Issuance for a deferred start advances this phase in the same CONFIG transaction.
        return !prepared || scoped.intents().admitStartEffects(intent);
    }

    private boolean prepareStart(PipelineIntentStore.PendingStart pending) {
        if (!admitStart(pending.intent(), false)) return false;
        try {
            scoped.requireActive().run();
            scoped.prepareStart().accept(pending);
            return true;
        } catch (TapstateException failure) {
            if (!(failure.code() instanceof IoError error) || (error != IoError.DOCUMENT_UNREADABLE
                    && error != IoError.PIPELINE_STATE_REBUILD_REQUIRED && error != IoError.PIPELINE_INTENT_FENCED)) throw failure;
            if (runProgress.tracksTaskAttempts()) {
                scoped.intents().recordStartFailure(pending, error, failure.args())
                        .ifPresent(rejection -> runProgress.rejectedStart(pending.intent(), rejection.code().code(), rejection.at()));
            } else {
                scoped.intents().failStart(pending, error, failure.args());
            }
            return false;
        }
    }

    private boolean reconcileFirstClear(String pipelineId) {
        var pending = scoped.intents().pendingFirstClear(pipelineId);
        if (pending.isEmpty()) return false;
        var clear = pending.orElseThrow();
        var original = clear.intent();
        try (var local = actuation.enterPass(original.scope())) {
            if (clear.issued()) {
                scoped.intents().guardedBy(scoped.requireActive()).completeFirstClear(original, false);
                return true;
            }
            boolean cacheAbsent = true;
            try {
                scoped.stores().requireUnpreparedPipelineAbsent(original.scope(), scoped.requireActive());
            } catch (TapstateException unavailable) {
                if (unavailable.code() != IoError.PIPELINE_STATE_REBUILD_REQUIRED
                        && unavailable.code() != IoError.DOCUMENT_UNREADABLE) throw unavailable;
                cacheAbsent = false;
            }
            scoped.intents().guardedBy(scoped.requireActive()).completeFirstClear(original, cacheAbsent);
        }
        return true;
    }

    private void alert(Runnable action) {
        try (var timing = PipelineDiagnostics.phase(Phase.PIPELINE_ALERTS)) { action.run(); }
        catch (RuntimeException unavailable) { LOG.warn("Alert collection is degraded for this convergence pass"); }
    }

    /**
     * Offers the facts just published to the export, which holds them for whatever backend it carries them
     * to. The same facts the observation was stored from, offered after it: the two projections read one
     * measurement, and neither reads the other. A backend that refuses is the export's to report; it does
     * not fail the pass that measured.
     */
    private void export(Observation published) {
        try {
            export.offer(published.pipelineId(), published.state(), published.observedAt(), published.facts());
        } catch (RuntimeException unexported) {
            LOG.warn("Could not offer the facts of pipeline {} for export", published.pipelineId(), unexported);
        }
    }

    private void export(Observation published, BooleanSupplier admitted) {
        try {
            export.offerIfCurrent(published.pipelineId(), published.state(), published.observedAt(),
                    published.facts(), admitted);
        } catch (RuntimeException unexported) {
            LOG.warn("Could not offer the facts of pipeline {} for export", published.pipelineId(), unexported);
        }
    }

    /**
     * Takes a sample off exactly what was published, at the time it was published, so the history and the
     * latest state never describe different passes of the run. The observation is the contract and the
     * history a record kept beside it: a history that cannot be written must not cost a pipeline the read
     * face that says it is alive at all.
     */
    private void sample(ObservationPublisher.Publication reading, PipelineConvergencePass pass) {
        if (sampler == null) {
            return;
        }
        try {
            if (pass == null) {
                sampler.offer(reading.observation());
            } else if (reading.startupEvidence() == null) {
                sampler.offer(reading.observation(), pass.scope(), pass.rateHistory());
            } else {
                var sample = RateSampler.sampleOf(reading.observation(), reading.startupEvidence());
                if (sample != null) {
                    if (reading.observation().state() == PipelineState.STOPPED) pass.rateHistory().append(sample);
                    else sampler.offerPrepared(sample, pass.scope(), pass.rateHistory());
                }
            }
        } catch (RuntimeException unsampled) {
            LOG.warn("Could not sample the history of pipeline {}", reading.observation().pipelineId(), unsampled);
        }
    }
}
