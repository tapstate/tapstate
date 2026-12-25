package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoCacheDomain.PipelineTerminalAnalytics;
import io.tapstate.adapters.mongostore.MongoCachePipelineRunProgressStore.Execution;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.lifecycle.PipelineRunProgress;
import io.tapstate.core.lifecycle.PipelineRunStage;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.runtime.srs.ChangeStreamReadyObserver;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.PipelineRunAttempt.Terminal;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Bounded background writes at lifecycle and sampling boundaries, with the original writer fence. */
final class NativePipelineRunProgressPublisher implements PipelineRunProgressEvents, AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(NativePipelineRunProgressPublisher.class);
    private record EventKey(PipelineIntentScope scope, WorkloadClaimFence claim, Object fact) {}
    private record RunningKey(PipelineIntentScope scope, WorkloadClaimFence claim, long revision, java.util.UUID attempt) {}
    private record BindingKey(PipelineIntentScope scope, WorkloadClaimFence claim) {}
    private record Binding(long startRevision, PipelineRunProgress.Mode mode, Instant planReady, Instant connectorsReady) {
        PipelineRunProgress applyTo(PipelineRunProgress progress, boolean terminal) {
            var current = terminal ? progress : progress.beginExecution(mode);
            return current
                    .reach(PipelineRunStage.EXECUTION_PLAN_PREPARED, planReady)
                    .reach(PipelineRunStage.CONNECTORS_READY, connectorsReady);
        }
    }
    private static final int MAX_RETAINED = 2048;
    private static final String UNKNOWN = "unknown";
    private static final String STARTING = "starting";
    private static final String FAILURE_PHASE = "failure_phase";

    private final MongoCacheDomain cache;
    private final CacheBusinessScope scope;
    private final PipelineIntentStore intents;
    private final Runnable active;
    private final HazelcastInstance member;
    private final Engine engine;
    private final ChangeStreamReadyObserver cdcObserver = new ChangeStreamReadyObserver() {
        @Override public boolean ready(Object identity, long job, long execution, Instant at) {
            return cdcReady(identity, job, execution, null, at);
        }

        @Override public boolean ready(Object identity, long job, long execution, String stream, Instant at) {
            return cdcReady(identity, job, execution, stream, at);
        }
    };
    private final ScheduledThreadPoolExecutor writer = new ScheduledThreadPoolExecutor(1,
            Thread.ofPlatform().daemon().name("tapstate-run-progress").factory());
    private final Semaphore slots = new Semaphore(256);
    private final Set<Object> pending = ConcurrentHashMap.newKeySet();
    // Repeated RUNNING samples must not compete with other pipelines for the milestone cache.
    private final Map<String, RunningKey> reportedRunning = new ConcurrentHashMap<>();
    private final LinkedHashMap<Object, Boolean> recorded = new LinkedHashMap<>(128, 0.75f, true);
    private final LinkedHashMap<BindingKey, Binding> pendingBindings = new LinkedHashMap<>();
    private boolean prepared;
    private PipelineOutcomeReceipts outcomes;

    NativePipelineRunProgressPublisher withOutcomes(PipelineOutcomeReceipts value) {
        outcomes = value;
        return this;
    }

    NativePipelineRunProgressPublisher(MongoCacheDomain cache, CacheBusinessScope scope, PipelineIntentStore intents,
            Runnable active, HazelcastInstance member, Engine engine) {
        this.cache = cache;
        this.scope = scope;
        this.intents = intents;
        this.active = active;
        this.member = member;
        this.engine = engine;
        member.getUserContext().put(ChangeStreamReadyObserver.USER_CONTEXT_KEY, cdcObserver);
        writer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    @Override public void retainPipelines(Set<String> pipelineIds) {
        if (outcomes != null) {
            reportedRunning.keySet().retainAll(pipelineIds);
            cache.retainPipelineObservations(pipelineIds);
            outcomes.retain(pipelineIds);
        }
    }

    @Override public void observeTransitions(PipelineIntentScope pipeline, ScopedPipelineStateStore store) {
        if (outcomes != null) store.onCommittedCheckpoint(checkpoint -> reportTerminal(pipeline, checkpoint, () -> unknownPhase(checkpoint)));
    }

    @Override public void observeTransitions(PipelineIntentSnapshot intent, ScopedPipelineStateStore store) {
        if (outcomes == null) return;
        store.observeCheckpoints((checkpoint, failure) -> reportTerminal(intent.scope(), checkpoint,
                        () -> terminalParameters(intent, checkpoint, failure, store)),
                checkpoint -> reportTerminal(intent.scope(), checkpoint, () -> replayedFailureParameters(intent, checkpoint, store)));
    }

    @Override public void requested(PipelineIntentSnapshot intent) {
        requested(intent, Map.of());
    }

    private void requested(PipelineIntentSnapshot intent, Map<String, Object> source) {
        var attempt = intent.runAttempt();
        if (outcomes == null || attempt == null || attempt.stoppedAfterFailure()
                || intent.desired().targetState() != PipelineState.RUNNING) return;
        outcomes.start(intent.scope(), attempt, () -> CloudProductOutcomes.taskAttempt(attempt, source, null));
    }

    @Override public boolean tracksTaskAttempts() {
        return outcomes != null;
    }

    @Override public void rejectedStart(PipelineIntentSnapshot intent, String code, Instant at) {
        var attempt = intent.runAttempt();
        if (outcomes == null || attempt == null) return;
        outcomes.rejectedStart(intent.scope(), attempt, at, () -> {
            var source = sourceDimensionsFor(intent);
            requested(intent, source);
            var parameters = new LinkedHashMap<>(source);
            parameters.putAll(CloudProductOutcomes.taskFailureDimensions(code));
            parameters.put("failure_stage", "execution_start");
            parameters.put(FAILURE_PHASE, STARTING);
            return CloudProductOutcomes.startResult(attempt, parameters, at);
        });
    }

    private Map<String, Object> terminalParameters(PipelineIntentSnapshot intent, CheckpointDoc checkpoint,
            ObservationFailure failure, ScopedPipelineStateStore store) {
        var attempt = intent.runAttempt();
        boolean tracked = attempt != null && !attempt.stoppedAfterFailure();
        Optional<Terminal> evidence = tracked
                ? liveTerminalEvidence(intent.scope(), checkpoint, store).filter(value -> attempt.equals(value.attempt()))
                : Optional.empty();
        var source = sourceDimensionsFor(intent);
        var parameters = new LinkedHashMap<>(source);
        if (failure != null) parameters.putAll(CloudProductOutcomes.taskFailureDimensions(failure.code()));
        var failedAt = StateJson.parse(checkpoint.stateJson()) == PipelineState.FAILED ? checkpoint.touchTime() : null;
        if (!tracked) {
            if (failedAt != null) parameters.put(FAILURE_PHASE, UNKNOWN);
            return Map.copyOf(parameters);
        }
        var runningAt = evidence.map(Terminal::startedRunningAt);
        if (failedAt == null) {
            // A bounded job can finish before the progress writer reports its committed startup.
            outcomes.startedRunning(intent.scope(), attempt, runningAt.orElse(checkpoint.touchTime()), source);
            outcomes.activate(intent.scope(), checkpoint.touchTime());
        } else {
            String phase = evidence.map(Terminal::failurePhase).orElse(UNKNOWN);
            parameters.put(FAILURE_PHASE, phase);
            runningAt.ifPresent(at -> outcomes.startedRunning(intent.scope(), attempt, at, source));
            if (phase.equals(STARTING)) return CloudProductOutcomes.startResult(attempt, parameters, failedAt);
        }
        return CloudProductOutcomes.taskAttempt(attempt, parameters, failedAt);
    }

    private Map<String, Object> replayedFailureParameters(PipelineIntentSnapshot intent, CheckpointDoc checkpoint,
            ScopedPipelineStateStore store) {
        var pipeline = intent.scope();
        var persisted = terminalEvidence(pipeline, checkpoint, store);
        if (persisted.isEmpty()) return unknownPhase(checkpoint);
        var terminal = persisted.orElseThrow();
        var attempt = terminal.attempt();
        Map<String, Object> source = attempt != null && attempt.equals(intent.runAttempt()) ? sourceDimensionsFor(intent) : Map.of();
        if (attempt != null) {
            outcomes.start(pipeline, attempt, () -> CloudProductOutcomes.taskAttempt(attempt, source, null));
        }
        var failedAt = StateJson.parse(checkpoint.stateJson()) == PipelineState.FAILED ? checkpoint.touchTime() : null;
        var parameters = new LinkedHashMap<>(source);
        parameters.putAll(CloudProductOutcomes.taskFailureDimensions(terminal.errorCode()));
        if (attempt != null && terminal.startedRunningAt() != null) {
            outcomes.startedRunning(pipeline, attempt, terminal.startedRunningAt(), source);
        } else if (attempt != null && failedAt == null) {
            outcomes.startedRunning(pipeline, attempt, checkpoint.touchTime(), source);
        }
        if (failedAt != null) parameters.put(FAILURE_PHASE, terminal.failurePhase());
        if (attempt != null && STARTING.equals(terminal.failurePhase()) && failedAt != null)
            return CloudProductOutcomes.startResult(attempt, parameters, failedAt);
        return CloudProductOutcomes.taskAttempt(attempt, parameters, failedAt);
    }

    private Optional<Terminal> liveTerminalEvidence(PipelineIntentScope pipeline, CheckpointDoc checkpoint,
            ScopedPipelineStateStore store) {
        try {
            return terminalEvidence(pipeline, checkpoint, store);
        } catch (TapstateException transientFailure) {
            // Retry while this checkpoint is still current. A prolonged outage must not strand a committed live failure.
            try {
                return terminalEvidence(pipeline, checkpoint, store);
            } catch (TapstateException stillUnavailable) {
                return Optional.empty();
            }
        }
    }

    private Optional<Terminal> terminalEvidence(
            PipelineIntentScope pipeline, CheckpointDoc checkpoint, ScopedPipelineStateStore store) {
        try {
            var captured = store.terminalFor(checkpoint);
            if (captured != null) return Optional.of(boundedStartupTime(captured, checkpoint.touchTime()));
            return cache.pipelineTerminalAnalytics(pipeline, checkpoint, active)
                    .map(terminal -> boundedStartupTime(terminal, checkpoint.touchTime()));
        } catch (RuntimeException unavailable) {
            if (unavailable instanceof TapstateException failure && failure.code() == IoError.STORE_UNAVAILABLE) {
                throw unavailable;
            }
            LOG.debug("Could not verify the terminal checkpoint for analytics");
            return Optional.empty();
        }
    }

    private static Terminal boundedStartupTime(Terminal terminal, Instant at) {
        if (terminal.startedRunningAt() == null || !terminal.startedRunningAt().isAfter(at)) return terminal;
        return new PipelineTerminalAnalytics(terminal.attempt(), terminal.errorCode(), terminal.failurePhase(), at);
    }

    private static Map<String, Object> unknownPhase(CheckpointDoc checkpoint) {
        return StateJson.parse(checkpoint.stateJson()) == PipelineState.FAILED ? Map.of(FAILURE_PHASE, UNKNOWN) : Map.of();
    }

    private void reportTerminal(PipelineIntentScope pipeline, CheckpointDoc checkpoint, Supplier<Map<String, Object>> parameters) {
        switch (StateJson.parse(checkpoint.stateJson())) {
            case COMPLETED -> outcomes.terminal(pipeline, "pipeline_run_completed", checkpoint.epoch(), checkpoint.touchTime(), parameters);
            case FAILED -> outcomes.terminal(pipeline, "pipeline_run_failed", checkpoint.epoch(), checkpoint.touchTime(), parameters);
            default -> { }
        }
    }

    private Map<String, Object> sourceDimensionsFor(PipelineIntentSnapshot intent) {
        var attempt = intent.runAttempt();
        if (attempt != null && !attempt.stoppedAfterFailure()
                && attempt.dimensions().sourceType() != null && attempt.dimensions().connectorType() != null) return Map.of();
        try {
            return intents.executionBindings(intent.scope())
                    .filter(current -> current.intentRevision() == intent.intentRevision())
                    .map(PipelineIntentStore.ExecutionBindings::bindings)
                    .map(bindings -> sourceDimensionsFor(intent, bindings))
                    .orElseGet(Map::of);
        } catch (RuntimeException unavailable) {
            LOG.debug("Could not verify connection types for task analytics");
            return Map.of();
        }
    }

    private static Map<String, Object> sourceDimensionsFor(PipelineIntentSnapshot intent, ConnectorRunBindings bindings) {
        if (!bindings.scope().equals(intent.scope()) || bindings.handoff() != null
                && bindings.handoff().phase() != ConnectorRunBindings.Phase.PUBLISHED) return Map.of();
        return CloudProductOutcomes.executionSourceDimensions(bindings);
    }

    @Override public long startRevision(PipelineIntentSnapshot intent) {
        try {
            return intents.executionBindings(intent.scope()).filter(value -> value.intentRevision() == intent.intentRevision())
                    .map(NativePipelineRunProgressQuery::startRevision).orElse(0L);
        } catch (RuntimeException unavailable) {
            LOG.debug("Could not identify the original Start for progress publication", unavailable);
            return 0;
        }
    }

    @Override public void publish(Event event) {
        boolean reached = event.edge() == Edge.REACHED;
        boolean engineStage = event.stage() == PipelineRunStage.ENGINE_RUNNING
                || event.stage() == PipelineRunStage.INITIAL_LOAD_COMPLETED;
        // A live Jet completion proves the job ran but gives no RUNNING transition time.
        // Timestamp that observation for analytics before queuing it; keep the progress milestone time unknown.
        Instant activationObservedAt = reached && event.stage() == PipelineRunStage.ENGINE_RUNNING
                ? Objects.requireNonNullElseGet(event.at(), Instant::now) : null;
        Object key = eventKey(event, activationObservedAt);
        if (key instanceof RunningKey running) {
            if (running.equals(reportedRunning.get(running.scope().pipelineId()))) return;
            cache.observePipelineRunning(running.scope(), running.claim(), event.intent().runAttempt(), activationObservedAt);
        }
        offer(key, reached, engineStage ? 4 : 0,
                () -> update(event.intent(), event.claim(), event.startRevision(),
                        engineStage ? Execution.REQUIRE_BOUND : Execution.KEEP, event::applyTo, false, activationObservedAt));
    }

    private Object eventKey(Event event, Instant observedAt) {
        if (event.edge() != Edge.REACHED) return event;
        var intent = event.intent();
        var attempt = intent.runAttempt();
        if (outcomes != null && observedAt != null && attempt != null && !attempt.stoppedAfterFailure()) {
            return new RunningKey(intent.scope(), event.claim(), intent.intentRevision(), attempt.attemptId());
        }
        return new EventKey(intent.scope(), event.claim(), List.of(intent.intentRevision(), event.stage()));
    }

    @Override public void bind(PipelineIntentSnapshot intent, WorkloadClaimFence claim, long startRevision,
            PipelineRunProgress.Mode mode, Instant planReady, Instant connectorsReady) {
        var key = new BindingKey(intent.scope(), claim);
        synchronized (pendingBindings) {
            pendingBindings.put(key, new Binding(startRevision, mode, planReady, connectorsReady));
            if (pendingBindings.size() > MAX_RETAINED) pendingBindings.pollFirstEntry();
        }
        offer(key, false, 0, () -> update(intent, claim, startRevision, Execution.BIND, UnaryOperator.identity()));
    }

    @Override public void observation(PipelineIntentSnapshot intent, WorkloadClaimFence claim, Observation observation) {
        var load = observation.initialLoad();
        var at = observation.observedAt();
        boolean completed = observation.state() == PipelineState.COMPLETED;
        if (load != null && !load.tables().isEmpty() && !load.readMode().equals("cdc_only") && at != null
                && (observation.state() == PipelineState.RUNNING || completed)) {
            var counts = new PipelineRunProgress.LoadProgress(load.landedTables(), load.tables().size());
            offer(new EventKey(intent.scope(), claim, counts), true, 2,
                    () -> update(intent, claim, 0, Execution.REQUIRE_BOUND, progress -> {
                        var confirmed = completed ? progress.reach(PipelineRunStage.ENGINE_RUNNING, null) : progress;
                        return confirmed.observeInitialLoad(counts, at);
                    }));
        }
        switch (observation.state()) {
            case COMPLETED -> offer(new EventKey(intent.scope(), claim, PipelineRunStage.RUN_COMPLETED), true, 2,
                    () -> update(intent, claim, 0, Execution.REQUIRE_BOUND,
                            progress -> progress.reach(PipelineRunStage.ENGINE_RUNNING, null)
                                    .reach(PipelineRunStage.RUN_COMPLETED, at), false, null));
            case STOPPED, FAILED -> offer(new EventKey(intent.scope(), claim, List.of(intent.intentRevision(), observation.state())),
                    true, 2, () -> update(intent, claim, 0, Execution.KEEP,
                            observation.state() == PipelineState.FAILED ? PipelineRunProgress::markRunFailed : PipelineRunProgress::inactive,
                            true, null));
            default -> { }
        }
    }

    private DurableClusterRebuildAdmission recovery;

    NativePipelineRunProgressPublisher withRecovery(DurableClusterRebuildAdmission value) {
        recovery = value;
        return this;
    }

    private boolean cdcReady(Object identity, long jobId, long executionId, String stream, Instant at) {
        if (!(identity instanceof ExecutionFence original) || original.scope() == null || executionId == 0) return true;
        var claim = new WorkloadClaimFence(new WorkloadClaimKey(original.scope().clusterId(),
                WorkloadClaimType.PIPELINE_ACTUATION, original.pipelineId()), new WorkloadOwner(original.ownerNodeId(), original.ownerBootId()),
                original.claimGeneration(), original.executionGeneration(), original.topologyRevision());
        Object fact = recovery == null || stream == null ? PipelineRunStage.CDC_READY : List.of(PipelineRunStage.CDC_READY, executionId, stream);
        var key = new EventKey(original.scope(), claim, fact);
        synchronized (recorded) { if (recorded.containsKey(key)) return true; }
        offer(key, true, 6, () -> {
            var live = engine.captureRun(original.pipelineId()).orElse(null);
            if (live == null || live.jobId() != jobId || !original.equals(live.operatorManifest().executionIdentity())) return false;
            var intent = intents.loadForActuation(original.pipelineId()).filter(i -> i.scope().equals(original.scope())).orElse(null);
            if (intent == null || intent.desired().targetState() == PipelineState.STOPPED) return false;
            if (recovery != null && stream != null && (live.status() != com.hazelcast.jet.core.JobStatus.RUNNING
                    || !recovery.queue().sourceReady(intent, claim, jobId, executionId, stream))) return false;
            return update(intent, claim, 0, Execution.REQUIRE_BOUND,
                    progress -> progress.reach(PipelineRunStage.CDC_READY, at));
        });
        return false;
    }

    private boolean update(PipelineIntentSnapshot intent, WorkloadClaimFence claim, long originalStart,
            Execution execution, UnaryOperator<PipelineRunProgress> change) {
        return update(intent, claim, originalStart, execution, change, false, null);
    }

    private boolean update(PipelineIntentSnapshot intent, WorkloadClaimFence claim, long originalStart,
            Execution execution, UnaryOperator<PipelineRunProgress> change, boolean terminal, Instant activatedAt) {
        var key = new BindingKey(intent.scope(), claim);
        Binding binding;
        synchronized (pendingBindings) {
            binding = execution == Execution.KEEP && !terminal ? null : pendingBindings.get(key);
        }
        if (execution == Execution.BIND && binding == null) return true;
        active.run();
        var current = intents.executionBindings(intent.scope()).filter(value -> value.intentRevision() == intent.intentRevision()).orElse(null);
        if (current == null) return false;
        long anchor = NativePipelineRunProgressQuery.startRevision(current);
        // A startup failure can stop the connector handoff before this queued event reaches CACHE.
        if (!prepared) {
            cache.preparePipelineRunProgress(scope, active);
            prepared = true;
        }
        var store = cache.pipelineRunProgress(intent.scope(), claim, active);
        long start = resolveStart(store, current, originalStart, binding, anchor);
        if (start == 0) return false;
        // If the asynchronous startup write was dropped or failed, a subsequent fact can retry it.
        // The binding is only taken from the exact original claim and the transaction proves that claim.
        // A terminal observation records the prepared timestamps without reopening the execution or clearing its failure stage.
        var mode = binding == null || terminal ? execution : Execution.BIND;
        UnaryOperator<PipelineRunProgress> transition = binding == null ? change
                : previous -> change.apply(binding.applyTo(previous, terminal));
        if (!writeProgress(intent, store, activatedAt, start, mode, transition, current.bindings())) return false;
        if (binding != null) synchronized (pendingBindings) { pendingBindings.remove(key, binding); }
        if (outcomes != null && activatedAt != null) outcomes.activate(intent.scope(), activatedAt);
        return true;
    }

    private static long resolveStart(io.tapstate.adapters.mongostore.MongoCachePipelineRunProgressStore store,
            PipelineIntentStore.ExecutionBindings current, long originalStart, Binding binding, long anchor) {
        long capturedStart = originalStart;
        if (capturedStart <= 0) capturedStart = binding == null ? 0 : binding.startRevision();
        long start = capturedStart > 0 ? capturedStart : anchor;
        if (capturedStart == 0 && current.bindings().handoff() == null) {
            // An execution can open a real connector without retaining an artifact handoff.
            // In that case the original bound projection already proved the explicit Start.
            var retained = store.latest().orElse(null);
            if (retained != null && retained.startRevision() >= anchor && retained.startRevision() <= current.intentRevision()) {
                start = retained.startRevision();
            }
        }
        if (start <= 0 || start > current.intentRevision()
                || current.bindings().handoff() != null && anchor != start) return 0;
        return start;
    }

    private boolean writeProgress(PipelineIntentSnapshot intent, io.tapstate.adapters.mongostore.MongoCachePipelineRunProgressStore store,
            Instant activatedAt, long start, Execution mode, UnaryOperator<PipelineRunProgress> transition,
            ConnectorRunBindings bindings) {
        var seed = NativePipelineRunProgressQuery.accepted(intent.scope(), start, null, 3);
        var attempt = intent.runAttempt();

        if (outcomes != null && activatedAt != null && attempt != null && !attempt.stoppedAfterFailure()) {
            var update = store.confirmStartup(start, seed, mode, transition, attempt, activatedAt);
            if (update.confirmed() != null) {
                outcomes.startedRunning(intent.scope(), attempt, update.confirmed(), sourceDimensionsFor(intent, bindings));
            }
            return update.accepted();
        }
        return store.update(start, seed, mode, transition);
    }

    private void offer(Object key, boolean remember, int retries, BooleanSupplier operation) {
        if (remember) synchronized (recorded) { if (recorded.containsKey(key)) return; }
        if (!pending.add(key)) return;
        if (!slots.tryAcquire()) {
            pending.remove(key);
            return;
        }
        schedule(key, remember, retries, operation, 0);
    }

    private void schedule(Object key, boolean remember, int retries, BooleanSupplier operation, long delay) {
        try {
            writer.schedule(() -> {
                boolean retry = false;
                try {
                    if (operation.getAsBoolean()) {
                        if (remember) remember(key);
                    } else retry = true;
                } catch (RuntimeException unavailable) {
                    retry = unavailable instanceof TapstateException failure && failure.code() == IoError.STORE_UNAVAILABLE;
                    LOG.debug("Run progress publication was refused or temporarily unavailable for {}", key, unavailable);
                } finally {
                    if (retry && retries > 0 && !writer.isShutdown()) {
                        schedule(key, remember, retries - 1, operation, 200);
                    } else release(key);
                }
            }, delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException closed) {
            release(key);
        }
    }

    private void remember(Object key) {
        if (key instanceof RunningKey running) {
            reportedRunning.put(running.scope().pipelineId(), running);
            return;
        }
        synchronized (recorded) {
            recorded.put(key, true);
            if (recorded.size() > MAX_RETAINED) recorded.pollFirstEntry();
        }
    }

    private void release(Object key) {
        if (pending.remove(key)) slots.release();
    }

    @Override public void close() {
        member.getUserContext().remove(ChangeStreamReadyObserver.USER_CONTEXT_KEY, cdcObserver);
        writer.shutdownNow();
    }
}
