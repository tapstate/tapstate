package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.ExecutionPlan;
import io.tapstate.core.lifecycle.NodeParallelism;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Binds the converge loop's lifecycle actuator seam to the Jet execution engine and the source-side capture
 * coordinator, composing the two so the data plane runs end to end. This is the assembly-layer wiring of the
 * data plane, which lets the runtime ring's converge loop stay engine- and framework-free.
 *
 * <p>Each verb composes the two sides in the order the data flow requires:
 * <ul>
 *   <li>{@code start} validates the pipeline before side effects, finishes any drop an earlier stop left
 *       outstanding, fills the change ring (capture), then submits the job that reads it (engine), so the
 *       topology never starts against an unmet prerequisite, an unfilled ring, nor state that was half let go
 *       of.</li>
 *   <li>{@code stop} cancels the job first (engine) then stops the capture behind it (coordinator), so the
 *       capture daemon is torn down only once nothing reads its ring; the operator state the run kept is
 *       let go of last, once the job it belonged to is actually over -- and only where the stop asked for
 *       it. A stop that was asked to keep the state does not write the drop down either, which is a
 *       stronger thing than not carrying it out: the note is what a later start finishes, so one written
 *       here would have the state dropped by the next start of a pipeline nobody asked to clear.</li>
 *   <li>{@code pause} / {@code resume} are engine-only once the initial load has reached the target: the
 *       capture keeps running while a pipeline is paused, held back by the ring's headroom backpressure,
 *       and a resume replays the buffered ring. A load still undelivered is the one case that cannot be
 *       resumed in place, and it rebuilds instead.</li>
 * </ul>
 */
final class EngineLifecycleActuator implements LifecycleActuator {

    private static final Logger LOG = LoggerFactory.getLogger(EngineLifecycleActuator.class);

    /**
     * How long a stop waits for the job to actually be over before it gives up on letting go of that job's
     * state in the same breath. Long enough that an ordinary cancel finishes inside it, short enough that
     * a job which will not die does not hold the converge loop: what is not dropped here is left noted and
     * dropped by the next start instead.
     */
    private static final Duration JOB_TEARDOWN_BUDGET = Duration.ofSeconds(30);

    private final Engine engine;
    private final DagSource dagSource;
    private final PipelineCaptureCoordinator captureCoordinator;
    private final NestStateTeardown stateTeardown;
    private final String defaultDatabase;
    private final PipelineActuationOwnership actuation;
    private final ExecutionPlanRecorder plans;
    private final Clock clock;
    private final ConnectorReadiness connectors;
    private final Map<String, Long> waitingForCapture = new ConcurrentHashMap<>();
    private final ScopedEngineLifecycleActuator.Submissions scopedSubmissions = new ScopedEngineLifecycleActuator.Submissions();
    private final Map<String, SubmittedRun> submittedRuns = new ConcurrentHashMap<>();

    private record SubmittedRun(long jobId, ExecutionFence fence, boolean snapshotOnly, ExecutionPlan plan) { }

    EngineLifecycleActuator(Engine engine, DagSource dagSource, PipelineCaptureCoordinator captureCoordinator,
            NestStateTeardown stateTeardown) {
        this(engine, dagSource, captureCoordinator, stateTeardown, PipelineActuationOwnership.single());
    }

    EngineLifecycleActuator(Engine engine, DagSource dagSource, PipelineCaptureCoordinator captureCoordinator,
            NestStateTeardown stateTeardown, PipelineActuationOwnership actuation) {
        this(engine, dagSource, captureCoordinator, stateTeardown, actuation, ExecutionPlanRecorder.NONE,
                Clock.systemUTC());
    }

    /** As above, writing each run's plan down through {@code plans} as the run is submitted. */
    EngineLifecycleActuator(Engine engine, DagSource dagSource, PipelineCaptureCoordinator captureCoordinator,
            NestStateTeardown stateTeardown, PipelineActuationOwnership actuation, ExecutionPlanRecorder plans,
            Clock clock) {
        this(engine, dagSource, captureCoordinator, stateTeardown, actuation, plans, clock, ConnectorReadiness.NONE);
    }

    /**
     * As above, first asking {@code connectors} whether every member the run would take part on can load the
     * connectors its sinks open.
     */
    EngineLifecycleActuator(Engine engine, DagSource dagSource, PipelineCaptureCoordinator captureCoordinator,
            NestStateTeardown stateTeardown, PipelineActuationOwnership actuation, ExecutionPlanRecorder plans,
            Clock clock, ConnectorReadiness connectors) {
        this.engine = Objects.requireNonNull(engine, "engine");
        this.dagSource = Objects.requireNonNull(dagSource, "dagSource");
        this.captureCoordinator = Objects.requireNonNull(captureCoordinator, "captureCoordinator");
        this.stateTeardown = Objects.requireNonNull(stateTeardown, "stateTeardown");
        this.defaultDatabase = stateTeardown.defaultDatabase();
        this.actuation = Objects.requireNonNull(actuation, "actuation");
        this.plans = Objects.requireNonNull(plans, "plans");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.connectors = Objects.requireNonNull(connectors, "connectors");
        captureCoordinator.runOnlyWhileDriving(actuation::isDriving);
    }

    /** A native assembly exposes only fixed convergence passes and never opens the legacy teardown ledger. */
    EngineLifecycleActuator(Engine engine, DagSource dagSource, PipelineCaptureCoordinator captures,
            String defaultDatabase, PipelineActuationOwnership ownership, ExecutionPlanRecorder plans, Clock clock,
            ConnectorReadiness connectors) {
        this.engine = Objects.requireNonNull(engine); this.dagSource = Objects.requireNonNull(dagSource);
        this.captureCoordinator = Objects.requireNonNull(captures); this.stateTeardown = null;
        this.defaultDatabase = Objects.requireNonNull(defaultDatabase); this.actuation = Objects.requireNonNull(ownership);
        this.plans = Objects.requireNonNull(plans); this.clock = Objects.requireNonNull(clock);
        this.connectors = Objects.requireNonNull(connectors);
    }

    /** Reuses this assembly without registering a second global capture ownership predicate. */
    LifecycleActuator forPass(PipelineConvergencePass pass, ScopedEngineLifecycleActuator.Ports ports) {
        return forPass(pass, ports, PipelineRunProgressEvents.NONE);
    }

    LifecycleActuator forPass(PipelineConvergencePass pass, ScopedEngineLifecycleActuator.Ports ports,
            PipelineRunProgressEvents progress) {
        return new ScopedEngineLifecycleActuator(pass, engine, dagSource, captureCoordinator, actuation,
                defaultDatabase, connectors, clock, ports, scopedSubmissions, progress);
    }
    boolean hasPendingSubmission(String pipeline) { return scopedSubmissions.hasPending(pipeline); }

    void requireResolvedSubmission(String pipeline, Optional<OperatorRunManifest> captured) {
        scopedSubmissions.observed(pipeline, captured.orElse(null));
    }

    @Override
    public synchronized void start(String pipelineId) {
        startOriginal(pipelineId, null, null);
    }

    /** The callback records this pass's actual advanced claim before any later start operation can fail. */
    synchronized void start(String pipelineId, WorkloadClaimFence expected, Consumer<WorkloadClaimFence> onAdvanced) {
        Objects.requireNonNull(expected, "expected"); Objects.requireNonNull(onAdvanced, "onAdvanced");
        startOriginal(pipelineId, expected, onAdvanced);
    }

    private void startOriginal(String pipelineId, WorkloadClaimFence expected, Consumer<WorkloadClaimFence> onAdvanced) {
        requireLegacy();
        submittedRuns.remove(pipelineId);
        // A refusal here is deliberately before teardown, capture, and submission: an unmet source-model
        // prerequisite must leave no data-plane component running and no start-side state mutation behind.
        // An engine whose member was shut down for want of memory is the first such refusal. Everything
        // below would otherwise run up to the member and be thrown back uncoded, a capture left reading for
        // a job that cannot exist.
        DagSource.StartPreparation prepared;
        Set<String> sharedConnectors;
        try {
            engine.refuseIfLost(pipelineId);
            prepared = dagSource.prepareStart(pipelineId, stateTeardown.defaultDatabase());
            // Every member the run would take part on loads the connectors its sinks open, asked before the run
            // is fenced or anything is opened: a member that finds out only as its sink opens fails a run that
            // is already reading, and its reason stays on that member.
            sharedConnectors = prepared.connectorHashes().isEmpty()?connectors.requireEveryMemberCanLoad(pipelineId,Set.copyOf(prepared.sinkConnectors().values())):
                    connectors.requireEveryMemberCanLoad(pipelineId,Set.copyOf(prepared.sinkConnectors().values()),prepared.connectorHashes());
        } catch (TapstateException refused) {
            // Refused before this start took a run, so the claim still names the run before it. Judged by that
            // run, the failure this refusal records would read as its death - and right after a member left,
            // as the departure again, spending the rebuilds meant for it on a refusal nobody leaving caused.
            if (expected == null) actuation.startRefusedBeforeItsRun(pipelineId);
            else actuation.startRefusedBeforeItsRun(pipelineId, expected);
            throw refused;
        }
        // The run's own generation, taken before the first side effect for the same reason: a run this
        // member cannot fence is one nothing could later stop from writing, so it must not be half built.
        // Nothing is recorded as failed here -- the pipeline is fine, this member is not its driver any
        // more (or cannot prove it is), and the member that is will put a run behind it.
        PipelineActuationOwnership.Execution execution = expected == null
                ? actuation.beginExecution(pipelineId) : actuation.beginExecution(pipelineId, expected);
        if (!execution.allowed()) {
            LOG.warn("Not starting pipeline {} on this member: its run could not be fenced to a new "
                    + "execution generation", pipelineId);
            return;
        }
        if (onAdvanced != null) onAdvanced.accept(execution.claimFence());
        // Before anything reads it: a drop the last stop noted but did not finish is finished here, so this
        // run never starts onto a half-dropped state. A start with nothing noted drops nothing, which is
        // what leaves a run that died without a stop with its state - and so with a shape to be held to.
        stateTeardown.finishPending(pipelineId);
        DagSource.NestCapacity capacity = prepared.capacity();
        engine.configureNestState(capacity.mapDatabases(), capacity.settings());
        if (!capacity.mapDatabases().isEmpty()) {
            LOG.info("Nest state placement resolved before pipeline '{}' starts: {}",
                    pipelineId, capacity.mapDatabases());
        }
        // Where this run keeps state, said before anything can write any: the pipeline is only certainly
        // the one this run is built from now. The locations and DAG came from the same immutable artifact
        // snapshot, so an apply cannot move one without the others. Said after the drop above, which is the
        // one thing entitled to clear what earlier runs said.
        stateTeardown.willKeepStateAt(pipelineId, prepared.stateLocations());
        // The run is worked out before its capture opens - how wide each node runs among the members, and every
        // shape it records - so a start refused here, for a width it cannot honour or anything else found on the
        // way, has opened no source connector and left the pipeline on no mining chain. A consumer left there
        // holds back every other pipeline reading the same table on that chain. Worked out after placement and
        // teardown, from the same frozen artifacts, so any shape record it writes stays named if it refuses.
        DagSource.PlannedStart planned = prepared.plan();
        // A capture still open here while no job carries the pipeline was left by a run that ended with no stop:
        // a job lost with a member, which this member can replace before it can see that job fail. That run's
        // sources had begun taking the load the capture handed them, and a source of this run cannot vouch for a
        // load another run began, so the table would never land in this run. Closed first, keeping the pipeline's
        // position, the capture opens a load for this run. A second start over a running job leaves it alone.
        if (captureCoordinator.isCapturing(pipelineId) && !engine.hasLiveJob(pipelineId)) {
            captureCoordinator.stopCapture(pipelineId, false);
        }
        try {
            if (prepared.sourceModels().isPresent()) {
                captureCoordinator.startCapture(pipelineId,prepared.artifactSnapshot().orElseThrow(),prepared.sourceModels().orElseThrow());
            } else prepared.artifactSnapshot().ifPresentOrElse(
                    snapshot -> captureCoordinator.startCapture(pipelineId, snapshot),
                    () -> captureCoordinator.startCapture(pipelineId));
        } catch (RingNotOpenYet notYet) {
            // Nothing was opened, so nothing is submitted: the pipeline reads as started and carries no job,
            // which is exactly what the next pass starts again. Not recorded as failed -- a capture it reads is
            // being opened on another member, and how long that may take is bounded where it is decided.
            waitingForCapture.put(pipelineId,
                    execution.fence() == null ? 0L : execution.fence().executionGeneration());
            return;
        }
        // Capture opens the SRS generation that source vertices compile into the DAG, so the topology is built
        // only now, from the plan worked out above.
        DagSource.StartPlan plan = planned.build(execution.fence());
        // Proved once more, against the store, before anything is recorded or submitted. Everything above can
        // take longer than a lease, and the renewer keeping the claim alive through it can still lose it: the
        // store out of reach, the process paused, another member taking the pipeline over. A run submitted over
        // a claim this member no longer holds dies at its first write, and whoever holds the pipeline then reads
        // that death as the pipeline's. Not recorded as failed, for the reason a start refused its generation
        // is not: the member that holds the pipeline puts a run behind it, over a capture this start closes
        // again keeping its position.
        if (!actuation.proveExecution(execution.fence())) {
            LOG.warn("Not submitting pipeline {} on this member: the claim its run was taken under could not "
                    + "be proved once the start was ready to submit it", pipelineId);
            captureCoordinator.stopCapture(pipelineId, false);
            return;
        }
        // Written down before the run is submitted, so a reader never finds a run executing on a plan nobody
        // recorded; a run that goes on to fail keeps its plan until the next start replaces it or a stop lets go.
        // Compared with the plan of the run before - lost to a failed member, a stop or a restart - so a node
        // whose width moved says what it was and which of its inputs moved it.
        ExecutionPlan recorded = planOf(pipelineId, execution, plan.planned(), clock.instant(), prepared.sinkConnectors(),
                sharedConnectors).replacing(plans.last(pipelineId));
        plans.record(recorded);
        // The capacity travels with the submission because the maps are made by the job: what a state map
        // holds is fixed as it is created, so a number applied after the job started would be accepted and
        // change nothing.
        boolean snapshotOnly = prepared.artifactSnapshot()
                .flatMap(snapshot -> snapshot.get(pipelineId))
                .filter(PipelineResource.class::isInstance).map(PipelineResource.class::cast)
                .map(pipeline -> pipeline.settings() != null
                        && pipeline.settings().readMode() == ReadMode.SNAPSHOT_ONLY)
                .orElse(false);
        long jobId = engine.submitTracked(pipelineId, plan.dag(), capacity.mapDatabases(), capacity.settings());
        submittedRuns.put(pipelineId, new SubmittedRun(jobId, execution.fence(), snapshotOnly, recorded));
        waitingForCapture.remove(pipelineId);
    }

    @Override
    public void pause(String pipelineId) {
        requireLegacy();
        engine.suspend(pipelineId);
    }

    /**
     * Resumes the pipeline, rebuilding rather than carrying on when its initial load has not reached the
     * target yet.
     *
     * <p>The rows a load has read but not delivered live nowhere durable. They reach the source vertex
     * through a member-local hand-off that vertex consumes once, and resuming restarts the job under a
     * guarantee that keeps no execution state -- so the vertex that comes back finds an empty hand-off
     * over a capture that has moved on to tailing. It then reads nothing at all, indefinitely, with the
     * job running and nothing thrown.
     *
     * <p>Rebuilding is what a stop that keeps and a start already do correctly here: the tables the record
     * still owes are read again and nothing is cleared. Re-reading them is the right cost rather than a
     * regression -- every row of a snapshot carries one reserved position, so nothing anywhere represents
     * a table loaded part way, and avoiding the re-read would mean inventing a durable per-row notion of
     * load progress plus a new ordering question for every consumer of the chain.
     */
    @Override
    public void resume(String pipelineId) {
        requireLegacy();
        if (!captureCoordinator.loadDelivered(pipelineId)) {
            stop(pipelineId, false);
            start(pipelineId);
            return;
        }
        engine.resume(pipelineId);
    }

    @Override
    public synchronized void stop(String pipelineId, boolean purgeState) {
        stopInternal(pipelineId, purgeState, false);
    }

    @Override
    public synchronized boolean closeForStop(String pipelineId, boolean purgeState) {
        return stopInternal(pipelineId, purgeState, true);
    }

    private boolean stopInternal(String pipelineId, boolean purgeState, boolean requireTerminal) {
        requireLegacy();
        submittedRuns.remove(pipelineId);
        waitingForCapture.remove(pipelineId);
        engine.cancel(pipelineId);
        if (!engine.isLost()) {
            // A plan is kept on the engine's member, and a member shut down for want of memory refuses to be asked
            // about it - uncoded, and on every pass, which would keep the failure that took it down from ever being
            // recorded. What it held went with it; the start that follows the restart records the plan it runs.
            plans.forget(pipelineId);
        }
        if (purgeState) {
            // Noted before the job is even known to be over, and before the drop: a stop is driven once, on
            // the transition, so a process that dies anywhere after this point leaves a note the next start
            // finishes. What the runs said they keep is the half that survives an edit; what the pipeline
            // compiles to now is the half that covers state older than there being anywhere to say it. The
            // note takes both.
            stateTeardown.noteLocations(
                    pipelineId, dagSource.stateLocations(pipelineId, stateTeardown.defaultDatabase()));
        }
        boolean jobOver = engine.awaitTerminal(pipelineId, JOB_TEARDOWN_BUDGET);
        if (requireTerminal && !jobOver) return false;
        captureCoordinator.stopCapture(pipelineId, purgeState);
        if (purgeState && jobOver && !engine.isLost()) {
            // Only once nothing is left to write into it. A processor still winding down writes state as it
            // closes, and a drop racing that leaves entries behind with the note already gone.
            //
            // Nor on an engine whose member was shut down for want of memory. Half of the drop is on that
            // member, which refuses it with an uncoded error, and "no job" there only means the member no
            // longer answers: its shutdown can still be waiting for the job to end. Left noted, the drop is
            // finished by the next start, which on a lost engine comes after the restart that is the only
            // way back.
            stateTeardown.finishPending(pipelineId);
        }
        return jobOver;
    }

    @Override
    public Optional<Throwable> failure(String pipelineId) { return failureFact(pipelineId).map(io.tapstate.core.common.FailureFact::cause); }

    @Override
    public Optional<io.tapstate.core.common.FailureFact> failureFact(String pipelineId) {
        requireLegacy();
        // A deferred start submitted no job of its own. Ignore the previous terminal job only while the
        // claim still carries that start's execution: another holder's replacement run can fail normally.
        // Capture failures and a lost engine still surface.
        Long waitingGeneration = waitingForCapture.get(pipelineId);
        if (waitingGeneration != null && waitingGeneration == actuation.heldExecutionGeneration(pipelineId)
                && !engine.isLost()) {
            return captureCoordinator.captureFailureFact(pipelineId);
        }
        if (waitingGeneration != null) {
            waitingForCapture.remove(pipelineId, waitingGeneration);
        }
        // A pipeline fails two ways the converge loop must see as one: the Jet job itself dies (engine), or the
        // cdc capture feeding its ring dies while the job keeps running over a ring gone quiet (coordinator).
        // Either surfaces here so the converge side drives the pipeline into the observable FAILED state.
        return engine.failureFactOf(pipelineId).or(() -> captureCoordinator.captureFailureFact(pipelineId));
    }

    @Override
    public synchronized boolean completed(String pipelineId) {
        requireLegacy();
        SubmittedRun run = submittedRuns.get(pipelineId);
        return successfulBoundedJob(pipelineId, run)
                && captureCoordinator.captureFailure(pipelineId).isEmpty()
                && captureCoordinator.confirmBoundedLoad(pipelineId);
    }

    private boolean successfulBoundedJob(String pipelineId, SubmittedRun run) {
        return run != null && run.snapshotOnly() && !waitingForCapture.containsKey(pipelineId)
                && actuation.proveExecution(run.fence()) && engine.completed(pipelineId, run.jobId());
    }

    @Override
    public synchronized Optional<Completion> completion(String pipelineId) {
        if (!completed(pipelineId)) {
            return Optional.empty();
        }
        SubmittedRun run = submittedRuns.get(pipelineId);
        return Optional.of(new Completion(Long.toString(run.jobId()), actuation.completionFence(run.fence())));
    }

    @Override
    public synchronized void complete(String pipelineId, Completion completion) {
        requireLegacy();
        SubmittedRun run = submittedRuns.get(pipelineId);
        if (run != null && Long.toString(run.jobId()).equals(completion.executionId())) {
            complete(pipelineId);
        }
    }

    @Override
    public void retryCompletion(String pipelineId) {
        complete(pipelineId);
    }

    @Override
    public synchronized void complete(String pipelineId) {
        requireLegacy();
        SubmittedRun run = submittedRuns.get(pipelineId);
        if (!successfulBoundedJob(pipelineId, run)) {
            return;
        }
        // The job already succeeded. Cancelling by pipeline name here could cancel a replacement on
        // another member after ownership moved. Only this member's capture handles need releasing.
        captureCoordinator.stopCapture(pipelineId, false);
        plans.forget(run.plan());
        submittedRuns.remove(pipelineId, run);
    }

    @Override
    public Optional<Throwable> lost(String pipelineId) {
        requireLegacy();
        // The engine alone: a member shut down for want of memory took every job it held with it. The capture is
        // not asked. It keeps running behind a paused pipeline, and whether it has died is failure()'s to say.
        return engine.lost(pipelineId).map(Throwable.class::cast);
    }

    @Override
    public boolean isCarryingAJob(String pipelineId) {
        requireLegacy();
        // The job side alone. A capture that died while the job runs is a failure, reported above; what
        // is asked here is whether anything is running this pipeline at all, and a process that has just
        // come up to a checkpoint an earlier one wrote answers no.
        return engine.hasLiveJob(pipelineId) || successfulBoundedJob(pipelineId, submittedRuns.get(pipelineId));
    }

    /** As below, for a run none of whose sinks opens a connector named here. */
    static ExecutionPlan planOf(String pipelineId, PipelineActuationOwnership.Execution execution,
            DagSource.PlannedDag planned, Instant plannedAt) {
        return planOf(pipelineId, execution, planned, plannedAt, Map.of(), Set.of());
    }

    /**
     * The plan a run is submitted on: which run it is, the members its widths were worked out for, and each node's
     * width and batch as {@code planned} worked them out - with, for each sink in {@code sinkConnectors}, what it
     * holds open and buffers at that width, its writers sharing a connector per member only where
     * {@code sharedConnectors} names the connector it opens.
     */
    static ExecutionPlan planOf(String pipelineId, PipelineActuationOwnership.Execution execution,
            DagSource.PlannedDag planned, Instant plannedAt, Map<String, String> sinkConnectors,
            Set<String> sharedConnectors) {
        ExecutionFence fence = execution.fence();
        Map<String, Integer> processorsByVertex = new HashMap<>();
        planned.vertices().forEach((node, vertices) -> {
            NodeParallelism parallelism = planned.shape().nodes().get(node);
            if (parallelism != null) {
                vertices.forEach(vertex -> processorsByVertex.put(vertex, parallelism.effective()));
            }
        });
        List<ExecutionPlan.Node> nodes = new ArrayList<>();
        planned.shape().nodes().forEach((node, parallelism) -> {
            BatchSpec batch = planned.batches().getOrDefault(node, BatchSpec.DEFAULTS);
            ExecutionPlan.Node planning = ExecutionPlan.Node.of(parallelism, batch.effectiveMaxRecords(),
                    batch.effectiveMaxWaitMillis(), planned.vertices().getOrDefault(node, List.of()));
            String connector = sinkConnectors.get(node);
            nodes.add(connector == null ? planning : planning.withResources(PlannedSinkResources.of(parallelism,
                    batch.effectiveMaxRecords(), sharedConnectors.contains(connector),
                    planned.feeding().getOrDefault(node, List.of()), processorsByVertex)));
        });
        return new ExecutionPlan(pipelineId, fence == null ? null : fence.claimGeneration(),
                fence == null ? null : fence.executionGeneration(), execution.topologyRevision(), planned.members(),
                nodes, plannedAt);
    }
    private void requireLegacy() { if (stateTeardown == null) throw ThreeLayerStorePort.refused(); }
}
