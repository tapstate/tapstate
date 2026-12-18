package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.ExecutionPlan;
import io.tapstate.core.lifecycle.ExecutionPlans;
import io.tapstate.core.lifecycle.InitialLoad;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.lifecycle.MetricType;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.PendingCdcWrite;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.ObservationStore;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * The pipeline observation read side: the three store-backed read faces — status / metrics / snapshot —
 * each a projection of the one per-pipeline observation the runtime publishes. The read peer of the
 * lifecycle write side. Stored measurements remain the sole source of metrics and snapshot facts; an
 * optional neutral diagnostic qualifies status only, without changing the stored state or time.
 * Every refusal is coded, so the same read serves a frontend with no
 * stderr/exit channel rather than a bare usage error.
 *
 * <p>A pipeline with no published observation is two different situations and they are answered by two
 * different codes. One is transient — the pipeline was applied and no convergence pass has reached it
 * yet — and a caller is entitled to wait it out; that is {@code monitor.no-observation}. The other is
 * permanent — no such pipeline was ever applied, usually a mistyped id — and waiting will never help;
 * that is {@code lifecycle.unknown-pipeline}, the same code the write side answers. Telling them apart
 * needs the artifact, which is why this read consults it: answering one code for both left a caller
 * spending its whole timeout on a typo and then blaming the data.
 */
public final class PipelineObservationQueryService {

    /** The stored-artifact kind a lifecycle verb can observe; any other kind is not a pipeline at all. */
    private static final String PIPELINE_KIND = "pipeline";
    private static final String PIPELINE_ID_ARGUMENT = "pipelineId";

    private final ArtifactQueryService artifacts;
    private final ObservationStore observations;
    private final SnapshotObservations snapshotObservations;
    private final ExecutionPlans plans;
    private final Clock clock;
    private final Supplier<List<String>> members;
    private final PipelineStatusDiagnostics diagnostics;

    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations) {
        this(artifacts, observations, ExecutionPlans.NONE);
    }

    /** As above, answering a status with the plan its pipeline's current run was submitted on, from {@code plans}. */
    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans) {
        this(artifacts, observations, plans, List::of);
    }

    /**
     * As above, also naming the members of the cluster - {@code members}, by stable id - the plan was not worked
     * out for.
     */
    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans, Supplier<List<String>> members) {
        this(artifacts, observations, plans, members, PipelineStatusDiagnostics.NONE, Clock.systemUTC());
    }

    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans, Supplier<List<String>> members, PipelineStatusDiagnostics diagnostics) {
        this(artifacts, observations, plans, members, diagnostics, Clock.systemUTC());
    }

    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans, Supplier<List<String>> members, Clock clock) {
        this(artifacts, observations, plans, members, PipelineStatusDiagnostics.NONE, clock);
    }

    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans, Supplier<List<String>> members, Clock clock, PipelineStatusDiagnostics diagnostics) {
        this(artifacts, observations, plans, members, diagnostics, clock);
    }

    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans, Supplier<List<String>> members, PipelineStatusDiagnostics diagnostics, Clock clock) {
        this(artifacts, observations, plans, members, diagnostics, clock,
                (id, currentOnly) -> observations.read(id).map(observation -> new SnapshotObservation(observation, true)));
    }

    public PipelineObservationQueryService(ArtifactQueryService artifacts, ObservationStore observations,
            ExecutionPlans plans, Supplier<List<String>> members, PipelineStatusDiagnostics diagnostics, Clock clock,
            SnapshotObservations snapshotObservations) {
        this.diagnostics = Objects.requireNonNull(diagnostics, "diagnostics");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts");
        this.observations = Objects.requireNonNull(observations, "observations");
        this.snapshotObservations = Objects.requireNonNull(snapshotObservations, "snapshotObservations");
        this.plans = Objects.requireNonNull(plans, "plans");
        this.members = Objects.requireNonNull(members, "members");
    }

    /**
     * The pipeline's lifecycle state, with the coded reason its run died when there is one, the plan its current
     * run was submitted on where one is recorded, and the members of the cluster that plan was not worked out for.
     */
    public PipelineStatus status(String pipelineId) {
        return findStatusWithPlan(pipelineId).orElseThrow(() -> unobserved(pipelineId));
    }

    /**
     * The pipeline's status as {@link #status} answers it, without the plan: what a reader following the state
     * as it changes asks for on every poll. The plan changes only when a new run is submitted, so reading it on
     * every poll would be a read thrown away each time.
     */
    public PipelineStatus lifecycleStatus(String pipelineId) {
        Observation observation = require(pipelineId);
        return statusOf(observation);
    }

    /** Returns the latest status when an observation exists, without turning an unobserved pipeline into an error. */
    public Optional<PipelineStatus> findStatus(String pipelineId) {
        return findObservation(pipelineId).map(this::statusOf);
    }

    Optional<Observation> findObservation(String pipelineId) {
        Objects.requireNonNull(pipelineId, PIPELINE_ID_ARGUMENT);
        return observations.read(pipelineId);
    }

    /** One read keeps state, measurement times and snapshot progress on the same publication. */
    public record Read(PipelineStatus status, PipelineMetrics metrics, PipelineSnapshot snapshot) { }
    public Optional<Read> findRead(String pipelineId) {
        Objects.requireNonNull(pipelineId,PIPELINE_ID_ARGUMENT);
        return observations.read(pipelineId).map(this::publication);
    }

    Map<String, Read> findReads(List<String> ids) {
        if (ids.isEmpty()) return Map.of();
        var result = new java.util.HashMap<String, Read>();
        observations.readAll(ids).forEach((id, value) -> result.put(id, publication(value)));
        return Map.copyOf(result);
    }

    private Read publication(Observation value) {
        return new Read(statusOf(value),
                new PipelineMetrics(value.pipelineId(),value.metrics(),value.positions(),value.facts()),
                new PipelineSnapshot(value.pipelineId(),value.snapshot()));
    }

    /** Returns an observed status with its current execution plan, without requiring an observation to exist. */
    public Optional<PipelineStatus> findStatusWithPlan(String pipelineId) {
        Objects.requireNonNull(pipelineId, PIPELINE_ID_ARGUMENT);
        return observations.read(pipelineId).map(observation -> withCurrentPlan(statusOf(observation), pipelineId));
    }

    /** Returns the status already carried by a catalog item with the current run plan, without rereading it. */
    public Optional<PipelineStatus> findStatusWithPlan(PipelineCatalogItem item) {
        Objects.requireNonNull(item, "item");
        PipelineCatalogItem.Status status = item.status();
        if (status.observedState() == null) {
            return Optional.empty();
        }
        PipelineState effective = status.state() == PipelineCatalogItem.DisplayState.FAILED
                && status.failure() != null ? PipelineState.FAILED : status.observedState();
        // Reuse the catalog's proof snapshot; converting it neither remeasures nor acquires authority.
        return Optional.of(withCurrentPlan(new PipelineStatus(item.id(), effective, status.failure(),
                status.observedAt(), null, List.of(), status.observedState(), status.lastIncrementalEvent()), item.id()));
    }

    /** The current plan can outlive its retained lifecycle observation during a clearing stop. */
    public record ClearingPlan(ExecutionPlan plan, List<String> awaitingRebalance) { }

    public Optional<ClearingPlan> findClearingPlan(PipelineCatalogItem item) {
        var status = item.status();
        if (status.stopState() != PipelineCatalogItem.StopState.CLEARING
                || status.state() != PipelineCatalogItem.DisplayState.STOPPED) {
            return Optional.empty();
        }
        return Optional.ofNullable(plans.current(List.of(item.id())).get(item.id()))
                .map(plan -> new ClearingPlan(plan, plan.notPlannedFor(members.get())));
    }

    Map<String, PipelineStatus> findStatuses(List<String> ids) {
        var result = new java.util.HashMap<String, PipelineStatus>();
        observations.readAll(ids).forEach((id, value) -> result.put(id, statusOf(value)));
        return Map.copyOf(result);
    }

    Map<String, PipelineState> currentEngineStates(Map<String, io.tapstate.spi.store.PipelineIntentScope> scopes) {
        return diagnostics.currentStates(scopes);
    }

    PipelineCatalogItem.SyncLag syncLagOf(Observation observation) {
        var now = clock.instant();
        if (observation != null && observation.state() == PipelineState.RUNNING
                && PendingCdcWrite.isCurrent(observation.observedAt(), now)) {
            for (var fact : observation.facts()) {
                if (!PendingCdcWrite.METRIC.equals(fact.name()) || fact.type() != MetricType.GAUGE
                        || !"ms".equals(fact.unit()) || fact.points().size() != 1) continue;
                var point = fact.points().getFirst();
                if (point.value() != null && point.value() >= 0
                        && PendingCdcWrite.isCurrent(point.observedAt(), now)) {
                    return new PipelineCatalogItem.SyncLag(PipelineCatalogItem.SyncLagState.BEHIND,
                            point.value(), point.observedAt());
                }
            }
        }
        return new PipelineCatalogItem.SyncLag(PipelineCatalogItem.SyncLagState.UNKNOWN, null, null);
    }

    PipelineStatus statusOf(Observation observation) {
        var stored = new PipelineStatus(observation.pipelineId(), observation.state(), observation.failure(),
                observation.observedAt(), null, List.of(), observation.state(), observation.lastIncrementalEvent());
        if (observation.failure() != null || (observation.state() != PipelineState.RUNNING
                && observation.state() != PipelineState.PAUSED)) return stored;
        return diagnostics.failure(observation.pipelineId(), observation.state()).map(stored::diagnosed).orElse(stored);
    }

    private PipelineStatus withCurrentPlan(PipelineStatus status, String pipelineId) {
        ExecutionPlan plan = plans.current(List.of(pipelineId)).get(pipelineId);
        return new PipelineStatus(status.pipelineId(), status.state(), status.failure(), status.observedAt(), plan,
                plan == null ? List.of() : plan.notPlannedFor(members.get()), status.observedState(),
                status.lastIncrementalEvent());
    }

    /**
     * The pipeline's open map of run statistics, the facts those statistics were measured as, and, per
     * table, the one source position it records: how far the target has confirmed writes. The stored
     * projection carries that position under a name that does not say which of the four positions it is;
     * this face gives it back its name, because the face is where somebody decides whether a run is stuck.
     */
    public PipelineMetrics metrics(String pipelineId) {
        Observation observation = require(pipelineId);
        return new PipelineMetrics(observation.pipelineId(), observation.metrics(), observation.positions(),
                observation.facts());
    }

    /** The publication and whether it can describe the load after the latest accepted intent. */
    public record SnapshotObservation(Observation observation, boolean current) { }

    @FunctionalInterface
    public interface SnapshotObservations {
        Optional<SnapshotObservation> read(String pipelineId, boolean currentOnly);
    }

    /** The pipeline's current per-table initial-load progress. */
    public PipelineSnapshot snapshot(String pipelineId) {
        return snapshot(pipelineId, true);
    }

    /** The most recently published table map and any verified current initial load. */
    public PipelineSnapshot publishedSnapshot(String pipelineId) {
        return snapshot(pipelineId, false);
    }

    private PipelineSnapshot snapshot(String pipelineId, boolean currentOnly) {
        Objects.requireNonNull(pipelineId, PIPELINE_ID_ARGUMENT);
        SnapshotObservation reading = snapshotObservations.read(pipelineId, currentOnly)
                .orElseThrow(() -> unobserved(pipelineId));
        if (currentOnly && !reading.current()) {
            return new PipelineSnapshot(pipelineId, Map.of());
        }
        Observation observation = reading.observation();
        InitialLoad load = reading.current() ? observation.initialLoad() : null;
        if (load != null) {
            ExecutionPlan plan = plans.current(List.of(pipelineId)).get(pipelineId);
            // Completion removes the active plan; its target-confirmed final observation remains history.
            boolean terminal = plan == null && load.phase(observation.state()) == InitialLoad.Phase.COMPLETED;
            if (!terminal && !load.matches(plan) || observation.observedAt() == null
                    || Duration.between(observation.observedAt(), clock.instant())
                            .compareTo(PipelineExplainService.PUBLISHER_SILENCE) >= 0) {
                load = null;
            }
        }
        return new PipelineSnapshot(observation.pipelineId(), observation.snapshot(), load, load == null ? null : load.phase(observation.state()));
    }

    private Observation require(String pipelineId) {
        Objects.requireNonNull(pipelineId, PIPELINE_ID_ARGUMENT);
        return observations.read(pipelineId).orElseThrow(() -> unobserved(pipelineId));
    }

    /**
     * Why the pipeline has no observation: no such pipeline was ever applied, or it was and has not
     * converged yet. "No such pipeline" covers two cases the same way: the id resolves to nothing at all,
     * and the id resolves to some other kind of resource (a source, a view, ...) — a lifecycle verb never
     * had a pipeline to converge either way, so both answer the permanent code rather than the transient
     * one a real pipeline mid-convergence gets. The artifact is consulted only on this path, so a normal
     * read costs one store call as before.
     */
    private TapstateException unobserved(String pipelineId) {
        boolean isPipeline = artifacts.get(pipelineId)
                .map(artifact -> PIPELINE_KIND.equals(artifact.kind()))
                .orElse(false);
        if (!isPipeline) {
            return new TapstateException(
                    LifecycleError.UNKNOWN_PIPELINE, Map.of("pipeline", pipelineId), null);
        }
        return new TapstateException(MonitorError.NO_OBSERVATION, Map.of("pipeline", pipelineId), null);
    }
}
