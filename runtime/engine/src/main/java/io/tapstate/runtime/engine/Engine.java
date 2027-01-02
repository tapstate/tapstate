package io.tapstate.runtime.engine;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.config.ProcessingGuarantee;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricNames;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointJobReadings;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.CaptureReading;
import io.tapstate.core.lifecycle.DeliveryReading;
import io.tapstate.core.lifecycle.HistogramValue;
import io.tapstate.core.lifecycle.PendingCdcWrite;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.StageReading;
import io.tapstate.core.lifecycle.NestOrigin;
import io.tapstate.core.lifecycle.NestStateReading;
import io.tapstate.core.lifecycle.SrsStoreReading;
import io.tapstate.runtime.engine.join.JoinRecomputeMetricNames;
import io.tapstate.runtime.engine.aggregate.AggregateMetricNames;
import io.tapstate.runtime.engine.nest.NestDeadLetterMetricNames;
import io.tapstate.runtime.engine.nest.NestMemoryBudget;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.engine.nest.NestStatePlacement;
import io.tapstate.runtime.engine.nest.NestStateMetricNames;
import io.tapstate.spi.store.KeyedStateStore;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.OperatorStateStores;
import io.tapstate.spi.store.ResumeMetrics;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * The data-plane execution engine: the lifecycle actuator that maps a pipeline's lifecycle to Jet
 * job operations. A pipeline runs as exactly one Jet job named by the pipeline id, so the actuator
 * can find that job again to suspend / resume / cancel it. The topology (the {@link DAG}) is built
 * elsewhere and handed in; this engine only submits and controls the job.
 *
 * <p>Jet is a subordinate execution layer, not the source of truth: jobs carry no durable offset
 * snapshot ({@link ProcessingGuarantee#NONE}) and may be discarded and re-submitted at any time.
 * Continuation truth lives in the store, so a resumed job re-reads its start position from there
 * rather than from a Jet snapshot. Rule R4: this depends on the kernel and Hazelcast only.
 */
public final class Engine {

    /**
     * How long a submission waits for a previous run of the same pipeline to finish ending. Generous
     * because the alternative is refusing a start that would have worked a moment later, and short
     * enough that a processor which never shuts down is reported rather than waited on forever.
     */
    private static final Duration PREVIOUS_RUN_BUDGET = Duration.ofSeconds(30);

    /** Reserved job metadata carrying the submitting caller's immutable complete execution identity. */
    public static final String RUN_IDENTITY_ARGUMENT = io.tapstate.core.lifecycle.ExecutionFailureRecorder.EXECUTION_IDENTITY_ARGUMENT;
    private static final String MONITOR_DEFINITION = "tapstate.monitor-definition";

    public static boolean matchesMonitorDefinition(Job job, String expected) {
        return expected != null && expected.equals(job.getConfig().getArgument(MONITOR_DEFINITION));
    }

    static final String NODE_METRICS_DEFINITION = "tapstate.node-metrics-definition";
    public static final String OPERATOR_MANIFEST_ARGUMENT = "tapstate.operator-manifest";

    private final HazelcastInstance member;
    private final Map<String, OrdinaryMetrics> ordinaryMetrics = new ConcurrentHashMap<>();

    /**
     * The layer behind the nest state maps, asked how much a namespace holds altogether. Absent on a run
     * that keeps its state in memory alone, where what is in memory is all there is.
     */
    private final OperatorStateStores operatorStateStores;

    public Engine(HazelcastInstance member) {
        this(member, (OperatorStateStores) null);
    }

    /** An engine that can also say how much of a nest's state is on the layer behind its memory. */
    public Engine(HazelcastInstance member, KeyedStateStore nestState) {
        this(member, nestState == null ? null : OperatorStateStores.stateOnly("default", nestState));
    }

    /** An engine resolving each nest namespace through the deployment's operator-state stores. */
    public Engine(HazelcastInstance member, OperatorStateStores operatorStateStores) {
        this.member = Objects.requireNonNull(member, "member");
        this.operatorStateStores = operatorStateStores;
        member.getUserContext().putIfAbsent(io.tapstate.core.lifecycle.ExecutionFailureRecorder.USER_CONTEXT_KEY,
                new io.tapstate.core.lifecycle.ExecutionFailureRecorder() {
                    @Override public java.util.function.Consumer<Throwable> forExecution(
                            String pipelineId, long jobId, java.io.Serializable identity) {
                        return JobFailureRegistry.of(member).forExecution(pipelineId, jobId, identity)::record;
                    }
                    @Override public java.util.function.Consumer<Throwable> forProcessor(
                            String pipelineId, long jobId, long executionId, java.io.Serializable identity) {
                        return JobFailureRegistry.of(member).forProcessor(pipelineId, jobId, executionId, identity)::record;
                    }
                });
    }

    /**
     * Submits the pipeline's topology as a Jet job named by the pipeline id. Idempotent: if a job
     * under that name is already active it is left running and returned, so a repeated convergence
     * pass does not start a second job for the same pipeline.
     *
     * <p>Clears any failure {@link JobFailureRegistry} recorded for this pipeline id first: a fresh
     * submission means a fresh run (the caller only submits after driving the pipeline back toward
     * RUNNING), so a cause an earlier run recorded must not be mistaken for this one's while it is
     * still healthy. A submission that finds the job already active clears a registry entry that was
     * never set, which is a no-op.
     */
    public void submit(String pipelineId, DAG dag) {
        submit(pipelineId, dag, Set.of(), NestSettings.defaults());
    }

    /**
     * As above, first holding {@code stateNamespaces} to what {@code settings} asks them to keep in memory.
     *
     * <p>Before the job and not after: a state map is created the first moment a vertex asks for it, and
     * what a map holds is fixed as it is created. Applied afterwards the numbers would be accepted, change
     * nothing, and report nothing - the run would sit on the process-wide figure while its own artifact
     * named another.
     *
     * <p>A submission naming no namespaces configures none, which is what a pipeline with no nest in it
     * does.
     */
    public void submit(String pipelineId, DAG dag, Set<String> stateNamespaces, NestSettings settings) {
        refuseIfLost(pipelineId);
        NestMemoryBudget.applyTo(member, stateNamespaces, settings);
        submitJob(pipelineId, dag);
    }

    /** Submits after pinning every nest namespace to the database the compiled artifact resolved. */
    public void submit(String pipelineId, DAG dag, Map<String, String> stateDatabases,
            NestSettings settings) {
        submitTracked(pipelineId, dag, stateDatabases, settings);
    }

    /** Submits the run and returns its exact job identity, including an already active submission. */
    public long submitTracked(String pipelineId, DAG dag, Map<String, String> stateDatabases,
            NestSettings settings) {
        refuseIfLost(pipelineId);
        configureNestState(stateDatabases, settings);
        return submitJob(pipelineId, dag).getId();
    }

    /** Submits under one immutable execution identity, refusing an active same-name job from another run. */
    public Run submitRun(String pipelineId, DAG dag, Map<String, String> stateDatabases, NestSettings settings,
            java.io.Serializable originalIdentity) {
        return submitRun(pipelineId, dag, stateDatabases, settings, originalIdentity, null, null, false, null);
    }

    /** New operator-state runs carry their original complete placement set in immutable job metadata. */
    public Run submitRun(String pipelineId, DAG dag, Map<String, String> stateDatabases, NestSettings settings,
            OperatorRunManifest original) {
        return submitRun(pipelineId, dag, stateDatabases, settings, original, null, false);
    }

    public Run submitRun(String pipelineId, DAG dag, Map<String, String> stateDatabases, NestSettings settings,
            OperatorRunManifest original, PipelineNodeMetrics.Definition metricsDefinition) {
        return submitRun(pipelineId, dag, stateDatabases, settings, original, metricsDefinition, false);
    }

    /** Enables bounded terminal metric capture only for explicitly finite, node-observed jobs. */
    public Run submitRun(String pipelineId, DAG dag, Map<String, String> stateDatabases, NestSettings settings,
            OperatorRunManifest original, PipelineNodeMetrics.Definition metricsDefinition, boolean retainTerminalMetrics) {
        return submitRun(pipelineId, dag, stateDatabases, settings, original, metricsDefinition, retainTerminalMetrics, null);
    }

    /** Optional identity of the artifacts used to assemble a direct copy. Older jobs have no such evidence. */
    public Run submitRun(String pipelineId, DAG dag, Map<String, String> stateDatabases, NestSettings settings,
            OperatorRunManifest original, PipelineNodeMetrics.Definition metricsDefinition, boolean retainTerminalMetrics,
            String monitorDefinition) {
        Objects.requireNonNull(original, "original");
        if (!original.pipelineId().equals(pipelineId)) throw new IllegalArgumentException("operator manifest belongs to another pipeline");
        return submitRun(pipelineId, dag, stateDatabases, settings, original.executionIdentity(), original, metricsDefinition,
                metricsDefinition != null && retainTerminalMetrics, monitorDefinition);
    }

    private Run submitRun(String pipelineId, DAG dag, Map<String, String> stateDatabases, NestSettings settings,
            java.io.Serializable originalIdentity, OperatorRunManifest manifest,
            PipelineNodeMetrics.Definition metricsDefinition, boolean retainTerminalMetrics, String monitorDefinition) {
        Objects.requireNonNull(originalIdentity, "originalIdentity");
        refuseIfLost(pipelineId);
        Job previous = jobNamed(pipelineId);
        try {
            if (previous != null && !previous.getStatus().isTerminal() && previous.getStatus() != JobStatus.COMPLETING) {
                JobConfig config = previous.getConfig();
                if (!originalIdentity.equals(config.getArgument(RUN_IDENTITY_ARGUMENT))
                        || !Objects.equals(manifest, config.getArgument(OPERATOR_MANIFEST_ARGUMENT))) throw runRefused(pipelineId);
            }
        } catch (com.hazelcast.jet.core.JobNotFoundException vanished) {
            throw runRefused(pipelineId);
        }
        configureNestState(stateDatabases, settings);
        Job submitted = submitJob(pipelineId, dag, originalIdentity, manifest, metricsDefinition, retainTerminalMetrics, monitorDefinition);
        JobConfig config;
        try {
            config = submitted.getConfig();
            if (!originalIdentity.equals(config.getArgument(RUN_IDENTITY_ARGUMENT))
                    || !Objects.equals(manifest, config.getArgument(OPERATOR_MANIFEST_ARGUMENT))) throw runRefused(pipelineId);
        } catch (com.hazelcast.jet.core.JobNotFoundException vanished) {
            throw runRefused(pipelineId);
        }
        JobFailureRegistry.of(member).forJob(submitted.getId(), config);
        return new Run(pipelineId, originalIdentity, submitted, manifest);
    }

    /** Application bootstrap calls this after member startup; MapStore initialization never queries Jet. */
    public List<OperatorRunManifest> operatorManifests() {
        var originals = new ArrayList<OperatorRunManifest>();
        for (Job job : member.getJet().getJobs()) {
            if (job.getStatus().isTerminal() || job.getStatus() == JobStatus.COMPLETING) continue;
            JobConfig config = job.getConfig();
            if (config.getArgument(RUN_IDENTITY_ARGUMENT) == null && config.getArgument(OPERATOR_MANIFEST_ARGUMENT) == null) continue;
            originals.add(requireOperatorManifest(job, config));
        }
        return List.copyOf(originals);
    }

    private static OperatorRunManifest requireOperatorManifest(Job job, JobConfig config) {
        Object value = config.getArgument(OPERATOR_MANIFEST_ARGUMENT);
        String name = checkedForRead(job).getName();
        if (!(value instanceof OperatorRunManifest manifest) || !manifest.pipelineId().equals(name)
                || !manifest.executionIdentity().equals(config.getArgument(RUN_IDENTITY_ARGUMENT))) throw runRefused(String.valueOf(name));
        return manifest;
    }

    /** The returned handle never resolves the Pipeline name again, even after another run replaces it. */
    public Optional<Run> findRun(String pipelineId, java.io.Serializable originalIdentity) {
        Objects.requireNonNull(originalIdentity, "originalIdentity");
        try {
            Job job = jobNamed(pipelineId);
            if (job == null) return Optional.empty();
            JobConfig config = job.getConfig();
            if (!originalIdentity.equals(config.getArgument(RUN_IDENTITY_ARGUMENT))) return Optional.empty();
            OperatorRunManifest manifest = config.getArgument(OPERATOR_MANIFEST_ARGUMENT) == null
                    ? null : requireOperatorManifest(job, config);
            return Optional.of(new Run(pipelineId, originalIdentity, job, manifest));
        } catch (com.hazelcast.jet.core.JobNotFoundException vanished) {
            return Optional.empty();
        }
    }

    /** Captures one marked job and its original placements; later operations never resolve its name again. */
    public Optional<Run> captureRun(String pipelineId, long jobId, java.io.Serializable identity) {
        refuseIfLost(pipelineId);
        try {
            var job = member.getJet().getJob(jobId);
            if (job == null) return Optional.empty();
            if (!pipelineId.equals(job.getName())) throw runRefused(pipelineId);
            var manifest = requireOperatorManifest(job, job.getConfig());
            if (!identity.equals(manifest.executionIdentity())) throw runRefused(pipelineId);
            return Optional.of(new Run(pipelineId, identity, job, manifest));
        } catch (com.hazelcast.jet.core.JobNotFoundException vanished) {
            return Optional.empty();
        }
    }

    /** Captures the current marked job and its original placements. */
    public Optional<Run> captureRun(String pipelineId) {
        try {
            Job job = jobNamed(pipelineId);
            if (job == null) return Optional.empty();
            OperatorRunManifest original = requireOperatorManifest(job, checkedForRead(job).getConfig());
            return Optional.of(new Run(pipelineId, original.executionIdentity(), job, original));
        } catch (com.hazelcast.jet.core.JobNotFoundException vanished) {
            return Optional.empty();
        }
    }

    public record RunMetrics(long jobId, OperatorRunManifest manifest, CaptureReading captured,
            DeliveryReading delivered, StageReading stages, long executionId) {}

    /** Time covered by both sides of a single live metrics collection. */
    public record Movement(long job, long execution, Instant sampledThrough, CaptureReading source, DeliveryReading target) {}

    public record CompletedNodeMetrics(PipelineNodeMetrics.Graph graph, Instant observedThrough,
            List<PipelineNodeMetrics.Minute> minutes) {}

    private record PausedMetrics(long revision, long executionId, Map<ResumeMetrics.Producer, Long> starts) {}

    private static final class OrdinaryMetrics {
        final long jobId;
        final AtomicReference<PausedMetrics> pause = new AtomicReference<>();
        final AtomicReference<OrdinaryResume> resume = new AtomicReference<>();

        OrdinaryMetrics(long jobId) { this.jobId = jobId; }
    }

    public boolean hasOrdinaryResume(String pipelineId) {
        var state = ordinaryMetrics.get(pipelineId);
        return state != null && state.resume.get() != null;
    }

    public enum MetricResumeMatch { AWAITING_ORDER, RAW, CARRY }

    /** A baseline is pinned to one logical intent and the first proved successor of its paused execution. */
    public static final class OrdinaryResume {
        private final ResumeMetrics.Binding binding;
        private final PausedMetrics pause;
        private final UUID coordinator;
        private long resumedExecution;
        private boolean refused;
        private boolean retriedLookup;

        private OrdinaryResume(ResumeMetrics.Binding binding, PausedMetrics pause, UUID coordinator) {
            this.binding = binding;
            this.pause = pause;
            this.coordinator = coordinator;
        }

        public ResumeMetrics.Binding binding() { return binding; }
        public ResumeMetrics.Window window(long jobId, Map<ResumeMetrics.Producer, Long> starts) {
            var slots = new java.util.EnumMap<ResumeMetrics.Producer, ResumeMetrics.Slot>(ResumeMetrics.Producer.class);
            starts.forEach((producer, start) -> slots.put(producer, new ResumeMetrics.Slot(start,
                    pause.starts().containsKey(producer) && !pause.starts().get(producer).equals(start))));
            return new ResumeMetrics.Window(binding.revision(), jobId, slots);
        }
        public boolean isPausedExecution(long execution) { return pause.executionId() == execution; }

        private synchronized MetricResumeMatch match(HazelcastInstance member, long job, long execution) {
            if (refused || execution == pause.executionId()) return MetricResumeMatch.RAW;
            if (resumedExecution == 0) {
                var order = JetLiveExecution.orderedExecution(member, job);
                if (order == null && !retriedLookup) {
                    retriedLookup = true;
                    return MetricResumeMatch.AWAITING_ORDER;
                }
                if (order == null || !coordinator.equals(order.coordinator()) || order.current() != execution
                        || order.previous() != pause.executionId()) {
                    refused = true;
                    return MetricResumeMatch.RAW;
                }
                resumedExecution = execution;
            }
            if (resumedExecution != execution) refused = true;
            return refused ? MetricResumeMatch.RAW : MetricResumeMatch.CARRY;
        }
    }

    /** A local, non-serializable handle for the one concrete job whose configuration was verified. */
    public final class Run {
        private final String pipelineId;
        private final java.io.Serializable identity;
        private final Job job;
        private final OperatorRunManifest originalManifest;
        private Run(String pipelineId, java.io.Serializable identity, Job job, OperatorRunManifest originalManifest) {
            this.pipelineId = pipelineId; this.identity = identity; this.job = job;
            this.originalManifest = originalManifest;
        }
        public long jobId() { return checkedForRead(job).getId(); }
        /** Original Job metadata only; no processor, reader or commit completion is inferred. */
        public JobStatus status(){return job.getStatus();}
        public OperatorRunManifest operatorManifest() {
            if (originalManifest == null || !identity.equals(originalManifest.executionIdentity())
                    || !originalManifest.equals(requireOperatorManifest(job, checkedForRead(job).getConfig()))) throw runRefused(pipelineId);
            return originalManifest;
        }
        /** Read all producer windows from one collection on the captured Job. */
        public Optional<RunMetrics> metrics() {
            if (!isCarryingAJob()) return Optional.empty();
            var manifest = operatorManifest();
            var collected = checkedForRead(job).getMetrics();
            return Optional.of(new RunMetrics(jobId(), manifest, SourceArrivals.reading(collected),
                    deliveryIn(collected), stageDurationsIn(collected), sampledExecution(collected)));
        }

        /** A cached metrics collection must not be mistaken for a new observation. */
        public Optional<Movement> movement(String expectedDefinition) {
            if (!matchesMonitorDefinition(job, expectedDefinition))
                return Optional.empty();
            if (status() != JobStatus.RUNNING || failureFact().isPresent()) return Optional.empty();
            long id = jobId();
            var current = JetLiveExecution.current(member, id);
            if (current.isEmpty()) return Optional.empty();
            var collected = checkedForRead(job).getMetrics();
            long execution = sampledExecution(collected);
            if (execution == 0 || execution != current.getAsLong() || !current.equals(JetLiveExecution.current(member, id))
                    || status() != JobStatus.RUNNING) return Optional.empty();
            return movementIn(collected, id, execution,
                    JetLiveExecution.historyParticipantAddresses(member, id, execution));
        }

        /** Captures sealed node readings and the immutable definition from the same execution. */
        public Optional<CompletedNodeMetrics> nodeMetrics() {
            boolean completedWithRetainedMetrics = completed() && job.getConfig().isStoreMetricsAfterJobCompletion();
            if ((!isCarryingAJob() && !completedWithRetainedMetrics)
                    || !(job.getConfig().getArgument(NODE_METRICS_DEFINITION) instanceof PipelineNodeMetrics.Definition definition)) {
                return Optional.empty();
            }
            var collected = job.getMetrics();
            long executionId = sampledExecution(collected);
            if (executionId == 0) return Optional.empty();
            var starts = collected.get(MetricNames.EXECUTION_START_TIME);
            var participants = starts.stream().map(point -> point.tag(MetricTags.ADDRESS))
                    .filter(Objects::nonNull).collect(java.util.stream.Collectors.toSet());
            if (participants.size() != definition.plannedMembers()) return Optional.empty();
            long earliestStart = starts.stream().mapToLong(Measurement::value).min().orElseThrow();
            // A participant reports -1 until its execution starts. The retained graph's start is immutable.
            if (earliestStart < 0) return Optional.empty();
            Instant startedAt = Instant.ofEpochMilli(earliestStart);
            var execution = new PipelineNodeMetrics.Execution(jobId(), executionId);
            var graph = definition.forExecution(execution, startedAt);
            var minutes = NodeMetricReads.completed(collected, execution, startedAt);
            return Optional.of(new CompletedNodeMetrics(graph, Instant.now(), minutes));
        }

        public void rememberMetricPause(long revision, long execution, Map<ResumeMetrics.Producer, Long> starts) {
            if (execution == 0) return;
            var created = new OrdinaryMetrics(jobId());
            var state = ordinaryMetrics.compute(pipelineId,
                    (id, before) -> before != null && before.jobId == jobId() ? before : created);
            if (state == created) {
                job.getFuture().whenComplete((ignored, failure) -> ordinaryMetrics.remove(pipelineId, created));
            }
            state.pause.set(new PausedMetrics(revision, execution, Map.copyOf(starts)));
        }

        public OrdinaryResume prepareMetricResume(ResumeMetrics.Binding binding) {
            var state = ordinaryMetrics.get(pipelineId);
            var pause = state == null || state.jobId != jobId() ? null : state.pause.get();
            if (pause == null || pause.revision() != binding.baseline().pauseRevision()) return null;
            var order = JetLiveExecution.orderedExecution(member, jobId());
            if (order == null || order.status() != JobStatus.SUSPENDED || order.current() != pause.executionId()) return null;
            return new OrdinaryResume(binding, pause, order.coordinator());
        }

        public void activateMetricResume(OrdinaryResume resume) {
            var state = ordinaryMetrics.get(pipelineId);
            if (state != null && state.jobId == jobId()) state.resume.set(resume);
        }

        public OrdinaryResume metricResume() {
            var state = ordinaryMetrics.get(pipelineId);
            return state == null || state.jobId != jobId() ? null : state.resume.get();
        }

        public MetricResumeMatch matchMetricResume(OrdinaryResume resume, long execution) {
            return resume.match(member, jobId(), execution);
        }

        public ResumeMetrics.PauseProjection metricPauseProjection(long execution,
                Map<ResumeMetrics.Producer, Long> starts) {
            var resume = metricResume();
            if (execution == 0 || resume == null || matchMetricResume(resume, execution) != MetricResumeMatch.CARRY) {
                return null;
            }
            return new ResumeMetrics.PauseProjection(resume.binding().baseline(), resume.window(jobId(), starts));
        }

        public Optional<DeliveryReading> deliveryBeforeStop() {
            return isCarryingAJob() ? Optional.of(deliveryReading(job, false)) : Optional.empty();
        }

        public boolean isCarryingAJob() { return !isLost() && !checkedForRead(job).getStatus().isTerminal(); }
        public boolean completed() {
            return !isLost() && job.getStatus() == JobStatus.COMPLETED
                    && identity.equals(job.getConfig().getArgument(RUN_IDENTITY_ARGUMENT));
        }
        public void suspend() { requireLive(); job.suspend(); }
        public java.util.OptionalLong suspendedNativeExecution() {
            var ordered = JetLiveExecution.orderedExecution(member, jobId());
            return ordered != null && ordered.status() == JobStatus.SUSPENDED && ordered.current() != 0
                    ? java.util.OptionalLong.of(ordered.current()) : java.util.OptionalLong.empty();
        }

        /** Proves a fresh iteration whose initialized native members match the admitted execution. */
        public boolean initializedAfter(long previous, boolean sameJob, java.util.Set<String> members) {
            var ordered = JetLiveExecution.orderedExecution(member, jobId());
            return ordered != null && ordered.status() == JobStatus.RUNNING && ordered.current() != previous
                    && ordered.current() != 0 && (!sameJob || ordered.previous() == previous)
                    && !members.isEmpty()
                    && JetLiveExecution.historyParticipantAddresses(member, jobId(), ordered.current()).equals(members);
        }

        public void resume() { requireLive(); job.resume(); }
        public void cancel() {
            if (!isLost() && !job.getStatus().isTerminal()) job.cancel();
            JobFailureRegistry.of(member).retireRun(pipelineId, job.getId(), identity);
        }
        public Optional<Throwable> failure() { return failureFact().map(io.tapstate.core.common.FailureFact::cause); }
        public Optional<io.tapstate.core.common.FailureFact> failureFact() {
            var lost = Engine.this.lost(pipelineId);
            if (lost.isPresent()) return failures().fact().filter(fact -> !ranOutOfMemory(fact.cause())).or(() -> lost.map(io.tapstate.core.common.FailureFact::new));
            if (job.getStatus() != JobStatus.FAILED) return Optional.empty();
            var recorded = failures().fact();
            if (recorded.isPresent()) return recorded;
            try { job.getFuture().join(); return Optional.empty(); }
            catch (CancellationException cancelled) { return Optional.empty(); }
            catch (CompletionException failed) {
                Throwable cause = failed.getCause() == null ? failed : failed.getCause();
                return cause instanceof CancellationException ? Optional.empty() : Optional.of(new io.tapstate.core.common.FailureFact(cause));
            }
        }
        public boolean awaitTerminal(Duration budget) { return !isLost() && awaitJob(job, budget); }

        /** Waits for this exact job once cancellation has been submitted by the stop worker. */
        public boolean awaitTerminal() {
            if (isLost()) return false;
            try {
                job.getFuture().toCompletableFuture().get();
                return true;
            } catch (CancellationException | ExecutionException over) {
                return true;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        private JobFailureRegistry.Recorder failures() {
            // A processor may attach after this handle was obtained. This is a read of the original pair only.
            return JobFailureRegistry.of(member).existing(pipelineId, job.getId(), identity);
        }
        private void requireLive() {
            refuseIfLost(pipelineId);
            if (job.getStatus().isTerminal()) throw new TapstateException(EngineError.NO_SUCH_JOB, Map.of("pipeline", pipelineId), null);
            if (!identity.equals(job.getConfig().getArgument(RUN_IDENTITY_ARGUMENT))) throw runRefused(pipelineId);
        }
    }

    private static TapstateException runRefused(String pipelineId) {
        return new TapstateException(EngineError.EXECUTION_NOT_AUTHORIZED, Map.of("pipeline", pipelineId), null);
    }

    /** Validates and pins placement before capture or graph construction performs a side effect. */
    public void configureNestState(Map<String, String> stateDatabases, NestSettings settings) {
        NestStatePlacement.applyTo(member, stateDatabases, settings);
    }

    /**
     * Refuses, with the coded reason, once this engine's member has been shut down for want of memory; does
     * nothing while it runs. Asked before any job operation that would need the member, including by a caller
     * with work to do before it gets as far as this engine, so that nothing is started for a job that cannot
     * be.
     */
    public void refuseIfLost(String pipelineId) {
        lost(pipelineId).ifPresent(refusal -> {
            throw refusal;
        });
    }

    /**
     * Whether this engine's member has been shut down for want of memory, from the moment its out-of-memory
     * handling starts taking it down. Nothing on the member can be reached from then on, and for as long as that
     * shutdown lasts a job on it can still be ending where no lookup sees it any more.
     */
    public boolean isLost() {
        return MemberOutOfMemory.of(member).isPresent();
    }

    /**
     * Starts the pipeline's job, its state placement already fixed by the caller. One path for every
     * submission rather than one per overload: what a clustered run is held to -- split-brain protection,
     * no engine-side re-planning of a changed cluster, and a previous run that has to be over first -- is
     * carried here, so an overload cannot be added that quietly starts a run without any of it.
     */
    private Job submitJob(String pipelineId, DAG dag) { return submitJob(pipelineId, dag, null, null, null, false, null); }

    private Job submitJob(String pipelineId, DAG dag, java.io.Serializable originalIdentity,
            OperatorRunManifest manifest, PipelineNodeMetrics.Definition metricsDefinition, boolean retainTerminalMetrics, String monitorDefinition) {
        if (originalIdentity == null) JobFailureRegistry.of(member).clear(pipelineId);
        awaitPreviousRunOver(pipelineId);
        JobConfig config = new JobConfig()
                .setName(pipelineId)
                .setProcessingGuarantee(ProcessingGuarantee.NONE)
                .setSplitBrainProtection(true)
                // Who re-plans a run for a changed cluster is a decision this product makes, not one the
                // engine makes underneath it. Left on, the engine would restart the job itself on whatever
                // members remain -- with no claim taken, no execution generation allocated, and therefore
                // nothing anywhere able to tell the new run from the old one it replaced. Off, a run whose
                // members changed ends, and what starts in its place is submitted deliberately, once, by
                // whoever holds the pipeline.
                .setAutoScaling(false)
                .setStoreMetricsAfterJobCompletion(metricsDefinition != null && retainTerminalMetrics);
        if (originalIdentity != null) config.setArgument(RUN_IDENTITY_ARGUMENT, originalIdentity);
        if (manifest != null) config.setArgument(OPERATOR_MANIFEST_ARGUMENT, manifest);
        if (metricsDefinition != null) config.setArgument(NODE_METRICS_DEFINITION, metricsDefinition);
        if (monitorDefinition != null) config.setArgument(MONITOR_DEFINITION, monitorDefinition);
        return member.getJet().newJobIfAbsent(dag, config);
    }

    /**
     * Waits, briefly and only when it applies, for a previous run of this pipeline to finish ending.
     *
     * <p>Submitting by name is absent-safe, but "absent" is not what it sounds like: asked for a job
     * under a name whose previous job is still winding down, the engine hands that dying job back and
     * starts nothing -- and says nothing, so the caller has a job object, no exception, and no run.
     * Measured on 20 consecutive cancel-then-submit rounds: the same job id came back every time, its
     * status settling at FAILED, with nothing thrown. Waiting for the old run to be over removes it just
     * as consistently, which is why this is a wait rather than a retry.
     *
     * <p>Only a job that is ending is waited for. One that is running or held is the ordinary
     * absent-safe case -- a second pass over a pipeline already carried by a job -- and waiting for that
     * would be waiting for the pipeline to stop.
     *
     * <p>A wait that runs out refuses with a code instead of submitting into the silence. The previous
     * run not ending is the caller's problem to see: submitting anyway would report a start that did not
     * happen, which is the failure this whole method exists to stop.
     */
    private void awaitPreviousRunOver(String pipelineId) {
        Job previous = member.getJet().getJob(pipelineId);
        if (previous == null || previous.getStatus() != JobStatus.COMPLETING) {
            return;
        }
        if (!awaitJob(previous, PREVIOUS_RUN_BUDGET)) {
            throw new TapstateException(
                    EngineError.JOB_STILL_ENDING,
                    Map.of("pipeline", pipelineId, "seconds", PREVIOUS_RUN_BUDGET.toSeconds()), null);
        }
    }

    /** Pauses the pipeline's running job. The job is kept so it can be resumed. */
    public void suspend(String pipelineId) {
        requireJob(pipelineId).suspend();
    }

    /**
     * Resumes the pipeline's suspended job. Under the no-snapshot guarantee this re-runs the
     * topology, so the source re-reads its start position from the store rather than a Jet snapshot.
     */
    public void resume(String pipelineId) {
        requireJob(pipelineId).resume();
    }

    /**
     * Cancels the pipeline's job. Idempotent: a pipeline with no running job is already stopped, so
     * the job side is a no-op. The pipeline-private continuation the store holds (its consumer cursor,
     * private operator state and sink watermark) is cleared separately when the source store is
     * present; this actuator owns the job side.
     *
     * <p>Always releases any failure the {@link JobFailureRegistry} recorded for this pipeline, live job
     * or not: a stop is the terminal verb for a failed pipeline, and its job is already terminal by then —
     * so the release must not hide behind the live-job guard, or the recorded exception (and its whole
     * cause graph) would stay referenced for the rest of the member's life. By the time a stop is driven,
     * the converge side has already read the failure and moved the pipeline to the observable FAILED
     * state, so nothing is lost by forgetting it here.
     */
    public void cancel(String pipelineId) {
        Job job = liveJob(pipelineId);
        if (job != null) {
            job.cancel();
        }
        JobFailureRegistry.of(member).clear(pipelineId);
    }

    /**
     * Waits for the pipeline's job to be over, up to {@code budget}: true once it is, false if the budget
     * ran out with the job still running. A pipeline with no job has nothing to wait for and is over by
     * definition.
     *
     * <p>A cancel only asks. The job goes on running while it winds down, and a processor writing state
     * as it closes writes it after the cancel has returned - so anything that lets go of what the job was
     * writing to has to wait here first, or it lets go of it while the job is still filling it back in.
     * How the job ended does not matter to the caller: cancelled, failed and completed are equally over.
     *
     * <p>The budget is what keeps a stuck job from holding up the caller indefinitely, and a false answer
     * is a real answer rather than a failure - the caller is expected to have a way of finishing later
     * what it could not safely do now.
     */
    /**
     * Whether a job for this pipeline exists here and has not ended. A member that has never run the
     * pipeline answers false, which is the whole reason this is asked: a process that has just come up
     * cannot tell "running elsewhere in my own past" from "not running" through any failure it holds,
     * because it holds none.
     *
     * <p>A suspended job counts as carrying the pipeline. It is being held on purpose and a resume
     * continues it; treating it as absent would submit a second job over a paused one.
     */
    public boolean hasLiveJob(String pipelineId) {
        Job job = jobNamed(pipelineId);
        if (job == null) {
            return false;
        }
        JobStatus status = job.getStatus();
        return status != JobStatus.FAILED && status != JobStatus.COMPLETED;
    }

    /** Success of the exact submitted job; absence, cancellation and a different run prove nothing. */
    public boolean completed(String pipelineId, long jobId) {
        if (isLost()) {
            return false;
        }
        Job job = jobNamed(pipelineId);
        return job != null && job.getId() == jobId && job.getStatus() == JobStatus.COMPLETED;
    }

    public boolean awaitTerminal(String pipelineId, Duration budget) {
        Job job = jobNamed(pipelineId);
        if (job == null) {
            return true;
        }
        return awaitJob(job, budget);
    }

    private static boolean awaitJob(Job job, Duration budget) {
        try {
            job.getFuture().toCompletableFuture().get(budget.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (CancellationException | ExecutionException over) {
            return true;
        } catch (TimeoutException stillRunning) {
            return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * The failure of the pipeline's job if it died on its own, or empty while it runs, has no job, or
     * was ended by a cancel. A Jet job reaches FAILED both when it throws and when it is cancelled, so a
     * bare status check cannot tell a real failure from a stop; the terminal future tells them apart —
     * a cancelled job completes with a {@link CancellationException}, a failed one with its own cause.
     * The job is terminal here, so joining its future returns or throws at once without blocking.
     *
     * <p>Checks the {@link JobFailureRegistry} first: once a job's terminal result is durable, Jet tears
     * down the live context backing {@code job.getFuture()} and later reconstructs a cause-free mock
     * throwable from the failure's stored text (measured: production loses the real cause this way the
     * large majority of the time, a race of a few milliseconds wide). A processor that caught the real
     * exception records it there before that teardown can happen, so a hit is always the real cause. Only
     * a job that failed for a reason no processor recorded — a fault inside Jet itself, for one — falls
     * through to asking Jet, which after that same teardown can answer with the degraded mock instead.
     *
     * <p>A member shut down for want of memory cannot be asked about its jobs at all: every job it ran died with
     * it, so the loss is the failure. The one exception is a cause the registry already holds, which is still
     * readable: a job that had died of it before the member went down died of that, not of the loss, and it is
     * the cause that names what an operator has to change. A recorded cause that is itself the heap running out,
     * anywhere down its chain, is the loss as a processor caught it, and is answered as the loss.
     */
    public Optional<Throwable> failureOf(String pipelineId) { return failureFactOf(pipelineId).map(io.tapstate.core.common.FailureFact::cause); }

    public Optional<io.tapstate.core.common.FailureFact> failureFactOf(String pipelineId) {
        Optional<TapstateException> lost = lost(pipelineId);
        if (lost.isPresent()) {
            Optional<io.tapstate.core.common.FailureFact> recorded = JobFailureRegistry.of(member).fact(pipelineId)
                    .filter(fact -> !ranOutOfMemory(fact.cause()));
            return recorded.isPresent() ? recorded : lost.map(io.tapstate.core.common.FailureFact::new);
        }
        Job job = jobNamed(pipelineId);
        if (job == null || job.getStatus() != JobStatus.FAILED) {
            return Optional.empty();
        }
        Optional<io.tapstate.core.common.FailureFact> recorded = JobFailureRegistry.of(member).fact(pipelineId);
        if (recorded.isPresent()) {
            return recorded;
        }
        try {
            job.getFuture().join();
            return Optional.empty();
        } catch (CancellationException cancelled) {
            return Optional.empty();
        } catch (CompletionException failed) {
            Throwable cause = failed.getCause() != null ? failed.getCause() : failed;
            return cause instanceof CancellationException ? Optional.empty() : Optional.of(new io.tapstate.core.common.FailureFact(cause));
        }
    }

    /**
     * The number of records the pipeline's live job has driven to its output sinks, or empty when it
     * has no live job. The count is the received count summed over the output-sink vertices - serve
     * sinks and view materializations alike - so a
     * filter earlier in the chain is reflected in it. It reads the job's last collected metrics, so a
     * freshly submitted job reports a low or zero count until the first collection; a stopped pipeline
     * reports empty, matching the live-state projection the rest of the read face carries.
     */
    public OptionalLong recordCount(String pipelineId) {
        Job job = liveJob(pipelineId);
        if (job == null) {
            return OptionalLong.empty();
        }
        long reached = checkedForRead(job).getMetrics().get(MetricNames.RECEIVED_COUNT).stream()
                .filter(Engine::isOutputSink)
                .mapToLong(Measurement::value)
                .sum();
        return OptionalLong.of(reached);
    }

    /**
     * How far each chain of the pipeline's live job trails the bound combined for it, keyed by chain;
     * empty when it has no live job and for a job whose sinks have no such distance to report.
     *
     * <p>A chain reported by more than one sink is kept at its widest reading. Two sinks fed the same
     * chain are two frontiers over it, and the pipeline has only got as far as whichever is furthest
     * behind; combining them any other way reports a pipeline healthier than any sink in it really is.
     *
     * <p>Like the record count this reads the job's last collected statistics, so a freshly submitted job
     * reports nothing until the first collection. Absence here is "not measured", never "measured at
     * zero" - the two call for opposite responses, and a zero standing in for an unwired reading is the
     * frontier-lag alarm's blind spot rather than its quiet state.
     */
    public Map<String, Long> frontierGaps(String pipelineId) {
        return byChain(pipelineId, FrontierMetricNames::chainOf);
    }

    /**
     * How long each chain of the pipeline has had its durable position pinned where it is, in
     * milliseconds, keyed by chain; empty when it has no live job and for a job whose chains are not
     * pinned.
     *
     * <p>This is what says a frontier has stopped at all. The distance beside it reads zero for a chain
     * held back by pending changes upstream and zero again for one keeping up, so on its own it cannot
     * raise anything; read together they say a chain is pinned, for how long, and which of the two pins
     * it is. The duration is also the one in the unit the consequence is measured in — a pinned position
     * is racing the source's retention window, and that window is kept in time, not in positions.
     *
     * <p>A chain reported by more than one sink is kept at its longest reading, for the same reason a
     * distance is kept at its widest: the pipeline is only as unpinned as its most stuck sink.
     */
    public Map<String, Long> frontierStalls(String pipelineId) {
        return byChain(pipelineId, FrontierMetricNames::stalledChainOf);
    }

    /**
     * How many changes each namespace of the pipeline could never place in a document, keyed by namespace;
     * empty when it has no live job and for a job whose nests have discarded nothing.
     *
     * <p>The one number about a nest that nothing else can stand in for. A pipeline discarding every row it
     * reads and one discarding none produce the same documents, run the same queues and report the same
     * throughput - the rows counted here were never going to appear in any document, so no assertion about
     * the output distinguishes the two. Absent rather than zero for a namespace that discarded nothing, for
     * the reason the state readings are: "not measured" and "measured at nothing" call for opposite
     * responses, and this is one where the second is the quiet state worth being able to trust.
     *
     * <p>Kept at its highest per namespace rather than summed, because every processor of a vertex on a
     * member reports that member's running total rather than its own share.
     */
    public Map<String, Long> nestDeadLetters(String pipelineId) {
        return byChain(pipelineId, NestDeadLetterMetricNames::namespaceOf);
    }

    /**
     * What the aggregate steps of the pipeline report about themselves, keyed by the reading's name, which
     * is its kind and then the step; empty when it has no live job or no aggregate step.
     *
     * <p>The sizes among them are as of the last pass a step finished over its state, and a step that has
     * not finished one reports none: absent is "not measured yet", and zero is "measured at nothing".
     */
    public Map<String, Long> aggregateReadings(String pipelineId) {
        return byChain(pipelineId, AggregateMetricNames::readingOf);
    }

    /**
     * How many rows the large rebuilds of the pipeline have sent so far, keyed by the namespace the
     * rebuilt dimension lives in; empty when it has no live job and while no rebuild large enough to
     * report is under way. Two rebuilds under way in one namespace are added together: the key each one
     * is about is a value out of a row, and a reading that leaves the engine is not keyed by one.
     *
     * <p>Read beside {@link #joinRecomputeExpected}, which says how many rows that rebuild has
     * altogether. The distance between the two is the whole of what this says: while it is open the
     * target holds half the old value of one dimension row and half the new one, and everything else
     * about the pipeline reads healthy - the job runs, the queues drain, the error count is zero.
     *
     * <p>Absent rather than zero, and the absence covers two different things on purpose: no rebuild is
     * running, or the one running is small enough that nobody needs telling. Both are the quiet state.
     * A rebuild that has finished keeps its last reading, which is the number it ended on.
     *
     * <p>Kept at its highest per rebuild before namespaces are added up, because a rebuild belongs to
     * whichever processor owns the key's partition and every collection of it reports that same running
     * total.
     */
    public Map<String, Long> joinRecomputeDone(String pipelineId) {
        return byNamespace(pipelineId, JoinRecomputeMetricNames::doneSubjectOf);
    }

    /**
     * About how many rows each large rebuild of the pipeline has altogether, keyed the same way and
     * empty in the same cases as {@link #joinRecomputeDone}.
     *
     * <p>An estimate read off the index rather than a count: counting it exactly would mean walking
     * every page of the bucket before walking them again to rebuild it, which is the cost the reading
     * exists to warn about.
     */
    public Map<String, Long> joinRecomputeExpected(String pipelineId) {
        return byNamespace(pipelineId, JoinRecomputeMetricNames::expectedSubjectOf);
    }

    /**
     * The rebuild readings {@code subjectOf} names, at their highest per rebuild and then added per
     * namespace. Two steps because the two are different facts: one rebuild is reported by every
     * processor at the same running total, so the highest of those is the reading; two rebuilds in one
     * namespace are two pieces of work, so their readings add.
     */
    private Map<String, Long> byNamespace(String pipelineId, Function<String, String> subjectOf) {
        return sumByNamespace(byChain(pipelineId, subjectOf));
    }

    private static Map<String, Long> sumByNamespace(Map<String, Long> subjects) {
        Map<String, Long> perNamespace = new HashMap<>();
        subjects.forEach((subject, reading) ->
                perNamespace.merge(JoinRecomputeMetricNames.namespaceOf(subject), reading, Long::sum));
        return perNamespace;
    }

    /**
     * How many rows of each table the pipeline's live job has had confirmed by its targets, broken out by
     * the source operation that produced them: table, then operation symbol, then the running total. Empty
     * when it has no live job, and a table with nothing confirmed is absent rather than present at zero.
     *
     * <p>Counts from two sinks over the same table are <strong>added</strong>, unlike the per-chain
     * readings above which are kept at their widest. The difference is what each one measures: a distance
     * is one fact two sinks each have a view of, so a pipeline is as far behind as its furthest-behind
     * sink; a delivery is work done, and a row written to two targets was written twice. That is also what
     * the record count this sits beside has always reported, summed over the output sinks.
     */
    public Map<String, Map<String, Long>> recordsDelivered(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? Map.of() : deliveredRowsIn(job.getMetrics());
    }

    /**
     * What the durable store behind each change ring the pipeline's live job reads has cost, keyed by ring;
     * empty when it has no live job. Each ring's source leaves its own member's counts, so a ring whose store
     * ran on a member hosting none of its sources is absent rather than zero.
     */
    public Map<String, SrsStoreReading> srsStoreReadings(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? Map.of() : SrsStoreReadings.readings(checkedForRead(job).getMetrics());
    }

    /** This job's own source-input counters, never a shared physical capture's account. */
    public CaptureReading capturedRows(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? CaptureReading.NONE : SourceArrivals.reading(checkedForRead(job).getMetrics());
    }

    /**
     * The delivery counts in {@code collected}, by table and source operation. Separated from finding
     * the job because that is the half with no behaviour in it: which names are read, which are passed
     * over, and how two sinks' figures combine are decisions, and a decision reachable only through a
     * running job is a decision nothing checks.
     */
    static Map<String, Map<String, Long>> deliveredRowsIn(JobMetrics collected) {
        Map<String, Map<String, Long>> byTable = new HashMap<>();
        for (String metric : collected.metrics()) {
            JetDeliveryGauge.Delivered delivered = JetDeliveryGauge.deliveredOf(metric);
            if (delivered == null) {
                continue;
            }
            for (Measurement measurement : collected.get(metric)) {
                byTable.computeIfAbsent(delivered.table(), ignored -> new HashMap<>())
                        .merge(delivered.op(), measurement.value(), Long::sum);
            }
        }
        return byTable;
    }

    /**
     * How many bytes of payload the pipeline's live job has had confirmed by its targets, by table; empty
     * when it has no live job, and absent for a table with nothing confirmed.
     *
     * <p>Added over sinks like the counts beside it and unlike the per-chain distances, for the reason
     * that decides between them: a row written to two targets was written twice, and its payload crossed
     * twice.
     */
    public Map<String, Long> bytesDelivered(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? Map.of() : settledBytesIn(job.getMetrics());
    }

    /**
     * The settled payload sizes in {@code collected}, by table. Added over the sinks like the counts and
     * unlike the distances: a row written to two targets was written twice and its payload crossed twice.
     */
    static Map<String, Long> settledBytesIn(JobMetrics collected) {
        Map<String, Long> byTable = new HashMap<>();
        for (String metric : collected.metrics()) {
            String table = JetDeliveryGauge.carriedTableOf(metric);
            if (table == null) {
                continue;
            }
            for (Measurement measurement : collected.get(metric)) {
                byTable.merge(table, measurement.value(), Long::sum);
            }
        }
        return byTable;
    }

    /**
     * How long the rows of each table have taken to reach a target, from the source's stamp to the
     * confirmed write, as one distribution per table over the registered bounds; empty when the pipeline
     * has no live job, and absent for a table with nothing confirmed.
     *
     * <p>Added over sinks, bucket by bucket, like the counts and unlike the per-chain distances: a row
     * written to two targets was delivered twice, and each delivery took as long as it took.
     */
    public Map<String, HistogramValue> deliveryDurations(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? Map.of() : settledDurationsIn(job.getMetrics());
    }

    /** CDC-only measurements, summed over writers in the same job. */
    public CdcDeliveryTotals cdcDelivery(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? null : cdcDeliveryIn(job.getMetrics());
    }

    /** An empty sink supplies no evidence about source capture progress. */
    static PendingCdcWrite pendingCdcWriteIn(JobMetrics metrics, Instant now) {
        PendingCdcWrite oldest = null;
        for (Measurement measurement : metrics.get(JetDeliveryGauge.OLDEST_PENDING_CDC)) {
            long eventMillis = measurement.value();
            long sampleMillis = measurement.timestamp();
            Instant at = Instant.ofEpochMilli(sampleMillis);
            if (eventMillis <= 0 || eventMillis > sampleMillis || !PendingCdcWrite.isCurrent(at, now)) continue;
            long age = sampleMillis - eventMillis;
            if (oldest == null || age > oldest.ageMillis()
                    || (age == oldest.ageMillis() && at.isAfter(oldest.observedAt()))) {
                oldest = new PendingCdcWrite(age, at);
            }
        }
        return oldest;
    }

    static CdcDeliveryTotals cdcDeliveryIn(JobMetrics metrics) {
        var counts = metrics.get(JetDeliveryGauge.CDC_COUNT);
        var totals = metrics.get(JetDeliveryGauge.CDC_TOTAL_MILLIS);
        if (counts.isEmpty() || counts.size() != totals.size()) {
            return null;
        }
        Map<CdcWriterScrape, Long> millisByWriter = new HashMap<>();
        for (Measurement total : totals) {
            if (millisByWriter.put(CdcWriterScrape.of(total), total.value()) != null) {
                return null;
            }
        }
        long count = 0;
        long millis = 0;
        for (Measurement measurement : counts) {
            Long total = millisByWriter.remove(CdcWriterScrape.of(measurement));
            if (total == null) {
                return null;
            }
            count += measurement.value();
            millis += total;
        }
        return new CdcDeliveryTotals(count, millis);
    }

    private record CdcWriterScrape(String member, String execution, String vertex, String processor, long timestamp) {
        static CdcWriterScrape of(Measurement measurement) {
            return new CdcWriterScrape(measurement.tag(MetricTags.MEMBER), measurement.tag(MetricTags.EXECUTION),
                    measurement.tag(MetricTags.VERTEX), measurement.tag(MetricTags.PROCESSOR), measurement.timestamp());
        }
    }

    /**
     * The delivery-duration distributions in {@code collected}, by table. A table is read back only when
     * all three of its parts are present and its buckets are as many as the registered bounds need: a
     * distribution with a bucket missing is not a distribution short one bucket, it is a collection that
     * caught a sink half-way through reporting, and it is left out rather than read as a shape.
     */
    static Map<String, HistogramValue> settledDurationsIn(JobMetrics collected) {
        HistogramBounds bounds = HistogramBounds.RECORD_DELIVERY_DURATION;
        Map<String, Long> counts = new HashMap<>();
        Map<String, Long> sums = new HashMap<>();
        Map<String, long[]> buckets = new HashMap<>();
        Map<String, Integer> bucketsSeen = new HashMap<>();
        for (String metric : collected.metrics()) {
            String countTable = JetDeliveryGauge.durationCountTableOf(metric);
            if (countTable != null) {
                for (Measurement measurement : collected.get(metric)) {
                    counts.merge(countTable, measurement.value(), Long::sum);
                }
                continue;
            }
            String sumTable = JetDeliveryGauge.durationSumTableOf(metric);
            if (sumTable != null) {
                for (Measurement measurement : collected.get(metric)) {
                    sums.merge(sumTable, measurement.value(), Long::sum);
                }
                continue;
            }
            JetDeliveryGauge.DurationBucket bucket = JetDeliveryGauge.durationBucketOf(metric);
            if (bucket == null || bucket.index() < 0 || bucket.index() >= bounds.buckets()) {
                continue;
            }
            long[] perBucket = buckets.computeIfAbsent(bucket.table(), ignored -> new long[bounds.buckets()]);
            for (Measurement measurement : collected.get(metric)) {
                perBucket[bucket.index()] += measurement.value();
            }
            bucketsSeen.merge(bucket.table(), 1, Integer::sum);
        }
        Map<String, HistogramValue> byTable = new HashMap<>();
        counts.forEach((table, count) -> {
            long[] perBucket = buckets.get(table);
            if (perBucket == null || bucketsSeen.getOrDefault(table, 0) != bounds.buckets()
                    || !sums.containsKey(table)) {
                return;
            }
            List<Long> bucketCounts = new ArrayList<>(perBucket.length);
            for (long bucketCount : perBucket) {
                bucketCounts.add(bucketCount);
            }
            byTable.put(table, bounds.value(count, sums.get(table) / 1000.0, bucketCounts));
        });
        return byTable;
    }

    /**
     * Where the pipeline's live job spends its time: one distribution per stage of how long that stage's
     * units of work took, over the registered bounds, with the moment timing began; nothing when it has
     * no live job or no stage has timed anything yet.
     *
     * <p>Added over the processors of one stage, bucket by bucket: a vertex may run as several processors
     * and each times its own share of the work, so the stage's distribution is the sum of theirs. The
     * start is the latest of theirs, for the reason the delivery start is the latest of its sinks'.
     */
    public StageReading stageDurations(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? StageReading.NONE : stageDurationsIn(checkedForRead(job).getMetrics());
    }

    /**
     * The stage distributions in {@code collected}. A stage is read back only when its count, its sum and
     * every bucket are present — a distribution caught with a bucket missing is a collection that caught a
     * processor half-way through reporting, and it is left out rather than read as a shape.
     */
    static StageReading stageDurationsIn(JobMetrics collected) {
        HistogramBounds bounds = HistogramBounds.PROCESS_DURATION;
        Map<String, Long> counts = new HashMap<>();
        Map<String, Long> sums = new HashMap<>();
        Map<String, long[]> buckets = new HashMap<>();
        Map<String, Integer> bucketsSeen = new HashMap<>();
        long since = Long.MIN_VALUE;
        for (String metric : collected.metrics()) {
            JetStageGauge.Part part = JetStageGauge.partOf(metric);
            // A statistic named for something that is not a stage of this build's graph is skipped here,
            // the way a bucket index out of range is skipped below. The job's statistics are aggregated
            // across members, so a rolling upgrade puts a stage word this build has never heard of in
            // front of this loop; carrying it into the reading, whose constructor exists to refuse a
            // stage outside the closed set, would throw out of the publish that called this. The driver
            // reads a throw from there as a failure to converge, so a pipeline running perfectly well
            // would be reported, once a second, as one the server keeps failing to bring up.
            if (part == null || !Stage.attributeValues().contains(part.stage())) {
                continue;
            }
            for (Measurement measurement : collected.get(metric)) {
                switch (part.kind()) {
                    case JetStageGauge.COUNT -> counts.merge(part.stage(), measurement.value(), Long::sum);
                    case JetStageGauge.SUM_MICROS -> sums.merge(part.stage(), measurement.value(), Long::sum);
                    case JetStageGauge.SINCE -> since = Math.max(since, measurement.value());
                    case JetStageGauge.BUCKET -> {
                        if (part.bucket() < 0 || part.bucket() >= bounds.buckets()) {
                            continue;
                        }
                        buckets.computeIfAbsent(part.stage(), ignored -> new long[bounds.buckets()])[part.bucket()]
                                += measurement.value();
                    }
                    default -> {
                    }
                }
            }
            if (JetStageGauge.BUCKET.equals(part.kind()) && part.bucket() >= 0 && part.bucket() < bounds.buckets()) {
                bucketsSeen.merge(part.stage(), 1, Integer::sum);
            }
        }
        Map<String, HistogramValue> byStage = new HashMap<>();
        counts.forEach((stage, count) -> {
            long[] perBucket = buckets.get(stage);
            if (perBucket == null || bucketsSeen.getOrDefault(stage, 0) != bounds.buckets()
                    || !sums.containsKey(stage)) {
                return;
            }
            List<Long> bucketCounts = new ArrayList<>(perBucket.length);
            for (long bucketCount : perBucket) {
                bucketCounts.add(bucketCount);
            }
            byStage.put(stage, bounds.value(count, sums.get(stage) / 1_000_000.0, bucketCounts));
        });
        if (byStage.isEmpty() || since == Long.MIN_VALUE) {
            return StageReading.NONE;
        }
        return new StageReading(byStage, Instant.ofEpochMilli(since));
    }

    /**
     * The moment the pipeline's live job began counting what it has delivered, as epoch milliseconds;
     * empty when no live writer reports its start.
     *
     * <p>The <strong>latest</strong> start among its sinks, not the earliest, and the choice is a trade
     * rather than a plain reading. A total summed over sinks that began at different moments is not exactly
     * true of either instant: the earliest is the only window that contains every term, so on containment
     * alone it would win. What decides it the other way is what a start is read for. It is how a consumer
     * is told the series began again, and the one reading that corrupts a rate is a total that drops with
     * no such signal beside it. A sink that restarts resets its own count, so the sum drops; taking the
     * latest moves this instant forward in the same breath and the drop reads as the restart it is, while
     * taking the earliest would leave it as a counter going backwards, which is the one thing a start time
     * exists to make impossible. A sink joining a running pipeline is read as a restart too, which loses
     * the history before it rather than reporting a rate that never happened.
     */
    public OptionalLong countingSince(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? OptionalLong.empty() : deliveryStart(job.getMetrics());
    }

    private static long sampledExecution(JobMetrics metrics) {
        var starts = metrics.get(MetricNames.EXECUTION_START_TIME);
        if (starts.isEmpty()) return 0;
        String execution = starts.getFirst().tag(MetricTags.EXECUTION);
        if (execution == null) return 0;
        for (var name : metrics.metrics()) {
            for (var measurement : metrics.get(name)) {
                var attempt = measurement.tag(MetricTags.EXECUTION);
                if (attempt != null && !attempt.equals(execution)) return 0;
            }
        }
        return com.hazelcast.jet.Util.idFromString(execution);
    }

    private static OptionalLong deliveryStart(JobMetrics metrics) {
        return metrics.get(JetDeliveryGauge.SINCE_METRIC).stream().mapToLong(Measurement::value).max();
    }

    /** Reads the outbound facts and their startup provenance from the same job metrics collection. */
    public DeliveryReading deliveryReading(String pipelineId) {
        Job job = liveJob(pipelineId);
        return job == null ? DeliveryReading.NONE : deliveryReading(job, true);
    }

    private DeliveryReading deliveryReading(Job job, boolean includePending) {
        long jobId = checkedForRead(job).getId();
        OptionalLong execution = JetLiveExecution.forHistory(member, jobId);
        JobMetrics metrics = checkedForRead(job).getMetrics();
        var evidence = execution.isPresent() && execution.equals(JetLiveExecution.forHistory(member, jobId))
                ? new RateSample.StartupEvidence(jobId, execution.getAsLong(),
                        outboundZeroAt(metrics, com.hazelcast.jet.Util.idToString(execution.getAsLong()),
                                JetLiveExecution.historyParticipantAddresses(member, jobId, execution.getAsLong())))
                : null;
        return deliveryIn(metrics, evidence, includePending);
    }

    private static DeliveryReading deliveryIn(JobMetrics metrics) {
        return deliveryIn(metrics, null, true);
    }

    private static DeliveryReading deliveryIn(JobMetrics metrics, RateSample.StartupEvidence evidence, boolean includePending) {
        Map<String, Long> incrementalBySource = highestIn(metrics, JetDeliveryGauge::incrementalSourceOf);
        OptionalLong since = deliveryStart(metrics);
        if (since.isEmpty()) {
            return evidence == null && incrementalBySource.isEmpty() ? DeliveryReading.NONE
                    : new DeliveryReading(Map.of(), Map.of(), Map.of(), null, Map.of(), null, null,
                            evidence, incrementalBySource);
        }
        return new DeliveryReading(deliveredRowsIn(metrics), settledBytesIn(metrics),
                highestIn(metrics, JetDeliveryGauge::reachedTableOf),
                Instant.ofEpochMilli(since.getAsLong()), settledDurationsIn(metrics), cdcDeliveryIn(metrics),
                includePending ? pendingCdcWriteIn(metrics, Instant.now()) : null, evidence, incrementalBySource);
    }

    static Optional<Movement> movementIn(JobMetrics collected, long id, long execution, Set<String> participants) {
        if (outboundZeroAt(collected, com.hazelcast.jet.Util.idToString(execution), participants) == null)
            return Optional.empty();
        // Event age can be absent for pending rows. Match the idle flag and counters to each writer's scrape.
        var starts = collected.get(JetDeliveryGauge.SINCE_METRIC);
        var writers = new HashSet<CdcWriterScrape>();
        for (var start : starts) writers.add(CdcWriterScrape.of(start));
        for (var metric : List.of(JetDeliveryGauge.HAS_PENDING_WRITES, JetDeliveryGauge.CDC_COUNT,
                JetDeliveryGauge.CDC_TOTAL_MILLIS)) {
            var missing = new HashSet<>(writers);
            for (var point : collected.get(metric)) {
                if (!missing.remove(CdcWriterScrape.of(point)) || point.value() < 0
                        || (metric.equals(JetDeliveryGauge.HAS_PENDING_WRITES) && point.value() != 0))
                    return Optional.empty();
            }
            if (!missing.isEmpty()) return Optional.empty();
        }
        long sinkAt = starts.stream()
                .mapToLong(Measurement::timestamp).min().orElse(0);
        long through = Math.min(SourceArrivals.oldestCounterSample(collected), sinkAt);
        if (through <= 0) return Optional.empty();
        return Optional.of(new Movement(id, execution, Instant.ofEpochMilli(through),
                SourceArrivals.reading(collected), deliveryIn(collected)));
    }

    static Instant outboundZeroAt(JobMetrics metrics, String execution, Set<String> participants) {
        if (participants.isEmpty()) return null;
        // Job metrics combine independently collected member snapshots. A member's entire snapshot can be absent.
        Set<String> reported = new HashSet<>();
        for (Measurement point : metrics.get(MetricNames.EXECUTION_START_TIME)) {
            if (execution.equals(point.tag(MetricTags.EXECUTION))) reported.add(point.tag(MetricTags.ADDRESS));
        }
        if (!reported.equals(participants)) return null;

        Map<CdcWriterScrape, Long> starts = new HashMap<>();
        for (Measurement point : metrics.get(JetDeliveryGauge.SINCE_METRIC)) {
            var writer = CdcWriterScrape.of(point);
            if (!execution.equals(writer.execution()) || writer.member() == null
                    || writer.vertex() == null || writer.processor() == null || point.value() <= 0
                    || !reported.contains(point.tag(MetricTags.ADDRESS))
                    || starts.putIfAbsent(writer, point.value()) != null) return null;
        }
        Set<CdcWriterScrape> writers = new HashSet<>();
        for (Measurement point : metrics.get(MetricNames.RECEIVED_COUNT)) {
            // Jet emits a received count for each sink tasklet input, even before the tasklet receives a row.
            if (execution.equals(point.tag(MetricTags.EXECUTION))
                    && SinkProcessor.class.getSimpleName().equals(point.tag(MetricTags.PROCESSOR_TYPE))) {
                writers.add(CdcWriterScrape.of(point));
            }
        }
        if (!writers.equals(starts.keySet())) return null;
        for (String name : metrics.metrics()) {
            if (JetDeliveryGauge.deliveredOf(name) == null && JetDeliveryGauge.carriedTableOf(name) == null) continue;
            for (Measurement point : metrics.get(name)) {
                if (!starts.containsKey(CdcWriterScrape.of(point))) return null;
            }
        }
        // At the earliest initialization all writers that contribute to these totals were still at zero.
        return starts.values().stream().min(Long::compareTo).map(Instant::ofEpochMilli).orElse(null);
    }

    /**
     * The event time of the newest row of each table the pipeline's live job has had confirmed, as epoch
     * milliseconds; empty when it has no live job, and absent for a table with nothing confirmed.
     *
     * <p>A reading, not a distance. How far behind a table is has to be worked out against the clock at the
     * moment somebody asks, because it goes on growing while nothing arrives -- a distance recorded in the
     * run would stand still for exactly as long as the pipeline did.
     *
     * <p>Two sinks over one table keep the newer reading: a row confirmed by either is a row that reached a
     * target, and the question this answers is how recent the newest such row is.
     */
    public Map<String, Long> newestDeliveredEventTime(String pipelineId) {
        return byChain(pipelineId, JetDeliveryGauge::reachedTableOf);
    }

    /**
     * The pipeline's per-chain readings whose metric names {@code chainOf} recognises, each kept at its
     * highest across every sink that reported it. A metric name it does not recognise is skipped, so the
     * readings that share this shape stay separate despite riding the same collection.
     */
    private Map<String, Long> byChain(String pipelineId, Function<String, String> chainOf) {
        Job job = liveJob(pipelineId);
        return job == null ? Map.of() : highestIn(checkedForRead(job).getMetrics(), chainOf);
    }

    public CheckpointJobReadings checkpointJobReadings(String pipelineId) {
        Job job = liveJob(pipelineId);
        if (job == null) return new CheckpointJobReadings(Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of());
        JobMetrics collected = checkedForRead(job).getMetrics();
        return new CheckpointJobReadings(highestIn(collected, FrontierMetricNames::chainOf),
                highestIn(collected, FrontierMetricNames::stalledChainOf),
                highestIn(collected, NestDeadLetterMetricNames::namespaceOf),
                sumByNamespace(highestIn(collected, JoinRecomputeMetricNames::doneSubjectOf)),
                sumByNamespace(highestIn(collected, JoinRecomputeMetricNames::expectedSubjectOf)),
                highestIn(collected, AggregateMetricNames::readingOf));
    }

    /**
     * The widest reading in {@code collected} for each key {@code chainOf} names. Kept at its widest and
     * not added, unlike the two above: a distance is one fact several sinks each have a view of, so the
     * answer is the furthest-behind of them, while a delivery is work done by each.
     */
    static Map<String, Long> highestIn(JobMetrics collected, Function<String, String> chainOf) {
        Map<String, Long> highest = new HashMap<>();
        for (String metric : collected.metrics()) {
            String chain = chainOf.apply(metric);
            if (chain == null) {
                continue;
            }
            for (Measurement measurement : collected.get(metric)) {
                highest.merge(chain, measurement.value(), Math::max);
            }
        }
        return highest;
    }

    /**
     * What each namespace of the pipeline's nest state looks like right now, keyed by namespace; empty
     * when it has no live job and for a job whose nests report nothing.
     *
     * <p>Every processor instance of one vertex reads the same shared counters and the same map, so they
     * all report the same numbers and a namespace is kept at its highest reading rather than summed - a sum
     * would multiply every count by however many instances the vertex happened to run as.
     *
     * <p>Like the record count this reads the job's last collected statistics, so a freshly submitted job
     * reports nothing until the first collection. A namespace that reports nothing is absent rather than
     * present at zero: "not measured" and "measured empty" call for opposite responses, and a state layer
     * that stopped reporting would otherwise read as one that had emptied.
     */
    public Map<String, NestStateReading> nestStateReadings(String pipelineId) {
        Job job = liveJob(pipelineId);
        if (job == null) {
            return Map.of();
        }
        JobMetrics collected = checkedForRead(job).getMetrics();
        Map<String, Map<String, Long>> byNamespace = new HashMap<>();
        for (String metric : collected.metrics()) {
            NestStateMetricNames.Reading reading = NestStateMetricNames.readingOf(metric);
            if (reading == null) {
                continue;
            }
            for (Measurement measurement : collected.get(metric)) {
                byNamespace.computeIfAbsent(reading.namespace(), ignored -> new HashMap<>())
                        .merge(reading.kind(), measurement.value(), Math::max);
            }
        }
        OperatorMapBindings bindings = OperatorMapBindings.resolve(member, false);
        Map<String, NestStateReading> readings = new HashMap<>();
        var dataMembers = member.getCluster().getMembers().stream().filter(value -> !value.isLiteMember())
                .map(value -> value.getUuid().toString()).collect(java.util.stream.Collectors.toSet());
        var keySamples = io.tapstate.runtime.engine.nest.NestStateSamples.keyAccess(collected, dataMembers);
        var diagnostics = io.tapstate.runtime.engine.nest.NestStateSamples.diagnostics(collected);
        byNamespace.forEach((namespace, kinds) -> {
            var reading = NestStateMetricNames.readingFrom(kinds, stored(namespace));
            var measured = diagnostics.get(namespace);
            if (measured != null) {
                if (measured.rootsSince() != null) reading = reading.withRootsRendered(measured.rootsRendered(), measured.rootsSince());
                if (measured.commits() != null) reading = reading.withCommits(measured.commits());
                if (measured.weight() != null) reading = reading.withWeight(measured.weight());
            }
            readings.put(namespace, reading.withContext(keySamples.get(namespace), originOf(bindings, namespace)));
        });
        return readings;
    }

    /**
     * Where a namespace sits in the pipeline's definition, read off the placement its hot map was installed
     * for on this member; null where this member holds no such map, which leaves the reading unnamed rather
     * than wrongly named.
     */
    private static NestOrigin originOf(OperatorMapBindings bindings, String namespace) {
        if (bindings == null) {
            return null;
        }
        return bindings.placementOf(namespace)
                .filter(placement -> placement.resource() == OperatorPlacement.Resource.NEST_STATE)
                .map(placement -> new NestOrigin(placement.stepId(), placement.pathId(), placement.namespace()))
                .orElse(null);
    }

    /**
     * How much the layer behind the memory holds for {@code namespace}, asked here rather than published
     * from the run: it is a question about a namespace as a whole, so its cost is what the namespace holds
     * rather than what an event touched, and asking it as state is written would put that cost on every
     * write. Here it is paid once per namespace by whoever is reporting.
     */
    private OptionalLong stored(String namespace) {
        if (operatorStateStores == null) {
            return OptionalLong.empty();
        }
        String database = NestStatePlacement.databaseOf(
                member, namespace, operatorStateStores.defaultDatabase());
        return OptionalLong.of(operatorStateStores.inDatabase(database).state().count(namespace));
    }

    /**
     * Whether a measurement belongs to an output-sink vertex, which the builder names by one of two
     * prefixes: a serve sink delivering outward, or a view materializing into the state store. Both
     * are places records reach, and a pipeline may carry either alone - counting only the serve
     * prefix would report zero for a view-only pipeline whose data is flowing correctly.
     */
    private static boolean isOutputSink(Measurement measurement) {
        String vertex = measurement.tag(MetricTags.VERTEX);
        return vertex != null
                && (vertex.startsWith(PipelineDagBuilder.SERVE_VERTEX_PREFIX)
                        || vertex.startsWith(PipelineDagBuilder.VIEW_VERTEX_PREFIX));
    }

    /**
     * The pipeline's live job, or {@code null} when it has none. A completed or cancelled job is
     * kept under its name but is not live: Jet retains terminal jobs, so a bare presence check would
     * mistake a stopped pipeline for a running one.
     */
    private Job liveJob(String pipelineId) {
        Job job = jobNamed(pipelineId);
        return job == null || checkedForRead(job).getStatus().isTerminal() ? null : job;
    }

    // A shutdown interrupt can arrive after lookup or between reads of the same Job.
    private static Job checkedForRead(Job job) {
        PeriodicReading.checkInterrupted();
        return job;
    }

    /**
     * The job named for the pipeline, or {@code null} when there is none, which is also what a member shut
     * down for want of memory has: every job went with it. Every lookup goes through here. A member that is
     * gone refuses the lookup with an error that says why nowhere, and passing that refusal on is what kept a
     * lost engine's pipelines reading as running; so a refusal from a member its out-of-memory handling took
     * down is the answer "no job". A member refusing for any other reason, the server shutting it down on
     * purpose among them, still refuses.
     */
    private Job jobNamed(String pipelineId) {
        try {
            PeriodicReading.checkInterrupted();
            var jet = member.getJet();
            PeriodicReading.checkInterrupted();
            return jet.getJob(pipelineId);
        } catch (HazelcastInstanceNotActiveException gone) {
            if (MemberOutOfMemory.of(member).isPresent()) {
                return null;
            }
            throw gone;
        }
    }

    /** Why this engine can no longer run {@code pipelineId}, as the coded failure; empty while its member runs. */
    /** Diagnoses loss only for an exact job identity already proved before this member stopped. */
    public Optional<Throwable> failureOfLostRun(String pipelineId, java.io.Serializable originalIdentity) {
        Objects.requireNonNull(originalIdentity, "originalIdentity");
        var lost = lost(pipelineId);
        if (lost.isEmpty()) return Optional.empty();
        return JobFailureRegistry.of(member).retainedRunFailure(pipelineId, originalIdentity)
                .map(retained -> retained.cause() != null && !ranOutOfMemory(retained.cause())
                        ? retained.cause() : lost.orElseThrow());
    }

    public Optional<TapstateException> lost(String pipelineId) {
        return MemberOutOfMemory.of(member).map(error ->
                new TapstateException(EngineError.OUT_OF_MEMORY, Map.of("pipeline", pipelineId), error));
    }

    /** Whether {@code failure}, or anything down its chain of causes, is the heap running out. */
    private static boolean ranOutOfMemory(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
            if (cause instanceof OutOfMemoryError) {
                return true;
            }
        }
        return false;
    }

    /**
     * The pipeline's live job, or a coded refusal when there is none to act on: {@code engine.out-of-memory}
     * once the member has been lost, {@code engine.no-such-job} otherwise.
     */
    private Job requireJob(String pipelineId) {
        refuseIfLost(pipelineId);
        Job job = liveJob(pipelineId);
        if (job == null) {
            throw new TapstateException(EngineError.NO_SUCH_JOB, Map.of("pipeline", pipelineId), null);
        }
        return job;
    }
}
