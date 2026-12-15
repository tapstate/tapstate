package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.map.IMap;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkBoundedSnapshotQueryPort;
import io.tapstate.adapters.pdk.PdkTargetPreviewRenderer;
import io.tapstate.adapters.transform.StatelessTransforms;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.EventJsonValues;
import io.tapstate.core.logging.MongoUriUserInfo;
import io.tapstate.core.logging.SecretRedactor;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.messages.MessageCatalog;
import io.tapstate.runtime.engine.DagTraceBinding;
import io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.probe.PipelinePreviewEvent;
import io.tapstate.runtime.probe.PipelinePreviewProbe;
import io.tapstate.runtime.probe.PipelinePreviewRequest;
import io.tapstate.runtime.probe.PipelinePreviewStream;
import io.tapstate.spi.capture.BoundedQueryCancellation;
import io.tapstate.spi.capture.BoundedSnapshotQueryPort;
import io.tapstate.spi.store.StorePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/** Runs candidate Pipelines over exact bounded reads and request-private Jet state. */
final class BoundedPipelinePreviewExecutor implements PipelinePreviewProbe, AutoCloseable {

    private static final String DEADLINE_REASON = "the preview exceeded its 45 second execution deadline";
    private static final String SAFE_FAILURE_REASON = "the preview could not be completed safely";
    private static final String FIELD_REASON = "reason";
    private static final String FIELD_TRUNCATED = "truncated";
    private static final int MAX_DIAGNOSTIC_PARAMETER_LENGTH = 512;
    private static final Pattern URI_USERINFO = Pattern.compile("([a-zA-Z][a-zA-Z0-9+.-]*+://)[^\\s/@?#]++@");
    private static final MessageCatalog MESSAGES = MessageCatalog.bundled();

    static final String LEASE_MAP = "__preview.leases";
    private static final Logger LOG = LoggerFactory.getLogger(BoundedPipelinePreviewExecutor.class);
    private static final int MAX_WORKERS = 8;
    private static final int MAX_QUEUED_RUNS = 32;
    private static final int MAX_EVENTS = 32;
    private static final Duration LEASE_TTL = Duration.ofMinutes(5);
    private static final Duration CANCEL_JOIN = Duration.ofSeconds(2);
    private static final long MAX_RESULT_BYTES = 8L * 1024L * 1024L;

    private final StorePort storePort;
    private final ConnectorProvisioner connectors;
    private final HazelcastInstance member;
    private final NestSettings nestSettings;
    private final Clock clock;
    private final PreviewSelectionPlanner planner;
    private final Runnable snapshotQueriesCleanup;
    private final PdkTargetPreviewRenderer targetPreviewRenderer;
    private final ExecutorService workers;

    private record RuntimeResources(ExecutorService workers, BoundedSnapshotQueryPort snapshotQueries,
            Runnable cleanup) { }

    BoundedPipelinePreviewExecutor(StorePort storePort, ConnectorProvisioner connectors,
            HazelcastInstance member, NestSettings nestSettings, Clock clock) {
        this(storePort, connectors, member, nestSettings, clock, newWorkers());
    }

    /** Owns the supplied workers and shuts them down when this executor closes. */
    BoundedPipelinePreviewExecutor(StorePort storePort, ConnectorProvisioner connectors,
            HazelcastInstance member, NestSettings nestSettings, Clock clock, ExecutorService workers) {
        this(storePort, connectors, member, nestSettings, clock, pdkResources(connectors, workers));
    }

    BoundedPipelinePreviewExecutor(StorePort storePort, ConnectorProvisioner connectors,
            HazelcastInstance member, NestSettings nestSettings, Clock clock,
            BoundedSnapshotQueryPort snapshotQueries) {
        this(storePort, connectors, member, nestSettings, clock,
                new RuntimeResources(newWorkers(), Objects.requireNonNull(snapshotQueries, "snapshotQueries"), () -> { }));
    }

    private BoundedPipelinePreviewExecutor(StorePort storePort, ConnectorProvisioner connectors,
            HazelcastInstance member, NestSettings nestSettings, Clock clock, RuntimeResources resources) {
        this.storePort = Objects.requireNonNull(storePort, "storePort");
        this.connectors = Objects.requireNonNull(connectors, "connectors");
        this.member = Objects.requireNonNull(member, "member");
        this.nestSettings = Objects.requireNonNull(nestSettings, "nestSettings");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.planner = new PreviewSelectionPlanner(resources.snapshotQueries(),
                new PreviewSampleCache(member), clock);
        this.snapshotQueriesCleanup = resources.cleanup();
        this.targetPreviewRenderer = new PdkTargetPreviewRenderer(connectors);
        this.workers = Objects.requireNonNull(resources.workers(), "workers");
    }

    private static RuntimeResources pdkResources(ConnectorProvisioner connectors, ExecutorService workers) {
        PdkBoundedSnapshotQueryPort queries = new PdkBoundedSnapshotQueryPort(connectors);
        return new RuntimeResources(workers, queries, queries::close);
    }

    private static ThreadPoolExecutor newWorkers() {
        ThreadFactory threads = task -> {
            Thread thread = new Thread(task, "tapstate-preview-" + UUID.randomUUID());
            thread.setDaemon(true);
            return thread;
        };
        ThreadPoolExecutor workers = new ThreadPoolExecutor(
                2, MAX_WORKERS, 30, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(MAX_QUEUED_RUNS), threads,
                new ThreadPoolExecutor.AbortPolicy());
        workers.allowCoreThreadTimeOut(true);
        return workers;
    }

    @Override
    public PipelinePreviewStream preview(PipelinePreviewRequest request) {
        Objects.requireNonNull(request, "request");
        if (!clock.instant().isBefore(request.deadline())) {
            PipelinePreviewEvent failure = deadlineFailure(request);
            return new PipelinePreviewStream() {
                private final AtomicReference<PipelinePreviewEvent> pending = new AtomicReference<>(failure);

                @Override
                public PipelinePreviewEvent next() {
                    return pending.getAndSet(null);
                }

                @Override
                public void cancel() {
                    pending.set(null);
                }
            };
        }
        PreviewStream stream = new PreviewStream(request);
        stream.start();
        return stream;
    }

    private PipelinePreviewEvent deadlineFailure(PipelinePreviewRequest request) {
        return new PipelinePreviewEvent(request.runId(), request.candidateHash(), 0, "run.failed", clock.instant(),
                Map.of("code", ActuationError.PREVIEW_REFUSED.code(), "reason", DEADLINE_REASON));
    }

    @Override
    public void close() {
        workers.shutdownNow();
        snapshotQueriesCleanup.run();
    }

    private final class PreviewStream extends PipelinePreviewStream {

        private final PipelinePreviewRequest request;
        private final ArrayBlockingQueue<PipelinePreviewEvent> events = new ArrayBlockingQueue<>(MAX_EVENTS);
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean finished = new AtomicBoolean();
        private final AtomicReference<Job> job = new AtomicReference<>();
        private final BoundedQueryCancellation queryCancellation = new BoundedQueryCancellation();
        private final String executionId;
        private final String inputMapName;
        private final String resultMapName;
        private final String traceMapName;
        private final String leaseBase;
        private volatile String leaseKey;
        private final AtomicReference<Future<?>> worker = new AtomicReference<>();
        private volatile boolean cacheHit;
        private boolean workerStarted;

        PreviewStream(PipelinePreviewRequest request) {
            this.request = request;
            this.executionId = "preview_" + UUID.randomUUID();
            this.inputMapName = "__preview.inputs." + executionId;
            this.resultMapName = "__preview.results." + executionId;
            this.traceMapName = "__preview.trace." + executionId;
            this.leaseBase = "pipeline:" + digest(request.principal() + "\n" + request.pipelineId());
        }

        void start() {
            leaseKey = acquireLease(leaseBase, request.runId());
            try {
                worker.set(workers.submit(this::execute));
            } catch (RejectedExecutionException overloaded) {
                releaseLease();
                throw refused("the preview service is at its bounded concurrency limit");
            }
        }

        @Override
        public boolean sampleCacheHit() {
            return cacheHit;
        }

        @Override
        public PipelinePreviewEvent next() throws InterruptedException {
            if (finished.get() && events.isEmpty()) {
                return null;
            }
            long remaining = Duration.between(clock.instant(), request.deadline()).toNanos();
            if (remaining <= 0) {
                cancel();
                return deadlineFailure(request);
            }
            PipelinePreviewEvent next = events.poll(remaining, TimeUnit.NANOSECONDS);
            if (next != null) {
                return next;
            }
            if (finished.get()) {
                return null;
            }
            cancel();
            return deadlineFailure(request);
        }

        @Override
        public void cancel() {
            boolean releaseBeforeStart;
            synchronized (this) {
                if (!cancelled.compareAndSet(false, true)) {
                    return;
                }
                releaseBeforeStart = !workerStarted;
            }
            queryCancellation.cancel();
            Job active = job.get();
            if (active != null) {
                active.cancel();
            }
            if (!releaseBeforeStart) {
                StatelessTransforms.cancelPreviewJs(executionId);
            }
            Future<?> task = worker.get();
            if (task != null) {
                task.cancel(true);
            }
            if (releaseBeforeStart) {
                releaseLease();
            }
        }

        private List<StoreBackedTargetIdentities.Resolved> assessIdentities(
                PipelineResource selected, ReadOnlyArtifactSnapshot snapshot) {
            List<StoreBackedTargetIdentities.Resolved> identities = new StoreBackedTargetIdentities(
                    storePort, connectors, snapshot).resolve(selected, true);
            if (!identities.isEmpty()) {
                emit("identity.completed", Map.of("targets", identities.stream()
                        .map(StoreBackedTargetIdentities::payload).toList()));
                identities.forEach(identity -> io.tapstate.adapters.pdk.TargetIdentityProjection
                        .requireUsable(identity.plan()));
            }
            return identities;
        }

        private record CleanupResult(Throwable failure, boolean retainLease) { }

        private CleanupResult cleanupRun(Set<String> stateMaps, Throwable failure) {
            Job active = job.get();
            if (stopAndJoin(active)) {
                boolean cleanupFailed = !cleanupJoinedState(stateMaps);
                if (cleanupFailed && failure == null) failure = refused("temporary preview state could not be cleaned up");
                return new CleanupResult(failure, cleanupFailed);
            }
            if (failure == null) failure = refused("the preview job did not stop before temporary state cleanup");
            active.getFuture().whenComplete((ignored, jobFailure) -> cleanupAfterUnjoinedJob(stateMaps));
            return new CleanupResult(failure, true);
        }

        private boolean stopAndJoin(Job active) {
            if (active == null || active.getFuture().isDone()) return true;
            active.cancel();
            try {
                active.getFuture().get(CANCEL_JOIN.toMillis(), TimeUnit.MILLISECONDS);
                return true;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return active.getFuture().isDone();
            } catch (Exception stillEnding) {
                return active.getFuture().isDone();
            }
        }

        private boolean cleanupJoinedState(Set<String> stateMaps) {
            boolean cleaned = cleanupTemporaryState(stateMaps);
            try {
                StatelessTransforms.finishPreviewJs(executionId);
            } catch (RuntimeException cleanupFailure) {
                LOG.warn("Could not close preview JavaScript contexts for {}", executionId, cleanupFailure);
                cleaned = false;
            }
            return cleaned;
        }

        private Throwable observedFailure(Exception problem) {
            Throwable observed = null;
            if (!(problem instanceof InterruptedException) || !cancelled.get()) {
                observed = problem;
                if (!(problem instanceof TapstateException) && LOG.isWarnEnabled()) {
                    LOG.warn("Preview run {} failed unexpectedly (exception types: {})",
                            request.runId(), exceptionTypes(problem));
                }
            }
            if (problem instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return observed;
        }

        private record PreparedCandidate(ReadOnlyArtifactSnapshot snapshot,
                List<StoreBackedTargetIdentities.Resolved> identities, StoreBackedDagSource dagSource,
                DraftPreviewModels editModels, PipelineResource executionPipeline, DAG dag) { }

        private record PreviewOutput(String resultFormat, List<Map<String, Object>> documents,
                List<Map<String, Object>> logicalDocuments, List<Map<String, Object>> trace,
                int rootRows, DraftPreviewModels editModels) { }

        private boolean beginExecution() {
            synchronized (this) {
                if (cancelled.get()) {
                    finished.set(true);
                    releaseLease();
                    return false;
                }
                workerStarted = true;
                return true;
            }
        }

        private PreparedCandidate prepareCandidate() throws InterruptedException {
            checkActive();
            List<Resource> resources = parseCandidate();
            ReadOnlyArtifactSnapshot snapshot = ReadOnlyArtifactSnapshot.overlay(
                    storePort.artifacts(), resources);
            Resource candidate = snapshot.get(request.pipelineId()).orElse(null);
            if (!(candidate instanceof PipelineResource original)) {
                throw refused("pipelineId does not identify a compiled Pipeline resource");
            }
            PipelineResource inlined = PipelineInlining.inline(original, snapshot);
            PipelineResource selected = selectOutput(inlined, request.outputId());
            List<StoreBackedTargetIdentities.Resolved> identities = assessIdentities(selected, snapshot);
            var pruned = pruneToOutput(selected);
            StoreBackedDagSource dagSource = new StoreBackedDagSource(storePort, nestSettings, snapshot);
            DraftPreviewModels editModels = null;
            boolean explicitMatch = pruned.serve() instanceof ServeBlock.Inline serve
                    && serve.sync() != null && serve.sync().stream().anyMatch(SyncElement::hasMatchFields);
            if (request.draftModel() != null || explicitMatch) {
                var inputs = new DraftModelInputs(snapshot, storePort.schemas());
                dagSource = dagSource.forDraftModels(inputs);
                if (request.draftModel() != null) {
                    editModels = DraftPreviewModels.capture(storePort, dagSource, inputs, pruned, request.outputId(),
                            request.draftModel(), this::checkActive);
                }
            }
            PipelineResource executionPipeline = isolatedPipeline(pruned);
            DAG dag = buildPreviewDag(dagSource, executionPipeline, editModels);
            checkActive();
            return new PreparedCandidate(snapshot, identities, dagSource, editModels, executionPipeline, dag);
        }

        private DAG buildPreviewDag(
                StoreBackedDagSource dagSource, PipelineResource executionPipeline, DraftPreviewModels editModels) {
            DagTraceBinding traceBinding = new DagTraceBinding(
                    nodeId -> PreviewTraceProcessor.metaSupplier(
                            "preview.trace." + digest(nodeId), nodeId, traceMapName),
                    (nodeId, alias) -> PreviewTraceProcessor.inputMetaSupplier(
                            "preview.trace.input." + digest(nodeId + "\u0000" + alias),
                            nodeId, alias, traceMapName));
            return dagSource.previewDag(
                    executionPipeline, inputMapName, resultMapName, traceBinding, executionId, editModels);
        }

        private void emitSampleCompleted(String sampleId, PreviewSelectionPlanner.Sample sample) {
            emit("sample.completed", Map.ofEntries(
                    Map.entry("sampleId", sampleId),
                    Map.entry("complete", true),
                    Map.entry("cacheHit", sample.cacheHit()),
                    Map.entry("cachedReads", sample.cachedReads()),
                    Map.entry("rootRows", sample.rootRows()),
                    Map.entry("inputRows", sample.inputRows()),
                    Map.entry("inputBytes", sample.inputBytes()),
                    Map.entry("queryCount", sample.queryCount()),
                    Map.entry("rootSourceKeys", sample.rootSourceKeys()),
                    Map.entry("rootTruncated", sample.rootTruncated()),
                    Map.entry("repeatable", sample.repeatable())));
        }

        private PreviewOutput executeJob(PreparedCandidate prepared, PreviewSelectionPlanner.Sample sample)
                throws Exception {
            JobConfig config = new JobConfig()
                    .setName(executionId)
                    .setProcessingGuarantee(com.hazelcast.jet.config.ProcessingGuarantee.NONE)
                    .setSplitBrainProtection(true)
                    .setAutoScaling(false);
            Job submitted = member.getJet().newJob(prepared.dag(), config);
            job.set(submitted);
            waitForJob(submitted);
            List<Map<String, Object>> logicalDocuments = readLogicalDocuments();
            List<Map<String, Object>> documents = readDocuments(prepared.identities());
            PdkTargetPreviewRenderer.Result rendered = targetPreviewRenderer.render(
                    selectedTarget(prepared.executionPipeline(), prepared.snapshot()), documents, this::checkActive);
            documents = rendered.documents();
            if (EventJsonValues.encodedSize(documents, MAX_RESULT_BYTES)
                    + EventJsonValues.encodedSize(logicalDocuments, MAX_RESULT_BYTES) > MAX_RESULT_BYTES) {
                throw refused("the final preview result exceeds the 8 MiB response limit");
            }
            List<Map<String, Object>> trace = readTrace(prepared.executionPipeline());
            return new PreviewOutput(rendered.format(), documents, logicalDocuments, trace,
                    sample.rootRows(), prepared.editModels());
        }

        private void publishOutcome(Throwable failure, PreviewOutput output) {
            if (failure != null) {
                emit("run.failed", failurePayload(failure));
                return;
            }
            for (Map<String, Object> node : output.trace()) {
                emit("step.completed", node);
            }
            var resultPayload = new LinkedHashMap<String, Object>(Map.of(
                    "format", output.resultFormat(),
                    "documents", output.documents(),
                    "logicalDocuments", output.logicalDocuments(),
                    "complete", true,
                    "rowCount", output.documents().size(),
                    "rootRows", output.rootRows(),
                    FIELD_TRUNCATED, false));
            if (output.editModels() != null) {
                resultPayload.put("models", output.editModels().identities());
            }
            emit("result.completed", resultPayload);
            emit("run.completed", Map.of("rowCount", output.documents().size()));
        }

        private void execute() {
            if (!beginExecution()) {
                return;
            }
            Throwable failure = null;
            PreviewOutput output = null;
            Set<String> stateMaps = Set.of();
            boolean retainLease;
            try {
                PreparedCandidate prepared = prepareCandidate();
                String sampleId = request.sampleId() == null ? request.runId() : request.sampleId();
                PreviewSelectionPlanner.Sample sample = planner.load(request.principal(), request.pipelineId(),
                        sampleId, prepared.executionPipeline(), prepared.dagSource(), request.rootLimit(),
                        request.deadline(), queryCancellation);
                stageSampleInputs(sample.rowsBySourceKey());
                checkActive();
                stateMaps = prepared.dagSource().previewStateMapNames(prepared.executionPipeline());
                cacheHit = sample.cacheHit();
                emitSampleCompleted(sampleId, sample);
                checkActive();
                output = executeJob(prepared, sample);
            } catch (Exception problem) {
                failure = observedFailure(problem);
            } finally {
                CleanupResult cleanup = cleanupRun(stateMaps, failure);
                failure = cleanup.failure();
                retainLease = cleanup.retainLease();
            }
            try {
                if (!retainLease) {
                    releaseLease();
                }
                if (cancelled.get()) {
                    return;
                }
                publishOutcome(failure, output);
            } finally {
                finished.set(true);
            }
        }

        private List<Resource> parseCandidate() {
            DslParser parser = new DslParser();
            List<Resource> parsed = new ArrayList<>(request.canonicalResources().size());
            for (String canonical : request.canonicalResources()) {
                checkActive();
                parsed.add(parser.parse(canonical));
            }
            return List.copyOf(parsed);
        }

        private PipelineResource selectOutput(PipelineResource pipeline, String outputId) {
            ViewBlock selectedView = null;
            if (pipeline.view() instanceof ViewBlock.Inline view && view.id().equals(outputId)) {
                selectedView = view;
            }
            ServeBlock selectedServe = null;
            if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
                for (int index = 0; index < serve.sync().size(); index++) {
                    SyncElement sync = serve.sync().get(index);
                    String id = sync.id() == null ? "sync_" + index : sync.id();
                    if (id.equals(outputId)) {
                        selectedServe = new ServeBlock.Inline(serve.id(), serve.from(), List.of(sync),
                                List.of(), List.of());
                        break;
                    }
                }
            }
            if (selectedView == null && selectedServe == null) {
                throw refused("outputId does not identify an executable preview terminal");
            }
            return new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(),
                    pipeline.transforms(), selectedView, selectedServe,
                    boundedSettings(pipeline.settings()), pipeline.experimental());
        }

        private void stageSampleInputs(Map<String, List<Envelope>> rowsBySourceKey) {
            if (rowsBySourceKey.isEmpty()) {
                throw refused("the selected pipeline has no bounded source samples");
            }
            Map<String, FiniteEnvelopeSourceProcessor.Sample> batches = new LinkedHashMap<>();
            rowsBySourceKey.forEach((sourceKey, rows) ->
                    batches.put(sourceKey, new FiniteEnvelopeSourceProcessor.Sample(rows)));
            member.<String, FiniteEnvelopeSourceProcessor.Sample>getMap(inputMapName).putAll(batches);
        }

        private PipelineResource pruneToOutput(PipelineResource pipeline) {
            if (pipeline.transforms() == null || pipeline.transforms().isEmpty()) {
                return pipeline;
            }
            Map<String, io.tapstate.core.model.Step> byId = new LinkedHashMap<>();
            pipeline.transforms().forEach(step -> byId.put(step.id(), step));
            Set<String> required = new java.util.LinkedHashSet<>();
            List<io.tapstate.core.model.FromRef> pending = new ArrayList<>();
            if (pipeline.view() instanceof ViewBlock.Inline view) {
                pending.add(view.from());
            }
            if (pipeline.serve() instanceof ServeBlock.Inline serve) {
                pending.addAll(serve.from() instanceof io.tapstate.core.model.FromClause.Flow flow
                        ? flow.refs() : ((io.tapstate.core.model.FromClause.Aliases) serve.from())
                                .aliases().values());
            }
            while (!pending.isEmpty()) {
                io.tapstate.core.model.FromRef reference = pending.removeLast();
                if (!(reference instanceof io.tapstate.core.model.FromRef.Literal literal)) {
                    continue;
                }
                io.tapstate.core.model.Step step = byId.get(literal.ref());
                if (step == null || !required.add(step.id())) {
                    continue;
                }
                if (step.from() instanceof io.tapstate.core.model.FromClause.Flow flow) {
                    pending.addAll(flow.refs());
                } else {
                    pending.addAll(((io.tapstate.core.model.FromClause.Aliases) step.from())
                            .aliases().values());
                }
            }
            List<io.tapstate.core.model.Step> transforms = pipeline.transforms().stream()
                    .filter(step -> required.contains(step.id())).toList();
            return new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(), transforms,
                    pipeline.view(), pipeline.serve(), pipeline.settings(), pipeline.experimental());
        }

        private PipelineResource isolatedPipeline(PipelineResource pipeline) {
            // A leading dot is forbidden in DSL ids and keeps preview state out of user map namespaces.
            return new PipelineResource("." + executionId, pipeline.metadata(), pipeline.sources(),
                    pipeline.transforms(), pipeline.view(), pipeline.serve(),
                    boundedSettings(pipeline.settings()), pipeline.experimental());
        }

        private io.tapstate.core.model.Settings boundedSettings(io.tapstate.core.model.Settings settings) {
            if (settings == null) {
                return new io.tapstate.core.model.Settings(null, 256, 1, null, null, null);
            }
            int batch = settings.batchSize() == null ? 256 : Math.max(1, Math.min(settings.batchSize(), 256));
            return new io.tapstate.core.model.Settings(settings.errorPolicy(), batch, 1,
                    null, settings.readMode(), settings.startFrom());
        }

        private void waitForJob(Job submitted) throws Exception {
            long remaining = Duration.between(clock.instant(), request.deadline()).toNanos();
            if (remaining <= 0) {
                throw new TimeoutException("preview deadline elapsed before Jet execution");
            }
            try {
                submitted.getFuture().get(remaining, TimeUnit.NANOSECONDS);
            } catch (TimeoutException timeout) {
                submitted.cancel();
                throw refused(DEADLINE_REASON);
            } catch (java.util.concurrent.ExecutionException failed) {
                TapstateException coded = BoundedPipelinePreviewExecutor.codedCause(failed);
                if (coded != null) {
                    throw coded;
                }
                LOG.warn("Pipeline preview run {} failed with cause chain {}",
                        request.runId(), exceptionTypes(failed));
                throw refused("the isolated preview pipeline failed during execution");
            }
        }

        private String exceptionTypes(Throwable failureCause) {
            List<String> types = new ArrayList<>();
            Set<Throwable> seen = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
            for (Throwable current = failureCause;
                    current != null && types.size() < 8 && seen.add(current);
                    current = current.getCause()) {
                types.add(current.getClass().getName());
            }
            return String.join(" <- ", types);
        }

        private List<Map<String, Object>> readLogicalDocuments() {
            return readDocuments().stream().map(document -> {
                @SuppressWarnings("unchecked")
                Map<String, Object> normalized = (Map<String, Object>) PreviewJsonValues.normalize(document);
                return normalized;
            }).toList();
        }

        private List<Map<String, Object>> readDocuments() {
            return readDocuments(List.of());
        }

        private List<Map<String, Object>> readDocuments(List<StoreBackedTargetIdentities.Resolved> identities) {
            IMap<String, String> results = member.getMap(resultMapName);
            List<Map.Entry<String, String>> entries = new ArrayList<>(results.entrySet());
            entries.sort(Map.Entry.comparingByKey());
            List<Map<String, Object>> docs = new ArrayList<>(entries.size());
            for (Map.Entry<String, String> entry : entries) {
                String json = entry.getValue();
                if (json == null) {
                    continue;
                }
                Map<String, Object> document = PreviewDocumentStorage.decode(json);
                var identity = identities.stream()
                        .filter(candidate -> entry.getKey().startsWith(candidate.stream() + ":["))
                        .max(Comparator.comparingInt(candidate -> candidate.stream().length())).orElse(null);
                if (identity != null) {
                    document = io.tapstate.adapters.pdk.TargetIdentityProjection.row(identity.plan(), document);
                }
                docs.add(Collections.unmodifiableMap(document));
            }
            return List.copyOf(docs);
        }

        private SourceResource selectedTarget(
                PipelineResource pipeline, ReadOnlyArtifactSnapshot snapshot) {
            if (!(pipeline.serve() instanceof ServeBlock.Inline serve)
                    || serve.sync() == null || serve.sync().isEmpty()) {
                return null;
            }
            Resource target = snapshot.get(serve.sync().getFirst().source()).orElse(null);
            return target instanceof SourceResource source ? source : null;
        }

        private List<Map<String, Object>> readTrace(PipelineResource pipeline) {
            IMap<String, String> traces = member.getMap(traceMapName);
            List<String> keys = new ArrayList<>(traces.keySet());
            keys.sort(String::compareTo);
            Map<String, TraceNode> byNode = new LinkedHashMap<>();
            for (String key : keys) {
                Object parsed = JsonReader.parse(traces.get(key));
                if (parsed instanceof Map<?, ?> raw) {
                    String nodeId = raw.get("nodeId") instanceof String id ? id : null;
                    if (nodeId == null) {
                        continue;
                    }
                    TraceNode node = byNode.computeIfAbsent(nodeId, ignored -> new TraceNode());
                    if (raw.get("inputAlias") instanceof String alias) {
                        long count = number(raw.get("rowsSeen"));
                        node.inputRowsByAlias.put(alias, count);
                        node.inputPointerPatternsByAlias.put(alias, strings(raw.get("pointerPatterns")));
                    } else if (raw.containsKey("rowsSeen")) {
                        node.outputRows = number(raw.get("rowsSeen"));
                        node.sampleBytes = number(raw.get("sampleBytes"));
                        node.truncated = Boolean.TRUE.equals(raw.get(FIELD_TRUNCATED));
                        node.pointerPatterns = strings(raw.get("pointerPatterns"));
                        node.pointerPatternsComplete = Boolean.TRUE.equals(raw.get("pointerPatternsComplete"));
                    } else {
                        Map<String, Object> sample = new LinkedHashMap<>();
                        raw.forEach((name, value) -> sample.put((String) name, value));
                        node.samples.add(Collections.unmodifiableMap(sample));
                    }
                }
            }
            List<Map<String, Object>> nodes = new ArrayList<>(byNode.size());
            Map<String, String> stepTypes = new LinkedHashMap<>();
            if (pipeline.transforms() != null) {
                for (var step : pipeline.transforms()) {
                    if (step instanceof io.tapstate.core.model.Step.Inline inline) {
                        stepTypes.put(step.id(), inline.body().type());
                    }
                }
            }
            byNode.forEach((nodeId, traceNode) -> {
                long inputRows = traceNode.inputRowsByAlias.values().stream().mapToLong(Long::longValue).sum();
                Map<String, Object> node = new LinkedHashMap<>();
                node.put("nodeId", nodeId);
                node.put("inputRows", inputRows);
                node.put("inputRowsByAlias", Map.copyOf(traceNode.inputRowsByAlias));
                node.put("inputPointerPatternsByAlias", Map.copyOf(traceNode.inputPointerPatternsByAlias));
                node.put("outputRows", traceNode.outputRows);
                node.put("countComplete", true);
                node.put("sampleCount", traceNode.samples.size());
                node.put("sampleBytes", traceNode.sampleBytes);
                node.put(FIELD_TRUNCATED, traceNode.truncated);
                node.put("samples", List.copyOf(traceNode.samples));
                node.put("pointerPatterns", traceNode.pointerPatterns);
                node.put("pointerPatternsComplete", traceNode.pointerPatternsComplete);
                String type = stepTypes.get(nodeId);
                if ("filter".equals(type)) {
                    node.put("droppedRows", Math.max(0, inputRows - traceNode.outputRows));
                } else if ("unwind".equals(type)) {
                    node.put("fanOutRows", Math.max(0, traceNode.outputRows - inputRows));
                }
                if ("js".equals(type)) {
                    node.put("determinism", "unknown");
                }
                nodes.add(Collections.unmodifiableMap(node));
            });
            return List.copyOf(nodes);
        }

        private long number(Object value) {
            return value instanceof Number number ? number.longValue() : 0;
        }

        private List<String> strings(Object value) {
            if (!(value instanceof List<?> values)) {
                return List.of();
            }
            return values.stream().filter(String.class::isInstance).map(String.class::cast).toList();
        }

        private final class TraceNode {
            private final Map<String, Long> inputRowsByAlias = new LinkedHashMap<>();
            private final Map<String, List<String>> inputPointerPatternsByAlias = new LinkedHashMap<>();
            private final List<Map<String, Object>> samples = new ArrayList<>();
            private List<String> pointerPatterns = List.of();
            private long outputRows;
            private long sampleBytes;
            private boolean truncated;
            private boolean pointerPatternsComplete;
        }

        private void emit(String kind, Map<String, Object> payload) {
            if (cancelled.get()) {
                return;
            }
            long remaining = Duration.between(clock.instant(), request.deadline()).toNanos();
            if (remaining <= 0) {
                throw refused(DEADLINE_REASON);
            }
            try {
                if (!events.offer(new PipelinePreviewEvent(request.runId(), request.candidateHash(), 0,
                        kind, clock.instant(), payload), remaining, TimeUnit.NANOSECONDS)) {
                    throw refused("the preview event stream could not keep up before the deadline");
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new java.util.concurrent.CancellationException("preview stream interrupted");
            }
        }

        private void checkActive() {
            queryCancellation.throwIfCancelled();
            if (cancelled.get()) {
                throw new java.util.concurrent.CancellationException("preview was cancelled");
            }
            if (!clock.instant().isBefore(request.deadline())) {
                throw refused(DEADLINE_REASON);
            }
        }

        private Map<String, Object> failurePayload(Throwable problem) {
            TapstateException coded = problem instanceof TapstateException direct ? direct : codedCause(problem);
            if (coded == null) {
                return failure(ActuationError.PREVIEW_REFUSED.code(), SAFE_FAILURE_REASON);
            }
            if (coded.code() == ActuationError.PREVIEW_REFUSED) {
                return failure(coded.code().code(), explicitReasonOrFallback(coded));
            }
            return codedFailurePayload(coded);
        }

        private Map<String, Object> codedFailurePayload(TapstateException coded) {
            String code = coded.code().code();
            Optional<Map<String, Object>> safeParams = safeParameters(coded);
            Optional<MessageCatalog.Rendered> rendered = safeParams
                    .flatMap(params -> MESSAGES.renderComplete(code, params));
            if (rendered.isEmpty()) {
                return failure(code, explicitReasonOrFallback(coded));
            }
            MessageCatalog.Rendered text = rendered.orElseThrow();
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("code", code);
            payload.put(FIELD_REASON, text.message());
            if (text.solution() != null && !text.solution().isBlank()) {
                payload.put("solution", text.solution());
            }
            payload.put("params", safeParams.orElseThrow());
            return Map.copyOf(payload);
        }

        private PipelinePreviewEvent event(String kind, Map<String, Object> payload) {
            return new PipelinePreviewEvent(request.runId(), request.candidateHash(), 0, kind,
                    clock.instant(), payload);
        }

        private String acquireLease(String base, String owner) {
            IMap<String, String> leases = member.getMap(LEASE_MAP);
            for (int slot = 0; slot < 2; slot++) {
                String key = base + ":" + slot;
                if (leases.putIfAbsent(key, owner, LEASE_TTL.toMillis(), TimeUnit.MILLISECONDS) == null) {
                    return key;
                }
            }
            throw refused("two previews are already running for this Pipeline");
        }

        private void releaseLease() {
            String key = leaseKey;
            if (key != null) {
                try {
                    member.getMap(LEASE_MAP).remove(key, request.runId());
                } catch (RuntimeException stopping) {
                    // Lease expiry is the fallback when the member itself is stopping.
                } finally {
                    leaseKey = null;
                }
            }
        }

        private void destroyMap(String name) {
            try {
                member.getMap(name).destroy();
            } catch (HazelcastInstanceNotActiveException stopping) {
                if (!cancelled.get()) {
                    throw stopping;
                }
            }
        }

        private boolean cleanupTemporaryState(Set<String> stateMaps) {
            List<String> cleanupTargets = new ArrayList<>();
            cleanupTargets.add(inputMapName);
            cleanupTargets.add(resultMapName);
            cleanupTargets.add(traceMapName);
            cleanupTargets.addAll(stateMaps);
            boolean cleaned = true;
            for (String target : cleanupTargets) {
                try {
                    destroyMap(target);
                } catch (RuntimeException cleanupFailure) {
                    LOG.warn("Could not destroy preview temporary map '{}'", target, cleanupFailure);
                    cleaned = false;
                }
            }
            return cleaned;
        }

        private void cleanupAfterUnjoinedJob(Set<String> stateMaps) {
            boolean cleaned = true;
            try {
                StatelessTransforms.finishPreviewJs(executionId);
            } catch (RuntimeException cleanupFailure) {
                LOG.warn("Could not close preview JavaScript contexts for {}",
                        executionId, cleanupFailure);
                cleaned = false;
            }
            if (!cleanupTemporaryState(stateMaps)) {
                cleaned = false;
            }
            if (cleaned) {
                releaseLease();
            } else {
                LOG.warn("Retaining preview lease for {} until its TTL expires after cleanup failure",
                        executionId);
            }
        }
    }

    static TapstateException codedCause(Throwable failureCause) {
        Set<Throwable> seen = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (Throwable current = failureCause; current != null && seen.add(current); current = current.getCause()) {
            if (current instanceof TapstateException coded) {
                return coded;
            }
        }
        return null;
    }

    private static TapstateException refused(String reason) {
        return new TapstateException(ActuationError.PREVIEW_REFUSED, Map.of("reason", reason), null);
    }

    private static String explicitReasonOrFallback(TapstateException coded) {
        Object reason = coded.args().get(FIELD_REASON);
        return reason instanceof String text && !text.isBlank()
                ? sanitizeDiagnosticText(text) : SAFE_FAILURE_REASON;
    }

    private static Optional<Map<String, Object>> safeParameters(TapstateException coded) {
        Set<String> declared = coded.code().placeholders();
        if (declared.isEmpty()) {
            return Optional.of(Map.of());
        }
        Map<String, Object> params = new LinkedHashMap<>();
        for (String name : new TreeSet<>(declared)) {
            if (!coded.args().containsKey(name)) {
                return Optional.empty();
            }
            params.put(name, sanitizeDiagnosticText(String.valueOf(coded.args().get(name))));
        }
        return Optional.of(Map.copyOf(params));
    }

    private static String sanitizeDiagnosticText(String text) {
        String redacted = SecretRedactor.redactConnectionDiagnostic(text, List.of());
        redacted = URI_USERINFO.matcher(redacted).replaceAll("$1" + MongoUriUserInfo.REDACTED + "@");
        int newline = firstLineBreak(redacted);
        boolean multiline = newline >= 0;
        String firstLine = multiline ? redacted.substring(0, newline) : redacted;
        boolean overlong = firstLine.length() > MAX_DIAGNOSTIC_PARAMETER_LENGTH;
        String capped = overlong ? firstLine.substring(0, MAX_DIAGNOSTIC_PARAMETER_LENGTH) : firstLine;
        return multiline || overlong ? capped + " ..." : capped;
    }

    private static int firstLineBreak(String text) {
        int lf = text.indexOf('\n');
        int cr = text.indexOf('\r');
        if (lf < 0) {
            return cr;
        }
        return cr < 0 ? lf : Math.min(lf, cr);
    }

    private static Map<String, Object> failure(String code, String reason) {
        return Map.of("code", code, "reason", reason);
    }

    private static String digest(String value) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }
}
