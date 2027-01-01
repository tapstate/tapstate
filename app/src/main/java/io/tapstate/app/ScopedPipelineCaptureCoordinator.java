package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCaptureCancellation;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.RetryPolicy;
import io.tapstate.adapters.mongostore.MongoSourceDiagnostics;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.runtime.engine.EngineError;
import io.tapstate.runtime.srs.*;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import io.tapstate.adapters.mongostore.MongoHttpDiagnosticsScope.Phase;
import io.tapstate.adapters.mongostore.MongoCacheDomain;

/** Native source owners retain the original Pipeline, capture and physical handoff identities. */
final class ScopedPipelineCaptureCoordinator implements PipelineCaptureCoordinator,AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(ScopedPipelineCaptureCoordinator.class);
    interface BoundedLoads {
        boolean complete(ExecutionFence original);
        void forget(ExecutionFence original);
        BoundedLoads NONE=new BoundedLoads(){public boolean complete(ExecutionFence original){return false;}public void forget(ExecutionFence original){}};
    }
    @FunctionalInterface interface CompletedFullLookup {
        Optional<CompletedPipelineFull> find(PipelineIntentScope scope, PipelinePreparationInputs inputs, Map<String, String> dependencies);
        CompletedFullLookup NONE = (scope, inputs, dependencies) -> Optional.empty();
    }
    record Stores(CacheBusinessScope scope,PipelineStoreViews pipelines,SrsStoreViews sources,
            CaptureStatePreparations configuration,CaptureCachePreparations preparations,RequiredNoteStore notes,Predicate<PipelineIntentScope> recoveryPinned,BoundedLoads boundedLoads,
            CompletedFullLookup completedFull) {
        Stores(CacheBusinessScope scope,PipelineStoreViews pipelines,SrsStoreViews sources,CaptureStatePreparations configuration,CaptureCachePreparations preparations,RequiredNoteStore notes) {
            this(scope,pipelines,sources,configuration,preparations,notes,ignored -> false,BoundedLoads.NONE,CompletedFullLookup.NONE);
        }
        Stores(CacheBusinessScope scope,PipelineStoreViews pipelines,SrsStoreViews sources,CaptureStatePreparations configuration,CaptureCachePreparations preparations,RequiredNoteStore notes,Predicate<PipelineIntentScope> recoveryPinned) {
            this(scope,pipelines,sources,configuration,preparations,notes,recoveryPinned,BoundedLoads.NONE,CompletedFullLookup.NONE);
        }
        Stores(CacheBusinessScope scope,PipelineStoreViews pipelines,SrsStoreViews sources,CaptureStatePreparations configuration,CaptureCachePreparations preparations,RequiredNoteStore notes,Predicate<PipelineIntentScope> recoveryPinned,BoundedLoads boundedLoads) {
            this(scope,pipelines,sources,configuration,preparations,notes,recoveryPinned,boundedLoads,CompletedFullLookup.NONE);
        }
        Stores { Objects.requireNonNull(scope); Objects.requireNonNull(pipelines); Objects.requireNonNull(sources); Objects.requireNonNull(configuration); Objects.requireNonNull(preparations); Objects.requireNonNull(notes);Objects.requireNonNull(recoveryPinned);Objects.requireNonNull(boundedLoads);Objects.requireNonNull(completedFull); }
    }
    record Execution(Supplier<Optional<WorkloadClaimFence>> node,ExecutionAuthorization authorization,
            CaptureOwnership ownership,Duration renewal,Runnable active,Clock clock) {
        Execution {
            Objects.requireNonNull(node); Objects.requireNonNull(authorization); Objects.requireNonNull(ownership);
            Objects.requireNonNull(renewal); Objects.requireNonNull(active); Objects.requireNonNull(clock);
            if (renewal.isNegative() || renewal.isZero()) throw new IllegalArgumentException("capture renewal must be positive");
        }
    }
    @FunctionalInterface interface Ports {
        CapturePort open(ConfiguredCaptureRun original,CaptureConfig config,Runnable requireActive,
                io.tapstate.adapters.pdk.PdkCapturePort.SnapshotPreparer preparation,
                io.tapstate.adapters.pdk.PdkCapturePort.StreamPreparer stream);
    }
    private final Stores stores;
    private final Execution execution;
    private final NativeSrsCaptureRunUnit runtime;
    private com.hazelcast.core.HazelcastInstance logJobMember;
    private NativeSrsReplicaCoordinator replicas;
    private final AtomicReference<SavedSources> savedSources = new AtomicReference<>();
    private long nextSourceReconcile;
    enum SourceScan { NONE, PERIODIC, REQUESTED, RETRY }
    private final AtomicReference<SourceScan> sourceRecheck = new AtomicReference<>(SourceScan.NONE);
    private long nextStoppedPrune;
    private long stoppedScanRetry;
    private String stoppedPruneCursor;
    private volatile boolean pruningStopped;
    private final SnapshotBuffer buffer;
    private final ConnectorProvisioner connectors;
    private final Ports ports;
    private final java.util.function.LongSupplier reportClock;
    private static final long REPORT_DRAIN_NANOS=Duration.ofSeconds(15).toNanos();
    private Function<String,Optional<SourceBindingSnapshot>> sourceIdentities=id->Optional.empty();
    private Function<String,Optional<SourceBindingSnapshot>> sharedStartupSourceIdentities = id -> sourceIdentities.apply(id);
    @FunctionalInterface interface Operations {SourceOperationObserver open(SourceBindingSnapshot identity,String domain,Runnable guard,Runnable local);}
    private Operations operations=(identity,domain,guard,local)->SourceOperationObserver.NONE;
    ScopedPipelineCaptureCoordinator withLogJobs(com.hazelcast.core.HazelcastInstance member) {
        this.logJobMember = Objects.requireNonNull(member);
        return this;
    }
    ScopedPipelineCaptureCoordinator withReplicas(NativeSrsReplicaCoordinator manager) {
        this.replicas = Objects.requireNonNull(manager);
        return this;
    }
    ScopedPipelineCaptureCoordinator withSavedSources(ArtifactStore artifacts, SchemaStore schemas) {
        this.savedSources.set(new SavedSources(artifacts, schemas));
        return this;
    }

    private record SavedSources(ArtifactStore artifacts, SchemaStore schemas) {}
    record SourceLogDemand(Set<String> tables, Integer retentionDays, String sourceHash, String sourceIncarnation) {
        SourceLogDemand(Set<String> tables, Integer retentionDays, String sourceHash) {
            this(tables, retentionDays, sourceHash, null);
        }
        SourceLogDemand(Set<String> tables, Integer retentionDays) { this(tables, retentionDays, null); }
    }

    private PdkCapturePort.HostShutdown hostShutdownReaders;

    ScopedPipelineCaptureCoordinator withOrderlyCaptureShutdown(PdkCapturePort.HostShutdown readers) {
        hostShutdownReaders = Objects.requireNonNull(readers);
        return this;
    }

    private boolean boundedPdkDeliveries;

    ScopedPipelineCaptureCoordinator withBoundedPdkDeliveries(boolean enabled) {
        boundedPdkDeliveries = enabled;
        return this;
    }
    ScopedPipelineCaptureCoordinator withSourceOperations(Function<String,Optional<SourceBindingSnapshot>> identities,
            Operations observers){
        this.sourceIdentities=Objects.requireNonNull(identities);this.operations=Objects.requireNonNull(observers);return this;
    }
    ScopedPipelineCaptureCoordinator withSharedStartupSourceIdentities(Function<String,Optional<SourceBindingSnapshot>> identities) {
        sharedStartupSourceIdentities = Objects.requireNonNull(identities);
        return this;
    }

    private CapturePort observedPort(SourceBindingSnapshot identity,ConfiguredCaptureRun notes,CaptureConfig config,
            String domain,Runnable guard,Runnable local,io.tapstate.adapters.pdk.PdkCapturePort.SnapshotPreparer snapshot,
            io.tapstate.adapters.pdk.PdkCapturePort.StreamPreparer stream,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure){
        CapturePort port=ports.open(notes,config,guard,snapshot,stream);
        if (port instanceof io.tapstate.adapters.pdk.PdkCapturePort pdk) {
            pdk.withOpeningFailure(openingFailure).withReadRetries(retryPolicies).withBoundedDeliveries(boundedPdkDeliveries);
            if (identity != null) pdk.withOperationObserver(operations.open(identity,domain,guard,local));
        }
        return port;
    }
    private Function<String, RetryPolicy> retryPolicies = operation -> RetrySettingsStore.DEFAULT.disabled();
    private record DirectRetryKey(PipelineIntentScope scope, String source) {}
    private record DirectRetry(ExecutionFence execution, CaptureReadRetry retry) {}
    record SourceLogFailure(String capture, io.tapstate.core.lifecycle.ObservationFailure failure, boolean stopped) {}
    private final Map<String, SourceLogFailure> sourceLogFailures = new ConcurrentHashMap<>();

    SourceLogFailure logFailure(String source, String capture) {
        var failure = sourceLogFailures.get(source);
        return failure != null && capture.equals(failure.capture()) ? failure : null;
    }
    synchronized boolean isSourceLogAttached(String source, String capture) {
        var owner = owners.get(capture);
        return owner != null && owner.sourceDemand.containsKey(source);
    }

    private final Map<DirectRetryKey, DirectRetry> directRetries = new ConcurrentHashMap<>();

    ScopedPipelineCaptureCoordinator withReadRetries(Function<String, RetryPolicy> policies) {
        retryPolicies = Objects.requireNonNull(policies);
        return this;
    }

    private final Map<ExecutionFence,Session> sessions=new LinkedHashMap<>();
    // Retiring a run can check its capture while holding a CACHE transaction, without waiting on maintenance.
    private final Set<ExecutionFence> startingOrActiveCaptures = ConcurrentHashMap.newKeySet();
    private final Map<String,Owner> owners=new LinkedHashMap<>();
    private final AtomicReference<Predicate<String>> driving=new AtomicReference<>(id -> true);
    private final AtomicBoolean closed=new AtomicBoolean();
    private final Object hostShutdown = new Object();
    private final Object failureSuppression = new Object();
    // Guarded by hostShutdown. Cancellation does not prove an admitted writer released its lock.
    private CompletableFuture<Void> pendingHostDrain;
    private boolean hostClosing;
    private record RingWait(PipelineIntentScope scope, long intentRevision, long began) {}
    private final Map<SrsConsumerKey, RingWait> waiting = new HashMap<>();
    private final ScheduledExecutorService maintenance=Executors.newSingleThreadScheduledExecutor(task -> {
        var thread=new Thread(task,"tapstate-native-shared-capture");thread.setDaemon(true);return thread;
    });
    private final ExecutorService ownerOperations = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("tapstate-capture-owner-", 1).factory());

    ScopedPipelineCaptureCoordinator(Stores stores,Execution execution,NativeSrsCaptureRunUnit runtime,
            SnapshotBuffer buffer,ConnectorProvisioner connectors) {
        this(stores,execution,runtime,buffer,connectors,(original,config,guard,preparation,stream) -> {
            var port=original.port(config,stores.notes(),connectors,guard);
            if(preparation!=null)port=port.withSnapshotPreparation(preparation);
            return stream==null?port:port.withStreamPreparation(stream);
        });
    }
    ScopedPipelineCaptureCoordinator(Stores stores,Execution execution,NativeSrsCaptureRunUnit runtime,
            SnapshotBuffer buffer,ConnectorProvisioner connectors,Ports ports) {
        this(stores,execution,runtime,buffer,connectors,ports,System::nanoTime);
    }
    ScopedPipelineCaptureCoordinator(Stores stores,Execution execution,NativeSrsCaptureRunUnit runtime,
            SnapshotBuffer buffer,ConnectorProvisioner connectors,Ports ports,java.util.function.LongSupplier reportClock) {
        this.stores=Objects.requireNonNull(stores); this.execution=Objects.requireNonNull(execution);
        this.runtime=Objects.requireNonNull(runtime); this.buffer=Objects.requireNonNull(buffer);
        this.connectors=Objects.requireNonNull(connectors); this.ports=Objects.requireNonNull(ports);
        this.reportClock=Objects.requireNonNull(reportClock);
        maintenance.scheduleWithFixedDelay(this::maintenanceTick,1,1,TimeUnit.SECONDS);
    }
    private PipelineConnectorExecutions connectorExecutions;

    ScopedPipelineCaptureCoordinator withConnectorExecutions(PipelineConnectorExecutions bindings) {
        connectorExecutions = bindings;
        return this;
    }

    @Override public void runOnlyWhileDriving(Predicate<String> driving) { this.driving.set(Objects.requireNonNull(driving)); }

    @Override
    public synchronized SourceModelSnapshot retainedPlanningModels(
            PipelineConvergencePass pass, ArtifactStore artifacts, SourceModelSnapshot discovered, RetainedStartCheck check) {
        active();
        var scope = pass.scope();
        pass.requirePipeline(scope.pipelineId());
        if (!business(scope).equals(stores.scope())) throw refused();
        if (check.hasPreparedModels(() -> {
            active();
            pass.requirePipeline(scope.pipelineId());
        })) return discovered;
        var pipeline = discovered.effective(PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts, scope.pipelineId()), artifacts));
        var result = discovered;
        for (var reference : pipeline.sources()) {
            if (reference instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs())) {
                result =
                        retainedPlanningModel(
                                pass, artifacts, discovered, result, pipeline, reference);
            }
        }
        active();
        pass.requirePipeline(scope.pipelineId());
        return result;
    }

    private Optional<LegacySharedCapture.Retained> retainedReader(PipelineIntentScope scope, String source,
            SourceCaptureResolution resolution, java.util.function.Supplier<SrsConsumerStore> consumers, Runnable guard) {
        return LegacySharedCapture.retained(scope, resolution, id -> stores.configuration().read(stores.scope(), id),
                consumers, () -> stores.notes().guardedBy(guard), () -> stores.recoveryPinned().test(scope),
                () -> sharedStartupSourceIdentities.apply(source).map(SourceBindingSnapshot::identity));
    }

    private SourceModelSnapshot retainedPlanningModel(
            PipelineConvergencePass pass,
            ArtifactStore artifacts,
            SourceModelSnapshot discovered,
            SourceModelSnapshot result,
            PipelineResource pipeline,
            SourceRef reference) {
        var source = StoredArtifacts.requireSource(artifacts, reference.id());
        if (!source.connector().equals("mongodb")) return result;
        var selected =
                SourceCaptureResolution.forPipeline(pipeline, reference, source, discovered.model(source))
                        .map(resolution -> resolution.forNativeScope(pipeline, source));
        if (selected.isEmpty()) return result;
        var scope = pass.scope();
        var canonical = selected.orElseThrow().chainId().value();
        var held = connectorExecutions == null ? null : connectorExecutions.effective(scope,
                () -> pass.requirePipeline(scope.pipelineId())).binding(reference.binding(), PipelineNode.Purpose.CAPTURE);
        if (held != null && held.chainId() == null) return result;
        Runnable guard = () -> { active(); pass.requirePipeline(scope.pipelineId()); };
        java.util.function.Supplier<SrsConsumerStore> consumers =
                () -> stores.sources().srs(stores.scope(), guard).consumers();
        var configured = stores.configuration();
        var resolution = selected.orElseThrow();
        var legacy = held == null
                ? retainedReader(scope, source.id(), resolution, consumers, guard)
                : Optional.<LegacySharedCapture.Retained>empty();
        var prepared = legacy.map(LegacySharedCapture.Retained::preparation).or(() -> MongoCaptureCancellation.readForStartup(configured, stores.preparations(), stores.scope(),
                held == null ? SourceCaptureIdentity.sharedCapture(canonical) : held.captureId()));
        if (prepared.isEmpty()) return result;
        var original = prepared.orElseThrow();
        boolean grandfathered = legacy.isPresent() || LegacySharedCapture.legacyCoordinate(resolution, original);
        if (grandfathered && legacy.isEmpty() && LegacySharedCapture.find(scope, resolution, original, consumers).isEmpty())
            throw refused();
        var authoredChain = PipelineSourceConfig.authoredChain(reference, source);
        boolean authored = PipelineConnectorExecutions.usesAuthoredChain(held, authoredChain)
                || original.canonicalChainId().equals(resolution.priorAuthoredChain());
        requirePlanningPreparation(original, grandfathered ? original.canonicalChainId() : authored ? authoredChain : canonical,
                io.tapstate.core.model.PipelineSourceConfig.effective(reference, source),
                held == null && !grandfathered && canonical.equals(original.canonicalChainId()) ? pipeline.id() : null);
        var notes = stores.notes().guardedBy(guard);
        var token = notes.open(PipelineConnectorExecutions.chainOwner(scope, original.canonicalChainId()));
        var origin = held == null && !grandfathered ? stores.configuration().inspectSharedOrigin(stores.scope(), reference.binding(),
                io.tapstate.core.model.canonical.CanonicalHash.of(source), pipeline.id(),
                io.tapstate.core.model.canonical.CanonicalHash.of(StoredArtifacts.requirePipeline(artifacts, pipeline.id())))
                .orElseThrow(() -> {
                    // An empty inspection can also mean no retained preparation. Recheck the exact reservation.
                    if (original.canonicalChainId().equals(canonical)
                            && PipelineConnectorExecutions.initialOriginCanBePending(configured, token, original)
                            && configured.guardedBy(guard).read(stores.scope(), original.captureId()).filter(original::equals).isPresent()
                            && notes.open(token.owner()).equals(token)) return new PipelineConnectorExecutions.OriginPending(original, token);
                    return PipelineConnectorExecutions.noteScopeUnavailable();
                }) : notes.origin(token);
        if (held != null && !held.sha256().equals(origin.artifactHash())) throw refused();
        // An ordinary handoff has a discriminator that cannot be inferred from its hash.
        var artifact = connectors.resolveRetained(notes, token, origin);
        if (!origin.artifactHash().equals(artifact.contentHash()) || !source.connector().equals(origin.connectorId()))
            throw refused();
        if (held == null && legacy.isPresent() && LegacySharedCapture.defaultHandoff(original.canonicalChainId(),
                authoredChain, canonical, origin, artifact, resolution.config().settings(), reference.nodeConfig())) {
            var node = StoreBackedDagSource.captureConnectorNode(pipeline, reference, source, resolution, false);
            PipelineConnectorExecutions.requireInheritedSettings(scope, node, node.subscription(), artifact, origin);
        } else if (held == null) {
            authored |= LegacySharedCapture.authored(resolution, original.canonicalChainId(), origin, artifact, reference.nodeConfig());
        }
        if (!io.tapstate.adapters.pdk.ConnectorNoteOrigin.matches(origin, source.connector(), origin.artifactHash(),
                        io.tapstate.core.model.PipelineSourceConfig.settings(reference, source),
                        authored ? reference.nodeConfig() : resolution.config().nodeConfig()))
            throw refused();
        if (io.tapstate.adapters.pdk.PdkSourceModelComparison.forVerifiedArtifact(
                        source.connector(), artifact)
                != SourceModelComparison.SAMPLED_DOCUMENT) return result;
        var srs =
                stores.sources()
                        .srs(
                                stores.scope(),
                                () -> {
                                    active();
                                    pass.requirePipeline(scope.pipelineId());
                                });
        var context =
                new SrsConsumerContext(
                        new SrsConsumerKey(original.chainId(), scope.pipelineId(), reference.binding()),
                        scope.stateGeneration());
        var membership = srs.consumers().find(context.key());
        if (membership.isEmpty()
                || membership.orElseThrow().detached()
                || !membership.orElseThrow().context().equals(context)) return result;
        var progress =
                srs.consumers()
                        .progress(context)
                        .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        if (progress.membershipRevision() != membership.orElseThrow().revision()) throw refused();
        if (progress.snapshot() == null) return result;
        return result.withRetainedTables(
                reference.binding(), source, retainedTables(srs, progress.snapshot(), original, scope));
    }

    private void requirePlanningPreparation(
            CapturePreparation original, String canonical, SourceResource source, String subscribingPipeline) {
        if (!original.scope().equals(stores.scope())
                || original.mode() != CapturePreparation.Mode.SHARED_SRS
                || !original.captureId().equals(SourceCaptureIdentity.sharedCapture(original.canonicalChainId()))
                || !original.canonicalChainId().startsWith("mcv-") && !original.canonicalChainId().equals(canonical)) throw refused();
        if (!original.sourceIdentityHash().equals(SourceCaptureIdentity.physical(source.connector(), source.config()))) {
            if (subscribingPipeline == null) throw refused();
            throw new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT, Map.of("source", source.id(),
                    "capture", original.captureId(), "pipelines", subscribingPipeline), null);
        }
    }

    private Map<String, SourceTable> retainedTables(
            SrsStores srs,
            SrsSnapshotPin snapshot,
            CapturePreparation original,
            PipelineIntentScope scope) {
        var tables = new LinkedHashMap<String, SourceTable>();
        for (var entry : snapshot.models().entrySet()) {
            var key = entry.getValue();
            var model = srs.models().require(key);
            if (!key.equals(model.key())
                    || !key.miningChainId().equals(original.chainId())
                    || !key.cacheIncarnation().equals(scope.cacheIncarnation())
                    || !key.table().equals(entry.getKey())
                    || !model.table().name().equals(entry.getKey())
                    || !model.ringName()
                            .equals(SrsRingbuffer.ringName(original.chainId(), entry.getKey())))
                throw refused();
            tables.put(entry.getKey(), model.table());
        }
        return tables;
    }

    @Override public PipelineCaptureCoordinator forRun(PipelineIntentScope commandScope,WorkloadClaimFence command,ExecutionFence original) {
        requireRun(commandScope,command,original);
        return new Run(commandScope,command,original,null);
    }

    /** A verified match-field change uses the same execution, owners and buffers as a normal start. */
    PipelineCaptureCoordinator forRetainedRun(ExecutionFence original, SinkPreparationStore.MatchFieldChange change,
            StoppedWriterCoverage stopped, Runnable requireCurrent, KeyMoveRecovery.VerifiedLogs verifyTargets, Duration timeout) {
        var command = claim(original);
        requireRun(original.scope(), command, original);
        return new Run(original.scope(), command, original, new RetainedStart(change, stopped, requireCurrent, verifyTargets, timeout));
    }

    private record RetainedStart(SinkPreparationStore.MatchFieldChange change, StoppedWriterCoverage stopped,
            Runnable requireCurrent, KeyMoveRecovery.VerifiedLogs verifyTargets, Duration timeout) {
        RetainedStart {
            Objects.requireNonNull(change);
            var bindings = new HashSet<>(stopped.direct().keySet());
            bindings.addAll(stopped.shared().keySet());
            if (bindings.isEmpty() || bindings.size() != stopped.direct().size() + stopped.shared().size()
                    || !bindings.equals(change.original().sourceHashes().keySet())
                    || stopped.direct().size() != change.original().directChannels().size()) throw refused();
            Objects.requireNonNull(requireCurrent);
            Objects.requireNonNull(verifyTargets);
            if (timeout.isNegative() || timeout.isZero()) throw refused();
        }
    }
    boolean hasCaptureForRetirement(PipelineIntentScope commandScope, WorkloadClaimFence command, ExecutionFence original) {
        requireRun(commandScope,command,original);
        return startingOrActiveCaptures.contains(original);
    }
    private void requireRun(PipelineIntentScope commandScope,WorkloadClaimFence command,ExecutionFence original) {
        active(); Objects.requireNonNull(commandScope); Objects.requireNonNull(command); Objects.requireNonNull(original);
        if (original.scope()==null || !business(commandScope).equals(stores.scope()) || !business(original.scope()).equals(stores.scope())
                || !commandScope.pipelineId().equals(original.pipelineId()) || !command.key().clusterId().equals(commandScope.clusterId())
                || command.key().type()!=WorkloadClaimType.PIPELINE_ACTUATION || !command.key().resourceId().equals(commandScope.pipelineId())) throw refused();
    }
    @Override public void startCapture(String pipeline) { throw refused(); }
    @Override public void stopCapture(String pipeline,boolean purge) { throw refused(); }

    private final Set<String> positionEdits = ConcurrentHashMap.newKeySet();
    private final Map<String, CompletableFuture<Void>> captureOperations = new HashMap<>();

    /** Excludes local capture admission until the position writer has released its claims. */
    PositionEdit isolatePositions(Map<String, SrsChainState> expected) {
        return isolatePositions(expected, this::active);
    }

    PositionEdit isolatePositions(Map<String, SrsChainState> expected, Runnable requireCurrent) {
        var selected = Set.copyOf(expected.keySet());
        synchronized (this) {
            active();
            if (!Collections.disjoint(positionEdits, selected)) throw refused();
            positionEdits.addAll(selected);
        }
        var edit = new PositionEdit(selected);
        try {
            for (String capture : selected) {
                var retired = retirePositionCapture(capture, expected.get(capture), requireCurrent);
                if (retired != null) edit.retired.put(capture, retired);
            }
            return edit;
        } catch (RuntimeException | Error failed) {
            edit.close();
            edit.restoreAfterFailure(failed);
            throw failed;
        }
    }

    private record PositionRetirement(SrsChainState state, CapturePreparation preparation, Set<String> sources) {}

    final class PositionEdit implements AutoCloseable {
        private final Set<String> captures;
        private final Map<String, PositionRetirement> retired = new HashMap<>();
        private boolean released;
        private PositionEdit(Set<String> captures) { this.captures = captures; }
        SrsChainState flushed(SrsChainState original) {
            var completed = retired.get(original.captureId());
            return completed == null ? original : completed.state();
        }
        void restoreAfterFailure(Throwable primary) {
            for (var completed : retired.values()) {
                try { restorePositionSources(completed); }
                catch (RuntimeException | Error failure) { if (failure != primary) primary.addSuppressed(failure); }
            }
        }
        @Override public void close() {
            synchronized (ScopedPipelineCaptureCoordinator.this) {
                if (released) return;
                released = true;
                positionEdits.removeAll(captures);
                sourceRecheck.set(SourceScan.REQUESTED);
            }
        }
    }

    private record PositionOwner(Owner owner, CompletableFuture<Void> reservation) {}

    private PositionOwner reservePositionOwner(String capture, Runnable requireCurrent) {
        for (;;) {
            requireCurrent.run();
            CompletableFuture<Void> preceding;
            synchronized (this) {
                var owner = owners.get(capture);
                preceding = captureOperations.get(capture);
                if (owner == null && preceding == null) return null;
                if (owner != null && (!owner.sessions.isEmpty() || owner.drainingReports())) throw refused();
                if (preceding == null) preceding = owner.retentionRead;
                if (preceding == null) return new PositionOwner(owner, reserveOwnerOperation(owner));
            }
            awaitPositionOperation(preceding);
        }
    }

    private static void awaitPositionOperation(CompletableFuture<Void> preceding) {
        try { preceding.get(); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new TapstateException(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE, Map.of(), interrupted);
        } catch (ExecutionException failed) { throwFailure(failed.getCause()); }
    }

    private void requirePositionBaseline(SrsChainStore chains, SrsChainState expected) {
        if (!chains.load(expected.miningChainId()).filter(expected::equals).isPresent()) throw refused();
    }

    private PositionRetirement retirePositionCapture(String capture, SrsChainState expected, Runnable requireCurrent) {
        var chains = stores.sources().srs(stores.scope(), this::active).chains();
        var held = reservePositionOwner(capture, requireCurrent);
        if (held == null) {
            requireCurrent.run();
            requirePositionBaseline(chains, expected);
            return null;
        }
        var owner = held.owner();
        boolean draining = false;
        try {
            requireCurrent.run();
            if (!owner.ended.get()) owner.require();
            if (!owner.prepared.chainId().equals(expected.miningChainId())) throw refused();
            requirePositionBaseline(chains, expected);
            if (replicas != null) {
                draining = true;
                replicas.drainCaptureForPosition(capture, owner.prepared.chainId());
            }
            requireCurrent.run();
            requirePositionBaseline(chains, expected);
            if (!owner.ended.get()) owner.require();
            owner.finishCheckpointingForRetirement();
            owner.maintenanceRetirementPending = true;
            owner.ended.set(true);
            if (owner.physical != null) {
                owner.physical.close();
                owner.physical = null;
            }
            var flushed = chains.load(expected.miningChainId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            requireCheckpointFlush(expected, flushed);
            var sources = Set.copyOf(owner.sourceDemand.keySet());
            owner.release();
            synchronized (this) { owners.remove(capture, owner); }
            return new PositionRetirement(flushed, owner.prepared, sources);
        } catch (RuntimeException | Error failed) {
            if (draining) restorePositionReplicas(owner, failed);
            throw failed;
        } finally { finishOwnerOperation(owner, held.reservation()); }
    }

    private void restorePositionReplicas(Owner owner, Throwable primary) {
        synchronized (this) {
            if (owners.get(owner.prepared.captureId()) != owner || owner.ended.get() || owner.drainingReports()) return;
        }
        try {
            owner.require();
            reconcileReplicas(owner, savedSources.get(), source -> ownsSharedLog(source)
                    && stores.configuration().readForSource(stores.scope(), source.id(), owner.prepared.captureId())
                            .filter(owner.prepared::equals).isPresent());
        } catch (RuntimeException | Error failure) { if (failure != primary) primary.addSuppressed(failure); }
    }

    private void restorePositionSources(PositionRetirement retired) {
        var configured = savedSources.get();
        if (configured == null) return;
        for (String id : retired.sources()) {
            active();
            var source = configured.artifacts().get(id).filter(SourceResource.class::isInstance)
                    .map(SourceResource.class::cast).filter(ScopedPipelineCaptureCoordinator::ownsSharedLog).orElse(null);
            if (source == null || stores.configuration().readForSource(stores.scope(), id, retired.preparation().captureId())
                    .filter(retired.preparation()::equals).isEmpty()) continue;
            var model = SourceDiscovery.matched(configured.schemas().get(id), source);
            if (model == null && source.tables() == null) continue;
            admitSourceLog(source, SourceCaptureResolution.of(source, model), retired.preparation());
            restorePositionOwner(retired.preparation());
        }
    }

    private void restorePositionOwner(CapturePreparation original) {
        Owner owner;
        CompletableFuture<Void> reservation;
        synchronized (this) {
            owner = owners.get(original.captureId());
            if (owner == null || !original.equals(owner.prepared) || owner.ended.get() || owner.drainingReports()
                    || owner.stopping || captureOperations.containsKey(original.captureId()) || positionEdits.contains(original.captureId())) return;
            reservation = reserveOwnerOperation(owner);
        }
        try { owner.require(); maintainOwner(owner); }
        finally { finishOwnerOperation(owner, reservation); }
    }

    static void requireCheckpointFlush(SrsChainState original, SrsChainState flushed) {
        if (original.equals(flushed)) return;
        if (flushed.checkpoint() == null || flushed.checkpointRevision() <= original.checkpointRevision()
                || original.epoch() != flushed.epoch() || !Objects.equals(original.resumeOverride(), flushed.resumeOverride())) throw refused();
        var preserved = new SrsChainState(original.miningChainId(), original.captureId(), original.retention(), original.epoch(),
                original.requestedTables(), original.servingTables(), flushed.checkpointRevision(), flushed.checkpoint(),
                flushed.checkpointAt(), original.consumerCount(), original.consumerRevision(), original.resumeOverride(), original.pendingFreshFull());
        if (!preserved.equals(flushed)) throw refused();
    }

    void retireScope(PipelineIntentScope scope, WorkloadClaimFence ceiling) {
        for (var session : sessionsWithin(scope, ceiling)) stop(session);
    }

    boolean retireScopeForStop(PipelineIntentScope scope, WorkloadClaimFence ceiling) {
        boolean closed = true;
        for (var session : sessionsWithin(scope, ceiling)) {
            if (!tryStop(session, null, false)) closed = false;
        }
        return closed && !hasScope(scope);
    }

    private synchronized List<Session> sessionsWithin(PipelineIntentScope scope, WorkloadClaimFence ceiling) {
        active();
        var captured = sessions.values().stream().filter(session -> session.original.scope().equals(scope)).toList();
        if (ceiling == null && !captured.isEmpty()) throw refused();
        for (var session : captured) requireNotLater(session.original, ceiling);
        return captured;
    }

    boolean retireExact(ExecutionFence original, WorkloadClaimFence ceiling) {
        requireRun(original.scope(), ceiling, original);
        requireNotLater(original, ceiling);
        Session session;
        synchronized (this) { session = sessions.get(original); }
        return (session == null || tryStop(session, null, false)) && !startingOrActiveCaptures.contains(original);
    }
    boolean hasPipelineWork(String pipeline) {
        return hasOtherPipelineWork(pipeline, null);
    }

    boolean hasOtherPipelineWork(String pipeline, ExecutionFence opening) {
        active();
        return startingOrActiveCaptures.stream().anyMatch(original ->
                original.pipelineId().equals(pipeline) && !original.equals(opening));
    }
    synchronized boolean hasScope(PipelineIntentScope scope) {
        active(); return sessions.keySet().stream().anyMatch(original -> original.scope().equals(scope));
    }
    /** Releases only the original local shared owner after all of its Pipeline sessions have ended. */
    void stopSharedLocally(CapturePreparation original, WorkloadClaimFence fence) {
        requireShared(original, fence);
        // The separate all-member verification still proves the durable end.
        synchronized (this) {
            if (!owners.containsKey(original.captureId())) return;
        }
        retireShared(original, fence);
    }

    void retireShared(CapturePreparation original, WorkloadClaimFence fence) {
        requireShared(original, fence);
        Owner owner;
        CompletableFuture<Void> retirement;
        for (;;) {
            CompletableFuture<Void> preceding;
            synchronized (this) {
                owner = owners.get(original.captureId());
                if (owner == null) {
                    retirement = null;
                    break;
                }
                if (!original.equals(owner.prepared) || !fence.equals(owner.fence) || !owner.sessions.isEmpty()) throw refused();
                preceding = owner.operationAttempt;
                if (preceding == null) {
                    retirement = reserveOwnerOperation(owner);
                    break;
                }
            }
            waitForOwner(preceding);
        }
        if (owner == null) {
            execution.ownership().requireEnded(fence);
            return;
        }
        try {
            if (!owner.ended.get() && !owner.drainingReports() && needed(owner)) throw refused();
            owner.finishCheckpointingForRetirement();
            owner.ended.set(true);
            owner.release();
            execution.ownership().endTenure(fence);
            synchronized (this) { owners.remove(original.captureId(), owner); }
        } finally { finishOwnerOperation(owner, retirement); }
    }

    void requireSharedRetired(CapturePreparation original, WorkloadClaimFence fence) {
        requireShared(original, fence);
        synchronized (this) {
            if (owners.containsKey(original.captureId())) throw refused();
        }
        execution.ownership().requireEnded(fence);
    }
    private void requireShared(CapturePreparation original,WorkloadClaimFence fence) {
        active();
        if(original==null || original.mode()!=CapturePreparation.Mode.SHARED_SRS || !stores.scope().equals(original.scope())
                || fence==null || fence.key().type()!=WorkloadClaimType.CAPTURE || !original.scope().clusterId().equals(fence.key().clusterId())
                || !original.captureId().equals(fence.key().resourceId()))throw refused();
    }
    static void requireNotLater(ExecutionFence original, WorkloadClaimFence ceiling) {
        if (!original.pipelineId().equals(ceiling.key().resourceId()) || original.scope() == null
                || !original.scope().clusterId().equals(ceiling.key().clusterId())
                || ceiling.key().type() != WorkloadClaimType.PIPELINE_ACTUATION
                || original.claimGeneration() > ceiling.claimGeneration() || original.executionGeneration() > ceiling.executionGeneration()
                || original.topologyRevision() > ceiling.topologyRevision()
                || original.claimGeneration() == ceiling.claimGeneration() && (!original.ownerNodeId().equals(ceiling.owner().nodeId())
                        || !original.ownerBootId().equals(ceiling.owner().bootId()))) throw refused();
    }

    private final class Run implements PipelineCaptureCoordinator {
        private final PipelineIntentScope commandScope;
        private final WorkloadClaimFence command;
        private final ExecutionFence original;
        private final AtomicReference<io.tapstate.core.common.FailureFact> openingFailure = new AtomicReference<>();
        private final RetainedStart retained;
        private Map<String, ConnectorRunBindings.Binding> retryBindings = Map.of();
        @Override public void retryBindings(Map<String, ConnectorRunBindings.Binding> admitted) {
            retryBindings = admitted;
        }
        Run(PipelineIntentScope commandScope,WorkloadClaimFence command,ExecutionFence original,RetainedStart retained) {
            this.commandScope=commandScope; this.command=command; this.original=original;
            this.retained=retained;
        }
        @Override public void startCapture(String pipeline) { throw refused(); }
        @Override public void startCapture(String pipeline, ArtifactStore captured, SourceModelSnapshot models) {
            prepareCaptureStart(pipeline, captured, models).run();
        }
        @Override public Runnable prepareCaptureStart(String pipeline, ArtifactStore captured, SourceModelSnapshot models) {
            return prepareCaptureStart(pipeline, captured, models, List.of());
        }
        @Override public Runnable prepareCaptureStart(String pipeline, ArtifactStore captured, SourceModelSnapshot models,
                List<OperatorCoordinatePlan.SnapshotChild> children) {
            return prepareRecoveryCaptureStart(pipeline, captured, models, children, null);
        }
        @Override public Runnable prepareRecoveryCaptureStart(String pipeline, ArtifactStore captured, SourceModelSnapshot models,
                List<OperatorCoordinatePlan.SnapshotChild> children, Runnable requireCurrent) {
            requireId(pipeline);
            if (!original.scope().equals(commandScope) || !claim(original).equals(command)) throw refused();
            var inputs = captureInputs(original, captured, models, requireCurrent);
            if (retained != null && !retained.change().candidate().equals(inputs.preparation())) throw refused();
            return () -> start(this, inputs, children);
        }
        @Override public io.tapstate.core.common.FailureFact openingFailureFact(String pipeline, Throwable failure) {
            requireId(pipeline);
            var fact = openingFailure.getAndSet(null);
            return fact != null && fact.cause() == failure ? fact : new io.tapstate.core.common.FailureFact(failure);
        }
        @Override public void stopCapture(String pipeline, boolean purge) {
            stopCaptureIfPresent(pipeline, purge);
        }
        @Override public boolean stopCaptureIfPresent(String pipeline, boolean purge) {
            requireId(pipeline);
            if (purge) throw refused();
            Session session;
            synchronized (ScopedPipelineCaptureCoordinator.this) { session = sessions.get(original); }
            if (session == null) return false;
            stop(session);
            return true;
        }
        @Override public PipelineCaptureBindings captureBindings() { return session().bindings; }
        @Override public ValidationCaptureRoute validationRoute(String alias,String table) {
            synchronized(ScopedPipelineCaptureCoordinator.this){return route(session(),alias,table);}
        }
        @Override public boolean isCapturing(String pipeline) { requireId(pipeline); synchronized(ScopedPipelineCaptureCoordinator.this) { return sessions.containsKey(original); } }
        @Override public Optional<Throwable> captureFailure(String pipeline) {
            return captureFailureFact(pipeline).map(io.tapstate.core.common.FailureFact::cause);
        }
        @Override public Optional<io.tapstate.core.common.FailureFact> captureFailureFact(String pipeline) {
            requireId(pipeline); synchronized(ScopedPipelineCaptureCoordinator.this) {
                var held=sessions.get(original); if(held==null)return Optional.empty();
                if(held.failure.get()!=null)return Optional.of(held.failure.get());
                for (var source : held.sources.values()) {
                    var physical = source.owner == null ? null : source.owner.physical;
                    if (physical == null) continue;
                    var failure = physical.failureFact();
                    if (failure.isPresent()) return failure;
                }
                for (var source : held.sources.values()) {
                    if (source.run == null) continue;
                    var failure = source.run.health().failureFact();
                    if (failure.isPresent()) {
                        var fact = failure.orElseThrow();
                        var expired = directWindowFailure(held, source, fact.cause(), false);
                        return Optional.of(expired == null ? fact : new FailureFact(expired, fact.diagnostic()));
                    }
                }
                return Optional.empty();
            }
        }
        @Override public Set<String> recoveryStreams(String pipeline) {
            requireId(pipeline);
            var held = session();
            if (held.bounded) return Set.of();
            var streams = new java.util.HashSet<String>();
            for (var source : held.sources.values()) {
                for (String table : source.selected.tables()) streams.add(held.label(source.id, table));
            }
            return Set.copyOf(streams);
        }
        @Override public boolean recoverySourcesAccepted(String pipeline) {
            requireId(pipeline);
            var held = session();
            if (held.bounded) return false;
            requireSession(held);
            return held.sources.values().stream().allMatch(source -> {
                if (!source.shared) return source.run != null && source.run.health().receivedSourcePosition();
                if (source.owner != null) {
                    var physical = source.owner.physical;
                    return physical != null && physical.tail != null && physical.live.get()
                            && !physical.logJobUnavailable() && physical.tail.health().receivedSourcePosition();
                }
                var remote = source.foreign;
                return remote != null && source.srs.chains().hasAcceptedPosition(source.prepared.chainId(), remote);
            });
        }
        @Override public boolean finiteLoad() {
            var held = current();
            return held != null && (held.bounded || held.finiteNest);
        }
        @Override public boolean loadDelivered(String pipeline) {
            requireId(pipeline); var held=current();
            if(held==null || !held.snapshot || held.sources.isEmpty())return true;
            return PipelineDiagnostics.measure(pipeline, Phase.PIPELINE_TARGET_CONFIRM, () -> {
                requireSession(held);
                boolean delivered = held.bounded ? stores.boundedLoads().complete(original)
                        : held.sources.values().stream().allMatch(source ->
                                streamingCursor(held,source).snapshotCompletedTables().containsAll(source.selected.tables()));
                if (delivered) PipelineDiagnostics.event("initial_snapshot_delivery_observed");
                return delivered;
            });
        }
        @Override public SnapshotReading snapshotProgress(String pipeline) { requireId(pipeline); var held=current(); return held==null?SnapshotReading.NONE:snapshotReading(held); }
        @Override public io.tapstate.runtime.scheduler.CaptureMeasurements measurements(String pipeline,
                ExecutionPlan plan, Instant at) {
            requireId(pipeline);
            var held = current();
            return held == null ? io.tapstate.runtime.scheduler.CaptureMeasurements.NONE : captureMeasurements(held, plan, at, true, true);
        }
        @Override public SnapshotReading runSnapshotProgress(String pipeline) { requireId(pipeline); var held=current(); return held==null?SnapshotReading.NONE:runSnapshotReading(held); }
        @Override public InitialLoad initialLoad(String pipeline, ExecutionPlan plan, Instant at) {
            requireId(pipeline); var held=current(); return held==null?null:initialLoadReading(held,plan,at);
        }
        private Session current() {
            synchronized (ScopedPipelineCaptureCoordinator.this) {
                var held = sessions.get(original);
                return held == null || held.starting ? null : held;
            }
        }
        private Session session() {
            synchronized (ScopedPipelineCaptureCoordinator.this) {
                var session = sessions.get(original);
                if (session == null || session.starting || session.bindings == null) throw refused();
                return session;
            }
        }
        private void requireId(String pipeline) { if(!original.pipelineId().equals(pipeline))throw refused(); }
    }
    /** Exact original session only; a current claim never relabels an old alias binding. */
    synchronized ValidationCaptureRoute validationRoute(ExecutionFence original,String alias,String table) {
        var held=sessions.get(original);if(held==null)throw refused();return route(held,alias,table);
    }
    private ValidationCaptureRoute route(Session held,String alias,String table) {
        if (held.starting || held.bindings == null) throw refused();
        requireSession(held);var source=held.sources.get(alias);
        if(held.bounded||source==null||!source.selected.tables().contains(table))throw refused();
        var state=stores.preparations().control(source.prepared,table);
        if(!source.prepared.equals(state.preparation()))throw refused();
        var expected=source.owner==null?source.foreign:source.owner.fence;
        if(!state.claim().equals(expected))throw refused();
        execution.authorization().requireCapture(stores.scope(),expected);
        String channel;long epoch,membership;
        if(source.shared){
            if(!source.srs.consumers().attached(source.consumer,table)||!state.servesTable())throw refused();
            channel=source.prepared.chainId();epoch=state.epoch();membership=source.consumer.membershipRevision();
        }else{
            var fixed=held.bindings.direct().get(alias);if(fixed==null)throw refused();
            var direct=source.channels.control(fixed.context(),table).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            if(direct.epoch()!=fixed.epoch()||!direct.capture().equals(fixed.captureClaim())||!direct.pipeline().equals(fixed.pipelineClaim())||!direct.selectedTable())throw refused();
            if(!fixed.captureClaim().equals(expected)||!fixed.tables().contains(table))throw refused();
            channel=fixed.context().channelId();epoch=fixed.epoch();membership=0;
        }
        requireSession(held);execution.authorization().requireCapture(stores.scope(),expected);
        return new ValidationCaptureRoute(held.original,alias,table,state.preparation(),expected,channel,epoch,membership);
    }
    private void start(Run run, CaptureInputs inputs, List<OperatorCoordinatePlan.SnapshotChild> children) {
        Session failed = null;
        Throwable failure = null;
        Runnable pending = null;
        CompletableFuture<Void> finished = null;
        synchronized (this) {
            if (hostClosing) throw refused();
            boolean alreadyPresent = sessions.containsKey(run.original);
            startingOrActiveCaptures.add(run.original);
            try {
                pending = startOwned(run, inputs, children);
                var opening = sessions.get(run.original);
                if (!alreadyPresent && !opening.nestChildren.isEmpty()) {
                    if (opening.handoffFinished == null) opening.handoffFinished = new CompletableFuture<>();
                    var prepare = pending;
                    pending = () -> {
                        if (prepare != null) prepare.run();
                        synchronized (this) {
                            opening.waitingForNestReplicas = true;
                        }
                        prepareNestReads(opening, inputs);
                    };
                }
                if (pending != null) finished = sessions.get(run.original).handoffFinished;
            } catch (RuntimeException | Error refused) {
                failure = refused;
                if (!alreadyPresent) {
                    failed = sessions.get(run.original);
                    if (failed != null) failed.ended.set(true);
                }
            } finally {
                var original = sessions.get(run.original);
                if (original == null) startingOrActiveCaptures.remove(run.original);
                else if (!alreadyPresent && pending == null) original.finishStarting();
            }
        }
        // A quiet MySQL reader can take the entire proof timeout. Do not block unrelated pipelines,
        // claim renewal or shutdown on the coordinator monitor while waiting for its first delivery.
        if (pending != null) {
            try {
                pending.run();
            } catch (RuntimeException | Error refused) {
                failure = refused;
            } finally {
                synchronized (this) {
                    var original = sessions.get(run.original);
                    original.finishStarting();
                    original.waitingForNestReplicas = false;
                    if (failure != null) {
                        failed = original;
                        failed.ended.set(true);
                    }
                }
            }
        }
        if (failed != null) {
            Session original = failed;
            failure = cleanup(failure, () -> stop(original));
        }
        if (finished != null) finished.complete(null);
        rethrow(failure);
    }
    private void forgetSession(Session session) {
        if (sessions.remove(session.original, session)) startingOrActiveCaptures.remove(session.original);
    }
    private record CaptureInputs(ArtifactStore artifacts, SourceModelSnapshot models, PipelineResource authored,
            PipelineResource pipeline, Map<String, SourceResource> sources, PipelinePreparationInputs preparation, Runnable requireRecovery) {}

    private CaptureInputs captureInputs(ExecutionFence original, ArtifactStore artifacts, SourceModelSnapshot models,
            Runnable requireRecovery) {
        active();
        Objects.requireNonNull(artifacts);
        Objects.requireNonNull(models).requirePipeline(original.pipelineId());
        var authored = StoredArtifacts.requirePipeline(artifacts, original.pipelineId());
        var inlined = PipelineInlining.inline(authored, artifacts);
        var pipeline = models.effective(inlined);
        var sources = new LinkedHashMap<String, SourceResource>();
        for (String id : pipeline.sourceIds()) sources.put(id, StoredArtifacts.requireSource(artifacts, id));
        io.tapstate.core.dsl.SharedReplicaInputs.requireSharedReading(pipeline, new LinkedHashMap<>(sources));
        var prepared = models.preparationInputs(original.scope(), authored, inlined, sources);
        return new CaptureInputs(artifacts, models, authored, pipeline, Collections.unmodifiableMap(sources), prepared, requireRecovery);
    }

    private Runnable startOwned(Run run, CaptureInputs inputs, List<OperatorCoordinatePlan.SnapshotChild> children) {
        active();
        requirePipeline(run.original);
        var existing = sessions.get(run.original);
        if (existing != null) {
            if (existing.starting || existing.stopping || existing.ended.get() || !existing.inputs.equals(inputs.preparation())) throw refused();
            if (run.retained != null) throw refused();
            return null;
        }
        run.openingFailure.set(null);
        var pipeline = inputs.pipeline();
        var mode =
                pipeline.settings() == null || pipeline.settings().readMode() == null
                        ? ReadMode.SNAPSHOT_AND_CDC
                        : pipeline.settings().readMode();
        boolean finiteNest = pipeline.replicaSnapshotOnly();
        var session = new Session(run.original, inputs.preparation(), execution.clock().instant(),
                finiteNest ? ReadMode.SNAPSHOT_AND_CDC : mode, run.openingFailure);
        session.finiteNest = finiteNest;
        session.retryBindings = run.retryBindings;
        if (replicas != null && session.snapshot && !session.bounded) session.nestChildren = List.copyOf(children);
        session.replaysKeyedCopies = replayableKeyedCopy(pipeline);
        if (connectorExecutions != null)
            session.selection = connectorExecutions.selection(run.original.scope(), () -> requirePipeline(run.original));
        sessions.put(run.original, session);
        var node = execution.node().get().orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        if (!node.owner().equals(claim(run.original).owner())) throw refused();
        if (run.retained == null) {
            if (mode == ReadMode.CDC_ONLY) checkFreshSharedWindows(session, inputs, node);
            prepareSources(session, inputs, node, null);
            requestReplicaInputs(session, inputs);
            if (stores.sources().supportsAdmittedCaptureStartup() && !session.bounded) {
                var captures = new LinkedHashMap<String, CaptureCacheState>();
                for (var source : session.sources.values()) captures.put(source.id, source.preparedCache);
                var routes = stores.preparations().directRouteStarts(session.original.scope(), session.inputs,
                        claim(session.original), captures, session.snapshot);
                var cold = coldDirectStarts(session, routes.keySet());
                var starts = new LinkedHashMap<>(routes);
                cold.forEach((name, previous) -> starts.put(name, directOpening(session, session.sources.get(name), previous)));
                if (!starts.isEmpty()) {
                    session.readers = RetainedDirectCaptures.forVerifiedStarts(starts,
                            (name, fact) -> verifiedReaderFailure(session, session.sources.get(name), fact,
                                    routes.containsKey(name)));
                    session.handoffFinished = new CompletableFuture<>();
                    return () -> {
                        for (var entry : starts.entrySet()) {
                            var source = session.sources.get(entry.getKey());
                            source.direct = entry.getValue();
                            source.guard = () -> {
                                requireSession(session);
                                source.owner.require();
                            };
                            source.channels = stores.sources().directChannels(stores.scope(), source.guard);
                            openHeldDirectReader(session, source);
                        }
                        session.readers.awaitReady(Duration.ofSeconds(30));
                        synchronized (this) {
                            requireOpening(session);
                            session.changedRoutes = stores.preparations().commitRoutes(session.original.scope(),
                                    session.inputs, claim(session.original), captures, session.snapshot, routes);
                            for (var entry : cold.entrySet()) {
                                var source = session.sources.get(entry.getKey());
                                if (!source.direct.equals(allocateDirectCapture(session, source, entry.getValue())))
                                    throw refused();
                            }
                            attachPreparedSharedSources(session);
                            startSources(session, inputs, node);
                        }
                        session.readers.release();
                    };
                }
                session.changedRoutes = stores.preparations().commitRoutes(session.original.scope(), session.inputs,
                        claim(session.original), captures, session.snapshot);
            }
            attachPreparedSharedSources(session);
            startSources(session, inputs, node);
            return null;
        }
        if (session.bounded) throw refused();
        var retained = run.retained;
        var direct = retained.stopped().direct();
        if (!direct.isEmpty()) {
            prepareSources(session, inputs, node, direct.keySet());
            session.readers = new RetainedDirectCaptures(direct);
        }
        session.handoffFinished = new CompletableFuture<>();
        return () -> {
            if (session.readers != null) {
                prepareRetainedReaders(session, retained);
                synchronized (this) {
                    requireOpening(session);
                    startSources(session, inputs, node);
                }
            }
            var checked = retained.verifyTargets().verify();
            retained.requireCurrent().run();
            Runnable publish = () -> {
                publishRetainedReaders(session, retained, checked);
                // Attaching a shared source changes its durable membership. Only open it after the
                // transaction, while any private callbacks are still held at their proven positions.
                if (!retained.stopped().shared().isEmpty()) {
                    synchronized (this) {
                        requireOpening(session);
                        prepareSources(session, inputs, node, retained.stopped().shared().keySet());
                        requestReplicaInputs(session, inputs);
                        attachPreparedSharedSources(session);
                        startSources(session, inputs, node);
                    }
                }
            };
            if (session.readers == null) publish.run();
            else session.readers.release(publish);
        };
    }

    private void awaitNestReads(Session session) {
        try {
            while (!session.nestReady.await(100, TimeUnit.MILLISECONDS)) requireSessionLocal(session);
            requireSessionLocal(session);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw refused();
        }
    }

    // A fresh capture does not have a consumer floor until its connector has sampled the seam.
    // Bind only after that callback and wait outside the monitor used by replica maintenance.
    private void prepareNestReads(Session session, CaptureInputs inputs) {
        var bindings = session.bindings;
        var snapshots = new LinkedHashMap<String, List<ScopedNestReplicaLookups.SnapshotInput>>();
        for (var child : session.nestChildren) {
            var source = session.sources.get(child.source());
            var logged = bindings.logged().get(child.source());
            if (source == null || logged == null || source.expectedModels() == null) throw refused();
            var definition = inputs.sources().get(source.sourceId);
            var model = source.expectedModels().get(child.table());
            if (model == null) throw modelUnproven(source);
            var input = replicas.prepareSnapshot(child, definition, model, logged, () -> requireSession(session));
            snapshots.computeIfAbsent(child.owner(), ignored -> new ArrayList<>()).add(input);
        }
        var pinned = new HashSet<String>();
        for (var child : session.nestChildren) {
            if (!pinned.add(child.owner())) continue;
            var source = session.sources.get(child.source());
            var logged = bindings.logged().get(child.source());
            var progress = source.srs.consumers().progress(logged.run().context()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            if (!progress.ringDoneThrough().equals(logged.recoveryAfter())) throw refused();
            logged.recoveryAfter().forEach((table, floor) -> requireLoadWindow(source.srs.log(),
                    SrsRingbuffer.ringName(logged.run().miningChainId(), table), floor));
            replicas.pinSnapshot(child, logged, progress, snapshots.get(child.owner()), () -> requireSession(session),
                    source.srs.consumers()).ifPresent(session.replayCleanup::add);
        }
        synchronized (this) {
            requireOpening(session);
            session.bindings = new PipelineCaptureBindings(bindings.original(), bindings.logged(), bindings.direct(),
                    bindings.snapshots(), bindings.freshFullLoad(), bindings.authoring(), bindings.sampledSources(), snapshots);
            session.nestReady.countDown();
        }
    }

    static void requireLoadWindow(SrsLogStore log, String ring, long through) {
        long first = through + 1;
        var read = log.readBatch(ring, first, 1);
        var bounds = read.bounds();
        if (first <= bounds.trimmedThrough()) {
            throw new TapstateException(CaptureError.SRS_RESUME_WINDOW_EXPIRED,
                    Map.of("ring", ring, "sequence", first, "trimmedThrough", bounds.trimmedThrough()), null);
        }
        var next = read.records().get(first);
        if (through > bounds.largestSequence() || first <= bounds.largestSequence() && (next == null || next.epoch() < 1)) {
            throw new TapstateException(CaptureError.RECOVERY_LOG_GAP,
                    Map.of("ring", ring, "sequence", first, "reason", "the retained log cannot prove the snapshot handoff"), null);
        }
    }

    private void requireOpening(Session session) {
        if (hostClosing || sessions.get(session.original) != session) throw refused();
        requireSession(session);
    }

    // Check every selected reader before any sibling can reserve a shared scope without opening its tail.
    private void checkFreshSharedWindows(Session session, CaptureInputs inputs, WorkloadClaimFence node) {
        for (var reference : inputs.pipeline().sources()) {
            var id = reference.binding();
            if (!(reference instanceof SourceRef.Spec spec) || !Boolean.TRUE.equals(spec.srs())
                    || session.inputs.selectedTables().get(id).isEmpty()
                    || !(readStart(inputs.pipeline(), reference) instanceof StartFrom.At at)
                    || !at.instant().isBefore(execution.clock().instant())) continue;
            if (stores.recoveryPinned().test(session.original.scope())) return;
            var source = inputs.sources().get(reference.id());
            if (isFreshSharedCapture(session, inputs, node, reference, source)) {
                requireSession(session);
                throw outsideWindow(at, source.srs() == null ? null : source.srs().retention());
            }
        }
    }

    private void requestReplicaInputs(Session session, CaptureInputs inputs) {
        if (replicas == null || inputs.pipeline().transforms() == null) return;
        var dependencies = io.tapstate.core.dsl.SharedReplicaInputs.resolve(inputs.pipeline(), new LinkedHashMap<>(inputs.sources()));
        var requested = new HashSet<SrsReplicaSettingsStore.Identity>();
        for (var dependency : dependencies) {
            var source = session.sources.get(dependency.node());
            if (source == null || !source.shared) continue;
            var definition = inputs.sources().get(source.sourceId);
            var model = inputs.models().modelForBinding(source.id, definition);
            if (model == null) continue;
            for (var table : model.tables()) {
                boolean required = dependency.table() == null ? source.selected.tables().contains(table.name())
                        : dependency.table().equals(table.name());
                if (required && requested.add(NativeSrsManagement.identity(definition, source.prepared.captureId(), table.name())))
                    replicas.request(definition, source.prepared, table);
            }
        }
    }

    private boolean isFreshSharedCapture(Session session, CaptureInputs inputs, WorkloadClaimFence node,
            SourceRef reference, SourceResource source) {
        var binding = session.selection.binding(reference.binding(), PipelineNode.Purpose.CAPTURE);
        if (binding == null) binding = session.retryBindings.get(reference.binding());
        var previous = session.selection.previous(reference.binding(), PipelineNode.Purpose.CAPTURE);
        if (previous != null && (binding == null || previous.chainId() == null
                || previous.chainId().equals(binding.chainId()))) return false;
        var chain = PipelineSourceConfig.chain(reference, source);
        CapturePreparationRequest.SharedArtifact artifact = null;
        if (binding == null) {
            var resolution = SourceCaptureResolution.forPipeline(inputs.pipeline(), reference, source,
                    inputs.models().modelForBinding(reference.binding(), source)).orElseThrow().forNativeScope(inputs.pipeline(), source);
            Runnable guard = () -> requireSession(session);
            if (retainedReader(session.original.scope(), source.id(), resolution,
                    () -> stores.sources().srs(stores.scope(), guard).consumers(), guard).isPresent()) return false;
        } else {
            if (previous != null || !chain.equals(binding.chainId())) {
                if (!chain.equals(binding.baseSharedChain())) return false;
                Long revision = previous == null ? null : session.selection.intentRevision();
                artifact = new CapturePreparationRequest.SharedArtifact(binding.sha256(), revision);
                chain = SourceCaptureIdentity.versionedSharedChain(chain, binding.sha256(),
                        revision == null ? null : PipelineConnectorExecutions.discriminator(session.original.scope(), revision));
            }
            if (!chain.equals(binding.chainId()) || !SourceCaptureIdentity.sharedCapture(chain).equals(binding.captureId())) return false;
        }
        var request = new CapturePreparationRequest(session.original.scope(), claim(session.original),
                node, reference.binding(), session.inputs, artifact);
        return stores.configuration().isNewSharedCapture(request, SourceCaptureIdentity.sharedCapture(chain));
    }

    private void attachPreparedSharedSources(Session session) {
        for (var source : session.sources.values()) {
            if (source.shared) attachSharedSource(session, source, source.newSharedHistory, source.retainedCapture);
        }
    }

    private void prepareSources(Session session, CaptureInputs inputs, WorkloadClaimFence node,
            Set<String> bindings) {
        var pipeline = inputs.pipeline();
        for (String binding : pipeline.sourceBindings()) {
            if (bindings != null && !bindings.contains(binding)) continue;
            var reference = pipeline.sourceReference(binding);
            prepareSource(session, inputs, reference, node);
        }
        var resolutions = new LinkedHashMap<String, SourceCaptureResolution>();
        session.sources.forEach((id, source) -> resolutions.put(id, source.selected));
        session.labels = StoreBackedDagSource.captureStreams(pipeline, resolutions);
    }

    private void prepareSource(
            Session session,
            CaptureInputs inputs,
            SourceRef reference,
            WorkloadClaimFence node) {
        var pipeline = inputs.pipeline();
        var definition = inputs.sources().get(reference.id());
        var frozenModel = inputs.models().modelForBinding(reference.binding(), definition);
        var selected = SourceCaptureResolution.forPipeline(pipeline, reference, definition, frozenModel)
                .map(resolution -> resolution.forNativeScope(pipeline, definition));
        if (selected.isEmpty()) return;
        boolean shared = !session.bounded && reference instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs());
        if (shared && (!definition.srsEnabled() || definition.mode() == SourceMode.SNAPSHOT))
            throw new TapstateException(IoError.SRS_SOURCE_LOG_DISABLED,
                    Map.of("pipeline", session.original.pipelineId(), "source", definition.id()), null);
        var binding = session.selection.binding(reference.binding(), PipelineNode.Purpose.CAPTURE);
        if (binding == null && shared) binding = session.retryBindings.get(reference.binding());
        if (binding == null && shared && connectorExecutions != null && stores.recoveryPinned().test(session.original.scope())) {
            var selectedSource = selected.orElseThrow();
            binding = connectorExecutions.recoveryBinding(session.original.scope(),
                    StoreBackedDagSource.captureConnectorNode(pipeline, reference, definition, selectedSource, false),
                    session.inputs.sourceHashes().get(reference.binding()), session.inputs.pipelineHash(), () -> requireSession(session));
        }
        var previous = session.selection.previous(reference.binding(), PipelineNode.Purpose.CAPTURE);
        var opportunity = binding == null || binding.captureId() == null ? null
                : MongoCaptureCancellation.readForStartup(stores.configuration(), stores.preparations(), stores.scope(), binding.captureId()).orElse(null);
        if (shared && previous != null && previous.chainId() != null && binding == null) throw refused();
        boolean switching = previous != null && previous.chainId() != null && shared && !binding.chainId().equals(previous.chainId());
        var resolutionBeforePreparation = selected.orElseThrow();
        if (shared && binding != null && !reference.nodeConfig().isEmpty()
                && PipelineConnectorExecutions.usesAuthoredChain(binding, PipelineSourceConfig.authoredChain(reference, definition))) {
            selected = SourceCaptureResolution.forPipeline(pipeline, reference, definition, frozenModel);
        }
        java.util.function.Supplier<SrsConsumerStore> consumers =
                () -> stores.sources().srs(stores.scope(), () -> requireSession(session)).consumers();
        // An interrupted handoff can predate Source-only subscriptions. Its candidate is not proof of membership.
        boolean candidate = shared && session.selection.prepared() && binding != null && !binding.equals(previous);
        if (candidate && !binding.chainId().equals(PipelineSourceConfig.chain(SourceRef.bare(definition.id()), definition))) {
            var member = opportunity == null ? Optional.<LegacySharedCapture.Retained>empty()
                    : LegacySharedCapture.attached(session.original.scope(), resolutionBeforePreparation, opportunity, consumers);
            if (member.isEmpty())
                throw new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT, Map.of("source", definition.id(),
                        "capture", binding.captureId(), "pipelines", pipeline.id()), null);
            if (!member.orElseThrow().member().tables().equals(Set.copyOf(resolutionBeforePreparation.tables()))) throw refused();
        }
        LegacySharedCapture.Retained legacy = null;
        if (shared && !switching) {
            if (binding == null && opportunity == null) {
                legacy = retainedReader(session.original.scope(), definition.id(), resolutionBeforePreparation,
                        consumers, () -> requireSession(session)).orElse(null);
                if (legacy != null) {
                    opportunity = legacy.preparation();
                    if (usesAuthoredOrigin(session, resolutionBeforePreparation, reference, opportunity.canonicalChainId()))
                        selected = SourceCaptureResolution.forPipeline(pipeline, reference, definition, frozenModel);
                }
            } else if (binding != null && (SourceCaptureIdentity.sharedCapture(resolutionBeforePreparation.config().directCoordinate())
                            .equals(binding.captureId())
                    || legacyArtifactBinding(session, resolutionBeforePreparation, binding))) {
                if (opportunity == null) throw refused();
                legacy = LegacySharedCapture.attached(session.original.scope(), resolutionBeforePreparation,
                        opportunity, consumers).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            }
        }
        if (shared && previous != null && binding == null) {
            // Only an existing replacement can omit the shared candidate on a direct route change.
            // commitRoutes still has to prove the exact committed boundary before attachment.
            var resolution = selected.orElseThrow();
            String canonical = legacy == null ? resolution.chainId().value() : legacy.preparation().canonicalChainId();
            if (opportunity == null)
                opportunity = MongoCaptureCancellation.readForStartup(stores.configuration(), stores.preparations(),
                        stores.scope(), SourceCaptureIdentity.sharedCapture(canonical)).orElseThrow(
                                ScopedPipelineCaptureCoordinator::refused);
            if (!opportunity.replacement() || !canonical.equals(opportunity.canonicalChainId())) throw refused();
            requirePlanningPreparation(opportunity, canonical, PipelineSourceConfig.effective(reference, definition), null);
            var notes = stores.notes().guardedBy(() -> requireSession(session));
            var token = notes.open(PipelineConnectorExecutions.chainOwner(session.original.scope(), canonical));
            if (!io.tapstate.adapters.pdk.ConnectorNoteOrigin.matches(notes.origin(token), definition.connector(),
                    previous.sha256(), resolution.config().settings(), resolution.config().nodeConfig())) throw refused();
        }
        var artifact = binding == null || !shared || !binding.notes().owner().ownerId().startsWith("mcv-")
                || opportunity != null && !switching ? null
                : new CapturePreparationRequest.SharedArtifact(binding.sha256(),
                        switching ? session.selection.intentRevision() : null);
        var request = new CapturePreparationRequest(session.original.scope(), claim(session.original),
                node, reference.binding(), session.inputs, artifact);
        CaptureCreationResult issued;
        if (opportunity != null && !switching) issued = new CaptureCreationResult.AlreadyIssued(opportunity);
        else if (shared)
            issued = MongoCacheDomain.issueSharedCapture(stores.configuration(), stores.preparations(), request,
                    binding == null && stores.sources().supportsAdmittedCaptureStartup()
                            ? selected.orElseThrow().chainId().value() : null);
        else issued = stores.configuration().issueFirstCreate(request);
        var fixed = issued instanceof CaptureCreationResult.Issued first
                ? first.creation().preparation() : ((CaptureCreationResult.AlreadyIssued) issued).preparation();
        if (shared && binding == null && legacy == null
                && !resolutionBeforePreparation.chainId().value().equals(fixed.canonicalChainId()))
            throw refused();
        var prepared =
                issued instanceof CaptureCreationResult.Issued first
                        ? stores.preparations().createFirst(first.creation())
                        : stores.preparations()
                                .load(((CaptureCreationResult.AlreadyIssued) issued).preparation());
        if (prepared.preparation().mode()
                != (session.bounded
                        ? CapturePreparation.Mode.SNAPSHOT_ONLY
                        : shared
                                ? CapturePreparation.Mode.SHARED_SRS
                                : CapturePreparation.Mode.DIRECT)) throw refused();
        var resolution =
                shared
                        ? selected.orElseThrow()
                                .onPhysicalChain(
                                        selected.orElseThrow().chainId().value(),
                                        prepared.preparation().chainId())
                        : selected.orElseThrow();
        if (!shared && !session.bounded && binding != null && connectorExecutions != null)
            resolution = connectorExecutions.directOpening(session.original.scope(), binding, resolution, () -> requireSession(session));
        var source = new Source(reference.binding(), resolution, shared, frozenModel, reference.id());
        source.canonicalChain = resolutionBeforePreparation.chainId().value();
        source.artifact = binding;
        source.previousArtifact = previous != null && previous.chainId() != null ? previous : null;
        source.legacyMember = legacy == null ? null : legacy.member();
        if (shared && binding != null && (!binding.captureId().equals(prepared.preparation().captureId())
                || !binding.chainId().equals(prepared.preparation().chainId())))
            throw refused();
        session.sources.put(source.id, source);
        boolean retained = issued instanceof CaptureCreationResult.AlreadyIssued;
        var identities = shared ? sharedStartupSourceIdentities : sourceIdentities;
        source.identity = identities.apply(definition.id())
                .filter(identity -> identity.contentHash().equals(session.inputs.sourceHashes().get(source.id))).orElse(null);
        source.prepared = prepared.preparation();
        if (shared && !session.snapshot && previous == null && issued instanceof CaptureCreationResult.Issued first
                && first.creation().newSharedHistory() && readStart(pipeline, reference) instanceof StartFrom.At)
            source.unopened = first.creation();
        if (shared && inputs.requireRecovery() != null)
            prepared = awaitSourceOpening(session, prepared, inputs.requireRecovery());
        source.owner = owner(session, source, prepared,true);
        if (candidate) {
            var notes = stores.notes().guardedBy(() -> requireSession(session));
            var owner = PipelineConnectorExecutions.chainOwner(session.original.scope(), fixed.canonicalChainId());
            var token = notes.open(owner);
            var origin = notes.originIfPresent(token).orElse(null);
            // A prepared route may predate admission checks. A shared key alone does not prove
            // physical identity, and the same artifact may have opened without effective PreImage.
            var config = resolutionBeforePreparation.config();
            boolean compatible = fixed.sourceIdentityHash().equals(SourceCaptureIdentity.physical(config.connectorId(), config.settings()));
            if (compatible && origin != null) {
                compatible = binding.sha256().equals(origin.artifactHash())
                        && (LegacySharedCapture.member(session.original.scope(), reference.binding(), fixed, consumers.get()).isPresent()
                        || io.tapstate.adapters.pdk.ConnectorNoteOrigin.sourcePreImageMatches(origin,
                                connectors.resolveRetained(notes, token, origin), config.settings(), config.nodeConfig()));
            }
            if (!compatible)
                throw new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT, Map.of("source", definition.id(),
                        "capture", fixed.captureId(), "pipelines", pipeline.id()), null);
            // Only the owner can publish the first origin. A remote reader must wait before
            // it creates replica settings or attaches to a log opened by another artifact.
            if (origin == null && source.owner == null) throw awaiting(session, source);
        }
        source.preparedCache = source.owner == null ? prepared : new CaptureCacheState(prepared.preparation(),
                source.owner.fence, prepared.chain());
        source.newSharedHistory = issued instanceof CaptureCreationResult.Issued first && first.creation().newSharedHistory();
        source.retainedCapture = retained;
        if (shared) {
            if (source.owner != null && binding != null && source.owner.artifact == null) {
                source.owner.artifact = binding;
                source.owner.previousArtifact = previous;
            }
        }
    }

    private boolean usesAuthoredOrigin(Session session, SourceCaptureResolution source, SourceRef reference, String chain) {
        if (chain.equals(source.priorAuthoredChain())) return true;
        var scope = session.original.scope();
        if (!chain.startsWith("mcv-") || stores.recoveryPinned().test(scope)) return false;
        if (source.priorAuthoredChain() == null) return true;
        var notes = stores.notes().guardedBy(() -> requireSession(session));
        var token = notes.open(PipelineConnectorExecutions.chainOwner(scope, chain));
        var origin = notes.origin(token);
        return LegacySharedCapture.authored(source, chain, origin,
                connectors.resolveRetained(notes, token, origin), reference.nodeConfig());
    }

    private boolean legacyArtifactBinding(Session session, SourceCaptureResolution source,
            ConnectorRunBindings.Binding binding) {
        // A binding of the current base chain can precede reservation of its versioned note scope.
        if (!binding.notes().owner().ownerId().startsWith("mcv-")
                || source.chainId().value().equals(binding.baseSharedChain())) return false;
        var notes = stores.notes().guardedBy(() -> requireSession(session));
        var config = source.config();
        return notes.originIfPresent(binding.notes()).filter(origin -> io.tapstate.adapters.pdk.ConnectorNoteOrigin.matchesLegacy(
                origin, config.connectorId(), binding.sha256(), config.settings(), config.nodeConfig())).isPresent();
    }

    private void attachSharedSource(Session session, Source source, boolean newHistory, boolean retained) {
        if (!newHistory) {
            var history = stores.configuration().inspectSharedHistory(
                    source.prepared, source.id, session.inputs.sourceHashes().get(source.id),
                    session.original.pipelineId(), session.inputs.pipelineHash());
            if (!source.prepared.equals(history.preparation())) throw refused();
            source.positionEditsRestricted = history.positionEditsRestricted();
        }
        if (source.owner != null)
            source.owner.positionEditsRestricted |= source.positionEditsRestricted;
        source.srs = stores.sources().srs(stores.scope(), () -> requireSession(session));
        var key =
                new SrsConsumerKey(
                        source.prepared.chainId(), session.original.pipelineId(), source.id);
        var context = new SrsConsumerContext(key, session.original.scope().stateGeneration());
        if (source.previousArtifact != null && !source.previousArtifact.chainId().equals(context.key().miningChainId())) {
            var oldKey = new SrsConsumerKey(source.previousArtifact.chainId(), session.original.pipelineId(), source.id);
            var oldContext = new SrsConsumerContext(oldKey, session.original.scope().stateGeneration());
            source.handoff = source.srs.consumers().progress(oldContext)
                    .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            if (source.owner == null) throw refused();
            var replacement = source.srs.consumers().prepareConnectorHandoff(source.handoff, context,
                    source.owner.fence, claim(session.original), session.began)
                    .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            source.consumer = SrsConsumerRun.of(session.original.scope(), replacement);
            source.owner.handoff = new PendingCaptureHandoff(source.handoff, context, claim(session.original));
            return;
        }
        var tables = Set.copyOf(source.selected.tables());
        var fence = claim(session.original);
        var consumers = source.srs.consumers();
        var sourceIdentity = source.identity == null ? null : source.identity.identity();
        Optional<SrsConsumerMembership> attached;
        boolean provisional = session.selection.intentRevision() > 0
                && (source.prepared.replacement() && source.artifact == null || session.retryBindings.containsKey(source.id))
                && !session.changedRoutes.contains(source.id);
        if (source.legacyMember != null) {
            // A committed direct handoff has already advanced this member and its cursor.
            var member = session.changedRoutes.contains(source.id)
                    ? consumers.find(key).orElseThrow(ScopedPipelineCaptureCoordinator::refused) : source.legacyMember;
            boolean unchanged = member.tables().equals(tables);
            if (member.detached() || !member.context().equals(context)
                    || !unchanged && (session.changedRoutes.contains(source.id) || tables.isEmpty()
                            || !member.tables().containsAll(tables))) throw refused();
            var resumed = unchanged && member.commandFence().equals(fence) && (sourceIdentity == null || member.sourceIdentity() != null)
                    ? consumers.find(key).filter(member::equals)
                    : consumers.attach(context, member.revision(), tables, fence, sourceIdentity);
            var relation = resumed.orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            // A wait can turn the command's first join into a retained reader. Only an exact
            // predecessor recorded by this process can renew the rollback proof.
            if (session.selection.prepared() && !session.changedRoutes.contains(source.id))
                connectorExecutions.joinedShared(session.original.scope(), session.selection.intentRevision(),
                        source.prepared.captureId(), member, relation);
            source.consumer = SrsConsumerRun.of(session.original.scope(), relation);
            return;
        }
        // Only a first attachment is provisional. Committed route changes and resumed readers own their positions.
        source.admittedStartup = !provisional && (retained || newHistory) && source.owner != null && !source.positionEditsRestricted
                && stores.sources().supportsAdmittedCaptureStartup();
        if (newHistory && !source.admittedStartup && !provisional) {
            var first = consumers.attach(context, 0, tables, fence, sourceIdentity);
            if (first.isPresent()) {
                source.consumer = SrsConsumerRun.of(session.original.scope(), first.orElseThrow());
                return;
            }
        }
        if (source.admittedStartup && source.owner.physical == null && session.inputs.sourceHashes().size() == 1) {
            var prepared = consumers.attachAndPrepareForStartup(context, tables, fence, sourceIdentity);
            source.startupPreparation = prepared.flatMap(SrsConsumerStore.StartupAttachment::preparation).orElse(null);
            attached = prepared.map(SrsConsumerStore.StartupAttachment::member);
        } else if (source.admittedStartup) {
            attached = consumers.attachForStartup(context, tables, fence, sourceIdentity);
        } else {
            var held = consumers.find(key);
            attached = held.filter(member -> !member.detached() && member.context().equals(context)
                    && member.tables().equals(tables) && member.commandFence().equals(fence)
                    && (sourceIdentity == null || member.sourceIdentity() != null))
                    .or(() -> consumers.attach(context, held.map(SrsConsumerMembership::revision).orElse(0L), tables, fence, sourceIdentity));
            if (provisional && session.selection.prepared() && attached.isPresent())
                connectorExecutions.joinedShared(session.original.scope(), session.selection.intentRevision(),
                        source.prepared.captureId(), held.orElse(null), attached.orElseThrow());
        }
        var relation = attached.orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        source.consumer = SrsConsumerRun.of(session.original.scope(), relation);
    }

    private record SnapshotBindings(
            long epoch, Map<String, PipelineCaptureBindings.SnapshotOnlySource> sources) {}

    private SnapshotBindings snapshotBindings(Session session, SnapshotStateStore state) {
        var snapshots = new LinkedHashMap<String, PipelineCaptureBindings.SnapshotOnlySource>();
        boolean retained = !session.sources.isEmpty() && session.sources.values().stream().allMatch(source -> source.admittedStartup);
        long prior = state == null ? 0 : retained ? state.startupOrder() : state.order();
        long epoch = 0;
        if (session.bounded && !session.sources.isEmpty()) {
            var captures = new LinkedHashMap<String, CaptureCacheState>();
            session.sources.forEach(
                    (id, source) ->
                            captures.put(
                                    id,
                                    new CaptureCacheState(
                                            source.owner.prepared,
                                            source.owner.fence,
                                            Optional.empty())));
            epoch =
                    Objects.requireNonNull(state, "bounded capture requires snapshot state")
                            .advanceOrder(prior, prior, captures);
            for (var source : session.sources.values())
                snapshots.put(
                        source.id,
                        new PipelineCaptureBindings.SnapshotOnlySource(
                                source.selected.chainId().value(),
                                Set.copyOf(source.selected.tables()),
                                epoch));
        }
        return new SnapshotBindings(epoch, snapshots);
    }

    private void prepareRetainedReaders(Session session, RetainedStart change) {
        var stopped = change.stopped().direct();
        if (session.bounded || !session.sources.keySet().equals(stopped.keySet())) throw refused();
        change.requireCurrent().run();
        for (var source : session.sources.values()) {
            var previous = stopped.get(source.id);
            if (source.shared || !previous.context().scope().equals(session.original.scope())
                    || !source.prepared.captureId().equals(previous.context().captureId())
                    || !previous.tables().equals(Set.copyOf(source.selected.tables()))
                    || source.expectedModels() == null || !previous.tables().equals(source.expectedModels().keySet())
                    || session.snapshot && (previous.cursor().snapshotEpoch() == 0
                            || !previous.cursor().snapshotCompletedTables().containsAll(previous.tables()))
                    || source.artifact != null && source.previousArtifact != null
                            && !source.artifact.sha256().equals(source.previousArtifact.sha256())) throw refused();
            if (previous.epoch() >= Long.MAX_VALUE - 1 || previous.revision() >= Long.MAX_VALUE - 1) throw refused();
            var owner = source.owner;
            source.guard = () -> {
                requireSession(session);
                owner.require();
            };
            source.channels = stores.sources().directChannels(stores.scope(), source.guard);
            if (!previous.equals(source.channels.load(previous.context()))) throw refused();
            var window = new DirectCaptureWindow(previous.epoch() + 1, owner.fence, claim(session.original),
                    null, 0, 0, null, null);
            source.direct = new DirectChannelProgress(previous.context(), previous.tables(), previous.revision() + 1,
                    window, null, previous.cursor(), null);
            openHeldDirectReader(session, source);
        }
        session.readers.awaitReady(change.timeout());
    }

    private void openHeldDirectReader(Session session, Source source) {
        source.start = CaptureStart.resume(new SourcePosition(source.direct.resumeToken()));
        var config = source.selected.config().at(new PipelineNode(session.original.pipelineId(), source.id));
        var notes = captureNotes(session, source, config, source.guard);
        var comparison = notes.preparedModelComparison(config, stores.notes(), connectors, source.guard);
        source.sampled = comparison == SourceModelComparison.SAMPLED_DOCUMENT;
        source.retainedPort = directPort(session, source, observedPort(source.identity, notes, config,
                source.prepared.captureId()+":direct:"+session.original.pipelineId()+":"+session.original.scope().stateGeneration(),
                source.guard, () -> requireSessionLocal(session), null, actual -> {
                    if (!actual.keySet().equals(source.direct.tables())) throw modelUnproven(source);
                    requireSnapshotModels(source, actual, comparison);
                }, session.openingFailure::set));
        session.readers.open(config, source.retainedPort);
    }

    private void publishRetainedReaders(Session session, RetainedStart retained, Map<String, SrsCaptureCheckpoint> checked) {
        var owners = new LinkedHashMap<String, WorkloadClaimFence>();
        for (var source : session.sources.values()) {
            source.guard.run();
            owners.put(source.id, source.owner.fence);
        }
        if (retained.stopped().shared().isEmpty()) {
            var channels = stores.sources().directChannels(stores.scope(), () -> requireSession(session));
            channels.beginRetainedCaptures(retained.stopped().direct(), owners, claim(session.original), retained.change());
        } else {
            var consumers = stores.sources().srs(stores.scope(), () -> requireSession(session)).consumers();
            consumers.attachRetained(session.original.scope(), claim(session.original), retained.stopped().shared(),
                    checked, retained.stopped().direct(), owners, retained.change());
        }
    }

    private Map<String, DirectChannelProgress> coldDirectStarts(Session session, Set<String> switched) {
        var starts = new LinkedHashMap<String, DirectChannelProgress>();
        for (var source : session.sources.values()) {
            if (source.shared || switched.contains(source.id) || source.artifact == null
                    || !io.tapstate.adapters.pdk.PdkCapturePort.supportsPositionedResume(
                            source.artifact.connectorId(), source.artifact.sha256())
                    || directRetries.containsKey(new DirectRetryKey(session.original.scope(), source.id))) continue;
            var previousArtifact = session.selection.previous(source.id, PipelineNode.Purpose.CAPTURE);
            if (previousArtifact != null && !source.artifact.sha256().equals(previousArtifact.sha256())) continue;
            var previous = loadDirectChannel(session, source);
            if (previous.cursor().sinkAcked() == null || previous.resumeOverride() != null
                    || previous.pendingStartAt() != null
                    || session.snapshot && !previous.cursor().snapshotCompletedTables().containsAll(previous.tables())
                    || previous.current().pipelineFence().equals(claim(session.original))
                            && previous.current().captureFence().equals(source.owner.fence)) continue;
            starts.put(source.id, previous);
        }
        return starts;
    }

    private DirectChannelProgress directOpening(Session session, Source source, DirectChannelProgress previous) {
        if (previous.epoch() >= Long.MAX_VALUE - 1 || previous.revision() >= Long.MAX_VALUE - 1) throw refused();
        var window = new DirectCaptureWindow(previous.epoch() + 1, source.owner.fence, claim(session.original),
                null, 0, 0, null, null);
        var retained = previous.current().pendingCount() > 0 ? previous.current() : previous.retained();
        return new DirectChannelProgress(previous.context(), previous.tables(), previous.revision() + 1,
                window, retained, previous.cursor(), null);
    }

    private DirectChannelProgress loadDirectChannel(Session session, Source source) {
        Runnable guard = () -> {
            requireSession(session);
            source.owner.require();
        };
        var preparation = session.inputs.directChannels().stream()
                .filter(value -> value.context().sourceId().equals(source.id))
                .findFirst()
                .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        if (!preparation.context().captureId().equals(source.owner.prepared.captureId())) throw refused();
        source.channels = stores.sources().directChannels(stores.scope(), guard);
        return source.channels.load(preparation.context());
    }

    private DirectChannelProgress allocateDirectCapture(Session session, Source source, DirectChannelProgress before) {
        long allocated = source.channels.beginCapture(before.context(), before.revision(), before.epoch(),
                source.owner.fence, claim(session.original)).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        var opened = source.channels.load(before.context());
        if (opened.epoch() != allocated) throw refused();
        return opened;
    }

    private Map<String, DirectSourceRun> prepareDirectSources(
            Session session, PipelineResource pipeline) {
        var direct = new LinkedHashMap<String, DirectSourceRun>();
        if (session.bounded) return direct;
        for (var source : session.sources.values()) {
            if (source.shared) continue;
            if (source.retainedPort != null) {
                direct.put(source.id, DirectSourceRun.of(session.original, source.direct));
                continue;
            }
            var before = loadDirectChannel(session, source);
            if (before.current() != null && before.current().anchor() != null
                    && before.current().pipelineFence().equals(claim(session.original))
                    && before.current().captureFence().equals(source.owner.fence)) {
                source.direct = before;
                direct.put(source.id, DirectSourceRun.of(session.original, before));
                source.start = CaptureStart.resume(new SourcePosition(before.resumeToken()));
                continue;
            }
            source.direct = allocateDirectCapture(session, source, before);
            var binding = DirectSourceRun.of(session.original, source.direct);
            direct.put(source.id, binding);
            String token = source.direct.resumeToken();
            source.start =
                    token == null
                            ? sourceStart(pipeline, pipeline.sourceReference(source.id))
                            : CaptureStart.resume(new SourcePosition(token));
        }
        return direct;
    }

    private void startSources(Session session, CaptureInputs inputs, WorkloadClaimFence node) {
        var state =
                session.snapshot
                        ? stores.pipelines()
                                .snapshotStates(
                                        session.original.scope(),
                                        claim(session.original),
                                        () -> requireSession(session))
                        : null;
        var snapshots = snapshotBindings(session, state);
        var direct = prepareDirectSources(session, inputs.pipeline());
        var logged = new LinkedHashMap<String, PipelineCaptureBindings.LoggedSource>();
        var verifiedChains = new HashSet<String>();
        for (var source : session.sources.values()) {
            if (source.shared)
                PipelineDiagnostics.measure(session.original.pipelineId(), Phase.CAPTURE_SOURCE_PREPARE, () -> {
                    PipelineDiagnostics.source(source.id);
                    return prepareLoggedSource(session, source, inputs, node,
                            session.snapshot && verifiedChains.add(source.prepared.chainId()));
                })
                        .ifPresent(binding -> logged.put(source.id, binding));
        }
        // The preparation mode belongs to the state generation; its READY receipt suppresses
        // repeated target clearing.
        session.bindings =
                new PipelineCaptureBindings(
                        session.original,
                        logged,
                        direct,
                        snapshots.sources(),
                        session.snapshot && !session.sources.isEmpty());
        for (var source : session.sources.values()) {
            if (source.retainedPort != null && source.run != null) continue;
            source.snapshotEpoch = snapshots.epoch();
            source.readTables = Set.copyOf(source.selected.tables());
        }
        for (var source : session.sources.values()) {
            if (source.retainedPort != null && source.run != null) continue;
            startSource(session, source, state, snapshots.epoch(), logged, direct);
        }
        var sampled =
                session.sources.values().stream()
                        .filter(source -> source.sampled)
                        .map(source -> source.id)
                        .collect(java.util.stream.Collectors.toUnmodifiableSet());
        session.bindings =
                new PipelineCaptureBindings(
                        session.original,
                        logged,
                        direct,
                        snapshots.sources(),
                        session.snapshot && !session.sources.isEmpty(),
                        sampled.isEmpty() ? null : session.inputs,
                        sampled);
        requireSession(session);
    }

    private Optional<PipelineCaptureBindings.LoggedSource> prepareLoggedSource(
            Session session,
            Source source,
            CaptureInputs inputs,
            WorkloadClaimFence node,
            boolean verifyControlClosure) {
        var pipeline = inputs.pipeline();
        var consumers = source.srs.consumers();
        var context = source.consumer.context();
        boolean admitted = stores.sources().supportsAdmittedCaptureStartup();
        SrsChainState before;
        SrsConsumerProgress retained;
        SrsConsumerStore.AttachedChain startupTail = null;
        if (admitted && source.admittedStartup && source.owner != null && source.owner.physical == null) {
            var preparation = source.startupPreparation;
            source.startupPreparation = null;
            if (preparation == null)
                preparation = consumers.startupPreparation(context, verifyControlClosure)
                        .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            var sampled = preparation.snapshot();
            before = sampled.chain();
            retained = sampled.progress();
            startupTail = new SrsConsumerStore.AttachedChain(preparation.topology(), before);
        } else if (admitted) {
            var sampled = consumers.startupSnapshot(context, Map.of(), verifyControlClosure)
                    .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            before = sampled.chain();
            retained = sampled.progress();
        } else {
            before = source.srs.chains().load(source.prepared.chainId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            retained = consumers.progress(context).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        }
        requireStartWindow(session, source, pipeline, before, retained);
        source.unopened = null;
        ensureSharedTail(session, source, before, retained, node, inputs.artifacts(), inputs.authored(), startupTail);
        if (source.handoff != null) finishArtifactHandoff(session, source,
                source.srs.chains().load(source.prepared.chainId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused));
        if (source.freshFull != null) {
            if (source.srs.chains().load(source.prepared.chainId()).isEmpty()) throw refused();
            waiting.remove(context.key());
            return Optional.empty();
        }

        var rings = new TreeMap<String, String>();
        source.selected.tables().forEach(table -> rings.put(table, source.selected.ringName(table)));
        SrsChainState chain;
        SrsConsumerProgress progress;
        if (admitted) {
            // Tail startup can change the epoch or publish new heads. Sample again after it returns.
            var sampled = awaitRemotePublication(session, source, rings, inputs.requireRecovery());
            chain = sampled.chain();
            requirePublishedTables(session, source, chain, sampled.published(), sampled.progress(), sampled.bodies());
            var start = session.snapshot ? StartFrom.latest() : readStart(pipeline, pipeline.sourceReference(source.id));
            var bounds = chain.pendingFreshFull() == null && !(start instanceof StartFrom.At)
                    ? Optional.of(sampled.bounds()) : Optional.<Map<String, SrsLogBounds>>empty();
            progress = stores.sources().withCaptureStartup(stores.scope(),
                    () -> prepareInitialArrivals(session, source, chain, start, sampled.progress(), bounds, true));
        } else {
            chain = source.srs.chains().load(source.prepared.chainId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            if (chain.epoch() == 0 || !chain.servingTables().containsAll(rings.keySet())) throw awaiting(session, source);
            var published = source.srs.models().publishedForNewSnapshot(source.prepared.chainId(), rings);
            var current = consumers.progress(context).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            requirePublishedTables(session, source, chain, SrsPublishedModels.keys(published), current, published.orElse(Map.of()));
            var start = session.snapshot ? StartFrom.latest() : readStart(pipeline, pipeline.sourceReference(source.id));
            progress = prepareInitialArrivals(session, source, chain, start, current, Optional.empty(), false);
        }
        if (source.freshFull == null && session.snapshot
                && !progress.cursor().snapshotCompletedTables().containsAll(source.selected.tables()))
            source.retainedSnapshot = progress;
        waiting.remove(source.consumer.context().key());
        long originalEpoch =
                progress.snapshot() != null
                        ? progress.snapshot().snapshotEpoch()
                        : chain.pendingFreshFull() != null
                                ? chain.pendingFreshFull().snapshotEpoch()
                                : chain.epoch();
        return Optional.of(
                new PipelineCaptureBindings.LoggedSource(
                        source.consumer,
                        originalEpoch,
                        progress.ringDoneThrough(),
                        source.canonicalChain,
                        source.prepared.captureId()));
    }

    private void finishArtifactHandoff(Session session, Source source, SrsChainState prepared) {
        var context = source.consumer.context();
        var observed = source.srs.consumers().progress(context).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        if (observed.cursor().sinkAcked() != null) return;
        // A decoded starting token alone does not prove the connector could open and read its stream.
        var deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        SrsChainState ready = prepared;
        while (ready.checkpoint() == null
                || ready.checkpoint().position().order().seq() == io.tapstate.core.event.SourceOrder.SNAPSHOT_SEQ) {
            requireSession(session);
            var physical = source.owner.physical;
            if (physical == null || physical.tail == null)
                throw new RingNotOpenYet(new CaptureId(source.prepared.captureId()));
            requireOpenedLog(physical, session.openingFailure::set);
            if (System.nanoTime() - deadline >= 0)
                throw new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", prepared.miningChainId()), null);
            pauseForArtifactProof();
            ready = source.srs.chains().load(prepared.miningChainId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        }
        var rings = new LinkedHashMap<String, String>();
        source.selected.tables().forEach(table -> rings.put(table, source.selected.ringName(table)));
        var keys = SrsPublishedModels.select(source.srs.models(), ready.miningChainId(), rings)
                .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        var pin = new SrsSnapshotPin(ready.epoch(), source.handoff.cursor().sinkAcked().token(), keys);
        if (!source.srs.consumers().completeConnectorHandoff(source.handoff, context,
                observed.membershipRevision(), observed.revision(), pin, claim(session.original))) throw refused();
    }

    private static void pauseForArtifactProof() {
        try {
            Thread.sleep(100);
        } catch (InterruptedException stop) {
            Thread.currentThread().interrupt();
            throw refused();
        }
    }

    private SrsConsumerProgress prepareInitialArrivals(Session session, Source source, SrsChainState chain,
            StartFrom start, SrsConsumerProgress progress, Optional<Map<String, SrsLogBounds>> bounds, boolean admitted) {
        var consumers = source.srs.consumers();
        var context = source.consumer.context();
        requireSession(session);
        var arrivals = initialArrivals(session, source, chain, progress, start, bounds);
        if (arrivals.isEmpty()) return progress;
        long memberRevision = source.consumer.membershipRevision();
        var original = claim(session.original);
        if (admitted) {
            return consumers.startReadingAfterAndGet(context, memberRevision, progress.revision(), arrivals, original)
                    .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        }
        if (!consumers.startReadingAfter(context, memberRevision, progress.revision(), arrivals, original)) throw refused();
        return consumers.progress(context).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
    }

    private static SrsPublishedModels.Heads sampleHeads(SrsConsumerStore consumers, SrsConsumerContext context,
            Map<String, String> rings) {
        if (rings.size() > 8 && consumers instanceof SrsPublishedModels.StartupReader reader)
            return reader.startupHeads(context, rings).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        var sample = consumers.startupSnapshot(context, rings).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        return new SrsPublishedModels.Heads(sample.chain(), sample.progress(),
                SrsPublishedModels.keys(sample.published()), sample.bounds(), sample.published().orElse(Map.of()));
    }

    // A remote owner publishes the new serving epoch before its model heads. Only re-read the
    // attached consumer snapshot, without reattaching, advancing offsets or requesting another start.
    private SrsPublishedModels.Heads awaitRemotePublication(Session session, Source source,
            Map<String, String> rings, Runnable requireCurrent) {
        var consumers = source.srs.consumers();
        var context = source.consumer.context();
        var sample = sampleHeads(consumers, context, rings);
        if (requireCurrent == null || source.foreign == null || !source.retainedCapture
                || !publishingModels(sample, rings.keySet())) return sample;
        var epoch = sample.chain().epoch();
        long deadline = System.nanoTime() + execution.ownership().ttl().toNanos();
        var reserved = retainedReaders(session);
        for (var reader : reserved) reader.openingWaiters++;
        try {
            while (publishingModels(sample, rings.keySet())) {
                long remaining = deadline - System.nanoTime();
                if (remaining > 0)
                    TimeUnit.NANOSECONDS.timedWait(this, Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
                requireCurrent.run();
                requireOpening(session);
                if (System.nanoTime() - deadline >= 0) throw awaiting(session, source);
                sample = sampleHeads(consumers, context, rings);
                var refreshed = stores.preparations().load(source.prepared);
                if (sample.chain().epoch() != epoch || sample.chain().checkpoint() == null
                        || sample.progress().membershipRevision() != source.consumer.membershipRevision()
                        || !source.prepared.equals(refreshed.preparation())
                        || refreshed.chain().filter(chain -> chain.epoch() == epoch).isEmpty()
                        || !source.foreign.equals(refreshed.claim())
                        || !source.foreign.equals(execution.authorization().requireCapture(stores.scope(), source.foreign)))
                    throw refused();
            }
            requireCurrent.run();
            requireOpening(session);
            return sample;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw refused();
        } finally {
            for (var reader : reserved) reader.openingWaiters--;
        }
    }

    private static boolean publishingModels(SrsPublishedModels.Heads sample, Set<String> tables) {
        var chain = sample.chain();
        return chain.checkpoint() != null && chain.checkpoint().position().order().epoch() < chain.epoch()
                && chain.pendingFreshFull() == null && chain.servingTables().containsAll(tables)
                && sample.published().filter(models -> models.keySet().containsAll(tables)
                        && models.values().stream().anyMatch(model -> model.captureEpoch() < chain.epoch())).isPresent();
    }

    private void requirePublishedTables(Session session, Source source, SrsChainState chain,
            Optional<Map<String, SrsModelKey>> published, SrsConsumerProgress progress, Map<String, SrsModel> bodies) {
        if (chain.epoch() == 0 || !chain.servingTables().containsAll(source.selected.tables())) throw awaiting(session, source);
        if (published.isEmpty()
                || published.orElseThrow().values().stream()
                        .anyMatch(model -> model.captureEpoch() != chain.epoch()))
            throw awaiting(session, source);
        if (source.owner == null && session.snapshot && source.expectedModels() != null && needsInitialBaseline(progress))
            requireRemoteModels(session, source, chain, published.orElseThrow(), bodies);
    }

    private static boolean needsInitialBaseline(SrsConsumerProgress progress) {
        // A resumed reader must keep its own snapshot pin and recovery offsets across rediscovery.
        return progress.snapshot() == null && progress.ringDoneThrough().isEmpty();
    }

    private void requireRemoteModels(Session session, Source source, SrsChainState chain, Map<String, SrsModelKey> published,
            Map<String, SrsModel> bodies) {
        // Only the capture owner can replace a log. Keep the cursor empty for a later owner-side retry.
        var config = captureConfig(session, source);
        Runnable guard = () -> requireSession(session);
        var notes = captureNotes(session, source, config, guard);
        var comparison = notes.preparedModelComparison(config, stores.notes(), connectors, guard);
        for (var table : source.selected.tables()) {
            // A pending full pins the original cut even if the current head has advanced.
            var model = chain.pendingFreshFull() == null ? bodies.get(table) : pendingModel(source, chain, table);
            if (model == null && chain.pendingFreshFull() == null && published.containsKey(table))
                model = source.srs.models().require(published.get(table));
            if (model == null) throw awaiting(session, source);
            var expected = source.expectedModels().get(table);
            if (expected == null || !comparison.acceptsObservation(model.table(), expected)) throw modelUnproven(source);
        }
        source.tailOpening = notes;
    }

    private void requireStartWindow(
            Session session,
            Source source,
            PipelineResource pipeline,
            SrsChainState before,
            SrsConsumerProgress retained) {
        if (!session.snapshot
                && readStart(pipeline, pipeline.sourceReference(source.id)) instanceof StartFrom.At at
                && at.instant().isBefore(execution.clock().instant())
                && !retained.ringDoneThrough().keySet().containsAll(source.selected.tables())
                && (before.epoch() == 0
                        || !before.servingTables().containsAll(source.selected.tables()))) {
            var failure = outsideWindow(at, before.retention());
            if (source.unopened != null && before.epoch() == 0 && source.owner != null)
                cancelUnopened(session, source);
            throw failure;
        }
    }

    private void cancelUnopened(Session session, Source source) {
        var owner = source.owner;
        requireOpening(session);
        owner.require();
        if (owner.physical != null || owner.configured != null || owner.opener != null
                || owner.operationAttempt != null || !owner.sessions.equals(Set.of(session.original))
                || owners.get(owner.prepared.captureId()) != owner) throw refused();
        // Stop renewal and end this tenure before comparing the exact released CACHE claim.
        owner.release();
        owner.ended.set(true);
        owners.remove(owner.prepared.captureId(), owner);
        MongoCaptureCancellation.cancel(stores.configuration(), stores.preparations(), source.unopened, owner.fence,
                source.identity == null ? null : source.identity.identity());
    }

    private TapstateException outsideWindow(StartFrom.At at, String retention) {
        return new TapstateException(CaptureError.START_FROM_OUTSIDE_WINDOW,
                Map.of("requested", at.instant().toString(), "earliest", execution.clock().instant().toString(),
                        "retention", retention == null ? "unset" : retention), null);
    }

    private void ensureSharedTail(
            Session session,
            Source source,
            SrsChainState before,
            SrsConsumerProgress retained,
            WorkloadClaimFence node,
            ArtifactStore artifacts,
            PipelineResource authored, SrsConsumerStore.AttachedChain startupTail) {
        Owner originalOwner = source.owner;
        if (originalOwner == null) return;
        bindOpener(originalOwner, session, source);
        Supplier<Optional<CompletedPipelineFull>> completed = () -> stores.completedFull().find(
                session.original.scope(), session.inputs, PipelineInputClosure.dependencyHashes(artifacts, authored, session.inputs));
        if (prepareLiveReplacement(session, source, before, retained, node, originalOwner.physical, completed)) return;
        try {
            if (stores.sources().supportsAdmittedCaptureStartup()) {
                var opened = stores.sources().withCaptureStartup(stores.scope(), () -> ensureTail(source.owner, true, startupTail, session.openingFailure::set));
                if (opened != null && session.snapshot && session.original.equals(opened.original()))
                    source.tailOpening = opened;
            } else ensureTail(source.owner, false, session.openingFailure::set);
        } catch (SrsBaselineModelMismatch mismatch) {
            var failedTail = originalOwner.physical;
            if (failedTail != null) {
                cleanup(mismatch, () -> awaitOwnerOperation(originalOwner, () -> closePhysical(originalOwner, failedTail)));
            }
            if (!session.snapshot
                    || hostClosing
                    || sessions.get(session.original) != session
                    || source.owner != originalOwner
                    || owners.get(originalOwner.prepared.captureId()) != originalOwner
                    || retained.snapshot() != null
                    || before.pendingFreshFull() != null
                    || !source.prepared.chainId().equals(mismatch.chainId())
                    || source.owner.physical != null
                    || mismatch.getSuppressed().length != 0) throw mismatch;
            requireSession(session);
            originalOwner.require();
            var full = completed.get().orElseThrow(() -> mismatch);
            source.freshFull =
                    source.srs
                            .consumers()
                            .inspectFreshFull(
                                    full,
                                    source.consumer,
                                    retained.revision(),
                                    node,
                                    source.owner.fence);
        }
    }

    private boolean prepareLiveReplacement(Session session, Source source, SrsChainState before,
            SrsConsumerProgress retained, WorkloadClaimFence node, Physical live,
            Supplier<Optional<CompletedPipelineFull>> completed) {
        if (live == null || !live.live.get() || live.tail == null || !session.snapshot
                || source.expectedModels() == null || !before.servingTables().containsAll(source.selected.tables())) return false;
        // Recovery can finish the writer before it detaches the physical tail.
        requireAvailableTail(session, source, live);
        if (!needsInitialBaseline(retained) || !live.tail.differsFrom(source.expectedModels())) return false;

        // A different document sample alone must not displace a peer or block an ordinary attachment.
        boolean exclusive = exclusiveLocalOwner(session, source, live) && before.consumerCount() == 1
                && before.resumeOverride() == null && before.servingTables().equals(source.expectedModels().keySet());
        var full = exclusive ? replacementRead(session, source, live, completed)
                .filter(ignored -> replicasPermitReplacement(session, source, live))
                : Optional.<CompletedPipelineFull>empty();
        if (full.isEmpty() && live.tail.usesSampledModels()) return false;
        var proof = full.orElseThrow(() -> modelUnproven(source));
        source.freshFull = replacementRead(session, source, live, () -> source.srs.consumers().inspectLiveFreshFull(
                proof, source.consumer, retained.revision(), node, live.owner.fence, before));
        source.replacing = live;
        return true;
    }

    private Owner requireAvailableTail(Session session, Source source, Physical live) {
        requireSession(session);
        return requireRunningTail(source, live);
    }

    private Owner requireRunningTail(Source source, Physical live) {
        var owner = source.owner;
        if (owner != live.owner || owner.stopping || owner.ended.get() || owner.physical != live
                || !live.live.get() || owner.retry.waiting() || owner.drainingReports() || live.logJobUnavailable())
            throw new RingNotOpenYet(new CaptureId(source.prepared.captureId()));
        return owner;
    }

    // Only the affected owner is reserved while a store or authority read waits. Recheck even
    // an empty result before falling back to the live writer, which may have exited during the read.
    private <T> T replacementRead(Session session, Source source, Physical live, Supplier<T> read) {
        var owner = requireRunningTail(source, live);
        var demand = owner.demandRevision;
        var result = new AtomicReference<T>();
        awaitOwnerOperation(owner, () -> result.set(read.get()));
        requireSessionLocal(session);
        requireRunningTail(source, live);
        execution.authorization().requireCaptureLocal(stores.scope(), owner.fence);
        if (hostClosing || sessions.get(session.original) != session || owners.get(owner.prepared.captureId()) != owner
                || owner.demandRevision != demand) throw new RingNotOpenYet(new CaptureId(owner.prepared.captureId()));
        return result.get();
    }

    private boolean exclusiveLocalOwner(Session session, Source source, Physical live) {
        var owner = live.owner;
        replacementRead(session, source, live, () -> {
            requireSession(session);
            var fence = execution.authorization().requireCapture(stores.scope(), owner.fence);
            if (!owner.fence.equals(fence)) throw refused();
            return fence;
        });
        return stillExclusive(session, source, live);
    }

    private boolean stillExclusive(Session session, Source source, Physical live) {
        var owner = requireRunningTail(source, live);
        if (hostClosing || owner.handoff != null || source.handoff != null || live.failureFact().isPresent())
            throw modelUnproven(source);
        return owner.sessions.equals(Set.of(session.original))
                && owner.sourceDemand.keySet().stream().allMatch(source.sourceId::equals);
    }

    private boolean replicasPermitReplacement(Session session, Source source, Physical live) {
        if (replicas == null) return true;
        var capture = live.owner.prepared.captureId();
        boolean retained = replacementRead(session, source, live, () -> replicas.retainsLog(source.sourceId, capture));
        if (!exclusiveLocalOwner(session, source, live) || retained) return false;
        // A replica enabled during CACHE or claim reads may not have a control yet.
        // After the final CONFIG read, check both local proofs without waiting for another refresh.
        boolean enabled = replacementRead(session, source, live, () -> !replicas.enabledTables(source.sourceId, capture).isEmpty());
        return stillExclusive(session, source, live) && !enabled;
    }

    private void settleReplacement(Source source, boolean cancelled) {
        var live = source.replacing;
        if (live == null) return;
        source.replacing = null;
        // Keep the owner reserved until even an interrupted caller's publication has settled.
        awaitOwnerOperation(source.owner, () -> {
            if (cancelled && !live.tail.cancelReplacement(source.freshFull)) return;
            // A superseded stream cannot spend the new epoch's retry budget.
            try {
                closePhysical(live.owner, live);
            } finally {
                live.owner.retry.recovered();
            }
        });
    }

    private Map<String, Long> initialArrivals(
            Session session,
            Source source,
            SrsChainState chain,
            SrsConsumerProgress progress,
            StartFrom start,
            Optional<Map<String, SrsLogBounds>> bounds) {
        var arrivals = new LinkedHashMap<String, Long>();
        for (String table : source.selected.tables()) {
            if (progress.ringDoneThrough().containsKey(table)) continue;
            if (bounds.isEmpty()) {
                arrivals.put(table, initialReadAfter(session, source, chain, table, start));
            } else {
                var boundary = bounds.orElseThrow().get(source.selected.ringName(table));
                arrivals.put(table, start instanceof StartFrom.Latest ? boundary.largestSequence() : boundary.trimmedThrough());
            }
        }
        return arrivals;
    }

    private static SrsModel pendingModel(Source source, SrsChainState chain, String table) {
        var key = chain.pendingFreshFull().models().get(table);
        if (key == null) throw refused();
        var fixed = source.srs.models().require(key);
        if (!fixed.key().equals(key) || !fixed.ringName().equals(source.selected.ringName(table))) throw refused();
        return fixed;
    }

    private long initialReadAfter(
            Session session, Source source, SrsChainState chain, String table, StartFrom start) {
        if (chain.pendingFreshFull() != null) return pendingModel(source, chain, table).ddlSequence() - 1;
        return runtime.initialReadAfter(
                stores.scope(),
                source.prepared.chainId(),
                table,
                start,
                chain.retention(),
                () -> requireSession(session));
    }

    private void startSource(
            Session session, Source source, SnapshotStateStore state, long epoch,
            Map<String, PipelineCaptureBindings.LoggedSource> logged, Map<String, DirectSourceRun> direct) {
        PipelineDiagnostics.measure(session.original.pipelineId(), Phase.CAPTURE_SOURCE_START, () -> {
            PipelineDiagnostics.source(source.id);
            try {
                startSourceOwned(session, source, state, epoch, logged, direct);
            } catch (RuntimeException | Error failure) {
                if (source.replacementStarted) cleanup(failure, () -> settleReplacement(source, true));
                if (failure instanceof TapstateException coded) throw sourceStartupFailure(session, source, coded);
                throw failure;
            }
            return null;
        });
    }

    private TapstateException sourceStartupFailure(Session session, Source source, TapstateException failure) {
        var switched = session.changedRoutes.contains(source.id);
        var wrapped = directWindowFailure(session, source, failure, switched);
        if (wrapped == null && failure.code() instanceof io.tapstate.adapters.pdk.ConnectorError && switched) {
            var code = source.shared ? IoError.DIRECT_TO_SRS_UNPROVEN : IoError.SRS_TO_DIRECT_UNPROVEN;
            wrapped = new TapstateException(code, Map.of("pipeline", session.original.pipelineId(),
                    "source", source.id, "reason", failure.code().code()), failure);
        }
        if (wrapped == null) return failure;
        var fact = session.openingFailure.get();
        if (fact != null && fact.cause() == failure)
            session.openingFailure.set(new FailureFact(wrapped, fact.diagnostic()));
        return wrapped;
    }

    private RuntimeException verifiedReaderFailure(Session session, Source source, FailureFact fact, boolean switching) {
        var cause = fact.cause();
        var expired = directWindowFailure(session, source, cause, switching);
        RuntimeException failure;
        if (expired != null) failure = expired;
        else if (switching && cause instanceof TapstateException coded && coded.code() == CaptureError.RETAINED_READER_TIMEOUT) {
            failure = new TapstateException(IoError.SRS_TO_DIRECT_UNPROVEN, Map.of(
                    "pipeline", session.original.pipelineId(), "source", source.id,
                    "reason", "the private reader did not deliver a source position"), cause);
        } else failure = cause instanceof RuntimeException runtime ? runtime : new IllegalStateException(cause);
        session.openingFailure.set(new FailureFact(failure, fact.diagnostic()));
        return failure;
    }

    private static TapstateException directWindowFailure(Session session, Source source, Throwable failure, boolean switching) {
        if (source.shared || !"mongodb".equals(source.selected.config().connectorId())) return null;
        Throwable cause = failure;
        for (int depth = 0; cause != null && depth < 32; depth++, cause = cause.getCause()) {
            if (MongoSourceDiagnostics.changeStreamHistoryLost(cause)) {
                var code = switching ? IoError.SRS_TO_DIRECT_SOURCE_WINDOW_EXPIRED : IoError.DIRECT_SOURCE_WINDOW_EXPIRED;
                return new TapstateException(code, Map.of("pipeline", session.original.pipelineId(),
                        "source", source.sourceId, "node", source.id), failure);
            }
        }
        return null;
    }

    private void startSourceOwned(
            Session session,
            Source source,
            SnapshotStateStore state,
            long epoch,
            Map<String, PipelineCaptureBindings.LoggedSource> logged,
            Map<String, DirectSourceRun> direct) {
        var originalHandoffs = sourceHandoffs(session, source);
        if (source.retainedPort != null) {
            var output = snapshotOutput(session, source, state, originalHandoffs, source.guard);
            if (session.snapshot) {
                source.snapshotEpoch = source.direct.cursor().snapshotEpoch();
                source.readTables = Set.of();
                source.selected.tables().forEach(output::loaded);
            }
            var config = source.selected.config().at(new PipelineNode(session.original.pipelineId(), source.id));
            source.run = runtime.startDirect(config, source.direct, source.channels, source.start, source.retainedPort,
                    output, buffer.capacity(), source.guard, session.readers);
            return;
        }
        Owner originalOwner = source.owner;
        Runnable guard =
                source.shared
                        ? () -> requireSession(session)
                        : () -> {
                            requireSession(session);
                            originalOwner.require();
                        };
        source.guard = guard;
        if (source.shared
                && !session.snapshot
                && !source.selected.config().connectorId().equals("mongodb")) return;
        var config = captureConfig(session, source);
        var notes = captureNotes(session, source, config, guard);
        var comparison = notes.preparedModelComparison(config, stores.notes(), connectors, guard);
        source.sampled = comparison == SourceModelComparison.SAMPLED_DOCUMENT;
        if (source.shared && !session.snapshot) return;
        CaptureHandoff output = snapshotOutput(session, source, state, originalHandoffs, guard);
        if (source.shared) {
            startSharedSnapshot(session, source, logged, notes, config, output, guard, comparison);
        } else {
            startPrivateSource(session, source, config, notes, output, direct, epoch);
            if (!session.bounded && source.artifact != null && source.previousArtifact != null
                    && !source.artifact.sha256().equals(source.previousArtifact.sha256()))
                requirePrivateHandoff(session, source);
        }
        guard.run();
    }

    private static CaptureConfig captureConfig(Session session, Source source) {
        var config = source.selected.config().at(new PipelineNode(session.original.pipelineId(), source.id));
        return source.shared ? config.sharing(new SharedNotes(source.prepared.canonicalChainId(), List.of())) : config;
    }

    private ConfiguredCaptureRun captureNotes(Session session, Source source, CaptureConfig config, Runnable guard) {
        var notes = source.tailOpening;
        source.tailOpening = null;
        if (notes != null && source.owner == null) return notes;
        if (notes == null || source.owner.opener == null || !config.equals(source.owner.opener.config())) {
            boolean recovery = stores.recoveryPinned().test(session.original.scope());
            notes = source.artifact != null
                    ? ConfiguredCaptureRun.prepareBound(session.original, config, stores.notes(), connectors,
                            guard, source.artifact, source.previousArtifact,
                            source.shared && session.snapshot && stores.sources().supportsAdmittedCaptureStartup() && !recovery)
                    : source.shared && session.snapshot && stores.sources().supportsAdmittedCaptureStartup() && !recovery
                        ? ConfiguredCaptureRun.prepareStartup(session.original, config, stores.notes(), connectors, guard)
                        : ConfiguredCaptureRun.prepare(session.original, config, stores.notes(), connectors, guard, recovery);
        }
        return notes;
    }

    private void requirePrivateHandoff(Session session, Source source) {
        var health = source.run.health();
        var deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!health.receivedSourcePosition()) {
            requireSession(session);
            health.failure().ifPresent(ScopedPipelineCaptureCoordinator::throwFailure);
            if (System.nanoTime() - deadline >= 0)
                throw new TapstateException(IoError.DIRECT_CHANNEL_UNAVAILABLE,
                        Map.of("channel", source.direct.context().channelId()), null);
            pauseForArtifactProof();
        }
        health.failure().ifPresent(ScopedPipelineCaptureCoordinator::throwFailure);
    }

    private static boolean replayableKeyedCopy(PipelineResource pipeline) {
        return (pipeline.transforms() == null || pipeline.transforms().isEmpty())
                && pipeline.view() == null
                && pipeline.serve() instanceof ServeBlock.Inline serve
                && (serve.push() == null || serve.push().isEmpty())
                && serve.sync() != null && !serve.sync().isEmpty()
                && serve.sync().stream().allMatch(sink -> sink.rename() == null
                        && sink.writeMode() != io.tapstate.core.model.WriteMode.APPEND);
    }

    private static CapturePort snapshotReplay(Session session, Source source, CapturePort port) {
        if (session.replaysKeyedCopies && source.expectedModels() != null
                && port instanceof io.tapstate.adapters.pdk.PdkCapturePort pdk) {
            var keyed = source.expectedModels().values().stream()
                    .filter(model -> !model.primaryKey().isEmpty())
                    .map(SourceTable::name).collect(java.util.stream.Collectors.toUnmodifiableSet());
            pdk.withReplayableSnapshotTables(keyed::contains);
        }
        return port;
    }

    private CapturePort directPort(Session session, Source source, CapturePort port) {
        snapshotReplay(session, source, port);
        if (session.bounded || !(port instanceof io.tapstate.adapters.pdk.PdkCapturePort pdk)) return port;
        if (hostShutdownReaders != null) hostShutdownReaders.bind(pdk);
        var key = new DirectRetryKey(session.original.scope(), source.id);
        pdk.withStreamRecovery(failure -> {
            if (session.ended.get()) return;
            var expired = directWindowFailure(session, source, failure.cause(), false);
            if (expired != null) {
                session.failure.compareAndSet(null, new FailureFact(expired, failure.diagnostic()));
            } else directRetries.compute(key, (ignored, existing) -> {
                if (session.ended.get() || existing != null
                        && existing.execution().executionGeneration() > session.original.executionGeneration()) return existing;
                var episode = existing != null && existing.execution().equals(session.original)
                        ? existing : new DirectRetry(session.original, new CaptureReadRetry());
                episode.retry().interrupted(failure);
                return episode;
            });
            if (source.retainedPort != null && session.readers != null)
                session.readers.interruptOpening(source.id, failure);
        }, () -> directRetries.computeIfPresent(key, (ignored, episode) ->
                    episode.execution().equals(session.original) ? null : episode),
                () -> {
                    var episode = directRetries.get(key);
                    return episode != null && episode.execution().equals(session.original) && episode.retry().inProgress();
                });
        return pdk;
    }

    Optional<CaptureReadRetry> directRetry(ExecutionFence original) {
        return directRetries.entrySet().stream()
                .filter(entry -> entry.getValue().execution().equals(original) && entry.getValue().retry().waiting())
                .sorted(Map.Entry.comparingByKey(java.util.Comparator.comparing(DirectRetryKey::source)))
                .map(entry -> entry.getValue().retry()).findFirst();
    }

    boolean hasDirectRetryFor(ExecutionFence original, Throwable failure) {
        return directRetries.values().stream().anyMatch(episode ->
                episode.execution().equals(original) && episode.retry().waitingFor(failure));
    }

    RetryPolicy streamRetryPolicy() {
        return retryPolicies.apply(RetrySettingsStore.STREAM_READ);
    }

    void carryDirectRetries(ExecutionFence previous, ExecutionFence replacement) {
        directRetries.replaceAll((key, value) -> value.execution().equals(previous)
                ? new DirectRetry(replacement, value.retry()) : value);
    }

    void clearDirectRetries(PipelineIntentScope scope) {
        directRetries.keySet().removeIf(key -> key.scope().equals(scope));
    }

    private void startPrivateSource(
            Session session,
            Source source,
            CaptureConfig config,
            ConfiguredCaptureRun notes,
            CaptureHandoff output,
            Map<String, DirectSourceRun> direct,
            long epoch) {
        var guard = source.guard;
        var fixedConfig = config;
        if (!session.bounded && session.snapshot) {
            source.run =
                    runtime.beginDirectSnapshot(
                            config,
                            source.direct,
                            source.channels,
                            preparation -> {
                                source.snapshotEpoch = preparation.request().snapshotEpoch();
                                source.readTables = Set.copyOf(preparation.stillOwed());
                                return directPort(session, source, observedPort(source.identity,notes,fixedConfig,
                                        source.prepared.captureId()+":snapshot:"+session.original.pipelineId()+":"+session.original.scope().stateGeneration(),
                                        guard,()->requireSessionLocal(session),preparation::prepare,null,session.openingFailure::set));
                            },
                            output,
                            buffer.capacity(),
                            guard);
            source.direct = source.channels.load(source.direct.context());
            direct.put(source.id, DirectSourceRun.of(session.original, source.direct));
        } else {
            var port = directPort(session, source, observedPort(source.identity,notes,config,
                    source.prepared.captureId()+":direct:"+session.original.pipelineId()+":"+session.original.scope().stateGeneration(),
                    guard,()->requireSessionLocal(session),null,null,session.openingFailure::set));
            source.run =
                    session.bounded
                            ? runtime.beginSnapshotOnly(config, epoch, port, output, guard)
                            : runtime.startDirect(
                                    config,
                                    source.direct,
                                    source.channels,
                                    source.start,
                                    port,
                                    output,
                                    buffer.capacity(),
                                    guard);
        }
    }

    private Map<String, CaptureHandoff> sourceHandoffs(Session session, Source source) {
        String handoff =
                source.freshFull == null
                        ? session.bindings.bufferKey(source.id)
                        : PipelineCaptureBindings.bufferKey(session.original, source.id);
        var declared = new LinkedHashMap<String, CaptureHandoff>();
        for (String table : source.selected.tables()) {
            String ring = source.selected.ringName(table);
            if (session.snapshot) buffer.declareSnapshot(handoff, ring);
            declared.put(table, buffer.handoff(handoff, ring));
        }
        return Map.copyOf(declared);
    }

    private CaptureHandoff snapshotOutput(
            Session session,
            Source source,
            SnapshotStateStore state,
            Map<String, CaptureHandoff> originalHandoffs,
            Runnable guard) {
        return new CaptureHandoff() {
            @Override
            public void changesReady() {
                originalHandoffs.values().forEach(CaptureHandoff::changesReady);
            }

            @Override
            public void accept(Envelope row) {
                guard.run();
                if (!source.selected.tables().contains(row.src())) throw refused();
                originalHandoffs.get(row.src()).accept(row);
                if (row.op() == Op.READ) source.rows.merge(row.src(), 1L, Long::sum);
            }

            @Override
            public void loaded(String table) {
                guard.run();
                if (!session.snapshot || !source.selected.tables().contains(table)) throw refused();
                if (source.readTables.contains(table))
                    state.recordCount(
                            source.id,
                            table,
                            source.snapshotEpoch,
                            source.rows.getOrDefault(table, 0L));
                guard.run();
                source.completed.add(table);
                originalHandoffs.get(table).loaded(table);
            }
        };
    }

    private void startSharedSnapshot(
            Session session,
            Source source,
            Map<String, PipelineCaptureBindings.LoggedSource> logged,
            ConfiguredCaptureRun notes,
            CaptureConfig fixedConfig,
            CaptureHandoff output,
            Runnable guard,
            SourceModelComparison startupComparison) {
        var binding = logged.get(source.id);
        long firstEpoch =
                source.freshFull == null
                        ? binding.snapshotEpoch()
                        : source.freshFull.originalChain().epoch();
        Function<SrsSnapshotPreparation, CapturePort> prepareSnapshot =
                preparation -> {
                    source.snapshotEpoch = preparation.request().snapshotEpoch();
                    var covered = session.nestChildren.stream().filter(child -> child.source().equals(source.id))
                            .map(OperatorCoordinatePlan.SnapshotChild::table).collect(java.util.stream.Collectors.toSet());
                    // Covered tables still have a snapshot boundary. Record zero connector rows for
                    // this load, but never replace the saved count of a previously completed table.
                    source.readTables = Set.copyOf(preparation.stillOwed());
                    source.snapshotCheckPending = !source.readTables.isEmpty();
                    CapturePort port = snapshotReplay(session, source, observedPort(
                            source.identity,notes,
                            fixedConfig,
                            source.prepared.captureId()+":snapshot:"+session.original.pipelineId()+":"+session.original.scope().stateGeneration(),
                            guard,()->requireSessionLocal(session),
                            (request, seam, actual) -> {
                                var comparison = notes.startupArtifact() == null
                                        ? notes.modelComparison(fixedConfig, stores.notes(), connectors, guard)
                                        : startupComparison;
                                requireSnapshotModels(source, actual, comparison);
                                preparation.prepare(request, seam, actual, comparison);
                                source.snapshotCheckPending = false;
                                if (!session.starting) source.releaseOpeningModels();
                            },
                            null, session.openingFailure::set));
                    if (covered.isEmpty()) return port;
                    if (!(port instanceof io.tapstate.adapters.pdk.PdkCapturePort pdk)
                            || !preparation.tables().containsAll(covered)) throw refused();
                    return pdk.withReplicaCoveredSnapshotTables(covered, () -> awaitNestReads(session));
                };
        var retained = source.retainedSnapshot;
        source.retainedSnapshot = null;
        if (retained != null)
            source.run = runtime.resumeSnapshot(source.consumer, fixedConfig, firstEpoch, prepareSnapshot, output, guard, retained);
        else if (source.freshFull == null)
            source.run =
                    runtime.beginSnapshot(
                            source.consumer,
                            fixedConfig,
                            firstEpoch,
                            prepareSnapshot,
                            output,
                            guard);
        else {
            beginLiveReplacement(session, source);
            source.run =
                    runtime.beginSnapshot(
                            source.consumer,
                            fixedConfig,
                            firstEpoch,
                            prepareSnapshot,
                            output,
                            guard,
                            source.freshFull,
                            session.began,
                            receipt -> {
                                settleReplacement(source, false);
                                guard.run();
                                startPreparedTail(source.owner, receipt.chain(), source.owner.configured, session.openingFailure::set, false);
                                guard.run();
                                logged.put(
                                        source.id,
                                        new PipelineCaptureBindings.LoggedSource(
                                                source.consumer,
                                                receipt.progress().snapshot().snapshotEpoch(),
                                                receipt.progress().ringDoneThrough(),
                                                source.canonicalChain,
                                                source.prepared.captureId()));
                            });
        }
    }

    private void beginLiveReplacement(Session session, Source source) {
        if (source.replacing == null) return;
        // An earlier source may have released the monitor during retirement.
        if (!exclusiveLocalOwner(session, source, source.replacing)
                || !replicasPermitReplacement(session, source, source.replacing)) throw modelUnproven(source);
        source.freshFull = source.replacing.tail.replaceOnPublication(source.freshFull);
        source.replacementStarted = true;
    }

    // Waiting for one reader releases the monitor for every reader already retained by this start.
    private static Set<Owner> retainedReaders(Session session) {
        var reserved = new HashSet<Owner>();
        for (var source : session.sources.values()) {
            if (source.shared && source.owner != null) reserved.add(source.owner);
        }
        return reserved;
    }

    // The successor is already allocated. Join only the saved Source opening for this exact capture.
    // Release the monitor so maintenance can finish and unrelated captures can make progress.
    private synchronized CaptureCacheState awaitSourceOpening(Session session, CaptureCacheState prepared,
            Runnable requireCurrent) {
        var original = prepared.preparation();
        var owner = owners.get(original.captureId());
        if (owner == null || !owner.openingSource || !owner.prepared.equals(original)
                || owner.ended.get() || owner.drainingReports()) return prepared;
        var attempt = owner.operationAttempt;
        long deadline = System.nanoTime() + execution.ownership().ttl().toNanos();
        var reserved = retainedReaders(session);
        reserved.add(owner);
        for (var reader : reserved) reader.openingWaiters++;
        try {
            while (owner.operationAttempt == attempt) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) break;
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            }
            requireCurrent.run();
            requireOpening(session);
            if (owners.get(original.captureId()) != owner || owner.ended.get() || owner.drainingReports()
                    || owner.stopping || owner.physical == null || owner.physical.tail == null
                    || !owner.physical.live.get() || owner.physical.logJobUnavailable()
                    || owner.physical.failureFact().isPresent())
                throw new RingNotOpenYet(new CaptureId(original.captureId()));
            var refreshed = stores.preparations().load(original);
            if (!original.equals(refreshed.preparation()) || !owner.fence.equals(refreshed.claim())) throw refused();
            return refreshed;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw refused();
        } finally {
            for (var reader : reserved) reader.openingWaiters--;
        }
    }

    private Owner owner(Session session,Source source,CaptureCacheState prepared) { return owner(session,source,prepared,false); }
    private Owner owner(Session session,Source source,CaptureCacheState prepared,boolean initial) {
        var id=prepared.preparation().captureId();
        if (positionEdits.contains(id)) throw new RingNotOpenYet(new CaptureId(id));
        var existing=owners.get(id);
        if(existing!=null) {
            if (existing.stopping || existing.drainingReports()
                    || existing.physical != null && existing.physical.logJobUnavailable())
                throw new RingNotOpenYet(new CaptureId(id));
            if(existing.ended.get())throw refused();
            if(!existing.prepared.equals(prepared.preparation()))throw refused(); source.owner=existing; existing.require();
            if (!existing.lease.retain(() -> {
                existing.sessions.add(session.original);
                existing.demandRevision++;
                existing.demand.set(true);
            })) throw refused();
            return existing;
        }
        if (captureOperations.containsKey(id)) throw new RingNotOpenYet(new CaptureId(id));
        var permit=initial?execution.ownership().acquireInitial(new CaptureId(id)):execution.ownership().acquire(new CaptureId(id));
        if(!permit.acquired()) {
            if(!source.shared)throw new RingNotOpenYet(new CaptureId(id));
            source.foreign=stores.preparations().load(prepared.preparation()).claim();return null;
        }
        if(permit.fence()==null)throw refused();
        if (source.shared) {
            try {
                // A retained pipeline session may race Source log re-enablement for the capture claim.
                var chains = stores.sources().srs(stores.scope(), this::active).chains();
                if (chains.retentionPolicy(prepared.preparation().chainId()).filter(SrsRetentionPolicy::trimOnly).isPresent()) {
                    throw new RingNotOpenYet(new CaptureId(id));
                }
            } catch (RuntimeException | Error pending) {
                try { execution.ownership().release(permit.claim()); }
                catch (RuntimeException | Error cleanup) { if (pending != cleanup) pending.addSuppressed(cleanup); }
                throw pending;
            }
        }
        var owner=newOwner(prepared.preparation(), permit); owner.sessions.add(session.original); source.owner=owner;
        owner.identity=source.identity;
        owner.require(); return owner;
    }

    private Owner newOwner(CapturePreparation preparation, CaptureOwnership.Permit permit) {
        var owner = new Owner(preparation, permit.claim());
        owners.put(preparation.captureId(), owner);
        var parent = execution.ownership().parentNode();
        owner.lease = parent == null ? new CaptureClaimLease(execution.ownership(), permit.claim(), execution.renewal())
                : CaptureClaimLease.followingParent(execution.ownership(), permit.claim(), execution.renewal(), parent,
                        execution.node(), () -> execution.authorization().requireCapture(stores.scope(), owner.fence));
        owner.lease.onLost(() -> lost(owner));
        owner.lease.whileNeeded(() -> owner.demand.get() || owner.retireToTrim);
        return owner;
    }
    /** The physical capture keeps one opener identity for its entire ownership tenure. */
    private record CaptureOpener(ExecutionFence original, CaptureConfig config) {}

    private void bindOpener(Owner owner, Session session, Source source) {
        if (owner.opener != null || owner.configured != null) return;
        var config = source.selected.config().at(new PipelineNode(session.original.pipelineId(), source.id))
                .sharing(new SharedNotes(source.prepared.canonicalChainId(), List.of()));
        owner.opener = new CaptureOpener(session.original, config);
        owner.origin = owner.opener.original();
        owner.config = owner.opener.config();
    }

    private record PendingCaptureHandoff(SrsConsumerProgress original, SrsConsumerContext candidate,
            WorkloadClaimFence pipeline) {}

    private final class Owner {
        final CapturePreparation prepared; final WorkloadClaimFence fence; final WorkloadClaim initial;
        final CaptureReadRetry retry = new CaptureReadRetry();
        final Set<ExecutionFence> sessions=ConcurrentHashMap.newKeySet(); final AtomicBoolean ended=new AtomicBoolean();
        final Map<String, SourceLogDemand> sourceDemand = new ConcurrentHashMap<>();
        SourceBindingSnapshot identity;CaptureOpener opener;CaptureClaimLease lease;ExecutionFence origin;CaptureConfig config;ConfiguredCaptureRun configured;boolean positionEditsRestricted;
        // The owner operation alone replaces the physical handle; observers may read it during maintenance.
        @SuppressWarnings("java:S3077")
        volatile Physical physical;
        ConnectorRunBindings.Binding artifact, previousArtifact;
        PendingCaptureHandoff handoff;
        SrsStores controlStores;
        final AtomicBoolean demand = new AtomicBoolean(true);
        // Guarded by the coordinator monitor; an attachment invalidates an outstanding demand read.
        long demandRevision;
        long nextDemandCheck = System.nanoTime() + execution.renewal().toNanos();
        long nextRetentionCheck;
        long retentionBackoffNanos = RETENTION_IDLE_MIN_NANOS;
        long lastRetentionDemandRevision = -1;
        SrsConsumerStore.RetentionSnapshot lastSettledSnapshot;
        volatile Long reportDrainStarted;
        volatile boolean handingOff;
        volatile boolean retireToTrim;
        long failedExpansionDemand = -1;
        Set<String> failedExpansionTables = Set.of();
        // Guarded by the coordinator monitor while physical retirement runs without it.
        boolean stopping;
        boolean openingSource;
        int openingWaiters;
        CompletableFuture<Void> operationAttempt;
        CompletableFuture<Void> retentionRead;
        boolean maintenanceRetirementPending;
        Owner(CapturePreparation prepared,WorkloadClaim initial) { this.prepared=prepared;this.initial=initial;this.fence=WorkloadClaimFence.from(initial); }
        void sourceDemandRemoved() {
            demandRevision++;
            retireToTrim = sourceDemand.isEmpty();
            // Retained consumers also contribute demand. Recheck them outside the coordinator monitor.
            nextDemandCheck = System.nanoTime();
        }
        void finishCheckpointingForRetirement() {
            if (ended.get() || drainingReports() || physical == null || !physical.live.get()) return;
            try {
                physical.finishCheckpointing();
            } catch (TapstateException missing) {
                if (missing.code() != IoError.SRS_MODEL_UNAVAILABLE) throw missing;
                // Control identity has already been proved. An unprovable pending cut must not keep the owner alive.
                LOG.warn("Retiring capture {} at its last durable checkpoint [{}]", prepared.captureId(), missing.code().code());
            }
        }
        void release() {
            if (replicas != null && prepared.mode() == CapturePreparation.Mode.SHARED_SRS) replicas.stopCapture(prepared.captureId());
            if(physical!=null) {physical.close();physical=null;}
            if(lease!=null)lease.closeAfterPhysicalExit();else execution.ownership().release(initial);
        }
        void require() {
            active();
            if (ended.get()) throw refused();
            if (!fence.equals(execution.authorization().requireCapture(stores.scope(), fence))
                    || ended.get()) throw refused();
        }
        boolean drainingReports(){return reportDrainStarted!=null;}
        boolean reportTimeRemaining(){long elapsed=reportClock.getAsLong()-reportDrainStarted;return elapsed>=0&&elapsed<REPORT_DRAIN_NANOS;}
    }
    private static final class Source {
        FirstCaptureCreation unopened;
        CaptureCacheState preparedCache;
        boolean newSharedHistory;
        boolean retainedCapture;
        boolean admittedStartup;
        Runnable guard;boolean sampled;SourceBindingSnapshot identity;
        final String id;
        final String sourceId;
        final SourceCaptureResolution selected;final boolean shared;boolean positionEditsRestricted; final Map<String,Long> rows=new ConcurrentHashMap<>();
        final Set<String> completed=ConcurrentHashMap.newKeySet();
        private final AtomicReference<Map<String, SourceTable>> openingModels = new AtomicReference<>();
        Map<String, SourceTable> expectedModels() {
            return openingModels.get();
        }
        volatile boolean snapshotCheckPending;
        void releaseOpeningModels() {
            if (!snapshotCheckPending && openingModels.get() != null) openingModels.set(Map.of());
        }
        final Map<String,Long> estimates = new LinkedHashMap<>();
        Owner owner;CapturePreparation prepared;WorkloadClaimFence foreign;SrsStores srs;SrsConsumerRun consumer;SrsFreshFullPreparation freshFull; CaptureRun run; DirectChannelStore channels; DirectChannelProgress direct; CaptureStart start; long snapshotEpoch; Set<String> readTables=Set.of();
        Physical replacing;
        boolean replacementStarted;
        ConfiguredCaptureRun tailOpening;
        CapturePort retainedPort;
        SrsConsumerStore.StartupPreparation startupPreparation;
        SrsConsumerProgress retainedSnapshot;
        SrsConsumerMembership legacyMember;

        String canonicalChain;
        ConnectorRunBindings.Binding artifact, previousArtifact;
        SrsConsumerProgress handoff;
        Source(String id,SourceCaptureResolution selected,boolean shared,SourceModel frozen,String sourceId) {
            this.id=id;this.sourceId=sourceId;this.selected=selected;this.shared=shared;
            if (frozen != null) {
                var fixed=new LinkedHashMap<String,SourceTable>();
                for(var table:frozen.tables())if(selected.tables().contains(table.name())) {
                    if(fixed.put(table.name(),new SourceTable(table.name(),table.fields(),table.primaryKey(),table.indexes()))!=null)
                        throw modelUnproven(this);
                    if (table.approximateRowCount() != null) estimates.put(table.name(), table.approximateRowCount());
                }
                openingModels.set(Map.copyOf(fixed));
            }
        }
    }
    private static void requireSnapshotModels(Source source,Map<String,SourceTable> actual,SourceModelComparison comparison) {
        var retained = source.expectedModels();
        if(retained==null) {if(source.freshFull!=null)throw modelUnproven(source);return;}
        for(var entry:actual.entrySet()) {
            var table=entry.getValue();
            var expected=retained.get(entry.getKey());
            if(!entry.getKey().equals(table.name()) || expected==null
                    || !comparison.acceptsObservation(expected,table))throw modelUnproven(source);
        }
    }
    private static TapstateException modelUnproven(Source source) {
        return new TapstateException(IoError.SRS_FULL_PREPARATION_UNPROVEN,Map.of("chain",source.selected.chainId().value()),null);
    }
    private static final class Session {
        final ExecutionFence original; final PipelinePreparationInputs inputs; final Instant began; final ReadMode mode; final boolean bounded,snapshot;
        final Map<String,Source> sources=new LinkedHashMap<>(); final AtomicBoolean ended=new AtomicBoolean(); final AtomicReference<io.tapstate.core.common.FailureFact> failure=new AtomicReference<>();
        PipelineCaptureBindings bindings;
        List<OperatorCoordinatePlan.SnapshotChild> nestChildren = List.of();
        final CountDownLatch nestReady = new CountDownLatch(1);
        final Set<BooleanSupplier> replayCleanup = ConcurrentHashMap.newKeySet();
        RetainedDirectCaptures readers;
        CompletableFuture<Void> handoffFinished;
        volatile boolean starting = true;
        boolean finiteNest;
        boolean waitingForNestReplicas;
        boolean stopping;
        Map<String, ConnectorRunBindings.Binding> retryBindings = Map.of();
        PipelineConnectorExecutions.Selection selection = PipelineConnectorExecutions.Selection.EMPTY;
        boolean replaysKeyedCopies;
        final AtomicReference<io.tapstate.core.common.FailureFact> openingFailure;
        Set<String> changedRoutes = Set.of();
        Session(ExecutionFence original,PipelinePreparationInputs inputs,Instant began,ReadMode mode,AtomicReference<io.tapstate.core.common.FailureFact> openingFailure) { this.openingFailure=openingFailure; this.original=original;this.inputs=inputs;this.began=began;this.mode=mode;this.bounded=mode==ReadMode.SNAPSHOT_ONLY;this.snapshot=mode!=ReadMode.CDC_ONLY; }
        void finishStarting() {
            starting = false;
            sources.values().forEach(Source::releaseOpeningModels);
        }

        Map<String, Map<String, String>> labels = Map.of();

        String label(String source,String table) {
            return labels.get(source).get(table);
        }
    }
    record ObservationSelection(ExecutionFence execution, Map<SrsConsumerRun, io.tapstate.adapters.mongostore.MongoCacheDomain.ObservationSource> sources,
            Map<String, CapturePreparation> preparations) {}

    synchronized Optional<ObservationSelection> observationSelection(ExecutionFence original) {
        var held = sessions.get(original);
        if (held == null || held.starting || !held.snapshot || held.bounded || held.sources.isEmpty() || held.bindings == null
                || held.sources.values().stream().anyMatch(source -> !source.shared || source.prepared == null
                        || source.consumer == null || source.snapshotEpoch < 1)) return Optional.empty();
        if (!observationSessionCurrent(held)) return Optional.empty();
        var tables = new LinkedHashMap<SrsConsumerRun, io.tapstate.adapters.mongostore.MongoCacheDomain.ObservationSource>();
        var preparations = new LinkedHashMap<String, CapturePreparation>();
        for (var source : held.sources.values()) {
            tables.put(source.consumer, new io.tapstate.adapters.mongostore.MongoCacheDomain.ObservationSource(
                    source.sourceId, source.snapshotEpoch, Set.copyOf(source.selected.tables())));
            preparations.put(source.id, source.prepared);
        }
        return Optional.of(new ObservationSelection(original, Map.copyOf(tables), Map.copyOf(preparations)));
    }

    synchronized Optional<io.tapstate.runtime.scheduler.ObservationPublisher.CaptureSample> observationSample(
            ObservationSelection original, io.tapstate.adapters.mongostore.MongoCacheDomain.ObservationFacts facts,
            ExecutionPlan plan, Instant at) {
        var held = sessions.get(original.execution());
        if (held == null || plan == null || !original.equals(observationSelection(held.original).orElse(null))
                || !held.original.pipelineId().equals(plan.pipelineId())
                || !Objects.equals(plan.claimGeneration(), held.original.claimGeneration())
                || !Objects.equals(plan.executionGeneration(), held.original.executionGeneration())
                || !Objects.equals(plan.topologyRevision(), held.original.topologyRevision())) return Optional.empty();
        var loaded = new LinkedHashMap<String, TableSnapshot>();
        var readThisRun = new LinkedHashMap<String, TableSnapshot>();
        var stages = new LinkedHashMap<String, InitialLoad.Table>();
        var positions = new LinkedHashMap<String, String>();
        for (var source : held.sources.values()) {
            var cursor = facts.cursors().get(source.id);
            if (cursor == null || !cursor.snapshotCompletedTables().containsAll(source.selected.tables())
                    || !source.completed.containsAll(source.selected.tables())) return Optional.empty();
            for (String table : source.selected.tables()) {
                String label = held.label(source.id, table);
                var saved = facts.counts().getOrDefault(source.id, Map.of()).get(table);
                if (saved != null) loaded.put(label, new TableSnapshot(saved, saved, 100, true));
                long currentRows = source.rows.getOrDefault(table, 0L);
                readThisRun.put(label, new TableSnapshot(currentRows, currentRows, 100, true));
                Long rows = source.rows.get(table);
                if (rows == null && source.readTables.contains(table)) rows = 0L;
                stages.put(label, new InitialLoad.Table(InitialLoad.Stage.LANDED, rows, source.estimates.get(table)));
                var ack = cursor.sinkAckedByTable().get(table);
                if (ack != null && ack.token() != null) positions.put(label, ack.token());
            }
        }
        if (!observationSessionCurrent(held)) return Optional.empty();
        return Optional.of(new io.tapstate.runtime.scheduler.ObservationPublisher.CaptureSample(
                new SnapshotReading(loaded, held.began), new SnapshotReading(readThisRun, held.began), positions,
                new InitialLoad(InitialLoad.executionKey(plan), at, held.mode.name().toLowerCase(Locale.ROOT), stages)));
    }

    private boolean observationSessionCurrent(Session session) {
        active();
        if (session.ended.get()) throw refused();
        try {
            execution.authorization().requireLocal(session.original);
            return true;
        } catch (TapstateException unavailable) {
            if (unavailable.code() != EngineError.EXECUTION_NOT_AUTHORIZED) throw unavailable;
            return false;
        }
    }

    private io.tapstate.runtime.scheduler.CaptureMeasurements captureMeasurements(Session session, ExecutionPlan plan, Instant at,
            boolean snapshotCounts, boolean includePositions) {
        requireSession(session);
        var original = session.original;
        boolean matchesPlan = plan != null && original.pipelineId().equals(plan.pipelineId())
                && Objects.equals(plan.claimGeneration(), original.claimGeneration())
                && Objects.equals(plan.executionGeneration(), original.executionGeneration())
                && Objects.equals(plan.topologyRevision(), original.topologyRevision());
        var state = session.snapshot && snapshotCounts ? stores.pipelines().snapshotStates(original.scope(), claim(original),
                () -> requireSession(session)) : null;
        boolean boundedLanded = session.snapshot && session.bounded && stores.boundedLoads().complete(original);
        var loaded = new LinkedHashMap<String, TableSnapshot>();
        var readThisRun = new LinkedHashMap<String, TableSnapshot>();
        var load = new LinkedHashMap<String, InitialLoad.Table>();
        var positions = new LinkedHashMap<String, String>();
        for (var source : session.sources.values()) {
            // The transaction validates this exact consumer, membership and epoch once. Every projection
            // uses the resulting immutable offset; no proof is retained for a subsequent publication.
            var cursor = session.bounded || !session.snapshot && !includePositions ? null : streamingCursor(session, source);
            if (includePositions && cursor != null) {
                var confirmedPositions = new LinkedHashMap<String, String>();
                StoreBackedSinkPositions.addConfirmedPositions(confirmedPositions, source.selected.tables(), cursor);
                confirmedPositions.forEach((table, position) -> positions.put(session.label(source.id, table), position));
            }
            if (!session.snapshot) continue;
            var confirmed = cursor == null ? List.<String>of() : cursor.snapshotCompletedTables();
            var rows = Map.copyOf(source.rows);
            var completed = Set.copyOf(source.completed);
            for (String table : source.selected.tables()) {
                String label = session.label(source.id, table);
                boolean landed = boundedLanded || confirmed.contains(table);
                if (snapshotCounts && completed.contains(table)) {
                    var count = state.count(source.id, table, source.snapshotEpoch);
                    if (count.isPresent()) loaded.put(label, new TableSnapshot(count.getAsLong(),
                            landed ? count.getAsLong() : null, landed ? 100 : null, landed));
                }
                long read = rows.getOrDefault(table, 0L);
                readThisRun.put(label, new TableSnapshot(read, landed ? read : null, landed ? 100 : null, landed));
                Long readRows = rows.get(table);
                if (readRows == null && completed.contains(table) && source.readTables.contains(table)) readRows = 0L;
                var stage = landed ? InitialLoad.Stage.LANDED : completed.contains(table) ? InitialLoad.Stage.LANDING
                        : readRows != null ? InitialLoad.Stage.READING : InitialLoad.Stage.PENDING;
                load.put(label, new InitialLoad.Table(stage, readRows, source.estimates.get(table)));
            }
        }
        requireSession(session);
        return new io.tapstate.runtime.scheduler.CaptureMeasurements(
                session.snapshot ? new SnapshotReading(loaded, session.began) : SnapshotReading.NONE,
                session.snapshot ? new SnapshotReading(readThisRun, session.began) : SnapshotReading.NONE,
                matchesPlan ? new InitialLoad(InitialLoad.executionKey(plan), at, (session.finiteNest ? ReadMode.SNAPSHOT_ONLY : session.mode).name().toLowerCase(Locale.ROOT), load) : null,
                session.bounded ? Optional.empty() : Optional.of(positions));
    }

    private SnapshotReading snapshotReading(Session session) {
        return captureMeasurements(session, null, execution.clock().instant(), true, false).snapshot();
    }

    private InitialLoad initialLoadReading(Session session, ExecutionPlan plan, Instant at) {
        requireSession(session);
        var original = session.original;
        if (plan == null || !original.pipelineId().equals(plan.pipelineId())
                || !Objects.equals(plan.claimGeneration(), original.claimGeneration())
                || !Objects.equals(plan.executionGeneration(), original.executionGeneration())
                || !Objects.equals(plan.topologyRevision(), original.topologyRevision())) return null;
        return captureMeasurements(session, plan, at, false, false).initialLoad();
    }

    private SnapshotReading runSnapshotReading(Session session) {
        return captureMeasurements(session, null, execution.clock().instant(), false, false).runSnapshot();
    }

    private ConsumerOffset streamingCursor(Session session,Source source) {
        ConsumerOffset cursor;
        if(source.shared) {
            var progress=source.srs.consumers().progress(source.consumer.context()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            if(!progress.context().equals(source.consumer.context()) || progress.membershipRevision()!=source.consumer.membershipRevision())throw refused();
            cursor=progress.cursor();
        } else {
            var progress=source.channels.load(source.direct.context());
            session.bindings.direct().get(source.id).requireOriginal(progress);cursor=progress.cursor();
        }
        if(session.snapshot && cursor.snapshotEpoch()!=source.snapshotEpoch)throw refused();
        return cursor;
    }
    private final class Physical {
        final AtomicBoolean live=new AtomicBoolean(true),reportsLive=new AtomicBoolean(true);
        final Owner owner;
        // Opening publishes this reference once; the tail owns its mutable lifecycle.
        @SuppressWarnings("java:S3077")
        volatile NativeSrsCaptureRunUnit.Tail tail;
        io.tapstate.runtime.srs.SrsLogJob logJob;
        private final AtomicReference<FailureFact> terminalLogFailure = new AtomicReference<>();
        volatile boolean deferFailedOpeningClose;
        final Runnable guard = new NativeSrsCaptureRunUnit.RetainedTailOpening() {
            @Override public void run() { require(); }
            @Override public boolean retainFailedTail(Throwable failure) {
                return deferFailedOpeningClose || Thread.holdsLock(ScopedPipelineCaptureCoordinator.this);
            }
        };
        SourceOperationObserver reports=SourceOperationObserver.NONE;
        volatile boolean ioExitConfirmed;
        Physical(Owner owner){this.owner=owner;}
        Optional<io.tapstate.core.common.FailureFact> failureFact() {
            var opened = tail;
            if (opened == null) return Optional.empty();
            var failure = opened.health().failureFact();
            if (failure.isPresent()) return failure;
            var observed = terminalLogFailure.get();
            if (observed != null) return Optional.of(observed);
            if (logJob == null || !live.get()) return Optional.empty();
            var completion = logJob.job().getFuture();
            var state = completion.state();
            Throwable cause = switch (state) {
                case FAILED -> {
                    var failed = completion.exceptionNow();
                    yield failed instanceof com.hazelcast.jet.core.TopologyChangedException ? null : failed;
                }
                case CANCELLED -> completion.handle((ignored, cancelled) -> cancelled).join();
                case SUCCESS -> logJob.restarted() ? null : new IllegalStateException("Shared log job completed unexpectedly");
                default -> null;
            };
            if (cause == null || !live.get()) return Optional.empty();
            // Job exceptions may contain connector details. Keep the cause for the owner, and expose only
            // the registered failure code and safe terminal state through the existing failure projection.
            String message = state == Future.State.SUCCESS ? "Jet log job ended unexpectedly" : "Jet log job " + state.name();
            var fact = new FailureFact(cause, Map.of("message", message, "truncated", true),
                    new FailureFact.PublicFailure("", Map.of()));
            return Optional.of(terminalLogFailure.updateAndGet(previous -> previous == null ? fact : previous));
        }
        // Serialize the liveness test with the retry reset after retirement.
        void interrupted(FailureFact failure) {
            synchronized (owner.retry) {
                if (owner.physical == this && live.get()) owner.retry.interrupted(failure);
            }
        }
        void recovered() {
            synchronized (owner.retry) {
                if (owner.physical == this && live.get()) owner.retry.recovered();
            }
        }
        boolean logJobUnavailable() {
            return tail != null && logJob != null && live.get()
                    && (logJob.restarted() || logJob.job().getFuture().isDone());
        }
        // Jet can fail the job or restart the same registration after closing the original tail.
        boolean needsTopologyReopen() {
            if (tail == null || logJob == null || !live.get()) return false;
            var completion = logJob.job().getFuture();
            return switch (completion.state()) {
                case RUNNING, SUCCESS -> logJob.restarted();
                case FAILED -> completion.exceptionNow() instanceof com.hazelcast.jet.core.TopologyChangedException;
                case CANCELLED -> false;
            };
        }
        void require(){owner.require();if(!live.get())throw refused();}
        void finishCheckpointing() { if (tail != null) tail.finishCheckpointing(); }
        void requireLocal(){active();if(!live.get() || owner.ended.get())throw refused();execution.authorization().requireCaptureLocal(stores.scope(),owner.fence);}
        void requireReport(){owner.require();if(!reportLive())throw refused();}
        void requireReportLocal(){active();if(owner.ended.get()||!reportLive())throw refused();execution.authorization().requireCaptureLocal(stores.scope(),owner.fence);}
        boolean reportLive(){return reportsLive.get()&&(!owner.drainingReports()||owner.reportTimeRemaining());}
        void closeIo(){
            live.set(false);reports.close();if(ioExitConfirmed)return;
            if (tail != null) {
                tail.close();
            }
            runtime.stopOpenings(guard);
            if (logJob != null) logJob.stop();
            ioExitConfirmed=true;
        }
        void close(){reportsLive.set(false);closeIo();}
        boolean awaitingPhysicalExit() { return !live.get() && !ioExitConfirmed; }
    }
    private boolean needed(Owner owner) {
        // Report expiry does not prove that an interrupted or failed physical close has finished.
        var physical = owner.physical;
        if(physical!=null && physical.awaitingPhysicalExit())return true;
        if(closed.get())return false;
        if(owner.drainingReports())return owner.reportTimeRemaining()&&physical!=null&&physical.reports.hasPendingReports();
        if (!owner.sourceDemand.isEmpty()) return true;
        if(owner.sessions.stream().anyMatch(original -> driving.get().test(original.pipelineId())
                && execution.authorization().authorized(original)
                && (!owner.retireToTrim || consumerStillRunning(original.scope()))))return true;
        if(owner.prepared.mode()!=CapturePreparation.Mode.SHARED_SRS)return false;
        owner.require();
        for(var member:retainedConsumers(owner)) {
            if(member.commandFence().owner().equals(owner.initial.owner()))continue;
            var scope=new PipelineIntentScope(stores.scope().clusterId(),stores.scope().bindingVersion(),stores.scope().cacheIncarnation(),member.context().key().pipelineId(),member.context().stateGeneration());
            var original=new ExecutionFence(scope,member.commandFence());
            if(!execution.authorization().authorized(original))continue;
            if (owner.retireToTrim) {
                if (consumerStillRunning(scope)) return true;
            } else {
                var state = stores.pipelines().pipelineStates(scope).read(scope.pipelineId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
                var status = StateJson.parse(state.stateJson());
                if (status == PipelineState.RUNNING || status == PipelineState.PAUSED) return true;
            }
        }
        return false;
    }

    private boolean consumerStillRunning(PipelineIntentScope scope) {
        var held = stores.pipelines().pipelineStates(scope).read(scope.pipelineId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        return StateJson.parse(held.stateJson()) == PipelineState.RUNNING;
    }
    private List<SrsConsumerMembership> retainedConsumers(Owner owner) {
        var consumers=stores.sources().srs(stores.scope(),owner::require).consumers();
        try { return consumers.attached(owner.prepared.chainId()).consumers(); }
        catch(TapstateException unavailable) {
            // Closing the original physical owner needs control identity, never reconstructed model bodies.
            var observed=consumers.inspectSharedRecovery(owner.prepared);
            owner.require();
            if(!owner.prepared.equals(observed.previous()) || !owner.fence.equals(observed.captureFence()))throw refused();
            return observed.consumers();
        }
    }
    private ConfiguredCaptureRun ensureTail(Owner owner, boolean admitted,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure) {
        return ensureTail(owner, admitted, null, openingFailure);
    }

    private ConfiguredCaptureRun ensureTail(Owner owner, boolean admitted, SrsConsumerStore.AttachedChain startupTail,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure) {
        if (owner.retry.waiting()) throw new RingNotOpenYet(new CaptureId(owner.prepared.captureId()));
        return ensureTail(owner, tailStores(owner), admitted, null, openingFailure, true, startupTail);
    }

    private SrsStores tailStores(Owner owner) {
        if(owner.drainingReports())throw new RingNotOpenYet(new CaptureId(owner.prepared.captureId()));
        owner.require();if(owner.config==null || owner.opener==null && owner.configured==null)throw refused();
        if(owner.controlStores==null)owner.controlStores=stores.sources().srs(stores.scope(),owner::require);
        return owner.controlStores;
    }

    private ConfiguredCaptureRun ensureTail(Owner owner, SrsStores current, boolean admitted,
            SrsConsumerStore.RetentionSnapshot snapshot,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure, boolean recoverMismatch) {
        return ensureTail(owner, current, admitted, snapshot, openingFailure, recoverMismatch, null);
    }

    private ConfiguredCaptureRun ensureTail(Owner owner, SrsStores current, boolean admitted,
            SrsConsumerStore.RetentionSnapshot snapshot,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure, boolean recoverMismatch,
            SrsConsumerStore.AttachedChain startupTail) {
        String chainId = owner.prepared.chainId();
        var consumers = current.consumers();
        var requested = new TreeSet<String>();
        owner.sourceDemand.values().forEach(demand -> requested.addAll(demand.tables()));
        SrsChainState before;
        if (snapshot != null) {
            snapshot.consumers().forEach(consumer -> requested.addAll(consumer.membership().tables()));
            if (requested.isEmpty()) return null;
            before = snapshot.chain();
        } else {
            var attached = startupTail != null ? startupTail : admitted ? consumers.attachedWithChain(chainId) : consumers.supportsControlSnapshot()
                    ? consumers.controlSnapshot(chainId).map(value->new SrsConsumerStore.AttachedChain(value.topology(),value.chain()))
                            .orElseThrow(ScopedPipelineCaptureCoordinator::refused) : consumers.attachedWithChain(chainId, current.chains());
            var topology = attached == null ? consumers.attached(chainId) : attached.topology();
            topology.consumers().forEach(member -> requested.addAll(member.tables()));
            if (requested.isEmpty()) return null;
            before = attached == null ? current.chains().load(chainId).orElseThrow(ScopedPipelineCaptureCoordinator::refused)
                    : attached.chain();
        }
        if(owner.physical!=null && !owner.physical.live.get())throw refused();
        if(owner.physical!=null && before.servingTables().containsAll(requested))return null;
        long demandRevision = owner.demandRevision;
        if (owner.physical != null && owner.failedExpansionDemand == demandRevision
                && owner.failedExpansionTables.equals(requested)) return null;
        boolean replacingTail = owner.physical != null;
        var configured=owner.configured;
        if (configured == null) {
            boolean recoveryPinned = stores.recoveryPinned().test(owner.opener.original().scope());
            configured = owner.artifact != null
                    ? ConfiguredCaptureRun.prepareBound(owner.opener.original(), owner.opener.config(), stores.notes(), connectors, owner::require,
                            owner.artifact, owner.previousArtifact, admitted && !recoveryPinned)
                    : admitted && !recoveryPinned
                        ? ConfiguredCaptureRun.prepareStartup(owner.opener.original(), owner.opener.config(), stores.notes(), connectors, owner::require)
                        : ConfiguredCaptureRun.prepare(owner.opener.original(), owner.opener.config(), stores.notes(), connectors, owner::require, recoveryPinned);
        } else {
            var notes = stores.notes().guardedBy(owner::require);
            connectors.resolveRetained(notes, configured.primary(), notes.origin(configured.primary()));
            owner.require();
        }
        if(owner.physical!=null){
            owner.physical.finishCheckpointing();
            owner.physical.close();owner.physical=null;
            before=current.chains().load(owner.prepared.chainId()).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        }
        if (before.epoch() > 0 && before.checkpoint() == null && before.resumeOverride() == null)
            throw new TapstateException(IoError.SHARED_CDC_START_CHECKPOINT_UNPROVEN, Map.of("chain", chainId), null);
        if (firstSharedEpoch(owner, before)) {
            var unopened = before;
            var streams = servingSelection(unopened, requested);
            var first = new NativeSrsCaptureRunUnit.FirstEpoch(unopened,
                    () -> publishFirstEpoch(current, owner, unopened, streams));
            owner.configured = configured.retained();
            startPreparedTail(owner, unopened, configured, openingFailure, recoverMismatch, streams, first);
            return configured.startupArtifact() == null ? null : configured;
        }
        SrsChainState opened;
        if (owner.handoff != null && before.checkpoint() == null) {
            var handoff = owner.handoff;
            opened = current.consumers().reopenConnectorHandoffEpoch(handoff.original(), handoff.candidate(),
                    handoff.pipeline(), owner.fence, before.epoch(), requested).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        } else if (startupTail != null) {
            var published = current.chains().openServingEpochForStartup(chainId, before.epoch(),
                    before.consumerRevision(), requested, owner.fence);
            if (published.isEmpty()) {
                var refreshed = current.consumers().attachedWithChain(chainId);
                if (refreshed.chain().epoch() != before.epoch()) throw refused();
                var refreshedTables = requestedTables(refreshed.topology());
                if (refreshedTables.isEmpty()) return null;
                published = current.chains().openServingEpochForStartup(chainId, refreshed.chain().epoch(),
                        refreshed.chain().consumerRevision(), refreshedTables, owner.fence);
            }
            opened = published.orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        } else if (admitted) {
            opened = current.chains().openServingEpoch(chainId, before.epoch(), requested, owner.fence)
                    .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        } else {
            var proposed = current.chains().requestTables(chainId, requested, owner.fence);
            long epoch = current.chains().openEpoch(chainId, proposed.epoch(), owner.fence)
                    .orElseThrow(ScopedPipelineCaptureCoordinator::refused);
            if (!current.chains().publishServingTables(chainId, epoch, proposed.requestedTables(), owner.fence)) throw refused();
            opened = current.chains().load(chainId).orElseThrow(ScopedPipelineCaptureCoordinator::refused);
        }
        owner.configured = configured.retained();
        var expansionFailure = new AtomicReference<FailureFact>();
        try {
            startPreparedTail(owner, opened, configured, fact -> {
                expansionFailure.set(fact);
                openingFailure.accept(fact);
            }, recoverMismatch);
        } catch (TapstateException failure) {
            if (!replacingTail || owner.physical != null || Thread.holdsLock(this)) throw failure;
            var restored = current.chains().rollbackUnpublishedExpansion(before, opened, owner.fence);
            if (restored.isEmpty()) throw failure;
            owner.failedExpansionDemand = demandRevision;
            owner.failedExpansionTables = Set.copyOf(requested);
            try {
                startPreparedTail(owner, restored.orElseThrow(), configured.retained(), openingFailure, false);
            } catch (RuntimeException rollbackFailure) {
                if (rollbackFailure != failure) failure.addSuppressed(rollbackFailure);
                throw failure;
            }
            var captured = expansionFailure.get();
            recordSourceLogFailure(owner, captured == null ? new FailureFact(failure) : captured, false);
            LOG.warn("Could not expand SRS capture {}. The original subscription resumed [{}]",
                    owner.prepared.captureId(), failure.code().code());
            return null;
        }
        return configured.startupArtifact() == null ? null : configured;
    }

    private static Set<String> requestedTables(SrsConsumerTopology topology) {
        var requested = new TreeSet<String>();
        topology.consumers().forEach(member -> requested.addAll(member.tables()));
        return requested;
    }

    private boolean firstSharedEpoch(Owner owner, SrsChainState state) {
        return stores.sources().supportsAdmittedCaptureStartup() && !owner.positionEditsRestricted
                && owner.handoff == null && state.epoch() == 0 && state.resumeToken() == null;
    }

    private static Set<String> servingSelection(SrsChainState state, Set<String> requested) {
        var tables = new TreeSet<>(state.requestedTables());
        tables.addAll(requested);
        return tables;
    }

    private SrsChainState publishFirstEpoch(SrsStores current, Owner owner, SrsChainState unopened,
            Set<String> streams) {
        var chain = unopened.miningChainId();
        var published = current.chains().openServingEpochForStartup(chain, 0, unopened.consumerRevision(), streams, owner.fence);
        if (published.isPresent()) return published.orElseThrow();

        var refreshed = current.consumers().attachedWithChain(chain);
        if (!firstSharedEpoch(owner, refreshed.chain())) throw refused();
        var demand = requestedTables(refreshed.topology());
        if (demand.isEmpty() || !servingSelection(refreshed.chain(), demand).equals(streams))
            throw new RingNotOpenYet(new CaptureId(owner.prepared.captureId()));
        return current.chains().openServingEpochForStartup(chain, 0, refreshed.chain().consumerRevision(), streams, owner.fence)
                .orElseThrow(() -> new RingNotOpenYet(new CaptureId(owner.prepared.captureId())));
    }

    private void startPreparedTail(Owner owner, SrsChainState opened, ConfiguredCaptureRun opening,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure, boolean recoverMismatch) {
        startPreparedTail(owner, opened, opening, openingFailure, recoverMismatch, opened.servingTables(), null);
    }

    private void startPreparedTail(Owner owner, SrsChainState opened, ConfiguredCaptureRun opening,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure, boolean recoverMismatch,
            Set<String> streams, NativeSrsCaptureRunUnit.FirstEpoch first) {
        owner.require();if(owner.physical!=null || owner.configured==null || !opened.miningChainId().equals(owner.prepared.chainId()))throw refused();
        var config=owner.config.forStreams(streams.stream().sorted().toList());
        var start=opened.resumeToken()==null?CaptureStart.present():CaptureStart.resume(new SourcePosition(opened.resumeToken()));
        var physical=new Physical(owner);owner.physical=physical;
        var captured = new AtomicReference<io.tapstate.core.common.FailureFact>();
        boolean lockedStartup = Thread.holdsLock(this);
        var open = tailOpener(physical, opening, config, captured, lockedStartup, first != null);
        try {
            java.util.function.Supplier<NativeSrsCaptureRunUnit.Tail> startLog =
                    () -> startNativeTail(physical, opening, opened, config, start, open, first);
            if (logJobMember == null) physical.tail = startLog.get();
            else {
                physical.deferFailedOpeningClose = lockedStartup;
                physical.logJob = io.tapstate.runtime.srs.SrsLogJob.submit(logJobMember, opened.miningChainId(), startLog);
                physical.tail = physical.logJob.opened();
                requireOpenedLog(physical, captured::set);
            }
            clearOpenedSourceFailures(owner);
        } catch(RuntimeException|Error failure) {
            var fact = captured.get();
            if (fact != null && fact.cause() == failure) openingFailure.accept(fact);
            // Only the first preflight may resume. Its caller will wait after the native opening has unwound.
            if (recoverMismatch && failure instanceof SrsBaselineModelMismatch) throw failure;
            Runnable release = () -> cleanup(failure, () -> closePhysical(owner, physical));
            if (lockedStartup) scheduleOwnerOperation(owner, release);
            else release.run();
            throw failure;
        } finally {
            // A shared physical tail must not retain a pipeline's opening receiver.
            captured.set(null);
            physical.deferFailedOpeningClose = false;
        }
    }

    private void requireOpenedLog(Physical physical, java.util.function.Consumer<FailureFact> openingFailure) {
        // Observe termination before reading its failure so completion cannot turn a failed start into a wait.
        boolean jobUnavailable = !physical.live.get() || physical.logJobUnavailable();
        physical.failureFact().ifPresent(fact -> throwOpeningFailure(fact, openingFailure));
        if (jobUnavailable) throw new RingNotOpenYet(new CaptureId(physical.owner.prepared.captureId()));
    }

    private static void throwOpeningFailure(FailureFact fact, java.util.function.Consumer<FailureFact> openingFailure) {
        Throwable cause = fact.cause();
        Throwable failure = cause instanceof RuntimeException || cause instanceof Error
                ? cause : new IllegalStateException("capture failed", cause);
        openingFailure.accept(failure == cause ? fact : new FailureFact(failure, fact.diagnostic(), fact.publicFailure()));
        throwFailure(failure);
    }

    private void clearOpenedSourceFailures(Owner owner) {
        owner.sourceDemand.keySet().forEach(source -> sourceLogFailures.computeIfPresent(source,
                (id, held) -> owner.prepared.captureId().equals(held.capture()) ? null : held));
    }

    private java.util.function.Function<io.tapstate.runtime.srs.SrsCaptureWriter, CapturePort> tailOpener(
            Physical physical, ConfiguredCaptureRun opening, CaptureConfig config,
            AtomicReference<FailureFact> captured, boolean lockedStartup, boolean firstSharedEpoch) {
        var owner = physical.owner;
        return writer -> {
            CapturePort port=ports.open(opening,config,physical.guard,null,actual -> writer.prepare(actual,opening.preparedModelComparison(config,stores.notes(),connectors,physical.guard)));
            if (port instanceof PdkCapturePort pdk) {
                if (hostShutdownReaders != null) {
                    if (firstSharedEpoch) hostShutdownReaders.bindFirstSharedEpoch(pdk);
                    else hostShutdownReaders.bind(pdk);
                }
                pdk.withOpeningFailure(captured::set).withReadRetries(retryPolicies).withBoundedDeliveries(boundedPdkDeliveries)
                        .withStreamRecovery(physical::interrupted, physical::recovered, owner.retry::inProgress);
                if (lockedStartup) pdk.withDeferredPreflightClose(SrsBaselineModelMismatch.class::isInstance);
                if (owner.identity != null) {
                    physical.reports=operations.open(owner.identity,owner.prepared.captureId()+":stream",physical::requireReport,physical::requireReportLocal);
                    pdk.withOperationObserver(physical.reports);
                }
            }
            return port;
        };
    }

    private NativeSrsCaptureRunUnit.Tail startNativeTail(Physical physical, ConfiguredCaptureRun opening,
            SrsChainState opened, CaptureConfig config, CaptureStart start,
            java.util.function.Function<io.tapstate.runtime.srs.SrsCaptureWriter, CapturePort> open,
            NativeSrsCaptureRunUnit.FirstEpoch first) {
        var owner = physical.owner;
        if (first != null) return runtime.startFirstTail(stores.scope(), first, owner.fence, config, open,
                physical.guard, opening.startupArtifact() != null);
        if (opening.startupArtifact() == null)
            return runtime.startTail(stores.scope(), opened, owner.fence, config, start, open, physical.guard,
                    owner.positionEditsRestricted);
        return runtime.startTail(stores.scope(), opened, owner.fence, config, start, open, physical.guard,
                owner.positionEditsRestricted, true);
    }

    private void closePhysical(Owner owner, Physical physical) {
        physical.close();
        owner.physical = null;
    }

    private synchronized void awaitOwnerOperation(Owner owner, Runnable operation) {
        CompletableFuture<Void> reservation = reserveOwnerOperation(owner);
        var operationResult = new CompletableFuture<Throwable>();
        ownerOperations.execute(() -> {
            var failure = cleanup(null, operation);
            synchronized (this) {
                operationResult.complete(failure);
                notifyAll();
            }
        });
        // Keep the original owner's reservation while the coordinator monitor is released.
        try {
            while (!operationResult.isDone()) wait();
            finishOwnerOperation(owner, reservation);
            rethrow(operationResult.join());
        } catch (InterruptedException interrupted) {
            operationResult.whenComplete((ignored, failure) -> finishOwnerOperation(owner, reservation));
            Thread.currentThread().interrupt();
            throw StorageRuntime.unavailable();
        }
    }
    private RingNotOpenYet awaiting(Session session, Source source) {
        var scope = session.original.scope();
        var key = new SrsConsumerKey(source.prepared.chainId(), scope.pipelineId(), source.id);
        var capture = source.prepared.captureId();
        long now = System.nanoTime();
        long revision = session.selection.intentRevision();
        // Retries of one start share a deadline, including the transition from origin to model publication.
        var pending = waiting.compute(key, (ignored, prior) ->
                prior != null && prior.scope().equals(scope) && prior.intentRevision() == revision
                        ? prior : new RingWait(scope, revision, now));
        var ttl = execution.ownership().ttl();
        if (now - pending.began() >= ttl.toNanos()) throw new TapstateException(CaptureError.NO_RING_TO_ATTACH,
                Map.of("captureId", capture, "seconds", ttl.toSeconds()), null);
        return new RingNotOpenYet(new CaptureId(capture));
    }
    private record DemandCheck(Owner owner, long revision) {}

    private void retireNestEffects() {
        List<Session> pending;
        synchronized (this) {
            pending = sessions.values().stream().filter(session -> !session.starting && !session.ended.get()
                    && !session.replayCleanup.isEmpty()).toList();
        }
        for (var session : pending) {
            try {
                session.replayCleanup.removeIf(BooleanSupplier::getAsBoolean);
            } catch (RuntimeException unavailable) {
                LOG.debug("Could not retire confirmed Nest effects for {}", session.original.pipelineId(), unavailable);
            }
        }
    }

    private void maintenanceTick() {
        retireNestEffects();
        reconcileSavedSources();
        scheduleStoppedPrune();
        maintain();
        List<DemandCheck> due = new ArrayList<>();
        synchronized (this) {
            if (closed.get()) return;
            long now = System.nanoTime();
            for (Owner owner : owners.values()) {
                if (!owner.ended.get() && now - owner.nextDemandCheck >= 0) {
                    owner.nextDemandCheck = now + execution.renewal().toNanos();
                    due.add(new DemandCheck(owner, owner.demandRevision));
                }
            }
        }
        for (DemandCheck check : due) {
            Owner owner = check.owner();
            boolean required = true;
            try {
                required = needed(owner);
            } catch (RuntimeException unavailable) {
                LOG.debug("Could not check demand for capture {}", owner.prepared.captureId(), unavailable);
            }
            synchronized (this) {
                if (owners.get(owner.prepared.captureId()) == owner && !owner.ended.get()
                        && owner.demandRevision == check.revision()) owner.demand.set(required);
            }
        }
    }

    // Coalesce notifications without doing storage or reader I/O on the request thread.
    void sourceLogDisabled() {
        sourceRecheck.set(SourceScan.REQUESTED);
    }

    SourceScan sourceScanDue(long now) {
        var requested = sourceRecheck.getAndSet(SourceScan.NONE);
        boolean due = nextSourceReconcile == 0 || now - nextSourceReconcile >= 0;
        // A notification racing this read stays pending. Early reads never postpone the periodic scan.
        if (due) nextSourceReconcile = now + Duration.ofSeconds(10).toNanos();
        return due && requested == SourceScan.NONE ? SourceScan.PERIODIC : requested;
    }

    private void reconcileSavedSources() {
        var configured = savedSources.get();
        long now = System.nanoTime();
        if (configured == null || closed.get()) return;
        var scan = sourceScanDue(now);
        if (scan == SourceScan.NONE) return;
        try {
            active();
            List<SourceResource> enabled;
            Set<String> enabledIds = new HashSet<>();
            try {
                enabled = configured.artifacts().list().stream().filter(SourceResource.class::isInstance)
                        .map(SourceResource.class::cast).filter(ScopedPipelineCaptureCoordinator::ownsSharedLog).toList();
                enabled.forEach(source -> enabledIds.add(source.id()));
                // Recheck only apparent removals, outside the monitor. A source can be re-enabled
                // after the inventory snapshot but before the last demand is detached.
                var missing = new HashSet<String>();
                synchronized (this) {
                    for (var owner : owners.values()) missing.addAll(owner.sourceDemand.keySet());
                }
                missing.removeAll(enabledIds);
                if (!missing.isEmpty()) {
                    configured.artifacts().getAll(missing).forEach((id, resource) -> {
                        if (resource instanceof SourceResource source && ownsSharedLog(source)) enabledIds.add(id);
                    });
                }
            } catch (RuntimeException unavailable) {
                // Retry only a requested CONFIG read once. Never overwrite a newer notification.
                if (scan == SourceScan.REQUESTED) sourceRecheck.compareAndSet(SourceScan.NONE, SourceScan.RETRY);
                throw unavailable;
            }
            sourceLogFailures.keySet().removeIf(id -> !enabledIds.contains(id));
            synchronized (this) {
                for (var owner : owners.values()) {
                    if (owner.sourceDemand.keySet().removeIf(id -> !enabledIds.contains(id))) {
                        owner.sourceDemandRemoved();
                    }
                }
            }
            for (var source : enabled) {
                try {
                    var schema = SourceDiscovery.matched(configured.schemas().get(source.id()), source);
                    if (schema == null && source.tables() == null) continue;
                    admitSourceLog(source, SourceCaptureResolution.of(source, schema));
                } catch (RuntimeException unavailable) {
                    LOG.debug("Could not reconcile shared logging for Source {}", source.id(), unavailable);
                }
            }
        } catch (RuntimeException unavailable) {
            LOG.debug("Could not read enabled SRS Sources", unavailable);
        }
    }

    private static boolean ownsSharedLog(SourceResource source) {
        return source.srsEnabled() && (source.mode() == io.tapstate.core.model.SourceMode.CDC
                || source.mode() == null && source.srs() != null && Boolean.TRUE.equals(source.srs().enabled()));
    }

    void admitSourceLog(SourceResource source, SourceCaptureResolution selected) {
        admitSourceLog(source, selected, null);
    }

    private synchronized void admitSourceLog(SourceResource source, SourceCaptureResolution selected, CapturePreparation expected) {
        if (closed.get()) return;
        var artifact = connectors.resolveCaptureStartup(source.connector());
        var sourceHash = CanonicalHash.of(source);
        var request = stores.configuration().issueForSource(stores.scope(), source.id(), sourceHash,
                artifact.contentHash(), execution.node().get().orElseThrow(ScopedPipelineCaptureCoordinator::refused));
        if (expected != null) {
            var requested = request instanceof CaptureCreationResult.Issued issued ? issued.creation().preparation()
                    : ((CaptureCreationResult.AlreadyIssued) request).preparation();
            if (!expected.equals(requested)) throw refused();
        }
        var prepared = request instanceof CaptureCreationResult.Issued issued
                ? stores.preparations().createFirst(issued.creation())
                : stores.preparations().load(((CaptureCreationResult.AlreadyIssued) request).preparation());
        var original = prepared.preparation();
        if (positionEdits.contains(original.captureId())) return;
        var owner = owners.get(original.captureId());
        if (owner == null) {
            if (captureOperations.containsKey(original.captureId())) return;
            var permit = execution.ownership().acquireInitial(new CaptureId(original.captureId()));
            if (!permit.acquired() || permit.fence() == null) return;
            owner = newOwner(original, permit);
            var opened = owner;
            try {
                owner.config = selected.config().at(new PipelineNode("srs-" + original.captureId(), source.id()))
                        .sharing(new SharedNotes(original.canonicalChainId(), List.of()));
                owner.configured = ConfiguredCaptureRun.prepareSource(stores.scope(), owner.config,
                        stores.notes(), connectors, artifact, opened::require);
                var chains = tailStores(owner).chains();
                var retained = chains.retentionPolicy(original.chainId());
                if (retained.filter(SrsRetentionPolicy::trimOnly).isPresent()) {
                    var prior = retained.orElseThrow();
                    if (chains.setRetentionPolicy(original.chainId(), prior.revision(), prior.daysByTable(),
                            false, owner.fence).isEmpty()) throw refused();
                }
            } catch (RuntimeException failed) {
                owner.ended.set(true);
                owner.release();
                owners.remove(original.captureId(), owner);
                throw failed;
            }
        }
        if (owner.ended.get() || owner.stopping || !original.equals(owner.prepared)) return;
        for (var other : owners.values()) {
            if (other != owner && other.sourceDemand.remove(source.id()) != null) other.sourceDemandRemoved();
        }
        var selectedTables = new HashSet<>(selected.tables());
        if (replicas != null) selectedTables.addAll(replicas.enabledTables(source.id(), original.captureId()));
        var incarnation = sharedStartupSourceIdentities.apply(source.id())
                .filter(binding -> binding.contentHash().equals(sourceHash))
                .map(binding -> binding.identity().incarnation()).orElse(null);
        var demand = new SourceLogDemand(Set.copyOf(selectedTables), retentionDays(source), sourceHash, incarnation);
        if (!demand.equals(owner.sourceDemand.put(source.id(), demand))) {
            owner.retireToTrim = false;
            owner.demandRevision++;
            owner.demand.set(true);
        }
    }

    private synchronized void scheduleStoppedPrune() {
        if (pruningStopped || savedSources.get() == null || hostClosing || closed.get()) return;
        long now = System.nanoTime();
        if (stoppedScanRetry != 0 && now - stoppedScanRetry < 0) return;
        if (stoppedPruneCursor == null && nextStoppedPrune != 0 && now - nextStoppedPrune < 0) return;
        pruningStopped = true;
        ownerOperations.execute(() -> {
            try {
                active();
                nextStoppedPrune = pruneStoppedLogs();
                stoppedScanRetry = 0;
            } catch (RuntimeException unavailable) {
                // Keep both the failed page cursor and the earliest wakeup from preceding pages.
                stoppedScanRetry = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                LOG.debug("Could not maintain stopped SRS logs", unavailable);
            } finally {
                pruningStopped = false;
            }
        });
    }

    long pruneStoppedLogs() {
        var chains = stores.sources().srs(stores.scope(), this::active).chains();
        var page = chains.trimOnlyChains(stoppedPruneCursor, 8);
        long wakeup = stoppedPruneCursor == null ? System.nanoTime() + TimeUnit.MINUTES.toNanos(1) : nextStoppedPrune;
        for (var retained : page.chains()) {
            long delay;
            try {
                delay = runtime.expiryDelayNanos(stores.scope(), retained.chain(), retained.policy());
                if (delay == 0) delay = pruneStoppedChain(chains, retained);
            } catch (RuntimeException unavailable) {
                // The failed ring remains behind the other pending rings on this chain.
                LOG.debug("Could not maintain stopped SRS chain {}", retained.chain(), unavailable);
                delay = TimeUnit.SECONDS.toNanos(5);
            }
            // A busy chain must not postpone another chain's scheduled idle check.
            long next = System.nanoTime() + delay;
            if (next - wakeup < 0) wakeup = next;
        }
        stoppedPruneCursor = page.nextChain();
        if (stoppedPruneCursor == null) runtime.completeStoppedScan();
        return wakeup;
    }

    private long pruneStoppedChain(SrsChainStore chains, SrsChainStore.TrimOnlyChain retained) {
        // Position edits wait for this capture through claim release. Other captures remain available.
        var attempt = new CompletableFuture<Void>();
        synchronized (this) {
            if (owners.containsKey(retained.captureId()) || positionEdits.contains(retained.captureId())
                    || captureOperations.containsKey(retained.captureId()) || hostClosing || closed.get()) {
                return TimeUnit.MINUTES.toNanos(1);
            }
            captureOperations.put(retained.captureId(), attempt);
        }
        try {
            var permit = execution.ownership().acquireInitial(new CaptureId(retained.captureId()));
            if (!permit.acquired() || permit.fence() == null) return TimeUnit.MINUTES.toNanos(1);
            try {
                var policy = retained.policy();
                var current = chains.setRetentionPolicy(retained.chain(), policy.revision(), policy.daysByTable(), true, permit.fence());
                if (current.isEmpty()) return TimeUnit.MINUTES.toNanos(1);
                runtime.retainStopped(stores.scope(), retained.chain(), current.get(), permit.fence(), this::active);
                return runtime.expiryDelayNanos(stores.scope(), retained.chain(), current.get());
            } finally {
                execution.ownership().release(permit.claim());
            }
        } finally {
            synchronized (this) { captureOperations.remove(retained.captureId(), attempt); }
            attempt.complete(null);
        }
    }

    static Integer retentionDays(SourceResource source) {
        String value = source.srs() == null ? null : source.srs().retention();
        if (value == null) return 7;
        try {
            Duration duration = retentionDuration(value.strip().toLowerCase(Locale.ROOT));
            if (duration.isNegative() || duration.isZero()) return null;
            // The durable policy uses whole days. Never expire an event before the requested duration.
            long days = duration.toDays();
            return Math.toIntExact(duration.equals(Duration.ofDays(days)) ? days : days + 1);
        } catch (NumberFormatException | ArithmeticException | java.time.format.DateTimeParseException invalid) {
            return null;
        }
    }

    private static Duration retentionDuration(String value) {
        if (value.startsWith("p") && !value.endsWith("w")) return Duration.parse(value);
        if (value.endsWith("w")) {
            int start = value.startsWith("p") ? 1 : 0;
            return Duration.ofDays(Math.multiplyExact(7L, Long.parseLong(value.substring(start, value.length() - 1))));
        }
        if (value.endsWith("h")) return Duration.ofHours(Long.parseLong(value.substring(0, value.length() - 1)));
        return Duration.ofDays(Long.parseLong(value.endsWith("d") ? value.substring(0, value.length() - 1) : value));
    }

    private record ForeignCheck(Session session, Source source, WorkloadClaimFence fence, boolean live, Throwable failure) {}

    private Map<Source, ForeignCheck> checkForeignCaptures() {
        var selected = new ArrayList<ForeignCheck>();
        synchronized (this) {
            if (closed.get()) return Map.of();
            for (var session : sessions.values()) if (!session.starting && session.failure.get() == null && !session.ended.get())
                for (var source : session.sources.values()) if (source.shared
                        && (source.owner == null || source.owner.ended.get() && !source.owner.handingOff))
                    selected.add(new ForeignCheck(session, source, source.foreign, false, null));
        }
        var checked = new HashMap<Source, ForeignCheck>();
        for (var original : selected) {
            boolean live = false;
            Throwable failure = null;
            try {
                requireSession(original.session());
                if (original.fence() != null) {
                    try { execution.authorization().requireCapture(stores.scope(), original.fence()); live = true; }
                    catch (TapstateException expired) { /* Re-read the same prepared capture before takeover. */ }
                }
            } catch (RuntimeException | Error failed) { failure = failed; }
            checked.put(original.source(), new ForeignCheck(original.session(), original.source(), original.fence(), live, failure));
        }
        return checked;
    }

    private void maintain() {
        applyMaintenance(checkForeignCaptures());
    }

    private synchronized void applyMaintenance(Map<Source, ForeignCheck> foreign) {
        if(closed.get())return;
        for(var session:List.copyOf(sessions.values()))if(!session.starting && session.failure.get()==null && !session.ended.get())for(var source:session.sources.values())if(source.shared && (source.owner==null || source.owner.ended.get() && !source.owner.handingOff)) {
            var openingFailure = new AtomicReference<io.tapstate.core.common.FailureFact>();
            try {
                var check = foreign.get(source);
                if (check == null || check.session() != session || sessions.get(session.original) != session
                        || !Objects.equals(check.fence(), source.foreign)) continue;
                if (check.failure() != null) throwFailure(check.failure());
                if (check.live()) continue;
                requireSessionLocal(session);
                var prepared=stores.preparations().load(source.prepared);source.owner=owner(session,source,prepared);
                if (source.owner != null) {
                    source.owner.positionEditsRestricted |= source.positionEditsRestricted;
                    bindOpener(source.owner, session, source);
                }
            } catch (RingNotOpenYet pending) {
                // The original owner is still opening or closing its physical tail.
            } catch(RuntimeException|Error failure){
                var captured = openingFailure.get();
                session.failure.compareAndSet(null, captured != null && captured.cause() == failure
                        ? captured : new io.tapstate.core.common.FailureFact(failure));
            }
        }
        for (var owner : List.copyOf(owners.values())) {
            if (owner.prepared.mode() == CapturePreparation.Mode.SHARED_SRS
                    && (!owner.ended.get() || owner.handingOff || owner.maintenanceRetirementPending))
                scheduleMaintenance(owner);
        }
    }

    private boolean awaitingStartupOpener(Owner owner) {
        if (owner.opener != null || owner.ended.get()) return false;
        for (var original : owner.sessions) {
            var session = sessions.get(original);
            // A startup that finished opening capture needs maintenance to make its replicas ready.
            if (session != null && session.starting && !session.waitingForNestReplicas
                    && !session.ended.get() && session.failure.get() == null) return true;
        }
        return false;
    }

    private void scheduleMaintenance(Owner owner) {
        if (ownerOperations.isShutdown() || owner.stopping || positionEdits.contains(owner.prepared.captureId())) return;
        // A multi-source start can release the monitor while closing an earlier source's mismatched tail.
        if (awaitingStartupOpener(owner)) return;
        // Do not let the next retention pass reserve the reader before a notified recovery can attach.
        if (owner.openingWaiters != 0) return;
        var physical = owner.physical;
        var current = owner.controlStores;
        boolean reopen = physical != null && physical.needsTopologyReopen();
        if (owner.ended.get() || owner.drainingReports() || owner.retry.waiting() || current == null
                || physical == null || !physical.live.get() || physical.tail == null || physical.failureFact().isPresent() || reopen) {
            owner.openingSource = (physical == null || reopen) && !owner.sourceDemand.isEmpty()
                    && !owner.ended.get() && !owner.drainingReports() && !owner.retry.waiting();
            scheduleOwnerOperation(owner, () -> maintainOwner(owner));
            return;
        }
        if (owner.retentionRead != null) return;
        long now = System.nanoTime();
        if (owner.demandRevision == owner.lastRetentionDemandRevision && now - owner.nextRetentionCheck < 0) return;
        long revision = owner.demandRevision;
        owner.retentionRead = CompletableFuture.runAsync(() -> {
            try {
                var sample = readMaintenanceSample(owner, current, revision);
                CompletableFuture<Void> reservation;
                synchronized (this) {
                    // A new attachment, physical replacement or retirement invalidates the sample, including its failure.
                    if (hostClosing || positionEdits.contains(owner.prepared.captureId())
                            || owners.get(owner.prepared.captureId()) != owner || owner.stopping
                            || owner.openingWaiters != 0 || owner.ended.get() || owner.drainingReports()
                            || owner.demandRevision != revision
                            || owner.physical != physical || !physical.live.get()) return;
                    reservation = reserveOwnerOperation(owner);
                }
                try { maintainOwner(owner, sample); }
                finally { finishOwnerOperation(owner, reservation); }
            } finally {
                synchronized (this) { owner.retentionRead = null; }
            }
        }, ownerOperations);
    }

    private static final long RETENTION_IDLE_MIN_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long RETENTION_IDLE_MAX_NANOS = TimeUnit.SECONDS.toNanos(5);

    private record MaintenanceSample(SrsStores stores, SrsConsumerStore.RetentionSnapshot snapshot, Throwable failure, long revision) {}

    private MaintenanceSample readMaintenanceSample(Owner owner, SrsStores current, long revision) {
        try {
            owner.require();
            return new MaintenanceSample(current, retentionSnapshot(owner, current), null, revision);
        } catch (RuntimeException | Error failure) {
            return new MaintenanceSample(current, null, failure, revision);
        }
    }

    private void scheduleOwnerOperation(Owner owner, Runnable operation) {
        if (ownerOperations.isShutdown() || owner.stopping || positionEdits.contains(owner.prepared.captureId())) return;
        var attempt = reserveOwnerOperation(owner);
        ownerOperations.execute(() -> {
            try { operation.run(); }
            finally { finishOwnerOperation(owner, attempt); }
        });
    }

    private CompletableFuture<Void> reserveOwnerOperation(Owner owner) {
        var attempt = new CompletableFuture<Void>();
        if (captureOperations.putIfAbsent(owner.prepared.captureId(), attempt) != null)
            throw new IllegalStateException("capture operation is already reserved");
        owner.stopping = true;
        owner.operationAttempt = attempt;
        return attempt;
    }

    private void finishOwnerOperation(Owner owner, CompletableFuture<Void> attempt) {
        synchronized (this) {
            owner.stopping = false;
            owner.operationAttempt = null;
            captureOperations.remove(owner.prepared.captureId(), attempt);
            if (owner.openingSource) {
                owner.openingSource = false;
                notifyAll();
            }
        }
        attempt.complete(null);
    }

    private void maintainOwner(Owner owner) { maintainOwner(owner, null); }

    private void maintainOwner(Owner owner, MaintenanceSample sample) {
        if (owner.ended.get()) {
            try {
                if (owner.handingOff) finishLost(owner);
                else if (owner.maintenanceRetirementPending) retireMaintainedOwner(owner);
            }
            catch (RuntimeException unavailable) {
                String reason = unavailable instanceof TapstateException coded
                        ? coded.code().code() : unavailable.getClass().getSimpleName();
                LOG.warn("Capture cleanup deferred for {} [{}]", owner.prepared.captureId(), reason);
            }
            return;
        }
        var openingFailure = new AtomicReference<io.tapstate.core.common.FailureFact>();
        FailureFact reportedFailure = null;
        try {
            owner.require();
            if (owner.retireToTrim && !needed(owner)) {
                retireMaintainedOwner(owner);
                return;
            }
            if (owner.drainingReports()) {
                if (!needed(owner)) retireMaintainedOwner(owner);
                return;
            }
            var physical = owner.physical;
            var failure = physical == null ? Optional.<io.tapstate.core.common.FailureFact>empty() : physical.failureFact();
            if (failure.isEmpty()) {
                if (owner.retry.waiting()) {
                    recoverSharedRead(owner, physical, openingFailure);
                } else if (physical != null && physical.needsTopologyReopen()) {
                    // Only an exclusive owner operation may replace a job. A retention sample can
                    // race a topology change, so let the next tick reserve the source opening.
                    if (sample == null && retireSharedReader(owner, physical)) {
                        LOG.info("Reopening shared capture {} after a topology failure or Jet job restart", owner.prepared.captureId());
                        maintainTail(owner, null, openingFailure::set);
                    }
                } else {
                    maintainTail(owner, sample, openingFailure::set);
                }
                return;
            }
            var fact = failure.orElseThrow();
            if (duringHandoff(owner, fact.cause())) return;
            markOwnerFailure(owner, fact);
            reportedFailure = fact;
            owner.reportDrainStarted = reportClock.getAsLong();
            // Stop I/O while the original ownership proof still covers captured reports.
            physical.closeIo();
            if (!needed(owner)) retireMaintainedOwner(owner);
        } catch (RuntimeException | Error failure) {
            retireAfterMaintenanceFailure(owner, failure, reportedFailure, openingFailure.get());
        }
    }

    private void retireAfterMaintenanceFailure(Owner owner, Throwable failure, FailureFact reportedFailure, FailureFact openingFailure) {
        if (duringHandoff(owner, failure)) return;
        Throwable primary = failure;
        if (reportedFailure != null) {
            primary = reportedFailure.cause();
            suppressOnce(primary, failure);
        }
        if (reportedFailure == null) {
            markOwnerFailure(owner, openingFailure != null && openingFailure.cause() == failure
                    ? openingFailure : new FailureFact(failure));
        }
        try { retireMaintainedOwner(owner); }
        catch (RuntimeException | Error ending) {
            suppressOnce(primary, ending);
            LOG.warn("Could not retire capture {} after maintenance", owner.prepared.captureId(), primary);
        }
    }

    private void suppressOnce(Throwable primary, Throwable secondary) {
        if (primary == secondary) return;
        // Serialize suppression by this coordinator without acquiring a lock owned by a job or connector.
        synchronized (failureSuppression) {
            if (Arrays.stream(primary.getSuppressed()).noneMatch(failure -> failure == secondary))
                primary.addSuppressed(secondary);
        }
    }

    private boolean retireSharedReader(Owner owner, Physical physical) {
        if (physical != null) {
            owner.finishCheckpointingForRetirement();
            physical.close();
            owner.physical = null;
        }
        if (!owner.demand.get() && !needed(owner)) {
            retireMaintainedOwner(owner);
            return false;
        }
        return true;
    }

    private void recoverSharedRead(Owner owner, Physical physical, AtomicReference<FailureFact> openingFailure) {
        if (!retireSharedReader(owner, physical)) return;
        var pending = owner.retry.decision(streamRetryPolicy());
        if (pending == null) return;
        if (pending.delay() == null) {
            markOwnerFailure(owner, pending.failure());
            retireMaintainedOwner(owner);
            return;
        }
        if (!pending.delay().isZero()) return;
        owner.retry.attempting();
        LOG.info("Reopening shared capture {} from its durable checkpoint", owner.prepared.captureId());
        try {
            maintainTail(owner, null, openingFailure::set);
        } catch (RuntimeException opening) {
            if (!owner.retry.waiting() || owner.physical != null) throw opening;
        }
    }

    private void recordSourceLogFailure(Owner owner, FailureFact failure, boolean stopped) {
        var fact = failure.publicFailure() == null && failure.diagnostic().isEmpty()
                ? FailureFact.unavailable(failure.cause()) : failure;
        for (String source : owner.sourceDemand.keySet()) {
            var reported = PipelineFailures.of(source, fact.cause(), fact.diagnostic(), fact.publicFailure());
            sourceLogFailures.put(source, new SourceLogFailure(owner.prepared.captureId(), reported, stopped));
        }
    }

    private void markOwnerFailure(Owner owner, FailureFact failure) {
        recordSourceLogFailure(owner, failure, true);
        synchronized (this) {
            for (var session : sessions.values()) {
                if (session.sources.values().stream().anyMatch(source -> source.owner == owner))
                    session.failure.compareAndSet(null, failure);
            }
        }
    }

    private void retireMaintainedOwner(Owner owner) {
        SrsRetentionPolicy retired = null;
        if (owner.retireToTrim && owner.physical != null && !owner.ended.get()) {
            owner.finishCheckpointingForRetirement();
            retired = tailStores(owner).chains().retentionPolicy(owner.prepared.chainId()).orElse(null);
        }
        synchronized (this) {
            owner.maintenanceRetirementPending = true;
            owner.ended.set(true);
        }
        owner.release();
        try {
            if (retired != null) markTrimOnly(owner.prepared, retired);
        } finally {
            synchronized (this) { owners.remove(owner.prepared.captureId(), owner); }
        }
    }

    private void markTrimOnly(CapturePreparation original, SrsRetentionPolicy retired) {
        var permit = execution.ownership().acquireInitial(new CaptureId(original.captureId()));
        if (!permit.acquired() || permit.fence() == null) return;
        try {
            var chains = stores.sources().srs(stores.scope(), this::active).chains();
            chains.setRetentionPolicy(original.chainId(), retired.revision(), retired.daysByTable(), true, permit.fence());
        } finally {
            execution.ownership().release(permit.claim());
        }
    }

    private SrsConsumerStore.RetentionSnapshot retentionSnapshot(Owner owner, SrsStores current) {
        try {
            return current.consumers().retentionSnapshot(owner.prepared.chainId()).orElse(null);
        } catch (TapstateException unavailable) {
            if (unavailable.code() != IoError.STORE_UNAVAILABLE) throw unavailable;
            owner.require();
            return null;
        }
    }

    private void maintainTail(Owner owner, MaintenanceSample sample,
            java.util.function.Consumer<io.tapstate.core.common.FailureFact> openingFailure) {
        if (sample != null && sample.failure() != null) throwFailure(sample.failure());
        var current = sample == null ? tailStores(owner) : sample.stores();
        var snapshot = sample == null ? retentionSnapshot(owner, current) : sample.snapshot();
        String chainId = owner.prepared.chainId();
        var original = owner.physical;
        try {
            ensureTail(owner, current, false, snapshot, openingFailure, false);
        } catch (RingNotOpenYet changedSelection) {
            resetRetentionBackoff(owner);
            return;
        }
        try {
            // An epoch change replaces the physical tail. Read the retention snapshot again for the new epoch.
            if (snapshot != null && owner.physical == original) {
                var effective = effectiveRetention(owner, current, snapshot, savedSources.get());
                runtime.retain(stores.scope(), chainId, owner.fence, owner::require, effective);
                recordRetentionSettled(owner, original, effective, sample == null ? -1 : sample.revision());
            } else {
                resetRetentionBackoff(owner);
                runtime.retain(stores.scope(), chainId, owner.fence, owner::require);
            }
        } catch (TapstateException unavailable) {
            resetRetentionBackoff(owner);
            if (unavailable.code()!=IoError.STORE_UNAVAILABLE) throw unavailable;
            // Cleanup can retry from the durable trim boundary; capture and ownership failures remain fatal.
            owner.require();
            LOG.warn("Retention for capture {} was deferred [{}]",owner.prepared.captureId(),unavailable.code().code());
        }
        reconcileReplicas(owner, savedSources.get());
    }

    private void reconcileReplicas(Owner owner, SavedSources configuredSources) {
        reconcileReplicas(owner, configuredSources, source -> true);
    }

    private void reconcileReplicas(Owner owner, SavedSources configuredSources, Predicate<SourceResource> allowed) {
        if (replicas == null || owner.physical == null || configuredSources == null || owner.configured == null) {
            return;
        }
        for (String id : replicaSources(owner)) {
            try {
                var saved = configuredSources.artifacts().get(id)
                        .filter(SourceResource.class::isInstance)
                        .map(SourceResource.class::cast)
                        .orElse(null);
                if (saved == null || !saved.srsEnabled() || !allowed.test(saved)) continue;
                var model = SourceDiscovery.matched(configuredSources.schemas().get(id), saved);
                if (model != null) {
                    var port = owner.configured.port(owner.config, stores.notes(), connectors, owner::require);
                    replicas.reconcile(saved, owner.prepared, owner.config, model, port, owner::require);
                }
            } catch (RuntimeException unavailable) {
                LOG.debug("Could not reconcile replicas for Source {}", id, unavailable);
            }
        }
    }

    private synchronized void recordRetentionSettled(Owner owner, Physical original,
            SrsConsumerStore.RetentionSnapshot snapshot, long revision) {
        if (owners.get(owner.prepared.captureId()) != owner || owner.physical != original
                || revision < 0 || owner.demandRevision != revision) {
            resetRetentionBackoffLocked(owner);
            return;
        }
        var policy = snapshot.policy();
        boolean backlog = policy != null && !policy.trimOnly()
                && runtime.expiryDelayNanos(stores.scope(), owner.prepared.chainId(), policy) == 0;
        if (!backlog && sameRetentionInput(owner.lastSettledSnapshot, snapshot) && owner.lastRetentionDemandRevision == revision) {
            owner.retentionBackoffNanos = Math.min(RETENTION_IDLE_MAX_NANOS, owner.retentionBackoffNanos * 2);
        } else {
            owner.lastSettledSnapshot = snapshot;
            owner.retentionBackoffNanos = RETENTION_IDLE_MIN_NANOS;
        }
        owner.lastRetentionDemandRevision = revision;
        owner.nextRetentionCheck = System.nanoTime() + owner.retentionBackoffNanos;
    }

    private static boolean sameRetentionInput(SrsConsumerStore.RetentionSnapshot previous,
            SrsConsumerStore.RetentionSnapshot current) {
        if (previous == null) return false;
        return previous.chain().epoch() == current.chain().epoch()
                && previous.chain().servingTables().equals(current.chain().servingTables())
                && previous.chain().requestedTables().equals(current.chain().requestedTables())
                && Objects.equals(previous.policy(), current.policy())
                && Objects.equals(previous.reclaimToken(), current.reclaimToken())
                && previous.consumers().equals(current.consumers());
    }

    private synchronized void resetRetentionBackoff(Owner owner) {
        resetRetentionBackoffLocked(owner);
    }

    private static void resetRetentionBackoffLocked(Owner owner) {
        owner.lastSettledSnapshot = null;
        owner.retentionBackoffNanos = RETENTION_IDLE_MIN_NANOS;
        owner.lastRetentionDemandRevision = -1;
        owner.nextRetentionCheck = 0;
    }

    private synchronized Set<String> replicaSources(Owner owner) {
        var sources = new HashSet<>(owner.sourceDemand.keySet());
        for (var execution : owner.sessions) {
            var session = sessions.get(execution);
            if (session == null || session.ended.get()) continue;
            session.sources.values().stream().filter(source -> source.shared && owner == source.owner)
                    .forEach(source -> sources.add(source.sourceId));
        }
        return sources;
    }

    private static SrsConsumerStore.RetentionSnapshot effectiveRetention(Owner owner, SrsStores stores,
            SrsConsumerStore.RetentionSnapshot snapshot, SavedSources configured) {
        var sources = Map.copyOf(owner.sourceDemand);
        if (sources.isEmpty()) return snapshot;
        var days = scopedRetentionDays(sources, snapshot, configured == null ? null : configured.artifacts());
        if (days.isEmpty()) {
            return new SrsConsumerStore.RetentionSnapshot(snapshot.chain(), snapshot.consumers(), null, snapshot.reclaimToken());
        }
        var effective = days.orElseThrow();
        if (effective.isEmpty()) return snapshot;
        var policy = snapshot.policy();
        if (policy == null || policy.trimOnly() || !effective.equals(policy.daysByTable())) {
            long revision = policy == null ? 0 : policy.revision();
            policy = stores.chains().setRetentionPolicy(owner.prepared.chainId(), revision, effective, false, owner.fence).orElse(null);
        }
        return new SrsConsumerStore.RetentionSnapshot(snapshot.chain(), snapshot.consumers(), policy, snapshot.reclaimToken());
    }
    static Optional<Map<String, Integer>> scopedRetentionDays(Map<String, SourceLogDemand> sources,
            SrsConsumerStore.RetentionSnapshot snapshot, ArtifactStore artifacts) {
        var pipelineIds = snapshot.consumers().stream().map(consumer -> consumer.membership().context().key().pipelineId())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        var pipelines = artifacts == null || pipelineIds.isEmpty() ? Map.<String, Resource>of() : artifacts.getAll(pipelineIds);
        Function<SrsConsumerStore.RetentionConsumer, String> sourceId = artifacts == null
                ? consumer -> consumer.membership().context().key().sourceId()
                : consumer -> retainedRetentionSourceId(consumer, sources, pipelines);
        if (snapshot.consumers().stream().anyMatch(consumer -> !coveredByDemand(consumer, sources, sourceId))) {
            return Optional.empty();
        }
        var effective = new TreeMap<String, Integer>();
        var serving = snapshot.chain().servingTables();
        var unknown = new HashSet<String>();
        for (var demand : sources.values()) {
            if (demand.retentionDays() == null) {
                unknown.addAll(demand.tables());
                continue;
            }
            for (String table : demand.tables()) {
                if (serving.contains(table)) effective.merge(table, demand.retentionDays(), Math::max);
            }
        }
        // An unknown duration could exceed every known demand on the same table.
        effective.keySet().removeAll(unknown);
        return effective.isEmpty() && !unknown.isEmpty() ? Optional.empty() : Optional.of(effective);
    }

    private static boolean coveredByDemand(SrsConsumerStore.RetentionConsumer consumer,
            Map<String, SourceLogDemand> sources, Function<SrsConsumerStore.RetentionConsumer, String> sourceId) {
        var member = consumer.membership();
        String id = sourceId.apply(consumer);
        var source = id == null ? null : sources.get(id);
        return source != null && source.tables().containsAll(member.tables());
    }

    private static String retainedRetentionSourceId(SrsConsumerStore.RetentionConsumer consumer,
            Map<String, SourceLogDemand> sources, Map<String, Resource> pipelines) {
        var identity = consumer.membership().sourceIdentity();
        if (identity != null) {
            var demand = sources.get(identity.sourceId());
            return demand != null && identity.incarnation().equals(demand.sourceIncarnation()) ? identity.sourceId() : null;
        }
        var retained = consumer.source();
        if (retained == null) return null;
        var key = consumer.membership().context().key();
        if (pipelines.get(key.pipelineId()) instanceof PipelineResource pipeline
                && CanonicalHash.of(pipeline).equals(retained.pipelineHash())) {
            // Only the original definition proves the alias after a saved Source setting changes.
            return retentionSourceId(key, pipelines);
        }
        var matching = sources.entrySet().stream().filter(entry -> retained.sourceHash().equals(entry.getValue().sourceHash()))
                .map(Map.Entry::getKey).limit(2).toList();
        return matching.size() == 1 ? matching.getFirst() : null;
    }

    static String retentionSourceId(SrsConsumerKey key, Map<String, Resource> pipelines) {
        if (pipelines.get(key.pipelineId()) instanceof PipelineResource pipeline) {
            return pipeline.sources().stream().filter(ref -> ref.binding().equals(key.sourceId()))
                    .map(SourceRef::id).findFirst().orElse(null);
        }
        return null;
    }

    private static void throwFailure(Throwable failure){if(failure instanceof RuntimeException runtime)throw runtime;if(failure instanceof Error error)throw error;throw new IllegalStateException("capture failed",failure);}
    private static boolean duringHandoff(Owner owner, Throwable failure) {
        return owner.handingOff && failure instanceof TapstateException coded
                && coded.code() == IoError.PIPELINE_INTENT_FENCED;
    }

    private void lost(Owner owner) {
        owner.handingOff = owner.prepared.mode() == CapturePreparation.Mode.SHARED_SRS;
        owner.ended.set(true);
        CompletableFuture<Void> attempt;
        synchronized (this) {
            if (hostClosing || owners.get(owner.prepared.captureId()) != owner || owner.stopping) return;
            attempt = reserveOwnerOperation(owner);
        }
        try { finishLost(owner); }
        finally { finishOwnerOperation(owner, attempt); }
    }

    private void finishLost(Owner owner) {
        List<CaptureRun> privateRuns = new ArrayList<>();
        synchronized (this) {
            if (owners.get(owner.prepared.captureId()) != owner) return;
            for (var session : sessions.values()) for (var source : session.sources.values()) {
                if (source.owner == owner && !source.shared) {
                    session.failure.compareAndSet(null, new io.tapstate.core.common.FailureFact(refused()));
                    if (source.run != null) privateRuns.add(source.run);
                }
            }
        }
        Throwable failure = null;
        if (owner.physical != null) {
            owner.physical.close();
            owner.physical = null;
        }
        for (CaptureRun run : privateRuns) failure = cleanup(failure, () -> runtime.stopSnapshot(run));
        rethrow(failure);
        // An exited owner's release remains retryable even when its renewer closed on loss.
        owner.release();
        synchronized (this) {
            for (var session : sessions.values()) for (var source : session.sources.values()) {
                if (source.owner == owner && source.shared) {
                    source.owner = null;
                    source.foreign = owner.fence;
                }
            }
            owners.remove(owner.prepared.captureId(), owner);
        }
    }
    private void stop(Session session) {
        stop(session, null);
    }

    private void stop(Session session, Long shutdownDeadline) {
        if (!tryStop(session, shutdownDeadline, true)) throw refused();
    }

    private boolean tryStop(Session session, Long shutdownDeadline, boolean waitForOpening) {
        CompletableFuture<Void> opening = null;
        synchronized (this) {
            if (session.starting && session.handoffFinished != null) {
                session.ended.set(true);
                if (session.readers != null) session.readers.cancel();
                opening = session.handoffFinished;
            }
        }
        if (opening != null) {
            if (!waitForOpening) return false;
            ShutdownAwait.future(opening, shutdownDeadline == null ? ShutdownAwait.deadline() : shutdownDeadline);
        }
        synchronized (this) {
            if (sessions.get(session.original) != session) return true;
            if (session.starting || session.stopping) return false;
            session.stopping = true;
            session.ended.set(true);
        }
        try {
            stopSessionIo(session);
            Set<Owner> originalOwners;
            synchronized (this) {
                originalOwners = Collections.newSetFromMap(new IdentityHashMap<Owner,Boolean>());
                session.sources.values().forEach(source -> { if (source.owner != null) originalOwners.add(source.owner); });
            }
            for (var owner : originalOwners) detachAndRetire(session, owner, shutdownDeadline);
            synchronized (this) { forgetSession(session); }
            return true;
        } finally {
            synchronized (this) { session.stopping = false; }
        }
    }

    private void stopSessionIo(Session session) {
        Throwable first = null;
        stores.boundedLoads().forget(session.original);
        if (session.readers != null) first = cleanup(first, session.readers::close);
        for (var source : session.sources.values()) {
            if (source.run != null) first = cleanup(first, () -> runtime.stopSnapshot(source.run));
            if (source.guard != null) first = cleanup(first, () -> runtime.stopOpenings(source.guard));
            if (source.retainedPort instanceof AutoCloseable port) first = cleanup(first, () -> {
                try { port.close(); }
                catch (RuntimeException failure) { throw failure; }
                catch (Exception failure) { throw StorageRuntime.unavailable(); }
            });
            if (session.bindings != null)
                first = cleanup(first, () -> buffer.release(PipelineCaptureBindings.bufferKey(session.original,source.id)));
        }
        rethrow(first);
    }

    private void detachAndRetire(Session session, Owner owner, Long shutdownDeadline) {
        CompletableFuture<Void> retirement;
        for (;;) {
            CompletableFuture<Void> preceding;
            synchronized (this) {
                if (owners.get(owner.prepared.captureId()) != owner) return;
                if (owner.sessions.remove(session.original)) owner.demandRevision++;
                if (!owner.sessions.isEmpty()) return;
                preceding = owner.operationAttempt;
                if (preceding == null) {
                    retirement = reserveOwnerOperation(owner);
                    break;
                }
            }
            if (shutdownDeadline == null) waitForOwner(preceding);
            else ShutdownAwait.future(preceding, shutdownDeadline);
        }
        try {
            try {
                if (!owner.ended.get()) {
                    var physical = owner.physical;
                    // Keep this session available to retry any unfinished close from its opening.
                    if (physical != null && physical.awaitingPhysicalExit()) {
                        physical.close();
                        owner.physical = null;
                    }
                    if (needed(owner)) return;
                }
            } catch (TapstateException fenced) {
                // Handoff may end this exact shared owner while Stop holds its retirement reservation.
                if (!owner.ended.get() || !duringHandoff(owner, fenced)) throw fenced;
            }
            if (owner.retireToTrim && !owner.ended.get()) {
                retireMaintainedOwner(owner);
                return;
            }
            owner.finishCheckpointingForRetirement();
            owner.ended.set(true);
            owner.release();
            synchronized (this) { owners.remove(owner.prepared.captureId(), owner); }
        } finally { finishOwnerOperation(owner, retirement); }
    }

    private static void waitForOwner(CompletableFuture<Void> attempt) {
        try { attempt.get(); }
        catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw StorageRuntime.unavailable();
        } catch (ExecutionException failed) { throwFailure(failed.getCause()); }
    }

    private static Throwable cleanup(Throwable first,Runnable cleanup) {
        try { cleanup.run(); }
        catch(RuntimeException|Error failure) {
            if(first==null)return failure;
            if(first!=failure)first.addSuppressed(failure);
        }
        return first;
    }
    private static void rethrow(Throwable failure) {
        if(failure instanceof RuntimeException runtime)throw runtime;
        if(failure instanceof Error error)throw error;
    }
    private static StartFrom readStart(PipelineResource pipeline, SourceRef reference) {
        return StartFrom.parse(io.tapstate.core.model.StartFromResolution.resolveRaw(pipeline, reference));
    }
    static CaptureStart sourceStart(PipelineResource pipeline) {
        return sourceStart(pipeline, null);
    }
    static CaptureStart sourceStart(PipelineResource pipeline, SourceRef reference) {
        var start=readStart(pipeline, reference);
        return switch(start) {
            case StartFrom.Earliest ignored -> CaptureStart.earliest();
            case StartFrom.Latest ignored -> CaptureStart.present();
            case StartFrom.At at -> CaptureStart.at(at.instant());
        };
    }
    private void requireSessionLocal(Session session) {active();if(session.ended.get())throw refused();execution.authorization().requireLocal(session.original);}
    private void requireSession(Session session) { active(); if(session.ended.get())throw refused(); requirePipeline(session.original); }
    private void requirePipeline(ExecutionFence original) { active(); if(!claim(original).equals(execution.authorization().require(original)))throw refused(); }
    private void active() { execution.active().run(); if(closed.get())throw refused(); }
    private static WorkloadClaimFence claim(ExecutionFence original) {
        return new WorkloadClaimFence(new WorkloadClaimKey(original.scope().clusterId(),WorkloadClaimType.PIPELINE_ACTUATION,original.pipelineId()),
                new WorkloadOwner(original.ownerNodeId(),original.ownerBootId()),original.claimGeneration(),original.executionGeneration(),original.topologyRevision());
    }
    private static CacheBusinessScope business(PipelineIntentScope scope) { return new CacheBusinessScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation()); }
    private static TapstateException refused() { return new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null); }
    @Override public void close() { closeHost(null); }

    void closeForOrderlyStop(long deadline) { closeHost(deadline); }

    private void closeHost(Long orderlyDeadline) {
        synchronized (hostShutdown) {
            List<CompletableFuture<Void>> active;
            synchronized (this) {
                hostClosing = true;
                maintenance.shutdownNow();
                ownerOperations.shutdown();
                active = owners.values().stream().map(owner -> owner.operationAttempt).filter(Objects::nonNull).toList();
            }
            long deadline = orderlyDeadline == null ? ShutdownAwait.deadline() : orderlyDeadline;
            var readers = orderlyDeadline == null ? null : hostShutdownReaders;
            ShutdownAwait.executor(ownerOperations, deadline);
            for (var attempt : active) ShutdownAwait.future(attempt, deadline);
            try {
                if (readers != null) {
                    var failure = cleanup(null, () -> {
                        readers.setDrainDeadline(deadline);
                        pendingHostDrain = readers.drain();
                        ShutdownAwait.future(pendingHostDrain, deadline);
                    });
                    // A deadline requests cancellation but cannot establish physical exit or release a claim.
                    if (failure != null) rethrow(cleanup(failure, () -> readers.stop(deadline)));
                } else if (pendingHostDrain != null) {
                    ShutdownAwait.future(pendingHostDrain, deadline);
                }
                pendingHostDrain = null;
                closeRetained(deadline, readers);
            } finally {
                if (hostShutdownReaders != null) hostShutdownReaders.setCloseDeadline(null);
            }
        }
    }

    private void closeRetained(long deadline, PdkCapturePort.HostShutdown readers) {
        List<Owner> capturedOwners;
        List<Session> capturedSessions;
        synchronized (this) {
            capturedOwners = List.copyOf(owners.values());
            capturedSessions = List.copyOf(sessions.values());
        }
        Throwable first = null;
        if (!closed.get()) {
            for (var owner : capturedOwners)
                first = cleanup(first, () -> withShutdownOwner(owner, deadline, owner::finishCheckpointingForRetirement));
        }
        // Start independent source stops together. Each tail still waits for its own physical exit.
        if (readers != null) first = cleanup(first, () -> readers.stop(deadline));
        else if (hostShutdownReaders != null) hostShutdownReaders.setCloseDeadline(deadline);
        closed.set(true);
        capturedOwners.forEach(owner -> owner.ended.set(true));
        for (var session : capturedSessions) first = cleanup(first, () -> stop(session, deadline));
        for (var owner : capturedOwners) {
            first = cleanup(first, () -> withShutdownOwner(owner, deadline, () -> {
                synchronized (this) {
                    if (sessions.values().stream().anyMatch(session -> session.sources.values().stream()
                            .anyMatch(source -> source.owner == owner))) return;
                }
                retireMaintainedOwner(owner);
            }));
        }
        rethrow(first);
    }

    private void withShutdownOwner(Owner owner, long deadline, Runnable operation) {
        CompletableFuture<Void> reservation;
        for (;;) {
            CompletableFuture<Void> preceding;
            synchronized (this) {
                if (owners.get(owner.prepared.captureId()) != owner) return;
                preceding = owner.operationAttempt;
                if (preceding == null) {
                    reservation = reserveOwnerOperation(owner);
                    break;
                }
            }
            ShutdownAwait.future(preceding, deadline);
        }
        try { operation.run(); }
        finally { finishOwnerOperation(owner, reservation); }
    }
}
