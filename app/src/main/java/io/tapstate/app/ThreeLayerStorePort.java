package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.control.core.PipelineObservationQueryService.SnapshotObservation;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.core.lifecycle.*;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.concurrent.atomic.AtomicReference;

/** A fixed admitted cache owner; ordinary queries never acquire permission for unscoped runtime writes. */
final class ThreeLayerStorePort implements StorePort {
    private static final String PIPELINE_PARAM = "pipeline";
    private final boolean trackRunAttempts;
    private final MongoConfigurationDomain configuration;
    private final StorageRuntime.Bound bound;
    private final PipelineConvergencePass pass;
    private final PrepareStart prepare;
    private final Control control;
    private final boolean deferFirstStart;
    private SrsStores metadataStores;
    private synchronized SrsStores metadataStores(){
        active();if(metadataStores==null)metadataStores=bound.cache().srs(business(),this::active);return metadataStores;
    }

    NativeSrsReplicaTable replicaTables(com.hazelcast.core.HazelcastInstance member,
            io.tapstate.adapters.pdk.PdkCapturePort source, io.tapstate.adapters.pdk.PdkSinkPort target) {
        active();
        var scope = business();
        return new NativeSrsReplicaTable(member, bound.cache().runtimeSrs(scope, this::active),
                bound.cache().srsReplicaControls(scope, this::active), source, target);
    }

    void requireCompatibleJoin(PipelineIntentScope scope, io.tapstate.core.model.PipelineResource pipeline) {
        if (pipeline.transforms() != null && pipeline.transforms().stream().anyMatch(step ->
                step instanceof io.tapstate.core.model.Step.Use || step instanceof io.tapstate.core.model.Step.Inline inline
                        && inline.body() instanceof io.tapstate.core.model.TransformBody.Join)) {
            bound.cache().requireCompatibleJoin(scope, this::active);
        }
    }

    void requireInitialJoinExport(String pipeline) {
        active();
        if (control == null || control.models() == null || control.scope().stateGeneration() != 1
                || configuration.intents().load(pipeline).isPresent()
                || configuration.cacheRecoveries().read(pipeline).isPresent()
                || draftAuthoringScope(pipeline).filter(control.scope()::equals).isEmpty()
                || configuration.bindings().cachePreparation().filter(binding -> business().equals(binding.businessScope())).isEmpty())
            throw refused();
    }

    io.tapstate.adapters.mongostore.MongoJoinResultStore requestJoinTarget(String step, String destination,
            io.tapstate.adapters.mongostore.JoinTargetAllocation authority) {
        active();
        if (control == null) throw refused();
        if (control.models() != null) {
            // Keep the local authoring guard for model reads. Recheck stopped intent and the
            // same generation at the storage transaction boundaries, including callback retries.
            return bound.cache().unpreparedJoinApplication(control.models(), control.claim(), step, destination,
                    authority, () -> {
                        active();
                        if (draftAuthoringScope(control.scope().pipelineId()).filter(control.scope()::equals).isEmpty())
                            throw refused();
                    });
        }
        return bound.cache().joinResults(control.scope(), control.claim(), step, destination, authority, this::active);
    }

    private String joinPublicKey;

    void joinPublicKey(String value) {
        joinPublicKey = value;
        bound.cache().joinTrust(id -> NativeJoinTargetApplications.verificationKey(value, id));
    }

    boolean signedJoins() { return joinPublicKey != null && !joinPublicKey.isBlank(); }

    boolean firstJoinAllocation(PipelineIntentScope scope, String step, String contract) {
        return bound.cache().checkJoinAllocation(scope, step, contract, this::active);
    }

    void publishJoinReplacement(PipelineConvergencePass pass, WorkloadClaimFence claim, String step,
            Map<String, String> contracts, java.util.Set<String> append, StoreBackedDagSource.TargetPreparations targets,
            io.tapstate.core.model.ServeBlock serve) {
        var guard = pass.guardOriginal(claim);
        guard.run();
        bound.cache().publishJoinReplacement(pass.scope(), claim, guard, step, contracts, append,
                targets.inputs, targets.models, SinkPreparationStore.MatchLayout.of(serve));
        guard.run();
    }

    boolean hasJoinTarget(PipelineConvergencePass original) {
        original.requirePipeline(original.scope().pipelineId());
        return bound.cache().hasJoinTarget(original.scope(), original.guardOriginal(original.claim()));
    }

    /** Diagnose a missing or stale allocation before opening capture. The actual writer
     * rechecks the statement against its original execution and consumes it only at admission. */
    boolean requireSubmittedJoin(PipelineConvergencePass original, String step, String contract) {
        var claim = original.claim();
        var key = NativeJoinTargetApplications.verificationKey(joinPublicKey, original.scope().pipelineId());
        return bound.cache().submittedJoinTarget(original.scope(), claim, step, contract, key,
                original.guardOriginal(claim)).challenge().previous() == null;
    }

    Optional<JoinReplicaPreparation.Authorized> prepareJoinReplica(String step, io.tapstate.core.sql.JoinPlan plan,
            Map<String, JoinReplicaPreparation.Input> inputs, JoinReplicaPreparation.Target target, Runnable guard) {
        var run = inputs.get(plan.factSource().name()).binding().run();
        if (!business().equals(run.cacheScope())) throw refused();
        var key = NativeJoinTargetApplications.verificationKey(joinPublicKey, run.scope().pipelineId());
        var replicas = srsReplicas.get();
        if (replicas == null) throw refused();
        return JoinReplicaPreparation.submitted(bound.cache(), configuration.srsReplicaSettings(), step, plan,
                inputs, target, key, replicas::requireHealthy, () -> { active(); guard.run(); });
    }

    SrsReplicaLookup replicaLookup() {
        active();
        return bound.cache().srsReplicaLookup(business(), this::active);
    }
    Map<String, String> nestCaptureBindings(PipelineIntentScope scope) {
        active();
        var result = new java.util.LinkedHashMap<String, String>();
        configuration.intents().connectorBindings().load(scope).ifPresent(bindings -> {
            for (var binding : bindings.effective()) {
                if (binding.purpose() == io.tapstate.core.model.PipelineNode.Purpose.CAPTURE && binding.captureId() != null) result.put(binding.nodeId(), binding.captureId());
            }
        });
        return result;
    }

    Map<SrsReplicaSettingsStore.Identity, SrsReplicaSettingsStore.Settings> replicaSettings(
            List<SrsReplicaSettingsStore.Identity> identities) {
        active();
        return configuration.srsReplicaSettings().getAll(identities);
    }

    private record Control(PipelineIntentScope scope, WorkloadClaimFence claim, Runnable active,
            MongoConfigurationDomain.AuthoringModels models) {}

    @FunctionalInterface interface PrepareStart {
        void prepare(PipelineIntentScope scope, long intentRevision, PipelinePreparationInputs inputs);
    }

    ThreeLayerStorePort(MongoConfigurationDomain configuration, StorageRuntime.Bound bound,
            Consumer<PipelineIntentScope> prepare) {
        this(configuration, bound, prepare, (scope, ignored) -> prepare.accept(scope));
    }
    ThreeLayerStorePort(MongoConfigurationDomain configuration, StorageRuntime.Bound bound,
            Consumer<PipelineIntentScope> prepare, BiConsumer<PipelineIntentScope, PipelinePreparationInputs> prepareCaptured) {
        this(configuration, bound, prepare, prepareCaptured, false);
    }
    ThreeLayerStorePort(MongoConfigurationDomain configuration, StorageRuntime.Bound bound,
            Consumer<PipelineIntentScope> prepare, BiConsumer<PipelineIntentScope, PipelinePreparationInputs> prepareCaptured,
            boolean deferFirstStart) {
        this(configuration, bound, (scope, revision, inputs) -> {
            if (inputs == null) prepare.accept(scope);
            else prepareCaptured.accept(scope, inputs);
        }, null, null, deferFirstStart, false);
    }

    ThreeLayerStorePort(MongoConfigurationDomain configuration, StorageRuntime.Bound bound, PrepareStart prepare) {
        this(configuration, bound, prepare, false);
    }

    ThreeLayerStorePort(MongoConfigurationDomain configuration, StorageRuntime.Bound bound, PrepareStart prepare,
            boolean trackRunAttempts) {
        this(configuration, bound, prepare, null, null, true, trackRunAttempts);
    }

    private ThreeLayerStorePort(MongoConfigurationDomain configuration, StorageRuntime.Bound bound,
            PrepareStart prepare, PipelineConvergencePass pass, Control control, boolean deferFirstStart,
            boolean trackRunAttempts) {
        this.configuration = Objects.requireNonNull(configuration); this.bound = Objects.requireNonNull(bound);
        this.prepare = Objects.requireNonNull(prepare);
        this.pass = pass; this.control = control; this.deferFirstStart = deferFirstStart;
        this.trackRunAttempts = trackRunAttempts;
        bound.requireBusiness();
    }
    ThreeLayerStorePort forPass(PipelineConvergencePass original) {
        original.requirePipeline(original.scope().pipelineId());
        if (!business().equals(new CacheBusinessScope(original.scope().clusterId(), original.scope().bindingVersion(),
                original.scope().cacheIncarnation()))) throw refused();
        return new ThreeLayerStorePort(configuration, bound, prepare, original, null, false, false);
    }
    ThreeLayerStorePort forControl(PipelineIntentScope scope, WorkloadClaimFence claim, Runnable guard) {
        Objects.requireNonNull(guard).run();
        if (!scope.equals(scope(scope.pipelineId())) || claim.key().type() != WorkloadClaimType.PIPELINE_ACTUATION
                || !claim.key().resourceId().equals(scope.pipelineId()) || !claim.key().clusterId().equals(scope.clusterId())) throw refused();
        return new ThreeLayerStorePort(configuration, bound, prepare, null, new Control(scope, claim, guard, null), false, false);
    }
    ThreeLayerStorePort forUnpreparedControl(MongoConfigurationDomain.AuthoringModels models, WorkloadClaimFence node, Runnable guard) {
        var scope = models.scope();
        Objects.requireNonNull(guard).run();
        if (!scope.equals(scope(scope.pipelineId())) || node.key().type() != WorkloadClaimType.NODE_SESSION
                || !node.key().clusterId().equals(scope.clusterId())) throw refused();
        return new ThreeLayerStorePort(configuration, bound, prepare, null, new Control(scope, node, guard, models), false, false);
    }
    private void active() {
        bound.requireBusiness();
        if (pass != null) pass.requirePipeline(pass.scope().pipelineId());
        if (control != null) control.active().run();
    }
    CacheBusinessScope business() { return bound.preparation().businessScope(); }

    boolean isUnstartedClearSuccessor() {
        if (pass == null) throw refused();
        return configuration.rebuilds().guardedBy(this::active).isUnstartedClearSuccessor(pass.intent());
    }

    void requirePublishedGeneration(String pipelineId, long generation) {
        bound.requireBusiness();
        if (control == null || !control.scope().pipelineId().equals(pipelineId)
                || control.scope().stateGeneration() != generation) throw refused();
    }

    /** For an unprepared publication, existence, generation and intent share one CONFIG snapshot. */
    Optional<PipelineIntentScope> draftAuthoringScope(String pipelineId) {
        bound.requireBusiness();
        var header = configuration.pipelineDisplayHeaders(List.of(pipelineId), true).get(pipelineId);
        if (header == null || header.recovering()
                || header.preparation().phase() != PipelinePreparation.Phase.UNASSIGNED) return Optional.empty();
        var scope = activeScope(pipelineId, header.mapping());
        if (header.intentFailure().isPresent()) throw header.intentFailure().orElseThrow();
        var desired = header.desired().orElse(null);
        if (desired != null && !io.tapstate.control.core.LivePipelines.isAtRest(null, desired)) {
            throw new TapstateException(ActuationError.SCHEMA_SYNC_WHILE_RUNNING,
                    Map.of(PIPELINE_PARAM, scope.pipelineId(), "state", PipelineState.NEW.name(),
                            "desired", desired.targetState().name()), null);
        }
        return Optional.of(scope);
    }
    Runnable readingGuard(String pipeline) {
        return planningScope(pipeline).verify();
    }
    record PlanningScope(PipelineIntentScope scope, Runnable verify) {}
    PlanningScope planningScope(String pipeline) {
        active();long revision=configuration.configurationRevision();var original=scope(pipeline);
        return new PlanningScope(original,
                () -> {active();if(revision!=configuration.configurationRevision() || !original.equals(scope(pipeline)))throw refused();});
    }
    PlanningScope planningScope(PipelineIntentScope original) {
        active();
        if (!business().equals(new CacheBusinessScope(original.clusterId(), original.bindingVersion(), original.cacheIncarnation())))
            throw refused();
        return new PlanningScope(original, this::active);
    }

    long observationRevision() {
        active();
        return configuration.configurationRevision();
    }

    void verifySinkObservation(PipelineIntentScope original, long revision, Runnable verifyDependencies) {
        long current = observationRevision();
        if (!original.equals(scope(original.pipelineId()))) throw refused();
        if (current == revision) return;
        verifyDependencies.run();
        if (configuration.bindings().cachePreparation().filter(binding -> business().equals(binding.businessScope())).isEmpty()
                || current != observationRevision() || !original.equals(scope(original.pipelineId()))) throw refused();
    }

    SchemaStore startSchemas() {
        active();
        return bound.cache().admittedStartSchemas(business(), this::active);
    }

    Optional<SourceCaptureResolution> sharedReading(io.tapstate.core.model.PipelineResource pipeline,
            io.tapstate.core.model.SourceResource source,SourceCaptureResolution canonical,boolean requireAttachment) {
        return sharedReading(pipeline, source, canonical, requireAttachment,
                this::metadataStores, true);
    }

    boolean cdcStartAdmissionEnabled() {
        active();
        return configuration.startAdmissionEnabled();
    }

    io.tapstate.spi.store.RequiredNoteStore startPlanningNotes() {
        active();
        return configuration.requiredNotes().guardedBy(this::active);
    }

    Optional<DirectChannelProgress> startPlanningDirect(DirectChannelPreparation original) {
        active();
        return startHasNoPreparedReader(original.context().scope()) ? Optional.empty()
                : Optional.of(bound.cache().directChannels(business(), this::active).load(original.context()));
    }

    Optional<io.tapstate.adapters.pdk.ConnectorNoteScopes> startPlanningDirectNotes(
            PipelineIntentScope scope, SourceCaptureResolution selection, String artifactHash) {
        var binding = captureBinding(scope, selection);
        if (binding == null || binding.chainId() != null || !binding.sha256().equals(artifactHash)
                || !selection.config().connectorId().equals(binding.connectorId())) return Optional.empty();
        var notes = startPlanningNotes();
        var global = notes.open(startGlobalNotes(scope));
        return Optional.of(io.tapstate.adapters.pdk.ConnectorNoteScopes.forBoundRun(notes,
                io.tapstate.adapters.pdk.ConnectorStateNamespace.of(
                        new io.tapstate.core.model.PipelineNode(scope.pipelineId(), selection.sourceId()),
                        io.tapstate.core.model.PipelineNode.Purpose.CAPTURE),
                binding.notes(), global, this::active));
    }

    static io.tapstate.spi.store.RequiredNoteOwner startGlobalNotes(PipelineIntentScope scope) {
        return new io.tapstate.spi.store.RequiredNoteOwner(scope.bindingVersion(), "pdk.global-state",
                io.tapstate.spi.store.RequiredNoteOwner.Kind.GLOBAL, scope.clusterId(), 0);
    }

    boolean startHasNoPreparedReader(PipelineIntentScope scope) {
        active();
        var facts = configuration.preparations().read(scope.pipelineId()).orElseThrow(ThreeLayerStorePort::refused);
        return facts.scope() == null && facts.stateGeneration() == scope.stateGeneration()
                && facts.phase() == PipelinePreparation.Phase.UNASSIGNED;
    }

    SrsStores startPlanningSrs() {
        active();
        return bound.cache().startPlanningSrs(business(), this::active);
    }

    Optional<SourceCaptureResolution> sharedReadingForStart(io.tapstate.core.model.PipelineResource pipeline,
            io.tapstate.core.model.SourceResource source, SourceCaptureResolution canonical, Supplier<SrsStores> stores) {
        return sharedReading(pipeline, source, canonical.forNativeScope(pipeline, source), true, stores, false);
    }

    boolean sharedStartSource(io.tapstate.core.model.PipelineResource pipeline, io.tapstate.core.model.SourceResource source) {
        return sharedStartSource(pipeline, pipeline.sourceReference(source.id()));
    }

    boolean sharedStartSource(io.tapstate.core.model.PipelineResource pipeline, io.tapstate.core.model.SourceRef reference) {
        return !(reference instanceof io.tapstate.core.model.SourceRef.Spec spec && !spec.srs())
                && (pipeline.settings() == null || pipeline.settings().readMode() != io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY);
    }

    Optional<ArtifactStore.ReadableInventory> startPlanningInventory(io.tapstate.core.model.PipelineResource pipeline) {
        active();
        var captured = configuration.startPlanningInventory(pipeline, business());
        active();
        return captured;
    }

    Optional<SourceCaptureResolution> startPlanningDescriptor(PipelineIntentScope original,
            io.tapstate.core.model.PipelineResource pipeline, io.tapstate.core.model.SourceResource source,
            SourceCaptureResolution canonical) {
        active();
        if (!sharedStartSource(pipeline, pipeline.sourceReference(canonical.sourceId()))) return Optional.of(canonical);
        var isolated = canonical.forNativeScope(pipeline, source);
        return sharedDescriptor(original, source, isolated,
                id -> configuration.startPlanningCapture(original, business(), id), this::startPlanningSrs)
                .map(fixed -> isolated.onPhysicalChain(isolated.chainId().value(), fixed.chainId()));
    }

    Optional<String> sharedCaptureForTopology(io.tapstate.core.model.PipelineResource pipeline,
            io.tapstate.core.model.SourceResource source, SourceCaptureResolution canonical) {
        if (unprepared(pipeline.id())) return Optional.empty();
        return sharedDescriptor(scope(pipeline.id()), source, canonical,
                id -> configuration.capturePreparations().read(business(), id), this::metadataStores)
                .map(CapturePreparation::captureId);
    }

    private Optional<LegacySharedCapture.Retained> retainedShared(PipelineIntentScope scope, String sourceId,
            SourceCaptureResolution canonical,
            java.util.function.Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers) {
        return LegacySharedCapture.retained(scope, canonical, read, consumers, this::startPlanningNotes,
                () -> configuration.cacheRecoveries().readForCaptureStartup(scope.pipelineId())
                        .filter(recovery -> recovery.targetScope().equals(scope)).isPresent(),
                () -> configuration.retainedCaptureSourceBinding(sourceId).map(SourceBindingSnapshot::identity));
    }

    record StartArtifact(String hash, LegacySharedCapture.Retained retained) {}

    Optional<DirectChannelPreparation> retainedDirectRoute(PipelineIntentScope scope, String binding) {
        active();
        return bound.cache().retainedSourceRoutes(scope, this::active).directChannels().stream()
                .filter(channel -> binding.equals(channel.context().sourceId())).findFirst();
    }

    Optional<StartArtifact> startRetainedArtifact(PipelineIntentScope scope, SourceCaptureResolution selected,
            SourceCaptureResolution canonical, io.tapstate.core.model.SourceRef reference,
            io.tapstate.adapters.pdk.LocalConnectorArtifacts local) {
        active();
        var previous = retainedShared(scope, reference.id(), canonical,
                capture -> configuration.startPlanningCapture(scope, business(), capture),
                () -> startPlanningSrs().consumers());
        String chain = previous.map(value -> value.preparation().canonicalChainId()).orElse(canonical.chainId().value());
        var retained = previous.or(() -> configuration.startPlanningCapture(scope, business(),
                        io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain))
                .filter(prepared -> chain.equals(prepared.canonicalChainId()))
                .flatMap(prepared -> LegacySharedCapture.attached(scope, canonical, prepared,
                        () -> startPlanningSrs().consumers())));
        if (retained.isEmpty() || !selected.chainId().value().equals(retained.orElseThrow().preparation().chainId()))
            return Optional.empty();
        var notes = startPlanningNotes();
        var owner = PipelineConnectorExecutions.chainOwner(scope, chain);
        var config = selected.config();
        return notes.originIfPresent(notes.open(owner)).filter(origin -> {
            var artifact = local.resolve(config.connectorId(), origin.artifactHash());
            if (!origin.artifactHash().equals(artifact.contentHash())) return false;
            var authored = LegacySharedCapture.authored(canonical, chain, origin, artifact, reference.nodeConfig());
            return io.tapstate.adapters.pdk.ConnectorNoteOrigin.matches(origin, config.connectorId(),
                    artifact.contentHash(), config.settings(), authored ? reference.nodeConfig() : canonical.config().nodeConfig());
        })
                .map(origin -> new StartArtifact(origin.artifactHash(), retained.orElseThrow()));
    }

    boolean startReadsSameCapture(PipelineIntentScope scope, SourceCaptureResolution selected,
            SourceCaptureResolution canonical, String artifactHash) {
        active();
        var binding = captureBinding(scope, selected);
        if (binding != null) {
            return artifactHash.equals(binding.sha256()) && selected.config().connectorId().equals(binding.connectorId())
                    && selected.chainId().value().equals(binding.chainId());
        }
        String canonicalChain = canonical.chainId().value();
        var capture = io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(canonicalChain);
        var preparation = configuration.startPlanningCapture(scope, business(), capture);
        if (preparation.isEmpty() || !canonicalChain.equals(preparation.orElseThrow().canonicalChainId())
                || !selected.chainId().value().equals(preparation.orElseThrow().chainId())) return false;
        var notes = startPlanningNotes();
        var owner = new io.tapstate.spi.store.RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + canonicalChain,
                io.tapstate.spi.store.RequiredNoteOwner.Kind.CHAIN, canonicalChain, 0);
        return notes.originIfPresent(notes.open(owner)).filter(origin ->
                io.tapstate.adapters.pdk.ConnectorNoteOrigin.matches(origin, selected.config().connectorId(),
                        artifactHash, selected.config().settings(), selected.config().nodeConfig())).isPresent();
    }

    ConnectorRunBindings.Binding captureBinding(PipelineIntentScope scope, SourceCaptureResolution canonical) {
        return configuration.intents().connectorBindings().load(scope)
                .flatMap(value -> value.find(canonical.sourceId(), io.tapstate.core.model.PipelineNode.Purpose.CAPTURE)).orElse(null);
    }

    private static String captureId(ConnectorRunBindings.Binding binding, SourceCaptureResolution canonical) {
        if (binding == null) return io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(canonical.chainId().value());
        if (binding.captureId() == null) throw refused();
        return binding.captureId();
    }

    private Optional<CapturePreparation> sharedDescriptor(PipelineIntentScope original,
            io.tapstate.core.model.SourceResource source, SourceCaptureResolution canonical,
            java.util.function.Function<String, Optional<CapturePreparation>> read, Supplier<SrsStores> stores) {
        return sharedDescriptor(original, source, canonical, captureBinding(original, canonical), read, stores);
    }

    private Optional<CapturePreparation> sharedDescriptor(PipelineIntentScope original,
            io.tapstate.core.model.SourceResource source, SourceCaptureResolution canonical,
            ConnectorRunBindings.Binding binding,
            java.util.function.Function<String, Optional<CapturePreparation>> read, Supplier<SrsStores> stores) {
        if (binding == null) {
            var legacy = retainedShared(original, source.id(), canonical, read, () -> stores.get().consumers());
            if (legacy.isPresent()) return legacy.map(LegacySharedCapture.Retained::preparation);
        }
        String capture = captureId(binding, canonical);
        var prepared = checkedSharedDescriptor(source, canonical, capture, binding, read.apply(capture));
        active();
        if (prepared.isPresent() && LegacySharedCapture.legacyCoordinate(canonical, prepared.orElseThrow())
                && LegacySharedCapture.find(original, canonical, prepared.orElseThrow(), () -> stores.get().consumers()).isEmpty())
            throw refused();
        return prepared;
    }

    private Optional<CapturePreparation> checkedSharedDescriptor(io.tapstate.core.model.SourceResource source,
            SourceCaptureResolution canonical, String capture, ConnectorRunBindings.Binding binding, Optional<CapturePreparation> prepared) {
        if (prepared.isPresent()) {
            var fixed = prepared.orElseThrow();
            if (fixed.mode() != CapturePreparation.Mode.SHARED_SRS || !business().equals(fixed.scope()) || !capture.equals(fixed.captureId())
                    || binding == null && !canonical.chainId().value().equals(fixed.canonicalChainId())
                    || binding != null && !binding.chainId().equals(fixed.chainId())
                    || !fixed.sourceIdentityHash().equals(io.tapstate.core.model.canonical.SourceCaptureIdentity.physical(source.connector(),canonical.config().settings()))) throw refused();
        }
        return prepared;
    }

    private Optional<SourceCaptureResolution> sharedReading(io.tapstate.core.model.PipelineResource pipeline,
            io.tapstate.core.model.SourceResource source, SourceCaptureResolution canonical, boolean requireAttachment,
            Supplier<SrsStores> stores, boolean verifyMissingCapture) {
        active();
        if(pipeline.sourceReference(canonical.sourceId()) instanceof io.tapstate.core.model.SourceRef.Spec spec
                && Boolean.FALSE.equals(spec.srs())
                || pipeline.settings()!=null && pipeline.settings().readMode()==io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY)
            return Optional.of(canonical);
        var original=scope(pipeline.id());
        var prepared = sharedDescriptor(original, source, canonical,
                id -> configuration.capturePreparations().read(business(), id), stores);
        if(prepared.isEmpty()) {
            // Start planning can leave the absent-history proof to the transaction that creates capture.
            if (verifyMissingCapture) requireNoOrphanedCapture(canonical, captureId(captureBinding(original, canonical), canonical), stores);
            return requireAttachment?Optional.empty():Optional.of(canonical);
        }
        var fixed=prepared.orElseThrow();
        var topology=stores.get().consumers().attached(fixed.chainId());
        var reader=topology.consumers().stream().filter(member -> member.context().key().pipelineId().equals(pipeline.id())
                && member.context().key().sourceId().equals(canonical.sourceId())).findFirst();
        active();if(!original.equals(scope(pipeline.id())))throw refused();
        if(reader.isEmpty() && requireAttachment)return Optional.empty();
        if(reader.isPresent() && reader.orElseThrow().context().stateGeneration()!=original.stateGeneration())throw refused();
        return Optional.of(canonical.onPhysicalChain(canonical.chainId().value(),fixed.chainId()));
    }

    private void requireNoOrphanedCapture(SourceCaptureResolution canonical, String capture, Supplier<SrsStores> stores) {
        if (bound.cache().workloadClaims(business())
                .read(new WorkloadClaimKey(business().clusterId(), WorkloadClaimType.CAPTURE, capture)).isPresent()
                || stores.get().chains().load(canonical.chainId().value()).isPresent())
            throw new TapstateException(IoError.CAPTURE_STATE_REBUILD_REQUIRED,Map.of("capture",capture),null);
    }
    PipelineIntentScope scope(String pipeline) {
        active();
        if (pass != null) { pass.requirePipeline(pipeline); return pass.scope(); }
        if (control != null) { if (!control.scope().pipelineId().equals(pipeline)) throw refused(); return control.scope(); }
        return activeScope(pipeline, currentMapping(pipeline));
    }
    private PipelineStateMapping currentMapping(String pipeline) {
        active();
        var mapping = configuration.pipelineStates().read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
        active();
        if (!pipeline.equals(mapping.pipelineId())) throw refused();
        return mapping;
    }
    private PipelineIntentScope activeScope(String pipeline, PipelineStateMapping mapping) {
        if (!pipeline.equals(mapping.pipelineId()) || mapping.phase() != PipelineStateMapping.Phase.ACTIVE) throw refused();
        return mappingScope(pipeline, mapping);
    }
    private PipelineIntentScope mappingScope(String pipeline, PipelineStateMapping mapping) {
        if (!pipeline.equals(mapping.pipelineId())) throw refused();
        var cache = business();
        return new PipelineIntentScope(cache.clusterId(), cache.bindingVersion(), cache.cacheIncarnation(), pipeline, mapping.stateGeneration());
    }
    private PipelineIntentScope resolveActiveScope(String pipeline, String conflictId) {
        if (pass != null || control != null) return scope(pipeline);
        var mapping = currentMapping(pipeline);
        rejectIfClearingRebuild(pipeline, conflictId, mapping);
        return activeScope(pipeline, mapping);
    }
    private void rejectIfClearingRebuild(String pipeline, String conflictId, PipelineStateMapping mapping) {
        var intents = configuration.intents();
        if (mapping.phase() == PipelineStateMapping.Phase.REBUILDING && intents != null) {
            rejectClearingRebuild(pipeline, conflictId, mapping, intents.load(pipeline));
        }
    }
    private Optional<TapstateException> clearingRebuildConflict(String pipeline, String conflictId,
            PipelineIntentScope expectedScope) {
        if (pass != null || control != null) return Optional.empty();
        active();
        var mapping = configuration.pipelineStates().read(pipeline);
        active();
        if (mapping.isEmpty()) return Optional.empty();
        var row = mapping.orElseThrow();
        if (!pipeline.equals(row.pipelineId()) || row.phase() != PipelineStateMapping.Phase.REBUILDING) {
            return Optional.empty();
        }
        var currentScope = mappingScope(pipeline, row);
        if (!expectedScope.equals(currentScope)) return Optional.empty();
        var intents = configuration.intents();
        if (intents != null && isClearingIntentFor(intents.load(pipeline), currentScope)) {
            return Optional.of(new TapstateException(IoError.CLEARING_PIPELINE_INPUT_CONFLICT,
                    Map.of(PIPELINE_PARAM, pipeline, "id", conflictId), null));
        }
        return Optional.empty();
    }
    private void rethrowClearingConflictIfSameScope(String pipeline, String conflictId,
            PipelineIntentScope original, TapstateException failure) {
        Optional<TapstateException> conflict;
        try {
            conflict = clearingRebuildConflict(pipeline, conflictId, original);
        } catch (RuntimeException recheckFailure) {
            if (recheckFailure != failure) failure.addSuppressed(recheckFailure);
            return;
        }
        if (conflict.isPresent()) throw conflict.orElseThrow();
    }
    private void rejectClearingRebuild(String pipeline, String conflictId, PipelineStateMapping mapping,
            Optional<PipelineIntentSnapshot> current) {
        if (mapping.phase() == PipelineStateMapping.Phase.REBUILDING
                && isClearingIntentFor(current, mappingScope(pipeline, mapping))) {
            throw new TapstateException(IoError.CLEARING_PIPELINE_INPUT_CONFLICT,
                    Map.of(PIPELINE_PARAM, pipeline, "id", conflictId), null);
        }
    }
    private static boolean isClearingIntentFor(Optional<PipelineIntentSnapshot> current, PipelineIntentScope scope) {
        return current.filter(intent -> !intent.deleted()
                && intent.desired().purgeState()
                && intent.scope().equals(scope)).isPresent();
    }
    private PipelinePreparation preparation(String pipeline) {
        active();
        return configuration.preparations().read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
    }
    private boolean unprepared(String pipeline) {
        return preparation(pipeline).phase() == PipelinePreparation.Phase.UNASSIGNED;
    }
    @Override public boolean pipelineRecoveryRequired(String pipeline) {
        var mapping = currentMapping(pipeline);
        if (mapping.phase() == PipelineStateMapping.Phase.REBUILDING
                || mapping.phase() == PipelineStateMapping.Phase.RETIRING) return false;
        var original = activeScope(pipeline, mapping);
        var recoveries = configuration.cacheRecoveries();
        var summary = recoveries.read(pipeline);
        if (summary.isEmpty()) return false;
        if (!summary.orElseThrow().targetScope().equals(original)) {
            if (!mapping.equals(currentMapping(pipeline)) || !summary.equals(recoveries.read(pipeline))) return false;
            throw refused();
        }
        var preparation = configuration.preparations().read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
        boolean required = preparation.phase() != PipelinePreparation.Phase.COMPLETE;
        if (!required) {
            var pending = configuration.recoveryCommands().current(bound.preparation().authScope());
            required = pending.filter(plan -> plan.originalScope().equals(bound.preparation().authScope())
                    && plan.phase() != StorageRecoveryCommands.Phase.COMPLETE
                    && plan.manifest().selection().extent() == StorageRecoveryCommands.Extent.PIPELINE
                    && plan.manifest().selection().pipelineIds().contains(pipeline)).isPresent()
                    && configuration.intents().load(pipeline).filter(intent -> !intent.deleted() && intent.scope().equals(original)
                            && intent.desired().targetState() == PipelineState.STOPPED).isPresent();
        }
        return mapping.equals(currentMapping(pipeline)) && summary.equals(recoveries.read(pipeline)) && required;
    }

    @Override public ArtifactStore artifacts() { active(); return configuration.artifacts(); }
    @Override public CatalogStore catalog() { active(); return configuration.catalog(); }
    @Override public PipelineLayoutStore layouts() { active(); return configuration.layouts(); }
    @Override public DraftModelStore draftModels() { active(); return bound.cache().draftModels(business(), this::active); }
    @Override public PipelineDraftStore drafts() { active(); return configuration.drafts(); }
    @Override public SchemaStore schemas() { active(); return bound.cache().schemas(business(), this::active); }
    @Override public ConnectorRegistry connectors() { active(); return bound.cache().connectors(business(), this::active); }
    io.tapstate.spi.store.ConnectorArtifactHoldings connectorHoldings() {
        active();
        return bound.cache().connectorArtifactHoldings(business(), this::active);
    }
    Set<String> retainedConnectorArtifacts() {
        active();
        var retained = configuration.retainedConnectorArtifacts();
        active();
        return retained;
    }

    boolean copyLegacyConnectorArtifact(String hash, java.io.OutputStream output) throws java.io.IOException {
        active();
        return bound.cache().copyLegacyConnectorArtifact(business(), this::active, hash, output);
    }
    @Override public ConnectorCatalogStore connectorCatalog() { active(); return bound.cache().connectorCatalog(business(), this::active); }
    @Override public ConnectorSpecStore connectorSpecs() { active(); return bound.cache().connectorSpecs(business(), this::active); }
    @Override public ConnectionTestResultStore connectionTestResults() { active(); return bound.cache().connectionTestResults(business(), this::active); }
    @Override public WorkloadClaimStore workloadClaims() { active(); return bound.cache().workloadClaims(business()); }
    @Override public ClusterMembershipStore clusterMembership() { active(); return bound.cache().clusterMembership(business()); }
    @Override public SrsLogStore srsLog() { active(); return bound.cache().srs(business(), this::active).log(); }

    private final AtomicReference<NativeSrsReplicaCoordinator> srsReplicas = new AtomicReference<>();
    private final AtomicReference<ScopedPipelineCaptureCoordinator> srsCapture = new AtomicReference<>();

    void attachSrsReplicas(NativeSrsReplicaCoordinator replicas) { srsReplicas.set(replicas); }
    void attachSrsCapture(ScopedPipelineCaptureCoordinator capture) { srsCapture.set(capture); }

    void sourceLogDisabled() {
        var coordinator = srsCapture.get();
        if (coordinator != null) coordinator.sourceLogDisabled();
    }

    ScopedPipelineCaptureCoordinator.SourceLogFailure srsLogFailure(String source, String capture) {
        var coordinator = srsCapture.get();
        return coordinator == null ? null : coordinator.logFailure(source, capture);
    }

    boolean isSourceLogAttached(String source, String capture) {
        var coordinator = srsCapture.get();
        return coordinator != null && coordinator.isSourceLogAttached(source, capture);
    }

    @Override public SrsManagementViews srsManagement() {
        active();
        return new NativeSrsManagement(configuration, bound, this, this::active, this::metadataStores, srsReplicas.get());
    }

    SrsLogStore sharedLog() { return metadataStores().log(); }

    @Override public Optional<java.util.List<SrsLogStore.Gap>> srsLogGaps(
            String sourceId, String captureId, String table, Long before, int limit) {
        return readLog(sourceId, captureId, table, (store, ring) -> Optional.of(store.gaps(ring, before, limit)));
    }

    private <T> Optional<T> readLog(String sourceId, String captureId, String table,
            java.util.function.BiFunction<SrsLogStore, String, Optional<T>> query) {
        active();
        var management = new NativeSrsManagement(configuration, bound, this, this::active, this::metadataStores, srsReplicas.get());
        return configuration.capturePreparations().readForSource(business(), sourceId, captureId)
                .or(() -> management.tableLogPreparation(sourceId, captureId, table)).flatMap(preparation -> {
            var stores = metadataStores();
            if (!stores.chains().serves(preparation.chainId(), captureId, table)) return Optional.empty();
            return query.apply(stores.log(), io.tapstate.runtime.srs.SrsRingbuffer.ringName(preparation.chainId(), table));
        });
    }

    @Override public Optional<SrsLogDetails> srsLogDetails(String sourceId, String captureId, String table, int days) {
        return readLog(sourceId, captureId, table, (store, ring) -> store.details(ring, days)).map(details -> {
            var failure = srsLogFailure(sourceId, captureId);
            return details.withFailure(failure == null ? null : failure.failure());
        });
    }

    @Override public int endTransactionsLeftOpenBy(String processId) {
        Objects.requireNonNull(processId, "processId");
        // Rollback of a departed boot must remain possible while business readiness is unavailable.
        bound.requireActive();
        int ended = 0;
        RuntimeException failure = null;
        try { ended = bound.cache().endTransactionsLeftOpenBy(processId); }
        catch (RuntimeException unavailable) { failure = unavailable; }
        try { ended += configuration.endTransactionsLeftOpenBy(processId); }
        catch (RuntimeException unavailable) {
            if (failure == null) failure = unavailable;
            else if (failure != unavailable) failure.addSuppressed(unavailable);
        }
        if (failure != null) throw failure;
        return ended;
    }

    @Override public DesiredStore desired() {
        return new ScopedDesiredStore();
    }

    private final class ScopedDesiredStore implements DesiredStore {
        @Override public void save(DesiredState desired) {
            saveUncaptured(desired, PipelineIntentStore.RunAnalytics.NONE);
        }
        @Override public void saveExplicitStart(DesiredState desired) {
            saveUncaptured(desired, startAnalytics(Optional.empty(), null));
        }
        @Override public void saveExplicitStart(DesiredState desired, String analyticsActorId) {
            saveUncaptured(desired, startAnalytics(Optional.empty(), analyticsActorId));
        }
        private void saveUncaptured(DesiredState desired, PipelineIntentStore.RunAnalytics analytics) {
            var original = scope(desired.pipelineId());
            var intents = configuration.intents().guardedBy(ThreeLayerStorePort.this::active);
            var previous = intents.load(desired.pipelineId());
            if (previous.isPresent() && !previous.orElseThrow().scope().equals(original)) throw refused();
            var previousDesired = previous.filter(value -> !value.deleted()).map(PipelineIntentSnapshot::desired);
            boolean cleared = deferFirstStart && desired.targetState() == PipelineState.RUNNING
                    && desired.purgeState() && desired.reassemble()
                    && previousDesired.filter(value -> value.targetState() == PipelineState.STOPPED
                            && !value.purgeState()).isPresent()
                    && configuration.startSnapshot(desired.pipelineId())
                            .filter(snapshot -> snapshot.completedStopClear()
                                    && snapshot.intent().equals(previous))
                            .isPresent();
            submit(desired, original, previousDesired,
                    previous.map(PipelineIntentSnapshot::intentRevision).orElse(0L), Optional.empty(), false,
                    cleared, analytics);
        }
        @Override public Optional<StartEntry> startEntry(String pipeline) {
            if (!deferFirstStart) return Optional.empty();
            active();
            var snapshot = configuration.startSnapshot(pipeline);
            active();
            return snapshot.map(value -> toStartEntry(pipeline, value));
        }
        private StartEntry toStartEntry(String pipeline, MongoConfigurationDomain.StartSnapshot value) {
            var current = value.intent();
            rejectClearingRebuild(pipeline, pipeline, value.mapping(), current);
            var original = activeScope(pipeline, value.mapping());
            if (current.isPresent() && !current.orElseThrow().scope().equals(original)) throw refused();
            var desired = current.filter(valueAtStart -> !valueAtStart.deleted()).map(PipelineIntentSnapshot::desired);
            var intent = new StartIntent(desired, Optional.of(original), current.map(PipelineIntentSnapshot::intentRevision).orElse(0L),
                    value.completedStopClear());
            var checkpoint = desired.isPresent() && value.preparation().phase() == PipelinePreparation.Phase.COMPLETE
                    ? Optional.of(bound.cache().startCheckpoint(original, ThreeLayerStorePort.this::active,
                            value.pipeline().transforms() != null && value.pipeline().transforms().stream().anyMatch(step ->
                                    step instanceof io.tapstate.core.model.Step.Use
                                    || step instanceof io.tapstate.core.model.Step.Inline inline
                                    && inline.body() instanceof io.tapstate.core.model.TransformBody.Nest)))
                    : Optional.<CheckpointDoc>empty();
            active();
            if (checkpoint.isPresent()) requireCompatibleJoin(original, value.pipeline());
            return new StartEntry(value.pipeline(), intent, checkpoint);
        }
        @Override public StartIntent readForStart(String pipeline) {
            if (deferFirstStart) {
                active();
                var snapshot = configuration.startSnapshot(pipeline);
                active();
                if (snapshot.isPresent()) {
                    var value = snapshot.orElseThrow();
                    var current = value.intent();
                    rejectClearingRebuild(pipeline, pipeline, value.mapping(), current);
                    var original = activeScope(pipeline, value.mapping());
                    if (current.isPresent() && !current.orElseThrow().scope().equals(original)) throw refused();
                    var desired = current.filter(entry -> !entry.deleted()).map(PipelineIntentSnapshot::desired);
                    return new StartIntent(desired, Optional.of(original),
                            current.map(PipelineIntentSnapshot::intentRevision).orElse(0L),
                            value.completedStopClear());
                }
            }
            var original = resolveActiveScope(pipeline, pipeline);
            var current = configuration.intents().load(pipeline);
            if (current.isPresent() && !current.orElseThrow().scope().equals(original)) throw refused();
            return new StartIntent(current.filter(value -> !value.deleted()).map(PipelineIntentSnapshot::desired),
                    Optional.of(original), current.map(PipelineIntentSnapshot::intentRevision).orElse(0L));
        }
        @Override public void saveStart(DesiredState desired, StartIntent original) {
            saveCapturedStart(desired, original, Optional.empty(), null);
        }
        @Override public boolean commitRetainedTransition(DesiredState desired, StartIntent original) {
            return commitRetainedTransition(desired, original, false);
        }
        @Override public boolean commitRetainedTransition(DesiredState desired, StartIntent original, boolean stoppedAfterFailure) {
            active();
            var scope = original.scope().orElseThrow(ThreeLayerStorePort::refused);
            if (!scope.pipelineId().equals(desired.pipelineId())) throw refused();
            boolean reassembleReadRoutes = desired.targetState() == PipelineState.RUNNING && desired.reassemble()
                    && original.desired().filter(prior -> prior.targetState() == PipelineState.PAUSED).isPresent();
            submit(desired, scope, original.desired(), original.revision(), Optional.empty(), reassembleReadRoutes, false,
                    new PipelineIntentStore.RunAnalytics(null, trackRunAttempts && stoppedAfterFailure));
            return true;
        }
        @Override public boolean reassemblePausedSourceRoutes(io.tapstate.core.model.PipelineResource pipeline, StartIntent original) {
            var scope = original.scope().orElseThrow(ThreeLayerStorePort::refused);
            var artifacts = artifacts();
            var sources = new LinkedHashMap<String, io.tapstate.core.model.SourceResource>();
            for (String id : pipeline.sourceIds()) sources.put(id, StoredArtifacts.requireSource(artifacts, id));
            if (sources.values().stream().allMatch(io.tapstate.core.model.SourceResource::srsEnabled)) return false;
            var retained = bound.cache().retainedSourceRoutes(scope, ThreeLayerStorePort.this::active);
            var overrides = RetainedSourceRoutes.directOverrides(pipeline, PipelineInlining.inline(pipeline, artifacts), sources, retained);
            return newDirectRoute(retained, overrides).isPresent();
        }
        private Optional<String> newDirectRoute(PipelinePreparationInputs retained, Set<String> overrides) {
            var alreadyDirect = retained.directChannels().stream().map(channel -> channel.context().sourceId()).toList();
            return overrides.stream().filter(node -> !alreadyDirect.contains(node)).findFirst();
        }
        @Override public ClearingStopIntent readForClearingStop(String pipeline) {
            active();
            var snapshot = configuration.startSnapshot(pipeline).orElseThrow(ThreeLayerStorePort::refused);
            active();
            var scope = mappingScope(pipeline, snapshot.mapping());
            var current = snapshot.intent();
            if (current.isPresent() && !current.orElseThrow().scope().equals(scope)) throw refused();
            var observed = current.filter(intent -> !intent.deleted()).map(PipelineIntentSnapshot::desired);
            boolean prepared = snapshot.preparation().phase() == PipelinePreparation.Phase.COMPLETE
                    && scope.equals(snapshot.preparation().scope());
            if (!allowsClearingStop(snapshot.mapping().phase(), prepared, observed)) throw refused();
            return new ClearingStopIntent(new StartIntent(observed, Optional.of(scope),
                    current.map(PipelineIntentSnapshot::intentRevision).orElse(0L)), prepared);
        }
        private boolean allowsClearingStop(PipelineStateMapping.Phase phase, boolean prepared, Optional<DesiredState> observed) {
            return phase == PipelineStateMapping.Phase.ACTIVE
                    || (phase == PipelineStateMapping.Phase.REBUILDING && prepared
                            && observed.filter(intent -> intent.targetState() == PipelineState.STOPPED
                                    && intent.purgeState()).isPresent());
        }
        @Override public boolean commitClearingStop(DesiredState desired, ClearingStopIntent clearing) {
            return commitClearingStop(desired, clearing, false);
        }
        @Override public boolean commitClearingStop(DesiredState desired, ClearingStopIntent clearing, boolean stoppedAfterFailure) {
            active();
            var original = clearing.original();
            var scope = original.scope().orElseThrow(ThreeLayerStorePort::refused);
            // A failed run can still have a RUNNING intent. Keep its reset out of CONFIG
            // as well, so that a subsequent keeping stop remains available to the caller.
            if (clearing.prepared() && configuration.keyMoveWindows().read(scope.pipelineId()).isPresent()) {
                if (original.desired().orElseThrow().targetState() == PipelineState.STOPPED
                        || StateJson.parse(bound.cache().startCheckpoint(scope, ThreeLayerStorePort.this::active)
                                .stateJson()) == PipelineState.FAILED) {
                    throw PipelineKeyMoveWindows.unresolved(scope.pipelineId());
                }
            }
            if (clearing.prepared()) bound.cache().requireJoinRetirement(scope, ThreeLayerStorePort.this::active);
            var result = configuration.intents().guardedBy(ThreeLayerStorePort.this::active)
                    .compareAndSetClearingStop(scope, original.revision(), desired,
                            new PipelineIntentStore.RunAnalytics(null, trackRunAttempts && stoppedAfterFailure));
            return switch (result) {
                case SAVED -> true;
                case VERSION_CONFLICT -> throw new TapstateException(io.tapstate.control.core.PipelineError.VERSION_CONFLICT,
                        Map.of("id", desired.pipelineId()), null);
                case FENCED -> throw refused();
            };
        }
        @Override public boolean commitRetainedStart(DesiredState desired, StartIntent original, StartPreparation captured) {
            if (!deferFirstStart || original.revision() < 1 || desired.purgeState()) return false;
            active();
            var scope = original.scope().orElseThrow(ThreeLayerStorePort::refused);
            if (!scope.equals(captured.scope()) || !desired.revision().equals(captured.inputs().pipelineHash()))
                throw refused();
            Runnable verifyRetainedSelection = () -> bound.cache().verifyRetainedTableSelection(
                    scope, captured.inputs(), captured.readMode(), original.cleared(), ThreeLayerStorePort.this::active);
            return switch (configuration.commitRetainedStart(scope, original.revision(), desired, captured.inputs(),
                    ThreeLayerStorePort.this::active, verifyRetainedSelection,
                    startAnalytics(Optional.of(captured), captured.analyticsActorId()))) {
                case SAVED -> true;
                case FALLBACK -> {
                    // The non-snapshot CONFIG path must still run the CACHE safety check when this
                    // generation has already been prepared, before its fallback CAS writes RUNNING.
                    if (original.cleared() || configuration.preparations().read(scope.pipelineId())
                            .filter(value -> value.phase() == PipelinePreparation.Phase.COMPLETE
                                    && value.scope().equals(scope)).isPresent()) {
                        verifyRetainedSelection.run();
                    }
                    yield false;
                }
                case VERSION_CONFLICT -> throw new TapstateException(io.tapstate.control.core.PipelineError.VERSION_CONFLICT,
                        Map.of("id", desired.pipelineId()), null);
            };
        }

        @Override public boolean defersStart(DesiredState desired, StartIntent original, Optional<StartPreparation> captured) {
            return deferFirstStart && original.revision() == 0 && desired.targetState() == PipelineState.RUNNING
                    && !desired.purgeState() && captured.isPresent();
        }
        @Override public void saveStart(DesiredState desired, StartIntent original, Optional<StartPreparation> captured) {
            saveCapturedStart(desired, original, captured, null);
        }
        @Override public void saveStart(DesiredState desired, StartIntent original, Optional<StartPreparation> captured,
                String analyticsActorId) {
            saveCapturedStart(desired, original, captured, analyticsActorId);
        }
        private void saveCapturedStart(DesiredState desired, StartIntent original, Optional<StartPreparation> captured,
                String analyticsActorId) {
            active();
            var scope = original.scope().orElseThrow(ThreeLayerStorePort::refused);
            if (!scope.pipelineId().equals(desired.pipelineId())) throw refused();
            if (defersStart(desired, original, captured)) {
                var inputs = captured.orElseThrow();
                if (!scope.equals(inputs.scope()) || !configuration.intents().guardedBy(ThreeLayerStorePort.this::active)
                        .compareAndSetStart(scope, original.revision(), desired, inputs.inputs(),
                                startAnalytics(captured, analyticsActorId))) throw refused();
                return;
            }
            submit(desired, scope, original.desired(), original.revision(), captured, true, original.cleared(),
                    startAnalytics(captured, analyticsActorId));
        }
        private void submit(DesiredState desired, PipelineIntentScope original, Optional<DesiredState> previous,
                long revision, Optional<StartPreparation> captured, boolean explicitStart, boolean cleared,
                PipelineIntentStore.RunAnalytics analytics) {
            boolean clearsFirst = clearsBeforeStart(desired, previous, cleared);
            boolean writesBindings = explicitStart && !clearsFirst;
            boolean retainedResume = desired.targetState() == PipelineState.RUNNING
                    && previous.filter(value -> value.targetState() == PipelineState.PAUSED).isPresent()
                    && configuration.preparations().read(original.pipelineId())
                            .filter(value -> value.phase() == PipelinePreparation.Phase.COMPLETE && original.equals(value.scope())).isPresent();
            boolean committed;
            if (retainedResume) {
                committed = commitRetainedResume(original, revision, desired, writesBindings, analytics);
            } else {
                if (desired.targetState() == PipelineState.RUNNING && !clearsFirst) {
                    prepareForStart(original, revision, desired, captured);
                }
                var intents = configuration.intents().guardedBy(ThreeLayerStorePort.this::active);
                committed = commitIntent(intents, original, revision, desired, writesBindings, analytics);
            }
            if (!committed) {
                var fence = refused();
                if (!desired.purgeState()) {
                    rethrowClearingConflictIfSameScope(desired.pipelineId(), desired.pipelineId(), original, fence);
                }
                throw fence;
            }
        }
        private boolean clearsBeforeStart(DesiredState desired, Optional<DesiredState> previous, boolean cleared) {
            // An immediate start may supersede an explicitly clearing stop before convergence.
            // That same fenced intent must finish replacement before preparing the new selection.
            boolean supersedingClear = desired.purgeState() && desired.reassemble()
                    && previous.filter(value -> value.targetState() == PipelineState.STOPPED
                            && value.purgeState()).isPresent();
            if (supersedingClear && !previous.orElseThrow().revision().equals(desired.revision())) {
                throw new TapstateException(io.tapstate.control.core.PipelineError.VERSION_CONFLICT,
                        Map.of("id", desired.pipelineId()), null);
            }
            return supersedingClear
                    || (cleared && desired.purgeState() && desired.reassemble()
                            && previous.filter(value -> value.targetState() == PipelineState.STOPPED
                                    && !value.purgeState()).isPresent());
        }
        private boolean commitRetainedResume(PipelineIntentScope scope, long revision, DesiredState desired,
                boolean explicitStart, PipelineIntentStore.RunAnalytics analytics) {
            // Editing a Source can expand the selection without changing the Pipeline revision.
            var snapshot = ReadOnlyArtifactSnapshot.captureForStart(artifacts(), scope.pipelineId());
            var pipeline = StoredArtifacts.requirePipeline(snapshot, scope.pipelineId());
            if (!desired.revision().equals(io.tapstate.core.model.canonical.CanonicalHash.of(pipeline))) throw refused();
            var expanded = PipelineInlining.inline(pipeline, snapshot);
            var sources = new LinkedHashMap<String, io.tapstate.core.model.SourceResource>();
            for (String id : expanded.sourceIds()) sources.put(id, StoredArtifacts.requireSource(snapshot, id));
            java.util.function.Function<Map<String, String>, PipelinePreparationInputs> resolve = unbound -> bound.cache().resolveAndVerifyRetainedSelection(scope,
                    (retained, schemas) -> {
                        var models = SourceModelSnapshot.capture(scope.pipelineId(), sources.values(), schemas);
                        var overrides = RetainedSourceRoutes.directOverrides(pipeline, expanded, sources, retained);
                        if (!explicitStart) newDirectRoute(retained, overrides).ifPresent(node -> {
                            throw sourceConflict(pipeline.sourceReference(node).id());
                        });
                        return models.withDirectOverrides(overrides).preparationInputs(scope, pipeline, expanded, sources);
                    },
                    io.tapstate.core.model.ReadMode.effective(pipeline), false, unbound, ThreeLayerStorePort.this::active);
            var inputs = resolve.apply(Map.of());
            var admitted = new MongoConfigurationDomain.ResumeSources(inputs, this::sourceConflict, unbound -> {
                if (!inputs.equals(resolve.apply(unbound))) throw refused();
            });
            return configuration.commitRetainedResume(scope, revision, desired, admitted, explicitStart, analytics,
                    ThreeLayerStorePort.this::active);
        }
        private TapstateException sourceConflict(String id) {
            return new TapstateException(io.tapstate.control.core.SourceError.VERSION_CONFLICT, Map.of("id", id), null);
        }
        private void prepareForStart(PipelineIntentScope original, long revision, DesiredState desired,
                Optional<StartPreparation> captured) {
            if (captured.isEmpty()) {
                prepare.prepare(original, revision, null);
                return;
            }
            var inputs = captured.orElseThrow();
            if (!original.equals(inputs.scope()) || !desired.revision().equals(inputs.inputs().pipelineHash()))
                throw refused();
            prepare.prepare(original, revision, inputs.inputs());
        }
        private boolean commitIntent(PipelineIntentStore intents, PipelineIntentScope original, long revision,
                DesiredState desired, boolean writesBindings, PipelineIntentStore.RunAnalytics analytics) {
            if (PipelineIntentStore.RunAnalytics.NONE.equals(analytics)) {
                return writesBindings ? intents.compareAndSetExplicitStart(original, revision, desired)
                        : intents.compareAndSet(original, revision, desired);
            }
            return writesBindings ? intents.compareAndSetExplicitStart(original, revision, desired, analytics)
                    : intents.compareAndSet(original, revision, desired, analytics);
        }
        private PipelineIntentStore.RunAnalytics startAnalytics(Optional<StartPreparation> captured, String analyticsActorId) {
            String actorId = captured.map(StartPreparation::analyticsActorId).orElse(analyticsActorId);
            return trackRunAttempts ? new PipelineIntentStore.RunAnalytics(Instant.now(), false,
                    captured.map(StartPreparation::dimensions).orElse(PipelineRunAttempt.Dimensions.EMPTY), actorId)
                    : PipelineIntentStore.RunAnalytics.NONE;
        }
        @Override public Optional<DesiredState> read(String pipeline) {
            active(); return configuration.intents().load(pipeline).filter(value -> !value.deleted()).map(PipelineIntentSnapshot::desired);
        }
        @Override public List<String> pipelineIds() { active(); return configuration.intents().pipelineIds(); }
        @Override public List<PipelineIntentStore.ScanCandidate> topologyIntents() {
            active(); return configuration.intents().guardedBy(ThreeLayerStorePort.this::active).scanCandidates();
        }
        @Override public void delete(String pipeline) { throw refused(); }
    }
    @Override public StateStore state() {
        if (pass != null) return pass.state();
        return new StateStore() {
            @Override public boolean mayReadSharedSource(String pipeline, String source) {
                active();
                return configuration.mayReadSharedSource(pipeline, source);
            }
            @Override public Optional<CheckpointDoc> read(String pipeline) {
                return readCheckpoint(pipeline, pipeline, resolveActiveScope(pipeline, pipeline));
            }
            @Override public Optional<CheckpointDoc> readForArtifactChange(String pipeline, String artifact) {
                return readCheckpoint(pipeline, artifact, resolveActiveScope(pipeline, artifact));
            }
            private Optional<CheckpointDoc> readCheckpoint(String pipeline, String conflictId, PipelineIntentScope original) {
                try {
                    return ThreeLayerStorePort.this.readCheckpoint(pipeline, original);
                } catch (TapstateException failure) {
                    if (failure.code() == IoError.CACHE_BUSINESS_FENCED || failure.code() == IoError.WORKLOAD_CLAIM_FENCED) {
                        rethrowClearingConflictIfSameScope(pipeline, conflictId, original, failure);
                    }
                    throw failure;
                }
            }
            @Override public void create(String pipeline, String json, Instant time) { throw refused(); }
            @Override public CasOutcome compareAndSwap(String pipeline, long epoch, String json, Instant time) { throw refused(); }
            @Override public void delete(String pipeline) { throw refused(); }
        };
    }
    boolean stopPendingForExplain(String pipeline) {
        active();
        var intent = configuration.intents().load(pipeline)
                .filter(value -> !value.deleted() && value.desired().targetState() == PipelineState.STOPPED)
                .orElse(null);
        if (intent == null) return false;
        var mapping = configuration.pipelineStates().read(pipeline).orElse(null);
        if (mapping == null || mapping.phase() != PipelineStateMapping.Phase.ACTIVE
                || !intent.scope().equals(mappingScope(pipeline, mapping)))
            return false;
        boolean pending;
        try {
            pending = readCheckpoint(pipeline, intent.scope())
                    .filter(checkpoint -> StateJson.parse(checkpoint.stateJson()) != PipelineState.STOPPED)
                    .isPresent();
        } catch (TapstateException failure) {
            boolean retiredScope = failure.code() == IoError.WORKLOAD_CLAIM_FENCED
                    || failure.code() == IoError.CACHE_BUSINESS_FENCED;
            if (!retiredScope || configuration.pipelineStates().read(pipeline).filter(mapping::equals).isPresent())
                throw failure;
            return false;
        }
        return pending && configuration.pipelineStates().read(pipeline).filter(mapping::equals).isPresent();
    }

    private Optional<CheckpointDoc> readCheckpoint(String pipeline, PipelineIntentScope original) {
        var prepared = preparation(pipeline);
        if (prepared.phase() == PipelinePreparation.Phase.UNASSIGNED) return Optional.empty();
        if (deferFirstStart && prepared.phase() == PipelinePreparation.Phase.ISSUED) {
            if (!original.equals(prepared.scope())) throw refused();
            // The CACHE checkpoint need not exist until deferred preparation completes.
            return Optional.empty();
        }
        return bound.cache().pipelineStates(original).read(pipeline);
    }

    @Override public Map<String, PipelineCatalogState> pipelineCatalogStates(List<String> ids) {
        return displayStates(ids, true);
    }

    private Map<String, PipelineCatalogState> displayStates(List<String> ids, boolean includeIntents) {
        if (pass != null || control != null || ids.isEmpty()) return Map.of();
        active();
        var result = new HashMap<String, PipelineCatalogState>();
        for (int offset = 0; offset < ids.size(); offset += 200) {
            collectDisplayPage(ids.subList(offset, Math.min(offset + 200, ids.size())), includeIntents, result);
        }
        active();
        return Map.copyOf(result);
    }

    private void collectDisplayPage(List<String> page, boolean includeIntents, Map<String, PipelineCatalogState> result) {
        var before = includeIntents ? configuration.pipelineDisplayHeadersBeforeCache(page, business())
                : configuration.pipelineDisplayHeaders(page, false);
        var scopes = displayCacheScopes(before, includeIntents);
        if (scopes.isEmpty()) {
            collectUnpreparedDisplayStates(before, includeIntents, result);
            return;
        }
        var cached = bound.cache().pipelineObservationBatch(scopes, this::active, includeIntents);
        // One intent read per page, after CACHE when a second CONFIG snapshot is needed.
        var cacheIds = scopes.stream().map(PipelineIntentScope::pipelineId).toList();
        var after = includeIntents ? configuration.pipelineDisplayHeadersAfterCache(page, cacheIds, before)
                : configuration.pipelineDisplayHeaders(cacheIds, false);
        collectUnpreparedDisplayStates(includeIntents ? after : before, includeIntents, result);
        for (var entry : cached.entrySet()) {
            String id = entry.getKey();
            var original = before.get(id);
            var current = after.get(id);
            if (current != null && current.mapping().equals(original.mapping())
                    && current.preparation().equals(original.preparation())
                    && (!includeIntents || !current.recovering())) {
                var observed = entry.getValue();
                result.put(id, new PipelineCatalogState(observed.observation(), current.desired(), current.intentFailure(),
                        observed.runningObservationUnavailable(), observed.checkpoint(),
                        current.preparation().scope(), current.completedStopClear(), null, current.startAdmissionFailure()));
            }
        }
    }

    private List<PipelineIntentScope> displayCacheScopes(
            Map<String, MongoConfigurationDomain.PipelineDisplayHeader> headers, boolean includeIntents) {
        var scopes = new ArrayList<PipelineIntentScope>();
        for (var entry : headers.entrySet()) {
            var header = entry.getValue();
            if (header.mapping().phase() != PipelineStateMapping.Phase.ACTIVE
                    || (includeIntents && header.recovering())) continue;
            if (header.preparation().phase() == PipelinePreparation.Phase.COMPLETE) {
                var scope = activeScope(entry.getKey(), header.mapping());
                if (scope.equals(header.preparation().scope())) scopes.add(scope);
            }
        }
        return scopes;
    }

    private static void collectUnpreparedDisplayStates(
            Map<String, MongoConfigurationDomain.PipelineDisplayHeader> headers, boolean includeIntents,
            Map<String, PipelineCatalogState> result) {
        headers.forEach((id, header) -> {
            if (header.mapping().phase() == PipelineStateMapping.Phase.RETIRING) {
                result.put(id, new PipelineCatalogState(Optional.empty(), header.desired(),
                        header.intentFailure(), false, io.tapstate.core.lifecycle.PipelineState.STOPPED, null,
                        false, null, true));
                return;
            }
            if (includeIntents && header.recovering()) return;
            if (header.preparation().phase() != PipelinePreparation.Phase.COMPLETE) {
                result.put(id, new PipelineCatalogState(startFailure(id, header), header.desired(),
                        header.intentFailure(), false, io.tapstate.core.lifecycle.PipelineState.NEW, null,
                        header.completedStopClear(), header.unprovenStopClear()
                                ? new io.tapstate.core.lifecycle.ObservationFailure(IoError.PIPELINE_CLEAR_UNPROVEN.code(),
                                        Map.of(PIPELINE_PARAM, id)) : null, header.startAdmissionFailure()));
            }
        });
    }

    @Override public ObservationStore observations() {
        if (pass != null) return pass.observations();
        return new ObservationStore() {
            @Override public Map<String, Observation> readAll(List<String> ids) {
                var batch = displayStates(ids, false);
                var result = new HashMap<String, Observation>();
                for (var id : ids) {
                    var item = batch.get(id);
                    (item == null ? read(id) : item.observation()).ifPresent(value -> result.put(id, value));
                }
                return Map.copyOf(result);
            }
            @Override public Optional<Observation> read(String pipeline) {
                if (control != null) return readObservation(pipeline, scope(pipeline));
                return readPublishedObservation(pipeline, (scope, observation) -> observation);
            }
            @Override public void save(Observation observation) { throw refused(); }
            @Override public void delete(String pipeline) { throw refused(); }
        };
    }

    Optional<SnapshotObservation> readSnapshot(String pipeline, boolean currentOnly) {
        return readPublishedObservation(pipeline, (scope, observation) -> {
            if (!currentOnly && observation.initialLoad() == null) return new SnapshotObservation(observation, true);
            try {
                // Sample the committed intent after CACHE. An accepted clearing Start can precede
                // the scope change, and the scope's progress belongs to the preceding run until then.
                var intent = configuration.loadSnapshotIntent(pipeline);
                if (intent.isPresent() && !scope.equals(intent.orElseThrow().scope())) throw refused();
                boolean clearingStart = intent.filter(value -> !value.deleted())
                        .map(PipelineIntentSnapshot::desired)
                        .filter(desired -> desired.targetState() == PipelineState.RUNNING
                                && desired.purgeState() && desired.reassemble())
                        .isPresent();
                return new SnapshotObservation(observation, !clearingStart);
            } catch (TapstateException unavailable) {
                if (currentOnly) throw unavailable;
                // The compatible table map does not need the intent. Its execution-owned load does.
                return new SnapshotObservation(observation, false);
            }
        });
    }

    private Optional<PipelineStateMapping> displayMapping(String pipeline) {
        active();
        var retained = configuration.pipelineStates().read(pipeline);
        active();
        if (retained.isPresent() && !pipeline.equals(retained.orElseThrow().pipelineId())) throw refused();
        return retained;
    }

    private <T> Optional<T> readPublishedObservation(
            String pipeline, BiFunction<PipelineIntentScope, Observation, T> project) {
        var retained = displayMapping(pipeline);
        if (retained.isEmpty() || retained.orElseThrow().phase() == PipelineStateMapping.Phase.RETIRED) {
            // A retained deletion fence is not an observable run. Only CONFIG absence can
            // classify this as unknown; a live definition with a missing mapping stays fenced.
            boolean absent = configuration.artifacts().get(pipeline)
                    .filter(io.tapstate.core.model.PipelineResource.class::isInstance).isEmpty();
            active();
            if (absent) return Optional.empty();
            throw refused();
        }
        var mapping = retained.orElseThrow();
        if (mapping.phase() == PipelineStateMapping.Phase.REBUILDING
                || mapping.phase() == PipelineStateMapping.Phase.RETIRING) return Optional.empty();
        var original = activeScope(pipeline, mapping);
        try {
            var reading = readObservation(pipeline, original).map(observation -> project.apply(original, observation));
            // A display read never carries an old observation across a state transition.
            return mapping.equals(currentMapping(pipeline)) ? reading : Optional.empty();
        } catch (TapstateException failure) {
            boolean retiredScope = failure.code() == IoError.WORKLOAD_CLAIM_FENCED
                    || failure.code() == IoError.CACHE_BUSINESS_FENCED;
            if (!retiredScope || mapping.equals(recheckAfterFence(failure, () -> currentMapping(pipeline)))) throw failure;
            return Optional.empty();
        }
    }
    private static Optional<Observation> startFailure(String pipeline, MongoConfigurationDomain.PipelineDisplayHeader header) {
        var refusal = header.startAdmissionFailure();
        if (refusal != null) {
            return Optional.of(new Observation(pipeline, PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                    refusal, null, List.of()));
        }
        return header.startFailure().map(code -> new Observation(pipeline, PipelineState.FAILED, Map.of(), Map.of(), Map.of(),
                new io.tapstate.core.lifecycle.ObservationFailure(code.code(),
                        code == io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED ? Map.of(PIPELINE_PARAM, pipeline) : header.startFailureParams()),
                null, List.of()));
    }
    private Optional<Observation> readObservation(String pipeline, PipelineIntentScope original) {
        var preparation = configuration.preparations().read(pipeline).orElseThrow(ThreeLayerStorePort::refused);
        if (preparation.phase() != PipelinePreparation.Phase.COMPLETE) {
            if (!deferFirstStart) return Optional.empty();
            var header = configuration.pipelineDisplayHeaders(List.of(pipeline), true).get(pipeline);
            return header == null || header.mapping().stateGeneration() != original.stateGeneration()
                    ? Optional.empty() : startFailure(pipeline, header);
        }
        if (!original.equals(preparation.scope())) throw refused();
        return bound.cache().pipelineObservations(original).read(pipeline);
    }
    @Override public DerivedSchemaStore derivedSchemas() {
        if (pass != null) return pass.derivedSchemas();
        if (control != null) return control.claim().key().type() == WorkloadClaimType.NODE_SESSION
                ? bound.cache().unpreparedPipelineDerivedSchemas(control.models(), control.claim(), this::active)
                : bound.cache().pipelineDerivedSchemas(control.scope(), control.claim(), this::active);
        return new DerivedSchemaStore() {
            private DerivedSchemaStore view(String pipeline) {
                var original = scope(pipeline);
                return unprepared(pipeline) ? bound.cache().unpreparedPipelineDerivedSchemas(configuration.authoringModels(original), null, () -> {
                    active();
                    if (!unprepared(pipeline) || !original.equals(scope(pipeline))) throw refused();
                }) : bound.cache().pipelineDerivedSchemas(original);
            }
            @Override public Optional<DerivedSchema> latest(String pipeline, String step) {
                return view(pipeline).latest(pipeline, step);
            }
            @Override public Optional<DerivedSchema> pinned(String pipeline, String step) {
                return view(pipeline).pinned(pipeline, step);
            }
            @Override public void record(String pipeline, String step, Map<String,String> columns, String statement, String from, String by) { throw refused(); }
            @Override public void pin(String pipeline, String step, long version) { throw refused(); }
            @Override public void delete(String pipeline) { throw refused(); }
        };
    }
    /**
     * Display reads discard a workload refusal only after a confirmed generation change.
     * CACHE business and authentication fences belong to the binding, not the generation.
     * Propagate them unchanged to the history query without a second mapping read.
     */
    Optional<MongoCacheNodeMetricsStore.Selection> selectNodeHistory(
            String pipeline, Instant from, Instant to, io.tapstate.core.lifecycle.PipelineNodeMetrics.Execution execution,
            List<String> nodes, int limit, Duration allowance) {
        Function<PipelineIntentScope, MongoCacheNodeMetricsStore.Selection> select = original ->
                bound.cache().pipelineNodeMetrics(original, null, this::active)
                        .select(from, to, execution, nodes, limit, allowance);
        if (pass != null || control != null) {
            var original = scope(pipeline);
            if (unprepared(pipeline)) return emptyHistory();
            var result = select.apply(original);
            if (!original.equals(scope(pipeline))) throw refused();
            return Optional.of(result);
        }
        var retained = displayMapping(pipeline);
        if (retained.isEmpty() || retained.get().phase() != PipelineStateMapping.Phase.ACTIVE) return Optional.empty();
        var original = activeScope(pipeline, retained.get());
        Optional<MongoCacheNodeMetricsStore.Selection> result;
        try {
            result = selectPreparedHistory(original, select);
        } catch (TapstateException failure) {
            if (failure.code() != IoError.WORKLOAD_CLAIM_FENCED) throw failure;
            if (retained.equals(recheckAfterFence(failure, () -> displayMapping(pipeline)))) throw failure;
            return Optional.empty();
        }
        return retained.equals(displayMapping(pipeline)) ? result : Optional.empty();
    }

    private Optional<MongoCacheNodeMetricsStore.Selection> selectPreparedHistory(PipelineIntentScope original,
            Function<PipelineIntentScope, MongoCacheNodeMetricsStore.Selection> select) {
        active();
        var prepared = configuration.preparations().read(original.pipelineId());
        if (prepared.isEmpty()) return Optional.empty();
        var preparation = prepared.orElseThrow();
        if (preparation.phase() == PipelinePreparation.Phase.UNASSIGNED) return emptyHistory();
        if (!original.equals(preparation.scope())) return Optional.empty();
        if (preparation.phase() == PipelinePreparation.Phase.ISSUED) return emptyHistory();
        return Optional.of(select.apply(original));
    }

    private static <T> T recheckAfterFence(TapstateException failure, Supplier<T> readMapping) {
        try {
            return readMapping.get();
        } catch (RuntimeException recheck) {
            // Report why the mapping could not be verified and retain the triggering fence.
            if (failure != recheck) recheck.addSuppressed(failure);
            throw recheck;
        }
    }

    private static Optional<MongoCacheNodeMetricsStore.Selection> emptyHistory() {
        return Optional.of(new MongoCacheNodeMetricsStore.Selection(List.of(), null, List.of(), false));
    }

    @Override public RateHistoryStore rateHistory() {
        if (pass != null) return pass.rateHistory();
        return new RateHistoryStore() {
            private RateHistoryStore view(String pipeline) { return bound.cache().pipelineRateHistory(scope(pipeline)); }
            @Override public void append(RateSample sample) { throw refused(); }
            @Override public Page readPage(String pipeline, Instant from, Instant to, Key after, int limit) {
                return unprepared(pipeline) ? new Page(List.of(), false) : view(pipeline).readPage(pipeline, from, to, after, limit);
            }
            @Override public Optional<Entry> read(String pipeline, Key key) { return unprepared(pipeline) ? Optional.empty() : view(pipeline).read(pipeline, key); }
            @Override public Optional<Entry> predecessor(String pipeline, Instant at) { return unprepared(pipeline) ? Optional.empty() : view(pipeline).predecessor(pipeline, at); }
            @Override public Optional<Entry> successor(String pipeline, Instant at) { return unprepared(pipeline) ? Optional.empty() : view(pipeline).successor(pipeline, at); }
            @Override public void deleteAll(String pipeline) { throw refused(); }
            @Override public Duration retention() { active(); return bound.cache().rateRetention(); }
        };
    }
    private Optional<DirectChannelProgress> directProgress(String chain) {
        active();
        for (var resource : configuration.artifacts().list()) {
            if (!(resource instanceof io.tapstate.core.model.PipelineResource pipeline)) continue;
            var mode = pipeline.settings() == null || pipeline.settings().readMode() == null
                    ? io.tapstate.core.model.ReadMode.SNAPSHOT_AND_CDC : pipeline.settings().readMode();
            if (mode == io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY) continue;
            for (var reference : pipeline.sources()) {
                if (!(reference instanceof io.tapstate.core.model.SourceRef.Spec spec) || spec.srs()) continue;
                var source = StoredArtifacts.requireSource(configuration.artifacts(), reference.id());
                var coordinate = io.tapstate.core.model.PipelineSourceConfig.directCoordinate(reference, source);
                if (!chain.equals(io.tapstate.core.model.canonical.SourceCaptureIdentity.directChannel(
                        coordinate, pipeline.id(), reference.binding()))) continue;
                if (unprepared(pipeline.id())) return Optional.empty();
                var tables = PipelineTableSelection.resolve(pipeline, reference, source, SourceDiscovery.model(this, source));
                var channel = DirectChannelPreparation.of(scope(pipeline.id()), source, reference, mode,
                        io.tapstate.core.model.StartFromResolution.resolveExplicit(pipeline, reference), tables);
                var original = bound.cache().directChannels(business(), this::active).load(channel.context());
                return Optional.of(original);
            }
        }
        return Optional.empty();
    }
    private Optional<SrsMeta> directPosition(String chain) {
        return directProgress(chain).map(original -> {
            var pending = original.resumeOverride();
            var position = pending == null ? original.cursor().sinkAcked() : new ChainPosition(null, pending.token());
            return new SrsMeta(chain, position, List.of(original.cursor()), List.of(), null, original.epoch(),
                    pending == null ? null : pending.editedAt(), false);
        });
    }
    Optional<SrsMeta> unsharedStartProgress(String chain) { return directPosition(chain); }
    record SinkObservationRoute(CapturePreparation capture, DirectChannelContext direct) {}

    Optional<SinkObservationRoute> sinkObservationRoute(PipelineIntentScope original,
            io.tapstate.core.model.SourceResource source, SourceCaptureResolution canonical) {
        var roster = configuration.intents().connectorBindings().load(original);
        var binding = roster.flatMap(state -> state.find(canonical.sourceId(),
                io.tapstate.core.model.PipelineNode.Purpose.CAPTURE)).orElse(null);
        // A committed direct channel can outlive its connector roster.
        boolean hasRoster = roster.filter(state -> !state.effective().isEmpty()).isPresent();
        if ((binding == null || binding.captureId() == null) && (hasRoster || configuration.preparations()
                .read(original.pipelineId()).filter(prepared -> prepared.phase() == PipelinePreparation.Phase.COMPLETE
                        && original.equals(prepared.scope())).isPresent())) {
            var direct = retainedDirectRoute(original, canonical.sourceId());
            if (direct.isPresent()) {
                var channel = direct.orElseThrow();
                if (binding == null && (!original.equals(channel.context().scope())
                        || !channel.sourceIdentity().equals(SourceCaptureIdentity.physical(
                                source.connector(), canonical.config().settings()))
                        || !channel.context().channelId().equals(SourceCaptureIdentity.directChannel(
                                canonical.config().directCoordinate(), original.pipelineId(), canonical.sourceId())))) throw refused();
                if (!channel.tables().equals(Set.copyOf(canonical.tables()))) throw refused();
                return Optional.of(new SinkObservationRoute(null, channel.context()));
            }
            if (binding != null) throw refused();
        }
        Supplier<SrsStores> stores = () -> bound.cache().srs(business(), this::active);
        var prepared = sharedDescriptor(original, source, canonical, binding,
                id -> configuration.capturePreparations().read(business(), id), stores);
        if (prepared.isEmpty()) {
            requireNoOrphanedCapture(canonical, captureId(binding, canonical), stores);
        }
        return prepared.map(capture -> new SinkObservationRoute(capture, null));
    }

    Optional<ConsumerOffset> sinkObservationOffset(PipelineIntentScope original, SinkObservationRoute route, String binding) {
        if (route.direct() != null) {
            return Optional.of(bound.cache().directChannels(business(), this::active).load(route.direct()).cursor());
        }
        // The cursor snapshot proves its own attachment, generation and checkpoint dependencies.
        var context = new SrsConsumerContext(new SrsConsumerKey(route.capture().chainId(),
                original.pipelineId(), binding), original.stateGeneration());
        return bound.cache().observationCursor(business(), context, this::active);
    }

    Optional<SrsMeta> startProgress(String chain, SrsStores stores) {
        if(stores.consumers().supportsControlSnapshot()){
            var held=stores.consumers().controlSnapshot(chain);
            if(held.isEmpty())return directPosition(chain);
            var original=held.orElseThrow().chain();
            return Optional.of(new SrsMeta(chain,original.resumeOverride()!=null?new ChainPosition(null,original.resumeOverride().token())
                    :original.checkpoint()==null?null:original.checkpoint().position(),held.orElseThrow().cursors(),List.of(),original.retention(),original.epoch(),
                    original.resumeOverride()!=null?original.resumeOverride().editedAt():original.checkpointAt(),original.resumeOverride()==null&&original.checkpoint()!=null));
        }
        var shared = stores.chains().load(chain);
        if (shared.isEmpty()) return directPosition(chain);
        return shared.map(original -> {
            var topology = stores.consumers().attached(chain);
            var cursors = topology.consumers().stream().map(member -> stores.consumers().cursor(member.context())
                    .orElseThrow(ThreeLayerStorePort::refused)).toList();
            return new SrsMeta(chain, original.resumeOverride() != null ? new ChainPosition(null, original.resumeOverride().token())
                    : original.checkpoint() == null ? null : original.checkpoint().position(), cursors,
                    List.of(), original.retention(), original.epoch(), original.resumeOverride() != null
                            ? original.resumeOverride().editedAt() : original.checkpointAt(),
                    original.resumeOverride() == null && original.checkpoint() != null);
        });
    }

    @Override public SrsMetaStore meta() {
        return new SrsMetaStore() {
            private SrsStores stores() { return metadataStores(); }
            @Override public Optional<SrsMeta> read(String chain) {
                return startProgress(chain, stores());
            }
            @Override public Optional<DurableSourceRead> durableSourceRead(String chain) {
                var shared = stores().chains().load(chain);
                if (shared.isPresent()) {
                    var original = shared.orElseThrow();
                    if (original.resumeOverride() != null || original.checkpoint() == null
                            || original.checkpoint().position().order().epoch() != original.epoch()) return Optional.empty();
                    return Optional.of(new DurableSourceRead(original.checkpoint().position(), true));
                }
                return directProgress(chain).flatMap(original -> {
                    var point = original.cursor().sinkAcked();
                    return original.resumeOverride() != null || original.current() == null || original.current().anchor() == null
                            || point == null || point.order().epoch() != original.epoch() ? Optional.empty() : Optional.of(new DurableSourceRead(point, false));
                });
            }
            @Override public List<String> miningChainIdsWithConsumer(String pipeline) {
                if (unprepared(pipeline)) return List.of();
                return stores().consumers().forPipeline(scope(pipeline)).stream().filter(member -> !member.detached())
                        .map(member -> member.context().key().miningChainId()).distinct().toList();
            }
            @Override public void create(String chain, String retention) { throw refused(); }
            @Override public void advanceSourceReadOffset(String chain, ChainPosition position) { throw refused(); }
            @Override public void rewindSourceReadOffset(String chain, String token) { throw refused(); }
            @Override public void upsertConsumerOffset(String chain, ConsumerOffset offset) { throw refused(); }
            @Override public void advanceConsumerReadSeq(String chain, String pipeline, String table, long sequence) { throw refused(); }
            @Override public void advanceSinkAcked(String chain, String pipeline, ChainPosition position) { throw refused(); }
            @Override public void setCdcStart(String chain, String pipeline, String token, long epoch) { throw refused(); }
            @Override public long openEpoch(String chain) { throw refused(); }
            @Override public void appendSchemaVersion(String chain, SchemaVersion version) { throw refused(); }
            @Override public void markSnapshotComplete(String chain, String pipeline, String table) { throw refused(); }
            @Override public void detachConsumer(String chain, String pipeline) { throw refused(); }
            @Override public void dropChain(String chain) { throw refused(); }
        };
    }
    @Override public KeyedStateStore keyedState() { throw refused(); }
    @Override public NestDeadLetterStore nestDeadLetters() { throw refused(); }
    @Override public OperatorStateStores operatorStateStores() {
        return new OperatorStateStores() {
            @Override public String defaultDatabase() { active(); return bound.binding().cache().database(); }
            @Override public OperatorStateStore inDatabase(String database) { throw refused(); }
        };
    }
    static TapstateException refused() { return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null); }
}
