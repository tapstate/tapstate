package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.*;
import java.util.*;
import java.util.function.BooleanSupplier;
import io.tapstate.core.model.*;
import io.tapstate.core.lifecycle.StateJson;

/** Executes only the original explicit Pipeline full and observes actual sink completion under its run fence. */
final class NativePipelineRecovery {
    private final MongoConfigurationDomain configuration;
    private final CachePreparation original;
    private final CacheAuthScope auth;
    private final PipelineRecoveryInspector inspector;
    private final PipelineFirstStatePreparer preparer;
    private final ConnectorProvisioner connectors;
    private final Engine engine;
    private final PipelineCaptureCoordinator captures;
    private final ExecutionAuthorization authorization;
    private final Runnable active;
    private final BooleanSupplier available;
    private final StorePort store;
    private final PipelineStoreViews views;

    NativePipelineRecovery(MongoConfigurationDomain configuration,CachePreparation original,StorePort store,
            PipelineFirstStatePreparer preparer,ConnectorProvisioner connectors,Engine engine,PipelineCaptureCoordinator captures,
            ExecutionAuthorization authorization,Runnable active,BooleanSupplier available,PipelineStoreViews views) {
        this.configuration=Objects.requireNonNull(configuration);this.original=Objects.requireNonNull(original);this.auth=original.authScope();
        this.preparer=Objects.requireNonNull(preparer);this.engine=Objects.requireNonNull(engine);this.captures=Objects.requireNonNull(captures);
        this.authorization=Objects.requireNonNull(authorization);this.active=Objects.requireNonNull(active);this.available=Objects.requireNonNull(available);
        this.store=Objects.requireNonNull(store);this.views=Objects.requireNonNull(views);
        this.connectors=Objects.requireNonNull(connectors);
        this.inspector=new PipelineRecoveryInspector(configuration,store,connectors,this::requireAvailable);
    }
    PipelineRecoveryInspector.Inspection inspect(StorageRecoveryCommands.Selection selection) {
        requireAvailable();return inspectOperatorDatabases(inspector.inspect(auth,selection));
    }
    PipelineRecoveryInspector.Inspection inspectCurrent(StorageRecoveryCommands.Selection selection) {
        requireAvailable();return inspector.inspectCurrent(auth,selection);
    }
    PipelineRecoveryInspector.Inspection verifyExternal(StorageRecoveryCommands.Selection selection) {
        requireAvailable();return inspectOperatorDatabases(inspector.inspectContinuation(auth,selection));
    }
    private PipelineRecoveryInspector.Inspection inspectOperatorDatabases(PipelineRecoveryInspector.Inspection inspected) {
        if(!inspected.operatorDatabases().isEmpty()) {
            if(!(views instanceof io.tapstate.adapters.mongostore.MongoCacheDomain cache))throw fenced();
            String id=inspected.manifest().selection().pipelineIds().iterator().next();
            var summary=configuration.cacheRecoveries().read(id).orElseThrow(NativePipelineRecovery::fenced);
            for(String database:inspected.operatorDatabases())cache.inspectRecoveredOperatorDatabase(summary,database,this::requireAvailable);
        }
        return inspected;
    }
    String failureCode(StorageRecoveryCommands.Plan plan) {
        requireAvailable();
        if(plan.phase()!=StorageRecoveryCommands.Phase.RUNNING || !plan.originalScope().equals(auth))return null;
        String id=plan.manifest().selection().pipelineIds().iterator().next();
        var summary=configuration.cacheRecoveries().read(id).orElseThrow(NativePipelineRecovery::fenced);
        if(configuration.preparations().read(id).orElseThrow(NativePipelineRecovery::fenced).phase()!=PipelinePreparation.Phase.COMPLETE)return null;
        var actual=views.pipelineStates(summary.targetScope()).read(id);
        if(actual.isEmpty() || StateJson.parse(actual.orElseThrow().stateJson())!=PipelineState.FAILED)return null;
        return views.pipelineObservations(summary.targetScope()).read(id).map(io.tapstate.core.lifecycle.Observation::failure)
                .map(io.tapstate.core.lifecycle.ObservationFailure::code).orElse(io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE.code());
    }
    interface MatchChangeInspector {
        List<SinkPreparationStore.Input> inspect(PipelineConvergencePass pass, ReadOnlyArtifactSnapshot snapshot,
                SourceModelSnapshot models, PipelinePreparationInputs inputs, List<SinkPreparationStore.Input> targets,
                SinkPreparationStore.Key changed);
    }

    StoreBackedDagSource.CapturedStartGuard capturedStartGuard(MatchChangeInspector changes) {
        return new StoreBackedDagSource.CapturedStartGuard() {
            @Override public Inspection inspect(PipelineConvergencePass pass,ReadOnlyArtifactSnapshot snapshot,SourceModelSnapshot models) {
                return inspectCaptured(pass,snapshot,models,changes);
            }
            @Override public void retireCoveredKeyMoves(PipelineConvergencePass pass) {
                requireAvailable();
                retireCovered(pass);
            }
        };
    }

    private boolean retireCovered(PipelineConvergencePass pass) {
        var id = pass.scope().pipelineId();
        var windows = configuration.keyMoveWindows();
        var retained = windows.read(id);
        if (retained.isEmpty()) return true;
        var window = retained.get();
        return window.scope().equals(pass.scope()) && views instanceof SrsStoreViews sources
                && KeyMoveRecovery.retire(windows, window, sources, () -> pass.requirePipeline(id));
    }

    StoreBackedDagSource.CapturedStartGuard.Inspection inspectCaptured(
            PipelineConvergencePass pass, ReadOnlyArtifactSnapshot snapshot, SourceModelSnapshot models) {
        return inspectCaptured(pass, snapshot, models, null);
    }

    private StoreBackedDagSource.CapturedStartGuard.Inspection inspectCaptured(
            PipelineConvergencePass pass, ReadOnlyArtifactSnapshot snapshot, SourceModelSnapshot models,
            MatchChangeInspector changes) {
        requireAvailable();String id=pass.scope().pipelineId();pass.requirePipeline(id);
        var authored=StoredArtifacts.requirePipeline(snapshot,id);
        var pipeline=PipelineInlining.inline(authored,snapshot);
        var sources=new LinkedHashMap<String,SourceResource>();
        for(String source:pipeline.sourceIds())sources.put(source,StoredArtifacts.requireSource(snapshot,source));
        var scope = pass.scope();
        if (views instanceof io.tapstate.adapters.mongostore.MongoCacheDomain cache) {
            var retained = cache.retainedSourceRoutes(scope, () -> pass.requirePipeline(id));
            models = models.withDirectOverrides(RetainedSourceRoutes.directOverrides(authored, pipeline, sources, retained));
        }
        var inputs = models.preparationInputs(scope, authored, pipeline, sources);
        Optional<PipelineCacheRecovery> summary;
        try {
            summary = configuration.cacheRecoveries().readForCaptureStartup(id);
        } catch (RuntimeException failure) {
            // Report the source refusal first, even when CONFIG cannot choose the startup branch.
            preparer.verifyRetainedSources(scope, inputs, readMode(authored));
            throw failure;
        }
        if (summary.isEmpty()) {
            requireAvailable();
            pass.requirePipeline(id);
            var original = pass.claim();
            var targets = new ArrayList<SinkPreparationStore.Input>();
            var layout = new ArrayList<SinkPreparationStore.MatchLayout>();
            var retained = captures.retainedPlanningModels(pass, snapshot, models, guard -> {
                var sinks = preparer.verifyRetainedSourcesAndInspectSinks(scope, inputs, readMode(authored), original, guard);
                targets.addAll(sinks.targets());
                layout.addAll(sinks.layout());
                return sinks.hasPreparedModels();
            });
            requireAvailable();
            if (!retireCovered(pass)) throw PipelineKeyMoveWindows.unresolved(id);
            var changed = changedTarget(pipeline, targets, layout);
            if (changed == null) return new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), retained, targets);
            if (changes == null || !canSwitchGeneration(pass, scope, targets)
                    || pass.metricState().stoppedStart().isEmpty()) {
                throw StoreBackedDagSource.unverifiedSelection(id, changed.nodeId(), changed.target());
            }
            var candidate = changes.inspect(pass, snapshot, retained, inputs, targets, changed);
            return new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), retained, candidate);
        }
        // A completed cache recovery keeps its pinned connectors across later ordinary restarts.
        var recovered = preparer.verifyRetainedSourcesAndInspectSinks(scope, inputs, readMode(authored), pass.claim(),
                () -> pass.requirePipeline(id));
        if (!retireCovered(pass)) throw PipelineKeyMoveWindows.unresolved(id);
        if(!summary.orElseThrow().targetScope().equals(scope))throw fenced();
        requireOriginalMatchFields(pipeline, recovered.targets());
        var contexts=new LinkedHashMap<String,SourceResource>();
        var nodeConfigs=new LinkedHashMap<String,Map<String,Object>>();
        var sharedDefaults = new HashSet<String>();
        var direct = new HashMap<String, SourceRef>();
        for(var ref:pipeline.sources()) {
            var namespace = RequiredNoteOwner.namespace(new PipelineNode(id,ref.binding()),PipelineNode.Purpose.CAPTURE);
            contexts.put(namespace, PipelineSourceConfig.effective(ref,sources.get(ref.id())));
            nodeConfigs.put(namespace, ref.nodeConfig());
            if (ref instanceof SourceRef.Spec spec && readMode(authored) != ReadMode.SNAPSHOT_ONLY
                    && sources.get(ref.id()).config().get("preImage") instanceof Boolean) {
                if (!spec.srs()) direct.put(namespace, ref);
                else if (ref.nodeConfig().isEmpty() || PipelineSourceConfig.sharedReference(ref, sources.get(ref.id())) != ref)
                    sharedDefaults.add(namespace);
            }
        }
        if(pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync()!=null)for(var sync:serve.sync())
            contexts.put(RequiredNoteOwner.namespace(new PipelineNode(id,PipelineConnectorNodes.syncNodeId(sync)),PipelineNode.Purpose.SYNC),StoredArtifacts.requireSource(snapshot,sync.source()));
        if(pipeline.view() instanceof ViewBlock.Inline view) {
            String managed=snapshot.managedDefaultSourceId().orElseThrow(NativePipelineRecovery::fenced);
            contexts.put(RequiredNoteOwner.namespace(new PipelineNode(id,view.id()),PipelineNode.Purpose.VIEW),StoredArtifacts.requireSource(snapshot,ViewTargetResolver.resolve(view,managed).sourceId()));
        }
        var hashes=new TreeMap<String,String>();var notes=configuration.requiredNotes().guardedBy(this::requireAvailable);
        for(var entry:contexts.entrySet()) {
            var token=notes.open(new RequiredNoteOwner(auth.bindingVersion(),entry.getKey(),RequiredNoteOwner.Kind.PIPELINE,id,pass.scope().stateGeneration()));
            var origin=notes.origin(token);var source=entry.getValue();
            var requested = nodeConfigs.get(entry.getKey());
            boolean exact = ConnectorNoteOrigin.matches(origin, source.connector(), origin.artifactHash(), source.config(), requested);
            RequiredNoteOrigin shared = null;
            if (!exact && !sharedDefaults.contains(entry.getKey())) {
                var ref = direct.get(entry.getKey());
                if (ref == null || !(views instanceof io.tapstate.adapters.mongostore.MongoCacheDomain cache)) throw fenced();
                var member = LegacySharedCapture.published(scope, ref.binding(), cache.srs(
                        PipelineConnectorExecutions.business(scope), () -> pass.requirePipeline(id)).consumers()).orElseThrow(NativePipelineRecovery::fenced);
                var chain = member.context().key().miningChainId();
                var base = PipelineSourceConfig.chain(SourceRef.bare(ref.id()), sources.get(ref.id()));
                if (!LegacySharedCapture.matchesBase(chain, base, origin.artifactHash())
                        || !member.tables().containsAll(inputs.selectedTables().get(ref.binding()))) throw fenced();
                shared = notes.originIfPresent(notes.open(PipelineConnectorExecutions.chainOwner(scope, chain)))
                        .orElseThrow(NativePipelineRecovery::fenced);
            }
            var retained = connectors.resolveRetained(notes, token, origin);
            if (shared != null && !shared.equals(ConnectorNoteOrigin.capturePipeline(
                    source.connector(), retained, source.config(), Map.of()))) throw fenced();
            if (!exact && PipelineConnectorExecutions.inheritedOptions(source.connector(), source.config(),
                    requested, retained, origin) == null) throw fenced();
            String prior=hashes.putIfAbsent(source.connector(),origin.artifactHash());if(prior!=null && !prior.equals(origin.artifactHash()))throw fenced();
        }
        ConnectorProvisioner pinned=fixed(hashes);
        var pending=configuration.recoveryCommands().current(auth);
        if(pending.isPresent() && pending.orElseThrow().manifest().selection().extent()==StorageRecoveryCommands.Extent.PIPELINE
                && pending.orElseThrow().manifest().selection().pipelineIds().contains(id)
                && pending.orElseThrow().phase()!=StorageRecoveryCommands.Phase.COMPLETE) {
            var plan=pending.orElseThrow();if(plan.phase()!=StorageRecoveryCommands.Phase.RUNNING)throw fenced();
            var inspected=new PipelineRecoveryInspector(configuration,store,pinned,this::requireAvailable).inspectCaptured(auth,plan.manifest().selection(),snapshot,models);
            requireSame(plan,inspected);configuration.cacheRecoveries().authorizeFull(plan,id).requireActive();
        }
        pass.requirePipeline(id);
        // Keep recovery authorization tied to the original inputs. Only planning may use the reader's snapshot.
        if (!recovered.hasPreparedModels() && pipeline.sources().stream().anyMatch(ref ->
                ref instanceof SourceRef.Spec spec && spec.srs() && "mongodb".equals(sources.get(ref.id()).connector())))
            models = captures.retainedPlanningModels(pass, snapshot, models, guard -> false);
        return new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.copyOf(hashes), models, recovered.targets());
    }

    // Opening a capture replaces its writer evidence. Check the frozen roster before that happens,
    // then let the normal preparation transaction verify the complete physical plan again.
    static boolean canSwitchGeneration(PipelineConvergencePass pass, PipelineIntentScope scope,
            List<SinkPreparationStore.Input> targets) {
        if (scope.stateGeneration() == 1) return true;
        if (pass.sinkPreparations(pass.claim()).requiresFullReplacement()) return false;
        var syncs = targets.stream().filter(target -> target.key().purpose() == PipelineNode.Purpose.SYNC).toList();
        return !syncs.isEmpty()
                && syncs.stream().allMatch(target -> target.fullLoad() && target.policy() == OnFullLoad.CLEAR);
    }

    static void requireOriginalMatchFields(PipelineResource pipeline, List<SinkPreparationStore.Input> targets) {
        var changed = changedTarget(pipeline, targets, List.of());
        if (changed != null) throw StoreBackedDagSource.unverifiedSelection(pipeline.id(), changed.nodeId(), changed.target());
    }

    private static SinkPreparationStore.Key changedTarget(PipelineResource pipeline, List<SinkPreparationStore.Input> targets,
            List<SinkPreparationStore.MatchLayout> layout) {
        if (targets.isEmpty()) return null;
        var writers = new HashMap<String, SyncElement>();
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
            for (var sync : serve.sync()) writers.put(PipelineConnectorNodes.syncNodeId(sync), sync);
        }
        boolean sharedNestHistory = StoreBackedDagSource.startsWithNest(pipeline)
                && writers.values().stream().anyMatch(SyncElement::hasMatchFields);
        for (var original : targets) {
            var key = original.key();
            if (key.purpose() != PipelineNode.Purpose.SYNC) continue;
            var sync = writers.get(key.nodeId());
            if (sharedNestHistory && sync != null && !layout.isEmpty()
                    && sync.hasMatchFields() != layout.stream().anyMatch(entry -> entry.node().equals(key.nodeId()))) return key;
            // An inferred Nest peer's effective key comes from the captured output model. The
            // pre-capture match planner checks its exact fields and inferred-origin digest.
            if (sharedNestHistory && sync != null && !sync.hasMatchFields()) continue;
            var fields = sync == null ? List.<String>of() : sync.matchFieldsForTable(key.target()).orElse(List.of());
            if (!original.matchFields().equals(fields)) return key;
        }
        return null;
    }

    private ConnectorProvisioner fixed(Map<String,String> hashes) {
        var captured=Map.copyOf(hashes);
        return new ConnectorProvisioner() {
            @Override public ConnectorRef resolve(String connector) {
                var hash=captured.get(connector);if(hash==null)throw fenced();return connectors.resolve(connector,hash);
            }
            @Override public ConnectorRef resolve(String connector,String hash){return connectors.resolve(connector,hash);}
        };
    }
    long acceptedIntentRevision(StorageRecoveryCommands.Plan plan) {
        requireAvailable();
        if(!plan.originalScope().equals(auth) || plan.manifest().selection().extent()!=StorageRecoveryCommands.Extent.PIPELINE
                || plan.manifest().selection().pipelineIds().size()!=1)throw fenced();
        String id=plan.manifest().selection().pipelineIds().iterator().next();
        var summary=configuration.cacheRecoveries().read(id).orElseThrow(NativePipelineRecovery::fenced);
        var intent=configuration.intents().load(id).orElseThrow(NativePipelineRecovery::fenced);
        if(intent.deleted() || !intent.scope().equals(summary.targetScope()))throw fenced();
        return intent.intentRevision();
    }
    void start(StorageRecoveryCommands.Plan requested,boolean explicitContinuation,long acceptedRevision) {
        requireAvailable();var commands=configuration.recoveryCommands();
        var current=commands.find(auth,requested.operationId()).orElseThrow(NativePipelineRecovery::fenced);
        if(!current.originalScope().equals(auth) || !current.planHash().equals(requested.planHash()) || current.controlRevision()!=requested.controlRevision())throw fenced();
        if(current.phase()==StorageRecoveryCommands.Phase.COMPLETE)return;
        if(current.phase()==StorageRecoveryCommands.Phase.RUNNING && !explicitContinuation)return;
        if(current.phase()!=StorageRecoveryCommands.Phase.CONFIRMED && current.phase()!=StorageRecoveryCommands.Phase.RUNNING)throw fenced();
        if(acceptedIntentRevision(current)!=acceptedRevision)throw fenced();
        var inspected=current.phase()==StorageRecoveryCommands.Phase.CONFIRMED?inspector.inspect(auth,current.manifest().selection()):inspector.inspectContinuation(auth,current.manifest().selection());
        requireSame(current,inspected);if(inspected.intentRevision()!=acceptedRevision)throw fenced();
        inspectOperatorDatabases(inspected);
        var running=current.phase()==StorageRecoveryCommands.Phase.CONFIRMED?commands.guardedBy(this::requireAvailable).start(current):current;
        String id=running.manifest().selection().pipelineIds().iterator().next();
        var permission=configuration.cacheRecoveries().guardedBy(this::requireAvailable).authorizeFull(running,id);
        ConnectorProvisioner fixed=fixed(inspected.connectorHashes());
        var notes=new PipelinePrivateNoteRetirement(configuration.requiredNotes(),configuration.rebuilds(),fixed);
        var predecessor = configuration.intents().connectorBindings().previousForRecovery(permission.recovery().targetScope()).orElse(null);
        preparer.prepareRecovered(permission,inspected.inputs(),() -> {
            requireAvailable();
            if(engine.captureRun(id).filter(Engine.Run::isCarryingAJob).isPresent())throw fenced();
            notes.reconcileRecovered(permission,inspected.privateContexts(),inspected.nodeConfigs(),predecessor,this::requireAvailable);
        });
        requireAvailable();permission.requireActive();
        if(!inspected.operatorDatabases().isEmpty()) {
            if(!(views instanceof io.tapstate.adapters.mongostore.MongoCacheDomain cache))throw fenced();
            var node=preparer.requireCurrentNode();
            for(String database:inspected.operatorDatabases())cache.prepareRecoveredOperatorDatabase(permission,node,database,this::requireAvailable);
        }
        var target=permission.recovery().targetScope();
        var configuredNotes=configuration.requiredNotes().guardedBy(() -> {requireAvailable();permission.requireActive();});
        connectors.withArtifactRetention(() -> {
            for(var entry:inspected.privateContexts().entrySet()) {
                var token=configuredNotes.open(new RequiredNoteOwner(target.bindingVersion(),entry.getKey(),RequiredNoteOwner.Kind.PIPELINE,id,target.stateGeneration()));
                var source=entry.getValue();
                var ref = fixed.resolve(source.connector());
                var nodeConfig = inspected.nodeConfigs().get(entry.getKey());
                var retained = configuredNotes.originIfPresent(token);
                RequiredNoteOrigin expected;
                if (retained.isPresent()) {
                    expected = retained.orElseThrow();
                    if (!ConnectorNoteOrigin.matches(expected, source.connector(), ref.contentHash(), source.config(), nodeConfig)) throw fenced();
                } else {
                    expected = nodeConfig == null
                            ? ConnectorNoteOrigin.capture(source.connector(),ref.contentHash(),source.config())
                            : ConnectorNoteOrigin.capturePipeline(source.connector(),ref,source.config(),nodeConfig);
                }
                connectors.retain(ref);
                if (!expected.equals(configuredNotes.prepareOrigin(token,expected))) throw fenced();
                connectors.markBound(configuredNotes, token, expected);
            }
            return null;
        });
        var intent=configuration.intents().load(id).orElseThrow(NativePipelineRecovery::fenced);
        if(intent.deleted() || intent.intentRevision()!=inspected.intentRevision() || !intent.scope().equals(permission.recovery().targetScope()))throw fenced();
        if(intent.desired().targetState()!=PipelineState.RUNNING && !configuration.intents().guardedBy(this::requireAvailable)
                .startRecovered(permission,inspected.intentRevision(),inspected.inputs().pipelineHash()))throw fenced();
    }
    @org.springframework.scheduling.annotation.Scheduled(fixedDelay=1000)
    void observeCompletion() {
        if(!available.getAsBoolean())return;
        try {
            active.run();var commands=configuration.recoveryCommands();var pending=commands.currentForCompletion(original);
            if(pending.isEmpty())return;var plan=pending.orElseThrow();
            if(!plan.originalScope().equals(auth) || plan.phase()!=StorageRecoveryCommands.Phase.RUNNING
                    || plan.manifest().selection().extent()!=StorageRecoveryCommands.Extent.PIPELINE || plan.manifest().selection().pipelineIds().size()!=1)return;
            String id=plan.manifest().selection().pipelineIds().iterator().next();
            var summary=configuration.cacheRecoveries().read(id).orElseThrow(NativePipelineRecovery::fenced);
            var permission=configuration.cacheRecoveries().authorizeFull(plan,id);permission.requireActive();
            var intent=configuration.intents().load(id).orElseThrow(NativePipelineRecovery::fenced);
            if(intent.deleted() || !intent.scope().equals(summary.targetScope()) || intent.desired().targetState()!=PipelineState.RUNNING)return;
            var checkpoint=views.pipelineStates(summary.targetScope()).read(id);
            if(checkpoint.isPresent() && StateJson.parse(checkpoint.orElseThrow().stateJson())==PipelineState.COMPLETED) {
                // This is the new scope's normal sink-verified terminal fact, never a reconstructed old position.
                commands.guardedBy(() -> {requireAvailable();permission.requireActive();}).complete(plan);return;
            }
            var run=engine.captureRun(id);
            if(run.isEmpty() || !run.orElseThrow().isCarryingAJob() || run.orElseThrow().failure().isPresent())return;
            if(!(run.orElseThrow().operatorManifest().executionIdentity() instanceof ExecutionFence fence) || fence.scope()==null || !fence.scope().equals(summary.targetScope()))throw fenced();
            var claim=authorization.require(fence);var capture=captures.forRun(summary.targetScope(),claim,fence);
            if(!capture.isCapturing(id) || capture.captureFailure(id).isPresent())return;
            var bindings=capture.captureBindings();
            if(!bindings.freshFullLoad() || !bindings.original().equals(fence))return;
            if(!bindings.snapshots().isEmpty() || !capture.loadDelivered(id))return;
            permission.requireActive();
            // The real target evidence is already fixed. The CONFIG callback uses only the captured local proof.
            commands.guardedBy(() -> {requireAvailable();permission.requireActive();authorization.requireLocal(fence);}).complete(plan);
        } catch(TapstateException unavailable) {
            // Missing or changed evidence keeps the original operation incomplete; it never starts another run.
        }
    }
    private static void requireSame(StorageRecoveryCommands.Plan plan,PipelineRecoveryInspector.Inspection inspected) {
        if(!plan.manifest().definitionHashes().equals(inspected.manifest().definitionHashes())
                || !plan.manifest().dependencyHash().equals(inspected.manifest().dependencyHash())
                || !plan.manifest().affectedPipelineIds().equals(inspected.manifest().affectedPipelineIds()))throw fenced();
    }
    private static ReadMode readMode(PipelineResource pipeline){return ReadMode.effective(pipeline);}
    private void requireAvailable(){active.run();if(!available.getAsBoolean())throw fenced();}
    private static TapstateException fenced(){return new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);}
}
