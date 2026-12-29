package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoDestination;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.adapters.pdk.ConnectorStateNamespace;
import io.tapstate.adapters.transform.MapSpec;
import io.tapstate.adapters.transform.StatelessTransforms;
import io.tapstate.adapters.transform.UnwindSpec;
import io.tapstate.control.core.PipelineWriteTargets;
import io.tapstate.control.core.PipelineOutputNames;
import io.tapstate.control.core.DraftModelRefresh.PlannedOutput;
import io.tapstate.control.core.DraftModelRefresh.ModelRule;
import io.tapstate.control.core.DraftModelRefresh.StageCheckpoint;
import io.tapstate.control.core.PipelineDraftCompiler.ModelBranch;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.DraftModelStore.Output;
import io.tapstate.core.event.Op;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.dsl.PipelineInputs;
import io.tapstate.core.dsl.PipelinePhysicalTables;
import io.tapstate.core.dsl.KeyProjection;
import io.tapstate.core.dsl.NodeColumns;
import io.tapstate.adapters.transform.JsOutputAnalysis;
import io.tapstate.core.dsl.JsNodeModel;
import io.tapstate.core.dsl.NodeModelDerivation;
import io.tapstate.core.dsl.NodeModelEvidence;
import io.tapstate.core.dsl.MatchFieldsRules;
import io.tapstate.core.dsl.aggregate.AggregateStepSpec;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.dsl.UnwindWriteKeys;
import io.tapstate.core.lifecycle.ParallelismBudget;
import io.tapstate.core.lifecycle.PipelineStateHolding;
import io.tapstate.core.lifecycle.PipelineStateInventory;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.PipelineSourceConfig;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.AggregateBinding;
import io.tapstate.runtime.engine.DagBindings;
import io.tapstate.runtime.engine.aggregate.AggregateStores;
import io.tapstate.runtime.engine.ExecutionShape;
import io.tapstate.runtime.engine.DagTraceBinding;
import io.tapstate.runtime.engine.FrontierBinding;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.NodeVertices;
import io.tapstate.runtime.engine.PipelineDagBuilder;
import io.tapstate.runtime.engine.FiniteEnvelopeSourceProcessor;
import io.tapstate.runtime.engine.ReplayFloorFactory;
import io.tapstate.runtime.engine.SinkAckFactory;
import io.tapstate.runtime.engine.SinkTarget;
import io.tapstate.runtime.engine.ViewSinkWriters;
import io.tapstate.runtime.engine.join.JoinBinding;
import io.tapstate.runtime.engine.join.JoinStoresBinding;
import io.tapstate.runtime.engine.nest.DurableNestDeadLetter;
import io.tapstate.runtime.engine.nest.NestBinding;
import io.tapstate.runtime.engine.nest.NestClock;
import io.tapstate.runtime.engine.nest.NestDeadLetter;
import io.tapstate.runtime.engine.nest.NestStateLedger;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.runtime.srs.CaptureRunUnit;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.runtime.srs.SrsSourceProcessor;
import io.tapstate.runtime.srs.StartFrom;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.SinkPreparationNamespace;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ConsumerProgressKind;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SinkPreparationStore;
import io.tapstate.spi.store.PipelineCachePreparations;
import io.tapstate.spi.store.SourceIndex;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.spi.store.SrsMeta;
import io.tapstate.spi.store.SrsReplicaSettingsStore;
import io.tapstate.spi.store.StartLoad;
import io.tapstate.spi.store.StorePort;
import io.tapstate.spi.capture.FieldSchema;
import io.tapstate.spi.capture.TableSchema;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import io.tapstate.core.event.Envelope;

/**
 * Builds the Jet topology a pipeline runs from its stored artifact. It loads the pipeline and the source and
 * target artifacts it references, turns each into the leaf and reference bindings the engine's DAG builder
 * needs, and returns the DAG the builder assembles - source vertices to a linear transform chain to serve
 * sink vertices. The builder owns the topology; this owns how each leaf resolves from the store.
 *
 * <p>Only serializable coordinates cross onto the DAG: a source vertex carries its resolved change-ring name
 * and stream name, a transform vertex carries the port's serializable shape, and a sink vertex carries the
 * resolved connector coordinates and resolves the connector on the member that opens it. The reference and
 * leaf resolution itself runs here, on the assembly side, so nothing store-bound is shipped.
 *
 * <p>The sink-writer factory is a constructor seam: production binds the PDK factory that resolves the
 * connector member-side, while a data-flow test can bind a capturing sink so the topology runs without a real
 * connector. Deriving the source's change-ring identity is delegated to the shared source resolution so the
 * reader built here and the capture side that fills the ring land on the same ring.
 *
 * <p>A source may read several tables, and a serve.sync element names a source id as its target connection
 * supplier. Start position defaults to the earliest buffered change.
 */
final class StoreBackedDagSource implements DagSource {

    private static final String AGGREGATE_STEP_PREFIX = "aggregate step '";

    private final StorePort storePort;
    private final ArtifactStore artifactStore;
    private final java.util.function.BiFunction<String, SourceResource, SourceModel> modelInputs;
    private final SinkWriterBinder sinkWriterBinder;
    private final TargetModelResolver targetModelResolver;
    private final NestSettings nestSettings;
    private final StoreReachability storeReachability;
    private final JoinSchemaDrift joinSchemaDrift;
    private final SourceSchemaCopy sourceSchemaCopy;
    private final StepSchemaRecord stepSchemaRecord;
    private final io.tapstate.spi.store.DerivedSchemaStore modelRecords;
    private final SourcePlacement sourcePlacement;
    private final boolean requireMarkedStore;
    // The members a run built now takes part on, by stable id, read at the moment it is built: the widths of its
    // nodes are worked out for exactly these, and the plan the run records names them.
    private final Supplier<List<String>> members;
    private static final String PIPELINE_PARAMETER = "pipeline";
    // The one member a source built without a cluster plans over: no cluster names it, so it is named here.
    private static final String LOCAL_MEMBER = "local";
    private final ParallelismBudget parallelismBudget;
    private DagCapacityInspection.Sizing capacitySizing;
    private boolean replicaSnapshot;
    interface CapturedStartGuard {
        record Inspection(Map<String, String> connectorHashes, SourceModelSnapshot models,
                List<SinkPreparationStore.Input> retainedTargets) {
            Inspection(Map<String, String> connectorHashes, SourceModelSnapshot models) {
                this(connectorHashes, models, List.of());
            }

            public Inspection {
                retainedTargets = List.copyOf(retainedTargets);
            }
        }
        Inspection inspect(PipelineConvergencePass pass, ReadOnlyArtifactSnapshot artifacts, SourceModelSnapshot models);
        default void retireCoveredKeyMoves(PipelineConvergencePass pass) {}
        CapturedStartGuard NONE = (pass, artifacts, models) -> new Inspection(Map.of(), models);
    }
    @Override public void retireCoveredKeyMoves(PipelineConvergencePass pass) {
        capturedStartGuard.retireCoveredKeyMoves(pass);
    }

    private final CapturedStartGuard capturedStartGuard;
    private final java.util.function.BiFunction<ExecutionFence,Map<String,Long>,SinkAckFactory> boundedLoads;
    private final java.util.function.BiFunction<ExecutionFence,SinkAckFactory,SinkAckFactory> initialReceipts;

    StoreBackedDagSource(StorePort storePort) {
        this(storePort, assembledSinkWriterBinder());
    }

    /** A source whose nests are held to what {@code nestSettings} allows, and the member configured from. */
    StoreBackedDagSource(StorePort storePort, NestSettings nestSettings) {
        this(storePort, assembledSinkWriterBinder(), nestSettings);
    }

    /** A source that holds a view's managed store to answering before the pipeline is built. */
    StoreBackedDagSource(StorePort storePort, StoreReachability storeReachability) {
        this(storePort, assembledSinkWriterBinder(), NestSettings.defaults(), storeReachability);
    }

    /**
     * The assembled source: nests held to {@code nestSettings}, the store probed before a view is built, and
     * every source vertex run where {@code sourcePlacement} says. The member a start runs on starts the
     * capture before it builds the topology, so that member is where the capture's hand-off fills and where
     * the vertex that drains it has to be.
     */
    StoreBackedDagSource(
            StorePort storePort, NestSettings nestSettings, StoreReachability storeReachability,
            SourcePlacement sourcePlacement) {
        this(storePort, assembledSinkWriterBinder(), nestSettings, storeReachability, sourcePlacement);
    }

    StoreBackedDagSource(
            StorePort storePort, NestSettings nestSettings, StoreReachability storeReachability,
            SourcePlacement sourcePlacement, boolean requireMarkedStore) {
        this(storePort, assembledSinkWriterBinder(), nestSettings, storeReachability, sourcePlacement,
                Objects.requireNonNull(storePort, "storePort").artifacts(), requireMarkedStore,
                () -> List.of(LOCAL_MEMBER), ParallelismBudget.DEFAULTS);
    }

    /**
     * The assembled source for a cluster: as above, with each run's node widths worked out for the members
     * {@code members} reports - by stable id - when the run is built, within {@code parallelismBudget}.
     */
    StoreBackedDagSource(
            StorePort storePort, NestSettings nestSettings, StoreReachability storeReachability,
            SourcePlacement sourcePlacement, Supplier<List<String>> members, ParallelismBudget parallelismBudget) {
        this(storePort, assembledSinkWriterBinder(), nestSettings, storeReachability, sourcePlacement,
                Objects.requireNonNull(storePort, "storePort").artifacts(), false, members, parallelismBudget);
    }

    StoreBackedDagSource(
            StorePort storePort, NestSettings nestSettings, StoreReachability storeReachability,
            SourcePlacement sourcePlacement, boolean requireMarkedStore, Supplier<List<String>> members,
            ParallelismBudget parallelismBudget) {
        this(storePort, assembledSinkWriterBinder(), nestSettings, storeReachability, sourcePlacement,
                Objects.requireNonNull(storePort, "storePort").artifacts(), requireMarkedStore, members,
                parallelismBudget);
    }

    /**
     * The binder the product is assembled with, named rather than written inline at each construction.
     *
     * <p>It has to be this one and not a method reference to the factory. A method reference binds to the
     * interface's single abstract method, which is the shape taking one model, and the default that adapts
     * a model-per-stream call to it has to pick one of them - so it picks none as soon as there is more than
     * one, and a pipeline reading two tables reaches its sink with no model at all.
     */
    static SinkWriterBinder assembledSinkWriterBinder() {
        return new PdkSinkWriterBinder();
    }

    /** The binder this source will bind its sinks through. */
    SinkWriterBinder sinkWriterBinder() {
        return sinkWriterBinder;
    }

    @Override
    public StartPreparation prepareStart(String pipelineId, String defaultDatabase) {
        return prepareCapturedStart(ReadOnlyArtifactSnapshot.capture(artifacts()), pipelineId, defaultDatabase, modelRecords);
    }

    @Override
    public StartPreparation prepareStart(PipelineConvergencePass pass, String defaultDatabase) {
        return prepareStart(pass, defaultDatabase, (connectors, hashes) -> {});
    }

    @Override
    public StartPreparation prepareStart(PipelineConvergencePass pass, String defaultDatabase,
            java.util.function.BiConsumer<Set<String>, Map<String, String>> connectorInputs) {
        Objects.requireNonNull(pass, "pass");
        Objects.requireNonNull(connectorInputs, "connectorInputs");
        String pipelineId = pass.scope().pipelineId();
        pass.requirePipeline(pipelineId);
        ReadOnlyArtifactSnapshot snapshot = ReadOnlyArtifactSnapshot.captureForStart(artifacts(), pipelineId);
        PipelineResource original = StoredArtifacts.requirePipeline(snapshot, pipelineId);
        String latest = io.tapstate.core.model.canonical.CanonicalHash.of(original);
        String requested = pass.intent().desired().revision();
        if (!latest.equals(requested)) {
            if (isUnstartedClearSuccessor(pass)) throw clearedStartConflict(pipelineId, requested, latest);
            throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        }
        StartPreparation prepared;
        try {
            prepared = prepareCapturedStart(snapshot, pipelineId, defaultDatabase, pass.derivedSchemas(), pass, connectorInputs);
        } catch (PipelineCachePreparations.BoundSourceRevisionChanged changed) {
            if (isUnstartedClearSuccessor(pass)) {
                throw clearedStartConflict(pipelineId, changed.requested(), changed.latest());
            }
            throw changed;
        }
        pass.requirePipeline(pipelineId);
        return prepared;
    }

    private boolean isUnstartedClearSuccessor(PipelineConvergencePass pass) {
        return storePort instanceof ThreeLayerStorePort nativeStore && nativeStore.forPass(pass).isUnstartedClearSuccessor();
    }

    private static TapstateException clearedStartConflict(String pipelineId, String requested, String latest) {
        return new TapstateException(IoError.CLEARED_PIPELINE_START_VERSION_CONFLICT,
                Map.of(PIPELINE_PARAMETER, pipelineId, "requested", requested, "latest", latest), null);
    }

    private StartPreparation prepareCapturedStart(ReadOnlyArtifactSnapshot snapshot, String pipelineId, String defaultDatabase,
            io.tapstate.spi.store.DerivedSchemaStore records) {
        return prepareCapturedStart(snapshot, pipelineId, defaultDatabase, records, null, (connectors, hashes) -> {});
    }
    private StartPreparation prepareCapturedStart(ReadOnlyArtifactSnapshot snapshot,String pipelineId,String defaultDatabase,
            io.tapstate.spi.store.DerivedSchemaStore records, PipelineConvergencePass pass,
            java.util.function.BiConsumer<Set<String>, Map<String, String>> connectorInputs) {
        PipelineResource authored = PipelineInlining.inline(StoredArtifacts.requirePipeline(snapshot,pipelineId),snapshot);
        checkJoinDestinations(authored);
        if (pass != null && storePort instanceof ThreeLayerStorePort nativeStore)
            nativeStore.requireCompatibleJoin(pass.scope(), authored);
        var sources = authored.sourceIds().stream().distinct().map(id -> StoredArtifacts.requireSource(snapshot,id)).toList();
        var schemas = pass != null && storePort instanceof ThreeLayerStorePort nativeStore
                ? nativeStore.startSchemas() : storePort.schemas();
        SourceModelSnapshot models = SourceModelSnapshot.capture(pipelineId, sources, schemas);
        var inspection = pass == null
                ? new CapturedStartGuard.Inspection(Map.of(), models)
                : capturedStartGuard.inspect(pass, snapshot, models);
        models = inspection.models();
        PipelineResource pipeline = models.effective(authored);
        StoreBackedDagSource captured = new StoreBackedDagSource(
                storePort, sinkWriterBinder, nestSettings, storeReachability, sourcePlacement, snapshot,
                requireMarkedStore, members, parallelismBudget, records, models::modelForBinding, boundedLoads, CapturedStartGuard.NONE, initialReceipts);
        captured.capacitySizing = capacitySizing;
        captured.replicaSnapshot = pass != null && storePort instanceof ThreeLayerStorePort nativeStore
                && pipeline.transforms() != null && pipeline.transforms().stream().anyMatch(step ->
                        step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join)
                && (nativeStore.hasJoinTarget(pass) || nativeStore.signedJoins() && signedJoin(pipeline));
        var verifiedStreams = captured.requireVerifiedMatchPlan(pipeline, pass, inspection.retainedTargets());
        var writerPlan = captured.withRetainedNestPhysicalModels(pipeline, verifiedStreams, inspection.retainedTargets());
        captured.requireDiscovered(pipeline);
        Map<String, String> sinkConnectors = captured.sinkConnectors(pipelineId);
        connectorInputs.accept(Set.copyOf(sinkConnectors.values()), inspection.connectorHashes());
        PreparedOperators operators = pass == null ? null : captured.prepareOperators(pipeline,defaultDatabase,pass);
        NestCapacity capacity = operators == null ? captured.capacityOf(pipelineId) : NestCapacity.none();
        Set<OperatorStateLocation> locations = operators == null ? captured.stateLocations(pipelineId,defaultDatabase) : Set.of();
        // Freshness belongs to the start before capture registers its ring cursor and snapshot seam.
        // Carry that answer into the deferred build rather than re-reading capture's own mutations.
        boolean freshFullLoad = pass == null && captured.freshFullLoad(pipeline);
        return new StartPreparation(
                capacity, locations, Optional.of(snapshot),
                () -> captured.plannedTopology(pipelineId, pipeline, freshFullLoad, operators, writerPlan), sinkConnectors,
                Optional.of(models),Optional.ofNullable(operators).map(PreparedOperators::coordinates),inspection.connectorHashes(),
                pass == null ? List.of() : captured.connectorNodes(pipeline, models));
    }

    List<PipelineConnectorExecutions.Node> connectorNodes(PipelineResource pipeline, SourceModelSnapshot models) {
        var nodes = new ArrayList<PipelineConnectorExecutions.Node>();
        boolean bounded = pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.SNAPSHOT_ONLY;
        for (var reference : pipeline.sources()) {
            var source = StoredArtifacts.requireSource(artifacts(), reference.id());
            var selection = SourceCaptureResolution.forPipeline(pipeline, reference, source, models.modelForBinding(reference.binding(), source));
            if (selection.isEmpty()) continue;
            nodes.add(captureConnectorNode(pipeline, reference, source, selection.orElseThrow(), bounded));
        }
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            var source = StoredArtifacts.requireSource(artifacts(), ViewTargetResolver.resolve(view, viewStoreId()).sourceId());
            nodes.add(new PipelineConnectorExecutions.Node(view.id(), PipelineNode.Purpose.VIEW, source.connector(), source.config(), null));
        }
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
            for (var element : serve.sync()) {
                var source = StoredArtifacts.requireSource(artifacts(), element.source());
                nodes.add(new PipelineConnectorExecutions.Node(syncNodeId(element), PipelineNode.Purpose.SYNC,
                        source.connector(), source.config(), null));
            }
        }
        return List.copyOf(nodes);
    }

    private static PipelineConnectorExecutions.Node captureConnectorNode(PipelineResource pipeline,
            io.tapstate.core.model.SourceRef reference, SourceResource source, SourceCaptureResolution selection, boolean bounded) {
        boolean shared = !bounded && reference instanceof io.tapstate.core.model.SourceRef.Spec spec && spec.srs();
        return new PipelineConnectorExecutions.Node(reference.binding(), PipelineNode.Purpose.CAPTURE,
                source.connector(), PipelineSourceConfig.settings(reference, source),
                shared ? selection.forNativeScope(pipeline).chainId().value() : null, reference.nodeConfig(),
                shared ? selection.config().directCoordinate() : null,
                shared ? PipelineSourceConfig.chain(io.tapstate.core.model.SourceRef.bare(source.id()), source) : null,
                source.id(), Set.copyOf(selection.tables()));
    }

    StoreBackedDagSource withRuntimeBindings(PipelineConnectorExecutions executions, String defaultSourceId) {
        if (sinkWriterBinder instanceof PdkSinkWriterBinder binder) {
            binder.connectorExecutions = executions;
            binder.defaultSourceId = Objects.requireNonNull(defaultSourceId);
        }
        return this;
    }

    StoreBackedDagSource withCapacitySizing(DagCapacityInspection.Sizing sizing) {
        capacitySizing = sizing;
        return this;
    }

    private record PreparedOperators(OperatorCoordinatePlan coordinates,Map<String,NestTable> tables,
            Map<String,CompiledJoin> joins,PipelineConvergencePass pass,String defaultDatabase) {
        private PreparedOperators { tables = Map.copyOf(tables); joins = Map.copyOf(joins); }
        OriginalOperators bind(ExecutionFence fence) {
            var original = pass.claim(); pass.requirePipeline(pass.scope().pipelineId());
            if (fence == null || original.executionGeneration() < 1 || !original.equals(pass.claim())
                    || !new ExecutionFence(pass.scope(),original).equals(fence))
                throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);
            return new OriginalOperators(coordinates.bind(fence),original);
        }
    }
    private record OriginalOperators(io.tapstate.runtime.engine.OperatorRunManifest manifest,io.tapstate.spi.store.WorkloadClaimFence claim) {}
    private PreparedOperators prepareOperators(PipelineResource pipeline,String defaultDatabase,PipelineConvergencePass pass) {
        var vertices = sourceVertices(pipeline);
        var sourceTables = sourceTablesByName(vertices);
        var tables = nestTablesByAlias(pipeline,sourceTables); var joins = compiledJoins(pipeline,sourceTables);
        var dimensions = new LinkedHashMap<String,Set<String>>();
        joins.forEach((step,compiled) -> dimensions.put(step,compiled.plan().from().sources().stream()
                .filter(source -> !source.name().equals(compiled.plan().factSource().name()))
                .map(io.tapstate.core.sql.JoinTree.Source::name).collect(java.util.stream.Collectors.toUnmodifiableSet())));
        var coordinates = OperatorCoordinatePlan.compile(pass.scope(),pipeline,defaultDatabase,tables::get,dimensions,nestSettings);
        return new PreparedOperators(coordinates.withSnapshotChildren(snapshotChildren(pipeline, vertices, coordinates)),
                tables,joins,pass,defaultDatabase);
    }

    private static Map<String, Integer> sourceUses(PipelineResource pipeline, Function<FromRef, List<String>> producers) {
        var uses = new HashMap<String, Integer>();
        java.util.function.Consumer<FromRef> count = ref -> producers.apply(ref).forEach(key -> uses.merge(key, 1, Integer::sum));
        for (var step : pipeline.transforms()) refsOf(step.from()).forEach(count);
        if (pipeline.view() instanceof ViewBlock.Inline view) count.accept(view.from());
        if (pipeline.serve() instanceof ServeBlock.Inline serve) refsOf(serve.from()).forEach(count);
        return uses;
    }

    private List<OperatorCoordinatePlan.SnapshotChild> snapshotChildren(PipelineResource pipeline,
            Map<String, SourceVertex> vertices, OperatorCoordinatePlan coordinates) {
        if (coordinates.nests().isEmpty() || readModeOf(pipeline) != ReadMode.SNAPSHOT_AND_CDC) return List.of();
        var byTable = sourceKeyByTable(vertices);
        var bySource = sourceKeysById(vertices);
        var steps = stepIds(pipeline);
        Function<FromRef, List<String>> producers = ref -> upstreams(ref, byTable, bySource, vertices, steps);
        // A physical scan can disappear only if no other consumer needs its rows.
        var uses = sourceUses(pipeline, producers);
        var children = new ArrayList<OperatorCoordinatePlan.SnapshotChild>();
        for (var step : pipeline.transforms()) {
            var nest = coordinates.nests().get(step.id());
            if (nest == null || !nest.topology().foldingAllowed() || nest.topology().isPassthrough()) continue;
            var aliases = (FromClause.Aliases) step.from();
            var owner = nest.topology().assembler();
            var root = directNestSource(aliases, owner.inbound().getFirst().alias(), producers, vertices);
            if (root == null) continue;
            var branches = nest.topology().snapshotBranches();
            var selected = new ArrayList<OperatorCoordinatePlan.SnapshotChild>();
            for (var branch : branches) {
                var edge = branch.edge();
                var keys = producers.apply(aliases.aliases().get(edge.alias()));
                if (keys.size() != 1 || uses.get(keys.getFirst()) != 1) break;
                var child = vertices.get(keys.getFirst());
                if (child == null || !root.sourceId().equals(child.sourceId()) || child.equals(root)) break;
                int limit = (int) Math.min(Integer.MAX_VALUE - 1L, Math.max(NestSettings.DEFAULT_ELEMENT_LIMIT,
                        nest.settings().elementsAllowedIn(owner.mapName())));
                selected.add(new OperatorCoordinatePlan.SnapshotChild(step.id(), owner.name(), root.sourceId(),
                        root.table(), child.stream(), child.table(), edge.ordinal(), edge.keyFields(), limit));
            }
            // A partially replaced tree would have two independent owners of snapshot order.
            if (selected.size() == branches.size()) children.addAll(selected);
        }
        return List.copyOf(children);
    }

    /**
     * The connector each of the pipeline's sinks opens: each serve.sync element's target source's, and that of the
     * managed store a view materializes into, keyed by the sink's node. A view whose store is not configured has
     * none here; building its sink refuses it with the code that names the missing store.
     */
    @Override
    public Map<String, String> sinkConnectors(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        Map<String, String> connectors = new TreeMap<>();
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            artifacts().get(ViewTargetResolver.resolve(view, viewStoreId()).sourceId())
                    .filter(SourceResource.class::isInstance)
                    .map(SourceResource.class::cast)
                    .ifPresent(store -> connectors.put(PipelineDagBuilder.viewVertex(view), store.connector()));
        }
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
            for (int index = 0; index < serve.sync().size(); index++) {
                SyncElement element = serve.sync().get(index);
                connectors.put(PipelineDagBuilder.serveVertex(element, index),
                        StoredArtifacts.requireSource(artifacts(), element.source()).connector());
            }
        }
        return connectors;
    }

    @Override
    public void validateStart(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        requireVerifiedMatchPlan(pipeline, null, List.of());
        requireDiscovered(pipeline);
    }

    /** Refuse an explicit key before capture or model recording can start under an inferred key. */
    record MatchTarget(String node, String table) {}

    record VerifiedKey(List<String> fields, String origin, boolean unique) {}

    record VerifiedMatchPlan(Map<String, TargetTable> streams, Map<MatchTarget, VerifiedKey> keys,
            Set<String> sourceColumns, boolean coordinated, Map<MatchTarget, TargetTable> retainedPhysicalModels) {
        VerifiedMatchPlan(Map<String, TargetTable> streams, Map<MatchTarget, VerifiedKey> keys,
                Set<String> sourceColumns, boolean coordinated) {
            this(streams, keys, sourceColumns, coordinated, Map.of());
        }

        static final VerifiedMatchPlan EMPTY = new VerifiedMatchPlan(Map.of(), Map.of(), Set.of(), false);

        boolean hasUniqueKeys() {
            return keys.values().stream().anyMatch(VerifiedKey::unique);
        }

        VerifiedMatchPlan uncoordinated() {
            return coordinated ? new VerifiedMatchPlan(streams, keys, Set.of(), false, retainedPhysicalModels) : this;
        }

        Map<String, TargetTable> bind(String node, Map<String, TargetTable> tables) {
            if (keys.isEmpty() && retainedPhysicalModels.isEmpty()) return tables;
            var bound = new LinkedHashMap<String, TargetTable>();
            tables.forEach((stream, table) -> {
                var coordinate = new MatchTarget(node, table.name());
                var key = keys.get(coordinate);
                var physical = retainedPhysicalModels.getOrDefault(coordinate, table);
                if (key == null && table.matchFields() == null) {
                    bound.put(stream, withPhysicalModel(table, physical));
                    return;
                }
                if (key == null || !key.fields().equals(table.writeKey())) {
                    throw MatchFieldsRules.unavailableOutput(node, table.name(), "write-key-changed-after-validation");
                }
                if (physical != table && !hasPhysicalFields(physical, key.fields())) {
                    throw MatchFieldsRules.unavailableOutput(node, table.name(), "write-key-changed-after-validation");
                }
                bound.put(stream, new TargetTable(table.name(), physical.fields(), physical.indexes(),
                        table.unwindIdentity(), key.fields(), key.origin(), key.unique(), table.createMatchIndex()));
            });
            return java.util.Collections.unmodifiableMap(bound);
        }
    }

    private VerifiedMatchPlan requireVerifiedMatchPlan(PipelineResource pipeline, PipelineConvergencePass pass,
            List<SinkPreparationStore.Input> retainedTargets) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null || serve.sync().isEmpty()) {
            return VerifiedMatchPlan.EMPTY;
        }
        var selection = serve.sync().stream().filter(SyncElement::hasMatchFields).findFirst();
        if (selection.isEmpty()) {
            // Check before capture records its snapshot seam. The roster transaction rechecks
            // every physical table, including sampled models, before opening any writer.
            var writer = serve.sync().stream().filter(sync -> onFullLoad(sync.onFullLoad()) != OnFullLoad.CLEAR)
                    .findFirst().orElseGet(() -> serve.sync().getFirst());
            requireNoPendingFullReplacement(pipeline, serve, pass, writer);
            return VerifiedMatchPlan.EMPTY;
        }

        var verified = validateMatchFields(pipeline, artifacts(), DraftModelInputs.forStart(artifacts(), modelInputs),
                retainedTargets);
        if (!retainedTargets.isEmpty() && startsWithNest(pipeline) && supportsSelectedKeys(pipeline, serve)) {
            verified = retainedNestModel(pipeline, verified, retainedTargets);
        }
        var element = selection.orElseThrow();
        if (!verified.hasUniqueKeys()) {
            requireNoPendingFullReplacement(pipeline, serve, pass, element);
            return verified.uncoordinated();
        }
        if (!supportsSelectedKeys(pipeline, serve)) {
            if (allowsUncoordinatedUniqueSelection(pipeline, serve)) {
                requireNoPendingFullReplacement(pipeline, serve, pass, element);
                return verified.uncoordinated();
            }
            throw unverifiedMatchPlan(pipeline, element);
        }
        if (pass == null || (pass.scope().stateGeneration() > 1 && !replacesPreviousTargets(pipeline, serve))) {
            throw unverifiedMatchPlan(pipeline, element);
        }
        return verified;
    }

    private void requireNoPendingFullReplacement(PipelineResource pipeline, ServeBlock.Inline serve,
            PipelineConvergencePass pass, SyncElement element) {
        // A signed Join proves every destination independently before publication. The
        // original manifest gate remains in force unless the entire proof is present.
        if (replicaSnapshot && signedJoin(pipeline)) return;
        if (pass != null && pass.scope().stateGeneration() > 1 && !replacesPreviousTargets(pipeline, serve)
                && pass.sinkPreparations(pass.claim()).requiresFullReplacement()) {
            throw unverifiedMatchPlan(pipeline, element);
        }
    }

    private static TapstateException unverifiedMatchPlan(PipelineResource pipeline, SyncElement element) {
        return new TapstateException(ActuationError.SYNC_MATCH_PLAN_UNVERIFIED,
                Map.of(PIPELINE_PARAMETER, pipeline.id(), "node", syncNodeId(element)), null);
    }

    private boolean allowsUncoordinatedUniqueSelection(PipelineResource pipeline, ServeBlock.Inline serve) {
        if (pipeline.sources().size() > 1
                && new HashSet<>(pipeline.sourceIds()).size() != pipeline.sources().size()) {
            return false;
        }
        boolean hasNonMongoTarget = serve.sync().stream().anyMatch(element ->
                !SELECTED_MONGO_CONNECTORS.contains(StoredArtifacts.requireSource(artifacts(), element.source()).connector()));
        boolean hasNonReplayableTransform = pipeline.transforms() != null && pipeline.transforms().stream().anyMatch(step ->
                !(step instanceof Step.Inline inline) || !(inline.body() instanceof TransformBody.MapProjection
                        || inline.body() instanceof TransformBody.Filter
                        || inline.body() instanceof TransformBody.Nest));
        return hasNonMongoTarget || hasNonReplayableTransform;
    }

    // A replacement generation has no proof of the old matching scheme. Only a snapshot
    // with an explicit clear on every writer can discard it. READY receipts still prevent
    // clearing again on resume, and the captured-start guard checks unresolved moves first.
    private static boolean replacesPreviousTargets(PipelineResource pipeline, ServeBlock.Inline serve) {
        if (pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.CDC_ONLY) return false;
        return serve.sync().stream().allMatch(element -> onFullLoad(element.onFullLoad()) == OnFullLoad.CLEAR);
    }

    static final Set<String> SELECTED_MONGO_CONNECTORS = Set.of(
            "mongodb", "mongodb-atlas", "aliyun-db-mongodb", "tencent-db-mongodb");

    static boolean replayableRowOutput(TransformBody body) {
        return switch (body) {
            case TransformBody.Filter filter -> RowExpressions.rowInputs(filter.expr()).supportsFilterReplay();
            case TransformBody.MapProjection map -> map.softDelete() == null && map.fields().values().stream()
                    .noneMatch(rule -> rule instanceof FieldRule.Computed computed
                            && RowExpressions.rowInputs(computed.celExpr()).requiresOriginalContext());
            default -> false;
        };
    }

    private boolean supportsSelectedKeys(PipelineResource pipeline, ServeBlock.Inline serve) {
        if (pipeline.view() != null || pipeline.sources().stream()
                .anyMatch(ref -> !(ref instanceof io.tapstate.core.model.SourceRef.Spec))) return false;
        // validateMatchFields has already checked final physical destinations for collisions.
        // Each participating writer must also have its own preparation and recovery identity.
        var nodes = new HashSet<String>();
        for (var element : serve.sync()) {
            if (!nodes.add(syncNodeId(element))) return false;
            if (ddl(element.ddl()) != DdlPolicy.FAIL || writeMode(element.writeMode()) != WriteMode.UPSERT) return false;
            String connector = StoredArtifacts.requireSource(artifacts(), element.source()).connector();
            if (!SELECTED_MONGO_CONNECTORS.contains(connector)) return false;
        }
        if (pipeline.transforms() != null && !pipeline.transforms().isEmpty()
                && pipeline.transforms().getFirst() instanceof Step.Inline step
                && step.body() instanceof TransformBody.Nest nest) {
            String previous = step.id();
            for (int i = 1; i < pipeline.transforms().size(); i++) {
                var next = pipeline.transforms().get(i);
                if (!(next instanceof Step.Inline inline) || !(inline.from() instanceof FromClause.Flow input)
                        || !input.refs().equals(List.of(FromRef.literal(previous)))
                        || !replayableRowOutput(inline.body())) {
                    return false;
                }
                previous = next.id();
            }
            // A shared assembly can publish a single before image when every destination
            // consumes the same visible document. CDC-only starts have no initial output proof.
            return !"append".equalsIgnoreCase(nest.root().mode())
                    && nest.root().embed() != null && !nest.root().embed().isEmpty()
                    && (pipeline.settings() == null || pipeline.settings().readMode() != ReadMode.CDC_ONLY)
                    && serve.from() instanceof FromClause.Flow flow && flow.refs().equals(List.of(FromRef.literal(previous)));
        }
        // Independent raw copies have one capture owner per source. Repeated aliases of one
        // physical source and projected multi-source routes still need a shared ownership proof.
        if (pipeline.sources().size() != 1) {
            return (pipeline.transforms() == null || pipeline.transforms().isEmpty())
                    && new HashSet<>(pipeline.sourceIds()).size() == pipeline.sources().size();
        }
        return pipeline.transforms() == null || pipeline.transforms().stream().allMatch(step ->
                step instanceof Step.Inline inline && (inline.body() instanceof TransformBody.MapProjection
                        || inline.body() instanceof TransformBody.Filter));
    }

    /**
     * Refuses a pipeline that writes a view or a sync while a source reaching what it writes has never been
     * discovered: a write target is built from the discovered fields and key, so nothing can bind it yet.
     */
    private void requireDiscovered(PipelineResource pipeline) {
        boolean writesView = pipeline.view() instanceof ViewBlock.Inline;
        boolean writesSync = pipeline.serve() instanceof ServeBlock.Inline serve
                && serve.sync() != null && !serve.sync().isEmpty();
        if (!writesView && !writesSync) {
            return;
        }
        Map<String, SourceVertex> sourceVertices = sourceVertices(pipeline);
        Map<String, String> sourceKeyByTable = sourceKeyByTable(sourceVertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(sourceVertices);
        Set<String> stepIds = stepIds(pipeline);
        Set<String> sourceIds = new LinkedHashSet<>();
        if (pipeline.serve() instanceof ServeBlock.Inline serve
                && serve.sync() != null && !serve.sync().isEmpty()) {
            sourceIds.addAll(sourceIdsReaching(
                    pipeline, serve.from(), sourceKeyByTable, sourceKeysById, sourceVertices, stepIds));
        }
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            sourceIds.addAll(sourceIdsReaching(
                    pipeline, FromClause.list(view.from()), sourceKeyByTable, sourceKeysById,
                    sourceVertices, stepIds));
        }
        targetModelResolver.requireAllDiscovered(sourceIds.stream()
                .map(binding -> pipeline.sourceReference(binding).id()).distinct().toList());
        checkDiscoveredRenames(pipeline, sourceVertices);
    }

    /** Check all affected destinations before recording schemas or binding the first writer. */
    private void checkDiscoveredRenames(PipelineResource pipeline, Map<String, SourceVertex> vertices) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) return;
        if (serve.sync().stream().noneMatch(TargetModelResolver::renamesTables)) return;
        // Even an affix alone can collide when two bindings publish the same physical name.
        var keys = sourceKeyByTable(vertices);
        var sources = sourceKeysById(vertices);
        var steps = stepIds(pipeline);
        var streams = streamsReaching(pipeline, serve.from(), keys, sources, vertices, steps);
        var names = outputModelsWithoutColumns(pipeline, vertices, streams);
        var landed = landing(pipeline.id(), streams, names,
                passedOnStreams(pipeline, keys, sources, vertices, steps));
        var owners = sourceIdByTable(pipeline, vertices);
        TargetModelResolver.checkDestinations(pipeline, serve.sync(), landed, names, owners,
                (sink, stream) -> TargetModelResolver.renameForStream(stream, names.get(stream), sink.rename(), owners));
    }

    StoreBackedDagSource(StorePort storePort, SinkWriterBinder sinkWriterBinder) {
        this(storePort, sinkWriterBinder, NestSettings.defaults());
    }

    StoreBackedDagSource(StorePort storePort, SinkWriterBinder sinkWriterBinder, NestSettings nestSettings) {
        // No prober: the store is taken at its word. Every construction that means to check one passes it.
        this(storePort, sinkWriterBinder, nestSettings, StoreReachability.assumingReachable());
    }

    StoreBackedDagSource(
            StorePort storePort, SinkWriterBinder sinkWriterBinder, NestSettings nestSettings,
            StoreReachability storeReachability) {
        // Every construction that builds a topology for a cluster names where its sources run; the ones that
        // reach here build for a single member, or inspect a topology rather than submit it.
        this(storePort, sinkWriterBinder, nestSettings, storeReachability, SourcePlacement.anyMember());
    }

    StoreBackedDagSource(
            StorePort storePort, SinkWriterBinder sinkWriterBinder, NestSettings nestSettings,
            StoreReachability storeReachability, SourcePlacement sourcePlacement) {
        this(storePort, sinkWriterBinder, nestSettings, storeReachability, sourcePlacement,
                Objects.requireNonNull(storePort, "storePort").artifacts(), false, () -> List.of(LOCAL_MEMBER),
                ParallelismBudget.DEFAULTS);
    }

    private StoreBackedDagSource(
            StorePort storePort, SinkWriterBinder sinkWriterBinder, NestSettings nestSettings,
            StoreReachability storeReachability, SourcePlacement sourcePlacement, ArtifactStore artifactStore,
            boolean requireMarkedStore, Supplier<List<String>> members, ParallelismBudget parallelismBudget) {
        this(storePort, sinkWriterBinder, nestSettings, storeReachability, sourcePlacement, artifactStore,
                requireMarkedStore, members, parallelismBudget, unscopedModelRecords(storePort));
    }

    /** Constructing a source for a later scoped pass must not open an unscoped model store. */
    private static io.tapstate.spi.store.DerivedSchemaStore unscopedModelRecords(StorePort store) {
        Objects.requireNonNull(store,"store");
        return new io.tapstate.spi.store.DerivedSchemaStore() {
            @Override public Optional<io.tapstate.spi.store.DerivedSchema> latest(String pipeline,String step) { return store.derivedSchemas().latest(pipeline,step); }
            @Override public Map<String,io.tapstate.spi.store.DerivedSchema> latestMany(String pipeline,Set<String> steps) { return store.derivedSchemas().latestMany(pipeline,steps); }
            @Override public void record(String pipeline,String step,Map<String,String> columns,String statement,String from,String by) {
                store.derivedSchemas().record(pipeline,step,columns,statement,from,by);
            }
            @Override public void recordBatch(String pipeline, List<io.tapstate.spi.store.DerivedSchemaStore.Recording> recordings) {
                store.derivedSchemas().recordBatch(pipeline, recordings);
            }
            @Override public void pin(String pipeline,String step,long version) { store.derivedSchemas().pin(pipeline,step,version); }
            @Override public Optional<io.tapstate.spi.store.DerivedSchema> pinned(String pipeline,String step) { return store.derivedSchemas().pinned(pipeline,step); }
            @Override public void delete(String pipeline) { store.derivedSchemas().delete(pipeline); }
        };
    }

    private StoreBackedDagSource(
            StorePort storePort, SinkWriterBinder sinkWriterBinder, NestSettings nestSettings,
            StoreReachability storeReachability, SourcePlacement sourcePlacement, ArtifactStore artifactStore,
            boolean requireMarkedStore, Supplier<List<String>> members, ParallelismBudget parallelismBudget,
            io.tapstate.spi.store.DerivedSchemaStore modelRecords) {
        this(storePort,sinkWriterBinder,nestSettings,storeReachability,sourcePlacement,artifactStore,
                requireMarkedStore,members,parallelismBudget,modelRecords,source -> SourceDiscovery.model(storePort,source));
    }

    private StoreBackedDagSource(StorePort storePort,SinkWriterBinder sinkWriterBinder,NestSettings nestSettings,
            StoreReachability storeReachability,SourcePlacement sourcePlacement,ArtifactStore artifactStore,
            boolean requireMarkedStore,Supplier<List<String>> members,ParallelismBudget parallelismBudget,
            io.tapstate.spi.store.DerivedSchemaStore modelRecords,Function<SourceResource,SourceModel> modelInputs) {
        this(storePort,sinkWriterBinder,nestSettings,storeReachability,sourcePlacement,artifactStore,
                requireMarkedStore,members,parallelismBudget,modelRecords,modelInputs,(fence,epochs) -> SinkAckFactory.NONE);
    }
    private StoreBackedDagSource(StorePort storePort,SinkWriterBinder sinkWriterBinder,NestSettings nestSettings,
            StoreReachability storeReachability,SourcePlacement sourcePlacement,ArtifactStore artifactStore,
            boolean requireMarkedStore,Supplier<List<String>> members,ParallelismBudget parallelismBudget,
            io.tapstate.spi.store.DerivedSchemaStore modelRecords,Function<SourceResource,SourceModel> modelInputs,
            java.util.function.BiFunction<ExecutionFence,Map<String,Long>,SinkAckFactory> boundedLoads) {
        this(storePort,sinkWriterBinder,nestSettings,storeReachability,sourcePlacement,artifactStore,requireMarkedStore,
                members,parallelismBudget,modelRecords,modelInputs,boundedLoads,CapturedStartGuard.NONE);
    }
    private StoreBackedDagSource(StorePort storePort,SinkWriterBinder sinkWriterBinder,NestSettings nestSettings,
            StoreReachability storeReachability,SourcePlacement sourcePlacement,ArtifactStore artifactStore,
            boolean requireMarkedStore,Supplier<List<String>> members,ParallelismBudget parallelismBudget,
            io.tapstate.spi.store.DerivedSchemaStore modelRecords,Function<SourceResource,SourceModel> modelInputs,
            java.util.function.BiFunction<ExecutionFence,Map<String,Long>,SinkAckFactory> boundedLoads,CapturedStartGuard capturedStartGuard) {
        this(storePort,sinkWriterBinder,nestSettings,storeReachability,sourcePlacement,artifactStore,requireMarkedStore,members,
                parallelismBudget,modelRecords,(binding, source) -> modelInputs.apply(source),
                boundedLoads,capturedStartGuard,(fence,ack) -> ack);
    }
    private StoreBackedDagSource(StorePort storePort,SinkWriterBinder sinkWriterBinder,NestSettings nestSettings,
            StoreReachability storeReachability,SourcePlacement sourcePlacement,ArtifactStore artifactStore,
            boolean requireMarkedStore,Supplier<List<String>> members,ParallelismBudget parallelismBudget,
            io.tapstate.spi.store.DerivedSchemaStore modelRecords,
            java.util.function.BiFunction<String, SourceResource, SourceModel> modelInputs,
            java.util.function.BiFunction<ExecutionFence,Map<String,Long>,SinkAckFactory> boundedLoads,CapturedStartGuard capturedStartGuard,
            java.util.function.BiFunction<ExecutionFence,SinkAckFactory,SinkAckFactory> initialReceipts) {
        this.initialReceipts=Objects.requireNonNull(initialReceipts);
        this.capturedStartGuard=Objects.requireNonNull(capturedStartGuard);
        this.boundedLoads=Objects.requireNonNull(boundedLoads);
        this.modelInputs = Objects.requireNonNull(modelInputs,"modelInputs");
        this.storePort = Objects.requireNonNull(storePort, "storePort");
        this.artifactStore = Objects.requireNonNull(artifactStore, "artifactStore");
        this.sinkWriterBinder = Objects.requireNonNull(sinkWriterBinder, "sinkWriterBinder");
        this.targetModelResolver = new TargetModelResolver(this.storePort, this.artifactStore, source -> this.modelInputs.apply(null, source));
        this.nestSettings = Objects.requireNonNull(nestSettings, "nestSettings");
        this.storeReachability = Objects.requireNonNull(storeReachability, "storeReachability");
        this.modelRecords = Objects.requireNonNull(modelRecords, "modelRecords");
        this.joinSchemaDrift = new JoinSchemaDrift(this.modelRecords);
        this.sourceSchemaCopy = new SourceSchemaCopy(this.modelRecords);
        this.stepSchemaRecord = new StepSchemaRecord(this.modelRecords);
        this.sourcePlacement = Objects.requireNonNull(sourcePlacement, "sourcePlacement");
        this.requireMarkedStore = requireMarkedStore;
        this.members = Objects.requireNonNull(members, "members");
        this.parallelismBudget = Objects.requireNonNull(parallelismBudget, "parallelismBudget");
    }
    StoreBackedDagSource observedInitialLoads(java.util.function.BiFunction<ExecutionFence,SinkAckFactory,SinkAckFactory> receipts) {
        return new StoreBackedDagSource(storePort,sinkWriterBinder,nestSettings,storeReachability,sourcePlacement,artifactStore,
                requireMarkedStore,members,parallelismBudget,modelRecords,modelInputs,boundedLoads,capturedStartGuard,Objects.requireNonNull(receipts));
    }

    /** A read-only source compiled over candidate resources for one isolated preview. */
    StoreBackedDagSource(StorePort storePort, NestSettings nestSettings, ArtifactStore candidateArtifacts) {
        this(storePort, assembledSinkWriterBinder(), nestSettings, StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), candidateArtifacts, false, () -> List.of(LOCAL_MEMBER),
                ParallelismBudget.DEFAULTS);
    }

    static StoreBackedDagSource scopedRoot(StorePort store, NestSettings nests, StoreReachability reachability,
            SourcePlacement placement, boolean marked, Supplier<List<String>> members, ParallelismBudget budget,
            io.tapstate.spi.store.RequiredNoteStore notes, io.tapstate.adapters.pdk.ConnectorProvisioner connectors, ArtifactStore artifacts) {
        return scopedRoot(store,nests,reachability,placement,marked,members,budget,notes,connectors,artifacts,ignored -> false);
    }
    static StoreBackedDagSource scopedRoot(StorePort store,NestSettings nests,StoreReachability reachability,
            SourcePlacement placement,boolean marked,Supplier<List<String>> members,ParallelismBudget budget,
            io.tapstate.spi.store.RequiredNoteStore notes,io.tapstate.adapters.pdk.ConnectorProvisioner connectors,ArtifactStore artifacts,
            java.util.function.Predicate<io.tapstate.spi.store.PipelineIntentScope> recoveryPinned) {
        return scopedRoot(store,nests,reachability,placement,marked,members,budget,notes,connectors,artifacts,recoveryPinned,
                (fence,epochs) -> SinkAckFactory.NONE);
    }
    static StoreBackedDagSource scopedRoot(StorePort store,NestSettings nests,StoreReachability reachability,
            SourcePlacement placement,boolean marked,Supplier<List<String>> members,ParallelismBudget budget,
            io.tapstate.spi.store.RequiredNoteStore notes,io.tapstate.adapters.pdk.ConnectorProvisioner connectors,ArtifactStore artifacts,
            java.util.function.Predicate<io.tapstate.spi.store.PipelineIntentScope> recoveryPinned,
            java.util.function.BiFunction<ExecutionFence,Map<String,Long>,SinkAckFactory> boundedLoads) {
        return scopedRoot(store,nests,reachability,placement,marked,members,budget,notes,connectors,artifacts,recoveryPinned,boundedLoads,CapturedStartGuard.NONE);
    }
    static StoreBackedDagSource scopedRoot(StorePort store,NestSettings nests,StoreReachability reachability,
            SourcePlacement placement,boolean marked,Supplier<List<String>> members,ParallelismBudget budget,
            io.tapstate.spi.store.RequiredNoteStore notes,io.tapstate.adapters.pdk.ConnectorProvisioner connectors,ArtifactStore artifacts,
            java.util.function.Predicate<io.tapstate.spi.store.PipelineIntentScope> recoveryPinned,
            java.util.function.BiFunction<ExecutionFence,Map<String,Long>,SinkAckFactory> boundedLoads,CapturedStartGuard capturedStartGuard) {
        return new StoreBackedDagSource(store,new PdkSinkWriterBinder(notes,connectors,recoveryPinned,artifacts),nests,reachability,
                placement,artifacts,marked,members,budget,unscopedModelRecords(store),source -> SourceDiscovery.model(store,source),boundedLoads,capturedStartGuard);
    }

    /** Resolves the candidate's selected source tables without opening a connector or changing a store. */
    List<PreviewSourceTable> previewSourceTables(PipelineResource pipeline) {
        List<PreviewSourceTable> selected = new ArrayList<>();
        Map<String, SourceVertex> vertices = sourceVertices(pipeline);
        for (Map.Entry<String, SourceVertex> entry : vertices.entrySet()) {
            SourceVertex vertex = entry.getValue();
            SourceResource source = StoredArtifacts.requireSource(artifacts(), vertex.artifactId());
            SourceModel discovered = modelInputs.apply(vertex.sourceId(), source);
            SourceTable table = discovered == null ? null : discovered.tables().stream()
                    .filter(candidate -> candidate.name().equals(vertex.table())).findFirst().orElse(null);
            if (table == null) {
                throw new TapstateException(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED,
                        Map.of("source", source.id()), null);
            }
            List<FieldSchema> fields = table.fields().stream()
                    .map(field -> new FieldSchema(field.name(), field.dataType())).toList();
            var capture = vertex.resolution().config();
            selected.add(new PreviewSourceTable(entry.getKey(), vertex.sourceId(), source.id(), source.connector(),
                    capture.settings(), new TableSchema(table.name(), fields), table, capture.nodeConfig()));
        }
        return List.copyOf(selected);
    }

    /** Source vertex keys that can reach the selected terminal, including every Nest/Join input. */
    Set<String> previewInputSourceKeys(PipelineResource pipeline) {
        Map<String, SourceVertex> vertices = sourceVertices(pipeline);
        Map<String, String> sourceKeyByTable = sourceKeyByTable(vertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(vertices);
        Set<String> steps = stepIds(pipeline);
        FromClause terminal = pipeline.view() instanceof ViewBlock.Inline view
                ? FromClause.list(view.from())
                : pipeline.serve() instanceof ServeBlock.Inline serve ? serve.from() : null;
        if (terminal == null) {
            throw previewRefused("the selected output has no executable view or sync terminal");
        }
        LinkedHashSet<String> inputs = new LinkedHashSet<>();
        for (FromRef ref : refsOf(terminal)) {
            collectPreviewSourceKeys(pipeline, ref, sourceKeyByTable, sourceKeysById,
                    vertices, steps, inputs, new HashSet<>());
        }
        return Set.copyOf(inputs);
    }

    /** Join plans compiled from the candidate pipeline and its current discovered source schemas. */
    Map<String, CompiledJoin> previewCompiledJoins(PipelineResource pipeline) {
        return compiledJoins(pipeline, sourceTablesByName(sourceVertices(pipeline)));
    }

    /** Ephemeral operator maps created by the preview topology, for teardown after the job ends. */
    Set<String> previewStateMapNames(PipelineResource pipeline) {
        Set<String> namespaces = new LinkedHashSet<>(PipelineDagBuilder.joinStateNamespaces(pipeline));
        Map<String, NestTable> tables = nestTablesByAlias(
                pipeline, sourceTablesByName(sourceVertices(pipeline)));
        namespaces.addAll(PipelineDagBuilder.nestStateNamespaces(pipeline, tables::get));
        return Set.copyOf(namespaces);
    }

    /** Read models from a single captured edit. No binding or operator prepared here can submit a job. */
    StoreBackedDagSource forDraftModels(DraftModelInputs inputs) {
        return forModelInputs(inputs, inputs);
    }

    private StoreBackedDagSource forModelInputs(ArtifactStore definitions, DraftModelInputs inputs) {
        return new StoreBackedDagSource(storePort, sinkWriterBinder, nestSettings, storeReachability, sourcePlacement,
                definitions, requireMarkedStore, members, parallelismBudget, modelRecords, inputs::model, boundedLoads,
                CapturedStartGuard.NONE, initialReceipts);
    }

    List<PlannedOutput> draftModelOutputs(String node, ModelBranch branch, DraftModelInputs inputs, String requestedTable) {
        return planStreamModels(node, branch, inputs, requestedTable, true).plans().stream()
                .map(plan -> plan.forEditor(inputs)).toList();
    }

    private record StreamModelPlan(Output output, String fingerprint, String diagnostic,
            Supplier<DraftModelInputs.Materialized> derive, String physicalId, List<String> sourceTables, ModelRule rule,
            SourceVertex firstKeylessSource, String producer, String logicalStream, StageCheckpoint checkpoint) {
        PlannedOutput forEditor(DraftModelInputs inputs) {
            var plan = new PlannedOutput(output, fingerprint, diagnostic, derive == null ? null : () -> {
                var actual = derive.get();
                var table = actual.table();
                var target = new TargetTable(output.table(), table.fields(), table.indexes(), table.unwindIdentity());
                return DraftModelInputs.render(target, actual.output().evidence(), physicalId, sourceTables);
            }, List.of(), rule, checkpoint);
            if (producer != null && checkpoint != null) inputs.checkpoints.register(producer, logicalStream, fingerprint, plan.modelId());
            return plan;
        }
    }

    private record StreamModelPlans(List<StreamModelPlan> plans, Map<String, TargetTable> names,
            Map<String, String> owners) {
        String finalTable(String stream, SyncElement sync) {
            return TargetModelResolver.renameForStream(stream, names.get(stream), sync.rename(), owners).name();
        }
    }

    private record StepSignatures(Map<String, String> logical,
            Map<String, Function<Set<String>, List<List<String>>>> flowInputs, Set<String> scripts,
            Function<Set<String>, List<List<String>>> terminals, Map<String, String> fingerprints) {}

    private record StreamPlanContext(PipelineResource pipeline, ModelBranch branch, DraftModelInputs inputs,
            boolean editor, PartialOutputStreams graph, NodeModelDerivation.EditGraph edit, StepSignatures steps) {}

    private record StreamDependencies(List<String> sourceTables, java.util.TreeMap<String, String> physical,
            java.util.TreeMap<String, Object> statements, boolean missing, SourceVertex origin,
            SourceVertex firstKeyless) {}

    private record StreamStageCache(Map<String, NodeModelDerivation.StreamOutput> restored,
            Map<String, DraftModelInputs.Materialized> assemblyBase,
            DraftAssemblyRows<NodeModelDerivation.StreamOutput> assemblyRows) {}

    private static boolean exposedTable(DraftModelInputs inputs, io.tapstate.core.model.SourceRef ref, String table) {
        if (!(inputs.get(ref.id()).orElse(null) instanceof SourceResource source))
            throw new TapstateException(io.tapstate.core.dsl.DslError.MISSING_REFERENCE,
                    Map.of("path", "sources", "ref", ref.id()), null);
        if (!SourceTableSelection.selectsTableName(source, table)) return false;
        if (inputs.model(ref.binding(), source) == null)
            throw new TapstateException(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED,
                    Map.of("source", source.id()), null);
        return inputs.table(ref.binding(), ref.id(), table) != null;
    }

    private static Set<String> discoveredQualifications(ModelBranch branch, DraftModelInputs inputs) {
        if (branch.qualificationSources().isEmpty()) return branch.qualifiedTables();
        var qualified = new LinkedHashSet<>(branch.qualifiedTables());
        branch.qualificationSources().forEach((table, candidates) -> {
            // Static selections are enough on their own. Only uncertain pattern
            // matches need discovery, from the same snapshot as model derivation.
            if (qualified.contains(table)) return;
            Set<String> bindings = new HashSet<>();
            for (var candidate : candidates) {
                var ref = candidate.source();
                if (candidate.confirmed() || exposedTable(inputs, ref, table)) {
                    bindings.add(ref.binding());
                    if (bindings.size() > 1) {
                        qualified.add(table);
                        break;
                    }
                }
            }
        });
        return qualified;
    }

    private StreamModelPlans planStreamModels(String node, ModelBranch branch, DraftModelInputs inputs,
            String requestedTable, boolean editor) {
        var pipeline = PipelineInlining.inline(branch.pipeline(), inputs);
        var terminal = new FromClause.Flow(branch.outputs());
        var unresolved = new ArrayList<PipelineOutputNames.Unresolved>();
        var graph = new PartialOutputStreams(pipeline, unresolved, terminal, discoveredQualifications(branch, inputs));
        var streams = new LinkedHashSet<String>();
        for (var ref : branch.outputs()) graph.collect(ref, streams, new HashSet<>());
        // A missing discovered table is not an invalid declaration. Other unresolved
        // outputs retain their existing match_fields diagnostic, including bad Join aliases.
        if (!editor && graph.firstFailure != null
                && graph.firstFailure.code() == ActuationError.SOURCE_TABLE_NOT_DISCOVERED)
            throw graph.firstFailure;
        // Match validation strips serve from its upstream slice. Preserve the stored
        // binding address there, while editor models still describe the physical input.
        var names = outputModelsWithoutColumns(pipeline, graph.vertices, streams, !editor);
        var landedBy = new LinkedHashMap<String, List<String>>();
        streams = new LinkedHashSet<>(landing(pipeline.id(), streams, names, graph.forwardedStreams, landedBy));
        var selectedStreams = Set.copyOf(streams);
        var selectedOwners = sourceIdByTable(pipeline, graph.vertices, graph.assemblies);
        graph.declaredDotted.addAll(branch.reservations().resolve(
                id -> inputs.get(id).filter(SourceResource.class::isInstance).map(SourceResource.class::cast).orElse(null),
                (ref, name) -> exposedTable(inputs, ref, name),
                key -> selectedStreams.stream().anyMatch(stream -> {
                    var table = names.get(stream);
                    if (table == null || branch.rename() == null || branch.rename().map() == null
                            || branch.rename().map().containsKey(table.name())) return false;
                    return key.equals(TargetModelResolver.mappingKey(stream, table.name(), branch.rename(), selectedOwners))
                            && !TableRename.apply(key, branch.rename()).equals(TableRename.apply(table.name(), branch.rename()));
                })));
        var owners = sourceIdByTable(pipeline, graph.vertices, graph.assemblies);
        var sources = capturedSources(graph.vertices, ignored -> null);
        var edit = NodeModelDerivation.prepareEdit(pipeline, sources, Set.copyOf(pipeline.sourceBindings()));
        var lineage = edit.streamPaths(branch.outputs());
        var stepSignatures = indexStepSignatures(pipeline, branch, graph.vertices, edit);
        var ctx = new StreamPlanContext(pipeline, branch, inputs, editor, graph, edit, stepSignatures);
        var result = new ArrayList<StreamModelPlan>();
        for (String arriving : streams) {
            var table = branch.legacyTable() != null && streams.size() == 1 ? branch.legacyTable()
                    : TargetModelResolver.renameForStream(arriving, names.get(arriving), branch.rename(), owners).name();
            if (requestedTable != null && !requestedTable.equals(table)) continue;
            var output = new Output(node, table, arriving);
            result.add(planArrivingStream(ctx, output, landedBy.get(arriving), lineage));
        }
        if (streams.isEmpty() || !unresolved.isEmpty()) {
            String diagnostic = unresolved.isEmpty() ? "unresolved-output" : unresolved.getFirst().code();
            result.add(new StreamModelPlan(new Output(node, null, null), CanonicalHash.ofText(diagnostic), diagnostic,
                    null, null, List.of(), ModelRule.ORDERED_KEYS, null, null, null, null));
        }
        return new StreamModelPlans(List.copyOf(result), names, owners);
    }

    private StreamModelPlan planArrivingStream(StreamPlanContext ctx, Output output, List<String> routes,
            Function<String, NodeModelDerivation.EditGraph.StreamPath> lineage) {
        if (routes == null || routes.size() == 1) {
            String stream = routes == null ? output.stream() : routes.getFirst();
            return planStreamRoute(ctx, output, stream, lineage.apply(stream));
        }
        return mergedLandingPlan(ctx.pipeline().id(), output,
                routes.stream().map(id -> planStreamRoute(ctx, output, id, lineage.apply(id))).toList());
    }

    private static StepSignatures indexStepSignatures(PipelineResource pipeline, ModelBranch branch,
            Map<String, SourceVertex> vertices, NodeModelDerivation.EditGraph edit) {
        // A second disconnected use of a connection can change a compiler-generated
        // binding. Only qualified streams need the binding to disambiguate inputs.
        Function<String, String> producerName = id -> {
            var source = vertices.get(id);
            return source == null ? id : draftSourceName(source);
        };
        var terminals = edit.projectedInputs(branch.outputs(), producerName);
        var logical = new HashMap<String, String>();
        var flowInputs = new HashMap<String, Function<Set<String>, List<List<String>>>>();
        var scripts = new HashSet<String>();
        for (Step step : pipeline.transforms()) {
            Step definition = step;
            if (step instanceof Step.Inline inline && inline.from() instanceof FromClause.Flow flow) {
                flowInputs.put(step.id(), edit.projectedInputs(flow.refs(), producerName));
                // Hash the body once, including large scripts; the per-stream wiring is added below.
                definition = Step.inline(step.id(), FromClause.list(FromRef.literal("input")), inline.body(),
                        inline.execution(), inline.experimental());
            }
            logical.put(step.id(), stepLogicalHash(pipeline.id(), step, definition));
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Js) scripts.add(step.id());
        }
        return new StepSignatures(logical, flowInputs, scripts, terminals, new HashMap<>());
    }

    private static String stepLogicalHash(String pipelineId, Step step, Step definition) {
        var isolated = new PipelineResource(pipelineId, null, List.of(io.tapstate.core.model.SourceRef.bare("input")),
                List.of(definition), null, null, null, null);
        String stepHash = CanonicalHash.of(isolated);
        if (!(step instanceof Step.Inline inline) || !(inline.body() instanceof TransformBody.Nest nest)
                || nest.root().embed() == null) {
            return stepHash;
        }
        var embeds = nest.root().embed();
        if (hasVisibleRollup(embeds)) return CanonicalHash.ofText("rollup-fields-v1/" + stepHash);
        if (embeds.stream().anyMatch(embed -> embed.as() == io.tapstate.core.model.EmbedAs.FLAT)) {
            return CanonicalHash.ofText("flat-fields-v1/" + stepHash);
        }
        return stepHash;
    }

    private StreamModelPlan planStreamRoute(StreamPlanContext ctx, Output output, String stream,
            NodeModelDerivation.EditGraph.StreamPath path) {
        var deps = collectStreamDependencies(ctx, stream, path);
        String physicalId = CanonicalHash.ofText(JsonWriter.write(deps.physical()));
        String fingerprint = CanonicalHash.ofText(JsonWriter.write(List.of(deps.physical(), deps.statements(),
                ctx.steps().terminals().apply(path.carriers()))));
        String diagnostic = deps.missing() ? "source-model-missing" : null;
        var rule = java.util.Collections.disjoint(path.dependencies(), ctx.steps().scripts())
                ? ModelRule.ORDERED_KEYS : ModelRule.JAVASCRIPT;
        String terminalStep = terminalProducerStep(ctx, path);
        var cache = new StreamStageCache(new HashMap<>(), new HashMap<>(),
                new DraftAssemblyRows<>(rows -> prepareEditorAssemblyRows(ctx, path, deps, rows)));
        var checkpoint = diagnostic != null ? null
                : planStreamCheckpoint(ctx, stream, path, deps, fingerprint, terminalStep, cache);
        Supplier<DraftModelInputs.Materialized> derive = diagnostic != null ? null
                : () -> ctx.inputs().materialize(fingerprint, stream,
                        () -> materializeStreamModel(ctx, stream, path, deps, physicalId, cache));
        return new StreamModelPlan(output, fingerprint, diagnostic, derive, physicalId, deps.sourceTables(),
                rule, deps.firstKeyless(), terminalStep, stream, checkpoint);
    }

    private static StreamDependencies collectStreamDependencies(StreamPlanContext ctx, String stream,
            NodeModelDerivation.EditGraph.StreamPath path) {
        var dependencies = path.dependencies();
        var writeKeySources = path.assembly() == null ? null : ctx.edit().writeKeySources(path.assembly());
        var sourceTables = new ArrayList<String>();
        var physical = new java.util.TreeMap<String, String>();
        var statements = new java.util.TreeMap<String, Object>();
        boolean missing = dependencies.isEmpty();
        SourceVertex origin = null;
        SourceVertex firstKeyless = null;
        for (String id : dependencies) {
            recordLogicalStatement(ctx.steps(), path, id, statements);
            var source = ctx.graph().vertices.get(id);
            if (source == null) continue;
            if (source.stream().equals(stream)) origin = source;
            sourceTables.add(SourceSchemaCopy.nodeId(source.artifactId(), source.table()));
            String identity = ctx.steps().fingerprints().computeIfAbsent(id,
                    key -> ctx.inputs().physicalFingerprint(source.sourceId(), source.artifactId(), source.table()));
            physical.put(draftSourceName(source), identity);
            var captured = ctx.inputs().table(source.sourceId(), source.artifactId(), source.table());
            missing |= captured == null;
            if (firstKeyless == null && isKeylessWriteKeySource(captured, writeKeySources, id)) firstKeyless = source;
        }
        sourceTables.sort(String::compareTo);
        return new StreamDependencies(List.copyOf(sourceTables), physical, statements, missing, origin, firstKeyless);
    }

    private static void recordLogicalStatement(StepSignatures steps, NodeModelDerivation.EditGraph.StreamPath path,
            String id, Map<String, Object> statements) {
        String hash = steps.logical().get(id);
        if (hash == null) return;
        var flow = steps.flowInputs().get(id);
        statements.put(id, flow == null ? hash : List.of(hash, flow.apply(path.inputsTo(id))));
    }

    private static boolean isKeylessWriteKeySource(SourceTable captured, Set<String> writeKeySources, String id) {
        return captured != null && captured.primaryKey().isEmpty()
                && (writeKeySources == null || writeKeySources.contains(id));
    }

    private static String terminalProducerStep(StreamPlanContext ctx, NodeModelDerivation.EditGraph.StreamPath path) {
        var branch = ctx.branch();
        if (!branch.producer() || branch.outputs().size() != 1) return null;
        if (!(branch.outputs().getFirst() instanceof FromRef.Literal ref)) return null;
        return path.carriers().contains(ref.ref()) && ctx.steps().logical().containsKey(ref.ref()) ? ref.ref() : null;
    }

    private void prepareEditorAssemblyRows(StreamPlanContext ctx, NodeModelDerivation.EditGraph.StreamPath path,
            StreamDependencies deps, DraftAssemblyRows<NodeModelDerivation.StreamOutput> rows) {
        if (ctx.editor() && path.assembly() != null) {
            prepareAssemblyRows(rows, ctx.edit(), path.assembly(), ctx.graph().vertices, ctx.inputs(),
                    deps.physical(), ctx.steps().logical(), deps.statements());
        }
    }

    private StageCheckpoint planStreamCheckpoint(StreamPlanContext ctx, String stream,
            NodeModelDerivation.EditGraph.StreamPath path, StreamDependencies deps, String fingerprint,
            String terminalStep, StreamStageCache cache) {
        if (!ctx.editor() || deps.statements().isEmpty()) return null;
        Supplier<String> stageJson = terminalStep == null ? null
                : () -> ctx.inputs().stageJson(fingerprint, stream, terminalStep.equals(path.assembly()));
        return ctx.inputs().checkpoints.checkpoint(ctx.edit(), ctx.branch().outputs(), path, stream,
                deps.physical(), deps.statements(),
                (step, saved) -> restoreSavedStage(path, step, saved, cache),
                stageJson, cache.assemblyRows()::checkpoints);
    }

    private static void restoreSavedStage(NodeModelDerivation.EditGraph.StreamPath path, String step,
            DraftStreamState.Restored saved, StreamStageCache cache) {
        if (saved.assemblyBase() != null && step.equals(path.assembly())) {
            var model = new NodeModelDerivation.StreamOutput(assembledColumns(saved.assemblyBase(), saved.evidence()),
                    saved.evidence());
            cache.assemblyBase().put(step, new DraftModelInputs.Materialized(saved.assemblyBase(), model));
        } else if (saved.columns() != null) {
            cache.restored().put(step, new NodeModelDerivation.StreamOutput(saved.columns(), saved.evidence()));
        }
    }

    private DraftModelInputs.Materialized materializeStreamModel(StreamPlanContext ctx, String stream,
            NodeModelDerivation.EditGraph.StreamPath path, StreamDependencies deps, String physicalId,
            StreamStageCache cache) {
        TargetTable base;
        NodeModelDerivation.StreamOutput originModel;
        String originFingerprint = physicalId;
        SourceVertex direct = deps.origin();
        if (direct != null) {
            var table = ctx.inputs().table(direct.sourceId(), direct.artifactId(), direct.table());
            base = TargetModelResolver.toTargetTable(table);
            var source = draftEvidenceSource(stream, direct, table);
            originModel = TargetModelResolver.capturedSourceOutput(source, table);
        } else {
            var assembly = new java.util.TreeMap<>(deps.statements());
            assembly.keySet().removeIf(id -> path.carriers().contains(id) && !id.equals(path.assembly()));
            originFingerprint = CanonicalHash.ofText(JsonWriter.write(List.of(physicalId, assembly)));
            var assembled = cache.assemblyBase().get(stream);
            if (assembled == null) {
                assembled = ctx.inputs().assembly(originFingerprint, stream, () -> draftAssembly(
                        ctx.pipeline(), stream, ctx.edit(), ctx.graph().vertices, ctx.inputs(), cache.assemblyRows()));
            }
            base = assembled.table();
            originModel = assembled.output();
        }
        var original = declaredOutputColumns(base, originModel.columns());
        var streamModels = ctx.edit().evidenceStreams(ctx.inputs()::analyzeScript, ctx.inputs().stages,
                originFingerprint, ctx.steps().logical(), cache.restored());
        var derived = streamModels.inputs(stream,
                new NodeModelDerivation.StreamOutput(original, originModel.evidence()),
                new FromClause.Flow(ctx.edit().activeReferences(ctx.branch().outputs(), path.carriers())));
        // Missing sibling tables in a shared flow are reported independently in unresolved.
        throwResolutionFailures(derived.resolutionFailures().stream()
                .filter(failure -> failure.kind() != NodeModelDerivation.ResolutionFailureKind.SOURCE_TABLE_NOT_DISCOVERED)
                .toList());
        var produced = derived.merged();
        if (produced == null) throw previewRefused("stream output schema unavailable");
        var target = targetAfterSteps(base, direct == null, original, produced.columns());
        return new DraftModelInputs.Materialized(target == null ? base : target, produced);
    }

    private static StreamModelPlan mergedLandingPlan(String pipeline, Output output, List<StreamModelPlan> routes) {
        String fingerprint = CanonicalHash.ofText(JsonWriter.write(routes.stream()
                .map(route -> List.of(route.logicalStream(), route.fingerprint())).toList()));
        String physical = CanonicalHash.ofText(JsonWriter.write(routes.stream().map(StreamModelPlan::physicalId).toList()));
        var sources = routes.stream().flatMap(route -> route.sourceTables().stream()).distinct().sorted().toList();
        var rule = routes.stream().anyMatch(route -> route.rule() == ModelRule.JAVASCRIPT)
                ? ModelRule.JAVASCRIPT : ModelRule.ORDERED_KEYS;
        var keyless = routes.stream().map(StreamModelPlan::firstKeylessSource).filter(Objects::nonNull).findFirst().orElse(null);
        var diagnostic = routes.stream().map(StreamModelPlan::diagnostic).filter(Objects::nonNull).findFirst().orElse(null);
        var checkpoint = DraftModelCheckpoints.combine(routes.stream().map(StreamModelPlan::checkpoint)
                .filter(Objects::nonNull).toList());
        return new StreamModelPlan(output, fingerprint, diagnostic, diagnostic != null ? null : () -> {
            var evidence = new LinkedHashMap<String, NodeModelDerivation.StreamOutput>();
            TargetTable table = null;
            for (var route : routes) {
                var model = route.derive().get();
                if (table == null) table = model.table();
                else {
                    requireSameLanding(pipeline, output.stream(), route.logicalStream(), routes.getFirst().logicalStream(),
                            table, model.table());
                    table = mergeLandingTargets(table, model.table());
                }
                evidence.put(route.logicalStream(), model.output());
            }
            var merged = new NodeModelDerivation.StreamEvidenceResult(evidence, List.of()).merged();
            return new DraftModelInputs.Materialized(table, merged);
        }, physical, sources, rule, keyless, null, output.stream(), checkpoint);
    }

    private static String draftSourceName(SourceVertex source) {
        String name = source.stream().equals(source.table()) ? source.artifactId() : source.sourceId();
        return name + "." + source.table();
    }

    /** Checks captured producer evidence before a definition is written; target constraints belong to start. */
    boolean writesJoinOutput(PipelineResource pipeline, io.tapstate.control.core.SchemaDerivation.PublishedInputs capture) {
        if (!signedJoin(pipeline)) return false;
        var serve = (ServeBlock.Inline) pipeline.serve();
        var step = pipeline.transforms().getFirst();
        if (!(serve.from() instanceof FromClause.Flow flow) || !flow.refs().equals(List.of(FromRef.literal(step.id())))
                || serve.sync().stream().anyMatch(sync -> onFullLoad(sync.onFullLoad()) == OnFullLoad.CLEAR)) return false;
        // Reuse the publication's discovery. Compilation requires the driving key. Dimensions
        // are read through SRS, whose admission still requires their actual saved row keys.
        var inputs = new DraftModelInputs(capturedDefinitions(capture),
                id -> capture.models().getOrDefault(id, Optional.empty()));
        var compiled = forDraftModels(inputs).previewCompiledJoins(pipeline).get(step.id());
        return compiled != null && !compiled.factKeyColumns().isEmpty();
    }

    void validateMatchFields(PipelineResource pipeline, io.tapstate.control.core.SchemaDerivation.PublishedInputs capture) {
        var definitions = capturedDefinitions(capture);
        validateMatchFields(pipeline, definitions, new DraftModelInputs(definitions,
                id -> capture.models().getOrDefault(id, Optional.empty())), List.of());
    }

    static boolean startsWithNest(PipelineResource pipeline) {
        return pipeline.transforms() != null && !pipeline.transforms().isEmpty()
                && pipeline.transforms().getFirst() instanceof Step.Inline step && step.body() instanceof TransformBody.Nest;
    }

    private VerifiedMatchPlan validateMatchFields(PipelineResource pipeline, ArtifactStore definitions,
            DraftModelInputs inputs, List<SinkPreparationStore.Input> retainedTargets) {
        return validateMatchFields(pipeline, definitions, inputs, retainedTargets, false);
    }

    private VerifiedMatchPlan validateMatchFields(PipelineResource pipeline, ArtifactStore definitions,
            DraftModelInputs inputs, List<SinkPreparationStore.Input> retainedTargets, boolean inspectInferredNest) {
        var verified = new LinkedHashMap<String, TargetTable>();
        var source = forDraftModels(inputs);
        var inlined = PipelineInlining.inline(pipeline, inputs);
        var serve = (ServeBlock.Inline) inlined.serve();
        var selected = serve.sync().stream().filter(SyncElement::hasMatchFields).toList();
        if (selected.isEmpty()) {
            if (!inspectInferredNest) return VerifiedMatchPlan.EMPTY;
            if (!startsWithNest(inlined) || serve.sync().isEmpty()) throw ThreeLayerStorePort.refused();
            selected = serve.sync();
        }
        var keys = new LinkedHashMap<MatchTarget, VerifiedKey>();
        var sourceColumns = new LinkedHashSet<String>();
        boolean nested = startsWithNest(inlined);
        var resources = new HashMap<String, String>();
        inlined.sources().forEach(ref -> resources.put(ref.binding(), ref.id()));
        String firstNode = syncNodeId(selected.getFirst());
        // Independent sink processors cannot order two deliveries of the same key move. Include
        // implicit writers and views, and compare final namespaces on the captured connections.
        var shared = new HashMap<String, Set<String>>();
        if (serve.sync().size() > 1 || inlined.view() != null) {
            var captured = forModelInputs(definitions, inputs);
            var names = captured.outputNameResult(inlined);
            if (!names.unresolved().isEmpty()) {
                // A catalog can describe partial results. Startup must report a refused
                // destination with its original code and context before checking keys.
                if (serve.sync().stream().anyMatch(TargetModelResolver::renamesTables)) {
                    captured.checkDiscoveredRenames(inlined, captured.sourceVertices(inlined, false));
                }
                // The catalog compares landing keys even when neither writer renames tables.
                for (var problem : names.unresolved()) {
                    if (ActuationError.STREAM_LANDS_TWO_WAYS.code().equals(problem.code())) {
                        throw new TapstateException(ActuationError.STREAM_LANDS_TWO_WAYS, problem.params(), null);
                    }
                }
                throw MatchFieldsRules.unavailableOutput(firstNode, null, names.unresolved().getFirst().code());
            }
            for (var output : captured.possibleMatchCollisions(names.outputs())) {
                shared.computeIfAbsent(output.element(), ignored -> new HashSet<>()).add(output.table());
            }
        }
        var upstream = new PipelineResource(pipeline.id(), null, pipeline.sources(),
                inlined.transforms() == null ? List.of() : inlined.transforms(), inlined.view(), null, null, null);
        if (!(serve.from() instanceof FromClause.Flow flow)) {
            throw MatchFieldsRules.unavailableOutput(firstNode, null, "unresolved target input");
        }
        // All writers consume the same upstream graph. Resolve names and key choices per writer.
        var streams = source.planStreamModels(firstNode, new ModelBranch(upstream, flow.refs(), null), inputs, null, false);
        // The old roster checks field order, but a default also applies to newly renamed tables.
        // Compare both sets of physical names while the selected streams are already being planned.
        var retainedSelections = new HashMap<String, Map<String, SinkPreparationStore.Input>>();
        for (var target : retainedTargets) {
            if (!target.matchFields().isEmpty()) {
                retainedSelections.computeIfAbsent(target.key().nodeId(), ignored -> new LinkedHashMap<>())
                        .put(target.key().target(), target);
            }
        }
        var inferredNestPeers = new HashSet<MatchTarget>();
        var missingInferredPrior = new ArrayList<MatchTarget>();
        var retainedInferredPrior = new ArrayList<MatchTarget>();
        boolean anyUniqueExplicit = false;
        // One Nest emission carries the old image for all writers, including peers using the
        // inferred root identity. Bind them to the same conditional move and recovery protocol
        // when at least one explicit target is proven unique.
        for (var sync : nested ? serve.sync() : selected) {
            String node = syncNodeId(sync);
            var unmatched = new LinkedHashSet<String>();
            if (sync.matchFieldsByTable() != null) unmatched.addAll(sync.matchFieldsByTable().keySet());
            var tableStreamCounts = new HashMap<String, Integer>();
            for (var plan : streams.plans()) {
                String stream = plan.output().stream();
                if (stream != null) {
                    tableStreamCounts.merge(streams.finalTable(stream, sync), 1, Integer::sum);
                }
            }
            var retainedForNode = retainedSelections.getOrDefault(node, Map.of());
            var matchedRetained = new HashSet<String>();
            var sharedTableModels = new HashMap<String, TargetTable>();
            for (var plan : streams.plans()) {
                String stream = plan.output().stream();
                if (stream == null) throw MatchFieldsRules.unavailableOutput(node, null, plan.diagnostic());
                String table = streams.finalTable(stream, sync);
                unmatched.remove(table);
                var fields = sync.matchFieldsForTable(table);
                if (fields.isEmpty() && !nested) {
                    var keyless = plan.firstKeylessSource();
                    if (keyless != null) throw io.tapstate.core.dsl.WriteKeyRules.noKey(keyless.table(), keyless.artifactId());
                    continue;
                }
                boolean inferredNestPeer = fields.isEmpty();
                // Row identity on one stream cannot prove uniqueness over another writer or stream.
                // When uniqueness across the physical table is unproven, treat the target as non-unique.
                boolean tableShared = shared.getOrDefault(node, Set.of()).contains(table);
                boolean multiStreamTable = tableStreamCounts.getOrDefault(table, 0) > 1;
                var prior = retainedForNode.get(table);
                var matchTarget = new MatchTarget(node, table);
                if (!retainedTargets.isEmpty() && prior == null) {
                    if (inferredNestPeer && !inspectInferredNest) {
                        missingInferredPrior.add(matchTarget);
                    } else {
                        throw unverifiedSelection(pipeline.id(), node, table);
                    }
                }
                if (prior != null) {
                    matchedRetained.add(table);
                    if (inferredNestPeer) {
                        retainedInferredPrior.add(matchTarget);
                    }
                }
                if (plan.diagnostic() != null) throw MatchFieldsRules.unavailableOutput(node, table, plan.diagnostic());
                var producer = plan.derive().get();
                var ordered = fields.orElseGet(producer.table()::writeKey);
                var evidence = producer.output().evidence();
                boolean provenUnique = MatchFieldsRules.validateOutput(node, table, ordered, evidence);
                boolean keyUnique = provenUnique && !tableShared && !multiStreamTable;
                // A Join combines several aliases, even from different physical sources.
                // Its direct key projections are bound to the full statement and alias map.
                var join = inlineStepsById(inlined).get(stream);
                String hash = join != null && join.body() instanceof TransformBody.Join sql
                        ? CanonicalHash.ofText(JsonWriter.write(List.of("join-match-v1", node, table, ordered,
                                sql.sql(), ((FromClause.Aliases) join.from()).aliases().entrySet().stream()
                                        .sorted(Map.Entry.comparingByKey())
                                        .map(entry -> List.of(entry.getKey(), referenceOf(entry.getValue()))).toList(),
                                new TreeMap<>(resources), keyUnique)))
                        : matchOriginHash(node, table, ordered, evidence, streams.owners().get(stream), resources, keyUnique);
                // A later explicit selection of the same columns still needs a verified cutoff.
                if (inferredNestPeer) {
                    hash = CanonicalHash.ofText("nest-inferred-v1/" + hash);
                    inferredNestPeers.add(matchTarget);
                } else if (keyUnique) {
                    anyUniqueExplicit = true;
                }
                if (prior != null && (!ordered.equals(prior.matchFields()) || !hash.equals(prior.matchOriginHash()))) {
                    throw unverifiedSelection(pipeline.id(), node, table);
                }
                keys.put(matchTarget, new VerifiedKey(ordered, hash, keyUnique));
                if (multiStreamTable) {
                    var producerTable = producer.table();
                    var candidateModel = new TargetTable(table, producerTable.fields(), producerTable.indexes(),
                            producerTable.unwindIdentity(), ordered, hash, keyUnique, sync.createsMatchIndex());
                    sharedTableModels.merge(table, candidateModel,
                            (prev, next) -> TargetModelResolver.reconcileSharedTable(node, prev, next, false));
                }
                if (nested && keyUnique) sourceColumns.addAll(SourceMoveColumns.nestRootColumns(producer.table(), ordered, evidence));
                verified.putIfAbsent(stream, producer.table());
            }
            if (!unmatched.isEmpty()) throw new TapstateException(ActuationError.SYNC_MATCH_TABLE_UNKNOWN,
                    Map.of("node", node, "table", unmatched.iterator().next()), null);
            for (String retainedTable : retainedForNode.keySet()) {
                if (!matchedRetained.contains(retainedTable)) {
                    throw unverifiedSelection(pipeline.id(), node, retainedTable);
                }
            }
        }
        if (nested && !inspectInferredNest && !anyUniqueExplicit) {
            if (!retainedInferredPrior.isEmpty()) {
                var first = retainedInferredPrior.getFirst();
                throw unverifiedSelection(pipeline.id(), first.node(), first.table());
            }
            keys.keySet().removeAll(inferredNestPeers);
            sourceColumns.clear();
        } else if (!missingInferredPrior.isEmpty()) {
            var first = missingInferredPrior.getFirst();
            throw unverifiedSelection(pipeline.id(), first.node(), first.table());
        }
        boolean coordinated = keys.values().stream().anyMatch(VerifiedKey::unique);
        return new VerifiedMatchPlan(Map.copyOf(verified), Map.copyOf(keys), Set.copyOf(sourceColumns), coordinated);
    }

    private static String matchOriginHash(String node, String table, List<String> ordered,
            NodeModelEvidence evidence, String binding, Map<String, String> resources, boolean unique) {
        if (!unique) {
            return CanonicalHash.ofText(JsonWriter.write(List.of("match-non-unique-v1", node, table, ordered)));
        }
        // Field evidence names the physical artifact. The graph owns its (possibly aliased) binding.
        var resource = resources.get(binding);
        var origins = new ArrayList<List<String>>();
        for (String field : ordered) {
            var origin = evidence.fields().get(field).origin();
            if (origin == null || !origin.source().equals(resource)) {
                throw MatchFieldsRules.unavailableOutput(node, table, "unverified-match-origin");
            }
            origins.add(List.of(resource, binding, origin.table(), origin.field()));
        }
        return CanonicalHash.ofText(JsonWriter.write(List.of("match-origin-v1", origins)));
    }

    static TapstateException unverifiedSelection(String pipeline, String node, String table) {
        return new TapstateException(IoError.SYNC_MATCH_CHANGE_UNVERIFIED,
                Map.of("pipeline", pipeline, "node", node, "table", table), null);
    }

    private static boolean hasVisibleRollup(List<io.tapstate.core.model.Embed> embeds) {
        return embeds.stream().anyMatch(embed -> !embed.rollupFields().isEmpty()
                || embed.as() == io.tapstate.core.model.EmbedAs.FLAT && embed.embed() != null && hasVisibleRollup(embed.embed()));
    }

    private static NodeModelDerivation.SourceNode draftEvidenceSource(String key, SourceVertex source,
            io.tapstate.spi.store.SourceTable table) {
        return new NodeModelDerivation.SourceNode(key, source.sourceId(), source.artifactId(), source.table(),
                source.stream(), NodeColumns.known(SourceSchemaCopy.columnsOf(table)));
    }

    private void prepareAssemblyRows(DraftAssemblyRows<NodeModelDerivation.StreamOutput> rows, NodeModelDerivation.EditGraph edit,
            String assembly, Map<String, SourceVertex> vertices, DraftModelInputs inputs, Map<String, String> physical,
            Map<String, String> logical, Map<String, Object> statements) {
        var restored = new HashMap<String, NodeModelDerivation.StreamOutput>();
        edit.assemblyRowInputs(assembly).forEach((step, key) -> {
            var source = vertices.get(key);
            String name = draftSourceName(source);
            var singleton = Map.of(name, physical.get(name));
            String fingerprint = CanonicalHash.ofText(JsonWriter.write(singleton));
            var output = List.<FromRef>of(FromRef.literal(step));
            var boundary = inputs.checkpoints.checkpoint(edit, output, edit.streamPaths(output).apply(source.stream()),
                    source.stream(), singleton, statements, (id, saved) -> {
                        if (saved.columns() != null) restored.put(id, new NodeModelDerivation.StreamOutput(saved.columns(), saved.evidence()));
                    }, null);
            rows.add(step, boundary, () -> {
                var table = inputs.table(source.sourceId(), source.artifactId(), source.table());
                var base = TargetModelResolver.capturedSourceOutput(draftEvidenceSource(key, source, table), table);
                var origin = declaredOutputColumns(TargetModelResolver.toTargetTable(table), base.columns());
                var models = edit.evidenceStreams(inputs::analyzeScript, inputs.stages, fingerprint, logical, restored);
                var result = models.inputs(source.stream(), new NodeModelDerivation.StreamOutput(origin, base.evidence()), new FromClause.Flow(output));
                throwResolutionFailures(result.resolutionFailures());
                var model = result.merged();
                return model == null || !model.columns().known() ? null :
                        new NodeModelDerivation.StreamOutput(model.columns().withoutStorageDeclarations(), model.evidence());
            });
        });
    }

    /** An assembly consumes all of its own inputs. Subsequent row-wise steps run in the selected stream walk. */
    private DraftModelInputs.Materialized draftAssembly(PipelineResource pipeline, String stream, NodeModelDerivation.EditGraph edit,
            Map<String, SourceVertex> vertices, DraftModelInputs inputs, DraftAssemblyRows<NodeModelDerivation.StreamOutput> rows) {
        var ancestors = edit.assemblyInputs(stream);
        var selected = new LinkedHashMap<>(vertices);
        selected.keySet().retainAll(ancestors);
        var steps = pipeline.transforms().stream().filter(step -> ancestors.contains(step.id())).toList();
        var slice = new PipelineResource(pipeline.id(), null, pipeline.sources(), steps, null, null, null, null);
        var bases = new LinkedHashMap<String, TargetTable>();
        var sources = new ArrayList<NodeModelDerivation.SourceNode>();
        var constraints = new LinkedHashMap<String, List<NodeModelEvidence.SourceIdentity>>();
        selected.forEach((key, source) -> {
            var table = inputs.table(source.sourceId(), source.artifactId(), source.table());
            bases.put(source.stream(), TargetModelResolver.toTargetTable(table));
            sources.add(draftEvidenceSource(key, source, table));
            constraints.put(key, TargetModelResolver.sourceConstraints(table));
        });
        var joins = compiledJoins(slice, sourceTablesByName(selected));
        var plans = new LinkedHashMap<String, io.tapstate.core.sql.JoinPlan>();
        joins.forEach((node, join) -> plans.put(node, join.plan()));
        var boundaries = rows.evaluate();
        var result = boundaries.isEmpty()
                ? NodeModelDerivation.deriveWithEvidence(slice, sources, Set.copyOf(slice.sourceBindings()), plans, false, constraints, inputs::analyzeScript)
                : NodeModelDerivation.deriveAssemblyWithEvidence(slice, sources, plans, constraints, inputs::analyzeScript,
                        edit.neededFor(stream, boundaries.keySet()), boundaries);
        throwResolutionFailures(result.derivation().resolutionFailures());
        var base = assembledTargets(slice, bases, selected, joins, result.derivation()).get(stream);
        var evidence = joins.containsKey(stream) ? joins.get(stream).evidence() : result.outputs().get(stream);
        if (base == null || base.fields().isEmpty() || evidence == null) throw previewRefused("assembly output schema unavailable");
        return new DraftModelInputs.Materialized(base, new NodeModelDerivation.StreamOutput(assembledColumns(base, evidence), evidence));
    }

    /** Builds the official topology with finite sources and run-scoped, no-external-write sinks. */
    DAG previewDag(PipelineResource pipeline, String sampleMap,
            String materializerMap, DagTraceBinding trace, String previewExecutionId) {
        return previewDag(pipeline, sampleMap, materializerMap, trace, previewExecutionId, null);
    }

    DAG previewDag(PipelineResource pipeline, String sampleMap, String materializerMap, DagTraceBinding trace,
            String previewExecutionId, DraftPreviewModels editModels) {
        Map<String, SourceVertex> vertices = sourceVertices(pipeline);
        Map<String, String> sourceKeyByTable = sourceKeyByTable(vertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(vertices);
        Set<String> stepIds = stepIds(pipeline);
        Map<String, SourceVertex> sourceTables = sourceTablesByName(vertices);
        Map<String, CompiledJoin> compiled = compiledJoins(pipeline, sourceTables);
        boolean hasAggregate = pipeline.transforms() != null
                && pipeline.transforms().stream().anyMatch(step -> AggregateSteps.of(step) != null);
        if (hasAggregate) {
            refusePreviewFiltersOverAggregates(pipeline);
        }
        Map<String, AggregateStepSpec> aggregates = hasAggregate
                ? compiledAggregates(pipeline, sourceTargets(vertices), vertices, compiled)
                : Map.of();
        AggregateBinding aggregateBinding = !hasAggregate ? null : new AggregateBinding(step -> {
            AggregateStepSpec spec = aggregates.get(step.id());
            if (spec == null) {
                throw previewRefused(AGGREGATE_STEP_PREFIX + step.id()
                        + "' cannot be previewed because the columns reaching it are not known");
            }
            return spec;
        }, AggregateStores.ephemeral(), ReplayFloorFactory.NONE,
                io.tapstate.runtime.engine.aggregate.AggregateProcessor.Sweep.DEFAULT);
        Map<String, List<String>> outputKeys = editModels == null ? previewTargetKeys(pipeline, vertices,
                sourceKeyByTable, sourceKeysById, stepIds, compiled) : editModels.keys();
        boolean viewOutput = pipeline.view() instanceof ViewBlock.Inline;
        Map<String, List<String>> viewKeys = viewOutput ? outputKeys : Map.of();
        Map<String, List<String>> sinkKeys = outputKeys;
        DagBindings bindings = new DagBindings(
                key -> FiniteEnvelopeSourceProcessor.metaSupplier(key, sampleMap, key),
                step -> transformBinding(step, inlineStepsById(pipeline), vertices,
                        sourceKeyByTable, sourceKeysById, stepIds, previewExecutionId),
                element -> new PreviewMaterializerSinkWriterFactory(
                        materializerMap, sinkKeys, previewWriteMode(element.writeMode()), aggregates.keySet()),
                ref -> upstreams(ref, sourceKeyByTable, sourceKeysById, vertices, stepIds),
                sourceKeysById::get,
                view -> new PreviewMaterializerSinkWriterFactory(
                        materializerMap, viewKeys, io.tapstate.spi.sink.WriteMode.UPSERT, aggregates.keySet()),
                previewNestBinding(pipeline, sourceTables),
                compiled.isEmpty() ? null : joinBinding(compiled),
                aggregateBinding);
        return PipelineDagBuilder.build(pipeline, bindings, null, null, trace);
    }

    private static void refusePreviewFiltersOverAggregates(PipelineResource pipeline) {
        Map<String, Step.Inline> steps = inlineStepsById(pipeline);
        for (Step step : pipeline.transforms()) {
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Filter) {
                String upstreamAggregate = aggregateUpstreamOf(inline.from(), steps, new LinkedHashSet<>());
                if (upstreamAggregate != null) {
                    throw previewRefused("filter step '" + step.id() + "' cannot read aggregate step '"
                            + upstreamAggregate + "'; filtering aggregate output is not supported");
                }
            }
        }
    }

    private static String aggregateUpstreamOf(
            FromClause from, Map<String, Step.Inline> steps, Set<String> visited) {
        for (FromRef ref : refsOf(from)) {
            for (Step.Inline upstream : referencedSteps(ref, steps)) {
                if (!visited.add(upstream.id())) {
                    continue;
                }
                if (upstream.body() instanceof TransformBody.Aggregate) {
                    return upstream.id();
                }
                String above = aggregateUpstreamOf(upstream.from(), steps, visited);
                if (above != null) {
                    return above;
                }
            }
        }
        return null;
    }

    private NestBinding previewNestBinding(
            PipelineResource pipeline, Map<String, SourceVertex> sourceTables) {
        Map<String, NestTable> tables = nestTablesByAlias(pipeline, sourceTables);
        return new NestBinding(tables::get, NestBinding.onMap(),
                (NestDeadLetter) (from, released) -> { },
                PipelineDagBuilder.nestSettings(pipeline, tables::get, nestSettings), true);
    }

    private Map<String, List<String>> previewTargetKeys(
            PipelineResource pipeline,
            Map<String, SourceVertex> vertices,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Set<String> stepIds,
            Map<String, CompiledJoin> compiledJoins) {
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            Set<String> streams = streamsReaching(pipeline, view.from(), sourceKeyByTable,
                    sourceKeysById, vertices, stepIds);
            Map<String, List<String>> keys = new LinkedHashMap<>();
            streams.forEach(stream -> keys.put(stream, List.of(view.primaryKey())));
            return Map.copyOf(keys);
        }
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve)
                || serve.sync() == null || serve.sync().isEmpty()) {
            throw previewRefused("the selected output has no materialized rows");
        }
        SyncElement selected = serve.sync().getFirst();
        Map<String, TargetTable> verified = Map.of();
        if (selected.hasMatchFields()) {
            var inputs = artifacts() instanceof DraftModelInputs captured
                    ? captured : DraftModelInputs.forStart(artifacts(), modelInputs);
            verified = validateMatchFields(pipeline, artifacts(), inputs, List.of()).streams();
        }
        Map<String, TargetTable> sourceTargets = sourceTargets(vertices);
        Map<String, TargetTable> assembled = assembledTargets(pipeline, sourceTargets, vertices, compiledJoins);
        TerminalTargets terminal = terminalTargets(pipeline.id(), pipeline, serve.from(), sourceTargets,
                assembled, vertices, this::discoveredColumns, verified);
        Map<String, TargetTable> renamed = TargetModelResolver.syncTargets(pipeline,
                terminal.targets(), terminal.landing(), selected, sourceIdByTable(pipeline, vertices));
        Map<String, List<String>> keys = new LinkedHashMap<>();
        for (String stream : terminal.landing()) {
            TargetTable target = renamed.get(stream);
            if (target == null) {
                throw previewRefused("the selected output model for stream '" + stream + "' is unresolved");
            }
            keys.put(stream, target.writeKey());
        }
        return Map.copyOf(keys);
    }

    private static io.tapstate.spi.sink.WriteMode previewWriteMode(io.tapstate.core.model.WriteMode mode) {
        return mode == io.tapstate.core.model.WriteMode.APPEND
                ? io.tapstate.spi.sink.WriteMode.APPEND : io.tapstate.spi.sink.WriteMode.UPSERT;
    }

    private static TapstateException previewRefused(String reason) {
        return new TapstateException(ActuationError.PREVIEW_REFUSED, Map.of("reason", reason), null);
    }

    private static void collectPreviewSourceKeys(
            PipelineResource pipeline,
            FromRef ref,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> vertices,
            Set<String> steps,
            Set<String> into,
            Set<String> visiting) {
        for (String key : upstreams(ref, sourceKeyByTable, sourceKeysById, vertices, steps)) {
            if (vertices.containsKey(key)) {
                into.add(key);
                continue;
            }
            Step step = stepOf(pipeline, key);
            if (step != null && visiting.add(key)) {
                for (FromRef upstream : refsOf(step.from())) {
                    collectPreviewSourceKeys(pipeline, upstream, sourceKeyByTable,
                            sourceKeysById, vertices, steps, into, visiting);
                }
                visiting.remove(key);
            }
        }
    }

    @Override
    public DAG dagFor(String pipelineId) {
        return dagFor(pipelineId, null);
    }

    /**
     * The topology, with every external effect in it held to {@code fence}'s run. A single-node run passes
     * none: there is one member and one run of anything, so there is nothing for a second one to be held
     * against.
     */
    @Override
    public DAG dagFor(String pipelineId, ExecutionFence fence) {
        return plannedDagFor(pipelineId, fence).dag();
    }

    /**
     * The topology, held to {@code fence}'s run, together with how wide it was planned to run: each node's width,
     * worked out for the members taking part as the run is built, and the batch each node takes its input in.
     */
    @Override
    public PlannedDag plannedDagFor(String pipelineId, ExecutionFence fence) {
        return plannedTopology(pipelineId).apply(fence);
    }

    /**
     * Works out {@code pipelineId}'s run as far as it can be without the run's capture - each step's recorded
     * shape, the table every stream lands in, and how wide each node runs among the members taking part - and
     * answers the builder of its topology, held to a fence's run. A start asks this before it opens its capture,
     * so a start refused here, for a width it cannot honour or for anything else found on the way, has opened no
     * connector and left the pipeline on no mining chain: a consumer left there would hold back every pipeline
     * reading the same table from it. The topology itself waits for the capture, because its source vertices read
     * the ring generation the capture opens and how far into each ring the pipeline is done.
     */
    Function<ExecutionFence, PlannedDag> plannedTopology(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        return plannedTopology(pipelineId, pipeline, freshFullLoad(pipeline));
    }

    /**
     * As above, for a start that has already worked out whether its pipeline loads from nothing. That answer
     * belongs to the start before its capture registers a ring cursor and a snapshot seam, both of which a later
     * read would take for progress.
     */
    Function<ExecutionFence, PlannedDag> plannedTopology(String pipelineId, boolean freshFullLoad) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        return plannedTopology(pipelineId, pipeline, freshFullLoad);
    }

    private Function<ExecutionFence, PlannedDag> plannedTopology(
            String pipelineId,PipelineResource pipeline,boolean freshFullLoad) {
        return plannedTopology(pipelineId, pipeline, freshFullLoad, null, VerifiedMatchPlan.EMPTY);
    }
    private Function<ExecutionFence,PlannedDag> plannedTopology(
            String pipelineId, PipelineResource pipeline, boolean freshFullLoad, PreparedOperators operators,
            VerifiedMatchPlan verified) {
        if (operators == null) checkJoinDestinations(pipeline);
        VerifiedMatchPlan verifiedPlan = operators == null
                ? requireVerifiedMatchPlan(pipeline, null, List.of()) : verified;
        // Expanded before anything reads the blocks, so every later step - target resolution included -
        // sees one shape rather than having to know a reference from a body.
        Map<String, SourceVertex> sourceVertices = sourceVertices(pipeline);
        checkDiscoveredRenames(pipeline, sourceVertices);
        if (operators == null) refuseProgressNoSinkCanAnswerFor(pipelineId, pipeline, sourceVertices);
        StartModels staged = null;
        if (operators != null && modelRecords.supportsStartupBatch()) {
            var needed = new LinkedHashSet<>(operators.joins().keySet());
            for (var vertex : sourceVertices.values()) needed.add(SourceSchemaCopy.nodeId(vertex.sourceId(), vertex.table()));
            staged = new StartModels(needed.isEmpty() ? Map.of() : modelRecords.latestMany(pipelineId, needed));
        }
        // The pipeline takes its own copy of what discovery found for each table it reads, before anything
        // downstream is worked out from it. Reading the discovery directly instead would let a
        // re-discovery change the shape of this run's input while the run is already using it.
        var copy = staged == null ? sourceSchemaCopy : new SourceSchemaCopy(staged);
        var scripts = scriptAnalysis(pipeline);
        List<String> derivedSteps = new ArrayList<>(copySourceSchemas(pipelineId, sourceVertices, copy, scripts));
        Map<String, String> sourceKeyByTable = sourceKeyByTable(sourceVertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(sourceVertices);
        Set<String> stepIds = stepIds(pipeline);
        // Resolve every selected table once. The terminal-specific stream sets below then narrow this map to
        // what can actually reach each sink, so an unrelated source neither gains a discovery obligation nor
        // a target binding.
        Map<String, TargetTable> bySourceTable = sourceTargets(sourceVertices);
        // Compiled once, here, and handed to both the targets below and the join binding. Compiling it
        // twice would mean two answers to the same question with nothing comparing them.
        Map<String, CompiledJoin> compiledJoins =
                operators == null ? compiledJoins(pipeline,sourceTablesByName(sourceVertices)) : operators.joins();
        var drift = staged == null ? joinSchemaDrift : new JoinSchemaDrift(staged);
        var stepRecorder = staged == null ? stepSchemaRecord : new StepSchemaRecord(staged);
        var assemblyRecords = staged == null ? modelRecords : staged;
        Function<SourceVertex, NodeColumns> sourceColumns = vertex -> copiedColumns(pipelineId, vertex, assemblyRecords);
        // Held to the columns it was last recorded producing, before anything is built out of them. A
        // join's output columns follow from the SELECT and from what the sources say their columns are,
        // so the same pipeline can start one day producing a differently shaped row than the day before
        // - and every write of that row succeeds, which is why the difference has to be caught here or
        // not at all.
        compiledJoins.forEach((stepId, compiled) -> drift.checkAndRecord(
                pipelineId, stepId, compiled.body(), compiled.plan(), compiled.tables()));
        // What this run will be holding on to, written down now that every step's shape is recorded and
        // the gate above has let the start through. Nothing re-reads a derived schema once the job is
        // submitted, so without this note a reader asking what the running pipeline produces answers
        // with whatever was recorded most recently instead - the two agree right up to the moment
        // somebody records a new shape, which is the only moment the question is worth asking.
        derivedSteps.addAll(compiledJoins.keySet());
        // Every other step's own model, worked out from the copies above and from each other. Without
        // this a pipeline records what it reads and what it joins, and nothing for the steps in
        // between - so a reader asking what it produces at one of those cannot tell a step whose model
        // was never derived from a step that could not be described.
        derivedSteps.addAll(recordStepSchemas(pipelineId,
                deriveSteps(pipeline, sourceVertices, compiledJoins, sourceColumns, false, scripts), stepRecorder));
        boolean readOnlyPlanning = capacitySizing != null && operators != null;
        if (staged == null) {
            if (readOnlyPlanning) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            pinWhatThisRunHolds(pipelineId, derivedSteps);
        } else if (!readOnlyPlanning) modelRecords.recordAndPinMany(pipelineId, staged.changes);
        // An assembly emits under its step id. Seed its output model before resolving the rows that
        // reach each terminal, so downstream transforms can project it like a source table.
        Map<String, TargetTable> assembled =
                assembledTargets(pipeline, bySourceTable, sourceVertices, compiledJoins);
        TerminalTargets serving = terminalTargets(pipelineId, pipeline,
                pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null && !serve.sync().isEmpty()
                        ? serve.from() : null,
                bySourceTable, assembled, sourceVertices, sourceColumns, verifiedPlan.streams());
        TerminalTargets viewing = terminalTargets(pipelineId, pipeline,
                pipeline.view() instanceof ViewBlock.Inline view ? FromClause.list(view.from()) : null,
                bySourceTable, assembled, sourceVertices, sourceColumns, Map.of());
        Map<String, String> sourceIds = sourceIdByTable(pipeline, sourceVertices);
        var replacements = new LinkedHashMap<String, String>();
        if (replicaSnapshot) {
            var pass = java.util.Objects.requireNonNull(operators, "replica Join requires a scoped execution").pass();
            requireDirectJoin(pipeline, compiledJoins, serving.landing());
            String step = compiledJoins.keySet().iterator().next();
            for (var output : ((ServeBlock.Inline) pipeline.serve()).sync()) {
                if (writeMode(output.writeMode()) == WriteMode.APPEND) continue;
                var resolved = verifiedPlan.bind(syncNodeId(output), TargetModelResolver.syncTargets(
                        serving.targets(), serving.landing(), output, sourceIds));
                var target = joinTargetBinding(pipeline, output, resolved.get(step));
                var first = ((ThreeLayerStorePort) storePort).requireSubmittedJoin(pass, step, target.contract());
                if (!(sinkWriterBinder instanceof PdkSinkWriterBinder binder) || binder.provisioner == null)
                    throw NativeJoinTargetApplications.refused(pipelineId);
                new io.tapstate.adapters.pdk.PdkSinkPort(binder.provisioner)
                        .withCatalogFallback(io.tapstate.adapters.mongostore.MongoTargetCatalogProbe::read)
                        .checkJoinTarget(target.config(), target.table(), first);
                if (first && pass.scope().stateGeneration() > 1)
                    replacements.put(syncNodeId(output), target.contract());
            }
        } else requireFactKeyPublishedWhereAWriteMatchesOnIt(pipeline, compiledJoins, serving.streams());
        requirePublishedIdentityWhereAWriteMatchesOnIt(
                pipeline, bySourceTable, assembled, serving.targets(), serving.streams(), serving.landing(), sourceIds);
        Map<String, TargetTable> targets = serving.targets();
        Map<String, TargetTable> viewTargets = viewing.targets();
        Set<String> serveLanding = serving.landing();
        Set<String> viewLanding = viewing.landing();
        FrontierBinding frontier = frontierBinding(sourceVertices);
        PipelineResource builtPipeline = new PipelineResource(
                pipeline.id(), pipeline.metadata(),
                pipeline.sources().stream().filter(ref -> sourceKeysById.containsKey(ref.binding())).toList(),
                pipeline.transforms(), pipeline.view(), replicaSnapshot
                        ? joinOutput((ServeBlock.Inline) pipeline.serve()) : pipeline.serve(),
                pipeline.settings(), pipeline.experimental());
        List<String> planned = List.copyOf(members.get());
        ExecutionShape shape =
                ExecutionShapes.of(
                        pipelineId,
                        pipeline,
                        planned.size(),
                        parallelismBudget,
                        new ExecutionShapes.Graph(
                                ref ->
                                        upstreams(
                                                ref,
                                                sourceKeyByTable,
                                                sourceKeysById,
                                                sourceVertices,
                                                stepIds),
                                streamOfSourceVertex(sourceVertices),
                                keyColumnsOf(bySourceTable),
                                keyColumnsOf(assembled),
                                blockingVertices(pipeline, sourceVertices, operators),
                                sourceExecutions(sourceVertices)),
                        sinksOf(
                                builtPipeline,
                                targets,
                                serveLanding,
                                viewLanding,
                                sourceIdByTable(pipeline, sourceVertices), verifiedPlan), replicaSnapshot);
        var lookupWidths = operators == null ? Map.<String, Integer>of()
                : operators.coordinates().snapshotWidths(pipelineId, shape, parallelismBudget);
        var pendingModels = staged;
        var budget = readOnlyPlanning ? inspectCapacity(builtPipeline, pipeline, sourceVertices, sourceKeyByTable,
                sourceKeysById, stepIds, frontier, shape, planned, targets, viewTargets, serveLanding, viewLanding,
                operators, compiledJoins, bySourceTable, verifiedPlan, lookupWidths) : Optional.<CapacityDraft>empty();
        return new PlannedTopology(
                planned,
                fence -> {
                    var original = originalOperators(operators, fence);
                    var capturedSources = captureBindings(operators, original);
                    var runSources =
                            capturedSources == null
                                    ? sourceVertices
                                    : physicalSources(sourceVertices, capturedSources);
                    var scopedSources =
                            capturedSources == null
                                    ? null
                                    : scopedSources(runSources, capturedSources);
                    var scopedDirect =
                            capturedSources == null
                                    ? null
                                    : scopedDirectSources(runSources, capturedSources);
                    var targetPreparations =
                            targetPreparations(operators, original, capturedSources);
                    NodeVertices drawn = new NodeVertices();
                    DAG dag =
                            PipelineDagBuilder.build(
                                    builtPipeline,
                                    bindings(
                                            pipeline,
                                            runSources,
                                            sourceKeyByTable,
                                            sourceKeysById,
                                            targets,
                                            viewTargets,
                                            serveLanding,
                                            viewLanding,
                                            stepIds,
                                            frontier,
                                            compiledJoins,
                                            capturedSources == null
                                                    ? freshFullLoad
                                                    : capturedSources.freshFullLoad(),
                                            fence,
                                            operators,
                                            capturedSources,
                                            scopedSources,
                                            scopedDirect,
                                            targetPreparations, verifiedPlan, lookupWidths),
                                    FencedSinkAckFactory.heldTo(
                                            initialReceipts.apply(
                                                    fence,
                                                    topologySinkAck(
                                                            pipeline,
                                                            pipelineId,
                                                            fence,
                                                            scopedSources,
                                                            scopedDirect,
                                                            runSources,
                                                            capturedSources)),
                                            fence),
                                    frontier,
                                    shape,
                                    drawn);
                    if (budget.isPresent() && !budget.orElseThrow().geometry().equals(DagCapacityInspection.geometry(dag, capacitySizing)))
                        throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
                    if (!replacements.isEmpty()) {
                        var serve = (ServeBlock.Inline) pipeline.serve();
                        var append = serve.sync().stream().filter(s -> writeMode(s.writeMode()) == WriteMode.APPEND)
                                .map(StoreBackedDagSource::syncNodeId).collect(java.util.stream.Collectors.toSet());
                        if (replacements.size() + append.size() != serve.sync().size()) throw NativeJoinTargetApplications.refused(pipelineId);
                        ((ThreeLayerStorePort) storePort).publishJoinReplacement(operators.pass(), original.claim(),
                                compiledJoins.keySet().iterator().next(), replacements, append, targetPreparations, serve);
                    } else if (original != null)
                        targetPreparations.publish(operators.pass(), original.claim(), pipeline.serve());
                    return new PlannedDag(
                            dag,
                            shape,
                            planned,
                            nodeBatches(pipeline, runSources),
                            drawn.byNode(),
                            drawn.feedingByNode(),
                            drawn.metricsDefinition(CanonicalHash.of(pipeline), shape.plannedMembers()));
                }, budget.map(CapacityDraft::demand), readOnlyPlanning ? () -> modelRecords.recordAndPinMany(pipelineId, pendingModels.changes) : () -> {});
    }

    private record CapacityDraft(DagCapacityInspection.Geometry geometry, io.tapstate.spi.store.ClusterCapacity demand) { }

    private Optional<CapacityDraft> inspectCapacity(PipelineResource built, PipelineResource pipeline,
            Map<String, SourceVertex> sources, Map<String, String> keys, Map<String, List<String>> bySource,
            Set<String> steps, FrontierBinding frontier, ExecutionShape shape, List<String> members,
            Map<String, TargetTable> targets, Map<String, TargetTable> viewTargets, Set<String> serveLanding, Set<String> viewLanding,
            PreparedOperators operators, Map<String, CompiledJoin> joins, Map<String, TargetTable> sourceTargets,
            VerifiedMatchPlan verified, Map<String, Integer> lookupWidths) {
        var expansionRows = new HashMap<String, Long>();
        for (var step : pipeline.transforms() == null ? List.<Step>of() : pipeline.transforms()) {
            if (!(step instanceof Step.Inline inline)) return Optional.empty();
            switch (inline.body()) {
                case TransformBody.Js ignored -> expansionRows.put(step.id(), 2L * StatelessTransforms.CLUSTER_EXPANSION_LIMIT);
                case TransformBody.Unwind ignored -> expansionRows.put(step.id(), 4L * StatelessTransforms.CLUSTER_EXPANSION_LIMIT);
                case TransformBody.MapProjection ignored -> { }
                case TransformBody.Filter ignored -> { }
                case TransformBody.Union ignored -> { }
                case TransformBody.Nest ignored -> { }
                case TransformBody.Join ignored -> { }
                case TransformBody.Aggregate ignored -> { }
            }
        }
        var aggregates = compiledAggregates(pipeline, sourceTargets, sources, joins);
        var nest = new NestBinding(operators.tables()::get, INSPECTION_NEST_STORES,
                (from, child) -> { throw inspectionOnly(); }, nestSettings)
                .withCompiledSteps(pipeline.id(), operators.coordinates().compiledNests())
                .withReplicaLookups(new ScopedNestReplicaLookups(Map.of(), Map.of(), null, Map.of(), lookupWidths));
        var bindings = new DagBindings(key -> com.hazelcast.jet.core.ProcessorMetaSupplier.forceTotalParallelismOne(
                    com.hazelcast.jet.core.ProcessorSupplier.of((com.hazelcast.function.SupplierEx<com.hazelcast.jet.core.Processor>)
                            () -> { throw inspectionOnly(); }), key),
                step -> () -> { throw inspectionOnly(); },
                sink -> () -> { throw inspectionOnly(); },
                reference -> upstreams(reference, keys, bySource, sources, steps), bySource::get,
                view -> () -> { throw inspectionOnly(); }, nest, replicaSnapshot
                        ? joinBinding(joins, new io.tapstate.runtime.engine.join.ReplicaSnapshotInputs(
                                JoinStoresBinding.onTheCluster(), Map.of()), 0) : joinBinding(joins))
                .withAggregate(new AggregateBinding(step -> aggregates.get(step.id()), (member, step, kind) -> { throw inspectionOnly(); },
                        ReplayFloorFactory.NONE, io.tapstate.runtime.engine.aggregate.AggregateProcessor.Sweep.DEFAULT));
        var geometry = new NodeVertices();
        var draft = PipelineDagBuilder.build(built, bindings, null, frontier, shape, geometry);
        var writers = sinksOf(built, targets, serveLanding, viewLanding, sourceIdByTable(pipeline, sources), verified)
                .stream().map(ExecutionShapes.Sink::vertex).collect(java.util.stream.Collectors.toUnmodifiableSet());
        // A table may have its own reader. Charging per source vertex covers that case and shared sessions.
        int captures = sources.size();
        if (captures > 0 && capacitySizing.captureRowsPerSource().isEmpty()) return Optional.empty();
        try {
            var demand = DagCapacityInspection.demand(draft, geometry, sources.keySet(), writers, Set.of(),
                    nodeBatches(pipeline, sources), expansionRows, members.size(), Math.multiplyExact(2, captures),
                    Math.multiplyExact((long) captures, capacitySizing.captureRowsPerSource().orElse(0)), capacitySizing);
            return Optional.of(new CapacityDraft(DagCapacityInspection.geometry(draft, capacitySizing), demand));
        } catch (ArithmeticException unrepresentable) {
            return Optional.empty();
        }
    }

    // Jet checks supplier serialization while the graph is drawn, including during inspection.
    private static final NestBinding.NestStores INSPECTION_NEST_STORES = new NestBinding.NestStores() {
        @Override public boolean hasTypedPlacements() { return true; }
        @Override public boolean hasReleaseRecovery() { return true; }
        @Override public io.tapstate.runtime.engine.nest.NestStore<io.tapstate.runtime.engine.nest.ResolverState> forResolver(
                io.tapstate.runtime.engine.nest.NestVertex vertex) { throw inspectionOnly(); }
        @Override public io.tapstate.runtime.engine.nest.NestStore<io.tapstate.runtime.engine.nest.RootAssembly> forAssembler(
                io.tapstate.runtime.engine.nest.NestVertex vertex) { throw inspectionOnly(); }
        @Override public io.tapstate.runtime.engine.nest.NestStore<io.tapstate.runtime.engine.nest.ParkedSubtree> forParking(
                io.tapstate.runtime.engine.nest.NestVertex vertex) { throw inspectionOnly(); }
    };

    private static IllegalStateException inspectionOnly() { return new IllegalStateException("a capacity inspection cannot execute"); }

    private static OriginalOperators originalOperators(
            PreparedOperators operators, ExecutionFence fence) {
        return operators == null ? null : operators.bind(fence);
    }

    private static PipelineCaptureBindings captureBindings(
            PreparedOperators operators, OriginalOperators original) {
        return original == null ? null : operators.pass().captureBindings(original.claim());
    }

    private static TargetPreparations targetPreparations(
            PreparedOperators operators,
            OriginalOperators original,
            PipelineCaptureBindings capture) {
        return new TargetPreparations(
                original == null ? null : operators.pass().sinkPreparations(original.claim()),
                capture);
    }

    private Map<String, Integer> blockingVertices(
            PipelineResource pipeline,
            Map<String, SourceVertex> sources,
            PreparedOperators operators) {
        return operators == null
                ? PipelineDagBuilder.nestBlockingVertices(
                        pipeline, nestTablesByAlias(pipeline, sourceTablesByName(sources))::get)
                : operators.coordinates().blockingVertices();
    }

    private SinkAckFactory topologySinkAck(
            PipelineResource pipeline,
            String pipelineId,
            ExecutionFence fence,
            Map<String, ScopedSrsSinkAckFactory.Source> sources,
            Map<String, ScopedDirectSinkAckFactory.Source> direct,
            Map<String, SourceVertex> runSources,
            PipelineCaptureBindings capture) {
        if (sources == null) return sinkAckFactory(pipeline, pipelineId, fence);
        if (sources.isEmpty() && direct.isEmpty())
            return boundedLoads.apply(fence, snapshotEpochs(runSources, capture));
        return new ScopedSrsSinkAckFactory(sources, direct, runIdOf(fence));
    }

    /**
     * The batch each node takes its input in, by the node the run's shape names it: the batch written on it, or
     * the default batch where none was. A source vertex takes its source's.
     */
    private Map<String, BatchSpec> nodeBatches(PipelineResource pipeline, Map<String, SourceVertex> sourceVertices) {
        Map<String, BatchSpec> batches = new LinkedHashMap<>();
        sourceVertices.forEach((key, vertex) -> batches.put(key,
                batchOrDefaults(StoredArtifacts.requireSource(artifacts(), vertex.artifactId()).execution())));
        if (pipeline.transforms() != null) {
            pipeline.transforms().forEach(step -> batches.put(step.id(), batchOrDefaults(step.execution())));
        }
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            batches.put(PipelineDagBuilder.viewVertex(view), batchOrDefaults(view.execution()));
        }
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
            for (int index = 0; index < serve.sync().size(); index++) {
                SyncElement element = serve.sync().get(index);
                batches.put(PipelineDagBuilder.serveVertex(element, index), batchOrDefaults(element.execution()));
            }
        }
        return batches;
    }

    private static BatchSpec batchOrDefaults(ExecutionSpec execution) {
        return execution == null ? BatchSpec.DEFAULTS : execution.batchOrDefaults();
    }

    /**
     * Each sink the pipeline draws, with the table every stream reaching it lands in and that table's key - the
     * tables its writers are handed. A view writes every stream into its one collection, keyed on the view's key;
     * a {@code serve.sync} element writes each stream into the table its rename rules name, keyed as that
     * table's model is.
     */
    private static List<ExecutionShapes.Sink> sinksOf(PipelineResource pipeline, Map<String, TargetTable> targets,
            Set<String> serveStreams, Set<String> viewStreams, Map<String, String> sourceIdByTable,
            VerifiedMatchPlan verified) {
        List<ExecutionShapes.Sink> sinks = new ArrayList<>();
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            ViewTargetResolver.ViewTarget target = ViewTargetResolver.resolve(view);
            Map<String, SinkTarget> lands = new LinkedHashMap<>();
            viewStreams.forEach(stream ->
                    lands.put(stream, new SinkTarget(target.collection(), List.of(target.primaryKey()))));
            sinks.add(new ExecutionShapes.Sink(PipelineDagBuilder.viewVertex(view), view.execution(), lands));
        }
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
            for (int index = 0; index < serve.sync().size(); index++) {
                SyncElement element = serve.sync().get(index);
                Map<String, SinkTarget> lands = new LinkedHashMap<>();
                String node = syncNodeId(element);
                verified.bind(node, TargetModelResolver.syncTargets(pipeline, targets, serveStreams, element, sourceIdByTable))
                        .forEach((stream, table) -> lands.put(stream,
                                new SinkTarget(table.name(), table.writeKey(), matchModeOf(verified, table))));
                sinks.add(new ExecutionShapes.Sink(
                        PipelineDagBuilder.serveVertex(element, index), element.execution(), lands));
            }
        }
        return sinks;
    }

    private static SinkTarget.MatchMode matchModeOf(VerifiedMatchPlan verified, TargetTable table) {
        if (table.matchFields() == null) {
            return SinkTarget.MatchMode.INFERRED;
        }
        if (table.uniqueMatchKey()) {
            return verified.coordinated()
                    ? SinkTarget.MatchMode.COORDINATED_UNIQUE
                    : SinkTarget.MatchMode.UNCOORDINATED_UNIQUE;
        }
        return SinkTarget.MatchMode.NON_UNIQUE;
    }

    /** The execution block written on the source each source vertex reads, for the vertices whose source has one. */
    private Map<String, ExecutionSpec> sourceExecutions(Map<String, SourceVertex> sourceVertices) {
        Map<String, ExecutionSpec> executions = new LinkedHashMap<>();
        sourceVertices.forEach((key, vertex) -> {
            ExecutionSpec execution = StoredArtifacts.requireSource(artifacts(), vertex.artifactId()).execution();
            if (execution != null) {
                executions.put(key, execution);
            }
        });
        return executions;
    }

    /** The stream each source emits, qualified when several sources read the same table. */
    private static Map<String, String> streamOfSourceVertex(Map<String, SourceVertex> sourceVertices) {
        Map<String, String> streams = new LinkedHashMap<>();
        sourceVertices.forEach((key, vertex) -> streams.put(key, vertex.stream()));
        return streams;
    }

    /** The key columns of each target model, in key order; empty for a model with no key. */
    private static Map<String, List<String>> keyColumnsOf(Map<String, TargetTable> models) {
        Map<String, List<String>> keys = new LinkedHashMap<>();
        models.forEach((name, model) -> keys.put(name, model == null ? List.of() : keyColumnsOf(model)));
        return keys;
    }

    private static List<String> keyColumnsOf(TargetTable model) {
        return model.fields().stream().filter(TargetField::primaryKey).map(TargetField::name).toList();
    }

    /**
     * Where this pipeline keeps state: the namespaces its compiled nest and join vertices hold entries
     * in, the nest-shape record, and each PDK connector's exact node namespace. Operator records go with
     * the state they describe - kept behind, they would make the next use of this pipeline id inherit
     * rows and shapes the current sources no longer hold.
     *
     * <p>The tree is compiled again here rather than remembered from the build, for the same reason the
     * build compiles it rather than reading it back: the names come from the tree, so the tree is what is
     * asked. A pipeline with no nest or join has no operator-state holding, but still names connector
     * state for its capture sources and sinks because those connectors can keep notes between runs.
     */
    @Override
    public List<PipelineStateHolding> stateHeldBy(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        List<PipelineStateHolding> holdings = new ArrayList<>();

        // Read joins off the wiring before resolving source models. A stop must still name their mirrors
        // and reverse indexes when the sources behind the query have gone undiscoverable.
        Set<String> operatorNamespaces = new LinkedHashSet<>(PipelineDagBuilder.joinStateNamespaces(pipeline));
        if (PipelineDagBuilder.hasNest(pipeline)) {
            Map<String, NestTable> byAlias = nestTablesByAlias(pipeline, sourceTablesByName(sourceVertices(pipeline)));
            operatorNamespaces.addAll(PipelineDagBuilder.nestStateNamespaces(pipeline, byAlias::get));
            operatorNamespaces.add(StoreBackedNestStateLedger.namespaceOf(pipelineId));
        }
        if (!operatorNamespaces.isEmpty()) {
            holdings.add(PipelineStateInventory.OPERATOR_STATE.in(operatorNamespaces));
        }
        Set<String> driveNamespaces = new LinkedHashSet<>(connectorStateNamespaces(pipeline));
        driveNamespaces.add(SnapshotLoadCounts.namespaceOf(pipelineId));
        if (readModeOf(pipeline) == ReadMode.SNAPSHOT_ONLY) {
            // This is capture-side state kept for the next drive, just as a connector's own notes are.
            // Clearing that state clears the generation too; keeping it lets a reread outrank operator
            // state the prior drive left behind without adding a new user-facing kind of state.
            driveNamespaces.add(SnapshotRunOrder.namespaceOf(pipelineId));
        }
        holdings.add(PipelineStateInventory.CONNECTOR_STATE.in(driveNamespaces));
        return List.copyOf(holdings);
    }

    @Override
    public Set<OperatorStateLocation> stateLocations(String pipelineId, String defaultDatabase) {
        Objects.requireNonNull(defaultDatabase, "defaultDatabase");
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        var stores = storePort.operatorStateStores();
        Set<OperatorStateLocation> locations = new LinkedHashSet<>();

        Set<String> routedNestNamespaces = new LinkedHashSet<>();
        if (PipelineDagBuilder.hasNest(pipeline)) {
            Map<String, NestTable> byAlias = nestTablesByAlias(
                    pipeline, sourceTablesByName(sourceVertices(pipeline)));
            Map<String, String> mapDatabases = PipelineDagBuilder.nestStateDatabases(
                    pipeline, byAlias::get, defaultDatabase);
            mapDatabases.forEach((namespace, database) -> {
                stores.inDatabase(database);
                routedNestNamespaces.add(namespace);
                locations.add(new OperatorStateLocation(database, namespace));
            });
            PipelineDagBuilder.nestStateDatabasesByStep(pipeline, defaultDatabase).values().stream()
                    .distinct()
                    .forEach(database -> {
                        stores.inDatabase(database);
                        locations.add(new OperatorStateLocation(
                                database, StoreBackedNestStateLedger.namespaceOf(pipelineId)));
                    });
        }

        for (PipelineStateHolding holding : stateHeldBy(pipelineId)) {
            for (String namespace : holding.namespaces()) {
                if (!routedNestNamespaces.contains(namespace)
                        && !namespace.equals(StoreBackedNestStateLedger.namespaceOf(pipelineId))) {
                    locations.add(new OperatorStateLocation(defaultDatabase, namespace));
                }
            }
        }
        return Set.copyOf(locations);
    }

    /**
     * The exact PDK state namespaces the assembled pipeline can open: its capture sources and every sink
     * the DAG builds. The PDK owns the namespace spelling, while this layer owns which pipeline nodes the
     * runtime can open; combining the two keeps a stop's inventory identical to the runtime's identities.
     */
    private static Set<String> connectorStateNamespaces(PipelineResource pipeline) {
        Set<String> namespaces = new LinkedHashSet<>();
        io.tapstate.core.model.PipelineConnectorNodes.of(pipeline, id -> {
            throw new IllegalStateException("connector inventory requires an expanded pipeline");
        }).forEach(identity -> {
            namespaces.add(ConnectorStateNamespace.of(identity.node(), identity.purpose()));
            if (identity.purpose() != PipelineNode.Purpose.CAPTURE) {
                namespaces.add(SinkPreparationNamespace.of(identity.node(), identity.purpose()));
            }
        });
        return namespaces;
    }

    private record SourceVertex(
            String pipelineId, String sourceId, String artifactId, String table, SourceCaptureResolution resolution, String stream,
            Set<String> dottedNames) {
        SourceVertex qualified() {
            return new SourceVertex(pipelineId, sourceId, artifactId, table, resolution, sourceId + "." + table, dottedNames);
        }

        String consumerId() {
            return SrsConsumerId.of(pipelineId, sourceId).value();
        }
    }

    /**
     * Records this pipeline's own copy of each source table it reads. One vertex is one selected table, so
     * a source reading several tables leaves one copy per table rather than one for the source - the same
     * reason the chain binding is keyed per vertex, and the reason the id carries the table.
     *
     * <p>A table nothing has discovered is skipped rather than recorded empty. Authoring against an
     * undiscovered source is allowed, and a start that actually needs the model refuses by name before it
     * binds anything.
     */
    private List<String> copySourceSchemas(String pipelineId, Map<String, SourceVertex> sourceVertices, SourceSchemaCopy copy, ScriptDerivationInputs scripts) {
        List<String> copied = new ArrayList<>();
        var discoveredBySource = new LinkedHashMap<String, Map<String, SourceTable>>();
        for (SourceVertex vertex : sourceVertices.values()) {
            var tables = discoveredBySource.computeIfAbsent(vertex.sourceId(), binding -> {
                SourceModel discovered = modelForVertex(vertex);
                return TargetModelResolver.tablesByName(discovered);
            });
            var table = tables.get(vertex.table());
            if (scripts != null && table != null) scripts.capture(vertex.sourceId(), vertex.artifactId(), table);
            if (copy.copy(pipelineId, vertex.sourceId(), vertex.table(), table)) {
                copied.add(SourceSchemaCopy.nodeId(vertex.sourceId(), vertex.table()));
            }
        }
        return copied;
    }

    /**
     * Re-copies the physical model of every table this pipeline reads, without assembling anything else.
     * This is the whole of what a re-copy is - the physical model is the truth, and a pipeline's source
     * nodes hold a copy of it - so the paths that re-copy outside a start share this one rather than
     * each walking the pipeline their own way.
     *
     * <p>Nothing is pinned here. A pin says what a run is holding, and none of the callers of this is a
     * run: pinning from one would tell a reader that a job which never saw these columns is producing
     * them.
     */
    CopiedSourceModels copySourceSchemas(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        return new CopiedSourceModels(pipeline, copySourceSchemas(pipeline));
    }

    record CopiedSourceModels(PipelineResource pipeline, ScriptDerivationInputs scripts) {}

    private ScriptDerivationInputs copySourceSchemas(PipelineResource pipeline) {
        String pipelineId = pipeline.id();
        var scripts = scriptAnalysis(pipeline);
        for (var ref : pipeline.sources()) {
            String sourceId = ref.id();
            if (artifacts().managedDefaultSourceId().filter(sourceId::equals).isPresent())
                throw new TapstateException(ActuationError.VIEW_STORE_IS_A_CAPTURE_SOURCE, Map.of("store", sourceId), null);
            SourceResource source = StoredArtifacts.requireSource(artifacts(), sourceId);
            SourceModel discovered = modelInputs.apply(ref.binding(), source);
            // Applying an undiscovered source records nothing, including when discovery is needed
            // to expand an omitted or regex table selector. A start still requires capture resolution.
            if (discovered == null) {
                continue;
            }
            var names = SourceTableSelection.resolve(source, discovered);
            List<SourceTable> tables;
            if (names.size() == 1) {
                var table = discoveredTable(discovered, names.getFirst());
                tables = table == null ? List.of() : List.of(table);
            } else {
                var byName = TargetModelResolver.tablesByName(discovered);
                tables = names.stream().map(byName::get).filter(Objects::nonNull).toList();
            }
            sourceSchemaCopy.copyBatch(pipelineId, ref.binding(), tables);
            if (scripts != null) tables.forEach(table -> scripts.capture(ref.binding(), sourceId, table));
        }
        return scripts;
    }

    /**
     * Writes down which recorded version of each derived step this run was assembled from. Read back
     * only while a run exists; overwritten by the next assembly, so nothing has to clear it.
     */
    private void pinWhatThisRunHolds(String pipelineId, List<String> stepIds) {
        for (String stepId : stepIds) {
            modelRecords.latest(pipelineId, stepId).ifPresent(recorded ->
                    modelRecords.pin(pipelineId, stepId, recorded.version()));
        }
    }

    /** The named table in a discovered model, or null when the model does not carry it. */
    private static SourceTable discoveredTable(SourceModel model, String table) {
        return model.tables().stream().filter(t -> t.name().equals(table)).findFirst().orElse(null);
    }

    /**
     * Which chain each of the pipeline's source vertices reads: the table it is resolved to, which is the
     * same stream name that vertex projects into every change it emits. Reading it from the same resolution
     * the source vertex is built from is what keeps the two the same string - a chain named anything else
     * would reach a level that was compiled to carry a different one, and the level tears the job down
     * rather than widening itself to fit.
     *
     * <p>Keyed per vertex and not per source: a source selecting several tables reads a chain per table, so
     * one entry for the source would name one of its tables and leave the changes of the rest outside every
     * promise the job makes about how far what it read has travelled.
     */
    private static FrontierBinding frontierBinding(Map<String, SourceVertex> sourceVertices) {
        Map<String, String> chainByVertex = new LinkedHashMap<>();
        sourceVertices.forEach((key, vertex) -> chainByVertex.put(key, vertex.stream()));
        return new FrontierBinding(chainByVertex);
    }

    /**
     * The source id behind each physical table and stream identity the pipeline reads, used to resolve
     * source-qualified target names.
     */
    private static Map<String, String> sourceIdByTable(PipelineResource pipeline, Map<String, SourceVertex> sourceVertices) {
        return sourceIdByTable(pipeline, sourceVertices, null);
    }

    private static Map<String, String> sourceIdByTable(PipelineResource pipeline,
            Map<String, SourceVertex> sourceVertices, Set<String> resolvedAssemblies) {
        Map<String, String> byTable = new LinkedHashMap<>();
        for (SourceVertex vertex : sourceVertices.values()) {
            byTable.putIfAbsent(vertex.table(), vertex.sourceId());
            byTable.put(vertex.stream(), vertex.sourceId());
        }
        // Only physical names reserve a spelling. Generated stream IDs and assembly IDs
        // still identify the owning source but must not consume its qualified aliases.
        var physical = new HashSet<String>();
        var qualifiedStreams = new HashSet<String>();
        var qualifiedJoins = new HashSet<String>();
        Set<Set<String>> seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (SourceVertex vertex : sourceVertices.values()) {
            physical.add(vertex.table());
            if (!vertex.table().equals(vertex.stream())) qualifiedStreams.add(vertex.stream());
            if (seen.add(vertex.dottedNames())) physical.addAll(vertex.dottedNames());
        }
        PipelinePhysicalTables.forEachExplicitTable(pipeline, physical::add);
        Map<String, List<String>> sources = sourceKeysById(sourceVertices);
        Map<String, String> keys = new LinkedHashMap<>();
        sourceVertices.forEach((key, vertex) -> keys.putIfAbsent(vertex.table(), key));
        Set<String> steps = stepIds(pipeline);
        for (Step step : pipeline.transforms() == null ? List.<Step>of() : pipeline.transforms()) {
            if (resolvedAssemblies != null && !resolvedAssemblies.contains(step.id())) continue;
            FromRef root = assemblyRoot(step);
            if (root != null) {
                Set<String> streams = streamsReaching(pipeline, root, keys, sources, sourceVertices, steps);
                if (streams.size() == 1) {
                    String fact = streams.iterator().next();
                    String owner = byTable.get(fact);
                    if (owner != null) byTable.put(step.id(), owner);
                    if (qualifiedStreams.contains(fact) && step instanceof Step.Inline inline
                            && inline.body() instanceof TransformBody.Join) qualifiedJoins.add(step.id());
                }
            }
        }
        return new TargetModelResolver.SourceOwners(byTable, physical, qualifiedJoins);
    }

    /** Keeps physical table names and stream identities attached to their explicit source selection. */
    private static Map<String, SourceVertex> sourceTablesByName(Map<String, SourceVertex> sourceVertices) {
        Map<String, SourceVertex> byName = new LinkedHashMap<>();
        for (SourceVertex vertex : sourceVertices.values()) {
            byName.putIfAbsent(vertex.table(), vertex);
            byName.put(vertex.stream(), vertex);
        }
        return byName;
    }

    /** A verified binding wins over all author-controlled labels and display identifiers. */
    private String viewStoreId() {
        var managed = artifacts().managedDefaultSourceId();
        if (managed.isPresent()) return managed.orElseThrow();
        List<SourceResource> markedStores = artifacts().list().stream()
                .filter(SourceResource.class::isInstance)
                .map(SourceResource.class::cast)
                .filter(source -> source.metadata() != null
                        && "true".equals(source.metadata().labels().get("store")))
                .toList();
        if (markedStores.size() > 1) {
            throw new IllegalStateException("Multiple marked state stores");
        }
        if (requireMarkedStore && markedStores.isEmpty()) {
            throw new TapstateException(ActuationError.VIEW_STORE_NOT_CONFIGURED,
                    Map.of("store", "atlas-store"), null);
        }
        return markedStores.isEmpty()
                ? ViewTargetResolver.STATE_STORE_SOURCE_ID : markedStores.getFirst().id();
    }

    /**
     * The source id to reach for each table the pipeline's sources read. A reference into a source names the
     * table, while the vertex reading it is keyed by the source id, so this is what carries one to the other.
     * Qualified references can select the same table from different sources. Those inputs keep
     * separate stream identities, including separate frontier axes and durable acknowledgements.
     */
    private Map<String, SourceVertex> sourceVertices(PipelineResource pipeline) {
        return sourceVertices(pipeline, false);
    }

    private Map<String, SourceVertex> sourceVertices(PipelineResource pipeline, boolean skipUndiscovered) {
        return sourceVertices(pipeline, skipUndiscovered, null, null, new LinkedHashSet<>(), new LinkedHashSet<>(), null);
    }

    private Map<String, SourceVertex> sourceVertices(PipelineResource pipeline, boolean skipUndiscovered,
            Map<String, List<TapstateException>> failures, FromClause editTerminal, Set<String> dotted,
            Set<String> qualifiedTables, PartialOutputStreams catalog) {
        Map<String, SourceVertex> vertices = new LinkedHashMap<>();
        // Reserve literal names across the whole selection, including sources with no discovered vertex.
        for (String binding : pipeline.sourceBindings()) {
            var ref = pipeline.sourceReference(binding);
            try {
                addSourceVertices(pipeline, ref, skipUndiscovered, vertices, failures, editTerminal, dotted, catalog);
            } catch (TapstateException unavailable) {
                // A transient read failure must reach the worker retry loop, not become a
                // durable model diagnostic for a draft whose inputs have not changed.
                if (failures == null || editTerminal != null && DraftModelPlanner.isTransientStoreFailure(unavailable)) {
                    throw unavailable;
                }
                failures.computeIfAbsent(binding, ignored -> new ArrayList<>()).add(unavailable);
            }
        }
        Map<String, Long> counts = vertices.values().stream().collect(java.util.stream.Collectors.groupingBy(
                SourceVertex::table, java.util.stream.Collectors.counting()));
        counts.forEach((table, count) -> { if (count > 1) qualifiedTables.add(table); });
        vertices.replaceAll((key, vertex) -> counts.get(vertex.table()) > 1
                ? vertex.qualified() : vertex);
        // A physical dotted name and a qualified duplicate can otherwise collapse into one stream
        // before any sink's rename rules run. No writer or catalog row can own that identity.
        Set<String> streams = new HashSet<>();
        Set<String> ambiguous = new HashSet<>();
        for (SourceVertex vertex : vertices.values()) {
            if (!streams.add(vertex.stream()) && ambiguous.add(vertex.stream())) {
                var conflict = new TapstateException(io.tapstate.core.dsl.DslError.COMPOSITION,
                        Map.of("path", "serve.sync.rename", "detail",
                                "Selected tables share stream identity '" + vertex.stream() + "'"), null);
                if (catalog == null) throw conflict;
                catalog.record(conflict);
            }
        }
        // A stream collision does not make its entire source unavailable. Keep its
        // literal spelling reserved even when neither competing vertex can be shown.
        if (!ambiguous.isEmpty()) {
            dotted.addAll(ambiguous);
            catalog.dottedMeasurements.addAll(ambiguous);
            vertices.values().removeIf(vertex -> ambiguous.contains(vertex.stream()));
        }
        return vertices;
    }

    private void addSourceVertices(PipelineResource pipeline, io.tapstate.core.model.SourceRef ref, boolean skipUndiscovered,
            Map<String, SourceVertex> vertices, Map<String, List<TapstateException>> failures, FromClause editTerminal,
            Set<String> dotted, PartialOutputStreams catalog) {
        String sourceId = ref.id();
        if (artifacts().managedDefaultSourceId().filter(sourceId::equals).isPresent())
            throw new TapstateException(ActuationError.VIEW_STORE_IS_A_CAPTURE_SOURCE, Map.of("store", sourceId), null);
        // A saved or unsaved edit can legitimately refer to a connection that was removed.
        SourceResource source = editTerminal == null ? StoredArtifacts.requireSource(artifacts(), sourceId)
                : artifacts().get(sourceId).filter(SourceResource.class::isInstance).map(SourceResource.class::cast)
                        .orElseThrow(() -> new TapstateException(io.tapstate.core.dsl.DslError.MISSING_REFERENCE,
                                Map.of("path", "sources", "ref", sourceId), null));
        if (source.tables() != null) for (TableRef selector : source.tables()) {
            String name = switch (selector) {
                case TableRef.Literal literal -> literal.name();
                case TableRef.Spec spec -> spec.name();
                case TableRef.Regex ignored -> null;
            };
            if (name == null || !name.contains(".")) continue;
            dotted.add(name);
            // Only a selected name can own a measurement, even when it has not been discovered.
            if (catalog != null && PipelineTableSelection.references(pipeline, ref.binding(), name))
                catalog.dottedMeasurements.add(name);
        }
        SourceModel discovered = modelInputs.apply(ref.binding(), source);
        if (catalog != null && discovered != null) catalog.discoveries.put(ref.binding(), discovered);
        if (skipUndiscovered && discovered == null) return;
        Optional<SourceCaptureResolution> selected;
        if (failures == null) {
            selected = SourceCaptureResolution.forPipeline(pipeline, ref, source, discovered);
        } else {
            SourceTableSelection.Names names = artifactStore instanceof DraftModelInputs edit
                    ? edit.outputNames(source, discovered) : SourceTableSelection.forOutputNames(source, discovered);
            if (!names.unresolved().isEmpty()) failures.put(ref.binding(), new ArrayList<>(names.unresolved()));
            selected = SourceCaptureResolution.forSelectedTables(pipeline, ref, source,
                    PipelineTableSelection.forOutputNames(pipeline, ref, names.tables(), editTerminal));
        }
        if (selected.isEmpty()) return;
        SourceCaptureResolution resolution = selected.orElseThrow();
        if (editTerminal == null && storePort instanceof ThreeLayerStorePort) resolution = resolution.forNativeScope(pipeline);
        String binding = ref.binding();
        for (String table : resolution.tables()) {
            String key = resolution.tables().size() == 1 ? binding : binding + "." + table;
            vertices.put(key, new SourceVertex(pipeline.id(), binding, sourceId, table, resolution, table, dotted));
        }
    }

    private Map<String, String> sourceKeyByTable(Map<String, SourceVertex> sourceVertices) {
        Map<String, String> byTable = new LinkedHashMap<>();
        for (Map.Entry<String, SourceVertex> entry : sourceVertices.entrySet()) {
            byTable.putIfAbsent(entry.getValue().table(), entry.getKey());
        }
        return byTable;
    }

    private SourceModel modelForVertex(SourceVertex vertex) {
        return modelInputs.apply(vertex.sourceId(), StoredArtifacts.requireSource(artifacts(), vertex.artifactId()));
    }

    private SourceTable tableForVertex(SourceVertex vertex) {
        if (artifactStore instanceof DraftModelInputs edit) {
            return edit.table(vertex.sourceId(), vertex.artifactId(), vertex.table());
        }
        SourceModel model = modelForVertex(vertex);
        return model == null ? null : discoveredTable(model, vertex.table());
    }

    /** Keeps each discovered model attached to the stream that reads that source's table. */
    private Map<String, TargetTable> sourceTargets(Map<String, SourceVertex> vertices) {
        Map<String, Map<String, TargetTable>> bySource = new LinkedHashMap<>();
        Map<String, TargetTable> targets = new LinkedHashMap<>();
        for (SourceVertex vertex : vertices.values()) {
            TargetTable target = bySource.computeIfAbsent(vertex.sourceId(), binding -> {
                SourceResource source = StoredArtifacts.requireSource(artifacts(), vertex.artifactId());
                return TargetModelResolver.resolveAll(source, modelInputs.apply(binding, source));
            }).get(vertex.table());
            if (target != null) {
                targets.put(vertex.stream(), target);
            }
        }
        return targets;
    }

    /** Plan the values whose movement a direct native copy must guard before its first row-key fan-out. */
    private Map<String, Set<String>> rawCopyMoveColumns(PipelineResource pipeline,
            Map<String, SourceVertex> vertices, Map<String, String> keysByTable,
            Map<String, List<String>> keysBySource, Set<String> steps, Map<String, TargetTable> models,
            Map<String, String> sourceIdByTable) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) return Map.of();
        boolean nativeUpsert = false;
        var selectedSinks = new ArrayList<SyncElement>();
        for (var sync : serve.sync()) {
            boolean selected = sync.matchFields() != null || sync.matchFieldsByTable() != null;
            if (nativeUpsert && !selected) continue;
            if (writeMode(sync.writeMode()) != WriteMode.UPSERT || ddl(sync.ddl()) == DdlPolicy.APPLY) continue;
            var sink = StoredArtifacts.requireSource(artifacts(), sync.source());
            if (SELECTED_MONGO_CONNECTORS.contains(sink.connector())) {
                nativeUpsert = true;
                if (selected) selectedSinks.add(sync);
            }
        }
        if (!nativeUpsert) return Map.of();
        var inputs = new LinkedHashSet<String>();
        for (var ref : refsOf(serve.from())) {
            var view = inlineViewNamed(pipeline, ref);
            var producer = view == null ? ref : view.from();
            inputs.addAll(upstreams(producer, keysByTable, keysBySource, vertices, steps));
        }
        if (!vertices.keySet().containsAll(inputs)) return Map.of();
        var result = new LinkedHashMap<String, Set<String>>();
        for (String input : inputs) {
            String stream = vertices.get(input).stream();
            var model = models.get(stream);
            if (model == null || model.unwindIdentity() != null
                    || model.fields().stream().noneMatch(TargetField::primaryKey)) return Map.of();
            result.put(input, SourceMoveColumns.directCopyColumns(stream, model, selectedSinks, sourceIdByTable));
        }
        return result;
    }

    /**
     * The write-side model for what each nest in this pipeline emits, keyed by the stream it emits under.
     *
     * <p>A nest's documents are the root's rows with the assembled children hanging off them, so the table
     * they land in and the columns they carry are the root table's. What they are matched on is not: a
     * document is addressed by the nest root's key, which the author writes and which need not be the root
     * table's primary key.
     *
     * <p>A nest whose root table was never discovered still contributes the table its documents land in,
     * which the topology knows without a discovery having run; only the columns are left out. Contributing
     * nothing at all would drop the assembled stream from the set of streams that reach a sink, and a sink
     * asked about a stream it was never told of falls back to a descriptor built from the bare stream name
     * - putting the documents under the transform step's name rather than the root's, silently. A nest
     * whose root alias resolves to no table at all is a different case and still contributes nothing.
     */
    private Map<String, TargetTable> assembledTargets(
            PipelineResource pipeline, Map<String, TargetTable> bySourceTable,
            Map<String, SourceVertex> sourceVertices, Map<String, CompiledJoin> compiledJoins) {
        return assembledTargets(pipeline, bySourceTable, sourceVertices, compiledJoins, null);
    }

    private Map<String, TargetTable> assembledTargets(
            PipelineResource pipeline, Map<String, TargetTable> bySourceTable,
            Map<String, SourceVertex> sourceVertices, Map<String, CompiledJoin> compiledJoins,
            NodeModelDerivation.Result captured) {
        return assembledTargets(pipeline, bySourceTable, sourceVertices, compiledJoins, captured, replicaSnapshot || captured != null);
    }

    private Map<String, TargetTable> assembledTargets(
            PipelineResource pipeline, Map<String, TargetTable> bySourceTable,
            Map<String, SourceVertex> sourceVertices, Map<String, CompiledJoin> compiledJoins,
            NodeModelDerivation.Result captured, boolean replica) {
        Map<String, TargetTable> assembled = new LinkedHashMap<>();
        if (pipeline.transforms() == null) {
            return assembled;
        }
        Map<String, SourceVertex> tables = sourceTablesByName(sourceVertices);
        Map<String, NestTable> byAlias = nestTableNamesByAlias(pipeline, tables);
        for (Step step : pipeline.transforms()) {
            if (!(step instanceof Step.Inline inline)) {
                continue;
            }
            if (inline.body() instanceof TransformBody.Join) {
                assembled.put(step.id(),
                        joinTarget(compiledJoins.get(step.id()), bySourceTable, replica));
                continue;
            }
            if (!(inline.body() instanceof TransformBody.Nest nest)) {
                continue;
            }
            RootTable root = assembledRootTable(pipeline, nest, byAlias, tables);
            if (root == null) {
                continue;
            }
            assembled.put(step.id(), nestTarget(root, nest, bySourceTable, assembled));
        }
        // An aggregate step publishes a table of its own, named by the step and keyed by its group names.
        // One whose input cannot be described yet still contributes the name, for the reason a nest does.
        Map<String, AggregateStepSpec> aggregates =
                compiledAggregates(pipeline, bySourceTable, sourceVertices, compiledJoins, captured);
        for (Step step : pipeline.transforms()) {
            if (AggregateSteps.of(step) != null) {
                AggregateStepSpec spec = aggregates.get(step.id());
                assembled.put(step.id(), spec != null ? AggregateSteps.target(spec)
                        : new TargetTable(step.id(), List.of()));
            }
        }
        return assembled;
    }

    /**
     * Each aggregate step as a run executes it, compiled against the discovered columns that reach it. A
     * step whose input cannot be described is left out; a step that can be described and does not hold
     * is refused here with its own code.
     */
    private Map<String, AggregateStepSpec> compiledAggregates(
            PipelineResource pipeline, Map<String, TargetTable> bySourceTable,
            Map<String, SourceVertex> sourceVertices, Map<String, CompiledJoin> compiledJoins) {
        return compiledAggregates(pipeline, bySourceTable, sourceVertices, compiledJoins, null);
    }

    private Map<String, AggregateStepSpec> compiledAggregates(
            PipelineResource pipeline, Map<String, TargetTable> bySourceTable,
            Map<String, SourceVertex> sourceVertices, Map<String, CompiledJoin> compiledJoins,
            NodeModelDerivation.Result captured) {
        Map<String, AggregateStepSpec> byStep = new LinkedHashMap<>();
        if (pipeline.transforms() == null
                || pipeline.transforms().stream().noneMatch(step -> AggregateSteps.of(step) != null)) {
            return byStep;
        }
        var derivations = captured == null ? deriveSteps(pipeline, sourceVertices, compiledJoins, this::discoveredColumns).result() : captured;
        Map<String, String> sourceKeyByTable = sourceKeyByTable(sourceVertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(sourceVertices);
        Set<String> stepIds = stepIds(pipeline);
        for (Step step : pipeline.transforms()) {
            TransformBody.Aggregate aggregate = AggregateSteps.of(step);
            if (aggregate == null) {
                continue;
            }
            Map<String, NodeColumns> inputs = derivations.resolvedInputs().get(step.id());
            NodeColumns input = inputs == null ? null : NodeColumns.merged(inputs.values());
            if (input == null || !input.known()) {
                continue;
            }
            // The rows of one table carry that table's key; rows of several have no key in common.
            Set<String> streams = streamsReaching(pipeline, step.from(), sourceKeyByTable, sourceKeysById,
                    sourceVertices, stepIds);
            TargetTable table = streams.size() == 1 ? bySourceTable.get(streams.iterator().next()) : null;
            List<String> tableKey = table == null ? List.of() : table.fields().stream()
                    .filter(TargetField::primaryKey).map(TargetField::name).toList();
            byStep.put(step.id(), AggregateSteps.compile(step, aggregate, input, tableKey,
                    refsOf(step.from()).stream().map(StoreBackedDagSource::referenceOf)
                            .collect(java.util.stream.Collectors.joining(", "))));
        }
        return byStep;
    }

    /**
     * The targets a serve block's sinks are built from: each stream as the pipeline publishes it, not as
     * its source table or assembly first publishes it.
     *
     * <p><b>A target is created to the shape the rows arriving at it actually have.</b> Built from the
     * source table instead, it carries a column for every column the table has - including the ones a
     * step between them stopped forwarding - and nothing reports that: every row still arrives, every
     * write still succeeds, and the column simply sits empty in a table somebody later reads as data.
     * The columns and their order come from the pipeline's copy of the source model or the assembly's
     * output model, worked forward through the steps the stream passes.
     *
     * <p>A stream nobody can describe is left as it was. An unknown is not a claim that the rows are
     * shapeless - it is the absence of one - and narrowing a target to it would remove every column
     * from a table whose rows still carry them.
     */
    private Map<String, TargetTable> publishedTargets(
            PipelineResource pipeline, FromClause from, Set<String> streams,
            Map<String, TargetTable> bases, Set<String> assemblies, Map<String, SourceVertex> sourceVertices,
            Function<SourceVertex, NodeColumns> sourceColumns, java.util.function.Consumer<TapstateException> problem) {
        var models = NodeModelDerivation.prepareStreams(pipeline, capturedSources(sourceVertices, ignored -> null),
                Set.copyOf(pipeline.sourceBindings()));
        Map<String, SourceVertex> sourcesByStream = new LinkedHashMap<>();
        sourceVertices.values().forEach(vertex -> sourcesByStream.putIfAbsent(vertex.stream(), vertex));
        Map<String, TargetTable> published = new LinkedHashMap<>();
        for (String stream : streams) {
            TargetTable base = bases.get(stream);
            if (base != null) {
                SourceVertex vertex = sourcesByStream.get(stream);
                NodeColumns original = assemblies.contains(stream) ? assembledColumns(base)
                        : vertex == null ? null : sourceColumns.apply(vertex);
                if (original == null) continue;
                var target = publishedTarget(models, from, stream, base, assemblies.contains(stream), original, problem);
                if (target != null) published.put(stream, target);
            }
        }
        return published;
    }

    private TargetTable publishedTarget(NodeModelDerivation.StreamModels models, FromClause from, String stream,
            TargetTable base, boolean assembled, NodeColumns original, java.util.function.Consumer<TapstateException> problem) {
        var origin = declaredOutputColumns(base, original);
        var streamModel = models.inputs(stream, origin, from);
        // Catalog reads report unresolved siblings independently, even behind a shared
        // Filter. Real writers must resolve every input before using a partial model.
        for (var failure : streamModel.resolutionFailures()) problem.accept(resolutionFailure(failure));
        var inputs = streamModel.inputs();
        if (inputs.isEmpty()) return null;
        NodeColumns produced = inputs.size() == 1 ? inputs.values().iterator().next()
                : NodeColumns.of(new TransformBody.Union(), inputs, null);
        return targetAfterSteps(base, assembled, origin, produced);
    }

    private static NodeColumns declaredOutputColumns(TargetTable base, NodeColumns original) {
        Map<String, io.tapstate.core.common.NumericType> numbers = new LinkedHashMap<>();
        Map<String, io.tapstate.core.common.StringType> strings = new LinkedHashMap<>();
        Map<String, String> legacyDecimals = new LinkedHashMap<>();
        for (TargetField field : base.fields()) {
            if (field.numericType() != null) numbers.put(field.name(), field.numericType());
            else if (field.inferredType() == TapstateType.DECIMAL && field.type() != null) {
                legacyDecimals.put(field.name(), field.type());
            }
            if (field.stringType() != null) strings.put(field.name(), field.stringType());
        }
        return original.withNumericTypes(numbers).withStringTypes(strings)
                .withLegacyDecimalDeclarations(legacyDecimals);
    }

    private static TargetTable targetAfterSteps(TargetTable base, boolean assembled, NodeColumns origin, NodeColumns produced) {
        // The caller already has the assembly's target. Only a known change overrides it.
        if (assembled && (!produced.known() || origin.equals(produced))) return null;
        return produced.known() ? publishedAs(base, produced, origin) : unknownTarget(base);
    }

    private static TargetTable unknownTarget(TargetTable base) {
        // A script may rewrite any field. Retain non-key decimals as candidates until their type is known.
        List<TargetField> fields = base.fields().stream().map(field -> {
            boolean decimal = field.inferredType() == TapstateType.DECIMAL;
            return decimal && !field.primaryKey() && field.numericType() != null
                    ? TargetField.deferredDecimal(field.name(), field.numericType())
                    : new TargetField(field.name(), decimal ? null : field.type(), field.primaryKey(), field.inferredType());
        }).toList();
        return TargetModelResolver.keyedOn(new TargetTable(base.name(), fields, List.of()),
                base.fields().stream().filter(TargetField::primaryKey).map(TargetField::name).toList());
    }

    private static NodeColumns assembledColumns(TargetTable model) {
        return assembledColumns(model, null);
    }

    private static NodeColumns assembledColumns(TargetTable model, NodeModelEvidence evidence) {
        if (model.fields().isEmpty()) {
            return null;
        }
        Map<String, String> columns = new LinkedHashMap<>();
        for (TargetField field : model.fields()) {
            TapstateType type = field.inferredType() == null ? TapstateType.UNKNOWN : field.inferredType();
            columns.put(field.name(), JoinSchemaDrift.declaredType(type, !field.primaryKey()));
        }
        if (evidence != null) {
            evidence.fields().forEach((name, field) -> columns.putIfAbsent(name,
                    JoinSchemaDrift.declaredType(field.type(), field.nullability() != NodeModelEvidence.Nullability.NON_NULL)));
        }
        return NodeColumns.known(columns);
    }

    /** Derives models from captured inputs; recording and pinning remain owned by the caller. */
    private StepDerivations deriveSteps(PipelineResource pipeline, Map<String, SourceVertex> sourceVertices,
            Map<String, CompiledJoin> compiledJoins, Function<SourceVertex, NodeColumns> sourceColumns) {
        return deriveSteps(pipeline, sourceVertices, compiledJoins, sourceColumns, false, null);
    }

    /** Physical constraints captured by the same source-copy operation that feeds formal history. */
    private static final class ScriptDerivationInputs {
        private final JsNodeModel.Analyzer analyzer = JsOutputAnalysis.forDerivation();
        private final Map<String, NodeModelEvidence> tables = new LinkedHashMap<>();

        void capture(String binding, String physicalSource, SourceTable table) {
            String key = SourceSchemaCopy.nodeId(binding, table.name());
            var source = new NodeModelDerivation.SourceNode(key, binding, physicalSource, table.name(), table.name(),
                    NodeColumns.known(SourceSchemaCopy.columnsOf(table)));
            tables.put(key, TargetModelResolver.capturedSourceOutput(source, table).evidence());
        }

        Map<String, NodeModelEvidence> inputs(List<NodeModelDerivation.SourceNode> sources) {
            var result = new LinkedHashMap<String, NodeModelEvidence>();
            for (var source : sources) {
                var input = tables.get(SourceSchemaCopy.nodeId(source.binding(), source.table()));
                if (input != null) result.put(source.key(), input);
            }
            return result;
        }
    }

    private static ScriptDerivationInputs scriptAnalysis(PipelineResource pipeline) {
        if (pipeline.transforms() == null) return null;
        for (Step step : pipeline.transforms()) {
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Js) {
                return new ScriptDerivationInputs();
            }
        }
        return null;
    }

    private StepDerivations deriveSteps(PipelineResource pipeline, Map<String, SourceVertex> sourceVertices,
            Map<String, CompiledJoin> compiledJoins, Function<SourceVertex, NodeColumns> sourceColumns,
            boolean incompleteSources, ScriptDerivationInputs scripts) {
        List<NodeModelDerivation.SourceNode> sources = capturedSources(sourceVertices, sourceColumns);
        Set<String> sourceIds = new LinkedHashSet<>();
        if (pipeline.sources() != null) {
            pipeline.sources().forEach(source -> {
                sourceIds.add(source.id());
                sourceIds.add(source.binding());
            });
        }
        Map<String, io.tapstate.core.sql.JoinPlan> plans = new LinkedHashMap<>();
        compiledJoins.forEach((step, join) -> plans.put(step, join.plan()));
        NodeModelDerivation.Result result = scripts == null
                ? NodeModelDerivation.derive(pipeline, sources, sourceIds, plans, incompleteSources)
                : NodeModelDerivation.deriveForRecording(pipeline, sources, sourceIds, plans, incompleteSources,
                        scripts.inputs(sources), scripts.analyzer).derivation();
        throwResolutionFailures(result.resolutionFailures());

        Map<String, Recordable> recordable = new LinkedHashMap<>();
        result.nodes().forEach((nodeId, node) -> {
            if (node.authored() instanceof TransformBody.Join) return;
            recordable.put(nodeId, new Recordable(node.inputs(), node.authored(), node.inherited()));
        });
        return new StepDerivations(result.models(), recordable, result);
    }

    private static void throwResolutionFailures(List<NodeModelDerivation.ResolutionFailure> failures) {
        if (!failures.isEmpty()) throw resolutionFailure(failures.getFirst());
    }

    private static TapstateException resolutionFailure(NodeModelDerivation.ResolutionFailure failure) {
        return switch (failure.kind()) {
            case SOURCE_TABLE_NOT_DISCOVERED -> new TapstateException(
                    ActuationError.SOURCE_TABLE_NOT_DISCOVERED,
                    Map.of("source", failure.sourceId(), "table", failure.table()), null);
            case SOURCE_TABLE_AMBIGUOUS -> new TapstateException(
                    ActuationError.SOURCE_TABLE_AMBIGUOUS,
                    Map.of("table", failure.table(), "sources", String.join(", ", failure.sources())), null);
            case FROM_REGEX_INVALID -> new TapstateException(
                    ActuationError.FROM_REGEX_INVALID, Map.of("regex", failure.reference()),
                    new java.util.regex.PatternSyntaxException(failure.detail(), failure.reference(), -1));
            case FROM_REGEX_EMPTY -> new TapstateException(
                    ActuationError.FROM_REGEX_EMPTY, Map.of("regex", failure.reference()), null);
        };
    }

    private static List<NodeModelDerivation.SourceNode> capturedSources(
            Map<String, SourceVertex> vertices, Function<SourceVertex, NodeColumns> sourceColumns) {
        return vertices.entrySet().stream().map(entry -> {
            SourceVertex vertex = entry.getValue();
            return new NodeModelDerivation.SourceNode(entry.getKey(), vertex.sourceId(), vertex.artifactId(),
                    vertex.table(), vertex.stream(), sourceColumns.apply(vertex));
        }).toList();
    }

    /**
     * Records each non-join node after an apply or explicit acceptance, using the same walk as start.
     * Source copies and join baselines have their own writers; this refresh neither rewrites those
     * baselines nor moves the versions held by an assembled run. Undiscovered inputs leave only the
     * affected branches unresolved, so an independent discovered branch still refreshes.
     */
    void refreshStepSchemas(CopiedSourceModels copied) {
        refreshStepSchemas(copied.pipeline(), copied.scripts());
    }

    private void refreshStepSchemas(PipelineResource pipeline, ScriptDerivationInputs scripts) {
        String pipelineId = pipeline.id();
        Map<String, SourceVertex> vertices = sourceVertices(pipeline, true);
        Map<String, List<String>> keysBySource = sourceKeysById(vertices);
        boolean incomplete = keysBySource.size() < pipeline.sourceBindings().size();
        Map<String,io.tapstate.spi.store.DerivedSchema> sourceModels = vertices.isEmpty() ? Map.of() : modelRecords.latestMany(pipelineId,vertices.values().stream()
                .map(vertex -> SourceSchemaCopy.nodeId(vertex.sourceId(),vertex.table())).collect(java.util.stream.Collectors.toSet()));
        Function<SourceVertex,NodeColumns> copied = vertex -> {
            var recorded = sourceModels.get(SourceSchemaCopy.nodeId(vertex.sourceId(),vertex.table()));
            return recorded == null ? null : NodeColumns.known(recorded.schema());
        };
        StepDerivations captured = deriveSteps(pipeline, vertices, Map.of(), copied, incomplete, scripts);
        Map<String, CompiledJoin> compiled = new LinkedHashMap<>();
        Set<String> steps = stepIds(pipeline);
        for (Step step : pipeline.transforms() == null ? List.<Step>of() : pipeline.transforms()) {
            // Legacy joins over step outputs stay unresolved here so independent models can refresh.
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join join
                    && captured.result().resolvedInputs().containsKey(step.id())
                    && refsOf(inline.from()).stream().noneMatch(ref -> referencesStep(ref, steps))) {
                compiled.put(step.id(), compileJoin(inline, join, sourceTablesByName(vertices), steps));
            }
        }
        StepDerivations result = compiled.isEmpty() ? captured : deriveSteps(pipeline, vertices, compiled, copied, incomplete, scripts);
        recordStepSchemas(pipelineId, result);
    }

    private static ArtifactStore capturedDefinitions(io.tapstate.control.core.SchemaDerivation.PublishedInputs inputs) {
        return new ArtifactStore() {
            @Override public Optional<String> managedDefaultSourceId() { return inputs.managedSource(); }
            @Override public Optional<Resource> get(String id) { return Optional.ofNullable(inputs.definitions().get(id)); }
            @Override public List<Resource> list() { return List.copyOf(inputs.definitions().values()); }
            @Override public void saveAll(List<Resource> resources) { throw new UnsupportedOperationException(); }
        };
    }

    /** Keep publication's derivation local until all changes can share the original write fence. */
    void recordPublishedModels(String pipelineId, io.tapstate.control.core.SchemaDerivation.PublishedInputs inputs,
            io.tapstate.spi.store.DerivedSchemaStore records) {
        ArtifactStore captured = capturedDefinitions(inputs);
        var pending = new LinkedHashMap<String, io.tapstate.spi.store.DerivedSchema>();
        var changes = new ArrayList<io.tapstate.spi.store.DerivedSchemaStore.Change>();
        io.tapstate.spi.store.DerivedSchemaStore staged = new io.tapstate.spi.store.DerivedSchemaStore() {
            @Override public Optional<io.tapstate.spi.store.DerivedSchema> latest(String pipeline, String step) {
                var value = pending.get(step);
                return value == null ? records.latest(pipeline, step) : Optional.of(value);
            }
            @Override public Map<String, io.tapstate.spi.store.DerivedSchema> latestMany(String pipeline, Set<String> steps) {
                var result = new LinkedHashMap<String, io.tapstate.spi.store.DerivedSchema>();
                var missing = new LinkedHashSet<String>();
                for (String step : steps) {
                    var value = pending.get(step);
                    if (value == null) missing.add(step);
                    else result.put(step, value);
                }
                if (!missing.isEmpty()) result.putAll(records.latestMany(pipeline, missing));
                return result;
            }
            @Override public void record(String pipeline, String step, Map<String, String> columns,
                    String statement, String from, String by) {
                var value = new io.tapstate.spi.store.DerivedSchema(0, columns, statement, from, by);
                changes.add(new Change(step, value));
                pending.put(step, value);
            }
            @Override public void pin(String pipeline, String step, long version) { throw new UnsupportedOperationException(); }
            @Override public Optional<io.tapstate.spi.store.DerivedSchema> pinned(String pipeline, String step) { throw new UnsupportedOperationException(); }
            @Override public void delete(String pipeline) { throw new UnsupportedOperationException(); }
        };
        var deriving = new StoreBackedDagSource(storePort, sinkWriterBinder, nestSettings, storeReachability,
                sourcePlacement, captured, requireMarkedStore, members, parallelismBudget, staged,
                source -> SourceDiscovery.matched(inputs.models().getOrDefault(source.id(), Optional.empty()), source));
        var pipeline = PipelineInlining.inline(StoredArtifacts.requirePipeline(captured, pipelineId), captured);
        var scripts = deriving.copySourceSchemas(pipeline);
        deriving.refreshStepSchemas(pipeline, scripts);
        records.recordMany(pipelineId, changes);
    }

    /**
     * What each of this pipeline's nodes works out today, keyed the way the record is keyed: source
     * nodes under the qualified table id, steps under their own. Read-only - nothing here records, which
     * is what lets the read face ask the same question as the assembly without writing an answer to it.
     */
    Map<String, NodeColumns> derivedNodesOf(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        Map<String, SourceVertex> sourceVertices = sourceVertices(pipeline);
        Map<String, NodeColumns> steps = deriveSteps(pipeline, sourceVertices,
                compiledJoins(pipeline, sourceTablesByName(sourceVertices)), this::discoveredColumns).columns();
        Map<String, NodeColumns> nodes = new LinkedHashMap<>();
        for (SourceVertex vertex : sourceVertices.values()) {
            NodeColumns columns = discoveredColumns(vertex);
            if (columns != null) {
                nodes.put(SourceSchemaCopy.nodeId(vertex.sourceId(), vertex.table()), columns);
            }
        }
        // In the order the pipeline declares them, which is the order the face promises - the walk
        // above resolves them in whatever order their inputs came ready.
        for (Step step : pipeline.transforms() == null ? List.<Step>of() : pipeline.transforms()) {
            NodeColumns columns = steps.get(step.id());
            if (columns != null) {
                nodes.put(step.id(), columns);
            }
        }
        if (pipeline.view() instanceof ViewBlock.Inline view && steps.get(view.id()) != null) {
            nodes.put(view.id(), steps.get(view.id()));
        }
        return nodes;
    }

    /**
     * What one source table holds in the world right now, rather than what this pipeline copied of it.
     *
     * <p>The distinction is the whole of the read face: a report answering from the copy would compare
     * the copy with itself and agree every time, which is the one answer that must not be produced by
     * a source having moved.
     */
    private NodeColumns discoveredColumns(SourceVertex vertex) {
        SourceTable table = tableForVertex(vertex);
        return table == null ? null : NodeColumns.known(SourceSchemaCopy.columnsOf(table));
    }

    /** What every node of a pipeline derives, and how the ones this walk worked out were reached. */
    private record StepDerivations(Map<String, NodeColumns> columns, Map<String, Recordable> recordable,
            NodeModelDerivation.Result result) {
    }

    /**
     * One node's derivation as the record needs it: what reached it, what the author wrote, and whether
     * the columns are what this node produces or only what reached it.
     */
    private record Recordable(Map<String, NodeColumns> inputs, Object authored, boolean carried) {
    }

    /**
     * Records what the walk above worked out, answering the step ids that got a record. Separate from
     * the walk because the read face runs the same walk and must write nothing.
     */
    private List<String> recordStepSchemas(String pipelineId, StepDerivations derived) {
        return recordStepSchemas(pipelineId, derived, stepSchemaRecord);
    }

    private List<String> recordStepSchemas(String pipelineId, StepDerivations derived, StepSchemaRecord recorder) {
        List<String> recorded = new ArrayList<>();
        derived.recordable().forEach((nodeId, node) -> {
            if (recorder.record(pipelineId, nodeId, derived.columns().get(nodeId),
                    node.inputs(), node.authored(), node.carried())) {
                recorded.add(nodeId);
            }
        });
        return recorded;
    }

    /**
     * What reaches one step, keyed by the reference the author wrote it under, or null while any of
     * those references cannot be answered yet.
     *
     * <p><b>Keyed by the reference rather than by what it resolves to</b>, because a nest names its root
     * by that reference and has to find it here. One reference resolving to several source tables - a
     * multi-table source, a regex - arrives as their merge, which is what a node reading that reference
     * receives.
     *
     * <p>A nest whose root is not among these keys is left unrecorded rather than derived: this walk
     * only writes down what the assembly already works out, and a recorder is not the thing that should
     * refuse an assembly that otherwise builds.
     */
    /** The authored reference names the input used by Nest and Aggregate rules. */
    private static String referenceOf(FromRef ref) {
        return ref instanceof FromRef.Literal literal ? literal.ref() : ((FromRef.Regex) ref).pattern();
    }

    /** This pipeline's own copy of one source table's model, as a node's columns. */
    private NodeColumns copiedColumns(String pipelineId, SourceVertex vertex) {
        return copiedColumns(pipelineId, vertex, modelRecords);
    }

    private NodeColumns copiedColumns(String pipelineId, SourceVertex vertex, io.tapstate.spi.store.DerivedSchemaStore records) {
        return records
                .latest(pipelineId, SourceSchemaCopy.nodeId(vertex.sourceId(), vertex.table()))
                .map(recorded -> NodeColumns.known(recorded.schema()))
                .orElse(null);
    }

    /** Holds one assembly's derivations until the original claim can record and pin them. */
    private static final class StartModels implements io.tapstate.spi.store.DerivedSchemaStore {
        private final Map<String, io.tapstate.spi.store.DerivedSchema> values;
        private final List<Change> changes = new ArrayList<>();

        StartModels(Map<String, io.tapstate.spi.store.DerivedSchema> captured) {
            values = new LinkedHashMap<>(captured);
        }

        @Override public Optional<io.tapstate.spi.store.DerivedSchema> latest(String pipeline, String step) {
            return Optional.ofNullable(values.get(step));
        }
        @Override public void record(String pipeline, String step, Map<String, String> columns,
                String statement, String from, String by) {
            var previous = values.get(step);
            var selected = previous != null && previous.schema().equals(columns) ? previous.schema() : columns;
            var model = new io.tapstate.spi.store.DerivedSchema(0, selected, statement, from, by);
            values.put(step, model);
            changes.add(new Change(step, model));
        }
        @Override public void pin(String pipeline, String step, long version) { throw new UnsupportedOperationException(); }
        @Override public Optional<io.tapstate.spi.store.DerivedSchema> pinned(String pipeline, String step) { throw new UnsupportedOperationException(); }
        @Override public void delete(String pipeline) { throw new UnsupportedOperationException(); }
    }

    /**
     * One published stream's target: the columns the pipeline produces, in that order, each carrying
     * what the source declared for it and nothing where the source has no such column.
     *
     * <p>The portable type follows the produced model and is translated by the target connector.
     * Source spelling is diagnostic when that portable type is present; a changed column does not
     * inherit its old spelling as a fallback when no element type is known.
     *
     *
     * <p>The key starts as the table's complete key in its declared order, with key columns leading
     * because that is the order the sink matches an upsert in. If a projection drops or replaces any
     * component, output identity is unresolved: a surviving subset cannot uniquely identify rows from
     * a composite-key source, so the target table is published without a key. Keyed writes can then
     * refuse it.
     *
     * <p><b>The table's own key is the default and no longer the whole rule</b>, because a node that
     * expands a list emits several rows carrying one parent's key, and what tells them apart is a
     * column that table never had - so no answer read off the source's key can reach it, and the
     * table would be published keyed on the parent alone. An upsert target answers that by keeping
     * the last of each parent's expanded rows and losing the rest, filling the table, reporting
     * nothing, and reading exactly like a step that never ran. So the columns each node says it adds
     * are appended here, after the table's own and in the order the nodes added them. Source origins
     * follow pure renames so identity survives a new column name, with or without an expansion.
     * Replacement values have no source identity. If a projection copies a source column into several
     * aliases, its last alias identifies the parent, matching the key passed to the expansion port.
     */
    static TargetTable publishedAs(TargetTable base, NodeColumns produced, NodeColumns atTheSource) {
        Map<String, TargetField> declared = new LinkedHashMap<>();
        base.fields().forEach(field -> declared.put(field.name(), field));
        List<TargetField> fields = new ArrayList<>(produced.columns().size());
        List<String> key = new ArrayList<>();
        Map<String, String> parentNames = new LinkedHashMap<>();
        produced.origins().forEach((output, origin) -> parentNames.put(origin, output));
        for (String column : produced.columns().keySet()) {
            TargetField carried = declared.get(column);
            fields.add(publishedField(column, carried, produced, atTheSource));
        }
        for (TargetField field : base.fields()) {
            if (field.primaryKey() && parentNames.containsKey(field.name())) {
                key.add(parentNames.get(field.name()));
            }
        }
        for (String added : produced.key()) {
            // Once each. A node whose added column happens to be one of the table's own key columns
            // would otherwise name it twice, and the model is built by walking the key in order -
            // so the target comes out carrying that column twice, which is a table no store creates.
            if (!key.contains(added)) {
                key.add(added);
            }
        }
        if (produced.keyCandidates().stream().anyMatch(Set::isEmpty)
                || base.fields().stream().filter(TargetField::primaryKey)
                .anyMatch(field -> !parentNames.containsKey(field.name()))) {
            // Element locators distinguish siblings only while the complete parent key survives,
            // so clearing the key leaves an unresolved output identity that preview refuses and sync
            // publishes without a declared key.
            key.clear();
        }
        return TargetModelResolver.keyedOn(
                new TargetTable(base.name(), fields, base.indexes().stream()
                        .filter(index -> produced.columns().keySet().containsAll(index.fields()))
                        // Expansion repeats parent values; source uniqueness no longer identifies output rows.
                        // A same-named computed value likewise cannot inherit source uniqueness.
                        .filter(index -> !index.unique() || (!produced.expanded()
                                && produced.unchangedFields().containsAll(index.fields())))
                        .toList(), produced.expanded() && !produced.unwindSourceIdFields().isEmpty()
                                ? new io.tapstate.spi.sink.UnwindIdentity(
                                        key.stream().filter(column -> !produced.key().contains(column)).toList(),
                                        produced.unwindSourceIdFields()) : null), key);
    }

    private static TargetField publishedField(String column, TargetField carried,
            NodeColumns produced, NodeColumns atTheSource) {
        var inferred = JoinSchemaDrift.typeOf(produced.columns().get(column));
        var number = produced.numericTypes().get(column);
        boolean needsDecimalDeclaration = inferred == TapstateType.DECIMAL && number == null;
        // A decimal without a descriptor can reuse an older source spelling only while the value
        // is unchanged. A computed value with the same name has no declared source range.
        boolean spellingStillHolds = carried != null && !retyped(column, produced, atTheSource)
                && (!needsDecimalDeclaration || produced.unchangedFields().contains(column));
        String spelling = spellingStillHolds ? carried.type() : null;
        if (needsDecimalDeclaration) {
            spelling = produced.legacyDecimalDeclarations().getOrDefault(column, spelling);
        }
        return new TargetField(column, spelling, false, inferred, number, produced.stringTypes().get(column));
    }

    /**
     * Whether a column still carrying the source's name has stopped holding what the source declared.
     * Types only, and only where both sides can be read - see {@link #publishedAs}.
     */
    private static boolean retyped(String column, NodeColumns produced, NodeColumns atTheSource) {
        if (atTheSource == null || !atTheSource.known()) {
            return false;
        }
        String declared = atTheSource.columns().get(column);
        String worked = produced.columns().get(column);
        return declared != null && worked != null
                && JoinSchemaDrift.typeOf(declared) != JoinSchemaDrift.typeOf(worked);
    }

    /** The legacy private mirror has one result per fact. Replica and draft models use
     * the projected combination key and never add a hidden source column. */
    private TargetTable joinTarget(CompiledJoin compiled, Map<String, TargetTable> bySourceTable, boolean replica) {
        var plan = compiled.plan();
        String factTable = compiled.factTable();
        List<String> key = replica ? compiled.evidence().identities().stream()
                .filter(candidate -> candidate.unavailable() == null)
                .map(candidate -> candidate.outputNames().stream().map(List::getFirst).toList())
                .findFirst().orElse(List.of()) : publishedFactKey(compiled);
        List<TargetField> fields = new ArrayList<>();
        for (String name : key) {
            fields.add(joinField(compiled, name, true, bySourceTable));
        }
        for (io.tapstate.core.sql.OutputField field : plan.outputFields()) {
            if (!key.contains(field.name())) {
                fields.add(joinField(compiled, field.name(), false, bySourceTable));
            }
        }
        List<TargetIndex> indexes = key.isEmpty() ? List.of() : List.of(new TargetIndex(key, true));
        return new TargetTable(factTable, fields, indexes);
    }

    /**
     * The fact key under the names the projection publishes it by, or empty where it does not publish
     * all of it.
     *
     * <p><b>Empty rather than partial.</b> A key one column short still looks like a key and still
     * matches writes to rows, so it merges rows the query says are distinct - the same silent failure
     * as no key at all, wearing a key's clothes. Whether an empty one is allowed to reach a sink is
     * decided by what that sink does with it, which is not known here.
     */
    private static List<String> publishedFactKey(CompiledJoin compiled) {
        String factName = compiled.plan().factSource().name();
        List<String> key = new ArrayList<>();
        for (String column : compiled.factKeyColumns()) {
            String published = compiled.plan().publishedAs(factName, column);
            if (published == null) {
                return List.of();
            }
            key.add(published);
        }
        return key;
    }

    /** The first fact key column the projection does not publish, or null where it publishes them all. */
    private static String unpublishedFactKeyColumn(CompiledJoin compiled) {
        String factName = compiled.plan().factSource().name();
        for (String column : compiled.factKeyColumns()) {
            if (compiled.plan().publishedAs(factName, column) == null) {
                return column;
            }
        }
        return null;
    }

    /**
     * Refuses a join whose projection does not publish its driving table's key - but only where
     * something actually matches a write to an existing row on that key.
     *
     * <p><b>An append is not judged, and that is the whole reason this is not decided where the target
     * is built.</b> Append never matches a write to an existing row, so it has no use for a key at
     * all; refusing one for want of a key would refuse a pipeline that is not broken. This is the same
     * reading the source-side key rule takes, and the two must not disagree about what a keyless write
     * means. Measured while this was still unconditional: a join feeding an append-mode sync was
     * refused by name for a key it never needed.
     *
     * <p>Read across the whole serve block rather than per element, the way the source-side rule reads
     * it: one keyed write anywhere in it is enough, because every element is fed by the same streams.
     * A view is not judged here - it declares its own key and its own gate compares that key against
     * what feeds it.
     */
    private static void requireFactKeyPublishedWhereAWriteMatchesOnIt(
            PipelineResource pipeline, Map<String, CompiledJoin> compiledJoins,
            Set<String> serveStreams) {
        if (!matchesOnAKey(pipeline)) {
            return;
        }
        for (String stream : serveStreams) {
            CompiledJoin compiled = compiledJoins.get(stream);
            if (compiled == null) {
                continue;
            }
            String missing = unpublishedFactKeyColumn(compiled);
            if (missing != null) {
                throw new TapstateException(ActuationError.JOIN_OUTPUT_KEY_NOT_PUBLISHED,
                        Map.of("step", stream, "table", compiled.factTable(), "column", missing),
                        null);
            }
        }
    }

    /**
     * Refuses a stream whose source or assembly declares a key but whose published target has none, where
     * something matches a write to an existing row on that key.
     *
     * <p>Identity that went away is what is refused, not identity that never existed: a source with
     * no declared key has lost nothing and is left alone. A view is not judged here either - it
     * declares its own key and its own gate compares that key against what feeds it. Append never
     * matches a write to an existing row, so it is not judged at all.
     */
    private static void requirePublishedIdentityWhereAWriteMatchesOnIt(
            PipelineResource pipeline, Map<String, TargetTable> bySourceTable,
            Map<String, TargetTable> assembled, Map<String, TargetTable> published,
            Set<String> streams, Set<String> landing, Map<String, String> sourceIdByTable) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) {
            return;
        }
        List<String> lostIdentityStreams = new ArrayList<>();
        for (String stream : streams) {
            TargetTable base = assembled.getOrDefault(stream, bySourceTable.get(stream));
            TargetTable target = published.get(stream);
            if (base != null && target != null
                    && base.fields().stream().anyMatch(TargetField::primaryKey)
                    && target.fields().stream().noneMatch(TargetField::primaryKey)) {
                lostIdentityStreams.add(stream);
            }
        }
        if (lostIdentityStreams.isEmpty()) {
            return;
        }
        for (SyncElement sync : serve.sync()) {
            if (sync.writeMode() != null
                    && sync.writeMode() != io.tapstate.core.model.WriteMode.UPSERT) {
                continue;
            }
            Map<String, TargetTable> effective =
                    TargetModelResolver.syncTargets(published, landing, sync, sourceIdByTable);
            for (String stream : lostIdentityStreams) {
                TargetTable target = effective.getOrDefault(stream, published.get(stream));
                if (target != null && target.writeKey().isEmpty()) {
                    throw new TapstateException(ActuationError.SYNC_OUTPUT_IDENTITY_UNRESOLVED,
                            Map.of("pipeline", pipeline.id(), "stream", stream), null);
                }
            }
        }
    }

    /** Whether any sync element of the serve block matches a write to an existing row on a key. */
    private static boolean matchesOnAKey(PipelineResource pipeline) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) {
            return false;
        }
        for (SyncElement sync : serve.sync()) {
            if (sync.writeMode() == null
                    || sync.writeMode() == io.tapstate.core.model.WriteMode.UPSERT) {
                return true;
            }
        }
        return false;
    }


    /** Carries source metadata through a column alias; computed output keeps its unresolved type. */
    private static TargetField joinField(CompiledJoin compiled, String output, boolean primaryKey,
            Map<String, TargetTable> bySourceTable) {
        for (io.tapstate.core.sql.OutputField field : compiled.plan().outputFields()) {
            if (!field.name().equals(output)) {
                continue;
            }
            if (!(field.from() instanceof io.tapstate.core.sql.Expr.Column reference)) {
                return field.type() == io.tapstate.core.common.TapstateType.DECIMAL
                        ? new TargetField(output, null, primaryKey, field.type())
                        : new TargetField(output, null, primaryKey);
            }
            TargetTable source =
                    bySourceTable.get(compiled.tableByName().get(reference.ref().source()));
            if (source == null) {
                return new TargetField(output, null, primaryKey);
            }
            for (TargetField candidate : source.fields()) {
                if (candidate.name().equals(reference.ref().column())) {
                    return new TargetField(output, candidate.type(), primaryKey, candidate.inferredType(), candidate.numericType(), candidate.stringType());
                }
            }
            return new TargetField(output, null, primaryKey);
        }
        return new TargetField(output, null, primaryKey);
    }

    private static Map<String, List<String>> sourceKeysById(Map<String, SourceVertex> sourceVertices) {
        Map<String, List<String>> keys = new LinkedHashMap<>();
        for (Map.Entry<String, SourceVertex> entry : sourceVertices.entrySet()) {
            keys.computeIfAbsent(entry.getValue().sourceId(), ignored -> new java.util.ArrayList<>())
                    .add(entry.getKey());
        }
        return keys;
    }

    /**
     * The sink-ack wiring that closes the durable frontier: as a sink confirms writes it advances the
     * pipeline consumer's durable sink-acked position through this. The sink knows a chain only by the
     * {@code src} stream name (a table at L1), so this carries a table-to-chain map resolved from every
     * source the pipeline reads. The map is built here, on the assembly side; only serializable
     * coordinates ship.
     */
    private SinkAckFactory sinkAckFactory(PipelineResource pipeline, String pipelineId, ExecutionFence fence) {
        // A snapshot-only read deliberately has no durable change-chain position. Its order exists for
        // stateful processing, not as a position a later tail can resume from, so settling it must not
        // manufacture a chain acknowledgement or ask for a cdc seam that cannot exist.
        if (readModeOf(pipeline) == ReadMode.SNAPSHOT_ONLY) {
            return SinkAckFactory.NONE;
        }
        return new StoreBackedSinkAckFactory(progressByTable(pipeline), pipelineId, runIdOf(fence));
    }

    /**
     * The name this run's writers report their progress under. A fenced run is named by its execution
     * generation, which every submission moves; a single-member run has no generation and takes a name of
     * its own, so no two starts ever share one and a writer of an earlier start lands nothing in a later one.
     */
    static String runIdOf(ExecutionFence fence) {
        return fence != null ? "g" + fence.executionGeneration() : "local-" + UUID.randomUUID();
    }

    /**
     * The mining chain behind each table the pipeline's sources read. Both directions of the durable
     * frontier are keyed by it - the sink writes its confirmed position under it, and an operator upstream
     * reads that position back - so both are resolved the same way, from the same source resolution the
     * source vertex itself is built from.
     */
    private Map<String, StoreBackedSinkAckFactory.SourceProgress> progressByTable(PipelineResource pipeline) {
        Map<String, StoreBackedSinkAckFactory.SourceProgress> progress = new LinkedHashMap<>();
        for (SourceVertex vertex : sourceVertices(pipeline).values()) {
            boolean direct = pipeline.sources().stream().anyMatch(ref ->
                    ref.binding().equals(vertex.sourceId())
                            && ref instanceof io.tapstate.core.model.SourceRef.Spec spec && !spec.srs());
            progress.put(vertex.stream(), new StoreBackedSinkAckFactory.SourceProgress(
                    vertex.resolution().chainId().value(), vertex.consumerId(),
                    direct ? ConsumerProgressKind.DIRECT_SOURCE : ConsumerProgressKind.SRS,
                    vertex.stream().equals(vertex.table()) ? null : vertex.table()));
        }
        return progress;
    }

    record StoppedNestTable(TargetTable target, SinkPreparationStore.Input preparation) {}

    record StoppedNestCandidate(Map<String, StoppedNestTable> tables, List<NestBinding.OutputTarget> outputs,
            boolean inferred) {}

    StoppedNestCandidate stoppedNestCandidate(StoppedNestOutputs plan, SourceModelSnapshot models,
            PipelineResource candidate) {
        requireSelectionOnly(StoredArtifacts.requirePipeline(artifacts(), plan.scope().pipelineId()), candidate);
        var inputs = DraftModelInputs.forStart(artifacts(), models::modelForBinding);
        var source = forModelInputs(artifacts(), inputs);
        var expanded = PipelineInlining.inline(candidate, artifacts());
        boolean inferred = ((ServeBlock.Inline) expanded.serve()).sync().stream().noneMatch(SyncElement::hasMatchFields);
        var verified = validateMatchFields(candidate, artifacts(), inputs, List.of(), inferred);
        var owners = sourceIdByTable(expanded, source.sourceVertices(expanded));
        verified = source.retainedNestModel(expanded, verified, plan.preparations());
        var tables = stoppedNestTables(plan.scope(), expanded, plan.step(), verified, owners, inferred);
        tables = new LinkedHashMap<>(tables);
        for (var previous : plan.preparations()) {
            var node = previous.key().nodeId();
            var table = tables.get(node);
            var original = plan.physicalModels().get(previous.key());
            if (table == null || original == null || !original.name().equals(table.target().name())) {
                throw ThreeLayerStorePort.refused();
            }
            var logicalKey = table.target().writeKey();
            if (!hasPhysicalFields(original, logicalKey) || inferred && !physicalPrimaryKey(original).equals(logicalKey)) {
                throw unverifiedSelection(expanded.id(), node, original.name());
            }
            var target = withPhysicalModel(table.target(), original);
            var current = table.preparation();
            var preparation = new SinkPreparationStore.Input(current.key(), physicalModelHash(target),
                    current.policy(), current.fullLoad(), current.matchFields(), current.matchOriginHash());
            requireRekey(previous, preparation);
            tables.put(node, new StoppedNestTable(target, preparation));
        }
        if (tables.size() != plan.preparations().size()) throw ThreeLayerStorePort.refused();
        var compiled = bindNestOutputs(plan.coordinates().compiledNests(), verified, expanded,
                owners, ignored -> List.of(), Map.of(), false).get(plan.step());
        return new StoppedNestCandidate(Map.copyOf(tables), compiled.outputs(), inferred);
    }

    // Rebuild the same physical preparation that the writer would open. Snapshot mode belongs
    // to the generation even on resume, when the original READY receipt suppresses another clear.
    private static Map<String, StoppedNestTable> stoppedNestTables(io.tapstate.spi.store.PipelineIntentScope scope,
            PipelineResource pipeline, String step, VerifiedMatchPlan verified, Map<String, String> owners, boolean inferred) {
        for (var entry : verified.keys().entrySet()) {
            if (!entry.getValue().unique()) {
                throw unverifiedSelection(scope.pipelineId(), entry.getKey().node(), entry.getKey().table());
            }
        }
        var tables = new LinkedHashMap<String, StoppedNestTable>();
        for (var sync : ((ServeBlock.Inline) pipeline.serve()).sync()) {
            var node = syncNodeId(sync);
            var resolved = TargetModelResolver.syncTargets(verified.streams(), verified.streams().keySet(), sync, owners);
            var original = resolved.get(step);
            if (inferred && original != null) {
                var selected = verified.keys().get(new MatchTarget(node, original.name()));
                if (selected != null && !selected.fields().equals(original.writeKey())) {
                    throw unverifiedSelection(scope.pipelineId(), node, original.name());
                }
            }
            var target = verified.bind(node, resolved).get(step);
            if (target == null || target.matchOriginHash() == null || target.unwindIdentity() != null) {
                throw ThreeLayerStorePort.refused();
            }
            // Compare both keys against the full unique-index catalog, including target-only indexes.
            // Only the writer receipt omits the selection and origin for an inferred-only pipeline.
            var input = stoppedInput(scope, pipeline, sync, inferred ? resolved.get(step) : target);
            if (tables.put(node, new StoppedNestTable(target, input)) != null) throw ThreeLayerStorePort.refused();
        }
        if (tables.size() != verified.keys().size()) throw ThreeLayerStorePort.refused();
        return Map.copyOf(tables);
    }

    private static boolean isNonUniqueSelection(TargetTable target) {
        return target.matchFields() != null && !target.uniqueMatchKey();
    }

    private static SinkPreparationStore.Input stoppedInput(io.tapstate.spi.store.PipelineIntentScope scope,
            PipelineResource pipeline, SyncElement sync, TargetTable target) {
        return io.tapstate.adapters.pdk.PdkSinkPreparations.input(scope,
                new PipelineNode(pipeline.id(), syncNodeId(sync)), PipelineNode.Purpose.SYNC, onFullLoad(sync.onFullLoad()),
                readModeOf(pipeline) != ReadMode.CDC_ONLY, target);
    }

    private static void requireRekey(SinkPreparationStore.Input previous, SinkPreparationStore.Input next) {
        var key = previous.key();
        if (next == null || !new SinkPreparationStore.Input(key, previous.modelHash(), previous.policy(),
                previous.fullLoad(), next.matchFields(), next.matchOriginHash()).equals(next)) {
            throw unverifiedSelection(key.scope().pipelineId(), key.nodeId(), key.target());
        }
    }

    private static void requireSelectionOnly(PipelineResource original, PipelineResource candidate) {
        if (!CanonicalHash.of(withoutMatchFields(original)).equals(CanonicalHash.of(withoutMatchFields(candidate)))) {
            throw ThreeLayerStorePort.refused();
        }
    }

    /** Reconstruct all ordinary writers, including unselected tables whose key is still inferred. */
    record StoppedSyncPlan(List<SinkPreparationStore.Input> preparations, List<StoppedSyncRows> streams) {}
    private record OrdinaryTarget(String stream, TargetTable target, SinkPreparationStore.Input input) {}

    StoppedSyncPlan stoppedSyncPlan(io.tapstate.spi.store.PipelineIntentScope scope,
            SourceModelSnapshot models, List<SinkPreparationStore.Input> retained, PipelineResource candidate) {
        var original = StoredArtifacts.requirePipeline(artifacts(), scope.pipelineId());
        requireSelectionOnly(original, candidate);
        var inputs = DraftModelInputs.forStart(artifacts(), models::modelForBinding);
        var source = forModelInputs(artifacts(), inputs);
        var expanded = PipelineInlining.inline(original, artifacts());
        if (startsWithNest(expanded) || !(expanded.serve() instanceof ServeBlock.Inline serve)
                || !supportsSelectedKeys(expanded, serve) || retained.isEmpty()) throw ThreeLayerStorePort.refused();
        var vertices = source.sourceVertices(expanded);
        var tables = source.sourceTargets(vertices);
        var owners = sourceIdByTable(expanded, vertices);
        var before = source.ordinaryPreparations(scope, expanded, inputs, vertices, tables, owners);
        var after = source.ordinaryPreparations(scope, PipelineInlining.inline(candidate, artifacts()), inputs, vertices, tables, owners);
        var result = new ArrayList<SinkPreparationStore.Input>();
        var destinations = new LinkedHashMap<String, List<StoppedSyncTargets.Destination>>();
        for (var previous : retained) {
            var key = previous.key();
            var old = before.remove(key);
            var next = after.remove(key);
            if (old == null || !previous.equals(old.input()) || next == null || !old.stream().equals(next.stream())) {
                throw unverifiedSelection(scope.pipelineId(), key.nodeId(), key.target());
            }
            if (isNonUniqueSelection(old.target()) || isNonUniqueSelection(next.target())) {
                throw unverifiedSelection(scope.pipelineId(), key.nodeId(), key.target());
            }
            requireRekey(previous, next.input());
            result.add(next.input());
            var conflicts = new LinkedHashSet<>(keyColumnsOf(old.target()));
            conflicts.addAll(SourceMoveColumns.writeConflictColumns(old.target()));
            var identity = new StoppedKeyPairs.Identity(key.nodeId(), key.target(), old.target().writeKey(), List.copyOf(conflicts));
            destinations.computeIfAbsent(old.stream(), ignored -> new ArrayList<>())
                    .add(new StoppedSyncTargets.Destination(identity, next.target()));
        }
        if (!before.isEmpty() || !after.isEmpty()) throw ThreeLayerStorePort.refused();
        var graph = new StreamGraph(expanded, vertices, source.sourceKeyByTable(vertices),
                sourceKeysById(vertices), stepIds(expanded));
        var streams = new ArrayList<StoppedSyncRows>();
        collectStoppedRoutes(graph, serve.from(), new ArrayList<>(), destinations, streams);
        if (!destinations.isEmpty()) throw ThreeLayerStorePort.refused();
        return new StoppedSyncPlan(List.copyOf(result), List.copyOf(streams));
    }

    private static void collectStoppedRoutes(StreamGraph graph, FromClause from, List<Step> downstream,
            Map<String, List<StoppedSyncTargets.Destination>> destinations, List<StoppedSyncRows> streams) {
        for (var ref : refsOf(from)) {
            var producers = graph.upstreamsOf(ref);
            if (producers.isEmpty()) throw ThreeLayerStorePort.refused();
            for (var key : producers) {
                var vertex = graph.vertices().get(key);
                if (vertex != null) {
                    var outputs = destinations.remove(vertex.stream());
                    if (outputs == null) throw ThreeLayerStorePort.refused();
                    var config = vertex.resolution().config().forStreams(List.of(vertex.table()));
                    streams.add(new StoppedSyncRows(vertex.stream(), vertex.sourceId(), config, List.copyOf(downstream.reversed()), List.copyOf(outputs)));
                    continue;
                }
                if (!(stepOf(graph.pipeline(), key) instanceof Step.Inline step)
                        || !replayableRowOutput(step.body()) || downstream.contains(step)) throw ThreeLayerStorePort.refused();
                downstream.add(step);
                collectStoppedRoutes(graph, step.from(), downstream, destinations, streams);
                downstream.removeLast();
            }
        }
    }

    private Map<SinkPreparationStore.Key, OrdinaryTarget> ordinaryPreparations(
            io.tapstate.spi.store.PipelineIntentScope scope, PipelineResource pipeline, DraftModelInputs inputs,
            Map<String, SourceVertex> vertices, Map<String, TargetTable> tables, Map<String, String> owners) {
        var verified = validateMatchFields(pipeline, artifacts(), inputs, List.of());
        var serve = (ServeBlock.Inline) pipeline.serve();
        var terminal = terminalTargets(pipeline.id(), pipeline, serve.from(), tables, Map.of(), vertices,
                this::discoveredColumns, verified.streams());
        var result = new LinkedHashMap<SinkPreparationStore.Key, OrdinaryTarget>();
        for (var sync : serve.sync()) {
            var resolved = TargetModelResolver.syncTargets(terminal.targets(), terminal.landing(), sync, owners);
            for (var binding : verified.bind(syncNodeId(sync), resolved).entrySet()) {
                var target = binding.getValue();
                var input = stoppedInput(scope, pipeline, sync, target);
                if (target.writeKey().isEmpty() || result.put(input.key(), new OrdinaryTarget(binding.getKey(), target, input)) != null) {
                    throw unverifiedSelection(pipeline.id(), syncNodeId(sync), target.name());
                }
            }
        }
        return result;
    }

    /** CONFIG can already contain the edit. Recover only the old selection, then prove the entire definition. */
    static PipelineResource retainedMatchDefinition(PipelineResource saved, SinkPreparationStore.StoppedBatch batch) {
        var restored = retainedMatchDefinitionOrNull(saved, batch);
        if (restored == null) throw ThreeLayerStorePort.refused();
        return restored;
    }

    /**
     * Reconstructs the exact pre-edit definition when only {@code match_fields} changed relative to
     * {@code batch.authoring().pipelineHash()}, or returns {@code null} when other authoring parts changed.
     */
    static PipelineResource retainedMatchDefinitionOrNull(PipelineResource saved, SinkPreparationStore.StoppedBatch batch) {
        String originalHash = batch.authoring().pipelineHash();
        if (originalHash.equals(CanonicalHash.of(saved))) return saved;
        if (!(saved.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) return null;
        var layouts = new HashMap<String, SinkPreparationStore.MatchLayout>();
        for (var entry : batch.layout()) {
            if (layouts.put(entry.node(), entry) != null) return null;
        }
        var byNode = new HashMap<String, Map<String, List<String>>>();
        for (var receipt : batch.receipts()) {
            var key = receipt.input().key();
            if (key.purpose() != PipelineNode.Purpose.SYNC || !key.scope().pipelineId().equals(saved.id())) {
                return null;
            }
            var tables = byNode.computeIfAbsent(key.nodeId(), ignored -> new HashMap<>());
            if (tables.put(key.target(), receipt.input().matchFields()) != null) return null;
        }
        var writers = new ArrayList<SyncElement>();
        for (var writer : serve.sync()) {
            MatchFieldsRules.validateElement(writer, syncNodeId(writer));
            var stripped = new SyncElement(writer.id(), writer.source(), writer.writeMode(), writer.rename(),
                    writer.ddl(), writer.onFullLoad(), writer.execution(), null, null, writer.createMatchIndex());
            var node = syncNodeId(stripped);
            var layout = layouts.remove(node);
            if (layout == null) {
                writers.add(stripped);
                continue;
            }
            var tables = byNode.get(node);
            if (tables == null) return null;
            var overrides = new LinkedHashMap<String, List<String>>();
            for (var table : layout.overrides()) {
                var fields = tables.get(table);
                if (fields == null || fields.isEmpty()) return null;
                overrides.put(table, fields);
            }
            writers.add(new SyncElement(stripped.id(), stripped.source(), stripped.writeMode(), stripped.rename(),
                    stripped.ddl(), stripped.onFullLoad(), stripped.execution(),
                    layout.defaults().isEmpty() ? null : layout.defaults(),
                    overrides.isEmpty() ? null : overrides, stripped.createMatchIndex()));
        }
        var restored = new PipelineResource(saved.id(), saved.metadata(), saved.sources(), saved.transforms(),
                saved.view(), new ServeBlock.Inline(serve.id(), serve.from(), writers, serve.query(), serve.push()),
                saved.settings(), saved.experimental());
        if (!layouts.isEmpty() || !originalHash.equals(CanonicalHash.of(restored))) return null;
        return restored;
    }

    // Only inline writer selections may differ. Preserve routing, transforms, target connections and policies.
    private static PipelineResource withoutMatchFields(PipelineResource pipeline) {
        return replaceMatchFields(pipeline, java.util.function.UnaryOperator.identity());
    }

    private static PipelineResource replaceMatchFields(PipelineResource pipeline,
            java.util.function.UnaryOperator<SyncElement> restore) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) {
            throw ThreeLayerStorePort.refused();
        }
        var writers = new ArrayList<SyncElement>();
        for (var writer : serve.sync()) {
            MatchFieldsRules.validateElement(writer, syncNodeId(writer));
            writers.add(restore.apply(new SyncElement(writer.id(), writer.source(), writer.writeMode(), writer.rename(),
                    writer.ddl(), writer.onFullLoad(), writer.execution(), null, null, writer.createMatchIndex())));
        }
        var stripped = new ServeBlock.Inline(serve.id(), serve.from(), writers, serve.query(), serve.push());
        return new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(), pipeline.transforms(),
                pipeline.view(), stripped, pipeline.settings(), pipeline.experimental());
    }

    // Inferred writers may have prepared the original root model without the derived
    // embed columns. Select that model only if it reproduces every retained receipt.
    private VerifiedMatchPlan retainedNestModel(PipelineResource pipeline, VerifiedMatchPlan verified,
            List<SinkPreparationStore.Input> retained) {
        var step = pipeline.transforms().getFirst().id();
        var serve = (ServeBlock.Inline) pipeline.serve();
        var vertices = sourceVertices(pipeline);
        var owners = sourceIdByTable(pipeline, vertices);
        if (matchesNestModel(verified.streams().get(step), step, serve, owners, retained)) return verified;
        var sources = sourceTargets(vertices);
        var assembled = assembledTargets(pipeline, sources, vertices, Map.of());
        var original = terminalTargets(pipeline.id(), pipeline, serve.from(), sources, assembled, vertices,
                this::discoveredColumns, Map.of()).targets().get(step);
        if (!matchesNestModel(original, step, serve, owners, retained)) return verified;
        return new VerifiedMatchPlan(Map.of(step, original), verified.keys(), verified.sourceColumns(), verified.coordinated());
    }

    private static boolean matchesNestModel(TargetTable model, String step, ServeBlock.Inline serve,
            Map<String, String> owners, List<SinkPreparationStore.Input> retained) {
        if (model == null || retained.size() != serve.sync().size()) return false;
        for (var sync : serve.sync()) {
            var physical = TargetModelResolver.renameForStream(step, model, sync.rename(), owners);
            var hash = io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(physical);
            if (retained.stream().noneMatch(input -> input.key().nodeId().equals(syncNodeId(sync))
                    && input.key().target().equals(physical.name()) && input.modelHash().equals(hash))) return false;
        }
        return true;
    }

    // A stopped replica cannot reconstruct a previous value of a child-dependent expression.
    private static boolean rootOnlyProjection(PipelineResource pipeline, io.tapstate.runtime.engine.nest.NestTopology topology) {
        var embedded = new HashSet<String>();
        for (var slot : topology.slots()) {
            if (slot.path() == null || !slot.rollups().isEmpty()) return false;
            embedded.add(slot.path());
        }
        for (var step : pipeline.transforms().subList(1, pipeline.transforms().size())) {
            if (!(step instanceof Step.Inline inline)) return false;
            if (inline.body() instanceof TransformBody.Filter filter) {
                var inputs = RowExpressions.rowInputs(filter.expr());
                if (!inputs.supportsFilterReplay() || !java.util.Collections.disjoint(inputs.columns(), embedded)) return false;
            } else if (inline.body() instanceof TransformBody.MapProjection map) {
                for (var rule : map.fields().values()) {
                    if (rule instanceof FieldRule.Rename rename && embedded.contains(rename.sourceField())) return false;
                    if (rule instanceof FieldRule.Computed computed) {
                        var inputs = RowExpressions.rowInputs(computed.celExpr());
                        if (inputs.requiresOriginalContext() || !java.util.Collections.disjoint(inputs.columns(), embedded)) return false;
                    }
                }
            } else return false;
        }
        return true;
    }

    StoppedNestOutputs stoppedNestOutputs(io.tapstate.spi.store.PipelineIntentScope scope, PipelineResource pipeline,
            SourceModelSnapshot models, List<SinkPreparationStore.Input> targets, String database,
            StoppedWriterCoverage coverage) {
        if (!startsWithNest(pipeline) || !(pipeline.serve() instanceof ServeBlock.Inline serve)
                || serve.sync() == null || serve.sync().isEmpty() || !supportsSelectedKeys(pipeline, serve)
                || targets.size() != serve.sync().size()) throw ThreeLayerStorePort.refused();
        boolean inferred = serve.sync().stream().noneMatch(SyncElement::hasMatchFields);
        if (targets.stream().anyMatch(t -> !scope.equals(t.key().scope()) || inferred != t.matchFields().isEmpty()
                || inferred && t.matchOriginHash() != null)) {
            throw ThreeLayerStorePort.refused();
        }
        var inputs = DraftModelInputs.forStart(artifacts(), models::modelForBinding);
        var source = forModelInputs(artifacts(), inputs);
        var verified = source.validateMatchFields(pipeline, artifacts(), inputs, inferred ? List.of() : targets, inferred);
        verified = source.retainedNestModel(pipeline, verified, targets);
        var vertices = source.sourceVertices(pipeline);
        var tables = source.nestTablesByAlias(pipeline, sourceTablesByName(vertices));
        var coordinates = OperatorCoordinatePlan.compile(scope, pipeline, database, tables::get, Map.of(), nestSettings);
        var step = pipeline.transforms().getFirst().id();
        var owners = sourceIdByTable(pipeline, vertices);
        var remaining = new HashMap<>(stoppedNestTables(scope, pipeline, step, verified, owners, inferred));
        var physicalModels = new LinkedHashMap<SinkPreparationStore.Key, TargetTable>();
        var writerModels = source.inferredWriterModels(pipeline);
        for (var receipt : targets) {
            var key = receipt.key();
            var original = remaining.remove(key.nodeId());
            if (original == null) throw unverifiedSelection(pipeline.id(), key.nodeId(), key.target());
            var preparation = original.preparation();
            var physical = original.target();
            if (!preparation.equals(receipt)) {
                var inferredPhysical = writerModels.get(new MatchTarget(key.nodeId(), key.target()));
                if (inferredPhysical == null) throw unverifiedSelection(pipeline.id(), key.nodeId(), key.target());
                var alternate = new SinkPreparationStore.Input(preparation.key(), physicalModelHash(inferredPhysical),
                        preparation.policy(), preparation.fullLoad(), preparation.matchFields(), preparation.matchOriginHash());
                if (!alternate.equals(receipt)) throw unverifiedSelection(pipeline.id(), key.nodeId(), key.target());
                physical = inferredPhysical;
            }
            var auditedKey = original.target().writeKey();
            if (!hasPhysicalFields(physical, auditedKey) || inferred && !physicalPrimaryKey(physical).equals(auditedKey)) {
                throw unverifiedSelection(pipeline.id(), key.nodeId(), key.target());
            }
            physicalModels.put(key, physical);
        }
        var compiled = bindNestOutputs(coordinates.compiledNests(), verified, pipeline,
                owners, ignored -> List.of(), Map.of(), false).get(step);
        var confirmations = new LinkedHashMap<String, io.tapstate.core.event.ChainPosition>();
        for (var vertex : vertices.values()) {
            var position = coverage.confirmed(vertex.sourceId(), vertex.table());
            if (position == null || confirmations.put(vertex.stream(), position) != null) throw ThreeLayerStorePort.refused();
        }
        var chainsByAlias = new LinkedHashMap<String, String>();
        if (inferred) tables.forEach((alias, table) -> chainsByAlias.put(alias, table.name()));
        boolean rootOnly = rootOnlyProjection(pipeline, compiled.topology());
        var baseline = inferred ? new io.tapstate.runtime.engine.nest.NestOutputReplay.InferredCutoff(
                compiled, chainsByAlias, confirmations, rootOnly) : null;
        return new StoppedNestOutputs(scope, coordinates, step, compiled, Map.copyOf(confirmations),
                List.copyOf(targets), Map.copyOf(physicalModels), baseline, rootOnly);
    }

    private Map<MatchTarget, TargetTable> inferredWriterModels(PipelineResource pipeline) {
        var result = new LinkedHashMap<MatchTarget, TargetTable>();
        writeTargets(withoutMatchFields(pipeline), (coordinate, stream, model) -> {
            if (result.put(new MatchTarget(coordinate.element(), model.name()), model) != null) {
                throw ThreeLayerStorePort.refused();
            }
        });
        return Map.copyOf(result);
    }

    private VerifiedMatchPlan withRetainedNestPhysicalModels(PipelineResource pipeline, VerifiedMatchPlan verified,
            List<SinkPreparationStore.Input> receipts) {
        if (receipts.isEmpty() || !startsWithNest(pipeline) || pipeline.transforms().size() < 2
                || !(pipeline.serve() instanceof ServeBlock.Inline serve)
                || serve.sync() == null || serve.sync().isEmpty() || !supportsSelectedKeys(pipeline, serve)) return verified;
        // Projected Nest historically used two physical models. Use only a known model whose exact
        // hash matches the original receipt; selection and source-coverage checks remain separate.
        var inferredModels = inferredWriterModels(pipeline);
        Map<MatchTarget, TargetTable> alternatives = inferredModels;
        if (serve.sync().stream().noneMatch(SyncElement::hasMatchFields)) {
            var needsAlternate = receipts.stream().filter(receipt -> receipt.key().purpose() == PipelineNode.Purpose.SYNC)
                    .anyMatch(receipt -> {
                        var expected = inferredModels.get(new MatchTarget(receipt.key().nodeId(), receipt.key().target()));
                        return expected != null && !receipt.modelHash().equals(physicalModelHash(expected));
                    });
            if (!needsAlternate) return verified;
            var inputs = DraftModelInputs.forStart(artifacts(), modelInputs);
            var evidence = validateMatchFields(pipeline, artifacts(), inputs, List.of(), true);
            var owners = sourceIdByTable(pipeline, sourceVertices(pipeline));
            var rebuilt = new LinkedHashMap<MatchTarget, TargetTable>();
            for (var sync : serve.sync()) {
                var node = syncNodeId(sync);
                var targets = TargetModelResolver.syncTargets(evidence.streams(), evidence.streams().keySet(), sync, owners);
                for (var table : targets.values()) {
                    if (rebuilt.put(new MatchTarget(node, table.name()), table) != null) throw ThreeLayerStorePort.refused();
                }
            }
            alternatives = rebuilt;
        }
        var selected = new LinkedHashMap<MatchTarget, TargetTable>();
        for (var receipt : receipts) {
            if (receipt.key().purpose() != PipelineNode.Purpose.SYNC) continue;
            var coordinate = new MatchTarget(receipt.key().nodeId(), receipt.key().target());
            var alternative = alternatives.get(coordinate);
            if (alternative != null && receipt.modelHash().equals(physicalModelHash(alternative))) {
                selected.put(coordinate, alternative);
            }
        }
        if (selected.isEmpty()) return verified;
        return new VerifiedMatchPlan(verified.streams(), verified.keys(), verified.sourceColumns(), verified.coordinated(),
                Map.copyOf(selected));
    }

    private static List<String> physicalPrimaryKey(TargetTable target) {
        return target.fields().stream().filter(TargetField::primaryKey).map(TargetField::name).toList();
    }

    private static boolean hasPhysicalFields(TargetTable target, List<String> fields) {
        return target.fields().stream().map(TargetField::name).collect(java.util.stream.Collectors.toSet()).containsAll(fields);
    }

    private static String physicalModelHash(TargetTable target) {
        return io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(target);
    }

    private static TargetTable withPhysicalModel(TargetTable logical, TargetTable physical) {
        return new TargetTable(logical.name(), physical.fields(), physical.indexes(), logical.unwindIdentity(),
                logical.matchFields(), logical.matchOriginHash(), logical.uniqueMatchKey(), logical.createMatchIndex());
    }

    static Map<String, NestBinding.CompiledStep> bindNestOutputs(
            Map<String, NestBinding.CompiledStep> steps, VerifiedMatchPlan verified, PipelineResource pipeline,
            Map<String, String> owners, Function<FromRef, List<String>> producers,
            Map<String, Set<String>> moveColumns, boolean streaming) {
        if (steps.isEmpty() || !verified.coordinated()) return steps;
        var step = (Step.Inline) pipeline.transforms().getFirst();
        var nest = (TransformBody.Nest) step.body();
        var compiled = steps.get(step.id());
        var model = verified.streams().get(step.id());
        var conflicts = SourceMoveColumns.writeConflictColumns(model);
        var outputs = new ArrayList<NestBinding.OutputTarget>();
        var serve = (ServeBlock.Inline) pipeline.serve();
        for (var sync : serve.sync()) {
            String node = syncNodeId(sync);
            String table = TargetModelResolver.renameForStream(step.id(), model, sync.rename(), owners).name();
            var key = verified.keys().get(new MatchTarget(node, table));
            if (key == null || !key.unique()) continue;
            var plan = CanonicalHash.ofText(JsonWriter.write(List.of("nest-output-v1", sync.source(), key.origin(), key.fields())));
            outputs.add(new NestBinding.OutputTarget(node, table, plan, key.fields(), conflicts));
        }
        if (outputs.isEmpty()) return steps;
        if (streaming) {
            var root = ((FromClause.Aliases) step.from()).aliases().get(nest.root().from());
            for (var source : producers.apply(root)) {
                var columns = moveColumns.computeIfAbsent(source, ignored -> new LinkedHashSet<>());
                columns.addAll(verified.sourceColumns());
            }
        }
        var stages = pipeline.transforms().stream().skip(1)
                .map(stage -> new NestBinding.OutputStage(stage.id(), transformPort(stage, List.of()))).toList();
        return Map.of(step.id(), new NestBinding.CompiledStep(compiled.topology(), compiled.settings(), outputs, stages));
    }

    /**
     * The leaf and reference bindings for the builder. The binding functions run on the assembly side as the
     * builder walks the topology; only the vertex suppliers they return travel onto the DAG, so they may
     * reach the store freely while what they produce stays serializable.
     */
    private DagBindings bindings(
            PipelineResource pipeline,
            Map<String, SourceVertex> sourceVertices,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, TargetTable> targets,
            Map<String, TargetTable> viewTargets,
            Set<String> serveStreams,
            Set<String> viewStreams,
            Set<String> stepIds,
            FrontierBinding frontier,
            Map<String, CompiledJoin> compiledJoins,
            boolean freshFullLoad,
            ExecutionFence fence,PreparedOperators operators,PipelineCaptureBindings captureBindings,
            Map<String,ScopedSrsSinkAckFactory.Source> scopedSources,
            Map<String,ScopedDirectSinkAckFactory.Source> scopedDirect,
            TargetPreparations targetPreparations, VerifiedMatchPlan verified, Map<String, Integer> lookupWidths) {
        var originalOperators = originalOperators(operators, fence);
        var manifest = originalOperators == null ? null : originalOperators.manifest();
        Runnable targetGuard=originalOperators==null?() -> {}:operators.pass().guardOriginal(originalOperators.claim());
        ChainAxes axes = frontier.axes();
        boolean snapshotOnly = readModeOf(pipeline) == ReadMode.SNAPSHOT_ONLY;
        long snapshotEpoch = snapshotOnly && captureBindings == null
                ? SnapshotRunOrder.current(storePort.keyedState(), pipeline.id()) : 0L;
        Map<String, Long> sourceEpochs =
                sourceEpochs(sourceVertices, captureBindings, snapshotOnly, snapshotEpoch);
        Map<String, Long> snapshotEpochs = new LinkedHashMap<>();
        if (readModeOf(pipeline) != ReadMode.CDC_ONLY) {
            sourceEpochs.forEach((chain, epoch) -> { if (epoch > 0) snapshotEpochs.put(chain, epoch); });
        }
        Map<String, Step.Inline> stepsById = inlineStepsById(pipeline);
        var allStreams = new HashSet<String>(targets.keySet());
        allStreams.addAll(viewTargets.keySet());
        observeTargetOrigins(
                new StreamGraph(
                        pipeline, sourceVertices, sourceKeyByTable, sourceKeysById, stepIds),
                allStreams,
                targetPreparations);
        Map<String, String> sourceIdByTable = sourceIdByTable(pipeline, sourceVertices);
        Map<String, StoreBackedSinkAckFactory.SourceProgress> progress = progressByTable(pipeline);
        var rawModels = sourceTargets(sourceVertices);
        Map<String, AggregateStepSpec> aggregates = compiledAggregates(
                pipeline, rawModels, sourceVertices, compiledJoins);
        // Aggregate state is committed under the execution's claim; a run bound to no execution has none.
        AggregateStores aggregateStores = manifest != null ? AggregateStores.bound(manifest)
                : (member, step, kind) -> {
                    throw new IllegalStateException(AGGREGATE_STEP_PREFIX + step
                            + "' needs operator state bound to an execution, and this run has none");
                };
        AggregateBinding aggregateBinding = new AggregateBinding(step -> {
            AggregateStepSpec spec = aggregates.get(step.id());
            if (spec == null) {
                throw new IllegalStateException(AGGREGATE_STEP_PREFIX + step.id()
                        + "' was not compiled: the columns reaching it are not known");
            }
            return spec;
        }, aggregateStores,
                // What a step keeps to answer a second delivery is forgotten below the position the sinks
                // have durably acknowledged, which only a run bound to an execution can read.
                operators == null ? ReplayFloorFactory.NONE : new ScopedSrsReplayFloorFactory(scopedSources, scopedDirect),
                io.tapstate.runtime.engine.aggregate.AggregateProcessor.Sweep.DEFAULT);
        var operatorKeys = captureBindings == null || snapshotOnly ? Map.<String, Set<String>>of()
                : SourceMoveColumns.forDirectInputs(stepsById, compiledJoins,
                        operators == null ? Map.of() : operators.coordinates().nests(),
                        ref -> upstreams(ref, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds),
                        sourceVertices.keySet());
        if (captureBindings != null && !snapshotOnly) {
            rawCopyMoveColumns(pipeline, sourceVertices, sourceKeyByTable, sourceKeysById, stepIds, rawModels, sourceIdByTable)
                    .forEach((source, columns) -> operatorKeys.computeIfAbsent(source, key -> new LinkedHashSet<>())
                            .addAll(columns));
        }
        var nests = operators == null ? Map.<String, NestBinding.CompiledStep>of()
                : bindNestOutputs(operators.coordinates().compiledNests(), verified, pipeline, sourceIdByTable,
                        ref -> upstreams(ref, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds),
                        operatorKeys, captureBindings != null && !snapshotOnly);
        // Bind the plain Copy sink once to know its actual original artifact and target keys before
        // selecting the source projection. All other graphs use the regular source and sink bindings.
        SyncElement plainCopy = scopedSources != null && !scopedSources.isEmpty()
                && readModeOf(pipeline) == ReadMode.SNAPSHOT_AND_CDC
                && (pipeline.transforms() == null || pipeline.transforms().isEmpty())
                && pipeline.view() == null
                && pipeline.serve() instanceof ServeBlock.Inline serve
                && serve.sync() != null && serve.sync().size() == 1 && serve.sync().getFirst().rename() == null
                ? serve.sync().getFirst() : null;
        var delivery = snapshotView(pipeline, nests, captureBindings, sourceVertices);
        var replicaLookups = nestReplicaLookups(nests, stepsById, captureBindings, sourceVertices,
                ref -> upstreams(ref, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds), delivery, lookupWidths);
        var nestImages = new HashMap<String, SrsSourceProcessor.NestInput>();
        if (operators != null && captureBindings != null && !captureBindings.nestSnapshots().isEmpty()) {
            var uses = sourceUses(pipeline, ref -> upstreams(ref, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds));
            sourceVertices.forEach((key, vertex) -> {
                if (uses.getOrDefault(key, 0) != 1 || operators.coordinates().snapshotChildren().stream()
                        .noneMatch(child -> captureBindings.nestSnapshots().containsKey(child.owner())
                                && child.source().equals(vertex.sourceId()) && (child.rootTable().equals(vertex.table())
                                || child.stream().equals(vertex.stream())))) return;
                var source = StoredArtifacts.requireSource(artifacts(), vertex.artifactId());
                var settings = PipelineSourceConfig.settings(pipeline.sourceReference(vertex.sourceId()), source);
                nestImages.put(key, new SrsSourceProcessor.NestInput(vertex.sourceId(), vertex.table(),
                        Boolean.TRUE.equals(settings.get("preImage"))));
            });
        }
        var boundCopy = plainCopy == null ? null : sinkWriter(pipeline, plainCopy, targets, serveStreams,
                sourceIdByTable, freshFullLoad, fence, targetPreparations, targetGuard, verified);
        var pdk = boundCopy instanceof PdkSinkWriterFactory factory ? factory : null;
        String copyDeltaKey = pdk == null ? null : pdk.verifiedCopyDeltaKey();
        var copyWriter = copyDeltaKey == null ? boundCopy : pdk.proveCopyRouting(copyDeltaKey);
        JoinStoresBinding joinState = manifest == null ? JoinStoresBinding.onTheCluster() : JoinStoresBinding.onTheCluster(manifest);
        Map<String, JoinReplicaPreparation.Input> joinInputs = replicaSnapshot
                ? replicaInputs(compiledJoins.values().iterator().next(), sourceVertices, captureBindings) : Map.of();
        var epochs = new LinkedHashMap<String, Long>();
        var replayKeys = new LinkedHashMap<String, JoinReplicaPreparation.DimensionKey>();
        for (var input : joinInputs.values()) {
            epochs.put(input.stream(), input.binding().snapshotEpoch());
            if (input.replayKey() != null) replayKeys.put(input.stream(), input.replayKey());
        }
        var boundJoinState = replicaSnapshot
                ? new io.tapstate.runtime.engine.join.ReplicaSnapshotInputs(joinState, epochs) : joinState;
        return new DagBindings(
                key -> sourceVertex(sourceVertices.get(key), operatorKeys.getOrDefault(key, Set.of()),
                        axes, snapshotOnly, snapshotEpoch,
                        freshRingStart(pipeline, sourceVertices.get(key).sourceId()),
                        progress.get(sourceVertices.get(key).stream()).kind() == ConsumerProgressKind.DIRECT_SOURCE,
                        captureBindings, sourceEpochs.get(sourceVertices.get(key).stream()),
                        copyDeltaKey != null && scopedSources.containsKey(sourceVertices.get(key).stream()) ? copyDeltaKey : null,
                        nestImages.get(key), replayKeys.get(sourceVertices.get(key).stream())),
                step -> transformBinding(step, stepsById, sourceVertices, sourceKeyByTable, sourceKeysById, stepIds),
                element -> {
                    if (replicaSnapshot) {
                        String step = compiledJoins.keySet().iterator().next();
                        var join = compiledJoins.get(step);
                        var current = new ArrayList<JoinReplicaSink.Output>();
                        for (var sync : ((ServeBlock.Inline) pipeline.serve()).sync()) {
                            var destination = sinkWriter(pipeline, sync, targets, serveStreams, sourceIdByTable,
                                    freshFullLoad, fence, targetPreparations, targetGuard, verified);
                            if (!(destination instanceof PdkSinkWriterFactory scoped) || !scoped.guardsWritesFor(fence)
                                    || !scoped.targets().keySet().equals(Set.of(step)))
                                throw NativeJoinTargetApplications.refused(pipeline.id());
                            var target = joinTargetBinding(pipeline, sync, scoped.targets().get(step));
                            current.add(new JoinReplicaSink.Output(scoped, target.bindingFingerprint()));
                        }
                        return FencedSinkWriterFactory.heldTo(new JoinReplicaSink(step, join.plan(), join.factKeyColumns(),
                                joinInputs, joinState, List.copyOf(current)), fence);
                    }
                    var writer = element.equals(plainCopy) ? copyWriter
                            : sinkWriter(pipeline, element, targets, serveStreams, sourceIdByTable, freshFullLoad,
                                    fence, targetPreparations, targetGuard, verified);
                    return FencedSinkWriterFactory.heldTo(writer, fence);
                },
                ref -> upstreams(ref, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds),
                sourceKeysById::get,
                view -> FencedSinkWriterFactory.heldTo(
                        viewSink(pipeline, view, viewTargets, viewStreams,
                                ref -> feedStreams(sourceVertices, upstreams(ref, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds)),
                                freshFullLoad, fence, targetPreparations, targetGuard), fence, delivery),
                (operators == null ? nestBinding(pipeline,sourceTablesByName(sourceVertices)) :
                        new NestBinding(operators.tables()::get,NestBinding.onMap(manifest),
                                new LoggingNestDeadLetter(new io.tapstate.runtime.engine.nest.RequiredNestDeadLetter(manifest)),
                                new ScopedSrsReplayFloorFactory(scopedSources,scopedDirect),
                                new ScopedNestStateLedger(operators.pass(),operators.defaultDatabase(),operators.coordinates().nestDatabases(),originalOperators.claim()),
                                nestSettings,NestClock.SYSTEM)
                                .withCompiledSteps(pipeline.id(), nests)).withSnapshotEpochs(snapshotEpochs).withReplicaLookups(replicaLookups),
                joinBinding(compiledJoins, boundJoinState,
                        manifest != null && manifest.executionIdentity() instanceof ExecutionFence scoped && scoped.scope() != null
                                ? scoped.scope().stateGeneration() : 0))
                .withAggregate(aggregateBinding);
    }

    private ScopedNestLoad snapshotView(PipelineResource pipeline, Map<String, NestBinding.CompiledStep> nests,
            PipelineCaptureBindings capture, Map<String, SourceVertex> sources) {
        if (capture == null || capture.nestSnapshots().size() != 1 || pipeline.serve() != null
                || !(pipeline.view() instanceof ViewBlock.Inline view) || writeMode(view.writeMode()) != WriteMode.UPSERT
                || !(view.from() instanceof FromRef.Literal ref) || pipeline.transforms().size() != 1) return null;
        var step = nests.get(ref.ref());
        if (step == null || !step.topology().foldingAllowed() || step.topology().isPassthrough()) return null;
        var owner = step.topology().assembler();
        var children = capture.nestSnapshots().get(owner.name());
        if (children == null || !owner.partitionKey().equals(List.of(view.primaryKey()))
                || children.size() != step.topology().snapshotBranches().size()) return null;
        var run = children.getFirst().replica().run();
        var root = sources.values().stream().filter(v -> v.sourceId().equals(run.sourceId())
                && !capture.replicaCoveredTables(v.sourceId()).contains(v.table())).toList();
        if (root.size() != 1 || !root.getFirst().stream().equals(root.getFirst().table())) return null;
        var rootTable = tableForVertex(root.getFirst());
        if (rootTable == null || !rootTable.primaryKey().equals(owner.partitionKey())) return null;
        var target = ViewTargetResolver.resolve(view, viewStoreId());
        return new ScopedNestLoad(run, ref.ref(), owner.name(), root.getFirst().table(), target.collection(), view.primaryKey());
    }

    private NestBinding.ReplicaLookups nestReplicaLookups(Map<String, NestBinding.CompiledStep> nests,
            Map<String, Step.Inline> steps, PipelineCaptureBindings capture, Map<String, SourceVertex> sources,
            Function<FromRef, List<String>> upstream, ScopedNestLoad delivery, Map<String, Integer> lookupWidths) {
        if (capture == null) return NestBinding.ReplicaLookups.NONE;
        if (nests.isEmpty() || !(storePort instanceof ThreeLayerStorePort nativeStore)) {
            if (!capture.nestSnapshots().isEmpty()) throw invalidNestSnapshot();
            return NestBinding.ReplicaLookups.NONE;
        }
        record Candidate(SrsReplicaSettingsStore.Identity id, SourceVertex source,
                PipelineCaptureBindings.LoggedSource logged) {}
        Map<String, Candidate> candidates = new LinkedHashMap<>();
        for (var entry : nests.entrySet()) {
            var topology = entry.getValue().topology();
            if (!topology.foldingAllowed()) continue;
            var aliases = (FromClause.Aliases) steps.get(entry.getKey()).from();
            for (var lookup : topology.lookups()) {
                var producers = upstream.apply(aliases.aliases().get(lookup.alias()));
                if (producers.size() != 1) continue;
                var vertex = sources.get(producers.getFirst());
                // A transform's output has its own semantics and is not the source table image.
                if (vertex == null) continue;
                var logged = capture.logged().get(vertex.sourceId());
                if (logged == null) continue;
                var source = StoredArtifacts.requireSource(artifacts(), vertex.artifactId());
                var identity = NativeSrsManagement.identity(source, logged.captureId(), vertex.table());
                candidates.put(lookup.mapName(), new Candidate(identity, vertex, logged));
            }
        }
        if (candidates.isEmpty() && capture.nestSnapshots().isEmpty()) return NestBinding.ReplicaLookups.NONE;
        requireNestSnapshotChildren(nests, steps, capture, sources, upstream);
        var settings = candidates.isEmpty() ? Map.<SrsReplicaSettingsStore.Identity, SrsReplicaSettingsStore.Settings>of()
                : nativeStore.replicaSettings(candidates.values().stream().map(Candidate::id).distinct().toList());
        Map<String, ScopedNestReplicaLookups.Input> inputs = new LinkedHashMap<>();
        candidates.forEach((namespace, candidate) -> {
            var identity = candidate.id();
            var config = settings.get(identity);
            var source = candidate.logged();
            var floor = source.recoveryAfter().get(identity.table());
            var model = tableForVertex(candidate.source());
            if (config == null || !config.enabled() || floor == null || model == null) {
                throw new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", source.run().miningChainId()), null);
            }
            NativeSrsReplicaCoordinator.requireImageAdmission(identity, config.rowKey());
            inputs.put(namespace, new ScopedNestReplicaLookups.Input(source.run(), identity.sourceId(), identity.binding(),
                    identity.database(), identity.schema(), identity.table(), floor, config.keyVersion(),
                    config.rowKey().fields(), NativeSrsReplicaCoordinator.replicaSourceIdField(model)));
        });
        var branches = new LinkedHashMap<String, List<io.tapstate.runtime.engine.nest.NestTopology.Branch>>();
        for (var step : nests.values()) {
            var topology = step.topology();
            if (!topology.isPassthrough() && capture.nestSnapshots().containsKey(topology.assembler().name())) {
                branches.put(topology.assembler().name(), topology.snapshotBranches());
            }
        }
        if (!branches.keySet().equals(lookupWidths.keySet())) throw invalidNestSnapshot();
        return new ScopedNestReplicaLookups(inputs, capture.nestSnapshots(), delivery, branches, lookupWidths);
    }

    private static void requireNestSnapshotChildren(Map<String, NestBinding.CompiledStep> nests,
            Map<String, Step.Inline> steps, PipelineCaptureBindings capture, Map<String, SourceVertex> sources,
            Function<FromRef, List<String>> upstream) {
        var expected = new HashSet<>(capture.nestSnapshots().keySet());
        for (var entry : nests.entrySet()) {
            var topology = entry.getValue().topology();
            if (!topology.foldingAllowed() || topology.isPassthrough()) continue;
            var children = capture.nestSnapshots().get(topology.assembler().name());
            if (children == null) continue;
            expected.remove(topology.assembler().name());
            var step = steps.get(entry.getKey());
            var from = (FromClause.Aliases) step.from();
            var root = ((TransformBody.Nest) step.body()).root();
            var rootSource = directNestSource(from, root.from(), upstream, sources);
            if (rootSource == null) throw invalidNestSnapshot();
            var branches = topology.snapshotBranches();
            if (children.size() != branches.size()) throw invalidNestSnapshot();
            for (var child : children) {
                var edge = branches.stream().filter(b -> b.ordinal() == child.inboundOrdinal())
                        .findFirst().orElseThrow(StoreBackedDagSource::invalidNestSnapshot).edge();
                var source = directNestSource(from, edge.alias(), upstream, sources);
                if (source == null || !source.sourceId().equals(child.replica().run().sourceId())
                        || !source.sourceId().equals(rootSource.sourceId())
                        || !source.table().equals(child.replica().table()) || !source.stream().equals(child.stream())) {
                    throw invalidNestSnapshot();
                }
            }
        }
        if (!expected.isEmpty()) throw invalidNestSnapshot();
    }

    private static SourceVertex directNestSource(FromClause.Aliases from, String alias,
            Function<FromRef, List<String>> upstream, Map<String, SourceVertex> sources) {
        var producers = upstream.apply(from.aliases().get(alias));
        return producers.size() == 1 ? sources.get(producers.getFirst()) : null;
    }

    private static TapstateException invalidNestSnapshot() {
        return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }

    private Map<String, Long> sourceEpochs(
            Map<String, SourceVertex> sourceVertices,
            PipelineCaptureBindings captureBindings,
            boolean snapshotOnly,
            long snapshotEpoch) {
        Map<String, Long> sourceEpochs = new LinkedHashMap<>();
        sourceVertices
                .values()
                .forEach(
                        vertex -> {
                            String chain = vertex.resolution().chainId().value();
                            long epoch;
                            if (captureBindings == null) {
                                epoch =
                                        snapshotOnly
                                                ? snapshotEpoch
                                                : sourceContextEpoch(
                                                        chain, vertex.consumerId(), vertex.table());
                            } else if (snapshotOnly) {
                                epoch =
                                        captureBindings
                                                .requireSnapshot(
                                                        vertex.sourceId(), chain, vertex.table())
                                                .epoch();
                            } else if (captureBindings.direct().containsKey(vertex.sourceId())) {
                                epoch =
                                        captureBindings
                                                .requireDirect(
                                                        vertex.sourceId(), chain, vertex.table())
                                                .loadEpoch();
                            } else {
                                epoch =
                                        captureBindings
                                                .require(vertex.sourceId(), chain, vertex.table())
                                                .snapshotEpoch();
                            }
                            sourceEpochs.put(vertex.stream(), epoch);
                        });
        return sourceEpochs;
    }

    SupplierEx<? extends TransformPort> transformBinding(PipelineResource pipeline, Step step) {
        Map<String, SourceVertex> vertices = sourceVertices(pipeline);
        return transformBinding(step, inlineStepsById(pipeline), vertices,
                sourceKeyByTable(vertices), sourceKeysById(vertices), stepIds(pipeline));
    }

    private SupplierEx<? extends TransformPort> transformBinding(Step step,
            Map<String, Step.Inline> steps, Map<String, SourceVertex> vertices,
            Map<String, String> keysByTable, Map<String, List<String>> keysBySource, Set<String> stepIds) {
        return transformBinding(step, steps, vertices, keysByTable, keysBySource, stepIds, null);
    }

    private SupplierEx<? extends TransformPort> transformBinding(Step step,
            Map<String, Step.Inline> steps, Map<String, SourceVertex> vertices,
            Map<String, String> keysByTable, Map<String, List<String>> keysBySource, Set<String> stepIds,
            String previewExecutionId) {
        boolean bounded = capacitySizing != null && previewExecutionId == null;
        if (!(step instanceof Step.Inline inline)) {
            return transformPort(step, List.of(), previewExecutionId, bounded, null);
        }
        String guardedPath = (inline.body() instanceof TransformBody.MapProjection || inline.body() instanceof TransformBody.Js)
                ? downstreamUnwindPath(step.id(), steps, new HashSet<>()) : null;
        if (!(inline.body() instanceof TransformBody.Unwind) && guardedPath == null) {
            return transformPort(step, List.of(), previewExecutionId, bounded, null);
        }
        Function<FromRef, Map<String, SourceTable>> sourceTables = ref -> {
            Map<String, SourceTable> byStream = new LinkedHashMap<>();
            for (String key : upstreams(ref, keysByTable, keysBySource, vertices, stepIds)) {
                SourceVertex vertex = vertices.get(key);
                if (vertex != null) {
                    SourceTable table = Optional.ofNullable(modelForVertex(vertex))
                            .map(model -> discoveredTable(model, vertex.table())).orElse(null);
                    byStream.put(vertex.stream(), table);
                }
            }
            return byStream;
        };
        Map<String, ParentKeyState> states = parentKeyCandidates(step.id(), inline.from(),
                steps, sourceTables, new HashSet<>());
        Map<String, List<String>> keys = resolveParentKeys(step.id(), states);
        Set<String> guardedStreams = guardedPath == null ? Set.of()
                : unmodifiedStreamsReaching(inline, steps, sourceTables);
        Map<String, Map<String, String>> guardedRenames = new LinkedHashMap<>();
        if (inline.body() instanceof TransformBody.MapProjection map) {
            states.forEach((stream, state) -> {
                Map<String, String> renames = state.projectKeys(map).guardedRenames();
                if (!renames.isEmpty()) guardedRenames.put(stream, renames);
            });
        }
        var jsonStreams = new HashMap<String, String>();
        if (inline.body() instanceof TransformBody.Unwind unwind) {
            for (var vertex : vertices.values()) {
                var state = states.get(vertex.stream());
                if (state != null && state.jsonFields().contains(unwind.path()))
                    jsonStreams.put(vertex.stream(), vertex.resolution().config().connectorId());
            }
        }
        return transformPortByStream(step, keys, guardedPath, guardedStreams, guardedRenames, previewExecutionId, bounded, jsonStreams);
    }

    /** Capture a serializable factory per logical stream; input tables need not share their key names. */
    static SupplierEx<? extends TransformPort> transformPortByStream(Step step,
            Map<String, List<String>> parentKeys, String guardedPath) {
        return transformPortByStream(step, parentKeys, guardedPath, Set.copyOf(parentKeys.keySet()), Map.of(), null, false, Map.of());
    }

    private static SupplierEx<? extends TransformPort> transformPortByStream(Step step,
            Map<String, List<String>> parentKeys, String guardedPath, Set<String> guardedStreams,
            Map<String, Map<String, String>> guardedRenames, String previewExecutionId, boolean bounded, Map<String, String> jsonStreams) {
        Map<String, SupplierEx<? extends TransformPort>> factories = new LinkedHashMap<>();
        parentKeys.forEach((stream, key) -> factories.put(stream,
                transformPort(step, key, previewExecutionId, bounded, jsonStreams.get(stream))));
        if (parentKeys.isEmpty()) {
            throw unresolvedParentKey(step.id(), "unknown", "no source identity reaches this step");
        }
        parentKeys.forEach((stream, key) -> {
            if (key.isEmpty()) {
                throw unresolvedParentKey(step.id(), stream, "the source has no discovered primary key");
            }
        });
        String stepId = step.id();
        return () -> {
            Map<String, TransformPort> ports = new LinkedHashMap<>();
            for (var entry : factories.entrySet()) {
                TransformPort port = entry.getValue().get();
                if (guardedPath != null && guardedStreams.contains(entry.getKey())) {
                    port = StatelessTransforms.requireCompleteBeforeImage(
                            port, guardedPath, parentKeys.get(entry.getKey()));
                }
                ports.put(entry.getKey(), port);
            }
            return new TransformPort() {
                @Override
                public List<Envelope> transform(Envelope event) {
                    if (event.op() == io.tapstate.core.event.Op.DDL) {
                        // A script sees DDL too; parent identity is irrelevant for this non-row event.
                        return ports.values().iterator().next().transform(event);
                    }
                    TransformPort port = ports.get(event.src());
                    if (port == null) {
                        throw new IllegalStateException("No parent-key binding for stream " + event.src());
                    }
                    Map<String, String> renames = guardedRenames.get(event.src());
                    if (renames != null) requireNoParentKeyOverwrite(stepId, event, renames);
                    return port.transform(event);
                }

                @Override
                public void close() {
                    ports.values().forEach(TransformPort::close);
                }
            };
        };
    }

    private static void requireNoParentKeyOverwrite(String step, Envelope event, Map<String, String> renames) {
        for (var rename : renames.entrySet()) {
            String source = rename.getValue();
            if ((event.before() != null && event.before().containsKey(source))
                    || (event.after() != null && event.after().containsKey(source))) {
                throw unresolvedParentKey(step, event.src(),
                        "renaming " + source + " would overwrite parent-key column " + rename.getKey());
            }
        }
    }

    /** Check the physical earlier row once, before the first projection can change its shape. */
    private static Set<String> unmodifiedStreamsReaching(Step.Inline step, Map<String, Step.Inline> steps,
            Function<FromRef, Map<String, SourceTable>> sourceTables) {
        Map<String, Set<Boolean>> states = mutationStatesReaching(step.from(), steps, sourceTables, new HashSet<>());
        Set<String> unmodified = new LinkedHashSet<>();
        states.forEach((stream, checked) -> {
            if (checked.size() > 1) {
                throw unresolvedParentKey(step.id(), stream,
                        "unmodified and already projected rows of the same stream merge before this step");
            }
            if (checked.contains(false)) {
                unmodified.add(stream);
            }
        });
        return Set.copyOf(unmodified);
    }

    private static Map<String, Set<Boolean>> mutationStatesReaching(FromClause from,
            Map<String, Step.Inline> steps, Function<FromRef, Map<String, SourceTable>> sourceTables,
            Set<String> visiting) {
        Map<String, Set<Boolean>> states = new LinkedHashMap<>();
        for (FromRef ref : refsOf(from)) {
            sourceTables.apply(ref).keySet().forEach(stream ->
                    states.computeIfAbsent(stream, ignored -> new LinkedHashSet<>()).add(false));
            for (Step.Inline upstream : referencedSteps(ref, steps)) {
                if (!visiting.add(upstream.id())) {
                    continue;
                }
                TransformBody body = upstream.body();
                boolean mutates = body instanceof TransformBody.MapProjection || body instanceof TransformBody.Js
                        || body instanceof TransformBody.Unwind;
                if (mutates || body instanceof TransformBody.Filter || body instanceof TransformBody.Union) {
                    mutationStatesReaching(upstream.from(), steps, sourceTables, visiting).forEach((stream, checked) ->
                            states.computeIfAbsent(stream, ignored -> new LinkedHashSet<>())
                                    .addAll(mutates ? Set.of(true) : checked));
                }
                visiting.remove(upstream.id());
            }
        }
        return states;
    }

    private static List<Step.Inline> referencedSteps(FromRef ref, Map<String, Step.Inline> steps) {
        return ref instanceof FromRef.Literal literal
                ? steps.containsKey(literal.ref()) ? List.of(steps.get(literal.ref())) : List.of()
                : steps.values().stream().filter(candidate ->
                        Pattern.matches(((FromRef.Regex) ref).pattern(), candidate.id())).toList();
    }

    private static String downstreamUnwindPath(String id, Map<String, Step.Inline> steps, Set<String> visiting) {
        if (!visiting.add(id)) {
            return null;
        }
        for (Step.Inline next : steps.values()) {
            boolean reads = refsOf(next.from()).stream().anyMatch(ref -> ref instanceof FromRef.Literal literal
                    ? literal.ref().equals(id) : Pattern.matches(((FromRef.Regex) ref).pattern(), id));
            if (!reads) {
                continue;
            }
            if (next.body() instanceof TransformBody.Unwind unwind) {
                return unwind.path();
            }
            if (next.body() instanceof TransformBody.MapProjection || next.body() instanceof TransformBody.Filter
                    || next.body() instanceof TransformBody.Js || next.body() instanceof TransformBody.Union) {
                String path = downstreamUnwindPath(next.id(), steps, visiting);
                if (path != null) {
                    return path;
                }
            }
        }
        return null;
    }

    /** Resolve every input separately, retaining its stream identity through projection and expansion. */
    static Map<String, List<String>> parentKeysReaching(Step step, Map<String, Step.Inline> steps,
            Function<FromRef, Map<String, SourceTable>> sourceTables) {
        if (!(step instanceof Step.Inline inline)) return Map.of();
        return resolveParentKeys(step.id(),
                parentKeyCandidates(step.id(), inline.from(), steps, sourceTables, new HashSet<>()));
    }

    private static Map<String, List<String>> resolveParentKeys(String stepId, Map<String, ParentKeyState> states) {
        Map<String, List<String>> result = new LinkedHashMap<>();
        states.forEach((stream, state) -> {
            List<Set<String>> key = state.candidates();
            if (key.stream().anyMatch(Set::isEmpty)) {
                throw unresolvedParentKey(stepId, stream, "a parent-key column was overwritten");
            }
            result.put(stream, key.stream().map(names -> names.iterator().next()).toList());
        });
        return result;
    }

    private static Map<String, ParentKeyState> parentKeyCandidates(
            String stepId, FromClause from, Map<String, Step.Inline> steps,
            Function<FromRef, Map<String, SourceTable>> sourceTables, Set<String> visiting) {
        Map<String, ParentKeyState> keys = new LinkedHashMap<>();
        for (FromRef ref : refsOf(from)) {
            sourceTables.apply(ref).forEach((stream, table) ->
                    mergeParentKey(stepId, keys, stream, ParentKeyState.source(table)));
            for (Step.Inline upstream : referencedSteps(ref, steps)) {
                if (!visiting.add(upstream.id())) {
                    continue;
                }
                if (upstream.body() instanceof TransformBody.Aggregate aggregate) {
                    visiting.remove(upstream.id());
                    mergeParentKey(stepId, keys, upstream.id(), ParentKeyState.aggregate(aggregate));
                    continue;
                }
                var above = parentKeyCandidates(stepId, upstream.from(), steps, sourceTables, visiting);
                visiting.remove(upstream.id());
                above.forEach((stream, state) ->
                        mergeParentKey(stepId, keys, stream, state.through(upstream.body())));
            }
        }
        return keys;
    }

    private static void mergeParentKey(
            String stepId, Map<String, ParentKeyState> keys, String stream, ParentKeyState state) {
        keys.merge(stream, state, (previous, next) -> {
            // A dropped key can remain as a before-image requirement on a single path.
            List<Set<String>> shared = KeyProjection.sharedCandidates(previous.candidates(), next.candidates(),
                            previous.possibleFields().and(next.possibleFields()))
                    .orElseThrow(() -> unresolvedParentKey(stepId, stream,
                            "the same stream reaches this step with conflicting parent-key columns"));
            return new ParentKeyState(shared, previous.knownFields().or(next.knownFields()),
                    previous.possibleFields().or(next.possibleFields()), sharedJson(previous, next));
        });
    }

    private static Set<String> sharedJson(ParentKeyState previous, ParentKeyState next) {
        var shared = new HashSet<>(previous.jsonFields());
        shared.retainAll(next.jsonFields());
        return Set.copyOf(shared);
    }

    private record ParentKeyState(List<Set<String>> candidates, Predicate<String> knownFields,
            Predicate<String> possibleFields, Set<String> jsonFields) {
        static ParentKeyState source(SourceTable table) {
            if (table == null) return new ParentKeyState(List.of(), name -> false, name -> true, Set.of());
            Set<String> fields = new HashSet<>(table.primaryKey());
            table.fields().forEach(field -> fields.add(field.name()));
            return new ParentKeyState(table.primaryKey().stream().map(Set::of).toList(),
                    fields::contains, fields::contains, DeclaredJsonUnwind.fields(table));
        }

        static ParentKeyState aggregate(TransformBody.Aggregate aggregate) {
            List<String> outputKey = aggregate.groupBy().isEmpty()
                    ? List.of(AggregateStepSpec.GLOBAL_KEY)
                    : List.copyOf(aggregate.groupBy().keySet());
            Set<String> fields = new HashSet<>(outputKey);
            fields.addAll(aggregate.fields().keySet());
            return new ParentKeyState(outputKey.stream().map(Set::of).toList(),
                    fields::contains, fields::contains, Set.of());
        }

        KeyProjection.GuardedCandidates projectKeys(TransformBody.MapProjection map) {
            return KeyProjection.guardedCandidates(candidates, map.fields(), knownFields, possibleFields);
        }

        ParentKeyState through(TransformBody body) {
            return switch (body) {
                case TransformBody.MapProjection map -> new ParentKeyState(
                        projectKeys(map).names(),
                        KeyProjection.projectedFields(map.fields(), knownFields),
                        KeyProjection.projectedFields(map.fields(), possibleFields), DeclaredJsonUnwind.through(jsonFields, map));
                case TransformBody.Unwind unwind -> expanded(unwind);
                case TransformBody.Filter ignored -> this;
                case TransformBody.Union ignored -> this;
                default -> new ParentKeyState(candidates, name -> false, name -> true, Set.of());
            };
        }

        private ParentKeyState expanded(TransformBody.Unwind unwind) {
            String locator = UnwindWriteKeys.elementLocator(unwind);
            List<Set<String>> key = candidates;
            if (locator != null && !key.isEmpty() && key.stream().noneMatch(names -> names.contains(locator))) {
                key = new ArrayList<>(candidates);
                key.add(Set.of(locator));
                key = List.copyOf(key);
            }
            Predicate<String> added = name ->
                    name.equals(unwind.path()) || name.equals(unwind.includeArrayIndex())
                            || name.equals(unwind.elementKey());
            return new ParentKeyState(key, added.or(knownFields), added.or(possibleFields), DeclaredJsonUnwind.through(jsonFields, unwind));
        }
    }

    private static TapstateException unresolvedParentKey(String step, String stream, String reason) {
        return new TapstateException(ActuationError.UNWIND_PARENT_KEY_UNRESOLVED,
                Map.of("step", step, "stream", stream, "reason", reason), null);
    }

    /**
     * The sink-writer factory for a pipeline's view. It differs from a serve.sync element in exactly one
     * place: the element names the source it writes to, while a view does not name one at all - the
     * deployment's managed state store is resolved on the view's behalf. Everything after that is the
     * same seam the sync path uses, so a view is written by the same writer over the same binding.
     *
     * <p>Write mode and full-load policy are the view's own, with the defaults a sync element has: upsert,
     * because a view converges on its key, and keeping the rows already there on a new full load. The ddl
     * policy stays the sync default -- it governs how an incoming schema change is handled, not whether the
     * target may be created, so refusing to drift costs the materialization nothing.
     */
    private SupplierEx<? extends SinkWriter> viewSink(
            PipelineResource pipeline, ViewBlock view, Map<String, TargetTable> targets,
            Set<String> viewStreams, Function<FromRef, List<String>> sourceStreams,boolean freshFullLoad,ExecutionFence fence,
            TargetPreparations targetPreparations,Runnable targetGuard) {
        if (!(view instanceof ViewBlock.Inline inline)) {
            throw new IllegalArgumentException(
                    "view block is a use-reference; resolve it to an inline view first");
        }
        // Resolve first: it holds the simpler facts - a missing key among them - and a view without a
        // key has nothing for the identity gate to compare. Review found the reverse order turning the
        // coded missing-key refusal into a bare NullPointerException inside the gate.
        String storeId = viewStoreId();
        ViewTargetResolver.ViewTarget target = ViewTargetResolver.resolve(inline, storeId);
        boolean alternateKey = requireKeyIsTheFeedIdentity(
                pipeline, inline, targets, sourceStreams);
        // Coded rather than bare, unlike a source the author named: this store is the deployment's, so
        // its absence is a condition an operator acts on rather than a defect on this side.
        SourceResource store = artifacts().get(target.sourceId())
                .filter(SourceResource.class::isInstance)
                .map(SourceResource.class::cast)
                .orElseThrow(() -> new TapstateException(ActuationError.VIEW_STORE_NOT_CONFIGURED,
                        Map.of("store", target.sourceId()), null));
        // Managed deployments resolve the validated binding above; capture-shaped targets remain invalid.
        if (store.mode() != null || store.tables() != null) {
            throw new TapstateException(ActuationError.VIEW_STORE_IS_A_CAPTURE_SOURCE,
                    Map.of("store", target.sourceId()), null);
        }
        // Last of the three, and in this order deliberately: the two above are answered from the store's
        // own record and cost nothing, so a misconfiguration is named without ever touching the network.
        // Only once the resource is known to be the deployment's store is it worth asking whether it
        // answers.
        storeReachability.requireReachable(
                target.sourceId(), store.connector(), store.config());
        // Keyed by every source table that can reach the view, all answering with the one collection.
        // The sink resolves a target by the table a row came from, so a view - which collapses those
        // tables into a single object - has to answer to each of their names. Keyed by the view's own
        // name instead, every lookup misses and the rows land under the source table: the right rows,
        // silently in the wrong collection, which no topology assertion can see.
        Map<String, TargetTable> bySourceTable = new LinkedHashMap<>();
        for (String sourceTable : viewStreams) {
            bySourceTable.put(sourceTable,
                    viewTargetTable(target, targets == null ? null : targets.get(sourceTable)));
        }
        SupplierEx<SinkWriter> writer = sinkWriterBinder.bindView(
                store.connector(), store.config(), writeMode(inline.writeMode()), DdlPolicy.FAIL, bySourceTable,
                new PipelineNode(pipeline.id(), inline.id()), onFullLoad(inline.onFullLoad()), freshFullLoad);
        writer=sinkWriterBinder.scoped(writer,fence,targetPreparations,targetGuard);
        String viewId = inline.id();
        String viewKey = inline.primaryKey();
        // A unique current value says nothing about what the capture stream puts in an earlier image.
        // Guard only an accepted alternate identity: the discovered primary identity is the capture
        // contract already used throughout the pipeline, while an alternate has no such guarantee.
        return alternateKey ? ViewSinkWriters.requiringAlternateKeyInBeforeImage(writer, viewId, viewKey) : writer;
    }

    /**
     * Refuses a view whose single key cannot safely identify what feeds it, before anything binds.
     *
     * <p>The view sink upserts every stream on the view's declared key and indexes it uniquely, so the
     * key has to be what the feed converges on. Two shapes break that and neither says anything at
     * write time: an assembly keyed on more columns than the view's key collapses distinct roots onto
     * one document, and several tables feeding one view take turns overwriting each other wherever
     * their key values coincide. Both land rows in the right collection with a right-looking count on
     * any single snapshot, which is why they are refused here by name instead.
     *
     * <p>What feeds the view is resolved by walking its from-reference down to leaves: a nest step is
     * one assembled stream carrying its explicitly declared root key, a source id is each of its
     * tables, anything else is one table. A regex names many upstreams by construction and is refused
     * as such.
     *
     * <p>A discovered primary key is only a default, and an explicitly selected view key takes
     * precedence over it - but precedence is not a waiver of proof that the chosen key can do the job.
     * So an alternate is accepted only from an index discovery established constrains every row. A
     * bare unique bit is not that: stores report it for indexes that skip the rows they do not qualify
     * and for columns whose nulls they never compare, and most discovery carries the bit with nothing
     * beside it to tell those apart. Where nothing proved the alternate, the primary key is what the
     * view has to key on. The return value says the accepted identity is such an alternate, so its
     * writer can require the key in update and delete before images before applying either change.
     */
    private static boolean requireKeyIsTheFeedIdentity(PipelineResource pipeline, ViewBlock.Inline view,
            Map<String, TargetTable> targets, Function<FromRef, List<String>> sourceStreams) {
        List<String> streams = new ArrayList<>();
        List<TransformBody.Nest> assemblies = new ArrayList<>();
        collectFeed(pipeline, view.from(), sourceStreams, streams, assemblies, new HashSet<>());
        Set<String> tables = new LinkedHashSet<>();
        int unresolved = 0;
        for (String stream : streams) {
            TargetTable model = targets == null ? null : targets.get(stream);
            if (model == null) {
                unresolved++;
            } else {
                tables.add(model.name());
            }
        }
        if (tables.size() + unresolved + assemblies.size() > 1) {
            throw new TapstateException(ActuationError.VIEW_FED_BY_MANY_TABLES,
                    Map.of("view", view.id(), "tables", String.join(", ", streams)), null);
        }
        if (assemblies.size() == 1) {
            requireKeyIs(view, assemblies.getFirst().root().key());
            return false;
        }
        // An undiscovered table has no identity claim to compare, so the view remains usable before
        // discovery. Once discovery has supplied a model, the selected key is either the identity that
        // model records for every row, or an index discovery proved constrains every one of them.
        boolean alternate = false;
        for (String stream : streams) {
            TargetTable model = targets == null ? null : targets.get(stream);
            if (model != null) {
                List<String> selected = List.of(view.primaryKey());
                List<String> discoveredKey = model.fields().stream()
                        .filter(TargetField::primaryKey).map(TargetField::name).toList();
                if (selected.equals(discoveredKey)) {
                    continue;
                }
                if (model.indexes().stream().filter(TargetIndex::constrainsEveryRow)
                        .anyMatch(index -> index.fields().equals(selected))) {
                    alternate = true;
                    continue;
                }
                refuseKey(view, discoveredKey.isEmpty() ? claimedIdentity(model) : discoveredKey);
            }
        }
        return alternate;
    }

    /**
     * What a refusal names where discovery recorded no primary key: the first uniqueness the source
     * claimed, which is the nearest thing to an identity there is to point an author at, or nothing
     * where it claimed none. Naming it is not accepting it - the gate above has already refused it for
     * want of proof, and an author reading that refusal still has to be told what discovery did record.
     */
    private static List<String> claimedIdentity(TargetTable model) {
        return model.indexes().stream().filter(TargetIndex::unique)
                .map(TargetIndex::fields).findFirst().orElse(List.of());
    }

    /** One refusal for every feed shape: the view's single key must be exactly this identity. */
    private static void requireKeyIs(ViewBlock.Inline view, List<String> identity) {
        if (identity == null || !identity.equals(List.of(view.primaryKey()))) {
            refuseKey(view, identity);
        }
    }

    /** The refusal itself, naming the identity the view should have keyed on. */
    private static void refuseKey(ViewBlock.Inline view, List<String> identity) {
        throw new TapstateException(ActuationError.VIEW_KEY_NOT_FEED_IDENTITY,
                Map.of("view", view.id(), "key", String.valueOf(view.primaryKey()),
                        "identity", identity == null ? "(none)" : String.join(", ", identity)),
                null);
    }

    private static List<String> feedStreams(Map<String, SourceVertex> vertices, List<String> keys) {
        return keys.stream().map(key -> {
            SourceVertex source = vertices.get(key);
            return source == null ? key : source.stream();
        }).toList();
    }

    /** Resolves one from-reference to the leaf streams it names; see the gate above for the reading. */
    private static void collectFeed(PipelineResource pipeline, FromRef from,
            Function<FromRef, List<String>> sourceStreams, List<String> streams,
            List<TransformBody.Nest> assemblies, Set<String> visited) {
        if (!(from instanceof FromRef.Literal literal)) {
            // A regex is many upstreams by construction; two entries make the count say so.
            streams.add(from.toString());
            streams.add(from.toString());
            return;
        }
        String ref = literal.ref();
        if (!visited.add(ref)) {
            return;
        }
        Step step = stepOf(pipeline, ref);
        if (step != null) {
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest) {
                assemblies.add(nest);
                return;
            }
            // A join is one stream of its own, not the tables under it. Passing through counted its
            // sources instead and refused every join that feeds a view as "fed by many tables" - a
            // shape the product's own valid corpus writes, so the validator accepted a pipeline the
            // builder then would not build. Its identity is the target model registered for the step,
            // which the branch below reads like any other single stream's.
            if (step instanceof Step.Inline inline && (inline.body() instanceof TransformBody.Join
                    || inline.body() instanceof TransformBody.Aggregate)) {
                streams.add(step.id());
                return;
            }
            // A plain transform passes through whatever feeds it.
            for (FromRef upstream : refsOf(step.from())) {
                collectFeed(pipeline, upstream, sourceStreams, streams, assemblies, visited);
            }
            return;
        }
        // Use the DAG's original source resolution once. A selected stream may itself look qualified.
        streams.addAll(sourceStreams.apply(from));
    }

    private static Step stepOf(PipelineResource pipeline, String id) {
        if (pipeline.transforms() == null) {
            return null;
        }
        for (Step step : pipeline.transforms()) {
            if (step.id().equals(id)) {
                return step;
            }
        }
        return null;
    }

    private static List<FromRef> refsOf(FromClause from) {
        if (from instanceof FromClause.Flow flow) {
            return flow.refs();
        }
        if (from instanceof FromClause.Aliases aliases) {
            return List.copyOf(aliases.aliases().values());
        }
        return List.of();
    }

    /**
     * Refuses a run whose retained progress no one sink can answer for, before the run opens anything: the
     * pipeline's retained state has to be cleared and its data loaded again, or a new starting point accepted on
     * purpose. Where reading starts is not progress a sink made, so a ring cursor alone does not count.
     *
     * <p>Before each sink kept its own progress, a source node kept one confirmed position - moved by
     * whichever of its sinks confirmed first - and one list of the loads its sinks had finished. Where more than
     * one sink reads it, that position may be one only the fastest sink reached, and resuming from it would skip
     * for good what a slower sink had not written; so such progress, with nothing kept per writer beside it, is
     * refused. A source node only one sink reads is exempt, since whatever position it holds, that sink
     * reached. Progress a pipeline kept under its own name, from before each of its source nodes had a record of
     * its own, is the capture's to refuse as it registers the source, with the diagnostic for recovery it cannot
     * prove.
     */
    private void refuseProgressNoSinkCanAnswerFor(
            String pipelineId, PipelineResource pipeline, Map<String, SourceVertex> sourceVertices) {
        Map<String, String> sourceKeyByTable = sourceKeyByTable(sourceVertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(sourceVertices);
        Set<String> stepIds = stepIds(pipeline);
        Map<SourceNode, Integer> sinksBySource = new LinkedHashMap<>();
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null && !serve.sync().isEmpty()) {
            Set<String> read = sourceIdsReaching(
                    pipeline, serve.from(), sourceKeyByTable, sourceKeysById, sourceVertices, stepIds);
            int sinks = serve.sync().size();
            sourceNodesOf(read, sourceVertices).forEach(node -> sinksBySource.merge(node, sinks, Integer::sum));
        }
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            Set<String> read = sourceIdsReaching(
                    pipeline, FromClause.list(view.from()), sourceKeyByTable, sourceKeysById, sourceVertices, stepIds);
            sourceNodesOf(read, sourceVertices).forEach(node -> sinksBySource.merge(node, 1, Integer::sum));
        }
        sinksBySource.forEach(
                (node, sinks) -> {
                    if (sinks > 1 && heldForEverySinkAtOnce(node.chain(), node.consumerId())) {
                        throw new TapstateException(
                                IoError.SINK_WRITER_PROGRESS_AMBIGUOUS,
                                Map.of(PIPELINE_PARAMETER, pipelineId),
                                null);
                    }
                });
    }

    /** Where one source node keeps its progress: the chain it reads, and the consumer naming it there. */
    private record SourceNode(String chain, String consumerId) {
        static SourceNode of(SourceVertex vertex) {
            return new SourceNode(vertex.resolution().chainId().value(), vertex.consumerId());
        }
    }

    /** The source nodes named in {@code sourceIds}, each once however many of its tables the pipeline reads. */
    private static Set<SourceNode> sourceNodesOf(Set<String> sourceIds, Map<String, SourceVertex> sourceVertices) {
        Set<SourceNode> nodes = new LinkedHashSet<>();
        sourceVertices.values().forEach(vertex -> {
            if (sourceIds.contains(vertex.sourceId())) {
                nodes.add(SourceNode.of(vertex));
            }
        });
        return nodes;
    }

    /**
     * Whether {@code consumerId} holds progress on {@code chain} recorded once for all its sinks - a confirmed
     * position, or a load marked finished - with no writer's own progress kept beside it. A position at the load's
     * seam is not such progress: it sits beneath every change, so a run resuming from it reads them all again and
     * skips nothing any sink held, which is also why a direct channel's capture may record one before any run of
     * its sinks has begun.
     */
    private boolean heldForEverySinkAtOnce(String chain, String consumerId) {
        boolean recordedForAll = storePort.meta().read(chain)
                .flatMap(meta -> meta.consumerOffset(consumerId))
                .map(consumer -> consumer.sinkAcked() != null
                                && consumer.sinkAcked().order() != null
                                && consumer.sinkAcked().order().seq() != SourceOrder.SNAPSHOT_SEQ
                        || !consumer.snapshotCompletedTables().isEmpty())
                .orElse(false);
        return recordedForAll && storePort.meta().writerRun(chain, consumerId).isEmpty();
    }

    /** The input bindings whose rows can reach one terminal reference. */
    private static Set<String> sourceIdsReaching(
            PipelineResource pipeline,
            FromClause from,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds) {
        Set<String> sourceIds = new LinkedHashSet<>();
        for (FromRef ref : refsOf(from)) {
            collectSourceIds(pipeline, ref, sourceKeyByTable, sourceKeysById, sourceVertices,
                    stepIds, sourceIds, new HashSet<>());
        }
        return sourceIds;
    }

    /** Walks a terminal reference backwards through transforms and views to its source leaves. */
    private static void collectSourceIds(
            PipelineResource pipeline,
            FromRef from,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds,
            Set<String> sourceIds,
            Set<String> visiting) {
        ViewBlock.Inline view = inlineViewNamed(pipeline, from);
        if (view != null) {
            collectSourceIds(pipeline, view.from(), sourceKeyByTable, sourceKeysById, sourceVertices,
                    stepIds, sourceIds, visiting);
            return;
        }
        for (String key : upstreams(
                from, sourceKeyByTable, sourceKeysById, sourceVertices, stepIds)) {
            SourceVertex source = sourceVertices.get(key);
            if (source != null) {
                sourceIds.add(source.sourceId());
                continue;
            }
            Step step = stepOf(pipeline, key);
            if (step != null && visiting.add(key)) {
                for (FromRef upstream : refsOf(step.from())) {
                    collectSourceIds(pipeline, upstream, sourceKeyByTable, sourceKeysById,
                            sourceVertices, stepIds, sourceIds, visiting);
                }
            }
        }
    }

    /**
     * Each nest step with nothing to assemble, with the streams its root's rows arrive on - which are the streams
     * they leave it on, since such a nest passes each row on as it came.
     */
    private static Map<String, Set<String>> passedOnStreams(
            PipelineResource pipeline,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds) {
        Map<String, Set<String>> passedOn = new LinkedHashMap<>();
        for (Step step : pipeline.transforms() == null ? List.<Step>of() : pipeline.transforms()) {
            FromRef root = passthroughNestRoot(step);
            if (root != null) {
                passedOn.put(step.id(), streamsReaching(pipeline, root,
                        sourceKeyByTable, sourceKeysById, sourceVertices, stepIds));
            }
        }
        return passedOn;
    }

    private static FromRef passthroughNestRoot(Step step) {
        return step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest
                && (nest.root().embed() == null || nest.root().embed().isEmpty()) ? assemblyRoot(step) : null;
    }

    /**
     * The streams a sink's rows arrive on. An embed-free nest forwards its root streams, so its
     * projected target contributes to those streams' models.
     *
     * <p>A sink names one target per stream. So a stream that reaches it both as such a nest's documents and another
     * way can share a target model where the routes land in the same table on the same key.
     * A different table or key is refused before anything opens.
     */
    private static Set<String> landing(String pipelineId, Set<String> streams, Map<String, TargetTable> targets,
            Map<String, Set<String>> passedOn) {
        return landing(pipelineId, streams, targets, passedOn, new LinkedHashMap<>());
    }

    private static Set<String> landing(String pipelineId, Set<String> streams, Map<String, TargetTable> targets,
            Map<String, Set<String>> passedOn, Map<String, List<String>> landedBy) {
        return landing(pipelineId, streams, targets, passedOn, landedBy, null);
    }

    private static Set<String> landing(String pipelineId, Set<String> streams, Map<String, TargetTable> targets,
            Map<String, Set<String>> passedOn, Map<String, List<String>> landedBy,
            java.util.function.Consumer<TapstateException> catalogProblem) {
        Set<String> landing = new LinkedHashSet<>(streams);
        Set<String> conflicted = new HashSet<>();
        for (String stream : streams) {
            TargetTable target = targets.get(stream);
            if (target == null || !passedOn.containsKey(stream)) {
                continue;
            }
            Set<String> seen = new HashSet<>();
            Deque<String> pending = new ArrayDeque<>(passedOn.get(stream));
            while (!pending.isEmpty()) {
                String arriving = pending.pop();
                if (!seen.add(arriving)) {
                    continue;
                }
                if (passedOn.containsKey(arriving)) {
                    // One nest with nothing to assemble reading another: its rows are that one's rows.
                    pending.addAll(passedOn.get(arriving));
                    continue;
                }
                landing.remove(stream);
                var routes = landedBy.computeIfAbsent(arriving, ignored -> new ArrayList<>());
                if (routes.isEmpty() && streams.contains(arriving)) routes.add(arriving);
                routes.add(stream);
                if (routes.size() == 1) {
                    landing.add(arriving);
                    targets.put(arriving, target);
                } else {
                    try {
                        requireSameLanding(pipelineId, arriving, stream, routes.getFirst(), targets.get(arriving), target);
                    } catch (TapstateException unavailable) {
                        if (catalogProblem == null) throw unavailable;
                        catalogProblem.accept(unavailable);
                        conflicted.add(arriving);
                        continue;
                    }
                    targets.put(arriving, mergeLandingTargets(targets.get(arriving), target));
                }
            }
        }
        if (!conflicted.isEmpty()) {
            landing.removeAll(conflicted);
            conflicted.forEach(targets::remove);
            conflicted.forEach(landedBy::remove);
        }
        return landing;
    }

    private static void requireSameLanding(String pipeline, String arriving, String stream, String other,
            TargetTable previous, TargetTable next) {
        if (!landsAlike(previous, next)) {
            throw new TapstateException(ActuationError.STREAM_LANDS_TWO_WAYS,
                    Map.of(PIPELINE_PARAMETER, pipeline, "stream", arriving, "nest", stream, "other", other), null);
        }
    }

    /** Whether two targets land a row alike: in the same table, matched on the same key. */
    private static boolean landsAlike(TargetTable one, TargetTable other) {
        return one != null && other != null && one.name().equals(other.name())
                && keyColumnsOf(one).equals(keyColumnsOf(other));
    }

    private static TargetTable mergeLandingTargets(TargetTable first, TargetTable second) {
        if (first.equals(second)) return first;
        Map<String, TargetField> fields = new LinkedHashMap<>();
        first.fields().forEach(field -> fields.put(field.name(), field));
        second.fields().forEach(field -> fields.merge(field.name(), field,
                StoreBackedDagSource::mergeLandingField));
        Set<TargetIndex> indexes = new LinkedHashSet<>(first.indexes());
        indexes.addAll(second.indexes());
        // A unique index must be valid on every route that writes to the table.
        indexes.removeIf(index -> index.unique()
                && (!first.indexes().contains(index) || !second.indexes().contains(index)));
        return TargetModelResolver.keyedOn(new TargetTable(first.name(), List.copyOf(fields.values()),
                List.copyOf(indexes), first.unwindIdentity()), keyColumnsOf(first));
    }

    private static TargetField mergeLandingField(TargetField first, TargetField second) {
        boolean sameNumericType = Objects.equals(first.numericType(), second.numericType());
        String declaration = sameNumericType && Objects.equals(first.type(), second.type()) ? first.type() : null;
        return new TargetField(first.name(), declaration,
                first.primaryKey(),
                first.inferredType() == second.inferredType() ? first.inferredType() : TapstateType.UNKNOWN,
                sameNumericType ? first.numericType() : null,
                Objects.equals(first.stringType(), second.stringType()) ? first.stringType() : null);
    }

    /** The stream ids a terminal sink can receive: source tables, or a nest step's assembled stream id. */
    private static Set<String> streamsReaching(
            PipelineResource pipeline,
            FromClause from,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds) {
        Set<String> streams = new LinkedHashSet<>();
        for (FromRef ref : refsOf(from)) {
            collectStreams(pipeline, ref, sourceKeyByTable, sourceKeysById, sourceVertices,
                    stepIds, streams, new HashSet<>());
        }
        return streams;
    }

    /** The view form remains a single reference; keep its terminal walk scalar. */
    private static Set<String> streamsReaching(
            PipelineResource pipeline,
            FromRef from,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds) {
        Set<String> streams = new LinkedHashSet<>();
        collectStreams(pipeline, from, sourceKeyByTable, sourceKeysById, sourceVertices,
                stepIds, streams, new HashSet<>());
        return streams;
    }

    /** Resolves the stream names preserved through stateless steps and replaced by a nest assembly. */
    private static void collectStreams(
            PipelineResource pipeline,
            FromRef from,
            Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds,
            Set<String> streams,
            Set<String> visiting) {
        collectStreams(pipeline, from, sourceKeyByTable, sourceKeysById, sourceVertices,
                stepIds, streams, visiting, StreamWalk.TERMINAL, ignored -> true);
    }

    private enum StreamWalk { TERMINAL, INPUTS, OUTPUT_ROOTS }

    /** Uses the write path's physical reference resolution for request-local input lineage. */
    private static boolean collectStreams(
            PipelineResource pipeline, FromRef from, Map<String, String> sourceKeyByTable,
            Map<String, List<String>> sourceKeysById, Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds, Set<String> streams, Set<String> visiting,
            StreamWalk walk, java.util.function.Predicate<FromRef> available) {
        var graph = new StreamGraph(pipeline, sourceVertices, sourceKeyByTable, sourceKeysById, stepIds);
        return new StreamTraversal(graph, streams, visiting, walk, available).collect(from);
    }

    private record StreamTraversal(StreamGraph graph, Set<String> streams, Set<String> visiting,
            StreamWalk walk, Predicate<FromRef> available) {
        private boolean collect(FromRef from) {
            ViewBlock.Inline view = inlineViewNamed(graph.pipeline(), from);
            if (view != null) return collectView(view);
            if (!available.test(from)) return false;
            List<String> keys = graph.upstreamsOf(from);
            if (walk == StreamWalk.INPUTS && keys.isEmpty()) return false;
            for (String key : keys) {
                if (!collectKey(key)) return false;
            }
            return true;
        }

        private boolean collectView(ViewBlock.Inline view) {
            if (walk == StreamWalk.TERMINAL) return collect(view.from());
            String alias = "view:" + view.id();
            if (!visiting.add(alias)) return false;
            try {
                return collect(view.from());
            } finally {
                visiting.remove(alias);
            }
        }

        private boolean collectKey(String key) {
            SourceVertex source = graph.vertices().get(key);
            if (source != null) {
                streams.add(source.stream());
                return true;
            }
            Step step = stepOf(graph.pipeline(), key);
            if (step == null) return walk == StreamWalk.TERMINAL;
            // Assemblies replace terminal streams, but every source feeding them contributes freshness.
            if (walk == StreamWalk.TERMINAL && step instanceof Step.Inline inline && publishesOwnStream(inline.body())) {
                streams.add(step.id());
                return true;
            }
            if (!visiting.add(key)) return walk == StreamWalk.TERMINAL;
            try {
                FromRef root = walk == StreamWalk.OUTPUT_ROOTS ? assemblyRoot(step) : null;
                if (root != null) return collect(root);
                for (FromRef upstream : refsOf(step.from())) {
                    if (!collect(upstream)) return false;
                }
                return true;
            } finally {
                if (walk != StreamWalk.TERMINAL) visiting.remove(key);
            }
        }
    }

    private static boolean publishesOwnStream(TransformBody body) {
        return body instanceof TransformBody.Nest || body instanceof TransformBody.Join
                || body instanceof TransformBody.Aggregate;
    }

    /** A declared view is a data alias for what it reads, not a producer vertex of its own. */
    private static ViewBlock.Inline inlineViewNamed(PipelineResource pipeline, FromRef from) {
        if (from instanceof FromRef.Literal literal
                && pipeline.view() instanceof ViewBlock.Inline view
                && view.id().equals(literal.ref())) {
            return view;
        }
        return null;
    }

    /**
     * The target model one stream materializes under: the view's resolved collection and indexes, carrying
     * that stream's own fields. Answered per stream rather than once for the view, because the fields are
     * where the key lives and the key is what an upsert converges on - and the streams reaching one view
     * do not share one. A nest's assembled documents are keyed on the root's key, which is a different
     * column list from any single source table's, so one descriptor shared across every stream can carry
     * at most one of them right. Collapsing them instead costs the key entirely: the documents land in the
     * right collection with nothing to match on, and every re-sent root accumulates beside the one it
     * should have replaced. This is the shape the serve path already resolves per stream.
     */
    private static TargetTable viewTargetTable(
            ViewTargetResolver.ViewTarget target, TargetTable stream) {
        List<TargetField> streamFields = stream == null ? List.of() : stream.fields();
        List<TargetField> fields = new ArrayList<>(streamFields.size() + 1);
        // The key first and always, carrying the stream's type for it when the stream declares one. A
        // view names its own key, so it has one to be matched on before any discovery has run - and a
        // type it could not resolve is left for the connector to infer rather than standing in the way.
        TargetField streamKey = streamFields.stream().filter(field -> field.name().equals(target.primaryKey()))
                .findFirst().orElse(null);
        fields.add(streamKey == null ? new TargetField(target.primaryKey(), null, true)
                : new TargetField(streamKey.name(), streamKey.type(), true, streamKey.inferredType(), streamKey.numericType(), streamKey.stringType()));
        for (TargetField field : streamFields) {
            if (!field.name().equals(target.primaryKey())) {
                fields.add(new TargetField(field.name(), field.type(), false, field.inferredType(), field.numericType(), field.stringType()));
            }
        }
        return new TargetTable(target.collection(), fields, target.indexes());
    }

    /**
     * What a nest node needs that the engine will not decide: the table behind each embedded alias, where
     * each vertex keeps its state, and where a change that can never reach a document goes.
     *
     * <p>Supplied whether or not the pipeline has a nest in it. It costs a walk of the transforms and
     * nothing else, and the alternative — deciding here that a pipeline has no nest — is a second place
     * that has to agree with the builder about what a nest is.
     *
     * <p>State goes in a map of the member's own, one per vertex, named by what the topology computed for
     * that vertex - so a vertex addresses the same entries across restarts and across the several processor
     * instances a vertex is run as. Whether those entries outlive the member is decided where the member is
     * configured: with a store behind the maps a restart reads a key back as it is asked for, and without
     * one the state is rebuilt by replay, which is what the earlier build promised and no more. Dropped
     * changes are counted and warned about rather than routed anywhere, because where they should go has
     * not been decided; counting them is the part that is not in question.
     *
     * <p>It also carries the read side of the durable frontier, which is how an assembler learns that a
     * root it deleted can no longer be built back by a replay and its record may be dropped. Without it
     * every deletion would leave something behind for as long as the job runs.
     *
     * <p>The last of the five is what makes the state layer's own name a checked thing rather than an
     * assumed one: the paths a nest keeps state under are written down as it is built and compared against
     * on the way up. Editing an embed's path is otherwise silent - it renames where the state is kept
     * without moving anything into it, and the tree rebuilds from empty while the pipeline reports that it
     * resumed.
     */
    /**
     * The numbers this pipeline's nests are held to, and the maps they apply to. Compiled here from the
     * same tree the topology and the teardown names come from, so a budget cannot end up on a namespace no
     * vertex writes to while the ones that are written to run on the deployment's number.
     */
    @Override
    public NestCapacity capacityOf(String pipelineId) {
        PipelineResource pipeline = StoredArtifacts.requirePipeline(artifacts(), pipelineId);
        if (!PipelineDagBuilder.hasNest(pipeline)) {
            return NestCapacity.none();
        }
        Map<String, NestTable> byAlias = nestTablesByAlias(pipeline, sourceTablesByName(sourceVertices(pipeline)));
        var stores = storePort.operatorStateStores();
        String defaultDatabase = stores.defaultDatabase();
        Map<String, String> databases = PipelineDagBuilder.nestStateDatabases(
                pipeline, byAlias::get, defaultDatabase);
        databases.values().stream().distinct().forEach(stores::inDatabase);
        return new NestCapacity(databases,
                PipelineDagBuilder.nestSettings(pipeline, byAlias::get, nestSettings));
    }

    /**
     * What a join node needs that the engine will not work out: its SQL compiled into a plan, the key
     * the driving source's rows are identified by, and where the state lives.
     *
     * <p>Compiled here rather than on the member, and once rather than per vertex. The library that
     * parses and validates SQL is granted to one core module and the runtime ring cannot see it, so a
     * plan built member-side would mean putting that library where the ring rules say it may not go -
     * and building it twice would mean two answers to the same question with nothing comparing them.
     *
     * <p>A pipeline with no join step compiles nothing and asks nothing of the schema store.
     */
    private JoinBinding joinBinding(Map<String,CompiledJoin> byStep) {
        return joinBinding(byStep, JoinStoresBinding.onTheCluster(), 0);
    }
    private JoinBinding joinBinding(Map<String, CompiledJoin> byStep, JoinStoresBinding stores, long stateGeneration) {
        return new JoinBinding(
                step -> compiledJoin(byStep, step).plan(),
                step -> compiledJoin(byStep, step).factKeyColumns(),
                step -> compiledJoin(byStep, step).dimensionRowKeyColumns(),
                stores,
                new LoggingDimensionRowDisplacedAlert(stateGeneration));
    }

    /**
     * Every join step of a stored pipeline, compiled exactly the way a start compiles it, keyed by step
     * id; empty where the pipeline has no join.
     *
     * <p>Offered rather than reimplemented next door on purpose. Whoever reports what a join produces
     * has to be answering the same question a start answers, and a second implementation of a
     * derivation is two answers with nothing comparing them - which here would mean a report saying the
     * columns are fine and a start refusing them, or the reverse.
     */
    Map<String, CompiledJoin> compiledJoinsOf(String pipelineId) {
        PipelineResource pipeline = PipelineInlining.inline(
                StoredArtifacts.requirePipeline(artifacts(), pipelineId), artifacts());
        return compiledJoins(pipeline, sourceTablesByName(sourceVertices(pipeline)));
    }

    /** Every join step of this pipeline, compiled, keyed by step id; empty where there is no join. */
    private Map<String, CompiledJoin> compiledJoins(
            PipelineResource pipeline, Map<String, SourceVertex> sourceTables) {
        Map<String, CompiledJoin> byStep = new LinkedHashMap<>();
        if (pipeline.transforms() != null) {
            Set<String> stepIds = stepIds(pipeline);
            for (Step step : pipeline.transforms()) {
                if (step instanceof Step.Inline inline
                        && inline.body() instanceof TransformBody.Join join) {
                    byStep.put(step.id(), compileJoin(inline, join, sourceTables, stepIds));
                }
            }
        }
        return byStep;
    }

    private static CompiledJoin compiledJoin(Map<String, CompiledJoin> byStep, Step step) {
        CompiledJoin compiled = byStep.get(step.id());
        if (compiled == null) {
            throw new IllegalStateException("no join was compiled for step '" + step.id() + "'");
        }
        return compiled;
    }

    private static boolean referencesStep(FromRef ref, Set<String> stepIds) {
        return ref instanceof FromRef.Literal literal && stepIds.contains(literal.ref());
    }

    /**
     * One join step's plan and the source-declared keys that identify its driving and dimension rows.
     *
     * <p>Each alias the step declares is registered under both the name the author aliased it to and
     * the table it reads, because the SQL may name either: {@code FROM orders o} and {@code FROM o}
     * are both written, and the plan's source name comes out as the alias in both spellings - which is
     * what the graph then resolves the upstream vertex by.
     *
     * <p>Columns are reported nullable whatever the source said, because a discovered field carries no
     * nullability. That widens the output row's declared types and never narrows them: claiming NOT
     * NULL for a column that turns out to hold one is the direction that produces a wrong promise.
     */
    private CompiledJoin compileJoin(Step.Inline step, TransformBody.Join join,
            Map<String, SourceVertex> sourceTables, Set<String> stepIds) {
        return compileJoin(step, join, sourceTables, stepIds, this::tableForVertex);
    }

    private CompiledJoin compileJoin(Step.Inline step, TransformBody.Join join,
            Map<String, SourceVertex> sourceTables, Set<String> stepIds,
            java.util.function.Function<SourceVertex, SourceTable> lookup) {
        var inputs = new LinkedHashMap<String, NodeModelEvidence>();
        Map<String, List<String>> keyByTable = new LinkedHashMap<>();
        Map<String, String> tableByName = new LinkedHashMap<>();
        List<io.tapstate.core.sql.SourceTable> tables = new ArrayList<>();
        if (step.from() instanceof FromClause.Aliases aliases) {
            aliases.aliases().forEach((alias, ref) -> {
                // A step's output has no discovered columns and no key, so the SQL could resolve none of
                // its columns and the refusal would arrive as a column-resolution error on every start.
                // Validation refuses this shape; a pipeline stored before it did is refused here, coded,
                // so the start fails with the reason rather than being retried for ever.
                if (referencesStep(ref, stepIds)) {
                    throw new TapstateException(ActuationError.JOIN_INPUT_NOT_A_TABLE,
                            Map.of("step", step.id(), "alias", alias, "ref", referenceOf(ref)), null);
                }
                String tableName = nestTableName(ref, sourceTables);
                SourceVertex vertex = sourceTables.get(tableName);
                SourceTable table = vertex == null ? null : lookup.apply(vertex);
                List<String> key = ref instanceof FromRef.Literal && table != null ? table.primaryKey() : List.of();
                List<io.tapstate.core.sql.SourceColumn> columns = table == null ? List.of() : table.fields().stream()
                        .map(field -> new io.tapstate.core.sql.SourceColumn(field.name(), field.type(), true)).toList();
                if (table != null) inputs.put(alias, TargetModelResolver.capturedSourceOutput(
                        draftEvidenceSource(alias, vertex, table), table).evidence());
                keyByTable.put(tableName, key);
                keyByTable.put(alias, key);
                // Both spellings answer with the real table, because the plan calls a source whichever
                // of the two the SQL wrote and the target has to be named after the table either way.
                tableByName.put(tableName, tableName);
                tableByName.put(alias, tableName);
                tables.add(new io.tapstate.core.sql.SourceTable(alias, columns));
                if (!alias.equals(tableName)) {
                    tables.add(new io.tapstate.core.sql.SourceTable(tableName, columns));
                }
            });
        }
        List<io.tapstate.core.sql.SourceTable> derivedFrom = List.copyOf(tables);
        io.tapstate.core.sql.JoinPlan plan;
        try {
            plan = io.tapstate.core.sql.SqlFrontEnd.derive(join.sql(), derivedFrom);
        } catch (io.tapstate.core.sql.SqlFrontEndException invalid) {
            // Validation only parses the SQL: the columns it resolves against are the discovered ones,
            // which only exist here. A statement that does not resolve against them fails the same way
            // on every start, so it is refused with a code - which is what lets the pipeline end up
            // failed with the reason instead of retried for ever.
            throw new TapstateException(ActuationError.JOIN_SQL_INVALID,
                    Map.of("step", step.id(), "detail", diagnosis(invalid)), invalid);
        }
        // Every source the plan carries has to be one the step declared, because the alias is what the
        // wiring resolves an upstream through. The SQL may spell a source either way - the alias, or the
        // table it stands for, both of which were registered above so that the front end accepts what an
        // author writes - and only one of the two spellings survives into the plan's source names.
        Set<String> declaredAliases = step.from() instanceof FromClause.Aliases declared
                ? declared.aliases().keySet()
                : Set.of();
        // A source the front end added for an OR alternative answers to the alias it stands in for.
        for (io.tapstate.core.sql.JoinTree.Source source : plan.from().sources()) {
            if (!declaredAliases.contains(source.declared())) {
                throw new TapstateException(ActuationError.JOIN_SOURCE_NOT_DECLARED,
                        Map.of("step", step.id(), "name", source.declared()), null);
            }
            if (!source.declared().equals(source.name())) {
                tableByName.put(source.name(), tableByName.getOrDefault(source.declared(), source.table()));
            }
        }
        String driving = plan.factSource().table();
        List<String> key = keyByTable.getOrDefault(driving, List.of());
        if (key.isEmpty()) {
            throw new TapstateException(ActuationError.JOIN_SOURCE_KEY_MISSING,
                    Map.of("step", step.id(), "table", driving), null);
        }
        Map<String, List<String>> dimensionRowKeyColumns = new LinkedHashMap<>();
        for (io.tapstate.core.sql.JoinTree.Source source : plan.from().sources()) {
            if (source.name().equals(plan.factSource().name())) {
                continue;
            }
            List<String> sourceKey = keyByTable.getOrDefault(source.declared(), List.of());
            if (!sourceKey.isEmpty()) {
                dimensionRowKeyColumns.put(source.name(), List.copyOf(sourceKey));
            }
        }
        return new CompiledJoin(plan, key, Map.copyOf(dimensionRowKeyColumns),
                Map.copyOf(tableByName), join, derivedFrom, NodeModelEvidence.replicaJoin(plan, inputs));
    }

    /**
     * The front end's diagnosis as a person reads it: its first line, which names the fault and its
     * position, without the class names the wrapping exceptions prefix it with. Calcite's validator
     * reports through exceptions that each put the next one's class name in front of its message, so
     * the text arrives as {@code org.apache.calcite.runtime.CalciteContextException: From line 1, ...}
     * however far down the cause chain it is read.
     */
    private static String diagnosis(io.tapstate.core.sql.SqlFrontEndException invalid) {
        String message = invalid.getMessage();
        if (message == null) {
            return "";
        }
        int end = message.indexOf('\n');
        String line = (end < 0 ? message : message.substring(0, end)).trim();
        while (true) {
            int colon = line.indexOf(": ");
            if (colon <= 0 || !isQualifiedThrowableName(line.substring(0, colon))) {
                return line;
            }
            line = line.substring(colon + 2).trim();
        }
    }

    /**
     * Whether {@code name} reads as a fully qualified exception or error class, such as
     * {@code org.apache.calcite.runtime.CalciteContextException}: dotted, every segment a Java
     * identifier, the last one ending in {@code Exception} or {@code Error}.
     */
    private static boolean isQualifiedThrowableName(String name) {
        if (name.indexOf('.') < 0 || !(name.endsWith("Exception") || name.endsWith("Error"))) {
            return false;
        }
        for (String segment : name.split("\\.", -1)) {
            if (segment.isEmpty() || !Character.isJavaIdentifierStart(segment.charAt(0))) {
                return false;
            }
            for (int i = 1; i < segment.length(); i++) {
                if (!Character.isJavaIdentifierPart(segment.charAt(i))) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * One join step's plan, the keys its source rows are identified by, and the real table behind each
     * name the plan calls a source by - alias and table name both, since the SQL may write either.
     *
     * <p>The two inputs the plan was derived from are carried alongside it. The plan states the answer;
     * whoever has to say why the answer moved needs what it was worked out from, and needs the author's
     * input and the world's kept apart - an edited query producing new columns is what the author asked
     * for, while an untouched query producing new columns is the world having moved under it.
     */
    record CompiledJoin(io.tapstate.core.sql.JoinPlan plan, List<String> factKeyColumns,
            Map<String, List<String>> dimensionRowKeyColumns,
            Map<String, String> tableByName, TransformBody.Join body,
            List<io.tapstate.core.sql.SourceTable> tables, NodeModelEvidence evidence) {

        CompiledJoin(io.tapstate.core.sql.JoinPlan plan, List<String> factKeyColumns,
                Map<String, List<String>> dimensionRowKeyColumns, Map<String, String> tableByName,
                TransformBody.Join body, List<io.tapstate.core.sql.SourceTable> tables) {
            this(plan, factKeyColumns, dimensionRowKeyColumns, tableByName, body, tables,
                    NodeModelEvidence.replicaJoin(plan, Map.of()));
        }

        /** What the author wrote, which is what a change of statement is fingerprinted from. */
        String sql() {
            return body.sql();
        }

        /** The real table the join is driven from, under its own name rather than the SQL's alias. */
        String factTable() {
            String name = plan.factSource().name();
            return tableByName.getOrDefault(name, plan.factSource().table());
        }
    }

    private NestBinding nestBinding(PipelineResource pipeline, Map<String, SourceVertex> sourceTables) {
        Map<String, NestTable> byAlias = nestTablesByAlias(pipeline, sourceTables);
        var operatorStateStores = storePort.operatorStateStores();
        return new NestBinding(byAlias::get, NestBinding.onMap(),
                new LoggingNestDeadLetter(new DurableNestDeadLetter()),
                new StoreBackedReplayFloorFactory(progressByTable(pipeline)),
                new StoreBackedNestStateLedger(operatorStateStores,
                        PipelineDagBuilder.nestStateDatabasesByStep(
                                pipeline, operatorStateStores.defaultDatabase())),
                // What the deployment was started with, with what this pipeline's author wrote over it.
                // Laid on here rather than held as one value for the process because the shape each
                // number bounds is the pipeline's, not the process's: one tree is deep and narrow and
                // the next is shallow and wide, and a single number covers neither.
                PipelineDagBuilder.nestSettings(pipeline, byAlias::get, nestSettings),
                NestClock.SYSTEM);
    }

    /**
     * The table behind every alias the pipeline's nest steps declare.
     *
     * <p>An alias naming a table resolves to that table and the key its discovery model declares; one
     * naming a step resolves to a table with no key, as does one whose source was never discovered. The
     * empty key is not a failure here: it is only ever read to fill in an embed that left {@code arrayKey}
     * out, and an embed that needs it and cannot get it is the author's to fix — the engine says so with a
     * code. Resolving it to nothing instead would turn that into a crash.
     *
     * <p>Aliases are declared per step but asked for pipeline-wide, so two steps declaring one alias over
     * different tables cannot both be answered. That is refused rather than silently resolved one way.
     */
    private Map<String, NestTable> nestTablesByAlias(
            PipelineResource pipeline, Map<String, SourceVertex> sourceTables) {
        Map<String, NodeColumns>[] stepColumns = new Map[1];
        return resolveNestAliases(pipeline, ref -> withStepColumns(
                keyedThroughSteps(pipeline, ref, nestTable(ref, sourceTables), sourceTables), ref, stepColumns, pipeline));
    }

    /** Landing-table selection needs alias names alone, including the normal cross-step collision check. */
    private static Map<String, NestTable> nestTableNamesByAlias(PipelineResource pipeline, Map<String, SourceVertex> tables) {
        return resolveNestAliases(pipeline, ref -> new NestTable(nestTableName(ref, tables), List.of()));
    }

    private static Map<String, NestTable> resolveNestAliases(PipelineResource pipeline, Function<FromRef, NestTable> resolve) {
        Map<String, NestTable> byAlias = new LinkedHashMap<>();
        if (pipeline.transforms() == null) return byAlias;
        for (Step step : pipeline.transforms()) {
            if (!(step instanceof Step.Inline inline) || !(inline.body() instanceof TransformBody.Nest)) {
                continue;
            }
            if (!(inline.from() instanceof FromClause.Aliases aliases)) {
                continue;
            }
            aliases.aliases().forEach((alias, ref) -> {
                NestTable resolved = resolve.apply(ref);
                NestTable existing = byAlias.putIfAbsent(alias, resolved);
                if (existing != null && !existing.name().equals(resolved.name())) {
                    throw new NestAliasConflictException("alias '" + alias + "' names table '" + existing.name()
                            + "' on one nest step and '" + resolved.name() + "' on another; a nest binding "
                            + "answers per alias, so the two cannot both be resolved");
                }
            });
        }
        return byAlias;
    }

    static final class NestAliasConflictException extends IllegalStateException {
        NestAliasConflictException(String message) { super(message); }
    }

    /**
     * An alias that names another step - a {@code map}, a {@code union} - reads that step's output, which has
     * no table behind it and so no key; but its columns and their types are worked out like any other node's.
     * They are what a rollup over the level computes in: without them a {@code sum} over a mapped or merged
     * level would have no type to be exact in and could not be declared at all. The key stays the author's
     * to declare. A step whose columns nobody can work out stays untyped, as before.
     */
    @SuppressWarnings("unchecked")
    private NestTable withStepColumns(NestTable table, FromRef ref, Map<String, NodeColumns>[] stepColumns,
            PipelineResource pipeline) {
        if (!table.fields().isEmpty() || !(ref instanceof FromRef.Literal literal)
                || !(stepOf(pipeline, literal.ref()) instanceof Step.Inline)) {
            return table;
        }
        if (stepColumns[0] == null) {
            try {
                Map<String, SourceVertex> vertices = sourceVertices(pipeline);
                stepColumns[0] = deriveSteps(pipeline, vertices,
                        compiledJoins(pipeline, sourceTablesByName(vertices)), this::discoveredColumns).columns();
            } catch (RuntimeException underivable) {
                stepColumns[0] = Map.of();
            }
        }
        NodeColumns columns = stepColumns[0].get(literal.ref());
        if (columns == null || !columns.known()) {
            return table;
        }
        Map<String, io.tapstate.core.dsl.aggregate.ValueType> types = new LinkedHashMap<>();
        columns.columns().forEach((name, declared) -> {
            // A column whose type nothing declared stays untyped, rather than failing the whole level.
            io.tapstate.core.common.TapstateType type = declared == null
                    ? io.tapstate.core.common.TapstateType.UNKNOWN : JoinSchemaDrift.typeOf(declared);
            var numeric = columns.numericTypes().get(name);
            Integer scale = type == io.tapstate.core.common.TapstateType.DECIMAL && numeric != null
                    ? numeric.scale() : null;
            types.put(name, new io.tapstate.core.dsl.aggregate.ValueType(type, scale));
        });
        return new NestTable(table.name(), table.primaryKey(), table.uniqueIndexes(),
                List.copyOf(columns.columns().keySet()), types);
    }

    /**
     * A direct alias or one over a map or filter uses the key of its resolved source table. It writes
     * that table's rows one for one, so its key - under the names the maps gave it - identifies them;
     * without this an alias that leaves its key to discovery is refused for having none. The name is
     * left as the alias resolved it, since state is named after it. A projection keeps its own
     * fields, while direct references and filters carry the source fields unchanged.
     */
    private NestTable keyedThroughSteps(PipelineResource pipeline, FromRef ref, NestTable resolved,
            Map<String, SourceVertex> sourceTables) {
        RowPreservingSource walked = rowPreservingSource(pipeline, ref, sourceTables);
        if (walked == null || (walked.projections().isEmpty() && walked.stream().equals(resolved.name()))) {
            return resolved;
        }
        NestTable behind = nestStreamTable(walked.stream(), sourceTables);
        return new NestTable(resolved.name(),
                carriedKey(behind.primaryKey(), walked.projections()).orElse(List.of()),
                behind.uniqueIndexes().stream()
                        .map(index -> carriedKey(index, walked.projections()))
                        .flatMap(Optional::stream).toList(),
                walked.projections().isEmpty() ? behind.fields() : resolved.fields(),
                walked.projections().isEmpty() ? behind.types() : resolved.types());
    }

    /**
     * Key columns as they are named after the given maps, nearest the source first, or empty where a
     * map writes something else over one of them. A rename carries the key's values under a new name;
     * a literal, a computed value, a drop or another column renamed onto the key's name replaces them,
     * and a key inferred over replaced values would give distinct rows one identity.
     */
    private static Optional<List<String>> carriedKey(List<String> key, List<Map<String, FieldRule>> projections) {
        List<String> current = key;
        for (Map<String, FieldRule> rules : projections) {
            List<String> renamed = KeyProjection.renamed(current, rules);
            if (renamed.size() != current.size()) {
                return Optional.empty();
            }
            for (int i = 0; i < current.size(); i++) {
                if (renamed.get(i).equals(current.get(i)) && replaces(rules.get(current.get(i)), current.get(i))) {
                    return Optional.empty();
                }
            }
            current = renamed;
        }
        return Optional.of(current);
    }

    /** Whether a map's rule for a column writes something other than that column's own value. */
    private static boolean replaces(FieldRule rule, String column) {
        return rule != null && !(rule instanceof FieldRule.Rename rename && rename.sourceField().equals(column));
    }

    private static String nestTableName(FromRef ref, Map<String, SourceVertex> sourceTables) {
        if (!(ref instanceof FromRef.Literal literal)) return String.valueOf(ref);
        String name = literal.ref();
        int separator = name.indexOf('.');
        if (separator > 0 && separator + 1 < name.length()) {
            String table = name.substring(separator + 1);
            var candidate = sourceTables.get(table);
            if (candidate != null && table.equals(candidate.table())
                    && name.substring(0, separator).equals(candidate.sourceId())) return candidate.stream();
        }
        return name;
    }

    /** One alias's table: its discovered key when the reference names a table, no key otherwise. */
    private NestTable nestTable(FromRef ref, Map<String, SourceVertex> sourceTables) {
        String resolvedTable = nestTableName(ref, sourceTables);
        return ref instanceof FromRef.Literal ? nestStreamTable(resolvedTable, sourceTables)
                : new NestTable(resolvedTable, List.of());
    }

    /** A resolved stream identity is never parsed again as an authored qualified reference. */
    private NestTable nestStreamTable(String resolvedTable, Map<String, SourceVertex> sourceTables) {
        SourceVertex sourceTable = sourceTables.get(resolvedTable);
        if (sourceTable == null) return new NestTable(resolvedTable, List.of());
        return Optional.ofNullable(tableForVertex(sourceTable))
                .map(discovered -> new NestTable(
                        resolvedTable,
                        discovered.primaryKey(),
                        uniqueIndexesOf(discovered),
                        discovered.fields().stream().map(field -> field.name()).toList(),
                        rollupTypesOf(discovered)))
                .orElseGet(() -> new NestTable(resolvedTable, List.of()));
    }

    /**
     * The columns of each unique index on a discovered table, in the order the source reported them. It
     * is the last place a level's identity can come from when the table declares no primary key, so the
     * non-unique indexes are dropped here rather than downstream: an index that does not identify a row
     * is not a candidate, and carrying it further would only give the compiler more to reject.
     */
    private static Map<String, io.tapstate.core.dsl.aggregate.ValueType> rollupTypesOf(SourceTable table) {
        Map<String, io.tapstate.core.dsl.aggregate.ValueType> types = new LinkedHashMap<>();
        for (var field : table.fields()) {
            // A decimal keeps the scale it was declared with, which is the scale its sums are exact at. The
            // precision is not carried: a sum widens to 38 digits whatever the column held.
            Integer scale = field.type() == io.tapstate.core.common.TapstateType.DECIMAL
                    && field.numericType() != null ? field.numericType().scale() : null;
            types.put(field.name(), new io.tapstate.core.dsl.aggregate.ValueType(field.type(), scale));
        }
        return types;
    }

    private static List<List<String>> uniqueIndexesOf(SourceTable table) {
        List<List<String>> unique = new ArrayList<>();
        for (SourceIndex index : table.indexes()) {
            if (index.unique() && !index.fields().isEmpty()) {
                unique.add(index.fields());
            }
        }
        return unique;
    }

    /**
     * The source vertex for one selected table: it resolves the source's connector, config and per-table
     * change ring the capture side writes. The stream name projected into each event is the table name.
     * Resolving the same ring identity the capture side resolves is what points the reader at the ring the
     * writer fills.
     */
    private ProcessorMetaSupplier sourceVertex(
            SourceVertex vertex, Set<String> operatorKeys, ChainAxes axes, boolean snapshotOnly, long snapshotEpoch, StartFrom freshStart,
            boolean direct,PipelineCaptureBindings captureBindings, long sourceEpoch, String copyDeltaKey,
            SrsSourceProcessor.NestInput nestInput, JoinReplicaPreparation.DimensionKey replayKey) {
        if (vertex == null) {
            throw new IllegalStateException("source vertex binding is missing");
        }
        // The ring knows a generation and a sequence; which axis this stream travels on and how the pair
        // packs into the one long a bound rides are properties of the whole job, so they are closed over
        // here rather than reached for from the source.
        String chain = vertex.stream();
        byte axis = axes.axisOf(chain);
        if (captureBindings != null) {
            if (snapshotOnly) {
                var source=captureBindings.requireSnapshot(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table());
                return SrsSourceProcessor.snapshotOnlyMetaSupplier(captureBindings.bufferKey(vertex.sourceId()),vertex.resolution().ringName(vertex.table()),vertex.stream(),source.epoch(),
                        order -> new Watermark(FrontierOrders.pack(chain,order),axis),sourcePlacement);
            }
            if (!captureBindings.snapshots().isEmpty()) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);
            var model = modelForVertex(vertex);
            var table = model == null ? null : discoveredTable(model, vertex.table());
            if (table == null) throw new TapstateException(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN, Map.of("pipeline", vertex.pipelineId()), null);
            String physical = vertex.resolution().chainId().value();
            var stream = new io.tapstate.spi.store.PipelineKeyMoveWindows.Stream(physical, vertex.sourceId(), vertex.table(),
                    direct ? captureBindings.requireDirect(vertex.sourceId(), physical, vertex.table()).context().captureId() : null);
            var keys = new LinkedHashSet<>(table.primaryKey());
            keys.addAll(operatorKeys);
            var guard = new ScopedKeyMoveGuard(captureBindings.original(), List.copyOf(keys), stream, replayKey);
            if (direct) {
                var source = captureBindings.requireDirect(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table());
                return SrsSourceProcessor.directMetaSupplier(captureBindings.bufferKey(vertex.sourceId()),vertex.resolution().ringName(vertex.table()),vertex.stream(),source.loadEpoch(),
                        order -> new Watermark(FrontierOrders.pack(chain,order),axis),sourcePlacement,
                        readBatchOf(StoredArtifacts.requireSource(artifacts(), vertex.artifactId())), guard);
            }
            var source = captureBindings.require(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table());
            return SrsSourceProcessor.metaSupplier(captureBindings.bufferKey(vertex.sourceId()),vertex.resolution().ringName(vertex.table()),vertex.stream(),freshStart,
                    source.recoveryAfter().get(vertex.table()),source.snapshotEpoch(),new ScopedSrsReadCursorPublisherFactory(source.run(),vertex.table()),
                    order -> new Watermark(FrontierOrders.pack(chain,order),axis),sourcePlacement,
                    readBatchOf(StoredArtifacts.requireSource(artifacts(),vertex.artifactId())), guard, copyDeltaKey, nestInput);
        }
        if (snapshotOnly) {
            return SrsSourceProcessor.snapshotOnlyMetaSupplier(
                    vertex.pipelineId(), vertex.resolution().ringName(vertex.table()), vertex.stream(), snapshotEpoch,
                    order -> new Watermark(FrontierOrders.pack(chain, order), axis), sourcePlacement);
        }
        if (direct) {
            return SrsSourceProcessor.directMetaSupplier(vertex.pipelineId(),
                    vertex.resolution().ringName(vertex.table()), vertex.stream(),
                    sourceEpoch,
                    order -> new Watermark(FrontierOrders.pack(chain, order), axis), sourcePlacement,
                    readBatchOf(StoredArtifacts.requireSource(artifacts(), vertex.artifactId())));
        }
        // Where in the ring this run starts. Not the head as such: a ring outlives the runs that read it, so
        // after one run dies the head can sit far below what this pipeline already landed, and starting there
        // hands its target every change the ring still holds again. The record says how far the pipeline is
        // done in this table's ring -- confirmed by its sink, or marked when it arrived -- and the run carries
        // on just past that. With nothing recorded, the pipeline's own start decides.
        Long doneThrough = storePort.meta()
                .ringDoneThrough(vertex.resolution().chainId().value(), vertex.consumerId())
                .get(vertex.table());
        return SrsSourceProcessor.metaSupplier(
                vertex.pipelineId(), vertex.resolution().ringName(vertex.table()), vertex.stream(), freshStart,
                doneThrough, sourceEpoch,
                CaptureRunUnit.readCursorPublisher(
                        vertex.resolution().chainId().value(), vertex.consumerId(), vertex.table()),
                order -> new Watermark(FrontierOrders.pack(chain, order), axis), sourcePlacement,
                readBatchOf(StoredArtifacts.requireSource(artifacts(), vertex.artifactId())));
    }

    private static Map<String,Long> snapshotEpochs(Map<String,SourceVertex> vertices,PipelineCaptureBindings bindings) {
        var epochs=new TreeMap<String,Long>();
        for(var vertex:vertices.values()) {
            var source=bindings.requireSnapshot(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table());
            if(epochs.put(vertex.stream(),source.epoch())!=null)throw new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);
        }
        return Map.copyOf(epochs);
    }

    private static Map<String,SourceVertex> physicalSources(Map<String,SourceVertex> vertices,PipelineCaptureBindings bindings) {
        var result=new LinkedHashMap<String,SourceVertex>();
        vertices.forEach((key,vertex) -> {
            var source=bindings.logged().get(vertex.sourceId());
            if(source==null)result.put(key,vertex);
            else {
                var resolution=vertex.resolution().onPhysicalChain(source.canonicalChainId(),source.run().miningChainId());
                bindings.require(vertex.sourceId(),resolution.chainId().value(),vertex.table());
                result.put(key,new SourceVertex(vertex.pipelineId(),vertex.sourceId(),vertex.artifactId(),vertex.table(),resolution,vertex.stream(),vertex.dottedNames()));
            }
        });
        return java.util.Collections.unmodifiableMap(result);
    }

    private static Map<String,ScopedSrsSinkAckFactory.Source> scopedSources(Map<String,SourceVertex> vertices,PipelineCaptureBindings bindings) {
        var sources = new LinkedHashMap<String,ScopedSrsSinkAckFactory.Source>(); var selected = new HashSet<String>();
        for (var vertex : vertices.values()) {
            if (bindings.direct().containsKey(vertex.sourceId()) || bindings.snapshots().containsKey(vertex.sourceId())) continue;
            var source = bindings.require(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table()); selected.add(vertex.sourceId());
            sources.put(vertex.stream(),new ScopedSrsSinkAckFactory.Source(source.run(),vertex.table()));
        }
        if (!selected.equals(bindings.logged().keySet())) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);
        return Map.copyOf(sources);
    }

    private static Map<String,ScopedDirectSinkAckFactory.Source> scopedDirectSources(Map<String,SourceVertex> vertices,PipelineCaptureBindings bindings) {
        var sources = new LinkedHashMap<String,ScopedDirectSinkAckFactory.Source>(); var selected = new HashSet<String>();
        for (var vertex : vertices.values()) {
            if (!bindings.direct().containsKey(vertex.sourceId())) continue;
            var run = bindings.requireDirect(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table()); selected.add(vertex.sourceId());
            sources.put(vertex.stream(),new ScopedDirectSinkAckFactory.Source(run,vertex.table()));
        }
        if (!selected.equals(bindings.direct().keySet())) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);
        var bounded=new HashSet<String>();
        for (var vertex:vertices.values()) if (bindings.snapshots().containsKey(vertex.sourceId())) {
            bindings.requireSnapshot(vertex.sourceId(),vertex.resolution().chainId().value(),vertex.table()); bounded.add(vertex.sourceId());
        }
        if (!bounded.equals(bindings.snapshots().keySet())) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);
        return Map.copyOf(sources);
    }

    /**
     * How many changes {@code source}'s reader hands on at a time: the batch its author wrote on the source, or
     * the default batch where none was written. It says nothing about how many rows the connector fetches.
     */
    static int readBatchOf(SourceResource source) {
        return batchOrDefaults(source.execution()).effectiveMaxRecords();
    }

    /**
     * The epoch of this source node's snapshot bound, read once while the job is assembled. A keep-state
     * restart must not announce a newer snapshot bound before replaying pending log records from the old
     * generation. The log records retain their own capture epoch; this value only anchors the load and its
     * initial bound. A full reload records its new snapshot epoch and therefore supersedes older entries.
     *
     * <p>A snapshot-only read does not use this value: its durable per-run generation is selected before
     * this method is reached. With no load recorded, a table's own confirmed epoch anchors it; only a source
     * with no recovery progress falls back to the current capture generation.
     */
    long sourceContextEpoch(String miningChainId, String consumerId, String table) {
        return storePort.meta().read(miningChainId).map(meta -> {
            var consumer = meta.consumerOffset(consumerId).orElse(null);
            if (consumer != null) {
                var confirmed = consumer.sinkAckedByTable().get(table);
                long confirmedEpoch = confirmed == null || confirmed.order() == null
                        ? 0L : confirmed.order().epoch();
                long ownEpoch = Math.max(consumer.snapshotEpoch(), confirmedEpoch);
                if (ownEpoch > 0) {
                    return ownEpoch;
                }
            }
            return meta.epoch();
        }).orElse(0L);
    }

    /**
     * Where a run with nothing recorded in a ring starts reading it: a cdc-only read where its own start says
     * -- the present unless it names an earlier point, which is also what its capture is told -- and any read
     * that loads first at the head, beneath which its own load is ordered.
     */
    private static StartFrom freshRingStart(PipelineResource pipeline, String sourceBinding) {
        if (readModeOf(pipeline) != ReadMode.CDC_ONLY) {
            return StartFrom.earliest();
        }
        io.tapstate.core.model.SourceRef ref = pipeline.sources().stream()
                .filter(candidate -> candidate.binding().equals(sourceBinding))
                .findFirst()
                .orElse(null);
        return StartFrom.parse(io.tapstate.core.model.StartFromResolution.resolveRaw(pipeline, ref));
    }

    private static ReadMode readModeOf(PipelineResource pipeline) {
        return pipeline.settings() != null && pipeline.settings().readMode() != null
                ? pipeline.settings().readMode() : ReadMode.SNAPSHOT_AND_CDC;
    }

    /**
     * The port factory for one linear transform step. The builder only asks this for an inline stateless
     * step (filter / map / an expansion / a scripted row transform); a union it merges itself and a
     * stateful step it refuses, so neither reaches here. The returned factory captures only the step
     * body's serializable shape - an expression string, a projection spec, an expansion's spec, a
     * script - so it ships and rebuilds the port on the member.
     *
     * <p><b>An expansion is the one kind handed something the step body does not contain.</b> What
     * the rows arriving at it are identified by is a property of the chain above it, and it needs
     * that to tell one parent's expanded rows from another's when a change to a list arrives. Every
     * other kind is a function of its own body alone.
     */
    static SupplierEx<? extends TransformPort> transformPort(Step step, List<String> parentKey) {
        return transformPort(step, parentKey, null, false, null);
    }

    static SupplierEx<? extends TransformPort> transformPort(
            Step step, List<String> parentKey, String previewExecutionId, boolean jsonArray) {
        return transformPort(step, parentKey, previewExecutionId, false, jsonArray ? "JSON" : null);
    }

    private static SupplierEx<? extends TransformPort> transformPort(
            Step step, List<String> parentKey, String previewExecutionId, boolean bounded, String jsonConnector) {
        if (!(step instanceof Step.Inline inline)) {
            throw new IllegalStateException("transform step '" + step.id() + "' is not inline");
        }
        TransformBody body = inline.body();
        return switch (body) {
            case TransformBody.Filter filter -> {
                String expr = filter.expr();
                yield (SupplierEx<TransformPort>) () -> StatelessTransforms.filter(expr);
            }
            case TransformBody.MapProjection projection -> {
                MapSpec spec = MapSpec.from(projection);
                yield (SupplierEx<TransformPort>) () -> StatelessTransforms.map(spec);
            }
            case TransformBody.Unwind unwind -> {
                UnwindSpec spec = UnwindSpec.from(unwind, parentKey);
                if (jsonConnector == null) yield (SupplierEx<TransformPort>) () -> bounded ? StatelessTransforms.boundedUnwind(spec) : StatelessTransforms.unwind(spec);
                String path = unwind.path();
                yield (SupplierEx<TransformPort>) () -> {
                    TransformPort port = bounded ? StatelessTransforms.boundedUnwind(spec) : StatelessTransforms.unwind(spec);
                    var limits = new io.tapstate.core.validation.ValidationValues.Limits(16L * 1024 * 1024, 65536, 64);
                    return event -> port.transform(DeclaredJsonUnwind.decode(event, path, jsonConnector, limits));
                };
            }
            case TransformBody.Js js -> {
                String script = js.script();
                yield (SupplierEx<TransformPort>) () -> previewExecutionId == null
                        ? (bounded ? StatelessTransforms.boundedJs(script) : StatelessTransforms.js(script))
                        : StatelessTransforms.previewJs(script, previewExecutionId);
            }
            default -> throw new IllegalStateException("transform step '" + step.id()
                    + "' has a body the linear builder does not carry: " + body.type());
        };
    }

    /** Every inline step of a pipeline by its id, for walking a {@code from:} chain by reference. */
    private static Map<String, Step.Inline> inlineStepsById(PipelineResource pipeline) {
        Map<String, Step.Inline> byId = new LinkedHashMap<>();
        if (pipeline.transforms() != null) {
            for (Step step : pipeline.transforms()) {
                if (step instanceof Step.Inline inline) {
                    byId.put(inline.id(), inline);
                }
            }
        }
        return byId;
    }

    /**
     * The sink-writer factory for one serve.sync element. The element names a source id as its target
     * connection supplier, so the connector and config come from that source; the write mode and ddl policy
     * come from the element, defaulting to upsert and fail. The resolved target models are narrowed to the
     * streams that can reach this serve block; the start precondition guarantees each has a discovered model.
     * The bound factory carries only these serializable coordinates and opens the connector on the member
     * that runs the sink.
     */
    private SupplierEx<? extends SinkWriter> sinkWriter(
            PipelineResource pipeline, SyncElement element, Map<String, TargetTable> targets,
            Set<String> serveStreams, Map<String, String> sourceIdByTable, boolean freshFullLoad,ExecutionFence fence,
            TargetPreparations targetPreparations, Runnable targetGuard, VerifiedMatchPlan verified) {
        SourceResource sink = StoredArtifacts.requireSource(artifacts(), element.source());
        var resolved = verified.bind(syncNodeId(element), TargetModelResolver.syncTargets(pipeline,
                targets, serveStreams, element, sourceIdByTable));
        if (replicaSnapshot && writeMode(element.writeMode()) == WriteMode.APPEND) {
            var history = new LinkedHashMap<String, TargetTable>();
            resolved.forEach((stream, table) -> history.put(stream,
                    new TargetTable(table.name(), TargetModelResolver.keyedFields(table, List.of()))));
            resolved = history;
        }
        var writer=sinkWriterBinder.bind(
                sink.connector(), sink.config(), writeMode(element.writeMode()), ddl(element.ddl()),
                resolved,
                new PipelineNode(pipeline.id(), syncNodeId(element)),
                onFullLoad(element.onFullLoad()), freshFullLoad);
        var scoped = sinkWriterBinder.scoped(writer,fence,targetPreparations,targetGuard);
        if (scoped instanceof PdkSinkWriterFactory factory && writeMode(element.writeMode()) == WriteMode.APPEND
                && io.tapstate.core.dsl.RenameRules.servesUnion(pipeline)) return factory.forUnionAppend();
        return scoped;
    }

    /** A declared full-load policy as the sink takes it, keeping the rows already there when none is declared. */
    private static OnFullLoad onFullLoad(io.tapstate.core.model.OnFullLoad declared) {
        return declared == null ? OnFullLoad.APPEND : OnFullLoad.valueOf(declared.name());
    }

    /**
     * Whether this start is a new full load, by the same judgement the start verb predicts it with: a
     * CDC-only read never is, and any durable state this pipeline recorded on a chain it reads makes it a
     * resume, which suppresses target preparation. A direct capture's older progress, recorded on the shared
     * chain before it read a channel of its own, counts as well.
     */
    private boolean freshFullLoad(PipelineResource pipeline) {
        List<SrsMeta> records = sourceVertices(pipeline).values().stream()
                .flatMap(vertex -> vertex.resolution().progressChainIds(pipeline.id()).stream())
                .distinct()
                .map(chainId -> storePort.meta().read(chainId))
                .flatMap(Optional::stream)
                .toList();
        ReadMode readMode = pipeline.settings() == null ? null : pipeline.settings().readMode();
        return StartLoad.of(readMode, pipeline.id(), records) == StartLoad.FULL_LOAD;
    }

    /** The same published models and arriving streams for a run and its read-only start inspection. */
    private TerminalTargets terminalTargets(String pipelineId, PipelineResource pipeline, FromClause from,
            Map<String, TargetTable> bySourceTable, Map<String, TargetTable> assembled,
            Map<String, SourceVertex> vertices, Function<SourceVertex, NodeColumns> sourceColumns,
            Map<String, TargetTable> verifiedStreams) {
        Map<String, String> sourceKeyByTable = sourceKeyByTable(vertices);
        Map<String, List<String>> sourceKeysById = sourceKeysById(vertices);
        Set<String> steps = stepIds(pipeline);
        Map<String, TargetTable> targets = new LinkedHashMap<>(bySourceTable);
        targets.putAll(assembled);
        Set<String> streams = from == null ? Set.of() : streamsReaching(pipeline, from, sourceKeyByTable,
                sourceKeysById, vertices, steps);
        Set<String> remaining = streams;
        if (!verifiedStreams.isEmpty()) {
            remaining = new LinkedHashSet<>(streams);
            remaining.removeAll(verifiedStreams.keySet());
            targets.putAll(verifiedStreams);
        }
        if (!remaining.isEmpty()) {
            targets.putAll(publishedTargets(pipeline, from, remaining, targets, assembled.keySet(),
                    vertices, sourceColumns, error -> { throw error; }));
        }
        Set<String> landed = landing(pipelineId, streams, targets,
                passedOnStreams(pipeline, sourceKeyByTable, sourceKeysById, vertices, steps));
        return new TerminalTargets(targets, streams, landed);
    }

    private record TerminalTargets(Map<String, TargetTable> targets, Set<String> streams, Set<String> landing) { }

    /**
     * Where each write element of {@code definition} lands: every sync element's tables under the names its
     * sink binds them by, then the view's collection in the managed store.
     *
     * <p>Worked out with the helpers the topology build names its sinks with -- the target models of the
     * selected tables, the assemblies a nest or a join publishes under its step id, the streams that reach
     * the serve block and each element's rename rules -- and with none of what that build records along the
     * way, because the question is asked before a start is accepted and a refused start must leave nothing
     * behind.
     *
     * <p>{@code definition} is the pipeline as stored, not expanded: whether an element is written in the
     * pipeline itself or comes from a shared definition is part of the answer, and expanding first erases it.
     *
     * <p>A pipeline the start would refuse because a source reaching what it writes was never discovered is
     * refused here first, with the same coded error: the question meets every pipeline a start is asked for,
     * and a coded refusal is what a start check reports as a target it could not check.
     */
    List<PipelineWriteTargets.WriteTarget> writeTargets(PipelineResource definition) {
        return writeTargets(definition, (coordinate, stream, model) -> { });
    }

    /** Names declared outputs using the same source selection, stream walk and rename as the sinks. */
    List<PipelineOutputNames.Output> outputNames(PipelineResource definition) {
        return outputNameResult(definition).outputs();
    }

    PipelineOutputNames.Result outputNameResult(PipelineResource definition) {
        return outputNameDetails(definition, null).names();
    }

    Function<PipelineResource, PipelineOutputNames.Description> catalogOutputNames(Map<String, Resource> resources,
            Function<String, Optional<Resource>> lookup) {
        return catalogOutputNames(resources, lookup, Set.of());
    }

    Function<PipelineResource, PipelineOutputNames.Description> catalogOutputNames(Map<String, Resource> resources,
            Function<String, Optional<Resource>> lookup, Set<String> schemaSourceIds) {
        var live = artifacts();
        ArtifactStore catalogArtifacts = new ArtifactStore() {
            private Optional<String> managedDefault = Optional.empty();
            private boolean managedDefaultLoaded;
            private List<Resource> allResources;

            @Override public Optional<String> managedDefaultSourceId() {
                if (!managedDefaultLoaded) {
                    managedDefault = live.managedDefaultSourceId();
                    managedDefaultLoaded = true;
                }
                return managedDefault;
            }
            @Override public Optional<Resource> get(String id) { return lookup.apply(id); }
            @Override public List<Resource> list() {
                if (allResources == null) allResources = live.list();
                return allResources;
            }
            @Override public void saveAll(List<Resource> artifacts) { throw new UnsupportedOperationException(); }
        };
        var models = new HashMap<SourceResource, Optional<SourceModel>>();
        var schemaBatchLoaded = new java.util.concurrent.atomic.AtomicBoolean();
        var prefetchedSchemas = new java.util.concurrent.atomic.AtomicReference<
                Map<String, io.tapstate.spi.store.DiscoveredSourceModel>>();
        var captured = new StoreBackedDagSource(storePort, sinkWriterBinder, nestSettings, storeReachability,
                sourcePlacement, catalogArtifacts, requireMarkedStore, members, parallelismBudget, modelRecords,
                source -> models.computeIfAbsent(source, value -> {
                    if (schemaSourceIds.contains(value.id())) {
                        if (schemaBatchLoaded.compareAndSet(false, true)) {
                            readCatalogSchemas(schemaSourceIds).ifPresent(prefetchedSchemas::set);
                        }
                        var loaded = prefetchedSchemas.get();
                        if (loaded != null) {
                            var model = Optional.ofNullable(loaded.get(value.id()));
                            return Optional.ofNullable(SourceDiscovery.matched(model, value));
                        }
                    }
                    return Optional.ofNullable(modelInputs.apply(null, value));
                }).orElse(null));
        return definition -> captured.outputNameDetails(definition, resources);
    }

    private Optional<Map<String, io.tapstate.spi.store.DiscoveredSourceModel>> readCatalogSchemas(Set<String> ids) {
        try {
            return Optional.of(storePort.schemas().getAll(ids));
        } catch (TapstateException failure) {
            if (failure.code() != IoError.DOCUMENT_UNREADABLE
                    && failure.code() != IoError.SCHEMA_READ_CONTENTION
                    && failure.code() != IoError.STORE_UNAVAILABLE) {
                throw failure;
            }
            // The original point path attributes an unreadable or unavailable discovery to its own source.
            return Optional.empty();
        }
    }

    record CdcStartInput(CdcUnwindRequirements.Subject requirement, String table, SourceCaptureResolution selection,
            SourceResource source) {}

    private record CdcStartContext(PipelineResource expanded, List<Step> transforms,
            Function<FromRef, List<String>> producers, Map<String, SourceVertex> vertices, Set<String> steps,
            List<CdcUnwindRequirements.Subject> requirements) {}

    List<CdcStartInput> cdcStartInputs(PipelineResource definition, ArtifactStore captured,
            Function<SourceResource, SourceModel> models, PipelineIntentScope scope) {
        var expanded = PipelineInlining.inline(definition, captured);
        var transforms = expanded.transforms() == null ? List.<Step>of() : expanded.transforms();
        var serve = expanded.serve() instanceof ServeBlock.Inline inlineServe ? inlineServe : null;
        boolean explicitMatch = serve != null && serve.sync() != null && serve.sync().stream().anyMatch(SyncElement::hasMatchFields);
        boolean keyedSync = hasKeyedSync(serve);
        if (!hasCdcRequirementSource(expanded, transforms, keyedSync)) return List.of();
        var read = new StoreBackedDagSource(storePort, sinkWriterBinder, nestSettings, storeReachability,
                sourcePlacement, captured, requireMarkedStore, members, parallelismBudget, modelRecords, models);
        var vertices = read.sourceVertices(expanded);
        var keysByTable = sourceKeyByTable(vertices);
        var keysBySource = sourceKeysById(vertices);
        var steps = stepIds(expanded);
        Function<FromRef, List<String>> producers = ref -> upstreams(ref, keysByTable, keysBySource, vertices, steps);
        var roots = cdcStartRoots(expanded, serve, producers);
        var requirements = new ArrayList<>(CdcUnwindRequirements.compile(
                transforms, roots, producers, (stream, step) -> read.hasNonPrimaryUniqueKey(vertices, stream)));
        var ctx = new CdcStartContext(expanded, transforms, producers, vertices, steps, requirements);
        read.addViewCdcRequirements(ctx);
        var inline = inlineStepsById(expanded);
        var reachable = reachableInlineSteps(roots, inline, producers);
        var match = resolveStartMatchPlan(read, expanded, serve, captured, scope, explicitMatch);
        if (keyedSync) {
            read.addDirectSinkRequirements(expanded, serve, producers, vertices, match, requirements);
        }
        boolean rootHistory = startsWithNest(expanded) && !match.keys().isEmpty();
        var retractingRoots = retractingRoots(expanded, serve, keyedSync, producers);
        var nestTables = new java.util.concurrent.atomic.AtomicReference<Map<String, NestTable>>();
        Supplier<Map<String, NestTable>> nestTablesByAlias = () -> {
            var resolved = nestTables.get();
            if (resolved == null) {
                resolved = read.nestTablesByAlias(expanded, sourceTablesByName(vertices));
                nestTables.set(resolved);
            }
            return resolved;
        };
        for (String id : reachable) {
            read.addStepCdcRequirements(ctx, inline.get(id), retractingRoots.contains(id), rootHistory,
                    match.streams().keySet(), nestTablesByAlias);
        }
        return requirements.stream().distinct().filter(subject -> vertices.containsKey(subject.stream()))
                .map(subject -> {
                    var vertex = vertices.get(subject.stream());
                    return new CdcStartInput(subject, vertex.table(), vertex.resolution(),
                            StoredArtifacts.requireSource(captured, vertex.artifactId()));
                })
                .toList();
    }

    private static boolean hasKeyedSync(ServeBlock.Inline serve) {
        return serve != null && serve.sync() != null
                && serve.sync().stream().anyMatch(sink -> writeMode(sink.writeMode()) == WriteMode.UPSERT);
    }

    private static boolean hasCdcRequirementSource(PipelineResource expanded, List<Step> transforms, boolean keyedSync) {
        return expanded.view() != null || keyedSync || transforms.stream().anyMatch(StoreBackedDagSource::tracksCdcInput);
    }

    private static boolean tracksCdcInput(Step step) {
        return step instanceof Step.Inline inline && (inline.body() instanceof TransformBody.Unwind
                || inline.body() instanceof TransformBody.Nest
                || inline.body() instanceof TransformBody.Aggregate
                || inline.body() instanceof TransformBody.Join
                || inline.body() instanceof TransformBody.Filter
                || inline.body() instanceof TransformBody.MapProjection);
    }

    // Check the expanded graph before pinning state or preparing any of the destinations.
    static void checkJoinDestinations(PipelineResource pipeline) {
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null
                || serve.sync().stream().noneMatch(sync -> writeMode(sync.writeMode()) == WriteMode.APPEND)) return;
        var steps = inlineStepsById(pipeline);
        if (steps.values().stream().noneMatch(step -> step.body() instanceof TransformBody.Join)) return;
        Function<FromRef, List<String>> upstream = ref -> {
            if (ref instanceof FromRef.Literal literal) return List.of(literal.ref());
            var pattern = Pattern.compile(((FromRef.Regex) ref).pattern());
            return steps.keySet().stream().filter(id -> pattern.matcher(id).matches()).toList();
        };
        var roots = new LinkedHashSet<String>();
        refsOf(serve.from()).forEach(ref -> roots.addAll(upstream.apply(ref)));
        for (var step : reachableInlineSteps(roots, steps, upstream)) {
            if (steps.get(step).body() instanceof TransformBody.Join)
                throw new TapstateException(ActuationError.JOIN_APPEND_UNSUPPORTED,
                        Map.of(PIPELINE_PARAMETER, pipeline.id(), "join", step), null);
        }
    }

    private static Set<String> cdcStartRoots(PipelineResource expanded, ServeBlock.Inline serve,
            Function<FromRef, List<String>> producers) {
        var roots = new LinkedHashSet<String>();
        if (expanded.view() instanceof ViewBlock.Inline view) roots.addAll(producers.apply(view.from()));
        if (serve != null) refsOf(serve.from()).forEach(ref -> roots.addAll(producers.apply(ref)));
        return roots;
    }

    private static Set<String> reachableInlineSteps(Set<String> roots, Map<String, Step.Inline> inline,
            Function<FromRef, List<String>> producers) {
        var reachable = new LinkedHashSet<String>();
        var pending = new java.util.ArrayDeque<>(roots);
        while (!pending.isEmpty()) {
            var node = inline.get(pending.removeFirst());
            if (node != null && reachable.add(node.id())) {
                refsOf(node.from()).forEach(ref -> pending.addAll(producers.apply(ref)));
            }
        }
        return reachable;
    }

    private static Set<String> retractingRoots(PipelineResource expanded, ServeBlock.Inline serve,
            boolean keyedSync, Function<FromRef, List<String>> producers) {
        var retractingRoots = new LinkedHashSet<String>();
        if (keyedSync) refsOf(serve.from()).forEach(ref -> retractingRoots.addAll(producers.apply(ref)));
        if (expanded.view() instanceof ViewBlock.Inline view && writeMode(view.writeMode()) == WriteMode.UPSERT) {
            retractingRoots.addAll(producers.apply(view.from()));
        }
        return retractingRoots;
    }

    private VerifiedMatchPlan resolveStartMatchPlan(StoreBackedDagSource read, PipelineResource expanded,
            ServeBlock.Inline serve, ArtifactStore captured, PipelineIntentScope scope, boolean explicitMatch) {
        if (!explicitMatch || !supportsSelectedKeys(expanded, serve)) return VerifiedMatchPlan.EMPTY;
        if (scope.stateGeneration() != 1 && !replacesPreviousTargets(expanded, serve)) return VerifiedMatchPlan.EMPTY;
        return read.startVerifiedMatchFields(expanded, captured);
    }

    private boolean hasNonPrimaryUniqueKey(Map<String, SourceVertex> vertices, String stream) {
        var vertex = vertices.get(stream);
        SourceTable table = vertex == null ? null : tableForVertex(vertex);
        return table != null && !table.primaryKey().isEmpty()
                && table.requiredUniqueKeys().stream().anyMatch(key -> !table.primaryKey().containsAll(key));
    }

    private void addViewCdcRequirements(CdcStartContext ctx) {
        if (!(ctx.expanded().view() instanceof ViewBlock.Inline view) || writeMode(view.writeMode()) != WriteMode.UPSERT) {
            return;
        }
        var feed = ctx.producers().apply(view.from());
        if (feed.isEmpty() || !feed.stream().allMatch(ctx.vertices()::containsKey)) return;
        boolean alternate = requireKeyIsTheFeedIdentity(ctx.expanded(), view,
                sourceTargets(ctx.vertices()), ref -> feedStreams(ctx.vertices(), ctx.producers().apply(ref)));
        if (view.primaryKey() == null) return;
        var key = List.of(view.primaryKey());
        for (String stream : feed) {
            var table = tableForVertex(ctx.vertices().get(stream));
            if (table == null) continue;
            if (alternate || table.primaryKey().equals(key)) {
                ctx.requirements().add(oldColumns(stream, view.id(), Op.DELETE, key, true));
            }
            if (alternate) ctx.requirements().add(oldColumns(stream, view.id(), Op.UPDATE, key, true));
        }
    }

    private void addStepCdcRequirements(CdcStartContext ctx, Step.Inline step, boolean retracting,
            boolean rootHistory, Set<String> matchStreams, Supplier<Map<String, NestTable>> nestTablesByAlias) {
        if (step.body() instanceof TransformBody.Aggregate aggregate) {
            addAggregateCdcRequirements(ctx, step, aggregate);
        }
        if (step.body() instanceof TransformBody.Join join) {
            addJoinRequirements(step, join, ctx.producers(), ctx.vertices(), ctx.steps(), ctx.requirements());
        }
        if (retracting) {
            addDirectRetractionRequirements(step, ctx.producers(), ctx.vertices(), ctx.requirements(), matchStreams);
        }
        if (step.body() instanceof TransformBody.Nest nest) {
            addNestCdcRequirements(ctx, step, nest, rootHistory, nestTablesByAlias.get());
        }
    }

    private void addAggregateCdcRequirements(CdcStartContext ctx, Step.Inline step, TransformBody.Aggregate aggregate) {
        for (var ref : refsOf(step.from())) {
            for (String stream : ctx.producers().apply(ref)) {
                addAggregateStreamRequirements(ctx, step.id(), aggregate, stream);
            }
        }
    }

    private void addAggregateStreamRequirements(CdcStartContext ctx, String stepId,
            TransformBody.Aggregate aggregate, String stream) {
        var vertex = ctx.vertices().get(stream);
        if (vertex == null) return;
        var table = tableForVertex(vertex);
        var key = aggregate.key() == null && table != null ? table.primaryKey() : aggregate.key();
        if (key == null || key.isEmpty()) return;
        boolean complete = table != null && table.primaryKey().containsAll(key);
        ctx.requirements().add(oldColumns(stream, stepId, Op.DELETE, key, complete));
        ctx.requirements().add(oldColumnsIfKeyMoves(stream, stepId, key, complete));
    }

    private void addNestCdcRequirements(CdcStartContext ctx, Step.Inline step, TransformBody.Nest nest,
            boolean rootHistory, Map<String, NestTable> nestTables) {
        var topology = NestTopology.compile(ctx.expanded().id(), step.id(), nest, nestTables::get);
        CdcNestRequirements.compile(step, topology, ctx.transforms(), ctx.producers(), rootHistory, (stream, columns) -> {
            var vertex = ctx.vertices().get(stream);
            SourceTable table = vertex == null ? null : tableForVertex(vertex);
            return table != null && table.primaryKey().containsAll(columns);
        }).stream().map(CdcNestRequirements.Required::subject).forEach(ctx.requirements()::add);
    }

    private VerifiedMatchPlan startVerifiedMatchFields(PipelineResource pipeline, ArtifactStore captured) {
        try {
            return validateMatchFields(pipeline, captured, DraftModelInputs.forStart(captured, modelInputs), List.of());
        } catch (TapstateException unavailable) {
            // The existing start admission still owns its refusal of an unverified target plan.
            return VerifiedMatchPlan.EMPTY;
        }
    }

    private void addDirectSinkRequirements(PipelineResource pipeline, ServeBlock.Inline serve,
            Function<FromRef, List<String>> producers, Map<String, SourceVertex> vertices, VerifiedMatchPlan match,
            List<CdcUnwindRequirements.Subject> requirements) {
        var owners = sourceIdByTable(pipeline, vertices);
        for (var ref : refsOf(serve.from())) {
            for (String input : producers.apply(ref)) {
                var vertex = vertices.get(input);
                if (vertex == null) continue;
                var model = match.streams().get(vertex.stream());
                var discovery = tableForVertex(vertex);
                for (var sync : serve.sync()) {
                    if (writeMode(sync.writeMode()) != WriteMode.UPSERT) continue;
                    String node = syncNodeId(sync);
                    if (!sync.hasMatchFields()) {
                        if (discovery != null && !discovery.primaryKey().isEmpty()) {
                            requirements.add(oldColumns(input, node, Op.DELETE, discovery.primaryKey(), true));
                        }
                        continue;
                    }
                    if (model == null) continue;
                    var table = TargetModelResolver.renameForStream(vertex.stream(), model, sync.rename(), owners).name();
                    var key = match.keys().get(new MatchTarget(node, table));
                    if (key == null) continue;
                    boolean complete = discovery != null && (discovery.primaryKey().containsAll(key.fields())
                            || discovery.requiredUniqueKeys().stream().anyMatch(fields -> fields.containsAll(key.fields())));
                    for (Op operation : List.of(Op.UPDATE, Op.DELETE)) {
                        requirements.add(oldColumns(input, node, operation, key.fields(), complete));
                    }
                }
            }
        }
    }

    private void addDirectRetractionRequirements(Step.Inline step, Function<FromRef, List<String>> producers,
            Map<String, SourceVertex> vertices, List<CdcUnwindRequirements.Subject> requirements,
            Set<String> verifiedMatching) {
        var filter = step.body() instanceof TransformBody.Filter value ? value : null;
        var projection = step.body() instanceof TransformBody.MapProjection value ? value : null;
        if (filter == null && projection == null) return;
        var predicate = filter == null ? null : RowExpressions.rowInputs(filter.expr());
        String compared = filter == null ? null : RowExpressions.directStringComparisonColumn(filter.expr());
        for (var reference : refsOf(step.from())) {
            for (String stream : producers.apply(reference)) {
                var vertex = vertices.get(stream);
                if (vertex == null) continue;
                var model = tableForVertex(vertex);
                if (model == null || model.primaryKey().isEmpty()) continue;
                if (predicate != null && !predicate.columns().isEmpty()) {
                    var fields = new LinkedHashSet<>(model.primaryKey());
                    fields.addAll(predicate.columns());
                    boolean changingPredicate = compared != null && model.fields().stream().anyMatch(field ->
                            compared.equals(field.name()) && field.type() == io.tapstate.core.common.TapstateType.STRING);
                    if (predicate.supportsFilterReplay() && (changingPredicate || verifiedMatching.contains(vertex.stream()))) {
                        requirements.add(oldColumns(stream, step.id(), Op.UPDATE, List.copyOf(fields),
                                model.primaryKey().containsAll(fields)));
                        if (predicate.requiresOriginalEvent()) {
                            requirements.add(oldColumns(stream, step.id(), Op.DELETE, List.copyOf(fields),
                                    model.primaryKey().containsAll(fields)));
                        }
                    } else {
                        requirements.add(new CdcUnwindRequirements.Subject(stream, step.id(), Op.UPDATE,
                                String.join(", ", fields), io.tapstate.control.core.CdcStartEvidence.Requirement.OLD_COLUMNS,
                                io.tapstate.control.core.CdcStartEvidence.PathEvidence.UNKNOWN));
                    }
                }
                if (projection == null) continue;
                var priorFields = new LinkedHashSet<String>();
                projection.fields().values().forEach(rule -> {
                    if (!(rule instanceof FieldRule.Computed computed)) return;
                    String column = RowExpressions.movedColumn(computed.celExpr());
                    if (column != null && RowExpressions.movedAfterColumn(computed.celExpr()) == null) priorFields.add(column);
                });
                if (!priorFields.isEmpty()) {
                    requirements.add(oldColumns(stream, step.id(), Op.UPDATE, List.copyOf(priorFields),
                            model.primaryKey().containsAll(priorFields)));
                }
                if (projection.softDelete() != null) {
                    var fields = new LinkedHashSet<>(model.primaryKey());
                    fields.addAll(priorFields);
                    requirements.add(oldColumns(stream, step.id(), Op.DELETE, List.copyOf(fields),
                            model.primaryKey().containsAll(fields)));
                }
            }
        }
    }

    private void addJoinRequirements(Step.Inline step, TransformBody.Join join,
            Function<FromRef, List<String>> producers, Map<String, SourceVertex> vertices, Set<String> steps,
            List<CdcUnwindRequirements.Subject> requirements) {
        var compiled = compileJoin(step, join, sourceTablesByName(vertices), steps);
        var plan = compiled.plan();
        var aliases = ((FromClause.Aliases) step.from()).aliases();
        var dimensions = io.tapstate.runtime.engine.join.JoinDriver.oldDimensionKeys(plan, compiled.dimensionRowKeyColumns());
        for (var input : plan.from().sources()) {
            var ref = aliases.get(input.declared());
            if (ref == null) ref = aliases.get(input.table());
            if (ref == null) continue;
            var keys = input.equals(plan.factSource()) ? compiled.factKeyColumns() : dimensions.getOrDefault(input.name(), List.of());
            if (keys.isEmpty()) continue;
            for (String stream : producers.apply(ref)) {
                var vertex = vertices.get(stream);
                if (vertex == null) continue;
                var table = tableForVertex(vertex);
                boolean complete = table != null && table.primaryKey().containsAll(keys);
                requirements.add(oldColumns(stream, step.id(), Op.DELETE, keys, complete));
                requirements.add(oldColumnsIfKeyMoves(stream, step.id(), keys, complete));
            }
        }
    }

    private static CdcUnwindRequirements.Subject oldColumns(String stream, String step, Op event,
            List<String> columns, boolean complete) {
        return new CdcUnwindRequirements.Subject(stream, step, event, String.join(", ", columns),
                io.tapstate.control.core.CdcStartEvidence.Requirement.OLD_COLUMNS,
                complete ? io.tapstate.control.core.CdcStartEvidence.PathEvidence.AVAILABLE
                        : io.tapstate.control.core.CdcStartEvidence.PathEvidence.SPARSE_UNPROVEN);
    }

    private static CdcUnwindRequirements.Subject oldColumnsIfKeyMoves(String stream, String step, List<String> columns,
            boolean complete) {
        return new CdcUnwindRequirements.Subject(stream, step, Op.UPDATE, String.join(", ", columns),
                io.tapstate.control.core.CdcStartEvidence.Requirement.OLD_COLUMNS_IF_KEY_MOVES,
                complete ? io.tapstate.control.core.CdcStartEvidence.PathEvidence.AVAILABLE
                        : io.tapstate.control.core.CdcStartEvidence.PathEvidence.SPARSE_UNPROVEN);
    }

    List<PipelineWriteTargets.WriteTarget> startWriteTargets(PipelineResource definition, ArtifactStore captured,
            Function<SourceResource, SourceModel> models) {
        var read = new StoreBackedDagSource(storePort, sinkWriterBinder, nestSettings, storeReachability,
                sourcePlacement, captured, requireMarkedStore, members, parallelismBudget, modelRecords, models);
        return read.writeTargets(definition);
    }

    PipelineOutputNames.Description outputNameDetails(PipelineResource definition, Map<String, Resource> resources) {
        PipelineResource pipeline;
        try {
            pipeline = PipelineInlining.inline(definition, artifacts());
        } catch (TapstateException unavailable) {
            return new PipelineOutputNames.Description(new PipelineOutputNames.Result(List.of(), List.of(outputProblem(definition, unavailable))), Map.of());
        }
        List<PipelineOutputNames.Output> outputs = new ArrayList<>();
        List<PipelineOutputNames.Unresolved> unresolved = new ArrayList<>();
        Map<String, Set<PipelineInputs.Input>> inputs = new LinkedHashMap<>();
        Map<String, Set<String>> outputStreams = new LinkedHashMap<>();
        Map<String, PipelineOutputNames.NestMeasurement> nestMeasurements = Map.of();
        Set<String> qualifiedTables = Set.of();
        Set<String> duplicateTables = Set.of();
        Set<String> physicalTables = new HashSet<>();
        try {
            if (pipeline.view() instanceof ViewBlock.Inline view) {
                ViewTargetResolver.ViewTarget target = ViewTargetResolver.resolve(view, viewStoreId());
                outputs.add(new PipelineOutputNames.Output(view.id(), "view", target.sourceId(), target.collection(), view.id()));
            }
        } catch (TapstateException unavailable) {
            unresolved.add(outputProblem(pipeline, unavailable));
        }
        boolean sync = pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null && !serve.sync().isEmpty();
        if (sync || resources != null && pipeline.view() instanceof ViewBlock.Inline) {
            try {
                PartialOutputStreams partial = new PartialOutputStreams(pipeline, unresolved);
                if (resources != null && pipeline.view() instanceof ViewBlock.Inline view) {
                    Set<String> terminal = new LinkedHashSet<>();
                    partial.collect(view.from(), terminal, new HashSet<>());
                    outputStreams.put(view.id(), terminal);
                    if (view.from() instanceof FromRef.Literal && terminal.size() == 1)
                        inputs.put(view.id(), inputLineage(pipeline, partial, FromClause.list(view.from())));
                }
                if (sync) outputs.addAll(syncOutputNames(pipeline, partial, resources != null, inputs, outputStreams));
                if (resources != null) {
                    qualifiedTables = qualifiedTables(pipeline, partial);
                    // Source selection qualifies duplicates before invalid landings are omitted.
                    duplicateTables = partial.qualifiedTables;
                    // Even an invalid landing reserves its physical input measurement.
                    physicalTables.addAll(partial.dottedMeasurements);
                    for (var vertex : partial.vertices.values()) {
                        physicalTables.add(vertex.table());
                        String alias = vertex.sourceId() + "." + vertex.table();
                        if (partial.failures.keySet().stream().anyMatch(source -> partial.maySelect(source, alias)))
                            physicalTables.add(alias);
                    }
                    PipelinePhysicalTables.forEachExplicitTable(pipeline, physicalTables::add);
                    nestMeasurements = nestMeasurements(pipeline, partial, inputs, outputs, outputStreams);
                }
            } catch (TapstateException unavailable) {
                unresolved.add(outputProblem(pipeline, unavailable));
            }
        }
        return new PipelineOutputNames.Description(
                new PipelineOutputNames.Result(outputs, unresolved), inputs, qualifiedTables, nestMeasurements, physicalTables, duplicateTables);
    }

    private Map<String, PipelineOutputNames.NestMeasurement> nestMeasurements(PipelineResource pipeline, PartialOutputStreams partial,
            Map<String, Set<PipelineInputs.Input>> inputs, List<PipelineOutputNames.Output> outputs,
            Map<String, Set<String>> outputStreams) {
        Set<String> nestSteps = partial.assemblies.stream()
                .filter(stream -> stepOf(pipeline, stream) instanceof Step.Inline step
                        && step.body() instanceof TransformBody.Nest)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (nestSteps.isEmpty()) return Map.of();

        Map<String, Integer> consumers = new HashMap<>();
        outputStreams.values().forEach(streams -> streams.stream().flatMap(stream -> partial.arrivingStreams(stream).stream()).distinct()
                .forEach(stream -> consumers.merge(stream, 1, Integer::sum)));
        Set<PipelineOutputNames.Output> sharedTargets = sharedOutputTargets(outputs);
        Map<String, PipelineOutputNames.NestMeasurement> result = new LinkedHashMap<>();
        for (var output : outputs) {
            String identity = output.identity();
            Set<String> streams = outputStreams.getOrDefault(identity, Set.of());
            if (java.util.Collections.disjoint(streams, nestSteps)) continue;
            // A stream-keyed sample cannot separate sinks or cover another stream in the same collection.
            Set<String> arriving = streams.stream().flatMap(stream -> partial.arrivingStreams(stream).stream())
                    .collect(java.util.stream.Collectors.toSet());
            String key = null;
            if (!sharedTargets.contains(output) && arriving.size() == 1
                    && !inputs.getOrDefault(identity, Set.of()).isEmpty()) {
                String stream = arriving.iterator().next();
                if (consumers.get(stream) == 1
                        && !(partial.sourceStreams.contains(stream) && partial.assemblies.contains(stream))) key = stream;
            }
            result.put(identity, new PipelineOutputNames.NestMeasurement(key));
        }
        return result;
    }

    // Disjoint seed lists can name members of the same replica set. A matching writer needs
    // proof of distinct namespaces, even when a catalog metric would attribute them separately.
    private Set<PipelineOutputNames.Output> possibleMatchCollisions(List<PipelineOutputNames.Output> outputs) {
        var databases = new HashMap<String, Optional<String>>();
        var collisions = new HashSet<PipelineOutputNames.Output>();
        var byTable = outputs.stream().collect(java.util.stream.Collectors.groupingBy(PipelineOutputNames.Output::table));
        for (var peers : byTable.values()) {
            if (peers.size() == 1) continue;
            var owners = new HashMap<String, PipelineOutputNames.Output>();
            for (var output : peers) {
                var database = databases.computeIfAbsent(output.connection(), id -> artifacts().get(id)
                        .filter(SourceResource.class::isInstance).map(SourceResource.class::cast)
                        .map(MongoDestination::from).map(MongoDestination::database));
                if (database.isEmpty()) {
                    collisions.addAll(peers);
                    break;
                }
                var previous = owners.putIfAbsent(database.get(), output);
                if (previous != null) {
                    collisions.add(previous);
                    collisions.add(output);
                }
            }
        }
        return collisions;
    }

    private Set<PipelineOutputNames.Output> sharedOutputTargets(List<PipelineOutputNames.Output> outputs) {
        record Target(String collection, String connection, String database, String srvService, String host) { }
        Map<String, Optional<MongoDestination>> mongoDestinations = new HashMap<>();
        Map<Target, List<PipelineOutputNames.Output>> writers = new HashMap<>();
        for (var output : outputs) {
            var mongo = mongoDestinations.computeIfAbsent(output.connection(), id -> artifacts().get(id)
                    .filter(SourceResource.class::isInstance).map(SourceResource.class::cast)
                    .map(MongoDestination::from));
            var targets = mongo.map(destination -> destination.hosts().stream()
                            .map(host -> new Target(output.table(), null, destination.database(), destination.srvService(), host)).toList())
                    .orElseGet(() -> List.of(new Target(output.table(), output.connection(), null, null, null)));
            targets.forEach(target -> writers.computeIfAbsent(target, ignored -> new ArrayList<>()).add(output));
        }
        return writers.values().stream().filter(owners -> owners.size() > 1).flatMap(List::stream)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private static Set<String> qualifiedTables(PipelineResource pipeline, PartialOutputStreams partial) {
        Map<String, Set<String>> owners = new LinkedHashMap<>();
        partial.vertices.values().forEach(vertex -> owners.computeIfAbsent(vertex.table(), ignored -> new HashSet<>())
                .add(vertex.sourceId()));
        Set<String> qualified = new HashSet<>();
        qualified.addAll(partial.qualifiedTables);
        owners.forEach((table, sources) -> {
            if (sources.size() > 1 || !partial.failures.isEmpty() && pipeline.sourceBindings().size() > 1)
                qualified.add(table);
        });
        return Set.copyOf(qualified);
    }

    private static Set<PipelineInputs.Input> inputLineage(PipelineResource pipeline, PartialOutputStreams partial,
            FromClause from) {
        Set<String> streams = new LinkedHashSet<>();
        try {
            for (FromRef ref : refsOf(from)) {
                if (!collectStreams(pipeline, ref, partial.keys, partial.sources, partial.vertices,
                        partial.steps, streams, new HashSet<>(), StreamWalk.INPUTS, partial::inputReferenceAvailable)) return Set.of();
            }
        } catch (TapstateException unavailable) {
            return Set.of();
        }
        return partial.vertices.values().stream().filter(vertex -> streams.contains(vertex.stream()))
                .map(vertex -> new PipelineInputs.Input(vertex.artifactId(), vertex.table()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    private List<PipelineOutputNames.Output> syncOutputNames(PipelineResource pipeline, PartialOutputStreams partial,
            boolean includeInputs, Map<String, Set<PipelineInputs.Input>> inputs, Map<String, Set<String>> outputStreams) {
        ServeBlock.Inline serve = (ServeBlock.Inline) pipeline.serve();
        Map<String, SourceVertex> vertices = partial.vertices;
        Set<String> streams = new LinkedHashSet<>();
        for (FromRef ref : refsOf(serve.from())) partial.collect(ref, streams, new HashSet<>());
        Map<String, TargetTable> names = outputModelsWithoutColumns(pipeline, vertices, streams);
        partial.applyLandingKeys(serve.from(), streams, names);
        // Count physical arrivals as the writer does. Retain the routes for Nest measurements.
        var landedBy = new LinkedHashMap<String, List<String>>();
        streams = landing(pipeline.id(), streams, names, partial.forwardedStreams, landedBy, partial::record);
        Map<String, String> owners = sourceIdByTable(pipeline, vertices, partial.assemblies);
        String kind = pipeline.transforms() == null || pipeline.transforms().isEmpty() ? "replica" : "view";
        List<PipelineOutputNames.Output> outputs = new ArrayList<>();
        Map<SyncElement, Map<String, TargetTable>> resolved = new java.util.IdentityHashMap<>();
        for (SyncElement sync : serve.sync()) resolved.put(sync, partial.catalogTargets(names, streams, sync, owners));
        var conflicts = TargetModelResolver.conflictingDestinations(pipeline, serve.sync(), streams, names, owners,
                (sync, stream) -> resolved.get(sync).get(stream), partial::record);
        for (SyncElement sync : serve.sync()) {
            Set<String> joined = new HashSet<>();
            var rule = sync.rename();
            if (!conflicts.isEmpty() && rule != null && rule.map() != null && !TargetModelResolver.canCollapseNames(rule)
                    && rule.prefix() == null && rule.suffix() == null) {
                // Only a previously shared pair in this sync can contribute historical Join lag.
                var claims = resolved.get(sync).entrySet().stream().collect(java.util.stream.Collectors.groupingBy(
                        entry -> entry.getValue().name()));
                claims.forEach((table, pair) -> {
                    if (pair.size() != 2 || serve.sync().stream().anyMatch(other -> other != sync
                            && other.source().equals(sync.source()) && resolved.get(other).values().stream()
                                    .anyMatch(target -> table.equals(target.name())))) return;
                    for (var entry : pair) {
                        String stream = entry.getKey();
                        if (!(stepOf(pipeline, stream) instanceof Step.Inline inline)
                                || !(inline.body() instanceof TransformBody.Join)
                                || !table.equals(names.get(stream).name())) continue;
                        String mapped = (entry == pair.getFirst() ? pair.getLast() : pair.getFirst()).getKey();
                        String key = TargetModelResolver.mappingKey(mapped, names.get(mapped).name(), rule, owners);
                        if (table.equals(rule.map().get(key)) && table.equals(rule.map().getOrDefault(table, table)))
                            joined.add(table);
                    }
                });
            }
            // A Join and its direct fact can share a name but land in different collections.
            // Keep existing catalog addresses unless one would identify two destinations.
            Map<String, String> addresses = new LinkedHashMap<>();
            Map<String, String> destinations = new HashMap<>();
            Set<String> ambiguous = new HashSet<>();
            resolved.get(sync).forEach((stream, target) -> {
                String address = outputIdentity(sync, stream, names, owners, vertices);
                addresses.put(stream, address);
                String previous = destinations.putIfAbsent(address, target.name());
                if (previous != null && !previous.equals(target.name())) ambiguous.add(address);
            });
            Map<String, String> identities = new LinkedHashMap<>();
            for (var entry : resolved.get(sync).entrySet()) {
                if (!joined.contains(entry.getValue().name())
                        && conflicts.contains(new TargetModelResolver.Destination(sync.source(), entry.getValue().name()))) continue;
                String identity = identities.get(entry.getValue().name());
                if (identity == null) {
                    String address = addresses.get(entry.getKey());
                    identity = syncNodeId(sync) + ":" + (ambiguous.contains(address) ? entry.getKey() : address);
                    identities.put(entry.getValue().name(), identity);
                    outputs.add(new PipelineOutputNames.Output(syncNodeId(sync), kind, sync.source(), entry.getValue().name(), identity));
                }
                if (includeInputs) {
                    outputStreams.computeIfAbsent(identity, ignored -> new LinkedHashSet<>())
                            .addAll(landedBy.getOrDefault(entry.getKey(), List.of(entry.getKey())));
                    SourceVertex direct = vertices.values().stream().filter(vertex -> vertex.stream().equals(entry.getKey())).findFirst().orElse(null);
                    Set<PipelineInputs.Input> reached = serve.sync().stream().anyMatch(other ->
                            other.source().equals(sync.source()) && partial.unresolvedTargetPossible(other, entry.getValue().name()))
                            ? Set.of() : direct == null
                            ? inputLineage(pipeline, partial, FromClause.list(FromRef.literal(entry.getKey())))
                            : Set.of(new PipelineInputs.Input(direct.artifactId(), direct.table()));
                    inputs.merge(identity, reached, (previous, next) -> {
                        if (previous.isEmpty() || next.isEmpty()) return Set.of();
                        Set<PipelineInputs.Input> combined = new LinkedHashSet<>(previous);
                        combined.addAll(next);
                        return Set.copyOf(combined);
                    });
                }
            }
        }
        return outputs;
    }

    /** Isolates unavailable input branches without treating the remaining source universe as complete. */
    private final class PartialOutputStreams {
        private final PipelineResource pipeline;
        private final List<PipelineOutputNames.Unresolved> unresolved;
        private TapstateException firstFailure;
        private final Map<String, List<TapstateException>> failures = new LinkedHashMap<>();
        private final Map<String, Set<String>> withheldDestinations = new HashMap<>();
        private final Map<String, Optional<SourceResource>> failedDefinitions = new LinkedHashMap<>();
        private final Map<String, SourceVertex> vertices;
        private final Map<String, String> keys;
        private final Map<String, List<String>> sources;
        private final Set<String> steps;
        private final Set<String> sourceStreams;
        private final Set<String> assemblies = new HashSet<>();
        private final Map<String, Set<String>> forwardedStreams = new HashMap<>();
        private final Map<String, List<String>> resolvedSteps = new LinkedHashMap<>();
        private final Map<String, SourceModel> discoveries = new HashMap<>();

        private PartialOutputStreams(PipelineResource pipeline, List<PipelineOutputNames.Unresolved> unresolved) {
            this(pipeline, unresolved, null);
        }

        private PartialOutputStreams(PipelineResource pipeline, List<PipelineOutputNames.Unresolved> unresolved, FromClause editTerminal) {
            this(pipeline, unresolved, editTerminal, Set.of());
        }

        private final Set<String> declaredDotted = new LinkedHashSet<>();
        private final Set<String> dottedMeasurements = new LinkedHashSet<>();
        private final Set<String> qualifiedTables = new LinkedHashSet<>();

        private PartialOutputStreams(PipelineResource pipeline, List<PipelineOutputNames.Unresolved> unresolved,
                FromClause editTerminal, Set<String> existingQualifications) {
            this.pipeline = pipeline;
            this.unresolved = unresolved;
            this.qualifiedTables.addAll(existingQualifications);
            vertices = sourceVertices(pipeline, false, failures, editTerminal, declaredDotted, this.qualifiedTables,
                    editTerminal == null ? this : null);
            if (!existingQualifications.isEmpty()) {
                vertices.replaceAll((key, vertex) -> existingQualifications.contains(vertex.table()) ? vertex.qualified() : vertex);
                Set<String> streams = new HashSet<>();
                for (SourceVertex vertex : vertices.values()) {
                    if (!streams.add(vertex.stream()))
                        throw new TapstateException(io.tapstate.core.dsl.DslError.COMPOSITION,
                                Map.of("path", "serve.sync.rename", "detail", "Selected tables share a stream identity"), null);
                }
            }
            sourceStreams = vertices.values().stream().map(SourceVertex::stream)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
            keys = sourceKeyByTable(vertices);
            sources = sourceKeysById(vertices);
            pipeline.sourceBindings().forEach(id -> sources.putIfAbsent(id, List.of()));
            steps = stepIds(pipeline);
        }

        private void collect(FromRef ref, Set<String> streams, Set<String> visiting) {
            try {
                collectAvailable(ref, streams, visiting);
            } catch (TapstateException unavailable) {
                // An empty match against an incomplete universe is not evidence that the selector is empty.
                if (unavailable.code() != ActuationError.FROM_REGEX_EMPTY || failures.isEmpty()) record(unavailable);
            }
        }

        private void collectAvailable(FromRef ref, Set<String> streams, Set<String> visiting) {
            ViewBlock.Inline view = inlineViewNamed(pipeline, ref);
            if (view != null) {
                collect(view.from(), streams, visiting);
                return;
            }
            requireAvailableReference(ref);
            for (String key : upstreams(ref, keys, sources, vertices, steps)) {
                SourceVertex source = vertices.get(key);
                if (source != null) {
                    streams.add(source.stream());
                } else {
                    collectStep(key, streams, visiting);
                }
            }
        }

        private void collectStep(String key, Set<String> streams, Set<String> visiting) {
            List<String> cached = resolvedSteps.get(key);
            if (cached != null) {
                streams.addAll(cached);
                return;
            }
            Step step = stepOf(pipeline, key);
            if (step == null || !visiting.add(key)) return;
            Set<String> produced = new LinkedHashSet<>();
            try {
                collectStepOutputs(step, produced, visiting);
                resolvedSteps.put(key, List.copyOf(produced));
                streams.addAll(produced);
            } finally {
                visiting.remove(key);
            }
        }

        private void collectStepOutputs(Step step, Set<String> streams, Set<String> visiting) {
            FromRef root = assemblyRoot(step);
            if (root != null) {
                Set<String> roots = new LinkedHashSet<>();
                collect(root, roots, visiting);
                boolean passthrough = passthroughNestRoot(step) != null;
                boolean aggregate = step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Aggregate;
                if (!passthrough && !aggregate && roots.size() != 1) return;
                // The complete writer may have a different owner. Isolate this route before
                // strict owner resolution can discard unrelated, already resolved outputs.
                if (aggregate) {
                    var pending = unresolvedSources(List.of(root));
                    if (!pending.isEmpty()) {
                        reserveAggregateDestinations(step.id(), roots, pending);
                        return;
                    }
                }
                if (roots.isEmpty()) return;
                requireStableAssemblyName(step, roots);
                assemblies.add(step.id());
                if (passthrough) {
                    Set<String> arriving = new LinkedHashSet<>();
                    roots.forEach(stream -> arriving.addAll(arrivingStreams(stream)));
                    forwardedStreams.put(step.id(), Set.copyOf(arriving));
                }
                streams.add(step.id());
            } else {
                for (FromRef upstream : refsOf(step.from())) collect(upstream, streams, visiting);
            }
        }

        // A name alone cannot distinguish two routes that match the same rows on different keys.
        // Use the discovery already read for selection, and derive columns only for shared arrivals.
        private void applyLandingKeys(FromClause from, Set<String> streams, Map<String, TargetTable> names) {
            if (forwardedStreams.isEmpty() || discoveries.isEmpty()) return;
            Set<String> seen = new HashSet<>();
            Set<String> shared = new HashSet<>();
            for (String stream : streams) {
                for (String arriving : arrivingStreams(stream)) {
                    if (!seen.add(arriving)) shared.add(arriving);
                }
            }
            if (shared.isEmpty()) return;
            var bySource = new HashMap<String, Map<String, SourceTable>>();
            Map<String, SourceTable> inputs = new HashMap<>();
            var tables = sourceTablesByName(vertices);
            var aliases = nestTableNamesByAlias(pipeline, tables);
            var required = new LinkedHashSet<>(shared);
            var roots = new LinkedHashMap<String, RootTable>();
            var pending = new java.util.ArrayDeque<>(shared);
            while (!pending.isEmpty()) {
                String id = pending.removeFirst();
                if (stepOf(pipeline, id) instanceof Step.Inline step && step.body() instanceof TransformBody.Nest nest) {
                    var root = assembledRootTable(pipeline, nest, aliases, tables);
                    if (root == null) continue;
                    roots.put(id, root);
                    if (required.add(root.name())) pending.add(root.name());
                }
            }
            Map<String, TargetTable> physicalTargets = new HashMap<>();
            for (var vertex : vertices.values()) {
                if (!required.contains(vertex.stream())) continue;
                var source = bySource.computeIfAbsent(vertex.sourceId(),
                        binding -> TargetModelResolver.tablesByName(discoveries.get(binding))).get(vertex.table());
                if (source != null) {
                    inputs.put(vertex.stream(), source);
                    var target = TargetModelResolver.toTargetTable(source);
                    physicalTargets.put(vertex.stream(), target);
                    names.put(vertex.stream(), target);
                }
            }
            var producers = new LinkedHashMap<String, TargetTable>();
            for (Step step : pipeline.transforms()) {
                if (!required.contains(step.id()) || !(step instanceof Step.Inline inline)) continue;
                var root = roots.get(step.id());
                if (root != null && inline.body() instanceof TransformBody.Nest nest) {
                    producers.put(step.id(), nestTarget(root, nest, physicalTargets, producers));
                } else if (inline.body() instanceof TransformBody.Join join) {
                    try {
                        var plan = compileJoin(inline, join, tables, steps, vertex -> {
                            var model = discoveries.get(vertex.sourceId());
                            return model == null ? null : discoveredTable(model, vertex.table());
                        });
                        producers.put(step.id(), joinTarget(plan, physicalTargets, true));
                    } catch (TapstateException unavailable) {
                        record(unavailable);
                    }
                }
            }
            var routes = new LinkedHashSet<String>();
            for (String stream : streams) {
                if (java.util.Collections.disjoint(arrivingStreams(stream), shared)) continue;
                routes.add(stream);
                if (stepOf(pipeline, stream) instanceof Step.Inline inline
                        && inline.body() instanceof TransformBody.Nest nest) {
                    var root = assembledRootTable(pipeline, nest, aliases, tables);
                    if (root != null) names.put(stream, nestTarget(root, nest, physicalTargets, producers));
                }
            }
            names.putAll(publishedTargets(pipeline, from, routes, names, assemblies, vertices, vertex -> {
                var source = inputs.get(vertex.stream());
                return source == null ? null : NodeColumns.known(SourceSchemaCopy.columnsOf(source));
            }, this::record));
        }

        private Set<String> arrivingStreams(String stream) {
            return sourceStreams.contains(stream) ? Set.of(stream) : forwardedStreams.getOrDefault(stream, Set.of(stream));
        }

        private void requireStableAssemblyName(Step step, Set<String> roots) {
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join) {
                // Discovery may qualify a join's fact name when another source selects that table.
                for (SourceVertex vertex : vertices.values()) {
                    if (!roots.contains(vertex.stream())) continue;
                    try {
                        requireUnambiguousUnavailableSources(vertex.table());
                    } catch (TapstateException unavailable) {
                        reserveJoinDestinations(vertex);
                        throw unavailable;
                    }
                }
            }
        }

        private void reserveAggregateDestinations(String name, Set<String> roots, Set<String> pendingSources) {
            if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) return;
            var bindings = new LinkedHashSet<>(pendingSources);
            for (var vertex : vertices.values()) {
                if (roots.contains(vertex.stream())) bindings.add(vertex.sourceId());
            }
            for (var sync : serve.sync()) {
                var pending = withheldDestinations.computeIfAbsent(sync.source(), ignored -> new HashSet<>());
                pending.add(io.tapstate.core.model.TableRename.apply(name, sync.rename()));
                if (roots.size() <= 1) {
                    for (String binding : bindings)
                        pending.add(io.tapstate.core.model.TableRename.destination(name, binding, sync.rename(), declaredDotted));
                }
            }
        }

        private void reserveJoinDestinations(SourceVertex fact) {
            if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null) return;
            String table = fact.table();
            String qualified = fact.sourceId() + "." + table;
            for (SyncElement sync : serve.sync()) {
                var pending = withheldDestinations.computeIfAbsent(sync.source(), ignored -> new HashSet<>());
                var rule = sync.rename();
                pending.add(io.tapstate.core.model.TableRename.destination(table, fact.sourceId(), rule, declaredDotted));
                pending.add(io.tapstate.core.model.TableRename.destination(qualified, fact.sourceId(), rule, declaredDotted, true));
            }
        }

        /** A known target stays independent only when undiscovered tables cannot be renamed into it. */
        private boolean unresolvedTargetPossible(SyncElement sync, String target) {
            if (withheldDestinations.getOrDefault(sync.source(), Set.of()).contains(target)) return true;
            Set<String> unavailableSources = unresolvedSources(refsOf(((ServeBlock.Inline) pipeline.serve()).from()));
            if (unavailableSources.isEmpty()) return false;
            var rename = sync.rename();
            if (TargetModelResolver.canCollapseNames(rename)) {
                // Replacement and case conversion cannot be inverted. Replay finite missing selections
                // through the same routing and naming rules, keeping open selections conservative.
                var pending = new LinkedHashSet<PendingTable>();
                for (String source : unavailableSources) {
                    for (TapstateException missing : failures.get(source)) {
                        if (missing.code() != ActuationError.SOURCE_TABLE_NOT_DISCOVERED
                                && missing.code() != ActuationError.SOURCE_TABLE_SPEC_UNSUPPORTED) return true;
                        if (!(missing.args().get("table") instanceof String table)) return true;
                        pending.add(new PendingTable(source, table));
                    }
                }
                return pendingCanReachTarget(sync, pending, target);
            }
            Set<String> candidates = new LinkedHashSet<>();
            if (rename != null && rename.map() != null) rename.map().forEach((table, output) -> {
                if (target.equals(output)) candidates.add(table);
            });
            String prefix = rename == null || rename.prefix() == null ? "" : rename.prefix();
            String suffix = rename == null || rename.suffix() == null ? "" : rename.suffix();
            if (target.startsWith(prefix) && target.endsWith(suffix)
                    && target.length() >= prefix.length() + suffix.length()) {
                String table = target.substring(prefix.length(), target.length() - suffix.length());
                if (io.tapstate.core.model.TableRename.apply(table, rename).equals(target)) candidates.add(table);
            }
            for (String source : unavailableSources) {
                for (String candidate : candidates) {
                    if (unresolvedTableCanReachTarget(sync, source, candidate, target)) return true;
                    String qualification = source + ".";
                    if (candidate.startsWith(qualification)) {
                        String table = candidate.substring(qualification.length());
                        if (unresolvedTableCanReachTarget(sync, source, table, target)) return true;
                    }
                }
            }
            return false;
        }

        private boolean missingMatches(FromRef.Regex regex, String source, List<TapstateException> problems) {
            if (regexMayMatch(regex.pattern(), source)) return true;
            for (var problem : problems) {
                if (!(problem.args().get("table") instanceof String table)
                        || regexMayMatch(regex.pattern(), table)
                        || regexMayMatch(regex.pattern(), source + "." + table)) return true;
            }
            return false;
        }

        private Set<String> unresolvedSources(java.util.Collection<FromRef> references) {
            if (failures.isEmpty()) return Set.of();
            Set<String> unavailable = new LinkedHashSet<>();
            java.util.function.Predicate<FromRef> observe = ref -> {
                if (ref instanceof FromRef.Regex regex) {
                    failures.forEach((source, problems) -> {
                        if (missingMatches(regex, source, problems)) unavailable.add(source);
                    });
                }
                else {
                    String token = ((FromRef.Literal) ref).ref();
                    for (String source : failures.keySet()) {
                        if (token.equals(source)) unavailable.add(source);
                        else if (token.startsWith(source + ".")) {
                            String table = token.substring(source.length() + 1);
                            if (!hasKnownTable(source, table) && maySelect(source, table)) unavailable.add(source);
                        } else if (!steps.contains(token) && !pipeline.sourceBindings().contains(token)
                                && pipeline.sourceBindings().stream().noneMatch(id -> token.startsWith(id + "."))
                                && !hasKnownTable(source, token) && maySelect(source, token)) unavailable.add(source);
                    }
                }
                return true;
            };
            try {
                Set<String> roots = new LinkedHashSet<>();
                for (FromRef ref : references) {
                    if (!collectStreams(pipeline, ref, keys, sources, vertices, steps, roots,
                            new HashSet<>(), StreamWalk.OUTPUT_ROOTS, observe)) return Set.copyOf(failures.keySet());
                }
                return Set.copyOf(unavailable);
            } catch (TapstateException incomplete) {
                return Set.copyOf(failures.keySet());
            }
        }

        private record PendingTable(String source, String table) {}

        private boolean unresolvedTableCanReachTarget(SyncElement sync, String source, String table, String target) {
            return pendingCanReachTarget(sync, Set.of(new PendingTable(source, table)), target);
        }

        private boolean pendingCanReachTarget(SyncElement sync, Set<PendingTable> pending, String target) {
            // Resolve the entire finite selection together so a missing sibling cannot break the replay.
            Map<String, SourceVertex> possible = new LinkedHashMap<>(vertices);
            Set<String> markers = new LinkedHashSet<>();
            for (PendingTable input : pending) {
                String source = input.source();
                String table = input.table();
                if (hasKnownTable(source, table) || !maySelect(source, table)) continue;
                String marker = source + "." + table;
                markers.add(marker);
                possible.put(marker, new SourceVertex(pipeline.id(), source, pipeline.sourceReference(source).id(),
                        table, null, table, declaredDotted));
            }
            if (markers.isEmpty()) return false;
            Map<String, Long> counts = possible.values().stream().collect(java.util.stream.Collectors.groupingBy(
                    SourceVertex::table, java.util.stream.Collectors.counting()));
            possible.replaceAll((key, vertex) -> counts.get(vertex.table()) > 1
                    ? vertex.qualified() : vertex);
            Set<String> missingStreams = markers.stream().map(key -> possible.get(key).stream())
                    .collect(java.util.stream.Collectors.toSet());
            Map<String, String> possibleKeys = sourceKeyByTable(possible);
            Map<String, List<String>> possibleSources = sourceKeysById(possible);
            pipeline.sourceBindings().forEach(id -> possibleSources.putIfAbsent(id, List.of()));
            try {
                Set<String> streams = streamsReaching(pipeline, ((ServeBlock.Inline) pipeline.serve()).from(),
                        possibleKeys, possibleSources, possible, steps);
                Map<String, TargetTable> models = outputModelsWithoutColumns(pipeline, possible, streams);
                Map<String, String> owners = sourceIdByTable(pipeline, possible, streams);
                Set<String> direct = possible.values().stream().map(SourceVertex::stream)
                        .collect(java.util.stream.Collectors.toSet());
                for (String stream : streams) {
                    // A blank name has no destination. The actual catalog pass reports its diagnostic.
                    try {
                        if (!TargetModelResolver.renameForStream(stream, models.get(stream), sync.rename(), owners)
                                .name().equals(target)) continue;
                    } catch (TapstateException invalid) {
                        if (invalid.code() == io.tapstate.core.dsl.DslError.ILLEGAL_VALUE
                                && "serve.sync.rename".equals(invalid.args().get("path"))) continue;
                        throw invalid;
                    }
                    // Resolved dotted streams must not be parsed again as authored references.
                    if (missingStreams.contains(stream)) return true;
                    if (direct.contains(stream)) continue;
                    Set<String> roots = new LinkedHashSet<>();
                    if (!collectStreams(pipeline, FromRef.literal(stream), possibleKeys, possibleSources,
                            possible, steps, roots, new HashSet<>(), StreamWalk.OUTPUT_ROOTS, ignored -> true)) return true;
                    if (!java.util.Collections.disjoint(roots, missingStreams)) return true;
                }
                return false;
            } catch (TapstateException unavailable) {
                return true;
            }
        }

        private boolean inputReferenceAvailable(FromRef ref) {
            try {
                requireAvailableReference(ref);
                if (ref instanceof FromRef.Regex) return failures.isEmpty();
                return !failures.containsKey(((FromRef.Literal) ref).ref());
            } catch (TapstateException unavailable) {
                return false;
            }
        }

        private void requireAvailableReference(FromRef ref) {
            if (ref instanceof FromRef.Regex) {
                failures.values().forEach(errors -> errors.forEach(this::record));
                return;
            }
            String token = ((FromRef.Literal) ref).ref();
            for (var entry : failures.entrySet()) {
                if (token.equals(entry.getKey())) {
                    entry.getValue().forEach(this::record);
                    return;
                }
                String prefix = entry.getKey() + ".";
                if (token.startsWith(prefix)) {
                    if (hasKnownTable(entry.getKey(), token.substring(prefix.length()))) return;
                    entry.getValue().forEach(this::record);
                    throw entry.getValue().getFirst();
                }
            }
            if (steps.contains(token) || pipeline.sourceBindings().contains(token)) return;
            int dot = token.indexOf('.');
            if (dot > 0 && pipeline.sourceBindings().contains(token.substring(0, dot))) return;
            requireUnambiguousUnavailableSources(token);
        }

        private void requireUnambiguousUnavailableSources(String table) {
            for (var entry : failures.entrySet()) {
                if (!hasKnownTable(entry.getKey(), table) && maySelect(entry.getKey(), table)) {
                    entry.getValue().forEach(this::record);
                    throw entry.getValue().getFirst();
                }
            }
        }

        private boolean hasKnownTable(String sourceId, String table) {
            return vertices.values().stream().anyMatch(vertex ->
                    vertex.sourceId().equals(sourceId) && vertex.table().equals(table));
        }

        private boolean maySelect(String sourceId, String table) {
            if (!PipelineTableSelection.references(pipeline, sourceId, table)) return false;
            SourceResource source = failedDefinitions.computeIfAbsent(sourceId, id -> artifacts().get(pipeline.sourceReference(id).id())
                    .filter(SourceResource.class::isInstance).map(SourceResource.class::cast)).orElse(null);
            if (source == null || source.tables() == null) return true;
            for (TableRef selector : source.tables()) {
                if (selectorMayMatch(selector, table)) return true;
            }
            return false;
        }

        private boolean selectorMayMatch(TableRef selector, String table) {
            return switch (selector) {
                case TableRef.Literal literal -> literal.name().equals(table);
                case TableRef.Spec spec -> spec.name().equals(table);
                case TableRef.Regex regex -> regexMayMatch(regex.pattern(), table);
            };
        }

        private boolean regexMayMatch(String pattern, String table) {
            try {
                return Pattern.compile(pattern).matcher(table).matches();
            } catch (PatternSyntaxException invalid) {
                return true;
            }
        }

        // Catalog reads can report a bad landing alongside its healthy siblings. Start and
        // writer resolution still validate the entire selection before making any changes.
        private Map<String, TargetTable> catalogTargets(Map<String, TargetTable> names, Set<String> streams,
                SyncElement sync, Map<String, String> owners) {
            var result = new LinkedHashMap<String, TargetTable>();
            for (String stream : streams) {
                try {
                    String table = names.get(stream).name();
                    String key = TargetModelResolver.mappingKey(stream, table, sync.rename(), owners);
                    if (!key.equals(table)) checkCatalogAlias(sync, key, table);
                    result.put(stream, TargetModelResolver.renameForStream(stream, names.get(stream), sync.rename(), owners));
                } catch (TapstateException invalid) {
                    record(invalid);
                }
            }
            return result;
        }

        private void checkCatalogAlias(SyncElement sync, String key, String table) {
            String mapped = io.tapstate.core.model.TableRename.apply(key, sync.rename());
            String fallback = io.tapstate.core.model.TableRename.apply(table, sync.rename());
            if (java.util.Objects.equals(mapped, fallback)) return;
            try {
                requireUnambiguousUnavailableSources(key);
            } catch (TapstateException unavailable) {
                // Discovery may reserve the spelling even if the pending input only feeds a view.
                var pending = withheldDestinations.computeIfAbsent(sync.source(), ignored -> new HashSet<>());
                pending.add(mapped);
                pending.add(fallback);
                throw unavailable;
            }
        }

        private void record(TapstateException error) {
            if (firstFailure == null) firstFailure = error;
            var problem = outputProblem(pipeline, error);
            if (!unresolved.contains(problem)) unresolved.add(problem);
        }
    }

    private Map<String, TargetTable> outputModelsWithoutColumns(PipelineResource pipeline,
            Map<String, SourceVertex> vertices, Set<String> streams) {
        return outputModelsWithoutColumns(pipeline, vertices, streams, pipeline.serve() != null);
    }

    private Map<String, TargetTable> outputModelsWithoutColumns(PipelineResource pipeline,
            Map<String, SourceVertex> vertices, Set<String> streams, boolean storedDestinations) {
        Map<String, TargetTable> names = new LinkedHashMap<>();
        vertices.values().forEach(vertex -> names.put(vertex.stream(), new TargetTable(vertex.table(), List.of())));
        Map<String, TargetTable> physicalNames = new LinkedHashMap<>(names);
        Map<String, SourceVertex> tables = sourceTablesByName(vertices);
        Map<String, NestTable> roots = nestTableNamesByAlias(pipeline, tables);
        for (String stream : streams) {
            Step step = stepOf(pipeline, stream);
            String table = null;
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest) {
                RootTable root = assembledRootTable(pipeline, nest, roots, tables, storedDestinations);
                if (root != null && root.destination() != null) {
                    names.put(stream, new TargetTable(root.destination(), List.of()));
                    continue;
                }
                if (root != null) table = root.name();
            } else if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join) {
                // A join's compiled fact name retains qualification when physical source names repeat.
                // Preserve that existing write address instead of silently relocating its collection.
                table = nestTableName(assemblyRoot(step), tables);
                names.put(stream, new TargetTable(table, List.of()));
                continue;
            } else if (AggregateSteps.of(step) != null) {
                // An aggregate's rows land in a table named by the step, whatever its input is called.
                names.put(stream, new TargetTable(stream, List.of()));
                continue;
            }
            if (table != null) {
                names.put(stream, physicalNames.getOrDefault(table, new TargetTable(table, List.of())));
            }
        }
        return names;
    }

    /**
     * The table a nest's documents are written as: the root alias's own table, or - where the alias
     * names a step - the table that step reads, followed through steps that keep each row as one row
     * under the same key. A map or a filter over a single input is such a step: a map that adds a
     * column, or turns deletes into marked updates, still writes the root table's rows. Without this
     * the alias resolves to the step's name with no key, and the target is then created under that
     * name and appended to on every change instead of upserted by the root key.
     *
     * <p>Anything else - a script, a union, an unwind, a nest - stops the walk where it is, since what
     * such a step emits is not the table it reads one row for one row.
     */
    private RootTable assembledRootTable(PipelineResource pipeline, TransformBody.Nest nest,
            Map<String, NestTable> byAlias, Map<String, SourceVertex> sourceTables) {
        return assembledRootTable(pipeline, nest, byAlias, sourceTables, pipeline.serve() != null);
    }

    private RootTable assembledRootTable(PipelineResource pipeline, TransformBody.Nest nest,
            Map<String, NestTable> byAlias, Map<String, SourceVertex> sourceTables, boolean storedDestinations) {
        NestTable alias = byAlias.get(nest.root().from());
        if (alias == null) {
            return null;
        }
        var ref = aliasRef(pipeline, nest);
        RowPreservingSource walked = rowPreservingSource(pipeline, ref, sourceTables);
        // An existing direct binding names its destination after the binding, even when
        // the root's key and field model come from a differently named physical stream.
        String destination = storedDestinations && ref instanceof FromRef.Literal literal
                && pipeline.sourceBindings().contains(literal.ref()) ? literal.ref() : null;
        return walked == null
                ? new RootTable(alias.name(), List.of(), destination)
                : new RootTable(walked.stream(), walked.projections(), destination);
    }

    /**
     * The table an assembly's documents land in, and the maps between that table and the nest, nearest
     * the table first. The maps are what turn the table's column names into the ones the root's key is
     * written in.
     */
    private record RootTable(String name, List<Map<String, FieldRule>> projections, String destination) {}

    /** The reference a nest step binds its root alias to, or null where the step declares no aliases. */
    private static FromRef aliasRef(PipelineResource pipeline, TransformBody.Nest nest) {
        for (Step step : pipeline.transforms()) {
            if (step instanceof Step.Inline inline && inline.body() == nest
                    && inline.from() instanceof FromClause.Aliases aliases) {
                return aliases.aliases().get(nest.root().from());
            }
        }
        return null;
    }

    /**
     * Where the rows behind a reference come from when they reach it one row per source row: the source
     * stream, and the maps they passed on the way, nearest the source first.
     *
     * <p>The walk follows single-input maps and filters only. It answers null where the reference cannot identify
     * a single resolved source stream, and where the walk stops at any other step - a script,
     * a union, an unwind, a nest - because what such a step emits is not the table it reads, and naming
     * that step's input as the table would move an existing target somewhere its rows never were.
     *
     * <p>A source that selects one table is read by its id, and that id is not a stream: the walk ends
     * at the stream that source's table is read as, which keeps a requalified stream - two sources
     * reading tables of one name - attached to the source it was named through.
     */
    private static RowPreservingSource rowPreservingSource(PipelineResource pipeline, FromRef ref,
            Map<String, SourceVertex> sourceTables) {
        List<Map<String, FieldRule>> projections = new ArrayList<>();
        Set<String> seen = new HashSet<>();
        while (ref instanceof FromRef.Literal literal) {
            Step step = stepOf(pipeline, literal.ref());
            if (step == null) {
                projections = new ArrayList<>(projections);
                java.util.Collections.reverse(projections);
                String stream = streamOf(pipeline, literal.ref(), sourceTables);
                return stream == null ? null : new RowPreservingSource(stream, List.copyOf(projections));
            }
            if (!seen.add(literal.ref()) || !(step instanceof Step.Inline inline)
                    || !(inline.body() instanceof TransformBody.MapProjection
                            || inline.body() instanceof TransformBody.Filter)
                    || !(inline.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1) {
                return null;
            }
            if (inline.body() instanceof TransformBody.MapProjection projection) {
                projections.add(projection.outputFields());
            }
            ref = flow.refs().get(0);
        }
        return null;
    }

    private record RowPreservingSource(String stream, List<Map<String, FieldRule>> projections) { }

    /** A reference as the stream it reads: a stream or table name as written, a one-table source's id as that table's stream. */
    private static String streamOf(PipelineResource pipeline, String ref, Map<String, SourceVertex> sourceTables) {
        Set<String> streams = new LinkedHashSet<>();
        sourceTables.values().stream().filter(vertex -> vertex.sourceId().equals(ref))
                .forEach(vertex -> streams.add(vertex.stream()));
        // Bindings precede bare physical names, including names owned by a different source.
        if (pipeline.sourceBindings().contains(ref)) return streams.size() == 1 ? streams.iterator().next() : null;
        String resolved = nestTableName(FromRef.literal(ref), sourceTables);
        if (sourceTables.containsKey(resolved)) return resolved;
        return streams.size() == 1 ? streams.iterator().next() : null;
    }

    private static TargetTable nestTarget(RootTable root, TransformBody.Nest nest, Map<String, TargetTable> sources,
            Map<String, TargetTable> producers) {
        TargetTable source = sources.get(root.name());
        TargetTable producer = producers.get(root.name());
        if (producer != null) {
            // A second Nest lands on the producing step name but inherits its root columns.
            source = new TargetTable(root.name(), producer.fields(), producer.indexes(), producer.unwindIdentity());
        }
        TargetTable model = source == null ? new TargetTable(root.name(), List.of())
                : TargetModelResolver.keyedOn(projectedModel(source, root.projections()), nest.root().key());
        return root.destination() == null ? model
                : new TargetTable(root.destination(), model.fields(), model.indexes(), model.unwindIdentity());
    }

    /**
     * A source table's model as the given maps write its rows, nearest the source first: the columns
     * each map names, in its order and including any soft-delete marker it adds, then the columns it
     * passes through. A renamed or passed-through column keeps what the source declared about it; a
     * literal or computed column is a new value with only the type the pipeline gives it, and is never
     * part of the source's key. An index survives only while every column it covers still carries the
     * source's value.
     */
    private static TargetTable projectedModel(TargetTable model, List<Map<String, FieldRule>> projections) {
        if (projections.isEmpty()) {
            return model;
        }
        ProjectedColumns projected = ProjectedColumns.of(model.fields());
        for (Map<String, FieldRule> rules : projections) {
            projected = projected.through(rules);
        }
        Map<String, String> nowNamed = new LinkedHashMap<>();
        projected.carriedFrom().forEach((output, source) -> nowNamed.put(source, output));
        List<TargetIndex> indexes = model.indexes().stream()
                .filter(index -> nowNamed.keySet().containsAll(index.fields()))
                .map(index -> new TargetIndex(index.fields().stream().map(nowNamed::get).toList(),
                        index.unique(), index.constrainsEveryRow()))
                .toList();
        return new TargetTable(model.name(), projected.fields(), indexes, model.unwindIdentity());
    }

    /**
     * A table's columns after some maps, and for each column that still holds a source column's value,
     * which source column that is.
     */
    private record ProjectedColumns(List<TargetField> fields, Map<String, String> carriedFrom) {

        static ProjectedColumns of(List<TargetField> fields) {
            Map<String, String> carriedFrom = new LinkedHashMap<>();
            for (TargetField field : fields) {
                carriedFrom.put(field.name(), field.name());
            }
            return new ProjectedColumns(fields, carriedFrom);
        }

        /** These columns as one map writes them: its named columns in its order, then the ones it passes through. */
        ProjectedColumns through(Map<String, FieldRule> rules) {
            Map<String, TargetField> upstream = new LinkedHashMap<>();
            Map<String, TapstateType> types = new LinkedHashMap<>();
            for (TargetField field : fields) {
                upstream.put(field.name(), field);
                types.put(field.name(), field.inferredType() == null ? TapstateType.UNKNOWN : field.inferredType());
            }
            Map<String, TargetField> out = new LinkedHashMap<>();
            Map<String, String> carried = new LinkedHashMap<>();
            Set<String> consumed = new HashSet<>();
            rules.forEach((output, rule) -> {
                if (rule instanceof FieldRule.Rename rename) {
                    consumed.add(rename.sourceField());
                    TargetField field = upstream.get(rename.sourceField());
                    if (field != null) {
                        out.put(output, new TargetField(output, field.type(), field.primaryKey(),
                                field.inferredType(), field.numericType(), field.stringType()));
                        carry(output, rename.sourceField(), carried);
                    }
                } else if (rule instanceof FieldRule.Literal literal) {
                    out.put(output, new TargetField(output, null, false, NodeColumns.literalType(literal.value())));
                } else if (rule instanceof FieldRule.Computed computed) {
                    out.put(output, computedField(output, computed.celExpr(), upstream, types));
                }
            });
            for (TargetField field : fields) {
                if (!out.containsKey(field.name()) && !consumed.contains(field.name())
                        && !(rules.get(field.name()) instanceof FieldRule.Drop)) {
                    out.put(field.name(), field);
                    carry(field.name(), field.name(), carried);
                }
            }
            return new ProjectedColumns(List.copyOf(out.values()), carried);
        }

        /**
         * A computed column. One that does nothing but read another column holds that column's own
         * value, so it keeps the numeric and string descriptors a rename keeps; any other expression
         * produces a value nothing was declared about.
         */
        private static TargetField computedField(String output, String expr, Map<String, TargetField> upstream,
                Map<String, TapstateType> types) {
            TapstateType type = RowExpressions.typedValueType(expr, types);
            String movedColumn = RowExpressions.movedColumn(expr);
            TargetField moved = movedColumn == null ? null : upstream.get(movedColumn);
            return moved == null ? new TargetField(output, null, false, type)
                    : new TargetField(output, null, false, type, moved.numericType(), moved.stringType());
        }

        private void carry(String output, String upstreamName, Map<String, String> carried) {
            String source = carriedFrom.get(upstreamName);
            if (source != null) {
                carried.put(output, source);
            }
        }
    }

    /** The source reference that determines an assembly's physical output name and source ownership. */
    private static FromRef assemblyRoot(Step step) {
        if (AggregateSteps.of(step) != null) {
            // An aggregate reads one input; what it publishes belongs to the source of that input.
            List<FromRef> refs = refsOf(step.from());
            return refs.size() == 1 ? refs.getFirst() : null;
        }
        if (!(step instanceof Step.Inline inline) || !(step.from() instanceof FromClause.Aliases aliases)) {
            return null;
        }
        if (inline.body() instanceof TransformBody.Nest nest) {
            return aliases.aliases().get(nest.root().from());
        }
        if (inline.body() instanceof TransformBody.Join join) {
            return joinAssemblyRoot(step.id(), aliases, join);
        }
        return null;
    }

    private static FromRef joinAssemblyRoot(String stepId, FromClause.Aliases aliases, TransformBody.Join join) {
        try {
            io.tapstate.core.sql.JoinTree tree = io.tapstate.core.sql.SqlFrontEnd.fromTree(join.sql());
            List<io.tapstate.core.sql.JoinTree.Source> sources = tree.sources();
            for (io.tapstate.core.sql.JoinTree.Source source : sources) {
                if (!aliases.aliases().containsKey(source.declared())) {
                    throw new TapstateException(ActuationError.JOIN_SOURCE_NOT_DECLARED,
                            Map.of("step", stepId, "name", source.declared()), null);
                }
            }
            return aliases.aliases().get(sources.getFirst().declared());
        } catch (io.tapstate.core.sql.SqlFrontEndException invalid) {
            throw new TapstateException(ActuationError.JOIN_SQL_INVALID,
                    Map.of("step", stepId, "detail", diagnosis(invalid)), invalid);
        }
    }

    private static String outputIdentity(SyncElement sync, String stream, Map<String, TargetTable> names,
            Map<String, String> owners, Map<String, SourceVertex> vertices) {
        String original = names.get(stream).name();
        String key = TargetModelResolver.mappingKey(stream, original, sync.rename(), owners);
        if (!key.equals(original)) return key;
        return vertices.values().stream().anyMatch(v -> v.stream().equals(stream)) ? stream : original;
    }

    private static PipelineOutputNames.Unresolved outputProblem(PipelineResource pipeline, TapstateException error) {
        return new PipelineOutputNames.Unresolved(pipeline.id(), error.code().code(), error.args());
    }

    @FunctionalInterface
    interface TargetModelConsumer {
        void accept(PipelineWriteTargets.WriteTarget coordinate, String stream, TargetTable model);
    }

    static boolean signedJoin(PipelineResource pipeline) {
        return pipeline.view() == null && pipeline.transforms() != null && pipeline.transforms().size() == 1
                && pipeline.transforms().getFirst() instanceof Step.Inline step && step.body() instanceof TransformBody.Join
                && pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null
                && readModeOf(pipeline) == ReadMode.SNAPSHOT_AND_CDC
                && serve.sync().stream().anyMatch(sync -> writeMode(sync.writeMode()) == WriteMode.UPSERT);
    }

    private static void requireDirectJoin(PipelineResource pipeline, Map<String, CompiledJoin> joins, Set<String> landing) {
        if (pipeline.view() != null || joins.size() != 1 || pipeline.transforms().size() != 1
                || !joins.keySet().equals(landing) || !(pipeline.serve() instanceof ServeBlock.Inline serve)
                || serve.sync() == null || serve.sync().stream().noneMatch(s -> writeMode(s.writeMode()) == WriteMode.UPSERT)
                || serve.sync().stream().anyMatch(s -> onFullLoad(s.onFullLoad()) == OnFullLoad.CLEAR)
                || readModeOf(pipeline) != ReadMode.SNAPSHOT_AND_CDC)
            throw NativeJoinTargetApplications.refused(pipeline.id());
    }

    // The single serial vertex owns the original input ACK. Its factory still binds and
    // publishes every actual destination in the authored preparation roster.
    private static ServeBlock.Inline joinOutput(ServeBlock.Inline serve) {
        var leader = serve.sync().stream().filter(s -> writeMode(s.writeMode()) == WriteMode.UPSERT)
                .findFirst().orElseThrow();
        return new ServeBlock.Inline(serve.id(), serve.from(), List.of(leader), serve.query(), serve.push());
    }

    private Map<String, JoinReplicaPreparation.Input> replicaInputs(CompiledJoin join,
            Map<String, SourceVertex> vertices, PipelineCaptureBindings bindings) {
        var selected = sourceTablesByName(vertices);
        var inputs = new LinkedHashMap<String, JoinReplicaPreparation.Input>();
        for (var alias : join.plan().from().sources()) {
            if (alias.alternativeOf() != null) continue;
            var vertex = selected.get(join.tableByName().get(alias.name()));
            if (vertex == null || bindings == null) throw ThreeLayerStorePort.refused();
            var binding = bindings.require(vertex.sourceId(), vertex.resolution().chainId().value(), vertex.table());
            var source = StoredArtifacts.requireSource(artifacts(), vertex.artifactId());
            inputs.put(alias.name(), new JoinReplicaPreparation.Input(binding, source, vertex.table(), vertex.stream()));
        }
        var fact = inputs.get(join.plan().factSource().name());
        var dimensions = inputs.values().stream().filter(input -> !input.stream().equals(fact.stream()))
                .map(JoinReplicaPreparation.Input::identity).distinct().toList();
        var settings = ((ThreeLayerStorePort) storePort).replicaSettings(dimensions);
        inputs.replaceAll((alias, input) -> {
            if (input.stream().equals(fact.stream())) return input;
            var model = tableForVertex(selected.get(join.tableByName().get(alias)));
            return model == null ? input : input.pin(JoinReplicaPreparation.DimensionKey.proven(
                    model.primaryKey(), settings.get(input.identity())));
        });
        return Map.copyOf(inputs);
    }

    static JoinReplicaPreparation.Target joinApplicationTarget(ThreeLayerStorePort port, ReadOnlyArtifactSnapshot snapshot,
            String id, String step, String node) {
        var pipeline = PipelineInlining.inline(StoredArtifacts.requirePipeline(snapshot, id), snapshot);
        var join = inlineStepsById(pipeline).get(step);
        if (!(pipeline.serve() instanceof ServeBlock.Inline serve) || serve.sync() == null
                || join == null || !(join.body() instanceof TransformBody.Join)) throw NativeJoinTargetApplications.refused(id);
        var element = serve.sync().stream().filter(sync -> node.equals(syncNodeId(sync))).findFirst()
                .orElseThrow(() -> NativeJoinTargetApplications.refused(id));
        var dag = joinApplicationModels(port, snapshot, pipeline);
        var selected = new ArrayList<TargetTable>();
        dag.replicaWriteTargets(pipeline, (coordinate, stream, table) -> {
            if (node.equals(coordinate.element()) && step.equals(stream)) selected.add(table);
        });
        if (selected.size() != 1) throw NativeJoinTargetApplications.refused(id);
        return dag.joinTargetBinding(pipeline, element, selected.getFirst());
    }

    static StoreBackedDagSource joinApplicationModels(ThreeLayerStorePort port,
            ReadOnlyArtifactSnapshot snapshot, PipelineResource pipeline) {
        var sources = pipeline.sourceIds().stream().distinct().map(source -> StoredArtifacts.requireSource(snapshot, source)).toList();
        var models = SourceModelSnapshot.capture(pipeline.id(), sources, port.startSchemas());
        return new StoreBackedDagSource(port, assembledSinkWriterBinder(), NestSettings.defaults(),
                StoreReachability.assumingReachable(), SourcePlacement.anyMember(), snapshot, false,
                () -> List.of(LOCAL_MEMBER), ParallelismBudget.DEFAULTS, unscopedModelRecords(port), models::model);
    }

    JoinReplicaPreparation.Target joinTargetBinding(PipelineResource pipeline, SyncElement element, TargetTable table) {
        String node = syncNodeId(element);
        var source = StoredArtifacts.requireSource(artifacts(), element.source());
        var config = new io.tapstate.spi.sink.SinkConfig(source.connector(), source.config(), writeMode(element.writeMode()),
                ddl(element.ddl()), table, new PipelineNode(pipeline.id(), node), onFullLoad(element.onFullLoad()), true);
        if (config.writeMode() != WriteMode.UPSERT) throw NativeJoinTargetApplications.refused(pipeline.id());
        var fingerprint = CanonicalHash.ofText(JsonWriter.write(List.of(CanonicalHash.of(pipeline), node,
                CanonicalHash.of(source), io.tapstate.adapters.pdk.PdkSinkPreparations.modelHash(table))));
        if (table.matchFields() != null) {
            if (table.matchOriginHash() == null) throw NativeJoinTargetApplications.refused(pipeline.id());
            fingerprint = CanonicalHash.ofText(JsonWriter.write(List.of(fingerprint, table.matchOriginHash(), table.writeKey())));
        }
        return new JoinReplicaPreparation.Target(config, table, fingerprint);
    }

    void replicaWriteTargets(PipelineResource definition, TargetModelConsumer models) {
        var pipeline = PipelineInlining.inline(definition, artifacts());
        requireDiscovered(pipeline);
        collectSyncWriteTargets(definition, pipeline, (ServeBlock.Inline) pipeline.serve(), models, new ArrayList<>(), true);
    }

    List<PipelineWriteTargets.WriteTarget> writeTargets(PipelineResource definition, TargetModelConsumer models) {
        PipelineResource pipeline = PipelineInlining.inline(definition, artifacts());
        requireDiscovered(pipeline);
        List<PipelineWriteTargets.WriteTarget> written = new ArrayList<>();
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null && !serve.sync().isEmpty()) {
            collectSyncWriteTargets(definition, pipeline, serve, models, written, false);
        }
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            ViewTargetResolver.ViewTarget target = ViewTargetResolver.resolve(view, viewStoreId());
            String definedIn = definition.view() instanceof ViewBlock.Use use ? use.use() : null;
            written.add(new PipelineWriteTargets.WriteTarget(view.id(),
                    PipelineWriteTargets.WriteTarget.Kind.VIEW, target.sourceId(), target.collection(),
                    view.onFullLoad() == null ? io.tapstate.core.model.OnFullLoad.APPEND : view.onFullLoad(),
                    definedIn));
        }
        return List.copyOf(written);
    }

    private void collectSyncWriteTargets(PipelineResource definition, PipelineResource pipeline,
            ServeBlock.Inline serve, TargetModelConsumer models, List<PipelineWriteTargets.WriteTarget> written, boolean replica) {
        Map<String, SourceVertex> vertices = sourceVertices(pipeline);
        Map<String, String> sourceIdByTable = sourceIdByTable(pipeline, vertices);
        Map<String, TargetTable> bySourceTable = sourceTargets(vertices);
        var joins = compiledJoins(pipeline, sourceTablesByName(vertices));
        Map<String, TargetTable> assembled = assembledTargets(pipeline, bySourceTable, vertices, joins, null, replica);
        var verified = serve.sync().stream().anyMatch(SyncElement::hasMatchFields)
                ? validateMatchFields(pipeline, artifacts(), DraftModelInputs.forStart(artifacts(), modelInputs), List.of())
                : VerifiedMatchPlan.EMPTY;
        TerminalTargets terminal = terminalTargets(pipeline.id(), pipeline, serve.from(), bySourceTable,
                assembled, vertices, this::discoveredColumns, verified.streams());
        String definedIn = definition.serve() instanceof ServeBlock.Use use ? use.use() : null;
        for (SyncElement element : serve.sync()) {
            io.tapstate.core.model.OnFullLoad policy = element.onFullLoad() == null
                    ? io.tapstate.core.model.OnFullLoad.APPEND : element.onFullLoad();
            Set<String> tables = new LinkedHashSet<>();
            for (var entry : verified.bind(syncNodeId(element), TargetModelResolver.syncTargets(pipeline,
                    terminal.targets(), terminal.landing(), element, sourceIdByTable)).entrySet()) {
                TargetTable table = entry.getValue();
                var coordinate = new PipelineWriteTargets.WriteTarget(syncNodeId(element),
                        PipelineWriteTargets.WriteTarget.Kind.SYNC, element.source(), table.name(),
                        policy, definedIn);
                if (tables.add(table.name())) written.add(coordinate);
                models.accept(coordinate, entry.getKey(), table);
            }
        }
    }

    /**
     * What names a serve.sync element as a node of its pipeline: its own id, which authoring generates
     * for an element that declares none and holds unique across everything a pipeline names inside
     * itself. That uniqueness is what makes it usable as a node id at all — the ids of two sinks of one
     * pipeline have to differ or their connectors share one set of notes.
     *
     * <p>The fall back to the source written to is for an artifact that reached the store without going
     * through authoring, where the id is still what the model says it is: optional. It names something
     * rather than leaving the sink with no node at all. Two id-less elements writing to one target would
     * name the same node, which is why authoring generating the ids is what this rests on rather than
     * the fallback.
     */
    private static String syncNodeId(SyncElement element) {
        return io.tapstate.core.model.PipelineConnectorNodes.syncNodeId(element);
    }

    /**
     * The producer vertex keys a reference names.
     *
     * <p>A reference reaching a source names the <em>table</em> that source reads, not the source itself,
     * while the vertex reading it is keyed by the source id — so a token naming one of the pipeline's tables
     * resolves to that source's vertex. Any other literal is already a vertex key: a step id, or a source id
     * where the source declares no table to be addressed by instead. Translating here is what this binding is
     * for: the builder is told which vertices a reference produces and cannot know that a table implies one.
     *
     * <p>A regex reference expands selected source tables and transform step ids in declaration order. A
     * regex that expands to no producer is rejected before a broken DAG can be assembled.
     */
    private static List<String> upstreams(
            FromRef ref,
            Map<String, String> sourceIdByTable,
            Map<String, List<String>> sourceKeysById,
            Map<String, SourceVertex> sourceVertices,
            Set<String> stepIds) {
        if (ref instanceof FromRef.Literal literal) {
            List<String> sourceKeys = sourceKeysById.get(literal.ref());
            if (sourceKeys != null) {
                return List.copyOf(sourceKeys);
            }
            if (sourceVertices.containsKey(literal.ref())) {
                return List.of(literal.ref());
            }
            int dot = literal.ref().indexOf('.');
            if (dot > 0) {
                String sourceId = literal.ref().substring(0, dot);
                String table = literal.ref().substring(dot + 1);
                List<String> qualified = sourceKeysById.get(sourceId);
                if (qualified != null) {
                    List<String> matches = qualified.stream()
                            .filter(key -> sourceVertices.get(key).table().equals(table))
                            .toList();
                    if (matches.isEmpty()) {
                        throw new TapstateException(
                                ActuationError.SOURCE_TABLE_NOT_DISCOVERED,
                                Map.of("source", sourceId, "table", table), null);
                    }
                    return matches;
                }
            }
            if (sourceIdByTable.containsKey(literal.ref())) {
                List<String> owners = sourceVertices.values().stream()
                        .filter(vertex -> vertex.table().equals(literal.ref()))
                        .map(SourceVertex::sourceId).distinct().toList();
                if (owners.size() > 1) {
                    throw new TapstateException(ActuationError.SOURCE_TABLE_AMBIGUOUS,
                            Map.of("table", literal.ref(), "sources", String.join(", ", owners)), null);
                }
            }
            return List.of(sourceIdByTable.getOrDefault(literal.ref(), literal.ref()));
        }
        FromRef.Regex regex = (FromRef.Regex) ref;
        final Pattern pattern;
        try {
            pattern = Pattern.compile(regex.pattern());
        } catch (PatternSyntaxException exception) {
            throw new TapstateException(
                    ActuationError.FROM_REGEX_INVALID, Map.of("regex", regex.pattern()), exception);
        }
        LinkedHashSet<String> matches = new LinkedHashSet<>();
        for (Map.Entry<String, SourceVertex> entry : sourceVertices.entrySet()) {
            SourceVertex vertex = entry.getValue();
            if (pattern.matcher(vertex.table()).matches()
                    || pattern.matcher(entry.getKey()).matches()
                    || pattern.matcher(vertex.sourceId()).matches()
                    || pattern.matcher(vertex.sourceId() + "." + vertex.table()).matches()) {
                matches.add(entry.getKey());
            }
        }
        for (String stepId : stepIds) {
            if (pattern.matcher(stepId).matches()) {
                matches.add(stepId);
            }
        }
        if (matches.isEmpty()) {
            throw new TapstateException(ActuationError.FROM_REGEX_EMPTY, Map.of("regex", regex.pattern()), null);
        }
        return List.copyOf(matches);
    }

    private static Set<String> stepIds(PipelineResource pipeline) {
        if (pipeline.transforms() == null) {
            return Set.of();
        }
        return pipeline.transforms().stream().map(Step::id).collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new));
    }

    private static WriteMode writeMode(io.tapstate.core.model.WriteMode mode) {
        io.tapstate.core.model.WriteMode resolved = mode != null ? mode : io.tapstate.core.model.WriteMode.UPSERT;
        return switch (resolved) {
            case UPSERT -> WriteMode.UPSERT;
            case APPEND -> WriteMode.APPEND;
        };
    }

    private static DdlPolicy ddl(io.tapstate.core.model.DdlPolicy policy) {
        io.tapstate.core.model.DdlPolicy resolved = policy != null ? policy : io.tapstate.core.model.DdlPolicy.FAIL;
        return switch (resolved) {
            case APPLY -> DdlPolicy.APPLY;
            case IGNORE -> DdlPolicy.IGNORE;
            case FAIL -> DdlPolicy.FAIL;
        };
    }

    private ArtifactStore artifacts() {
        return artifactStore;
    }

    /**
     * The seam that binds a serve.sync target's resolved connector coordinates to the sink-writer supplier
     * shipped onto the DAG. Production binds the PDK factory that resolves the connector member-side; a test
     * can bind a capturing sink so the topology runs without a real connector.
     */
    private record StreamGraph(
            PipelineResource pipeline,
            Map<String, SourceVertex> vertices,
            Map<String, String> tables,
            Map<String, List<String>> sources,
            Set<String> steps) {
        private List<String> upstreamsOf(FromRef from) {
            return upstreams(from, tables, sources, vertices, steps);
        }
    }

    private static void observeTargetOrigins(
            StreamGraph graph, Set<String> streams, TargetPreparations preparations) {
        for (String stream : streams) {
            var origins = new HashSet<String>();
            graph.vertices().values().stream()
                    .filter(vertex -> vertex.stream().equals(stream))
                    .forEach(vertex -> origins.add(vertex.sourceId()));
            if (origins.isEmpty()) collectTargetOrigins(graph, stream, origins, new HashSet<>());
            preparations.observeOrigins(stream, origins);
        }
    }

    private static void collectTargetOrigins(
            StreamGraph graph, String key, Set<String> result, Set<String> visited) {
        var vertex = graph.vertices().get(key);
        if (vertex != null) {
            result.add(vertex.sourceId());
            return;
        }
        if (!visited.add(key)) return;
        var step = stepOf(graph.pipeline(), key);
        if (step == null) return;
        for (var ref : refsOf(step.from())) {
            for (String upstream :
                    upstreams(
                            ref,
                            graph.tables(),
                            graph.sources(),
                            graph.vertices(),
                            graph.steps())) {
                collectTargetOrigins(graph, upstream, result, visited);
            }
        }
    }
    static final class TargetPreparations {
        final List<io.tapstate.spi.store.SinkPreparationStore.Input> inputs=new ArrayList<>();
        final List<io.tapstate.spi.store.SinkPreparationStore.Prepared> models=new ArrayList<>();
        final io.tapstate.spi.store.SinkPreparationStore store;
        final io.tapstate.spi.store.PipelinePreparationInputs authoring;
        final Set<String> sampledSources;
        final Set<String> sampledStreams=new java.util.HashSet<>();
        TargetPreparations(io.tapstate.spi.store.SinkPreparationStore store,PipelineCaptureBindings capture) {
            this.store=store;this.authoring=capture==null?null:capture.authoring();this.sampledSources=capture==null?Set.of():capture.sampledSources();
            if(!sampledSources.isEmpty() && (store==null || authoring==null))throw new IllegalArgumentException("sampled targets need original preparation access");
        }
        void observeOrigins(String stream,Set<String> origins) {
            if(!origins.isEmpty() && sampledSources.containsAll(origins))sampledStreams.add(stream);
        }

        Set<String> eligibleStreams(Map<String, TargetTable> targets) {
            if (sampledStreams.isEmpty()) return Set.of();
            // Restoring a sampled model requires every input to the physical table to be sampled.
            var eligible = new HashSet<String>();
            var declaredTables = new HashSet<String>();
            targets.forEach((stream, target) -> {
                if (sampledStreams.contains(stream)) eligible.add(stream);
                else declaredTables.add(target.name());
            });
            if (!declaredTables.isEmpty()) {
                eligible.removeIf(stream -> declaredTables.contains(targets.get(stream).name()));
            }
            return eligible;
        }

        void publish(PipelineConvergencePass pass, io.tapstate.spi.store.WorkloadClaimFence claim, ServeBlock serve) {
            var layout = SinkPreparationStore.MatchLayout.of(serve);
            if (!layout.isEmpty()) {
                var guard = pass.guardOriginal(claim);
                guard.run();
                store.prepareTargets(List.copyOf(inputs), List.copyOf(models), layout);
                guard.run();
                return;
            }
            if(!models.isEmpty())pass.prepareSinkModels(claim,List.copyOf(inputs),List.copyOf(models));else pass.prepareSinkTargets(claim,List.copyOf(inputs));
        }
    }

    @FunctionalInterface
    interface SinkWriterBinder {
        default SupplierEx<SinkWriter> scoped(
                SupplierEx<SinkWriter> factory,
                ExecutionFence original,
                TargetPreparations plan,
                Runnable requireActive) {
            return scoped(factory,original,plan.inputs,requireActive);
        }

        default SupplierEx<SinkWriter> scoped(
                SupplierEx<SinkWriter> factory,
                ExecutionFence original,
                List<io.tapstate.spi.store.SinkPreparationStore.Input> roster,
                Runnable requireActive) {
            if(original!=null && original.scope()!=null && factory instanceof PdkSinkWriterFactory)
                throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE,Map.of(),null);
            return factory;
        }

        SupplierEx<SinkWriter> bind(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                TargetTable target, PipelineNode node);

        default SupplierEx<SinkWriter> bind(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node) {
            return bind(connectorId, settings, writeMode, ddl,
                    targets.size() == 1 ? targets.values().iterator().next() : null, node);
        }
        default SupplierEx<SinkWriter> bindView(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node) {
            return bind(connectorId, settings, writeMode, ddl, targets, node);
        }

        default SupplierEx<SinkWriter> bindView(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node, OnFullLoad onFullLoad, boolean fullLoad) {
            return bind(connectorId, settings, writeMode, ddl, targets, node, onFullLoad, fullLoad);
        }

        default SupplierEx<SinkWriter> bind(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node, OnFullLoad onFullLoad, boolean fullLoad) {
            return bind(connectorId, settings, writeMode, ddl, targets, node);
        }
    }

    static final class PdkSinkWriterBinder implements SinkWriterBinder {
        private final io.tapstate.spi.store.RequiredNoteStore notes;
        private final io.tapstate.adapters.pdk.ConnectorProvisioner provisioner;
        private final java.util.function.Predicate<io.tapstate.spi.store.PipelineIntentScope> recoveryPinned;
        private final ArtifactStore artifacts;
        private PipelineConnectorExecutions connectorExecutions;
        private String defaultSourceId;
        private Optional<io.tapstate.spi.store.SourceBindingSnapshot> defaultSourceBinding() {
            return defaultSourceId == null ? artifacts.managedDefaultSourceId().flatMap(artifacts::sourceBindingForSinkStartup)
                    : artifacts.sourceBindingForSinkStartup(defaultSourceId);
        }
        PdkSinkWriterBinder(){this.notes=null;this.provisioner=null;this.recoveryPinned=ignored -> false;this.artifacts=null;}
        PdkSinkWriterBinder(io.tapstate.spi.store.RequiredNoteStore notes,io.tapstate.adapters.pdk.ConnectorProvisioner provisioner){this(notes,provisioner,ignored -> false);}
        PdkSinkWriterBinder(io.tapstate.spi.store.RequiredNoteStore notes,io.tapstate.adapters.pdk.ConnectorProvisioner provisioner,java.util.function.Predicate<io.tapstate.spi.store.PipelineIntentScope> recoveryPinned){this(notes,provisioner,recoveryPinned,null);}
        PdkSinkWriterBinder(io.tapstate.spi.store.RequiredNoteStore notes,io.tapstate.adapters.pdk.ConnectorProvisioner provisioner,java.util.function.Predicate<io.tapstate.spi.store.PipelineIntentScope> recoveryPinned,ArtifactStore artifacts){this.notes=Objects.requireNonNull(notes,"notes");this.provisioner=Objects.requireNonNull(provisioner,"provisioner");this.recoveryPinned=Objects.requireNonNull(recoveryPinned);this.artifacts=artifacts;}
        @Override public SupplierEx<SinkWriter> scoped(SupplierEx<SinkWriter> factory,ExecutionFence original,
                List<io.tapstate.spi.store.SinkPreparationStore.Input> roster,Runnable requireActive) {
            if(original==null || original.scope()==null)return factory;
            if(!(factory instanceof PdkSinkWriterFactory sink))throw new IllegalStateException("the configured binder requires a concrete target factory");
            if(notes==null || provisioner==null)throw new TapstateException(io.tapstate.spi.store.IoError.NOTE_SCOPE_UNAVAILABLE,Map.of(),null);
            var run=ConfiguredSinkRun.prepare(original,sink.config(),sink.purpose(),notes,provisioner,requireActive,recoveryPinned.test(original.scope()),
                    connectorExecutions == null ? null : connectorExecutions.selection(original.scope(), requireActive)
                            .binding(sink.config().node().nodeId(), sink.purpose()));
            if(artifacts!=null) {
                var identity=defaultSourceBinding()
                        .filter(value->value.source().connector().equals(sink.config().connectorId()) && value.source().config().equals(sink.config().settings()));
                if(identity.isPresent())run=run.withSource(identity.orElseThrow());
            }
            var observer=io.tapstate.spi.capture.SourceOperationObserver.NONE;
            if(run.source()!=null)observer=ScopedSinkStateProvider.local()
                    .observeOriginal(run,sink.config(),"assessment",requireActive,requireActive);
            Map<String,io.tapstate.adapters.pdk.TargetIdentityPlan> assessed;
            try {assessed=run.assessTargets(sink.config(),sink.targets(),notes,provisioner,requireActive,observer);}
            finally {observer.close();}
            var bound=sink.forRun(run,assessed);
            requireActive.run();roster.addAll(bound.preparationInputs(original.scope()));return bound;
        }

        @Override
        public SupplierEx<SinkWriter> scoped(
                SupplierEx<SinkWriter> factory,
                ExecutionFence original,
                TargetPreparations plan,
                Runnable requireActive) {
            if(!(factory instanceof PdkSinkWriterFactory sink))return scoped(factory,original,plan.inputs,requireActive);
            var eligible = plan.eligibleStreams(sink.targets());
            if(eligible.isEmpty())return scoped(factory,original,plan.inputs,requireActive);
            if(notes==null || provisioner==null)throw new IllegalStateException("configured sampled targets require their original binder");
            var run=ConfiguredSinkRun.prepare(original,sink.config(),sink.purpose(),notes,provisioner,requireActive,recoveryPinned.test(original.scope()),
                    connectorExecutions == null ? null : connectorExecutions.selection(original.scope(), requireActive)
                            .binding(sink.config().node().nodeId(), sink.purpose()));
            if(artifacts!=null) {
                var identity=defaultSourceBinding()
                        .filter(value->value.source().connector().equals(sink.config().connectorId()) && value.source().config().equals(sink.config().settings()));
                if(identity.isPresent())run=run.withSource(identity.orElseThrow());
            }
            var restored=new LinkedHashMap<>(sink.targets());
            var keys=eligible.stream().map(stream -> new io.tapstate.spi.store.SinkPreparationStore.Key(original.scope(),sink.purpose(),sink.node().nodeId(),sink.targets().get(stream).name())).distinct().toList();
            var retained=plan.store.retainedModels(keys,io.tapstate.core.model.OnFullLoad.valueOf(sink.onFullLoad().name()),sink.fullLoad(),plan.authoring);
            for(String stream:eligible) {
                var input = sink.targets().get(stream);
                var key =
                        new io.tapstate.spi.store.SinkPreparationStore.Key(
                                original.scope(),
                                sink.purpose(),
                                sink.node().nodeId(),
                                input.name());
                var body=retained.get(key);if(body!=null)restored.put(stream,restoreLogical(input,body.canonical()));
            }
            var frozenSink=sink.withTargets(restored);
            // Only restored original structure, never the new sample, is assessed for an existing v2 target.
            var observer=io.tapstate.spi.capture.SourceOperationObserver.NONE;
            if(run.source()!=null)observer=ScopedSinkStateProvider.local().observeOriginal(run,frozenSink.config(),"assessment",requireActive,requireActive);
            Map<String,io.tapstate.adapters.pdk.TargetIdentityPlan> identities;
            try {identities=run.assessTargets(frozenSink.config(),restored,notes,provisioner,requireActive,observer);}
            finally {observer.close();}
            var candidates=eligible.stream().map(stream -> io.tapstate.adapters.pdk.PdkSinkPreparations.prepared(
                    original.scope(),sink.node(),sink.purpose(),sink.onFullLoad(),sink.fullLoad(),identities.get(stream).target())).distinct().toList();
            var resolved=plan.store.resolveModels(candidates,plan.authoring).stream().distinct().toList();
            if (!new java.util.HashSet<>(candidates).equals(new java.util.HashSet<>(resolved)))
                throw new TapstateException(
                        io.tapstate.spi.store.IoError.PIPELINE_STATE_REBUILD_REQUIRED,
                        Map.of(PIPELINE_PARAMETER, original.pipelineId()),
                        null);
            var bound=frozenSink.forRun(run,identities);requireActive.run();plan.models.addAll(resolved);plan.inputs.addAll(bound.preparationInputs(original.scope()));return bound;
        }

        static TargetTable restoreLogical(TargetTable observed,byte[] canonical) {
            var physical=io.tapstate.adapters.pdk.PdkSinkPreparations.target(canonical,observed.unwindIdentity());
            var identity = observed.unwindIdentity();
            String from = null;
            String to = null;
            if(identity!=null && identity.sourceIdField()!=null) {
                var names=physical.fields().stream().map(io.tapstate.spi.sink.TargetField::name).collect(java.util.stream.Collectors.toSet());
                var missing=identity.parentKey().stream().filter(name -> !names.contains(name)).toList();
                long keys=physical.fields().stream().filter(io.tapstate.spi.sink.TargetField::primaryKey).count();
                if(keys>identity.parentKey().size() && missing.size()==1 && names.contains(identity.sourceIdField())){from=identity.sourceIdField();to=missing.getFirst();}
            }
            String original = from;
            String logical = to;
            java.util.function.UnaryOperator<String> rename=name -> Objects.equals(name,original)?logical:name;
            return new TargetTable(physical.name(),physical.fields().stream().map(field -> new io.tapstate.spi.sink.TargetField(
                    rename.apply(field.name()),field.type(),field.primaryKey(),field.inferredType(),field.numericType(),field.stringType())).toList(),
                    physical.indexes().stream().map(index -> new io.tapstate.spi.sink.TargetIndex(index.fields().stream().map(rename).toList(),index.unique(),index.constrainsEveryRow())).toList(),
                    identity, observed.matchFields(), observed.matchOriginHash(), observed.uniqueMatchKey(), observed.createMatchIndex());
        }

        @Override
        public SupplierEx<SinkWriter> bindView(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node) {
            return bindView(connectorId, settings, writeMode, ddl, targets, node, OnFullLoad.APPEND, true);
        }

        @Override
        public SupplierEx<SinkWriter> bindView(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node, OnFullLoad onFullLoad, boolean fullLoad) {
            return new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, targets, node,
                    onFullLoad, fullLoad, PipelineNode.Purpose.VIEW);
        }

        @Override
        public SupplierEx<SinkWriter> bind(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                TargetTable target, PipelineNode node) {
            return new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, target, node);
        }

        @Override
        public SupplierEx<SinkWriter> bind(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node) {
            return new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, targets, node);
        }
        @Override
        public SupplierEx<SinkWriter> bind(
                String connectorId, Map<String, Object> settings, WriteMode writeMode, DdlPolicy ddl,
                Map<String, TargetTable> targets, PipelineNode node, OnFullLoad onFullLoad, boolean fullLoad) {
            return new PdkSinkWriterFactory(connectorId, settings, writeMode, ddl, targets, node,
                    onFullLoad, fullLoad);
        }
    }
}
