package io.tapstate.runtime.engine;

import com.hazelcast.function.SupplierEx;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Vertex;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.dsl.aggregate.AggregateDefinition;
import io.tapstate.core.dsl.aggregate.AggregateStepSpec;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.lifecycle.AwaitedLoad;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.InternalFields;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.runtime.engine.aggregate.AggregateProcessor;
import io.tapstate.runtime.engine.aggregate.AggregateStores;
import io.tapstate.runtime.engine.join.JoinDag;
import io.tapstate.runtime.engine.join.JoinMaps;
import io.tapstate.runtime.engine.nest.NestDag;
import io.tapstate.runtime.engine.nest.NestFrontier;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.engine.nest.NestStateLedger;
import io.tapstate.runtime.engine.nest.NestTable;
import io.tapstate.runtime.engine.nest.NestTopology;
import io.tapstate.spi.sink.SinkWriter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Compiles one pipeline into one Jet DAG: source vertices to a linear transform chain to serve
 * sink vertices, wired by explicit edges. The builder is topology only - it submits nothing and
 * re-judges nothing - so a caller can assert the graph shape without running a job.
 */
public final class PipelineDagBuilder {

    /**
     * The name prefix every serve-sink vertex carries. The engine picks serve sinks out of a job's
     * metrics by this prefix to sum the records that reached them, so the prefix is a shared contract
     * between the builder that stamps it and the engine that reads it.
     */
    static final String SERVE_VERTEX_PREFIX = "serve.";

    /**
     * The name prefix every view materialization vertex carries. Kept distinct from the serve prefix so
     * a measurement can still say which output it belongs to - delivered outward, or materialized into
     * the state store - while both count as output the engine sums.
     */
    static final String VIEW_VERTEX_PREFIX = "view.";

    /**
     * The name prefix of the router in front of a sink that runs on several processors, followed by that
     * sink's own name. Deliberately neither of the two output prefixes: the router passes rows on and writes
     * nothing, and a vertex named as an output would have every row it passes counted as delivered.
     */
    static final String ROUTE_VERTEX_PREFIX = "route.";

    private PipelineDagBuilder() {
    }

    /**
     * The vertex a pipeline's view is drawn as - which is also the pipeline node a run works out its width
     * under, so a shape naming this node is read by the sink it was worked out for.
     */
    public static String viewVertex(ViewBlock.Inline view) {
        return VIEW_VERTEX_PREFIX + view.id();
    }

    /** The vertex the {@code index}th {@code serve.sync} element is drawn as, and the node its width is under. */
    public static String serveVertex(SyncElement element, int index) {
        return SERVE_VERTEX_PREFIX + (element.id() != null ? element.id() : index);
    }

    /**
     * Every namespace this pipeline's nests keep state in, empty for a pipeline that has none.
     *
     * <p>Answered by compiling the tree rather than by reading back anything a run left behind: the run
     * that writes the state takes the names from the compiled tree, so compiling it is asking the same
     * question of the same source. The pipeline handed in must be the one the run is built from — compiled
     * from a later revision this names where the <em>next</em> run would write, not where this one does —
     * which is why a run is asked as it starts and what it answers is written down, rather than the
     * question being put again once the run is over and the pipeline may have been edited since.
     *
     * <p>Which steps are nests is decided by {@link #nestOf}, the same way the build decides it. Two
     * walks that judged that differently would drop the namespaces of one set of steps while a run wrote
     * to another's, and nothing would report the difference.
     */
    public static Set<String> nestStateNamespaces(PipelineResource pipeline, Function<String, NestTable> tables) {
        if (pipeline.transforms() == null) {
            return Set.of();
        }
        Set<String> namespaces = new LinkedHashSet<>();
        for (Step step : pipeline.transforms()) {
            TransformBody.Nest nest = nestOf(step);
            if (nest != null) {
                namespaces.addAll(NestTopology.compile(pipeline.id(), step.id(), nest, tables).stateNamespaces());
            }
        }
        return namespaces;
    }

    /**
     * Every map namespace of every nest, paired with the database that nest resolves to. An absent
     * per-nest state block inherits {@code defaultDatabase}; the artifact remains absent rather than being
     * rewritten with that environmental value.
     */
    public static Map<String, String> nestStateDatabases(PipelineResource pipeline,
            Function<String, NestTable> tables, String defaultDatabase) {
        if (pipeline.transforms() == null) {
            return Map.of();
        }
        Map<String, String> databases = new LinkedHashMap<>();
        for (Step step : pipeline.transforms()) {
            TransformBody.Nest nest = nestOf(step);
            if (nest == null) {
                continue;
            }
            String database = stateDatabase(nest, defaultDatabase);
            for (String namespace :
                    NestTopology.compile(pipeline.id(), step.id(), nest, tables).stateNamespaces()) {
                String previous = databases.putIfAbsent(namespace, database);
                if (previous != null && !previous.equals(database)) {
                    throw new IllegalStateException("nest namespace '" + namespace
                            + "' resolves to both " + previous + " and " + database);
                }
            }
        }
        return Map.copyOf(databases);
    }

    /**
     * How many vertices each nest step draws that hold a thread of their own for the life of a run - every vertex
     * that keeps state - by step id. Each of them runs as wide as its step does, so a member runs this many times
     * the step's per-member width of such threads; a nest that assembles nothing draws none.
     */
    public static Map<String, Integer> nestBlockingVertices(PipelineResource pipeline,
            Function<String, NestTable> tables) {
        if (pipeline.transforms() == null) {
            return Map.of();
        }
        Map<String, Integer> byStep = new LinkedHashMap<>();
        for (Step step : pipeline.transforms()) {
            TransformBody.Nest nest = nestOf(step);
            if (nest != null) {
                NestTopology topology = NestTopology.compile(pipeline.id(), step.id(), nest, tables);
                byStep.put(step.id(), topology.isPassthrough() ? 0
                        : topology.vertices().size() + topology.lookups().size());
            }
        }
        return Map.copyOf(byStep);
    }

    /** Each nest step's resolved state database, used by the shape ledger beside that step's state. */
    public static Map<String, String> nestStateDatabasesByStep(
            PipelineResource pipeline, String defaultDatabase) {
        if (pipeline.transforms() == null) {
            return Map.of();
        }
        Map<String, String> databases = new LinkedHashMap<>();
        for (Step step : pipeline.transforms()) {
            TransformBody.Nest nest = nestOf(step);
            if (nest != null) {
                databases.put(step.id(), stateDatabase(nest, defaultDatabase));
            }
        }
        return Map.copyOf(databases);
    }

    private static String stateDatabase(TransformBody.Nest nest, String defaultDatabase) {
        return nest.state() == null ? defaultDatabase : nest.state().database();
    }

    /**
     * Every namespace this pipeline's joins keep state in, empty for a pipeline that has none: the mirror of
     * the driving rows, the record of how far each run got, and a mirror and a reverse index for each
     * source the step is wired to.
     *
     * <p>Named here rather than left out because the state is not a cache. The mirrors hold each dimension
     * row as it last was, so a run inheriting them widens fresh driving rows with values the source no
     * longer holds - and nothing reports that. The job runs, the row count is right, every row is present,
     * and each column reads as plausible.
     *
     * <p><b>Every source the step declares, rather than only the ones a run writes to.</b> Which of them is
     * driven from is the query's answer, not the wiring's, so telling them apart would mean deriving the
     * plan - which needs each source's discovered model and refuses without it. A takedown must not depend
     * on the query still compiling or on a model still being there: what it cannot name it strands for
     * good, because the store has no way to list what it holds. Naming one that was never written costs a
     * drop that finds nothing, which is the direction this can afford to be wrong in.
     *
     * <p>Which steps are joins is decided by {@link #joinOf}, the same way the build decides it, for the
     * reason {@link #nestStateNamespaces} gives: two walks that judged it differently would drop the
     * namespaces of one set of steps while a run wrote to another's.
     */
    public static Set<String> joinStateNamespaces(PipelineResource pipeline) {
        if (pipeline.transforms() == null) {
            return Set.of();
        }
        Set<String> namespaces = new LinkedHashSet<>();
        for (Step step : pipeline.transforms()) {
            if (joinOf(step) == null) {
                continue;
            }
            namespaces.add(JoinMaps.factMirror(pipeline.id(), step.id()));
            namespaces.add(JoinMaps.writers(pipeline.id(), step.id()));
            // A join's from: is an alias map by construction - the step model refuses any other shape for
            // one - so this is an invariant rather than a case, and a violation crashes bare.
            for (String alias : ((FromClause.Aliases) step.from()).aliases().keySet()) {
                namespaces.add(JoinMaps.dimensionMirror(pipeline.id(), step.id(), alias));
                namespaces.add(JoinMaps.reverseIndex(pipeline.id(), step.id(), alias));
            }
        }
        return namespaces;
    }

    /**
     * What this pipeline's nests are held to: {@code base} - the numbers the deployment was started with -
     * with whatever its author wrote on the nest steps themselves laid over it.
     *
     * <p>The two knobs are laid on differently because they bound different things, and reading them the
     * same way is the mistake available here. A per-document limit is filed under the namespace of the
     * nest that wrote it, so two nests in one pipeline keep two limits; the memory budget is one number
     * for the pipeline, because what it bounds is memory all of its levels share. Two steps naming
     * different budgets is refused before this, where the author can be told which two numbers disagree.
     *
     * <p>A pipeline that wrote neither is answered with {@code base} itself. Rebuilding an identical copy
     * would be harmless and is avoided anyway: identity is the cheapest way for a caller to see that an
     * artifact authored before these fields existed changed nothing about how it runs.
     */
    public static NestSettings nestSettings(PipelineResource pipeline, Function<String, NestTable> tables,
            NestSettings base) {
        if (pipeline.transforms() == null) {
            return base;
        }
        NestSettings settings = base;
        for (Step step : pipeline.transforms()) {
            TransformBody.Nest nest = nestOf(step);
            if (nest == null) {
                continue;
            }
            if (nest.entriesInMemory() != null) {
                settings = settings.withEntriesHeldInMemory(nest.entriesInMemory());
            }
            if (nest.maxElementsPerDocument() != null) {
                // The document level of this nest and no other. The name comes from the compiler rather
                // than from anything spelled out here, for the same reason the namespaces do: two places
                // deriving it would eventually derive it differently, and the limit would then be filed
                // under a namespace no vertex ever asks about - unenforced, and reported as configured.
                String documents = NestTopology.compile(pipeline.id(), step.id(), nest, tables)
                        .assembler().mapName();
                settings = settings.withElementLimit(documents, nest.maxElementsPerDocument());
            }
        }
        return settings;
    }

    /**
     * Whether this pipeline nests at all. Distinct from having namespaces: a root declaring no embeds
     * compiles to none yet is still a nest, and still writes down the shape it compiled to - so a caller
     * clearing up after a pipeline has to know the difference between "kept no state" and "is not a nest".
     */
    public static boolean hasNest(PipelineResource pipeline) {
        if (pipeline.transforms() == null) {
            return false;
        }
        for (Step step : pipeline.transforms()) {
            if (nestOf(step) != null) {
                return true;
            }
        }
        return false;
    }

    /**
     * The nest this step declares, or {@code null} where the step is anything else. One place answers it
     * so that everything walking a pipeline's transforms agrees on what a nest is. A step it answers for
     * is necessarily a {@link Step.Inline}, which is what lets a caller narrow to one on a non-null answer.
     */
    private static TransformBody.Nest nestOf(Step step) {
        return step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest ? nest : null;
    }

    /** The aggregate this step declares, or {@code null} where the step is anything else. */
    private static TransformBody.Aggregate aggregateOf(Step step) {
        return step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Aggregate aggregate
                ? aggregate : null;
    }

    /**
     * The join this step declares, or {@code null} where the step is anything else. One place answers
     * it so that everything walking a pipeline's transforms agrees on what a join is.
     */
    private static TransformBody.Join joinOf(Step step) {
        return step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Join join
                ? join : null;
    }

    /** Builds the Jet DAG for a validated pipeline against the given leaf and reference bindings. */
    public static DAG build(PipelineResource pipeline, DagBindings bindings) {
        return build(pipeline, bindings, null);
    }

    /**
     * Builds the Jet DAG for a validated pipeline. When {@code sinkAck} is present each serve sink
     * advances a durable sink-acked watermark through it; when it is null the sinks are the no-ack
     * variant, so an ack-less run still builds. The topology is identical either way — the ack only
     * changes which sink vertex the serve block wires.
     */
    public static DAG build(PipelineResource pipeline, DagBindings bindings, SinkAckFactory sinkAck) {
        return build(pipeline, bindings, sinkAck, null);
    }

    /**
     * Builds the Jet DAG for a validated pipeline. When {@code frontier} is present each level is told
     * which chains reach it over which of its edges, and so can work out how far it may let the frontier
     * go; when it is null no level propagates a bound at all, which is a frontier that does not advance
     * rather than one that advances too far. The topology is identical either way.
     */
    public static DAG build(PipelineResource pipeline, DagBindings bindings, SinkAckFactory sinkAck,
            FrontierBinding frontier) {
        return build(pipeline, bindings, sinkAck, frontier, ExecutionShape.totalOne(), new NodeVertices(), null);
    }

    /**
     * Builds the Jet DAG for a validated pipeline with each node as wide as {@code shape} says. A node the
     * shape runs natively runs its per-member count on every member, and every edge into it routes by the key
     * of the rows it carries; every other node is one processor for the whole cluster, reached over edges
     * that deliver everything to it. The shape travels into each native node, which refuses an execution
     * that starts on a member count other than the one its width was worked out for.
     */
    public static DAG build(PipelineResource pipeline, DagBindings bindings, SinkAckFactory sinkAck,
            FrontierBinding frontier, ExecutionShape shape) {
        return build(pipeline, bindings, sinkAck, frontier, shape, new NodeVertices(), null);
    }

    /**
     * As above, telling {@code drawn} which vertices run at each node's width: a source's, a step's and a sink's
     * own, a wide sink's router, and every vertex a nest or a join draws at its width - never one drawn to gather
     * several producers into one, which runs as one processor whatever the node's width.
     */
    public static DAG build(PipelineResource pipeline, DagBindings bindings, SinkAckFactory sinkAck,
            FrontierBinding frontier, ExecutionShape shape, NodeVertices drawn) {
        return build(pipeline, bindings, sinkAck, frontier, shape, drawn, null);
    }

    /** Builds a total-one topology with optional side taps for bounded pipeline preview. */
    public static DAG build(PipelineResource pipeline, DagBindings bindings, SinkAckFactory sinkAck,
            FrontierBinding frontier, DagTraceBinding trace) {
        return build(pipeline, bindings, sinkAck, frontier, ExecutionShape.totalOne(), new NodeVertices(), trace);
    }

    private static DAG build(PipelineResource pipeline, DagBindings bindings, SinkAckFactory sinkAck,
            FrontierBinding frontier, ExecutionShape shape, NodeVertices drawn, DagTraceBinding trace) {
        Objects.requireNonNull(shape, "shape");
        DAG dag = new DAG();
        Map<String, Vertex> byKey = new HashMap<>();
        // Whether anything in this graph gathers several chains into one stream, or splits one chain over
        // several processors. It settles which shape of frontier the sinks are given, and it is a property of
        // the graph rather than of what flows through it, so it is answered here and never re-judged while
        // running. A chain split over several processors reaches whatever reads it over several queues that
        // drain independently, so a later position can land before an earlier one - the same reading an
        // assembly needs, and for the same reason.
        boolean assembled = shape.anyNative();
        Set<String> assembledStreams = new LinkedHashSet<>();
        // Jet rejects two edges that share a source or destination ordinal, so every edge takes the
        // next free ordinal on each of its endpoints; a fan-in (union) and a fan-out (multi-sink)
        // then wire without collision.
        Map<Vertex, Integer> outboundOrdinal = new HashMap<>();
        Map<Vertex, Integer> inboundOrdinal = new HashMap<>();
        PipelineChains chains = frontier == null ? null : new PipelineChains();

        Map<String, String> metricsSourceNodes = new LinkedHashMap<>();
        Map<String, String> sourceBindingByChain = new LinkedHashMap<>();
        for (String sourceId : pipeline.sourceBindings()) {
            List<String> sourceKeys = bindings.sourceKeys().apply(sourceId);
            if (sourceKeys == null || sourceKeys.isEmpty()) {
                throw new IllegalStateException("source '" + sourceId + "' has no source vertex keys");
            }
            for (String sourceKey : sourceKeys) {
                Vertex source = dag.newVertex(sourceKey, bindings.sourceVertices().apply(sourceKey));
                byKey.put(sourceKey, source);
                drawn.add(sourceKey, sourceKey);
                metricsSourceNodes.put(sourceKey, "source:" + sourceId);
                sourceBindingByChain.put(sourceKey, sourceId);
                attachTrace(dag, sourceKey, source, trace, outboundOrdinal, inboundOrdinal, shape);
                // Per vertex rather than per source: a source reading several tables reads several chains,
                // and a bound carrying one of their names for all of them would say how far one table had
                // travelled about changes of a table nobody had read.
                if (chains != null) {
                    String chain = frontier.chainOf(sourceKey);
                    chains.source(sourceKey, chain);
                    sourceBindingByChain.put(chain, sourceId);
                }
            }
        }
        Map<String, String> sinkSourceByChain = Map.copyOf(sourceBindingByChain);
        Set<String> rawSources = Set.copyOf(byKey.keySet());
        Map<String, SourcePreflightStart.SerialPort> serialPorts = new HashMap<>();
        // The numbering comes from the binding rather than from what was accumulated here, because the
        // assembler stamping at its sources needs the same answer: an axis meaning one chain in the graph
        // and another at a source would have unrelated promises combined as though they were one.
        ChainAxes axes = frontier == null ? null : frontier.axes();
        List<SinkNode> logicalSinks = guardPeerClears(sinkNodes(pipeline, bindings), shape);
        rememberMetricsGraph(pipeline, bindings, logicalSinks, metricsSourceNodes, drawn);
        var selected = selectedPaths(pipeline, bindings, logicalSinks, rawSources, shape, trace);
        var assembledStages = new HashMap<String, String>();
        if (trace == null && bindings.nest() != null) {
            bindings.nest().compiledPlan().ifPresent(plan -> plan.steps().forEach((id, nest) ->
                    nest.stages().forEach(stage -> assembledStages.put(stage.node(), id))));
        }


        if (pipeline.transforms() != null) {
            for (Step step : pipeline.transforms()) {
                if (selected.replaced().contains(step.id())) continue;
                String assembly = assembledStages.get(step.id());
                if (assembly != null) {
                    var producer = byKey.get(assembly);
                    byKey.put(step.id(), producer);
                    drawn.add(step.id(), producer.getName());
                    if (chains != null) chains.derived(step.id(), List.of(assembly));
                    continue;
                }
                TransformBody.Nest nest = nestOf(step);
                if (nest != null) {
                    Step.Inline inline = (Step.Inline) step;
                    // A nest draws its own vertices and edges: their count, their keys and the ordinal
                    // each stream arrives on were all settled while compiling the tree.
                    if (bindings.nest() == null) {
                        throw new IllegalStateException("transform step '" + step.id()
                                + "' is a nest, but no nest binding was supplied to the builder");
                    }
                    var nestBinding = bindings.nest().forStep(pipeline.id(),step.id());
                    NestTopology topology = nestBinding.topology(pipeline.id(),step.id(),nest);
                    // Before a vertex is drawn, not after: the paths a tree keeps its state under are
                    // named by the tree, so a job built first and refused afterwards would already have
                    // decided which entries it was about to read - and every one of them would be the
                    // wrong entry, silently, with nothing downstream able to tell.
                    NestStateLedger.reconcile(nestBinding.ledger(), pipeline.id(), step.id(),
                            nestBinding.stores().hasTypedPlacements() ? topology.stateIdentityPaths() : topology.statePaths());
                    byKey.put(step.id(), NestDag.attach(dag, topology,
                            step.id(), nest.root().from(), step.id(),
                            alias -> verticesOf(aliasUpstream(inline.from(), alias, bindings), byKey),
                            nestBinding,
                            vertex -> outboundOrdinal.merge(vertex, 1, Integer::sum) - 1,
                            chains == null ? null : new NestFrontier(axes,
                                    alias -> chains.perProducer(
                                            aliasUpstream(inline.from(), alias, bindings))),
                            new NodeWidth(step.id(), shape.isNative(step.id()) ? shape.localOf(step.id()) : 0,
                                    shape.plannedMembers(), writtenBatch(step), drawn),
                            // A nest that assembles nothing keeps no state to route by, so where it runs on
                            // every member its rows go by their own key, as they would into any step.
                            topology.isPassthrough() && shape.isNative(step.id())
                                    ? RoutingKeys.forNode(step.id(), shape.inputKeysOf(step.id()))
                                    : null));
                    attachTraceInputs(dag, step.id(), inline.from(), bindings, byKey, trace,
                            outboundOrdinal, inboundOrdinal, shape);
                    attachTrace(dag, step.id(), byKey.get(step.id()), trace, outboundOrdinal, inboundOrdinal, shape);
                    if (chains != null) {
                        chains.assembled(step.id(), nestUpstream(inline.from(), bindings));
                    }
                    assembledStreams.add(step.id());
                    assembled = true;
                    continue;
                }
                if (joinOf(step) != null) {
                    Step.Inline inline = (Step.Inline) step;
                    // A join draws its own vertex and its own edges: one edge per source it reads, each
                    // partitioned by the key of the state that edge is about to change.
                    if (bindings.join() == null) {
                        throw new IllegalStateException("transform step '" + step.id()
                                + "' is a join, but no join binding was supplied to the builder");
                    }
                    JoinPlan plan = bindings.join().plans().apply(step);
                    byKey.put(step.id(), JoinDag.attach(dag, plan, pipeline.id(), step.id(),
                            bindings.join().factKeyColumns().apply(step),
                            bindings.join().dimensionRowKeyColumns().apply(step),
                            alias -> verticesOf(aliasUpstream(inline.from(), alias, bindings), byKey),
                            vertex -> outboundOrdinal.merge(vertex, 1, Integer::sum) - 1,
                            bindings.join().stores(), bindings.join().displaced(),
                            shape.widthOf(step.id(), writtenBatch(step)).drawingInto(drawn), axes,
                            chains == null ? null : alias -> chains.union(aliasUpstream(inline.from(), alias, bindings))));
                    attachTraceInputs(dag, step.id(), inline.from(), bindings, byKey, trace,
                            outboundOrdinal, inboundOrdinal, shape);
                    attachTrace(dag, step.id(), byKey.get(step.id()), trace, outboundOrdinal, inboundOrdinal, shape);
                    if (chains != null) {
                        chains.assembled(step.id(), nestUpstream(inline.from(), bindings));
                    }
                    assembledStreams.add(step.id());
                    assembled = true;
                    continue;
                }
                if (aggregateOf(step) != null) {
                    // An aggregate step is one processor for the whole cluster, whatever the width of the
                    // nodes around it: both of its sides commit under the pipeline's one claim, and a row
                    // leaving a group has to be applied before the same row arriving in another.
                    if (bindings.aggregate() == null) {
                        throw new IllegalStateException("transform step '" + step.id()
                                + "' is an aggregate, but no aggregate binding was supplied to the builder");
                    }
                    if (shape.isNative(step.id())) {
                        throw new IllegalStateException("aggregate step '" + step.id()
                                + "' was given a width; it runs as one processor");
                    }
                    List<String> upstream = selected.inputs().isEmpty()
                            ? resolveClause(step.from(), bindings) : selected.inputs().get(step.id());
                    Map<Integer, List<String>> carried = chains == null ? null : chains.perOrdinal(upstream);
                    AggregateStepSpec spec = bindings.aggregate().specs().apply(step);
                    AggregateStores stores = bindings.aggregate().stores();
                    AggregateDefinition definition = AggregateDefinition.of(upstream, spec);
                    ReplayFloorFactory aggregateFloor = bindings.aggregate().replayFloor();
                    AggregateProcessor.Sweep sweep = bindings.aggregate().sweep();
                    String pipelineId = pipeline.id();
                    String name = step.id();
                    SupplierEx<Processor> processors = axes == null
                            ? () -> new AggregateProcessor(pipelineId, name, spec, definition, stores, null, aggregateFloor, sweep)
                            : () -> new AggregateProcessor(pipelineId, name, spec, definition, stores,
                                    new LevelBounds(carried, axes, LevelBounds.HOLDS_NOTHING), aggregateFloor, sweep);
                    Vertex vertex = dag.newVertex(name,
                            TotalOne.passingBounds(ProcessorSupplier.of(processors), name, axes, carried));
                    byKey.put(name, vertex);
                    drawn.add(name, name);
                    drawn.buffer(name, AggregateProcessor.bufferBound());
                    if (chains != null) {
                        // The rows it sends are rows of its own, never rows a source read.
                        chains.assembled(name, upstream);
                    }
                    assembledStreams.add(name);
                    connect(dag, verticesOf(upstream, byKey), vertex, outboundOrdinal, inboundOrdinal, shape);
                    attachTraceInputs(dag, name, step.from(), bindings, byKey, trace,
                            outboundOrdinal, inboundOrdinal, shape);
                    attachTrace(dag, name, vertex, trace, outboundOrdinal, inboundOrdinal, shape);
                    assembled = true;
                    continue;
                }
                List<String> upstream = selected.inputs().isEmpty()
                            ? resolveClause(step.from(), bindings) : selected.inputs().get(step.id());
                Vertex vertex = transformVertex(dag, step, bindings, serialPorts, axes,
                        chains == null ? null : chains.perOrdinal(upstream), shape);
                byKey.put(step.id(), vertex);
                drawn.add(step.id(), vertex.getName());
                drawn.measured(step.id(), collectorCount(shape, step.id()));
                if (chains != null) {
                    chains.derived(step.id(), upstream);
                }
                connect(dag, verticesOf(upstream, byKey), vertex, outboundOrdinal, inboundOrdinal, shape);
                attachTraceInputs(dag, step.id(), step.from(), bindings, byKey, trace,
                        outboundOrdinal, inboundOrdinal, shape);
                attachTrace(dag, step.id(), vertex, trace, outboundOrdinal, inboundOrdinal, shape);
            }
        }

        var sourceBranches = new LinkedHashMap<String, List<SelectedFilterBranches.SourceTarget>>();
        List<SinkNode> sinks = wireTargetInputs(dag, selected, drawn, bindings, logicalSinks, rawSources, shape,
                chains, axes, byKey, outboundOrdinal, inboundOrdinal, serialPorts, sourceBranches);
        Map<String, List<String>> writersByChain = chains == null ? null : writersByChain(sinks, chains, shape);
        var roster = writersByChain == null ? null : new SinkAckFactory.RunWriters(writersByChain, writersByOutput(sinks, chains, shape));
        boolean startsTheRun = sinkAck != null && writersByChain != null;
        for (SinkNode sink : sinks) {
            verticesOf(sink.upstream(), byKey).forEach(upstream -> drawn.feeds(sink.name(), upstream.getName()));
            if (sinkAck != null) {
                drawn.measured(sink.name(), collectorCount(shape, sink.name()));
            }
            if (shape.isNative(sink.name())) {
                drawNativeSink(dag, sink, sinkAck, axes, chains, assembledStreams, shape, byKey, outboundOrdinal, inboundOrdinal,
                        startsTheRun ? roster : null, sinkSourceByChain);
                drawn.add(sink.name(), ROUTE_VERTEX_PREFIX + sink.name());
                drawn.add(sink.name(), sink.name());
                startsTheRun = false;
                continue;
            }
            // A chain reaching the sink over several paths arrives in whatever order they drain in, which is
            // the reading an assembly needs, for the same reason.
            boolean severalPaths = chains != null && chains.anyOverSeveralPaths(sink.upstream());
            var targets = shape.sinkTargets().getOrDefault(sink.name(), Map.of());
            ProcessorMetaSupplier supplier = preparingTargets(sinkVertex(sink.name(), sink.opened(), sinkAck, axes,
                    assembled || severalPaths, chains == null ? null : chains.perOrdinal(sink.upstream()),
                    chains == null ? Map.of() : chains.assembledOutputs(sink.upstream()), sink.batch(), targets,
                    sinkSourceByChain),
                    sink, targets);
            if (startsTheRun) {
                supplier = WriterRunStart.of(supplier, sinkAck, roster);
                startsTheRun = false;
            }
            Vertex vertex = dag.newVertex(sink.name(), supplier);
            drawn.add(sink.name(), sink.name());
            connect(dag, verticesOf(sink.upstream(), byKey), vertex, outboundOrdinal, inboundOrdinal, shape);
        }

        bindSourcePreflights(dag, pipeline, rawSources, sinks, logicalSinks, shape, serialPorts, sourceBranches, selected.inputs(), drawn);
        // Only once every sink is known: what a source's changes wait for depends on every sink its rows reach.
        // Held against the durable record the acks write, so a graph whose sinks record nothing holds nothing.
        boolean readsSnapshot = pipeline.settings() == null || pipeline.settings().readMode() != ReadMode.CDC_ONLY;
        if (sinkAck != null && chains != null && readsSnapshot) {
            boolean settlingJoin = bindings.join() != null
                    && bindings.join().stores() instanceof io.tapstate.runtime.engine.join.ReplicaSnapshotInputs;
            var covered = bindings.nest() == null ? Set.<String>of()
                    : bindings.nest().replicaLookups().coveredSnapshotStreams();
            Map<String, List<AwaitedLoad>> gates = loadGates(sinks, chains, shape, settlingJoin, covered);
            for (String sourceId : pipeline.sourceBindings()) {
                for (String sourceKey : bindings.sourceKeys().apply(sourceId)) {
                    List<AwaitedLoad> awaited = gates.get(frontier.chainOf(sourceKey));
                    if (awaited != null) {
                        LoadGate gate = new LoadGate(sinkAck, awaited);
                        byKey.get(sourceKey).updateMetaSupplier(gate::appliedTo);
                    }
                }
            }
        }

        return dag;
    }

    private record SelectedPaths(Map<String, List<String>> inputs,
            Map<String, List<SelectedFilterBranches.Path>> bySink, Set<String> replaced) {}

    /** A projected branch evaluates its filters itself. Draw the ordinary path only for consumers
     * that still read it. Even a disconnected terminal processor receives and evaluates deletes. */
    private static SelectedPaths selectedPaths(PipelineResource pipeline, DagBindings bindings,
            List<SinkNode> sinks, Set<String> sources, ExecutionShape shape, DagTraceBinding trace) {
        if (pipeline.transforms() == null || pipeline.transforms().isEmpty()
                || shape.sinkTargets().values().stream().flatMap(map -> map.values().stream())
                        .noneMatch(SinkTarget::explicitMatchFields)) {
            return new SelectedPaths(Map.of(), Map.of(), Set.of());
        }
        var steps = new LinkedHashMap<String, Step.Inline>();
        var inputs = new LinkedHashMap<String, List<String>>();
        for (var step : pipeline.transforms()) {
            if (step instanceof Step.Inline inline) steps.put(step.id(), inline);
            inputs.put(step.id(), step.from() instanceof FromClause.Aliases
                    ? nestUpstream(step.from(), bindings) : resolveClause(step.from(), bindings));
        }
        var bySink = new LinkedHashMap<String, List<SelectedFilterBranches.Path>>();
        var replaced = new LinkedHashSet<String>();
        var required = new LinkedHashSet<String>();
        for (var sink : sinks) {
            var targets = shape.sinkTargets().getOrDefault(sink.name(), Map.of());
            var paths = targets.values().stream().anyMatch(SinkTarget::explicitMatchFields)
                    ? SelectedFilterBranches.plan(inputs, sink.upstream(), sources, steps, shape)
                    : List.<SelectedFilterBranches.Path>of();
            bySink.put(sink.name(), paths);
            if (trace == null && paths.stream().anyMatch(SelectedFilterBranches.Path::filtersRows)) {
                paths.forEach(path -> replaced.addAll(path.nodes()));
            } else {
                required.addAll(sink.upstream());
            }
        }
        for (var step : pipeline.transforms().reversed()) {
            if (required.contains(step.id())) replaced.remove(step.id());
            if (!replaced.contains(step.id())) required.addAll(inputs.get(step.id()));
        }
        return new SelectedPaths(inputs, bySink, replaced);
    }

    private static PipelineNodeMetrics.NodeKind nodeKind(TransformBody body) {
        if (body instanceof TransformBody.Nest) return PipelineNodeMetrics.NodeKind.NEST;
        if (body instanceof TransformBody.Join) return PipelineNodeMetrics.NodeKind.JOIN;
        if (body instanceof TransformBody.Union) return PipelineNodeMetrics.NodeKind.MERGE;
        return PipelineNodeMetrics.NodeKind.TRANSFORM;
    }

    private static void rememberMetricsGraph(PipelineResource pipeline, DagBindings bindings, List<SinkNode> sinks,
            Map<String, String> sourceNodes, NodeVertices drawn) {
        Map<String, PipelineNodeMetrics.NodeKind> nodes = new LinkedHashMap<>();
        Map<String, List<String>> upstream = new LinkedHashMap<>();
        sourceNodes.values().forEach(id -> nodes.put(id, PipelineNodeMetrics.NodeKind.SOURCE));
        if (pipeline.transforms() != null) for (Step step : pipeline.transforms()) {
            if (!(step instanceof Step.Inline inline)) return;
            var kind = nodeKind(inline.body());
            if (nodes.put(step.id(), kind) != null) return;
            upstream.put(step.id(), step.from() instanceof FromClause.Aliases
                    ? nestUpstream(step.from(), bindings) : resolveClause(step.from(), bindings));
        }
        for (var sink : sinks) {
            if (nodes.put(sink.name(), PipelineNodeMetrics.NodeKind.SINK) != null) return;
            upstream.put(sink.name(), sink.upstream());
        }
        var edges = new LinkedHashSet<PipelineNodeMetrics.Edge>();
        for (var entry : upstream.entrySet()) {
            for (String physical : entry.getValue()) {
                var logical = sourceNodes.getOrDefault(physical, physical);
                if (!nodes.containsKey(logical) || logical.equals(entry.getKey())) return;
                edges.add(new PipelineNodeMetrics.Edge(logical, entry.getKey()));
            }
        }
        drawn.rememberLogicalGraph(nodes.entrySet().stream()
                .map(entry -> new PipelineNodeMetrics.Node(entry.getKey(), entry.getValue())).toList(), List.copyOf(edges),
                sourceNodes);
    }

    private static List<SinkNode> wireTargetInputs(DAG dag, SelectedPaths selected, NodeVertices drawn, DagBindings bindings,
            List<SinkNode> sinks, Set<String> rawSources, ExecutionShape shape, PipelineChains chains, ChainAxes axes,
            Map<String, Vertex> byKey, Map<Vertex, Integer> outboundOrdinal, Map<Vertex, Integer> inboundOrdinal,
            Map<String, SourcePreflightStart.SerialPort> serialPorts,
            Map<String, List<SelectedFilterBranches.SourceTarget>> sourceBranches) {
        if (shape.sinkTargets().isEmpty()) return sinks;
        var wired = new ArrayList<SinkNode>();
        var mapPaths = new LinkedHashMap<String, List<SelectedFilterBranches.Path>>();
        // A shared source path may be replayed for several selected sinks. One branch owns its node facts.
        var measuredBranches = new HashSet<Map.Entry<String, String>>();
        for (var sink : sinks) {
            var targets = shape.sinkTargets().getOrDefault(sink.name(), Map.of());
            var paths = selected.bySink().getOrDefault(sink.name(), List.of());
            if (paths.isEmpty()) {
                var coordination = directMoveTarget(sink, rawSources, chains, shape, targets);
                wired.add(coordination == null ? sink
                        : new SinkNode(sink.name(), sink.upstream(), sink.writers(), sink.batch(), coordination, sink.group(), sink.stripsInternalFields()));
                continue;
            }
            var coordination = orderedMoveTarget(sink, paths.stream().map(SelectedFilterBranches.Path::source).toList(),
                    chains, shape, targets);
            if (paths.stream().noneMatch(SelectedFilterBranches.Path::filtersRows)) {
                mapPaths.put(sink.name(), paths);
                wired.add(new SinkNode(sink.name(), sink.upstream(), sink.writers(), sink.batch(), coordination, sink.group(), sink.stripsInternalFields()));
                continue;
            }
            var projected = new ArrayList<String>();
            for (var path : paths) {
                String branch = "selected-filter." + sink.name() + "." + projected.size();
                var input = List.of(path.source());
                var measuredNodes = new LinkedHashSet<String>();
                for (String node : path.nodes()) {
                    if (selected.replaced().contains(node) && measuredBranches.add(Map.entry(path.source(), node))) {
                        measuredNodes.add(node);
                        drawn.measured(node, 1);
                    }
                }
                var port = path.measuredFactory(sink.name(), bindings.transformPorts(), targets, Set.copyOf(measuredNodes));
                var vertex = dag.newVertex(branch, TransformProcessor.metaSupplier(branch, port, axes,
                        chains == null ? null : chains.perOrdinal(input), null));
                byKey.put(branch, vertex);
                for (String node : path.nodes()) {
                    if (selected.replaced().contains(node)) drawn.add(node, branch);
                }
                if (chains != null) chains.derived(branch, input);
                connect(dag, verticesOf(input, byKey), vertex, outboundOrdinal, inboundOrdinal, shape);
                projected.add(branch);
                sourceBranches.computeIfAbsent(path.source(), ignored -> new ArrayList<>())
                        .add(path.preflight(sink.name(), targets, path.admissionFactory(sink.name(), bindings.transformPorts(), targets, port),
                                shape.isNative(sink.name()), coordination));
            }
            wired.add(new SinkNode(sink.name(), List.copyOf(projected), sink.writers(), sink.batch(), coordination, sink.group(), sink.stripsInternalFields()));
        }
        bindForkedMapPreflights(dag, bindings, wired, mapPaths, shape, serialPorts, sourceBranches);
        return List.copyOf(wired);
    }

    private static void bindForkedMapPreflights(DAG dag, DagBindings bindings, List<SinkNode> sinks,
            Map<String, List<SelectedFilterBranches.Path>> mapPaths, ExecutionShape shape,
            Map<String, SourcePreflightStart.SerialPort> serialPorts,
            Map<String, List<SelectedFilterBranches.SourceTarget>> sourceBranches) {
        if (mapPaths.isEmpty()) return;
        var sinkInputs = new LinkedHashSet<String>();
        sinks.forEach(sink -> sinkInputs.addAll(sink.upstream()));
        var terminals = new HashMap<String, String>();
        for (var sink : sinks) {
            for (var path : mapPaths.getOrDefault(sink.name(), List.of())) {
                String terminal = terminals.computeIfAbsent(path.source(), source ->
                        serialPrefix(dag, source, serialPorts, sinkInputs).terminal());
                var targets = shape.sinkTargetsOf(sink.name());
                // A covered path only needs the raw-image check; the regular prefix reuses its evaluated result.
                boolean covered = sink.upstream().contains(terminal);
                var port = covered ? null : path.factory(sink.name(), bindings.transformPorts(), targets);
                sourceBranches.computeIfAbsent(path.source(), ignored -> new ArrayList<>()).add(
                        path.preflight(sink.name(), targets, port, shape.isNative(sink.name()) && !covered,
                                sink.coordination()));
            }
        }
    }

    private static SourcePreflightStart.Target directMoveTarget(SinkNode sink, Set<String> rawSources,
            PipelineChains chains, ExecutionShape shape, Map<String, SinkTarget> targets) {
        if (!shape.isNative(sink.name()) || !(sink.writers() instanceof PreparesTargets preparation)
                || !preparation.supportsParallelKeyMoves()
                || targets.values().stream().noneMatch(PipelineDagBuilder::coordinatesUniqueKey)) return null;
        if (!allCoordinatedUpstreamsAreRaw(sink.upstream(), rawSources, chains, targets)) {
            // An assembled document carries its own old image. Coordinate it at the physical
            // table dispatcher after assembly, never by applying the sink key to a child row.
            if (chains == null || sink.upstream().size() != 1 || targets.size() != 1
                    || !targets.values().iterator().next().explicitMatchFields()
                    || !chains.assembledOutputs(sink.upstream()).keySet().equals(targets.keySet())) return null;
        }
        if (targets.values().stream().map(SinkTarget::table).distinct().count() == targets.size()) {
            return new SourcePreflightStart.Target(sink.name(), targets, preparation, sink.group());
        }
        return orderedMoveTarget(sink, sink.upstream(), chains, shape, targets);
    }

    private static boolean allCoordinatedUpstreamsAreRaw(List<String> upstreams, Set<String> rawSources,
            PipelineChains chains, Map<String, SinkTarget> targets) {
        if (rawSources.containsAll(upstreams)) return true;
        if (chains == null) return false;
        for (String upstream : upstreams) {
            if (rawSources.contains(upstream)) continue;
            for (String stream : chains.of(upstream)) {
                var target = targets.get(stream);
                if (target != null && coordinatesUniqueKey(target)) return false;
            }
        }
        return true;
    }

    private static SourcePreflightStart.Target orderedMoveTarget(SinkNode sink,
            List<String> sources, PipelineChains chains, ExecutionShape shape,
            Map<String, SinkTarget> targets) {
        if (chains == null || !shape.isNative(sink.name()) || sources.size() != targets.size()
                || !(sink.writers() instanceof PreparesTargets preparation) || !preparation.supportsParallelKeyMoves()
                || targets.values().stream().noneMatch(PipelineDagBuilder::coordinatesUniqueKey)) return null;
        // Each serial path preserves one raw source's order. Shared tables need the same ordered match key.
        var streams = new LinkedHashSet<String>();
        sources.forEach(source -> streams.addAll(chains.of(source)));
        if (!streams.equals(targets.keySet())) return null;
        var uncoordinatedTables = new LinkedHashSet<String>();
        for (var target : targets.values()) {
            if (target.nonUniqueMatchFields() || target.uncoordinatedUniqueMatchFields()) {
                uncoordinatedTables.add(target.table());
            }
        }
        var byTable = new HashMap<String, SinkTarget>();
        for (var target : targets.values()) {
            if (!coordinatesUniqueKey(target)) continue;
            if (uncoordinatedTables.contains(target.table())) return null;
            var previous = byTable.putIfAbsent(target.table(), target);
            if (previous != null && !SinkLaneClaims.sharesSelectedKey(previous, target)) return null;
        }
        return new SourcePreflightStart.Target(sink.name(), targets, preparation, sink.group());
    }

    private static boolean coordinatesUniqueKey(SinkTarget target) {
        return target.keyed() && !target.nonUniqueMatchFields() && !target.uncoordinatedUniqueMatchFields();
    }

    private static void bindSourcePreflights(DAG dag, PipelineResource pipeline, Set<String> rawSources, List<SinkNode> sinks,
            List<SinkNode> logicalSinks, ExecutionShape shape, Map<String, SourcePreflightStart.SerialPort> serialPorts,
            Map<String, List<SelectedFilterBranches.SourceTarget>> sourceBranches,
            Map<String, List<String>> upstreams, NodeVertices drawn) {
        var sinkInputs = new LinkedHashMap<String, List<String>>();
        logicalSinks.forEach(sink -> sinkInputs.put(sink.name(), sink.upstream()));
        var coveredSinks = new LinkedHashSet<String>();
        sourceBranches.values().forEach(branches -> branches.forEach(branch -> coveredSinks.add(branch.sink())));
        var sourceImages = SelectedFilterSourceImages.plan(upstreams, pipeline, rawSources, sinkInputs, coveredSinks, shape);
        for (String source : rawSources) {
            var routes = new ArrayList<com.hazelcast.function.FunctionEx<Object, Object>>();
            var targets = new ArrayList<SourcePreflightStart.Target>();
            var selected = new ArrayList<SourcePreflightStart.Selected>();
            var prefix = serialPrefix(dag, source, serialPorts, Set.of());
            for (var edge : dag.getOutboundEdges(prefix.terminal())) {
                String destination = edge.getDestName();
                if (shape.isNative(destination) && shape.inputKeys().containsKey(destination)) {
                    routes.add(RoutingKeys.forNode(destination, shape.inputKeysOf(destination)));
                }
                for (var sink : sinks) {
                    if (destination.equals(sink.name()) && shape.sinkTargets().containsKey(destination)) {
                        selected.add(new SourcePreflightStart.Selected(destination, shape.sinkTargetsOf(destination)));
                    }
                    if (!destination.equals(ROUTE_VERTEX_PREFIX + sink.name())) continue;
                    var tables = shape.sinkTargetsOf(sink.name());
                    selected.add(new SourcePreflightStart.Selected(sink.name(), tables));
                    if (sink.coordination() != null) {
                        targets.add(sink.coordination());
                    } else {
                        routes.add(RoutingKeys.forSink(sink.name(), tables, false));
                    }
                }
            }
            var projections = sourceBranches.getOrDefault(source, List.of());
            boolean preparesTargets = !targets.isEmpty()
                    || projections.stream().anyMatch(branch -> branch.coordination() != null);
            boolean hasPrefix = !prefix.ports().isEmpty()
                    && (!routes.isEmpty() || !targets.isEmpty() || !selected.isEmpty());
            // A connector may attach this prefix to every source processor. Its supplier owns that width.
            if (hasPrefix) prefix.ports().forEach(port -> drawn.unknownCollectors(port.node()));
            dag.getVertex(source).updateMetaSupplier(delegate -> {
                var checked = SourcePreflightStart.of(delegate, routes, targets, selected,
                        hasPrefix ? prefix : null,
                        sourceImages.get(source), projections);
                return preparesTargets ? PlannedMembersGuard.of(checked, shape.plannedMembers()) : checked;
            });
        }
    }

    /** Preserve the original source guard before the first fork, fan-in or state mutation. */
    private static SourcePreflightStart.Prefix serialPrefix(DAG dag, String source,
            Map<String, SourcePreflightStart.SerialPort> serialPorts, Set<String> undrawnSinkInputs) {
        String current = source;
        var ports = new ArrayList<SourcePreflightStart.SerialPort>();
        var edges = dag.getOutboundEdges(current);
        while (edges.size() == 1 && !undrawnSinkInputs.contains(current)) {
            String next = edges.getFirst().getDestName();
            var port = serialPorts.get(next);
            if (port == null || dag.getInboundEdges(next).size() != 1) break;
            ports.add(port);
            current = next;
            edges = dag.getOutboundEdges(current);
        }
        return new SourcePreflightStart.Prefix(current, ports);
    }

    /**
     * For each chain whose changes have to wait before they leave its source, the loads they wait for.
     *
     * <p>A sink running several writers hands a keyed target table's load rows to whichever writer has room and
     * every change to the writer its key belongs to, so a change reaching its writer could overtake a load row
     * of the same key still being written by another, and the older value would land last. What a change of
     * one table could overtake there is a load row of any table written into the same target table, since a
     * row of either can carry the same key - so its changes wait for every one of those loads, landed at every
     * writer of that sink.
     *
     * <p>Only rows a table's source read are handed out that way. A nest's documents and a join's widened rows
     * are rows of their own, never load rows, and go to the writer their key belongs to like any change; a
     * table reaching a sink only through one of them waits for nothing there. Neither does a table with no key,
     * all of whose rows go to one writer in the order they were read, nor anything reaching a sink that runs
     * one processor for the cluster. A NEST snapshot assembled from replica-covered inputs uses
     * the same durable gate for all its input chains, independently of sink parallelism.
     */
    private static Map<String, List<AwaitedLoad>> loadGates(List<SinkNode> sinks, PipelineChains chains,
            ExecutionShape shape, boolean settlingJoin, Set<String> replicaCovered) {
        Map<String, Set<AwaitedLoad>> byChain = new LinkedHashMap<>();
        for (SinkNode sink : sinks) {
            if (settlingJoin) {
                // Both bounds must wait for missing-fact retractions and durable receipts.
                waitForLoads(byChain, sink.name(), writersOf(sink, shape), List.copyOf(chains.union(sink.upstream())));
                continue;
            }
            if (!replicaCovered.isEmpty()) {
                for (var inputs : chains.assembledOutputs(sink.upstream()).values()) {
                    if (inputs.stream().anyMatch(replicaCovered::contains)) {
                        waitForLoads(byChain, sink.name(), writersOf(sink, shape), inputs);
                    }
                }
            }
            if (!shape.isNative(sink.name())) {
                continue;
            }
            Map<String, SinkTarget> targets = shape.sinkTargetsOf(sink.name());
            List<String> writers = writersOf(sink, shape);
            // The tables whose own rows reach this sink, by the keyed target table each is written into.
            Map<String, List<String>> loadsByTarget = new LinkedHashMap<>();
            for (String chain : chains.unassembled(sink.upstream())) {
                SinkTarget target = targets.get(chain);
                if (target == null) {
                    throw new IllegalStateException("sink '" + sink.name() + "' receives rows of '" + chain
                            + "' but no target table was worked out for them");
                }
                if (target.keyed()) {
                    loadsByTarget.computeIfAbsent(target.table(), table -> new ArrayList<>()).add(chain);
                }
            }
            for (List<String> loads : loadsByTarget.values()) {
                waitForLoads(byChain, sink.name(), writers, loads);
            }
        }
        Map<String, List<AwaitedLoad>> gates = new LinkedHashMap<>();
        byChain.forEach((chain, awaited) -> gates.put(chain, List.copyOf(awaited)));
        return gates;
    }

    private static void waitForLoads(Map<String, Set<AwaitedLoad>> byChain,
            String sink, List<String> writers, List<String> loads) {
        for (String chain : loads) {
            Set<AwaitedLoad> awaited = byChain.computeIfAbsent(chain, ignored -> new LinkedHashSet<>());
            for (String load : loads) awaited.add(new AwaitedLoad(sink, load, writers));
        }
    }

    /** Jet initializes independent vertices concurrently. Verify every peer's selected key before a full-load clear. */
    private static List<SinkNode> guardPeerClears(List<SinkNode> sinks, ExecutionShape shape) {
        if (sinks.size() < 2 || shape.sinkTargets().isEmpty()) return sinks;
        var clearers = new LinkedHashSet<String>();
        for (var sink : sinks) {
            if (sink.writers() instanceof PreparesTargets factory && factory.mayClearTargets()) clearers.add(sink.name());
        }
        if (clearers.isEmpty()) return sinks;
        var selected = new ArrayList<TargetPreparationGroup.Selected>();
        for (var sink : sinks) {
            var streams = new LinkedHashMap<String,SinkTarget>();
            shape.sinkTargets().getOrDefault(sink.name(), Map.of()).forEach((stream, target) -> {
                if (target.uniqueMatchFields()) streams.put(stream, target);
            });
            if (!streams.isEmpty()) {
                var preparation = sink.writers() instanceof PreparesTargets factory ? factory : null;
                selected.add(new TargetPreparationGroup.Selected(sink.name(), Map.copyOf(streams), preparation));
            }
        }
        if (selected.isEmpty() || (selected.size() == 1 && clearers.size() == 1
                && clearers.contains(selected.getFirst().node()))) return sinks;
        var group = new TargetPreparationGroup(List.copyOf(selected));
        var participants = new LinkedHashSet<>(clearers);
        selected.forEach(sink -> participants.add(sink.node()));
        return sinks.stream().map(sink -> participants.contains(sink.name())
                ? new SinkNode(sink.name(), sink.upstream(), sink.writers(), sink.batch(), sink.coordination(), group, sink.stripsInternalFields())
                : sink).toList();
    }

    /** One sink a graph draws: its vertex, the producers it reads, the writers it opens and the batch it forms. */
    private record SinkNode(String name, List<String> upstream, SupplierEx<? extends SinkWriter> writers,
            BatchSpec batch, SourcePreflightStart.Target coordination, TargetPreparationGroup group,
            boolean stripsInternalFields) {
        SinkNode(String name, List<String> upstream, SupplierEx<? extends SinkWriter> writers, BatchSpec batch,
                boolean stripsInternalFields) {
            this(name, upstream, writers, batch, null, null, stripsInternalFields);
        }

        /**
         * The writers as the sink vertex opens them. {@link #writers} stays the factory the bindings gave,
         * because what else it can do, such as preparing its targets, is asked of that object itself.
         */
        SupplierEx<? extends SinkWriter> opened() {
            return StripsInternalFields.when(stripsInternalFields, writers);
        }
    }

    private static void attachTrace(DAG dag, String nodeId, Vertex source, DagTraceBinding trace,
            Map<Vertex, Integer> outboundOrdinal, Map<Vertex, Integer> inboundOrdinal, ExecutionShape shape) {
        if (trace == null) {
            return;
        }
        Vertex tap = dag.newVertex(trace.vertexName(nodeId), trace.vertices().apply(nodeId));
        connect(dag, List.of(source), tap, outboundOrdinal, inboundOrdinal, shape);
    }

    private static void attachTraceInputs(DAG dag, String nodeId, FromClause from, DagBindings bindings,
            Map<String, Vertex> byKey, DagTraceBinding trace,
            Map<Vertex, Integer> outboundOrdinal, Map<Vertex, Integer> inboundOrdinal, ExecutionShape shape) {
        if (trace == null) {
            return;
        }
        Map<String, List<Vertex>> inputs = new LinkedHashMap<>();
        if (from instanceof FromClause.Aliases aliases) {
            aliases.aliases().keySet().forEach(alias -> inputs.put(
                    alias, verticesOf(aliasUpstream(from, alias, bindings), byKey)));
        } else if (from instanceof FromClause.Flow flow) {
            for (int index = 0; index < flow.refs().size(); index++) {
                inputs.put("input-" + index, verticesOf(resolve(flow.refs().get(index), bindings), byKey));
            }
        }
        inputs.forEach((alias, producers) -> {
            if (producers.isEmpty()) {
                throw new IllegalStateException("trace input '" + alias + "' for step '" + nodeId
                        + "' has no producer");
            }
            Vertex tap = dag.newVertex(trace.inputVertexName(nodeId, alias), trace.inputs().apply(nodeId, alias));
            connect(dag, producers, tap, outboundOrdinal, inboundOrdinal, shape);
        });
    }

    /**
     * Draws a sink that runs the same number of writers on every member, and the router in front of it.
     *
     * <p>A copy that can coordinate moves gathers a physical table's changes at its dispatcher before
     * distributing them by row to the writers. Other inputs retain row partitioning on both edges.
     * Keyed snapshot rows spread across available writers for either path.
     *
     * <p>A writer takes rows from every router instance over both edges, so it goes by bounds, combined over
     * the two edges - each of which carries every chain the sink receives.
     */
    private static void drawNativeSink(DAG dag, SinkNode sink, SinkAckFactory sinkAck, ChainAxes axes,
            PipelineChains chains, Set<String> assembledStreams, ExecutionShape shape, Map<String, Vertex> byKey,
            Map<Vertex, Integer> outboundOrdinal, Map<Vertex, Integer> inboundOrdinal,
            SinkAckFactory.RunWriters startsTheRun, Map<String, String> sourceByChain) {
        String name = sink.name();
        Map<String, SinkTarget> targets = shape.sinkTargetsOf(name);
        int local = shape.localOf(name);
        boolean coordinated = sink.coordination() != null;
        var ingress = RoutingKeys.forSink(name, targets, coordinated);
        var writerLane = RoutingKeys.forSink(name, targets, false);
        var inputs = chains == null ? null : chains.perOrdinal(sink.upstream());
        var assembledOutputs = chains == null ? Map.<String, List<String>>of() : chains.assembledOutputs(sink.upstream());
        Set<String> sinkAssembled = chains != null ? assembledOutputs.keySet() : assembledStreams;
        ProcessorMetaSupplier routing = coordinated
                ? PreparedSinkLaneRouters.of(name, targets, sink.coordination().preparation(), sink.group(), axes, inputs,
                        shape.plannedMembers(), sinkAssembled)
                : SinkRouter.metaSupplier(targets, axes, inputs, shape.plannedMembers());
        Vertex router = dag.newVertex(ROUTE_VERTEX_PREFIX + name, routing).localParallelism(local);
        for (Vertex upstream : verticesOf(sink.upstream(), byKey)) {
            int from = outboundOrdinal.merge(upstream, 1, Integer::sum) - 1;
            int to = inboundOrdinal.merge(router, 1, Integer::sum) - 1;
            dag.edge(Edge.from(upstream, from).to(router, to).partitioned(ingress).distributed());
        }
        List<String> carried = chains == null ? null : chains.union(sink.upstream());
        SupplierEx<LevelBounds> edges = axes == null || carried == null
                ? null
                : () -> new LevelBounds(Map.of(SinkRouter.SPREAD, carried, SinkRouter.BY_KEY, carried), axes,
                        LevelBounds.HOLDS_NOTHING);
        ProcessorMetaSupplier writers = SinkProcessor.nativeMetaSupplier(name, sink.opened(),
                sinkAck, () -> SettledFloor.forRoutedWriter(axes, SettledFloor.DEFAULT_MAX_ENTRIES_PER_CHAIN), edges,
                shape.plannedMembers(), sink.batch().effectiveMaxRecords(), sink.batch().effectiveMaxWaitMillis(),
                assembledOutputs, targets, coordinated, sourceByChain);
        if (!coordinated) writers = preparingTargets(writers, sink, targets);
        if (startsTheRun != null) {
            writers = WriterRunStart.of(writers, sinkAck, startsTheRun);
        }
        Vertex vertex = dag.newVertex(name, writers).localParallelism(local);
        dag.edge(Edge.from(router, SinkRouter.SPREAD).to(vertex, SinkRouter.SPREAD).distributed());
        dag.edge(Edge.from(router, SinkRouter.BY_KEY).to(vertex, SinkRouter.BY_KEY)
                .partitioned(writerLane).distributed());
    }

    private static ProcessorMetaSupplier preparingTargets(ProcessorMetaSupplier supplier, SinkNode sink,
            Map<String, SinkTarget> targets) {
        var preparation = sink.writers() instanceof PreparesTargets factory ? factory : null;
        return TargetPreparationStart.of(supplier, sink.name(), preparation, targets, sink.group());
    }

    /**
     * The sinks a pipeline draws, in the order they are drawn: its view, then each {@code serve.sync} element.
     *
     * <p>A view id names data, not a vertex that can be read from: the view compiles to a terminal sink, so a
     * later reference to it resolves to whatever the view itself reads. Without this the parser's own default
     * - {@code serve.from} = the view's id - resolves to no vertex at all.
     */
    private static List<SinkNode> sinkNodes(PipelineResource pipeline, DagBindings bindings) {
        if (pipeline.view() instanceof ViewBlock.Use) {
            throw new IllegalArgumentException(
                    "view block is a use-reference; resolve it to an inline view first");
        }
        if (pipeline.serve() instanceof ServeBlock.Use) {
            throw new IllegalArgumentException(
                    "serve block is a use-reference; resolve it to an inline serve first");
        }
        List<SinkNode> sinks = new ArrayList<>();
        Map<String, List<String>> readsAs = new HashMap<>();
        if (pipeline.view() instanceof ViewBlock.Inline view) {
            // A declared view IS its own instruction to materialize: the pipeline needs no serve block to reach
            // the state store, and the vertex is a terminal sink like any other.
            List<String> upstream = resolve(view.from(), bindings);
            sinks.add(new SinkNode(viewVertex(view), upstream, bindings.viewSinks().apply(view),
                    batchOf(view.execution()), false));
            readsAs.put(view.id(), upstream);
        }
        if (pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync() != null) {
            List<String> upstream = upstreamOf(serve.from(), bindings, readsAs);
            List<SyncElement> sync = serve.sync();
            for (int i = 0; i < sync.size(); i++) {
                SyncElement element = sync.get(i);
                String name = serveVertex(element, i);
                sinks.add(new SinkNode(name, upstream, bindings.sinkWriters().apply(element),
                        batchOf(element.execution()), element.internalFields() == InternalFields.STRIP));
            }
        }
        return sinks;
    }

    /** The batch a node's execution block asks for, or the defaults where it asks for none. */
    private static BatchSpec batchOf(ExecutionSpec execution) {
        return execution == null ? BatchSpec.DEFAULTS : execution.batchOrDefaults();
    }

    /**
     * For each chain, every writer the graph routes that chain's changes to: {@linkplain #writersOf every writer}
     * of each sink the chain reaches.
     *
     * <p>Taken from the graph rather than from what a running writer has seen, for the reason the levels
     * above take their edges from it: at runtime a writer that has not reported yet and a writer that never
     * will look exactly alike, and leaving the first out lets a faster writer stand for it.
     */
    private static Map<String, List<String>> writersByChain(List<SinkNode> sinks, PipelineChains chains,
            ExecutionShape shape) {
        Map<String, List<String>> byChain = new LinkedHashMap<>();
        for (SinkNode sink : sinks) {
            List<String> writers = writersOf(sink, shape);
            for (String chain : chains.union(sink.upstream())) {
                byChain.computeIfAbsent(chain, ignored -> new ArrayList<>()).addAll(writers);
            }
        }
        return byChain;
    }

    private static Map<String, Map<String, List<String>>> writersByOutput(List<SinkNode> sinks, PipelineChains chains, ExecutionShape shape) {
        var outputs = new LinkedHashMap<String, Map<String, List<String>>>();
        for (var sink : sinks) {
            var streams = new LinkedHashMap<String, List<String>>(); var writers = writersOf(sink, shape);
            for (String stream : chains.union(sink.upstream())) streams.put(stream, writers);
            outputs.put(sink.name(), streams);
        }
        return outputs;
    }

    private static int collectorCount(ExecutionShape shape, String node) {
        return shape.isNative(node) ? shape.effectiveOf(node) : 1;
    }

    /**
     * Every writer {@code sink} runs: one, at index zero, for a sink running as one processor for the cluster,
     * and as many as it runs across the cluster otherwise, by the index the engine gives each.
     */
    private static List<String> writersOf(SinkNode sink, ExecutionShape shape) {
        int width = shape.isNative(sink.name()) ? shape.effectiveOf(sink.name()) : 1;
        List<String> writers = new ArrayList<>(width);
        for (int index = 0; index < width; index++) {
            writers.add(SinkProcessor.writerId(sink.name(), index));
        }
        return writers;
    }

    /**
     * The sink vertex for one serve.sync element: the ack-bearing sink when a sink-ack factory is present
     * (advancing a durable watermark), otherwise the no-ack sink. Both wrap the same writer factory in the
     * one generic sink adapter, pinned to total parallelism one.
     *
     * <p>{@code assembled} picks the shape of frontier the ack-bearing sink runs. Where the graph gathers
     * several chains into one stream, splits one over several processors, or brings one to the sink over
     * several paths, what arrives can no longer say by itself how far a chain has travelled, and the sink
     * goes by the bound combined across its input queues instead. Where it does none of these,
     * the events of one chain arrive in their own order, so a later position settling closes every earlier
     * one and a bound closes the last.
     *
     * <p>An assembling graph built without a chain numbering gets the same shape with nothing to attribute
     * a bound to, so its frontier stands still. That is the direction to fail in: reading a stream of
     * several chains as though it were one would ack positions whose changes are still in flight.
     *
     * <p>{@code chainsByOrdinal} names the chains each inbound edge carries, and where it is known the sink
     * combines its bounds edge by edge rather than taking the engine's combination. The engine holds every
     * chain down by every edge, so on a sink fed one table over one edge and another over a second, neither
     * table's bound ever arrives: the other edge never speaks for it, and in a running pipeline no edge ever
     * ends either.
     */
    private static ProcessorMetaSupplier sinkVertex(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAck, ChainAxes axes, boolean assembled, Map<Integer, List<String>> chainsByOrdinal,
            Map<String, List<String>> assembledOutputs, BatchSpec batch, Map<String, SinkTarget> selectedTargets,
            Map<String, String> sourceByChain) {
        if (sinkAck == null) {
            return SinkProcessor.metaSupplier(vertexName, writerFactory, batch.effectiveMaxRecords(),
                    batch.effectiveMaxWaitMillis(), selectedTargets, sourceByChain);
        }
        SupplierEx<SinkFrontier> frontier = assembled
                ? () -> new SettledFloor(axes, SettledFloor.DEFAULT_MAX_ENTRIES_PER_CHAIN)
                : () -> new ContiguousPrefix(axes);
        SupplierEx<LevelBounds> edges = axes == null || chainsByOrdinal == null
                ? null
                : () -> new LevelBounds(chainsByOrdinal, axes, LevelBounds.HOLDS_NOTHING);
        return SinkProcessor.metaSupplier(vertexName, writerFactory, sinkAck, frontier, edges,
                batch.effectiveMaxRecords(), batch.effectiveMaxWaitMillis(), assembledOutputs, selectedTargets,
                sourceByChain);
    }

    /**
     * The vertex for one transform step. Only the linear family is in scope here: a {@code union} is
     * topology, not a transform - a passthrough vertex whose several inbound edges are the merge, so
     * the transform-port binding is never asked for one; every other stateless step (filter / map / a
     * scripted row transform) runs the one generic adapter over the port the binding supplies. A
     * {@code nest} never reaches here: it draws a sub-graph of its own instead of a single vertex, and
     * neither does a {@code join}, for the same reason. An unresolved {@code use:} reference is out of
     * this builder's scope and is refused.
     */
    private static Vertex transformVertex(DAG dag, Step step, DagBindings bindings,
            Map<String, SourcePreflightStart.SerialPort> serialPorts, ChainAxes axes,
            Map<Integer, List<String>> chainsByOrdinal, ExecutionShape shape) {
        if (!(step instanceof Step.Inline inline)) {
            throw new IllegalArgumentException(
                    "transform step '" + step.id() + "' is a use-reference; resolve it to an inline step first");
        }
        TransformBody body = inline.body();
        boolean wide = shape.isNative(step.id());
        BatchSpec batch = writtenBatch(step);
        if (body instanceof TransformBody.Union) {
            // The merge is the topology, so nothing is transformed here - but the frontier still has to be
            // worked out per edge. The combined bound the engine would forward is never delivered at all
            // for a chain only one of the merged streams carries, which is the whole shape a union is.
            ProcessorMetaSupplier merge = wide
                    ? PassthroughProcessor.nativeMetaSupplier(step.id(), axes, chainsByOrdinal, shape.plannedMembers())
                    : PassthroughProcessor.metaSupplier(step.id(), axes, chainsByOrdinal);
            return stepVertex(dag, step.id(), InputBatches.around(merge, batch), shape);
        }
        var port = bindings.transformPorts().apply(step);
        if (!wide) {
            boolean map = body instanceof TransformBody.MapProjection;
            boolean canExpand = !(map || body instanceof TransformBody.Filter);
            serialPorts.put(step.id(), new SourcePreflightStart.SerialPort(step.id(), port, canExpand, map));
        }
        ProcessorMetaSupplier transform = wide
                ? TransformProcessor.nativeMetaSupplier(step.id(), port, axes, chainsByOrdinal, shape.plannedMembers())
                : TransformProcessor.metaSupplier(step.id(), port, axes, chainsByOrdinal);
        return stepVertex(dag, step.id(), InputBatches.around(transform, batch), shape);
    }

    /**
     * The batch a step's author asked for, which its vertices then take their input in; null where none was, and
     * the step takes its input as the engine delivers it.
     */
    private static BatchSpec writtenBatch(Step step) {
        return step.execution() == null ? null : step.execution().batch();
    }

    /** A step's vertex, as many processors per member as its shape says where it runs natively. */
    private static Vertex stepVertex(DAG dag, String name, ProcessorMetaSupplier supplier, ExecutionShape shape) {
        Vertex vertex = dag.newVertex(name, supplier);
        return shape.isNative(name) ? vertex.localParallelism(shape.localOf(name)) : vertex;
    }

    /**
     * The producer keys behind one alias of a nest / join {@code from:} map. A validated pipeline
     * always names a declared alias, so an unknown one is a builder invariant violation rather than a
     * user error.
     */
    private static List<String> aliasUpstream(FromClause from, String alias, DagBindings bindings) {
        if (!(from instanceof FromClause.Aliases aliases)) {
            throw new IllegalStateException("a nest step must carry an alias-map from:");
        }
        FromRef ref = aliases.aliases().get(alias);
        if (ref == null) {
            throw new IllegalStateException("nest alias '" + alias + "' is not declared on the step");
        }
        return resolve(ref, bindings);
    }

    /** Every producer key feeding a nest step, over all of its aliases at once. */
    private static List<String> nestUpstream(FromClause from, DagBindings bindings) {
        List<String> keys = new ArrayList<>();
        if (from instanceof FromClause.Aliases aliases) {
            for (String alias : aliases.aliases().keySet()) {
                keys.addAll(aliasUpstream(from, alias, bindings));
            }
        }
        return keys;
    }

    /** Resolves every reference in a streaming {@code from:} list to the producer keys upstream. */
    private static List<String> resolveClause(FromClause from, DagBindings bindings) {
        List<String> upstream = new ArrayList<>();
        if (from instanceof FromClause.Flow flow) {
            for (FromRef ref : flow.refs()) {
                upstream.addAll(resolve(ref, bindings));
            }
        }
        return upstream;
    }

    /**
     * Resolves a {@code from:} reference to the producer keys it names. A validated pipeline always
     * resolves, so an empty result is a builder invariant violation, not a user error - it bare-throws
     * rather than emitting a broken DAG.
     */
    private static List<String> resolve(FromRef ref, DagBindings bindings) {
        List<String> keys = bindings.upstreams().apply(ref);
        if (keys == null || keys.isEmpty()) {
            throw new IllegalStateException("reference " + ref + " resolved to no upstream vertex");
        }
        return keys;
    }

    /**
     * The producer keys a serve flow reads, preserving every selected table in one sink path. A name that
     * stands for data rather than for a vertex - today a declared view, which is a terminal sink and so cannot
     * itself be read from - reads what it reads, which is a fan-out from the shared upstream rather than a
     * chain.
     */
    private static List<String> upstreamOf(FromClause from, DagBindings bindings,
            Map<String, List<String>> readsAs) {
        if (!(from instanceof FromClause.Flow flow)) {
            throw new IllegalArgumentException("serve.from must be a flow of references");
        }
        List<String> upstream = new ArrayList<>();
        for (FromRef ref : flow.refs()) {
            List<String> aliased = ref instanceof FromRef.Literal literal ? readsAs.get(literal.ref()) : null;
            upstream.addAll(aliased != null ? aliased : resolve(ref, bindings));
        }
        return upstream;
    }

    /** The vertices those producer keys name, refusing a key no vertex was built for. */
    private static List<Vertex> verticesOf(List<String> keys, Map<String, Vertex> byKey) {
        List<Vertex> vertices = new ArrayList<>();
        for (String key : keys) {
            Vertex vertex = byKey.get(key);
            if (vertex == null) {
                throw new IllegalStateException("reference resolved to unknown vertex '" + key + "'");
            }
            vertices.add(vertex);
        }
        return vertices;
    }

    /**
     * Draws one edge from each upstream vertex into the destination, on fresh ordinals per endpoint, and
     * routes every one of them to the single processor the destination runs.
     *
     * <p>Every destination this builder draws to - a stateless step, a union, a view sink, a serve sink -
     * is pinned to total parallelism one, because a sink acks an ordered stream of positions and a second
     * lane would break that order. That pin puts the one processor on the member owning the vertex's name,
     * and leaves the rest of the cluster running a stand-in that refuses input. So the routing here is not
     * a tuning choice: an edge that hands items to whatever is local delivers everything produced on any
     * other member to that stand-in, and the job dies on the first such event.
     *
     * <p>The key is the destination's own name, which is exactly what the vertex was pinned by. Nothing
     * checks that the two agree, and on one member nothing can: there the local processor is the only
     * place input can come from, so a mis-keyed edge and a correct one are the same graph.
     */
    private static void connect(DAG dag, List<Vertex> upstream, Vertex destination,
            Map<Vertex, Integer> outboundOrdinal, Map<Vertex, Integer> inboundOrdinal, ExecutionShape shape) {
        String node = destination.getName();
        // A node running on every member takes each row where its key belongs, so that one row's changes
        // are applied on one processor in the order they were read. The routing is worked out once per node
        // rather than per edge: the key is a property of the rows, not of which upstream sent them.
        com.hazelcast.function.FunctionEx<Object, Object> byKey = shape.isNative(node)
                ? RoutingKeys.forNode(node, shape.inputKeysOf(node))
                : null;
        for (Vertex source : upstream) {
            int from = outboundOrdinal.merge(source, 1, Integer::sum) - 1;
            int to = inboundOrdinal.merge(destination, 1, Integer::sum) - 1;
            Edge edge = Edge.from(source, from).to(destination, to);
            dag.edge(byKey != null
                    ? edge.partitioned(byKey).distributed()
                    : edge.distributed().allToOne(node));
        }
    }
}
