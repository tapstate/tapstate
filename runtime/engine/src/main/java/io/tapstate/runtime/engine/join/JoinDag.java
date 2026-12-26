package io.tapstate.runtime.engine.join;

import com.hazelcast.function.FunctionEx;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.jet.core.Vertex;
import com.hazelcast.jet.core.metrics.Metric;
import com.hazelcast.jet.core.metrics.Metrics;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.sql.JoinKey;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.runtime.engine.NodeWidth;
import io.tapstate.runtime.engine.PassthroughProcessor;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.LevelBounds;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.ToIntFunction;

/**
 * Draws the state-update and final-projection vertices for one join node. Source edges have distinct
 * ordinals so the state-update vertex can tell which side a change arrived on.
 *
 * <p><b>Every edge is partitioned and distributed, each by the key of the state it is about to
 * change.</b> Fact rows are routed by the fact row's own key, so the mirror entry for one fact row is
 * only ever written from one place and its changes stay in order; dimension rows are routed by the key
 * they are matched on, for the same reason. Final projection is routed by the fact key: changes from
 * different source partitions must be refreshed and published by one ordered processor per output
 * row, or a delayed old image can overwrite a newer match at the sink.
 *
 * <p>A row that is being removed carries its values in its earlier image rather than its later one, so
 * the key is read from whichever image the change has. Reading only the later one would route every
 * deletion to the partition of a row that is not there.
 */
public final class JoinDag {

    private static final String SETTLED_POSITIONS_LANE = "settled-positions";

    private JoinDag() {
    }

    /**
     * Builds the node into {@code dag} and returns the vertex the rest of the pipeline reads from.
     *
     * @param sourceUpstream what vertices produce each source the plan names
     * @param factKeyColumns the driving source's own key columns, which the fact mirror files under
     * @param dimensionRowKeyColumns each dimension source's own key columns, which distinguish rows
     *                               that share the columns the join matches on
     * @param displaced      where a dimension row lost to a key another row already held is reported
     * @param width          how wide the node runs - one processor for the cluster, or the same number on
     *                       every member - which both of its vertices, and every edge into them, follow
     */
    public static Vertex attach(DAG dag, JoinPlan plan, String pipelineId, String nodeId,
            List<String> factKeyColumns, Map<String, List<String>> dimensionRowKeyColumns,
            Function<String, List<Vertex>> sourceUpstream,
            ToIntFunction<Vertex> nextOutbound, JoinStoresBinding stores,
            DimensionRowDisplacedAlert displaced, NodeWidth width) {
        return attach(dag, plan, pipelineId, nodeId, factKeyColumns, dimensionRowKeyColumns, sourceUpstream,
                nextOutbound, stores, displaced, width, null, null);
    }

    /** As above, with the source chains carried by each join input kept apart for progress bounds. */
    public static Vertex attach(DAG dag, JoinPlan plan, String pipelineId, String nodeId,
            List<String> factKeyColumns, Map<String, List<String>> dimensionRowKeyColumns,
            Function<String, List<Vertex>> sourceUpstream,
            ToIntFunction<Vertex> nextOutbound, JoinStoresBinding stores,
            DimensionRowDisplacedAlert displaced, NodeWidth width, ChainAxes axes,
            Function<String, List<String>> chainsOfSource) {
        Map<Integer, String> sourceByOrdinal = new LinkedHashMap<>();
        Map<String, List<String>> keyColumns = new LinkedHashMap<>();
        String factSource = plan.factSource().name();
        keyColumns.put(factSource, factKeyColumns);
        sourceByOrdinal.put(0, factSource);
        // A source the front end added for one alternative of an OR condition reads the rows of the source
        // it stands in for, so it is fed by that source's producers - on an edge of its own, keyed by its
        // own columns, into state of its own.
        Map<String, String> declared = new LinkedHashMap<>();
        int ordinal = 1;
        for (JoinTree.Source source : plan.from().sources()) {
            declared.put(source.name(), source.declared());
            if (source.name().equals(factSource)) {
                continue;
            }
            sourceByOrdinal.put(ordinal++, source.name());
            keyColumns.put(source.name(), dimensionKeyColumns(plan.from(), source.name()));
        }

        var retained = inputKeyColumns(plan, factKeyColumns, dimensionRowKeyColumns);
        Map<Integer, List<String>> chainsByOrdinal = new LinkedHashMap<>();
        if (axes != null) {
            sourceByOrdinal.forEach((edge, source) -> chainsByOrdinal.put(edge, chainsOfSource.apply(declared.get(source))));
        }
        if (stores instanceof ReplicaSnapshotInputs snapshot) {
            if (width.isNative() || axes == null) throw new IllegalStateException("snapshot Join needs one ordered lane");
            var epochs = snapshot.epochs();
            var checked = new LinkedHashMap<Integer, List<String>>();
            sourceByOrdinal.forEach((edge, source) -> checked.put(edge, retained.get(source)));
            var supplier = ProcessorSupplier.of((com.hazelcast.function.SupplierEx<Processor>) () ->
                    new ReplicaSnapshotInputs.Gather(pipelineId, nodeId, epochs, chainsByOrdinal, axes, checked));
            var gather = width.sized(dag.newVertex(nodeId, width.metaSupplier(nodeId, supplier, axes, chainsByOrdinal)));
            width.buffer(gather, new io.tapstate.runtime.engine.VertexBufferBound(1, 1, true));
            sourceByOrdinal.forEach((edge, source) -> {
                var producers = sourceUpstream.apply(declared.get(source));
                if (producers.size() != 1) throw new IllegalStateException("snapshot Join needs one table per alias");
                var producer = producers.getFirst();
                dag.edge(Edge.from(producer, nextOutbound.applyAsInt(producer)).to(gather, edge)
                        .distributed().allToOne(nodeId));
            });
            return gather;
        }
        Vertex vertex = width.sized(dag.newVertex(nodeId, width.metaSupplier(nodeId, new JoinVertexSupplier(
                plan, pipelineId, nodeId, factKeyColumns, dimensionRowKeyColumns,
                Map.copyOf(sourceByOrdinal), stores, displaced, false, axes, chainsByOrdinal),
                axes, chainsByOrdinal)));
        width.measured();
        long dimensions = sourceByOrdinal.size() - 1L;
        // One recompute reads a bounded page window. During an input batch the driver keeps the
        // input, primed mirror data and the old/new fact changelog for that batch only.
        width.buffer(vertex, new io.tapstate.runtime.engine.VertexBufferBound(
                (dimensions == 0 ? 0 : JoinDriver.DEFAULT_KEYS_PER_READ + ReverseIndex.DEFAULT_PAGE_SIZE) + dimensions + 1,
                3 + Math.max(2, dimensions + 1), true));
        sourceByOrdinal.forEach((edge, source) -> {
            List<Vertex> producers = sourceUpstream.apply(declared.get(source));
            if (producers == null || producers.isEmpty()) {
                throw new IllegalStateException("join source '" + source + "' resolved to no vertex");
            }
            Vertex producer = producers.size() == 1 ? producers.get(0)
                    : merged(dag, vertex, source, producers, nextOutbound);
            if (width.isNative()) {
                // Preserve each producer FIFO through expansion, including preferred widths capped by Jet.
                List<String> columns = keyColumns.get(source);
                boolean fact = source.equals(factSource);
                String ownerStage = fact ? ":fact-owners:" : ":dimension-owners:";
                Vertex owners = dag.newVertex(nodeId + ownerStage + edge,
                        ProcessorMetaSupplier.of(producer.getMetaSupplier().preferredLocalParallelism(),
                                () -> new JoinInputOwners(columns, fact)))
                        .localParallelism(producer.getLocalParallelism());
                dag.edge(Edge.from(producer, nextOutbound.applyAsInt(producer)).to(owners).isolated());
                producer = owners;
            }
            dag.edge(width.into(Edge.from(producer, nextOutbound.applyAsInt(producer)).to(vertex, edge),
                    nodeId, keyOf(pipelineId, keyColumns.get(source), retained.get(source))));
        });
        String projecting = nodeId + ":project";
        Vertex projection = width.sized(dag.newVertex(projecting, width.metaSupplier(projecting,
                new JoinVertexSupplier(plan, pipelineId, nodeId, factKeyColumns, Map.of(), Map.of(), stores,
                        displaced, true, null, Map.of()))));
        // Arrival list, mirror results, projected rows and the pending output copy.
        width.buffer(projection, new io.tapstate.runtime.engine.VertexBufferBound(dimensions, 4, true));
        dag.edge(width.into(Edge.from(vertex, nextOutbound.applyAsInt(vertex)).to(projection), projecting,
                (FunctionEx<Object, Object>) item -> item instanceof SettledPositions
                        ? SETTLED_POSITIONS_LANE : ((JoinUpdate) item).factKey()));
        return projection;
    }

    /**
     * One passthrough that gathers several producers of one source, so the join sees a single edge.
     *
     * <p>The gathering is pinned to total parallelism one, which places its only processor on the member
     * owning the vertex's name and leaves every other member running a stand-in that refuses input. An
     * edge handing items to whatever is local therefore delivers everything produced on another member to
     * a stand-in, and the job dies on the first such event - so every edge into it is addressed to the
     * member that runs it. There is no key to spread by here: one processor is the point. On a single
     * member the two are indistinguishable, which is why this is spelled out rather than left to a test.
     */
    private static Vertex merged(DAG dag, Vertex destination, String source, List<Vertex> producers,
            ToIntFunction<Vertex> nextOutbound) {
        String name = destination.getName() + ":" + source;
        Vertex merge = dag.newVertex(name, PassthroughProcessor.metaSupplier(name));
        int ordinal = 0;
        for (Vertex producer : producers) {
            dag.edge(Edge.from(producer, nextOutbound.applyAsInt(producer)).to(merge, ordinal++)
                    .distributed().allToOne(name));
        }
        return merge;
    }

    // Disjunctive joins fan one physical input out to several alternatives. Validate them
    // together before the first edge can change a mirror or route a recomputation.
    static Map<String, List<String>> inputKeyColumns(JoinPlan plan, List<String> factKey,
            Map<String, List<String>> dimensionKeys) {
        var retained = retainedKeyColumns(plan, factKey, dimensionKeys);
        var grouped = new LinkedHashMap<String, java.util.LinkedHashSet<String>>();
        for (var source : plan.from().sources()) {
            grouped.computeIfAbsent(source.declared(), ignored -> new java.util.LinkedHashSet<>())
                    .addAll(retained.get(source.name()));
        }
        if (grouped.size() == retained.size()) return retained;
        var result = new LinkedHashMap<String, List<String>>();
        for (var source : plan.from().sources()) {
            result.put(source.name(), List.copyOf(grouped.get(source.declared())));
        }
        return Map.copyOf(result);
    }

    /** Identity and lookup columns whose historical value must be known before retaining a mirror. */
    public static Map<String, List<String>> retainedKeyColumns(JoinPlan plan, List<String> factKey,
            Map<String, List<String>> dimensionKeys) {
        var result = new LinkedHashMap<String, List<String>>();
        for (var source : plan.from().sources()) {
            var columns = new ArrayList<>(source.equals(plan.factSource())
                    ? factKey : dimensionKeys.getOrDefault(source.name(), List.of()));
            collectKeyColumns(plan.from(), source.name(), columns);
            result.put(source.name(), columns.stream().distinct().toList());
        }
        return Map.copyOf(result);
    }

    /** The columns one dimension source is matched on, in the order the plan's key pairs name them. */
    private static List<String> dimensionKeyColumns(JoinTree tree, String source) {
        List<String> columns = new ArrayList<>();
        collectKeyColumns(tree, source, columns);
        if (columns.isEmpty()) {
            throw new IllegalStateException("join source '" + source + "' is matched on nothing");
        }
        return List.copyOf(columns);
    }

    private static void collectKeyColumns(JoinTree node, String source, List<String> into) {
        if (!(node instanceof JoinTree.Join join)) {
            return;
        }
        for (JoinTree.KeyPair pair : join.on()) {
            if (pair.right().source().equals(source)) {
                into.add(pair.right().column());
            } else if (pair.left().source().equals(source)) {
                into.add(pair.left().column());
            }
        }
        collectKeyColumns(join.left(), source, into);
        collectKeyColumns(join.right(), source, into);
    }

    /**
     * The key a change is routed by: the named columns of whichever image the change carries. A row
     * being removed has only its earlier image, and routing that by the image it does not have would
     * send every deletion to a partition that holds nothing about it.
     */
    private static FunctionEx<Object, Object> keyOf(String pipeline, List<String> columns, List<String> retained) {
        return item -> {
            if (item instanceof SettledPositions) {
                return SETTLED_POSITIONS_LANE;
            }
            if (item instanceof Tuple2<?, ?> change) {
                JoinKeys.requireCompatible(pipeline, (Envelope) change.f1(), retained);
                return change.f0();
            }
            Envelope event = (Envelope) item;
            JoinKeys.requireCompatible(pipeline, event, retained);
            Map<String, Object> row = event.after() != null ? event.after() : event.before();
            if (row == null) {
                return "";
            }
            List<Object> values = JoinKeys.valuesOf(row, columns);
            JoinKey key = JoinKey.of(values);
            // A key with a null in it matches nothing, so where it lands is free - but it still has to
            // land somewhere, and every such row landing together would be a hot partition made of rows
            // that will never match anything.
            return key.matchable() ? key.name() : values.toString();
        };
    }

    /**
     * Supplies one join vertex's processors on one member. It exists rather than a plain supplier
     * because the state is bound to the member and cannot be serialized onto the graph: only the
     * instruction for building it travels, and it is turned into the real thing here, once per member.
     */
    private static final class JoinVertexSupplier implements ProcessorSupplier {

        private static final long serialVersionUID = 1L;

        private final JoinPlan plan;
        private final String pipelineId;
        private final String stepId;
        private final List<String> factKeyColumns;
        private final Map<String, List<String>> dimensionRowKeyColumns;
        private final Map<Integer, String> sourceByOrdinal;
        private final JoinStoresBinding binding;
        private final DimensionRowDisplacedAlert displaced;
        private final boolean projection;
        private final ChainAxes axes;
        private final Map<Integer, List<String>> chainsByOrdinal;
        private transient JoinStores stores;
        private transient JoinGauge gauge;
        private transient DimensionRowDisplacedAlert boundDisplaced;

        private JoinVertexSupplier(JoinPlan plan, String pipelineId, String stepId,
                List<String> factKeyColumns, Map<String, List<String>> dimensionRowKeyColumns,
                Map<Integer, String> sourceByOrdinal,
                JoinStoresBinding binding, DimensionRowDisplacedAlert displaced, boolean projection,
                ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal) {
            this.plan = plan;
            this.pipelineId = pipelineId;
            this.stepId = stepId;
            this.factKeyColumns = factKeyColumns;
            this.dimensionRowKeyColumns = dimensionRowKeyColumns;
            this.sourceByOrdinal = sourceByOrdinal;
            this.binding = binding;
            this.displaced = displaced;
            this.projection = projection;
            this.axes = axes;
            this.chainsByOrdinal = Map.copyOf(chainsByOrdinal);
        }

        @Override
        public void init(Context context) {
            stores = binding.bind(context.hazelcastInstance(), pipelineId, stepId);
            if (projection) {
                return;
            }
            boundDisplaced = displaced.bind(pipelineId, stepId);
            // Metered from here and nowhere else: this is the one place a job is what the state is
            // being bound for, and a reading can only be left from a thread running its processors.
            JoinStateStats stats = JoinStateStats.of(context.hazelcastInstance());
            // Handles are kept once obtained, so a reading costs one lookup and one write per number.
            // Concurrent because one gauge serves every processor this vertex runs on this member, and
            // each of them reports from a thread of its own.
            Map<String, Metric> handles = new ConcurrentHashMap<>();
            gauge = new JoinGauge() {
                @Override
                public void bucketWalked(String source, String dimensionKey, int pages) {
                    stats.widestBucket(JoinMaps.reverseIndex(pipelineId, stepId, source), pages);
                }

                /**
                 * Left among the job's own statistics rather than counted on the member. The engine
                 * already collects those on a cadence and hands them out with the job, so a reading
                 * left here is readable from outside the run, and from any member, without a second
                 * channel to keep alive - which a rebuild needs, because whichever member owns the
                 * key's partition is the one doing the work and no other member knows it is happening.
                 *
                 * <p>Under a name carrying the key rather than one slot per namespace: two members
                 * rebuilding two keys would otherwise report one key's name against the other's
                 * progress, which is the one reading here nobody could tell was wrong.
                 */
                @Override
                public void recomputing(String source, String dimensionKey, long rowsDone,
                        long rowsExpected) {
                    if (!JoinRecomputeMetricNames.worthReporting(rowsExpected)) {
                        return;
                    }
                    String namespace = JoinMaps.reverseIndex(pipelineId, stepId, source);
                    // Rendered rather than filed under: a key is matched by an encoding of its columns,
                    // and someone told a rebuild of "AAAAATE" is running cannot say whether it is the row
                    // they just edited - which is the only question this reading is here to answer. Done
                    // past the threshold, so an ordinary edit pays nothing for it.
                    String readable = JoinKey.describe(dimensionKey);
                    handle(JoinRecomputeMetricNames.doneNameOf(namespace, readable)).set(rowsDone);
                    handle(JoinRecomputeMetricNames.expectedNameOf(namespace, readable))
                            .set(rowsExpected);
                }

                private Metric handle(String name) {
                    return handles.computeIfAbsent(name, Metrics::metric);
                }
            };
        }

        @Override
        public Collection<? extends Processor> get(int count) {
            List<Processor> processors = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                processors.add(projection
                        ? new JoinProjectionProcessor(new JoinProjection(plan, factKeyColumns, stepId, stores))
                        : new JoinProcessor(new JoinDriver(plan, factKeyColumns, stepId, stores,
                                JoinDriver.DEFAULT_KEYS_PER_READ, gauge, dimensionRowKeyColumns,
                                boundDisplaced, pipelineId), sourceByOrdinal,
                                axes == null ? null : new LevelBounds(chainsByOrdinal, axes, LevelBounds.HOLDS_NOTHING)));
            }
            return processors;
        }
    }
}
