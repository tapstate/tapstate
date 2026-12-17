package io.tapstate.runtime.engine;

import com.hazelcast.function.SupplierEx;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.Traverser;
import com.hazelcast.jet.Traversers;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.spi.transform.TransformPort;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Wraps a stateless {@link TransformPort} into a Jet processor: for each inbound {@link Envelope} it
 * emits every envelope the port returns — the one event a map keeps, none for a filtered drop, or
 * the several of a fan-out. One adapter serves the whole stateless family (map / filter / a scripted
 * row transform); each is only a different pure function behind the same seam.
 *
 * <p>Carrying the source position across the transform is the adapter's concern, not the port's: the
 * port is a pure function that never sets a position, so the adapter stamps the inbound event's
 * position onto every event the port returns. A fan-out's several outputs all share the one inbound
 * position; its completion is the sink's concern (every output must settle before the position is
 * acked). A dropped event settles its positions with a marker on the same edge, behind earlier output.
 * An inbound event with no position stamps none.
 *
 * <p>Emit-side backpressure is the adapter's concern too: the flat mapper resumes a partially emitted
 * event when the outbox is full, so the port stays a pure function that does not pace itself.
 *
 * <p>The vertex runs at total parallelism one: a sink downstream acks an ordered position stream, and
 * a parallelism-greater-than-one transform would re-lane events and break that order.
 */
public final class TransformProcessor extends AbstractProcessor implements Staged, DynamicMetricsProvider {

    @Override
    public Stage stage() {
        return Stage.TRANSFORM;
    }

    private final FlatMapper<Envelope, Object> flatMapper;
    private FlatMapper<PreparedTransformRows, Object> preparedMapper;
    private final TransformPort port;
    private final LevelBounds bounds;
    private final String logicalNode;
    private final java.util.concurrent.atomic.AtomicReference<NodeMinuteTimer> minuteTiming =
            new java.util.concurrent.atomic.AtomicReference<>();
    // Times each row through the port, which is this stage's unit of work. Counts for nobody until init
    // says whether there is a job to report into.
    private StageTimer timer = StageTimer.none(Stage.TRANSFORM);

    // Resolved at init from the running job — see reapSettled's counterpart in SinkProcessor and
    // JobFailureRegistry for why this is captured here rather than reconstructed after the job fails.
    private String pipelineId;
    private JobFailureRegistry.Recorder failureRegistry;

    public TransformProcessor(TransformPort port) {
        this(port, null);
    }

    /**
     * An adapter that also passes a frontier on: {@code bounds} works out how far each chain has really
     * got from what arrived on each edge. A null one propagates nothing, which is a frontier that stands
     * still rather than one that runs ahead.
     */
    public TransformProcessor(TransformPort port, LevelBounds bounds) {
        this(port, bounds, null);
    }

    private TransformProcessor(TransformPort port, LevelBounds bounds, String logicalNode) {
        this.logicalNode = logicalNode;
        this.port = Objects.requireNonNull(port, "port");
        this.bounds = bounds;
        // A port is a pure function over rows and knows nothing about where its input sat, so what the
        // event covered is stamped back onto everything it produced. The whole of it travels, not the
        // token alone: a downstream frontier decides what it may pass on the order, and an output that
        // arrived with a token but no order is one the frontier can only ignore.
        this.flatMapper = flatMapper(event -> {
            // The port's own work on one row is the unit timed; what it produced is drained afterwards at
            // the outbox's pace, which is the substrate's time and not this stage's.
            long started = timer.begin();
            try {
                return outputs(NodeMinuteTimer.transform(minuteTiming.get(), port, event), event);
            } finally {
                timer.end(started);
            }
        });
    }

    /** Applies the same position and filtered-row contract to normal and admitted transform output. */
    static Traverser<Object> outputs(List<Envelope> outputs, Envelope event) {
        if (outputs.isEmpty() && !event.positions().isEmpty()) {
            return Traversers.singleton(new SettledPositions(event.positions()));
        }
        return Traversers.traverseIterable(outputs).map(out -> out.withPositions(event.positions()));
    }

    /** A meta-supplier for a vertex that propagates no frontier, for a job built without one. */
    public static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends TransformPort> portFactory) {
        return metaSupplier(vertexName, portFactory, null, null);
    }

    /** Resolves this pipeline's id and the shared failure registry; see {@link SinkProcessor#init}. */
    @Override
    protected void init(Processor.Context context) {
        this.timer = StageTimer.of(stage(), context);
        SelectedFilterBranches.initializeMetrics(port, context);
        if (logicalNode != null) {
            java.util.Optional.ofNullable(context.hazelcastInstance()).ifPresent(member ->
                    minuteTiming.set(new NodeMinuteTimer(System::currentTimeMillis, System::nanoTime)));
        }
        this.pipelineId = context.jobConfig().getName();
        this.failureRegistry = JobFailureRegistry.forProcessor(context.hazelcastInstance(), context);
    }

    @Override
    public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        NodeMinuteTimer measured = minuteTiming.get();
        if (measured != null) measured.collect(logicalNode, descriptor, context);
        SelectedFilterBranches.collectMetrics(port, descriptor, context);
    }

    @Override
    public void close() {
        if (minuteTiming.get() != null) minuteTiming.get().stop();
        port.close();
    }

    /**
     * A meta-supplier for a DAG vertex that runs this adapter over the port the factory builds. The
     * factory (not a prebuilt port) is what the DAG carries, so the port is constructed on the member
     * that runs the vertex. The vertex is pinned to total parallelism one so it preserves the source
     * position order the sink acks, and it is pinned to the member that owns {@code vertexName}.
     *
     * <p>Naming the member is half of a pair, and the other half is not optional: every edge into this
     * vertex must be {@code distributed().allToOne(vertexName)}. Pinned says there is one processor;
     * reachable says the items get to it. A member with no processor of this vertex answers input with an
     * {@code IllegalStateException} the moment the first event lands, which on one member never happens -
     * the only processor there is the local one - so nothing short of a real cluster tells the two apart.
     *
     * <p>{@code chainsByOrdinal} says which chains each inbound edge is compiled to carry, which is what
     * the vertex waits on before promising anything about one. It travels with the graph rather than
     * being worked out on the member, for the same reason {@code axes} does: two members that disagreed
     * would combine promises about different chains.
     */
    public static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends TransformPort> portFactory,
            ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal) {
        return metaSupplier(vertexName, portFactory, axes, chainsByOrdinal, vertexName);
    }

    static ProcessorMetaSupplier metaSupplier(String vertexName, SupplierEx<? extends TransformPort> portFactory,
            ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal, String logicalNode) {
        Objects.requireNonNull(vertexName, "vertexName");
        Objects.requireNonNull(portFactory, "portFactory");
        SupplierEx<Processor> supplier = axes == null
                ? () -> new TransformProcessor(portFactory.get(), null, logicalNode)
                // Holding nothing back is the whole of this level's own contribution: what it may promise
                // is exactly the lowest of what its edges promised.
                : () -> new TransformProcessor(portFactory.get(),
                        new LevelBounds(chainsByOrdinal, axes, LevelBounds.HOLDS_NOTHING), logicalNode);
        // Its stand-ins on the other members pass its bounds on as it does; see TotalOne.
        return TotalOne.passingBounds(ProcessorSupplier.of(supplier), vertexName, axes, chainsByOrdinal);
    }

    /**
     * A meta-supplier for a vertex that runs the same number of processors on every member, rather than one
     * for the whole cluster. Every edge into it must route by the key of the rows it carries, so that each
     * row's changes meet on one processor and keep the order they were read in; the per-member count itself
     * is set on the vertex, not here.
     *
     * <p>Each processor works out its own promise from what reached it, exactly as the single processor
     * does, and the engine combines the promises of all of them for whatever reads this vertex. Held to
     * {@code plannedMembers}: see {@link PlannedMembersGuard}.
     */
    public static ProcessorMetaSupplier nativeMetaSupplier(String vertexName,
            SupplierEx<? extends TransformPort> portFactory,
            ChainAxes axes, Map<Integer, List<String>> chainsByOrdinal, int plannedMembers) {
        Objects.requireNonNull(vertexName, "vertexName");
        Objects.requireNonNull(portFactory, "portFactory");
        SupplierEx<Processor> supplier = axes == null
                ? () -> new TransformProcessor(portFactory.get(), null, vertexName)
                : () -> new TransformProcessor(portFactory.get(),
                        new LevelBounds(chainsByOrdinal, axes, LevelBounds.HOLDS_NOTHING), vertexName);
        return PlannedMembersGuard.of(ProcessorMetaSupplier.of(ProcessorSupplier.of(supplier)), plannedMembers);
    }

    /** What this stage has timed so far, for a witness driving it by hand. */
    StageTimer timing() {
        return timer;
    }

    @Override
    protected boolean tryProcess(int ordinal, Object item) {
        // Word that a chain got past some changes with nothing to deliver for them is not a change, so
        // there is nothing here for a pure function over rows to do to it - and dropping it would leave
        // the frontier of whatever sent it standing still for as long as the job ran. Passed on as it
        // stands, which also keeps it behind the records already emitted ahead of it.
        if (item instanceof SettledPositions) {
            return tryEmit(item);
        }
        try {
            if (item instanceof PreparedTransformRows rows) {
                if (preparedMapper == null) {
                    preparedMapper = flatMapper(prepared -> Traversers.traverseIterable(prepared.rows()));
                }
                return preparedMapper.tryProcess(rows);
            }
            return flatMapper.tryProcess((Envelope) item);
        } catch (RuntimeException | Error failure) {
            // Recorded here, synchronously, before this rethrow ever reaches Jet's own tasklet
            // machinery — see SinkProcessor.reapSettled for why that matters.
            if (failureRegistry != null) {
                failureRegistry.record(failure);
            }
            throw failure;
        }
    }

    /**
     * Works out what this level may promise on the chain the bound travels on, and passes that on rather
     * than the bound itself. Per edge is the only variant that reaches a chain not every edge carries: the
     * combined one is never delivered for such a chain at all, with nothing said anywhere, so a union of
     * two streams would simply never advance.
     */
    @Override
    public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
        return bounds == null || bounds.advance(ordinal, watermark, this::tryEmit);
    }

    /**
     * Refuses to pass on a bound that arrived with no edge attached to it. This adapter holds nothing, so
     * such a bound is not wrong about it — but it has already been combined across every edge feeding the
     * vertex, and repeating it here would make this vertex's promise a copy of a value it never worked out
     * rather than the lowest of what each of its edges promised. The engine forwards it by default,
     * silently, which is why saying otherwise is explicit.
     */
    @Override
    public boolean tryProcessWatermark(Watermark watermark) {
        return true;
    }
}
