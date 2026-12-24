package io.tapstate.runtime.engine;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.PayloadBytes;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.HistogramValue;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.SinkFrontier.ChainEntry;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Drives a {@link SinkWriter} from a Jet vertex: it batches inbound events, keeps a bounded number of
 * writes in flight, and completes only once every write has settled. The write side of the contract
 * hands pacing to the runtime, and this is where it lives — batching, the in-flight bound, and the
 * backpressure it produces are all here, while the writer stays a pure delivery contract. One adapter
 * serves every sink; the write mode and ddl policy fold into the writer the factory opens, not here.
 *
 * <p>Backpressure is by refusal: when the in-flight bound is reached the processor stops draining its
 * inbox, so Jet holds the upstream back until an outstanding write settles and frees a slot. A batch's
 * events are handed to the writer and never touched again, honouring the writer's ownership window.
 *
 * <p><b>A batch holds one stream's rows, and closes on count or on time.</b> Rows taken from the inbox wait in
 * their stream's queue, at most one batch's worth across all of them, and a stream's rows go to the writer
 * together once they are due: enough of them for a full batch, or the oldest having waited as long as a batch
 * waits (nothing, by default), or no room left to take in more, or the input over. The streams take turns, so a
 * busy one does not keep a quiet one waiting for more than a batch. One stream per batch is what a writer
 * appending rows needs - it cannot write two tables in one call and take neither back when the second fails -
 * and what every writer's calls are then made of.
 *
 * <p><b>Not everything that arrives is a record.</b> A vertex upstream may also send word that a chain got
 * past changes it has nothing to deliver for — absorbed where they arrived, with no record coming for them
 * ever. Those are never offered to the writer, but they take part in the frontier, and they take part only
 * once every row taken in before them has landed: a position may only be acked once every record carrying a
 * lower one has. A bound waits the same way. Each row is numbered as it is taken in, and each word and bound
 * waits for every row numbered before it - never for the rows after it, so a stream of rows that never goes
 * quiet does not hold the frontier back for good, and never cutting a batch short, so the wait a batch was
 * given is the wait it gets.
 *
 * <p>Each processor keeps a single write in flight by default: applying one batch to completion before the
 * next is issued is what keeps a key's change events in their arrival order - on the one processor a vertex
 * running at total parallelism one has, and on the one writer a key is routed to where the vertex runs
 * several. Two batches that straddle a key
 * (an insert last in one, its update first in the next) would otherwise be free to apply out of order,
 * since the writer runs them off the caller's thread with no ordering of its own — the contract hands
 * in-flight ordering to the runtime, and this is where the runtime keeps it. Raising the in-flight
 * bound pipelines writes for throughput and is therefore only for a sink whose target applies writes
 * order-independently or is append-only; it is not the default. Snapshotting is not implemented: the
 * durable offset is the source's, not Jet's, so a restart replays from the source rather than
 * resuming a sink snapshot.
 */
public final class SinkProcessor extends AbstractProcessor implements Staged, DynamicMetricsProvider {

    @Override
    public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        if (supplied instanceof JetDeliveryGauge jobGauge) {
            jobGauge.collectCdcDelivery(descriptor, context);
        }
        NodeMinuteTimer measured = acknowledgementTiming.get();
        if (measured != null) measured.collect(writerOf, descriptor, context, nodeObservedWrites.get() == 0);
    }

    @Override
    public Stage stage() {
        return Stage.SINK;
    }

    /**
     * A sink with an ack may wait for its checkpoint at load and job completion. Those waits need their
     * own thread. A sink with no ack only hands rows to its writer, which writes them off this thread.
     */
    @Override
    public boolean isCooperative() {
        return sinkAck == null;
    }

    private final AtomicReference<NodeMinuteTimer> acknowledgementTiming = new AtomicReference<>();
    private final AtomicInteger nodeObservedWrites = new AtomicInteger();

    // One write in flight by default: a batch is applied to completion before the next is issued, so a
    // key's events can never be applied out of their arrival order. Raising this pipelines writes and
    // is only safe for an order-independent or append-only target.
    private static final int DEFAULT_MAX_IN_FLIGHT = 1;
    private static final int DEFAULT_MAX_BATCH_SIZE = 1024;

    private final SinkWriter writer;
    private final SinkAck sinkAck;
    // The vertex this processor writes for, and whether that vertex runs as one processor for the cluster;
    // together with the processor's own index they name it as a writer. Null where it was built by hand
    // outside a graph, which reports through the ack as it stands.
    private final String writerOf;
    private final boolean totalOne;
    // The ack this processor reports through: the one supplied, bound to this processor as a writer once
    // init knows its index. See init.
    private SinkAck ack;
    // Frontiers only advance positions. Bounds, flushes and writer registration still use the bound ack directly.
    private final SinkAck frontierAck = this::advanceAfterSnapshot;
    private final SinkFrontier frontier;
    private final FrontierGauge suppliedGauge;
    // Which of the two the frontier readings go to, settled at init for the reason the delivery readings'
    // is: the one supplied, or one that reads nothing when this processor is not running inside a job.
    private FrontierGauge gauge;
    private final DeliveryGauge supplied;
    // Which of the two the readings actually go to, settled at init: the one supplied, or one that reads
    // nothing when this processor turns out not to be running inside a job. See init.
    private DeliveryGauge delivery;
    // What has settled since this processor started, kept here because the readings are cumulative and a
    // batch only knows its own rows. Keyed by table, then by the source operation within it.
    private final Map<String, Map<String, Long>> deliveredByTableAndOp = new LinkedHashMap<>();
    // The newest event time settled per table, epoch milliseconds. Kept beside the counts rather than
    // derived from them: a count says how much arrived and this says how current it is, and a table that
    // is being written steadily with hours-old events reads healthy on the first and not on the second.
    private final Map<String, Long> newestSettledEventTime = new LinkedHashMap<>();
    // Newest target-confirmed incremental event timestamp per SourceRef.binding(), epoch milliseconds.
    private final Map<String, Long> lastIncrementalBySource = new LinkedHashMap<>();
    private Map<String, String> sourceByChain = Map.of();
    // Payload bytes settled per table, kept beside the counts for the reason the event times are: how
    // many rows arrived and how much data they were are different questions, and a table whose rows
    // doubled in width answers the first identically.
    private final Map<String, Long> settledBytes = new LinkedHashMap<>();
    private long settledRowTotal;
    private long settledByteTotal;
    // How long each settled row took, from the source's stamp to the confirmed write, bucketed per table
    // over the registered bounds and accumulated since this processor started. A distribution and not an
    // average: the slow rows are the ones anybody reading a delivery time came for, and an average is
    // where they disappear.
    private final Map<String, DurationTotals> settledDurations = new LinkedHashMap<>();
    private CdcDeliveryTotals cdcDelivery = CdcDeliveryTotals.ZERO;
    // The clock a row's delivery is measured against, at the moment its write is confirmed. A seam so a
    // duration can be witnessed at a known instant rather than by waiting for real time to pass.
    private final LongSupplier clock;
    // Times each batch this sink forms and issues, which is this stage's unit of work.
    private StageTimer timer = StageTimer.none(Stage.SINK);
    private final int maxInFlight;
    private final int maxBatchSize;
    private final List<InFlightBatch> inFlight = new ArrayList<>();
    // Bounds held until every row taken in before them has landed, per axis, oldest first. A bound proves
    // what is still coming, never what is durable: every event it covers has been taken in by the time it
    // arrives, but the ones queued or in an unsettled batch are not written yet. Handing it to the frontier
    // then would let one settled batch of a fan-out stand for the whole of what its change produced.
    //
    // Per axis rather than one in total, because a bound names the chain it is for: one chain's promise is
    // not a newer version of another's, and letting whichever arrives second overwrite the first leaves the
    // overwritten chain waiting for a strictly higher position of its own to settle, which on a chain that
    // has gone quiet never comes -- so the position it was holding stays open for the life of the run, and on
    // a snapshot that is a table nothing records as loaded and every resume reads again in full. And oldest
    // first on an axis, each waiting for its own rows only: a newer bound that replaced an older one would
    // make it wait for the newer one's rows too, and on a chain whose rows never stop coming that is for good.
    private final Map<Byte, ArrayDeque<Held<Watermark>>> heldBounds = new LinkedHashMap<>();
    private final Map<String, List<String>> pendingAssembledSnapshots = new LinkedHashMap<>();
    private final Map<String, Long> deliveredSnapshots = new LinkedHashMap<>();
    // Words that chains got past positions with nothing to deliver, each waiting, as a bound does, for every
    // row taken in before it to land; the highest position per chain among words waiting for the same rows.
    private final ArrayDeque<Held<Map<String, ChainPosition>>> heldWords = new ArrayDeque<>();
    // Rows taken in and not yet handed to the writer, per stream, in the order the streams get their turn: a
    // stream whose rows go leaves, and comes back at the end with its next row.
    private final Map<String, ArrayDeque<Queued>> queued = new LinkedHashMap<>();
    // When each queued stream's oldest row was taken in, by the clock the wait is measured against.
    private final Map<String, Long> waitingSince = new LinkedHashMap<>();
    private final Map<String, Long> oldestQueuedCdcByStream = new LinkedHashMap<>();
    private int queuedRows;
    private Predicate<Envelope> keyMove = row -> false;
    private Map<String, SinkTarget> nativeTargets = Map.of();
    private QueuedMove queuedMove;
    private boolean laneCoordination;
    private java.util.function.Consumer<List<SinkLaneAcks.Ticket>> laneAcknowledgments;
    private Held<List<SinkLaneAcks.Ticket>> queuedFence;

    private record QueuedMove(long order, List<Envelope> rows, List<SinkLaneAcks.Ticket> replies, QueueWait waiting,
            NestDeleteWrite deletion) {}

    // The number the next row taken in gets. A word or a bound taken in waits for every row numbered below it.
    private long nextOrder;
    // How long a stream's oldest queued row waits for more before its rows go, and the clock it is measured
    // against. Zero waits for nothing: rows go as soon as the writer can take them.
    private final long maxWaitNanos;
    private final LongSupplier nanoClock;
    // Set once the input is over: whatever is queued goes, however few rows and however recently they came.
    private boolean draining;
    // Combines the bounds that arrive edge by edge, each chain over the edges that carry it; null where the
    // engine's combination across every edge is taken instead. See tryProcessWatermark.
    private final LevelBounds edges;
    private boolean closed;

    // Resolved at init from the running job, so a failed write can be recorded against this pipeline's id
    // before it leaves this processor — see reapSettled and JobFailureRegistry.
    private String pipelineId;
    private JobFailureRegistry.Recorder failureRegistry;
    // When this processor began counting, epoch milliseconds. Taken here rather than from the job because
    // the counters are this processor's: an execution that restarts inside a job builds a new processor
    // with its totals back at zero, and a start that did not move with them would describe a stream that
    // no longer exists.
    private long countingSince;
    private StopWaitLog.Site closeSite;

    /** No sink-ack watermark: the order-independent or append-only path (any in-flight bound is allowed). */
    public SinkProcessor(SinkWriter writer, int maxInFlight, int maxBatchSize) {
        this(writer, null, null, maxInFlight, maxBatchSize);
    }

    /** An ack-bearing sink whose frontier readings go nowhere: for driving one outside a running job. */
    public SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize) {
        this(writer, sinkAck, frontier, maxInFlight, maxBatchSize, FrontierGauge.none());
    }

    SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize, FrontierGauge gauge) {
        this(writer, sinkAck, frontier, maxInFlight, maxBatchSize, gauge, DeliveryGauge.none());
    }

    SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize, FrontierGauge gauge, DeliveryGauge delivery) {
        this(writer, sinkAck, frontier, maxInFlight, maxBatchSize, gauge, delivery, System::currentTimeMillis);
    }

    SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize, FrontierGauge gauge, DeliveryGauge delivery, LongSupplier clock) {
        this(writer, sinkAck, frontier, maxInFlight, maxBatchSize, gauge, delivery, clock, null, true);
    }

    /**
     * A sink that reports as one writer of the vertex {@code writerOf}: the processor names itself by that
     * vertex and its own index once it knows the index, so where several writers land one pipeline's changes
     * each one's progress is kept apart and the slowest decides how far the pipeline has landed. A vertex
     * running as one processor for the cluster names its one writer by index zero whichever member it runs
     * on; the index the engine gives it depends on that member, and a writer that changed name with the
     * member it landed on would never be the one the run expects.
     */
    SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize, FrontierGauge gauge, DeliveryGauge delivery, LongSupplier clock,
            String writerOf, boolean totalOne) {
        this(writer, sinkAck, frontier, maxInFlight, maxBatchSize, gauge, delivery, clock, writerOf, totalOne,
                null);
    }

    /**
     * As above, combining the bounds it takes in edge by edge through {@code edges}, which knows which chains
     * each inbound edge carries: a chain is then held down only by the edges that carry it. Null leaves the
     * combining to the engine, which holds every chain down by every edge - right only where every edge
     * carries every chain.
     */
    SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize, FrontierGauge gauge, DeliveryGauge delivery, LongSupplier clock,
            String writerOf, boolean totalOne, LevelBounds edges) {
        this(writer, sinkAck, frontier, maxInFlight, maxBatchSize, gauge, delivery, clock, writerOf, totalOne, edges,
                0L, System::nanoTime);
    }

    /**
     * As above, holding a stream's rows for up to {@code maxWaitMillis} after its oldest was taken in, by
     * {@code nanoClock}, before they go with fewer than {@code maxBatchSize} of them.
     */
    SinkProcessor(SinkWriter writer, SinkAck sinkAck, SinkFrontier frontier,
            int maxInFlight, int maxBatchSize, FrontierGauge gauge, DeliveryGauge delivery, LongSupplier clock,
            String writerOf, boolean totalOne, LevelBounds edges, long maxWaitMillis, LongSupplier nanoClock) {
        if (maxWaitMillis < 0) {
            throw new IllegalArgumentException("maxWaitMillis must not be negative: " + maxWaitMillis);
        }
        this.maxWaitNanos = maxWaitMillis * 1_000_000L;
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.edges = edges;
        this.writerOf = writerOf;
        this.totalOne = totalOne;
        this.writer = Objects.requireNonNull(writer, "writer");
        this.suppliedGauge = Objects.requireNonNull(gauge, "gauge");
        this.gauge = this.suppliedGauge;
        this.supplied = Objects.requireNonNull(delivery, "delivery");
        this.delivery = this.supplied;
        this.clock = Objects.requireNonNull(clock, "clock");
        if (maxInFlight < 1) {
            throw new IllegalArgumentException("maxInFlight must be at least 1: " + maxInFlight);
        }
        if (maxBatchSize < 1) {
            throw new IllegalArgumentException("maxBatchSize must be at least 1: " + maxBatchSize);
        }
        if (sinkAck != null) {
            Objects.requireNonNull(frontier, "frontier");
            if (maxInFlight != 1) {
                throw new IllegalArgumentException(
                        "a sink-ack watermark requires maxInFlight == 1 so batches settle in order; got "
                                + maxInFlight);
            }
        }
        this.sinkAck = sinkAck;
        this.ack = sinkAck;
        this.frontier = frontier;
        this.maxInFlight = maxInFlight;
        this.maxBatchSize = maxBatchSize;
    }

    /**
     * A meta-supplier for a sink vertex that drives the writer the factory opens. The factory (not a
     * prebuilt writer) is what the DAG carries, so the writer is opened on the member that runs the
     * vertex. The vertex is pinned to total parallelism one, on the member that owns {@code vertexName}.
     *
     * <p>Naming the member is half of a pair, and the other half is not optional: every edge into this
     * vertex must be {@code distributed().allToOne(vertexName)}. Pinned says there is one processor;
     * reachable says the items get to it. A member with no processor of this vertex answers input with an
     * {@code IllegalStateException} the moment the first event lands, which on one member never happens -
     * the only processor there is the local one - so nothing short of a real cluster tells the two apart.
     */
    public static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory) {
        return metaSupplier(vertexName, writerFactory, DEFAULT_MAX_BATCH_SIZE, 0L);
    }

    /**
     * As above, in batches of at most {@code maxRecords} rows of one stream, each going once full or once its
     * first row has waited {@code maxWaitMillis}.
     */
    static ProcessorMetaSupplier metaSupplier(String vertexName, SupplierEx<? extends SinkWriter> writerFactory,
            int maxRecords, long maxWaitMillis) {
        return metaSupplier(vertexName, writerFactory, maxRecords, maxWaitMillis, Map.of());
    }

    static ProcessorMetaSupplier metaSupplier(String vertexName, SupplierEx<? extends SinkWriter> writerFactory,
            int maxRecords, long maxWaitMillis, Map<String, SinkTarget> selectedTargets) {
        return metaSupplier(vertexName, writerFactory, maxRecords, maxWaitMillis, selectedTargets, Map.of());
    }

    static ProcessorMetaSupplier metaSupplier(String vertexName, SupplierEx<? extends SinkWriter> writerFactory,
            int maxRecords, long maxWaitMillis, Map<String, SinkTarget> selectedTargets,
            Map<String, String> sourceByChain) {
        Objects.requireNonNull(vertexName, "vertexName");
        Objects.requireNonNull(writerFactory, "writerFactory");
        Map<String, String> bindings = sourceByChain == null ? Map.of() : Map.copyOf(sourceByChain);
        SupplierEx<Processor> supplier = () -> new SinkProcessor(openWriter(writerFactory,0,0), null, null,
                DEFAULT_MAX_IN_FLIGHT, maxRecords, FrontierGauge.none(), new JetDeliveryGauge(),
                System::currentTimeMillis, null, true, null, maxWaitMillis, System::nanoTime)
                .withSerialMatchFields(vertexName, selectedTargets)
                .withSourceByChain(bindings);
        return ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of(supplier), vertexName);
    }

    /**
     * A meta-supplier for a sink vertex that also advances a durable sink-ack watermark. The ack is carried
     * as a {@link SinkAckFactory}, not a prebuilt {@link SinkAck}: the durable store it writes is not
     * serializable, so only the factory travels on the DAG and the store is resolved on the member that runs
     * the vertex. The vertex is pinned to total parallelism one - on the member that owns {@code vertexName},
     * which every edge into it must route to with {@code allToOne} - and keeps a single write in flight, the
     * order-preserving contract every shape of frontier below it depends on.
     *
     * <p>{@code frontierFactory} settles which shape that is, and it is settled here rather than run-time:
     * how far a sink may say a chain has landed depends on whether what reaches it is one chain in order or
     * an assembly of several, and that is a property of the graph that was compiled, not of any event. The
     * bounds are combined by the engine, across every inbound edge.
     */
    static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory) {
        return metaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, null);
    }

    /**
     * As above, with the bounds combined edge by edge by what {@code edgesFactory} makes - over the chains
     * each inbound edge carries - where it is not null, and by the engine where it is.
     */
    static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
            SupplierEx<LevelBounds> edgesFactory) {
        return metaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, edgesFactory,
                DEFAULT_MAX_BATCH_SIZE, 0L);
    }

    /** As above, batching as {@code maxRecords} and {@code maxWaitMillis} say. */
    static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
            SupplierEx<LevelBounds> edgesFactory, int maxRecords, long maxWaitMillis) {
        return metaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, edgesFactory, maxRecords,
                maxWaitMillis, Map.of());
    }

    static ProcessorMetaSupplier metaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
            SupplierEx<LevelBounds> edgesFactory, int maxRecords, long maxWaitMillis,
            Map<String, List<String>> assembledOutputs) {
        return metaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, edgesFactory,
                maxRecords, maxWaitMillis, assembledOutputs, Map.of());
    }

    static ProcessorMetaSupplier metaSupplier(String vertexName, SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
            SupplierEx<LevelBounds> edgesFactory, int maxRecords, long maxWaitMillis,
            Map<String, List<String>> assembledOutputs, Map<String, SinkTarget> selectedTargets) {
        return metaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, edgesFactory,
                maxRecords, maxWaitMillis, assembledOutputs, selectedTargets, Map.of());
    }

    static ProcessorMetaSupplier metaSupplier(String vertexName, SupplierEx<? extends SinkWriter> writerFactory,
            SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
            SupplierEx<LevelBounds> edgesFactory, int maxRecords, long maxWaitMillis,
            Map<String, List<String>> assembledOutputs, Map<String, SinkTarget> selectedTargets,
            Map<String, String> sourceByChain) {
        Objects.requireNonNull(vertexName, "vertexName");
        Objects.requireNonNull(writerFactory, "writerFactory");
        Objects.requireNonNull(sinkAckFactory, "sinkAckFactory");
        Objects.requireNonNull(frontierFactory, "frontierFactory");
        return ProcessorMetaSupplier.forceTotalParallelismOne(
                new AckSinkSupplier(writerFactory, sinkAckFactory, frontierFactory, edgesFactory, vertexName, true,
                        maxRecords, maxWaitMillis, assembledOutputs, selectedTargets, false, sourceByChain),
                vertexName);
    }

    /**
     * A meta-supplier for a sink vertex that runs the same number of writers on every member, each a writer
     * of its own: it lands whatever rows reach it and reports as the writer at its own index among all of the
     * vertex's processors, so the run can wait on each of them. The vertex is as wide on every member as the
     * builder sets it, and refuses an execution that starts on a member count other than the one its width
     * was worked out for - a run on more members would have writers nobody waits on.
     *
     * <p>Rows reach a writer over more than one queue - from every instance of the router in front of it, and
     * over two edges - so a later position can land before an earlier one: {@code frontierFactory} is the
     * shape that goes by bounds, and {@code edgesFactory} combines them over the edges that carry each chain.
     * Without an ack factory the writers land rows and report nothing.
     */
    static ProcessorMetaSupplier nativeMetaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory, SinkAckFactory sinkAckFactory,
            SupplierEx<SinkFrontier> frontierFactory, SupplierEx<LevelBounds> edgesFactory, int plannedMembers,
            int maxRecords, long maxWaitMillis, Map<String, List<String>> assembledOutputs,
            Map<String, SinkTarget> nativeTargets) {
        return nativeMetaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, edgesFactory,
                plannedMembers, maxRecords, maxWaitMillis, assembledOutputs, nativeTargets, false);
    }

    static ProcessorMetaSupplier nativeMetaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory, SinkAckFactory sinkAckFactory,
            SupplierEx<SinkFrontier> frontierFactory, SupplierEx<LevelBounds> edgesFactory, int plannedMembers,
            int maxRecords, long maxWaitMillis, Map<String, List<String>> assembledOutputs,
            Map<String, SinkTarget> nativeTargets, boolean laneCoordination) {
        return nativeMetaSupplier(vertexName, writerFactory, sinkAckFactory, frontierFactory, edgesFactory,
                plannedMembers, maxRecords, maxWaitMillis, assembledOutputs, nativeTargets, laneCoordination, Map.of());
    }

    static ProcessorMetaSupplier nativeMetaSupplier(String vertexName,
            SupplierEx<? extends SinkWriter> writerFactory, SinkAckFactory sinkAckFactory,
            SupplierEx<SinkFrontier> frontierFactory, SupplierEx<LevelBounds> edgesFactory, int plannedMembers,
            int maxRecords, long maxWaitMillis, Map<String, List<String>> assembledOutputs,
            Map<String, SinkTarget> nativeTargets, boolean laneCoordination, Map<String, String> sourceByChain) {
        Objects.requireNonNull(vertexName, "vertexName");
        Objects.requireNonNull(writerFactory, "writerFactory");
        ProcessorSupplier supplier = new AckSinkSupplier(writerFactory,sinkAckFactory,
                sinkAckFactory==null?()->null:Objects.requireNonNull(frontierFactory,"frontierFactory"),
                edgesFactory, vertexName, false, maxRecords, maxWaitMillis, assembledOutputs, nativeTargets,
                laneCoordination, sourceByChain);
        return PlannedMembersGuard.of(ProcessorMetaSupplier.of(supplier), plannedMembers);
    }

    /**
     * Resolves this pipeline's id and the shared failure registry, both keyed off the running job. A
     * context with no Hazelcast instance (a bare unit test driving the processor directly, never through
     * a real job) leaves the registry unset; {@link #reapSettled} tolerates that and simply does not
     * record — a failure still fails the job exactly as before, only unrecorded.
     */
    @Override
    protected void init(Processor.Context context) {
        this.timer = StageTimer.of(stage(), context);
        this.pipelineId = context.jobConfig().getName();
        this.countingSince = clock.getAsLong();
        if (sinkAck != null && writerOf != null) {
            ack = sinkAck.forWriter(writerId(writerOf, totalOne ? 0 : context.globalProcessorIndex()));
        }
        HazelcastInstance instance = context.hazelcastInstance();
        deleteMember = instance;
        // A hand-driven processor can lack the member or cluster normally supplied by Jet.
        var memberContext = java.util.Optional.ofNullable(instance);
        memberContext.ifPresent(member -> {
            if (writerOf != null) initializeNodeTiming();
        });
        memberContext.map(HazelcastInstance::getCluster).ifPresent(cluster -> {
            String member = cluster.getLocalMember().getUuid().toString();
            closeSite = new StopWaitLog.Site(pipelineId, context.jobId() + "/" + context.executionId(), member, "SinkProcessor.close");
        });
        if (laneCoordination && laneAcknowledgments == null) {
            laneAcknowledgments = tickets -> SinkLaneAcks.acknowledge(instance, tickets);
        }
        this.failureRegistry = JobFailureRegistry.forProcessor(instance, context);
        configureJobGauges(instance);
        if (ack != null) ack.started(context.jobId(), context.executionId(), countingSince);
        notifyReadyAssembledSnapshots();
    }

    private void configureJobGauges(HazelcastInstance member) {
        // A gauge that writes into a job's statistics can only do so from that job's own threads, and a
        // sink is also driven by hand - which is how its behaviour is pinned at all. Outside a job there
        // is nothing to write into and asking for a handle fails outright, taking the sink down with it,
        // so the readings go nowhere instead.
        if (member != null) {
            if (delivery instanceof JetDeliveryGauge jobGauge) {
                jobGauge.countingSince(countingSince);
            }
            return;
        }
        if (supplied.readableOnlyOnAJobThread()) {
            this.delivery = DeliveryGauge.none();
        }
        if (suppliedGauge.readableOnlyOnAJobThread()) {
            this.gauge = FrontierGauge.none();
        }
    }

    /** Bind the writer's node timer before its first batch is dispatched. */
    void initializeNodeTiming() {
        acknowledgementTiming.set(new NodeMinuteTimer(clock, nanoClock, NodeMetricReads.Mode.ACK));
    }

    /** What this stage has timed so far, for a witness driving it by hand. */
    StageTimer timing() {
        return timer;
    }

    /**
     * The name of the writer at {@code index} of the sink vertex {@code vertex}: how a writer reports its
     * progress, and how a run names the writers it expects progress from. One spelling in one place, because
     * a writer and the run expecting it that spelled it differently would each wait on the other forever.
     */
    public static String writerId(String vertex, int index) {
        return vertex + "#" + index;
    }

    @Override
    public void process(int ordinal, Inbox inbox) {
        long started = timer.begin();
        try {
            processTimed(inbox);
        } finally {
            timer.end(started);
        }
    }

    private void processTimed(Inbox inbox) {
        if (!inbox.isEmpty()) delivery.acceptingWrites();
        reapSettled();
        // Taking in more is worth it only while writes are going out: with the queues full and nothing due,
        // the rest of the inbox waits where it is.
        do {
            takeIn(inbox);
        } while (writeWhatIsDue() && !inbox.isEmpty());
        reportWaiting();
    }

    /**
     * Takes rows from the inbox into their stream's queue, numbering each, for as long as there is room: at most
     * one batch's worth waits here across every stream. The rest stays in the inbox, where the engine holds the
     * upstream back until this writer has taken more.
     *
     * <p>Word that a chain got past changes with nothing to deliver for them is not a row and never reaches the
     * writer. It waits for every row taken in before it to land, and is handed over then.
     */
    private void takeIn(Inbox inbox) {
        while (queuedMove == null && queuedFence == null && !inbox.isEmpty() && queuedRows < maxBatchSize) {
            Object item = inbox.poll();
            if (item instanceof SinkLaneCommand command) {
                enqueueCommand(command, inbox);
            } else if (item instanceof SettledPositions settled) {
                if (frontier != null) {
                    holdWord(settled.positions());
                }
            } else {
                if (item instanceof NestDeleteWrite guarded) {
                    queuedMove = new QueuedMove(nextOrder++, List.of(guarded.row()), List.of(), null, guarded);
                } else {
                    enqueue((Envelope) item);
                }
            }
        }
        if (frontier != null) {
            // A word taken in behind rows that have all landed already has nothing to wait for.
            releaseHeld();
        }
    }

    private void enqueueCommand(SinkLaneCommand command, Inbox inbox) {
        if (!laneCoordination) throw new IllegalStateException("lane command reached an uncoordinated writer");
        if (command instanceof SinkLaneCommand.Fence fence) {
            // Adjacent fences wait for exactly the same prefix of this writer's rows.
            var replies = new ArrayList<SinkLaneAcks.Ticket>();
            replies.add(fence.reply());
            while (replies.size() < maxBatchSize && inbox.peek() instanceof SinkLaneCommand.Fence next
                    && fence.reply().sameOwner(next.reply())) {
                inbox.poll();
                replies.add(next.reply());
            }
            queuedFence = new Held<>(nextOrder, replies);
            return;
        }
        var move = (SinkLaneCommand.Move) command;
        var row = move.row();
        var wait = newQueueWait();
        if (wait != null) wait.add(row, nanoClock.getAsLong());
        var target = nativeTargets.get(row.src());
        // The router only releases disjoint reservations together. Take adjacent inserts or
        // deletes already here, stopping at every fence, bound, stream change or actual move.
        if (move.deletion() != null || target == null || !target.explicitMatchFields() || (row.op() != Op.INSERT && row.op() != Op.DELETE)
                || !(inbox.peek() instanceof SinkLaneCommand.Move)) {
            queuedMove = new QueuedMove(nextOrder++, List.of(row), List.of(move.reply()), wait, move.deletion());
            return;
        }
        var rows = new ArrayList<Envelope>();
        var replies = new ArrayList<SinkLaneAcks.Ticket>();
        rows.add(row);
        replies.add(move.reply());
        while (queuedRows + rows.size() < maxBatchSize && inbox.peek() instanceof SinkLaneCommand.Move next
                && next.deletion() == null && next.row().op() == row.op() && next.row().src().equals(row.src())
                && move.reply().sameOwner(next.reply())) {
            inbox.poll();
            if (wait != null) wait.add(next.row(), nanoClock.getAsLong());
            rows.add(next.row());
            replies.add(next.reply());
        }
        queuedMove = new QueuedMove(nextOrder, rows, replies, wait, null);
        nextOrder += rows.size();
    }

    SinkProcessor withLaneCoordination() {
        laneCoordination = true;
        return this;
    }

    SinkProcessor withLaneAcknowledgments(java.util.function.Consumer<List<SinkLaneAcks.Ticket>> acknowledgments) {
        laneAcknowledgments = Objects.requireNonNull(acknowledgments);
        return this;
    }

    private void enqueue(Envelope row) {
        boolean measured = measuresQueue() && row.op() != Op.DDL;
        long queuedAt = measured ? nanoClock.getAsLong() : 0;
        if (keyMove.test(row)) {
            // A bulk writer may reorder its input. Submit the native update by itself and
            // require its acceptance before an old-key replacement can enter the target.
            var wait = newQueueWait();
            if (wait != null) wait.add(row, queuedAt);
            queuedMove = new QueuedMove(nextOrder++, List.of(row), List.of(), wait, null);
            return;
        }
        ArrayDeque<Queued> queue = queued.get(row.src());
        if (queue == null) {
            queue = new ArrayDeque<>();
            queued.put(row.src(), queue);
            waitingSince.put(row.src(), measured ? queuedAt : nanoClock.getAsLong());
        }
        queue.add(new Queued(nextOrder++, row, queuedAt));
        if (DeliveredRows.hasCdcTimestamp(row)) {
            oldestQueuedCdcByStream.merge(row.src(), row.ts(), Math::min);
        }
        queuedRows++;
    }

    SinkProcessor withNativeTargets(Map<String, SinkTarget> targets) {
        nativeTargets = targets;
        keyMove = row -> {
            var target = targets.get(row.src());
            if (target == null || target.nonUniqueMatchFields()) return false;
            if (target.explicitMatchFields()) return RoutingKeys.selectedKeyChanges(writerOf, target, row);
            return row.op() == io.tapstate.core.event.Op.UPDATE && RoutingKeys.changesKey(row, target.keyColumns());
        };
        return this;
    }

    SinkProcessor withSourceByChain(Map<String, String> sourceByChain) {
        this.sourceByChain = sourceByChain == null ? Map.of() : Map.copyOf(sourceByChain);
        return this;
    }

    SinkProcessor withSerialMatchFields(String node, Map<String, SinkTarget> targets) {
        if (!targets.isEmpty()) {
            keyMove = row -> {
                var target = targets.get(row.src());
                if (target == null) return false;
                if (target.explicitMatchFields()) return RoutingKeys.selectedKeyChanges(node, target, row);
                return target.uncoordinatedUniqueMatchFields()
                        && row.op() == Op.UPDATE && RoutingKeys.changesKey(row, target.keyColumns());
            };
        }
        return this;
    }

    /** Holds {@code positions} until every row taken in before them has landed. */
    private void holdWord(Map<String, ChainPosition> positions) {
        Held<Map<String, ChainPosition>> last = heldWords.peekLast();
        if (last != null && last.before() == nextOrder) {
            // Waiting for the same rows as the word before it, so the two are handed over together.
            SettledPositions.fold(last.value(), positions);
            return;
        }
        Map<String, ChainPosition> highest = new LinkedHashMap<>();
        SettledPositions.fold(highest, positions);
        heldWords.add(new Held<>(nextOrder, highest));
    }

    /**
     * Hands the writer the next stream's rows for as long as it can take another write: one stream at a time,
     * taking turns, and only a stream whose rows are due. Answers whether it handed over any.
     */
    private boolean writeWhatIsDue() {
        if (!queued.isEmpty() || queuedMove != null) delivery.acceptingWrites();
        long now = nanoClock.getAsLong();
        boolean wrote = false;
        if (queuedFence != null && firstUnlanded() >= queuedFence.before()) {
            laneAcknowledgments.accept(queuedFence.value());
            queuedFence = null;
            wrote = true;
        }
        while (inFlight.size() < maxInFlight) {
            if (queuedMove != null && canDispatchMove()) {
                if (!inFlight.isEmpty()) return wrote;
                var batch = queuedMove.rows();
                inFlight.add(dispatch(batch, positionsOf(batch), DeliveredRows.of(batch, sourceByChain), queuedMove.order(),
                        queuedMove.replies(), EngineError.KEY_MOVE_WRITE_UNCONFIRMED, queuedMove.waiting(), queuedMove.deletion()));
                queuedMove = null;
                return true;
            }
            String stream = nextDue(now);
            if (stream == null) {
                return wrote;
            }
            wrote = true;
            inFlight.add(dispatchQueuedStream(stream));
        }
        // A saturated in-flight set leaves the queues as they are, and once they are full the inbox too; Jet
        // backpressures upstream until reapSettled frees a slot on a later call.
        return wrote;
    }

    private InFlightBatch dispatchQueuedStream(String stream) {
        ArrayDeque<Queued> queue = queued.remove(stream);
        waitingSince.remove(stream);
        oldestQueuedCdcByStream.remove(stream);
        List<Envelope> batch = new ArrayList<>(queue.size());
        long firstOrder = queue.peek().order();
        var wait = newQueueWait();
        for (Queued row : queue) {
            batch.add(row.row());
            if (wait != null) wait.add(row.row(), row.queuedAtNanos());
        }
        queuedRows -= batch.size();
        // Tallied while the rows are still here and counted only once the write settles. Holding the
        // envelopes themselves until then would keep a batch's worth of rows alive for the length of a
        // write; this keeps one number per table and operation in it instead.
        var positions = positionsOf(batch);
        var delivered = DeliveredRows.of(batch, sourceByChain);
        return dispatch(batch, positions, delivered, firstOrder, List.of(),
                laneCoordination ? EngineError.KEY_MOVE_WRITE_UNCONFIRMED : EngineError.SINK_WRITE_UNCONFIRMED, wait, null);
    }

    private boolean canDispatchMove() {
        if (queued.isEmpty()) return true;
        if (queuedMove.replies().isEmpty()) return false;
        // The router has fenced all conflicting CDC writes. Snapshot and DDL rows still follow writer order.
        for (var buffer : queued.values()) {
            for (var entry : buffer) {
                if (entry.row().op() == Op.READ || entry.row().op() == Op.DDL) return false;
            }
        }
        return true;
    }

    /**
     * The first stream, in turn, whose rows are due: a full batch of them, or the oldest having waited as long
     * as a batch waits - no time at all, by default - or no room left to take in more, or the input over.
     */
    private String nextDue(long now) {
        boolean full = queuedRows >= maxBatchSize || queuedMove != null || queuedFence != null;
        for (Map.Entry<String, ArrayDeque<Queued>> stream : queued.entrySet()) {
            if (full || draining || maxWaitNanos == 0
                    || now - waitingSince.get(stream.getKey()) >= maxWaitNanos) {
                return stream.getKey();
            }
        }
        return null;
    }

    /**
     * Writes out everything still queued, however few rows and however recently they came, and reports done
     * once every write has settled. A write that settles at once lets the next go in the same call.
     */
    @Override
    public boolean complete() {
        draining = true;
        do {
            reapSettled();
        } while (writeWhatIsDue());
        reportWaiting();
        boolean done = inFlight.isEmpty() && queued.isEmpty() && queuedMove == null && queuedFence == null;
        if (done) flushCheckpoint(true);
        return done;
    }

    /**
     * Reaps settled writes while the inbox is idle. Jet calls this when there is no input to hand the
     * processor, which is the only call a streaming sink is guaranteed after its last batch: its source
     * never completes, so {@link #complete()} never runs, and a batch that fails may be the last one, so no
     * later {@link #process} arrives to reap it either. Left to those two, a failed write would sit
     * unsurfaced and the job would run on moving nothing - an error behind a healthy-looking state. Reaping
     * here surfaces it, and also lets a write that settles during a lull advance the sink-ack watermark
     * without waiting for the next batch.
     */
    @Override
    public boolean tryProcess() {
        reapSettled();
        // And hands over what has waited as long as a batch waits: nothing else would, while the inbox is idle.
        writeWhatIsDue();
        reportWaiting();
        return true;
    }

    /**
     * Reports what is waiting here: the rows taken in and not yet handed to the writer, by stream, and the rows
     * handed to it whose writes have not settled, by table.
     */
    private void reportWaiting() {
        Map<String, Long> queuedByStream = new LinkedHashMap<>();
        queued.forEach((stream, rows) -> queuedByStream.put(stream, (long) rows.size()));
        Map<String, Long> inFlightByTable = new LinkedHashMap<>();
        long oldestCdc = Long.MAX_VALUE;
        for (long eventMillis : oldestQueuedCdcByStream.values()) {
            oldestCdc = Math.min(oldestCdc, eventMillis);
        }
        for (InFlightBatch batch : inFlight) {
            if (!batch.future().isDone()) {
                oldestCdc = Math.min(oldestCdc, batch.delivered().oldestCdcTimestamp());
            }
            batch.delivered().rows().forEach((table, byOp) -> inFlightByTable.merge(
                    table, byOp.values().stream().mapToLong(Long::longValue).sum(), Long::sum));
        }
        if (queuedMove != null) {
            for (Envelope move : queuedMove.rows()) {
                queuedByStream.merge(move.src(), 1L, Long::sum);
                if (DeliveredRows.hasCdcTimestamp(move)) oldestCdc = Math.min(oldestCdc, move.ts());
            }
        }
        delivery.waiting(queuedByStream, inFlightByTable);
        delivery.oldestPendingCdc(oldestCdc == Long.MAX_VALUE ? 0 : oldestCdc);
    }

    /**
     * Takes in a bound that arrived with no edge attached to it, and never passes it on. The engine calls
     * this with the value combined across every input queue, which is the guarantee the frontier rests on
     * - a queue that has said nothing still holds it down - wherever every edge carries every chain.
     *
     * <p>Where an edge carries only some of the chains, that same combination never arrives at all for a
     * chain another edge does not carry, since that edge never says anything about it. A sink compiled with
     * the chains each edge carries therefore takes its bounds edge by edge instead, below, and passes over
     * this one.
     *
     * <p>Nothing is emitted from here. This is the end of the line for a bound, and anything emitted would
     * be offered to the target as a record. The engine forwards it by default, silently, which is why
     * saying otherwise is explicit.
     */
    @Override
    public boolean tryProcessWatermark(Watermark watermark) {
        if (frontier != null && edges == null) {
            take(watermark);
        }
        return true;
    }

    /** Holds {@code bound} until every row taken in before it has landed, then hands it over; see releaseHeld. */
    private void take(Watermark bound) {
        ArrayDeque<Held<Watermark>> held = heldBounds.computeIfAbsent(bound.key(), axis -> new ArrayDeque<>());
        // The newer bound on an axis subsumes an older one waiting for the same rows. One waiting for fewer
        // rows is kept: it goes as soon as those have landed, rather than waiting on rows taken in after it.
        // Snapshot delivery is a separate milestone even when a later bound covers the same rows.
        if (!held.isEmpty() && held.peekLast().before() == nextOrder
                && !isSnapshotBound(held.peekLast().value())) {
            held.pollLast();
        }
        held.add(new Held<>(nextOrder, bound));
        releaseHeld();
        reportTrailing();
    }

    /**
     * Hands the frontier every held word and bound whose rows have landed. The engine delivers a bound only
     * after the events beneath it, and a word travels behind the records it must not overtake, so each covers
     * exactly the rows taken in before it; once every one of those has landed, so has everything it speaks for.
     *
     * <p>Words go before bounds. Each axis advances through its newest due bound. Earlier snapshot bounds
     * also reach the acknowledgement so observers can record initial landing before the CDC boundary.
     */
    private void releaseHeld() {
        long landedBelow = firstUnlanded();
        while (!heldWords.isEmpty() && heldWords.peek().before() <= landedBelow) {
            List<ChainEntry> entries = new ArrayList<>();
            heldWords.poll().value().forEach((chain, position) -> entries.add(new ChainEntry(chain, position)));
            frontier.settled(entries, frontierAck);
        }
        for (ArrayDeque<Held<Watermark>> held : heldBounds.values()) {
            while (!held.isEmpty() && held.peek().before() <= landedBelow) {
                Watermark due = held.poll().value();
                if (isSnapshotBound(due) || held.isEmpty() || held.peek().before() > landedBelow) {
                    releaseBound(due);
                }
            }
        }
    }

    private void releaseBound(Watermark bound) {
        String chain = frontier.chainOf(bound);
        SourceOrder through = chain == null ? null : FrontierOrders.unpack(bound.timestamp());
        boolean snapshot = through != null && through.seq() == SourceOrder.SNAPSHOT_SEQ;
        if (snapshot) {
            notifySnapshotDelivered(chain, through);
        }
        frontier.bound(bound, frontierAck);
        // A writer can acknowledge coverage through a bound even when it received none of the chain's rows.
        if (snapshot) {
            ack.snapshotBounded(chain, through, new SinkAck.Output(clock.getAsLong(), settledRowTotal,
                    settledByteTotal, cdcDelivery.count(), cdcDelivery.totalMillis()));
        } else if (chain != null) {
            ack.bounded(chain, through);
        }
    }

    private void advanceAfterSnapshot(String chain, ChainPosition position) {
        SourceOrder order = position.order();
        if (order != null && order.seq() == SourceOrder.SNAPSHOT_SEQ) {
            notifySnapshotDelivered(chain, order);
        }
        ack.advance(chain, position);
    }

    private void notifySnapshotDelivered(String chain, SourceOrder order) {
        if (deliveredSnapshots.getOrDefault(chain, Long.MIN_VALUE) < order.epoch()) {
            notifyWriterSnapshotDelivered(chain);
            deliveredSnapshots.put(chain, order.epoch());
        }
        notifyReadyAssembledSnapshots();
    }

    private void notifyReadyAssembledSnapshots() {
        pendingAssembledSnapshots.entrySet().removeIf(output -> {
            if (!deliveredSnapshots.keySet().containsAll(output.getValue())) return false;
            notifyWriterSnapshotDelivered(output.getKey());
            return true;
        });
    }

    private void notifyWriterSnapshotDelivered(String stream) {
        try {
            writer.snapshotDelivered(stream);
        } catch (RuntimeException | Error failure) {
            recordWriterFailure(failure);
            throw failure;
        }
    }

    private boolean isSnapshotBound(Watermark bound) {
        return frontier.chainOf(bound) != null && FrontierOrders.unpack(bound.timestamp()).seq() == SourceOrder.SNAPSHOT_SEQ;
    }

    SinkProcessor withAssembledOutputs(Map<String, List<String>> assembledOutputs) {
        pendingAssembledSnapshots.putAll(assembledOutputs);
        return this;
    }

    SinkProcessor withCompletedSnapshotInputs(Set<String> completedInputs) {
        // Recovered inputs already satisfy the fan-in. A later bound can still carry a new epoch.
        completedInputs.forEach(stream -> deliveredSnapshots.putIfAbsent(stream, Long.MIN_VALUE));
        return this;
    }

    /** The number of the oldest row not yet landed - queued or being written - or the next number if none is. */
    private long firstUnlanded() {
        long first = queuedMove == null ? nextOrder : queuedMove.order();
        for (ArrayDeque<Queued> queue : queued.values()) {
            first = Math.min(first, queue.peek().order());
        }
        for (InFlightBatch batch : inFlight) {
            first = Math.min(first, batch.firstOrder());
        }
        return first;
    }

    /**
     * Takes in a bound that arrived on one edge, already combined across the queues of that edge. A sink
     * compiled with the chains each edge carries combines it here with what the other edges carrying the
     * same chain have promised, and takes the result once every one of them has spoken - the per-edge
     * counterpart of what the engine does across every edge, without waiting on an edge that never carries
     * the chain. Any other sink takes no notice: answering true is what lets the engine combine it and
     * deliver the combined value to the variant above.
     */
    @Override
    public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
        if (frontier != null && edges != null) {
            edges.observe(ordinal, watermark.key(), watermark.timestamp())
                    .ifPresent(combined -> take(new Watermark(combined, watermark.key())));
        }
        return true;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        NodeMinuteTimer measured = acknowledgementTiming.get();
        if (measured != null) measured.stop();
        delivery.oldestPendingCdc(0);
        try {
            if (ack != null) closeStep("SinkAck.flushOnClose", ack::flushOnClose);
        } finally {
            closeStep("SinkWriter.close", writer::close);
        }
    }

    private void closeStep(String operation, Runnable close) {
        StopWaitLog.around(closeSite == null ? null : closeSite.at(operation), close);
    }

    /** Removes every settled write, surfacing the cause of a failed one so it fails the job. */
    private void reapSettled() {
        inFlight.removeIf(batch -> {
            if (!batch.future().isDone()) {
                return false;
            }
            SettledWrite settled;
            boolean confirmed = false;
            try {
                settled = settle(batch.future());
                batch.requireConfirmation(settled.result());
                confirmed = true;
                observeWrite(batch.stamp(), batch.delivered().rowCount(), true);
                if (!batch.replies().isEmpty()) laneAcknowledgments.accept(batch.replies());
            } catch (RuntimeException | Error failure) {
                if (!confirmed) observeWrite(batch.stamp(), batch.delivered().rowCount(), false);
                // Recorded here, synchronously, before this rethrow ever reaches Jet's own tasklet
                // machinery: once the job's terminal result is durable Jet can no longer hand back this
                // exact cause (see JobFailureRegistry), so the last point this processor still holds the
                // real, unwrapped cause is the only reliable place to keep it.
                recordWriterFailure(failure);
                throw failure;
            }
            if (frontier != null) {
                frontier.settled(batch.positions(), frontierAck);
            }
            // Counted here and nowhere earlier: this is the first line after the write is known to have
            // succeeded, which is the boundary the count is defined at. A row counted on hand-off would be
            // counted again when a failed write was retried, and would already have been counted for a
            // write that never succeeded at all.
            batch.delivered().foldInto(deliveredByTableAndOp, settledBytes, newestSettledEventTime, lastIncrementalBySource);
            settledRowTotal += batch.delivered().outputRows();
            settledByteTotal += batch.delivered().outputBytes();
            // Measured against the clock at this line and no earlier one: a row's delivery is how long it
            // was from the source's stamp until its write was known to have succeeded, and the wait in
            // this processor's queue and in flight at the target is part of that, not noise around it.
            long settledAt = clock.getAsLong();
            batch.delivered().foldDurationsInto(settledDurations, settledAt);
            cdcDelivery = batch.delivered().addCdcDurations(cdcDelivery, settled.acknowledgedAtMillis());
            reportDelivered(batch.delivered().tables());
            return true;
        });
        if (frontier != null) {
            releaseHeld();
            flushCheckpoint(false);
            reportTrailing();
        }
    }

    private void flushCheckpoint(boolean complete) {
        if (ack == null) return;
        try {
            ack.flush(complete);
        } catch (RuntimeException | Error failure) {
            if (failureRegistry != null) failureRegistry.record(new FailureFact(failure));
            throw failure;
        }
    }

    private void recordWriterFailure(Throwable failure) {
        if (failureRegistry == null) {
            return;
        }
        io.tapstate.core.common.FailureFact fact;
        try {
            fact = writer.failureFact(failure);
            if (fact.cause() != failure) throw new IllegalArgumentException("failure owner changed the cause");
        } catch (RuntimeException | LinkageError unavailable) {
            fact = io.tapstate.core.common.FailureFact.unavailable(failure);
        }
        failureRegistry.record(fact);
    }

    /**
     * Takes a reading of how far the frontier trails its bounds. Taken both here and where a bound arrives,
     * because either one alone goes quiet in the case that matters: a chain starved of positions to advance
     * to has nothing settling, and a chain whose last batch settles into a lull gets no further bound. Left
     * to one of them the last reading before the stall would stand as the current one for as long as the
     * stall lasts, which reads as a healthy distance rather than a stalled measurement.
     */
    private void reportTrailing() {
        gauge.trailing(frontier.gaps());
        gauge.pinned(frontier.stalls());
    }

    /**
     * Hands out what has settled so far, every reading from the one set of totals this processor keeps.
     *
     * <p>{@code touched} names the tables the batch that just settled held rows of, and the distributions
     * handed over are theirs alone. Every other table's is the one already published and has not moved;
     * assembling all of them would build a boxed list per table on every settle — fifty of them for a
     * batch that touched one, a few hundred times a second.
     */
    private void reportDelivered(Set<String> touched) {
        if (deliveredByTableAndOp.isEmpty()) {
            return;
        }
        delivery.delivered(deliveredByTableAndOp);
        delivery.carried(settledBytes);
        delivery.reached(newestSettledEventTime);
        if (!lastIncrementalBySource.isEmpty()) {
            delivery.incrementalReached(lastIncrementalBySource);
        }
        Map<String, HistogramValue> durations = new LinkedHashMap<>();
        for (String table : touched) {
            DurationTotals totals = settledDurations.get(table);
            if (totals != null) {
                durations.put(table, totals.value());
            }
        }
        delivery.took(durations);
        delivery.cdcDelivered(cdcDelivery);
        // Keep the starting point alongside every delivery report.
        delivery.countingSince(countingSince);
    }

    /** What this batch contributes to the frontier, empty when no frontier is tracked. */
    private List<ChainEntry> positionsOf(List<Envelope> batch) {
        return frontier == null ? List.of() : frontier.positions(batch);
    }

    /**
     * The write that settles this batch. A batch always holds a row: words about chains wait apart from the
     * rows rather than riding in a batch, so an external target is never handed an empty call for one.
     */
    private InFlightBatch dispatch(List<Envelope> batch, List<ChainEntry> positions, DeliveredRows delivered,
            long firstOrder, List<SinkLaneAcks.Ticket> replies, EngineError receiptError, QueueWait wait,
            NestDeleteWrite deletion) {
        NodeMinuteTimer measured = acknowledgementTiming.get();
        long dispatchedMillis = wait == null || wait.count == 0 ? 0 : clock.getAsLong();
        long dispatchedNanos = measured == null ? 0 : nanoClock.getAsLong();
        var stamp = measured == null || delivered.rowCount() == 0 ? null : new WriteStamp(dispatchedNanos, measured);
        CompletableFuture<SettledWrite> settlement;
        if (stamp != null) nodeObservedWrites.incrementAndGet();
        boolean submitted = false;
        try {
            var response = (deletion == null ? writer.write(batch) : guardedDelete(deletion)).toCompletableFuture();
            settlement = stamp == null ? response.thenApply(result -> new SettledWrite(result, clock.getAsLong()))
                    : response.whenComplete((result, failure) -> markCompletion(stamp))
                            .thenApply(result -> new SettledWrite(result, stamp.completedMillis));
            submitted = true;
        } finally {
            if (!submitted && stamp != null) {
                markCompletion(stamp);
                observeWrite(stamp, delivered.rowCount(), false);
            }
            if (measured != null && wait != null && wait.count > 0) {
                measured.recordQueue(dispatchedMillis, wait.count, wait.sumAt(dispatchedNanos));
            }
        }
        return new InFlightBatch(settlement, positions, delivered, firstOrder, replies, receiptError, stamp);
    }

    private HazelcastInstance deleteMember;

    private java.util.concurrent.CompletionStage<WriteResult> guardedDelete(NestDeleteWrite deletion) {
        if (!(writer instanceof io.tapstate.spi.sink.internal.NestDeleteWriter guarded) || deleteMember == null) {
            return java.util.concurrent.CompletableFuture.failedFuture(new TapstateException(
                    io.tapstate.runtime.engine.nest.NestError.ROOT_DELETE_UNPROVEN,
                    Map.of("node", writerOf), null));
        }
        var namespace = deletion.namespace();
        var store = OperatorMapBindings.resolve(deleteMember, true).nest(namespace, null);
        return guarded.deleteNestRoot(deletion.row(), deletion.replay(), deletion.ownerFields(),
                new io.tapstate.spi.sink.internal.NestDeleteWriter.Receipt() {
                    @Override public java.util.Optional<byte[]> load(String node) {
                        return store.load(namespace, io.tapstate.core.common.NestDeleteReceiptKey.of(deletion.root(), node));
                    }
                    @Override public void save(String node, byte[] bytes) {
                        store.save(namespace, io.tapstate.core.common.NestDeleteReceiptKey.of(deletion.root(), node), bytes);
                    }
                });
    }

    private void markCompletion(WriteStamp stamp) {
        stamp.completedNanos = nanoClock.getAsLong();
        stamp.completedMillis = clock.getAsLong();
    }

    private void observeWrite(WriteStamp stamp, int rows, boolean acknowledged) {
        if (stamp != null && !stamp.observed) {
            stamp.observed = true;
            stamp.timer.finishAt(stamp.startedNanos, stamp.completedNanos, stamp.completedMillis,
                    acknowledged, rows, acknowledged ? rows : 0);
            nodeObservedWrites.decrementAndGet();
        }
    }

    private boolean measuresQueue() {
        return acknowledgementTiming.get() != null && NodeMetricReads.Mode.ACK.measuresWait();
    }

    private QueueWait newQueueWait() {
        return measuresQueue() ? new QueueWait() : null;
    }

    /** Preserves each queue entry's contribution without retaining the rows after dispatch. */
    private static final class QueueWait {
        private long firstNanos;
        private long offsets;
        private int count;

        private void add(Envelope row, long queuedAtNanos) {
            if (row.op() == Op.DDL) return;
            if (count == 0) firstNanos = queuedAtNanos;
            count++;
            offsets += queuedAtNanos - firstNanos;
        }

        private long sumAt(long dispatchNanos) {
            return Math.max(0, count * (dispatchNanos - firstNanos) - offsets);
        }
    }

    /** The callback fills the clock readings before the dependent future can settle. */
    private static final class WriteStamp {
        private final long startedNanos;
        private final NodeMinuteTimer timer;
        private long completedNanos;
        private long completedMillis;
        // Only the processor validates and records a settled receipt, even if a failed one is read again.
        private boolean observed;

        private WriteStamp(long startedNanos, NodeMinuteTimer timer) {
            this.startedNanos = startedNanos;
            this.timer = timer;
        }
    }

    /**
     * Settles one completed write. A failed write is a user-diagnosable delivery error the writer
     * already raised (coded, for a real connector); the cause is rethrown as-is so it fails the job
     * unwrapped rather than buried in a {@link CompletionException}.
     */
    private static SettledWrite settle(CompletableFuture<SettledWrite> future) {
        try {
            return future.join();
        } catch (CompletionException wrapper) {
            Throwable cause = wrapper.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw wrapper;
        }
    }

    private record SettledWrite(WriteResult result, long acknowledgedAtMillis) {
    }

    /**
     * One outstanding write, what its batch contributes to the frontier, what it delivers, and the number of its
     * first row - the lowest in it, since a stream's rows go in the order they were taken in.
     */
    private record InFlightBatch(CompletableFuture<SettledWrite> future, List<ChainEntry> positions,
            DeliveredRows delivered, long firstOrder, List<SinkLaneAcks.Ticket> replies, EngineError receiptError,
            WriteStamp stamp) {
        void requireConfirmation(WriteResult receipt) {
            int expected = delivered.rowCount();
            long accepted = receipt == null ? 0L : receipt.acknowledgedRows();
            if (expected > 0 && accepted != expected) {
                throw new TapstateException(receiptError, Map.of("expected", expected, "accepted", accepted), null);
            }
        }
    }

    /** A row taken in and not yet handed to the writer, with the number it was taken in under. */
    private record Queued(long order, Envelope row, long queuedAtNanos) {
    }

    /** A word or a bound held until every row numbered below {@code before} has landed. */
    private record Held<T>(long before, T value) {
    }

    /**
     * What one batch would add to the delivery totals once it settles: how many rows of each table and
     * operation it holds, and the newest event time among them per table. Taken when the batch is formed
     * and applied when the write succeeds, so nothing here depends on the envelopes still being reachable.
     */
    private record DeliveredRows(Map<String, Map<String, Long>> rows, Map<String, Long> bytes,
            Map<String, Long> newestEventTime, Map<String, List<Long>> eventTimes, List<Long> cdcTimes,
            int rowCount, long oldestCdcTimestamp, int outputRows, long outputBytes,
            Map<String, Long> lastIncrementalBySource) {

        /** The tables this batch settled rows of, which are the ones whose readings have moved. */
        Set<String> tables() {
            return rows.keySet();
        }

        static DeliveredRows of(List<Envelope> batch, Map<String, String> sourceByChain) {
            Map<String, Map<String, Long>> rows = new LinkedHashMap<>();
            Map<String, Long> bytes = new LinkedHashMap<>();
            Map<String, Long> newest = new LinkedHashMap<>();
            Map<String, List<Long>> stamps = new LinkedHashMap<>();
            Map<String, Long> lastIncremental = new LinkedHashMap<>();
            List<Long> cdcTimes = new ArrayList<>();
            int rowCount = 0;
            long oldestCdcTimestamp = Long.MAX_VALUE;
            long outputBytes = 0;
            for (Envelope event : batch) {
                if (event.op() != Op.DDL) {
                    rowCount++;
                }
                rows.computeIfAbsent(event.src(), table -> new LinkedHashMap<>())
                        .merge(event.op().symbol(), 1L, Long::sum);
                // Weighed while the batch still holds the envelopes, alongside the count, so that what
                // settles later adds a figure taken from the rows themselves rather than from whatever
                // is still reachable by then.
                long size = PayloadBytes.of(event);
                bytes.merge(event.src(), size, Long::sum);
                outputBytes += size;
                newest.merge(event.src(), event.ts(), Math::max);
                // Every row's stamp, not only the newest: a delivery time is measured per row when the
                // write settles, and a batch that kept only its newest stamp would report the whole batch
                // as fast as its freshest row.
                stamps.computeIfAbsent(event.src(), table -> new ArrayList<>()).add(event.ts());
                if (hasCdcTimestamp(event)) {
                    cdcTimes.add(event.ts());
                    oldestCdcTimestamp = Math.min(oldestCdcTimestamp, event.ts());
                }
                recordIncrementalEventTime(event, sourceByChain, lastIncremental);
            }
            return new DeliveredRows(rows, bytes, newest, stamps, cdcTimes, rowCount, oldestCdcTimestamp,
                    batch.size(), outputBytes, lastIncremental);
        }

        private static void recordIncrementalEventTime(Envelope event, Map<String, String> sourceByChain,
                Map<String, Long> lastIncremental) {
            if (sourceByChain.isEmpty() || event.ts() <= 0 || event.op() == Op.READ || event.op() == Op.DDL) {
                return;
            }
            if (!event.positions().isEmpty()) {
                for (Map.Entry<String, ChainPosition> entry : event.positions().entrySet()) {
                    ChainPosition position = entry.getValue();
                    if (position != null && position.order() != null && position.order().seq() >= 0) {
                        String binding = sourceByChain.get(entry.getKey());
                        if (binding != null) {
                            lastIncremental.merge(binding, event.ts(), Math::max);
                        }
                    }
                }
                return;
            }
            String binding = sourceByChain.get(event.src());
            if (binding != null) {
                lastIncremental.merge(binding, event.ts(), Math::max);
            }
        }

        private static boolean hasCdcTimestamp(Envelope event) {
            if (event.ts() <= 0 || event.op() == Op.READ || event.op() == Op.DDL || event.positions().size() != 1) {
                return false;
            }
            // A transform can change the operation. The single input position keeps its source order.
            SourceOrder order = event.positions().values().iterator().next().order();
            return order != null && order.seq() >= 0;
        }

        void foldInto(Map<String, Map<String, Long>> totals, Map<String, Long> bytesByTable,
                Map<String, Long> newestByTable, Map<String, Long> incrementalBySource) {
            rows.forEach((table, byOp) -> byOp.forEach((op, count) ->
                    totals.computeIfAbsent(table, ignored -> new LinkedHashMap<>())
                            .merge(op, count, Long::sum)));
            bytes.forEach((table, size) -> bytesByTable.merge(table, size, Long::sum));
            newestEventTime.forEach((table, ts) -> newestByTable.merge(table, ts, Math::max));
            lastIncrementalBySource.forEach((binding, ts) -> incrementalBySource.merge(binding, ts, Math::max));
        }

        CdcDeliveryTotals addCdcDurations(CdcDeliveryTotals previous, long settledAtMillis) {
            long count = previous.count();
            long total = previous.totalMillis();
            for (long stamp : cdcTimes) {
                if (stamp <= settledAtMillis) {
                    count++;
                    total += settledAtMillis - stamp;
                }
            }
            return new CdcDeliveryTotals(count, total);
        }

        /** Buckets every row's age at {@code settledAtMillis} into its table's running distribution. */
        void foldDurationsInto(Map<String, DurationTotals> totals, long settledAtMillis) {
            eventTimes.forEach((table, stamps) -> {
                DurationTotals running = totals.computeIfAbsent(table, ignored -> new DurationTotals());
                for (long stamp : stamps) {
                    running.add(settledAtMillis - stamp);
                }
            });
        }
    }

    /**
     * One table's running distribution of delivery times: how many rows, their total in milliseconds, and
     * one count per registered bucket. Milliseconds are kept as a whole number so the sum never drifts by
     * rounding; the value handed out converts once.
     */
    private static final class DurationTotals {

        private static final HistogramBounds BOUNDS = HistogramBounds.RECORD_DELIVERY_DURATION;

        private long count;
        private long sumMillis;
        private final long[] buckets = new long[BOUNDS.buckets()];

        /**
         * Counts one row that took {@code millis}. A source clock ahead of ours reads as nought rather than
         * as a negative time: an age below zero is not a state a delivery can be in, and it would land in
         * no bucket at all.
         */
        void add(long millis) {
            long age = Math.max(0L, millis);
            count++;
            sumMillis += age;
            buckets[bucketOf(age / 1000.0)]++;
        }

        /** The first bucket whose upper bound the value does not exceed; the last bucket for everything above. */
        private static int bucketOf(double seconds) {
            List<Double> bounds = BOUNDS.bounds();
            for (int index = 0; index < bounds.size(); index++) {
                if (seconds <= bounds.get(index)) {
                    return index;
                }
            }
            return bounds.size();
        }

        HistogramValue value() {
            List<Long> counts = new ArrayList<>(buckets.length);
            for (long bucket : buckets) {
                counts.add(bucket);
            }
            return BOUNDS.value(count, sumMillis / 1000.0, counts);
        }
    }

    /**
     * Resolves the sink-ack member-side, then supplies the ack-bound sink processors. The factory travels
     * serialized; only on the member - where {@link ProcessorSupplier#init} hands it the running instance -
     * is the durable store resolved and the ack bound. The writer is likewise opened per processor on the
     * member, so nothing but serializable coordinates crosses the wire.
     */
    private static final class AckSinkSupplier implements ProcessorSupplier {

        private final SupplierEx<? extends SinkWriter> writerFactory;
        private final SinkAckFactory sinkAckFactory;
        private final SupplierEx<SinkFrontier> frontierFactory;
        private final SupplierEx<LevelBounds> edgesFactory;
        private final String vertexName;
        private final boolean totalOne;
        private final int maxRecords;
        private final long maxWaitMillis;
        private final Map<String, List<String>> assembledOutputs;
        private final Map<String, SinkTarget> writeTargets;
        private final boolean laneCoordination;
        private final Map<String, String> sourceByChain;
        private transient SinkAck sinkAck;
        private transient int memberIndex;
        private transient Set<String> completedSnapshotInputs;

        AckSinkSupplier(SupplierEx<? extends SinkWriter> writerFactory,
                SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
                SupplierEx<LevelBounds> edgesFactory, String vertexName, boolean totalOne,
                int maxRecords, long maxWaitMillis, Map<String, List<String>> assembledOutputs,
                Map<String, SinkTarget> writeTargets) {
            this(writerFactory, sinkAckFactory, frontierFactory, edgesFactory, vertexName, totalOne,
                    maxRecords, maxWaitMillis, assembledOutputs, writeTargets, false, Map.of());
        }

        AckSinkSupplier(SupplierEx<? extends SinkWriter> writerFactory,
                SinkAckFactory sinkAckFactory, SupplierEx<SinkFrontier> frontierFactory,
                SupplierEx<LevelBounds> edgesFactory, String vertexName, boolean totalOne,
                int maxRecords, long maxWaitMillis, Map<String, List<String>> assembledOutputs,
                Map<String, SinkTarget> writeTargets, boolean laneCoordination, Map<String, String> sourceByChain) {
            this.writeTargets = Map.copyOf(writeTargets);
            this.laneCoordination = laneCoordination;
            this.sourceByChain = sourceByChain == null ? Map.of() : Map.copyOf(sourceByChain);
            this.writerFactory = writerFactory;
            this.sinkAckFactory = sinkAckFactory;
            this.frontierFactory = frontierFactory;
            this.edgesFactory = edgesFactory;
            this.vertexName = vertexName;
            this.totalOne = totalOne;
            this.maxRecords = maxRecords;
            this.maxWaitMillis = maxWaitMillis;
            this.assembledOutputs = assembledOutputs;
        }

        @Override
        public void init(Context context) {
            memberIndex=context.memberIndex();
            HazelcastInstance member = context.hazelcastInstance();
            sinkAck = sinkAckFactory==null?null:sinkAckFactory.resolve(member);
            completedSnapshotInputs = Set.of();
            if (sinkAckFactory != null && !assembledOutputs.isEmpty()) {
                var streams = new java.util.LinkedHashSet<String>();
                assembledOutputs.values().forEach(streams::addAll);
                completedSnapshotInputs = sinkAckFactory.completedSnapshotInputs(member, streams);
            }
        }

        @Override
        public Collection<? extends Processor> get(int count) {
            // A gauge per processor, not one shared: the handles it keeps belong to the sink that took the
            // reading, and a shared one would have each sink's readings land under the other's.
            IndexedSinkWriterFactory.Opening opening = writerFactory instanceof IndexedSinkWriterFactory indexed
                    ? indexed.opening() : (member, local) -> writerFactory.get();
            return openedTogether(count, opening, totalOne ? 0 : memberIndex,
                    writer -> {
                var processor = new SinkProcessor(writer, sinkAck, frontierFactory.get(),
                    DEFAULT_MAX_IN_FLIGHT, maxRecords, new JetFrontierGauge(),
                    new JetDeliveryGauge(), System::currentTimeMillis, vertexName, totalOne,
                    edgesFactory == null ? null : edgesFactory.get(), maxWaitMillis, System::nanoTime)
                    .withAssembledOutputs(assembledOutputs)
                    .withCompletedSnapshotInputs(completedSnapshotInputs)
                    .withSourceByChain(sourceByChain);
                if (totalOne) processor.withSerialMatchFields(vertexName, writeTargets);
                else processor.withNativeTargets(writeTargets);
                return laneCoordination ? processor.withLaneCoordination() : processor;
            });
        }
    }

    /**
     * {@code count} processors, each with a writer of its own, made together or not at all: a writer that fails
     * to open fails the lot, and every writer already opened for it is closed first. The engine only ever closes
     * processors it was handed, and these never would be - so each connector one of them opened would stay open,
     * and a retry would open as many again beside it. None of them has written anything: a processor writes only
     * once the engine runs it.
     */
    private static SinkWriter openWriter(SupplierEx<? extends SinkWriter> factory,int memberIndex,int localIndex) throws Exception {
        SinkWriter writer = factory instanceof IndexedSinkWriterFactory indexed?indexed.forWriter(memberIndex,localIndex):factory.get();
        // Every writer a sink runs is opened here, so this is the one place a row is cleared of product
        // bookkeeping before it reaches a target. A factory that opts its target out of delivered markers
        // says so; every other target receives them.
        boolean deliver = !(factory instanceof StripsInternalFields);
        return ServedRows.over(writer, deliver);
    }

    private static List<Processor> openedTogether(int count, IndexedSinkWriterFactory.Opening opening, int member,
            java.util.function.Function<SinkWriter, SinkProcessor> processor) {
        List<Processor> processors = new ArrayList<>(count);
        var remaining = new ArrayDeque<SinkWriter>();
        try {
            if (count == 0) return processors;
            processors.add(processor(opening.open(member, 0), processor));
            if (count == 1) return processors;
            int parallelism = Math.min(2, Math.max(1, opening.maximumConcurrentRemainingOpens()));
            if (parallelism == 1) {
                for (int i = 1; i < count; i++) processors.add(processor(opening.open(member, i), processor));
            } else {
                remaining.addAll(ParallelSinkOpenings.open(1, count - 1, Math.min(parallelism, count - 1),
                        index -> opening.open(member, index)));
                while (!remaining.isEmpty()) processors.add(processor(remaining.removeFirst(), processor));
            }
        } catch (Throwable failure) {
            for (Processor opened : processors) {
                try { opened.close(); } catch (Throwable closing) { if (closing != failure) failure.addSuppressed(closing); }
            }
            for (var writer : remaining) ParallelSinkOpenings.close(writer, failure);
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            if (failure instanceof Exception exception) throw com.hazelcast.internal.util.ExceptionUtil.sneakyThrow(exception);
            if (failure instanceof Error error) throw error;
            throw new IllegalStateException("unexpected processor construction failure", failure);
        }
        return processors;
    }

    private static SinkProcessor processor(SinkWriter writer,
            java.util.function.Function<SinkWriter, SinkProcessor> factory) {
        try { return factory.apply(writer); }
        catch (Throwable failure) { ParallelSinkOpenings.close(writer, failure); throw failure; }
    }
}
