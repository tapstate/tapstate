package io.tapstate.runtime.srs;

import io.tapstate.runtime.engine.StageTimer;
import com.hazelcast.config.RingbufferStoreConfig;
import com.hazelcast.function.SupplierEx;
import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.ringbuffer.Ringbuffer;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.AwaitedLoad;
import io.tapstate.core.lifecycle.HoldsChangesForLoads;
import io.tapstate.core.lifecycle.LoadLandings;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.spi.store.SrsLogStore;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongConsumer;

/**
 * The core-API self-built source for one table: a Jet processor with no inbound edge that drains this
 * pipeline's member-local hand-off and, when configured with a ring tail, follows the shared ring in sequence
 * order. Ring changes are projected to the {@link Envelope} currency here because the engine's DAG builder
 * speaks in processor suppliers and the source position must enter the envelope at the source. The ring-backed
 * path is the core-API sibling of {@link SrsRingSource}, the pipeline-API stream source over raw items.
 *
 * <p>Snapshot rows and cdc changes flow through this one ordered source: the rows a member-side
 * {@link SnapshotBuffer} holds for this pipeline and ring are emitted ahead of any cdc change off the ring,
 * so the older snapshot value can never land at the sink after a newer change of the same key. A member with
 * no buffer bound, or this pipeline and ring with none buffered, is a pure ring tail.
 *
 * <p><strong>The buffer is looked at on every pass, not once at init.</strong> It is not only a snapshot
 * seed: a tail running with the shared ring switched off has no ring anyone fills, so every change it
 * captures reaches the sink through here, for as long as the pipeline runs. Draining once delivers whatever
 * happened to be buffered when the job started and strands the rest in a member-local queue nothing reads
 * again -- with the job still running, nothing thrown, and the tail reporting healthy.
 *
 * <p><strong>A declared load arrives while this runs, and until all of it has, the ring waits.</strong> The
 * capture reads an initial load into the buffer a few thousand rows at a time, as fast as this source takes
 * them, so for most of a large load the buffer is empty and more is still coming. An empty buffer therefore
 * says nothing about whether the load is over; the declaration does. Until the load has been handed over in
 * full this source neither reads the ring nor promises the load's bound, and a source that finds part of the
 * load already taken by an instance before it -- a job restarted mid-load -- never promises it at all.
 *
 * <p><strong>Where a sink spreads loads over several writers, changes also wait for the loads to land.</strong>
 * Such a sink hands a load row to whichever writer has room and a change to the writer its key belongs to, so
 * a change leaving here could overtake a load row of the same key still being written elsewhere. Given the
 * loads it could overtake, this source holds its changes -- and every bound past its own load -- until each has
 * landed at those writers, as the pipeline's durable record shows it.
 *
 * <p>Non-cooperative, exactly as Jet's own SourceBuilder-built source is: it runs on its own thread and backs
 * off between empty fills, so an idle input never spins a shared cooperative thread. It is not fault-tolerant -
 * it keeps no snapshot and a ring read position never enters Jet state. Durable shared capture instead
 * replays the retained log after this source's separately confirmed position on restart. A configured ring,
 * log and read-cursor sink are resolved on the
 * member the processor runs on, so nothing but serializable coordinates crosses the wire.
 */
public final class SrsSourceProcessor extends AbstractProcessor implements Staged, HoldsChangesForLoads, SourceKeyMovePreflight, DynamicMetricsProvider {

    @Override
    public Stage stage() {
        return Stage.SOURCE;
    }


    /**
     * How often a source holding its changes looks at whether the loads they wait for have landed. Each look is
     * a read of the durable record, and a load lands once, so a change waits at most this much longer than it
     * has to rather than the record being read on every pass.
     */
    private static final long LOOK_INTERVAL_NANOS = 500_000_000L;

    private final String pipelineId;
    private final String ringName;
    private final String src;
    private final long epoch;
    private final SourceBoundStamp stamp;
    private final RingTail ringTail;
    private final SourceChangeGuard.Factory changeGuardFactory;
    private SourceChangeGuard changeGuard;
    private SourceKeyMovePreflight.Check preflight;
    private SourceKeyMovePreflight.Check sourceImages;
    private SourceKeyMovePreflight.PreparedRows preparedRows;
    private Object pendingEmission;
    private boolean copyDeltaAllowed;

    @Override public void withKeyMovePreflight(SourceKeyMovePreflight.Check check) {
        preflight = Objects.requireNonNull(check);
        sourceImages = check.sourceImages();
        if (check instanceof SourceKeyMovePreflight.PreparedRows rows) preparedRows = rows;
        if (ringTail != null && ringTail.copyDeltaKey() != null) {
            copyDeltaAllowed = check.permitsKeyOnlyUpdate(src, ringTail.copyDeltaKey());
        }
    }
    @Override
    public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        if (preflight instanceof DynamicMetricsProvider provider) provider.provideDynamicMetrics(descriptor, context);
        publishedTimer.get().collectSource(descriptor, context);
        SrsStoreStats stats = storeStats;
        if (stats != null) stats.collect(ringName, descriptor, context);
    }

    private int admittedRows;
    private final boolean bounded;
    // The most changes one pass reads from the ring and sends on before yielding: the batch the source's author
    // asked for, which is how many rows it hands on at a time - never how many the connector fetches.
    private final int readBatch;
    private final ArrayDeque<Envelope> pending = new ArrayDeque<>();
    private SnapshotBuffer buffered;
    private SrsRingbuffer ring;
    private SrsLogStore log;
    private ChainPosition confirmed;
    private Long recoveryAfter;
    private LongConsumer cursor;
    private SrsRingReader reader;
    private SrsEventModelVerifier modelVerifier = SrsEventModelVerifier.NONE;
    // When this run of refusals began, so the bound below measures the stretch the cluster has been
    // saying no rather than one attempt. Armed on the first refusal; an answer clears it, because a
    // later refusal is a new stretch and not a continuation of one the cluster already came back from.
    private boolean refused;
    private long refusedSinceNanos;
    private SourceOrder read;
    private Watermark unannounced;
    private int directRowsSinceBound;
    private long announced;
    // Whether anything has been announced at all, kept apart from the value rather than encoded in it. The
    // lowest long is a real bound - it is what the reserved snapshot position packs to under some stampings
    // - and a sentinel that a real value can equal is a first bound silently swallowed.
    private boolean announcedAny;
    // Whether this source still owes the bound covering the snapshot rows it was seeded with.
    private boolean snapshotBoundDue;
    // Whether a load declared for this ring is still arriving. While it is, the ring is not read and the
    // load's bound is not promised: a change read ahead of a snapshot row of the same key would be overwritten
    // by the older value, and a bound promised before the last row is a table recorded as written short.
    private boolean awaitingSnapshot;
    // Whether this instance saw the declared load from its first row. One that starts after an earlier
    // instance has already taken some of it -- a job restarted mid-load -- cannot vouch for the rows that
    // instance took and never emitted, so it promises nothing about the load and leaves the table owed.
    private boolean vouchesForSnapshot = true;
    private String initialMode = "UNPROVEN";
    private SourceInitialLoadObserver initialObserver;
    private java.util.function.Predicate<java.time.Instant> onChangeStreamReady;
    private java.time.Instant changeStreamReadyAt;
    private long nextChangeStreamReadyNanos;
    private long observedJob, observedExecution;
    private int observedIndex;
    private boolean completedInput;
    // What this source's changes wait for, when a sink it reaches spreads loads over several writers, and where
    // those loads stand; null for a source whose changes leave as soon as they are read.
    private List<AwaitedLoad> awaited;
    private LoadLandings landings;
    // Whether changes are still being held for the gate. It opens once and stays open: a load that has landed
    // does not stop having landed.
    private boolean holding;
    // The first change handed over while the gate is shut, and everything handed over behind it, in order.
    private final ArrayDeque<Envelope> held = new ArrayDeque<>();
    private long nextLookNanos;

    private SrsSourceProcessor(String pipelineId, String ringName, String src, long epoch,
            SourceBoundStamp stamp, RingTail ringTail, int readBatch, boolean bounded, SourceChangeGuard.Factory guard) {
        this.changeGuardFactory = guard;
        this.pipelineId = pipelineId;
        this.ringName = ringName;
        this.src = src;
        this.epoch = epoch;
        this.stamp = stamp;
        this.ringTail = ringTail;
        this.copyDeltaAllowed = ringTail != null && ringTail.copyDeltaKey() != null;
        this.bounded = bounded;
        this.readBatch = readBatch;
    }

    // Times each read of the ring that produced something, which is this stage's unit of work.
    private StageTimer timer = StageTimer.none(Stage.SOURCE);
    // Publish once to the metrics thread while keeping reads on the processor thread local.
    private final java.util.concurrent.atomic.AtomicReference<StageTimer> publishedTimer =
            new java.util.concurrent.atomic.AtomicReference<>(timer);
    private SourceArrivals arrivals = SourceArrivals.of(null);
    // This member's counts for the store behind the ring, read on the metrics thread; null without a store.
    private volatile SrsStoreStats storeStats;
    private java.util.function.Consumer<Throwable> failures;

    @Override
    public void holdChangesUntil(List<AwaitedLoad> awaited, LoadLandings landings) {
        this.awaited = List.copyOf(awaited);
        this.landings = Objects.requireNonNull(landings, "landings");
    }

    @Override
    protected void init(Context context) {
        failures = null;
        var member = context.hazelcastInstance();
        if (member != null) {
            Object recorder = member.getUserContext().get(io.tapstate.core.lifecycle.ExecutionFailureRecorder.USER_CONTEXT_KEY);
            if (recorder instanceof io.tapstate.core.lifecycle.ExecutionFailureRecorder bound) {
                var jobConfig = context.jobConfig();
                if (jobConfig != null) failures = bound.forProcessor(jobConfig.getName(), context.jobId(), context.executionId(),
                        jobConfig.getArgument(io.tapstate.core.lifecycle.ExecutionFailureRecorder.EXECUTION_IDENTITY_ARGUMENT));
            }
        }
        try {
            if (changeGuardFactory != null) changeGuard = changeGuardFactory.open(context, preflight);
            initialize(context);
        } catch (RuntimeException | Error failure) {
            if (failures != null) failures.accept(failure);
            throw failure;
        }
    }

    private void initialize(Context context) {
        this.timer = StageTimer.of(stage(), context).withSourceObservation(context);
        publishedTimer.set(timer);
        this.arrivals = SourceArrivals.of(context);
        // Take what the capture side has already buffered for this ring before opening the ring reader, so
        // the source emits every snapshot row (op r, no source position) ahead of the first cdc change -- the
        // ordering that keeps a stale snapshot from landing at the sink after a newer change of the same key.
        // A member with no buffer bound, or a ring with none buffered, takes nothing here and is a pure ring
        // tail. Rows are preserved as-is: a null source position is what the sink-ack watermark skips.
        // A buffer-only source deliberately stops here: the ring name is its private hand-off coordinate,
        // not permission to open the shared ring or publish a consumer cursor into its mining chain.
        //
        // The reference is kept, not just read: the buffer is looked at again on every pass, because a tail
        // with the shared ring switched off never stops appending to it.
        Object bound = context.hazelcastInstance().getUserContext().get(SnapshotBuffer.USER_CONTEXT_KEY);
        buffered = bound instanceof SnapshotBuffer resolved ? resolved : null;
        if (buffered != null) {
            // Asked before the first drain, so what it says about the load having been started on is about
            // earlier instances and never about this one.
            SnapshotBuffer.SnapshotState load = buffered.snapshotState(pipelineId, ringName);
            awaitingSnapshot = !load.handedOver();
            vouchesForSnapshot = !load.begun();
            // A declared load owes its bound once it has been handed over, whether or not it holds a row: a
            // table with no rows has all left the moment its load ends. Promised only on rows taken, the bound
            // of an empty load would never be, the table would never read as written, and a sink that holds a
            // table's changes until its load has landed at every writer would hold them for good.
            snapshotBoundDue = load.declared() && vouchesForSnapshot;
            initialMode = load.declared() ? vouchesForSnapshot ? "SNAPSHOT" : "UNPROVEN" : bounded ? "UNPROVEN" : "NO_INITIAL_LOAD";
        }
        if (awaited != null) {
            holding = true;
            nextLookNanos = System.nanoTime();
        }
        long initialRead = timer.beginSourceRead();
        drainBuffered();
        timer.endSourceRead(initialRead);
        if (ringTail != null) {
            // Both of these are local lookups. Where the reader starts is not -- it is a guarded operation on
            // the ring -- and it is deliberately left to the first pass below. Asking for it here would put
            // the ring's first refusable operation on the initialisation path, which has nowhere to wait: the
            // refusal a forming cluster answers with would end the run before it had read anything, and
            // nothing submits another.
            Object durable = context.hazelcastInstance().getUserContext().get(CaptureRunUnit.SRS_LOG_USER_CONTEXT_KEY);
            log = durable instanceof SrsLogStore resolved ? resolved : null;
            if (log == null && ringTail.publisherFactory().requiresDurableLog())
                throw new TapstateException(CaptureError.SRS_NOT_RECOVERABLE,Map.of("chain",ringName),null);
            modelVerifier = Objects.requireNonNull(ringTail.publisherFactory().modelVerifier(context.hazelcastInstance(),ringName),"model verifier");
            RingbufferStoreConfig store = context.hazelcastInstance().getConfig().findRingbufferConfig(ringName)
                    .getRingbufferStoreConfig();
            storeStats = store.isEnabled() && store.getFactoryImplementation()
                    instanceof SrsLogRingbufferStoreFactory factory ? factory.stats() : null;
            Ringbuffer<SrsItem> rb = context.hazelcastInstance().getRingbuffer(ringName);
            ring = new SrsRingbuffer(rb);
            cursor = ringTail.publisherFactory().resolve(context.hazelcastInstance());
            var progress = ringTail.publisherFactory().recoveryProgress(context.hazelcastInstance());
            var recovery = progress.sequence();
            recoveryAfter = ringTail.resumeAfter();
            if (recovery.isPresent()) recoveryAfter = recovery.getAsLong();
            if (recovery.isPresent() && ringTail.resumeAfter() != null && recovery.getAsLong() < ringTail.resumeAfter())
                throw new TapstateException(CaptureError.RECOVERY_LOG_GAP,Map.of("ring",ringName,"sequence",recovery.getAsLong(),
                        "reason","the original saved recovery floor moved backwards"),null);
            confirmed = progress.confirmed().orElse(null);
        }
        Object observer = context.hazelcastInstance().getUserContext().get(SourceInitialLoadObserver.USER_CONTEXT_KEY);
        Object readiness = context.hazelcastInstance().getUserContext().get(ChangeStreamReadyObserver.USER_CONTEXT_KEY);
        if (!bounded && readiness instanceof ChangeStreamReadyObserver changeStream && context.jobConfig() != null) {
            Object identity = context.jobConfig().getArgument(
                    io.tapstate.core.lifecycle.ExecutionFailureRecorder.EXECUTION_IDENTITY_ARGUMENT);
            long jobId = context.jobId();
            long executionId = context.executionId();
            onChangeStreamReady = at -> changeStream.ready(identity, jobId, executionId, src, at);
        }
        if (observer instanceof SourceInitialLoadObserver receipt) {
            try {
                receipt.started(context.hazelcastInstance(), context.jobConfig().getArgument(io.tapstate.core.lifecycle.ExecutionFailureRecorder.EXECUTION_IDENTITY_ARGUMENT),
                        context.jobId(), context.executionId(), src, context.globalProcessorIndex(), initialMode, epoch);
                initialObserver = receipt; observedJob = context.jobId(); observedExecution = context.executionId(); observedIndex = context.globalProcessorIndex();
            } catch (RuntimeException failedObservation) {
                // Side-observation failure never changes normal source consumption or ACK semantics.
                System.getLogger(SrsSourceProcessor.class.getName()).log(System.Logger.Level.WARNING, "initial-load observation failed", failedObservation);
            }
        }
    }

    @Override
    public boolean isCooperative() {
        return false;
    }

    @Override
    public boolean complete() {
        try {
            if (changeGuard != null) changeGuard.poll();
            return drain();
        } catch (RuntimeException | Error failure) {
            if (failures != null) failures.accept(failure);
            throw failure;
        }
    }

    private boolean drain() {
        // Emit anything held back by earlier backpressure before reading more: the cursor only advances as
        // fill reads, so a change the outbox refused stays buffered until it is taken, never re-read nor lost.
        // A bound the outbox refused is offered again the same way, before anything more is read: it was
        // already recorded as announced, so it has to leave rather than be worked out afresh.
        if (!announce() || (!pending.isEmpty() && !emitBatch())) {
            return false;
        }
        // Every seeded snapshot row has left, so the bound covering them can be promised now. Waiting for a
        // change to promise it with is waiting for something that does not exist while a load runs: every
        // row of one snapshot carries the same reserved position, so downstream never sees a higher position
        // of this table settle, and a sink with no bound to close them on never records the table as
        // written -- which is a table read again from the start on every resume until the load ends.
        //
        // "Every row" is only known once a declared load has been handed over in full: rows that have left
        // are not the load while more of it is still arriving, and a bound promised on them is a table
        // recorded as written with its tail missing.
        if (snapshotBoundDue && !awaitingSnapshot) {
            snapshotBoundDue = false;
            if (vouchesForSnapshot) {
                stampAt(SourceOrder.snapshotRow(epoch));
                if (!announce()) {
                    return false;
                }
            }
        }
        boolean directReady = onChangeStreamReady != null && ringTail == null && buffered != null
                && buffered.changesReady(pipelineId, ringName);
        lookAtTheGate(directReady);
        if (directReady && !awaitingSnapshot && !holding) reportChangeStreamReady();
        // Reading and projecting what arrived is this stage's unit of work; a pass that finds nothing is
        // not a unit and is not timed, or the distribution would be swamped by the idle polls between rows.
        long started = timer.begin();
        int pendingBefore = pending.size();
        long readStarted = timer.beginSourceRead();
        // Whatever the capture has handed over since the last pass, ahead of the ring as always.
        drainBuffered();
        // A durable record keeps the generation it was captured under. Replacing the member does not make
        // a pending old change newer than a snapshot or a downstream effect already written by that run.
        // Not before a declared load is through: the ring may already hold changes to rows the load has
        // yet to hand over, and each of them has to follow its row, not precede it. Nor while changes are held
        // for the loads they could overtake: the ring keeps them, in order, until the gate opens.
        if (ringTail != null && !awaitingSnapshot && !holding && openReader()) {
            try {
                reader.fill(modelVerifier, (item, seq) -> {
                    SourceOrder order = orderOf(item, seq);
                    Envelope row = SrsProjection.toEnvelope(item, src, order);
                    arrivals.received(src, row);
                    timer.sourceRead(row);
                    var delta = item.rowDelta();
                    if (ringTail.nest() != null && delta != null) {
                        pending.add(SrsProjection.nestUpdate(row, delta, ringTail.nest()));
                    } else {
                        // Preserve evidence of an unavailable original row. An empty projection alone
                        // cannot distinguish it from a valid document whose fields were mapped away.
                        pending.add(delta != null && (row.before() == null || row.before().isEmpty()
                                || copyDeltaAllowed && !delta.removals().isEmpty()
                                || changeGuard != null && changeGuard.needsUpdateEvidence())
                                ? row.withRowDelta(delta) : row);
                    }
                    read = order;
                }, readBatch);
                refused = false;
                reportChangeStreamReady();
            } catch (RingWriteRefusedException refusal) {
                // Whatever this pass read before the refusal is already pending, and the reader stands at
                // the first change it did not read, so the next pass carries on from there.
                waitOut(refusal);
            }
        }
        timer.endSourceRead(readStarted);
        if (pending.size() > pendingBefore) {
            timer.end(started);
        }
        emitBatch();
        // Only an explicitly bounded read ends. A direct CDC source also has no ring reader and can
        // remain quiet indefinitely. A missing or partially consumed declaration is not proof of EOF.
        completedInput = bounded && buffered != null && buffered.snapshotState(pipelineId, ringName).declared()
                && vouchesForSnapshot && !awaitingSnapshot && !snapshotBoundDue
                && pending.isEmpty() && held.isEmpty() && unannounced == null;
        return completedInput;
    }
    @Override public void close() {
        if (modelVerifier instanceof SrsEventModelVerifier.ManagedBatch managed) managed.close();
        timer.stopSource();
        var observer = initialObserver; initialObserver = null;
        if (observer != null) try { observer.ended(observedJob, observedExecution, src, observedIndex, completedInput); }
        catch (RuntimeException failedObservation) { System.getLogger(SrsSourceProcessor.class.getName()).log(System.Logger.Level.WARNING, "initial-load end observation failed", failedObservation); }
        if (preparedRows != null) preparedRows.close();
    }

    /**
     * Positions the ring reader, on the first pass the cluster lets it, and answers whether it is open.
     *
     * <p>Where a fresh reader starts is a guarded operation on the ring, so it can be refused -- and just
     * after a cluster forms it is, for as long as the members' verdicts take to agree. Asking for it here
     * rather than while the processor is being initialised is the whole of what makes that refusal
     * survivable: this runs on the source's own thread, inside a loop whose job is to come back, so a
     * refused pass reads nothing from the ring and the next pass asks again. It is the same answer the
     * write side gives the same refusal, in the place that path already waits.
     *
     * <p>A refused pass is not an idle one: the member-local buffer is still drained around it, because a
     * tail running with the shared ring switched off reaches the sink through that buffer alone and has no
     * reason to be held up by a ring it never reads.
     *
     * <p>Bounded, as every refused read is: {@link #waitOut}.
     */
    private boolean openReader() {
        if (reader != null) {
            return true;
        }
        try {
            if (log == null) {
                Long resumeAfter = recoveryAfter;
                if (confirmed != null && confirmed.order() != null && confirmed.order().seq() >= 0L) {
                    // A resumed job reuses its graph, but its sink may have confirmed more since assembly.
                    long confirmedSeq = confirmed.order().seq();
                    resumeAfter = resumeAfter == null ? confirmedSeq : Math.max(resumeAfter, confirmedSeq);
                }
                reader = resumeAfter != null
                        ? SrsRingReader.resumingAfter(ring, resumeAfter, cursor)
                        : SrsRingReader.from(ring, ringTail.start(), cursor);
            } else {
                reader = recoveryAfter != null
                        ? SrsRingReader.resumingAfter(
                                ring, recoveryAfter, confirmed, cursor, ringName, log)
                        : SrsRingReader.from(ring, ringTail.start(), cursor, null, ringName, log);
            }
            refused = false;
            return true;
        } catch (RingWriteRefusedException refusal) {
            waitOut(refusal);
            return false;
        }
    }

    /**
     * Counts one refused pass against the stretch the cluster has been saying no, and ends the run with a
     * code once that stretch has lasted as long as the write side waits.
     *
     * <p>A refusal can meet any read of the ring, not only the one that positions a reader. A ring lives
     * in one partition, and a member joining moves partitions to itself: every read of a ring it now owns
     * runs there, answered by a verdict that has only just begun to be computed, and until it agrees every
     * read is refused. A reader already under way meets that refusal as surely as a fresh one does, and
     * ending the run on it stops a running pipeline because a member joined.
     *
     * <p>Bounded, and by the stretch the write side waits rather than one of its own. A source that waited
     * forever would leave the run healthy, quiet and delivering nothing -- which reads exactly like a
     * source with nothing to read, and is the state this whole path exists to stop being silent.
     */
    private void waitOut(RingWriteRefusedException refusal) {
        long now = System.nanoTime();
        if (!refused) {
            refused = true;
            refusedSinceNanos = now;
        }
        if (now - (refusedSinceNanos + CdcPhase.REFUSAL_BOUND_NANOS) >= 0) {
            throw new TapstateException(
                    CaptureError.CLUSTER_REFUSED_THE_READ,
                    Map.of("ring", ringName, "seconds", CdcPhase.REFUSAL_BOUND_NANOS / 1_000_000_000L),
                    refusal);
        }
    }

    /**
     * Takes whatever the capture side has buffered for this ring since the last look, in buffered order.
     *
     * <p>What a drained item counts as depends on the position it carries, and the two cases are not
     * interchangeable. A change carrying an order of its own counts as read, exactly as one off the ring
     * does, so the bound this source promises comes to cover it -- without that, a tail running with the
     * ring switched off emits changes no bound ever reaches, no sink ever confirms, and nothing ever
     * records, which is the same silence seen one layer down. A snapshot row does not: every row of one
     * snapshot carries the same reserved position, so the bound closing them is promised on its own once
     * they have all left.
     */
    private void drainBuffered() {
        // Nothing more is taken while a change is held: whatever was handed over behind it can only be more
        // changes, and they wait where they are rather than twice over here.
        if (buffered == null || !held.isEmpty()) {
            return;
        }
        List<Envelope> rows = buffered.drain(pipelineId, ringName);
        // Asked after the drain: once the load has ended with none of it left waiting, everything it handed
        // over has been taken -- in this drain or an earlier one -- and is ahead of anything read from here on.
        if (awaitingSnapshot) {
            awaitingSnapshot = !buffered.snapshotState(pipelineId, ringName).handedOver();
        }
        for (Envelope row : rows) {
            arrivals.received(src, row);
            timer.sourceRead(row);
            if (holding && (!held.isEmpty() || !isLoadRow(row))) {
                held.add(row);
            } else {
                take(row);
            }
        }
    }

    /** Queues {@code row} to be emitted, and counts it as the kind of row it is. */
    private void take(Envelope row) {
        // The capture names its physical table; this job may qualify that table to keep sources apart.
        if (!row.src().equals(src)) {
            ChainPosition position = row.position();
            row = new Envelope(row.op(), row.ts(), src, row.before(), row.after(), row.schema(),
                    position == null ? Map.of() : Map.of(src, position), row.removed());
        }
        pending.add(row);
        if (isLoadRow(row)) {
            // Rows to emit means a bound to promise once they have left. A declared load owes one already, rows
            // or none (see init); rows handed over under no declared load owe one all the same.
            snapshotBoundDue = true;
        } else {
            read = row.position().order();
        }
    }

    /** Whether {@code row} is a row of a load: every one sits at the reserved position, or carries none. */
    private static boolean isLoadRow(Envelope row) {
        ChainPosition at = row.position();
        return at == null || at.order() == null || at.order().seq() == SourceOrder.SNAPSHOT_SEQ;
    }

    /**
     * Asks, now and then, whether the loads this source's changes wait for have landed, and once they have,
     * lets the changes go: those held here first, in the order they were handed over, then the ring.
     *
     * <p>Only once this table's own load is through, and only where there is something that could be held:
     * a change can only follow the load, and a source with no ring and nothing held has nothing to release.
     *
     * <p>A source that could not vouch for its own load -- it started on one an earlier instance had begun
     * taking -- never promises that load's bound, so the load never lands in this run and the gate would stay
     * shut for as long as the run lasts, with nothing reported. Every start and every resume over a load not
     * yet delivered hands the load over afresh, so this is a state nothing enters; were anything to, the run
     * ends here rather than stand still.
     */
    private void lookAtTheGate(boolean directReady) {
        if (!holding || awaitingSnapshot || (ringTail == null && held.isEmpty() && !directReady)) {
            return;
        }
        long now = System.nanoTime();
        if (now - nextLookNanos < 0) {
            return;
        }
        nextLookNanos = now + LOOK_INTERVAL_NANOS;
        List<AwaitedLoad> landing = landings.stillLanding(awaited);
        if (!landing.isEmpty()) {
            if (!vouchesForSnapshot && landing.stream().anyMatch(load -> load.table().equals(src))) {
                throw new IllegalStateException("source of '" + src + "' in pipeline '" + pipelineId
                        + "' started on a load an earlier instance had begun, so that load never lands in this"
                        + " run, and the changes waiting for it would be held for good");
            }
            return;
        }
        holding = false;
        while (!held.isEmpty()) {
            take(held.poll());
        }
    }

    private void reportChangeStreamReady() {
        var report = onChangeStreamReady;
        if (report == null) return;
        long now = System.nanoTime();
        if (changeStreamReadyAt == null) changeStreamReadyAt = java.time.Instant.now();
        else if (now - nextChangeStreamReadyNanos < 0) return;
        nextChangeStreamReadyNanos = now + LOOK_INTERVAL_NANOS;
        try {
            if (report.test(changeStreamReadyAt)) onChangeStreamReady = null;
        } catch (RuntimeException failedObservation) {
            onChangeStreamReady = null;
            System.getLogger(SrsSourceProcessor.class.getName())
                    .log(System.Logger.Level.WARNING, "change-stream observation failed", failedObservation);
        }
    }

    /**
     * The order for the change at ring sequence {@code seq}.
     *
     * <p>A source reading no chain of its own carries no generation, and for it this is unreachable: no
     * chain means no capture writing that ring, so the reader only ever finds it empty and every row this
     * source emits comes from the snapshot buffer instead. Reaching here without one therefore means a ring
     * is being filled for a chain nobody opened — a wiring error, and one that would otherwise put every
     * change of this job on a generation below every real one, so it crashes bare rather than ordering on it.
     */
    private SourceOrder orderOf(SrsItem item, long seq) {
        long originalEpoch = item.epoch() > 0L ? item.epoch() : epoch;
        if (originalEpoch < 1) {
            throw new IllegalStateException("ring '" + ringName + "' holds changes on stream '" + src
                    + "' but its mining chain has no ring generation open");
        }
        return new SourceOrder(originalEpoch, seq);
    }

    /**
     * Works out the bound standing for everything this source has read, once all of it has left. Only what
     * came off the ring counts: the buffered snapshot rows of a generation all sit beneath its first change,
     * so the first bound covers them, and until a change is read there is nothing to promise - a frontier
     * that has not started rather than one that has run ahead.
     *
     * <p>A bound that does not climb is not sent: the engine treats a repeated bound as a torn contract and
     * fails the job, so silence is what "nothing new was read" looks like. An idle source therefore says
     * nothing at all, and the levels behind it keep whatever they last promised.
     */
    private void stampWhatHasLeft() {
        // A load's bound goes first. The sink records a table's load as written only on reaching the load's
        // own position; a higher one promised ahead of it makes that position a bound that is no advance and
        // is never sent, and the table then reads as owed for good. A change handed over behind the last row
        // of a load -- a tail with no ring does exactly that -- waits the one pass it takes to promise it.
        if (read == null || snapshotBoundDue) {
            return;
        }
        stampAt(read);
    }

    /**
     * Holds the bound standing for {@code covered} to be offered, unless it is no advance on what has
     * already been announced. A source with no stamp is one whose job wires no bounds at all.
     */
    private void stampAt(SourceOrder covered) {
        if (stamp == null) {
            return;
        }
        Watermark bound = stamp.boundFor(covered);
        if (!announcedAny || bound.timestamp() > announced) {
            announced = bound.timestamp();
            announcedAny = true;
            unannounced = bound;
        }
    }

    /**
     * Offers the bound worked out but not yet taken; true when none is held back. The value is kept rather
     * than worked out again, because a second pass would find it no advance on what was already recorded as
     * announced and would say nothing at all.
     */
    private boolean announce() {
        if (unannounced == null) {
            return true;
        }
        if (!tryEmit(unannounced)) {
            return false;
        }
        unannounced = null;
        return true;
    }

    /** Finishes this read and its bound before another read can replace the covered position. */
    private boolean emitBatch() {
        // A private hand-off can supply several output batches in one drain. Its read position
        // already names the last of them, so intermediate bounds must come from emitted rows.
        boolean directCdc = ringTail == null && !bounded && stamp != null && !awaitingSnapshot && !snapshotBoundDue;
        if (!pending.isEmpty() && admittedRows == 0) {
            admittedRows = changeGuard == null && sourceImages == null ? pending.size() : admitEpoch();
        }
        while (admittedRows > 0) {
            Envelope row = pending.peek();
            if (preparedRows != null) {
                if (pendingEmission == null) pendingEmission = preparedRows.emission(projectForCopy(row));
                if (!offerRow(row, pendingEmission)) return false;
                pendingEmission = null;
            } else if (!offerRow(row, projectForCopy(row))) return false;
            pending.remove();
            admittedRows--;
            boolean epochEnded = admittedRows == 0 && !pending.isEmpty();
            if (epochEnded || directCdc && ++directRowsSinceBound == readBatch) {
                directRowsSinceBound = 0;
                if (!snapshotBoundDue && row.position() != null && row.position().order() != null) stampAt(row.position().order());
                if (!announce() || epochEnded) return false;
            }
        }
        directRowsSinceBound = 0;
        stampWhatHasLeft();
        return announce();
    }

    // The source preflight sees the original images. The pure Copy gets the sparse write afterward.
    private Envelope projectForCopy(Envelope row) {
        return copyDeltaAllowed ? SrsProjection.copyWithVerifiedRemovals(row, ringTail.copyDeltaKey()) : row;
    }

    private boolean offerRow(Envelope row, Object item) {
        boolean accepted = tryEmit(item);
        timer.sourceOffered(row, accepted);
        return accepted;
    }

    /** A watermark for the first capture generation must leave before a later generation is admitted. */
    private int admitEpoch() {
        var first = pending.getFirst().position();
        var last = pending.getLast().position();
        if (first != null && last != null && first.order() != null && last.order() != null
                && first.order().epoch() == last.order().epoch()) {
            validateBeforeAdmission(pending);
            return pending.size();
        }
        var prefix = new java.util.ArrayList<Envelope>();
        SourceOrder boundary = null;
        for (var row : pending) {
            var position = row.position();
            if (position != null && position.order() != null) {
                if (boundary != null && position.order().epoch() != boundary.epoch()) break;
                boundary = position.order();
            }
            prefix.add(row);
        }
        validateBeforeAdmission(prefix);
        return prefix.size();
    }

    private void validateBeforeAdmission(Iterable<Envelope> rows) {
        if (sourceImages != null) rows.forEach(sourceImages::validate);
        if (changeGuard != null) changeGuard.beforeBatch(rows);
    }

    /**
     * A meta-supplier for pipeline {@code pipelineId}'s source vertex tailing {@code ringName} from
     * {@code start}, tagging every change with the logical stream name {@code src} and the generation
     * {@code epoch} the ring was opened under, and reporting its read cursor through {@code publisherFactory}.
     * The vertex is pinned to total parallelism one: one reader per ring keeps the change stream in order. That
     * one reader runs where {@code placement} says, which has to be the member whose capture fills the hand-off
     * it drains -- see {@link SourcePlacement}.
     *
     * <p>Each durable change keeps its original capture generation. The supplied generation anchors this
     * source's snapshot bound and supports volatile legacy items; it never relabels a persisted change.
     * Zero is reserved for a graph inspected before capture started, and an unlabelled volatile change
     * found under it is rejected rather than ordered.
     */
    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, long epoch, SrsReadCursorPublisherFactory publisherFactory,
            SourcePlacement placement) {
        return metaSupplier(pipelineId, ringName, src, start, epoch, publisherFactory, null, placement);
    }

    /**
     * The same source vertex, announcing how far the frontier may go as it reads. {@code stamp} encodes a
     * read position as the bound the rest of the job combines; a null one announces nothing at all, which
     * is the frontier standing still rather than running ahead.
     */
    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, long epoch, SrsReadCursorPublisherFactory publisherFactory, SourceBoundStamp stamp,
            SourcePlacement placement) {
        return metaSupplier(pipelineId, ringName, src, start, null, epoch, publisherFactory, stamp, placement);
    }

    /**
     * The same source vertex, carrying on just past {@code resumeAfter} when it is given: the ring sequence
     * of the last change this pipeline's sink confirmed from this ring. A run that replaces one that died
     * starts there rather than at {@code start}, because the ring outlived the run and still holds what the
     * run had already landed; with nothing confirmed, {@code start} decides as it always has.
     */
    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, Long resumeAfter, long epoch, SrsReadCursorPublisherFactory publisherFactory,
            SourceBoundStamp stamp, SourcePlacement placement) {
        return metaSupplier(pipelineId, ringName, src, start, resumeAfter, epoch, publisherFactory, stamp, placement,
                BatchSpec.DEFAULT_MAX_RECORDS);
    }

    /**
     * The same source vertex, reading at most {@code readBatch} changes from its ring in one pass and sending
     * them on together: the batch the source's author asked for, which says how many rows the source hands on
     * at a time and nothing about how many its connector fetches.
     */
    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, Long resumeAfter, long epoch, SrsReadCursorPublisherFactory publisherFactory,
            SourceBoundStamp stamp, SourcePlacement placement, int readBatch) {
        return metaSupplier(pipelineId, ringName, src, start, resumeAfter, epoch, publisherFactory, stamp, placement, readBatch, null);
    }

    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, Long resumeAfter, long epoch, SrsReadCursorPublisherFactory publisherFactory,
            SourceBoundStamp stamp, SourcePlacement placement, int readBatch, SourceChangeGuard.Factory guard) {
        return metaSupplier(pipelineId, ringName, src, start, resumeAfter, epoch, publisherFactory,
                stamp, placement, readBatch, guard, null);
    }

    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, Long resumeAfter, long epoch, SrsReadCursorPublisherFactory publisherFactory,
            SourceBoundStamp stamp, SourcePlacement placement, int readBatch, SourceChangeGuard.Factory guard,
            String copyDeltaKey) {
        return metaSupplier(pipelineId, ringName, src, start, resumeAfter, epoch, publisherFactory,
                stamp, placement, readBatch, guard, copyDeltaKey, null);
    }

    /** Only an exclusive replica-backed Nest stream can replace its raw image before routing. */
    public record NestInput(String source, String table, boolean preImage) implements java.io.Serializable {}

    public static ProcessorMetaSupplier metaSupplier(String pipelineId, String ringName, String src,
            StartFrom start, Long resumeAfter, long epoch, SrsReadCursorPublisherFactory publisherFactory,
            SourceBoundStamp stamp, SourcePlacement placement, int readBatch, SourceChangeGuard.Factory guard,
            String copyDeltaKey, NestInput nest) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        Objects.requireNonNull(ringName, "ringName");
        Objects.requireNonNull(src, "src");
        Objects.requireNonNull(start, "start");
        Objects.requireNonNull(publisherFactory, "publisherFactory");
        Objects.requireNonNull(placement, "placement");
        if (epoch < 0) {
            throw new IllegalArgumentException("a ring generation is never negative, got " + epoch);
        }
        if (readBatch < 1) {
            throw new IllegalArgumentException("a source reads at least one change a pass, got " + readBatch);
        }
        SupplierEx<Processor> supplier = () -> new SrsSourceProcessor(pipelineId, ringName, src, epoch, stamp,
                new RingTail(start, resumeAfter, publisherFactory, copyDeltaKey, nest), readBatch, false, guard);
        return placement.place(ProcessorSupplier.of(supplier));
    }

    /**
     * A source for a bounded snapshot with no incremental tail. It drains only this pipeline's member-local
     * hand-off and ends once the declared load and its final bound have been handed downstream.
     * It deliberately accepts neither a start point nor a cursor publisher: {@code ringName} is only the
     * buffer key, and another pipeline may be filling the shared ring behind that name. Everything it emits
     * comes from that hand-off, so where {@code placement} puts it decides whether it reads anything at all.
     */
    public static ProcessorMetaSupplier snapshotOnlyMetaSupplier(
            String pipelineId, String ringName, String src, long epoch, SourceBoundStamp stamp,
            SourcePlacement placement) {
        return bufferMetaSupplier(pipelineId, ringName, src, epoch, stamp, placement, BatchSpec.DEFAULT_MAX_RECORDS, true, null);
    }

    private static ProcessorMetaSupplier bufferMetaSupplier(
            String pipelineId, String ringName, String src, long epoch, SourceBoundStamp stamp,
            SourcePlacement placement, int readBatch, boolean bounded, SourceChangeGuard.Factory guard) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        Objects.requireNonNull(ringName, "ringName");
        Objects.requireNonNull(src, "src");
        Objects.requireNonNull(placement, "placement");
        if (epoch < 0) {
            throw new IllegalArgumentException("a snapshot generation is never negative, got " + epoch);
        }
        SupplierEx<Processor> supplier = () -> new SrsSourceProcessor(pipelineId, ringName, src, epoch, stamp, null,
                readBatch, bounded, guard);
        return placement.place(ProcessorSupplier.of(supplier));
    }

    /** An unbounded direct source drains its private hand-off without opening an SRS recovery reader. */
    public static ProcessorMetaSupplier directMetaSupplier(String pipelineId, String bufferName, String src,
            long epoch, SourceBoundStamp stamp, SourcePlacement placement) {
        return directMetaSupplier(pipelineId, bufferName, src, epoch, stamp, placement, BatchSpec.DEFAULT_MAX_RECORDS);
    }

    /** A direct source using the configured CDC output batch size. */
    public static ProcessorMetaSupplier directMetaSupplier(String pipelineId, String bufferName, String src,
            long epoch, SourceBoundStamp stamp, SourcePlacement placement, int readBatch) {
        return directMetaSupplier(pipelineId, bufferName, src, epoch, stamp, placement, readBatch, null);
    }

    public static ProcessorMetaSupplier directMetaSupplier(String pipelineId, String bufferName, String src,
            long epoch, SourceBoundStamp stamp, SourcePlacement placement, int readBatch, SourceChangeGuard.Factory guard) {
        if (readBatch < 1) throw new IllegalArgumentException("a source reads at least one change a pass");
        return bufferMetaSupplier(pipelineId, bufferName, src, epoch, stamp, placement, readBatch, false, guard);
    }

    /** Present only on the source shape that follows a shared ring and publishes its read cursor. */
    private record RingTail(StartFrom start, Long resumeAfter, SrsReadCursorPublisherFactory publisherFactory,
            String copyDeltaKey, NestInput nest) {
    }
}
