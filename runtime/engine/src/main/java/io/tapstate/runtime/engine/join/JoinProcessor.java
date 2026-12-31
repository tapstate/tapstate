package io.tapstate.runtime.engine.join;

import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.jet.core.Processor;
import io.tapstate.runtime.engine.StageTimer;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Inbox;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.JobFailureRegistry;
import io.tapstate.runtime.engine.SettledPositions;
import io.tapstate.runtime.engine.NodeFlowObservation;
import io.tapstate.runtime.engine.LevelBounds;

import java.util.ArrayList;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * The join as a vertex: changes arrive on one edge per source, and what goes out is the changelog of
 * the flat rows they affect.
 *
 * <p><b>It is asked to run again when nothing is arriving, and that is a requirement rather than an
 * optimisation.</b> A change to one dimension row can mean a million rows have to be built again, and
 * that work outlives the change that caused it. If the only moment it were pushed were the arrival of
 * the next change, a stream that has caught up - which is the ordinary state of a stream - would leave
 * the rest of that million unsent for ever: the job running, no errors, the target table half updated
 * and reading as though it had settled. The substrate's idle call is what finishes it, and three other
 * vertices in this runtime already rely on the same one.
 *
 * <p><b>A change is taken into the state once, however many times the item is offered.</b> The
 * substrate re-offers items whose processing answered "not yet", and a join that took them in again
 * would apply the same change twice - indexing a fact row under one dimension key twice over, and
 * publishing its row twice. So taking them in and sending what they mean are separate steps here, and
 * only the sending is retried.
 *
 * <p><b>Rows are taken in a batch rather than an item at a time.</b> A settlement marker ends a batch
 * and follows all of its output before the next batch is taken in. The
 * driver reads the fact mirror once for the keys a batch is about to ask about, which is one round
 * trip for a delivery instead of one per row; handing it one item per call would leave that read
 * asking for a single key every time, which is the same number of trips the batching exists to
 * remove. The re-offer rule is unchanged and simply applies to the delivery: it is absorbed once, and
 * the items stay where they are until everything they meant has gone out.
 */
public final class JoinProcessor extends AbstractProcessor implements Staged, DynamicMetricsProvider {

    @Override
    public Stage stage() {
        return Stage.JOIN;
    }

    private final JoinDriver driver;
    private final Map<Integer, String> sourceByOrdinal;
    private final LevelBounds bounds;

    /**
     * @param sourceByOrdinal which source arrives on which inbound edge. It comes from whoever drew the
     *                        edges: an event says which stream it was read from, which is not the name
     *                        the join calls that source by - the same table can be joined to itself
     *                        under two aliases, and then one stream is two sources
     */
    public JoinProcessor(JoinDriver driver, Map<Integer, String> sourceByOrdinal) {
        this(driver, sourceByOrdinal, null);
    }

    JoinProcessor(JoinDriver driver, Map<Integer, String> sourceByOrdinal, LevelBounds bounds) {
        this.driver = Objects.requireNonNull(driver, "driver");
        this.sourceByOrdinal = Map.copyOf(Objects.requireNonNull(sourceByOrdinal, "sourceByOrdinal"));
        this.bounds = bounds;
    }

    /**
     * Like every other vertex that reaches the state layer, and for the same reason: every call into the
     * join's state is a call into the cluster, and one the cluster refuses while a member joining catches up
     * is waited out where it was made. A call that waits on a cooperative thread stops every other vertex
     * sharing that thread rather than only this one.
     */
    @Override
    public boolean isCooperative() {
        return false;
    }

    /** How many arrivals before the next settlement marker have already been taken into the state. */
    private int taken;
    private final java.util.concurrent.atomic.AtomicReference<NodeFlowObservation> observation =
            new java.util.concurrent.atomic.AtomicReference<>();
    private int observedBatchRows;
    private long observedBatchNanos;
    private JobFailureRegistry.Recorder failureRegistry;
    private final Map<String, ChainPosition> takenPositions = new LinkedHashMap<>();

    /**
     * Takes in each run of rows before a settlement marker, then sends what the outbox will hold.
     *
     * <p>The items are left where they are until all of it has gone out, which is how the substrate is
     * told there is more to do: it offers the same delivery again, and {@link #taken} is what keeps it
     * from being absorbed a second time. Nothing new is added to what is being offered in the
     * meantime - the substrate refills only once it has been emptied - so the two cannot interleave.
     */
    // Times each drain of arrivals, which is this stage's unit of work.
    private StageTimer timer = StageTimer.none(Stage.JOIN);

    @Override
    protected void init(Processor.Context context) {
        this.timer = StageTimer.of(stage(), context);
        failureRegistry = JobFailureRegistry.forProcessor(context.hazelcastInstance(), context);
        observation.set(NodeFlowObservation.forJoin(context));
    }

    @Override
    public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        NodeFlowObservation measured = observation.get();
        if (measured != null) measured.collect(descriptor, context);
    }

    @Override
    public void process(int ordinal, Inbox inbox) {
        long started = timer.begin();
        try {
            processTimed(ordinal, inbox);
        } catch (RuntimeException | Error failure) {
            // Keep the original cause before Jet reduces a terminal failure to text.
            if (failureRegistry != null) failureRegistry.record(failure);
            throw failure;
        } finally {
            timer.end(started);
        }
    }

    private void processTimed(int ordinal, Inbox inbox) {
        String source = sourceByOrdinal.get(ordinal);
        if (source == null) {
            throw new IllegalStateException(
                    "a join vertex was given an edge on ordinal " + ordinal + ", which names no source");
        }
        while (!inbox.isEmpty()) {
            if (inbox.peek() instanceof SettledPositions) {
                // Finish earlier recomputes before promising that a later position has settled.
                if (!drainUpdates() || !tryEmit(inbox.peek())) {
                    return;
                }
                inbox.poll();
                continue;
            }
            if (taken == 0) {
                List<SourceChange> changes = new ArrayList<>(inbox.size());
                int businessRows = 0;
                // Keep batching contiguous rows, but never absorb rows beyond a settlement marker.
                for (Object item : inbox) {
                    if (item instanceof SettledPositions) {
                        break;
                    }
                    SourceChange change = item instanceof Tuple2<?, ?> owned
                            ? new SourceChange(source, (Envelope) owned.f1(), (String) owned.f0())
                            : new SourceChange(source, (Envelope) item);
                    changes.add(change);
                    if (observation.get() != null && change.event().op() != Op.DDL) businessRows++;
                    SettledPositions.fold(takenPositions, change.event().positions());
                }
                absorb(changes, businessRows);
                taken = changes.size();
            }
            if (!drainUpdates()) {
                return;
            }
            // Dimensions with no referrers and unmatched inner facts still have landed in join state.
            // Confirm the delivery only behind its entire fan-out, including any refused output.
            if (!takenPositions.isEmpty() && !tryEmit(new SettledPositions(takenPositions))) {
                return;
            }
            takenPositions.clear();
            for (int i = 0; i < taken; i++) {
                inbox.poll();
            }
            taken = 0;
        }
    }

    @Override
    public void close() {
        if (observation.get() != null) observation.get().stop();
    }

    private void absorb(List<SourceChange> changes, int businessRows) {
        if (businessRows == 0) {
            driver.absorb(changes);
            return;
        }
        long started = System.nanoTime();
        observedBatchRows = businessRows;
        boolean succeeded = false;
        try {
            driver.absorb(changes);
            succeeded = true;
        } finally {
            if (succeeded) observedBatchNanos = System.nanoTime() - started;
            else finishWork(started, false);
        }
    }

    private boolean drainUpdates() {
        if (observation.get() == null) return driver.drainUpdates(this::tryEmit);
        if (observedBatchRows == 0) return driver.drainUpdates(this::emitObserved);
        long started = System.nanoTime();
        boolean returned = false;
        try {
            boolean complete = driver.drainUpdates(this::emitObserved);
            if (complete) finishWork(started, true);
            else observedBatchNanos += System.nanoTime() - started;
            returned = true;
            return complete;
        } finally {
            if (!returned) finishWork(started, false);
        }
    }

    private void finishWork(long started, boolean succeeded) {
        observation.get().recordWork(observedBatchNanos + System.nanoTime() - started, succeeded, observedBatchRows);
        observedBatchRows = 0;
        observedBatchNanos = 0;
    }

    private boolean emitObserved(JoinUpdate update) {
        boolean accepted = tryEmit(update);
        observation.get().offered(update.event(), accepted);
        return accepted;
    }

    /**
     * Run when there is nothing arriving. What is left of a recompute is pushed here, which is the only
     * moment a fan-out larger than one call's worth of room ever finishes on a stream that has caught
     * up.
     */
    @Override
    public boolean tryProcess() {
        return drainUpdates();
    }

    /**
     * The same again for a source that ends. A bounded run reaches this instead of the idle call, and a
     * recompute half sent when the last row arrived would otherwise be dropped on the floor.
     */
    @Override
    public boolean complete() {
        return drainUpdates();
    }

    /** A table's bound is combined only across the inputs that carry that table. */
    @Override
    public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
        return bounds == null || (drainUpdates()
                && bounds.advance(ordinal, watermark, this::tryEmit));
    }

    @Override
    public boolean tryProcessWatermark(Watermark watermark) {
        return bounds != null || super.tryProcessWatermark(watermark);
    }
}
