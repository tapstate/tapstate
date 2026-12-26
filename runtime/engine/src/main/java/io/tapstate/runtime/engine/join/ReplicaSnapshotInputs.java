package io.tapstate.runtime.engine.join;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Processor;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.StageTimer;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.LevelBounds;
import io.tapstate.runtime.engine.JobFailureRegistry;
import io.tapstate.spi.store.IoError;

import java.util.ArrayDeque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Only for a direct Join-to-current-result edge. Projection and target settlement run in the
 * same ordered writer. No row positions escape the step ahead of the complete input bounds.
 */
public record ReplicaSnapshotInputs(JoinStoresBinding state, Map<String, Long> epochs) implements JoinStoresBinding {
    public ReplicaSnapshotInputs { epochs = Map.copyOf(epochs); }

    @Override public JoinStores bind(HazelcastInstance member, String pipeline, String step) {
        return state.bind(member, pipeline, step);
    }

    static final class Gather extends AbstractProcessor implements Staged {
        private final String pipeline;
        private final String step;
        private final Map<String, Long> epochs;
        private final Map<Integer, List<String>> inputs;
        private final LevelBounds bounds;
        private final Map<String, List<String>> keyColumns = new LinkedHashMap<>();
        private final Map<String, Integer> firstEdge = new LinkedHashMap<>();
        private final ChainAxes axes;
        private final Map<String, Watermark> arrived = new LinkedHashMap<>();
        private final ArrayDeque<Watermark> outgoing = new ArrayDeque<>();
        private JobFailureRegistry.Recorder failures;
        private StageTimer timer = StageTimer.none(Stage.JOIN);

        Gather(String pipeline, String step, Map<String, Long> epochs, Map<Integer, List<String>> inputs, ChainAxes axes,
                Map<Integer, List<String>> keyColumns) {
            this.pipeline = pipeline;
            this.step = step;
            this.epochs = epochs;
            this.inputs = inputs;
            this.axes = axes;
            // The first copy can reach every alias in the writer before another edge runs.
            var columns = new LinkedHashMap<String, java.util.Set<String>>();
            inputs.forEach((edge, streams) -> streams.forEach(stream -> {
                firstEdge.merge(stream, edge, Math::min);
                columns.computeIfAbsent(stream, ignored -> new java.util.LinkedHashSet<>()).addAll(keyColumns.get(edge));
            }));
            columns.forEach((stream, names) -> this.keyColumns.put(stream, List.copyOf(names)));
            bounds = new LevelBounds(inputs, axes, LevelBounds.HOLDS_NOTHING);
        }

        @Override public Stage stage() { return Stage.JOIN; }

        @Override protected void init(Processor.Context context) {
            timer = StageTimer.of(stage(), context);
            failures = JobFailureRegistry.forProcessor(context.hazelcastInstance(), context);
        }

        @Override protected boolean tryProcess(int ordinal, Object item) {
            long started = timer.begin();
            try {
                return gather(ordinal, item);
            } catch (TapstateException failure) {
                if (failures != null) failures.record(failure);
                throw failure;
            } finally {
                timer.end(started);
            }
        }

        private boolean gather(int ordinal, Object item) {
            if (!(item instanceof Envelope event) || !inputs.get(ordinal).contains(event.src())
                    || event.position() == null || event.position().order() == null) throw refused();
            JoinKeys.requireCompatible(pipeline, event, keyColumns.get(event.src()));
            var order = event.position().order();
            if (order.seq() >= 0) {
                if (order.epoch() < 1 || event.positions().size() != 1 || event.op() == io.tapstate.core.event.Op.READ)
                    throw refused();
                // Fan out inside the private writer. A physical stream can feed several aliases.
                return firstEdge.get(event.src()) != ordinal || tryEmit(event);
            }
            if (!snapshot(event.src(), order) || arrived.containsKey(event.src()) || event.after() == null
                    || event.op() != io.tapstate.core.event.Op.READ) throw refused();
            return ordinal != 0 || tryEmit(Envelope.read(event.ts(), step, event.after(), null));
        }

        @Override public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
            if (!drain()) return false;
            String stream = axes.chainOn(watermark.key());
            var order = FrontierOrders.unpack(watermark.timestamp());
            if (order.seq() >= 0) return bounds.advance(ordinal, watermark, this::tryEmit);
            if (!snapshot(stream, order)) throw refused();
            var promise = bounds.observe(ordinal, watermark.key(), watermark.timestamp());
            if (promise.isPresent()) {
                arrived.put(stream, new Watermark(promise.getAsLong(), watermark.key()));
                if (arrived.keySet().equals(epochs.keySet())) outgoing.addAll(arrived.values());
            }
            return drain();
        }

        private boolean snapshot(String stream, SourceOrder order) {
            return order != null && order.seq() == SourceOrder.SNAPSHOT_SEQ
                    && Long.valueOf(order.epoch()).equals(epochs.get(stream));
        }

        private boolean drain() {
            while (!outgoing.isEmpty()) {
                if (!tryEmit(outgoing.peek())) return false;
                outgoing.remove();
            }
            return true;
        }

        @Override public boolean tryProcessWatermark(Watermark ignored) { return true; }

        private TapstateException refused() {
            return new TapstateException(IoError.SRS_CONSUMER_UNAVAILABLE, Map.of("chain", pipeline), null);
        }
    }
}
