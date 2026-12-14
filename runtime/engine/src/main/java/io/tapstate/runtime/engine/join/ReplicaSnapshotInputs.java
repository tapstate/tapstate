package io.tapstate.runtime.engine.join;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.Watermark;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.core.lifecycle.Staged;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.LevelBounds;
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
        private final ChainAxes axes;
        private final Map<String, Watermark> arrived = new LinkedHashMap<>();
        private final ArrayDeque<Watermark> outgoing = new ArrayDeque<>();

        Gather(String pipeline, String step, Map<String, Long> epochs, Map<Integer, List<String>> inputs, ChainAxes axes) {
            this.pipeline = pipeline;
            this.step = step;
            this.epochs = epochs;
            this.inputs = inputs;
            this.axes = axes;
            bounds = new LevelBounds(inputs, axes, LevelBounds.HOLDS_NOTHING);
        }

        @Override public Stage stage() { return Stage.JOIN; }

        @Override protected boolean tryProcess(int ordinal, Object item) {
            if (!(item instanceof Envelope event) || !inputs.get(ordinal).contains(event.src())
                    || event.position() == null || !snapshot(event.src(), event.position().order())
                    || arrived.containsKey(event.src()) || event.after() == null) throw refused();
            return ordinal != 0 || tryEmit(Envelope.read(event.ts(), step, event.after(), null));
        }

        @Override public boolean tryProcessWatermark(int ordinal, Watermark watermark) {
            if (!outgoing.isEmpty()) return drain();
            String stream = axes.chainOn(watermark.key());
            if (!snapshot(stream, FrontierOrders.unpack(watermark.timestamp()))) throw refused();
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
