package io.tapstate.runtime.engine;

import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceKeyMovePreflight;
import io.tapstate.core.lifecycle.Stage;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Evaluates a pure serial prefix once, before source admission can leave a durable recovery interval. */
final class SerialTransformPreflight implements SourceKeyMovePreflight.PreparedRows, DynamicMetricsProvider {
    private static final long serialVersionUID = 1L;
    private final List<SourcePreflightStart.SerialPort> stages;
    private final int lastExpandingStage;
    private final boolean mapsOnly;
    private final SourcePreflightStart.Prepared downstream;
    private transient List<TransformPort> ports;
    private record Pending(Envelope input, PreparedTransformRows output) {}
    private record Evaluation(PreparedTransformRows output, boolean moves) {}
    private transient ArrayDeque<Pending> prepared;
    private transient StageTimer timer;
    private transient NodeMinuteTimer[] minuteTiming;

    // Publish the complete array once. Only the processor reads it on the event path.
    private synchronized void publishTimers(NodeMinuteTimer[] timers) {
        minuteTiming = timers;
    }

    private synchronized NodeMinuteTimer[] publishedTimers() {
        return minuteTiming;
    }

    SerialTransformPreflight(List<SourcePreflightStart.SerialPort> stages,
            SourcePreflightStart.Prepared downstream) {
        this.stages = List.copyOf(stages);
        mapsOnly = stages.stream().allMatch(SourcePreflightStart.SerialPort::map);
        int last = -1;
        for (int i = 0; i < stages.size(); i++) {
            if (stages.get(i).canExpand()) last = i;
        }
        lastExpandingStage = last;
        this.downstream = Objects.requireNonNull(downstream, "downstream");
    }

    @Override
    public void validate(Envelope row) {
        prepare(row, true);
    }

    @Override
    public boolean prepare(Envelope row, boolean sourceCandidate) {
        // A serial Map can change an explicit output key even while the source key stays fixed.
        if (!sourceCandidate && !(mapsOnly && row.op() == Op.UPDATE && downstream.hasSelectedKey(row.src()))) return false;
        if (ports == null) {
            timer = StageTimer.onProcessor(Stage.TRANSFORM);
            ports = new ArrayList<>(stages.size());
            var measured = new NodeMinuteTimer[stages.size()];
            for (int index = 0; index < stages.size(); index++) {
                if (stages.get(index).node() != null) {
                    measured[index] = new NodeMinuteTimer(System::currentTimeMillis, System::nanoTime);
                }
            }
            publishTimers(measured);
        }
        var output = evaluate(0, row);
        if (prepared == null) prepared = new ArrayDeque<>();
        prepared.addLast(new Pending(row, output.output()));
        return sourceCandidate || output.moves();
    }

    @Override
    public SourceKeyMovePreflight.Check sourceImages() {
        return downstream.sourceImages();
    }

    private Evaluation evaluate(int stage, Envelope row) {
        if (ports.size() == stage) ports.add(stages.get(stage).factory().get());
        long started = timer.begin();
        List<Envelope> results;
        try {
            results = NodeMinuteTimer.transform(minuteTiming[stage], ports.get(stage), row);
        } finally {
            timer.end(started);
        }
        // After an actual fork, keep any further expansion on its Jet edge under backpressure.
        // These children are ordinary inputs to the next stage once the source guard has armed.
        boolean deferChildren = results.size() > 1 && stage < lastExpandingStage;
        var transformed = TransformProcessor.outputs(results, row);
        var output = new ArrayList<>(results.size());
        boolean moves = false;
        Object item;
        while ((item = transformed.next()) != null) {
            if (!deferChildren && item instanceof Envelope event) {
                if (stage + 1 < stages.size()) {
                    var next = evaluate(stage + 1, event);
                    item = next.output();
                    moves |= next.moves();
                } else {
                    moves |= downstream.inspect(event);
                }
            }
            output.add(item);
        }
        return new Evaluation(new PreparedTransformRows(output), moves);
    }

    @Override
    public void provideDynamicMetrics(MetricDescriptor descriptor, MetricsCollectionContext context) {
        var measured = publishedTimers();
        if (measured == null) return;
        for (int index = 0; index < measured.length; index++) {
            if (measured[index] != null) measured[index].collect(stages.get(index).node(), descriptor, context);
        }
    }

    @Override
    public Object emission(Envelope row) {
        var next = prepared == null ? null : prepared.peekFirst();
        return next != null && next.input() == row ? prepared.removeFirst().output() : row;
    }

    @Override
    public void close() {
        var measured = publishedTimers();
        if (measured != null) {
            for (int index = 0; index < measured.length; index++) {
                var measuredTimer = measured[index];
                if (measuredTimer != null) measuredTimer.stop();
            }
        }
        if (prepared != null) prepared.clear();
        Throwable failure = null;
        if (ports != null) {
            for (var port : ports) {
                try {
                    port.close();
                } catch (RuntimeException | Error closing) {
                    if (failure == null) failure = closing;
                    else failure.addSuppressed(closing);
                }
            }
            ports = null;
        }
        if (failure instanceof RuntimeException runtime) throw runtime;
        if (failure instanceof Error error) throw error;
    }
}
