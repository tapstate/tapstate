package io.tapstate.runtime.engine;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.WriteResult;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Drives the real assembled-output frontier while target writes are independently completed. */
public final class RootRematchSinkProbe implements AutoCloseable {
    private record Pending(List<Envelope> rows, CompletableFuture<WriteResult> result) {}
    private final ChainAxes axes = ChainAxes.assign(List.of("customer", "policy"));
    public final Map<String, ChainPosition> acknowledged = new LinkedHashMap<>();
    public final Map<String, Map<String, Object>> target = new LinkedHashMap<>();
    private final ArrayDeque<Pending> pending = new ArrayDeque<>();
    private final ArrayDeque<Watermark> bounds = new ArrayDeque<>();
    private final TestInbox inbox = new TestInbox();
    private final SinkProcessor processor;
    private boolean blocked;

    public RootRematchSinkProbe(boolean selectedTarget) throws Exception {
        SinkWriter writer = new SinkWriter() {
            public CompletionStage<WriteResult> write(List<Envelope> rows) {
                var copy = List.copyOf(rows);
                if (blocked) {
                    var result = new CompletableFuture<WriteResult>();
                    pending.add(new Pending(copy, result));
                    return result;
                }
                apply(copy);
                return CompletableFuture.completedFuture(new WriteResult(copy.size()));
            }
            public void close() {}
        };
        processor = new SinkProcessor(writer, acknowledged::put,
                new SettledFloor(axes, SettledFloor.DEFAULT_MAX_ENTRIES_PER_CHAIN), 1, 1)
                .withSerialMatchFields("sink", Map.of("doc", new SinkTarget("customers", List.of("customer_id"), selectedTarget)));
        processor.init(new TestOutbox(new int[]{}, 128), new TestProcessorContext());
    }

    public void accept(List<Object> rows) {
        rows.forEach(inbox::add);
        pump();
    }

    public void bound(String chain, long seq) {
        bounds.add(new Watermark(FrontierOrders.pack(chain, new SourceOrder(1, seq)), axes.axisOf(chain)));
        pump();
    }

    public void block() { blocked = true; }

    public boolean awaiting(String customer) {
        return pending.stream().flatMap(write -> write.rows().stream())
                .anyMatch(row -> row.after() != null && customer.equals(row.after().get("customer_id")));
    }

    public void releaseOne() {
        var write = pending.removeFirst();
        apply(write.rows());
        write.result().complete(new WriteResult(write.rows().size()));
        pump();
    }

    public void releaseAll() {
        blocked = false;
        while (!pending.isEmpty()) releaseOne();
        pump();
    }

    public void pump() {
        for (int turn = 0; turn < 4; turn++) {
            processor.tryProcess();
            if (!inbox.isEmpty()) processor.process(0, inbox);
            // Jet cannot deliver an input's watermark ahead of its backpressured rows.
            if (inbox.isEmpty()) while (!bounds.isEmpty()) processor.tryProcessWatermark(bounds.removeFirst());
        }
    }

    private void apply(List<Envelope> rows) {
        for (var row : rows) {
            if (row.before() != null) target.remove(row.before().get("customer_id"));
            if (row.after() != null) target.put((String) row.after().get("customer_id"), row.after());
        }
    }

    @Override public void close() { releaseAll(); processor.close(); }
}
