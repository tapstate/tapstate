package io.tapstate.runtime.engine.join;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReplicaSnapshotInputsTest {
    private final ChainAxes axes = ChainAxes.assign(List.of("orders", "customers"));
    private final TestOutbox outbox = new TestOutbox(new int[]{1}, 1);
    private final ReplicaSnapshotInputs.Gather gather = new ReplicaSnapshotInputs.Gather("shop", "wide",
            Map.of("orders", 4L, "customers", 6L),
            Map.of(0, List.of("orders"), 1, List.of("customers"), 2, List.of("customers")), axes,
            Map.of(0, List.of("id", "customer"), 1, List.of("id"), 2, List.of("alternate")));

    @Test void theFirstCopyChecksEveryAliasBeforeForwardingInEitherOrder() throws Exception {
        gather.init(outbox, new TestProcessorContext());
        var old = new io.tapstate.core.event.ConvertedValue(25d, null, "TapNumberValue", null, null);
        var image = Map.<String, Object>of("id", 42L, "alternate", old);
        var event = Envelope.insert(10, "customers", image, null).withOrder(new SourceOrder(7, 2)).withSrcPos("offset");
        for (int ordinal : List.of(1, 2, 2, 1)) {
            assertThatThrownBy(() -> gather.process(ordinal, new TestInbox(List.of(event))))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.JOIN_STATE_REBUILD_REQUIRED);
                        assertThat(failure.args()).containsEntry("pipeline", "shop");
                    });
            assertThat(take()).isEmpty();
        }
        var fact = Envelope.insert(11, "orders", image, null).withOrder(new SourceOrder(7, 3)).withSrcPos("other");
        gather.process(0, new TestInbox(List.of(fact)));
        assertThat(take()).containsExactly(fact);
    }

    @Test void oldSharedEventsCannotIntroduceAnAmbiguousKeyOnEitherImage() throws Exception {
        gather.init(outbox, new TestProcessorContext());
        var legacy = new io.tapstate.core.event.ConvertedValue(25d, null, "TapNumberValue", null, null);
        var old = Map.<String, Object>of("id", List.of(Map.of("n", legacy)));
        var current = Map.<String, Object>of("id", new io.tapstate.core.event.ConvertedValue(25d, null,
                "ExactNumber", null, null), "note", legacy);
        for (var change : List.of(Envelope.update(9, "customers", old, current, null),
                Envelope.update(9, "customers", current, old, null))) {
            var event = change.withOrder(new SourceOrder(7, 2)).withSrcPos("offset");
            assertThatThrownBy(() -> gather.process(1, new TestInbox(List.of(event))))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.JOIN_STATE_REBUILD_REQUIRED);
                        assertThat(failure.args()).containsEntry("pipeline", "shop");
                    });
            assertThat(take()).isEmpty();
        }
        var safe = Envelope.insert(10, "customers", current, null).withOrder(new SourceOrder(7, 3)).withSrcPos("next");
        gather.process(1, new TestInbox(List.of(safe)));
        assertThat(take()).containsExactly(safe);
    }

    @Test void anEmptyFactScanWaitsForBothBranchesAndRetriesOnlyTheUnsentBound() throws Exception {
        gather.init(outbox, new TestProcessorContext());
        var orders = marker("orders", 4);
        var customers = marker("customers", 6);
        assertThat(gather.tryProcessWatermark(0, orders)).isTrue();
        assertThat(gather.tryProcessWatermark(1, customers)).isTrue();
        assertThat(take()).isEmpty();
        assertThat(gather.tryProcessWatermark(2, customers)).isFalse();
        assertThat(take()).containsExactly(orders);
        assertThat(gather.tryProcessWatermark(2, customers)).isTrue();
        assertThat(take()).containsExactly(customers);
    }

    @Test void aDifferentBoundAfterBackpressureIsNotMistakenForARetry() throws Exception {
        gather.init(outbox, new TestProcessorContext());
        var orders = marker("orders", 4);
        var customers = marker("customers", 6);
        var change = new Watermark(FrontierOrders.pack("orders", new SourceOrder(4, 0)), axes.axisOf("orders"));
        assertThat(gather.tryProcessWatermark(0, orders)).isTrue();
        assertThat(gather.tryProcessWatermark(1, customers)).isTrue();
        assertThat(gather.tryProcessWatermark(2, customers)).isFalse();
        assertThat(take()).containsExactly(orders);
        assertThat(gather.tryProcessWatermark(0, change)).isFalse();
        assertThat(take()).containsExactly(customers);
        assertThat(gather.tryProcessWatermark(0, change)).isTrue();
        assertThat(take()).containsExactly(change);
    }

    @Test void onlyTheFactReachesThePrivateWriterAndCannotCarryEarlyProgress() throws Exception {
        gather.init(outbox, new TestProcessorContext());
        var customer = Envelope.read(7, "customers", Map.of("id", 1), null).withOrder(SourceOrder.snapshotRow(6));
        gather.process(1, new TestInbox(List.of(customer)));
        gather.process(2, new TestInbox(List.of(customer)));
        assertThat(take()).isEmpty();
        var fact = Envelope.read(9, "orders", Map.of("id", 42), null).withOrder(SourceOrder.snapshotRow(4));
        gather.process(0, new TestInbox(List.of(fact)));
        assertThat(take()).containsExactly(Envelope.read(9, "wide", fact.after(), null));
        assertThatThrownBy(() -> gather.tryProcessWatermark(0, marker("orders", 3)))
                .isInstanceOf(TapstateException.class);
        assertThat(take()).isEmpty();
    }

    @Test void changeAfterRestartKeepsItsOriginalPositionAndWaitsForEveryAliasBound() throws Exception {
        gather.init(outbox, new TestProcessorContext());
        var order = new SourceOrder(7, 2);
        var delete = Envelope.delete(10, "customers", Map.of("id", 8), null).withOrder(order).withSrcPos("offset");
        gather.process(2, new TestInbox(List.of(delete)));
        assertThat(take()).isEmpty();
        gather.process(1, new TestInbox(List.of(delete)));
        assertThat(take()).containsExactly(delete);
        var through = new Watermark(FrontierOrders.pack("customers", order), axes.axisOf("customers"));
        assertThat(gather.tryProcessWatermark(1, through)).isTrue();
        assertThat(take()).isEmpty();
        assertThat(gather.tryProcessWatermark(2, through)).isTrue();
        assertThat(take()).containsExactly(through);
    }

    private List<Object> take() {
        var events = new ArrayList<Object>();
        outbox.drainQueueAndReset(0, events, false);
        return events;
    }

    private Watermark marker(String stream, long epoch) {
        return new Watermark(FrontierOrders.pack(stream, SourceOrder.snapshotRow(epoch)), axes.axisOf(stream));
    }
}
