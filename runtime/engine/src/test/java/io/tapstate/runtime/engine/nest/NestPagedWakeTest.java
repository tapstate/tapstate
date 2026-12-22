package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class NestPagedWakeTest {
    private static final NestLookup LOOKUP = new NestLookup(List.of("patient"), "patients", "lookup", "patients",
            List.of("id"), "cases", List.of("patient"), List.of("hospital", "case"), List.of(), 1);

    @Test void aHotBucketSurvivesReplayAndReleasesItsLastBoundWithoutAnotherInput() throws Exception {
        var rows = new HeapNestStore<Map<String, Object>>();
        var refs = new HeapNestStore<Set<Object>>();
        var axes = ChainAxes.assign(List.of("patients"));
        var processor = LookupProcessor.bound(LOOKUP, rows, refs, 500, axes,
                Map.of(0, List.of("patients")), null);
        var out = new TestOutbox(1);
        processor.init(out, new TestProcessorContext());
        var parents = new ArrayList<Object>();
        var keys = new ArrayList<Object>();
        for (int i = 0; keys.size() < 300; i++) {
            var key = List.<Object>of("H", i);
            if (NestLookup.bucketOf(key) != 7) continue;
            keys.add(key);
            parents.add(Envelope.read(i, "cases", row("hospital", "H", "case", i, "patient", 9), null)
                    .withOrder(at(1)));
        }
        for (int replay = 0; replay < 2; replay++) {
            var inbox = new TestInbox(parents);
            processor.process(LookupProcessor.REGISTRATIONS, inbox);
            assertThat(inbox).isEmpty();
        }
        assertThat(refs.load(NestLookup.bucketKey(List.of(9), 7))).hasSizeLessThanOrEqualTo(128);
        var positions = Map.of("patients", new ChainPosition(at(101), "opaque"));
        var change = Envelope.insert(3, "patients", row("id", 9), null).withPositions(positions);
        processor.process(0, new TestInbox(List.of(change)));
        var bound = new Watermark(FrontierOrders.pack("patients", at(101)), axes.axisOf("patients"));
        var delivered = new ArrayList<Object>();
        boolean accepted = processor.tryProcessWatermark(0, bound);
        assertThat(accepted).isTrue();
        for (int turn = 0; turn < 320; turn++) {
            out.drainQueueAndReset(0, delivered, false);
            if (delivered.contains(bound)) break;
            processor.tryProcess();
        }
        assertThat(delivered.getLast()).isEqualTo(bound);
        var touches = delivered.stream().filter(NestTouch.class::isInstance).map(NestTouch.class::cast).toList();
        assertThat(touches).extracting(NestTouch::key).containsExactlyInAnyOrderElementsOf(keys);
        assertThat(touches).allSatisfy(t -> assertThat(t.positions()).isEqualTo(positions));
        assertThat(processor.complete()).isTrue();
    }
}
