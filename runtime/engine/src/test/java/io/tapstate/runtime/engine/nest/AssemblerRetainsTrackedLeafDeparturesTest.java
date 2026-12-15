package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AssemblerRetainsTrackedLeafDeparturesTest {
    private static final String ROOT = "customer";
    private static final String LEAVES = "policy";
    private static final Object OLD_ROOT = List.of("c1");
    private static final NestTopology TOPOLOGY = NestTopology.compile("p", "doc",
            nest(ROOT, List.of("customer_id"), NestTreeFixtures.tracking(
                    embed(LEAVES, "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no")))),
            tables());
    private static final int DEPARTURES = TOPOLOGY.assembler().inbound().stream()
            .filter(NestInbound::carriesDepartures).findFirst().orElseThrow().ordinal();
    private static final ChainAxes AXES = ChainAxes.assign(List.of(ROOT, LEAVES));

    private final Map<Object, byte[]> cold = new HashMap<>();
    private final Map<String, SourceOrder> floor = new HashMap<>();
    private final TestOutbox outbox = new TestOutbox(128);
    private final NestStore<RootAssembly> store = new NestStore<>() {
        @Override
        public RootAssembly load(Object key) {
            byte[] bytes = cold.get(key);
            return bytes == null ? null : (RootAssembly) NestStateMapStore.decodeState("doc", bytes);
        }

        @Override
        public void save(Object key, RootAssembly state) {
            cold.put(key, StateWaveSize.encode(state));
        }

        @Override
        public void remove(Object key) {
            cold.remove(key);
        }

        @Override
        public long count() {
            return cold.size();
        }
    };
    private long time;
    private AssemblerProcessor processor;

    @BeforeEach
    void initialize() throws Exception {
        processor = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), store, "doc",
                AXES, Map.of(0, List.of(ROOT), 1, List.of(LEAVES), DEPARTURES, List.of(LEAVES)),
                chain -> Optional.ofNullable(floor.get(chain)),
                NestSettings.defaults().withTombstoneLimit(TOPOLOGY.assembler().mapName(), 1), () -> time);
        processor.init(outbox, new TestProcessorContext());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void oldRootStateOutlivesItsOwnReplayFloorUntilBothLeafEdgesAndTheChildFloorPass(boolean previouslyDeleted) {
        if (previouslyDeleted) {
            var fields = row("customer_id", "c1");
            feed(0, Envelope.insert(1, ROOT, fields, null).withOrder(order(1)));
            feed(0, Envelope.delete(2, ROOT, fields, null).withOrder(order(2)).withPositions(positions(ROOT, 2)));
        }
        feed(DEPARTURES, move(4, "p1"));
        floor.put(ROOT, order(20));
        floor.put(LEAVES, order(20));
        bound(DEPARTURES, 10);
        sweep();
        assertThat(store.load(OLD_ROOT).leafDepartureCount()).isOne();

        feed(1, Envelope.insert(3, LEAVES, policy("c1", "p1"), null).withOrder(order(3))
                .withPositions(positions(LEAVES, 3)));
        assertThat(store.load(OLD_ROOT).elements()).isZero();
        assertThat(store.load(OLD_ROOT).pending()).isZero();

        floor.put(LEAVES, order(4));
        bound(1, 10);
        sweep();
        assertThat(store.load(OLD_ROOT).leafDepartureCount()).isOne();

        floor.put(LEAVES, order(5));
        sweep();
        sweep();
        assertThat(store.load(OLD_ROOT)).isNull();
    }

    @Test
    void leafDeparturesHaveAnIndependentLimitAndOverflowKeepsTheDurableRoot() {
        var root = new RootAssembly();
        root.applyRoot(row("customer_id", "c1"), order(1));
        var deleted = new ElementRef(List.of("policies"), null, List.of("deleted"), null);
        root.deleteElement(deleted, order(2), positions(LEAVES, 2));
        root.documentSent();
        for (int i = 0; i < AssemblerProcessor.LEAF_DEPARTURE_LIMIT - 1; i++) {
            var slot = new ElementRef(List.of("policies"), null, List.of("p" + i), null);
            root.departTrackedLeaf(new NestElement(slot, null, order(i + 3L), positions(LEAVES, i + 3L), slot));
        }
        store.save(OLD_ROOT, root);
        feed(DEPARTURES, move(30_000, "at-limit"));
        assertThat(store.load(OLD_ROOT).leafDepartureCount()).isEqualTo(AssemblerProcessor.LEAF_DEPARTURE_LIMIT);
        assertThat(store.load(OLD_ROOT).tombstones()).isOne();
        assertThat((long) cold.get(OLD_ROOT).length).isLessThan(RootStateBatch.MAX_BYTES);

        assertThatThrownBy(() -> feed(DEPARTURES, move(30_001, "overflow")))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(NestError.LEAF_DEPARTURE_LIMIT_EXCEEDED));
        assertThat(store.load(OLD_ROOT).leafDepartureCount()).isEqualTo(AssemblerProcessor.LEAF_DEPARTURE_LIMIT);
    }

    @Test
    void aReplacementAssemblerReadsTheDepartureBeforeReplayingAnOlderArrival() throws Exception {
        feed(0, Envelope.insert(1, ROOT, row("customer_id", "c1"), null).withOrder(order(1)));
        feed(DEPARTURES, move(4, "p1"));

        initialize();
        feed(1, Envelope.insert(3, LEAVES, policy("c1", "p1"), null).withOrder(order(3))
                .withPositions(positions(LEAVES, 3)));
        assertThat(store.load(OLD_ROOT).elements()).isZero();

        var returning = Envelope.update(5, LEAVES, policy("c2", "p1"), policy("c1", "p1"), null)
                .withOrder(order(5)).withPositions(positions(LEAVES, 5));
        feed(1, returning);
        assertThat(store.load(OLD_ROOT).elements()).isOne();
    }

    @Test
    void aMoveThatAlsoChangesTheArrayKeyDoesNotTakeAnIndependentSlotFromTheNewOwner() {
        feed(0, Envelope.insert(1, ROOT, row("customer_id", "c1"), null).withOrder(order(1)));
        feed(0, Envelope.insert(2, ROOT, row("customer_id", "c2"), null).withOrder(order(2)));
        feed(1, Envelope.insert(3, LEAVES, policy("c2", "p1"), null).withOrder(order(3)));
        var before = row("customer_id", "c1", "policy_id", "moving", "policy_no", "p1");
        var after = row("customer_id", "c2", "policy_id", "moving", "policy_no", "p2");
        var move = Envelope.update(5, LEAVES, before, after, null).withOrder(order(5))
                .withPositions(positions(LEAVES, 5));
        feed(DEPARTURES, move);
        feed(1, Envelope.insert(4, LEAVES, before, null).withOrder(order(4)));
        feed(1, move);

        assertThat(store.load(OLD_ROOT).elements()).isZero();
        assertThat(store.load(List.of("c2")).render(TOPOLOGY.slots()).orElseThrow().get("policies"))
                .isEqualTo(List.of(policy("c2", "p1"), after));
    }

    private void sweep() {
        time += 1_000;
        processor.tryProcess();
        outbox.drainQueueAndReset(0, new ArrayList<>(), false);
    }

    private void bound(int ordinal, long sequence) {
        processor.tryProcessWatermark(ordinal,
                new Watermark(FrontierOrders.pack(LEAVES, order(sequence)), AXES.axisOf(LEAVES)));
        outbox.drainQueueAndReset(0, new ArrayList<>(), false);
    }

    private void feed(int ordinal, Envelope event) {
        TestInbox inbox = new TestInbox();
        inbox.queue().add(event);
        processor.process(ordinal, inbox);
        outbox.drainQueueAndReset(0, new ArrayList<>(), false);
    }

    private static Envelope move(long sequence, String id) {
        return Envelope.update(sequence, LEAVES, policy("c1", id), policy("c2", id), null)
                .withOrder(order(sequence)).withPositions(positions(LEAVES, sequence));
    }

    private static Map<String, Object> policy(String parent, String id) {
        return row("customer_id", parent, "policy_id", id, "policy_no", id);
    }

    private static SourceOrder order(long sequence) {
        return new SourceOrder(1, sequence);
    }

    private static Map<String, ChainPosition> positions(String chain, long sequence) {
        return Map.of(chain, new ChainPosition(order(sequence), chain + "-" + sequence));
    }
}
