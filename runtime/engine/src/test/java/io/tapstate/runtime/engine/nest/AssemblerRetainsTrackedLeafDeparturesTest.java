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
import io.tapstate.core.model.NestRoot;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class AssemblerRetainsTrackedLeafDeparturesTest {
    private static final String ROOT = "customer";
    private static final String LEAVES = "policy";
    private static final Object OLD_ROOT = List.of("c1");
    private static final NestTopology TOPOLOGY = topology(true);
    private static final int DEPARTURES = departureOrdinal(TOPOLOGY, LEAVES);
    private static final int ROOT_DEPARTURES = departureOrdinal(TOPOLOGY, ROOT);
    private static final ChainAxes AXES = ChainAxes.assign(List.of(ROOT, LEAVES));

    private final Map<Object, byte[]> cold = new HashMap<>();
    private final Map<String, SourceOrder> floor = new HashMap<>();
    private final TestOutbox outbox = new TestOutbox(128);
    private final HeapNestStore<ParkedSubtree> parking = new HeapNestStore<>();
    private final NestStore<RootAssembly> store = new NestStore<>() {
        @Override
        public RootAssembly load(Object key) {
            byte[] bytes = cold.get(key);
            return bytes == null ? null : (RootAssembly) NestStateMapStore.decodeState("doc", bytes);
        }

        @Override
        public void save(Object key, RootAssembly state) {
            cold.put(key, NestStateEncoding.encode(state));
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
        processor = assembler();
    }

    private static NestTopology topology(boolean trackRoot) {
        var leaves = NestTreeFixtures.tracking(
                embed(LEAVES, "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no")));
        return NestTopology.compile("p", "doc",
                nest(new NestRoot(ROOT, List.of("customer_id"), null, trackRoot, List.of(leaves))), tables());
    }

    private static int departureOrdinal(NestTopology topology, String alias) {
        return topology.assembler().inbound().stream()
                .filter(edge -> edge.carriesDepartures() && alias.equals(edge.alias())).findFirst().orElseThrow().ordinal();
    }

    private AssemblerProcessor assembler() throws Exception {
        return assembler(TOPOLOGY);
    }

    private AssemblerProcessor assembler(NestTopology topology) throws Exception {
        var chainsByOrdinal = topology.assembler().inbound().stream()
                .collect(Collectors.toMap(NestInbound::ordinal, edge -> List.of(edge.alias())));
        var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc",
                AXES, chainsByOrdinal,
                chain -> Optional.ofNullable(floor.get(chain)),
                NestSettings.defaults().withTombstoneLimit(topology.assembler().mapName(), 1)
                        .withMigrationBatchSize(topology.assembler().mapName(), 1),
                () -> time, NestSendPolicy.within(0), parking);
        assembler.init(outbox, new TestProcessorContext());
        return assembler;
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void rootAddressesKeepDeparturesUntilBothLeafFloorsPassAndHandoversAreImpossible(
            boolean previouslyDeleted, boolean trackRoot) throws Exception {
        var topology = topology(trackRoot);
        processor = assembler(topology);
        int leafDepartures = departureOrdinal(topology, LEAVES);
        if (previouslyDeleted) {
            var fields = row("customer_id", "c1");
            feed(0, Envelope.insert(1, ROOT, fields, null).withOrder(order(1)));
            feed(0, Envelope.delete(2, ROOT, fields, null).withOrder(order(2)).withPositions(positions(ROOT, 2)));
        }
        feed(leafDepartures, move(4, "p1"));
        floor.put(ROOT, order(20));
        floor.put(LEAVES, order(20));
        bound(leafDepartures, 10);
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
        if (trackRoot) {
            assertThat(store.load(OLD_ROOT).leafDepartureCount()).isOne();
        } else {
            assertThat(store.load(OLD_ROOT)).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void leafDepartureCapacityReclaimsPassedSlotsOnlyWhenRootTrackingIsOff(boolean trackRoot) throws Exception {
        var topology = topology(trackRoot);
        processor = assembler(topology);
        int leafDepartures = departureOrdinal(topology, LEAVES);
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
        feed(leafDepartures, move(30_000, "at-limit"));
        assertThat(store.load(OLD_ROOT).leafDepartureCount()).isEqualTo(AssemblerProcessor.LEAF_DEPARTURE_LIMIT);
        assertThat(store.load(OLD_ROOT).tombstones()).isOne();
        assertThat((long) cold.get(OLD_ROOT).length).isLessThan(RootStateBatch.MAX_BYTES);

        bound(1, 30_001);
        bound(leafDepartures, 30_001);
        floor.put(LEAVES, order(30_001));
        if (trackRoot) {
            assertThatThrownBy(() -> feed(leafDepartures, move(30_001, "overflow")))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(NestError.LEAF_DEPARTURE_LIMIT_EXCEEDED));
            assertThat(store.load(OLD_ROOT).leafDepartureCount()).isEqualTo(AssemblerProcessor.LEAF_DEPARTURE_LIMIT);
        } else {
            feed(leafDepartures, move(30_001, "overflow"));
            assertThat(store.load(OLD_ROOT).leafDepartureCount()).isOne();
        }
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rootHandoverCannotRestoreLeavesThatAlreadyLeftItsDestination(boolean rootArrivalFirst) throws Exception {
        var receiving = assembler();
        feed(0, Envelope.insert(1, ROOT, row("customer_id", "c1"), null).withOrder(order(1)));
        feed(0, Envelope.insert(2, ROOT, row("customer_id", "c3"), null).withOrder(order(2)));
        feed(1, Envelope.insert(3, LEAVES, policy("c1", "p1"), null).withOrder(order(3)));
        feed(1, Envelope.insert(4, LEAVES, policy("c1", "p2"), null).withOrder(order(4)));
        feed(1, Envelope.insert(5, LEAVES, policy("c1", "stays"), null).withOrder(order(5)));
        feed(receiving, 1, Envelope.insert(5, LEAVES, policy("c2", "local"), null).withOrder(order(5)));
        var firstMove = move(6, "p1");
        var secondMove = move(7, "p2");
        // Both departures from c1 are still queued when the root changes key.
        feed(receiving, 1, firstMove);
        feed(receiving, 1, secondMove);
        var onward = move(8, "p1", "c2", "c3");
        var onwardAgain = move(9, "p2", "c2", "c3");
        feed(receiving, DEPARTURES, onward);
        feed(receiving, DEPARTURES, onwardAgain);
        feed(1, onward);
        var latestOwner = feed(1, onwardAgain).getFirst();

        var handover = Envelope.update(10, ROOT, row("customer_id", "c1"), row("customer_id", "c2"), null)
                .withOrder(order(10)).withPositions(positions(ROOT, 10));
        if (rootArrivalFirst) {
            assertThat(feed(receiving, 0, handover)).isEmpty();
        }
        feed(ROOT_DEPARTURES, handover);
        assertThat(parking.count()).as("only the root handover is parked").isOne();
        List<Envelope> received;
        if (rootArrivalFirst) {
            receiving.tryProcess();
            received = drainDocuments();
        } else {
            received = feed(receiving, 0, handover);
        }
        feed(DEPARTURES, firstMove);
        feed(DEPARTURES, secondMove);

        assertThat(latestOwner.after()).containsEntry("customer_id", "c3")
                .containsEntry("policies", List.of(policy("c3", "p1"), policy("c3", "p2")));
        assertThat(received).singleElement().satisfies(document -> assertThat(document.after())
                .containsEntry("customer_id", "c2").containsEntry("policies", List.of(policy("c2", "local"))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aSweepCannotRestoreDepartedLeavesInARootHandover(boolean sweepBeforeMove) throws Exception {
        var leaving = assembler();
        var destination = List.of("c2");
        feed(leaving, 0, Envelope.insert(1, ROOT, row("customer_id", "c1"), null).withOrder(order(1)));
        feed(1, Envelope.insert(2, LEAVES, policy("c2", "p1"), null).withOrder(order(2)));
        feed(leaving, 1, Envelope.insert(3, LEAVES, policy("c1", "p1"), null).withOrder(order(3)));
        feed(leaving, 1, Envelope.insert(4, LEAVES, policy("c1", "stays"), null).withOrder(order(4)));
        feed(1, Envelope.insert(5, LEAVES, policy("c2", "local"), null).withOrder(order(5)));
        feed(DEPARTURES, move(8, "p1", "c2", "c3"));
        assertThat(store.load(destination).leafDepartureCount()).isOne();

        var handover = Envelope.update(10, ROOT, row("customer_id", "c1"), row("customer_id", "c2"), null)
                .withOrder(order(10)).withPositions(positions(ROOT, 10));
        if (!sweepBeforeMove) {
            assertThat(feed(0, handover)).isEmpty();
        }
        assertThat(parking.count()).isZero();

        bound(1, 12);
        bound(DEPARTURES, 12);
        floor.put(LEAVES, order(12));
        sweep();

        if (sweepBeforeMove) {
            assertThat(feed(0, handover)).isEmpty();
        }
        feed(leaving, ROOT_DEPARTURES, handover);
        assertThat(parking.count()).as("only the root handover is parked").isOne();
        processor.tryProcess();

        assertThat(drainDocuments()).singleElement().satisfies(document -> assertThat(document.after())
                .containsEntry("customer_id", "c2").containsEntry("policies", List.of(policy("c2", "local"))));
        assertThat(parking.count()).isZero();
        sweep();
        assertThat(store.load(destination).leafDepartureCount()).isOne();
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

    private List<Envelope> feed(int ordinal, Envelope event) {
        return feed(processor, ordinal, event);
    }

    private List<Envelope> feed(AssemblerProcessor assembler, int ordinal, Envelope event) {
        TestInbox inbox = new TestInbox();
        inbox.queue().add(event);
        assembler.process(ordinal, inbox);
        return drainDocuments();
    }

    private List<Envelope> drainDocuments() {
        var sent = new ArrayList<>();
        outbox.drainQueueAndReset(0, sent, false);
        return sent.stream().filter(Envelope.class::isInstance).map(Envelope.class::cast).toList();
    }

    private static Envelope move(long sequence, String id) {
        return move(sequence, id, "c1", "c2");
    }

    private static Envelope move(long sequence, String id, String from, String to) {
        return Envelope.update(sequence, LEAVES, policy(from, id), policy(to, id), null)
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
