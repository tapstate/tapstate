package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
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
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.ReplayFloor;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/** Bounds and explicit abandonment of folded source positions parked during a root handover. */
class WhatIsParkedIsBoundedInSizeAndInTimeTest {

    private static final TransformBody.Nest TREE = nest(new NestRoot("customer", List.of("customer_id"),
            null, true,
            List.of(embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies",
                    List.of("policy_no")))));

    private static final NestTopology TOPOLOGY = NestTopology.compile("p", "doc", TREE, tables());
    private static final String NAMESPACE = TOPOLOGY.assembler().mapName();

    private static final int OWN_ROWS = 0;
    private static final int POLICIES = 1;
    private static final int DEPARTURES = 2;
    private static final ChainAxes AXES = ChainAxes.assign(List.of("customer", "policy"));
    private static final Map<Integer, List<String>> CHAINS = Map.of(
            OWN_ROWS, List.of("customer"), POLICIES, List.of("policy"), DEPARTURES, List.of("customer"));

    private final NestBinding.NestStores stores = HeapNestStores.onHeap();
    private final HeapNestStore<RootAssembly> documents = new HeapNestStore<>();
    private final TestOutbox out = new TestOutbox(512);
    private final Ticking clock = new Ticking();
    private final List<ReleasedChild> givenUp = new ArrayList<>();

    @Test
    void aHandOverPastTheLimitFailsTheJobRatherThanParkingIt() throws Exception {
        AssemblerProcessor losing = assembler(NestSettings.defaults().withParkingLimit(NAMESPACE, 2));
        customer(losing, "C1");
        policies(losing, "C1", 3);

        assertThatThrownBy(() -> feed(losing, DEPARTURES, renamed("C1", "C2")))
                .isInstanceOf(TapstateException.class)
                .hasMessageContaining("TS0490023");
        assertThat(stores.forParking(TOPOLOGY.assembler()).count()).isZero();
        assertThat(documents.load(List.of("C1")).elements()).isEqualTo(3);
        assertThat(documents.load(List.of("C1")).lowestUnsentByChain())
                .containsEntry("policy", new ChainPosition(at(2), "policy-0"));
    }

    /** The positive control: the same move under a limit that allows it goes through untouched. */
    @Test
    void aHandOverWithinTheLimitIsParked() throws Exception {
        AssemblerProcessor losing = assembler(NestSettings.defaults().withParkingLimit(NAMESPACE, 3));
        customer(losing, "C1");
        policies(losing, "C1", 3);

        feed(losing, DEPARTURES, renamed("C1", "C2"));

        assertThat(stores.forParking(TOPOLOGY.assembler()).count()).isPositive();
        var pending = stores.forParking(TOPOLOGY.assembler()).load(ParkedSubtree.At.ofRoot(List.of("C2")));
        assertThat(pending.changes()).hasSize(3).allSatisfy(change -> assertThat(change.fields()).isEmpty());
    }

    @Test
    void aHandOverNobodyCollectsIsGivenUpOnRatherThanHeldForever() throws Exception {
        AssemblerProcessor losing = assembler(
                NestSettings.defaults().withMigrationProtection(NAMESPACE, 1_000L));
        customer(losing, "C1");
        policies(losing, "C1", 2);
        feed(losing, DEPARTURES, renamed("C1", "C2"));

        clock.advance(1_000L);
        losing.tryProcess();

        assertThat(givenUp).hasSize(2).allSatisfy(released -> {
            assertThat(released.heldFor()).isEqualTo(Duration.ofMillis(1_000));
            assertThat(released.child().fields()).isEmpty();
        });
        assertThat(givenUp).extracting(released -> released.child().positions().get("policy").token())
                .containsExactlyInAnyOrder("policy-0", "policy-1");
        assertThat(stores.forParking(TOPOLOGY.assembler()).count())
                .describedAs("and the parking area does not go on holding what has been given up on")
                .isZero();
    }

    /**
     * The discrimination that stops the bound above from being satisfied by giving up immediately: inside
     * its protection, a hand-over is left exactly where it is. Nothing about a move that has not been
     * collected yet says it is not about to be.
     */
    @Test
    void aHandOverInsideItsProtectionIsLeftAlone() throws Exception {
        AssemblerProcessor losing = assembler(
                NestSettings.defaults().withMigrationProtection(NAMESPACE, 1_000L));
        customer(losing, "C1");
        policies(losing, "C1", 2);
        feed(losing, DEPARTURES, renamed("C1", "C2"));

        clock.advance(999L);
        losing.tryProcess();

        assertThat(givenUp).isEmpty();
        assertThat(stores.forParking(TOPOLOGY.assembler()).count()).isPositive();
    }

    /**
     * The half that costs more than the rows. While a hand-over is outstanding the frontier is held below
     * the change that started it, so a half that never comes pins the chain for the life of the job - and a
     * time bound that let go of the rows but not the hold would not have bounded anything.
     */
    @Test
    void givingUpAlsoLetsGoOfWhatTheMoveWasHoldingBack() throws Exception {
        AssemblerProcessor losing = assembler(
                NestSettings.defaults().withMigrationProtection(NAMESPACE, 1_000L));
        customer(losing, "C1");
        policies(losing, "C1", 2);
        feed(losing, DEPARTURES, renamed("C1", "C2"));

        var high = FrontierOrders.pack("customer", at(900));
        losing.tryProcessWatermark(OWN_ROWS, new Watermark(high, AXES.axisOf("customer")));
        losing.tryProcessWatermark(DEPARTURES, new Watermark(high, AXES.axisOf("customer")));
        assertThat(drain()).filteredOn(Watermark.class::isInstance).map(Watermark.class::cast)
                .extracting(Watermark::timestamp).contains(FrontierOrders.pack("customer", at(90)) - 1);
        clock.advance(1_000L);
        losing.tryProcess();
        // A second turn: the first is what gives up, and what it changed is only visible afterwards.
        losing.tryProcess();

        assertThat(stores.forParking(TOPOLOGY.assembler()).count()).isZero();
        assertThat(givenUp).hasSize(2);
        var afterTimeout = drain();
        var later = FrontierOrders.pack("customer", at(901));
        losing.tryProcessWatermark(OWN_ROWS, new Watermark(later, AXES.axisOf("customer")));
        losing.tryProcessWatermark(DEPARTURES, new Watermark(later, AXES.axisOf("customer")));
        assertThat(drain()).filteredOn(Watermark.class::isInstance).map(Watermark.class::cast)
                .extracting(Watermark::timestamp).contains(later);
        assertThat(afterTimeout).as("expiry releases the existing bound without another input")
                .filteredOn(Watermark.class::isInstance).map(Watermark.class::cast)
                .extracting(Watermark::timestamp).contains(high);
    }

    // ---- harness ------------------------------------------------------------------------

    private AssemblerProcessor assembler(NestSettings settings) throws Exception {
        AssemblerProcessor processor = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(),
                documents, "doc", AXES, CHAINS, ReplayFloor.NONE, settings, clock,
                NestSendPolicy.within(1_000), stores.forParking(TOPOLOGY.assembler()),
                (from, released) -> givenUp.add(released));
        processor.init(out, new TestProcessorContext());
        return processor;
    }

    private void feed(AssemblerProcessor processor, int ordinal, Envelope event) {
        TestInbox inbox = new TestInbox();
        inbox.queue().add(event);
        processor.process(ordinal, inbox);
        out.drainQueueAndReset(0, new ArrayList<>(), false);
    }

    private List<Object> drain() {
        var drained = new ArrayList<Object>();
        out.drainQueueAndReset(0, drained, false);
        return drained;
    }

    private void customer(AssemblerProcessor processor, String customerId) {
        feed(processor, OWN_ROWS, Envelope.insert(1, "customer",
                row("customer_id", customerId, "name", "n"), null)
                .withPosition(new ChainPosition(at(1), "customer-1")));
    }

    private void policies(AssemblerProcessor processor, String customerId, int count) {
        for (int i = 0; i < count; i++) {
            feed(processor, POLICIES, Envelope.insert(2, "policy",
                    row("policy_id", "P" + i, "customer_id", customerId, "policy_no", "PN-" + i), null)
                    .withPosition(new ChainPosition(at(2 + i), "policy-" + i)));
        }
    }

    private static Envelope renamed(String was, String is) {
        return Envelope.update(9, "customer",
                row("customer_id", was, "name", "n"),
                row("customer_id", is, "name", "n"), null)
                .withPosition(new ChainPosition(at(90), "customer-90"));
    }

    /** A clock that only moves when the test moves it, so a protection is measured rather than waited for. */
    private static final class Ticking implements NestClock {

        private long now = 1_000_000L;

        void advance(long millis) {
            now += millis;
        }

        @Override
        public long millis() {
            return now;
        }
    }
}
