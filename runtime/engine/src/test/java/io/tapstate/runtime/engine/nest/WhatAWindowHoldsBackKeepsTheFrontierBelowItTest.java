package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.TransformBody;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.ReplayFloor;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * A change the window is holding back has to keep the durable frontier below it. The frontier says
 * everything at or below it is either downstream or somewhere a restart brings it back from - and a
 * document folded into an open window is neither of those two things in the one way that matters: the
 * state carrying it is written through and so survives, but <em>nothing will ever trigger that send
 * again</em>. No event is coming for that root; a restart replays from above the change; the document on
 * the sink stays at its previous version for as long as the pipeline runs, with the job RUNNING and no
 * error counted anywhere.
 *
 * <p>That is why this is asserted here and not left to the frontier's own tests: durable and
 * <em>someone will finish it</em> are two different properties, and folding is the one place a change has
 * the first without the second. Everything else this level holds has both - an element under a root that
 * has not arrived is written through with the root's state and comes out when the root does - and the last
 * test is the control that keeps this exclusion that narrow. Widening it to "anything held" would pin the
 * frontier on a dangling foreign key for as long as the job runs, which is the failure the durable state
 * was meant to remove.
 */
class WhatAWindowHoldsBackKeepsTheFrontierBelowItTest {

    private static final long WINDOW = 50L;

    /** The chains are named for the streams that carry them, which is where a position is stamped. */
    private static final String CUSTOMERS = "customer";
    private static final String POLICIES = "policy";
    private static final ChainAxes AXES = ChainAxes.assign(List.of(CUSTOMERS, POLICIES));

    private static final int ROOT_ROWS = 0;
    private static final int FROM_POLICIES = 1;

    /** Which chain each of the assembler's edges is compiled to carry. */
    private static final Map<Integer, List<String>> CHAINS =
            Map.of(ROOT_ROWS, List.of(CUSTOMERS), FROM_POLICIES, List.of(POLICIES));

    private static final TransformBody.Nest TREE = nest("customer", List.of("customer_id"),
            embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"),
                    embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id"))));

    private static final NestTopology TOPOLOGY = NestTopology.compile("p", "doc", TREE, tables());

    /** Far above anything that arrives, so a level passing its edge's bound straight on is unmistakable. */
    private static final long FAR_ABOVE = FrontierOrders.pack(POLICIES, new SourceOrder(1, 900));

    private final Ticking clock = new Ticking();
    private final HeapNestStore<RootAssembly> store = new HeapNestStore<>();
    private final TestOutbox outbox = new TestOutbox(128);

    private static final class Ticking implements NestClock {

        private static final long serialVersionUID = 1L;

        private long now = 1_000L;

        @Override
        public long millis() {
            return now;
        }

        void advance(long millis) {
            now += millis;
        }
    }

    private AssemblerProcessor throttled() throws Exception {
        AssemblerProcessor processor = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), store,
                "doc", AXES, CHAINS, ReplayFloor.NONE, NestSettings.defaults(), clock,
                NestSendPolicy.within(WINDOW));
        processor.init(outbox, new TestProcessorContext());
        return processor;
    }

    private static SourceOrder at(long seq) {
        return new SourceOrder(1L, seq);
    }

    private static Envelope customer(long seq, String id) {
        return Envelope.insert(seq, "customer", row("customer_id", id, "name", "Ada"), null).withOrder(at(seq));
    }

    private static KeyedElement policyElement(long seq, String customerId, String policyId) {
        ElementRef ref = new ElementRef(List.of("policies"), null, List.of("PN-" + policyId), List.of(policyId));
        return new KeyedElement(List.of(customerId),
                new NestElement(ref, row("policy_id", policyId, "policy_no", "PN-" + policyId), at(seq),
                        Map.of(POLICIES, new ChainPosition(at(seq), null))), seq);
    }

    /** A claim that hangs under a policy which has not arrived: held for an ancestor, not by a window. */
    private static KeyedElement claimWaitingForItsPolicy(long seq, String customerId, String policyId) {
        ElementRef ref = new ElementRef(List.of("policies", "claims"), List.of(policyId), List.of("CL1"), null);
        return new KeyedElement(List.of(customerId),
                new NestElement(ref, row("claim_id", "CL1", "policy_id", policyId), at(seq),
                        Map.of(POLICIES, new ChainPosition(at(seq), null))), seq);
    }

    private List<Object> feed(AssemblerProcessor processor, int ordinal, Object... items) {
        TestInbox inbox = new TestInbox();
        inbox.queue().addAll(Arrays.asList(items));
        processor.process(ordinal, inbox);
        return drained();
    }

    /** What this level promises on the policies chain after a bound far above it arrives on that edge. */
    private List<Long> boundsAfter(AssemblerProcessor processor, long arriving) {
        processor.tryProcessWatermark(FROM_POLICIES, new Watermark(arriving, AXES.axisOf(POLICIES)));
        return boundsIn(drained());
    }

    private static List<Long> boundsIn(List<Object> out) {
        List<Long> bounds = new ArrayList<>();
        for (Object item : out) {
            if (item instanceof Watermark bound) {
                bounds.add(bound.timestamp());
            }
        }
        return bounds;
    }

    private List<Object> drained() {
        List<Object> out = new ArrayList<>();
        outbox.drainQueueAndReset(0, out, false);
        return out;
    }

    @Test
    void replayedRootDeletionMustReachTheBusinessKeyBeforeItsBound() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of());
        var first = throttled().withOutputTargets(List.of(target));
        var key = List.of("C1");
        var deletion = Envelope.delete(1, CUSTOMERS, row("customer_id", "C1"), null)
                .withPosition(new ChainPosition(at(1), "delete"));
        feed(first, ROOT_ROWS, customer(0, "C1").withSrcPos("insert"));
        assertThat(store.load(key).outputHistory().outputs().get(target).values()).isEqualTo(Map.of("name", "Ada"));
        var sent = feed(first, ROOT_ROWS, deletion);
        assertThat(sent).singleElement().isInstanceOfSatisfying(Envelope.class, event -> {
            assertThat(event.op()).isEqualTo(Op.DELETE);
            assertThat(event.before()).isEqualTo(Map.of("name", "Ada"));
            assertThat(event.positions()).isEqualTo(deletion.positions());
        });

        // Lose the first output before the target sees it. Only the persisted root survives.
        var bytes = NestStateEncoding.encode(store.load(key));
        var restored = (RootAssembly) NestStateMapStore.decodeState("doc", bytes);
        store.save(key, restored);
        var restarted = throttled().withOutputTargets(List.of(target));
        var inbox = new TestInbox(List.of(deletion));
        restarted.process(ROOT_ROWS, inbox);
        assertThat(inbox).isEmpty();
        var bound = new Watermark(FrontierOrders.pack(CUSTOMERS, at(1)), AXES.axisOf(CUSTOMERS));
        assertThat(restarted.tryProcessWatermark(ROOT_ROWS, bound)).isTrue();
        assertThat(drained()).as("Unconfirmed root delete lost before its replay bound")
                .containsSubsequence(sent.getFirst(), bound);
    }

    @Test
    void coldReplayKeepsTheGuardedDeleteAheadOfItsBound() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of("customer_id"));
        var receipts = new HeapKeyedStateStore();
        var first = throttled().withOutputTargets(List.of(target)).withRootDeleteReceipts("customers", receipts);
        var key = List.of("C1");
        var deletion = Envelope.delete(1, CUSTOMERS, row("customer_id", "C1"), null)
                .withPosition(new ChainPosition(at(1), "delete"));
        feed(first, ROOT_ROWS, customer(0, "C1").withSrcPos("insert"));
        var sent = feed(first, ROOT_ROWS, deletion);
        assertThat(sent).singleElement().isInstanceOf(io.tapstate.runtime.engine.NestDeleteWrite.class)
                .extracting("replay").isEqualTo(false);
        var original = (io.tapstate.runtime.engine.NestDeleteWrite) sent.getFirst();
        var bytes = NestStateEncoding.encode(store.load(key));
        store.save(key, (RootAssembly) NestStateMapStore.decodeState("doc", bytes));
        var resumed = throttled().withOutputTargets(List.of(target)).withRootDeleteReceipts("customers", receipts);
        var replay = feed(resumed, ROOT_ROWS, deletion);
        var bound = new Watermark(FrontierOrders.pack(CUSTOMERS, at(1)), AXES.axisOf(CUSTOMERS));
        assertThat(resumed.tryProcessWatermark(ROOT_ROWS, bound)).isTrue();
        replay.addAll(drained());
        assertThat(replay).hasSize(2);
        assertThat(replay.getFirst()).isInstanceOfSatisfying(io.tapstate.runtime.engine.NestDeleteWrite.class, write -> {
            assertThat(write.row()).isEqualTo(original.row());
            assertThat(write).extracting("replay", "namespace", "root", "ownerFields")
                    .containsExactly(true, "customers", NestStateKeys.nameOf(key), List.of("customer_id"));
        });
        assertThat(replay.getLast()).isEqualTo(bound);
    }

    @Test
    void aLegacyInvisibleRootCannotProveWhetherItsDeletionWasWritten() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of());
        byte[] bytes;
        try (var fixture = getClass().getResourceAsStream("/nest-v1-invisible-root.golden")) {
            bytes = java.util.Base64.getMimeDecoder().decode(fixture.readAllBytes());
        }
        RootAssembly root;
        try (var input = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(bytes))) {
            root = (RootAssembly) input.readObject();
        }
        assertThat(root.rootDeletion()).isNull();
        assertThat(root.outputHistory().outputs().get(target).values()).isEmpty();
        var decodedBeforeReplay = StateWaveSize.encode(root);
        store.save(List.of("C1"), root);
        var restarted = throttled().withOutputTargets(List.of(target));
        var deletion = Envelope.delete(1, CUSTOMERS, row("customer_id", "C1"), null)
                .withPosition(new ChainPosition(at(1), "delete"));

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(restarted, ROOT_ROWS, deletion))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_DELETE_UNPROVEN));
        assertThat(drained()).isEmpty();
        assertThat(StateWaveSize.encode(store.load(List.of("C1")))).isEqualTo(decodedBeforeReplay);
    }

    @Test
    void aRootThatWasNeverVisibleCanSettleItsReplayedDeletionWithoutWriting() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of());
        var filter = new NestBinding.OutputStage("hidden", () -> ignored -> List.of());
        var first = throttled().withOutputTargets(List.of(target)).withOutputStages(List.of(filter));
        var key = List.of("C1");
        var deletion = Envelope.delete(1, CUSTOMERS, row("customer_id", "C1"), null)
                .withPosition(new ChainPosition(at(1), "delete"));
        feed(first, ROOT_ROWS, customer(0, "C1").withSrcPos("insert"));
        assertThat(feed(first, ROOT_ROWS, deletion)).noneMatch(Envelope.class::isInstance);
        var bytes = NestStateEncoding.encode(store.load(key));
        store.save(key, (RootAssembly) NestStateMapStore.decodeState("doc", bytes));
        var restarted = throttled().withOutputTargets(List.of(target)).withOutputStages(List.of(filter));
        var replay = feed(restarted, ROOT_ROWS, deletion);
        var bound = new Watermark(FrontierOrders.pack(CUSTOMERS, at(1)), AXES.axisOf(CUSTOMERS));
        assertThat(restarted.tryProcessWatermark(ROOT_ROWS, bound)).isTrue();
        replay.addAll(drained());
        assertThat(replay).noneMatch(Envelope.class::isInstance).contains(bound);
    }

    @Test
    void theBoundStaysBelowADocumentAWindowIsHoldingBack() throws Exception {
        AssemblerProcessor processor = throttled();
        feed(processor, ROOT_ROWS, customer(1, "C1"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(200, "C1", "P1"));

        assertThat(boundsAfter(processor, FAR_ABOVE))
                .describedAs("letting the bound past a folded change lets the source's read offset past it "
                        + "too; after a restart nothing replays it and nothing else will ever send that "
                        + "document, so it stays at its previous version with the job RUNNING")
                .containsExactly(FrontierOrders.pack(POLICIES, at(200)) - 1);
    }

    @Test
    void theBoundGoesPastAsSoonAsTheWindowLetsTheDocumentGo() throws Exception {
        AssemblerProcessor processor = throttled();
        feed(processor, ROOT_ROWS, customer(1, "C1"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(200, "C1", "P1"));
        boundsAfter(processor, FAR_ABOVE);

        clock.advance(WINDOW);
        processor.tryProcess();
        drained();

        assertThat(boundsAfter(processor, FAR_ABOVE + 1))
                .describedAs("the change is downstream now, so what held the bound down is gone - a window "
                        + "that kept holding it would pin the frontier at the rate documents change")
                .containsExactly(FAR_ABOVE + 1);
    }

    /**
     * The bound has to climb when the window lets go, with nothing else arriving to prompt it. A level
     * works out what it may promise when a bound reaches it, so a level that only ever answers then is
     * answering a question whose other half - what it is still holding - changed after the last one was
     * asked. An upstream that has said everything it is going to say leaves that half changing alone, and
     * the chain stays pinned at the value the fold held it to for as long as the job runs.
     */
    @Test
    void theBoundClimbsWhenTheWindowLetsGoEvenIfNoFurtherBoundArrives() throws Exception {
        AssemblerProcessor processor = throttled();
        feed(processor, ROOT_ROWS, customer(1, "C1"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(200, "C1", "P1"));
        assertThat(boundsAfter(processor, FAR_ABOVE))
                .containsExactly(FrontierOrders.pack(POLICIES, at(200)) - 1);

        clock.advance(WINDOW);
        processor.tryProcess();

        assertThat(boundsIn(drained()))
                .describedAs("the flush released what the bound was being held below, and no further bound "
                        + "is coming - the upstream has said all it has to say")
                .containsExactly(FAR_ABOVE);
    }

    /**
     * A level whose rows have stopped but whose bounds have not still has to let go on time. That is the
     * ordinary shape of a source that has finished its backlog and is idling forward, and it is neither of
     * the two cases already covered: no drain is settling, and a level being handed bounds is not
     * necessarily a level the engine is calling idle. A window that only ends on those two would hold its
     * last version of every document for as long as the bounds keep coming.
     */
    @Test
    void aLevelFedOnlyBoundsStillLetsGoWhenTheWindowRunsOut() throws Exception {
        AssemblerProcessor processor = throttled();
        feed(processor, ROOT_ROWS, customer(1, "C1"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(200, "C1", "P1"));

        clock.advance(WINDOW);
        processor.tryProcessWatermark(FROM_POLICIES, new Watermark(FAR_ABOVE, AXES.axisOf(POLICIES)));

        assertThat(drained().stream().filter(Envelope.class::isInstance).count())
                .describedAs("nothing else is arriving to carry it and no drain is due; a bound is the only "
                        + "thing this level is being handed, so it has to be enough")
                .isEqualTo(1L);
    }

    @Test
    void anElementWaitingForItsAncestorDoesNotHoldTheBoundBack() throws Exception {
        AssemblerProcessor processor = throttled();
        feed(processor, ROOT_ROWS, customer(1, "C1"));
        clock.advance(1);
        // Same moment in the same open window as the test above, and the opposite answer: what decides is
        // which of the two properties the change has, not whether a window happens to be open over it.
        feed(processor, FROM_POLICIES, claimWaitingForItsPolicy(200, "C1", "P1"));

        assertThat(boundsAfter(processor, FAR_ABOVE))
                .describedAs("this one is durable and something does finish it: it is written through with "
                        + "the root's own state and comes out when its ancestor arrives. Holding the bound "
                        + "for it would pin the frontier on a dangling foreign key for the life of the job")
                .containsExactly(FAR_ABOVE);
    }
}
