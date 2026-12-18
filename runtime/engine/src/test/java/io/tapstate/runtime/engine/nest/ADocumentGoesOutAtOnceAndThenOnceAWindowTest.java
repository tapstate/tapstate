package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.MetricDescriptorImpl;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.TransformBody;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * How often a document goes out. Assembling means the unit that goes out is the whole document, so a root
 * fed by several tables is rewritten in full for every change to any of them - and a root that is hot pays
 * that per change. The window is what bounds it: the first change goes out at once, and while that window
 * is open the ones behind it are folded into what goes out when it runs out.
 *
 * <p>The two halves are asserted apart because they fail apart. A window that never lets go turns a live
 * document into a stale one; a window that lets go every time is a knob that reads as configured and does
 * nothing. What discriminates is that the same feed produces one document with a window and two without.
 *
 * <p><b>Nothing here is event time.</b> The window is wall-clock: what it is rationing is writes to a sink
 * and to a store, which happen in wall-clock time whatever the events say. A replay of a day of changes
 * through a 50ms window is therefore folded by exactly as much as its arrival rate deserves, rather than
 * by what the timestamps in it happen to be.
 */
class ADocumentGoesOutAtOnceAndThenOnceAWindowTest {

    private static final long WINDOW = 50L;

    /** Policies have claims beneath them, so the policies edge is a cascade rather than a leaf's own rows. */
    private static final TransformBody.Nest TREE = nest("customer", List.of("customer_id"),
            embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"),
                    embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id"))));

    /** The same tree with an append root: every version of the document is a record of its own. */
    private static final TransformBody.Nest APPEND_TREE = nest(new NestRoot("customer",
            List.of("customer_id"), "append", null,
            List.of(embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies",
                    List.of("policy_no"),
                    embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims",
                            List.of("claim_id"))))));

    private static final NestTopology TOPOLOGY = NestTopology.compile("p", "doc", TREE, tables());
    private static final NestTopology APPEND = NestTopology.compile("p", "doc", APPEND_TREE, tables());

    private static final int ROOT_ROWS = 0;
    private static final int FROM_POLICIES = 1;

    private final Ticking clock = new Ticking();
    private final HeapNestStore<RootAssembly> store = new HeapNestStore<>();
    private final TestOutbox outbox = new TestOutbox(128);

    /** A clock a test moves itself, so what is asserted is the window rather than how long a test took. */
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

    private AssemblerProcessor throttled(long window) throws Exception {
        return started(TOPOLOGY, NestSendPolicy.within(window));
    }

    private AssemblerProcessor started(NestTopology topology, NestSendPolicy sending) throws Exception {
        AssemblerProcessor processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store,
                "doc", null, null, io.tapstate.runtime.engine.ReplayFloor.NONE, NestSettings.defaults(),
                clock, sending);
        processor.init(outbox, new TestProcessorContext());
        return processor;
    }

    private static SourceOrder at(long seq) {
        return new SourceOrder(1L, seq);
    }

    private static Envelope customer(long seq, String id, String name) {
        return Envelope.insert(seq, "customer", row("customer_id", id, "name", name), null).withOrder(at(seq));
    }

    private static Envelope customerGone(long seq, String id) {
        return Envelope.delete(seq, "customer", row("customer_id", id), null).withOrder(at(seq));
    }

    private static KeyedElement policyElement(long seq, String customerId, String policyId) {
        ElementRef ref = new ElementRef(List.of("policies"), null, List.of("PN-" + policyId), List.of(policyId));
        return new KeyedElement(List.of(customerId),
                new NestElement(ref, row("policy_id", policyId, "policy_no", "PN-" + policyId), at(seq),
                        Map.of("policy", new ChainPosition(at(seq), null))), seq);
    }

    private List<Envelope> feed(AssemblerProcessor processor, int ordinal, Object... items) {
        TestInbox inbox = new TestInbox();
        inbox.queue().addAll(Arrays.asList(items));
        processor.process(ordinal, inbox);
        return drained();
    }

    private List<Envelope> idle(AssemblerProcessor processor) {
        processor.tryProcess();
        return drained();
    }

    private List<Envelope> drained() {
        List<Object> out = new ArrayList<>();
        outbox.drainQueueAndReset(0, out, false);
        return out.stream().map(Envelope.class::cast).toList();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> policiesOf(Envelope document) {
        return (List<Map<String, Object>>) document.after().get("policies");
    }

    @Test
    void aNewerDeleteCannotDisposeOfAnUnconfirmedEarlierEffect() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of("customer_id"));
        var processor = throttled(0).withOutputTargets(List.of(target));
        var key = List.of("C1");
        feed(processor, ROOT_ROWS, customer(1, "C1", "101"));
        feed(processor, ROOT_ROWS, customerGone(2, "C1").withSrcPos("initial"));
        var bytes = NestStateEncoding.encode(store.load(key));
        store.save(key, (RootAssembly) NestStateEncoding.decode("root", bytes));
        var resumed = throttled(0).withOutputTargets(List.of(target));
        var unrelated = customerGone(3, "C1").withSrcPos("other");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(resumed, ROOT_ROWS, unrelated))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        assertThat(outbox.queue(0)).isEmpty();
        assertThat(NestStateEncoding.encode(store.load(key))).isEqualTo(bytes);
    }

    @Test
    void aNullRootComponentSurvivesTheDeleteReceipt() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of("customer_id"));
        var processor = throttled(0).withOutputTargets(List.of(target));
        var key = java.util.Collections.singletonList(null);
        feed(processor, ROOT_ROWS, customer(1, null, "101"));
        var deletion = customerGone(2, null).withSrcPos("delete-2");
        assertThat(feed(processor, ROOT_ROWS, deletion)).singleElement()
                .satisfies(event -> assertThat(event.before()).containsEntry("name", "101"));
        var bytes = NestStateEncoding.encode(store.load(key));
        var restored = (RootAssembly) NestStateEncoding.decode("root", bytes);
        assertThat(restored.rootDeletion().root()).isEqualTo(key);
        store.save(key, restored);
        var resumed = throttled(0).withOutputTargets(List.of(target));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(resumed, ROOT_ROWS, deletion))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        assertThat(outbox.queue(0)).isEmpty();
    }

    @Test
    void unconfirmedDeleteReplaysItsOriginalKeyAfterColdRead() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of("customer_id"));
        var processor = throttled(0).withOutputTargets(List.of(target));
        var key = List.of("C1");
        feed(processor, ROOT_ROWS, customer(1, "C1", "101"));
        var deletion = customerGone(2, "C1").withSrcPos("delete-2");
        var initial = feed(processor, ROOT_ROWS, deletion);
        assertThat(initial).singleElement().satisfies(event -> assertThat(event.before())
                .containsExactlyInAnyOrderEntriesOf(Map.of("name", "101", "customer_id", "C1")));
        var encoded = NestStateEncoding.encode(store.load(key));
        var restored = (RootAssembly) NestStateEncoding.decode("root", encoded);
        try (var in = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(StateWaveSize.encode(restored)))) {
            assertThat(restored.rootDeletion()).isNotNull();
            assertThat(((RootAssembly) in.readObject()).rootDeletion()).isEqualTo(restored.rootDeletion());
        }
        assertThat(restored.outputHistory().outputs().get(target).visible()).isFalse();
        store.save(key, restored);
        var resumed = throttled(0).withOutputTargets(List.of(target));
        var replay = feed(resumed, ROOT_ROWS, deletion);
        assertThat(replay).singleElement().satisfies(event -> {
            assertThat(event.op()).isEqualTo(Op.DELETE);
            assertThat(initial.getFirst().deleteOwnerFields()).isEmpty();
            assertThat(event.deleteOwnerFields()).containsExactly("customer_id");
            assertThat(event.before()).isEqualTo(initial.getFirst().before());
            assertThat(event.positions()).isEqualTo(initial.getFirst().positions());
        });
        feed(resumed, ROOT_ROWS, customer(3, "C1", "102"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(resumed, ROOT_ROWS, deletion))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        assertThat(outbox.queue(0)).isEmpty();
        assertThat(store.load(key).rootDeletion()).isNull();
        assertThat(store.load(key).pendingDelete()).isNull();
        assertThat(store.load(key).outputHistory().outputs().get(target).values()).containsEntry("name", "102");
    }

    @Test
    void anUnprovenReplayCannotSettleAFormerBusinessKey() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of("customer_id"));
        var processor = throttled(0).withOutputTargets(List.of(target));
        var key = List.of("C1");
        feed(processor, ROOT_ROWS, customer(1, "C1", "101"));
        var deletion = customerGone(2, "C1").withSrcPos("delete-2");
        feed(processor, ROOT_ROWS, deletion);
        var original = store.load(key);
        var acknowledged = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), store, "doc",
                stream -> java.util.Optional.of(at(3))).withOutputTargets(List.of(target));
        acknowledged.init(outbox, new TestProcessorContext());
        assertThat(feed(acknowledged, ROOT_ROWS, deletion)).isEmpty();
        var cold = new java.util.LinkedHashMap<>(original.coldState());
        var legacy = new java.util.LinkedHashMap<>(cold);
        legacy.remove("rootDeletion");
        var oldReceipt = RootAssembly.fromColdState(NestStateEncoding.fields(legacy));
        oldReceipt.rememberDelete(List.of("C1"), Map.of("customer_id", "C1", "name", "101"), deletion.positions());
        var oldBytes = NestStateEncoding.encode(oldReceipt);
        var restored = (RootAssembly) NestStateMapStore.decodeState("doc", oldBytes);
        assertThat(restored.pendingDelete()).isEqualTo(oldReceipt.pendingDelete());
        assertThat(restored.rootDeletion()).isNull();
        for (var image : List.of(legacy, restored.coldState(), cold)) {
            var event = image == cold ? deletion.withSrcPos("another-token") : deletion;
            store.save(key, RootAssembly.fromColdState(NestStateEncoding.fields(image)));
            var resumed = throttled(0).withOutputTargets(List.of(target));
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(resumed, ROOT_ROWS, event))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(NestError.ROOT_DELETE_UNPROVEN));
            assertThat(outbox.queue(0)).isEmpty();
        }
    }

    @Test
    void foldingOnePositionRetainsTheHighestTokenAndOtherInputChains() {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of());
        var history = NestOutputHistory.fresh(List.of(target));
        var vertex = TOPOLOGY.assembler();
        var current = new ChainPosition(at(2), "current");
        for (var point : List.of(current, new ChainPosition(at(1), "older"), new ChainPosition(at(2), null),
                new ChainPosition(null, "unordered"))) {
            var row = customer(2, "C1", "100").withPosition(point);
            history = history.emit(vertex, row, row).next();
            assertThat(history.outputs().get(target).positions()).containsExactlyEntriesOf(Map.of("customer", current));
        }
        var child = new ChainPosition(at(3), "child");
        var changed = customer(3, "C1", "101").withPositions(Map.of("policy", child));
        var next = history.emit(vertex, changed, changed).next();
        assertThat(next.outputs().get(target).positions())
                .containsExactlyInAnyOrderEntriesOf(Map.of("customer", current, "policy", child));
    }

    @Test
    void projectedImagesKeepRootAndChildPositionsThroughWindowAndFilterExit() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("number"), List.of());
        // Map ports return new envelopes. The runtime owns the coverage of their input.
        var map = new NestBinding.OutputStage("rename", () -> event -> List.of(Envelope.insert(event.ts(),
                event.src(), Map.of("number", event.after().get("name")), null)));
        var filter = new NestBinding.OutputStage("visible", () -> event ->
                "hidden".equals(event.after().get("number")) ? List.of() : List.of(event));
        var processor = throttled(WINDOW).withOutputTargets(List.of(target)).withOutputStages(List.of(map, filter));
        var key = List.of("C1");
        var root = new ChainPosition(at(1), "root-1");
        var first = feed(processor, ROOT_ROWS, customer(1, "C1", "100").withPosition(root)).getFirst();
        assertThat(first.positions()).containsExactlyEntriesOf(Map.of("customer", root));
        assertThat(store.load(key).outputHistory().outputs().get(target).positions()).isEqualTo(first.positions());

        assertThat(feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1"))).isEmpty();
        assertThat(feed(processor, ROOT_ROWS, customer(3, "C1", "101"))).isEmpty();
        clock.advance(WINDOW + 1);
        var moved = idle(processor).getFirst();
        assertThat(moved.before()).containsEntry("number", "100");
        assertThat(moved.positions()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "policy", new ChainPosition(at(2), null), "customer", new ChainPosition(at(3), null)));
        assertThat(store.load(key).outputHistory().outputs().get(target).positions()).isEqualTo(moved.positions());

        clock.advance(WINDOW + 1);
        var exit = feed(processor, ROOT_ROWS, customer(4, "C1", "hidden")).getFirst();
        assertThat(exit.op()).isEqualTo(Op.DELETE);
        assertThat(exit.before()).containsEntry("number", "101");
        assertThat(exit.positions()).containsEntry("customer", new ChainPosition(at(4), null));
        var hidden = store.load(key).outputHistory().outputs().get(target);
        assertThat(hidden.visible()).isFalse();
        assertThat(hidden.positions()).containsAllEntriesOf(exit.positions()).containsEntry("policy", new ChainPosition(at(2), null));
        try (var rename = map.factory().get(); var visible = filter.factory().get()) {
            var replay = NestOutputReplay.inspect(store.load(key), TOPOLOGY, "doc", List.of(rename, visible));
            assertThat(replay.image()).isEmpty();
            assertThat(replay.positions()).isEqualTo(hidden.positions());
        }
    }

    @Test
    void foldedOutputReportsItsNestWorkAndEachFusedTransform() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("number"), List.of());
        var map = new NestBinding.OutputStage("rename", () -> row -> List.of(Envelope.insert(row.ts(), row.src(),
                Map.of("number", row.after().get("name")), null)));
        var filter = new NestBinding.OutputStage("visible", () -> row ->
                "hidden".equals(row.after().get("number")) ? List.of() : List.of(row));
        var definition = new PipelineNodeMetrics.Definition("controlled-nest-projection", List.of(
                new PipelineNodeMetrics.Node("doc", PipelineNodeMetrics.NodeKind.NEST),
                new PipelineNodeMetrics.Node("rename", PipelineNodeMetrics.NodeKind.TRANSFORM),
                new PipelineNodeMetrics.Node("visible", PipelineNodeMetrics.NodeKind.TRANSFORM)),
                List.of(), 1, Map.of());
        var context = new TestProcessorContext().setJobConfig(new JobConfig()
                .setArgument("tapstate.node-metrics-definition", definition));
        var processor = new AssemblerProcessor(TOPOLOGY.assembler(), TOPOLOGY.slots(), store, "doc", null, null,
                io.tapstate.runtime.engine.ReplayFloor.NONE, NestSettings.defaults(), clock,
                NestSendPolicy.within(WINDOW)).withOutputTargets(List.of(target)).withOutputStages(List.of(map, filter))
                .withLogicalNode("doc");
        processor.init(outbox, context);
        assertThat(feed(processor, ROOT_ROWS, customer(1, "C1", "100"))).singleElement()
                .satisfies(row -> assertThat(row.after()).containsEntry("number", "100"));
        assertThat(feed(processor, ROOT_ROWS, customer(2, "C1", "hidden"))).isEmpty();
        clock.advance(WINDOW + 1);
        assertThat(idle(processor)).singleElement().satisfies(row -> assertThat(row.op()).isEqualTo(Op.DELETE));

        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(1);
        while (Math.floorMod(System.currentTimeMillis(), 60_000) == 0) {
            if (System.nanoTime() >= deadline) throw new AssertionError("minute boundary did not advance");
            Thread.onSpinWait();
        }
        processor.close();
        var readings = new NodeReadings();
        processor.provideDynamicMetrics(metricDescriptor(), readings);
        assertThat(readings.value("doc", "node.processing.success.count")).isEqualTo(3L);
        assertThat(readings.value("rename", "node.processing.success.input.count")).isEqualTo(2L);
        assertThat(readings.value("rename", "node.processing.output.count")).isEqualTo(2L);
        assertThat(readings.value("visible", "node.processing.success.input.count")).isEqualTo(2L);
        assertThat(readings.value("visible", "node.processing.output.count")).isEqualTo(1L);
        assertThat(readings.value("visible", "node.processing.success.duration")).isPositive();
    }

    private static MetricDescriptorImpl metricDescriptor() {
        return new MetricDescriptorImpl(ADocumentGoesOutAtOnceAndThenOnceAWindowTest::metricDescriptor);
    }

    private static final class NodeReadings implements MetricsCollectionContext {
        private final Map<String, Long> values = new HashMap<>();

        long value(String node, String metric) {
            return values.getOrDefault(node + "/" + metric, 0L);
        }

        @Override
        public void collect(MetricDescriptor descriptor, String metric, ProbeLevel level, ProbeUnit unit, long value) {
            var tags = new HashMap<String, String>();
            descriptor.readTags(tags::put);
            values.merge(tags.get("logicalNode") + "/" + metric, value, Long::sum);
        }

        @Override
        public void collect(MetricDescriptor descriptor, Object source) {
            throw new AssertionError("Unexpected reflective metric collection");
        }

        @Override
        public void collect(MetricDescriptor descriptor, String metric, ProbeLevel level, ProbeUnit unit, double value) {
            throw new AssertionError("Unexpected nonintegral observation");
        }

        @Override
        public void collect(MetricDescriptor descriptor, long value) {
            throw new AssertionError("Unexpected unnamed observation");
        }

        @Override
        public void collect(MetricDescriptor descriptor, double value) {
            throw new AssertionError("Unexpected unnamed observation");
        }
    }

    @Test
    void deletingARootAfterItsChildWasRemovedUsesTheLastEmittedChildKey() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("policy_number"), List.of());
        var project = new NestBinding.OutputStage("firstPolicy", () -> event -> {
            var policies = policiesOf(event);
            if (policies.isEmpty()) return List.of();
            return List.of(Envelope.insert(event.ts(), event.src(),
                    Map.of("policy_number", policies.getFirst().get("policy_no")), null));
        });
        var processor = throttled(WINDOW).withOutputTargets(List.of(target)).withOutputStages(List.of(project));
        assertThat(feed(processor, FROM_POLICIES, policyElement(1, "C1", "P1"))).isEmpty();
        var first = feed(processor, ROOT_ROWS, customer(2, "C1", "Alice")).getFirst();
        assertThat(first.after()).containsEntry("policy_number", "PN-P1");

        var ref = new ElementRef(List.of("policies"), null, List.of("PN-P1"), List.of("P1"));
        var removal = new ChainPosition(at(3), "removed");
        var child = new NestElement(ref, null, at(3), Map.of("policy", removal));
        assertThat(feed(processor, FROM_POLICIES, new KeyedElement(List.of("C1"), child, 3))).isEmpty();
        var deleted = feed(processor, ROOT_ROWS, customerGone(4, "C1")).getFirst();
        assertThat(deleted.op()).isEqualTo(Op.DELETE);
        assertThat(deleted.before()).containsEntry("policy_number", "PN-P1");
        // A root tombstone carries the old key but does not acknowledge a child that never went out.
        assertThat(deleted.positions()).containsOnlyKeys("customer");
        var stored = store.load(List.of("C1"));
        assertThat(stored.lowestHeldByChain()).containsEntry("policy", removal);
        var last = stored.outputHistory().outputs().get(target);
        assertThat(last.visible()).isFalse();
        assertThat(last.positions().get("policy").order()).isEqualTo(at(1));
        clock.advance(WINDOW + 1);
        assertThat(idle(processor)).isEmpty();
    }

    @Test
    void inferredRootMustBeReleasedAndCoveredByEachInputsWriterBeforeProjection() throws Exception {
        var processor = throttled(WINDOW);
        var key = List.of("C1");
        var address = NestStateKeys.nameOf(key);
        var confirmed = Map.of(List.<String>of(), new ChainPosition(at(1), "root"),
                List.of("policies"), new ChainPosition(at(2), "child"));
        feed(processor, ROOT_ROWS, customer(1, "C1", "100"));
        feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1"));
        var pending = NestStateEncoding.encode(store.load(key));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inferredImage(
                address, pending, TOPOLOGY, "doc", List.of(), confirmed))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        clock.advance(WINDOW + 1);
        idle(processor);
        var original = NestStateEncoding.encode(store.load(key));
        for (var path : confirmed.keySet()) {
            var stale = new java.util.HashMap<>(confirmed);
            stale.put(path, new ChainPosition(at(0), null));
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inferredImage(
                    address, original, TOPOLOGY, "doc", List.of(event -> {
                        throw new AssertionError("ahead of a writer");
                    }), stale)).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        }
        var image = NestOutputReplay.inferredImage(address, original, TOPOLOGY, "doc", List.of(), confirmed);
        assertThat(image.orElseThrow()).containsEntry("name", "100").containsKey("policies");
        assertThat(NestOutputReplay.inferredImage(address, original, TOPOLOGY, "doc",
                List.of(event -> List.of()), confirmed)).isEmpty();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inspectStored(
                address, original, TOPOLOGY, "doc", List.of())).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        assertThat(store.load(key).outputHistory()).isNull();
    }

    @Test
    void firstSelectionUsesTheVerifiedWriterCutoffAndMovesFromTheStoppedBusinessKey() throws Exception {
        var key = List.of("C1");
        var address = NestStateKeys.nameOf(key);
        var original = new NestBinding.OutputTarget("names", "people", "old", List.of("customer_id"), List.of());
        var selected = new NestBinding.OutputTarget("names", "people", "new", List.of("name"), List.of("customer_id"));
        var compiled = new NestBinding.CompiledStep(TOPOLOGY, NestSettings.defaults(), List.of(original), List.of());
        var aliases = Map.of("customer", "customers", "policy", "policies", "claim", "claims");
        var cutoff = Map.of("customers", new ChainPosition(at(8), "customers-8"),
                "policies", new ChainPosition(at(4), "policies-4"), "claims", new ChainPosition(at(3), "claims-3"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> new NestOutputReplay.InferredCutoff(compiled, aliases,
                Map.of("customers", cutoff.get("customers")))).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        var baseline = new NestOutputReplay.InferredCutoff(compiled, aliases, cutoff);
        var first = throttled(0);
        feed(first, ROOT_ROWS, customer(1, "C1", "100"));
        feed(first, FROM_POLICIES, policyElement(2, "C1", "P1"));
        var bytes = NestStateEncoding.encode(store.load(key));
        var candidate = baseline.candidate(address, bytes, "doc", List.of()).prepare(List.of(selected));
        assertThat(store.load(key).outputHistory()).isNull();
        var replay = NestOutputReplay.inspectStored(address, candidate, TOPOLOGY, "doc", List.of());
        assertThat(replay.positions()).isEqualTo(cutoff);
        assertThat(replay.targets()).containsExactly(selected);
        store.save(key, (RootAssembly) NestStateMapStore.decodeState(TOPOLOGY.assembler().mapName(), candidate));
        var resumed = throttled(0).withOutputTargets(List.of(selected));
        var move = feed(resumed, ROOT_ROWS, customer(9, "C1", "101")).getFirst();
        assertThat(move.op()).isEqualTo(Op.UPDATE);
        assertThat(move.before()).containsEntry("name", "100").containsEntry("customer_id", "C1");
        assertThat(move.after()).containsEntry("name", "101");
        assertThat(feed(resumed, ROOT_ROWS, customerGone(10, "C1")).getFirst().before()).containsEntry("name", "101");
    }

    @Test
    void removingLastSelectionDropsItsHistoryAndReselectingUsesTheLatestInferredOutput() throws Exception {
        var key = List.of("C1");
        var address = NestStateKeys.nameOf(key);
        var business = new NestBinding.OutputTarget("names", "people", "business", List.of("name"), List.of("customer_id"));
        var inferred = new NestBinding.OutputTarget("names", "people", "inferred", List.of("customer_id"), List.of());
        var peer = new NestBinding.OutputTarget("ids", "customers", "peer", List.of("customer_id"), List.of());
        var explicit = List.of(business, peer);
        var defaults = List.of(inferred, peer);
        feed(throttled(0).withOutputTargets(explicit), ROOT_ROWS, customer(1, "C1", "100"));
        byte[] original = NestStateEncoding.encode(store.load(key));
        var stored = NestOutputReplay.readStored(address, original, TOPOLOGY, "doc", List.of());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> stored.prepareInferred(List.of(inferred)))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        var bytes = stored.prepareInferred(defaults);
        assertThat(bytes.length).isLessThan(original.length);
        assertThat(NestOutputReplay.inspectStored(address, original, TOPOLOGY, "doc", List.of()).targets())
                .containsExactlyInAnyOrder(business, peer);
        var restored = (RootAssembly) NestStateMapStore.decodeState(TOPOLOGY.assembler().mapName(), bytes);
        assertThat(restored.outputHistory()).isNull();
        store.save(key, restored);
        feed(throttled(0), ROOT_ROWS, customer(2, "C1", "101"));
        assertThat(store.load(key).outputHistory()).isNull();
        var compiled = new NestBinding.CompiledStep(TOPOLOGY, NestSettings.defaults(), defaults, List.of());
        var cutoff = new NestOutputReplay.InferredCutoff(compiled,
                Map.of("customer", "customer", "policy", "policy", "claim", "claim"),
                Map.of("customer", new ChainPosition(at(2), "c2"), "policy", new ChainPosition(at(1), "p1"),
                        "claim", new ChainPosition(at(1), "a1")));
        var selected = cutoff.candidate(address, NestStateEncoding.encode(store.load(key)), "doc", List.of()).prepare(explicit);
        store.save(key, (RootAssembly) NestStateMapStore.decodeState(TOPOLOGY.assembler().mapName(), selected));
        var move = feed(throttled(0).withOutputTargets(explicit), ROOT_ROWS, customer(3, "C1", "102")).getFirst();
        assertThat(move.before()).containsEntry("name", "101");
        assertThat(move.after()).containsEntry("name", "102");
    }

    @Test
    void stoppedRootMustMatchItsAddressBeforeAnyProjection() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of());
        var processor = throttled(0).withOutputTargets(List.of(target));
        feed(processor, ROOT_ROWS, customer(1, "C1", "100"));
        var bytes = NestStateEncoding.encode(store.load(List.of("C1")));
        var other = NestStateKeys.nameOf(List.of("C2"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inferredImage(
                NestStateKeys.nameOf(List.of("C1")), bytes, TOPOLOGY, "doc", List.of(),
                Map.of(List.of(), new ChainPosition(at(1), "root"))))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inspectStored(other, bytes,
                TOPOLOGY, "doc", List.of(event -> { throw new AssertionError("wrong document projected"); })))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inspectStored(other,
                NestStateEncoding.encode(Map.of("wrong", "state type")), TOPOLOGY, "doc", List.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inspectStored(other,
                Arrays.copyOf(bytes, bytes.length / 2), TOPOLOGY, "doc", List.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE));
    }

    @Test
    void stoppedRekeyBuildsEveryDestinationFromOneReleasedImageAndLeavesOriginalReadable() throws Exception {
        var old = new NestBinding.OutputTarget("names", "people", "old", List.of("name"), List.of());
        var next = new NestBinding.OutputTarget("names", "people", "new", List.of("customer_id"), List.of());
        var peer = new NestBinding.OutputTarget("ids", "customers", "id", List.of("customer_id"), List.of());
        var key = List.of("C1");
        var address = NestStateKeys.nameOf(key);
        feed(throttled(0).withOutputTargets(List.of(old, peer)), ROOT_ROWS, customer(1, "C1", "100"));
        var original = NestStateEncoding.encode(store.load(key));
        var stored = NestOutputReplay.readStored(address, original, TOPOLOGY, "doc", List.of());
        var wrong = new NestBinding.OutputTarget("names", "other", "new", next.key(), List.of());
        var missing = new NestBinding.OutputTarget("names", "people", "new", List.of("unknown"), List.of());
        for (var invalid : List.of(List.of(next), List.of(next, next), List.of(wrong, peer), List.of(peer, missing))) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> stored.prepare(invalid))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        }
        var destinations = List.of(next, peer);
        var bytes = stored.prepare(destinations);
        var replay = NestOutputReplay.inspectStored(address, bytes, TOPOLOGY, "doc", List.of());
        assertThat(replay.targets()).containsExactlyInAnyOrder(next, peer);
        assertThat(replay.positions()).isEqualTo(stored.replay().positions());
        assertThat(NestOutputReplay.inspectStored(address, original, TOPOLOGY, "doc", List.of()).targets())
                .containsExactlyInAnyOrder(old, peer);
        store.save(key, (RootAssembly) NestStateMapStore.decodeState(TOPOLOGY.assembler().mapName(), bytes));
        var deleted = feed(throttled(0).withOutputTargets(destinations), ROOT_ROWS, customerGone(2, "C1")).getFirst();
        assertThat(deleted.before()).containsExactlyEntriesOf(Map.of("customer_id", "C1"));
        var gone = NestOutputReplay.readStored(address, NestStateEncoding.encode(store.load(key)), TOPOLOGY, "doc", List.of());
        var reverted = NestOutputReplay.inspectStored(address, gone.prepare(List.of(old, peer)), TOPOLOGY, "doc", List.of());
        assertThat(reverted.image()).isEmpty();
        assertThat(reverted.positions().get("customer").order()).isEqualTo(at(2));
    }

    @Test
    void onlyReleasedDocumentsAdvanceEachTargetKeyAcrossWindowsAndRestarts() throws Exception {
        var byName = new NestBinding.OutputTarget("names", "people", "name-origin",
                List.of("name"), List.of("customer_id"));
        var byId = new NestBinding.OutputTarget("ids", "customers", "id-origin",
                List.of("customer_id"), List.of());
        var destinations = List.of(byName, byId);
        var processor = throttled(WINDOW).withOutputTargets(destinations);
        assertThat(feed(processor, ROOT_ROWS, customer(1, "C1", "100")).getFirst().op()).isEqualTo(Op.INSERT);
        assertThat(feed(processor, ROOT_ROWS, customer(2, "C1", "101"))).isEmpty();
        assertThat(feed(processor, ROOT_ROWS, customer(3, "C1", "102"))).isEmpty();
        var key = List.of("C1");
        var held = store.load(key);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> NestOutputReplay.inspectStored(
                NestStateKeys.nameOf(key), NestStateEncoding.encode(held), TOPOLOGY, "doc", List.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        var previous = held.outputHistory().outputs();
        assertThat(previous.get(byName).values()).containsEntry("name", "100");
        assertThat(previous.get(byId).values()).containsExactlyEntriesOf(Map.of("customer_id", "C1"));
        assertThat(previous.get(byName).positions().get("customer").order()).isEqualTo(at(1));
        clock.advance(WINDOW + 1);
        var changed = idle(processor).getFirst();
        assertThat(changed.op()).isEqualTo(Op.UPDATE);
        assertThat(changed.before()).containsEntry("name", "100").containsEntry("customer_id", "C1");
        assertThat(changed.after()).containsEntry("name", "102");
        var bytes = NestStateEncoding.encode(store.load(key));
        store.save(key, (RootAssembly) NestStateMapStore.decodeState(TOPOLOGY.assembler().mapName(), bytes));
        var replay = NestOutputReplay.inspectStored(NestStateKeys.nameOf(key), bytes, TOPOLOGY, "doc", List.of());
        assertThat(replay.rootPresent()).isTrue();
        assertThat(replay.image()).contains(changed.after());
        assertThat(replay.positions().get("customer").order()).isEqualTo(at(3));
        assertThat(replay.targets()).containsExactlyInAnyOrderElementsOf(destinations);
        var restarted = throttled(WINDOW).withOutputTargets(destinations);
        var deleted = feed(restarted, ROOT_ROWS, customerGone(4, "C1")).getFirst();
        assertThat(deleted.op()).isEqualTo(Op.DELETE);
        assertThat(deleted.before()).containsEntry("name", "102").containsEntry("customer_id", "C1");
        assertThat(store.load(key).outputHistory().outputs().values()).allSatisfy(last -> {
            assertThat(last.visible()).isFalse();
            assertThat(last.positions().get("customer").order()).isEqualTo(at(4));
        });
        var tombstone = NestOutputReplay.inspectStored(NestStateKeys.nameOf(key), NestStateEncoding.encode(store.load(key)),
                TOPOLOGY, "doc", List.of());
        assertThat(tombstone.rootPresent()).isFalse();
        assertThat(tombstone.image()).isEmpty();
        assertThat(tombstone.positions().get("customer").order()).isEqualTo(at(4));
        assertThat(feed(restarted, ROOT_ROWS, customer(5, "C1", "103")).getFirst().op()).isEqualTo(Op.INSERT);
    }

    @Test
    void businessKeyCanMoveLocallyButAnUntrackedRootCannotBeRecreatedAtANewAddress() throws Exception {
        var target = new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of());
        var processor = throttled(0).withOutputTargets(List.of(target));
        feed(processor, ROOT_ROWS, customer(1, "C1", "100"));
        var update = Envelope.update(2, "customer", row("customer_id", "C1"),
                row("customer_id", "C1", "name", "101"), null).withOrder(at(2));
        var output = feed(processor, ROOT_ROWS, update).getFirst();
        assertThat(output.before()).containsEntry("name", "100");
        assertThat(output.after()).containsEntry("name", "101");
        var move = Envelope.update(3, "customer", row("customer_id", "C1"),
                row("customer_id", "C2", "name", "102"), null).withOrder(at(3));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(processor, ROOT_ROWS, move))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        assertThat(store.load(List.of("C1")).outputHistory().outputs().get(target).values()).containsEntry("name", "101");
        assertThat(store.load(List.of("C2"))).isNull();
        assertThat(drained()).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"C2,1,original", ",1,original", "C1,2,original", "C1,1,different"})
    void aSharedDeleteCannotCombineContradictoryTargetHistories(String peerId, long sequence, String token)
            throws Exception {
        var byName = new NestBinding.OutputTarget("names", "people", "name-origin",
                List.of("name"), List.of("customer_id"));
        var byId = new NestBinding.OutputTarget("ids", "customers", "id-origin", List.of("customer_id"), List.of());
        var destinations = List.of(byName, byId);
        feed(throttled(0).withOutputTargets(destinations), ROOT_ROWS, customer(1, "C1", "100")
                .withPositions(Map.of("customer", new ChainPosition(at(1), "original"))));

        var key = List.of("C1");
        var root = store.load(key);
        var original = root.outputHistory().outputs().get(byName);
        assertThat(original.positions()).containsEntry("customer", new ChainPosition(at(1), "original"));
        var peer = new NestOutputHistory.Last(peerId != null, peerId == null ? Map.of() : Map.of("customer_id", peerId),
                Map.of("customer", new ChainPosition(at(sequence), token)));
        var inconsistent = new NestOutputHistory(1, Map.of(byName, original, byId, peer));
        root.outputHistory(inconsistent);
        try (var input = new java.io.ObjectInputStream(new java.io.ByteArrayInputStream(StateWaveSize.encode(root)))) {
            store.save(key, (RootAssembly) input.readObject());
        }
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NestOutputReplay.inspect(store.load(key), TOPOLOGY, "doc", List.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        var restarted = throttled(0).withOutputTargets(destinations);
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(restarted, ROOT_ROWS, customerGone(2, "C1")))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        assertThat(drained()).isEmpty();
        assertThat(store.load(key).outputHistory()).isEqualTo(inconsistent);
    }

    @Test
    void aStoredRootWithoutHistoryCannotInventItsLastOutput() throws Exception {
        var legacy = throttled(WINDOW);
        feed(legacy, ROOT_ROWS, customer(1, "C1", "100"));
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                NestOutputReplay.inspect(store.load(List.of("C1")), TOPOLOGY, "doc", List.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        var selected = throttled(WINDOW).withOutputTargets(List.of(
                new NestBinding.OutputTarget("names", "people", "origin", List.of("name"), List.of())));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> feed(selected, ROOT_ROWS, customer(2, "C1", "101")))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        assertThat(drained()).isEmpty();
    }

    @Test
    void theFirstChangeToADocumentGoesOutAtOnce() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);

        assertThat(feed(processor, ROOT_ROWS, customer(1, "C1", "Ada")))
                .describedAs("a document nobody has been writing to pays no latency for the window: it is "
                        + "the leading edge that opens one, not something that waits for one")
                .hasSize(1);
    }

    @Test
    void aChangeInsideTheWindowIsHeldBackRatherThanSent() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));

        clock.advance(WINDOW - 1);

        assertThat(feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1")))
                .describedAs("inside the window the change is folded into what goes out at the end of it, "
                        + "which is the whole point: the resend unit is the document, not the change")
                .isEmpty();
    }

    @Test
    void whatTheWindowHeldBackGoesOutWhenItRunsOut() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(WINDOW - 1);
        feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1"));

        assertThat(idle(processor))
                .describedAs("the window has not run out yet, so nothing is due")
                .isEmpty();

        clock.advance(2);

        assertThat(idle(processor))
                .describedAs("nothing else will arrive to carry it: a change folded into a window that "
                        + "nobody flushes is a document left stale on the sink with every count green")
                .hasSize(1);
    }

    @Test
    void theDocumentThatGoesOutAtTheEndOfAWindowCarriesEveryChangeItHeld() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(3, "C1", "P2"));

        clock.advance(WINDOW);
        List<Envelope> out = idle(processor);

        assertThat(out).hasSize(1);
        assertThat(policiesOf(out.get(0)))
                .describedAs("folding is safe only because what goes out is the state and not the change: "
                        + "one document at the end of the window has to hold both policies, or the window "
                        + "has skipped a version rather than merged it")
                .hasSize(2);
    }

    @Test
    void aWindowThatRunsOutWithNothingHeldBackSendsNothing() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));

        clock.advance(WINDOW * 10);

        assertThat(idle(processor))
                .describedAs("a window closing is not itself a change; re-sending the last document each "
                        + "time one runs out would turn an idle nest into a steady write load")
                .isEmpty();
    }

    @Test
    void aChangeAfterTheWindowHasRunOutGoesOutAtOnceAgain() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(WINDOW * 10);
        idle(processor);

        assertThat(feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1")))
                .describedAs("a root that changes once an hour must pay nothing for the window at all - "
                        + "leading edge again, not a wait for the next boundary")
                .hasSize(1);
    }

    @Test
    void aDeletedRootGoesOutAtOnceEvenInsideAWindow() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(1);

        List<Envelope> out = feed(processor, ROOT_ROWS, customerGone(2, "C1"));

        assertThat(out)
                .describedAs("holding a deletion back is not the same as holding a version back: the key it "
                        + "names can be gone before the window ends, and what was folded into it then names "
                        + "nothing")
                .hasSize(1);
        assertThat(out.get(0).op()).isEqualTo(Op.DELETE);
    }

    @Test
    void theWindowIsOverOnceADeletionHasGoneOut() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(1);
        feed(processor, ROOT_ROWS, customerGone(2, "C1"));
        clock.advance(1);

        assertThat(feed(processor, ROOT_ROWS, customer(3, "C1", "Ada")))
                .describedAs("the deletion ended the window rather than being sent inside it, so the row "
                        + "that brings the document back is a leading edge of its own")
                .hasSize(1);
    }

    @Test
    void everyChangeToAnAppendRootGoesOutOnItsOwn() throws Exception {
        AssemblerProcessor processor = started(APPEND, NestSendPolicy.everyChange());

        List<Envelope> out = feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"), customer(2, "C1", "Adah"));

        assertThat(out)
                .describedAs("under append every send is a new record, so folding two versions into one is "
                        + "not a saved write but a lost row - and one drain carrying both is exactly where "
                        + "that happens without a window being involved at all")
                .hasSize(2);
    }

    @Test
    void aBusyVertexStillLetsGoOfWhatTheWindowRanOutOn() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1"));
        clock.advance(WINDOW);

        // Another root arriving, and no idle turn anywhere: a vertex fed steadily is never asked to make
        // progress with an empty inbox, which is exactly when the sweep would be the only thing running.
        List<Envelope> out = feed(processor, ROOT_ROWS, customer(3, "C2", "Bo"));

        assertThat(out)
                .describedAs("C2's own leading edge, and C1's window running out - a nest under load would "
                        + "otherwise hold every folded document until the load stopped")
                .hasSize(2);
    }

    @Test
    void aRunThatEndsSendsWhatItsWindowsWereStillHolding() throws Exception {
        AssemblerProcessor processor = throttled(WINDOW);
        feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"));
        clock.advance(1);
        feed(processor, FROM_POLICIES, policyElement(2, "C1", "P1"));

        // Not one millisecond further on: what ends this is the inputs running out, not the window.
        processor.complete();

        assertThat(drained())
                .describedAs("no drain and no idle turn is coming once the inputs are done, so a version "
                        + "left folded here is one nobody will ever see - and a finite run would end with "
                        + "the sink holding the version before it and nothing reported")
                .hasSize(1);
    }

    @Test
    void changesToAnUpsertRootInOneDrainStillGoOutAsOneDocument() throws Exception {
        AssemblerProcessor processor = throttled(0);

        assertThat(feed(processor, ROOT_ROWS, customer(1, "C1", "Ada"), customer(2, "C1", "Adah")))
                .describedAs("the control for the test above: with no window at all an upsert root still "
                        + "folds a drain into one document, so that test is pinning the append rule rather "
                        + "than the window")
                .hasSize(1);
    }
}
