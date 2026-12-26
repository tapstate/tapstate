package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.runtime.engine.SettledPositions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class NestKeyOnlyDeleteReplayTest {
    @ParameterizedTest @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void replayedDeletionWithdrawsEveryParentAfterTheFirstRootWasDelivered(boolean completeBefore,
            boolean registrationAhead) throws Exception {
        var payments = new Embed("payments", Map.of("owner", "bucket"), EmbedAs.ARRAY, "payments", List.of("payment_id"),
                null, null, true, null, Map.of("total", RollupField.of(RollupFunction.SUM, "$amount", null, null, 0)));
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), payments),
                alias -> new NestTable(alias, List.of(alias.equals("parents") ? "id" : "payment_id"),
                        List.of(), List.of(), Map.of("amount", ValueType.INT64)));
        assertThat(tree.requiresMembership()).isTrue();
        var source = new LinkedHashMap<String, Map<Object, Map<String, Object>>>();
        source.put("parents", new LinkedHashMap<>());
        source.put("payments", new LinkedHashMap<>());
        source.get("parents").put(1, row("id", 1, "bucket", 7, "note", "first"));
        source.get("parents").put(2, row("id", 2, "bucket", 7, "note", "second"));
        var payment = row("payment_id", 11, "owner", 7, "amount", 10);
        source.get("payments").put(11, payment);
        var readers = new LinkedHashMap<String, NestBinding.RowSource>();
        for (String alias : source.keySet()) readers.put(alias, new NestBinding.RowSource() {
            public List<String> key() { return List.of(alias.equals("parents") ? "id" : "payment_id"); }
            public Object scope() { return alias; }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                var result = new LinkedHashMap<Object, Map<String, Object>>();
                keys.forEach((identity, key) -> {
                    var value = source.get(alias).get(key.get(key().getFirst()));
                    if (value != null) result.put(identity, value);
                });
                return result;
            }
        });
        var bindings = new NestBinding.ReplicaLookups() {
            public NestBinding.ReplicaLookup bind(HazelcastInstance member, NestLookup lookup) { return null; }
            public Map<String, NestBinding.RowSource> bindRows(HazelcastInstance member, NestVertex root) { return readers; }
        };
        var stores = new Stores();
        var sink = new LinkedHashMap<Integer, Map<String, Object>>();
        var assemblerOutput = new TestOutbox(16);
        var assembler = assembler(tree, stores, assemblerOutput, readers);
        var setupOutput = new TestOutbox(16);
        var setup = processor(tree, stores, bindings, setupOutput);
        setup.process(1, new TestInbox(List.of(read("payments", payment))));
        deliver(assembler, assemblerOutput, drain(setupOutput), sink);
        for (var parent : source.get("parents").values()) {
            setup.process(0, new TestInbox(List.of(read("parents", parent))));
            deliver(assembler, assemblerOutput, drain(setupOutput), sink);
        }
        assertThat(sink).hasSize(2);
        assertThat(sink.values()).allSatisfy(document -> assertThat(((Number) document.get("total")).intValue()).isEqualTo(10));
        source.get("payments").clear();
        var deletion = Envelope.delete(1, "payments", completeBefore ? payment : row("payment_id", 11), null)
                .withPosition(new ChainPosition(new SourceOrder(1, 101), "delete-101"));
        var partialOutput = new TestOutbox(registrationAhead ? 16 : 1);
        var partial = processor(tree, stores, bindings, partialOutput);
        partial.process(1, new TestInbox(List.of(deletion)));
        var offered = drain(partialOutput);
        if (registrationAhead) assertThat(offered).hasSize(2);
        var first = List.of(offered.getFirst());
        assertThat(first).singleElement().isInstanceOf(Tuple2.class);
        assertThat(((NestMembership.Update) ((Tuple2<?, ?>) first.getFirst()).f1()).last()).isFalse();
        deliver(assembler, assemblerOutput, first, sink);
        assertThat(sink.values()).extracting(document -> ((Number) document.get("total")).intValue())
                .containsExactlyInAnyOrder(0, 10);
        if (registrationAhead) {
            var replacement = row("payment_id", 11, "owner", 9, "amount", 20);
            source.get("payments").put(11, replacement);
            partial.process(1, new TestInbox(List.of(Envelope.insert(2, "payments", replacement, null)
                    .withPosition(new ChainPosition(new SourceOrder(1, 102), "insert-102")))));
            drain(partialOutput);
        }
        // Discard both processors and their cursor. The persistent stores encode/decode every access.
        assembler = assembler(tree, stores, assemblerOutput, readers);
        var replayOutput = new TestOutbox(16);
        var replay = processor(tree, stores, bindings, replayOutput);
        replay.process(1, new TestInbox(List.of(deletion)));
        var recovered = drain(replayOutput);
        var marker = recovered.stream().filter(SettledPositions.class::isInstance).map(SettledPositions.class::cast).toList();
        deliver(assembler, assemblerOutput, recovered, sink);
        System.out.println("KEY_ONLY_DELETE completeBefore=" + completeBefore + " registrationAhead=" + registrationAhead + " replay=" + recovered
                + " settled=" + marker + " target=" + sink);
        assertThat(sink.values()).allSatisfy(document -> {
            assertThat((List<?>) document.get("payments")).isEmpty();
            assertThat(((Number) document.get("total")).intValue()).isZero();
        });
    }

    private static NestMembershipProcessor processor(NestTopology tree, Stores stores,
            NestBinding.ReplicaLookups bindings, TestOutbox output) throws Exception {
        var result = new NestMembershipProcessor(tree, NestSettings.defaults(), stores,
                Map.of(0, "parents", 1, "payments"), null, Map.of()).withReplicas(bindings);
        result.init(output, new TestProcessorContext());
        return result;
    }

    private static AssemblerProcessor assembler(NestTopology tree, Stores stores, TestOutbox output,
            Map<String, NestBinding.RowSource> readers) throws Exception {
        var result = new AssemblerProcessor(tree.assembler(), tree.slots(), stores.documents, "doc")
                .withRelations(new NestRelations(tree, readers));
        result.init(output, new TestProcessorContext());
        return result;
    }

    private static void deliver(AssemblerProcessor assembler, TestOutbox output, List<Object> updates,
            Map<Integer, Map<String, Object>> sink) {
        assembler.process(0, new TestInbox(updates));
        for (Object value : drain(output)) if (value instanceof Envelope event) {
            if (event.after() == null) sink.remove((Integer) event.before().get("id"));
            else sink.put((Integer) event.after().get("id"), event.after());
        }
    }

    private static List<Object> drain(TestOutbox output) {
        var result = new ArrayList<Object>();
        output.drainQueueAndReset(0, result, false);
        return result;
    }

    private static Envelope read(String alias, Map<String, Object> value) {
        return Envelope.read(0, alias, value, null).withOrder(SourceOrder.snapshotRow(1));
    }

    private static final class Stores implements NestBinding.NestStores {
        final Cold<NestMember> members = new Cold<>();
        final Cold<Set<Object>> links = new Cold<>();
        final Cold<RootAssembly> documents = new Cold<>();
        public NestStore<NestMember> forMembers(NestVertex root) { return members; }
        public NestStore<Set<Object>> forLinks(NestVertex root) { return links; }
        public NestStore<RootAssembly> forAssembler(NestVertex root) { return documents; }
        public NestStore<ResolverState> forResolver(NestVertex vertex) { throw new AssertionError(); }
        public NestStore<ParkedSubtree> forParking(NestVertex vertex) { throw new AssertionError(); }
    }

    private static final class Cold<T> implements NestStore<T> {
        private final Map<String, byte[]> bytes = new LinkedHashMap<>();
        public void save(Object key, T value) { bytes.put(NestStateKeys.nameOf(key), NestStateEncoding.encode(value)); }
        @SuppressWarnings("unchecked") public T load(Object key) {
            var value = bytes.get(NestStateKeys.nameOf(key));
            return value == null ? null : (T) NestStateEncoding.decode("deletion", value);
        }
        public void remove(Object key) { bytes.remove(NestStateKeys.nameOf(key)); }
        public long count() { return bytes.size(); }
    }
}
