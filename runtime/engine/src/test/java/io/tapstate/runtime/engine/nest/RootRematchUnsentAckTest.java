package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertAll;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.RootRematchSinkProbe;
import io.tapstate.runtime.engine.SettledPositions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RootRematchUnsentAckTest {
    private HazelcastInstance member;

    @AfterEach void closeMember() { if (member != null) member.shutdown(); }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void aRootRenameMustNotStrandTheLastUnsentChildPosition(boolean selectedTarget, boolean cold) throws Exception {
        var tree = NestTopology.compile("p", "doc", nest(new NestRoot("customer", List.of("customer_id"), null, true,
                List.of(embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))))),
                alias -> new NestTable(alias, List.of(alias.equals("customer") ? "customer_id" : "policy_id")));
        var root = row("customer_id", "C1", "name", "first");
        var firstPolicy = row("policy_id", "P1", "customer_id", "C1", "policy_no", "PN1", "amount", 10);
        var currentPolicy = new AtomicReference<>(firstPolicy);
        var rows = new NestBinding.ReplicaSnapshotRows() {
            public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> requested) {
                var found = new ArrayList<NestBinding.SnapshotChild>();
                if (requested.getFirst().after().get("customer_id").equals("C1"))
                    found.add(new NestBinding.SnapshotChild(1, Envelope.read(1, "policy", currentPolicy.get(), null)
                            .withOrder(SourceOrder.snapshotRow(1))));
                return Optional.of(found);
            }
            public Set<Integer> coveredOrdinals() { return Set.of(1); }
            public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
            public Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> selected) {
                return Map.of(selected.keySet().iterator().next(), currentPolicy.get());
            }
        };
        var config = new com.hazelcast.config.Config().setClusterName(UUID.randomUUID().toString());
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().setPort(0);
        member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
        var clock = new AtomicLong();
        var documents = new HeapNestStore<RootAssembly>();
        var stores = HeapNestStores.onHeap();
        var oldOutput = new TestOutbox(128);
        var newOutput = new TestOutbox(128);
        var oldOwner = assembler(tree, documents, stores, oldOutput, clock, rows, selectedTarget);
        try (var sink = new RootRematchSinkProbe(selectedTarget)) {
            oldOwner.process(0, new TestInbox(List.of(Envelope.insert(1, "customer", root, null)
                    .withPosition(point(10, "root-10")))));
            sink.accept(drain(oldOutput));
            oldOwner.process(1, new TestInbox(List.of(Envelope.update(1, "policy", firstPolicy, firstPolicy, null)
                    .withPosition(point(100, "policy-100")))));
            clock.set(1001);
            oldOwner.tryProcess();
            sink.accept(drain(oldOutput));
            sink.bound("policy", 100);
            assertThat(sink.acknowledged.get("policy")).isEqualTo(point(100, "policy-100"));
            assertThat(sink.target).containsKey("C1");

            var edited = row("policy_id", "P1", "customer_id", "C1", "policy_no", "PN1", "amount", 20);
            currentPolicy.set(edited);
            clock.set(1002);
            oldOwner.process(1, new TestInbox(List.of(Envelope.update(2, "policy", firstPolicy, edited, null)
                    .withPosition(point(101, "policy-101")))));
            assertThat(drain(oldOutput)).isEmpty();
            sink.block();
            var move = Envelope.update(3, "customer", root, row("customer_id", "C2", "name", "first"), null)
                    .withPosition(point(20, "root-20"));
            var dispatchOutput = new TestOutbox(16);
            var dispatch = new RootMoveDispatcher(tree.assembler(), NestSettings.defaults(), clock::get, null, null);
            dispatch.withRootHandoverTransport(member);
            dispatch.init(dispatchOutput, new TestProcessorContext());
            try {
                dispatch.process(0, new TestInbox(List.of(move)));
                var routed = drain(dispatchOutput);
                assertThat(routed).hasSize(2);
                var ticket = (RootMoveAcks.Ticket) ((Tuple2<?, ?>) routed.getFirst()).f0();
                oldOwner.process(0, new TestInbox(List.of(routed.getFirst())));
                var parkedStore = stores.forParking(tree.assembler());
                var address = ParkedSubtree.At.ofRoot(List.of("C2"));
                var parked = parkedStore.load(address);
                assertThat(parked).isNotNull();
                var transferred = new LinkedHashMap<String, ChainPosition>();
                var fields = new ArrayList<Map<String, Object>>();
                for (int piece = 0; piece <= parked.batches(); piece++) {
                    var at = piece == 0 ? address : address.piece(piece);
                    var state = parkedStore.load(at);
                    var restored = cold ? (ParkedSubtree) NestStateEncoding.decode("parked", NestStateEncoding.encode(state)) : state;
                    assertThat(restored).isEqualTo(state);
                    if (cold) parkedStore.save(at, restored);
                    for (var change : restored.changes()) {
                        SettledPositions.fold(transferred, change.positions());
                        fields.add(change.fields());
                    }
                }
                if (cold) documents.save(List.of("C1"), (RootAssembly) NestStateEncoding.decode("root",
                        NestStateEncoding.encode(documents.load(List.of("C1")))));
                if (selectedTarget) {
                    assertThat(parked.transfer().move().ticket()).isEqualTo(ticket);
                    assertThat(parked.transfer().history().outputs().values()).allSatisfy(last ->
                            assertThat(last.positions().get("policy")).isEqualTo(point(100, "policy-100")));
                    var wrong = new RootMoveAcks.Ticket(ticket.member(), UUID.randomUUID(), ticket.sequence());
                    var rejectedOutput = new TestOutbox(16);
                    var rejected = assembler(tree, documents, stores, rejectedOutput, clock, rows, true);
                    var inbox = new TestInbox(List.of(Tuple2.tuple2(wrong, RootMoveAcks.payload(routed.get(1)))));
                    assertThatThrownBy(() -> rejected.process(0, inbox)).isInstanceOfSatisfying(TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
                    assertThat(inbox.size()).isOne();
                    assertThat(rejectedOutput.queue(0)).isEmpty();
                    assertThat(documents.load(List.of("C2"))).isNull();
                }
                var newOwner = assembler(tree, documents, stores, newOutput, clock, rows, selectedTarget);
                newOwner.process(0, new TestInbox(List.of(routed.get(1))));
                newOwner.tryProcess();
                var emitted = new ArrayList<Object>(drain(oldOutput));
                emitted.addAll(drain(newOutput));
                assertThat(emitted).anyMatch(value -> value instanceof Envelope row
                        && row.after() != null && "C2".equals(row.after().get("customer_id")));
                sink.accept(emitted);
                sink.bound("customer", 900);
                sink.bound("policy", 900);
                assertThat(sink.acknowledged.get("policy")).isEqualTo(point(100, "policy-100"));
                assertThat(sink.target).doesNotContainKey("C2");
                if (!sink.awaiting("C2")) sink.releaseOne();
                assertThat(sink.awaiting("C2")).as("the emitted replacement has reached the writer but has not succeeded").isTrue();
                assertThat(sink.acknowledged.get("policy")).isEqualTo(point(100, "policy-100"));
                assertThat(sink.target).doesNotContainKey("C2");
                sink.releaseAll();
                clock.set(10000);
                for (int tick = 0; tick < 3; tick++) {
                    oldOwner.tryProcess();
                    newOwner.tryProcess();
                    var idle = new ArrayList<Object>(drain(oldOutput));
                    idle.addAll(drain(newOutput));
                    sink.accept(idle);
                    sink.pump();
                }
                assertAll(
                        () -> assertThat(transferred).containsEntry("policy", point(101, "policy-101")),
                        () -> assertThat(fields).allSatisfy(value -> assertThat(value).isEmpty()),
                        () -> assertThat(sink.acknowledged.get("policy")).isEqualTo(point(101, "policy-101")),
                        () -> assertThat(sink.target).containsOnlyKeys("C2"),
                        () -> assertThat(sink.target.get("C2")).containsEntry("policies", List.of()),
                        () -> assertThat(documents.load(List.of("C1")).elements()).isEqualTo(1));
            } finally { dispatch.close(); }
        }
    }

    private AssemblerProcessor assembler(NestTopology tree, HeapNestStore<RootAssembly> documents,
            NestBinding.NestStores stores, TestOutbox output, AtomicLong clock, NestBinding.ReplicaSnapshotRows rows,
            boolean selected) throws Exception {
        var result = new AssemblerProcessor(tree.assembler(), tree.slots(), documents, "doc", null, null,
                ReplayFloor.NONE, NestSettings.defaults(), clock::get, NestSendPolicy.within(1000),
                stores.forParking(tree.assembler())).withReplicaSnapshotRows(rows).withRootHandoverTransport(member);
        if (selected) result.withOutputTargets(List.of(new NestBinding.OutputTarget("sink", "customers", "origin",
                List.of("customer_id"), List.of())));
        result.init(output, new TestProcessorContext());
        return result;
    }

    private static ChainPosition point(long seq, String token) { return new ChainPosition(new SourceOrder(1, seq), token); }

    private static List<Object> drain(TestOutbox output) {
        var result = new ArrayList<Object>();
        output.drainQueueAndReset(0, result, false);
        return result;
    }
}
