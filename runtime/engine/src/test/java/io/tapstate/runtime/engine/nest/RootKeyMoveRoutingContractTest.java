package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.NestRoot;
import io.tapstate.runtime.engine.ReplayFloor;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RootKeyMoveRoutingContractTest {
    private com.hazelcast.core.HazelcastInstance member;

    @AfterEach void closeMember() { if (member != null) member.shutdown(); }

    @ParameterizedTest
    @CsvSource({"false,false,false", "false,true,false", "true,false,false", "true,true,false",
            "false,false,true", "false,true,true"})
    void changingTheRootKeyUsesTheSameOnPredicateOnEitherRoute(boolean extraSibling, boolean cold,
            boolean independentOwner) throws Exception {
        var policy = embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"));
        var embeds = new ArrayList<Embed>();
        embeds.add(policy);
        if (extraSibling) embeds.add(new Embed("tag", Map.of("group", "group"), EmbedAs.ARRAY, "tags",
                List.of("tag_id"), null, null, null, null));
        var tree = NestTopology.compile("p", "doc", nest(new NestRoot("customer", List.of("customer_id"),
                null, true, embeds)), alias -> new NestTable(alias, List.of(switch (alias) {
                    case "customer" -> independentOwner ? "physical_id" : "customer_id";
                    case "policy" -> "policy_id";
                    default -> "tag_id";
                })));
        boolean membershipRoute = extraSibling || independentOwner;
        assertThat(tree.requiresMembership()).isEqualTo(membershipRoute);
        var source = new LinkedHashMap<String, Map<String, Map<String, Object>>>();
        var first = row("policy_id", "P1", "customer_id", "C1", "policy_no", "PN1", "amount", 37);
        var second = row("policy_id", "P2", "customer_id", "C2", "policy_no", "PN2", "amount", 91);
        var root = row("physical_id", "R1", "customer_id", "C1", "name", "n", "group", "g");
        source.put("customer", new LinkedHashMap<>(Map.of("C1", root)));
        source.put("policy", new LinkedHashMap<>(Map.of("P1", first, "P2", second)));
        source.put("tag", new LinkedHashMap<>());
        var readers = new LinkedHashMap<String, NestBinding.RowSource>();
        source.forEach((alias, table) -> readers.put(alias, new NestBinding.RowSource() {
            public List<String> key() { return List.of(alias.equals("customer")
                    ? independentOwner ? "physical_id" : "customer_id" : alias + "_id"); }
            public Object scope() { return alias; }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                var found = new LinkedHashMap<Object, Map<String, Object>>();
                selected.forEach((key, value) -> found.put(key, table.values().stream()
                        .filter(row -> java.util.Objects.equals(row.get(key().getFirst()), value.get(key().getFirst())))
                        .findFirst().orElse(Map.of())));
                return found;
            }
        }));
        var relations = new NestRelations(tree, readers);
        var rows = new NestBinding.ReplicaSnapshotRows() {
            public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                var found = new ArrayList<NestBinding.SnapshotChild>();
                for (var requested : roots) for (var child : source.get("policy").values())
                    if (requested.after().get("customer_id").equals(child.get("customer_id")))
                        found.add(new NestBinding.SnapshotChild(1, RootKeyMoveRoutingContractTest.read("policy", child)));
                return Optional.of(found);
            }
            public Set<Integer> coveredOrdinals() { return Set.of(1); }
            public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
            public Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> keys) {
                return readers.get("policy").readPhysical(keys);
            }
        };
        var documents = new HeapNestStore<RootAssembly>();
        var stores = HeapNestStores.onHeap();
        var oldOutput = new TestOutbox(128);
        var newOutput = new TestOutbox(128);
        var config = new com.hazelcast.config.Config().setClusterName(java.util.UUID.randomUUID().toString());
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().setPort(0);
        member = com.hazelcast.core.Hazelcast.newHazelcastInstance(config);
        var oldOwner = new AssemblerProcessor(tree.assembler(), tree.slots(), documents, "doc", null, null,
                ReplayFloor.NONE, NestSettings.defaults(), NestClock.SYSTEM, NestSendPolicy.within(0),
                stores.forParking(tree.assembler())).withRelations(relations).withRootHandoverTransport(member);
        var newOwner = new AssemblerProcessor(tree.assembler(), tree.slots(), documents, "doc", null, null,
                ReplayFloor.NONE, NestSettings.defaults(), NestClock.SYSTEM, NestSendPolicy.within(0),
                stores.forParking(tree.assembler())).withRelations(relations).withRootHandoverTransport(member);
        if (!membershipRoute) {
            oldOwner.withReplicaSnapshotRows(rows);
            newOwner.withReplicaSnapshotRows(rows);
        }
        oldOwner.init(oldOutput, new TestProcessorContext());
        newOwner.init(newOutput, new TestProcessorContext());
        var membership = new NestMembership(tree, new HeapNestStore<>(), new HeapNestStore<>(),
                NestSettings.defaults(), lookup -> new HeapNestStore<>()).withRelations(relations);
        var initial = read("customer", root);
        if (membershipRoute) {
            for (var child : source.get("policy").values()) membership.apply("policy", read("policy", child))
                    .forEachRemaining(ignored -> {});
            membership.apply("customer", initial).forEachRemaining(update -> oldOwner.process(0,
                    new TestInbox(List.of(Tuple2.tuple2(initial, update)))));
        } else oldOwner.process(0, new TestInbox(List.of(initial)));
        oldOutput.queue(0).clear();
        if (cold) documents.save(List.of("C1"), (RootAssembly) NestStateEncoding.decode("fixture",
                NestStateEncoding.encode(documents.load(List.of("C1")))));
        var after = row("physical_id", "R1", "customer_id", "C2", "name", "n", "group", "g");
        source.get("customer").clear();
        source.get("customer").put("C2", after);
        var move = Envelope.update(9, "customer", root, after, null).withOrder(new SourceOrder(1, 9));
        var dispatched = new TestOutbox(16);
        var dispatcher = new RootMoveDispatcher(tree.assembler(), NestSettings.defaults(), NestClock.SYSTEM, null, null);
        dispatcher.withRootHandoverTransport(member);
        dispatcher.init(dispatched, new TestProcessorContext());
        try {
            if (membershipRoute) membership.apply("customer", move).forEachRemaining(update -> dispatcher.process(0,
                    new TestInbox(List.of(Tuple2.tuple2(move, update)))));
            else dispatcher.process(0, new TestInbox(List.of(move)));
            var routed = new ArrayList<Object>();
            dispatched.drainQueueAndReset(0, routed, false);
            assertThat(routed).hasSize(2);
            oldOwner.process(0, new TestInbox(List.of(routed.getFirst())));
            newOwner.process(0, new TestInbox(List.of(routed.get(1))));
            newOwner.tryProcess();
            var output = new ArrayList<Object>();
            oldOutput.drainQueueAndReset(0, output, false);
            newOutput.drainQueueAndReset(0, output, false);
            var current = output.stream().filter(Envelope.class::isInstance).map(Envelope.class::cast)
                    .filter(event -> event.after() != null).map(Envelope::after).toList();
            var expected = source.get("policy").values().stream()
                    .filter(child -> after.get("customer_id").equals(child.get("customer_id"))).toList();
            var freshOutput = new TestOutbox(128);
            var fresh = new AssemblerProcessor(tree.assembler(), tree.slots(), new HeapNestStore<>(), "doc")
                    .withRelations(relations);
            if (!membershipRoute) fresh.withReplicaSnapshotRows(rows);
            fresh.init(freshOutput, new TestProcessorContext());
            var finalRoot = read("customer", after);
            if (membershipRoute) {
                var freshMembership = new NestMembership(tree, new HeapNestStore<>(), new HeapNestStore<>(),
                        NestSettings.defaults(), lookup -> new HeapNestStore<>()).withRelations(relations);
                for (var child : source.get("policy").values()) freshMembership.apply("policy", read("policy", child))
                        .forEachRemaining(ignored -> {});
                freshMembership.apply("customer", finalRoot).forEachRemaining(update -> fresh.process(0,
                        new TestInbox(List.of(Tuple2.tuple2(finalRoot, update)))));
            } else fresh.process(0, new TestInbox(List.of(finalRoot)));
            var recomputed = freshOutput.queue(0).stream().filter(Envelope.class::isInstance)
                    .map(Envelope.class::cast).map(Envelope::after).toList();
            assertThat(recomputed).singleElement().satisfies(document -> assertThat(document)
                    .containsEntry("customer_id", "C2").containsEntry("policies", expected));
            assertThat(current).containsExactlyElementsOf(recomputed);
        } finally { dispatcher.close(); }
    }

    private static Envelope read(String alias, Map<String, Object> fields) {
        return Envelope.read(0, alias, fields, null).withOrder(SourceOrder.snapshotRow(1));
    }
}
