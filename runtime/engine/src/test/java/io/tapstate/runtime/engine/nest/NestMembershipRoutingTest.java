package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.*;
import static org.assertj.core.api.Assertions.assertThat;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class NestMembershipRoutingTest {
    @Test void aParentPredicateChangeDiscoversPreviouslyUnmatchedSubtrees() throws Exception {
        var patient = keyed(new Embed("patients", Map.of("id", "patient", "region", "region"),
                EmbedAs.OBJECT, "patient", null, null, null,
                List.of(keyed(embed("visits", "patient", "id", EmbedAs.ARRAY, "visits", null), List.of("visit")))),
                List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("cases", List.of("case"), patient),
                alias -> new NestTable(alias, List.of(alias.equals("cases") ? "case" : alias.equals("patients") ? "id" : "visit")));
        var discovered = new ArrayList<Object>();
        var snapshots = new NestBinding.ReplicaSnapshotRows() {
            @Override public List<NestTopology.Branch> branches() { return tree.snapshotBranches(); }
            @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                assertThat(roots).hasSize(1);
                discovered.add(roots.getFirst().after().get("region"));
                if (!roots.getFirst().after().get("region").equals("west")) return Optional.of(List.of());
                var descendants = new ArrayList<NestBinding.SnapshotChild>();
                for (var branch : branches()) {
                    boolean patientRow = branch.edge().alias().equals("patients");
                    descendants.add(new NestBinding.SnapshotChild(branch.ordinal(), NestMembershipRoutingTest.read(branch.edge().alias(), patientRow
                            ? row("id", 7, "region", "west") : row("visit", 11, "patient", 7))));
                    if (!patientRow && roots.getFirst().after().get("case").equals(2)) {
                        descendants.add(new NestBinding.SnapshotChild(branch.ordinal(),
                                NestMembershipRoutingTest.read("visits", row("visit", 12, "patient", 7))));
                    }
                }
                return Optional.of(descendants);
            }
        };
        var processor = new NestMembershipProcessor(tree, NestSettings.defaults(), HeapNestStores.onHeap(),
                Map.of(0, "cases", 1, "visits"), null, Map.of()).withReplicas(new NestBinding.ReplicaLookups() {
                    @Override public NestBinding.ReplicaLookup bind(HazelcastInstance member, NestLookup lookup) { return null; }
                    @Override public NestBinding.ReplicaSnapshotRows bindSnapshot(HazelcastInstance member, NestVertex root) {
                        return snapshots;
                    }
                });
        var output = new TestOutbox(8);
        processor.init(output, new TestProcessorContext());
        var original = row("case", 1, "patient", 7, "region", "east");
        processor.process(0, new TestInbox(List.of(read("cases", original))));
        output.queue(0).clear();
        var replacement = row("case", 1, "patient", 7, "region", "west");
        var changed = Envelope.update(1, "cases", original, replacement, null).withOrder(new SourceOrder(1, 1));
        processor.process(0, new TestInbox(List.of(changed)));
        assertThat(output.queue(0)).singleElement().satisfies(value -> {
            var update = (NestMembership.Update) ((Tuple2<?, ?>) value).f1();
            assertThat(update.elements()).extracting(element -> element.ref().pathId())
                    .containsExactly(List.of("patient"), List.of("patient", "visits"));
        });
        assertThat(discovered).containsExactly("east", "west");
        processor.process(0, new TestInbox(List.of(Envelope.update(2, "cases", replacement,
                row("case", 1, "patient", 7, "region", "west", "note", "changed"), null)
                .withOrder(new SourceOrder(1, 2)))));
        assertThat(discovered).containsExactly("east", "west");

        output.queue(0).clear();
        var second = read("cases", row("case", 2, "patient", 7, "region", "west"));
        processor.process(0, new TestInbox(List.of(second)));
        assertThat(output.queue(0)).singleElement().satisfies(value -> {
            var entry = (Tuple2<?, ?>) value;
            assertThat(entry.f0()).isSameAs(second);
            var update = (NestMembership.Update) entry.f1();
            assertThat(update.key()).isEqualTo(List.of(2));
            assertThat(update.elements()).hasSize(3);
        });
        output.queue(0).clear();
        var visit = Envelope.insert(3, "visits", row("visit", 12, "patient", 7), null)
                .withOrder(new SourceOrder(1, 3));
        processor.process(1, new TestInbox(List.of(visit)));
        var updates = output.queue(0).stream().map(value -> {
            var entry = (Tuple2<?, ?>) value;
            assertThat(entry.f0()).isSameAs(visit);
            return (NestMembership.Update) entry.f1();
        }).toList();
        assertThat(updates).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(1), List.of(2));
        assertThat(updates).extracting(NestMembership.Update::last).containsExactly(false, true);
        assertThat(updates).allSatisfy(update -> assertThat(update.elements()).hasSize(3));
    }

    @Test void sparseUpdateUsesRegisteredRelationWhenTheChildIdentityIsStable() {
        var child = keyed(embed("people", "group_id", "group_id", EmbedAs.OBJECT, "person", null), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"), child),
                alias -> new NestTable(alias, List.of("id")));
        var step = membership(tree);
        feed(step, read("orders", row("id", 1, "group_id", "A")));
        feed(step, read("orders", row("id", 2, "group_id", "B")));
        feed(step, read("people", row("id", 7, "group_id", "A")));
        var updates = feed(step, Envelope.update(1, "people", row("id", 7),
                row("id", 7, "group_id", "B"), null).withOrder(new SourceOrder(1, 1)));
        assertThat(updates).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(1), List.of(2));
        assertThat(updates).allSatisfy(update ->
                assertThat(update.elements()).hasSize(update.key().equals(List.of(1)) ? 0 : 1));
    }

    @Test void sparseUpdateWithdrawsThePreviousAlternativeLookup() {
        var child = new Embed("people", Map.of("code", "code"), EmbedAs.OBJECT, "person", null,
                null, null, null, null, List.of(Map.of("id", "fallback")));
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"), child),
                alias -> new NestTable(alias, List.of("id")));
        var codes = new HeapNestStore<Map<String, Object>>();
        var step = new NestMembership(tree, new HeapNestStore<>(), new HeapNestStore<>(), NestSettings.defaults(),
                lookup -> lookup.partitionKey().equals(List.of("code")) ? codes : new HeapNestStore<>());
        feed(step, read("people", row("id", 7, "code", "A")));
        assertThat(codes.load(List.of("A"))).containsEntry("id", 7);
        feed(step, Envelope.update(1, "people", row("id", 7),
                row("id", 7, "code", "B"), null).withOrder(new SourceOrder(1, 1)));
        assertThat(codes.load(List.of("A"))).isEqualTo(NestLookup.gone());
        assertThat(codes.load(List.of("B"))).containsEntry("id", 7);
    }

    @Test void aReusedAliasRefreshesOtherRootsOnInsertUpdateAndDelete() {
        var colleagues = keyed(embed("employees", "team", "team", EmbedAs.ARRAY, "colleagues", null), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("employees", List.of("id"), colleagues),
                alias -> new NestTable(alias, List.of("id")));
        var membership = membership(tree);
        var first = row("id", 1, "team", "A");
        var second = row("id", 2, "team", "A");
        var third = row("id", 3, "team", "B");
        feed(membership, read("employees", first));
        var inserted = feed(membership, read("employees", second));
        assertThat(inserted).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(1), List.of(2));
        assertThat(inserted).filteredOn(update -> update.key().equals(List.of(1))).singleElement()
                .satisfies(update -> assertThat(update.root()).isFalse());
        assertThat(inserted).filteredOn(update -> update.key().equals(List.of(2))).singleElement()
                .satisfies(update -> assertThat(update.root()).isTrue());
        assertThat(inserted).allSatisfy(update -> assertThat(update.elements()).hasSize(2));
        feed(membership, read("employees", third));
        var moved = row("id", 2, "team", "B");
        var updates = feed(membership, Envelope.update(1, "employees", second, moved, null).withOrder(new SourceOrder(1, 1)));
        assertThat(updates).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(1), List.of(2), List.of(3));
        assertThat(updates).filteredOn(update -> update.root()).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        assertThat(updates).filteredOn(update -> update.key().equals(List.of(1))).singleElement()
                .satisfies(update -> assertThat(update.elements()).hasSize(1));
        var deleted = feed(membership, Envelope.delete(2, "employees", moved, null).withOrder(new SourceOrder(1, 2)));
        assertThat(deleted).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(2), List.of(3));
        assertThat(deleted).filteredOn(update -> update.root()).extracting(NestMembership.Update::key).containsExactly(List.of(2));
        assertThat(deleted).filteredOn(update -> update.key().equals(List.of(3))).singleElement()
                .satisfies(update -> assertThat(update.elements()).hasSize(1));
    }

    private static NestMembership membership(NestTopology tree) {
        return new NestMembership(tree, new HeapNestStore<>(), new HeapNestStore<>(), NestSettings.defaults(),
                lookup -> new HeapNestStore<>());
    }

    private static Envelope read(String alias, Map<String, Object> value) {
        return Envelope.read(0, alias, value, null).withOrder(SourceOrder.snapshotRow(1));
    }

    private static List<NestMembership.Update> feed(NestMembership membership, Envelope event) {
        var updates = new ArrayList<NestMembership.Update>();
        membership.apply(event.src(), event).forEachRemaining(updates::add);
        return updates;
    }
}
