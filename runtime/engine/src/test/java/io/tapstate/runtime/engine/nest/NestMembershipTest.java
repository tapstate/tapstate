package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.at;
import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.*;
import static org.assertj.core.api.Assertions.*;

import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class NestMembershipTest {
    private final Cold<NestMember> rows = new Cold<>();
    private final Cold<Set<Object>> links = new Cold<>();

    private static final class Cold<S> implements NestStore<S> {
        final Map<String, byte[]> data = new LinkedHashMap<>();
        @Override public void save(Object key, S state) { data.put(NestStateKeys.nameOf(key), NestStateEncoding.encode(state)); }
        @Override @SuppressWarnings("unchecked") public S load(Object key) {
            var bytes = data.get(NestStateKeys.nameOf(key));
            return bytes == null ? null : (S) NestStateEncoding.decode("fixture", bytes);
        }
        @Override public void remove(Object key) { data.remove(NestStateKeys.nameOf(key)); }
        @Override public long count() { return data.size(); }
    }

    private static final NestTopology TREE = NestTopology.compile("p", "doc",
            nest("cases", List.of("hospital", "case"),
                    keyed(embed("patients", "id", "patient", EmbedAs.OBJECT, "patient", null,
                            keyed(embed("payments", "number", "number", EmbedAs.ARRAY, "payments", null),
                                    List.of("payment"))), List.of("id"))),
            alias -> new NestTable(alias, alias.equals("payments") ? List.of("physical") : List.of()));
    private NestMembership open() {
        return new NestMembership(TREE, rows, links, NestSettings.defaults()
                .withReferenceFanoutLimit(TREE.assembler().mapName(), 2), lookup -> new HeapNestStore<>());
    }
    private static Envelope read(String table, Map<String, Object> row) {
        return Envelope.read(0, table, row, null).withOrder(SourceOrder.snapshotRow(1));
    }
    private static List<NestMembership.Update> feed(NestMembership step, Envelope event) {
        var result = new ArrayList<NestMembership.Update>();
        step.apply(event.src(), event).forEachRemaining(result::add);
        return result;
    }
    private static Map<String, Object> payment(int id, int amount, int number) {
        return row("physical", id, "payment", "K", "amount", amount, "number", number);
    }

    @Test void earlyChildrenReattachAfterColdParentMovesAndRepeatedRegistration() {
        var step = open();
        var initial = payment(11, 10, 7);
        assertThat(feed(step, read("payments", initial))).isEmpty();
        for (int patient = 1; patient <= 2; patient++) {
            assertThat(feed(step, read("patients", row("id", patient, "number", 7)))).isEmpty();
            for (int h = 1; h <= 2; h++) {
                var registration = read("cases", row("hospital", h, "case", patient, "patient", patient));
                assertThat(feed(step, registration)).singleElement().satisfies(u ->
                        assertThat(u.elements()).extracting(NestElement::fields).contains(initial));
                feed(step, registration);
            }
        }
        var update = Envelope.update(1, "payments", initial, payment(11, 15, 7), null).withOrder(at(41));
        var refreshed = feed(open(), update);
        assertThat(refreshed).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(
                List.of(1, 1), List.of(2, 1), List.of(1, 2), List.of(2, 2));
        assertThat(refreshed).allSatisfy(u -> assertThat(u.elements()).extracting(NestElement::fields)
                .containsOnlyOnce(payment(11, 15, 7)));
        var old = row("id", 1, "number", 7);
        var moved = row("id", 1, "number", 8);
        var changed = feed(open(), Envelope.update(2, "patients", old, moved, null).withOrder(at(42)));
        assertThat(changed).extracting(NestMembership.Update::key).containsExactlyInAnyOrder(List.of(1, 1), List.of(2, 1));
        assertThat(changed).allSatisfy(u -> assertThat(u.elements()).hasSize(1));
        assertThat(feed(open(), read("patients", old))).isEmpty();
        var next = Envelope.update(3, "payments", update.after(), payment(11, 16, 7), null).withOrder(at(43));
        assertThat(feed(open(), next)).extracting(NestMembership.Update::key)
                .containsExactlyInAnyOrder(List.of(1, 2), List.of(2, 2));
        var move = Envelope.update(4, "payments", next.after(), payment(11, 16, 8), null).withOrder(at(44));
        assertThat(feed(open(), move)).hasSize(4);
    }

    @Test void provenCollisionAcrossTuplesStopsBeforeOverwriteAndDeleteAllowsReuse() {
        var first = read("payments", payment(11, 10, 7));
        var second = read("payments", payment(12, 10, 8));
        var step = open();
        feed(step, first);
        feed(step, first);
        var snapshot = new LinkedHashMap<>(rows.data);
        var registrations = new LinkedHashMap<>(links.data);
        for (var candidate : List.of(step, open())) {
            assertThatThrownBy(() -> feed(candidate, second)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(NestError.ROW_KEY_COLLISION));
            assertThat(rows.data).containsExactlyEntriesOf(snapshot);
            assertThat(links.data).containsExactlyEntriesOf(registrations);
        }
        var deletion = Envelope.delete(1, "payments", first.after(), null).withOrder(at(41));
        feed(open(), deletion);
        feed(open(), Envelope.insert(2, "payments", second.after(), null).withOrder(at(42)));
        feed(open(), deletion);
        feed(open(), read("patients", row("id", 3, "number", 8)));
        var matches = feed(open(), read("cases", row("hospital", 1, "case", 3, "patient", 3)));
        assertThat(matches.getFirst().elements()).extracting(NestElement::fields).containsOnlyOnce(second.after());
    }

    @Test void aSharedReferenceKeepsTheRawLookupAndOnlyDeletionConfirmsAbsence() {
        var profile = new io.tapstate.core.model.Embed("profile",
                Map.of("id", "profile", "region", "region"), EmbedAs.OBJECT, "profile", null, null, null, null);
        var parents = keyed(embed("accounts", "tag", "tag", EmbedAs.ARRAY, "accounts", null, profile), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("cases", List.of("id"), parents),
                alias -> new NestTable(alias, List.of("id")));
        var step = new NestMembership(tree, rows, links, NestSettings.defaults(), lookup -> new HeapNestStore<>());
        var name = tree.lookups().getFirst().mapName();
        var first = read("accounts", row("id", 1, "tag", 9, "profile", 7, "region", "US"));
        var second = read("accounts", row("id", 2, "tag", 9, "profile", 7, "region", "EU"));
        feed(step, first);
        feed(step, second);
        var root = read("cases", row("id", 1, "tag", 9));
        var missing = feed(step, root).getFirst();
        var checks = new org.assertj.core.api.SoftAssertions();
        checks.assertThat(missing.references().getOrDefault(name, Map.of())).doesNotContainKey(List.of(7));
        for (String region : List.of("US", "EU")) {
            var raw = row("id", 7, "region", region);
            var event = Envelope.insert(1, "profile", raw, null).withOrder(at(region.equals("US") ? 10 : 11));
            var update = feed(step, event);
            assertThat(update).singleElement().satisfies(u ->
                    checks.assertThat(u.references().get(name)).containsEntry(List.of(7), raw));
        }
        var gone = feed(step, Envelope.delete(2, "profile", row("id", 7, "region", "EU"), null).withOrder(at(12)));
        assertThat(gone.getFirst().references().get(name)).containsEntry(List.of(7), Map.of());
        checks.assertAll();
    }

    @Test void aCompleteInputCutOrdersTwoPartitionsAndTheFinalPageReleasesWithoutAnotherEvent() throws Exception {
        var axes = ChainAxes.assign(List.of("cases", "patients", "payments"));
        var processor = new NestMembershipProcessor(TREE, NestSettings.defaults(), HeapNestStores.onHeap(),
                Map.of(0, "cases", 1, "patients", 2, "payments", 3, "payments"), axes,
                Map.of(0, List.of("cases"), 1, List.of("patients"), 2, List.of("payments"), 3, List.of("payments")));
        var out = new TestOutbox(1);
        processor.init(out, new TestProcessorContext());
        var setup = new ArrayList<Object>();
        var original = payment(11, 10, 7);
        processor.process(2, new TestInbox(List.of(read("payments", original))));
        out.drainQueueAndReset(0, setup, false);
        processor.process(1, new TestInbox(List.of(read("patients", row("id", 1, "number", 7)))));
        out.drainQueueAndReset(0, setup, false);
        for (int i = 1; i <= 5; i++) {
            processor.process(0, new TestInbox(List.of(read("cases", row("hospital", i, "case", 1, "patient", 1)))));
            out.drainQueueAndReset(0, setup, false);
        }
        var insert = Envelope.insert(2, "payments", payment(12, 20, 7), null).withOrder(at(42));
        var delete = Envelope.delete(1, "payments", original, null).withOrder(at(41));
        processor.process(3, new TestInbox(List.of(insert)));
        var marker = new Watermark(FrontierOrders.pack("payments", at(42)), axes.axisOf("payments"));
        assertThat(processor.tryProcessWatermark(3, marker)).isTrue();
        assertThat(out.queue(0)).isEmpty();
        processor.process(2, new TestInbox(List.of(delete)));
        assertThat(processor.tryProcessWatermark(2, marker)).isTrue();
        var results = new ArrayList<Object>();
        for (int i = 0; i < 20; i++) {
            out.drainQueueAndReset(0, results, false);
            if (results.contains(marker)) break;
            processor.tryProcess();
        }
        assertThat(results.getLast()).isEqualTo(marker);
        var updates = results.stream().filter(Tuple2.class::isInstance).map(Tuple2.class::cast)
                .map(mail -> (NestMembership.Update) mail.f1()).toList();
        assertThat(updates).hasSize(10);
        for (int i = 0; i < 2; i++) {
            var wave = updates.subList(i * 5, i * 5 + 5);
            assertThat(wave).extracting(NestMembership.Update::key).doesNotHaveDuplicates();
            for (var update : wave) {
                assertThat(update.elements()).hasSize(i + 1);
                if (i > 0) assertThat(update.elements().getLast().fields()).isEqualTo(insert.after());
            }
        }
    }

    @Test void anUnobservableDuplicateIsOneContributionAndAReplayDoesNotSuppressTheNextUpdate() {
        var step = open();
        var projected = row("payment", "K", "number", 7, "amount", 10);
        var updated = row("payment", "K", "number", 7, "amount", 15);
        feed(step, read("patients", row("id", 1, "number", 7)));
        feed(step, read("cases", row("hospital", 1, "case", 2, "patient", 1)));
        for (int count = 0; count < 2; count++) {
            var result = feed(open(), read("payments", projected));
            assertThat(result.getFirst().elements()).extracting(NestElement::fields).containsOnlyOnce(projected);
        }
        for (int count = 0; count < 2; count++) {
            var result = feed(open(), Envelope.update(2, "payments", projected, updated, null).withOrder(at(45)));
            assertThat(result.getFirst().elements()).extracting(NestElement::fields).containsOnlyOnce(updated)
                    .doesNotContain(projected);
        }
    }

    @Test void duplicateLocalKeysAreRejectedBeforeTheMoveCanWithdrawTheOldContribution() {
        var lines = keyed(embed("lines", "tag", "bucket", EmbedAs.ARRAY, "lines", List.of("line")), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), lines),
                a -> new NestTable(a, List.of("id")));
        var step = new NestMembership(tree, rows, links, NestSettings.defaults(), lookup -> new HeapNestStore<>());
        var first = row("tag", 1, "id", 11, "line", 1);
        var second = row("tag", 2, "id", 12, "line", 1);
        var moved = row("tag", 1, "id", 12, "line", 1);
        for (int id = 1; id <= 2; id++) feed(step, read("parents", row("id", id, "bucket", id)));
        feed(step, read("lines", first));
        feed(step, read("lines", second));
        var before = new LinkedHashMap<>(links.data);
        assertThatThrownBy(() -> feed(step, Envelope.update(1, "lines", second, moved, null).withOrder(at(42))))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(NestError.ELEMENT_KEY_COLLISION);
                    assertThat(failure.args()).containsEntry("fields", "line").containsEntry("path", "lines");
                });
        assertThat(links.data).containsExactlyEntriesOf(before);
        var stillThere = feed(step, read("parents", row("id", 2, "bucket", 2)));
        assertThat(stillThere.getFirst().elements()).extracting(NestElement::fields).containsExactly(second);
    }

    @Test void aSharedChildReachedViaTwoParentsOfOneRootTriggersOnlyOneReplacement() {
        var detail = keyed(compositeEmbed("items", "items", null, "a", "number", "b", "number"), List.of("id"));
        var group = keyed(embed("groups", "parent", "id", EmbedAs.ARRAY, "groups", null, detail), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("roots", List.of("id"), group),
                alias -> new NestTable(alias, List.of("id")));
        var step = new NestMembership(tree, rows, links, NestSettings.defaults(), lookup -> new HeapNestStore<>());
        feed(step, read("roots", row("id", 1)));
        for (int i = 1; i <= 2; i++) feed(step, read("groups", row("id", i, "parent", 1, "number", 9)));
        assertThat(feed(step, read("items", row("id", 1, "a", 9, "b", 8)))).isEmpty();
        assertThat(feed(step, read("items", row("id", 2, "a", 9, "b", "9")))).isEmpty();
        assertThat(feed(step, read("items", row("id", 3, "a", 9, "b", null)))).isEmpty();
        var detailRow = row("id", 4, "a", 9, "b", 9);
        var output = feed(step, read("items", detailRow));
        assertThat(output).singleElement().satisfies(update -> {
            var items = update.elements().stream().filter(e -> e.fields().equals(detailRow)).toList();
            assertThat(items).hasSize(2);
            assertThat(items).extracting(e -> e.ref().parentIdentity()).doesNotHaveDuplicates();
        });
    }

    @Test void aPreparedBatchDetectsLocalCollisionsBeforeFoldingDistinctRows() {
        var lines = keyed(embed("lines", "parent", "id", EmbedAs.ARRAY, "lines", List.of("line")), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), lines),
                a -> new NestTable(a, List.of("id")));
        var roots = List.of(read("parents", row("id", 1)));
        var reader = new NestBinding.ReplicaSnapshotRows() {
            @Override public List<NestTopology.Branch> branches() { return tree.snapshotBranches(); }
            @Override public java.util.Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> parents) {
                throw new AssertionError();
            }
        };
        var one = new NestBinding.SnapshotChild(1, read("lines", row("id", 11, "parent", 1, "line", 1)));
        var two = new NestBinding.SnapshotChild(1, read("lines", row("id", 12, "parent", 1, "line", 1)));
        assertThat(NestSnapshotProcessor.assemble(tree, roots, List.of(one, one), reader)
                .roots().getFirst().f1().elements()).hasSize(1);
        assertThatThrownBy(() -> NestSnapshotProcessor.assemble(tree, roots, List.of(one, two), reader))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(NestError.ELEMENT_KEY_COLLISION));
    }

    @Test void aReplicaCannotSelectOnePhysicalOwnerOverAnotherInTheSameRead() {
        var patient = keyed(embed("patients", "patient", "patient_id", EmbedAs.OBJECT, "patient", null), List.of("patient"));
        var tree = NestTopology.compile("p", "doc", nest("cases", List.of("id"), patient),
                alias -> new NestTable(alias, List.of()));
        var reader = new NestBinding.ReplicaSnapshotRows() {
            @Override public List<NestTopology.Branch> branches() { return tree.snapshotBranches(); }
            @Override public List<String> rowKey(int ordinal) { return List.of("physical"); }
            @Override public java.util.Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> parents) {
                throw new AssertionError();
            }
        };
        var roots = List.of(read("cases", row("id", 1, "patient_id", 7)));
        var one = new NestBinding.SnapshotChild(1, read("patients", row("patient", 7, "physical", 11)));
        var two = new NestBinding.SnapshotChild(1, read("patients", row("patient", 7, "physical", 12)));
        assertThat(NestSnapshotProcessor.assemble(tree, roots, List.of(one, one), reader).registrations()).hasSize(1);
        assertThatThrownBy(() -> NestSnapshotProcessor.assemble(tree, roots, List.of(one, two), reader))
                .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(NestError.ROW_KEY_COLLISION));
    }

    @Test void lateRegistrationAndMoveUseUnreferencedChildrenAfterReopening() {
        var step = open();
        var c1 = row("hospital", 1, "case", 8, "patient", 1);
        var moved = row("hospital", 1, "case", 8, "patient", 9);
        feed(step, read("patients", row("id", 1, "number", 1)));
        feed(step, read("cases", c1));
        feed(step, read("patients", row("id", 9, "number", 7)));
        var first = payment(11, 10, 7);
        var second = row("physical", 12, "payment", "J", "amount", 20, "number", 7);
        assertThat(feed(step, read("payments", first))).isEmpty();
        assertThat(feed(step, read("payments", second))).isEmpty();
        var registers = feed(open(), Envelope.update(1, "cases", c1, moved, null).withOrder(at(41)));
        assertThat(registers).singleElement().satisfies(u ->
                assertThat(u.elements()).extracting(NestElement::fields)
                        .containsExactlyInAnyOrder(row("id", 9, "number", 7), first, second));
        assertThat(feed(open(), read("cases", c1))).isEmpty();
        var changed = feed(open(), Envelope.update(2, "payments", first, payment(11, 15, 7), null).withOrder(at(42)));
        assertThat(changed).extracting(NestMembership.Update::key).containsExactly(List.of(1, 8));
        assertThat(feed(open(), Envelope.delete(3, "patients", row("id", 9, "number", 7), null)
                .withOrder(at(43))).getFirst().elements()).isEmpty();
        assertThat(feed(open(), Envelope.insert(4, "patients", row("id", 9, "number", 7), null)
                .withOrder(at(44))).getFirst().elements()).hasSize(3);
    }

    @Test void aConflictInTheSameInboxCannotPublishOrReplaceTheEarlierOwner() throws Exception {
        var stores = HeapNestStores.onHeap();
        var axes = ChainAxes.assign(List.of("payments"));
        var processor = new NestMembershipProcessor(TREE, NestSettings.defaults(), stores,
                Map.of(0, "payments"), axes, Map.of(0, List.of("payments")));
        var out = new TestOutbox(10);
        processor.init(out, new TestProcessorContext());
        var first = read("payments", payment(11, 10, 7));
        var second = read("payments", payment(12, 10, 8));
        var inbox = new TestInbox(List.of(first, second));
        assertThatThrownBy(() -> processor.process(0, inbox)).isInstanceOfSatisfying(TapstateException.class,
                e -> assertThat(e.code()).isEqualTo(NestError.ROW_KEY_COLLISION));
        assertThat(inbox.peek()).isSameAs(second);
        assertThat(out.queue(0)).singleElement().isInstanceOf(io.tapstate.runtime.engine.SettledPositions.class);
        var resumed = new NestMembership(TREE, stores.forMembers(TREE.assembler()), stores.forLinks(TREE.assembler()),
                NestSettings.defaults(), stores::forLookup);
        feed(resumed, read("patients", row("id", 1, "number", 7)));
        var update = feed(resumed, read("cases", row("case", 1, "hospital", 1, "patient", 1)));
        assertThat(update.getFirst().elements()).extracting(NestElement::fields).contains(first.after()).doesNotContain(second.after());
    }

    @Test void coldOverflowPagesRemainReachableAfterTheFirstPageIsEmptiedAndReplayed() {
        var pages = new NestReferencePages(links);
        var tuple = List.<Object>of("tuple");
        var at = NestLookup.bucketKey(tuple, 7);
        var keys = new java.util.LinkedHashSet<Object>();
        for (int i = 0; keys.size() < 300; i++) {
            var key = List.<Object>of(i);
            if (NestLookup.bucketOf(key) == 7) keys.add(key);
        }
        pages.addAll(Map.of(at, keys));
        var inputs = List.copyOf(keys);
        for (int i = 0; i < 128; i++) pages.remove(at, inputs.get(i));
        var restored = new NestReferencePages(links);
        var expected = inputs.subList(128, 300);
        restored.addAll(Map.of(at, new java.util.LinkedHashSet<>(expected)));
        var range = restored.count(List.of(tuple)).get(tuple);
        assertThat(range.count()).isEqualTo(172);
        assertThat(restored.members(tuple, range)).toIterable().containsExactlyElementsOf(expected);
        for (int i = 299; i >= 128; i--) restored.remove(at, inputs.get(i));
        assertThat(links.data).isEmpty();
    }
}
