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
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupFunction;
import io.tapstate.runtime.engine.SettledPositions;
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
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"same", "different", "fenced", "changed-owner", "carried"})
    void redrawChecksEachReferenceInItsOwnReplicaScope(String mode) throws Exception {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("people", "id", "person", EmbedAs.OBJECT, "by_id", null),
                new Embed("people", Map.of("code", "code"), EmbedAs.OBJECT, "by_code", null, null,
                        null, null, null, List.of(Map.of("id", "fallback")))),
                alias -> new NestTable(alias, List.of(alias.equals("orders") ? "physical" : "id")));
        var sources = new LinkedHashMap<String, NestBinding.RowSource>();
        for (String alias : List.of("orders", "people")) sources.put(alias, new NestBinding.RowSource() {
            public Object scope() { return alias; }
            public List<String> key() { return List.of(alias.equals("orders") ? "physical" : "id"); }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                throw new AssertionError("the root came from the current event");
            }
        });
        var calls = new ArrayList<String>();
        var refs = new LinkedHashMap<String, Map<Object, Map<String, Object>>>();
        var lookupReaders = new LinkedHashMap<String, NestBinding.ReplicaLookup>();
        boolean carried = mode.equals("carried");
        Object codeKey = carried ? 202L : "X";
        for (var path : tree.lookups()) {
            boolean code = path.partitionKey().equals(List.of("code"));
            if (path.alternative() && !code) continue;
            String scope = code && !mode.equals("same") && !carried ? "second" : "first";
            Object key = code ? codeKey : 41;
            var selection = row("id", 41, "code", carried ? io.tapstate.spi.sink.internal.SourceNumbers.carry(202) : "X");
            refs.put(path.mapName(), Map.of(List.of(key), code || !carried ? selection : row("id", 41)));
            lookupReaders.put(path.mapName(), new NestBinding.SharedLookup() {
                public void await(Envelope event) {}
                public Object readScope() { return scope; }
                public Object identity(Map<String, Object> selected) { return selected.get("id"); }
                public boolean matches(Object link, Map<String, Object> value) { return path.matchesRelation(link, value); }
                public Map<Object, Map<String, Object>> read(Map<Object, Map<String, Object>> selected) {
                    throw new AssertionError("unbatched reference");
                }
                public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                    assertThat(keys).containsOnlyKeys(41);
                    calls.add(scope);
                    if (scope.equals("second") && mode.equals("fenced")) throw new IllegalStateException("fenced");
                    return Map.of(41, row("id", 41, "code", carried ? 202 : scope.equals("first") ? "Y" : "X", "name", scope));
                }
            });
        }
        assertThat(tree.lookups()).hasSize(3);
        var processor = new AssemblerProcessor(tree.assembler(), tree.slots(), assemblies, "doc")
                .withRelations(new NestRelations(tree, sources)).withReplicaLookups(lookupReaders);
        if (mode.equals("changed-owner")) {
            processor.withReplicaLookups(lookupReaders, new NestBinding.ReplicaLookups() {
                public NestBinding.ReplicaLookup bind(com.hazelcast.core.HazelcastInstance member, NestLookup lookup) {
                    throw new AssertionError("already bound");
                }

                public <T> T readBatch(com.hazelcast.core.HazelcastInstance member, java.util.function.Supplier<T> reads) {
                    reads.get();
                    assertThat(calls).containsExactlyInAnyOrder("first", "second");
                    throw new IllegalStateException("owner changed");
                }
            });
        }
        processor.init(output, new TestProcessorContext());
        var event = read("orders", row("physical", 7, "id", 10, "person", 41, "code", codeKey, "fallback", 99));
        var update = new NestMembership.Update(List.of(10), true, List.of(), refs, true);
        var inbox = new TestInbox(List.of(Tuple2.tuple2(event, update)));
        if (mode.equals("fenced") || mode.equals("changed-owner")) {
            assertThatThrownBy(() -> processor.process(0, inbox))
                    .hasMessageContaining(mode.equals("fenced") ? "fenced" : "owner changed");
            assertThat(output.queue(0)).isEmpty();
            assertThat(assemblies.data).isEmpty();
            return;
        }
        processor.process(0, inbox);
        assertThat(output.queue(0)).hasSize(1);
        var doc = ((Envelope) output.queue(0).peek()).after();
        assertThat(((Map<?, ?>) doc.get("by_id")).get("name")).isEqualTo("first");
        if (carried) {
            assertThat(calls).containsExactly("first");
            assertThat(((Map<?, ?>) doc.get("by_id")).get("code")).isEqualTo(202);
            assertThat(doc).containsKey("by_code");
            assertThat(((Map<?, ?>) doc.get("by_code")).get("code")).isEqualTo(202L);
        } else if (mode.equals("same")) {
            assertThat(calls).containsExactly("first");
            assertThat(doc).doesNotContainKey("by_code");
        } else {
            assertThat(calls).containsExactlyInAnyOrder("first", "second");
            assertThat(((Map<?, ?>) doc.get("by_code")).get("name")).isEqualTo("second");
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void movedRowsNeedOneContinuousProofPerEpochWithoutBorrowingAMatchingRowsPosition(boolean caughtUp) {
        var checked = new ArrayList<SourceOrder>();
        var delivered = new ArrayList<Map<String, Object>>();
        var input = new NestBinding.RowSource() {
            public List<String> key() { return List.of("physical"); }
            public Object scope() { return this; }
            public void await(Envelope event) {}
            public boolean advancedBeyond(SourceOrder order) {
                checked.add(order);
                return order.seq() < (caughtUp ? 105 : 104);
            }
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                var result = new LinkedHashMap<Object, Map<String, Object>>();
                keys.forEach((key, value) -> {
                    int id = (int) value.get("physical");
                    if (id != 3) result.put(key, payment(id, 9, id == 4 ? 7 : 8));
                });
                return result;
            }
        };
        var relations = new NestRelations(TREE, Map.of("cases", input, "patients", input, "payments", input));
        var batch = relations.new Batch();
        var orders = List.of(at(104), at(101), new SourceOrder(2, 1), at(107));
        for (int i = 0; i < orders.size(); i++) {
            var selected = relations.select(List.of("patient", "payments"), payment(i + 1, 3, 7));
            batch.add(List.of("patient", "payments"), selected, orders.get(i), delivered::add);
        }
        if (!caughtUp) {
            assertThatThrownBy(batch::resolve).isInstanceOf(TapstateException.class);
            assertThat(delivered).doesNotContain(Map.of());
            return;
        }
        batch.resolve();
        assertThat(checked).containsExactlyInAnyOrder(at(104), new SourceOrder(2, 1));
        assertThat(delivered).containsExactlyInAnyOrder(Map.of(), Map.of(), Map.of(), payment(4, 9, 7));
    }

    @Test void wideRowsAreReadAgainAfterColdRegistrationWithoutRetainingBusinessValues() throws Exception {
        var current = new LinkedHashMap<String, Map<String, Object>>();
        var calls = new ArrayList<String>();
        var relations = readers(current, calls, false);
        String wide = "private-value-" + "z".repeat(1_310_720);
        current.put("cases", row("hospital", 1, "case", 2, "patient", 3, "note", wide));
        current.put("patients", row("id", 3, "number", 7, "name", "private-patient"));
        current.put("payments", row("payment", "K", "physical", 11, "number", 7, "text", "private-payment"));
        var step = open().withRelations(relations);
        feed(step, read("payments", current.get("payments")));
        feed(step, read("patients", current.get("patients")));
        var result = deliver(step, reopenAssembler().withRelations(relations), output, read("cases", current.get("cases")));
        assertThat(result.getFirst().after()).containsEntry("note", wide);
        assertThat(patientOf(result.getFirst())).containsEntry("name", "private-patient")
                .containsEntry("payments", List.of(current.get("payments")));
        assertThat(calls).containsExactlyInAnyOrder("payments", "patients");
        checkSelections();
        calls.clear();
        current.put("cases", row("hospital", 1, "case", 2, "patient", 3, "note", "private-second-root"));
        var before = current.put("payments", payment(11, 45, 7));
        var edit = Envelope.update(1, "payments", before, current.get("payments"), null)
                .withPosition(new ChainPosition(at(101), "payment-101"));
        result = deliver(open().withRelations(relations), reopenAssembler().withRelations(relations), output, edit);
        assertThat(result.getFirst().after()).containsEntry("note", "private-second-root");
        assertThat(patientOf(result.getFirst())).containsEntry("name", "private-patient")
                .containsEntry("payments", List.of(current.get("payments")));
        assertThat(calls).contains("cases", "patients");
        checkSelections();
    }

    private static NestRelations readers(Map<String, Map<String, Object>> current, List<String> calls, boolean ahead) {
        return readers(TREE, current, calls, ahead);
    }

    private static NestRelations readers(NestTopology tree, Map<String, Map<String, Object>> current,
            List<String> calls, boolean ahead) {
        var bindings = new LinkedHashMap<String, NestBinding.RowSource>();
        Map.of("cases", List.of("hospital", "case"), "patients", List.of("id"),
                "payments", List.of("physical")).forEach((alias, key) -> bindings.put(alias, new NestBinding.RowSource() {
            @Override public List<String> key() { return key; }
            @Override public boolean advancedBeyond(SourceOrder order) { return ahead; }
            @Override public Object scope() { return alias; }
            @Override public void await(Envelope event) { assertThat(event.src()).isEqualTo(alias); }
            @Override public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                calls.add(alias);
                var row = current.get(alias);
                if (row == null) return Map.of();
                var identity = NestKeys.valuesOf(row, key);
                assertThat(selected.keySet()).containsExactly(identity);
                return Map.of(identity, row);
            }
        }));
        return new NestRelations(tree, bindings);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void theOriginalRootEventSettlesAChildWhenTheReplicaAlreadyMovedOrDeletedIt(boolean delete) throws Exception {
        var current = new LinkedHashMap<String, Map<String, Object>>();
        current.put("cases", row("hospital", 1, "case", 2, "patient", 3, "note", "first"));
        current.put("patients", row("id", 3, "number", 7, "name", "old"));
        current.put("payments", payment(11, 30, 7));
        var relations = readers(current, new ArrayList<>(), true);
        var step = open().withRelations(relations);
        feed(step, read("payments", current.get("payments")));
        feed(step, read("patients", current.get("patients")));
        var initial = deliver(step, reopenAssembler().withRelations(relations), output, read("cases", current.get("cases")));
        assertThat(initial).hasSize(1);
        var prior = current.remove("cases");
        if (!delete) current.put("cases", row("hospital", 1, "case", 2, "patient", 4, "note", "moved"));
        var before = current.put("payments", payment(11, 45, 7));
        var edit = Envelope.update(1, "payments", before, current.get("payments"), null)
                .withPosition(new ChainPosition(at(101), "payment-101"));
        var unproven = readers(current, new ArrayList<>(), false);
        assertThatThrownBy(() -> deliver(open().withRelations(unproven),
                reopenAssembler().withRelations(unproven), output, edit)).isInstanceOf(TapstateException.class);
        var result = deliver(open().withRelations(relations), reopenAssembler().withRelations(relations), output, edit);
        assertThat(result).isEmpty();
        assertThat(assemblies.load(List.of(1, 2)).lowestUnsentByChain()).containsEntry("payments", edit.position());
        var next = (delete ? Envelope.delete(2, "cases", prior, null)
                : Envelope.update(2, "cases", prior, current.get("cases"), null))
                .withPosition(new ChainPosition(at(102), "root-102"));
        result = deliver(open().withRelations(relations), reopenAssembler().withRelations(relations), output, next);
        assertThat(result).hasSize(1);
        if (delete) assertThat(result.getFirst().op()).isEqualTo(io.tapstate.core.event.Op.DELETE);
        else assertThat(result.getFirst().after()).containsEntry("note", "moved").containsEntry("patient", 4);
    }

    private void checkSelections() {
        for (var store : List.of(rows.data, links.data, assemblies.data)) {
            assertThat(store).isNotEmpty();
            for (var entry : store.values()) {
                assertThat(entry.length).isLessThan(8192);
                assertThat(new String(entry, java.nio.charset.StandardCharsets.UTF_8)).doesNotContain("private-");
            }
        }
    }

    private final Cold<NestMember> rows = new Cold<>();
    private final Cold<Set<Object>> links = new Cold<>();

    private static class Cold<S> implements NestStore<S> {
        final Map<String, byte[]> data = new LinkedHashMap<>();
        boolean interruptAfterRemove;
        @Override public void save(Object key, S state) { data.put(NestStateKeys.nameOf(key), NestStateEncoding.encode(state)); }
        @Override @SuppressWarnings("unchecked") public S load(Object key) {
            var bytes = data.get(NestStateKeys.nameOf(key));
            return bytes == null ? null : (S) NestStateEncoding.decode("fixture", bytes);
        }
        @Override public void remove(Object key) {
            data.remove(NestStateKeys.nameOf(key));
            if (interruptAfterRemove) throw new IllegalStateException("interrupted after withdrawal");
        }
        @Override public long count() { return data.size(); }
    }

    private static final class Observed<S> extends Cold<S> {
        final Set<String> touched = new java.util.HashSet<>();
        int reads;
        long bytes;
        int writes;

        @Override public S load(Object key) {
            var name = NestStateKeys.nameOf(key);
            touched.add(name);
            reads++;
            if (data.containsKey(name)) bytes += data.get(name).length;
            return super.load(key);
        }

        @Override public void save(Object key, S state) {
            super.save(key, state);
            writes++;
            var name = NestStateKeys.nameOf(key);
            touched.add(name);
            bytes += data.get(name).length;
        }

        void reset() {
            touched.clear();
            reads = writes = 0;
            bytes = 0;
        }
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

    private final Cold<RootAssembly> assemblies = new Cold<>();
    private final TestOutbox output = new TestOutbox(16);

    private AssemblerProcessor reopenAssembler() throws Exception {
        var assembler = new AssemblerProcessor(TREE.assembler(), TREE.slots(), assemblies, "doc")
                .withOutputTargets(List.of(new NestBinding.OutputTarget("sink", "cases", "origin",
                        List.of("hospital", "case"), List.of())));
        assembler.init(output, new TestProcessorContext());
        return assembler;
    }

    private void prepare(NestMembership step, int... patients) throws Exception {
        var assembler = reopenAssembler();
        feed(step, read("payments", payment(11, 20, 1)));
        for (int i = 0; i < patients.length; i++) {
            int patient = patients[i];
            feed(step, read("patients", row("id", patient, "number", patient)));
            var root = read("cases", row("hospital", i + 1, "case", 1, "patient", patient));
            var result = deliver(step, assembler, output, root);
            assertThat(result).singleElement().satisfies(doc -> assertThat(patientOf(doc))
                    .containsEntry("payments", patient == 1 ? List.of(payment(11, 20, 1)) : List.of()));
        }
    }

    @Test void replayAfterOneDeliveryRedrawsBothRootsWithoutAnotherInput() throws Exception {
        var step = open();
        prepare(step, 1, 1, 2);
        var event = Envelope.update(1, "payments", payment(11, 20, 1), payment(11, 30, 1), null)
                .withPosition(new ChainPosition(at(101), "opaque-101"));
        var cursor = step.apply("payments", event);
        var first = cursor.next();
        assertThat(first.last()).isFalse();
        assertThat(cursor.hasNext()).isTrue();
        reopenAssembler().process(0, new TestInbox(List.of(Tuple2.tuple2(event, first))));
        var partial = new ArrayList<Object>();
        output.drainQueueAndReset(0, partial, false);
        assertThat(partial).singleElement().satisfies(item -> {
            var doc = (Envelope) item;
            assertThat(doc.positions()).isEmpty();
            assertThat(patientOf(doc)).containsEntry("payments", List.of(event.after()));
        });
        var replay = deliver(open(), reopenAssembler(), output, event);
        assertThat(replay).extracting(doc -> doc.after().get("hospital")).containsExactlyInAnyOrder(1, 2);
        assertThat(replay).allSatisfy(doc -> assertThat(patientOf(doc)).containsEntry("payments", List.of(event.after())));
        assertThat(replay.getFirst().positions()).isEmpty();
        assertThat(replay.getLast().positions()).isEqualTo(event.positions());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void registrationAheadOfDeliveryStillWithdrawsTheOriginalContribution(boolean reuse) throws Exception {
        var step = open();
        prepare(step, 1, 2, 3, 4);
        var old = payment(11, 20, 1);
        var middle = payment(11, 20, 2);
        var latest = payment(reuse ? 12 : 11, 30, 3);
        var first = (reuse ? Envelope.delete(1, "payments", old, null)
                : Envelope.update(1, "payments", old, middle, null))
                .withPosition(new ChainPosition(at(101), "opaque-z"));
        var second = (reuse ? Envelope.insert(2, "payments", latest, null)
                : Envelope.update(2, "payments", middle, latest, null))
                .withPosition(new ChainPosition(at(102), "opaque-a"));
        // The outbound channel accepted the first wave. Neither wave reached the target.
        assertThat(feed(step, first)).hasSize(reuse ? 1 : 2);
        assertThat(step.apply("payments", second).hasNext()).isTrue();
        var resumed = open();
        var assembler = reopenAssembler();
        var ahead = new LinkedHashMap<>(rows.data);
        var registered = new LinkedHashMap<>(links.data);
        var withdrawals = deliver(resumed, assembler, output, first);
        assertThat(rows.data).containsExactlyEntriesOf(ahead);
        assertThat(links.data).containsExactlyEntriesOf(registered);
        var arrivals = deliver(resumed, assembler, output, second);
        assertThat(arrivals).extracting(doc -> doc.after().get("hospital"))
                .containsExactlyInAnyOrderElementsOf(reuse ? List.of(3) : List.of(2, 3));
        assertThat(arrivals.getLast().positions()).isEqualTo(second.positions());
        assertThat(arrivals).allSatisfy(doc -> assertThat(patientOf(doc)).containsEntry("payments",
                doc.after().get("hospital").equals(3) ? List.of(latest) : List.of()));
        assertThat(withdrawals).extracting(doc -> doc.after().get("hospital")).containsExactlyInAnyOrderElementsOf(reuse ? List.of(1) : List.of(1, 2));
        assertThat(withdrawals).allSatisfy(doc -> assertThat(patientOf(doc)).containsEntry("payments", List.of()));
        assertThat(withdrawals.getLast().positions()).isEqualTo(first.positions());
    }

    @Test void aMoveReplayedBetweenRemovalAndRegistrationRepairsBothSides() throws Exception {
        var step = open();
        prepare(step, 1, 2, 3);
        var move = Envelope.update(1, "payments", payment(11, 20, 1), payment(11, 20, 2), null)
                .withPosition(new ChainPosition(at(101), "original"));
        var count = links.count();
        links.interruptAfterRemove = true;
        assertThatThrownBy(() -> step.apply("payments", move)).hasMessage("interrupted after withdrawal");
        assertThat(links.count()).isEqualTo(count - 1);
        links.interruptAfterRemove = false;
        var replay = deliver(open(), reopenAssembler(), output, move);
        assertThat(replay).extracting(doc -> doc.after().get("hospital")).containsExactly(1, 2);
        assertThat(patientOf(replay.getFirst())).containsEntry("payments", List.of());
        assertThat(replay.getFirst().positions()).isEmpty();
        assertThat(patientOf(replay.getLast())).containsEntry("payments", List.of(move.after()));
        assertThat(replay.getLast().positions()).isEqualTo(move.positions());
        assertThat(links.count()).isEqualTo(count);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void firstRegistrationReadsTheCurrentSubtreeOnEitherSideOfTheCut(boolean registered) throws Exception {
        var step = open();
        prepare(step, 1, 1, 3);
        var former = row("hospital", 1, "case", 1, "patient", 1);
        var patient = row("id", 9, "number", 7);
        var changed = row("id", 9, "number", 8);
        feed(step, read("patients", patient));
        var payment1 = row("physical", 13, "payment", "X", "amount", 10, "number", 8);
        var payment2 = row("physical", 14, "payment", "Y", "amount", 20, "number", 8);
        for (var input : List.of(payment1, payment2)) assertThat(feed(step, read("payments", input))).isEmpty();
        assertThat(feed(step, Envelope.update(1, "patients", patient, changed, null).withOrder(at(41)))).isEmpty();
        assertThat(feed(open(), read("patients", patient))).isEmpty();
        var move = Envelope.update(2, "cases", former, row("hospital", 1, "case", 1, "patient", 9), null)
                .withPosition(new ChainPosition(at(101), "new-patient"));
        if (registered) assertThat(open().apply("cases", move).hasNext()).isTrue();
        assertThat(output.queue(0)).isEmpty();
        var result = deliver(open(), reopenAssembler(), output, move);
        assertThat(result).singleElement().satisfies(doc -> {
            assertThat(doc.after()).containsEntry("hospital", 1);
            assertThat(patientOf(doc)).containsEntry("number", 8);
            assertThat(patientOf(doc).get("payments")).asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.LIST)
                    .containsExactlyInAnyOrder(payment1, payment2);
            assertThat(doc.positions()).isEqualTo(move.positions());
        });
        var oldNumber = row("physical", 15, "payment", "Z", "amount", 5, "number", 7);
        assertThat(feed(open(), Envelope.insert(3, "payments", oldNumber, null).withOrder(at(102)))).isEmpty();
        assertThat(feed(open(), Envelope.delete(4, "payments", payment1, null).withOrder(at(103))))
                .extracting(NestMembership.Update::key).containsExactly(List.of(1, 1));
    }

    @Test void replayAtTheConflictCutStillRefusesBothLiveRowsBeforeDelivery() throws Exception {
        var tree = NestTopology.compile("p", "doc", nest("cases", List.of("id"),
                keyed(embed("patients", "number", "number", EmbedAs.OBJECT, "patient", null), List.of("id"))),
                name -> new NestTable(name, List.of("id")));
        java.util.function.Supplier<NestMembership> owner = () -> new NestMembership(tree, rows, links,
                NestSettings.defaults(), ignored -> new HeapNestStore<>());
        var step = owner.get();
        var patient = row("id", 1, "number", 7);
        var other = row("id", 2, "number", 7);
        var assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), assemblies, "doc");
        assembler.init(output, new TestProcessorContext());
        feed(step, read("patients", patient));
        var root = read("cases", row("id", 9, "number", 7));
        assertThat(patientOf(deliver(step, assembler, output, root).getFirst())).isEqualTo(patient);
        var change = Envelope.insert(1, "patients", other, null).withOrder(at(41));
        var saved = new LinkedHashMap<>(assemblies.data);
        assertThat(step.apply("patients", change).hasNext()).isTrue();
        for (int i = 0; i < 2; i++) {
            var cold = new AssemblerProcessor(tree.assembler(), tree.slots(), assemblies, "doc");
            cold.init(output, new TestProcessorContext());
            assertThatThrownBy(() -> deliver(owner.get(), cold, output, change))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(NestError.OBJECT_CARDINALITY_VIOLATION));
            assertThat(output.queue(0)).isEmpty();
            assertThat(assemblies.data).containsExactlyEntriesOf(saved);
        }
        var removal = Envelope.delete(2, "patients", patient, null).withOrder(at(42));
        assertThat(patientOf(deliver(owner.get(), assembler, output, removal).getFirst())).isEqualTo(other);
    }

    @Test void theGeneralPathAlsoRejectsAppendBeforeRegisteringAnything() {
        var nest = nest(new io.tapstate.core.model.NestRoot(
                "cases", List.of("hospital", "case"), "append", null,
                List.of(keyed(embed("patients", "id", "patient", EmbedAs.OBJECT, "patient", null,
                        keyed(embed("payments", "number", "number", EmbedAs.ARRAY, "payments", null),
                                List.of("payment"))), List.of("id")))));
        assertThatThrownBy(() -> NestTopology.compile("p", "doc", nest, alias -> {
            throw new AssertionError("must not request metadata");
        })).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(NestError.APPEND_MODE_REMOVED));
    }

    @Test void oneProjectionDrivesSharedObjectsFlatFieldsAndIndependentTotals() throws Exception {
        var visits = new Embed("visits", Map.of("number", "number"), EmbedAs.ARRAY, "visits",
                List.of("visit"), null, null, true, null,
                Map.of("visit_count", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
        var payments = new Embed("payments", Map.of("number", "number"), EmbedAs.ROLLUP, null,
                List.of("payment"), null, null, true, null,
                Map.of("paid", RollupField.of(RollupFunction.SUM, "$amount", null, null, null)));
        var detail = keyed(embed("details", "owner", "id", EmbedAs.FLAT, null, null), List.of("detail"));
        var patient = keyed(embed("patients", "id", "patient_id", EmbedAs.OBJECT, "patient", null,
                visits, payments, detail), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("cases", List.of("hospital", "case"), patient),
                alias -> alias.equals("payments") ? new NestTable(alias, List.of("payment"), List.of(),
                        List.of("payment", "number", "amount"), Map.of("amount", ValueType.INT64))
                        : new NestTable(alias, List.of()));
        var step = new NestMembership(tree, rows, links, NestSettings.defaults(), lookup -> new HeapNestStore<>());
        var assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), new Cold<>(), "doc");
        var out = new TestOutbox(16);
        assembler.init(out, new TestProcessorContext());
        var first = row("payment", 1, "number", 7, "amount", 10L);
        var second = row("payment", 2, "number", 7, "amount", 20L);
        var p1 = row("id", 1, "number", 7);
        var ext = row("owner", 1, "detail", 9, "tier", "gold");
        var visit1 = row("visit", 11, "number", 7);
        var visit2 = row("visit", 12, "number", 7);
        for (var event : List.of(read("payments", first), read("payments", second), read("payments", first),
                read("visits", visit1), read("visits", visit2), read("details", ext), read("patients", p1),
                read("patients", row("id", 2, "number", 8)))) {
            assertThat(feed(step, event)).isEmpty();
        }
        for (int h = 1; h <= 3; h++) {
            var root = read("cases", row("hospital", h, "case", 1, "patient_id", h == 3 ? 2 : 1));
            var doc = deliver(step, assembler, out, root).getFirst();
            var embedded = patientOf(doc);
            if (h < 3) {
                assertThat(embedded).containsEntry("paid", 30L).containsEntry("visit_count", 2L)
                        .containsEntry("tier", "gold").doesNotContainKey("payments");
                assertThat(embedded.get("visits")).asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.LIST)
                        .containsExactlyInAnyOrder(visit1, visit2);
            } else {
                assertThat(embedded).containsEntry("paid", null).containsEntry("visit_count", 0L)
                        .containsEntry("visits", List.of()).doesNotContainKey("tier");
            }
        }
        var moved = row("payment", 1, "number", 8, "amount", 10L);
        var changes = deliver(step, assembler, out, Envelope.update(1, "payments", first, moved, null).withOrder(at(41)));
        assertThat(changes).extracting(doc -> doc.after().get("hospital")).containsExactlyInAnyOrder(1, 2, 3);
        assertThat(changes).allSatisfy(doc -> assertThat(patientOf(doc))
                .containsEntry("paid", doc.after().get("hospital").equals(3) ? 10L : 20L));
        var cleared = deliver(step, assembler, out, Envelope.delete(2, "details", ext, null).withOrder(at(42)));
        assertThat(cleared).hasSize(2).allSatisfy(doc -> {
            assertThat(patientOf(doc)).doesNotContainKey("tier");
            assertThat(doc.removed()).doesNotContain("tier");
        });
        var absent = deliver(step, assembler, out, Envelope.delete(3, "patients", p1, null).withOrder(at(43)));
        assertThat(absent).hasSize(2).allSatisfy(doc -> {
            assertThat(doc.after()).doesNotContainKey("patient");
            assertThat(doc.removed()).containsExactly("patient");
        });
        var restored = deliver(step, assembler, out, Envelope.insert(4, "patients", p1, null).withOrder(at(44)));
        assertThat(restored).hasSize(2).allSatisfy(doc -> assertThat(patientOf(doc))
                .containsEntry("paid", 20L).containsEntry("visit_count", 2L).doesNotContainKey("tier"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> patientOf(Envelope doc) {
        return (Map<String, Object>) doc.after().get("patient");
    }

    private static List<Envelope> deliver(NestMembership step, AssemblerProcessor assembler,
            TestOutbox out, Envelope event) {
        var updates = feed(step, event).stream().map(update -> Tuple2.tuple2(event, update)).toList();
        assembler.process(0, new TestInbox(updates));
        var result = new ArrayList<Object>();
        out.drainQueueAndReset(0, result, false);
        return result.stream().map(Envelope.class::cast).toList();
    }

    @Test void aFilteredTailSettlesOnceAndEarlierRootsRetainOnlyTheirIndependentPositions() throws Exception {
        var step = open();
        feed(step, read("patients", row("id", 1, "number", 7)));
        var roots = new ArrayList<Tuple2<Envelope, NestMembership.Update>>();
        for (int h = 1; h <= 2; h++) {
            var root = read("cases", row("hospital", h, "case", 1, "patient", 1));
            roots.add(Tuple2.tuple2(root, feed(step, root).getFirst()));
        }
        var event = Envelope.insert(1, "payments", payment(11, 10, 7), null)
                .withPosition(new ChainPosition(at(101), "original-token"));
        var wave = feed(step, event);
        assertThat(wave).hasSize(2);
        var lastHospital = wave.getLast().key().getFirst();
        var store = new Cold<RootAssembly>();
        var assembler = new AssemblerProcessor(TREE.assembler(), TREE.slots(), store, "doc")
                .withOutputTargets(List.of(new NestBinding.OutputTarget("sink", "cases", "origin",
                        List.of("hospital", "case"), List.of())))
                .withOutputStages(List.of(new NestBinding.OutputStage("filter",
                        () -> doc -> lastHospital.equals(doc.after().get("hospital")) ? List.of() : List.of(doc))));
        var target = new TestOutbox(16);
        assembler.init(target, new TestProcessorContext());
        assembler.process(0, new TestInbox(roots));
        assembler.tryProcess();
        target.drainQueueAndReset(0, new ArrayList<>(), false);

        var key = wave.getFirst().key();
        var earlier = store.load(key);
        var other = Map.of("cases", new ChainPosition(at(57), "other-token"));
        earlier.absorb(other);
        store.save(key, earlier);
        assembler.process(0, new TestInbox(wave.stream().map(u -> Tuple2.tuple2(event, u)).toList()));
        assembler.tryProcess();
        var messages = new ArrayList<Object>();
        target.drainQueueAndReset(0, messages, false);
        assertThat(messages).hasSize(2);
        assertThat(((Envelope) messages.getFirst()).positions()).isEqualTo(other);
        assertThat(messages.getLast()).isEqualTo(new SettledPositions(event.positions()));
        assertThat(store.load(key).outputHistory().outputs().values().iterator().next().positions())
                .containsAllEntriesOf(event.positions()).containsAllEntriesOf(other);
    }

    @Test void nonFinalWorkHoldsTheWatermarkAcrossStorageAndFolding() {
        var root = new RootAssembly();
        root.applyRoot(row("id", 1), at(1));
        var first = Map.of("child", new ChainPosition(at(41), "first"));
        var second = Map.of("child", new ChainPosition(at(42), "second"));
        root.absorb(first, false);
        var reopened = (RootAssembly) NestStateEncoding.decode("p", NestStateEncoding.encode(root));
        assertThat(reopened.lowestUnsentByChain()).isEqualTo(first);
        assertThat(reopened.covered()).isEqualTo(first);
        assertThat(reopened.committable()).isEmpty();
        reopened.absorb(second);
        assertThat(reopened.lowestUnsentByChain()).isEqualTo(first);
        assertThat(reopened.covered()).isEqualTo(second);
        reopened.documentSent();
        assertThat(reopened.lowestUnsentByChain()).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 2, 100})
    void unrelatedRootsDoNotExpandTheReadSetOfASharedChange(int fanout) {
        var observedRows = new Observed<NestMember>();
        var observedLinks = new Observed<Set<Object>>();
        var settings = NestSettings.defaults();
        var step = new NestMembership(TREE, observedRows, observedLinks, settings, lookup -> new HeapNestStore<>());
        feed(step, read("payments", payment(11, 10, 7)));
        feed(step, read("patients", row("id", 1, "number", 7)));
        var expected = new ArrayList<List<Object>>();
        for (int i = 1; i <= fanout; i++) {
            feed(step, read("cases", row("hospital", i, "case", 1, "patient", 1)));
            expected.add(List.of(i, 1));
        }
        assertThat(observedRows.count()).isEqualTo(fanout + 2L);
        Set<String> rowKeys = Set.of();
        Set<String> linkKeys = Set.of();
        for (int change = 0; change < 3; change++) {
            if (change == 1) {
                for (int i = 1; i <= 1000; i++) {
                    feed(step, read("cases", row("hospital", i, "case", 2, "patient", i + 1)));
                }
            }
            if (change == 2) {
                step = new NestMembership(TREE, observedRows, observedLinks, settings, lookup -> new HeapNestStore<>());
            }
            observedRows.reset();
            observedLinks.reset();
            var event = Envelope.update(1, "payments", payment(11, 10 + change, 7),
                    payment(11, 11 + change, 7), null).withOrder(at(101 + change));
            long start = System.nanoTime();
            var cursor = step.apply("payments", event);
            var first = cursor.next();
            int firstKeys = observedRows.touched.size();
            // A blocked consumer may cause one key of lookahead, never a whole second tree.
            assertThat(firstKeys).isLessThanOrEqualTo(4);
            var actual = new ArrayList<List<Object>>();
            for (var update = first; ; update = cursor.next()) {
                actual.add(update.key());
                assertThat(update.elements()).extracting(NestElement::fields).containsOnlyOnce(event.after());
                assertThat(update.last()).isEqualTo(actual.size() == fanout);
                if (!cursor.hasNext()) break;
            }
            long elapsed = System.nanoTime() - start;
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            if (change == 0) {
                rowKeys = Set.copyOf(observedRows.touched);
                linkKeys = Set.copyOf(observedLinks.touched);
            } else {
                assertThat(observedRows.touched).isEqualTo(rowKeys);
                assertThat(observedLinks.touched).isEqualTo(linkKeys);
            }
            System.out.printf("Nest membership fanout=%d change=%d firstKeys=%d rowKeys=%d linkKeys=%d "
                            + "reads=%d writes=%d encodedBytes=%d ns=%d%n",
                    fanout, change, firstKeys, rowKeys.size(), linkKeys.size(),
                    observedRows.reads + observedLinks.reads, observedRows.writes + observedLinks.writes,
                    observedRows.bytes + observedLinks.bytes, elapsed);
        }
    }

    @Test void aPatientRegisteredInSeparateBatchesKeepsEveryRootAndOnlyItsOwnTotals() throws Exception {
        var visits = new Embed("visits", Map.of("number", "number"), EmbedAs.ARRAY, "visits",
                List.of("visit"), null, null, true, null,
                Map.of("count", RollupField.of(RollupFunction.COUNT, true, null, null, null)));
        var payments = new Embed("payments", Map.of("number", "number"), EmbedAs.ROLLUP, null,
                List.of("payment"), null, null, true, null,
                Map.of("paid", RollupField.of(RollupFunction.SUM, "$amount", null, null, null)));
        var parent = keyed(embed("patients", "id", "patient", EmbedAs.OBJECT, "patient", null, visits, payments),
                List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("cases", List.of("case"), parent),
                alias -> alias.equals("payments") ? new NestTable(alias, List.of("payment"), List.of(),
                        List.of("payment", "number", "amount"), Map.of("amount", ValueType.INT64))
                        : new NestTable(alias, List.of()));
        var step = new NestMembership(tree, rows, links, NestSettings.defaults(), lookup -> new HeapNestStore<>());
        var assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), assemblies, "doc");
        assembler.init(output, new TestProcessorContext());
        var first = row("payment", 1, "number", 7, "amount", 10L);
        var p1 = row("id", 1, "number", 7);
        for (var event : List.of(read("payments", first),
                read("payments", row("payment", 2, "number", 7, "amount", 20L)),
                read("visits", row("visit", 11, "number", 7)), read("visits", row("visit", 12, "number", 7)),
                read("visits", row("visit", 13, "number", 8)), read("patients", p1),
                read("patients", row("id", 2, "number", 7)), read("patients", row("id", 3, "number", 8)))) {
            assertThat(feed(step, event)).isEmpty();
        }
        for (var batch : List.of(java.util.stream.IntStream.rangeClosed(1, 16).boxed().toList(), List.of(17))) {
            var pending = new ArrayList<Object>();
            for (int id : batch) {
                int patient = id == 1 || id == 17 ? 1 : id <= 3 ? 2 : 3;
                var root = read("cases", row("case", id, "patient", patient));
                for (var update : feed(step, root)) pending.add(Tuple2.tuple2(root, update));
            }
            assembler.process(0, new TestInbox(pending));
            var rendered = new ArrayList<Object>();
            output.drainQueueAndReset(0, rendered, false);
            var docs = rendered.stream().map(Envelope.class::cast).toList();
            assertThat(docs).extracting(doc -> (Integer) doc.after().get("case"))
                    .containsExactlyInAnyOrderElementsOf(batch);
            for (var doc : docs) {
                boolean shared = List.of(1, 2, 3, 17).contains(doc.after().get("case"));
                assertThat(patientOf(doc)).containsEntry("paid", shared ? 30L : null)
                        .containsEntry("count", shared ? 2L : 1L);
            }
            System.out.println("Nest assembled case batch " + batch);
        }
        var paid = deliver(step, assembler, output, Envelope.update(1, "payments", first,
                row("payment", 1, "number", 7, "amount", 15L), null).withOrder(at(101)));
        assertThat(paid).extracting(doc -> doc.after().get("case")).containsExactlyInAnyOrder(1, 2, 3, 17);
        for (var doc : paid) assertThat(patientOf(doc)).containsEntry("paid", 35L).containsEntry("count", 2L);
        var moved = deliver(step, assembler, output, Envelope.update(2, "patients", p1,
                row("id", 1, "number", 8), null).withOrder(at(102)));
        assertThat(moved).extracting(doc -> doc.after().get("case")).containsExactlyInAnyOrder(1, 17);
        for (var doc : moved) assertThat(patientOf(doc)).containsEntry("paid", null).containsEntry("count", 1L);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 16, 17})
    void aWideCardIsChargedPerAccountAndStreamedOneRootAtATime(int roots) throws Exception {
        var card = keyed(embed("cards", "group", "group", EmbedAs.ARRAY, "cards", null), List.of("card"));
        var account = keyed(embed("accounts", "owner", "customer", EmbedAs.ARRAY, "accounts", null, card),
                List.of("account"));
        var tree = NestTopology.compile("p", "doc", nest("customers", List.of("customer"), account),
                alias -> new NestTable(alias, List.of()));
        var observed = new Observed<NestMember>();
        var settings = NestSettings.defaults().withElementLimit(tree.assembler().mapName(), 4);
        var step = new NestMembership(tree, observed, links, settings, lookup -> new HeapNestStore<>());
        var assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), new HeapNestStore<>(), "doc");
        assembler.init(output, new TestProcessorContext());
        for (int i = 1; i <= roots; i++) {
            for (int j = 0; j < 2; j++) {
                feed(step, read("accounts", row("owner", i, "account", 2 * i + j, "group", 7)));
            }
            deliver(step, assembler, output, read("customers", row("customer", i)));
        }
        observed.reset();
        var payload = "x".repeat(1280 * 1024);
        var change = Envelope.insert(1, "cards", row("card", 1, "group", 7, "payload", payload), null)
                .withPosition(new ChainPosition(at(101), "card-change"));
        var cursor = step.apply("cards", change);
        var seen = new java.util.HashSet<Integer>();
        while (cursor.hasNext()) {
            var update = cursor.next();
            if (seen.isEmpty()) {
                assertThat(observed.bytes).as("only one root may expand before the first handoff").isLessThan(4L << 20);
            }
            assembler.process(0, new TestInbox(List.of(Tuple2.tuple2(change, update))));
            var rendered = new ArrayList<Object>();
            output.drainQueueAndReset(0, rendered, false);
            assertThat(rendered).hasSize(1);
            var doc = (Envelope) rendered.getFirst();
            int owner = (int) doc.after().get("customer");
            assertThat(seen.add(owner)).isTrue();
            assertThat(doc.positions()).isEqualTo(seen.size() == roots ? change.positions() : Map.of());
            var accounts = (List<?>) doc.after().get("accounts");
            assertThat(accounts).hasSize(2);
            var ids = new java.util.HashSet<Integer>();
            for (var element : accounts) {
                var item = (Map<?, ?>) element;
                ids.add((Integer) item.get("account"));
                var cards = (List<?>) item.get("cards");
                assertThat(cards).hasSize(1);
                var value = (Map<?, ?>) cards.getFirst();
                assertThat(value.get("card")).isEqualTo(1);
                assertThat(payload.equals(value.get("payload"))).isTrue();
            }
            assertThat(ids).containsExactlyInAnyOrder(2 * owner, 2 * owner + 1);
        }
        assertThat(seen).containsExactlyInAnyOrderElementsOf(java.util.stream.IntStream.rangeClosed(1, roots).boxed().toList());
        assertThat(observed.count()).isEqualTo(3L * roots + 1);
        System.out.printf("Wide card roots=%d contributions=%d logicalBytes=%d rowBytes=%d%n",
                roots, roots * 2, payload.length() * roots * 2, observed.bytes);
        var extra = Envelope.insert(2, "cards", row("card", 2, "group", 7, "payload", "extra"), null)
                .withOrder(at(102));
        assertThatThrownBy(() -> step.apply("cards", extra).next()).isInstanceOfSatisfying(TapstateException.class,
                error -> assertThat(error.code()).isEqualTo(NestError.ROOT_FANOUT_LIMIT_EXCEEDED));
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

    @Test void aSelfJoinOnlyReleasesTheInsertOnItsLastOutput() throws Exception {
        var colleagues = keyed(embed("employees", "team", "team", EmbedAs.ARRAY, "colleagues", null), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("employees", List.of("id"), colleagues),
                alias -> new NestTable(alias, List.of("id")));
        var step = new NestMembership(tree, rows, links, NestSettings.defaults(), lookup -> new HeapNestStore<>());
        var assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), assemblies, "doc");
        assembler.init(output, new TestProcessorContext());
        deliver(step, assembler, output, read("employees", row("id", 1, "team", "A")));
        var change = Envelope.insert(1, "employees", row("id", 2, "team", "A"), null)
                .withPosition(new ChainPosition(at(101), "insert"));
        var writes = deliver(step, assembler, output, change);
        assertThat(writes).hasSize(2);
        assertThat(writes.getFirst().positions()).doesNotContainValue(change.position());
        assertThat(writes.getLast().positions()).containsAllEntriesOf(change.positions());
    }

    @Test void aDeclaredKeyWithoutSourceIdentityNeedsPhysicalOwnerChecks() {
        var tree = NestTopology.compile("p", "doc",
                nest("cases", List.of("case"),
                        keyed(embed("payments", "number", "case", EmbedAs.ARRAY, "payments", null),
                                List.of("payment"))),
                alias -> new NestTable(alias, alias.equals("payments") ? List.of() : List.of("case")));
        assertThat(tree.requiresMembership()).isTrue();
    }

    @Test void manualReplicaKeysProveOwnershipAcrossTuplesAndRestarts() {
        var tree = NestTopology.compile("p", "doc",
                nest("cases", List.of("hospital", "case"),
                        keyed(embed("payments", "number", "case", EmbedAs.ARRAY, "payments", null),
                                List.of("payment"))),
                alias -> new NestTable(alias, alias.equals("payments") ? List.of() : List.of("hospital", "case")));
        var relations = readers(tree, Map.of(), new ArrayList<>(), false);
        java.util.function.Supplier<NestMembership> create = () -> new NestMembership(tree, rows, links,
                NestSettings.defaults(), lookup -> new HeapNestStore<>()).withRelations(relations);
        var first = read("payments", payment(11, 10, 7));
        var other = read("payments", payment(12, 10, 8));
        var step = create.get();
        feed(step, first);
        feed(step, first);
        var saved = new LinkedHashMap<>(rows.data);
        var registered = new LinkedHashMap<>(links.data);
        for (var attempt : List.of(step, create.get())) {
            assertThatThrownBy(() -> feed(attempt, other)).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(NestError.ROW_KEY_COLLISION));
            assertThat(rows.data).containsExactlyEntriesOf(saved);
            assertThat(links.data).containsExactlyEntriesOf(registered);
        }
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
        var insert = Envelope.insert(2, "payments", payment(12, 20, 7), null)
                .withPositions(Map.of("payments", new ChainPosition(at(42), "insert-token")));
        var delete = Envelope.delete(1, "payments", original, null)
                .withPositions(Map.of("payments", new ChainPosition(at(41), "delete-token")));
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
        var assembler = new AssemblerProcessor(TREE.assembler(), TREE.slots(), new HeapNestStore<>(), "doc");
        var target = new TestOutbox(32);
        assembler.init(target, new TestProcessorContext());
        assembler.process(0, new TestInbox(setup.stream().filter(Tuple2.class::isInstance).toList()));
        target.drainQueueAndReset(0, new ArrayList<>(), false);
        assembler.process(0, new TestInbox(results.stream().filter(Tuple2.class::isInstance).toList()));
        var rendered = new ArrayList<Object>();
        target.drainQueueAndReset(0, rendered, false);
        assertThat(rendered).hasSize(10);
        for (int i = 0; i < rendered.size(); i++) {
            var output = (Envelope) rendered.get(i);
            var expected = i < 5 ? delete : insert;
            if (i % 5 == 4) assertThat(output.positions()).isEqualTo(expected.positions());
            else assertThat(output.positions()).doesNotContainKey("payments");
        }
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
