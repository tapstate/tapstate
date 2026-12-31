package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.tables;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.jet.core.Watermark;
import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.runtime.engine.ChainAxes;
import io.tapstate.runtime.engine.FrontierOrders;
import io.tapstate.runtime.engine.ReplayFloor;
import io.tapstate.runtime.engine.OperatorMapBinding;
import io.tapstate.runtime.engine.OperatorMapBindings;
import io.tapstate.runtime.engine.OperatorMapCapacity;
import io.tapstate.runtime.engine.OperatorMapConfigurations;
import io.tapstate.runtime.engine.OperatorMapCoordinates;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.KeyedStateStore;
import io.tapstate.spi.store.PipelineIntentScope;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class RootStateBatchTest {
    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"count", "bytes", "epoch", "mixed"})
    void aReplicaBatchChecksItsLastPositionBeforeAnyRootCanLeave(String boundary) throws Exception {
        withBackedStore((topology, store, cold, counts) -> {
            var checked = new ArrayList<Long>();
            var out = new TestOutbox(64);
            var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc")
                    .withReplicaSnapshotRows(new NestBinding.ReplicaSnapshotRows() {
                        @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
                        @Override public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
                        @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                            throw new AssertionError("no discovery for a known parent");
                        }
                        @Override public void await(int ordinal, Envelope event) {
                            checked.add(event.position().order().seq());
                            if (event.position().order().seq() == 19) throw new IllegalStateException("failed replica");
                        }
                    });
            processor.init(out, new TestProcessorContext());
            var changes = new TestInbox();
            for (int seq = 1; seq <= 19; seq++) {
                String key = "A" + seq;
                feed(processor, 0, Envelope.insert(seq, "customer", row("customer_id", key), null)
                        .withOrder(NestFixtures.at(1)));
                var policy = row("customer_id", key, "policy_id", key, "policy_no", 1, "cost", seq);
                if (boundary.equals("bytes") && seq >= 17) {
                    policy = new java.util.LinkedHashMap<>(policy);
                    policy.put("wide", "x".repeat(2304 * 1024));
                }
                var order = new SourceOrder(boundary.equals("epoch") && seq > 17 ? 2 : 1, seq);
                var change = boundary.equals("mixed") && (seq >= 9 && seq <= 16 || seq == 19)
                        ? Envelope.update(seq, "policy", policy, policy, null)
                        : Envelope.insert(seq, "policy", policy, null);
                changes.add(change.withOrder(order));
            }
            out.queue(0).clear();
            cold.writes.clear();
            assertThatThrownBy(() -> processor.process(1, changes)).hasMessageContaining("failed replica");
            if (boundary.equals("count") || boundary.equals("mixed")) {
                assertThat(checked).containsExactly(19L);
                assertThat(changes.size()).isEqualTo(19);
                assertThat(out.queue(0)).isEmpty();
            } else {
                assertThat(checked).containsExactly(17L, 18L, 19L);
                assertThat(changes.size()).isOne();
                assertThat(out.queue(0)).hasSize(16);
            }
            for (int seq = 17; seq <= 19; seq++)
                assertThat(store.load(List.of("A" + seq)).elements()).isZero();
        });
    }

    @Test void aNoOpDepartureCannotExtendTheAlreadyCheckedPrefix() throws Exception {
        var topology = NestTopology.compile("p", "doc", nest("customer", List.of("customer_id"),
                NestTreeFixtures.tracking(embed("policy", "customer_id", "customer_id",
                        EmbedAs.ARRAY, "policies", List.of("policy_id")))), tables());
        var checked = new ArrayList<Long>();
        var source = new NestBinding.RowSource() {
            public List<String> key() { return List.of("policy_id"); }
            public Object scope() { return this; }
            public void await(Envelope event) { checked.add(event.position().order().seq()); }
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                throw new AssertionError("no row moved");
            }
        };
        var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), new HeapNestStore<>(), "doc")
                .withRelations(new NestRelations(topology, Map.of("customer", source, "policy", source)))
                .withReplicaSnapshotRows(roots -> { throw new AssertionError("not a snapshot"); });
        var out = new TestOutbox(16);
        processor.init(out, new TestProcessorContext());
        var edge = topology.assembler().inbound().stream().filter(NestInbound::carriesDepartures).findFirst().orElseThrow();
        var inbox = new TestInbox();
        for (int n = 1; n <= 17; n++) {
            var value = row("policy_id", n, "customer_id", 101);
            inbox.add(Envelope.update(n, "policy", value, value, null).withOrder(NestFixtures.at(n)));
        }
        processor.process(edge.ordinal(), inbox);
        assertThat(checked).containsExactly(17L);
        assertThat(inbox.isEmpty()).isTrue();
        assertThat(out.queue(0)).isEmpty();
    }

    @Test void oneLineUpdateReadsOnlyTheMissingRootAndSiblingAfterRestart() throws Exception {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("items", "order_id", "id", EmbedAs.ARRAY, "items", List.of("id"))),
                alias -> new NestTable(alias, List.of("id")));
        var calls = new ArrayList<String>();
        var orders = new java.util.LinkedHashMap<Integer, Map<String, Object>>();
        var items = new java.util.LinkedHashMap<Integer, Map<String, Object>>();
        var readers = new java.util.LinkedHashMap<String, NestBinding.RowSource>();
        Map.of("orders", orders, "items", items).forEach((alias, rows) -> readers.put(alias, new NestBinding.RowSource() {
            @Override public Object scope() { return alias; }
            @Override public List<String> key() { return List.of("id"); }
            @Override public void await(Envelope event) { assertThat(event.src()).isEqualTo(alias); }
            @Override public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                calls.add(alias + selected.keySet());
                var result = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                selected.forEach((id, key) -> result.put(id, rows.get(key.get("id"))));
                return result;
            }
        }));
        var relations = new NestRelations(tree, readers);
        withBackedStore(tree, (topology, store, cold, counts) -> {
            var assembly = new RootAssembly();
            var order = SourceOrder.snapshotRow(1);
            orders.put(101, row("id", 101, "note", "root-private"));
            assembly.applyRoot(orders.get(101), order);
            for (int id : List.of(41, 42)) {
                items.put(id, row("order_id", 101, "id", id, "description", "line-private-" + id));
                assembly.applyElement(new ElementRef(List.of("items"), null, List.of(id), null), items.get(id), order, Map.of());
            }
            assembly.compact(relations);
            byte[] shortState = NestStateEncoding.encode(assembly);
            assertThat(new String(shortState, java.nio.charset.StandardCharsets.UTF_8)).doesNotContain("private", "description", "note");
            store.save(List.of(101), (RootAssembly) NestStateEncoding.decode("test", shortState));
            for (int seq = 1; seq <= 2; seq++) {
                calls.clear();
                var note = seq == 1 ? "root-private" : "root-private" + "x".repeat(1_310_720);
                orders.put(101, row("id", 101, "note", note));
                var processor = new AssemblerProcessor(tree.assembler(), tree.slots(), store, "doc").withRelations(relations);
                var output = new TestOutbox(4);
                processor.init(output, new TestProcessorContext());
                var before = items.put(42, row("order_id", 101, "id", 42, "description", "new-" + seq));
                var edit = Envelope.update(seq, "items", before, items.get(42), null)
                        .withPosition(new ChainPosition(new SourceOrder(1, seq), "log-" + seq));
                processor.process(1, new TestInbox(List.of(edit)));
                var sent = new ArrayList<Object>();
                output.drainQueueAndReset(0, sent, false);
                assertThat(calls).containsExactly("orders[[101]]", "items[[41]]");
                assertThat(sent).singleElement().satisfies(item -> assertThat(((Envelope) item).after())
                        .containsEntry("note", note).containsEntry("items", List.of(items.get(41), items.get(42))));
                for (var saved : List.of(store.load(List.of(101)), cold.lastCommittedRoot(List.of(101)))) {
                    var bytes = NestStateEncoding.encode(saved);
                    assertThat(new String(bytes, java.nio.charset.StandardCharsets.UTF_8))
                            .doesNotContain("private", "description", "note", "new-");
                    assertThat(bytes.length).isLessThan(shortState.length + 512);
                }
            }
        });
    }

    @ParameterizedTest
    @CsvSource({"false,16,3", "true,16,3", "true,1,33"})
    void wideRootsAreIndependentOfTheNumberOfUpdatesInTheInbox(boolean combined, int roots, int mebibytes)
            throws Exception {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("items", "order_id", "id", EmbedAs.ARRAY, "items", List.of("id"))),
                alias -> new NestTable(alias, List.of("id")));
        var source = new java.util.LinkedHashMap<Integer, Map<String, Object>>();
        var rootStore = new HeapNestStore<RootAssembly>();
        var reads = new ArrayList<Integer>();
        var readers = Map.<String, NestBinding.RowSource>of("orders", new NestBinding.RowSource() {
            public Object scope() { return "orders"; }
            public List<String> key() { return List.of("id"); }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                reads.add(selected.size());
                var found = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                selected.forEach((key, fields) -> found.put(key, source.get(fields.get("id"))));
                return found;
            }
        }, "items", new NestBinding.RowSource() {
            public Object scope() { return "items"; }
            public List<String> key() { return List.of("id"); }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                throw new AssertionError("the child update already carries its full row");
            }
        });
        var relations = new NestRelations(tree, readers);
        var wide = "x".repeat(mebibytes * 1024 * 1024);
        for (int id = 1; id <= roots; id++) {
            var fields = row("id", id, "note", wide);
            source.put(id, fields);
            var root = new RootAssembly();
            root.applyRoot(fields, new SourceOrder(1, 0));
            root.applyElement(new ElementRef(List.of("items"), null, List.of(id), null),
                    row("id", id, "order_id", id, "amount", 0), new SourceOrder(1, 0), Map.of());
            root.compact(relations);
            rootStore.save(List.of(id), root);
        }
        var out = new TestOutbox(64);
        var processor = new AssemblerProcessor(tree.assembler(), tree.slots(), rootStore, "doc")
                .withRelations(relations);
        processor.init(out, new TestProcessorContext());
        var inbox = new TestInbox();
        for (int id = 1; id <= roots; id++) {
            inbox.add(Envelope.update(id, "items", row("id", id, "order_id", id, "amount", 0),
                    row("id", id, "order_id", id, "amount", 1), null).withOrder(new SourceOrder(1, id)));
            if (!combined) processor.process(1, inbox);
        }
        if (mebibytes > 32) {
            assertThatThrownBy(() -> processor.process(1, inbox))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(io.tapstate.spi.store.IoError.DOCUMENT_TOO_LARGE));
            assertThat(out.queue(0)).isEmpty();
            return;
        }
        if (combined) processor.process(1, inbox);
        assertThat(inbox).isEmpty();
        if (combined) assertThat(reads).containsExactly(16, 8, 8);
        else assertThat(reads).hasSize(16).allSatisfy(size -> assertThat(size).isOne());
        assertThat(out.queue(0)).extracting(item -> ((Envelope) item).after().get("id"))
                .containsExactlyElementsOf(java.util.stream.IntStream.rangeClosed(1, roots).boxed().toList());
        assertThat(out.queue(0)).hasSize(roots).allSatisfy(item -> {
            var document = ((Envelope) item).after();
            assertThat(document).containsEntry("note", wide);
            assertThat((List<?>) document.get("items")).singleElement().satisfies(child ->
                    assertThat(((Map<?, ?>) child).get("amount")).isEqualTo(1));
        });
        for (int id = 1; id <= roots; id++) assertThat(new String(NestStateEncoding.encode(rootStore.load(List.of(id))),
                java.nio.charset.StandardCharsets.UTF_8)).doesNotContain("note", "amount", "xxxx");
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void physicalHydrationPagesDeduplicateAndStopAtTheByteBudget(boolean wide) {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("items", "order_id", "id", EmbedAs.ARRAY, "items", List.of("id"))),
                alias -> new NestTable(alias, List.of("id")));
        var calls = new ArrayList<Integer>();
        var payload = "x".repeat(wide ? 3 * 1024 * 1024 : 3);
        var reader = new NestBinding.RowSource() {
            public Object scope() { return "orders"; }
            public List<String> key() { return List.of("id"); }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                calls.add(selected.size());
                var found = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                selected.forEach((key, fields) -> found.put(key, row("id", fields.get("id"), "note", payload)));
                return found;
            }
        };
        var batch = new NestRelations(tree, Map.of("orders", reader, "items", reader)).new Batch();
        var delivered = new ArrayList<Map<String, Object>>();
        for (int id = 1; id <= 33; id++) for (int copy = 0; copy < 2; copy++)
            batch.add(List.of(), row("id", id), new SourceOrder(1, id), delivered::add);
        assertThat(batch.resolveWithinBudget()).isEqualTo(!wide);
        if (wide) {
            assertThat(calls).containsExactly(16);
            assertThat(delivered).isEmpty();
        } else {
            assertThat(calls).containsExactly(16, 16, 1);
            assertThat(delivered).hasSize(66).allSatisfy(row -> assertThat(row).containsEntry("note", payload));
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void boundedReadsKeepTheUnselectedScopeFencedAcrossPages(boolean overBudget) {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("items", "order_id", "id", EmbedAs.ARRAY, "items", List.of("id"))),
                alias -> new NestTable(alias, List.of("id")));
        var calls = new ArrayList<String>();
        var readers = new java.util.LinkedHashMap<String, NestBinding.RowSource>();
        for (var alias : List.of("orders", "items")) readers.put(alias, new NestBinding.RowSource() {
            public Object scope() { return alias; }
            public List<String> key() { return List.of("id"); }
            public void await(Envelope event) {}
            public void check() { calls.add("check " + alias); }
            public Optional<Map<Object, Map<String, Object>>> tryReadGroup(Map<Object, Map<String, Object>> keys) {
                calls.add("bounded " + alias + " " + keys.size());
                return overBudget ? Optional.empty() : Optional.of(keys);
            }
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                calls.add("page " + alias + " " + keys.size());
                return keys;
            }
        });
        var relations = new NestRelations(tree, readers);
        for (int pass = 0; pass < 2; pass++) {
            calls.clear();
            var batch = relations.new Batch();
            var delivered = new ArrayList<Map<String, Object>>();
            int count = pass == 0 ? 48 : 560;
            for (int id = 1; id <= count; id++) {
                batch.add(List.of("items"), row("id", id, "order_id", 1), new SourceOrder(1, id), delivered::add);
            }
            batch.resolve();
            assertThat(delivered).extracting(row -> row.get("id"))
                    .containsExactlyElementsOf(java.util.stream.IntStream.rangeClosed(1, count).boxed().toList());
            var expected = new ArrayList<>(List.of("check orders"));
            if (pass == 1) {
                for (int i = 0; i < 2; i++) {
                    expected.add("bounded items 256");
                    if (overBudget) expected.addAll(java.util.Collections.nCopies(16, "page items 16"));
                }
            }
            expected.add("bounded items 48");
            if (overBudget) expected.addAll(java.util.Collections.nCopies(3, "page items 16"));
            assertThat(calls).containsExactlyElementsOf(expected);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void sharedRowsRestoreOnlyTheCurrentRelation(boolean reverse) {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("left", "a", "id", EmbedAs.ARRAY, "left", List.of("id")),
                embed("right", "b", "id", EmbedAs.ARRAY, "right", List.of("id"))),
                alias -> new NestTable(alias, List.of("id")));
        var reads = new ArrayList<String>();
        var readers = new java.util.LinkedHashMap<String, NestBinding.RowSource>();
        for (var alias : List.of("orders", "left", "right")) readers.put(alias, new NestBinding.RowSource() {
            public Object scope() { return "shared"; }
            public List<String> key() { return List.of("id"); }
            public void await(Envelope event) {}
            public boolean advancedBeyond(SourceOrder order) { return true; }
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                assertThat(selected.keySet()).containsExactly(List.of(42));
                assertThat(selected.get(List.of(42))).containsEntry(alias.equals("left") ? "a" : "b",
                        alias.equals("left") ? 101 : 202);
                reads.add(alias);
                return Map.of(List.of(42), row("id", 42, "a", 101, "b", 202));
            }
        });
        var batch = new NestRelations(tree, readers).new Batch();
        var delivered = new java.util.LinkedHashMap<String, Map<String, Object>>();
        var a = io.tapstate.spi.sink.internal.SourceNumbers.carry(101);
        var b = io.tapstate.spi.sink.internal.SourceNumbers.carry(202);
        var pos = new SourceOrder(1, 1);
        for (var alias : reverse ? List.of("right", "left") : List.of("left", "right")) {
            var selection = alias.equals("left") ? row("id", 42, "a", a) : row("id", 42, "b", b);
            batch.add(List.of(alias), selection, pos, image -> delivered.put(alias, image));
        }
        batch.add(List.of("left"), row("id", 42, "a", io.tapstate.spi.sink.internal.SourceNumbers.carry(102)),
                pos, image -> delivered.put("moved", image));
        batch.add(List.of("left"), row("id", 42, "a", 101L), pos, image -> delivered.put("bare", image));
        batch.add(List.of("left"), row("id", 42, "a", 101), pos, image -> delivered.put("raw", image));
        batch.resolve();
        assertThat(reads).hasSize(1);
        assertThat(delivered.get("bare")).isEmpty();
        assertThat(delivered.get("moved")).isEmpty();
        assertThat(delivered.get("raw")).containsEntry("a", 101);
        assertThat(delivered.get("left")).containsEntry("a", a).containsEntry("b", 202);
        assertThat(delivered.get("right")).containsEntry("a", 101).containsEntry("b", b);
    }

    @Test void anOversizedHydrationBatchHasNoPartialDeliveryAcrossAliases() {
        var tree = NestTopology.compile("p", "doc", nest("orders", List.of("id"),
                embed("items", "order_id", "id", EmbedAs.ARRAY, "items", List.of("id"))),
                alias -> new NestTable(alias, List.of("id")));
        var reads = new ArrayList<String>();
        var readers = new java.util.LinkedHashMap<String, NestBinding.RowSource>();
        for (var alias : List.of("orders", "items")) readers.put(alias, new NestBinding.RowSource() {
            public Object scope() { return alias; }
            public List<String> key() { return List.of("id"); }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                reads.add(alias);
                return Map.of(List.of(1), row("id", 1, "order_id", 1, "note", "x".repeat(20 * 1024 * 1024)));
            }
        });
        var batch = new NestRelations(tree, readers).new Batch();
        var delivered = new ArrayList<Map<String, Object>>();
        batch.add(List.of(), row("id", 1), new SourceOrder(1, 1), delivered::add);
        batch.add(List.of("items"), row("id", 1, "order_id", 1), new SourceOrder(1, 1), delivered::add);
        assertThat(batch.resolveWithinBudget()).isFalse();
        assertThat(reads).containsExactly("orders", "items");
        assertThat(delivered).isEmpty();
    }

    @Test void aCompactGrandchildReplaysItsCommittedHistoryUnderAnUncompactedParent() {
        var topology = NestTopology.compile("p", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_id"),
                        embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id")))), tables());
        var root = new RootAssembly();
        var order = new SourceOrder(1, 7);
        var positions = Map.of("customer", new ChainPosition(order, "token"));
        root.applyRoot(Map.of("customer_id", "C1"), order);
        root.applyElement(new ElementRef(List.of("policies"), null, List.of("P1"), "P1"),
                Map.of("policy_id", "P1", "customer_id", "C1"), order, positions);
        var path = List.of("policies", "claims");
        root.applyElement(new ElementRef(path, "P1", List.of("K1"), null),
                Map.of("claim_id", "K1", "policy_id", "P1", "amount", 37), order, positions);
        root.rememberMissingObjects(List.of(), Map.of());
        root.documentSent();
        var target = new NestBinding.OutputTarget("sink", "docs", "origin", List.of("customer_id"), List.of());
        var keys = Map.<String, Object>of("customer_id", "C1");
        assertThat(root.hasCompactChildren()).isFalse();
        root.compactChildren(new NestInbound(2, "claim", path, List.of("policy_id"), List.of("claim_id")),
                List.of("claim_id"));
        var encoded = NestStateEncoding.encode(root);
        String stateKey = NestStateKeys.nameOf(List.of("C1"));
        assertThatThrownBy(() -> NestOutputReplay.inspectStored(stateKey, encoded, topology, "doc", List.of()))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(NestError.ROOT_HANDOVER_UNCONFIRMED));
        var confirmed = positions.get("customer");
        assertThat(NestOutputReplay.inferredImage(stateKey, encoded, topology, "doc", List.of(),
                Map.of(List.of(), confirmed, List.of("policies"), confirmed, path, confirmed))).contains(keys);
        root.outputHistory(NestOutputHistory.initialized(Map.of(target, new NestOutputHistory.Last(true, keys, positions))));
        var restored = (RootAssembly) NestStateEncoding.decode("root", NestStateEncoding.encode(root));
        var replay = NestOutputReplay.inspect(restored, topology, "doc", List.of());
        assertThat(replay.image()).contains(keys);
        assertThat(replay.positions()).isEqualTo(positions);
    }

    @Test void aResolvedReferenceReleasesTheQuietRootBoundAfterTheDocument() throws Exception {
        var topology = NestTopology.compile("p", "doc", nest("policy", List.of("policy_id"),
                embed("customer", "customer_id", "customer_id", EmbedAs.OBJECT, "customer", List.of())), tables());
        var lookup = topology.lookups().getFirst();
        var customers = new HeapNestStore<Map<String, Object>>();
        var axes = ChainAxes.assign(List.of("policy", "customer"));
        var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), new HeapNestStore<>(),
                "doc", axes, Map.of(0, List.of("policy"), lookup.touchOrdinal(), List.of("customer")),
                ReplayFloor.NONE, NestSettings.defaults(), NestClock.SYSTEM, NestSendPolicy.everyChange(),
                new HeapNestStore<>(), (from, released) -> { }, Map.of(lookup.mapName(), customers))
                .withReplicaSnapshotRows(new NestBinding.ReplicaSnapshotRows() {
                    @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
                    @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                        throw new AssertionError("CDC must not start another snapshot");
                    }
                });
        var out = new TestOutbox(1);
        processor.init(out, new TestProcessorContext());
        var order = new SourceOrder(1, 0);
        var bound = new Watermark(FrontierOrders.pack("policy", order), axes.axisOf("policy"));
        feed(processor, 0, Envelope.insert(1, "policy", row("policy_id", "P1", "customer_id", "C1"), null)
                .withOrder(order));
        assertThat(processor.tryProcessWatermark(0, bound)).isTrue();
        assertThat(processor.tryProcess()).isTrue();
        assertThat(out.queue(0)).isEmpty();
        var customer = row("customer_id", "C1", "name", "Bob");
        customers.save(List.of("C1"), customer);
        var wake = new TestInbox(List.of(new NestTouch(List.of("P1"), 2, Map.of(), true, false)));
        processor.process(lookup.touchOrdinal(), wake);
        assertThat(wake).isEmpty();
        var emitted = new ArrayList<Object>();
        out.drainQueueAndReset(0, emitted, false);
        assertThat(emitted).singleElement().isInstanceOfSatisfying(Envelope.class,
                row -> assertThat(row.after()).containsEntry("customer", customer));
        assertThat(processor.tryProcess()).isTrue();
        assertThat(out.queue(0)).containsExactly(bound);
    }

    @Test void preparedReferenceRowsShareLookupRegistrationAndKeepUnmatchedParents() {
        var topology = NestTopology.compile("p", "doc", nest("policy", List.of("policy_id"),
                embed("customer", "customer_id", "customer_id", EmbedAs.OBJECT, "customer", List.of())), tables());
        var branches = topology.snapshotBranches();
        assertThat(branches).hasSize(1);
        var branch = branches.getFirst();
        assertThat(branch.lookup()).isNotNull();
        NestBinding.ReplicaSnapshotRows rows = new NestBinding.ReplicaSnapshotRows() {
            @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                throw new AssertionError("already supplied the prepared read");
            }
            @Override public List<NestTopology.Branch> branches() { return branches; }
            @Override public List<String> rowKey(int ordinal) { return List.of("customer_id"); }
        };
        var roots = List.of(
                Envelope.read(1, "policy", row("policy_id", "P1", "customer_id", "C1"), null).withOrder(SNAPSHOT),
                Envelope.read(1, "policy", row("policy_id", "P2", "customer_id", "C1"), null).withOrder(SNAPSHOT),
                Envelope.read(1, "policy", row("policy_id", "P3", "customer_id", "missing"), null).withOrder(SNAPSHOT));
        var selected = Envelope.read(1, "customer", row("customer_id", "C1", "name", "Alice"), null).withOrder(SNAPSHOT);
        var wave = NestSnapshotProcessor.assemble(topology, roots,
                List.of(new NestBinding.SnapshotChild(branch.ordinal(), selected)), rows);
        assertThat(wave.roots()).hasSize(3);
        var lookup = branch.lookup().mapName();
        for (int i = 0; i < 2; i++) {
            assertThat(wave.roots().get(i).f1().references().get(lookup).get(List.of("C1")))
                    .isEqualTo(selected.after());
        }
        assertThat(wave.roots().get(2).f1().references().get(lookup).get(List.of("missing"))).isEmpty();
        assertThat(wave.registrations()).hasSize(2);
        var shared = wave.registrations().stream().map(NestSnapshotProcessor.Send::registration)
                .filter(registration -> registration.key().equals(List.of("C1"))).findFirst().orElseThrow();
        assertThat(shared.referrers()).containsExactly(List.of("P1"), List.of("P2"));
        assertThat(shared.selection()).containsEntry("customer_id", "C1");
    }

    @Test
    void commitsAtSixteenDistinctKeysOrThirtyMilliseconds() {
        var clock = new AtomicLong();
        var commits = new ArrayList<List<Object>>();
        var batch = new RootStateBatch(recording(commits), clock::get);

        batch.add("first", new RootAssembly());
        clock.set(29);
        batch.beforeRead("other");
        assertThat(commits).isEmpty();
        clock.set(30);
        batch.beforeRead("other");
        assertThat(commits).containsExactly(List.of("first"));

        for (int i = 0; i < 16; i++) batch.add(i, new RootAssembly());
        assertThat(commits).hasSize(2);
        assertThat(commits.getLast()).hasSize(16);
        assertThat(batch.pending()).isFalse();
    }

    @Test
    void commitsBeforeReadingAnAlreadyStagedRoot() {
        var commits = new ArrayList<List<Object>>();
        var batch = new RootStateBatch(recording(commits), () -> 0L);
        batch.add("A", new RootAssembly());
        batch.add("B", new RootAssembly());
        batch.beforeRead("A");
        assertThat(commits).containsExactly(List.of("A", "B"));
        assertThat(batch.pending()).isFalse();
    }

    @Test
    void theAssemblerUsesItsInjectedClockForTheRootBatchDeadline() throws Exception {
        withBackedStore((topology, store, cold, counts) -> {
            var outbox = new TestOutbox(32);
            var clock = new AtomicLong();
            var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc",
                    ChainAxes.assign(List.of("policy")), Map.of(1, List.of("policy")), ReplayFloor.NONE,
                    NestSettings.defaults(), clock::get, NestSendPolicy.within(50));
            processor.init(outbox, new TestProcessorContext());
            feed(processor, 0, Envelope.insert(1, "customer", row("customer_id", "C1"), null)
                    .withOrder(NestFixtures.at(1)));
            outbox.queue(0).clear();
            cold.writes.clear();

            clock.set(100);
            feed(processor, 1, policy(2, "C1", "P1"));
            // Let the system clock pass the batch deadline while the injected clock is still frozen.
            Thread.sleep(50);
            clock.set(129);
            assertThat(processor.tryProcess()).isTrue();
            assertThat(cold.writes).isEmpty();
            assertThat(outbox.queue(0)).isEmpty();

            clock.set(130);
            assertThat(processor.tryProcess()).isTrue();
            assertThat(cold.writes).containsExactly(1);
            assertThat(outbox.queue(0)).hasSize(1);
        });
    }

    @Test
    void theAssemblerDoesNotEmitOrPublishHotStateWhenTheColdWriteFails() throws Exception {
        withBackedStore((topology, store, cold, counts) -> {
            var outbox = new TestOutbox(32);
            var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc");
            processor.init(outbox, new TestProcessorContext());
            feed(processor, 0, Envelope.insert(1, "customer", row("customer_id", "C1"), null)
                    .withOrder(NestFixtures.at(1)));
            var key = NestKeys.valuesOf(row("customer_id", "C1"), List.of("customer_id"));
            var drained = new ArrayList<Object>();
            outbox.drainQueueAndReset(0, drained, false);
            assertThat(drained).hasSize(1);

            cold.reject = true;
            var child = Envelope.insert(2, "policy",
                    row("customer_id", "C1", "policy_id", "P1", "policy_no", "123"), null)
                    .withOrder(NestFixtures.at(2));
            assertThatThrownBy(() -> {
                feed(processor, 1, child);
                processor.completeEdge(1);
            }).isInstanceOf(IllegalStateException.class).hasMessage("fixture refused the write");
            drained.clear();
            outbox.drainQueueAndReset(0, drained, false);
            assertThat(drained).isEmpty();
            assertThat(store.load(key).elements()).isZero();

            cold.reject = false;
            assertThat(processor.completeEdge(1)).isTrue();
            outbox.drainQueueAndReset(0, drained, false);
            assertThat(drained).hasSize(1);
            assertThat(store.load(key).elements()).isEqualTo(1);
        });
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void expiringRootsCommitTogetherBeforeTheirDocumentsAndWatermark(boolean reject, boolean selected) throws Exception {
        withBackedStore((topology, store, cold, counts) -> {
            var outbox = new TestOutbox(2);
            var clock = new AtomicLong();
            var axes = ChainAxes.assign(List.of("policy"));
            var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc", axes,
                    Map.of(1, List.of("policy")), ReplayFloor.NONE, NestSettings.defaults(), clock::get,
                    NestSendPolicy.within(50));
            var target = new NestBinding.OutputTarget("sink", "people", "origin", List.of("customer_id"), List.of());
            if (selected) processor.withOutputTargets(List.of(target));
            processor.init(outbox, new TestProcessorContext());
            for (String root : List.of("C1", "C2")) {
                feed(processor, 0, Envelope.insert(1, "customer", row("customer_id", root), null)
                        .withOrder(NestFixtures.at(1)));
            }
            assertThat(outbox.queue(0)).hasSize(2);
            outbox.queue(0).clear();

            clock.set(1);
            feed(processor, 1, policy(2, "C1", "P1"));
            feed(processor, 1, policy(3, "C2", "P2"));
            assertThat(processor.saveToSnapshot()).isTrue();
            assertThat(outbox.queue(0)).isEmpty();
            cold.writes.clear();

            clock.set(50);
            var watermark = new Watermark(FrontierOrders.pack("policy", NestFixtures.at(3)),
                    axes.axisOf("policy"));
            cold.reject = reject;
            if (reject) {
                assertThatThrownBy(() -> processor.tryProcessWatermark(1, watermark))
                        .isInstanceOf(IllegalStateException.class).hasMessage("fixture refused the write");
                assertThat(outbox.queue(0)).isEmpty();
            } else {
                assertThat(processor.tryProcessWatermark(1, watermark)).isFalse();
                assertThat(outbox.queue(0)).hasSize(2).allMatch(Envelope.class::isInstance);
                if (selected) {
                    for (String key : List.of("C1", "C2")) {
                        var last = store.load(List.of(key)).outputHistory().outputs().get(target);
                        assertThat(last.values()).containsEntry("customer_id", key);
                        assertThat(last.positions().get("policy").order()).isEqualTo(NestFixtures.at(key.equals("C1") ? 2 : 3));
                    }
                }
                outbox.queue(0).clear();
                assertThat(processor.tryProcessWatermark(1, watermark)).isTrue();
                assertThat(outbox.queue(0)).containsExactly(watermark);
            }
            assertThat(cold.writes).containsExactly(2);
        });
    }

    @Test
    void independentCdcReadsRootsAndSharedReferencesTogetherButKeepsRepeatedRootsOrdered() throws Exception {
        withBackedStore((unused, store, cold, counts) -> {
            var tree = nest("customer", List.of("customer_id"),
                    embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no")),
                    new Embed("seg", Map.of("segment_cd", "segment_cd"), EmbedAs.OBJECT, "segment",
                            List.of("segment_cd"), null, null, null, null));
            var fixtures = tables();
            var topology = NestTopology.compile("pipeline", "doc", tree,
                    alias -> alias.equals("seg") ? new NestTable("segment", List.of("segment_cd")) : fixtures.apply(alias));
            var lookup = new RecordingLookup();
            var outbox = new TestOutbox(16);
            var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc",
                    null, null, ReplayFloor.NONE, NestSettings.defaults(), NestClock.SYSTEM,
                    NestSendPolicy.everyChange(), null, (vertex, change) -> {},
                    Map.of(topology.lookups().getFirst().mapName(), lookup));
            processor.init(outbox, new TestProcessorContext());
            for (String root : List.of("C1", "C2")) {
                feed(processor, 0, Envelope.insert(1, "customer", row("customer_id", root, "segment_cd", "S"), null)
                        .withOrder(NestFixtures.at(1)));
            }
            outbox.queue(0).clear();
            lookup.queries.clear();
            long before = counts.getAsLong();

            var inbox = new TestInbox();
            inbox.queue().addAll(List.of(policy(2, "C1", "P1"), policy(3, "C2", "P2"), policy(4, "C1", "P3")));
            processor.process(1, inbox);
            assertThat(processor.saveToSnapshot()).isTrue();

            assertThat(inbox.isEmpty()).isTrue();
            var docs = outbox.queue(0).stream().map(Envelope.class::cast).toList();
            assertThat(docs.stream().map(e -> e.after().get("customer_id"))).containsExactly("C1", "C2", "C1");
            assertThat(docs.stream().map(e -> ((List<?>) e.after().get("policies")).size())).containsExactly(1, 1, 2);
            assertThat(lookup.queries).containsExactly(Set.of(List.of("S")), Set.of(List.of("S")));
            // Three states saved across two writes and two map read calls.
            assertThat(counts.getAsLong() - before).isEqualTo(5);
        });
    }

    private static final class RecordingLookup implements NestStore<Map<String, Object>> {
        private final List<Set<Object>> queries = new ArrayList<>();

        @Override public Map<String, Object> load(Object key) { throw new AssertionError("lookup should use loadAll"); }
        @Override public Map<Object, Map<String, Object>> loadAll(java.util.Collection<Object> keys) {
            queries.add(Set.copyOf(keys));
            return Map.of(List.of("S"), row("segment_cd", "S"));
        }
        @Override public void save(Object key, Map<String, Object> state) { throw new AssertionError("unexpected save"); }
        @Override public void remove(Object key) { throw new AssertionError("unexpected delete"); }
        @Override public long count() { return 1; }
    }

    @Test
    void replicaChangesFoldBeforeReadingOnlyMissingSiblingsAcrossRoots() throws Exception {
        withBackedStore((topology, store, cold, counts) -> {
            var out = new TestOutbox(32);
            var reads = new ArrayList<List<Object>>();
            var rows = new java.util.LinkedHashMap<Object, Map<String, Object>>();
            var confirmed = new AtomicLong(-1);
            var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc",
                    stream -> confirmed.get() < 0 ? Optional.empty() : Optional.of(NestFixtures.at(confirmed.get())))
                    .withReplicaSnapshotRows(new NestBinding.ReplicaSnapshotRows() {
                        @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
                        @Override public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
                        @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                            throw new AssertionError("known roots never rediscover their children");
                        }
                        @Override public Map<Object, Map<String, Object>> selected(int ordinal,
                                Map<Object, Map<String, Object>> keys) {
                            reads.add(keys.values().stream().map(key -> key.get("policy_id")).toList());
                            var found = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                            keys.forEach((key, identity) -> found.put(key, rows.get(identity.get("policy_id"))));
                            return found;
                        }
                    });
            processor.init(out, new TestProcessorContext());
            var changes = new TestInbox();
            for (String root : List.of("A", "B")) {
                feed(processor, 0, Envelope.insert(1, "customer", row("customer_id", root), null)
                        .withOrder(NestFixtures.at(1)));
                for (int line = 1; line <= 2; line++) {
                    var policy = row("customer_id", root, "policy_id", root + line, "policy_no", line, "cost", 2);
                    rows.put(root + line, policy);
                    changes.add(Envelope.insert(line, "policy", policy, null).withOrder(NestFixtures.at(line)));
                }
            }
            out.queue(0).clear();
            cold.writes.clear();
            processor.process(1, changes);
            assertThat(processor.completeEdge(1)).isTrue();
            assertThat(reads).isEmpty();
            assertThat(out.queue(0)).hasSize(2);
            assertThat(cold.writes).containsExactly(2);
            out.queue(0).clear();
            for (String root : List.of("A", "B")) {
                for (int version = 3; version <= 4; version++) {
                    var update = row("customer_id", root, "policy_id", root + 1, "policy_no", 1, "cost", version);
                    changes.add(Envelope.update(version, "policy", rows.put(root + 1, update), update, null)
                            .withOrder(NestFixtures.at(version)));
                }
            }
            processor.process(1, changes);
            assertThat(processor.completeEdge(1)).isTrue();
            assertThat(reads).containsExactly(List.of("A2", "B2"));
            assertThat(out.queue(0)).hasSize(2).allSatisfy(item -> {
                var event = (Envelope) item;
                var root = event.after().get("customer_id");
                assertThat(event.after().get("policies")).isEqualTo(List.of(rows.get(root + "1"), rows.get(root + "2")));
                assertThat(event.positions().get("policy").order()).isEqualTo(NestFixtures.at(4));
            });
            reads.clear();
            out.queue(0).clear();
            var edit = Envelope.update(5, "customer", row("customer_id", "A"),
                    row("customer_id", "A", "note", "new"), null).withOrder(NestFixtures.at(5));
            feed(processor, 0, edit);
            assertThat(reads).containsExactly(List.of("A1", "A2"));
            assertThat(out.queue(0)).hasSize(1);
            reads.clear();
            out.queue(0).clear();
            // Persisted state alone cannot establish delivery. An unconfirmed replay must redraw.
            feed(processor, 0, edit);
            assertThat(reads).containsExactly(List.of("A1", "A2"));
            assertThat(out.queue(0)).hasSize(1);
            reads.clear();
            out.queue(0).clear();
            confirmed.set(6);
            feed(processor, 0, edit);
            assertThat(reads).isEmpty();
            assertThat(out.queue(0)).noneMatch(Envelope.class::isInstance);
            out.queue(0).clear();
            feed(processor, 0, Envelope.delete(7, "customer", row("customer_id", "A"), null)
                    .withOrder(NestFixtures.at(7)));
            assertThat(reads).isEmpty();
            assertThat(out.queue(0)).singleElement().satisfies(item ->
                    assertThat(((Envelope) item).op()).isEqualTo(io.tapstate.core.event.Op.DELETE));
        });
    }

    @Test
    void replacingAReplicaIdentityPreservesThePrivateSlotAndItsDeleteSemanticsOnReplay() throws Exception {
        withBackedStore((topology, store, cold, counts) -> {
            var originals = new TestOutbox(16);
            var outputs = new TestOutbox(16);
            var baseline = new AssemblerProcessor(topology.assembler(), topology.slots(), new HeapNestStore<>(),
                    "doc", ReplayFloor.NONE);
            var reads = new ArrayList<List<Object>>();
            var physical = new java.util.LinkedHashMap<Object, Map<String, Object>>();
            var replica = new NestBinding.ReplicaSnapshotRows() {
                @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
                @Override public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
                @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                    throw new AssertionError("the relationship is already known");
                }
                @Override public Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> keys) {
                    reads.add(keys.values().stream().map(row -> row.get("policy_id")).toList());
                    var found = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                    keys.forEach((key, row) -> {
                        var image = physical.get(row.get("policy_id"));
                        if (image != null) found.put(key, image);
                    });
                    return found;
                }
            };
            var candidate = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc", ReplayFloor.NONE)
                    .withReplicaSnapshotRows(replica);
            baseline.init(originals, new TestProcessorContext());
            candidate.init(outputs, new TestProcessorContext());
            var root = row("customer_id", "A");
            var initial = Envelope.insert(1, "customer", root, null).withOrder(NestFixtures.at(1));
            feed(baseline, 0, initial);
            feed(candidate, 0, initial);
            var one = row("customer_id", "A", "policy_id", 41L, "policy_no", "slot", "cost", 5);
            var next = row("customer_id", "A", "policy_id", 42L, "policy_no", "slot", "cost", 7);
            var other = row("customer_id", "A", "policy_id", 43L, "policy_no", "slot", "cost", 9);
            var move = Envelope.update(3, "policy", one, next, null).withOrder(NestFixtures.at(3));
            for (var event : List.of(Envelope.insert(2, "policy", one, null).withOrder(NestFixtures.at(2)),
                    move, move, Envelope.insert(4, "policy", other, null).withOrder(NestFixtures.at(4)),
                    Envelope.delete(5, "policy", other, null).withOrder(NestFixtures.at(5)))) {
                originals.queue(0).clear();
                outputs.queue(0).clear();
                if (event.before() != null) physical.remove(event.before().get("policy_id"));
                if (event.after() != null) physical.put(event.after().get("policy_id"), event.after());
                feed(baseline, 1, event);
                feed(candidate, 1, event);
                assertThat(candidate.completeEdge(1)).isTrue();
                assertThat(baseline.completeEdge(1)).isTrue();
                assertThat(outputs.queue(0)).containsExactlyElementsOf(originals.queue(0));
                var restored = cold.lastCommittedRoot(List.of("A"));
                reads.clear();
                RootAssembly.resolveChildren(List.of(restored), topology.assembler().inboundFor(List.of("policies")), replica, null, false);
                var expected = event.after() == null ? List.of() : List.of(event.after());
                if (event.after() == null) assertThat(reads).isEmpty();
                else assertThat(reads).containsExactly(List.of(event.after().get("policy_id")));
                assertThat(restored.render(topology.slots()).orElseThrow()).isEqualTo(row("customer_id", "A", "policies", expected));
            }
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void stoppedMatchChangesKeepCompactChildrenAndUseOnlyConfirmedKeys(boolean explicit) throws Exception {
        var topology = NestTopology.compile("p", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var rows = preparedReads(topology, new ArrayList<>());
        var root = Envelope.read(1, "customer", row("customer_id", "C1", "number", 102), null).withOrder(SNAPSHOT);
        var detail = Envelope.read(1, "policy", row("customer_id", "C1", "policy_id", "P1",
                "policy_no", 7, "amount", 42), null).withOrder(SNAPSHOT);
        var old = new NestBinding.OutputTarget("sink", "orders", "old", List.of("customer_id"), List.of("number"));
        var next = new NestBinding.OutputTarget("sink", "orders", "new", List.of("number"), List.of("customer_id"));
        var store = new HeapNestStore<RootAssembly>();
        var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc")
                .withReplicaSnapshotRows(rows);
        if (explicit) assembler.withOutputTargets(List.of(old));
        var out = new TestOutbox(4);
        assembler.init(out, new TestProcessorContext());
        var wave = NestSnapshotProcessor.assemble(topology, List.of(root),
                List.of(new NestBinding.SnapshotChild(1, detail)), rows);
        assembler.process(0, new TestInbox(wave.roots()));
        assertThat(assembler.complete()).isTrue();
        assertThat(((Envelope) out.queue(0).element()).after()).containsEntry("policies", List.of(detail.after()));
        var key = List.of("C1");
        var address = NestStateKeys.nameOf(key);
        var bytes = NestStateEncoding.encode(store.load(key));
        assertThat(new String(bytes, java.nio.charset.StandardCharsets.UTF_8)).contains("replicaKey").doesNotContain("amount");
        var at = new ChainPosition(SNAPSHOT, "cut");
        var cutoff = new NestOutputReplay.InferredCutoff(
                new NestBinding.CompiledStep(topology, NestSettings.defaults(), List.of(old), List.of()),
                Map.of("customer", "customer", "policy", "policy"), Map.of("customer", at, "policy", at));
        var stored = explicit ? NestOutputReplay.readStored(address, bytes, topology, "doc", List.of())
                : cutoff.candidate(address, bytes, "doc", List.of());
        var prepared = stored.prepare(List.of(next));
        assertThat(new String(prepared, java.nio.charset.StandardCharsets.UTF_8)).contains("replicaKey").doesNotContain("amount");
        var restored = (RootAssembly) NestStateEncoding.decode("root", prepared);
        var last = restored.outputHistory().outputs().get(next);
        assertThat(last.values()).containsExactlyInAnyOrderEntriesOf(Map.of("number", 102, "customer_id", "C1"));
        assertThat(last.positions()).isEqualTo(stored.replay().positions());
        assertThat(NestStateEncoding.encode(store.load(key))).isEqualTo(bytes);
        if (explicit) {
            var mapped = new NestBinding.OutputTarget("sink", "orders", "mapped", List.of("alias"), List.of("customer_id"));
            io.tapstate.spi.transform.TransformPort rename = event -> List.of(Envelope.insert(event.ts(), event.src(),
                    Map.of("alias", event.after().get("number"), "customer_id", event.after().get("customer_id")), null));
            var candidate = NestOutputReplay.readStored(address, bytes, topology, "doc", List.of(rename), true);
            assertThat(candidate.candidateImage().orElseThrow()).containsEntry("alias", 102);
            var mappedBytes = candidate.prepare(List.of(mapped));
            var mappedRoot = (RootAssembly) NestStateEncoding.decode("root", mappedBytes);
            assertThat(mappedRoot.outputHistory().outputs().get(mapped).values()).containsEntry("alias", 102);
        }
        if (!explicit) {
            assertThatThrownBy(() -> cutoff.candidate(address, bytes, "doc",
                    List.of(event -> { throw new AssertionError("cannot filter on an unavailable child"); })))
                    .isInstanceOf(io.tapstate.core.common.TapstateException.class);
        }
    }

    @Test
    void aLateParentDiscoversExistingChildrenWithoutClaimingAnotherSnapshotPosition() throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var sizes = new ArrayList<Integer>();
        var rows = preparedReads(topology, sizes);
        var child = new NestBinding.SnapshotChild(1, Envelope.read(1, "policy",
                row("customer_id", "C1", "policy_id", "P1", "policy_no", 1), null).withOrder(SNAPSHOT));
        var parent = Envelope.insert(2, "customer", row("customer_id", "C1"), null)
                .withPosition(new ChainPosition(NestFixtures.at(17), "insert"));
        var wave = NestSnapshotProcessor.assemble(topology, List.of(parent), List.of(child), rows);
        var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), new HeapNestStore<>(), "doc")
                .withReplicaSnapshotRows(rows);
        var out = new TestOutbox(8);
        assembler.init(out, new TestProcessorContext());
        assembler.process(0, new TestInbox(wave.roots()));
        assertThat(assembler.complete()).isTrue();
        assertThat(sizes).isEmpty();
        assertThat(out.queue(0)).singleElement().satisfies(item -> {
            var document = (Envelope) item;
            assertThat(document.after()).containsEntry("policies", List.of(child.row().after()));
            assertThat(document.positions()).isEqualTo(parent.positions());
        });
    }

    @Test
    void uncoveredSnapshotOutputCannotLeaveBeforeItsStateIsDurable() throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CompletableFuture<Void>();
        var persisted = new java.util.concurrent.atomic.AtomicReference<Object>();
        var store = new NestStore<RootAssembly>() {
            @Override public RootAssembly load(Object key) { return null; }
            @Override public void save(Object key, RootAssembly state) {
                entered.countDown();
                release.orTimeout(10, java.util.concurrent.TimeUnit.SECONDS).join();
                persisted.set(key);
            }
            @Override public void remove(Object key) { throw new AssertionError(); }
            @Override public long count() { return persisted.get() == null ? 0 : 1; }
        };
        var rows = new NestBinding.ReplicaSnapshotRows() {
            @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                return Optional.of(List.of());
            }
            @Override public NestBinding.SnapshotWrites writes() {
                return new NestBinding.SnapshotWrites() {
                    @Override public boolean covers(Envelope document) { return false; }
                    @Override public Runnable protect(List<Envelope> documents) {
                        throw new AssertionError("unexpected target registration");
                    }
                };
            }
        };
        var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc")
                .withReplicaSnapshotRows(rows);
        var out = new TestOutbox(4);
        assembler.init(out, new TestProcessorContext());
        var root = snapshotRoot(1).withPositions(Map.of("customer", new ChainPosition(SNAPSHOT, null),
                "policy", new ChainPosition(NestFixtures.at(7), "cdc")));
        var pending = new java.util.concurrent.FutureTask<>(() -> {
            feed(assembler, 0, root);
            return assembler.complete();
        });
        Thread.ofVirtual().start(pending);
        try {
            assertThat(entered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(out.queue(0)).isEmpty();
            assertThat(persisted.get()).isNull();
        } finally {
            release.complete(null);
        }
        assertThat(pending.get(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(persisted.get()).isEqualTo(List.of("C1"));
        assertThat(out.queue(0)).singleElement().satisfies(item ->
                assertThat(((Envelope) item).positions()).isEqualTo(root.positions()));
    }

    @Test
    void aFilteredRootDoesNotBorrowTheFollowingSnapshotReceipt() throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var protectedSizes = new ArrayList<Integer>();
        var rows = preparedReads(topology, protectedSizes);
        var store = new HeapNestStore<RootAssembly>();
        var target = new NestBinding.OutputTarget("view", "people", "origin", List.of("customer_id"), List.of());
        var filter = new NestBinding.OutputStage("visible", () -> event ->
                "C1".equals(event.after().get("customer_id")) ? List.of() : List.of(event));
        var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc")
                .withOutputTargets(List.of(target)).withOutputStages(List.of(filter)).withReplicaSnapshotRows(rows);
        var out = new TestOutbox(8);
        assembler.init(out, new TestProcessorContext());
        var wave = NestSnapshotProcessor.assemble(topology, List.of(snapshotRoot(1), snapshotRoot(2)), List.of(), rows);
        assembler.process(0, new TestInbox(wave.roots()));
        assertThat(assembler.complete()).isTrue();
        assertThat(protectedSizes).containsExactly(1);
        assertThat(store.load(List.of("C1")).outputHistory().outputs().get(target).visible()).isFalse();
        assertThat(store.load(List.of("C2")).outputHistory().outputs().get(target).visible()).isTrue();
        assertThat(out.queue(0)).filteredOn(Envelope.class::isInstance)
                .extracting(event -> ((Envelope) event).after().get("customer_id")).containsExactly("C2");
    }

    @Test
    void aPreparedWaveSurvivesATwoSlotQueueWithoutSplittingTheReceipt() throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var protectedSizes = new ArrayList<Integer>();
        var rows = preparedReads(topology, protectedSizes);
        var bindings = new NestBinding.ReplicaLookups() {
            @Override public NestBinding.ReplicaLookup bind(com.hazelcast.core.HazelcastInstance member,
                    NestLookup lookup) { throw new AssertionError(); }
            @Override public NestBinding.ReplicaSnapshotRows bindSnapshot(com.hazelcast.core.HazelcastInstance member,
                    NestVertex root) { return rows; }
        };
        var hz = Hazelcast.newHazelcastInstance(memberConfig());
        var stage = new NestSnapshotProcessor(topology, bindings, 30_000, true, true);
        var queue = new TestOutbox(2);
        var input = new TestInbox();
        for (int i = 1; i <= 16; i++) input.add(snapshotRoot(i));
        var out = new TestOutbox(32);
        var store = new HeapNestStore<RootAssembly>();
        var assembler = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc")
                .withReplicaSnapshotRows(rows);
        assembler.init(out, new TestProcessorContext());
        try {
            stage.init(queue, new TestProcessorContext().setHazelcastInstance(hz));
            stage.process(0, input);
            assertThat(input.isEmpty()).isTrue();
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
            assertThat(queue.offer(0, "held-1")).isTrue();
            assertThat(queue.offer(0, "held-2")).isTrue();
            while (!queue.hasUnfinishedItem() && System.nanoTime() < deadline) {
                assertThat(stage.complete()).isFalse();
                Thread.sleep(1);
            }
            assertThat(queue.hasUnfinishedItem()).isTrue();
            var held = new ArrayList<Object>();
            queue.drainQueueAndReset(0, held, false);
            assertThat(held).containsExactly("held-1", "held-2");
            boolean done;
            do {
                done = stage.complete();
                var emitted = new ArrayList<Object>();
                queue.drainQueueAndReset(0, emitted, false);
                var arrived = new TestInbox();
                arrived.queue().addAll(emitted);
                if (!arrived.isEmpty()) assembler.process(0, arrived);
                else Thread.sleep(1);
                assertThat(arrived.isEmpty()).isTrue();
                assertThat(System.nanoTime()).isLessThan(deadline);
            } while (!done);
            assertThat(assembler.complete()).isTrue();
            assertThat(protectedSizes).containsExactly(16);
            assertThat(out.queue(0)).extracting(event -> ((Envelope) event).after().get("customer_id"))
                    .containsExactlyElementsOf(java.util.stream.IntStream.rangeClosed(1, 16).mapToObj(i -> "C" + i).toList());
        } finally {
            stage.close();
            assembler.close();
            hz.shutdown();
        }
    }

    private static NestBinding.ReplicaSnapshotRows preparedReads(NestTopology topology, List<Integer> protectedSizes) {
        return new NestBinding.ReplicaSnapshotRows() {
            @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
            @Override public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
            @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                return Optional.of(List.of());
            }
            @Override public NestBinding.SnapshotWrites writes() {
                return documents -> { protectedSizes.add(documents.size()); return () -> {}; };
            }
        };
    }

    @Test
    void aRoutedWaveFlushesWithoutItsLastRootAndCannotCrossTheNextObservation() throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var protectedSizes = new ArrayList<Integer>();
        var rows = preparedReads(topology, protectedSizes);
        var first = NestSnapshotProcessor.assemble(topology, List.of(snapshotRoot(1), snapshotRoot(2),
                snapshotRoot(3), snapshotRoot(4)), List.of(), rows).roots();
        var second = NestSnapshotProcessor.assemble(topology, List.of(snapshotRoot(5), snapshotRoot(6)),
                List.of(), rows).roots();
        var clock = new AtomicLong();
        var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), new HeapNestStore<>(), "doc",
                ChainAxes.assign(List.of("customer", "policy")), Map.of(0, List.of("customer"), 1, List.of("policy")),
                ReplayFloor.NONE, NestSettings.defaults(), clock::get, NestSendPolicy.within(50))
                .withReplicaSnapshotRows(rows);
        var out = new TestOutbox(8);
        processor.init(out, new TestProcessorContext());
        // The other owner receives rows two and four, including the final fragment.
        accept(processor, NestSnapshotBatch.next(first, 0, false));
        accept(processor, NestSnapshotBatch.next(first, 2, false));
        assertThat(out.queue(0)).isEmpty();
        clock.set(30);
        assertThat(processor.tryProcess()).isTrue();
        assertThat(protectedSizes).containsExactly(2);
        accept(processor, NestSnapshotBatch.next(second, 0, false));
        var third = NestSnapshotProcessor.assemble(topology, List.of(snapshotRoot(7), snapshotRoot(8)),
                List.of(), rows).roots();
        accept(processor, NestSnapshotBatch.next(third, 0, false));
        assertThat(protectedSizes).containsExactly(2, 1);
        assertThat(processor.completeEdge(0)).isTrue();
        assertThat(protectedSizes).containsExactly(2, 1, 1);
        assertThat(out.queue(0)).extracting(event -> ((Envelope) event).after().get("customer_id"))
                .containsExactly("C1", "C3", "C5", "C7");
        processor.close();
    }

    @Test
    void theBoundaryWaitsForEveryOutputAndNeverRegistersTheBatchTwice() throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var sizes = new ArrayList<Integer>();
        var rows = preparedReads(topology, sizes);
        var wave = NestSnapshotProcessor.assemble(topology,
                List.of(snapshotRoot(1), snapshotRoot(2), snapshotRoot(3)), List.of(), rows);
        var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), new HeapNestStore<>(), "doc")
                .withReplicaSnapshotRows(rows);
        var out = new TestOutbox(1);
        processor.init(out, new TestProcessorContext());
        var emitted = new ArrayList<Envelope>();
        accept(processor, NestSnapshotBatch.next(wave.roots(), 0, true));
        assertThat(processor.completeEdge(0)).isFalse();
        out.drainQueueAndReset(0, emitted, false);
        assertThat(processor.completeEdge(0)).isFalse();
        out.drainQueueAndReset(0, emitted, false);
        assertThat(processor.completeEdge(0)).isTrue();
        out.drainQueueAndReset(0, emitted, false);
        assertThat(emitted).extracting(event -> event.after().get("customer_id")).containsExactly("C1", "C2", "C3");
        assertThat(sizes).containsExactly(3);
        processor.close();
    }

    @Test
    void aPreparedBatchSplitsOnChildAndReferenceBytesAndKeepsAnOversizedRootWhole() {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var rows = preparedReads(topology, new ArrayList<>());
        var wide = "x".repeat(2 * 1024 * 1024);
        var child = new NestBinding.SnapshotChild(1, Envelope.read(1, "policy",
                row("customer_id", "C1", "policy_id", "P1", "policy_no", 1, "wide", wide), null).withOrder(SNAPSHOT));
        var wave = NestSnapshotProcessor.assemble(topology,
                List.of(snapshotRoot(1), snapshotRoot(2), snapshotRoot(3), snapshotRoot(4)),
                List.of(child), rows).roots();
        wave.get(1).f1().references().put("lookup", Map.of("K", row("value", wide)));
        wave.get(2).f1().references().put("lookup", Map.of("K", row("value", wide + wide)));
        for (int i = 0; i < wave.size(); i++) {
            assertThat(NestSnapshotBatch.next(wave, i, true).roots()).containsExactly(wave.get(i));
        }
        assertThat(NestSnapshotBatch.next(wave, 0, false).canAppend(NestSnapshotBatch.next(wave, 1, false))).isFalse();
    }

    private static void accept(AssemblerProcessor processor, NestSnapshotBatch batch) {
        var input = new TestInbox();
        input.add(batch);
        processor.process(0, input);
        assertThat(input.isEmpty()).isTrue();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aHotReplicaRootCannotEscapeAnEvidenceStallOrOverflowTheStateQueue(boolean batched) throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_no"))), tables());
        var protecting = new java.util.concurrent.CountDownLatch(1);
        var evidence = new java.util.concurrent.CompletableFuture<Void>();
        var state = new java.util.concurrent.CompletableFuture<Void>();
        var later = new java.util.concurrent.CountDownLatch(1);
        var third = new java.util.concurrent.CountDownLatch(1);
        var protectedRoots = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var confirmed = java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
        var persisted = new java.util.concurrent.ConcurrentHashMap<Object, byte[]>();
        var store = new NestStore<RootAssembly>() {
            @Override public RootAssembly load(Object key) { return null; }
            @Override public void save(Object key, RootAssembly root) {
                if (key.equals(List.of("C1"))) state.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
                persisted.put(key, NestStateEncoding.encode(root));
            }
            @Override public void remove(Object key) { throw new AssertionError("unexpected removal"); }
            @Override public long count() { return persisted.size(); }
        };
        var images = new java.util.LinkedHashMap<Object, Map<String, Object>>();
        var replica = new NestBinding.ReplicaSnapshotRows() {
            @Override public List<NestTopology.Branch> branches() { return topology.snapshotBranches(); }
            @Override public List<String> rowKey(int ordinal) { return List.of("policy_id"); }
            @Override public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> roots) {
                throw new AssertionError("the prepared tree already contains the images");
            }
            @Override public Map<Object, Map<String, Object>> selected(int ordinal, Map<Object, Map<String, Object>> keys) {
                var found = new java.util.LinkedHashMap<Object, Map<String, Object>>();
                keys.forEach((key, row) -> found.put(key, images.get(row.get("policy_id"))));
                return found;
            }
            @Override public NestBinding.SnapshotWrites writes() {
                return documents -> {
                    assertThat(documents).hasSize(1);
                    String id = (String) documents.getFirst().after().get("customer_id");
                    if (id.equals("C1")) {
                        protecting.countDown();
                        evidence.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
                    }
                    protectedRoots.add(id);
                    if (id.equals("C3")) third.countDown();
                    return () -> {
                        confirmed.add(id);
                        if (id.equals("C2")) later.countDown();
                    };
                };
            }
        };
        var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc")
                .withReplicaSnapshotRows(replica);
        var out = new TestOutbox(8);
        processor.init(out, new TestProcessorContext());
        var inbox = new TestInbox();
        var expected = new ArrayList<Map<String, Object>>();
        long maxPayload = 0;
        for (int root = 1; root <= 3; root++) {
            var children = new ArrayList<NestBinding.SnapshotChild>();
            var lines = new ArrayList<Map<String, Object>>();
            long payload = 0;
            for (int line = 1; line <= (root == 1 ? 4096 : 1); line++) {
                String id = root + "-" + line;
                var fields = row("customer_id", "C" + root, "policy_id", id, "policy_no", line, "text", "x".repeat(1024));
                images.put(id, fields);
                lines.add(fields);
                payload += io.tapstate.core.event.PayloadBytes.ofRow(fields);
                children.add(new NestBinding.SnapshotChild(1, Envelope.read(line, "policy", fields, null).withOrder(SNAPSHOT)));
            }
            maxPayload = Math.max(maxPayload, payload);
            expected.add(row("customer_id", "C" + root, "policies", lines));
            var wave = NestSnapshotProcessor.assemble(topology, List.of(snapshotRoot(root)), children, replica);
            inbox.add(batched ? NestSnapshotBatch.next(wave.roots(), 0, true) : wave.roots().getFirst());
        }
        var drained = new java.util.concurrent.FutureTask<>(() -> {
            processor.process(0, inbox);
            return processor.complete();
        });
        Thread.ofVirtual().start(drained);
        try {
            assertThat(protecting.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(out.queue(0)).isEmpty();
            assertThat(persisted).isEmpty();
            evidence.complete(null);
            assertThat(later.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(third.await(1, java.util.concurrent.TimeUnit.SECONDS))
                    .as("the third wave must wait behind two pending state batches").isFalse();
            assertThat(confirmed).containsExactly("C2");
            assertThat(protectedRoots).containsExactly("C1", "C2");
            assertThat(persisted.keySet()).isEqualTo(Set.of(List.of("C2")));
            assertThat(drained.isDone()).isFalse();
        } finally {
            evidence.complete(null);
            state.complete(null);
        }
        assertThat(drained.get(15, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(confirmed).containsExactlyInAnyOrder("C1", "C2", "C3");
        assertThat(out.queue(0)).extracting(item -> ((Envelope) item).after()).containsExactlyElementsOf(expected);
        for (int root = 1; root <= 3; root++) {
            var assembly = (RootAssembly) NestStateEncoding.decode("root", persisted.get(List.of("C" + root)));
            RootAssembly.resolveChildren(List.of(assembly), topology.assembler().inboundFor(List.of("policies")), replica, null, false);
            assertThat(assembly.render(topology.slots())).contains(expected.get(root - 1));
        }
        System.out.printf("NEST peak child payload=%d hot-state=%d children=%d%n", maxPayload,
                persisted.get(List.of("C1")).length, images.size());
    }

    private static Envelope policy(long seq, String root, String id) {
        return Envelope.insert(seq, "policy",
                row("customer_id", root, "policy_id", id, "policy_no", id), null)
                .withOrder(NestFixtures.at(seq));
    }

    private static final NestTopology DEEP_SNAPSHOT = NestTopology.compile("pipeline", "doc",
            nest("customer", List.of("customer_id"),
                    embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies", List.of("policy_id"),
                            embed("claim", "policy_id", "policy_id", EmbedAs.ARRAY, "claims", List.of("claim_id")))),
            tables());
    private static final SourceOrder SNAPSHOT = SourceOrder.snapshotRow(1);

    @Test
    void deepSnapshotChildrenAreSavedBeforeParentsInGroupsOfAtMostSixteen() throws Exception {
        withBackedStore(DEEP_SNAPSHOT, (topology, store, cold, counts) -> {
            var outbox = new TestOutbox(64);
            var axes = ChainAxes.assign(List.of("customer", "policies"));
            var processor = deepSnapshotProcessor(topology, store, outbox, axes, new AtomicLong());
            int cascade = cascadeOrdinal(topology);
            var children = new TestInbox();
            var parents = new TestInbox();
            var roots = new TestInbox();
            for (int i = 0; i < 18; i++) {
                children.add(snapshotCascade(i, true));
                parents.add(snapshotCascade(i, false));
                roots.add(snapshotRoot(i));
            }
            // A second arrival for an early key in this drain still belongs to its one settlement.
            children.add(snapshotCascade(0, true));

            processor.process(cascade, children);
            assertThat(children).isEmpty();
            assertThat(cold.writes).containsExactly(16, 2);
            assertThat(outbox.queue(0)).isEmpty();

            processor.process(cascade, parents);
            assertThat(parents).isEmpty();
            assertThat(cold.writes).containsExactly(16, 2, 16, 2);
            assertThat(outbox.queue(0)).isEmpty();

            processor.process(0, roots);
            assertThat(roots).isEmpty();
            assertThat(cold.writes).containsExactly(16, 2, 16, 2, 16, 2);
            assertThat(outbox.queue(0)).hasSize(18);
            for (int i = 0; i < 18; i++) {
                var doc = (Envelope) outbox.queue(0).remove();
                assertThat(doc.after().get("customer_id")).isEqualTo("C" + i);
                assertThat(doc.after().get("policies")).isEqualTo(List.of(
                        row("policy_id", "P" + i, "claims", List.of(row("claim_id", "K" + i)))));
                var persisted = cold.lastCommittedRoot(List.of("C" + i));
                assertThat(persisted.covered()).isEmpty();
                assertThat(persisted.render(topology.slots())).contains(doc.after());
            }
        });
    }

    @Test
    void failedDeepSnapshotCommitPublishesNothingAndReplayCanRunTheSameBatch() throws Exception {
        withBackedStore(DEEP_SNAPSHOT, (topology, store, cold, counts) -> {
            var outbox = new TestOutbox(8);
            var axes = ChainAxes.assign(List.of("customer", "policies"));
            var clock = new AtomicLong();
            var processor = deepSnapshotProcessor(topology, store, outbox, axes, clock);
            feed(processor, 0, snapshotRoot(1));
            feed(processor, 0, snapshotRoot(2));
            outbox.drainQueueAndReset(0, new ArrayList<>(), false);
            clock.set(51);
            var cascades = new TestInbox();
            cascades.add(snapshotCascade(1, false));
            cascades.add(snapshotCascade(2, false));
            cold.writes.clear();
            cold.reject = true;
            int cascade = cascadeOrdinal(topology);

            assertThatThrownBy(() -> processor.process(cascade, cascades))
                    .isInstanceOf(IllegalStateException.class).hasMessage("fixture refused the write");
            assertThat(cold.writes).containsExactly(2);
            assertThat(outbox.queue(0)).isEmpty();

            cold.reject = false;
            var replay = deepSnapshotProcessor(topology, store, outbox, axes, clock);
            var retried = new TestInbox();
            retried.add(snapshotCascade(1, false));
            retried.add(snapshotCascade(2, false));
            replay.process(cascade, retried);
            assertThat(retried).isEmpty();
            assertThat(cold.writes).containsExactly(2, 2);
            assertThat(outbox.queue(0)).hasSize(2).allMatch(Envelope.class::isInstance);
            var watermark = new Watermark(FrontierOrders.pack("policies", SNAPSHOT), axes.axisOf("policies"));
            assertThat(replay.tryProcessWatermark(cascade, watermark)).isTrue();
            assertThat(outbox.queue(0)).endsWith(watermark);
        });
    }

    @Test
    void failedBatchAtTheDrainLimitIsNotRetriedByFinallyOrPublished() throws Exception {
        withBackedStore(DEEP_SNAPSHOT, (topology, store, cold, counts) -> {
            var outbox = new TestOutbox(16);
            var axes = ChainAxes.assign(List.of("customer", "policies"));
            var processor = deepSnapshotProcessor(topology, store, outbox, axes, new AtomicLong());
            var inbox = new TestInbox();
            for (int i = 0; i <= DrainFolding.MAX_KEYS_HELD; i++) inbox.add(snapshotRoot(i));
            cold.rejectAt = 2;

            assertThatThrownBy(() -> processor.process(0, inbox))
                    .isInstanceOf(IllegalStateException.class).hasMessage("fixture refused the write");
            assertThat(cold.writes).containsExactly(16, 16);
            assertThat(inbox.size()).isEqualTo(1);
            assertThat(outbox.queue(0)).isEmpty();
            assertThat(store.load(List.of("C0")).rootPresent()).isTrue();
            assertThat(store.load(List.of("C16"))).isNull();
        });
    }

    @Test
    void deepSnapshotWatermarkWaitsForBothCommittedOutputsWithoutRepeatingTheCommit() throws Exception {
        withBackedStore(DEEP_SNAPSHOT, (topology, store, cold, counts) -> {
            var outbox = new TestOutbox(1);
            var axes = ChainAxes.assign(List.of("customer", "policies"));
            var clock = new AtomicLong();
            var processor = deepSnapshotProcessor(topology, store, outbox, axes, clock);
            var emitted = new ArrayList<Object>();
            for (int i : List.of(1, 2)) {
                feed(processor, 0, snapshotRoot(i));
                outbox.drainQueueAndReset(0, emitted, false);
            }
            emitted.clear();
            cold.writes.clear();
            clock.set(51);
            var cascades = new TestInbox();
            cascades.add(snapshotCascade(1, false));
            cascades.add(snapshotCascade(2, false));
            int cascade = cascadeOrdinal(topology);
            processor.process(cascade, cascades);
            assertThat(cascades).isEmpty();
            assertThat(cold.writes).containsExactly(2);

            var watermark = new Watermark(FrontierOrders.pack("policies", SNAPSHOT), axes.axisOf("policies"));
            assertThat(processor.tryProcessWatermark(cascade, watermark)).isFalse();
            outbox.drainQueueAndReset(0, emitted, false);
            assertThat(processor.tryProcessWatermark(cascade, watermark)).isFalse();
            outbox.drainQueueAndReset(0, emitted, false);
            assertThat(emitted).hasSize(2).allMatch(Envelope.class::isInstance);
            assertThat(processor.tryProcessWatermark(cascade, watermark)).isTrue();
            assertThat(outbox.queue(0)).containsExactly(watermark);
            assertThat(cold.writes).containsExactly(2);
        });
    }

    private static int cascadeOrdinal(NestTopology topology) {
        return topology.assembler().inbound().stream().filter(NestInbound::isCascade).findFirst().orElseThrow().ordinal();
    }

    private static AssemblerProcessor deepSnapshotProcessor(NestTopology topology, NestStore<RootAssembly> store,
            TestOutbox outbox, ChainAxes axes, AtomicLong clock) throws Exception {
        var processor = new AssemblerProcessor(topology.assembler(), topology.slots(), store, "doc", axes,
                Map.of(0, List.of("customer"), cascadeOrdinal(topology), List.of("policies")),
                ReplayFloor.NONE, NestSettings.defaults(), clock::get, NestSendPolicy.within(50));
        processor.init(outbox, new TestProcessorContext());
        return processor;
    }

    private static Envelope snapshotRoot(int n) {
        return Envelope.read(n, "customer", row("customer_id", "C" + n), null)
                .withPosition(new ChainPosition(SNAPSHOT, null));
    }

    private static KeyedElement snapshotCascade(int n, boolean child) {
        List<String> path = child ? List.of("policies", "claims") : List.of("policies");
        List<Object> policy = List.of("P" + n);
        var ref = new ElementRef(path, child ? policy : null, child ? List.of("K" + n) : policy,
                child ? null : policy);
        var fields = child ? row("claim_id", "K" + n) : row("policy_id", "P" + n);
        var element = new NestElement(ref, fields, SNAPSHOT, Map.of("policies", new ChainPosition(SNAPSHOT, null)));
        return new KeyedElement(List.of("C" + n), element, n);
    }

    @FunctionalInterface
    private interface BackedStoreTest {
        void run(NestTopology topology, NestStore<RootAssembly> store, RejectableStore cold,
                java.util.function.LongSupplier counts) throws Exception;
    }

    private static Config memberConfig() {
        var config = new Config();
        config.setProperty("hazelcast.logging.type", "none");
        config.setProperty("hazelcast.operation.thread.count", "2");
        config.setProperty("hazelcast.operation.generic.thread.count", "2");
        config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getJetConfig().setEnabled(false);
        return config;
    }

    private static void withBackedStore(BackedStoreTest test) throws Exception {
        var topology = NestTopology.compile("pipeline", "doc", nest("customer", List.of("customer_id"),
                embed("policy", "customer_id", "customer_id", EmbedAs.ARRAY, "policies",
                        List.of("policy_no"))), tables());
        withBackedStore(topology, test);
    }

    private static void withBackedStore(NestTopology topology, BackedStoreTest test) throws Exception {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var placement = OperatorMapCoordinates.nest(scope, "cache", "step", List.of(),
                OperatorMapCoordinates.NestMap.STATE, null);
        var binding = new OperatorMapBinding(placement, "execution", "e".repeat(64));
        var manifest = new OperatorRunManifest("pipeline", "execution", List.of(binding));
        var cold = new RejectableStore();
        var config = memberConfig();
        try (var registry = OperatorMapBindings.prepare(config, (bound, active) -> cold, true)) {
            var member = Hazelcast.newHazelcastInstance(config);
            try {
                member.getConfig().addMapConfig(NestSettings.defaults().backedStateMaps());
                OperatorMapConfigurations.install(member, manifest, List.of(new OperatorMapCapacity(placement, 1024)));
                NestStateGauge gauge = (namespace, entries, accesses, backfills, millis, pending) -> {};
                var store = NestBinding.onMap(manifest).forStep("pipeline", "step").bind(member, () -> gauge)
                        .forAssembler(topology.assembler());
                test.run(topology, store, cold, () -> NestStateStats.of(member).counted(binding.mapName()).accesses());
            } finally {
                member.shutdown();
            }
        }
    }

    private static void feed(AssemblerProcessor processor, int ordinal, Envelope event) {
        var inbox = new TestInbox();
        inbox.queue().add(event);
        processor.process(ordinal, inbox);
    }

    private static NestStore<RootAssembly> recording(List<List<Object>> commits) {
        return new NestStore<>() {
            @Override public RootAssembly load(Object key) { throw new AssertionError("unexpected load"); }
            @Override public void save(Object key, RootAssembly state) { throw new AssertionError("unexpected single write"); }
            @Override public void saveAll(Map<Object, RootAssembly> states, Set<Object> firstFilings) {
                commits.add(List.copyOf(states.keySet()));
            }
            @Override public void remove(Object key) { throw new AssertionError("unexpected delete"); }
            @Override public long count() { throw new AssertionError("unexpected count"); }
        };
    }

    private static final class RejectableStore implements KeyedStateStore {
        private final HeapKeyedStateStore backing = new HeapKeyedStateStore();
        private boolean reject;
        private int rejectAt;
        private final List<Integer> writes = new ArrayList<>();
        private String lastNamespace;

        @Override public Optional<byte[]> load(String ns, String key) { return backing.load(ns, key); }
        @Override public void save(String ns, String key, byte[] value) {
            checkWrite(1);
            backing.save(ns, key, value);
            lastNamespace = ns;
        }
        @Override public void saveAll(String ns, Map<String, byte[]> values) {
            checkWrite(values.size());
            values.forEach((key, value) -> backing.save(ns, key, value));
            lastNamespace = ns;
        }
        RootAssembly lastCommittedRoot(Object key) {
            var encoded = backing.load(lastNamespace, NestStateKeys.nameOf(key)).orElseThrow();
            return (RootAssembly) NestStateMapStore.decodeState(lastNamespace, encoded);
        }
        private void checkWrite(int keys) {
            writes.add(keys);
            if (reject || writes.size() == rejectAt) throw new IllegalStateException("fixture refused the write");
        }
        @Override public Optional<byte[]> saveIfAbsent(String ns, String key, byte[] value) {
            return backing.saveIfAbsent(ns, key, value);
        }
        @Override public void delete(String ns, String key) { backing.delete(ns, key); }
        @Override public void dropNamespace(String ns) { backing.dropNamespace(ns); }
        @Override public long count(String ns) { return backing.count(ns); }
    }
}
