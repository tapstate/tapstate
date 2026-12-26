package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.embed;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.nest;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.jet.core.test.TestInbox;
import com.hazelcast.jet.core.test.TestOutbox;
import com.hazelcast.jet.core.test.TestProcessorContext;
import com.hazelcast.jet.datamodel.Tuple2;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NestLegacyLocalIdentityTest {
    @ParameterizedTest @ValueSource(booleans = {false, true})
    void aManualReplicaKeyProvesALegacyLocalCollision(boolean snapshot) throws Exception {
        var lines = embed("lines", "parent", "id", EmbedAs.ARRAY, "lines", List.of("line"));
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), lines),
                alias -> new NestTable(alias, alias.equals("parents") ? List.of("id") : List.of()));
        var roots = List.of(read("parents", row("id", 1)), read("parents", row("id", 2)));
        var one = row("physical", 11, "parent", 1, "line", 1);
        var elsewhere = row("physical", 12, "parent", 2, "line", 1);
        var duplicate = row("physical", 13, "parent", 1, "line", 1);
        var harness = new Harness(tree, "physical");
        roots.forEach(harness::accept);
        harness.accept(read("lines", one));
        harness.accept(read("lines", one));
        harness.accept(read("lines", elsewhere));
        assertThatThrownBy(() -> {
            if (snapshot && !tree.requiresMembership()) {
                prepare(tree, roots, List.of(one, elsewhere, duplicate), "physical");
            } else {
                harness.accept(snapshot ? read("lines", duplicate)
                        : Envelope.insert(1, "lines", duplicate, null).withOrder(new SourceOrder(1, 1)));
            }
        }).isInstanceOfSatisfying(TapstateException.class, error -> {
            assertThat(error.code()).isEqualTo(NestError.ELEMENT_KEY_COLLISION);
            assertThat(error.args()).containsEntry("fields", "line").containsEntry("path", "lines");
        });
        assertThat(tree.requiresMembership()).isTrue();
    }

    @ParameterizedTest @ValueSource(booleans = {false, true})
    void repeatedParentColumnsDoNotMakeANonmatchCompeteForTheLocalKey(boolean snapshot) throws Exception {
        var on = new LinkedHashMap<String, String>();
        on.put("primary_fk", "id");
        on.put("secondary_fk", "id");
        var lines = new Embed("lines", on, EmbedAs.ARRAY, "lines", List.of("line"), null, null, null);
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), lines),
                alias -> new NestTable(alias, List.of("id")));
        var root = read("parents", row("id", 10));
        var one = row("id", 11, "primary_fk", 10, "secondary_fk", 10, "line", 1);
        var unmatched = row("id", 12, "primary_fk", 10, "secondary_fk", 99, "line", 1);
        var harness = new Harness(tree, "id");
        if (snapshot && !tree.requiresMembership()) {
            assertThat(prepare(tree, List.of(root), List.of(one, unmatched), "id")
                    .roots().getFirst().f1().elements()).hasSize(1);
        } else {
            harness.accept(root);
            harness.accept(read("lines", one));
            harness.accept(snapshot ? read("lines", unmatched)
                    : Envelope.insert(1, "lines", unmatched, null).withOrder(new SourceOrder(1, 1)));
            var result = harness.accept(root);
            assertThat(result).singleElement().satisfies(value ->
                    assertThat((List<?>) value.after().get("lines")).singleElement()
                            .satisfies(line -> assertThat(((Map<?, ?>) line).get("id")).isEqualTo(11)));
        }
        var matching = row("id", 12, "primary_fk", 10, "secondary_fk", 10, "line", 1);
        assertThatThrownBy(() -> harness.accept(Envelope.update(2, "lines", unmatched, matching, null)
                .withOrder(new SourceOrder(1, 2))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ELEMENT_KEY_COLLISION));
        assertThat(tree.requiresMembership()).isTrue();
    }

    private static NestSnapshotProcessor.Wave prepare(NestTopology tree, List<Envelope> roots,
            List<Map<String, Object>> values, String physicalKey) {
        var children = values.stream().map(value -> new NestBinding.SnapshotChild(1, read("lines", value))).toList();
        return NestSnapshotProcessor.assemble(tree, roots, children, new NestBinding.ReplicaSnapshotRows() {
            public List<NestTopology.Branch> branches() { return tree.snapshotBranches(); }
            public List<String> rowKey(int ordinal) { return List.of(physicalKey); }
            public Optional<List<NestBinding.SnapshotChild>> read(List<Envelope> ignored) { return Optional.of(children); }
        });
    }

    private static Envelope read(String alias, Map<String, Object> value) {
        return Envelope.read(0, alias, value, null).withOrder(SourceOrder.snapshotRow(1));
    }

    private static final class Harness {
        private final NestTopology tree;
        private final Map<String, Map<Object, Map<String, Object>>> contents = new LinkedHashMap<>();
        private final NestMembership membership;
        private final AssemblerProcessor assembler;
        private final TestOutbox output = new TestOutbox(16);
        private final Map<String, String> physicalFields;

        Harness(NestTopology tree, String physicalKey) throws Exception {
            this.tree = tree;
            physicalFields = Map.of("parents", "id", "lines", physicalKey);
            var sources = new LinkedHashMap<String, NestBinding.RowSource>();
            physicalFields.forEach((alias, key) -> {
                contents.put(alias, new LinkedHashMap<>());
                sources.put(alias, new NestBinding.RowSource() {
                    public List<String> key() { return List.of(key); }
                    public Object scope() { return alias; }
                    public void await(Envelope event) {}
                    public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> selected) {
                        var result = new LinkedHashMap<Object, Map<String, Object>>();
                        selected.forEach((identity, value) -> result.put(identity, contents.get(alias).get(value.get(key))));
                        return result;
                    }
                });
            });
            var relations = new NestRelations(tree, sources);
            membership = new NestMembership(tree, new HeapNestStore<>(), new HeapNestStore<>(), NestSettings.defaults(),
                    lookup -> new HeapNestStore<>()).withRelations(relations);
            assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), new HeapNestStore<>(), "doc")
                    .withRelations(relations);
            if (!tree.requiresMembership()) {
                var guard = NestLocalKey.of(tree, tree.streamAt(List.of("lines")));
                if (guard != null) assembler.withLocalKeys(Map.of(List.of("lines"), guard));
            }
            assembler.init(output, new TestProcessorContext());
        }

        List<Envelope> accept(Envelope event) {
            contents.get(event.src()).put(event.after().get(physicalFields.get(event.src())), event.after());
            var inbox = new TestInbox();
            if (tree.requiresMembership()) {
                membership.apply(event.src(), event).forEachRemaining(update -> inbox.add(Tuple2.tuple2(event, update)));
                assembler.process(0, inbox);
            } else {
                inbox.add(event);
                assembler.process(event.src().equals("parents") ? 0 : 1, inbox);
            }
            var emitted = new ArrayList<Object>();
            output.drainQueueAndReset(0, emitted, false);
            return emitted.stream().filter(Envelope.class::isInstance).map(Envelope.class::cast).toList();
        }
    }
}
