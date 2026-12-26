package io.tapstate.runtime.engine.nest;

import static io.tapstate.runtime.engine.nest.NestFixtures.row;
import static io.tapstate.runtime.engine.nest.NestTreeFixtures.*;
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
import io.tapstate.spi.store.IoError;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class NestLocalPredicateTest {
    @Test void aTrackedGrandchildRevisionChangesWithoutChangingItsLocalOwner() throws Exception {
        var detail = keyed(tracking(embed("lines", "group", "id", EmbedAs.ARRAY, "lines", List.of("line"))),
                List.of("id", "revision"));
        var group = keyed(embed("groups", "parent", "id", EmbedAs.ARRAY, "groups", null, detail), List.of("id"));
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), group),
                alias -> new NestTable(alias, List.of("id")));
        var assembler = new AssemblerProcessor(tree.assembler(), tree.slots(), new HeapNestStore<>(), "doc");
        var keys = new LinkedHashMap<List<String>, NestLocalKey>();
        for (var stream : tree.streams()) {
            var guard = NestLocalKey.of(tree, stream);
            if (guard != null && !tree.requiresMembership()) keys.put(stream.pathId(), guard);
        }
        assembler.withLocalKeys(keys);
        var output = new TestOutbox(16);
        assembler.init(output, new TestProcessorContext());
        var membership = member(tree, Map.of());
        var resolver = new ResolverProcessor(tree.vertexAt(List.of("groups")), new HeapNestStore<>(), (from, released) -> {});
        var forwarded = new TestOutbox(16);
        resolver.init(forwarded, new TestProcessorContext());
        var first = row("id", 11, "revision", 1, "line", 1, "group", 7);
        var changed = row("id", 11, "revision", 2, "line", 1, "group", 7);
        var input = List.of(read("parents", row("id", 1)), read("groups", row("id", 7, "parent", 1)),
                read("lines", first), Envelope.update(1, "lines", first, changed, null).withOrder(new SourceOrder(1, 1)));
        for (var event : input) {
            var inbox = new TestInbox();
            if (tree.requiresMembership()) {
                membership.apply(event.src(), event).forEachRemaining(update -> inbox.add(Tuple2.tuple2(event, update)));
                assembler.process(0, inbox);
            } else if (event.src().equals("parents")) {
                assembler.process(0, new TestInbox(List.of(event)));
            } else {
                int ordinal = tree.vertexAt(List.of("groups")).inbound().stream()
                        .filter(edge -> edge.alias().equals(event.src()) && !edge.carriesDepartures())
                        .findFirst().orElseThrow().ordinal();
                resolver.process(ordinal, new TestInbox(List.of(event)));
                forwarded.drainQueueAndReset(0, inbox.queue(), false);
                assembler.process(1, inbox);
            }
        }
        var last = ((Envelope) List.copyOf(output.queue(0)).getLast()).after();
        var groups = (List<?>) last.get("groups");
        var lines = (List<?>) ((Map<?, ?>) groups.getFirst()).get("lines");
        assertThat(lines).hasSize(1);
        assertThat(lines.getFirst()).isEqualTo(changed);
        var other = row("id", 12, "revision", 1, "line", 1, "group", 7);
        assertThatThrownBy(() -> membership.apply("lines", Envelope.insert(2, "lines", other, null)
                .withOrder(new SourceOrder(1, 2))).forEachRemaining(ignored -> {}))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ELEMENT_KEY_COLLISION));
        assertThat(tree.requiresMembership()).isTrue();
    }

    @ParameterizedTest @ValueSource(strings = {"different", "null"})
    void impossibleManualLocalOwnersCanLaterMatchWithoutBorrowingEachOthersIdentity(String condition) {
        var on = new LinkedHashMap<String, String>();
        on.put("primary_fk", "id");
        on.put("secondary_fk", "id");
        var detail = new Embed("lines", on, EmbedAs.ARRAY, "lines", List.of("line"), null, true, null);
        var tree = NestTopology.compile("p", "doc", nest("parents", List.of("id"), detail),
                alias -> new NestTable(alias, alias.equals("parents") ? List.of("id") : List.of()));
        Object secondary = condition.equals("null") ? null : 99;
        var first = row("physical", 11, "primary_fk", 10, "secondary_fk", secondary, "line", 1);
        var second = row("physical", 12, "primary_fk", 10, "secondary_fk", secondary, "line", 1);
        var sources = new LinkedHashMap<String, NestBinding.RowSource>();
        for (String alias : List.of("parents", "lines")) sources.put(alias, new NestBinding.RowSource() {
            public List<String> key() { return List.of(alias.equals("parents") ? "id" : "physical"); }
            public Object scope() { return alias; }
            public void await(Envelope event) {}
            public Map<Object, Map<String, Object>> readPhysical(Map<Object, Map<String, Object>> keys) {
                throw new AssertionError("registration does not need hydration");
            }
        });
        var membership = member(tree, sources);
        feed(membership, read("parents", row("id", 10)));
        assertThat(feed(membership, read("lines", first))).isEmpty();
        assertThat(feed(membership, Envelope.insert(1, "lines", second, null).withOrder(new SourceOrder(1, 1)))).isEmpty();
        var matchingFirst = row("physical", 11, "primary_fk", 10, "secondary_fk", 10, "line", 1);
        var arrived = feed(membership, Envelope.update(2, "lines", first, matchingFirst, null).withOrder(new SourceOrder(1, 2)));
        assertThat(arrived).singleElement().satisfies(update ->
                assertThat(update.elements()).extracting(NestElement::fields).containsExactly(matchingFirst));
        var matchingSecond = row("physical", 12, "primary_fk", 10, "secondary_fk", 10, "line", 1);
        assertThatThrownBy(() -> feed(membership, Envelope.update(3, "lines", second, matchingSecond, null)
                .withOrder(new SourceOrder(1, 3))))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(NestError.ELEMENT_KEY_COLLISION));
        var left = feed(membership, Envelope.update(4, "lines", matchingFirst, first, null).withOrder(new SourceOrder(1, 4)));
        assertThat(left).singleElement().satisfies(update -> assertThat(update.elements()).isEmpty());
        assertThat(feed(membership, Envelope.update(5, "lines", second, matchingSecond, null).withOrder(new SourceOrder(1, 5))))
                .singleElement().satisfies(update ->
                        assertThat(update.elements()).extracting(NestElement::fields).containsExactly(matchingSecond));
        var invalid = row("physical", null, "primary_fk", 10, "secondary_fk", secondary, "line", 2);
        assertThatThrownBy(() -> feed(membership, read("lines", invalid)))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(IoError.DOCUMENT_UNREADABLE);
                    assertThat(error.args()).containsEntry("field", "replica-key");
                });
    }

    private static NestMembership member(NestTopology tree, Map<String, NestBinding.RowSource> sources) {
        var result = new NestMembership(tree, new HeapNestStore<>(), new HeapNestStore<>(), NestSettings.defaults(),
                lookup -> new HeapNestStore<>());
        return sources.isEmpty() ? result : result.withRelations(new NestRelations(tree, sources));
    }

    private static List<NestMembership.Update> feed(NestMembership membership, Envelope event) {
        var result = new ArrayList<NestMembership.Update>();
        membership.apply(event.src(), event).forEachRemaining(result::add);
        return result;
    }

    private static Envelope read(String alias, Map<String, Object> value) {
        return Envelope.read(0, alias, value, null).withOrder(SourceOrder.snapshotRow(1));
    }
}
