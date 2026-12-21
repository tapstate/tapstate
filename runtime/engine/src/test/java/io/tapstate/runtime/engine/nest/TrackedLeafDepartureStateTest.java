package io.tapstate.runtime.engine.nest;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.EmbedAs;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TrackedLeafDepartureStateTest {
    private static final String CHAIN = "bets";
    private static final ElementRef LEAF = leaf("bets", 42);
    private static final List<EmbedSlot> SLOTS = List.of(new EmbedSlot("bets", EmbedAs.ARRAY, List.of()));

    @Test
    void aDepartureFromAnOccupiedSlotRejectsTheIntermediateVersionAfterAColdRead() {
        RootAssembly root = new RootAssembly();
        root.applyRoot(Map.of("id", 403), order(1));
        root.takeTrackedLeaf(arrival(LEAF, 2));
        root.documentSent();
        root.departTrackedLeaf(departure(LEAF, 4));
        root.documentSent();

        root = (RootAssembly) NestStateMapStore.decodeState("bets", NestStateEncoding.encode(root));
        assertThat(root.tombstones()).isZero();
        assertThat(root.forgetLeafDeparturesBelow(chain -> Optional.of(order(4)))).isFalse();
        assertThat(root.takeTrackedLeaf(arrival(LEAF, 3))).isFalse();
        assertThat(root.takeTrackedLeaf(arrival(LEAF, 4))).isFalse();
        assertThat(root.render(SLOTS)).contains(Map.of("id", 403, "bets", List.of()));

        assertThat(root.takeTrackedLeaf(arrival(LEAF, 5))).isTrue();
        assertThat(root.render(SLOTS)).contains(Map.of("id", 403, "bets", List.of(Map.of("id", 42))));
        assertThat(root.forgetLeafDeparturesBelow(chain -> Optional.of(order(5)))).isTrue();
        assertThat(root.leafDepartureCount()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDepartureDoesNotKeepPositionsWaitingForAnAbsentRoot(boolean previouslyDeleted) {
        var root = new RootAssembly();
        if (previouslyDeleted) {
            root.applyRoot(Map.of("id", 403), order(1));
            root.deleteRoot(order(2));
            root.deletionSent();
        }
        root.takeTrackedLeaf(arrival(LEAF, 3));
        root.departTrackedLeaf(departure(LEAF, 4));
        assertThat(root.takeTrackedLeaf(arrival(LEAF, 3))).isFalse();
        assertThat(root.leafDepartureCount()).isOne();
        assertThat(root.pending()).isZero();
        assertThat(root.lowestHeldByChain()).isEmpty();
        assertThat(root.render(SLOTS)).isEmpty();
        root.applyRoot(Map.of("id", 403), order(5));
        assertThat(root.render(SLOTS)).contains(Map.of("id", 403, "bets", List.of()));
    }

    @Test
    void aRootHandoverLeavesItsDepartureAtTheOriginalAddress() {
        var source = new RootAssembly();
        var destination = new RootAssembly();
        source.departTrackedLeaf(departure(LEAF, 4));
        destination.take(arrival(LEAF, 3));

        source.detachEverything().forEach(destination::take);
        assertThat(destination.elements()).isOne();
        assertThat(destination.leafDepartureCount()).isZero();
        assertThat(source.takeTrackedLeaf(arrival(LEAF, 3))).isFalse();
        assertThat(source.leafDepartureCount()).isOne();
    }

    @Test
    void anOlderRekeyClearsItsOriginalSlotWithoutFilingAtTheDepartedDestination() {
        var root = new RootAssembly();
        root.applyRoot(Map.of("id", 403), order(1));
        ElementRef before = leaf("bets", 41);
        ElementRef independent = leaf("contacts", 42);
        root.takeTrackedLeaf(arrival(before, 2));
        root.takeTrackedLeaf(arrival(independent, 2));
        root.departTrackedLeaf(departure(LEAF, 5));
        var rekey = new NestElement(LEAF, Map.of("id", 42), order(3), positions(3), before);

        root.takeTrackedLeaf(rekey);
        assertThat(root.render(SLOTS)).contains(Map.of("id", 403, "bets", List.of()));
        assertThat(root.elements()).isOne();
        assertThat(root.takeTrackedLeaf(arrival(before, 2))).isFalse();
        assertThat(root.takeTrackedLeaf(arrival(before, 4))).isTrue();
        assertThat(root.takeTrackedLeaf(arrival(LEAF, 6))).isTrue();
        assertThat(root.elements()).isEqualTo(3);
    }

    @Test
    void aDepartureOnlyGuardsTheCompleteCompositeKey() {
        var root = new RootAssembly();
        var leaving = new ElementRef(List.of("bets"), null, List.of(42, "first"), null);
        var staying = new ElementRef(List.of("bets"), null, List.of(42, "second"), null);
        root.departTrackedLeaf(departure(leaving, 4));

        assertThat(root.takeTrackedLeaf(arrival(leaving, 3))).isFalse();
        assertThat(root.takeTrackedLeaf(arrival(staying, 3))).isTrue();
        assertThat(root.elements()).isOne();
    }

    private static ElementRef leaf(String path, int id) {
        return new ElementRef(List.of(path), null, List.of(id), null);
    }

    private static NestElement arrival(ElementRef slot, long seq) {
        return new NestElement(slot, Map.of("id", slot.elementKey().getFirst()), order(seq), positions(seq));
    }

    private static NestElement departure(ElementRef slot, long seq) {
        return new NestElement(slot, null, order(seq), positions(seq), slot, true);
    }

    private static SourceOrder order(long seq) {
        return new SourceOrder(1, seq);
    }

    private static Map<String, ChainPosition> positions(long seq) {
        return Map.of(CHAIN, new ChainPosition(order(seq), "bet-" + seq));
    }
}
