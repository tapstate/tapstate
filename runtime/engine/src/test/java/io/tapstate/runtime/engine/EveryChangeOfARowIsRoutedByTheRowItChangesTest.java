package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Every change of one row is routed alike, wherever in the change its key is read from, so every change of it reaches
 * one processor and is applied there in the order it was read.
 *
 * <p>An insert and an update carry the row's key in their later image; a removal has no later image and carries it
 * in its earlier one. A key of several columns is read column by column and encoded with each value behind its
 * length, so the same values in the same columns route alike and no two rows share a route because their values run
 * together. Into a sink, a row goes by the table it lands in and its key there, never by the stream it came in on:
 * two source tables written into one target table meet on one writer for the same key. A table with no key goes by
 * the table alone.
 *
 * <p>A change whose key cannot be read ends the run with a code. A key move also ends the run on a
 * row-partitioned edge. The coordinated ingress routes changes by table so the old and new key share a dispatcher.
 */
class EveryChangeOfARowIsRoutedByTheRowItChangesTest {

    private static final List<String> REGION_AND_ID = List.of("region", "id");

    @Test
    void anInsertAnUpdateAndARemovalOfOneRowOfACompositeKeyRouteAlike() {
        Map<String, List<String>> keys = Map.of("orders", REGION_AND_ID);
        Object inserted = RoutingKeys.keyOf("step", keys, Envelope.insert(1L, "orders", row("eu", 7, "new"), null));
        Object updated = RoutingKeys.keyOf("step", keys,
                Envelope.update(2L, "orders", row("eu", 7, "new"), row("eu", 7, "paid"), null));
        Object removed = RoutingKeys.keyOf("step", keys, Envelope.delete(3L, "orders", row("eu", 7, "paid"), null));

        assertThat(updated).as("the update's later image carries the same key").isEqualTo(inserted);
        assertThat(removed).as("the removal's earlier image carries the same key").isEqualTo(inserted);
    }

    @Test
    void rowsThatShareOnlyPartOfACompositeKeyRouteApart() {
        Map<String, List<String>> keys = Map.of("orders", REGION_AND_ID);

        assertThat(RoutingKeys.keyOf("step", keys, Envelope.insert(1L, "orders", row("eu", 7, "new"), null)))
                .as("the same id in another region is another row")
                .isNotEqualTo(RoutingKeys.keyOf("step", keys,
                        Envelope.insert(1L, "orders", row("us", 7, "new"), null)));
        assertThat(RoutingKeys.keyOf("step", keys, Envelope.insert(1L, "orders", row("eu", 7, "new"), null)))
                .as("and another id in the same region is another row too: every column of the key counts")
                .isNotEqualTo(RoutingKeys.keyOf("step", keys,
                        Envelope.insert(1L, "orders", row("eu", 8, "new"), null)));
        Map<String, Object> runTogether = new LinkedHashMap<>(Map.of("region", "e", "id", "u7"));
        Map<String, Object> apart = new LinkedHashMap<>(Map.of("region", "eu", "id", "7"));
        assertThat(RoutingKeys.keyOf("step", keys, Envelope.insert(1L, "orders", runTogether, null)))
                .as("values whose characters run together are still two different keys")
                .isNotEqualTo(RoutingKeys.keyOf("step", keys, Envelope.insert(1L, "orders", apart, null)));
    }

    @Test
    void twoSourceTablesWrittenIntoOneTargetTableMeetOnOneWriterForOneKey() {
        Map<String, SinkTarget> targets = Map.of(
                "eu_orders", new SinkTarget("orders", REGION_AND_ID),
                "us_orders", new SinkTarget("orders", REGION_AND_ID),
                "notes", new SinkTarget("orders", REGION_AND_ID));

        var route = RoutingKeys.forSink("sink", targets, false);
        Object fromOne = route.apply(Envelope.insert(1L, "eu_orders", row("eu", 7, "new"), null));
        Object fromTheOther = route.apply(Envelope.delete(2L, "us_orders", row("eu", 7, "new"), null));

        assertThat(fromTheOther).as("one row of the target, whichever stream brought its change").isEqualTo(fromOne);
    }

    @Test
    void aTableWithNoKeyGoesByTheTableAloneAndAnotherTableIsNotHeldToIt() {
        Map<String, SinkTarget> targets = Map.of(
                "events", new SinkTarget("events", List.of()),
                "orders", new SinkTarget("orders", REGION_AND_ID));

        var route = RoutingKeys.forSink("sink", targets, false);
        Object first = route.apply(Envelope.insert(1L, "events", row("eu", 1, "a"), null));
        Object second = route.apply(Envelope.insert(2L, "events", row("us", 2, "b"), null));
        Object schema = route.apply(Envelope.ddl(3L, "events", Map.of()));
        Object other = route.apply(Envelope.insert(4L, "orders", row("eu", 1, "a"), null));

        assertThat(second).as("every row of a keyless table goes one way").isEqualTo(first);
        assertThat(schema).as("and so does a change of its schema").isEqualTo(first);
        assertThat(other).as("a keyed table's rows are routed by their own key").isNotEqualTo(first);
    }

    @Test
    void aChangeWhoseKeyCannotBeReadEndsTheRunWithACode() {
        Map<String, Object> noRegion = new LinkedHashMap<>(Map.of("id", 7, "status", "new"));

        TapstateException refused = catchThrowableOfType(TapstateException.class,
                () -> RoutingKeys.keyOf("step", Map.of("orders", REGION_AND_ID),
                        Envelope.insert(1L, "orders", noRegion, null)));

        assertThat(refused.code()).isEqualTo(EngineError.ROUTING_KEY_MISSING);
        assertThat(refused.args()).containsEntry("node", "step").containsEntry("stream", "orders")
                .containsEntry("columns", "region, id");
    }

    @Test
    void aChangeThatMovesItsRowToAnotherKeyEndsTheRunWithACode() {
        var route = RoutingKeys.forSink("sink", Map.of("orders", new SinkTarget("orders", REGION_AND_ID)), false);
        TapstateException refused = catchThrowableOfType(TapstateException.class,
                () -> route.apply(Envelope.update(1L, "orders", row("eu", 7, "new"), row("us", 7, "new"), null)));

        assertThat(refused.code()).isEqualTo(EngineError.KEY_CHANGE_ON_PARALLEL_NODE);
        assertThat(refused.args()).containsEntry("node", "sink").containsEntry("stream", "orders");
    }

    @Test
    void aDefaultSinkKeepsBothKeysOfAMoveWithOtherChangesToTheSameTarget() {
        SinkTarget orders = new SinkTarget("orders", REGION_AND_ID);
        var route = RoutingKeys.forSink("sink", Map.of("eu_orders", orders, "us_orders", orders,
                "audit", new SinkTarget("audit", REGION_AND_ID)), true);
        var before = row("eu", 7, "new");
        var after = row("us", 7, "new");

        Object moved = route.apply(Envelope.update(2L, "eu_orders", before, after, null));

        assertThat(route.apply(Envelope.insert(1L, "eu_orders", before, null))).isEqualTo(moved);
        assertThat(route.apply(Envelope.delete(3L, "us_orders", after, null))).isEqualTo(moved);
        assertThat(route.apply(Envelope.insert(4L, "audit", after, null))).isNotEqualTo(moved);
        assertThat(route.apply(Envelope.read(5L, "eu_orders", before, null)))
                .isNotEqualTo(route.apply(Envelope.read(6L, "eu_orders", after, null)));
    }

    @Test
    void anUpdateWithoutAWholeEarlierKeyIsRoutedByItsLaterOne() {
        // A change whose earlier image does not carry the whole key says nothing about the key it had, so it is
        // not a move: it goes where the row's later image says, like an insert of that row.
        Map<String, List<String>> keys = Map.of("orders", REGION_AND_ID);
        Map<String, Object> partial = new LinkedHashMap<>(Map.of("id", 7));

        assertThat(RoutingKeys.keyOf("step", keys,
                        Envelope.update(1L, "orders", partial, row("eu", 7, "paid"), null)))
                .isEqualTo(RoutingKeys.keyOf("step", keys, Envelope.insert(1L, "orders", row("eu", 7, "new"), null)));
    }

    @Test
    void aSelectedTargetRequiresTheCompleteEarlierCompositeKeyInEitherRoutingMode() {
        var partial = Map.<String, Object>of("id", 7);
        var later = row("eu", 7, "paid");
        var update = Envelope.update(1L, "orders", partial, later, null);
        for (boolean byTable : List.of(false, true)) {
            var selected = RoutingKeys.forSink("sink", Map.of(
                    "orders", new SinkTarget("orders", REGION_AND_ID, true)), byTable);
            TapstateException refused = catchThrowableOfType(TapstateException.class,
                    () -> selected.apply(update));
            assertThat(refused.code()).isEqualTo(EngineError.ROUTING_KEY_MISSING);
            assertThat(refused.args()).containsEntry("node", "sink").containsEntry("stream", "orders")
                    .containsEntry("columns", "region, id");
            assertThat(selected.apply(Envelope.delete(2L, "orders", later, null)))
                    .isEqualTo(selected.apply(Envelope.insert(3L, "orders", later, null)));

            var inferred = RoutingKeys.forSink("sink", Map.of(
                    "orders", new SinkTarget("orders", REGION_AND_ID)), byTable);
            assertThat(inferred.apply(update))
                    .isEqualTo(inferred.apply(Envelope.insert(3L, "orders", later, null)));
        }
    }

    @Test
    void nonUniqueMatchFieldsRouteStrictlyByAfterWithoutRejectingKeyChangesOrMissingBefore() {
        var before = row("eu", 7, "new");
        var after = row("us", 8, "paid");
        var keyChange = Envelope.update(1L, "orders", before, after, null);
        var missingBefore = Envelope.update(2L, "orders", null, after, null);
        var nullMatchKey = Envelope.update(3L, "orders", before, Map.of("status", "orphan"), null);
        var nonUnique = new SinkTarget("orders", REGION_AND_ID, SinkTarget.MatchMode.NON_UNIQUE);

        var rowRoute = RoutingKeys.forSink("sink", Map.of("orders", nonUnique), false);
        Object expectedAfterLane = rowRoute.apply(Envelope.insert(4L, "orders", after, null));
        assertThat(rowRoute.apply(keyChange)).isEqualTo(expectedAfterLane);
        assertThat(rowRoute.apply(missingBefore)).isEqualTo(expectedAfterLane);
        // Nullable or conditional match fields route cleanly to the table's fallback lane rather than failing.
        assertThat(rowRoute.apply(nullMatchKey)).isNotNull();
        // Deletes still route by before when present.
        assertThat(rowRoute.apply(Envelope.delete(5L, "orders", before, null)))
                .isEqualTo(rowRoute.apply(Envelope.insert(6L, "orders", before, null)));
        assertThat(RoutingKeys.selectedKeyChanges("sink", nonUnique, keyChange)).isFalse();

        // Coordinated table-ordered ingress routes non-unique CDC by table while keeping snapshot rows by key.
        var tableRoute = RoutingKeys.forSink("sink", Map.of("orders", nonUnique), true);
        assertThat(tableRoute.apply(keyChange))
                .isEqualTo(tableRoute.apply(Envelope.delete(7L, "orders", before, null)));
        assertThat(tableRoute.apply(Envelope.read(8L, "orders", before, null)))
                .isNotEqualTo(tableRoute.apply(Envelope.read(9L, "orders", after, null)));
    }

    @Test
    void uncoordinatedUniqueMatchFieldsOrderChangesByTableAcrossKeyMovesWhileDistributingTablesAndSnapshots() {
        var ordersTarget = new SinkTarget("orders", List.of("order_no"), SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        var customersTarget = new SinkTarget("customers", List.of("cust_no"), SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        var route = RoutingKeys.forSink("sink", Map.of("orders", ordersTarget, "customers", customersTarget), false);

        var insertA = Envelope.insert(1L, "orders", Map.of("order_no", "A", "amount", 10), null);
        var moveAToB = Envelope.update(2L, "orders",
                Map.of("order_no", "A", "amount", 10), Map.of("order_no", "B", "amount", 20), null);
        var reinsertA = Envelope.insert(3L, "orders", Map.of("order_no", "A", "amount", 30), null);
        var deleteB = Envelope.delete(4L, "orders", Map.of("order_no", "B", "amount", 20), null);
        var updateWithoutBefore = Envelope.update(5L, "orders", null, Map.of("order_no", "B", "amount", 40), null);
        var ddl = Envelope.ddl(6L, "orders", Map.of("order_no", "TEXT"));

        Object ordersLane = route.apply(insertA);
        assertThat(route.apply(moveAToB)).as("key move stays on the table lane without rejecting").isEqualTo(ordersLane);
        assertThat(route.apply(reinsertA)).as("reused old key stays ordered behind the move").isEqualTo(ordersLane);
        assertThat(route.apply(deleteB)).isEqualTo(ordersLane);
        assertThat(route.apply(updateWithoutBefore)).isEqualTo(ordersLane);
        assertThat(route.apply(ddl)).isEqualTo(ordersLane);

        Object customersLane = route.apply(Envelope.insert(7L, "customers", Map.of("cust_no", "C1"), null));
        assertThat(customersLane).as("distinct physical tables still distribute across lanes").isNotEqualTo(ordersLane);

        Object snapshotA = route.apply(Envelope.read(8L, "orders", Map.of("order_no", "A"), null));
        Object snapshotB = route.apply(Envelope.read(9L, "orders", Map.of("order_no", "B"), null));
        assertThat(snapshotA).as("snapshot rows still distribute by key before spreading").isNotEqualTo(snapshotB);

        TapstateException missingAfter = catchThrowableOfType(TapstateException.class,
                () -> route.apply(Envelope.update(10L, "orders",
                        Map.of("order_no", "A"), Map.of("amount", 50), null)));
        assertThat(missingAfter.code()).isEqualTo(EngineError.ROUTING_KEY_MISSING);
        assertThat(RoutingKeys.selectedKeyChanges("sink", ordersTarget, moveAToB)).isFalse();

        // Mixed sink: coordinated ingress orders INFERRED peer by table, while writer edge routes
        // UNCOORDINATED_UNIQUE by table and keeps INFERRED row-partitioned.
        var inferredTarget = new SinkTarget("inferred_tbl", List.of("id"), SinkTarget.MatchMode.INFERRED);
        var mixedTargets = Map.of("orders", ordersTarget, "inferred_tbl", inferredTarget);
        var coordinatedIngress = RoutingKeys.forSink("sink", mixedTargets, true);
        var writerEdge = RoutingKeys.forSink("sink", mixedTargets, false);
        var inferredMove = Envelope.update(11L, "inferred_tbl",
                Map.of("id", 1L), Map.of("id", 2L), null);
        assertThat(coordinatedIngress.apply(inferredMove))
                .isEqualTo(coordinatedIngress.apply(Envelope.insert(12L, "inferred_tbl", Map.of("id", 1L), null)));
        assertThat(writerEdge.apply(moveAToB)).isEqualTo(ordersLane);
        assertThat(writerEdge.apply(Envelope.insert(13L, "inferred_tbl", Map.of("id", 1L), null)))
                .isNotEqualTo(writerEdge.apply(Envelope.insert(14L, "inferred_tbl", Map.of("id", 2L), null)));
    }

    private static Map<String, Object> row(String region, int id, String status) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("region", region);
        row.put("id", id);
        row.put("status", status);
        return row;
    }
}
