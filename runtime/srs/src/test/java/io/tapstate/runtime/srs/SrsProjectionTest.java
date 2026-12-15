package io.tapstate.runtime.srs;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.spi.capture.SourcePosition;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Projects a {@link SrsItem} out of the change ring into the transform-facing {@link Envelope}: the
 * position token enters the envelope currency here, the stream name is injected from the source vertex
 * the reader is bound to (the ring is per-table, so the item does not carry it), and schema stays null
 * in the lean tier (the item points at schema history by version rather than repeating it).
 */
class SrsProjectionTest {

    @Test
    void nestUsesOnlyVerifiedChangesFromTheSamePreImageBeforeRouting() {
        var before = Map.<String, Object>of("id", 7, "parent", 3, "qty", 2, "old", "gone",
                "nested", Map.of("price", 5, "name", "keep"));
        var raw = new java.util.LinkedHashMap<String, Object>();
        raw.put("id", 7);
        raw.put("parent", 99);
        raw.put("qty", null);
        raw.put("nested.price", 8);
        var row = Envelope.update(1, "items", before, raw, null).withOrder(new SourceOrder(1, 5));
        var delta = new io.tapstate.core.event.RowDelta("id", java.util.List.of("qty", "nested.price"),
                java.util.List.of("old"));
        var projection = SrsProjection.nestUpdate(row, delta, new SrsSourceProcessor.NestInput("source", "items", true));
        assertThat(projection.positions()).isEqualTo(row.positions());
        assertThat(projection.before()).isEqualTo(before);
        assertThat(projection.after()).containsEntry("parent", 3).containsEntry("qty", null)
                .containsEntry("nested", Map.of("price", 8, "name", "keep")).doesNotContainKeys("old", "nested.price");
        assertThat(row.after()).containsEntry("parent", 99);
    }

    @Test
    void nestAcceptsOnlyAttestedFullImagesWithoutAPreImageSetting() {
        var row = Envelope.update(1, "items", Map.of("id", 7, "qty", 9), Map.of("id", 7, "qty", 2), null)
                .withOrder(new SourceOrder(1, 5));
        var input = new SrsSourceProcessor.NestInput("source", "items", false);
        var complete = new io.tapstate.core.event.RowDelta("id", java.util.List.of("qty"), java.util.List.of(), true);
        assertThat(SrsProjection.nestUpdate(row, complete, input)).isSameAs(row);
    }

    @Test
    void nestRefusesUnprovenPredecessorsOrMissingAssignmentsBeforeAdmission() {
        var row = Envelope.update(1, "items", Map.of("id", 7, "qty", 9), Map.of("id", 7, "qty", 2), null)
                .withOrder(new SourceOrder(1, 5));
        var delta = new io.tapstate.core.event.RowDelta("id", java.util.List.of("qty"), java.util.List.of());
        var verified = new SrsSourceProcessor.NestInput("source", "items", true);
        var unverified = new SrsSourceProcessor.NestInput("source", "items", false);
        var other = Envelope.update(1, "items", Map.of("id", 8L, "qty", 9), row.after(), null).withPositions(row.positions());
        var keyOnly = Envelope.update(1, "items", Map.of("id", 7), row.after(), null).withPositions(row.positions());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> SrsProjection.nestUpdate(keyOnly, delta, verified))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE));
        var missing = new io.tapstate.core.event.RowDelta("id", java.util.List.of("other"), java.util.List.of());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> SrsProjection.nestUpdate(row, delta, unverified))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> SrsProjection.nestUpdate(other, delta, verified))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE));
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> SrsProjection.nestUpdate(row, missing, verified))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SRS_REPLICA_UPDATE_AFTER_INCOMPLETE));
    }

    @Test
    void exactCopyUsesOnlyVerifiedAssignmentsAndRemovalsDespiteAnAheadLookupImage() {
        var raw = new java.util.LinkedHashMap<String, Object>();
        raw.put("_id", 7);
        raw.put("nullable", null);
        raw.put("retired", "later value");
        raw.put("untouched", "leave the target value alone");
        var row = new Envelope(Op.UPDATE, 100L, "orders", null, raw, null)
                .withOrder(new SourceOrder(1L, 5L))
                .withRowDelta(new io.tapstate.core.event.RowDelta("_id", java.util.List.of("nullable"),
                        java.util.List.of("retired", "nested.retired")));

        var projected = SrsProjection.copyWithVerifiedRemovals(row, "_id");
        assertThat(projected.before()).containsOnlyKeys("_id").containsEntry("_id", 7);
        assertThat(projected.after()).containsOnlyKeys("_id", "nullable")
                .containsEntry("_id", 7).containsEntry("nullable", null);
        assertThat(projected.removed()).containsExactly("retired", "nested.retired");
        assertThat(projected.positions()).isEqualTo(row.positions());
        assertThat(SrsProjection.copyWithVerifiedRemovals(row, "another_key")).isSameAs(row);
        assertThat(SrsProjection.copyWithVerifiedRemovals(row.withRowDelta(null), "_id").after())
                .isEqualTo(row.after());
    }

    private static SrsItem insert(String token, Map<String, Object> after) {
        return new SrsItem(new SourcePosition(token), Op.INSERT, 100L, null, after, 0L);
    }

    @Test
    void projectsTheSourcePositionTokenIntoTheEnvelope() {
        Envelope e = SrsProjection.toEnvelope(insert("gtid:aaa:99", Map.of("id", 1)), "orders", new SourceOrder(1L, 5L));
        assertThat(e.position().token()).isEqualTo("gtid:aaa:99");
    }

    @Test
    void injectsTheStreamNameTheItemDoesNotCarry() {
        Envelope e = SrsProjection.toEnvelope(insert("p1", Map.of("id", 1)), "orders", new SourceOrder(1L, 5L));
        assertThat(e.src()).isEqualTo("orders");
    }

    @Test
    void carriesOpTsAndTheAfterImageForAnInsert() {
        Envelope e = SrsProjection.toEnvelope(insert("p1", Map.of("id", 7)), "orders", new SourceOrder(1L, 5L));
        assertThat(e.op()).isEqualTo(Op.INSERT);
        assertThat(e.ts()).isEqualTo(100L);
        assertThat(e.after()).containsEntry("id", 7);
        assertThat(e.before()).isNull();
    }

    @Test
    void carriesBothRowImagesForAnUpdate() {
        SrsItem item = new SrsItem(new SourcePosition("p1"), Op.UPDATE, 1L,
                Map.of("v", "old"), Map.of("v", "new"), 0L);
        Envelope e = SrsProjection.toEnvelope(item, "orders", new SourceOrder(1L, 5L));
        assertThat(e.op()).isEqualTo(Op.UPDATE);
        assertThat(e.before()).containsEntry("v", "old");
        assertThat(e.after()).containsEntry("v", "new");
    }

    @Test
    void carriesTheBeforeImageForADelete() {
        SrsItem item = new SrsItem(new SourcePosition("p1"), Op.DELETE, 1L, Map.of("id", 7), null, 0L);
        Envelope e = SrsProjection.toEnvelope(item, "orders", new SourceOrder(1L, 5L));
        assertThat(e.op()).isEqualTo(Op.DELETE);
        assertThat(e.before()).containsEntry("id", 7);
        assertThat(e.after()).isNull();
    }

    @Test
    void projectsTheEngineAssignedOrderAlongsideTheConnectorsToken() {
        Envelope e = SrsProjection.toEnvelope(
                insert("gtid:aaa:99", Map.of("id", 1)), "orders", new SourceOrder(7L, 42L));

        // Two quantities, two questions. The token says where to resume a read and the engine never parses
        // it; the order says which of two changes is later and is the only one any comparison uses. This is
        // where both enter the currency, so they are always the pair belonging to one change.
        assertThat(e.position().order()).isEqualTo(new SourceOrder(7L, 42L));
        assertThat(e.position().token()).isEqualTo("gtid:aaa:99");
    }

    @Test
    void leavesSchemaNullInTheLeanTier() {
        Envelope e = SrsProjection.toEnvelope(insert("p1", Map.of("id", 1)), "orders", new SourceOrder(1L, 5L));
        assertThat(e.schema()).isNull();
    }
}
