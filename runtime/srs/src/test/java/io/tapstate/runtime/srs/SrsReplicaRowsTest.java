package io.tapstate.runtime.srs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.Test;

class SrsReplicaRowsTest {
    private static final String TARGET = "sr_qv3bsrsk6rsugs376vboz5pfpm";
    private static final String ID = "_id";
    private static final String PRESERVED = "source_id";
    private static final long GENERATION = 3;
    private static final long SEQUENCE = 18;

    @Test
    void retainedCompositeUpdateOnlyCarriesAssignedFieldsAndTheWholePhysicalKey() {
        var rows = new SrsReplicaRows(TARGET, List.of("patient", "hospital"), ID, PRESERVED);
        var key = Map.<String, Object>of("patient", "P1", "hospital", "H7");
        var event = Envelope.update(8, "hospitals", key, Map.of("note", "corrected"), null);
        var evidence = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.ASSIGNMENTS, SrsReplicaRows.KeyChange.UNKNOWN, null);
        var change = rows.replay(event, evidence).getFirst();
        assertThat(change.before()).isEqualTo(Map.of(ID, key));
        assertThat(change.after()).isEqualTo(Map.of(ID, key, "note", "corrected"));
        assertThat(change.removed()).isEmpty();
    }

    @Test void aNullSelectedComponentCanBeAddressedButAnAbsentComponentCannot() {
        var rows = keyed("external");
        var before = java.util.Collections.<String, Object>singletonMap("external", null);
        var event = Envelope.update(8, "orders", before, Map.of("note", "new"), null);
        var evidence = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.ASSIGNMENTS, SrsReplicaRows.KeyChange.UNKNOWN, null);
        var write = rows.replay(event, evidence).getFirst();
        assertThat(write.before()).containsOnlyKeys(ID).containsEntry(ID, null);
        assertThat(write.after()).containsEntry(ID, null).containsEntry("note", "new");
        var previous = new LinkedHashMap<>(before);
        previous.put("other", "preserved");
        var known = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.ASSIGNMENTS, SrsReplicaRows.KeyChange.UNKNOWN,
                new SrsReplicaRows.Predecessor(GENERATION, SEQUENCE - 1, previous));
        var move = rows.replay(Envelope.update(8, "orders", before, Map.of("external", 5), null), known);
        assertThat(move).extracting(Envelope::op).containsExactly(Op.DELETE, Op.INSERT);
        assertThat(move.getFirst().before()).containsEntry(ID, null);
        assertThat(move.getLast().after()).containsEntry(ID, 5).containsEntry("other", "preserved");
        assertFailure(() -> rows.replay(Envelope.update(8, "orders", Map.of(), event.after(), null), evidence),
                SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN);
    }

    @Test
    void selectedLookupAcceptsANullSingleColumnIdentity() {
        var rows = new SrsReplicaRows(TARGET, List.of(ID), ID, PRESERVED);
        var source = java.util.Collections.<String, Object>singletonMap(ID, null);
        var physical = rows.snapshot(Envelope.read(1, "orders", source, null)).after();
        io.tapstate.spi.store.SrsReplicaLookup store = (id, generation, keyVersion, required, index, equalities) -> {
            assertThat(equalities).containsExactly(source);
            return java.util.Optional.of(List.of(physical));
        };
        var id = new io.tapstate.spi.store.SrsReplicaId(new io.tapstate.spi.store.CacheBusinessScope("site", 1, "cache"),
                "source", "capture", "sales", "", "orders");
        assertThat(new SrsReplicaLookup(store, rows).selected(id, 1, 1, -1, Map.of("picked", source)))
                .contains(Map.of("picked", source));
    }

    @Test void explicitNullIdentityRetainsSparseAssignmentsButMissingIdentityIsRejected() {
        var rows = new SrsReplicaRows(TARGET, List.of(ID), ID, PRESERVED);
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("name"), List.of("obsolete"));
        var after = new LinkedHashMap<String, Object>();
        after.put(ID, null);
        after.put("name", "new");
        after.put("other", "later");
        var event = Envelope.update(1, "orders", null, after, null);
        var write = rows.replayDelta(event, delta, true);
        assertThat(write.before()).containsOnlyKeys(ID).containsEntry(ID, null);
        assertThat(write.after()).containsOnlyKeys(ID, "name").containsEntry(ID, null).containsEntry("name", "new");
        assertThat(write.removed()).containsExactly("obsolete");
        assertFailure(() -> rows.replayDelta(event, delta, false), SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        after.remove(ID);
        var missing = Envelope.update(2, "orders", null, after, null);
        assertFailure(() -> rows.replayDelta(missing, delta, true), SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN);
    }

    @Test void aStableSourceKeyCanDifferFromThePhysicalReplicaIdentity() {
        var rows = new SrsReplicaRows(TARGET, List.of("id"), ID, PRESERVED);
        var original = Map.<String, Object>of("id", 2, "name", "bo");
        var predecessor = rows.snapshot(Envelope.read(1, "customers", original, null)).after();
        var delta = new io.tapstate.core.event.RowDelta("id", List.of("name"), List.of());
        var event = Envelope.update(2, "customers", original, Map.of("id", 2, "name", "bea"), null);
        assertThat(rows.acceptsSelectedDelta(event, delta)).isTrue();
        var keys = rows.selectedDeltaKeys(event, delta);
        var writes = rows.replaySelectedDelta(event, delta, keys, predecessor, true, GENERATION, SEQUENCE);
        assertThat(writes).singleElement().satisfies(write -> {
            assertThat(write.after()).containsOnlyKeys(ID, "name");
            assertThat(rows.restore(rows.applyPatch(predecessor, write))).containsEntry("name", "bea").containsEntry("id", 2);
        });
        assertThatThrownBy(() -> rows.replaySelectedDelta(event, delta, keys, null, false, GENERATION, SEQUENCE))
                .isInstanceOf(SrsReplicaRows.Failure.class);
    }

    @Test
    void lookupOfTheEscapedSourceIdentityUsesItsPhysicalField() {
        SrsReplicaRows rows = new SrsReplicaRows(TARGET, List.of("order"), ID, PRESERVED);
        var source = Map.<String, Object>of(ID, "source-id", "order", 7);
        var physical = rows.snapshot(Envelope.read(42, "orders", source, null)).after();
        io.tapstate.spi.store.SrsReplicaLookup store = (id, generation, keyVersion, required, index, equalities) -> {
            assertThat(index).containsExactly(PRESERVED);
            assertThat(equalities).containsExactly(Map.of(PRESERVED, "source-id"));
            return java.util.Optional.of(List.of(physical));
        };
        var id = new io.tapstate.spi.store.SrsReplicaId(new io.tapstate.spi.store.CacheBusinessScope("site", 1, "cache"),
                "source", "capture", "sales", "", "orders");
        assertThat(new SrsReplicaLookup(store, rows).matching(id, 1, 1, -1, List.of(ID), List.of(Map.of(ID, "source-id"))))
                .contains(List.of(source));
    }

    @Test
    void selectedLookupUsesPhysicalIdentityEvenWithoutASourceId() {
        var rows = new SrsReplicaRows(TARGET, List.of("order"), ID, PRESERVED);
        var source = Map.<String, Object>of("order", 7, "name", "picked");
        var physical = rows.snapshot(Envelope.read(42, "orders", source, null)).after();
        assertThat(physical).doesNotContainKey(PRESERVED);
        io.tapstate.spi.store.SrsReplicaLookup store = (id, generation, keyVersion, required, index, equalities) -> {
            assertThat(index).containsExactly(ID);
            assertThat(equalities).containsExactly(Map.of(ID, physical.get(ID)));
            return java.util.Optional.of(List.of(physical));
        };
        var id = new io.tapstate.spi.store.SrsReplicaId(new io.tapstate.spi.store.CacheBusinessScope("site", 1, "cache"),
                "source", "capture", "sales", "", "orders");
        assertThat(new SrsReplicaLookup(store, rows).selected(id, 1, 1, -1, Map.of("ref", Map.of("order", 7))))
                .contains(Map.of("ref", source));
    }

    @Test
    void boundedSelectionsKeepBothKeyPartsAndDistinguishOverflowFromUnavailable() {
        var rows = new SrsReplicaRows(TARGET, List.of("hospital", "case"), ID, PRESERVED);
        var source = Map.<String, Object>of("hospital", "H1", "case", 7, ID, "original", "name", "A");
        var physical = rows.snapshot(Envelope.read(1, "cases", source, null)).after();
        var replica = new io.tapstate.spi.store.SrsReplicaId(new io.tapstate.spi.store.CacheBusinessScope("site", 1, "cache"),
                "source", "capture", "sales", "", "cases");
        var store = new io.tapstate.spi.store.SrsReplicaLookup.Bounded() {
            public Optional<List<Map<String, Object>>> matching(io.tapstate.spi.store.SrsReplicaId id,
                    long generation, long version, long required, List<String> fields, List<Map<String, Object>> keys) {
                throw new AssertionError("unexpected unbounded query");
            }
            public Optional<Batch> matchingWithin(io.tapstate.spi.store.SrsReplicaId id, long generation, long version,
                    long required, List<String> fields, List<Map<String, Object>> keys, int limit, long bytes) {
                assertThat(id).isEqualTo(replica);
                assertThat(fields).containsExactly(ID);
                assertThat(required).isEqualTo(18);
                assertThat(limit).isEqualTo(2);
                assertThat(keys).hasSize(2).contains(Map.of(ID, physical.get(ID)));
                if (generation != 3 || version != 1) return Optional.empty();
                return Optional.of(bytes < 100 ? new Batch(List.of(), true) : new Batch(List.of(physical), false));
            }
        };
        var lookup = new SrsReplicaLookup(store, rows);
        Map<Object, Map<String, Object>> picks = Map.of("one", Map.of("hospital", "H1", "case", 7),
                "two", Map.of("hospital", "H2", "case", 7));
        assertThat(lookup.selectedWithin(replica, 3, 1, 18, picks, 100).orElseThrow().rows())
                .containsOnlyKeys("one").containsEntry("one", source);
        assertThat(lookup.selectedWithin(replica, 3, 1, 18, picks, 99))
                .contains(new SrsReplicaLookup.Selection(Map.of(), true));
        assertThat(lookup.selectedWithin(replica, 4, 1, 18, picks, 100)).isEmpty();
        assertThat(lookup.selectedWithin(replica, 3, 2, 18, picks, 100)).isEmpty();
    }

    @Test
    void selectedLookupKeepsObjectIdIdentityAcrossTheStorageBoundary() {
        var rows = new SrsReplicaRows(TARGET, List.of(ID), ID, PRESERVED);
        var hex = "507f1f77bcf86cd799439011";
        var selected = new ConvertedValue(hex, "OBJECT_ID", "TapStringValue", "string", null);
        var stored = Map.<String, Object>of(ID, new ConvertedValue(hex, "OBJECT_ID"), "code", "X", "name", "B");
        io.tapstate.spi.store.SrsReplicaLookup store = (id, generation, keyVersion, required, index, equalities) -> {
            assertThat(index).containsExactly(ID);
            assertThat(equalities).containsExactly(Map.of(ID, selected));
            assertThat(required).isEqualTo(18);
            return java.util.Optional.of(List.of(stored));
        };
        var id = new io.tapstate.spi.store.SrsReplicaId(new io.tapstate.spi.store.CacheBusinessScope("site", 1, "cache"),
                "source", "capture", "sales", "", "customers");
        assertThat(new SrsReplicaLookup(store, rows).selected(id, 3, 1, 18,
                Map.of(List.of("X"), Map.of(ID, selected, "code", "X"))))
                .contains(Map.of(List.of("X"), stored));
    }

    @Test
    void aStableKeyChangeRetainsAnOrderedUpdateEnvelope() {
        SrsReplicaRows rows = new SrsReplicaRows(TARGET, List.of(ID), ID, PRESERVED);
        var before = Map.<String, Object>of(ID, 7, "amount", 1);
        var after = Map.<String, Object>of(ID, 7, "amount", 2);
        var updated = rows.replay(new Envelope(Op.UPDATE, 42, "orders", before, after, null),
                SrsReplicaRows.Evidence.complete(GENERATION, SEQUENCE));
        assertThat(updated).extracting(Envelope::op).containsExactly(Op.UPDATE);
        assertThat(updated.getFirst().before()).containsExactlyEntriesOf(Map.of(ID, 7));
        assertThat(updated.getFirst().after()).isEqualTo(after);
    }

    @Test
    void selectedKeyMoveUsesTheExactAssignmentsAndPreservesTheConfirmedRow() {
        var rows = keyed("order");
        var original = Map.<String, Object>of(ID, "source", "order", 7, "name", "keep",
                "nested", Map.of("retired", true, "keep", 4));
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("order"), List.of("nested.retired"));
        var event = Envelope.update(42, "orders", Map.of("order", 7),
                Map.of(ID, "source", "order", 8, "name", "later-lookup-value"), null);
        var previous = rows.snapshot(Envelope.read(40, "orders", original, null)).after();
        var keys = rows.selectedDeltaKeys(event, delta);
        assertThat(keys).isEqualTo(new SrsReplicaRows.SelectedDeltaKeys(7, 8));
        var writes = rows.replaySelectedDelta(event, delta, keys, previous, false, GENERATION, SEQUENCE);
        assertThat(writes).extracting(Envelope::op).containsExactly(Op.DELETE, Op.INSERT);
        assertThat(writes.getFirst().before()).containsEntry(ID, 7);
        assertThat(rows.restore(writes.getLast().after())).containsExactlyInAnyOrderEntriesOf(
                Map.of(ID, "source", "order", 8, "name", "keep", "nested", Map.of("keep", 4)));
        assertThatThrownBy(() -> rows.replaySelectedDelta(event, delta, keys, previous, true, GENERATION, SEQUENCE))
                .isInstanceOfSatisfying(SrsReplicaRows.Failure.class,
                        failure -> assertThat(failure.reason()).isEqualTo(SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE));
        var differentSource = Map.<String, Object>of(ID, 7, PRESERVED, "different-source");
        assertThatThrownBy(() -> rows.replaySelectedDelta(event, delta, keys, differentSource, false, GENERATION, SEQUENCE))
                .isInstanceOfSatisfying(SrsReplicaRows.Failure.class,
                        failure -> assertThat(failure.reason()).isEqualTo(SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE));
    }

    @Test
    void selectedKeyDeltaCreatesProvedObjectsAndPreservesExplicitNull() {
        var rows = keyed("order");
        var original = Map.<String, Object>of(ID, "source", "order", 7, "stable", "keep");
        var after = new LinkedHashMap<String, Object>();
        after.put(ID, "source");
        after.put("address.postcode", null);
        var event = Envelope.update(42, "orders", Map.of("order", 7), after, null);
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("address.postcode"), List.of("missing.field", "unused"));
        var previous = rows.snapshot(Envelope.read(40, "orders", original, null)).after();
        var keys = rows.selectedDeltaKeys(event, delta);
        assertThat(keys).isEqualTo(new SrsReplicaRows.SelectedDeltaKeys(7, 7));
        var changes = rows.replaySelectedDelta(event, delta, keys, previous, true, GENERATION, SEQUENCE);
        assertThat(changes).extracting(Envelope::op).containsExactly(Op.UPDATE);
        assertThat(changes.getFirst().after()).containsOnlyKeys(ID, "address.postcode");
        assertThat(changes.getFirst().removed()).containsExactlyInAnyOrder("missing.field", "unused");
        var restored = rows.restore(rows.applyPatch(previous, changes.getFirst()));
        assertThat(restored).containsAllEntriesOf(original).doesNotContainKeys("missing", "unused");
        assertThat(((Map<?, ?>) restored.get("address")).containsKey("postcode")).isTrue();
        assertThat(((Map<?, ?>) restored.get("address")).get("postcode")).isNull();
    }

    @Test
    void selectedKeyReplayRefusesAmbiguousDottedOrMissingAssignments() {
        var rows = keyed("order");
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("address.postcode"), List.of());
        var event = Envelope.update(42, "orders", Map.of("order", 7), Map.of(ID, "source", "address.postcode", "200000"), null);
        var keys = rows.selectedDeltaKeys(event, delta);
        for (var incompatible : List.of(Map.<String, Object>of(ID, "source", "order", 7, "address", List.of("array")),
                Map.<String, Object>of(ID, "source", "order", 7, "address.postcode", "literal"))) {
            var previous = rows.snapshot(Envelope.read(40, "orders", incompatible, null)).after();
            assertFailure(() -> rows.replaySelectedDelta(event, delta, keys, previous, false, GENERATION, SEQUENCE),
                    SrsReplicaRows.Reason.DELTA_SEMANTICS_UNPROVEN);
        }
        var before = rows.snapshot(Envelope.read(40, "orders", Map.of(ID, "source", "order", 7), null)).after();
        var absent = Envelope.update(42, "orders", Map.of("order", 7), Map.of(ID, "source"), null);
        assertFailure(() -> rows.replaySelectedDelta(absent, delta, keys, before, false, GENERATION, SEQUENCE),
                SrsReplicaRows.Reason.UPDATE_AFTER_INCOMPLETE);
        assertFailure(() -> rows.replaySelectedDelta(event, delta, keys, null, false, GENERATION, SEQUENCE),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
    }

    @Test
    void aNativeIdentityStaysUnderItsOriginalField() {
        SrsReplicaRows rows = new SrsReplicaRows(TARGET, List.of(ID), ID, PRESERVED);
        Envelope source = Envelope.read(42, "orders", Map.of(ID, 7L, "amount", 10), null);
        Envelope target = rows.snapshot(source);
        assertThat(target.op()).isEqualTo(Op.INSERT);
        assertThat(target.src()).isEqualTo(TARGET);
        assertThat(target.after()).containsExactlyInAnyOrderEntriesOf(source.after());
        assertThat(rows.restore(target.after())).isEqualTo(source.after());
    }

    @Test
    void alternateAndCompositeKeysPreserveTheCustomerIdentityAndColumnOrder() {
        SrsReplicaRows alternate = keyed("order");
        Map<String, Object> source = Map.of(ID, "mongo-row", "order", 7, "amount", 10);
        Envelope write = alternate.snapshot(Envelope.read(1, "orders", source, null));
        assertThat(write.after()).containsEntry(ID, 7).containsEntry(PRESERVED, "mongo-row");
        assertThat(alternate.restore(write.after())).isEqualTo(source);
        assertThat(source).containsEntry(ID, "mongo-row").doesNotContainKey(PRESERVED);

        SrsReplicaRows composite = new SrsReplicaRows(TARGET, List.of("second", "first"), ID, PRESERVED);
        Envelope compound = composite.snapshot(Envelope.read(1, "orders", Map.of("first", 1, "second", 2L), null));
        assertThat(compound.after().get(ID)).isEqualTo(ordered("second", 2L, "first", 1));
        assertThat(((Map<?, ?>) compound.after().get(ID)).keySet().toArray()).containsExactly("second", "first");
        assertThat(composite.keyFields()).containsExactly("second", "first");
    }

    @Test
    void keylessSnapshotAndReplayShareTheSameFullDigest() {
        SrsReplicaRows rows = new SrsReplicaRows(TARGET, List.of(), ID, PRESERVED);
        Map<String, Object> row = Map.of("value", "same");
        Envelope snapshot = rows.snapshot(Envelope.read(2, "orders", row, null));
        Envelope insert = rows.replay(Envelope.insert(3, "orders", row, null), complete()).getFirst();
        assertThat(snapshot.after().get(ID)).isEqualTo(new Bytes((byte) 0, RowKeyV1.digest(row)));
        assertThat(insert.after()).isEqualTo(snapshot.after());
        assertThat(rows.restore(insert.after())).isEqualTo(row);
        Envelope deleted = rows.replay(Envelope.delete(4, "orders", row, null), complete()).getFirst();
        assertThat(deleted.before()).containsEntry(ID, snapshot.after().get(ID));
    }

    @Test
    void keyMovesDeleteTheOldIdentityBeforeUpsertingTheNewOne() {
        SrsReplicaRows rows = keyed("order");
        Envelope event = Envelope.update(8, "orders", Map.of("order", 7, "amount", 10),
                Map.of("order", 8, "amount", 20), null)
                .withPosition(new ChainPosition(new SourceOrder(2, 11), "original-token"));
        List<Envelope> writes = rows.replay(event, complete());
        assertThat(writes).extracting(Envelope::op).containsExactly(Op.DELETE, Op.INSERT);
        assertThat(writes.getFirst().before()).containsOnlyKeys(ID).containsEntry(ID, 7);
        assertThat(writes.getLast().after()).containsEntry(ID, 8).containsEntry("amount", 20);
        assertThat(writes).allSatisfy(write -> {
            assertThat(write.positions()).isEqualTo(event.positions());
            assertThat(write.ts()).isEqualTo(8);
            assertThat(write.src()).isEqualTo(TARGET);
        });
    }

    @Test
    void aStableKeyNeverInfersRemovalFromAnOmission() {
        SrsReplicaRows rows = keyed("order");
        Envelope event = Envelope.update(8, "orders", Map.of("order", 7, "retired", true),
                Map.of("order", 7L, "amount", 20), null);
        List<Envelope> writes = rows.replay(event, complete());
        assertThat(writes).hasSize(1);
        assertThat(writes.getFirst().after()).isEqualTo(Map.of(ID, 7, "amount", 20));
        assertThat(writes.getFirst().removed()).isEmpty();
        var previous = rows.snapshot(Envelope.read(7, "orders", event.before(), null)).after();
        assertThat(rows.applyPatch(previous, writes.getFirst())).containsEntry("retired", true);
    }

    @Test
    void anAssignmentDeltaRequiresTheSameGenerationAndExactPredecessor() {
        SrsReplicaRows rows = keyed("order");
        Map<String, Object> previous = Map.of("order", 7, "untouched", "keep", "nested", Map.of("old", 1));
        Map<String, Object> patch = new LinkedHashMap<>();
        patch.put("order", 7);
        patch.put("nullable", null);
        patch.put("nested", Map.of("new", 2));
        var predecessor = new SrsReplicaRows.Predecessor(GENERATION, SEQUENCE - 1, previous);
        var proof = delta(predecessor);
        Envelope write = rows.replay(Envelope.update(8, "orders", null, patch, null), proof).getFirst();
        assertThat(write.after()).doesNotContainKeys("untouched", "order");
        assertThat(rows.applyPatch(previous, write)).containsEntry("untouched", "keep").containsEntry("nullable", null)
                .containsEntry("nested", Map.of("new", 2));
        assertThat(write.removed()).isEmpty();
        var completeBefore = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.COMPLETE,
                SrsReplicaRows.Image.ASSIGNMENTS, SrsReplicaRows.KeyChange.UNCHANGED, null);
        assertThat(rows.replay(Envelope.update(8, "orders", previous, patch, null), completeBefore).getFirst().after())
                .isEqualTo(write.after());
        assertFailure(() -> rows.replay(Envelope.update(8, "orders", null, patch, null), delta(null)),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> rows.replay(Envelope.update(8, "orders", null, patch, null),
                delta(new SrsReplicaRows.Predecessor(GENERATION - 1, SEQUENCE - 1, previous))),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> rows.replay(Envelope.update(8, "orders", null, patch, null),
                delta(new SrsReplicaRows.Predecessor(GENERATION, SEQUENCE - 2, previous))),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> rows.replay(Envelope.update(8, "orders", null, patch, null),
                delta(new SrsReplicaRows.Predecessor(GENERATION, SEQUENCE - 1, Map.of("order", 99)))),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
    }

    @Test
    void unknownChangesAndUnprovedImagesRefuseBeforeProducingWrites() {
        SrsReplicaRows rows = keyed("order");
        Envelope absentBefore = Envelope.update(8, "orders", null, Map.of("order", 7), null);
        assertFailure(() -> rows.replay(absentBefore, complete()), SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN);
        var stable = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.COMPLETE, SrsReplicaRows.KeyChange.UNCHANGED, null);
        assertThat(rows.replay(absentBefore, stable)).hasSize(1);
        var changed = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.COMPLETE, SrsReplicaRows.KeyChange.CHANGED, null);
        assertFailure(() -> rows.replay(absentBefore, changed), SrsReplicaRows.Reason.UPDATE_OLD_KEY_MISSING);
        assertFailure(() -> rows.replay(Envelope.delete(8, "orders", Map.of("amount", 1), null), complete()),
                SrsReplicaRows.Reason.DELETE_KEY_MISSING);
        var unknown = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.COMPLETE,
                SrsReplicaRows.Image.UNKNOWN, SrsReplicaRows.KeyChange.UNCHANGED, null);
        assertFailure(() -> rows.replay(Envelope.update(8, "orders", Map.of("order", 7), Map.of("order", 7), null), unknown),
                SrsReplicaRows.Reason.DELTA_SEMANTICS_UNPROVEN);
        assertFailure(() -> rows.replay(absentBefore.withRemoved(Set.of("old")), stable),
                SrsReplicaRows.Reason.DELTA_SEMANTICS_UNPROVEN);
    }

    @Test
    void keylessChangesRequireBothCompleteImagesAndPreserveTheEventWhenKeysMatch() {
        SrsReplicaRows rows = new SrsReplicaRows(TARGET, List.of(), ID, PRESERVED);
        Envelope same = Envelope.update(1, "orders", Map.of("n", 1), Map.of("n", 1L), null);
        assertThat(rows.replay(same, complete())).hasSize(1);
        Envelope moved = Envelope.update(1, "orders", Map.of("n", 1), Map.of("n", 2), null);
        assertThat(rows.replay(moved, complete())).extracting(Envelope::op).containsExactly(Op.DELETE, Op.INSERT);
        var missing = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.COMPLETE, SrsReplicaRows.KeyChange.UNKNOWN, null);
        assertFailure(() -> rows.replay(same, missing), SrsReplicaRows.Reason.KEYLESS_BEFORE_INCOMPLETE);
    }

    @Test
    void projectionCollisionAndUnsupportedValuesAreExplicitFailures() {
        SrsReplicaRows rows = keyed("order");
        assertFailure(() -> rows.snapshot(Envelope.read(1, "orders", Map.of("order", 7, PRESERVED, 2), null)),
                SrsReplicaRows.Reason.FIELD_COLLISION);
        assertFailure(() -> rows.snapshot(Envelope.read(1, "orders", Map.of("order", new Object()), null)),
                SrsReplicaRows.Reason.VALUE_UNSUPPORTED);
        assertFailure(() -> rows.replay(Envelope.ddl(1, "orders", Map.of()), complete()),
                SrsReplicaRows.Reason.EVENT_UNSUPPORTED);
    }

    @Test
    void sparseNativeIdentityUpdatesCarryOnlyAttestedAssignmentsAndRemovals() {
        var rows = keyed(ID);
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("name"), List.of("obsolete"));
        var event = Envelope.update(1, "orders", Map.of(ID, 7),
                Map.of(ID, 7, "name", "new", "unattested", "later"), null);
        var write = rows.replayDelta(event, delta, true);
        assertThat(write.op()).isEqualTo(Op.UPDATE);
        assertThat(write.before()).containsExactlyEntriesOf(Map.of(ID, 7));
        assertThat(write.after()).containsExactlyInAnyOrderEntriesOf(Map.of(ID, 7, "name", "new"));
        assertThat(write.removed()).containsExactly("obsolete");
        assertFailure(() -> rows.replayDelta(event, delta, false), SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> rows.replayDelta(Envelope.update(1, "orders", Map.of(ID, 7), Map.of(ID, 7), null),
                delta, true), SrsReplicaRows.Reason.UPDATE_AFTER_INCOMPLETE);
        assertFailure(() -> rows.replayDelta(Envelope.insert(1, "orders", event.after(), null), delta, true),
                SrsReplicaRows.Reason.DELTA_SEMANTICS_UNPROVEN);
        assertThat(rows.acceptsDelta(null)).isFalse();
        assertThat(rows.acceptsDelta(new io.tapstate.core.event.RowDelta("another", List.of("name"), List.of())))
                .isFalse();
        assertThat(rows.acceptsDelta(new io.tapstate.core.event.RowDelta(ID, List.of("name"), List.of(), true)))
                .isFalse();
    }

    @Test
    void aSelectedDeltaCannotUseAnotherRowsPredecessorOrAnOccupiedNewKey() {
        var rows = keyed("order");
        var source = Map.<String, Object>of(ID, 4, "order", 7, "name", "kept");
        var predecessor = rows.snapshot(Envelope.read(1, "orders", source, null)).after();
        var event = Envelope.update(2, "orders", Map.of(ID, 4, "order", 7), Map.of(ID, 4, "order", 8), null);
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("order"), List.of());
        var keys = rows.selectedDeltaKeys(event, delta);
        assertFailure(() -> rows.replaySelectedDelta(event, delta, keys, predecessor, true, GENERATION, SEQUENCE),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        var otherSource = Map.<String, Object>of(ID, 99, "order", 7, "name", "other");
        var other = rows.snapshot(Envelope.read(1, "orders", otherSource, null)).after();
        assertFailure(() -> rows.replaySelectedDelta(event, delta, keys, other, false, GENERATION, SEQUENCE),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        var wrongKey = new SrsReplicaRows.SelectedDeltaKeys(keys.previous(), keys.previous());
        assertFailure(() -> rows.replaySelectedDelta(event, delta, wrongKey, predecessor, false, GENERATION, SEQUENCE),
                SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN);
        assertThat(rows.lookupField(ID + ".nested")).isEqualTo(PRESERVED + ".nested");
        assertThat(rows.acceptsSelectedDelta(event, null)).isFalse();
        assertThat(rows.acceptsSelectedDelta(event, new io.tapstate.core.event.RowDelta(ID, List.of("order"), List.of(), true)))
                .isFalse();
        assertThat(rows.acceptsSelectedDelta(Envelope.insert(1, "orders", source, null), delta)).isFalse();
    }

    @Test
    void completePreimagesConstrainSparseReconstructionToOneStableSourceIdentity() {
        var before = Map.<String, Object>of(ID, 7, "profile", Map.of("name", "old", "keep", 3), "obsolete", true);
        var event = Envelope.update(2, "orders", before, Map.of(ID, 7, "profile.name", "new"), null);
        var delta = new io.tapstate.core.event.RowDelta(ID, List.of("profile.name"), List.of("obsolete"));
        assertThat(SrsReplicaRows.afterDelta(event, delta, true)).containsExactlyInAnyOrderEntriesOf(
                Map.of(ID, 7, "profile", Map.of("name", "new", "keep", 3)));
        assertFailure(() -> SrsReplicaRows.afterDelta(event, delta, false), SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> SrsReplicaRows.afterDelta(Envelope.insert(2, "orders", event.after(), null), delta, true),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> SrsReplicaRows.afterDelta(Envelope.update(2, "orders", Map.of(ID, 7), event.after(), null), delta, true),
                SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
        assertFailure(() -> SrsReplicaRows.afterDelta(Envelope.update(2, "orders", before,
                Map.of(ID, 8, "profile.name", "new"), null), delta, true), SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE);
    }

    @Test
    void completePredecessorEvidencePreservesUnassignedColumnsButCannotConcealAKeyMove() {
        var rows = keyed("order");
        var before = Map.<String, Object>of(ID, "source-row", "order", 7, "keep", true);
        var event = Envelope.update(1, "orders", before, Map.of("order", 7, "name", "new"), null);
        var assignments = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.COMPLETE,
                SrsReplicaRows.Image.ASSIGNMENTS, SrsReplicaRows.KeyChange.UNCHANGED, null);
        var writes = rows.replay(event, assignments);
        var previous = rows.snapshot(Envelope.read(0, "orders", before, null)).after();
        assertThat(writes).singleElement().satisfies(write -> assertThat(rows.restore(rows.applyPatch(previous, write)))
                .containsExactlyInAnyOrderEntriesOf(Map.of(ID, "source-row", "order", 7, "keep", true, "name", "new")));
        var contradictory = Envelope.update(1, "orders", before, Map.of("order", 8), null);
        var complete = new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.COMPLETE,
                SrsReplicaRows.Image.COMPLETE, SrsReplicaRows.KeyChange.UNCHANGED, null);
        assertFailure(() -> rows.replay(contradictory, complete), SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN);
        assertThat(rows.replay(Envelope.update(1, "orders", before, Map.of("name", "new"), null), assignments))
                .isEqualTo(writes);
        var removedIdentity = rows.replay(Envelope.update(1, "orders", before, Map.of("order", 7), null), complete);
        assertThat(removedIdentity).singleElement().satisfies(write -> {
            assertThat(write.removed()).isEmpty();
            assertThat(rows.restore(rows.applyPatch(previous, write))).isEqualTo(before);
        });
    }

    private static SrsReplicaRows keyed(String key) {
        return new SrsReplicaRows(TARGET, List.of(key), ID, PRESERVED);
    }

    private static SrsReplicaRows.Evidence complete() {
        return SrsReplicaRows.Evidence.complete(GENERATION, SEQUENCE);
    }

    private static SrsReplicaRows.Evidence delta(SrsReplicaRows.Predecessor predecessor) {
        return new SrsReplicaRows.Evidence(GENERATION, SEQUENCE, SrsReplicaRows.Image.UNKNOWN,
                SrsReplicaRows.Image.ASSIGNMENTS, SrsReplicaRows.KeyChange.UNCHANGED, predecessor);
    }

    private static Map<String, Object> ordered(String first, Object one, String second, Object two) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(first, one);
        result.put(second, two);
        return result;
    }

    private static void assertFailure(Runnable run, SrsReplicaRows.Reason reason) {
        assertThatThrownBy(run::run).isInstanceOfSatisfying(SrsReplicaRows.Failure.class,
                failure -> assertThat(failure.reason()).isEqualTo(reason));
    }
}
