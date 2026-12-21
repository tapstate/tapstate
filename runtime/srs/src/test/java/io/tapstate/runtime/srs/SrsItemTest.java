package io.tapstate.runtime.srs;

import com.hazelcast.config.SerializationConfig;
import com.hazelcast.config.SerializerConfig;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.RowDelta;
import io.tapstate.spi.capture.SourcePosition;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SrsItemTest {

    private static final SourcePosition POS = new SourcePosition("gtid:aaa-1:100");

    @Test
    void readsConsecutiveRingItemsWithAndWithoutUpdateEvidence() throws IOException {
        var config = new SerializationConfig().addSerializerConfig(new SerializerConfig()
                .setTypeClass(SrsItem.class).setImplementation(new SrsItemSerializer()));
        var builder = new DefaultSerializationServiceBuilder();
        builder.setConfig(config);
        var service = builder.build();
        var insert = new SrsItem(POS, Op.INSERT, 1, null, Map.of("_id", 7), 0, null, 2);
        var before = Map.<String, Object>of("_id", 7, "retired", true);
        var after = new HashMap<String, Object>();
        after.put("_id", 7);
        after.put("value", null);
        var evidence = new RowDelta("_id", List.of("value"), List.of("retired"));
        var update = new SrsItem(null, Op.UPDATE, 2, before, after, 0, null, 0, evidence);
        var last = new SrsItem(POS, Op.DELETE, 3, after, null, 1, null, 2);
        var complete = new SrsItem(POS, Op.UPDATE, 2, Map.of("_id", 7, "value", 5), after, 0, null, 2,
                new RowDelta("_id", List.of("value"), List.of(), true));
        var items = List.of(insert, insert, update, complete, last);

        var out = service.createObjectDataOutput();
        for (var item : items) {
            out.writeObject(item);
        }
        var in = service.createObjectDataInput(out.toByteArray());
        for (var item : items) {
            SrsItem decoded = in.readObject();
            assertThat(decoded).isEqualTo(item);
        }
        assertThat(in.position()).isEqualTo(out.position());
    }

    @Test
    void aCompleteUpdateMustStillHaveTheAttestedImages() {
        var delta = new RowDelta("id", List.of("qty"), List.of(), true);
        var before = Map.<String, Object>of("id", 7, "qty", 9);
        for (var after : List.<Map<String, Object>>of(Map.of("id", 7), Map.of("id", 8, "qty", 5))) {
            assertThatThrownBy(() -> new SrsItem(POS, Op.UPDATE, 1, before, after, 0, null, 2, delta))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void holdsTheChangeSlotsForAnUpdate() {
        SrsItem item = new SrsItem(POS, Op.UPDATE, 1720000000000L,
                Map.of("id", 1, "name", "old"), Map.of("id", 1, "name", "new"), 3L);
        assertThat(item.srcPos()).isEqualTo(POS);
        assertThat(item.op()).isEqualTo(Op.UPDATE);
        assertThat(item.ts()).isEqualTo(1720000000000L);
        assertThat(item.before()).containsEntry("name", "old");
        assertThat(item.after()).containsEntry("name", "new");
        assertThat(item.schemaVer()).isEqualTo(3L);
    }

    @Test
    void allowsAnAbsentBeforeForAnInsert() {
        SrsItem item = new SrsItem(POS, Op.INSERT, 1L, null, Map.of("id", 1), 0L);
        assertThat(item.before()).isNull();
        assertThat(item.after()).containsEntry("id", 1);
    }

    @Test
    void allowsAnAbsentAfterForADelete() {
        SrsItem item = new SrsItem(POS, Op.DELETE, 1L, Map.of("id", 1), null, 0L);
        assertThat(item.before()).containsEntry("id", 1);
        assertThat(item.after()).isNull();
    }

    @Test
    void copiesTheRowMapsSoALaterMutationDoesNotLeakIn() {
        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);
        SrsItem item = new SrsItem(POS, Op.INSERT, 1L, null, after, 0L);
        after.put("id", 999);
        assertThat(item.after()).containsEntry("id", 1);
    }

    @Test
    void rejectsMutationOfTheReturnedRowMap() {
        SrsItem item = new SrsItem(POS, Op.INSERT, 1L, null, Map.of("id", 1), 0L);
        assertThatThrownBy(() -> item.after().put("name", "x"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void rejectsASnapshotReadOpBecauseSnapshotRowsNeverEnterTheRing() {
        // The change ring holds only cdc mutations (i/u/d/ddl); a snapshot read (op r) goes straight to
        // the sink and must never be buffered here.
        assertThatThrownBy(() -> new SrsItem(POS, Op.READ, 1L, null, Map.of("id", 1), 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void acceptsAChangeTheSourceStatedNoPositionAt() {
        // A source names one position for a run of changes -- "everything up to here has been handed
        // over" -- so only the change closing that run carries one. Requiring one on every change would
        // force the runtime to fill the others in, which says a change was read that was not; a run
        // interrupted between them would then resume past changes it never delivered. Nothing here ranks
        // by the position anyway: ordering is the ring's own sequence paired with its generation.
        SrsItem item = new SrsItem(null, Op.INSERT, 1L, null, Map.of("id", 1), 0L);

        assertThat(item.srcPos()).isNull();
    }

    @Test
    void rejectsANullOp() {
        assertThatThrownBy(() -> new SrsItem(POS, null, 1L, null, Map.of("id", 1), 0L))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void rejectsANegativeSchemaVersion() {
        assertThatThrownBy(() -> new SrsItem(POS, Op.INSERT, 1L, null, Map.of("id", 1), -1L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
