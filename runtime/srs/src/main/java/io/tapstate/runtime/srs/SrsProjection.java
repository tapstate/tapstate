package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.RowDelta;
import io.tapstate.spi.store.IoError;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.SourceOrder;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;

/**
 * Projects a cdc change out of the per-table change ring into the transform-facing envelope currency.
 * This is the one place a cdc change's position and order enter that currency: the item's opaque position
 * token and the ring's sequence within the running generation become the one spot the envelope covers, on
 * the stream it was read from. The transform chain carries that through and the sink acks it back, so the
 * durable source-read frontier never passes an unacked change.
 *
 * <p>The two are separate answers to separate questions and are stamped together here so that they always
 * belong to the same change. The token is a connector value the engine never parses — only equality is
 * defined on it — so it can resume a read but can never say which of two changes came first. The order is
 * the engine's own and is what every stateful node compares. The sequence comes from the reader rather
 * than the item because the ring assigns it on append and keeps it.
 *
 * <p>The stream name is injected, not read from the item — the ring is per-table, so the item does not
 * carry one; the reader is bound to a source vertex that knows the logical stream it feeds. Schema stays
 * null in the lean tier: the item points at schema history by version rather than repeating it inline.
 * Snapshot reads never reach here (they bypass the ring), so a projected event always has a position.
 */
final class SrsProjection {

    private SrsProjection() {
    }

    /**
     * The envelope for one ring item on the stream {@code src}, carrying the item's source position and
     * the {@code order} the engine assigns it.
     */
    static Envelope toEnvelope(SrsItem item, String src, SourceOrder order) {
        return new Envelope(item.op(), item.ts(), src, item.before(), item.after(), null,
                Map.of(src, new ChainPosition(order, item.srcPos() == null ? null : item.srcPos().token())));
    }

    static Envelope nestUpdate(Envelope row, RowDelta delta, SrsSourceProcessor.NestInput input) {
        try {
            if (delta.completeImages()) return row;
            var after = SrsReplicaRows.afterDelta(row, delta, input.preImage());
            return new Envelope(row.op(), row.ts(), row.src(), row.before(), after, row.schema(), row.positions());
        } catch (SrsReplicaRows.Failure failure) {
            var code = switch (failure.reason()) {
                case PREDECESSOR_UNAVAILABLE -> IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE;
                case UPDATE_AFTER_INCOMPLETE -> IoError.SRS_REPLICA_UPDATE_AFTER_INCOMPLETE;
                default -> IoError.SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN;
            };
            throw new TapstateException(code, Map.of("source", input.source(), "table", input.table(),
                    "sequence", row.position().order().seq(), "fields", String.join(", ", failure.fields())), failure);
        }
    }

    static Envelope copyWithVerifiedRemovals(Envelope row, String writeKey) {
        var delta = row.rowDelta();
        if (delta == null || row.op() != Op.UPDATE || !delta.stableKey().equals(writeKey)
                || delta.removals().isEmpty() || row.after() == null || row.after().get(writeKey) == null
                || !row.after().keySet().containsAll(delta.assignments())) return row;
        var key = row.after().get(writeKey);
        var after = new LinkedHashMap<String, Object>();
        after.put(writeKey, key);
        for (String field : delta.assignments()) after.put(field, row.after().get(field));
        return new Envelope(row.op(), row.ts(), row.src(), Map.of(writeKey, key), after,
                row.schema(), row.positions(), new LinkedHashSet<>(delta.removals()));
    }
}
