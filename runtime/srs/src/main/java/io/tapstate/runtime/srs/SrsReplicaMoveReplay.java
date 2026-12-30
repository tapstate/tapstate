package io.tapstate.runtime.srs;

import io.tapstate.core.event.Op;
import io.tapstate.runtime.srs.SrsReplicaTableRun.ReplayEvent;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.WorkloadClaimType;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** A capture restart may repeat an already applied suffix before the next source checkpoint. */
final class SrsReplicaMoveReplay {
    private final SrsReplicaControl control;
    private final SrsReplicaControlStore store;
    private final SrsReplicaRows rows;
    private final SrsLogStore log;
    private final String ring;
    private final Page replay = new Page();
    private long coveredThrough = -1;

    SrsReplicaMoveReplay(SrsReplicaControl control, SrsReplicaControlStore store, SrsReplicaRows rows, SrsLogStore log) {
        this.control = control;
        this.store = store;
        this.rows = rows;
        this.log = log;
        ring = SrsRingbuffer.ringName(control.replayAnchor().model().miningChainId(), control.id().table());
    }

    boolean covers(ReplayEvent event) {
        var item = event.item();
        long seq = event.sequence();
        if (control.phase() != SrsReplicaControl.Phase.READY || !rows.keyFields().equals(rows.sourceKey())
                || item.epoch() <= control.replayAnchor().model().captureEpoch() || item.captureFence() == null
                || item.captureFence().key().type() != WorkloadClaimType.CAPTURE
                || !control.id().captureBinding().equals(item.captureFence().key().resourceId())
                || !control.id().scope().clusterId().equals(item.captureFence().key().clusterId())) return false;
        var observed = replay.at(seq);
        if (observed == null || observed.epoch() != item.epoch() || !item.captureFence().equals(observed.captureFence())
                || !Objects.equals(observed.srcToken(), item.srcPos() == null ? null : item.srcPos().token())
                || !sameChange(observed, item.op(), item.ts(), item.schemaVer(), item.before(), item.after(), item.rowDelta()))
            return false;
        if (seq <= coveredThrough) return true;
        if (seq != control.nextSequence() || !fullKey(item.before())) return false;

        // Locate the boundary even if the preceding part was acknowledged in a different batch.
        long start = seq;
        var history = new Page();
        var tail = history.at(start - 1);
        while (tail != null && tail.epoch() == item.epoch()) {
            if (!sameRow(tail, item.before()) || !item.captureFence().equals(tail.captureFence())) return false;
            tail = history.at(--start - 1);
        }
        if (tail == null || tail.epoch() != item.epoch() - 1 || tail.captureFence() == null
                || !tail.captureFence().key().equals(item.captureFence().key())
                || !sameRow(tail, item.before()) || sameKey(tail.after(), item.before())) return false;

        // Only a contiguous run of edits to the missing physical row ending in its move is eligible.
        long end = seq;
        while (true) {
            var next = replay.at(end);
            if (!sameRow(next, item.before()) || !item.captureFence().equals(next.captureFence())
                    || next.epoch() != item.epoch()) return false;
            if (!sameKey(next.after(), item.before())) break;
            end++;
        }
        long prior = start - (end - start + 1);
        if (prior <= control.replayAnchor().sequence()) return false;
        Map<String, Object> previous = null;
        for (long at = start; at <= end; at++) {
            var old = history.at(prior++);
            var next = replay.at(at);
            if (old == null || next == null || old.epoch() != tail.epoch() || next.epoch() != item.epoch()
                    || !tail.captureFence().equals(old.captureFence()) || !item.captureFence().equals(next.captureFence())
                    || previous != null && !Objects.deepEquals(previous, next.before())
                    || old.srcToken() != null && next.srcToken() != null && !old.srcToken().equals(next.srcToken())
                    || !sameChange(old, next.op(), next.ts(), next.schemaVer(), next.before(), next.after(), next.rowDelta()))
                return false;
            previous = next.after();
        }
        var destination = rows.identity(tail.after(), SrsReplicaRows.Reason.UPDATE_AFTER_INCOMPLETE);
        var found = store.precedingRows(control, List.of(destination));
        if (found.size() != 1 || !Objects.deepEquals(rows.restore(found.getFirst()), tail.after())) return false;
        coveredThrough = end;
        return true;
    }

    private boolean sameRow(SrsLogRecord record, Map<String, Object> key) {
        return record != null && record.op() == Op.UPDATE && fullKey(record.before()) && fullKey(record.after())
                && record.before().keySet().equals(record.after().keySet()) && sameKey(record.before(), key);
    }

    private boolean fullKey(Map<String, Object> row) {
        return row != null && rows.keyFields().stream().allMatch(field -> row.get(field) != null);
    }

    private boolean sameKey(Map<String, Object> row, Map<String, Object> key) {
        return rows.keyFields().stream().allMatch(field -> Objects.deepEquals(row.get(field), key.get(field)));
    }

    private static boolean sameChange(SrsLogRecord record, Op op, long time, long schema,
            Map<String, Object> before, Map<String, Object> after, io.tapstate.core.event.RowDelta delta) {
        return record.op() == op && record.ts() == time && record.schemaVer() == schema
                && Objects.equals(record.rowDelta(), delta)
                && Objects.deepEquals(record.before(), before) && Objects.deepEquals(record.after(), after);
    }

    private final class Page {
        private SrsLogBatch batch;
        SrsLogRecord at(long sequence) {
            if (sequence < 0) return null;
            if (batch == null || !batch.records().containsKey(sequence))
                batch = log.readBatch(ring, Math.max(0, sequence - 63), 128);
            return sequence <= batch.bounds().trimmedThrough() ? null : batch.records().get(sequence);
        }
    }
}
