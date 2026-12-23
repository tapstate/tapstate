package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.runtime.srs.SrsReplicaRows.Evidence;
import io.tapstate.runtime.srs.SrsReplicaRows.Reason;
import io.tapstate.runtime.srs.SrsReplicaRows.SelectedDeltaKeys;
import io.tapstate.runtime.srs.SrsReplicaTableRun.ReplayEvent;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** A single bounded projection under the original writer, generation, key version and ACK. */
public final class SrsReplicaBatch {
    private record Change(ReplayEvent event, Envelope row, Evidence evidence, SelectedDeltaKeys keys) { }

    private final SrsReplicaControlStore store;
    private final SrsReplicaControl current;
    private final SrsReplicaRows rows;
    private final Map<Bytes, Object> requested = new LinkedHashMap<>();
    private final Map<Bytes, Map<String, Object>> present = new HashMap<>();
    private final Map<Bytes, Long> scanDeletes = new HashMap<>();
    private final SrsLogStore log;
    private long lookAhead;
    private boolean fullRows;

    public SrsReplicaBatch(SrsReplicaControlStore store, SrsReplicaControl current, SrsReplicaRows rows,
            SrsLogStore log) {
        this.log = log;
        this.store = store;
        this.current = current;
        this.rows = rows;
    }

    public List<List<Envelope>> project(List<ReplayEvent> events, Function<ReplayEvent, Evidence> evidence) {
        var changes = new ArrayList<Change>(events.size());
        for (var event : events) {
            try {
                changes.add(prepare(event, evidence.apply(event)));
            } catch (SrsReplicaRows.Failure invalid) {
                throw invalid.diagnostic(current.id(), event.sequence());
            }
        }
        if (!requested.isEmpty()) {
            var ids = new ArrayList<>(requested.values());
            if (fullRows) {
                for (var row : store.precedingRows(current, ids)) present.put(key(row.get(rows.identityField())), row);
            } else {
                for (var id : store.precedingKeys(current, ids)) present.put(key(id), Map.of());
            }
        }
        lookAhead = current.nextSequence() + events.size();
        var result = new ArrayList<List<Envelope>>(events.size());
        for (var change : changes) {
            try {
                var writes = project(change);
                if (!requested.isEmpty()) writes.forEach(this::advance);
                result.add(writes);
            } catch (SrsReplicaRows.Failure invalid) {
                throw invalid.diagnostic(current.id(), change.event().sequence());
            }
        }
        return result;
    }

    private Change prepare(ReplayEvent event, Evidence evidence) {
        var item = event.item();
        var row = new Envelope(item.op(), item.ts(), current.id().table(), item.before(), item.after(), null);
        if (row.op() != Op.UPDATE || rows.keyFields().isEmpty()) {
            if (row.op() == Op.DELETE && current.phase() == SrsReplicaControl.Phase.CATCHING_UP
                    && event.sequence() <= current.catchUpThrough()) {
                scanDeletes.put(key(rows.identity(row.before(), Reason.DELETE_KEY_MISSING)), event.sequence());
            }
            return new Change(event, row, evidence, null);
        }
        var delta = item.rowDelta();
        SelectedDeltaKeys keys;
        if (rows.acceptsDelta(delta)) {
            var id = rows.identity(row.after(), Reason.UPDATE_KEY_UNPROVEN);
            keys = new SelectedDeltaKeys(id, id);
        } else if (rows.acceptsSelectedDelta(row, delta)) {
            keys = rows.selectedDeltaKeys(row, delta);
            fullRows = true;
        } else {
            keys = rows.updateKeys(row, evidence);
        }
        requested.put(key(keys.previous()), keys.previous());
        if (keys.moved()) {
            requested.put(key(keys.next()), keys.next());
            fullRows = true;
        }
        return new Change(event, row, evidence, keys);
    }

    private List<Envelope> project(Change change) {
        var row = change.row();
        var keys = change.keys();
        var evidence = change.evidence();
        if (keys == null) return rows.replay(row, evidence);
        var previous = key(keys.previous());
        var stored = present.get(previous);
        var destination = present.get(key(keys.next()));
        boolean occupied = destination != null;
        var delta = change.event().item().rowDelta();
        // A scan can already contain the post-move row. Require the complete attested image,
        // including the original source identity, rather than treating any occupied key as success.
        if (stored == null && occupied && keys.moved() && delta != null && delta.completeImages()
                && current.phase() == SrsReplicaControl.Phase.CATCHING_UP && evidence.sequence() <= current.catchUpThrough()
                && rows.restore(destination).equals(row.after())) {
            return List.of();
        }
        if (stored == null && !keys.moved() && deletedDuringScan(previous, evidence.sequence())) {
            return List.of();
        }
        if (rows.acceptsDelta(delta)) return List.of(rows.replayDelta(row, delta, stored != null));
        if (rows.acceptsSelectedDelta(row, delta)) {
            return rows.replaySelectedDelta(row, delta, keys, stored, occupied, current.generation(), evidence.sequence());
        }
        if (stored == null || keys.moved() && occupied) throw rows.failure(Reason.PREDECESSOR_UNAVAILABLE);
        if (keys.moved()) {
            evidence = new Evidence(current.generation(), evidence.sequence(), evidence.before(), evidence.after(),
                    evidence.keyChange(), new SrsReplicaRows.Predecessor(current.generation(), evidence.sequence() - 1,
                            rows.restore(stored)));
        }
        return rows.replay(row, evidence);
    }

    // The snapshot can observe a deletion after the replay anchor. Only an unpublished scan
    // can use this proof. Never move the reader or its ACK to the future deletion.
    private boolean deletedDuringScan(Bytes missing, long sequence) {
        if (current.phase() != SrsReplicaControl.Phase.CATCHING_UP || sequence >= current.catchUpThrough()) return false;
        String ring = SrsRingbuffer.ringName(current.replayAnchor().model().miningChainId(), current.id().table());
        while (scanDeletes.getOrDefault(missing, -1L) <= sequence && lookAhead <= current.catchUpThrough()) {
            int count = (int) Math.min(128, current.catchUpThrough() - lookAhead + 1);
            var page = log.readBatch(ring, lookAhead, count);
            if (lookAhead <= page.bounds().trimmedThrough()) {
                throw new TapstateException(CaptureError.SRS_RESUME_WINDOW_EXPIRED, Map.of("ring", ring,
                        "sequence", lookAhead, "trimmedThrough", page.bounds().trimmedThrough()), null);
            }
            for (int i = 0; i < count; i++, lookAhead++) {
                var item = page.records().get(lookAhead);
                if (item == null || item.epoch() < 1) {
                    throw new TapstateException(CaptureError.RECOVERY_LOG_GAP, Map.of("ring", ring,
                            "sequence", lookAhead, "reason", "missing scan replay evidence"), null);
                }
                if (item.op() == Op.DELETE) {
                    var deleted = key(rows.identity(item.before(), Reason.DELETE_KEY_MISSING));
                    if (requested.containsKey(deleted)) scanDeletes.put(deleted, lookAhead);
                }
            }
        }
        return scanDeletes.getOrDefault(missing, -1L) > sequence;
    }

    private void advance(Envelope write) {
        String identity = rows.identityField();
        if (write.op() == Op.DELETE) {
            present.remove(key(write.before().get(identity)));
        } else {
            var id = key(write.after().get(identity));
            if (write.op() == Op.UPDATE) {
                if (fullRows) present.put(id, rows.applyPatch(present.get(id), write));
            } else {
                present.put(id, write.after());
            }
        }
    }

    static Bytes key(Object id) {
        return new Bytes((byte) 0, RowKeyV1.encode(Collections.singletonMap("key", id)));
    }
}
