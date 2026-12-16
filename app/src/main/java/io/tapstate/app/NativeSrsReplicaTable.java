package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.runtime.srs.CaptureError;
import io.tapstate.runtime.srs.RowKeyV1;
import io.tapstate.runtime.srs.SrsEventModelVerifier;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsReplicaJob;
import io.tapstate.runtime.srs.SrsReplicaRows;
import io.tapstate.runtime.srs.SrsReplicaTableRun;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.sink.DdlPolicy;
import io.tapstate.spi.sink.OnFullLoad;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.sink.WriteMode;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsStores;
import io.tapstate.spi.store.SrsTableCheckpoint;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

/** Binds a mapped table's Jet vertex to the native capture and PDK target ports. */
final class NativeSrsReplicaTable {
    private static final Map<SrsReplicaRows.Reason, IoError> IMAGE_FAILURE_CODES = Map.of(
            SrsReplicaRows.Reason.UPDATE_KEY_UNPROVEN, IoError.SRS_REPLICA_UPDATE_KEY_UNPROVEN,
            SrsReplicaRows.Reason.UPDATE_OLD_KEY_MISSING, IoError.SRS_REPLICA_UPDATE_OLD_KEY_MISSING,
            SrsReplicaRows.Reason.DELETE_KEY_MISSING, IoError.SRS_REPLICA_DELETE_KEY_MISSING,
            SrsReplicaRows.Reason.INSERT_AFTER_INCOMPLETE, IoError.SRS_REPLICA_INSERT_AFTER_INCOMPLETE,
            SrsReplicaRows.Reason.UPDATE_AFTER_INCOMPLETE, IoError.SRS_REPLICA_UPDATE_AFTER_INCOMPLETE,
            SrsReplicaRows.Reason.DELTA_SEMANTICS_UNPROVEN, IoError.SRS_REPLICA_DELTA_SEMANTICS_UNPROVEN,
            SrsReplicaRows.Reason.PREDECESSOR_UNAVAILABLE, IoError.SRS_REPLICA_PREDECESSOR_UNAVAILABLE);

    record PhysicalTarget(TargetTable model, SrsReplicaRows rows) { }
    record ReplicaSource(String miningChain, String stream, CaptureConfig capture) { }
    record ReplicaSink(String connector, Map<String, Object> settings, Function<String, PhysicalTarget> model) { }

    /** The delayed inputs are verified against the admitted source model and current generation. */
    @FunctionalInterface
    interface ReplayEvidence {
        SrsReplicaRows.Evidence forEvent(SrsItem event, long generation, long sequence);
    }

    private final HazelcastInstance member;
    private final SrsStores srs;
    private final SrsReplicaControlStore controls;
    private final PdkCapturePort source;
    private final PdkSinkPort target;

    NativeSrsReplicaTable(HazelcastInstance member, SrsStores srs, SrsReplicaControlStore controls,
            PdkCapturePort source, PdkSinkPort target) {
        this.member = Objects.requireNonNull(member, "member");
        this.srs = Objects.requireNonNull(srs, "srs");
        this.controls = Objects.requireNonNull(controls, "controls");
        this.source = Objects.requireNonNull(source, "source");
        this.target = Objects.requireNonNull(target, "target");
    }

    SrsReplicaJob submit(Map<String, Supplier<SrsReplicaTableRun>> admittedTables) {
        return SrsReplicaJob.submit(member, admittedTables);
    }

    SrsReplicaControl beginBuild(SrsReplicaControl mapping, String owner, long keyVersion, ReplicaSource input) {
        if (mapping.phase() == SrsReplicaControl.Phase.RESERVED) {
            return controls.beginInitialBuild(mapping, owner, keyVersion, input.miningChain())
                    .orElseThrow(() -> unavailable(input));
        }
        var next = mapping.startBuild(owner, keyVersion, requireCheckpoint(mapping.id(), input));
        if (!controls.beginBuild(mapping, next)) throw unavailable(input);
        return next;
    }

    /**
     * The caller's persisted configuration admission distinguishes a first allocation from recovery.
     * Opening a recovered writer never allocates a replacement mapping.
     */
    Supplier<SrsReplicaTableRun> factory(SrsReplicaControl owned, ReplicaSource input, ReplicaSink output,
            SrsEventModelVerifier eventModels, ReplayEvidence evidence, Runnable requireExistingTarget, int batchSize) {
        return () -> {
            var held = controls.load(owned.id()).orElseThrow(() -> unavailable(input));
            if (!held.equals(owned) || held.writer() == null || held.replayAnchor() == null
                    || !input.stream().equals(held.replayAnchor().model().table())
                    || !input.miningChain().equals(held.replayAnchor().model().miningChainId())) {
                throw unavailable(input);
            }
            requireCheckpoint(held.id(), input);
            var physical = output.model().apply(held.collection());
            if (!held.collection().equals(physical.model().name())) throw unavailable(input);
            var targets = Map.of(held.collection(), physical.model());
            if (held.phase() == SrsReplicaControl.Phase.BUILDING && held.generation() == 1) {
                target.prepare(config(output, physical.model(), OnFullLoad.APPEND, true), targets);
            } else if (held.phase() != SrsReplicaControl.Phase.CLEARING) {
                requireExistingTarget.run();
                if (!controls.targetExists(held)) throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                        Map.of("id", held.id().table(), "field", "collection"), null);
            }
            // Rebuild preparation itself performs the clear, so writer opening must follow it.
            SinkWriter sink = new DeferredWriter(() -> target.openPreparedReplica(
                    config(output, physical.model(), OnFullLoad.APPEND, false), targets));
            var ring = new SrsRingbuffer(member.getRingbuffer(SrsRingbuffer.ringName(input.miningChain(), input.stream())));
            return new SrsReplicaTableRun(controls, held, held.writer(), sink,
                    () -> source.snapshotOnly(input.capture().forStreams(List.of(input.stream()))),
                    () -> target.prepare(config(output, physical.model(), OnFullLoad.CLEAR, true), targets),
                    () -> requireCheckpoint(held.id(), input), ring, srs.log(), eventModels, row -> snapshotRow(held, physical.rows(), row),
                    (current, batch) -> replayBatch(current, input, physical.rows(), evidence, batch), batchSize);
        };
    }

    private List<List<Envelope>> replayBatch(SrsReplicaControl current, ReplicaSource input, SrsReplicaRows rows,
            ReplayEvidence evidence, List<SrsReplicaTableRun.ReplayEvent> events) {
        String identity = rows.identityField();
        var requested = events.stream().map(SrsReplicaTableRun.ReplayEvent::item)
                .filter(item -> rows.acceptsDelta(item.rowDelta()) && item.after() != null)
                .map(item -> item.after().get(identity)).filter(Objects::nonNull).distinct().toList();
        var present = new HashSet<String>();
        if (!requested.isEmpty()) {
            controls.precedingKeys(current, requested).forEach(key -> present.add(batchKey(key)));
        }
        // Selected keys use the same indexed batch read for predecessors and collision checks.
        var selected = new HashMap<Long, SrsReplicaRows.SelectedDeltaKeys>();
        var selectedIds = new LinkedHashMap<String, Object>();
        if (requested.isEmpty()) for (var event : events) {
            var item = event.item();
            if (item.rowDelta() == null) continue;
            var row = replayRow(input, item);
            if (!rows.acceptsSelectedDelta(row, item.rowDelta())) continue;
            try {
                var keys = rows.selectedDeltaKeys(row, item.rowDelta());
                selected.put(event.sequence(), keys);
                selectedIds.put(batchKey(keys.previous()), keys.previous());
                selectedIds.put(batchKey(keys.next()), keys.next());
            } catch (SrsReplicaRows.Failure invalid) {
                throw imageFailure(current.id(), event.sequence(), invalid);
            }
        }
        var preceding = new HashMap<String, Map<String, Object>>();
        if (!selectedIds.isEmpty()) {
            controls.precedingRows(current, new ArrayList<>(selectedIds.values()))
                    .forEach(row -> preceding.put(batchKey(row.get(identity)), row));
        }
        var resolved = new ArrayList<List<Envelope>>(events.size());
        for (var event : events) {
            var item = event.item();
            var row = replayRow(input, item);
            try {
                if (rows.acceptsDelta(item.rowDelta())) {
                    Object key = item.after() == null ? null : item.after().get(identity);
                    resolved.add(List.of(rows.replayDelta(row, item.rowDelta(), key != null && present.contains(batchKey(key)))));
                    continue;
                }
                var keys = selected.get(event.sequence());
                var writes = keys == null
                        ? rows.replay(row, evidence.forEvent(item, current.generation(), event.sequence()))
                        : rows.replaySelectedDelta(row, item.rowDelta(), keys, preceding.get(batchKey(keys.previous())),
                                preceding.containsKey(batchKey(keys.next())), current.generation(), event.sequence());
                if (!selected.isEmpty()) {
                    for (var write : writes) {
                        if (write.op() == io.tapstate.core.event.Op.DELETE) preceding.remove(batchKey(write.before().get(identity)));
                        else preceding.put(batchKey(write.after().get(identity)), write.after());
                    }
                }
                if (!requested.isEmpty()) {
                    for (var write : writes) {
                        if (write.op() == io.tapstate.core.event.Op.DELETE) {
                            present.remove(batchKey(write.before().get(identity)));
                        } else {
                            present.add(batchKey(write.after().get(identity)));
                        }
                    }
                }
                resolved.add(writes);
            } catch (SrsReplicaRows.Failure invalid) {
                throw imageFailure(current.id(), event.sequence(), invalid);
            }
        }
        return resolved;
    }

    private static Envelope replayRow(ReplicaSource input, SrsItem item) {
        return new Envelope(item.op(), item.ts(), input.stream(), item.before(), item.after(), null);
    }

    static Envelope snapshotRow(SrsReplicaControl current, SrsReplicaRows rows, Envelope row) {
        try {
            return rows.snapshot(row);
        } catch (SrsReplicaRows.Failure invalid) {
            throw imageFailure(current.id(), current.replayAnchor().sequence(), invalid);
        }
    }

    private static TapstateException imageFailure(SrsReplicaId id, long sequence, SrsReplicaRows.Failure invalid) {
        var code = IMAGE_FAILURE_CODES.getOrDefault(invalid.reason(), IoError.SRS_REPLICA_EVENT_UNPROVEN);
        var contextName = code == IoError.SRS_REPLICA_EVENT_UNPROVEN ? "reason" : "fields";
        String context = code == IoError.SRS_REPLICA_EVENT_UNPROVEN
                ? invalid.reason().name() : String.join(", ", invalid.fields());
        return new TapstateException(code, Map.of("source", id.sourceId(), "table", id.table(),
                "sequence", sequence, contextName, context), invalid);
    }

    static boolean isImageFailure(TapstateErrorCode code) {
        return code == IoError.SRS_REPLICA_EVENT_UNPROVEN || IMAGE_FAILURE_CODES.containsValue(code);
    }

    private static String batchKey(Object id) {
        return HexFormat.of().formatHex(RowKeyV1.encode(java.util.Collections.singletonMap("key", id)));
    }

    /** Read the existing source checkpoint, including its durable per-table position, in the original binding. */
    SrsTableCheckpoint requireCheckpoint(SrsReplicaId id, ReplicaSource input) {
        var chain = srs.chains().load(input.miningChain()).orElseThrow(() -> unavailable(input));
        var checkpoint = chain.checkpoint();
        if (!id.captureBinding().equals(chain.captureId()) || !chain.servingTables().contains(input.stream())
                || checkpoint == null || checkpoint.position().order().epoch() != chain.epoch()) {
            throw unavailable(input);
        }
        SrsTableCheckpoint table = checkpoint.tables().get(input.stream());
        if (table == null || !id.scope().cacheIncarnation().equals(table.model().cacheIncarnation())
                || !input.stream().equals(table.model().table())
                || !input.miningChain().equals(table.model().miningChainId())) throw unavailable(input);
        return table;
    }

    private static SinkConfig config(ReplicaSink output, TargetTable physical, OnFullLoad mode, boolean fullLoad) {
        return new SinkConfig(output.connector(), output.settings(), WriteMode.UPSERT,
                DdlPolicy.FAIL, physical, null, mode, fullLoad);
    }

    private static TapstateException unavailable(ReplicaSource input) { return unavailable(input, null); }

    private static TapstateException unavailable(ReplicaSource input, Throwable cause) {
        return new TapstateException(CaptureError.SRS_NOT_RECOVERABLE, Map.of("chain", input.miningChain()), cause);
    }

    private static final class DeferredWriter implements SinkWriter {
        private final Supplier<SinkWriter> open;
        private SinkWriter sink;
        private boolean closed;

        private DeferredWriter(Supplier<SinkWriter> open) { this.open = open; }

        private synchronized SinkWriter target() {
            if (closed) throw new IllegalStateException("replica writer is closed");
            if (sink == null) sink = open.get();
            return sink;
        }

        @Override public java.util.concurrent.CompletionStage<io.tapstate.spi.sink.WriteResult> write(List<Envelope> rows) {
            return target().write(rows);
        }

        @Override public void close() {
            SinkWriter held;
            synchronized (this) {
                closed = true;
                held = sink;
                sink = null;
            }
            if (held != null) held.close();
        }
    }
}
