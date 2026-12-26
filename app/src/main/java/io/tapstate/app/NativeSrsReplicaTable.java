package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.pdk.PdkCapturePort;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.runtime.srs.CaptureError;
import io.tapstate.runtime.srs.SrsEventModelVerifier;
import io.tapstate.runtime.srs.SrsItem;
import io.tapstate.runtime.srs.SrsReplicaBatch;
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
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsStores;
import io.tapstate.spi.store.SrsTableCheckpoint;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/** Binds a mapped table's Jet vertex to the native capture and PDK target ports. */
final class NativeSrsReplicaTable {
    record PhysicalTarget(TargetTable model, SrsReplicaRows rows) { }
    record ReplicaSource(String miningChain, String stream, CaptureConfig capture) { }
    record ReplicaSink(String connector, Map<String, Object> settings, Function<String, PhysicalTarget> model) { }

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

    SrsReplicaJob submit(Map<String, Supplier<SrsReplicaTableRun>> admittedTables, Runnable requireActive) {
        return SrsReplicaJob.submit(member, admittedTables, requireActive);
    }

    SrsReplicaControl beginBuild(SrsReplicaControl mapping, String owner, long keyVersion, ReplicaSource input) {
        if (mapping.phase() == SrsReplicaControl.Phase.RESERVED) {
            return controls.beginInitialBuild(mapping, owner, keyVersion, input.miningChain())
                    .orElseThrow(SrsReplicaControlStore.InitialBuildDeferred::new);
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
            SrsEventModelVerifier eventModels, Runnable requireExistingTarget, int batchSize) {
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
            boolean fixedColumns = source.declaresFixedColumns(input.capture());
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
                    () -> requireCheckpoint(held.id(), input), ring, srs.log(), eventModels, physical.rows()::snapshot,
                    (current, batch) -> replayBatch(current, input, physical.rows(), fixedColumns, batch), batchSize);
        };
    }

    List<List<Envelope>> replayBatch(SrsReplicaControl current, ReplicaSource input, SrsReplicaRows rows,
            boolean fixedColumns, List<SrsReplicaTableRun.ReplayEvent> events) {
        var columns = new HashMap<ModelRange, Set<String>>();
        if (fixedColumns) {
            // Immutable model validity is an interval. Check both endpoints for each original
            // capture fence without issuing a model query for every row in a large batch.
            var ranges = new HashMap<ModelRange, java.util.LongSummaryStatistics>();
            for (var event : events) {
                var item = event.item();
                if (item.op() == Op.UPDATE && item.rowDelta() == null) {
                    ranges.computeIfAbsent(modelRange(current, input, item), ignored -> new java.util.LongSummaryStatistics())
                            .accept(event.sequence());
                }
            }
            String ring = SrsRingbuffer.ringName(input.miningChain(), input.stream());
            ranges.forEach((range, positions) -> {
                var model = srs.models().requireEvent(range.key(), ring, positions.getMin(), range.fence());
                if (positions.getMin() != positions.getMax()) {
                    srs.models().requireEvent(range.key(), ring, positions.getMax(), range.fence());
                }
                var names = model.table().fields().stream().map(SourceField::name).collect(java.util.stream.Collectors.toSet());
                if (names.containsAll(rows.keyFields())) columns.put(range, names);
            });
        }
        return new SrsReplicaBatch(controls, current, rows, srs.log()).project(events, event -> {
            var item = event.item();
            var fields = columns.isEmpty() || item.rowDelta() != null || item.op() != Op.UPDATE
                    ? Set.<String>of() : columns.getOrDefault(modelRange(current, input, item), Set.of());
            return NativeSrsReplicaCoordinator.evidence(item, current.generation(), event.sequence(), fields);
        });
    }

    private record ModelRange(SrsModelKey key, WorkloadClaimFence fence) { }

    private static ModelRange modelRange(SrsReplicaControl control, ReplicaSource input, SrsItem item) {
        if (item.epoch() < 1 || item.epoch() == Long.MAX_VALUE || item.schemaVer() == Long.MAX_VALUE)
            throw unavailable(input);
        return new ModelRange(new SrsModelKey(input.miningChain(), input.stream(), control.id().scope().cacheIncarnation(),
                item.epoch(), item.schemaVer()), item.captureFence());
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
