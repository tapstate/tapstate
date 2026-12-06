package io.tapstate.app;

import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.runtime.srs.SrsRingbuffer;
import io.tapstate.spi.store.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Inspects the old source and writer records before a new source or writer run replaces them. */
final class KeyMoveRecovery {
    private KeyMoveRecovery() {}

    static boolean retire(PipelineKeyMoveWindows windows, PipelineKeyMoveWindows.Window window,
            SrsStoreViews views, Runnable active) {
        return retire(windows, window, views, active, true);
    }

    // The original live reader already owns the stream. Polling its writer receipts must not rescan its backlog.
    static boolean retireLive(PipelineKeyMoveWindows windows, PipelineKeyMoveWindows.Window window,
            SrsStoreViews views, Runnable active) {
        return retire(windows, window, views, active, false);
    }

    private static boolean retire(PipelineKeyMoveWindows windows, PipelineKeyMoveWindows.Window window,
            SrsStoreViews views, Runnable active, boolean recovering) {
        var scope = window.scope();
        var cache = new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation());
        var resumable = new HashMap<PipelineKeyMoveWindows.Stream, SourceOrder>();
        var settled = new HashMap<PipelineKeyMoveWindows.Stream, SourceOrder>();
        active.run();
        for (var stream : window.ranges().keySet()) {
            if (stream.privateCapture() != null) {
                var context = new DirectChannelContext(scope, stream.chain(), stream.source(), stream.privateCapture());
                var state = views.directChannels(cache, active).load(context);
                var writers = state.writerRun();
                if (state.resumeOverride() != null || state.cursor().sinkAcked() == null || writers == null
                        || !original(window, writers.commandFence())) return false;
                resumable.put(stream, state.cursor().sinkAcked().order());
                recordSettled(settled, stream, writers.accounting());
            } else {
                var stores = views.srs(cache, active);
                var context = new SrsConsumerContext(new SrsConsumerKey(stream.chain(), scope.pipelineId(),
                        stream.source()), scope.stateGeneration());
                var progress = stores.consumers().progress(context);
                if (progress.isEmpty() || progress.get().writerRun() == null) return false;
                var writers = progress.get().writerRun();
                if (!original(window, writers.commandFence()) || writers.membershipRevision() != progress.get().membershipRevision()) return false;
                var chain = stores.chains().load(stream.chain());
                if (chain.isEmpty() || chain.get().resumeOverride() != null || chain.get().checkpoint() == null) return false;
                var table = chain.get().checkpoint().tables().get(stream.table());
                var consumer = progress.get().ringDoneThrough().get(stream.table());
                var confirmed = progress.get().cursor().sinkAckedByTable().get(stream.table());
                if (table == null || consumer == null || confirmed == null) return false;
                var order = confirmed.order();
                // The reader resumes at the greater of the physical floor and this original confirmation.
                // A larger bare floor has no capture generation and cannot establish a safe restart here.
                if (order == null || order.seq() < consumer || order.seq() > table.sequence()
                        || order.epoch() != table.model().captureEpoch()) return false;
                resumable.put(stream, order);
                recordSettled(settled, stream, writers.withSnapshotEpoch(null));
                if (recovering) {
                    var range = window.ranges().get(stream);
                    if (!range.coveredBy(order) || !range.coveredBy(settled.get(stream))) return false;
                    var ring = SrsRingbuffer.ringName(stream.chain(), stream.table());
                    if (!replayable(stores.log(), ring, confirmed, table.sequence(), active)) return false;
                }
            }
        }
        active.run();
        return windows.retire(window, resumable, settled);
    }

    /** Scan each retained suffix only once, against one fixed checkpoint per shared chain. */
    static Runnable requireStoppedLogs(SrsStores stores, java.util.Collection<SrsConsumerProgress> consumers,
            Runnable active, java.util.function.BiConsumer<String, String> verifySource) {
        var checkpoints = new HashMap<String, SrsCaptureCheckpoint>();
        for (var consumer : consumers) {
            active.run();
            String chain = consumer.context().key().miningChainId();
            var checkpoint = checkpoints.computeIfAbsent(chain, id -> stoppedCheckpoint(stores, id));
            for (var entry : consumer.cursor().sinkAckedByTable().entrySet()) {
                String table = entry.getKey();
                var end = checkpoint.tables().get(table);
                var confirmed = entry.getValue();
                if (end == null || !chain.equals(end.model().miningChainId())
                        || confirmed.order().epoch() != end.model().captureEpoch()
                        || confirmed.order().seq() > end.sequence()) throw ThreeLayerStorePort.refused();
                if (confirmed.order().seq() == SourceOrder.SNAPSHOT_SEQ) {
                    var pin = consumer.snapshot();
                    if (pin == null || !end.model().equals(pin.models().get(table))
                            || !pin.sourcePosition().equals(confirmed.token())) throw ThreeLayerStorePort.refused();
                }
                var ring = SrsRingbuffer.ringName(chain, table);
                if (!replayable(stores.log(), ring, confirmed, end.sequence(), active)) {
                    throw PipelineKeyMoveWindows.unresolved(consumer.context().key().pipelineId());
                }
            }
        }
        Runnable requireRetained = () -> {
            // Keep the end of the verified suffix fixed even when this chain serves other pipelines.
            var checked = new java.util.HashSet<String>();
            for (var consumer : consumers) {
                var key = consumer.context().key();
                if (checked.add(key.miningChainId())) {
                    verifySource.accept(key.sourceId(), checkpoints.get(key.miningChainId()).position().token());
                }
            }
            requireRetainedLogs(stores, consumers, checkpoints, active);
        };
        requireRetained.run();
        return requireRetained;
    }

    private static void requireRetainedLogs(SrsStores stores, java.util.Collection<SrsConsumerProgress> consumers,
            Map<String, SrsCaptureCheckpoint> checkpoints, Runnable active) {
        // Retention runs independently of the stopped pipeline. An earlier ring may have lost
        // its unread prefix while we scanned another table. Do not chase newly arriving rows.
        var latest = new HashMap<String, SrsCaptureCheckpoint>();
        for (var consumer : consumers) {
            active.run();
            var key = consumer.context().key();
            var chain = key.miningChainId();
            var original = checkpoints.get(chain);
            var current = latest.computeIfAbsent(chain, id -> stoppedCheckpoint(stores, id));
            var before = original.position().order();
            var now = current.position().order();
            if (before.epoch() != now.epoch() || now.seq() < before.seq()
                    || now.equals(before) && !current.position().equals(original.position())) {
                throw ThreeLayerStorePort.refused();
            }
            for (var entry : consumer.cursor().sinkAckedByTable().entrySet()) {
                active.run();
                var table = entry.getKey();
                var end = original.tables().get(table);
                var head = current.tables().get(table);
                var bounds = stores.log().bounds(SrsRingbuffer.ringName(chain, table));
                if (head == null || !end.model().equals(head.model()) || head.sequence() < end.sequence()
                        || bounds.largestSequence() < end.sequence()
                        || bounds.trimmedThrough() > confirmedFloor(entry.getValue().order())) {
                    throw PipelineKeyMoveWindows.unresolved(key.pipelineId());
                }
            }
        }
    }

    private static SrsCaptureCheckpoint stoppedCheckpoint(SrsStores stores, String chain) {
        var source = stores.chains().load(chain).orElseThrow(ThreeLayerStorePort::refused);
        var checkpoint = source.checkpoint();
        // Opening a serving epoch retains the prior checkpoint until the new reader publishes its own.
        if (!chain.equals(source.miningChainId()) || source.resumeOverride() != null || checkpoint == null
                || source.epoch() != checkpoint.position().order().epoch()
                || checkpoint.position().token().isBlank()) throw ThreeLayerStorePort.refused();
        return checkpoint;
    }

    private static long confirmedFloor(SourceOrder order) {
        return order.seq() == SourceOrder.SNAPSHOT_SEQ ? -1L : order.seq();
    }

    // Both ends have already been tied to the same capture epoch. A checkpoint only proves the
    // high-water mark. Check the original confirmation when retained, then every unread sequence
    // up to that fixed checkpoint. New arrivals do not extend this scan.
    private static boolean replayable(SrsLogStore log, String ring, ChainPosition confirmed, long through,
            Runnable active) {
        var order = confirmed.order();
        // A pinned snapshot precedes ring sequence zero. Its token belongs to the snapshot, not a log entry.
        long floor = confirmedFloor(order);
        long first = Math.max(0L, floor);
        if (through == -1L) return floor == -1L && log.bounds(ring).trimmedThrough() == -1L;
        while (first <= through) {
            active.run();
            int size = (int) Math.min(256L, through - first + 1);
            var batch = log.readBatch(ring, first, size);
            var bounds = batch.bounds();
            if (bounds.trimmedThrough() > floor || bounds.largestSequence() < through) return false;
            for (long seq = first; seq < first + size; seq++) {
                if (seq == bounds.trimmedThrough()) continue;
                var record = batch.records().get(seq);
                if (record == null || record.epoch() != order.epoch()) return false;
                if (seq == order.seq() && !Objects.equals(confirmed.token(), record.srcToken())) return false;
            }
            first += size;
        }
        return true;
    }

    private static boolean original(PipelineKeyMoveWindows.Window window, WorkloadClaimFence claim) {
        return window.activation().equals(new ExecutionFence(window.scope(), claim).operatorExecutionKey());
    }

    private static void recordSettled(Map<PipelineKeyMoveWindows.Stream, SourceOrder> settled,
            PipelineKeyMoveWindows.Stream stream, WriterRun run) {
        WriterFrontier.landed(run, stream.table()).ifPresent(floor -> settled.put(stream, floor.durableThrough()));
    }
}
