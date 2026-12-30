package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.CaptureBatch;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsTableCheckpoint;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/** One table's bounded scan and durable-log replay under an already acquired replica writer. */
public final class SrsReplicaTableRun implements AutoCloseable {
    private static final long IDLE_RECHECK_NANOS = TimeUnit.SECONDS.toNanos(2);

    public record ReplayEvent(SrsItem item, long sequence) { }

    @FunctionalInterface
    public interface ReplayBatch {
        List<List<Envelope>> project(SrsReplicaControl control, List<ReplayEvent> events);
    }

    private final SrsReplicaControlStore store;
    private final String owner;
    private final SinkWriter sink;
    private final SrsReplicaWriter writes;
    private final Supplier<CaptureBatch> snapshots;
    private final Runnable clear;
    private final Supplier<SrsTableCheckpoint> durableTarget;
    private final SrsRingbuffer ring;
    private final SrsLogStore log;
    private final SrsEventModelVerifier eventModels;
    private final UnaryOperator<Envelope> snapshotRows;
    private final ReplayBatch replayRows;
    private final int batchSize;
    private long nextControlCheck = System.nanoTime();
    private SrsReplicaControl control;
    private CaptureBatch snapshot;
    private SrsRingReader reader;
    private List<Envelope> pendingSnapshot;
    private List<List<Envelope>> pendingReplay;
    private SrsReplicaControl cleared;
    private SrsTableCheckpoint scanTarget;
    private boolean scanFinished;
    private boolean inFlight;
    private boolean closed;
    private RuntimeException scanFailure;

    /** Source and target factories are bound to the exact mapping and model in the supplied control. */
    public SrsReplicaTableRun(SrsReplicaControlStore store, SrsReplicaControl owned, String owner,
            SinkWriter sink, Supplier<CaptureBatch> snapshots, Runnable clear,
            Supplier<SrsTableCheckpoint> durableTarget, SrsRingbuffer ring, SrsLogStore log,
            SrsEventModelVerifier eventModels, UnaryOperator<Envelope> snapshotRows,
            ReplayBatch replayRows, int batchSize) {
        this.store = Objects.requireNonNull(store, "store");
        control = Objects.requireNonNull(owned, "owned");
        this.owner = Objects.requireNonNull(owner, "owner");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.snapshots = snapshots;
        this.clear = clear;
        this.durableTarget = durableTarget;
        this.ring = Objects.requireNonNull(ring, "ring");
        this.log = Objects.requireNonNull(log, "log");
        this.eventModels = Objects.requireNonNull(eventModels, "eventModels");
        this.snapshotRows = Objects.requireNonNull(snapshotRows, "snapshotRows");
        this.replayRows = Objects.requireNonNull(replayRows, "replayRows");
        if (batchSize < 1) throw new IllegalArgumentException("replica batch size must be positive");
        this.batchSize = batchSize;
        if (!owner.equals(owned.writer()) || owned.phase() == SrsReplicaControl.Phase.RESERVED
                || !ring.name().equals(SrsRingbuffer.ringName(owned.replayAnchor().model().miningChainId(),
                        owned.replayAnchor().model().table()))) throw fenced();
        writes = new SrsReplicaWriter(store, sink, owner);
    }

    public synchronized SrsReplicaControl control() {
        return control;
    }

    synchronized boolean hasCompletedOperation() {
        return cleared != null || writes.hasCompletedWrite();
    }

    /** Settle only the retained local completion, without polling or sending another batch. */
    synchronized CompletionStage<SrsReplicaControl> acknowledgeCompletedOperation() {
        if (closed || inFlight || !hasCompletedOperation()) throw new IllegalStateException("no completed replica operation to acknowledge");
        reload();
        if (!hasCompletedOperation()) return CompletableFuture.completedFuture(control);
        if (cleared != null) {
            clearOriginal();
            return CompletableFuture.completedFuture(control);
        }
        CompletionStage<SrsReplicaControl> result = pendingSnapshot != null ? scan() : replay();
        inFlight = true;
        return result.whenComplete((next, failure) -> {
            synchronized (SrsReplicaTableRun.this) {
                if (failure == null) control = next;
                inFlight = false;
            }
        });
    }

    // Only an empty replay can defer the next remote fence check. A new event always enters pump
    // through reload, and pause, handoff and close independently verify the original writer.
    synchronized boolean idle(long now, Runnable requireActive) {
        if (control.phase() != SrsReplicaControl.Phase.READY || control.pendingWrite() != null
                || now - nextControlCheck >= 0) return false;
        requireActive.run();
        return ring.tailSequence() < control.nextSequence();
    }

    /** Executes one bounded table batch. A caller waits for completion before invoking another pump. */
    public synchronized CompletionStage<SrsReplicaControl> pump() {
        if (closed || inFlight) throw new IllegalStateException("replica run is closed or has an outstanding batch");
        if (scanFailure != null) throw scanFailure;
        nextControlCheck = System.nanoTime();
        reload();
        if (control.phase() == SrsReplicaControl.Phase.CLEARING) clearOriginal();
        CompletionStage<SrsReplicaControl> result = control.phase() == SrsReplicaControl.Phase.BUILDING
                ? scan() : replay();
        inFlight = true;
        return result.whenComplete((next, failure) -> {
            synchronized (SrsReplicaTableRun.this) {
                if (failure == null) control = next;
                inFlight = false;
            }
        });
    }

    /** The owner has stopped pumping and all of this run's PDK calls have completed. */
    public synchronized SrsReplicaControl handoff(String successor) {
        return relinquish(Objects.requireNonNull(successor, "successor"));
    }

    /** Pause only this table's writer before a separately authorized new generation may acquire it. */
    synchronized SrsReplicaControl pause() {
        return relinquish(null);
    }

    private SrsReplicaControl relinquish(String successor) {
        if (closed || inFlight || pendingSnapshot != null || pendingReplay != null) {
            throw new IllegalStateException("replica handoff requires a drained run");
        }
        reload();
        var transferred = successor == null ? control.release(owner)
                : control.transfer(owner, successor, control.acknowledgedThrough());
        commit(transferred);
        closed = true;
        closeResources();
        return control;
    }

    private CompletionStage<SrsReplicaControl> scan() {
        if (scanFinished) return finishScan();
        if (snapshot == null) snapshot = Objects.requireNonNull(snapshots, "snapshot factory").get();
        if (pendingSnapshot == null) {
            var rows = new ArrayList<Envelope>(batchSize);
            try {
                while (rows.size() < batchSize && snapshot.hasNext()) {
                    Envelope row = snapshot.next();
                    if (row.op() != Op.READ || !row.src().equals(control.replayAnchor().model().table())) throw unavailable();
                    rows.add(Objects.requireNonNull(snapshotRows.apply(row), "mapped snapshot row"));
                }
            } catch (RuntimeException failure) {
                scanFailure = failure instanceof SrsReplicaRows.Failure invalid
                        ? invalid.diagnostic(control.id(), control.replayAnchor().sequence()) : failure;
                throw scanFailure;
            }
            pendingSnapshot = List.copyOf(rows);
        }
        if (pendingSnapshot.isEmpty()) {
            snapshot.close();
            snapshot = null;
            pendingSnapshot = null;
            scanFinished = true;
            return finishScan();
        }
        return writes.snapshot(control, pendingSnapshot).thenApply(next -> {
            synchronized (this) {
                control = next;
                pendingSnapshot = null;
                return next;
            }
        });
    }

    private CompletionStage<SrsReplicaControl> finishScan() {
        if (scanTarget == null) scanTarget = Objects.requireNonNull(durableTarget, "durable target").get();
        commit(control.finishScan(owner, scanTarget));
        return CompletableFuture.completedFuture(publishIfCaughtUp());
    }

    private CompletionStage<SrsReplicaControl> replay() {
        if (pendingReplay == null) {
            if (control.pendingWrite() != null) throw unavailable();
            if (reader == null) {
                var model = control.replayAnchor().model();
                String name = SrsRingbuffer.ringName(model.miningChainId(), model.table());
                reader = SrsRingReader.resumingAfter(ring, control.acknowledgedThrough(), null,
                        ignored -> {}, name, log);
            }
            var batch = new ArrayList<ReplayEvent>(batchSize);
            try {
                reader.fill(eventModels, (item, sequence) -> {
                    if (sequence != control.nextSequence() + batch.size()) throw unavailable();
                    batch.add(new ReplayEvent(item, sequence));
                }, batchSize);
                if (!batch.isEmpty()) pendingReplay = List.copyOf(replayRows.project(control, batch));
            } catch (RuntimeException failure) {
                reader = null;
                throw failure;
            }
            if (batch.isEmpty()) {
                nextControlCheck = System.nanoTime() + IDLE_RECHECK_NANOS;
                return CompletableFuture.completedFuture(publishIfCaughtUp());
            }
        }
        return writes.replay(control, control.nextSequence(), pendingReplay).thenApply(next -> {
            synchronized (this) {
                control = next;
                pendingReplay = null;
                return publishIfCaughtUp();
            }
        });
    }

    private SrsReplicaControl publishIfCaughtUp() {
        if (control.phase() == SrsReplicaControl.Phase.CATCHING_UP
                && control.acknowledgedThrough() >= control.catchUpThrough()) {
            commit(control.publishReady(owner));
        }
        return control;
    }

    private void clearOriginal() {
        if (cleared == null) {
            if (control.pendingWrite() != null) throw unavailable();
            var write = new SrsReplicaControl.Write(UUID.randomUUID().toString(), -1);
            commit(control.beginWrite(owner, write));
            Objects.requireNonNull(clear, "clear").run();
            cleared = control.confirmWrite(owner, write);
        }
        commit(cleared);
        cleared = null;
    }

    private void reload() {
        var held = store.load(control.id()).orElseThrow(this::unavailable);
        if (!held.collection().equals(control.collection()) || held.generation() != control.generation()
                || !owner.equals(held.writer())) throw fenced();
        if (writes.observeAcknowledged(held)) {
            pendingSnapshot = null;
            pendingReplay = null;
        }
        if (held.equals(cleared)) cleared = null;
        control = held;
    }

    private void commit(SrsReplicaControl next) {
        if (next.equals(control)) return;
        if (!store.replace(control, next)) throw fenced();
        control = next;
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) return;
            closed = true;
        }
        closeResources();
        synchronized (this) {
            reload();
            if (control.pendingWrite() == null && !inFlight) commit(control.release(owner));
        }
    }

    private void closeResources() {
        try {
            if (snapshot != null) snapshot.close();
        } finally {
            sink.close();
        }
    }

    private TapstateException unavailable() {
        return new TapstateException(CaptureError.SRS_NOT_RECOVERABLE,
                Map.of("chain", control.id().captureBinding()), null);
    }

    private static TapstateException fenced() {
        return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }
}
