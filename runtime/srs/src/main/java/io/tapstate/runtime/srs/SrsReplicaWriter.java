package io.tapstate.runtime.srs;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Bytes;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.SinkWriteNotApplied;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

/** Applies ordered PDK writes under the durable authority for one mapped replica. */
public final class SrsReplicaWriter {
    private final SrsReplicaControlStore store;
    private final SinkWriter sink;
    private final String owner;
    private final AtomicReference<CompletionReceipt> completed = new AtomicReference<>();

    private record CompletionReceipt(SrsReplicaControl pending, List<List<Envelope>> groups) { }

    /** The sink is prepared for the exact collection reserved in control. */
    public SrsReplicaWriter(SrsReplicaControlStore store, SinkWriter sink, String owner) {
        this.store = Objects.requireNonNull(store, "store");
        this.sink = Objects.requireNonNull(sink, "sink");
        this.owner = Objects.requireNonNull(owner, "owner");
    }

    public CompletionStage<SrsReplicaControl> snapshot(SrsReplicaControl control, List<Envelope> rows) {
        if (control.phase() != SrsReplicaControl.Phase.BUILDING) {
            throw new IllegalArgumentException("replica snapshot requires a building generation");
        }
        return write(control, -1, List.of(List.copyOf(rows)));
    }

    /**
     * One slot per consecutive source event. Separate sink calls in a slot allow a key move's delete
     * and insert to complete in order even when the target groups individual write batches by operation.
     * Empty slots are permitted only for source events that have been explicitly treated as no-ops.
     */
    public CompletionStage<SrsReplicaControl> replay(SrsReplicaControl control, long firstSequence,
            List<List<Envelope>> writesByEvent) {
        if (control.phase() != SrsReplicaControl.Phase.CATCHING_UP && control.phase() != SrsReplicaControl.Phase.READY
                || firstSequence != control.nextSequence() || writesByEvent.isEmpty()) {
            throw new IllegalArgumentException("replica replay must begin at the durable next sequence");
        }
        List<List<Envelope>> original = writesByEvent.stream().map(List::copyOf).toList();
        long through = Math.addExact(firstSequence, original.size() - 1L);
        // Preserve ordinary batching. Only an event that must perform multiple ordered writes
        // splits a PDK batch.
        var groups = new java.util.ArrayList<List<Envelope>>();
        var ordinary = new java.util.ArrayList<Envelope>();
        for (List<Envelope> event : original) {
            if (event.size() <= 1) {
                ordinary.addAll(event);
            } else {
                if (!ordinary.isEmpty()) {
                    groups.add(List.copyOf(ordinary));
                    ordinary.clear();
                }
                for (var mutation : event) groups.add(List.of(mutation));
            }
        }
        if (!ordinary.isEmpty()) groups.add(List.copyOf(ordinary));
        return write(control, through, groups);
    }

    private CompletionStage<SrsReplicaControl> write(SrsReplicaControl control, long through,
            List<List<Envelope>> groups) {
        if (control.pendingWrite() != null) {
            CompletionReceipt receipt = completed.get();
            if (receipt == null || !receipt.pending().equals(control) || control.pendingWrite().through() != through
                    || !receipt.groups().equals(groups)) throw unrecoverable(control);
            return CompletableFuture.completedFuture(acknowledge(receipt));
        }
        var operation = new SrsReplicaControl.Write(UUID.randomUUID().toString(), through);
        var pending = control.beginWrite(owner, operation);
        if (!store.replace(control, pending)) throw fenced();
        CompletionStage<Void> landed = CompletableFuture.completedFuture(null);
        var attempted = new java.util.concurrent.atomic.AtomicInteger();
        for (List<Envelope> group : groups) {
            if (group.isEmpty()) continue;
            landed = landed.thenCompose(ignored -> {
                attempted.incrementAndGet();
                return sink.write(group).thenAccept(result -> {
                    if (result.acknowledgedRows() != group.size()) {
                        throw unrecoverable(control);
                    }
                });
            });
        }
        return landed.whenComplete((ignored, failure) -> {
            // A receipt for one sink call says nothing about any earlier call in this intent.
            if (attempted.get() == 1 && provedNotApplied(failure)
                    && !store.replace(pending, pending.rejectWrite(owner, operation))) {
                throw fenced();
            }
        }).thenApply(ignored -> {
            var receipt = new CompletionReceipt(pending, List.copyOf(groups));
            completed.set(receipt);
            return acknowledge(receipt);
        });
    }

    private static boolean provedNotApplied(Throwable failure) {
        while (failure instanceof CompletionException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure instanceof SinkWriteNotApplied;
    }

    private SrsReplicaControl acknowledge(CompletionReceipt receipt) {
        var pending = receipt.pending();
        var confirmed = pending.confirmWrite(owner, pending.pendingWrite());
        var updated = new java.util.LinkedHashMap<Bytes, Object>();
        for (var group : receipt.groups()) {
            for (var row : group) {
                // Projected UPDATE and DELETE filters contain the sole physical identity.
                if (row.op() != Op.UPDATE && row.op() != Op.DELETE) continue;
                Object key = row.before().values().iterator().next();
                if (row.op() == Op.DELETE) updated.remove(SrsReplicaBatch.key(key));
                else updated.put(SrsReplicaBatch.key(key), key);
            }
        }
        boolean committed = updated.isEmpty() ? store.replace(pending, confirmed)
                : store.confirmUpdates(pending, new java.util.ArrayList<>(updated.values()));
        if (!committed) throw fenced();
        completed.compareAndSet(receipt, null);
        return confirmed;
    }

    boolean hasCompletedWrite() { return completed.get() != null; }

    /** Reconcile a response lost after CACHE committed the exact acknowledgement. */
    boolean observeAcknowledged(SrsReplicaControl observed) {
        CompletionReceipt receipt = completed.get();
        if (receipt == null) return false;
        var pending = receipt.pending();
        return observed.equals(pending.confirmWrite(owner, pending.pendingWrite()))
                && completed.compareAndSet(receipt, null);
    }

    private static TapstateException unrecoverable(SrsReplicaControl control) {
        return new TapstateException(CaptureError.SRS_NOT_RECOVERABLE,
                Map.of("chain", control.id().captureBinding()), null);
    }

    private static TapstateException fenced() {
        return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }
}
