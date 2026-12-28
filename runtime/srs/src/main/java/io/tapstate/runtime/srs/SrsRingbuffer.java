package io.tapstate.runtime.srs;

import com.hazelcast.core.HazelcastException;
import com.hazelcast.ringbuffer.OverflowPolicy;
import com.hazelcast.ringbuffer.ReadResultSet;
import com.hazelcast.ringbuffer.Ringbuffer;
import com.hazelcast.splitbrainprotection.SplitBrainProtectionException;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.RowValueError;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The per-table change ring: the in-memory hot buffer holding one mining chain's cdc changes for one
 * table, backed by a Hazelcast Ringbuffer. An append carries a monotonic sequence the ring assigns;
 * consumers track their own read cursor against that sequence.
 *
 * <p>Append is a raw write. Overflow safety — the headroom precheck that refuses a write which would
 * overwrite a change no consumer has read yet, and the backpressure that follows — is layered by the
 * caller, not here: this class only writes and reports the ring's bounds.
 *
 * <p>One thing is translated rather than passed on: the cluster's own refusal of an operation. Every ring
 * is guarded by the cluster's split brain protection, and this is the class that holds the library, so
 * this is where its exception type ends — every operation here raises {@link RingWriteRefusedException}
 * instead: the writes, and the reads a reader is positioned by and a writer measures its headroom against.
 * It says the one thing a caller can act on: the operation did not happen, and the refusal clears on its
 * own.
 */
public final class SrsRingbuffer {

    private static final String NAME_PREFIX = "srs.";
    /** The most items one ring read returns (Hazelcast's read-many limit). */
    private static final int MAX_READ = 1000;
    /** How long a run read may take to answer; the ring sets no call timeout on a read of many. */
    static final Duration RUN_READ_BOUND = Duration.ofSeconds(30);

    private final Ringbuffer<SrsItem> ringbuffer;

    public SrsRingbuffer(Ringbuffer<SrsItem> ringbuffer) {
        this.ringbuffer = Objects.requireNonNull(ringbuffer, "ringbuffer");
    }

    /** The resolved ring identity, carried in recovery diagnostics. */
    String name() {
        return ringbuffer.getName();
    }

    /**
     * The ring name for one table of a mining chain — the per-chain, per-table namespace under which
     * the ring is created and looked up.
     */
    public static String ringName(String miningChainId, String table) {
        if (miningChainId == null || miningChainId.isBlank()) {
            throw new IllegalArgumentException("ring name miningChainId must be non-blank");
        }
        if (table == null || table.isBlank()) {
            throw new IllegalArgumentException("ring name table must be non-blank");
        }
        return NAME_PREFIX + miningChainId + "." + table;
    }

    /**
     * Appends one change and returns the sequence the ring assigned it. A raw write: the caller guards
     * against overwriting an unread change (headroom precheck + backpressure) before calling this.
     */
    public long append(SrsItem item) {
        Objects.requireNonNull(item, "item");
        try {
            return ringbuffer.add(item);
        } catch (RuntimeException raised) {
            throw translate(raised);
        }
    }

    /**
     * Appends a run of changes in one act and returns the sequence the ring assigned the last of them; the
     * run occupies the sequences ending there, one per change. A raw write, like {@link #append}: the
     * caller guards against overwriting an unread change before calling.
     *
     * <p>One act rather than one call per change, because that is what a store behind the ring is offered
     * as one write. The overflow policy is the same one a single append carries -- the headroom precheck
     * is what stops an overwrite, not a policy that refuses to write.
     */
    public long appendAll(List<SrsItem> items) {
        Objects.requireNonNull(items, "items");
        if (items.isEmpty()) {
            throw new IllegalArgumentException("an append of no changes has no sequence to report");
        }
        try {
            return ringbuffer.addAllAsync(items, OverflowPolicy.OVERWRITE).toCompletableFuture().join();
        } catch (CompletionException e) {
            // The ring reports a store failure through the future. Unwrap it so the caller sees what the
            // store said rather than the plumbing that carried it -- a change the store refused is not in
            // the ring, which is the outcome that has to reach the caller intact.
            if (e.getCause() instanceof RuntimeException cause) {
                throw translate(cause);
            }
            throw e;
        } catch (RuntimeException raised) {
            // A refusal decided before the operation is even sent arrives here instead, raised where it is
            // called rather than carried by the future.
            throw translate(raised);
        }
    }

    /**
     * Reads the change at {@code seq}. A reader advances a cursor only up to {@link #tailSequence()}, and
     * every sequence at or before the tail is already present, so this returns immediately rather than
     * blocking for a not-yet-written change. An interrupt while reading an already-present change is not
     * expected; it is restored and surfaced bare rather than swallowed.
     */
    public SrsItem readOne(long seq) {
        try {
            return ringbuffer.readOne(seq);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted reading srs ring at seq " + seq, e);
        } catch (RuntimeException raised) {
            throw translate(raised);
        }
    }

    /**
     * Reads up to {@code count} changes from {@code seq} in one partition operation, never more than the ring
     * returns in one read. A ring with a store loads a start below its head from the store within that one
     * operation; a ring without one moves such a start to its head instead of refusing it. Either way the
     * caller checks each returned sequence.
     *
     * <p>Bounded by {@link #RUN_READ_BOUND}, because the ring invokes a read of many with no call timeout of its
     * own, and waited for on a plain future, because the ring's own future keeps a bounded wait parked through
     * an interrupt. A read that does not answer in time fails with {@link CaptureError#SRS_RING_READ_TIMEOUT};
     * an interrupt is restored and surfaced bare. Neither cancels the ring's operation: a parked read stays in
     * the partition's wait set until the next append answers it, and a read loading below the head finishes on
     * the partition thread.
     */
    public ReadResultSet<SrsItem> readMany(long seq, int count) {
        return readMany(seq, count, RUN_READ_BOUND);
    }

    ReadResultSet<SrsItem> readMany(long seq, int count, Duration bound) {
        var read = new CompletableFuture<ReadResultSet<SrsItem>>();
        try {
            ringbuffer.readManyAsync(seq, 1, Math.min(count, MAX_READ), null).whenCompleteAsync((result, failure) -> {
                if (failure == null) read.complete(result);
                else read.completeExceptionally(failure);
            }, Runnable::run);
            return read.get(bound.toNanos(), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException cause) throw translate(cause);
            if (e.getCause() instanceof Error error) throw error;
            throw new CompletionException(e.getCause());
        } catch (TimeoutException e) {
            throw new TapstateException(CaptureError.SRS_RING_READ_TIMEOUT,
                    Map.of("ring", name(), "seconds", bound.toSeconds()), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted reading srs ring from seq " + seq, e);
        } catch (RuntimeException raised) {
            throw translate(raised);
        }
    }

    /** The sequence of the oldest change still in the ring — where a fresh reader starts its replay. */
    public long headSequence() {
        try {
            return ringbuffer.headSequence();
        } catch (RuntimeException raised) {
            throw translate(raised);
        }
    }

    /** The sequence of the most recent item, or {@code -1} when the ring is empty. */
    public long tailSequence() {
        try {
            return ringbuffer.tailSequence();
        } catch (RuntimeException raised) {
            throw translate(raised);
        }
    }

    /** The fixed capacity of the ring — the bound the headroom precheck measures against. */
    public long capacity() {
        try {
            return ringbuffer.capacity();
        } catch (RuntimeException raised) {
            throw translate(raised);
        }
    }

    /**
     * The cluster's refusal restated in this module's terms, or the original failure when it is not one.
     *
     * <p>Every reading either path takes is a guarded operation, not just the append: the tail the headroom
     * precheck compares against is a partition operation, the capacity read is checked locally against the
     * same protection, and so are the head and the item read a fresh reader is positioned by. A refusal of
     * any of them means the operation did not happen, which is the one thing a caller needs in order to
     * wait and try again.
     *
     * <p>The read side is here for the same reason the write side is, and it was added later at the cost of
     * a defect: a reader positioned during a forming cluster met the refusal as a bare library exception,
     * which nothing on that path recognised, so the run ended instead of waiting.
     */
    private RuntimeException translate(RuntimeException raised) {
        if (raised instanceof SplitBrainProtectionException refused) {
            return new RingWriteRefusedException(ringbuffer.getName(), refused);
        }
        // The ring operation wraps a store refusal. Keep its safe row diagnostic at the capture boundary.
        if (raised instanceof HazelcastException && raised.getCause() instanceof TapstateException row
                && row.code() == RowValueError.LOCAL_DATE_OUT_OF_RANGE) {
            return row;
        }
        return raised;
    }
}
