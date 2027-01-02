package io.tapstate.core.lifecycle;

import java.time.Instant;
import java.util.Objects;

/**
 * What the durable store behind one change ring has cost the partition thread that calls it, accumulated from
 * {@code countingSince}: changes read back one at a time, and batches of appends written down.
 *
 * @param loadNanos the time all reloads took together, in nanoseconds
 * @param loadRoundTrips store round trips per reload, over the registered bounds; its count is the reloads
 * @param appendDuration seconds per batch of appends, over the registered bounds
 * @param countingSince when these counts began
 */
public record SrsStoreReading(long loadNanos, HistogramValue loadRoundTrips, HistogramValue appendDuration,
        Instant countingSince) {

    // A reading crosses a job's statistics from the ring's source to the engine under these names, tagged with
    // the ring. The two ends sit in separate runtime modules, so the names they share are kept here.
    public static final String RING_TAG = "srsRing";
    public static final String COUNTING_SINCE = "srsStoreCountingSince";
    public static final String LOAD_NANOS = "srsStoreLoadNanos";
    /** The round trips' sum; each bucket is this name and then its index. */
    public static final String LOAD_ROUND_TRIPS = "srsStoreLoadRoundTrips";
    /** The appends' nanoseconds; each bucket is this name and then its index. */
    public static final String APPEND_NANOS = "srsStoreAppendNanos";

    public SrsStoreReading {
        Objects.requireNonNull(loadRoundTrips, "loadRoundTrips");
        Objects.requireNonNull(appendDuration, "appendDuration");
        Objects.requireNonNull(countingSince, "countingSince");
        if (loadNanos < 0) {
            throw new IllegalArgumentException("reload time must not be negative");
        }
    }

    /** How many changes were read back from the store one at a time. */
    public long loads() {
        return loadRoundTrips.count();
    }
}
