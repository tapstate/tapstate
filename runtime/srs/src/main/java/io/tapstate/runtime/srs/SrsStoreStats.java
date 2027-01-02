package io.tapstate.runtime.srs;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.HistogramCounter;
import io.tapstate.core.lifecycle.HistogramValue;
import io.tapstate.core.lifecycle.SrsStoreReading;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * What the durable store behind each change ring has cost the partition threads of this member, per ring:
 * changes read back one at a time, and batches of appends written down. One instance per member, held by the
 * ring store factory. Counts accumulate for the member's lifetime from when a store was first bound to the
 * ring here.
 *
 * <p>They leave the member as statistics of the job reading the ring, tagged with the ring, under the names
 * {@link SrsStoreReading} declares; the engine reads them back from there.
 */
final class SrsStoreStats {

    private final Map<String, Ring> byRing = new ConcurrentHashMap<>();

    /** The counts a store bound to {@code ring} records into, created once. */
    Ring ring(String ring) {
        return byRing.computeIfAbsent(ring, ignored -> new Ring());
    }

    /** What {@code ring}'s store has cost so far, or null when no store was ever bound to it on this member. */
    SrsStoreReading reading(String ring) {
        Ring counts = byRing.get(ring);
        return counts == null ? null : new SrsStoreReading(counts.loadNanos.sum(),
                value(HistogramBounds.SRS_LOAD_ROUND_TRIPS, counts.loadRoundTrips, 1.0),
                value(HistogramBounds.SRS_APPEND_DURATION, counts.appendDuration, 1_000_000_000.0),
                Instant.ofEpochMilli(counts.countingSinceMillis));
    }

    /** Leaves {@code ring}'s reading among the statistics of the processor {@code descriptor} names. */
    void collect(String ring, MetricDescriptor descriptor, MetricsCollectionContext context) {
        SrsStoreReading reading = reading(ring);
        if (reading == null) {
            return;
        }
        MetricDescriptor tagged = descriptor.copy().withTag(MetricTags.USER, "true")
                .withTag(SrsStoreReading.RING_TAG, ring);
        context.collect(tagged, SrsStoreReading.COUNTING_SINCE, ProbeLevel.INFO, ProbeUnit.MS,
                reading.countingSince().toEpochMilli());
        context.collect(tagged, SrsStoreReading.LOAD_NANOS, ProbeLevel.INFO, ProbeUnit.NS, reading.loadNanos());
        collect(tagged, context, SrsStoreReading.LOAD_ROUND_TRIPS, reading.loadRoundTrips(), 1.0);
        collect(tagged, context, SrsStoreReading.APPEND_NANOS, reading.appendDuration(), 1_000_000_000.0);
    }

    private static void collect(MetricDescriptor tagged, MetricsCollectionContext context, String name,
            HistogramValue histogram, double scale) {
        context.collect(tagged, name, ProbeLevel.INFO, ProbeUnit.COUNT, Math.round(histogram.sum() * scale));
        for (int i = 0; i < histogram.bucketCounts().size(); i++) {
            context.collect(tagged, name + i, ProbeLevel.INFO, ProbeUnit.COUNT, histogram.bucketCounts().get(i));
        }
    }

    private static HistogramValue value(HistogramBounds bounds, HistogramCounter counter, double perBoundUnit) {
        List<Long> buckets = new ArrayList<>(bounds.buckets());
        for (long count : counter.read()) {
            buckets.add(count);
        }
        return bounds.value(buckets.stream().mapToLong(Long::longValue).sum(), counter.sum() / perBoundUnit,
                buckets);
    }

    /** One ring's counts; recorded on its partition thread with adders and no lock. */
    static final class Ring {

        private final LongAdder loadNanos = new LongAdder();
        private final HistogramCounter loadRoundTrips = new HistogramCounter(HistogramBounds.SRS_LOAD_ROUND_TRIPS);
        private final HistogramCounter appendDuration = new HistogramCounter(HistogramBounds.SRS_APPEND_DURATION);
        private final long countingSinceMillis = System.currentTimeMillis();

        private Ring() {
        }

        /** One change read back from the store, costing {@code roundTrips} round trips and {@code nanos}. */
        void loaded(long roundTrips, long nanos) {
            loadRoundTrips.observe(roundTrips, roundTrips);
            loadNanos.add(nanos);
        }

        /** One batch of appends written down in {@code nanos}. */
        void appended(long nanos) {
            appendDuration.observe(nanos / 1_000_000_000.0, nanos);
        }
    }
}
