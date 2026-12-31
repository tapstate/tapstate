package io.tapstate.core.lifecycle;

import java.util.List;
import java.util.concurrent.atomic.LongAdder;

/**
 * Bucket counts over one instrument's registered bounds, and the sum of what was observed in the unit the
 * caller keeps it in. Adders, because these are written on every observation and read only when a reading is
 * left.
 */
public final class HistogramCounter {

    private final List<Double> bounds;
    private final LongAdder[] buckets;
    private final LongAdder count = new LongAdder();
    private final LongAdder sum = new LongAdder();

    public HistogramCounter(HistogramBounds instrument) {
        this.bounds = instrument.bounds();
        this.buckets = new LongAdder[instrument.buckets()];
        for (int i = 0; i < buckets.length; i++) {
            buckets[i] = new LongAdder();
        }
    }

    /** One observation: {@code value} decides the bucket, in the bounds' unit; {@code kept} is summed. */
    public void observe(double value, long kept) {
        int bucket = 0;
        while (bucket < bounds.size() && value > bounds.get(bucket)) {
            bucket++;
        }
        buckets[bucket].increment();
        count.increment();
        sum.add(kept);
    }

    public long count() {
        return count.sum();
    }

    public long sum() {
        return sum.sum();
    }

    public long[] read() {
        long[] read = new long[buckets.length];
        for (int i = 0; i < buckets.length; i++) {
            read[i] = buckets[i].sum();
        }
        return read;
    }
}
