package io.tapstate.runtime.engine;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.transform.TransformPort;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.StampedLock;
import java.util.function.LongSupplier;

/**
 * Fixed local retention for one transform collector. A processor records its own completed work and
 * a statistics scrape reads a minute only if its fields were observed together. The scrape never
 * takes a read lock, and a contended read publishes no minute.
 */
final class NodeMinuteTimer {
    static final long MINUTE_MILLIS = 60_000;
    private static final int RETAINED_MINUTES = 4;

    private final LongSupplier wallMillis;
    private final LongSupplier nanoTime;
    private final long observingSinceMillis;
    private final Slot[] slots = new Slot[RETAINED_MINUTES];

    NodeMinuteTimer(LongSupplier wallMillis, LongSupplier nanoTime) {
        this.wallMillis = wallMillis;
        this.nanoTime = nanoTime;
        this.observingSinceMillis = wallMillis.getAsLong();
        for (int index = 0; index < slots.length; index++) {
            slots[index] = new Slot();
        }
    }

    static List<Envelope> transform(NodeMinuteTimer timer, TransformPort port, Envelope event) {
        if (timer == null || event.op() == Op.DDL) return port.transform(event);
        long started = timer.begin();
        List<Envelope> result = null;
        try {
            result = port.transform(event);
            return result;
        } finally {
            timer.finish(started, result != null, result == null ? 0 : result.size());
        }
    }

    void collect(String logicalNode, MetricDescriptor descriptor, MetricsCollectionContext context) {
        for (var reading : completedMinutes()) {
            var minute = descriptor.copy().withTag(MetricTags.USER, "true")
                    .withTag(NodeMetricReads.NODE, logicalNode).withTag(NodeMetricReads.START, Long.toString(reading.startMillis()));
            context.collect(minute, NodeMetricReads.Part.COVERED_FROM.metric, ProbeLevel.INFO, ProbeUnit.MS,
                    Math.max(observingSinceMillis, reading.startMillis()));
            context.collect(minute, NodeMetricReads.Part.SUCCEEDED.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                    reading.successfulInputs());
            context.collect(minute, NodeMetricReads.Part.SUCCESS_NANOS.metric, ProbeLevel.INFO, ProbeUnit.NS,
                    reading.successfulDurationNanos());
            context.collect(minute, NodeMetricReads.Part.OUTPUTS.metric, ProbeLevel.INFO, ProbeUnit.COUNT, reading.outputs());
            context.collect(minute, NodeMetricReads.Part.FAILED.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                    reading.failedAttempts());
            context.collect(minute, NodeMetricReads.Part.FAILURE_NANOS.metric, ProbeLevel.INFO, ProbeUnit.NS,
                    reading.failedDurationNanos());
        }
    }

    long begin() {
        return nanoTime.getAsLong();
    }

    void finish(long startedNanos, boolean succeeded, int outputs) {
        long elapsed = Math.max(0, nanoTime.getAsLong() - startedNanos);
        long minute = Math.floorDiv(wallMillis.getAsLong(), MINUTE_MILLIS);
        slots[Math.floorMod(minute, slots.length)].add(minute, elapsed, succeeded, outputs);
    }

    List<Reading> completedMinutes() {
        long openMinute = Math.floorDiv(wallMillis.getAsLong(), MINUTE_MILLIS);
        var readings = new ArrayList<Reading>(slots.length);
        for (Slot slot : slots) {
            Reading reading = slot.read(openMinute - slots.length, openMinute);
            if (reading != null) readings.add(reading);
        }
        return readings;
    }

    record Reading(
            long startMillis, long successfulInputs, long successfulDurationNanos, long outputs,
            long failedAttempts, long failedDurationNanos) {
    }

    private static final class Slot {
        private final StampedLock version = new StampedLock();
        private long minute = Long.MIN_VALUE;
        private long successfulInputs;
        private long successfulDurationNanos;
        private long outputs;
        private long failedAttempts;
        private long failedDurationNanos;

        void add(long completionMinute, long elapsed, boolean succeeded, int outputRows) {
            // One processor writes this slot. Its reader only validates an optimistic snapshot.
            long stamp = version.tryWriteLock();
            if (stamp == 0) return;
            try {
                if (completionMinute < minute) return;
                if (completionMinute != minute) {
                    minute = completionMinute;
                    successfulInputs = 0;
                    successfulDurationNanos = 0;
                    outputs = 0;
                    failedAttempts = 0;
                    failedDurationNanos = 0;
                }
                if (succeeded) {
                    successfulInputs++;
                    successfulDurationNanos += elapsed;
                    outputs += outputRows;
                } else {
                    failedAttempts++;
                    failedDurationNanos += elapsed;
                }
            } finally {
                version.unlockWrite(stamp);
            }
        }

        Reading read(long oldestMinute, long openMinute) {
            long stamp = version.tryOptimisticRead();
            long captured = minute;
            if (stamp == 0 || captured < oldestMinute || captured >= openMinute) return null;
            var reading = new Reading(captured * MINUTE_MILLIS, successfulInputs, successfulDurationNanos,
                    outputs, failedAttempts, failedDurationNanos);
            return version.validate(stamp) ? reading : null;
        }
    }
}
