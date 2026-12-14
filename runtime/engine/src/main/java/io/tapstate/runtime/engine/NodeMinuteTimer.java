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
 * Fixed local retention for one logical node collector. A processor records its own completed work and
 * a statistics scrape reads a minute only if its fields were observed together. The scrape never
 * takes a read lock, and a contended read publishes no minute.
 */
final class NodeMinuteTimer {
    static final long MINUTE_MILLIS = 60_000;
    private static final int RETAINED_MINUTES = 4;

    private final NodeMetricReads.Mode mode;
    private final LongSupplier wallMillis;
    private final LongSupplier nanoTime;
    private final long observingSinceMillis;
    private volatile long observingUntilMillis = Long.MAX_VALUE;
    private final Slot[] slots = new Slot[RETAINED_MINUTES];

    NodeMinuteTimer(LongSupplier wallMillis, LongSupplier nanoTime) {
        this(wallMillis, nanoTime, NodeMetricReads.Mode.EVENT);
    }

    NodeMinuteTimer(LongSupplier wallMillis, LongSupplier nanoTime, NodeMetricReads.Mode mode) {
        this(wallMillis, nanoTime, mode, NodeDurationBuckets.CALIBRATING && mode.metric != null);
    }

    NodeMinuteTimer(LongSupplier wallMillis, LongSupplier nanoTime, NodeMetricReads.Mode mode, boolean histogram) {
        this.mode = mode;
        this.wallMillis = wallMillis;
        this.nanoTime = nanoTime;
        this.observingSinceMillis = wallMillis.getAsLong();
        for (int index = 0; index < slots.length; index++) {
            slots[index] = new Slot(histogram);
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
        collect(logicalNode, descriptor, context, mode != NodeMetricReads.Mode.ACK);
    }

    void collect(String logicalNode, MetricDescriptor descriptor, MetricsCollectionContext context, boolean canProveZero) {
        for (var reading : completedMinutes(canProveZero, false)) {
            var minute = descriptor.copy().withTag(MetricTags.USER, "true")
                    .withTag(NodeMetricReads.NODE, logicalNode)
                    .withTag(NodeMetricReads.MODE, mode.name())
                    .withTag(NodeMetricReads.START, Long.toString(reading.startMillis()));
            context.collect(minute, NodeMetricReads.Part.COVERED_FROM.metric, ProbeLevel.INFO, ProbeUnit.MS,
                    Math.max(observingSinceMillis, reading.startMillis()));
            context.collect(minute, NodeMetricReads.Part.COVERED_TO.metric, ProbeLevel.INFO, ProbeUnit.MS,
                    reading.coveredToMillis());
            context.collect(minute, NodeMetricReads.Part.INPUTS.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                    reading.attemptedInputs());
            context.collect(minute, NodeMetricReads.Part.SUCCESS_INPUTS.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                    reading.successfulRecordInputs());
            context.collect(minute, NodeMetricReads.Part.SUCCEEDED.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                    reading.successfulInputs());
            context.collect(minute, NodeMetricReads.Part.SUCCESS_NANOS.metric, ProbeLevel.INFO, ProbeUnit.NS,
                    reading.successfulDurationNanos());
            context.collect(minute, NodeMetricReads.Part.OUTPUTS.metric, ProbeLevel.INFO, ProbeUnit.COUNT, reading.outputs());
            context.collect(minute, NodeMetricReads.Part.FAILED.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                    reading.failedAttempts());
            context.collect(minute, NodeMetricReads.Part.FAILURE_NANOS.metric, ProbeLevel.INFO, ProbeUnit.NS,
                    reading.failedDurationNanos());
            if (mode.measuresWait()) {
                context.collect(minute, NodeMetricReads.Part.WAIT_COUNT.metric, ProbeLevel.INFO, ProbeUnit.COUNT,
                        reading.waitCount());
                context.collect(minute, NodeMetricReads.Part.WAIT_NANOS.metric, ProbeLevel.INFO, ProbeUnit.NS,
                        reading.waitNanos());
            }
            if (reading.distribution() != null) {
                context.collect(minute, NodeMetricReads.BUCKET_VERSION, ProbeLevel.INFO, ProbeUnit.COUNT,
                        NodeDurationBuckets.VERSION);
                publishBins(minute, context, NodeMetricReads.SUCCESS_BIN, reading.distribution().success());
                publishBins(minute, context, NodeMetricReads.FAILURE_BIN, reading.distribution().failure());
            }
        }
    }

    private static void publishBins(MetricDescriptor minute, MetricsCollectionContext context, String metric, long[] counts) {
        if (counts == null) return;
        for (int index = 0; index < counts.length; index++) {
            if (counts[index] == 0) continue;
            var bucket = minute.copy().withTag(NodeMetricReads.BUCKET_INDEX, Integer.toString(index));
            context.collect(bucket, metric, ProbeLevel.INFO, ProbeUnit.COUNT, counts[index]);
        }
    }

    long begin() {
        return nanoTime.getAsLong();
    }

    void finish(long startedNanos, boolean succeeded, int outputs) {
        finishAt(startedNanos, nanoTime.getAsLong(), wallMillis.getAsLong(), succeeded, 1, outputs);
    }

    void finishAt(long startedNanos, long finishedNanos, long finishedMillis, boolean succeeded, int inputs, int outputs) {
        advanceStoppedCoverage(finishedMillis);
        long elapsed = Math.max(0, finishedNanos - startedNanos);
        long minute = Math.floorDiv(finishedMillis, MINUTE_MILLIS);
        slots[Math.floorMod(minute, slots.length)].add(minute, elapsed, succeeded, inputs, outputs);
    }

    void recordQueue(long dispatchedMillis, long count, long sumNanos) {
        if (count == 0) return;
        advanceStoppedCoverage(dispatchedMillis);
        long minute = Math.floorDiv(dispatchedMillis, MINUTE_MILLIS);
        slots[Math.floorMod(minute, slots.length)].addQueue(minute, count, sumNanos);
    }

    void recordEmission(long acceptedMillis, boolean hadWait, long waitNanos) {
        advanceStoppedCoverage(acceptedMillis);
        long minute = Math.floorDiv(acceptedMillis, MINUTE_MILLIS);
        slots[Math.floorMod(minute, slots.length)].addEmission(minute, hadWait, waitNanos);
    }

    void stop() {
        observingUntilMillis = wallMillis.getAsLong();
    }

    private void advanceStoppedCoverage(long observedMillis) {
        long stoppedAt = observingUntilMillis;
        if (stoppedAt != Long.MAX_VALUE && observedMillis > stoppedAt) observingUntilMillis = observedMillis;
    }

    List<Reading> completedMinutes() {
        return completedMinutes(false);
    }

    List<Reading> completedMinutes(boolean canProveZero) {
        // Snapshot callers retain independent arrays; publication only needs nonzero outcome bins.
        return completedMinutes(canProveZero, true);
    }

    private List<Reading> completedMinutes(boolean canProveZero, boolean snapshotEmptyBins) {
        long openMinute = Math.floorDiv(wallMillis.getAsLong(), MINUTE_MILLIS);
        long startedMinute = Math.floorDiv(observingSinceMillis, MINUTE_MILLIS);
        long stoppedMinute = Math.floorDiv(observingUntilMillis, MINUTE_MILLIS);
        boolean stopped = observingUntilMillis != Long.MAX_VALUE;
        // The sink tasklet validates completed connector receipts on its next turn.
        long sealBefore = Math.min(mode == NodeMetricReads.Mode.ACK ? openMinute - 1 : openMinute, stoppedMinute);
        if (stopped && Math.floorMod(observingUntilMillis, MINUTE_MILLIS) != 0) {
            sealBefore = Math.max(sealBefore, stoppedMinute + 1);
        }
        var readings = new ArrayList<Reading>(slots.length);
        // The slot for the current minute is shared with the oldest retained minute. It cannot prove zero there.
        for (long minute = Math.max(startedMinute, openMinute - slots.length); minute < sealBefore; minute++) {
            var slot = slots[Math.floorMod(minute, slots.length)];
            boolean terminalPartial = stopped && minute == stoppedMinute
                    && Math.floorMod(observingUntilMillis, MINUTE_MILLIS) != 0;
            Reading reading = slot.read(minute, !terminalPartial && canProveZero && minute > openMinute - slots.length,
                    snapshotEmptyBins);
            long coveredTo = terminalPartial ? observingUntilMillis : (minute + 1) * MINUTE_MILLIS;
            if (reading != null && reading.startMillis() < coveredTo) readings.add(reading.withCoverageEnd(coveredTo));
        }
        return readings;
    }

    record Reading(
            long startMillis, long coveredToMillis, long successfulInputs, long successfulDurationNanos, long outputs,
            long failedAttempts, long failedDurationNanos, long attemptedInputs, long waitCount, long waitNanos,
            long successfulRecordInputs, BucketReading distribution) {
        Reading(long startMillis, long successfulInputs, long successfulDurationNanos, long outputs,
                long failedAttempts, long failedDurationNanos, long attemptedInputs, long waitCount, long waitNanos,
                long successfulRecordInputs, BucketReading distribution) {
            this(startMillis, startMillis + MINUTE_MILLIS, successfulInputs, successfulDurationNanos, outputs,
                    failedAttempts, failedDurationNanos, attemptedInputs, waitCount, waitNanos, successfulRecordInputs, distribution);
        }

        Reading(long startMillis, long successfulInputs, long successfulDurationNanos, long outputs,
                long failedAttempts, long failedDurationNanos, long attemptedInputs, long waitCount, long waitNanos,
                long successfulRecordInputs) {
            this(startMillis, startMillis + MINUTE_MILLIS, successfulInputs, successfulDurationNanos, outputs, failedAttempts, failedDurationNanos,
                    attemptedInputs, waitCount, waitNanos, successfulRecordInputs, null);
        }

        Reading(long startMillis, long successfulInputs, long successfulDurationNanos, long outputs,
                long failedAttempts, long failedDurationNanos, long attemptedInputs) {
            this(startMillis, startMillis + MINUTE_MILLIS, successfulInputs, successfulDurationNanos, outputs, failedAttempts, failedDurationNanos,
                    attemptedInputs, 0, 0, successfulInputs, null);
        }

        Reading(long startMillis, long successfulInputs, long successfulDurationNanos, long outputs,
                long failedAttempts, long failedDurationNanos, long attemptedInputs, long waitCount, long waitNanos) {
            this(startMillis, startMillis + MINUTE_MILLIS, successfulInputs, successfulDurationNanos, outputs, failedAttempts, failedDurationNanos,
                    attemptedInputs, waitCount, waitNanos, successfulInputs, null);
        }

        Reading(long startMillis, long successfulInputs, long successfulDurationNanos, long outputs,
                long failedAttempts, long failedDurationNanos) {
            this(startMillis, startMillis + MINUTE_MILLIS, successfulInputs, successfulDurationNanos, outputs, failedAttempts, failedDurationNanos,
                    successfulInputs + failedAttempts, 0, 0, successfulInputs, null);
        }

        Reading withCoverageEnd(long coveredToMillis) {
            return new Reading(startMillis, coveredToMillis, successfulInputs, successfulDurationNanos, outputs,
                    failedAttempts, failedDurationNanos, attemptedInputs, waitCount, waitNanos, successfulRecordInputs, distribution);
        }
    }

    static final class BucketReading {
        private final long[] success;
        private final long[] failure;

        BucketReading(long[] success, long[] failure) {
            this.success = success;
            this.failure = failure;
        }

        long[] success() { return success; }
        long[] failure() { return failure; }
    }

    private static final class Slot {
        private final StampedLock version = new StampedLock();
        private long minute = Long.MIN_VALUE;
        private long successfulInputs;
        private long successfulDurationNanos;
        private long outputs;
        private long failedAttempts;
        private long failedDurationNanos;
        private long attemptedInputs;
        private long successfulRecordInputs;
        private long waitCount;
        private long waitNanos;
        private final long[] successBins;
        private final long[] failureBins;

        Slot(boolean histogram) {
            successBins = histogram ? new long[NodeDurationBuckets.COUNT] : null;
            failureBins = histogram ? new long[NodeDurationBuckets.COUNT] : null;
        }

        void add(long completionMinute, long elapsed, boolean succeeded, int inputRows, int outputRows) {
            // One processor writes this slot. Its reader only validates an optimistic snapshot.
            long stamp = version.tryWriteLock();
            if (stamp == 0) return;
            try {
                if (!useMinute(completionMinute)) return;
                attemptedInputs += inputRows;
                if (succeeded) {
                    successfulInputs++;
                    successfulRecordInputs += inputRows;
                    successfulDurationNanos += elapsed;
                    outputs += outputRows;
                } else {
                    failedAttempts++;
                    failedDurationNanos += elapsed;
                }
                if (successBins != null) {
                    (succeeded ? successBins : failureBins)[NodeDurationBuckets.bucket(elapsed)]++;
                }
            } finally {
                version.unlockWrite(stamp);
            }
        }

        void addQueue(long completionMinute, long count, long sumNanos) {
            long stamp = version.tryWriteLock();
            if (stamp == 0) return;
            try {
                if (!useMinute(completionMinute)) return;
                waitCount += count;
                waitNanos += sumNanos;
            } finally {
                version.unlockWrite(stamp);
            }
        }

        void addEmission(long completionMinute, boolean hadWait, long elapsed) {
            long stamp = version.tryWriteLock();
            if (stamp == 0) return;
            try {
                if (!useMinute(completionMinute)) return;
                outputs++;
                if (hadWait) {
                    waitCount++;
                    waitNanos += elapsed;
                }
            } finally {
                version.unlockWrite(stamp);
            }
        }

        private boolean useMinute(long completionMinute) {
            if (completionMinute < minute) return false;
            if (completionMinute != minute) {
                minute = completionMinute;
                successfulInputs = 0;
                successfulDurationNanos = 0;
                outputs = 0;
                failedAttempts = 0;
                failedDurationNanos = 0;
                attemptedInputs = 0;
                successfulRecordInputs = 0;
                waitCount = 0;
                waitNanos = 0;
                if (successBins != null) {
                    java.util.Arrays.fill(successBins, 0);
                    java.util.Arrays.fill(failureBins, 0);
                }
            }
            return true;
        }

        Reading read(long target, boolean canProveZero, boolean snapshotEmptyBins) {
            long stamp = version.tryOptimisticRead();
            if (stamp == 0 || minute > target) return null;
            if (minute < target) {
                return canProveZero && version.validate(stamp) ? new Reading(target * MINUTE_MILLIS, 0, 0, 0, 0, 0) : null;
            }
            var distribution = successBins == null || successfulInputs == 0 && failedAttempts == 0 ? null
                    : new BucketReading(snapshotEmptyBins || successfulInputs != 0 ? successBins.clone() : null,
                            snapshotEmptyBins || failedAttempts != 0 ? failureBins.clone() : null);
            var reading = new Reading(target * MINUTE_MILLIS, successfulInputs, successfulDurationNanos,
                    outputs, failedAttempts, failedDurationNanos, attemptedInputs, waitCount, waitNanos,
                    successfulRecordInputs, distribution);
            return version.validate(stamp) ? reading : null;
        }
    }
}
