package io.tapstate.e2e;

import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Bounds the monotonic instant represented by a wall-clock sample. */
final class BenchmarkClock {
    private static final long TOLERANCE_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private BenchmarkClock() {}

    record Sample(long beforeNanos, long epochMillis, long afterNanos) {
        boolean admitsAcknowledgement(Sample acknowledgement, Sample observed) {
            // The benchmark harness and its connector subprocess share the host monotonic clock.
            return acknowledgement.beforeNanos() >= beforeNanos
                    && acknowledgement.afterNanos() >= acknowledgement.beforeNanos()
                    && acknowledgement.afterNanos() <= observed.afterNanos()
                    && acknowledgement.epochMillis() >= epochMillis
                    && acknowledgement.epochMillis() <= observed.epochMillis()
                    && acknowledgement.consistentWith(this) && observed.consistentWith(acknowledgement);
        }

        boolean consistentWith(Sample start) {
            long wallNanos = TimeUnit.MILLISECONDS.toNanos(epochMillis - start.epochMillis());
            long minimumNanos = beforeNanos - start.afterNanos();
            long maximumNanos = afterNanos - start.beforeNanos();
            return wallNanos >= minimumNanos - TOLERANCE_NANOS
                    && wallNanos <= maximumNanos + TOLERANCE_NANOS;
        }
    }

    static Sample sample() {
        return sample(System::nanoTime, System::currentTimeMillis);
    }

    static Sample sample(LongSupplier monotonic, LongSupplier wallClock) {
        long before = monotonic.getAsLong();
        long wall = wallClock.getAsLong();
        return new Sample(before, wall, monotonic.getAsLong());
    }
}
