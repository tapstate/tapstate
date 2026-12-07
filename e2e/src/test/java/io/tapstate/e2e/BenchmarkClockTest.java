package io.tapstate.e2e;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class BenchmarkClockTest {
    @Test
    void bracketsTheWallClockReadWithMonotonicSamples() {
        var calls = new ArrayList<String>();
        var times = new long[] {100, 200};
        int[] position = {0};
        var sample = BenchmarkClock.sample(() -> {
            calls.add("monotonic");
            return times[position[0]++];
        }, () -> {
            calls.add("wall");
            return 1_000;
        });
        assertEquals(List.of("monotonic", "wall", "monotonic"), calls);
        assertEquals(new BenchmarkClock.Sample(100, 1_000, 200), sample);
    }

    @Test
    void allowsSchedulingDelayAtEitherBoundary() {
        var delayedStart = sample(0, 1_015, 15);
        var end = sample(100, 1_100, 100);
        assertTrue(end.consistentWith(delayedStart));
        assertTrue(sample(100, 1_100, 115).consistentWith(sample(0, 1_000, 0)));
        assertTrue(sample(100, 1_100, 115).consistentWith(delayedStart));
    }

    @Test
    void rejectsClockStepsOutsideTheSampleBoundsAndTolerance() {
        var start = sample(0, 1_000, 1);
        assertFalse(sample(100, 1_130, 101).consistentWith(start));
        assertFalse(sample(100, 1_070, 101).consistentWith(start));
        assertTrue(sample(100, 1_110, 101).consistentWith(start));
    }

    @Test
    void acceptsAStableClockAfterTheAcknowledgementThreadWasDescheduled() {
        var start = sample(0, 1_000, 0);
        var observed = sample(200, 1_200, 200);
        assertTrue(start.admitsAcknowledgement(sample(100, 1_125, 125), observed));
        assertFalse(start.admitsAcknowledgement(sample(125, 1_125, 100), observed));
        assertFalse(start.admitsAcknowledgement(sample(100, 1_060, 125), observed));
    }

    private static BenchmarkClock.Sample sample(long beforeMillis, long epochMillis, long afterMillis) {
        return new BenchmarkClock.Sample(TimeUnit.MILLISECONDS.toNanos(beforeMillis), epochMillis,
                TimeUnit.MILLISECONDS.toNanos(afterMillis));
    }
}
