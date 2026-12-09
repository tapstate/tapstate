package io.tapstate.runtime.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class NodeMinuteTimerTest {
    private final AtomicLong wallMillis = new AtomicLong(55_000);
    private final AtomicLong nanoTime = new AtomicLong();
    private final NodeMinuteTimer timer = new NodeMinuteTimer(wallMillis::get, nanoTime::get);

    @Test
    void putsTheEntireDurationInTheCompletionMinute() {
        long started = timer.begin();
        elapse(Duration.ofSeconds(10));
        timer.finish(started, true, 2);
        assertThat(timer.completedMinutes()).isEmpty();

        elapse(Duration.ofSeconds(55));
        assertThat(timer.completedMinutes()).containsExactly(
                new NodeMinuteTimer.Reading(60_000, 1, Duration.ofSeconds(10).toNanos(), 2, 0, 0));
    }

    @Test
    void countsASuccessfulFilterWithZeroOutputsSeparatelyFromFailedAttempts() {
        long started = timer.begin();
        elapse(Duration.ofMillis(2));
        timer.finish(started, true, 0);
        started = timer.begin();
        elapse(Duration.ofMillis(3));
        timer.finish(started, false, 0);

        elapse(Duration.ofSeconds(5));
        assertThat(timer.completedMinutes()).containsExactly(
                new NodeMinuteTimer.Reading(0, 1, 2_000_000, 0, 1, 3_000_000));
    }

    @Test
    void leavesUnobservedMinutesAbsentAndOverwritesAnExpiredSlot() {
        timer.finish(timer.begin(), true, 1);
        elapse(Duration.ofMinutes(4));
        timer.finish(timer.begin(), true, 3);
        elapse(Duration.ofSeconds(5));

        assertThat(timer.completedMinutes()).containsExactly(
                new NodeMinuteTimer.Reading(240_000, 1, 0, 3, 0, 0));
    }

    @Test
    void attributesBatchReceiptToItsCompletionInsteadOfTheLaterProcessorTurn() {
        var sink = new NodeMinuteTimer(wallMillis::get, nanoTime::get, NodeMetricReads.Mode.ACK);
        long sent = sink.begin();
        elapse(Duration.ofSeconds(10));
        long completedAt = wallMillis.get();
        long completed = nanoTime.get();
        elapse(Duration.ofSeconds(56));
        sink.finishAt(sent, completed, completedAt, true, 11, 11);
        assertThat(sink.completedMinutes()).isEmpty();

        elapse(Duration.ofSeconds(59));
        assertThat(sink.completedMinutes()).containsExactly(
                new NodeMinuteTimer.Reading(60_000, 1, Duration.ofSeconds(10).toNanos(), 11, 0, 0, 11));
    }

    private void elapse(Duration duration) {
        wallMillis.addAndGet(duration.toMillis());
        nanoTime.addAndGet(duration.toNanos());
    }
}
