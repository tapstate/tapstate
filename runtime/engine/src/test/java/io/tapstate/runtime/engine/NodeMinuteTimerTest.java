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
                new NodeMinuteTimer.Reading(60_000, 1, Duration.ofSeconds(10).toNanos(), 11, 0, 0, 11, 0, 0, 11));
    }

    @Test
    void keepsTheDispatchQueueAndConnectorReceiptInTheirOwnMinutes() {
        var sink = new NodeMinuteTimer(wallMillis::get, nanoTime::get, NodeMetricReads.Mode.ACK);
        long dispatched = sink.begin();
        sink.recordQueue(wallMillis.get(), 2, 4_000_000);
        elapse(Duration.ofSeconds(7));
        sink.finishAt(dispatched, nanoTime.get(), wallMillis.get(), true, 2, 2);
        elapse(Duration.ofMinutes(2));
        assertThat(sink.completedMinutes()).containsExactly(
                new NodeMinuteTimer.Reading(0, 0, 0, 0, 0, 0, 0, 2, 4_000_000),
                new NodeMinuteTimer.Reading(60_000, 1, Duration.ofSeconds(7).toNanos(), 2, 0, 0, 2, 0, 0, 2));
    }

    @Test
    void keepsSourceBatchAndBusinessOutputsIndependentAcrossWindows() {
        var source = new NodeMinuteTimer(wallMillis::get, nanoTime::get, NodeMetricReads.Mode.SOURCE);
        long started = source.begin();
        elapse(Duration.ofSeconds(2));
        source.finishAt(started, nanoTime.get(), wallMillis.get(), true, 0, 0);
        source.recordEmission(wallMillis.get(), false, 0);
        elapse(Duration.ofSeconds(8));
        source.recordEmission(wallMillis.get(), true, Duration.ofSeconds(8).toNanos());
        elapse(Duration.ofMinutes(1));
        assertThat(source.completedMinutes()).containsExactly(
                new NodeMinuteTimer.Reading(0, 1, Duration.ofSeconds(2).toNanos(), 1, 0, 0, 0, 0, 0, 0),
                new NodeMinuteTimer.Reading(60_000, 0, 0, 1, 0, 0, 0, 1, Duration.ofSeconds(8).toNanos()));
    }

    @Test
    void distinguishesAnObservedIdleWindowFromUnprovedOrRetiredWindows() {
        elapse(Duration.ofSeconds(65));
        var first = new NodeMinuteTimer.Reading(0, 0, 0, 0, 0, 0);
        var second = new NodeMinuteTimer.Reading(60_000, 0, 0, 0, 0, 0);
        assertThat(timer.completedMinutes(true)).containsExactly(first, second);
        assertThat(timer.completedMinutes(false)).isEmpty();

        timer.stop();
        elapse(Duration.ofMinutes(4));
        assertThat(timer.completedMinutes(true)).isEmpty();
    }

    @Test
    void closesOnlyTheObservedTerminalTailAsPartialCoverage() {
        wallMillis.set(70_000);
        nanoTime.set(0);
        timer.finishAt(0, Duration.ofMillis(7).toNanos(), wallMillis.get(), true, 1, 1);
        wallMillis.set(75_000);
        timer.stop();
        timer.finishAt(0, Duration.ofMillis(8).toNanos(), 77_000, true, 1, 1);

        assertThat(timer.completedMinutes()).singleElement().satisfies(reading -> {
            assertThat(reading.startMillis()).isEqualTo(60_000);
            assertThat(reading.coveredToMillis()).isEqualTo(77_000);
            assertThat(reading.successfulInputs()).isEqualTo(2);
        });
    }

    @Test
    void candidateBucketsDistinguishThirtySecondsThreeMinutesAndOverflow() {
        var measured = new NodeMinuteTimer(wallMillis::get, nanoTime::get, NodeMetricReads.Mode.EVENT, true);
        long thirty = Duration.ofSeconds(30).toNanos();
        long threeMinutes = Duration.ofMinutes(3).toNanos();
        long overflow = Duration.ofMinutes(4).toNanos();
        measured.finishAt(0, thirty, 61_000, true, 1, 1);
        measured.finishAt(0, threeMinutes, 62_000, true, 1, 1);
        measured.finishAt(0, overflow, 63_000, false, 1, 0);
        elapse(Duration.ofSeconds(65));

        assertThat(measured.completedMinutes()).singleElement().satisfies(reading -> {
            var bins = reading.distribution();
            var firstBucket = NodeDurationBuckets.bucket(thirty);
            var secondBucket = NodeDurationBuckets.bucket(threeMinutes);
            assertThat(firstBucket).isLessThan(secondBucket);
            assertThat(secondBucket).isLessThan(NodeDurationBuckets.COUNT - 1);
            assertThat(bins.success()[firstBucket]).isOne();
            assertThat(bins.success()[secondBucket]).isOne();
            assertThat(bins.failure()[NodeDurationBuckets.COUNT - 1]).isOne();
            assertThat(NodeDurationBuckets.distribution(2, bins.success())).isNotNull();
            assertThat(NodeDurationBuckets.distribution(3, bins.success())).isNull();
        });
    }

    private void elapse(Duration duration) {
        wallMillis.addAndGet(duration.toMillis());
        nanoTime.addAndGet(duration.toNanos());
    }
}
