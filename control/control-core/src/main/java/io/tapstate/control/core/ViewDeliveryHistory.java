package io.tapstate.control.core;

import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.spi.store.RateHistoryStore;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Confirmed event-to-write duration for a single-output execution. An empty interval breaks the line. */
public final class ViewDeliveryHistory implements Function<String, List<ViewHealth.Delivery>> {
    private final RateHistoryStore history;
    private final Clock clock;
    private final Duration interval;
    private final Function<String, RateSample.StartupEvidence> current;

    public ViewDeliveryHistory(RateHistoryStore history, Clock clock, Duration interval,
            Function<String, RateSample.StartupEvidence> current) {
        this.history = history;
        this.clock = clock;
        this.interval = interval;
        this.current = current;
    }

    @Override public List<ViewHealth.Delivery> apply(String pipeline) {
        var execution = current.apply(pipeline);
        if (execution == null) return List.of();
        var end = clock.instant();
        var start = end.minus(interval.multipliedBy(61));
        var page = history.readPage(pipeline, start, end, null, 128);
        if (page.hasMore() || !execution.sameExecution(current.apply(pipeline))) return List.of();
        return points(page.entries(), execution, interval);
    }

    static List<ViewHealth.Delivery> points(List<RateHistoryStore.Entry> entries,
            RateSample.StartupEvidence execution, Duration interval) {
        var result = new ArrayList<ViewHealth.Delivery>();
        RateSample previous = null;
        for (var entry : entries) {
            var sample = entry.sample();
            if (!execution.sameExecution(sample.startupEvidence())) {
                previous = null;
                continue;
            }
            var at = sample.observedAt();
            var elapsed = previous == null ? Duration.ZERO : Duration.between(previous.observedAt(), at);
            var delta = previous != null && previous.countingSince() != null
                    && previous.countingSince().equals(sample.countingSince())
                    && elapsed.isPositive() && elapsed.compareTo(interval.multipliedBy(2)) < 0
                    ? HistoryAggregator.cdcDelta(previous, sample, previous.observedAt(), null)
                    : io.tapstate.core.lifecycle.CdcDeliveryTotals.ZERO;
            result.add(new ViewHealth.Delivery(at.toString(), Long.toString(delta.count()),
                    delta.count() > 0 ? (double) delta.totalMillis() / delta.count() : null));
            previous = sample;
        }
        return List.copyOf(result);
    }
}
