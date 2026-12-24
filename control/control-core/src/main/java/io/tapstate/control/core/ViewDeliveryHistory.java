package io.tapstate.control.core;

import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.spi.store.RateHistoryStore;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.canonical.CanonicalHash;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/** Confirmed event-to-write duration for a single-output execution. An empty interval breaks the line. */
public final class ViewDeliveryHistory implements Function<ViewDeliveryHistory.Selection, List<ViewHealth.Delivery>> {
    /** The deployed copy and the catalog output must describe the same three declarations. */
    public record Selection(String pipeline, String definition) {
        public static Selection of(PipelineResource pipeline, Resource input, Resource target) {
            return new Selection(pipeline.id(), CanonicalHash.ofText(
                    CanonicalHash.of(pipeline) + CanonicalHash.of(input) + CanonicalHash.of(target)));
        }
    }

    private final RateHistoryStore history;
    private final Clock clock;
    private final Duration interval;
    private final Function<Selection, RateSample.StartupEvidence> current;

    public ViewDeliveryHistory(RateHistoryStore history, Clock clock, Duration interval,
            Function<Selection, RateSample.StartupEvidence> current) {
        this.history = history;
        this.clock = clock;
        this.interval = interval;
        this.current = current;
    }

    @Override public List<ViewHealth.Delivery> apply(Selection selection) {
        var execution = current.apply(selection);
        if (execution == null) return List.of();
        var end = clock.instant();
        var start = end.minus(interval.multipliedBy(61));
        var page = history.readPage(selection.pipeline(), start, end, null, 128);
        if (page.hasMore() || !execution.sameExecution(current.apply(selection))) return List.of();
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
            var delta = previous != null && comparable(previous, sample)
                    && elapsed.isPositive() && elapsed.compareTo(interval.multipliedBy(2)) < 0
                    ? HistoryAggregator.cdcDelta(previous, sample, previous.observedAt(), null)
                    : CdcDeliveryTotals.ZERO;
            result.add(new ViewHealth.Delivery(at.toString(), Long.toString(delta.count()),
                    delta.count() > 0 ? (double) delta.totalMillis() / delta.count() : null));
            previous = sample;
        }
        return List.copyOf(result);
    }

    private static boolean comparable(RateSample previous, RateSample current) {
        if (previous.countingSince() != null) return previous.countingSince().equals(current.countingSince());
        return Long.valueOf(0L).equals(previous.counters().get(CdcDeliveryTotals.COUNT_METRIC))
                && Long.valueOf(0L).equals(previous.counters().get(CdcDeliveryTotals.TOTAL_MILLIS_METRIC));
    }
}
