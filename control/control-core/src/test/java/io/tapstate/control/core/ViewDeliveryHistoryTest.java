package io.tapstate.control.core;

import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.spi.store.RateHistoryStore;
import java.time.Duration;
import java.time.Clock;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class ViewDeliveryHistoryTest {
    private RateHistoryStore.Entry point(int minute, long execution, long count, long millis) {
        var at = Instant.EPOCH.plusSeconds(60L * minute);
        return new RateHistoryStore.Entry(new RateHistoryStore.Key(at, "key" + minute),
                new RateSample("copy", at, Map.of(CdcDeliveryTotals.COUNT_METRIC, count,
                        CdcDeliveryTotals.TOTAL_MILLIS_METRIC, millis), Map.of("orders", 99L),
                        Instant.EPOCH, new RateSample.StartupEvidence(1, execution, null)));
    }

    @Test void usesOnlyConfirmedDeltasFromTheCurrentAttemptAndBreaksAtMissingIntervals() {
        var points = ViewDeliveryHistory.points(List.of(point(0, 2, 1, 200), point(1, 3, 3, 400),
                point(2, 3, 5, 900), point(3, 3, 5, 900), point(6, 3, 7, 1600), point(7, 3, 8, 1600)),
                new RateSample.StartupEvidence(1, 3, Instant.EPOCH), Duration.ofMinutes(1));
        assertThat(points).extracting(ViewHealth.Delivery::averageMillis).containsExactly(null, 250.0, null, null, 0.0);
        assertThat(points.get(1).samples()).isEqualTo("2");
    }

    @Test void anExecutionChangeOrTruncatedReadCannotSpliceDeliveryIntervals() {
        var history = new HistoryTestSupport.MutableHistory();
        var clock = Clock.fixed(Instant.EPOCH.plusSeconds(180), ZoneOffset.UTC);
        var current = new RateSample.StartupEvidence(1, 2, null);
        var next = new RateSample.StartupEvidence(1, 3, null);
        history.add(point(0, 2, 1, 100).sample());
        history.add(point(1, 2, 3, 600).sample());
        var cadence = Duration.ofMinutes(1);
        assertThat(new ViewDeliveryHistory(history, clock, cadence, id -> null).apply("copy")).isEmpty();
        assertThat(history.requestedLimits()).isEmpty();
        var changing = new AtomicReference<>(current);
        assertThat(new ViewDeliveryHistory(history, clock, cadence, id -> changing.getAndSet(next)).apply("copy")).isEmpty();
        var stable = new ViewDeliveryHistory(history, clock, cadence, id -> current);
        assertThat(stable.apply("copy")).extracting(ViewHealth.Delivery::averageMillis).containsExactly(null, 250.0);
        for (int i = 0; i < 127; i++) history.add(point(2, 2, 4, 850).sample());
        assertThat(stable.apply("copy")).isEmpty();
        assertThat(history.requestedLimits()).containsExactly(128, 128, 128);
    }
}
