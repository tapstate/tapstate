package io.tapstate.runtime.engine;

import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.SrsStoreReading;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads back what each change ring's source left among a job's statistics about the durable store behind the
 * ring, under the names {@link SrsStoreReading} declares.
 */
public final class SrsStoreReadings {

    private SrsStoreReadings() {
    }

    /**
     * Each ring's reading in {@code collected}; a ring with no complete reading is absent. A ring's source is one
     * processor, so its counts come from one member, and each number is kept at its highest as the per-chain
     * readings are.
     */
    public static Map<String, SrsStoreReading> readings(JobMetrics collected) {
        Map<String, Map<String, Long>> byRing = new HashMap<>();
        for (String metric : collected.metrics()) {
            for (Measurement measurement : collected.get(metric)) {
                String ring = measurement.tag(SrsStoreReading.RING_TAG);
                if (ring != null) {
                    byRing.computeIfAbsent(ring, ignored -> new HashMap<>())
                            .merge(metric, measurement.value(), Math::max);
                }
            }
        }
        Map<String, SrsStoreReading> readings = new HashMap<>();
        byRing.forEach((ring, values) -> {
            List<Long> trips = buckets(values, SrsStoreReading.LOAD_ROUND_TRIPS, HistogramBounds.SRS_LOAD_ROUND_TRIPS);
            List<Long> appends = buckets(values, SrsStoreReading.APPEND_NANOS, HistogramBounds.SRS_APPEND_DURATION);
            if (trips == null || appends == null || !values.keySet().containsAll(List.of(SrsStoreReading.COUNTING_SINCE,
                    SrsStoreReading.LOAD_NANOS, SrsStoreReading.LOAD_ROUND_TRIPS, SrsStoreReading.APPEND_NANOS))) {
                return;
            }
            readings.put(ring, new SrsStoreReading(values.get(SrsStoreReading.LOAD_NANOS),
                    HistogramBounds.SRS_LOAD_ROUND_TRIPS.value(total(trips),
                            values.get(SrsStoreReading.LOAD_ROUND_TRIPS), trips),
                    HistogramBounds.SRS_APPEND_DURATION.value(total(appends),
                            values.get(SrsStoreReading.APPEND_NANOS) / 1_000_000_000.0, appends),
                    Instant.ofEpochMilli(values.get(SrsStoreReading.COUNTING_SINCE))));
        });
        return readings;
    }

    private static List<Long> buckets(Map<String, Long> values, String name, HistogramBounds bounds) {
        List<Long> counts = new ArrayList<>(bounds.buckets());
        for (int i = 0; i < bounds.buckets(); i++) {
            Long count = values.get(name + i);
            if (count == null) {
                return null;
            }
            counts.add(count);
        }
        return counts;
    }

    private static long total(List<Long> counts) {
        return counts.stream().mapToLong(Long::longValue).sum();
    }
}
