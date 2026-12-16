package io.tapstate.core.lifecycle;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Target-confirmed incremental event watermarks for a pipeline: {@code bySource} records the newest
 * settled incremental event timestamp per {@code SourceRef.binding()}, and {@code at} is the minimum
 * across {@code bySource} (so restarting from {@code at} does not miss events from a lagging source).
 */
public record LastIncrementalEvent(Instant at, Map<String, Instant> bySource) {

    public LastIncrementalEvent {
        Objects.requireNonNull(at, "at");
        Objects.requireNonNull(bySource, "bySource");
        if (bySource.isEmpty()) {
            throw new IllegalArgumentException("lastIncrementalEvent.bySource must not be empty");
        }
        at = at.truncatedTo(ChronoUnit.MILLIS);
        TreeMap<String, Instant> sorted = new TreeMap<>();
        Instant min = null;
        for (Map.Entry<String, Instant> entry : bySource.entrySet()) {
            String binding = Objects.requireNonNull(entry.getKey(), "source binding");
            if (binding.isBlank()) {
                throw new IllegalArgumentException("source binding must not be blank");
            }
            Instant value = Objects.requireNonNull(entry.getValue(), "source timestamp")
                    .truncatedTo(ChronoUnit.MILLIS);
            sorted.put(binding, value);
            if (min == null || value.isBefore(min)) {
                min = value;
            }
        }
        if (!at.equals(min)) {
            throw new IllegalArgumentException(
                    "lastIncrementalEvent.at (" + at + ") must equal the minimum timestamp across bySource (" + min + ")");
        }
        bySource = Collections.unmodifiableMap(new LinkedHashMap<>(sorted));
    }

    /** Builds a watermark from per-source instants, or returns {@code null} when empty. */
    public static LastIncrementalEvent of(Map<String, Instant> bySource) {
        if (bySource == null || bySource.isEmpty()) {
            return null;
        }
        Instant min = null;
        TreeMap<String, Instant> sorted = new TreeMap<>();
        for (Map.Entry<String, Instant> entry : bySource.entrySet()) {
            String binding = Objects.requireNonNull(entry.getKey(), "source binding");
            if (binding.isBlank()) {
                throw new IllegalArgumentException("source binding must not be blank");
            }
            Instant value = Objects.requireNonNull(entry.getValue(), "source timestamp")
                    .truncatedTo(ChronoUnit.MILLIS);
            sorted.put(binding, value);
            if (min == null || value.isBefore(min)) {
                min = value;
            }
        }
        return new LastIncrementalEvent(min, sorted);
    }

    /**
     * Merges newly settled per-source incremental event times (epoch milliseconds) monotonically into
     * {@code previous}, retaining the highest timestamp per source binding and recomputing {@code at}.
     */
    public static LastIncrementalEvent merge(LastIncrementalEvent previous, Map<String, Long> settledMillisBySource) {
        if (settledMillisBySource == null || settledMillisBySource.isEmpty()) {
            return previous;
        }
        Map<String, Instant> merged = new LinkedHashMap<>();
        if (previous != null) {
            merged.putAll(previous.bySource());
        }
        boolean changed = false;
        for (Map.Entry<String, Long> entry : settledMillisBySource.entrySet()) {
            String binding = entry.getKey();
            Long millis = entry.getValue();
            if (binding == null || binding.isBlank() || millis == null || millis <= 0) {
                continue;
            }
            Instant candidate = Instant.ofEpochMilli(millis);
            Instant existing = merged.get(binding);
            if (existing == null || candidate.isAfter(existing)) {
                merged.put(binding, candidate);
                changed = true;
            }
        }
        if (merged.isEmpty()) {
            return null;
        }
        return !changed && previous != null ? previous : of(merged);
    }
}
