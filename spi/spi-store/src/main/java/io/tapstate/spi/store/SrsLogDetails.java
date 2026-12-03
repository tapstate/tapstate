package io.tapstate.spi.store;

import java.time.LocalDate;
import java.util.Map;

/** Bounded status for one table in a shared log collection. */
public record SrsLogDetails(String collection, Long collectionRows, Long collectionBytes, Long firstReadable,
                            Long largestWritten, Long firstEventTime, Long lastEventTime, Long lastDurableTime,
                            Map<LocalDate, Long> dailyCounts, io.tapstate.core.lifecycle.ObservationFailure failure) {
    public SrsLogDetails(String collection, Long collectionRows, Long collectionBytes, Long firstReadable,
            Long largestWritten, Long firstEventTime, Long lastEventTime, Long lastDurableTime, Map<LocalDate, Long> dailyCounts) {
        this(collection, collectionRows, collectionBytes, firstReadable, largestWritten, firstEventTime, lastEventTime,
                lastDurableTime, dailyCounts, null);
    }
    public SrsLogDetails { dailyCounts = Map.copyOf(dailyCounts); }

    public SrsLogDetails withFailure(io.tapstate.core.lifecycle.ObservationFailure reported) {
        return new SrsLogDetails(collection, collectionRows, collectionBytes, firstReadable, largestWritten,
                firstEventTime, lastEventTime, lastDurableTime, dailyCounts, reported);
    }
}
