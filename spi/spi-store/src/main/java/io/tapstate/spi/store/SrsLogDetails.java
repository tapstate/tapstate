package io.tapstate.spi.store;

import java.time.LocalDate;
import java.util.Map;

/** Bounded status for one table in a shared log collection. */
public record SrsLogDetails(String collection, Long collectionRows, Long collectionBytes, Long firstReadable,
                            Long largestWritten, Long firstEventTime, Long lastEventTime, Long lastDurableTime,
                            Map<LocalDate, Long> dailyCounts) {
    public SrsLogDetails { dailyCounts = Map.copyOf(dailyCounts); }
}
