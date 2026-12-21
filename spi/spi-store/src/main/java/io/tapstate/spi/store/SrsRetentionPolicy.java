package io.tapstate.spi.store;

import java.util.Map;

/** The current effective event retention for the tables of one physical SRS chain. */
public record SrsRetentionPolicy(long revision, Map<String, Integer> daysByTable, boolean trimOnly) {
    public SrsRetentionPolicy {
        daysByTable = Map.copyOf(daysByTable);
        if (revision < 1 || daysByTable.isEmpty()
                || daysByTable.entrySet().stream().anyMatch(entry -> entry.getKey().isBlank() || entry.getValue() < 1)) {
            throw new IllegalArgumentException("invalid SRS retention policy");
        }
    }
}
