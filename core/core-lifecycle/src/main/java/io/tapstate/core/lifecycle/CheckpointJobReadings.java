package io.tapstate.core.lifecycle;

import java.util.Map;

/** Operator readings projected from one live job collection for a running checkpoint publication. */
public record CheckpointJobReadings(Map<String, Long> gaps, Map<String, Long> stalls,
        Map<String, Long> discarded, Map<String, Long> rebuildDone, Map<String, Long> rebuildExpected,
        Map<String, Long> aggregates) {}
