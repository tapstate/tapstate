package io.tapstate.spi.store;

import io.tapstate.core.common.JsonWriter;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** Immutable inputs describing the execution environment of one whole member pool. */
public record ClusterExecutionProfile(Map<String, String> inputs) {
    public ClusterExecutionProfile {
        inputs = Collections.unmodifiableMap(new TreeMap<>(inputs));
        if (inputs.isEmpty() || inputs.entrySet().stream().anyMatch(entry -> entry.getKey().isBlank()
                || entry.getValue() == null || entry.getValue().isBlank())) {
            throw new IllegalArgumentException("execution profile inputs must be present");
        }
    }

    public String hash() {
        return ContentHash.of(JsonWriter.write(List.of(1, inputs)).getBytes(StandardCharsets.UTF_8));
    }

    public record Admission(WorkloadClaimAttempt attempt, long generation, String hash) { }
}
