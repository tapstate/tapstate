package io.tapstate.spi.store;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/** Immutable authoring models addressed within a Pipeline. The caller owns the versioned model encoding. */
public interface DraftModelStore {
    record Snapshot(String modelId, String node, String stream, String targetTable,
            String inputFingerprint, int ruleVersion, String modelJson) {
        private static final Pattern HASH = Pattern.compile("[0-9a-f]{64}");

        public Snapshot {
            if (!HASH.matcher(modelId).matches() || !HASH.matcher(inputFingerprint).matches()) {
                throw new IllegalArgumentException("model identity and input fingerprint must be SHA-256 digests");
            }
            if (Objects.requireNonNull(node, "node").isBlank() || ruleVersion < 1) {
                throw new IllegalArgumentException("model node and positive rule version required");
            }
            Objects.requireNonNull(modelJson, "modelJson");
        }
    }

    /** Repeated submissions of the same identity must agree with the stored model. */
    void put(String pipelineId, Snapshot snapshot);

    /** A single bounded lookup for a set of materialized models in the caller's Pipeline. */
    Map<String, Snapshot> get(String pipelineId, Set<String> modelIds);
}
