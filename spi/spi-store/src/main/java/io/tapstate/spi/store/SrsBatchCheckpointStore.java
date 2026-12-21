package io.tapstate.spi.store;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** A derived index of source positions covered by a committed shared log checkpoint. */
public interface SrsBatchCheckpointStore {
    int MAX_BATCHES = 128;
    long MAX_EVIDENCE_BYTES = 4L * 1024 * 1024;

    /** Conservative UTF-8 and document overhead budget for one original token and its table vector. */
    static long evidenceBytes(String chain, String capture, SrsCaptureCheckpoint batch) {
        long bytes = 512L + 3L * (2L * chain.length() + capture.length() + batch.position().token().length());
        for (String table : batch.tables().keySet()) bytes += 64L + 3L * table.length();
        return bytes;
    }

    SrsBatchCheckpointStore NONE = new SrsBatchCheckpointStore() {
        @Override public boolean available() { return false; }
        @Override public void index(String chain, WorkloadClaimFence fence, List<SrsCaptureCheckpoint> batches,
                SrsCaptureCheckpoint coveredBy, Instant committedAt) {}
        @Override public Optional<Map<String, Long>> exact(String chain, String captureId, String token, Set<String> tables) {
            return Optional.empty();
        }
    };

    default boolean available() { return true; }

    /** Publishes only evidence from the original owner's already committed checkpoint transaction. */
    void index(String chain, WorkloadClaimFence fence, List<SrsCaptureCheckpoint> batches,
            SrsCaptureCheckpoint coveredBy, Instant committedAt);

    /** Resolves the exact token for the requested tables without inspecting event bodies. */
    Optional<Map<String, Long>> exact(String chain, String captureId, String token, Set<String> tables);

    /** Maintenance shares the log's effective version and original CAPTURE authority. */
    default void prune(String chain, long policyRevision, Instant now, WorkloadClaimFence fence) {}
}
