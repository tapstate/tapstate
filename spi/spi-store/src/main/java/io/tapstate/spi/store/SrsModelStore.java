package io.tapstate.spi.store;

import io.tapstate.core.common.TapstateException;
import java.util.Map;
import java.util.Optional;

/** Actual models are durable before events may refer to them; publication never overwrites a version. */
public interface SrsModelStore {
    /** Historical limit retained for source compatibility only. Model retention follows durable references. */
    @Deprecated(forRemoval = false)
    long RETAINED_MODEL_BUDGET_BYTES = 1024L * 1024L;

    /** Result of a fenced reclaim pass, including the token observed inside the reclaim transaction when supported. */
    record ReclaimResult(long deleted, String observedToken) {}

    /** Reclaims a bounded batch of entire closed contexts only after every durable reference is gone. */
    default long reclaim(String miningChainId, WorkloadClaimFence originalCapture) {
        throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /** Reclaims eligible contexts and returns the exact reclaim token verified inside the reclaim transaction. */
    default ReclaimResult reclaimWithToken(String miningChainId, WorkloadClaimFence originalCapture) {
        return new ReclaimResult(reclaim(miningChainId, originalCapture), null);
    }

    /** Keeps the original operation authorization before and after every callback attempt. */
    SrsModelStore guardedBy(Runnable requireActive);

    /**
     * Explicitly publishes the initial actual model for one allocated capture context. An existing exact
     * version zero retains its original introduction sequence; known missing control or body is never repaired.
     * This is a fenced write command, not a relaxed historical existence query.
     */
    default SrsModel publishInitial(SrsModelKey key, String ring, SourceTable actual, WorkloadClaimFence originalCapture) {
        throw new TapstateException(IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain", key.miningChainId(), "table", key.table(), "version", String.valueOf(key.modelVersion())), null);
    }

    /**
     * Publishes a real observation or revalidates an already published compatible observation under
     * this exact context and fence. Reuse never rewrites the immutable body or creates missing history.
     * Implementations without observation reuse retain strict initial-publication behavior.
     */
    default SrsModel publishObservedInitial(SrsModelKey key, String ring, SourceTable observed,
            WorkloadClaimFence originalCapture, SourceModelComparison comparison) {
        return publishInitial(key, ring, observed, originalCapture);
    }

    /** One source session's fixed initial observations; each key remains in its original capture context. */
    record InitialObservation(String ring, SourceTable table) {
        public InitialObservation {
            java.util.Objects.requireNonNull(ring, "ring");
            java.util.Objects.requireNonNull(table, "table");
        }
    }

    /** Exact baseline bodies read together when the adapter supports a coherent snapshot. */
    default Map<SrsModelKey, SrsModel> requireAll(java.util.Set<SrsModelKey> keys) {
        var result = new java.util.LinkedHashMap<SrsModelKey, SrsModel>();
        for (var key : java.util.Set.copyOf(keys)) result.put(key, require(key));
        return Map.copyOf(result);
    }

    /**
     * Publishes one session's observations after the caller has compared every original baseline.
     * A native implementation freezes proposals before its publication transaction can retry.
     * Results are usable only after the entire call succeeds; no callback-local state is exposed.
     */
    default Map<SrsModelKey, SrsModel> publishObservedInitials(Map<SrsModelKey, InitialObservation> observations,
            WorkloadClaimFence originalCapture, SourceModelComparison comparison) {
        var result = new java.util.LinkedHashMap<SrsModelKey, SrsModel>();
        for (var entry : Map.copyOf(observations).entrySet()) {
            var observation = entry.getValue();
            var saved = comparison == SourceModelComparison.DECLARED_STRUCTURE
                    ? publishInitial(entry.getKey(), observation.ring(), observation.table(), originalCapture)
                    : publishObservedInitial(entry.getKey(), observation.ring(), observation.table(), originalCapture, comparison);
            result.put(entry.getKey(), saved);
        }
        return Map.copyOf(result);
    }

    /** Each table/capture starts at actual version zero and advances by one; identical captured retries are safe. */
    SrsModel publish(SrsModel model, WorkloadClaimFence captureFence);

    /**
     * Reads published structural candidates for the first preparation of a new snapshot, in one cache snapshot.
     * Empty means at least one requested table has not published any model yet; known missing facts fail closed.
     * Callers must compare actual same-session metadata and durably pin the returned exact keys before reading rows.
     * This grants no capture authority or event-range proof, and must never replace saved snapshot references.
     */
    Optional<Map<String, SrsModel>> publishedForNewSnapshot(String miningChainId, Map<String, String> tableRings);

    /**
     * Resolve the exact model used by one hot or replayed event. The original recorded CAPTURE fence,
     * ring and sequence must belong to that model's retained effective range; the capture need not still
     * be live for historical replay. The caller's original reader lifecycle is retained by guardedBy.
     * This reads existing facts only and never publishes or falls back to a discovery result.
     */
    SrsModel requireEvent(SrsModelKey expected, String ringName, long sequence, WorkloadClaimFence originalCapture);

    /** Historical lookup is exact, never a request for the latest discovery result. */
    Optional<SrsModel> load(SrsModelKey key);

    default SrsModel require(SrsModelKey key) {
        return load(key).orElseThrow(() -> new TapstateException(IoError.SRS_MODEL_UNAVAILABLE,
                Map.of("chain", key.miningChainId(), "table", key.table(), "version", String.valueOf(key.modelVersion())), null));
    }
}
