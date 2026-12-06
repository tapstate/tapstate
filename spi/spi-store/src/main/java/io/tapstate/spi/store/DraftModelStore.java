package io.tapstate.spi.store;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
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

    /** A revision can be refreshed again when its discovered source model changes. */
    record Refresh(long revision, UUID generation, String planFingerprint) {
        private static final UUID RETIRED = new UUID(0, 0);
        public static Refresh retired(long revision) { return new Refresh(revision, RETIRED, null); }
        public boolean retired() { return RETIRED.equals(generation); }

        public Refresh {
            if (revision < 1) throw new IllegalArgumentException("draft revision must be positive");
            Objects.requireNonNull(generation, "generation");
            if (planFingerprint != null && !Snapshot.HASH.matcher(planFingerprint).matches()) {
                throw new IllegalArgumentException("invalid refresh plan fingerprint");
            }
        }
    }

    record Output(String node, String table, String stream) {
        public Output {
            if (Objects.requireNonNull(node, "node").isBlank()) throw new IllegalArgumentException("node is blank");
        }
    }

    enum Phase { QUEUED, DERIVING, READY, BLOCKED, FAILED }

    record Progress(Output output, String inputFingerprint, UUID version, Phase phase,
            String modelId, String diagnostic, Instant leaseUntil) {
        public Progress {
            Objects.requireNonNull(output);
            Objects.requireNonNull(version);
            Objects.requireNonNull(phase);
            if (!Snapshot.HASH.matcher(inputFingerprint).matches()) throw new IllegalArgumentException("invalid input fingerprint");
            if ((phase == Phase.READY) != (modelId != null)) throw new IllegalArgumentException("only ready outputs have a model");
            if ((phase == Phase.DERIVING) != (leaseUntil != null)) throw new IllegalArgumentException("only working outputs have a lease");
            if (modelId != null && !Snapshot.HASH.matcher(modelId).matches()) throw new IllegalArgumentException("invalid model ID");
        }
    }

    Optional<Refresh> current(String pipelineId);

    /** Install a new generation only if the observed predecessor still owns this Pipeline. */
    boolean begin(String pipelineId, Refresh previous, Refresh next);

    /** Retain a deletion fence so older same-revision workers cannot reinstall a current generation. */
    boolean retire(String pipelineId, long deletedRevision);

    /** Remove one bounded page outside the current generation. True requests another cleanup pass. */
    boolean pruneProgress(String pipelineId);

    /** Every requested output now has a progress slot, including queued and blocked outputs. */
    boolean sealManifest(String pipelineId, Refresh generation);

    /** Compare the per-output attempt version. A new edit or another attempt invalidates a stale worker. */
    boolean recordProgress(String pipelineId, Refresh generation, UUID previousVersion, Progress next);

    /** Read progress for one generation. An empty selection asks for all of its outputs. */
    List<Progress> progress(String pipelineId, Refresh generation, Set<Output> outputs);

    record ReadView(Refresh refresh, boolean manifestComplete, List<Progress> progress, Map<String, Snapshot> models) {
        public ReadView {
            progress = List.copyOf(progress);
            models = Map.copyOf(models);
        }
    }

    /** Read the revision, selected per-stream status and referenced immutable snapshots in one store observation. */
    default Optional<ReadView> readNodes(String pipelineId, long revision, Set<String> nodes) {
        return readNodes(pipelineId, revision, nodes, null);
    }

    Optional<ReadView> readNodes(String pipelineId, long revision, Set<String> nodes, String table);

    record SweepCursor(String pipeline, String modelId) {}
    /** One bounded snapshot-header page. Null starts or completes a full sweep of the current store owner. */
    SweepCursor sweepExpired(SweepCursor after);

    enum Claim { ACQUIRED, BUSY, READY, SUPERSEDED }

    /** Expiry is measured by the database. A later attempt fences both completion and release. */
    Claim claim(String pipelineId, long revision, String modelId, UUID attempt, java.time.Duration lease);
    /** Extend an existing calculation only while this exact attempt owns it. Never acquire or recreate it. */
    boolean renew(String pipelineId, String modelId, UUID attempt, java.time.Duration lease);
    boolean complete(String pipelineId, Snapshot snapshot, UUID attempt);
    /** Optional, reconstructible editor state. The public snapshot remains immutable and independently readable. */
    record SavedStage(String modelJson, String stateJson) {}
    boolean complete(String pipelineId, Snapshot snapshot, UUID attempt, String stateJson);
    Map<String, SavedStage> stages(String pipelineId, Set<String> modelIds);

    boolean release(String pipelineId, String modelId, UUID attempt);

    /** Repeated submissions of the same identity must agree with the stored model. */
    void put(String pipelineId, Snapshot snapshot);

    /** Check which models exist without loading their field payloads. */
    Set<String> existing(String pipelineId, Set<String> modelIds);

    /** A single bounded lookup for a set of materialized models in the caller's Pipeline. */
    Map<String, Snapshot> get(String pipelineId, Set<String> modelIds);
}
