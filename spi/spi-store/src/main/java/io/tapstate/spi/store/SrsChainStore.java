package io.tapstate.spi.store;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** Explicit logged-capture control. No method infers a capture claim from a chain name. */
public interface SrsChainStore {
    SrsChainStore guardedBy(Runnable requireActive);

    /** Explicit first preparation only; retained models or consumers prevent recreating a lost root. */
    SrsChainState prepare(String miningChainId, String retention, WorkloadClaimFence originalCaptureFence);

    /** Loads the chain and its exact checkpoint models without synthesizing schema history. */
    Optional<SrsChainState> load(String miningChainId);

    record Status(String captureId, boolean checkpointed, boolean trimOnly) {}

    /** Status of just the named capture chains for one Source summary page. */
    default java.util.Map<String, Status> statuses(Set<String> chains) {
        var results = new java.util.HashMap<String, Status>();
        for (String chain : chains) {
            load(chain).ifPresent(state -> results.put(chain, new Status(state.captureId(), state.checkpoint() != null,
                    retentionPolicy(chain).filter(SrsRetentionPolicy::trimOnly).isPresent())));
        }
        return java.util.Map.copyOf(results);
    }

    default boolean serves(String chain, String captureId, String table) {
        return load(chain).filter(state -> captureId.equals(state.captureId()))
                .map(state -> state.servingTables().contains(table)).orElse(false);
    }

    /** Returns the published subset of the requested page for status display. */
    default Set<String> servingTables(String chain, String captureId, Set<String> candidates) {
        return load(chain).filter(state -> captureId.equals(state.captureId()))
                .map(state -> state.servingTables().stream().filter(candidates::contains)
                        .collect(java.util.stream.Collectors.toUnmodifiableSet())).orElse(Set.of());
    }

    default Optional<SrsRetentionPolicy> retentionPolicy(String chain) { return Optional.empty(); }

    record TrimOnlyChain(String chain, String captureId, SrsRetentionPolicy policy) {}
    record TrimOnlyPage(java.util.List<TrimOnlyChain> chains, String nextChain) {
        public TrimOnlyPage { chains = java.util.List.copyOf(chains); }
    }

    /** Reads one page of authorized stopped chains without loading their model or log payloads. */
    default TrimOnlyPage trimOnlyChains(String afterChain, int limit) { return new TrimOnlyPage(java.util.List.of(), null); }

    /** A policy mutation competes with pruning on the same physical chain control record. */
    default Optional<SrsRetentionPolicy> setRetentionPolicy(String chain, long expectedRevision,
            java.util.Map<String, Integer> effectiveDays, boolean trimOnly, WorkloadClaimFence fence) {
        throw new UnsupportedOperationException("SRS retention policy is not supported");
    }

    /** The named capture opened this epoch and durably accepted a CDC position in it. */
    default boolean hasAcceptedPosition(String miningChainId, WorkloadClaimFence originalCaptureFence) { return false; }

    /** Unions requests under the original live capture claim; an older narrow callback cannot certify them. */
    SrsChainState requestTables(String miningChainId, Set<String> tables, WorkloadClaimFence originalCaptureFence);

    /** A retry of the same expected epoch and original fence returns its allocation, never a later one. */
    OptionalLong openEpoch(String miningChainId, long expectedEpoch, WorkloadClaimFence originalCaptureFence);

    /** Publishes an immutable callback selection only when it covers every current request. */
    boolean publishServingTables(String miningChainId, long epoch, Set<String> tables, WorkloadClaimFence originalCaptureFence);

    /** Publishes only against the consumer revision used to determine the shared table demand. */
    default Optional<SrsChainState> openServingEpochForStartup(String chain, long expectedEpoch,
            long expectedConsumerRevision, Set<String> tables, WorkloadClaimFence fence) {
        return openServingEpoch(chain, expectedEpoch, tables, fence);
    }

    default Optional<SrsChainState> openServingEpoch(String chain, long expectedEpoch, Set<String> tables, WorkloadClaimFence fence) {
        throw new UnsupportedOperationException("combined Capture epoch opening is not supported");
    }

    /** Restores the old subscription after the replacement reader exits before publishing a new table. */
    default Optional<SrsChainState> rollbackUnpublishedExpansion(SrsChainState previous, SrsChainState attempted,
            WorkloadClaimFence fence) { return Optional.empty(); }

    default Optional<SrsChainState> publishServingTablesAndGet(String chain, long epoch, Set<String> tables, WorkloadClaimFence fence) {
        throw new UnsupportedOperationException("Capture serving-state receipt is not supported");
    }

    /** Atomically advance to the last covered position and publish the complete ordered batch evidence. */
    default Optional<SrsChainState> checkpointWithIndex(String chain, long expectedRevision,
            java.util.List<SrsCaptureCheckpoint> batches, WorkloadClaimFence originalCaptureFence) {
        throw new UnsupportedOperationException("atomic checkpoint indexing is not supported");
    }

    /** Original expected revision is fixed across retries; conflict never adopts a newer checkpoint. */
    Optional<SrsChainState> checkpoint(String miningChainId, long expectedRevision,
                                      SrsCaptureCheckpoint checkpoint, WorkloadClaimFence originalCaptureFence);
}
