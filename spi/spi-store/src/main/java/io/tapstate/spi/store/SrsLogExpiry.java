package io.tapstate.spi.store;

import java.time.Instant;

/** Optional detail for logs that can distinguish expiry progress from completion. */
public interface SrsLogExpiry extends SrsLogStore {
    /** Progress invalidates model reclamation. Only a completed scan can enter the idle interval. */
    record Result(boolean trimmed, boolean pending) {}

    Result trimExpiredTurn(String chain, String ring, String table, long policyRevision, Instant now,
                           WorkloadClaimFence originalCaptureFence);

    @Override
    default boolean trimExpired(String chain, String ring, String table, long policyRevision, Instant now,
                                WorkloadClaimFence originalCaptureFence) {
        return trimExpiredTurn(chain, ring, table, policyRevision, now, originalCaptureFence).trimmed();
    }
}
