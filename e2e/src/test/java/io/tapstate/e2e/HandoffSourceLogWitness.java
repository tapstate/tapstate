package io.tapstate.e2e;

import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimStore;
import org.bson.Document;

import java.time.Duration;
import java.util.List;
import java.util.Map;

final class HandoffSourceLogWitness {
    private HandoffSourceLogWitness() {}

    static String chainOf(StoreDocuments documents, WorkloadClaimKey capture) {
        var matches = documents.miningChainIds().stream()
                .filter(chain -> {
                    var stored = documents.chain(chain);
                    return stored != null && capture.resourceId().equals(stored.getString("captureId"));
                }).toList();
        if (matches.size() != 1) {
            throw new AssertionError("expected one chain for " + capture + ", found " + matches);
        }
        return matches.getFirst();
    }

    static void closeLastSource(ControlPlane control, String sourceId, String sourceUri, String table,
            StoreDocuments documents, String chain, WorkloadClaimStore claims, WorkloadClaimKey capture,
            Duration bound) {
        var live = claims.read(capture).filter(reading -> reading.leased()).orElseThrow(
                () -> new AssertionError("expected live capture before closing its Source: " + capture)).claim();
        var beforeClose = documents.chain(chain);
        var policy = beforeClose == null ? null : beforeClose.get("retentionPolicy", Document.class);
        if (beforeClose == null || !capture.resourceId().equals(beforeClose.getString("captureId"))
                || policy != null && Boolean.TRUE.equals(policy.get("trimOnly"))) {
            throw new AssertionError("expected the live chain before Source shutdown: " + beforeClose);
        }
        var path = "/api/sources/" + sourceId;
        var saved = control.sourceResponse("GET", path, null, null);
        if (saved.statusCode() != 200) {
            throw new AssertionError("read Source before disabling its log: " + saved.statusCode() + " " + saved.body());
        }
        var stopped = control.sourceResponse("PUT", path, Map.of(
                "id", sourceId, "connector", "mongodb", "mode", "cdc", "config", Map.of("uri", sourceUri),
                "tables", List.of(Map.of("type", "literal", "name", table)), "srs", Map.of("enabled", false)),
                saved.headers().firstValue("ETag").orElseThrow());
        if (stopped.statusCode() != 200) {
            throw new AssertionError("disable Source log: " + stopped.statusCode() + " " + stopped.body());
        }
        Await.until("the physical log to retire and its original capture claim to be retained but released", bound,
                () -> claims.read(capture).filter(reading -> retired(documents.chain(chain), live, reading)).isPresent(),
                () -> "source=" + control.srsDetails(sourceId, "") + ", chain=" + documents.chain(chain)
                        + ", capture=" + claims.read(capture));
    }

    static boolean retired(Document chain, WorkloadClaim live, WorkloadClaimReading reading) {
        var policy = chain == null ? null : chain.get("retentionPolicy", Document.class);
        return policy != null && Boolean.TRUE.equals(policy.get("trimOnly"))
                && live.key().resourceId().equals(chain.getString("captureId"))
                && sameFence(chain.get("captureFence", Document.class), live)
                && !reading.leased()
                && reading.claim().key().equals(live.key())
                && reading.claim().claimGeneration() > live.claimGeneration()
                && sameFence(policy.get("trimFence", Document.class), reading.claim());
    }

    private static boolean sameFence(Document fence, WorkloadClaim claim) {
        return fence != null
                && claim.key().clusterId().equals(fence.getString("clusterId"))
                && claim.key().type().name().equals(fence.getString("resourceType"))
                && claim.key().resourceId().equals(fence.getString("resourceId"))
                && claim.owner().nodeId().equals(fence.getString("ownerNodeId"))
                && claim.owner().bootId().equals(fence.getString("ownerBootId"))
                && Long.valueOf(claim.claimGeneration()).equals(fence.getLong("claimGeneration"));
    }
}
