package io.tapstate.app;

import io.tapstate.runtime.srs.CaptureId;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/** Acquires and maintains CAPTURE claims without confusing them with member or pipeline ownership. */
final class CaptureOwnership {

    record Permit(boolean acquired, WorkloadClaim claim) {

        static Permit unfenced() {
            return new Permit(true, null);
        }

        static Permit denied() {
            return new Permit(false, null);
        }

        WorkloadClaimFence fence() {
            return claim == null ? null : WorkloadClaimFence.from(claim);
        }
    }

    private final String clusterId;
    private final WorkloadOwner owner;
    private final ClusterMembershipGate membership;
    private final ClusterWorkloadClaims claims;
    private final Duration ttl;
    private final boolean fenced;
    private final WorkloadClaimFence node;
    WorkloadClaimFence parentNode() { return node; }

    private CaptureOwnership() {
        this.clusterId = "single";
        this.owner = null;
        this.membership = null;
        this.claims = null;
        this.ttl = Duration.ZERO;
        this.node = null;
        this.fenced = false;
    }

    static CaptureOwnership single() {
        return new CaptureOwnership();
    }

    CaptureOwnership(
            String clusterId,
            WorkloadOwner owner,
            ClusterMembershipGate membership,
            ClusterWorkloadClaims claims,
            Duration ttl) {
        this(clusterId, owner, membership, claims, ttl, null);
    }

    CaptureOwnership(String clusterId, WorkloadOwner owner, ClusterMembershipGate membership,
            ClusterWorkloadClaims claims, Duration ttl, WorkloadClaimFence node) {
        this.node = node;
        this.clusterId = Objects.requireNonNull(clusterId, "clusterId");
        this.owner = Objects.requireNonNull(owner, "owner");
        this.membership = Objects.requireNonNull(membership, "membership");
        this.claims = Objects.requireNonNull(claims, "claims");
        this.ttl = Objects.requireNonNull(ttl, "ttl");
        this.fenced = true;
    }

    /**
     * Whether this member is not admitted to business work right now: no committed membership, or
     * {@code businessEligible()} false. A refusal while this holds need not mean another owner has the capture.
     */
    boolean admissionPending() {
        return fenced && (membership.committed() == null || !membership.businessEligible());
    }

    Permit acquire(CaptureId captureId) { return acquire(captureId,false); }
    Permit acquireInitial(CaptureId captureId) { return acquire(captureId,true); }
    private Permit acquire(CaptureId captureId,boolean initial) {
        Objects.requireNonNull(captureId, "captureId");
        if (!fenced) {
            return Permit.unfenced();
        }
        ClusterMembership current = membership.committed();
        if (current == null) {
            return Permit.denied();
        }
        WorkloadClaimKey key =
                new WorkloadClaimKey(clusterId, WorkloadClaimType.CAPTURE, captureId.value());
        var attempt = node != null ? claims.acquireNodeBackedCapture(key, node, current.revision(), initial)
                : initial ? claims.acquireInitialCapture(key, owner, current.revision(), ttl)
                : claims.acquire(key, owner, current.revision(), ttl);
        return attempt
                .filter(result -> result.acquired() && result.claim().owner().equals(owner))
                .map(result -> new Permit(true, result.claim()))
                .orElseGet(Permit::denied);
    }

    Optional<WorkloadClaim> renew(WorkloadClaim expected) {
        if (!fenced || expected == null) {
            return Optional.ofNullable(expected);
        }
        return claims.renew(expected, ttl);
    }

    void release(WorkloadClaim expected) {
        if (fenced && expected != null) {
            claims.release(expected);
        }
    }

    /** Confirms the exact original local tenure ended; neither expiry nor a closed renewer proves physical isolation. */
    void endTenure(WorkloadClaimFence original) {
        if(!fenced || original==null || original.key().type()!=WorkloadClaimType.CAPTURE
                || !clusterId.equals(original.key().clusterId()) || !owner.equals(original.owner()))throw fenced();
        var before=claims.read(original.key()).orElseThrow(CaptureOwnership::fenced);
        if(!original.equals(WorkloadClaimFence.from(before.claim())))throw fenced();
        if(before.leased() && !claims.release(before.claim()))throw fenced();
        requireEnded(original);
    }
    /** Read-only durable proof, including when this member has no local owner for the original capture. */
    void requireEnded(WorkloadClaimFence original) {
        if(!fenced || original==null || original.key().type()!=WorkloadClaimType.CAPTURE
                || !clusterId.equals(original.key().clusterId()))throw fenced();
        var after=claims.read(original.key()).orElseThrow(CaptureOwnership::fenced);
        if(after.leased() || !original.equals(WorkloadClaimFence.from(after.claim())))throw fenced();
    }
    private static io.tapstate.core.common.TapstateException fenced() {
        return new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.WORKLOAD_CLAIM_FENCED,java.util.Map.of(),null);
    }

    /**
     * How long a claim outlives the member holding it: the lease a holder that stops renewing leaves
     * behind, and so how long it can take a claim to become free to anybody else.
     */
    Duration ttl() {
        return ttl;
    }
}
