package io.tapstate.spi.store;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Persistence port for Mongo-time owner leases and their monotonic fencing generations. */
public interface WorkloadClaimStore {

    /**
     * Acquires an absent, expired, or already-self-owned claim atomically. Only a still-live same-owner
     * acquisition keeps its tenure; an expired or released tenure always takes a new claim generation.
     */
    WorkloadClaimAttempt acquire(
            WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision, Duration ttl);

    /** Returns empty when a retained profile forbids this candidate before native member creation. */
    default Optional<ClusterExecutionProfile.Admission> acquireClusterNode(WorkloadClaimKey key,
            WorkloadOwner owner, ClusterExecutionProfile profile, Duration ttl) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /**
     * Admits a Pipeline claim only under the captured current physical state identity. Implementations
     * without this check refuse; falling back to a bare Pipeline id could revive a retired generation.
     */
    default WorkloadClaimAttempt acquirePipeline(PipelineIntentScope scope, WorkloadOwner owner,
            long topologyRevision, Duration ttl) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /** Records a new boot generation for an exclusively owned local OP installation. */
    default WorkloadClaimAttempt acquireProcessNode(WorkloadClaimKey key, WorkloadOwner owner, Duration proofWindow) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /** Admits a prepared Capture under the exact single-member Node Session. */
    default WorkloadClaimAttempt acquireNodeBackedCapture(WorkloadClaimKey key, WorkloadClaimFence node, long topologyRevision) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /** Admits a Pipeline in an explicit single-member deployment under its original node session. */
    default WorkloadClaimAttempt acquireNodeBackedPipeline(PipelineIntentScope scope, WorkloadClaimFence node,
            long topologyRevision) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /**
     * Reads only the claim admitted under this original Pipeline scope. A generic metadata read does
     * not establish that a run still belongs to its physical state; unsupported stores refuse.
     */
    default Optional<WorkloadClaimReading> readPipeline(PipelineIntentScope scope) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /** Claims an existing validation tenure and advances its execution in the same transaction. */
    default Optional<WorkloadClaim> acquireValidationExecution(WorkloadClaimKey key, WorkloadOwner owner,
            long topologyRevision, Duration ttl) {
        throw new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    /** Renews only the exact owner and generation while its current lease is still live. */
    Optional<WorkloadClaim> renew(WorkloadClaim expected, Duration ttl);

    /** Expires only the exact owner and generation; the document and generation remain. */
    boolean release(WorkloadClaim expected);

    /** Allocates the next execution generation and records the members it was planned over atomically. */
    Optional<WorkloadClaim> advanceExecution(
            WorkloadClaim expected, long topologyRevision, Set<String> executionNodeIds);

    /** Includes the original resume revision in the existing execution allocation. */
    default Optional<WorkloadClaim> advanceResumeExecution(WorkloadClaim expected, long topologyRevision,
            Set<String> executionNodeIds, long intentRevision) {
        throw new UnsupportedOperationException("resume allocation requires a checkpoint binding");
    }

    /** Records the first observed failure of this execution under the exact live claim. Later observations leave it intact. */
    Optional<WorkloadClaim> recordExecutionFailure(WorkloadClaim expected, boolean afterMemberLoss);

    /**
     * Reads a claim and, in the same answer, how much of its lease the store's own clock says is left.
     *
     * <p>Both, always: a caller that could read the record without the lease would have no way to tell an
     * owner that is still there from one whose record simply outlived it.
     */
    Optional<WorkloadClaimReading> read(WorkloadClaimKey key);

    /**
     * Reads every one of these claims, each together with how much of its lease the store's own clock says
     * is left: what {@link #read} answers for one, under the key it was asked for, with a key nobody has
     * ever claimed simply absent. Order is not part of the answer.
     *
     * <p>For a caller that needs many claims at once -- a read face answering for every pipeline in the
     * cluster needs all of theirs. Asked one at a time that is a round trip per claim, in sequence, against
     * the store every renewal in the cluster also goes through: a cost that grows with the cluster while
     * nothing reports it but the clock. The default loops over {@link #read} openly, so a store that cannot
     * do better inherits the honest version, and a store that overrides it is saying it did better. An
     * empty {@code keys} reaches the store not at all.
     */
    default Map<WorkloadClaimKey, WorkloadClaimReading> readAll(Collection<WorkloadClaimKey> keys) {
        Map<WorkloadClaimKey, WorkloadClaimReading> readings = new LinkedHashMap<>();
        for (WorkloadClaimKey key : keys) {
            read(key).ifPresent(reading -> readings.put(key, reading));
        }
        return readings;
    }
}
