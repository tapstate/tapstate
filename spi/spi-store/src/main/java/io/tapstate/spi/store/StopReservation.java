package io.tapstate.spi.store;

import java.util.Objects;
import java.util.UUID;

/** Private checkpoint facts for closing one physical execution. */
public record StopReservation(StopPermit permit, Subject subject, Long rebuildStamp, boolean completed) {
    public StopReservation {
        Objects.requireNonNull(permit, "permit");
        Objects.requireNonNull(subject, "subject");
        if (rebuildStamp != null && rebuildStamp < 0) throw new IllegalArgumentException("invalid rebuild stamp");
    }

    /** Original Jet job, when present, and the execution whose capture may still need to close. */
    public record Subject(Long jobId, PipelineIntentScope scope, WorkloadClaimFence execution) {
        public Subject {
            Objects.requireNonNull(scope, "scope");
            if (execution == null && jobId != null || execution != null
                    && (execution.key().type() != WorkloadClaimType.PIPELINE_ACTUATION
                    || !execution.key().clusterId().equals(scope.clusterId())
                    || !execution.key().resourceId().equals(scope.pipelineId())))
                throw new IllegalArgumentException("Stop subject requires its original execution scope");
        }
    }

    /** The CONFIG intent and exact revision of CACHE work that may commit completion. */
    public record StopPermit(long intentRevision, long checkpointEpoch, UUID token) {
        public StopPermit {
            Objects.requireNonNull(token, "token");
            if (intentRevision < 1 || checkpointEpoch < 1 || checkpointEpoch >= Long.MAX_VALUE - 1)
                throw new IllegalArgumentException("invalid Stop permit");
        }
    }
}
