package io.tapstate.spi.store;

import io.tapstate.core.event.SourceOrder;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Independent physical-chain receipts for an explicitly authorized retry; no operation edits an offset. */
public interface SrsKeyMoveRecovery {
    enum Phase { PREPARING, SEALED, ATTACHED, CONSUMED, REVOKED, SETTLED, NON_REPLAYABLE }

    record Reservation(String chain, UUID operation, PipelineIntentScope pipeline, String table,
            long expectedRootRevision, long originalEpoch, long firstRequiredPhysicalSequence,
            long originalPhysicalTail, long confirmedThrough, String consumerSnapshotHash, String originalRootHash, boolean quarantined) {
        public Reservation {
            Objects.requireNonNull(operation); Objects.requireNonNull(pipeline);
            if (chain == null || chain.isBlank() || table == null || table.isBlank()
                    || expectedRootRevision < 0 || expectedRootRevision == Long.MAX_VALUE || originalEpoch < 1
                    || firstRequiredPhysicalSequence < 0 || confirmedThrough < -1 || originalPhysicalTail < firstRequiredPhysicalSequence
                    || originalPhysicalTail <= confirmedThrough || firstRequiredPhysicalSequence > confirmedThrough + 1
                    || !hash(consumerSnapshotHash) || !hash(originalRootHash))
                throw new IllegalArgumentException("invalid fixed recovery reservation");
        }
    }

    record Seal(UUID id, String digest, SourceOrder lastSourceOrder, long lastPhysicalSequence,
            WorkloadClaimFence producer) {
        public Seal {
            Objects.requireNonNull(id); Objects.requireNonNull(lastSourceOrder); Objects.requireNonNull(producer);
            if (!hash(digest) || lastPhysicalSequence < 0 || producer.key().type() != WorkloadClaimType.CAPTURE)
                throw new IllegalArgumentException("invalid sealed physical recovery range");
        }
    }

    record Candidate(UUID nonce, WorkloadClaimFence fence, String runId) {
        public Candidate {
            Objects.requireNonNull(nonce); Objects.requireNonNull(fence);
            if (fence.key().type() != WorkloadClaimType.PIPELINE_ACTUATION || fence.executionGeneration() < 1
                    || runId == null || runId.isBlank()) throw new IllegalArgumentException("invalid recovery candidate");
        }
    }

    record Receipt(Reservation reservation, long revision, Phase phase, Instant preparedAt,
            Instant expiresAt, Seal seal, Candidate candidate, Instant consumedAt) {
        public Receipt {
            Objects.requireNonNull(reservation); Objects.requireNonNull(phase);
            Objects.requireNonNull(preparedAt); Objects.requireNonNull(expiresAt);
            if (revision < 1 || revision == Long.MAX_VALUE || !expiresAt.isAfter(preparedAt)
                    || expiresAt.isAfter(preparedAt.plusSeconds(86_400)))
                throw new IllegalArgumentException("invalid recovery receipt lifetime");
            if ((phase == Phase.SEALED || phase == Phase.ATTACHED || phase == Phase.CONSUMED || phase == Phase.SETTLED)
                    && seal == null) throw new IllegalArgumentException("recovery has no sealed physical evidence");
            if ((phase == Phase.ATTACHED || phase == Phase.CONSUMED || phase == Phase.SETTLED) && candidate == null)
                throw new IllegalArgumentException("recovery has no candidate");
            if ((phase == Phase.CONSUMED || phase == Phase.SETTLED) && consumedAt == null)
                throw new IllegalArgumentException("recovery has no consumed receipt");
            if (candidate != null && (!candidate.fence().key().clusterId().equals(reservation.pipeline().clusterId())
                    || !candidate.fence().key().resourceId().equals(reservation.pipeline().pipelineId())))
                throw new IllegalArgumentException("candidate does not belong to the original Pipeline");
        }
    }

    Reservation inspect(String chain, UUID operation, PipelineIntentScope pipeline, String table, boolean quarantine);
    Optional<Receipt> read(String chain);
    Receipt prepare(Reservation reservation, WorkloadClaimFence captureFence, Runnable requirePreparing);
    Receipt seal(Receipt expected, Seal seal, WorkloadClaimFence captureFence, Runnable requirePreparing);
    Receipt attach(Receipt expected, Candidate candidate, Runnable requireBound);
    Receipt consume(Receipt expected, Runnable requireBound);
    Receipt revoke(Receipt expected, Runnable requireRebinding);
    Receipt settle(Receipt expected, Runnable requireBound);

    private static boolean hash(String value) { return value != null && value.matches("[0-9a-f]{64}"); }
}
