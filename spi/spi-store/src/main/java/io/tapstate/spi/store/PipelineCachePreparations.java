package io.tapstate.spi.store;

import io.tapstate.core.common.TapstateException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Controlled initial-checkpoint preparation, separate from ordinary actuation and StateStore.create. */
public interface PipelineCachePreparations {
    /** Consumes the original in-memory issuance once, before any callback or cache IO. */
    Reservation reserveFirst(FirstPipelineCreation invocation, Duration ttl);

    /** Continues only retained original facts; missing claims or checkpoints are never reconstructed. */
    Reservation resume(PipelinePreparation original, WorkloadClaimFence currentNode, Duration ttl);

    /** Loads the retained original source manifest and necessary progress; it grants no creation authority. */
    void verifySources(PipelineIntentScope scope, PipelinePreparationInputs expected);

    /** Verifies retained sources with the caller's target read mode when available. */
    default void verifySources(PipelineIntentScope scope, PipelinePreparationInputs expected,
            io.tapstate.core.model.ReadMode expectedMode) {
        verifySources(scope, expected);
    }

    /** Ordinary startup validates retained sources before inspecting the original target models in one read. */
    default boolean verifySourcesAndCheckSinkModels(PipelineIntentScope scope, PipelinePreparationInputs expected,
            WorkloadClaimFence original, Runnable requireSinkActive) {
        return verifySourcesAndInspectSinks(scope, expected, original, requireSinkActive).hasPreparedModels();
    }

    /** The entire verified roster, including inferred keys and targets without a stored model body. */
    record RetainedSinks(boolean hasPreparedModels, List<SinkPreparationStore.Input> targets,
            List<SinkPreparationStore.MatchLayout> layout) {
        public RetainedSinks(boolean hasPreparedModels, List<SinkPreparationStore.Input> targets) {
            this(hasPreparedModels, targets, List.of());
        }

        public RetainedSinks {
            targets = List.copyOf(targets);
            layout = List.copyOf(layout);
        }
    }

    default RetainedSinks verifySourcesAndInspectSinks(PipelineIntentScope scope, PipelinePreparationInputs expected,
            WorkloadClaimFence original, Runnable requireSinkActive) {
        throw new UnsupportedOperationException("combined startup preparation read is not supported");
    }

    default RetainedSinks verifySourcesAndInspectSinks(PipelineIntentScope scope, PipelinePreparationInputs expected,
            io.tapstate.core.model.ReadMode expectedMode, WorkloadClaimFence original, Runnable requireSinkActive) {
        return verifySourcesAndInspectSinks(scope, expected, original, requireSinkActive);
    }

    /** A capture identity refusal that also proves which two Source revisions differed. */
    final class BoundSourceRevisionChanged extends TapstateException {
        private final String requested;
        private final String latest;

        public BoundSourceRevisionChanged(String pipeline, String requested, String latest) {
            super(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN, Map.of("pipeline", pipeline), null);
            this.requested = requested;
            this.latest = latest;
        }

        public String requested() { return requested; }
        public String latest() { return latest; }
    }

    /** Rechecks CONFIG outside the CACHE transaction, then verifies or publishes the original initial receipt. */
    PipelinePreparationReceipt seed(Reservation original, PipelineStatePreparations configuration, Instant touchTime);

    default PipelinePreparationReceipt seedDeferred(Reservation original, PipelineStatePreparations configuration,
            PipelineIntentStore.PendingStart pending, Instant touchTime) {
        throw new UnsupportedOperationException("deferred first start is not supported");
    }

    /** The scope, nonce and exact original claim remain fixed throughout a seed attempt. */
    record Reservation(PipelineIntentScope scope, String preparationId, Phase phase, WorkloadClaimFence claim) {
        public Reservation {
            Objects.requireNonNull(scope, "scope"); Objects.requireNonNull(preparationId, "preparationId");
            Objects.requireNonNull(phase, "phase"); Objects.requireNonNull(claim, "claim");
            if (!java.util.UUID.fromString(preparationId).toString().equals(preparationId)
                    || claim.key().type() != WorkloadClaimType.PIPELINE_ACTUATION
                    || !scope.clusterId().equals(claim.key().clusterId()) || !scope.pipelineId().equals(claim.key().resourceId())) {
                throw new IllegalArgumentException("invalid original Pipeline reservation");
            }
        }
    }
    enum Phase { RESERVED, PREPARED, RETIRED }
}
