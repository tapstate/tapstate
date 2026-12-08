package io.tapstate.spi.store;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;

/** Anonymous telemetry correlation for one accepted Pipeline Start. */
public record PipelineRunAttempt(UUID operationId, UUID attemptId, int retryCount, Instant startedAt,
        boolean stoppedAfterFailure, Dimensions dimensions) {
    public record Dimensions(String sourceType, String connectorType, String pipelineType) {
        public static final Dimensions EMPTY = new Dimensions(null, null, null);
    }

    public PipelineRunAttempt {
        Objects.requireNonNull(operationId, "operationId");
        Objects.requireNonNull(attemptId, "attemptId");
        Objects.requireNonNull(dimensions, "dimensions");
        startedAt = Objects.requireNonNull(startedAt, "startedAt").truncatedTo(ChronoUnit.MILLIS);
        if (operationId.version() != 4 || operationId.variant() != 2 || attemptId.version() != 4
                || attemptId.variant() != 2 || operationId.equals(attemptId) || retryCount < 0) {
            throw new IllegalArgumentException("invalid Pipeline analytics attempt");
        }
    }

    public static PipelineRunAttempt started(Instant at, PipelineRunAttempt failed) {
        return started(at, failed, Dimensions.EMPTY);
    }

    public static PipelineRunAttempt started(Instant at, PipelineRunAttempt failed, Dimensions dimensions) {
        if (failed == null || failed.retryCount() == Integer.MAX_VALUE) {
            return new PipelineRunAttempt(UUID.randomUUID(), UUID.randomUUID(), 0, at, false, dimensions);
        }
        return new PipelineRunAttempt(failed.operationId(), UUID.randomUUID(), failed.retryCount() + 1, at, false, dimensions);
    }

    public PipelineRunAttempt afterFailedStop() {
        return new PipelineRunAttempt(operationId, attemptId, retryCount, startedAt, true, dimensions);
    }
}
