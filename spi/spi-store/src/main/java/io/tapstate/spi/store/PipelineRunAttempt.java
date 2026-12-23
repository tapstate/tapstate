package io.tapstate.spi.store;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/** Telemetry correlation and optional consented actor identity for one accepted Pipeline Start. */
public record PipelineRunAttempt(UUID operationId, UUID attemptId, int retryCount, Instant startedAt,
        boolean stoppedAfterFailure, Dimensions dimensions, String analyticsActorId, boolean tracksStartup) {
    public PipelineRunAttempt(UUID operationId, UUID attemptId, int retryCount, Instant startedAt,
            boolean stoppedAfterFailure, Dimensions dimensions, String analyticsActorId) {
        this(operationId, attemptId, retryCount, startedAt, stoppedAfterFailure, dimensions, analyticsActorId, true);
    }

    private static final Pattern OBJECT_ID = Pattern.compile("[0-9a-f]{24}");

    public record Dimensions(String sourceType, String connectorType, String pipelineType) {
        public static final Dimensions EMPTY = new Dimensions(null, null, null);
    }

    public PipelineRunAttempt(UUID operationId, UUID attemptId, int retryCount, Instant startedAt,
            boolean stoppedAfterFailure, Dimensions dimensions) {
        this(operationId, attemptId, retryCount, startedAt, stoppedAfterFailure, dimensions, null);
    }

    public PipelineRunAttempt {
        Objects.requireNonNull(operationId, "operationId");
        Objects.requireNonNull(attemptId, "attemptId");
        Objects.requireNonNull(dimensions, "dimensions");
        startedAt = Objects.requireNonNull(startedAt, "startedAt").truncatedTo(ChronoUnit.MILLIS);
        analyticsActorId = sanitizeActorId(analyticsActorId);
        if (operationId.version() != 4 || operationId.variant() != 2 || attemptId.version() != 4
                || attemptId.variant() != 2 || operationId.equals(attemptId) || retryCount < 0) {
            throw new IllegalArgumentException("invalid Pipeline analytics attempt");
        }
    }

    public static PipelineRunAttempt started(Instant at, PipelineRunAttempt failed) {
        return started(at, failed, Dimensions.EMPTY, null);
    }

    public static PipelineRunAttempt started(Instant at, PipelineRunAttempt failed, Dimensions dimensions) {
        return started(at, failed, dimensions, null);
    }

    public static PipelineRunAttempt started(Instant at, PipelineRunAttempt failed, Dimensions dimensions,
            String analyticsActorId) {
        String actor = sanitizeActorId(analyticsActorId);
        if (failed == null || failed.retryCount() == Integer.MAX_VALUE
                || !Objects.equals(failed.analyticsActorId(), actor)) {
            return new PipelineRunAttempt(UUID.randomUUID(), UUID.randomUUID(), 0, at, false, dimensions, actor);
        }
        return new PipelineRunAttempt(failed.operationId(), UUID.randomUUID(), failed.retryCount() + 1, at, false,
                dimensions, actor);
    }

    public PipelineRunAttempt afterFailedStop() {
        return new PipelineRunAttempt(operationId, attemptId, retryCount, startedAt, true, dimensions, analyticsActorId, tracksStartup);
    }

    public static String sanitizeActorId(String value) {
        return value != null && OBJECT_ID.matcher(value).matches() ? value : null;
    }
}
