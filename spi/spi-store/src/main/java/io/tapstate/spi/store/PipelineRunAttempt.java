package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.model.PipelineNode;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Telemetry correlation and optional consented actor identity for one accepted Pipeline Start. */
public record PipelineRunAttempt(UUID operationId, UUID attemptId, int retryCount, Instant startedAt,
        boolean stoppedAfterFailure, Dimensions dimensions, String analyticsActorId, boolean tracksStartup) {
    public PipelineRunAttempt(UUID operationId, UUID attemptId, int retryCount, Instant startedAt,
            boolean stoppedAfterFailure, Dimensions dimensions, String analyticsActorId) {
        this(operationId, attemptId, retryCount, startedAt, stoppedAfterFailure, dimensions, analyticsActorId, true);
    }

    private static final Pattern OBJECT_ID = Pattern.compile("[0-9a-f]{24}");

    /** Optional, read-only evidence from the same fenced checkpoint operation. */
    public interface Terminal {
        PipelineRunAttempt attempt();
        String errorCode();
        String failurePhase();
        Instant startedRunningAt();
    }

    public interface TerminalSource {
        Terminal terminalFor(CheckpointDoc checkpoint);
    }

    public record Dimensions(String sourceType, String connectorType, String pipelineType) {
        public static final Dimensions EMPTY = new Dimensions(null, null, null);

        public static Dimensions execution(ConnectorRunBindings bindings, String pipelineType) {
            return sources(bindings.effective().stream()
                    .filter(binding -> binding.purpose() == PipelineNode.Purpose.CAPTURE)
                    .map(ConnectorRunBindings.Binding::connectorId), pipelineType);
        }

        public static Dimensions sources(Stream<String> ids, String pipelineType) {
            var connectors = ids.map(Dimensions::connectorType).collect(Collectors.toUnmodifiableSet());
            if (connectors.isEmpty()) return new Dimensions(null, null, pipelineType);
            var sources = connectors.stream().map(Dimensions::sourceType).collect(Collectors.toUnmodifiableSet());
            return new Dimensions(singleOrMixed(sources), singleOrMixed(connectors), pipelineType);
        }

        private static String singleOrMixed(Set<String> values) {
            return values.size() == 1 ? values.iterator().next() : "mixed";
        }

        private static String connectorType(String value) {
            String connectorId = value.toLowerCase(Locale.ROOT);
            return switch (connectorId) {
                case "postgres", "postgresql" -> "postgresql";
                case "mssql", "sqlserver" -> "sqlserver";
                case "mongodb", "mongodb-atlas", "oracle", "mysql", "aws-rds-mysql", "mysql-pxc", "db2", "db2i", "dummy" -> connectorId;
                default -> "other";
            };
        }

        private static String sourceType(String connector) {
            return switch (connector) {
                case "mongodb-atlas" -> "mongodb";
                case "aws-rds-mysql", "mysql-pxc" -> "mysql";
                case "db2i" -> "db2";
                case "dummy" -> "other";
                default -> connector;
            };
        }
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
