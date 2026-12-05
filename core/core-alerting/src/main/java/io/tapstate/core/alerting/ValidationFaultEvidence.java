package io.tapstate.core.alerting;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Bounded original validation failure evidence for a single task generation and cause. */
public record ValidationFaultEvidence(Task task, Set<String> occurrences, long recoveryFloor, long recoveredBy,
        String firstRunId, Instant firstOccurredAt, boolean exhausted) {
    public static final int MAX_OCCURRENCES = 64;
    public static final String RESOURCE_KIND = "validation-task";

    public record Task(String pipelineId, String taskId, UUID generation, String errorCode) {
        public Task {
            if (pipelineId == null || pipelineId.isBlank() || pipelineId.length() > 512 || taskId == null || taskId.isBlank()
                    || taskId.length() > 512 || generation == null || errorCode == null || !errorCode.matches("[A-Za-z0-9_.-]{1,128}"))
                throw new IllegalArgumentException("invalid original validation fault identity");
        }
        public AlarmKey.Resource resource() {
            return new AlarmKey.Resource(RESOURCE_KIND, digest(List.of(pipelineId, taskId)), generation + ":" + errorCode);
        }
    }

    public ValidationFaultEvidence {
        Objects.requireNonNull(task); Objects.requireNonNull(firstOccurredAt);
        occurrences = Set.copyOf(occurrences);
        if (occurrences.size() > MAX_OCCURRENCES || occurrences.stream().anyMatch(id -> !fingerprint(id))
                || recoveryFloor < 1 || recoveredBy < 0 || firstRunId != null && (firstRunId.isBlank() || firstRunId.length() > 512))
            throw new IllegalArgumentException("invalid retained validation fault evidence");
    }

    public static boolean fingerprint(String id) { return id != null && id.matches("[0-9a-f]{64}"); }

    public static String digest(List<String> fields) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (String field : fields) {
                byte[] bytes = field.getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
                digest.update(bytes);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    public static ValidationFaultEvidence first(ValidationFaultEvidence.Task task, String occurrence, String runId, Instant occurredAt, long recoveryFloor) {
        return new ValidationFaultEvidence(task, Set.of(occurrence), recoveryFloor, 0, runId, occurredAt, false);
    }

    public ValidationFaultEvidence failed(String occurrence, String runId, Instant occurredAt, long floor) {
        if (occurrences.contains(occurrence) || recoveredBy >= floor) return this;
        if (occurrences.size() == MAX_OCCURRENCES)
            return new ValidationFaultEvidence(task, occurrences, Math.max(recoveryFloor, floor), recoveredBy, firstRunId, firstOccurredAt, true);
        var seen = new HashSet<>(occurrences);
        seen.add(occurrence);
        boolean firstAfterRecovery = recoveredBy >= recoveryFloor;
        return new ValidationFaultEvidence(task, seen, Math.max(recoveryFloor, floor), recoveredBy,
                firstAfterRecovery ? runId : firstRunId, firstAfterRecovery ? occurredAt : firstOccurredAt, exhausted);
    }

    public boolean canRecover(long fullSequence) {
        return !exhausted && fullSequence >= recoveryFloor && fullSequence >= recoveredBy;
    }

    public ValidationFaultEvidence recovered(long fullSequence) {
        if (!canRecover(fullSequence)) throw new IllegalArgumentException("unproven validation recovery");
        return new ValidationFaultEvidence(task, occurrences, recoveryFloor, fullSequence, firstRunId, firstOccurredAt, false);
    }
}
