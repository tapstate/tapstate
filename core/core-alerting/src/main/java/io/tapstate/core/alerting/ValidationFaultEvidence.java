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
        String firstRunId, Instant firstOccurredAt, boolean exhausted, Replay replay) {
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

    /** A scheduler observation is original to its configuration revision and exact due time. */
    public record ScheduleOrder(long revision, Instant due) {
        public ScheduleOrder {
            if (revision < 1) throw new IllegalArgumentException("invalid validation schedule revision");
        }
    }

    /** Legacy identities have no reusable source order, so their original identity fence is retained. */
    public record Replay(Set<String> legacy, long discoveryRevision, ScheduleOrder scheduled) {
        public Replay {
            legacy = Set.copyOf(legacy);
            if (legacy.size() > MAX_OCCURRENCES || legacy.stream().anyMatch(id -> !fingerprint(id))
                    || discoveryRevision < 0 || scheduled != null && scheduled.due() == null)
                throw new IllegalArgumentException("invalid validation failure replay evidence");
        }

        boolean knows(String occurrence, ScheduleOrder order) {
            if (legacy.contains(occurrence)) return true;
            if (order == null) return false;
            if (order.revision() < discoveryRevision || scheduled != null && order.revision() < scheduled.revision()) return true;
            if (order.due() == null) return discoveryRevision == order.revision();
            return scheduled != null && (scheduled.revision() > order.revision()
                    || scheduled.revision() == order.revision() && !order.due().isAfter(scheduled.due()));
        }

        Replay observed(ScheduleOrder order) {
            if (order == null) return this;
            if (order.due() == null) return new Replay(legacy, order.revision(), scheduled);
            return new Replay(legacy, discoveryRevision, order);
        }
    }

    public ValidationFaultEvidence(Task task, Set<String> occurrences, long recoveryFloor, long recoveredBy,
            String firstRunId, Instant firstOccurredAt, boolean exhausted) {
        this(task, occurrences, recoveryFloor, recoveredBy, firstRunId, firstOccurredAt, exhausted, null);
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

    public static ValidationFaultEvidence first(Task task, String occurrence, String runId, Instant occurredAt, long floor) {
        return first(task, occurrence, runId, occurredAt, floor, null);
    }

    static ValidationFaultEvidence first(Task task, String occurrence, String runId, Instant occurredAt, long floor,
            ScheduleOrder order) {
        return new ValidationFaultEvidence(task, Set.of(occurrence), floor, 0, runId, occurredAt, false,
                new Replay(Set.of(), 0, null).observed(order));
    }

    public ValidationFaultEvidence failed(String occurrence, String runId, Instant occurredAt, long floor) {
        return failed(occurrence, runId, occurredAt, floor, null);
    }

    ValidationFaultEvidence failed(String occurrence, String runId, Instant occurredAt, long floor, ScheduleOrder order) {
        var history = replay == null ? new Replay(occurrences, 0, null) : replay;
        if (occurrences.contains(occurrence) || recoveredBy >= floor || history.knows(occurrence, order)) return this;
        boolean firstAfterRecovery = recoveredBy >= recoveryFloor;
        var seen = new HashSet<>(firstAfterRecovery ? Set.<String>of() : occurrences);
        if (seen.size() == MAX_OCCURRENCES)
            return new ValidationFaultEvidence(task, occurrences, Math.max(recoveryFloor, floor), recoveredBy,
                    firstRunId, firstOccurredAt, true, replay);
        seen.add(occurrence);
        return new ValidationFaultEvidence(task, seen, Math.max(recoveryFloor, floor), recoveredBy,
                firstAfterRecovery ? runId : firstRunId, firstAfterRecovery ? occurredAt : firstOccurredAt, exhausted,
                history.observed(order));
    }

    public boolean covers(String occurrence, long floor, ScheduleOrder order) {
        return occurrences.contains(occurrence) || recoveredBy >= floor
                || replay != null && replay.knows(occurrence, order);
    }

    public boolean canRecover(long fullSequence) {
        return !exhausted && fullSequence >= recoveryFloor && fullSequence >= recoveredBy;
    }

    public ValidationFaultEvidence recovered(long fullSequence) {
        if (!canRecover(fullSequence)) throw new IllegalArgumentException("unproven validation recovery");
        var history = replay == null ? new Replay(occurrences, 0, null) : replay;
        return new ValidationFaultEvidence(task, Set.of(), recoveryFloor, fullSequence, firstRunId, firstOccurredAt, false, history);
    }
}
