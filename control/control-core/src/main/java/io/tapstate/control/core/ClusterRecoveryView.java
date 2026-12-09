package io.tapstate.control.core;

import io.tapstate.spi.store.ClusterCapacity;
import io.tapstate.spi.store.ClusterRecoveryStore;
import java.time.Instant;
import java.util.Map;

/** A durable queue item and its status under the native observation used by this response. */
public record ClusterRecoveryView(ClusterRecoveryStore.Cause cause, Status status, ClusterRecoveryStore.State phase,
        long sequence, Integer queuePosition, int attempt, long intentRevision, Long profileGeneration,
        long oldExecutionGeneration, Long newExecutionGeneration, Instant retryEligibleAt,
        Reason reason, Source source) {

    public enum Status {
        WAITING_QUORUM, WAITING_PERMIT, REBUILDING, RETRY_BACKOFF, REBUILD_FAILED, RECOVERED, CANCELLED
    }

    public enum Source { CACHE_RECOVERY_QUEUE }

    public enum ReasonKind { CAPACITY_REFUSED, UNKNOWN_DEMAND, STARTUP_OUTCOME_UNKNOWN, STARTUP_AUTHORITY_EXPIRED,
        INTENT_REPLACED, STARTUP_FAILED }

    public record Reason(ReasonKind kind, String code, Map<String, Object> params) {}

    private static final java.util.Set<String> CAPACITY_DIMENSIONS = ClusterCapacity.ZERO.amounts().keySet();

    static ClusterRecoveryView of(ClusterRecoveryStore.Reading reading, Integer position, boolean waitingForQuorum) {
        var item = reading.item();
        Status status = switch (item.state()) {
            case WAITING_PERMIT -> waitingForQuorum ? Status.WAITING_QUORUM : Status.WAITING_PERMIT;
            case RETRY_BACKOFF -> Status.RETRY_BACKOFF;
            case PERMITTED, STARTING, OUTCOME_UNKNOWN -> Status.REBUILDING;
            case REBUILD_FAILED -> Status.REBUILD_FAILED;
            case RECOVERED -> Status.RECOVERED;
            case CANCELLED -> Status.CANCELLED;
        };
        return new ClusterRecoveryView(item.cause(), status, item.state(), item.sequence(), position, item.attempts(),
                item.intentRevision(), reading.profileGeneration(), item.originalExecution(),
                item.successor() == 0 ? null : item.successor(),
                item.state() == ClusterRecoveryStore.State.RETRY_BACKOFF ? reading.eligibleAt() : null,
                reason(item.reason(), reading.reasonParams()), Source.CACHE_RECOVERY_QUEUE);
    }

    private static Reason reason(String reason, Map<String, Object> params) {
        if (reason == null) return null;
        if (CAPACITY_DIMENSIONS.contains(reason)) return new Reason(ReasonKind.CAPACITY_REFUSED,
                ClusterError.RECOVERY_CAPACITY_REFUSED.code(), Map.of("dimension", reason));
        return switch (reason) {
            case "unknown-demand" -> new Reason(ReasonKind.UNKNOWN_DEMAND, null, Map.of());
            case "startup-outcome-unknown" -> new Reason(ReasonKind.STARTUP_OUTCOME_UNKNOWN, null, Map.of());
            case "startup-authority-expired" -> new Reason(ReasonKind.STARTUP_AUTHORITY_EXPIRED, null, Map.of());
            case "intent-replaced" -> new Reason(ReasonKind.INTENT_REPLACED, null, Map.of());
            default -> new Reason(ReasonKind.STARTUP_FAILED,
                    reason.matches("TS[0-9]{7}|[a-z][a-z0-9-]*\\.[a-z][a-z0-9-]*") ? reason : null, params);
        };
    }
}
