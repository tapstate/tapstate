package io.tapstate.core.alerting;

import io.tapstate.core.lifecycle.Observation;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Original typed evidence. None of these values authenticates a producer or grants a store write. */
public sealed interface AlertInput permits AlertInput.Conditions, AlertInput.Metric, AlertInput.Freshness,
        AlertInput.Discontinuity, AlertInput.SrsGap, AlertInput.Operational, AlertInput.Validation, AlertInput.CacheLatency {
    Instant observedAt();

    record Conditions(Instant observedAt, AlertConditionGroup.Operator operator,
            List<AlertSignal.Condition> values, AlarmDiagnostics.SafeTrace trace) implements AlertInput {
        public Conditions {
            Objects.requireNonNull(observedAt); values = List.copyOf(values);
            AlertConditionGroup.evaluate(operator, values);
        }
        public Conditions(Instant at, AlertSignal.Condition condition, AlarmDiagnostics.SafeTrace trace) {
            this(at, AlertConditionGroup.Operator.ALL, List.of(condition), trace);
        }
    }
    record SrsGap(Instant observedAt, AlertIntent.BusinessFields fields, AlarmDiagnostics.SafeTrace trace)
            implements AlertInput {
        public SrsGap {
            Objects.requireNonNull(observedAt);
            Objects.requireNonNull(trace);
            AlertValidation.require(BuiltinAlarmTypes.SRS_LOG_GAP.equals(fields.typeId()), "fields", "wrong-type");
        }
    }

    record Metric(Observation observation) implements AlertInput {
        public Metric { Objects.requireNonNull(observation); }
        @Override public Instant observedAt() { return observation.observedAt(); }
    }
    record Freshness(Instant observedAt, boolean expected, Instant expectedSince, Instant lastPublication,
            Duration startupGrace, Duration maxAge) implements AlertInput {
        public Freshness { Objects.requireNonNull(observedAt); }
    }
    record Operational(Instant observedAt, String bindingDigest, OperationalEvidence.Capability capability,
            boolean succeeded,String domainToken,AlarmDiagnostics.SafeTrace trace) implements AlertInput {
        public Operational(Instant at,String digest,OperationalEvidence.Capability capability,boolean succeeded,String domainToken){this(at,digest,capability,succeeded,domainToken,null);}
        public Operational(Instant at,String digest,OperationalEvidence.Capability capability,boolean succeeded){this(at,digest,capability,succeeded,null);}
        public Operational { Objects.requireNonNull(observedAt); Objects.requireNonNull(capability);
            new OperationalEvidence(bindingDigest, 0);
            if(domainToken!=null)AlertOperationDomain.qualifier("rule",domainToken); }
    }
    /** A failure carries the first provably later FULL sequence. A recovery carries the completed FULL sequence. */
    record Validation(Instant observedAt, ValidationFaultEvidence.Task task, String occurrence, String runId,
            Instant originalAt, long sequence, boolean completed, ValidationFaultEvidence.ScheduleOrder scheduleOrder) implements AlertInput {
        public Validation(Instant observedAt, ValidationFaultEvidence.Task task, String occurrence, String runId,
                Instant originalAt, long sequence, boolean completed) {
            this(observedAt, task, occurrence, runId, originalAt, sequence, completed, null);
        }

        public Validation {
            Objects.requireNonNull(observedAt); Objects.requireNonNull(task); Objects.requireNonNull(originalAt);
            if (sequence < 1 || (completed ? occurrence != null || runId == null || scheduleOrder != null : !ValidationFaultEvidence.fingerprint(occurrence)))
                throw new IllegalArgumentException("invalid validation signal");
        }
        public ValidationFaultEvidence apply(ValidationFaultEvidence retained) {
            if (retained == null) return completed ? null : ValidationFaultEvidence.first(task, occurrence, runId, originalAt, sequence, scheduleOrder);
            if (!retained.task().equals(task)) return null;
            return completed ? retained.canRecover(sequence) ? retained.recovered(sequence) : null
                    : retained.failed(occurrence, runId, originalAt, sequence, scheduleOrder);
        }
    }
    record Discontinuity(Instant observedAt) implements AlertInput {
        public Discontinuity { Objects.requireNonNull(observedAt); }
    }

    record CacheLatency(Instant observedAt, String nodeId, int samples, Long medianNanos,
            boolean newPublisher) implements AlertInput {
        public CacheLatency { Objects.requireNonNull(observedAt); Objects.requireNonNull(nodeId); }
    }
}
