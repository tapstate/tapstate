package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.DesiredState;
import java.util.Objects;

/** One latest intent revision, or its small deletion marker; this is not a command history. */
public record PipelineIntentSnapshot(PipelineIntentScope scope, long intentRevision, DesiredState desired,
        PipelineRunAttempt runAttempt, StartAdmission startAdmission) {
    public PipelineIntentSnapshot(PipelineIntentScope scope, long intentRevision, DesiredState desired,
            PipelineRunAttempt runAttempt) {
        this(scope, intentRevision, desired, runAttempt, null);
    }

    public PipelineIntentSnapshot(PipelineIntentScope scope, long intentRevision, DesiredState desired) {
        this(scope, intentRevision, desired, null);
    }

    public PipelineIntentSnapshot {
        Objects.requireNonNull(scope, "scope");
        if (intentRevision < 1 || intentRevision == Long.MAX_VALUE
                || (desired != null && !scope.pipelineId().equals(desired.pipelineId()))) {
            throw new IllegalArgumentException("invalid Pipeline intent snapshot");
        }
    }
    public boolean deleted() { return desired == null; }

    /** Analytics and admission belong to the same command revision throughout their transitions. */
    @Override public boolean equals(Object other) {
        return this == other || other instanceof PipelineIntentSnapshot snapshot
                && intentRevision == snapshot.intentRevision
                && scope.equals(snapshot.scope) && Objects.equals(desired, snapshot.desired);
    }

    @Override public int hashCode() {
        return Objects.hash(scope, intentRevision, desired);
    }
}
