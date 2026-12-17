package io.tapstate.runtime.scheduler;

import io.tapstate.core.common.FailureFact;
import io.tapstate.core.lifecycle.CheckpointDoc;

import java.util.Objects;
import java.util.Optional;

/**
 * The result of one convergence pass: its {@link ConvergeStatus}, the resulting checkpoint when the
 * pass ended at a state, and the cause when an execution or lifecycle action failed. The
 * checkpoint is present for converged, failed, and pending work. The
 * failure is present for {@link ConvergeStatus#FAILED} or for a refused close that remains
 * {@link ConvergeStatus#STOP_PENDING}.
 */
public record ConvergeResult(
        ConvergeStatus status, Optional<CheckpointDoc> checkpoint, Optional<Throwable> failure,
        java.util.Map<String, Object> diagnostic, io.tapstate.core.common.FailureFact.PublicFailure publicFailure) {
    public ConvergeResult(ConvergeStatus status, Optional<CheckpointDoc> checkpoint, Optional<Throwable> failure) {
        this(status, checkpoint, failure, java.util.Map.of(), null);
    }

    public ConvergeResult {
        diagnostic = failure.isEmpty() ? java.util.Map.of() : io.tapstate.core.common.RuntimeDiagnosticProjection.fit(diagnostic);
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(checkpoint, "checkpoint");
        Objects.requireNonNull(failure, "failure");
    }

    static ConvergeResult converged(CheckpointDoc checkpoint) {
        return new ConvergeResult(ConvergeStatus.CONVERGED, Optional.of(checkpoint), Optional.empty());
    }

    static ConvergeResult nothingToDo() {
        return new ConvergeResult(ConvergeStatus.NOTHING_TO_DO, Optional.empty(), Optional.empty());
    }

    static ConvergeResult recovering(CheckpointDoc checkpoint) {
        return new ConvergeResult(ConvergeStatus.RECOVERING, Optional.of(checkpoint), Optional.empty());
    }

    static ConvergeResult superseded() {
        return new ConvergeResult(ConvergeStatus.SUPERSEDED, Optional.empty(), Optional.empty());
    }

    static ConvergeResult stopPending(CheckpointDoc checkpoint) {
        return new ConvergeResult(ConvergeStatus.STOP_PENDING, Optional.of(checkpoint), Optional.empty());
    }

    static ConvergeResult stopPending(CheckpointDoc checkpoint, FailureFact refusal) {
        return new ConvergeResult(ConvergeStatus.STOP_PENDING, Optional.of(checkpoint), Optional.of(refusal.cause()),
                refusal.diagnostic(), refusal.publicFailure());
    }

    static ConvergeResult failed(CheckpointDoc checkpoint, FailureFact fact) {
        return new ConvergeResult(ConvergeStatus.FAILED, Optional.of(checkpoint), Optional.of(fact.cause()), fact.diagnostic(), fact.publicFailure());
    }

    static ConvergeResult failed(CheckpointDoc checkpoint, Throwable cause) {
        return new ConvergeResult(ConvergeStatus.FAILED, Optional.of(checkpoint), Optional.of(cause));
    }
}
