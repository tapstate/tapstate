package io.tapstate.control.core;

import io.tapstate.core.lifecycle.LastIncrementalEvent;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** One list-facing Pipeline projection, joined from its saved authoring document and applied artifact. */
public record PipelineCatalogItem(
        String id,
        String name,
        String description,
        String mode,
        Long revision,
        Instant updatedAt,
        String contentHash,
        boolean hasArtifact,
        Status status,
        SyncLag syncLag) {

    public PipelineCatalogItem(String id, String name, String description, String mode, Long revision,
            Instant updatedAt, String contentHash, boolean hasArtifact, Status status) {
        this(id, name, description, mode, revision, updatedAt, contentHash, hasArtifact, status, null);
    }

    public PipelineCatalogItem {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(status, "status");
    }

    /** A positive observation is a lower bound on lag, limited to CDC writes visible at the sink. */
    public record SyncLag(SyncLagState state, Long lowerBoundMillis, Instant observedAt) {
    }

    public enum SyncLagState {
        BEHIND,
        UNKNOWN
    }

    /** Runtime truth and the current lifecycle target, exposed together so a list can show in-flight changes. */
    public record Status(
            DisplayState state,
            UiState displayState,
            PipelineState desiredState,
            PipelineState observedState,
            ObservationFailure failure,
            Instant observedAt,
            IntentReadFailure intentReadFailure,
            StopState stopState,
            ObservationFailure startAdmissionFailure,
            LastIncrementalEvent lastIncrementalEvent) {

        public Status(DisplayState state, UiState displayState, PipelineState desiredState,
                PipelineState observedState, ObservationFailure failure, Instant observedAt,
                IntentReadFailure intentReadFailure, StopState stopState,
                ObservationFailure startAdmissionFailure) {
            this(state, displayState, desiredState, observedState, failure, observedAt, intentReadFailure,
                    stopState, startAdmissionFailure, null);
        }

        public Status(DisplayState state, UiState displayState, PipelineState desiredState,
                PipelineState observedState, ObservationFailure failure, Instant observedAt,
                IntentReadFailure intentReadFailure, StopState stopState) {
            this(state, displayState, desiredState, observedState, failure, observedAt, intentReadFailure, stopState, null);
        }

        public Status(DisplayState state, UiState displayState, PipelineState desiredState,
                PipelineState observedState, ObservationFailure failure, Instant observedAt,
                IntentReadFailure intentReadFailure) {
            this(state, displayState, desiredState, observedState, failure, observedAt, intentReadFailure, null);
        }

        public Status(DisplayState state, UiState displayState, PipelineState desiredState,
                PipelineState observedState, ObservationFailure failure, Instant observedAt) {
            this(state, displayState, desiredState, observedState, failure, observedAt, null);
        }

        public Status(DisplayState state, PipelineState desiredState, PipelineState observedState,
                ObservationFailure failure, Instant observedAt) {
            this(state, UiState.of(state, true), desiredState, observedState, failure, observedAt, null);
        }
    }

    public enum StopState {
        CLEARING,
        RETAINED,
        CLEARED
    }

    /** A coded failure to read lifecycle intent, carried separately from runtime observation facts. */
    public record IntentReadFailure(String code, Map<String, Object> params) {
        public IntentReadFailure {
            Objects.requireNonNull(code, "code");
            params = params == null ? Map.of()
                    : Collections.unmodifiableMap(new LinkedHashMap<>(params));
        }
    }

    public enum DisplayState {
        NEW,
        STARTING,
        RUNNING,
        PAUSING,
        PAUSED,
        RESUMING,
        STOPPING,
        STOPPED,
        COMPLETED,
        FAILED
    }

    /** Authoring-aware UI projection carried separately from the existing catalog state vocabulary. */
    public enum UiState {
        RECOVERY_REQUIRED,
        DRAFT,
        NOT_STARTED,
        NEW,
        STARTING,
        RUNNING,
        PAUSING,
        PAUSED,
        RESUMING,
        STOPPING,
        STOPPED,
        COMPLETED,
        FAILED;

        /** Projects internal lifecycle state into the authoring-facing status vocabulary. */
        public static UiState of(DisplayState state, boolean hasArtifact) {
            if (!hasArtifact) {
                return DRAFT;
            }
            if (state == null) {
                return null;
            }
            if (state == DisplayState.NEW) {
                return NOT_STARTED;
            }
            return valueOf(state.name());
        }
    }
}
