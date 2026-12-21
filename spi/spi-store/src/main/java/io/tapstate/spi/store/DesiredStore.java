package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.CheckpointDoc;
import java.util.List;
import java.util.Optional;

/**
 * The pipeline desired-state store: persists one desired-intent doc per pipeline — the target state a
 * user asked the pipeline to reach, at the artifact revision that intent was expressed against. A pure
 * interface over the desired-intent model in the core ring (rule R2); it exposes the persistence
 * surface only and does not decide convergence.
 *
 * <p>Desired intent is the split-off counterpart to the epoch-fencing pipeline state store: it is
 * plain intent, not a fenced transition, so it is a plain upsert by pipeline id rather than a
 * compare-and-swap. {@link #save} upserts the desired doc for its pipeline (last write wins);
 * {@link #read} returns the current desired doc for a pipeline, or empty when none is set;
 * {@link #pipelineIds} returns the id of every pipeline with a stored intent, the set the converge
 * side reconciles.
 */
public interface DesiredStore {

    /** Upserts the desired intent for its pipeline id (last write wins). */
    void save(DesiredState desired);

    /** Writes an intent when no captured preparation is available, retaining whether the user chose Start. */
    default void saveExplicitStart(DesiredState desired) {
        save(desired);
    }

    default void saveExplicitStart(DesiredState desired, String analyticsActorId) {
        saveExplicitStart(desired);
    }

    /** Returns the current desired intent for a pipeline, or empty if none is set. */
    Optional<DesiredState> read(String pipelineId);

    record StartIntent(Optional<DesiredState> desired, Optional<PipelineIntentScope> scope, long revision, boolean cleared) {
        public StartIntent(Optional<DesiredState> desired, Optional<PipelineIntentScope> scope, long revision) {
            this(desired, scope, revision, false);
        }
    }
    record ClearingStopIntent(StartIntent original, boolean prepared) {}
    record StartPreparation(PipelineIntentScope scope, PipelinePreparationInputs inputs, PipelineRunAttempt.Dimensions dimensions,
            String analyticsActorId, io.tapstate.core.model.ReadMode readMode) {
        public StartPreparation {
            analyticsActorId = PipelineRunAttempt.sanitizeActorId(analyticsActorId);
        }

        public StartPreparation(PipelineIntentScope scope, PipelinePreparationInputs inputs, PipelineRunAttempt.Dimensions dimensions,
                String analyticsActorId) {
            this(scope, inputs, dimensions, analyticsActorId, null);
        }

        public StartPreparation(PipelineIntentScope scope, PipelinePreparationInputs inputs) {
            this(scope, inputs, PipelineRunAttempt.Dimensions.EMPTY, null, null);
        }

        public StartPreparation(PipelineIntentScope scope, PipelinePreparationInputs inputs, PipelineRunAttempt.Dimensions dimensions) {
            this(scope, inputs, dimensions, null, null);
        }

        public StartPreparation withAnalyticsActorId(String actorId) {
            return new StartPreparation(scope, inputs, dimensions, actorId, readMode);
        }

        public StartPreparation withReadMode(io.tapstate.core.model.ReadMode mode) {
            return new StartPreparation(scope, inputs, dimensions, analyticsActorId, mode);
        }
    }

    record StartEntry(io.tapstate.core.model.PipelineResource pipeline, StartIntent intent, Optional<CheckpointDoc> checkpoint) {}

    default Optional<StartEntry> startEntry(String pipelineId) { return Optional.empty(); }

    /** Attempts a retained Start with definition validation and the intent fence in the same transaction. */
    default boolean commitRetainedStart(DesiredState desired, StartIntent original, StartPreparation preparation) {
        return false;
    }

    /** A deferred native start validates this captured definition before background preparation. */
    default boolean defersStart(DesiredState desired, StartIntent original, Optional<StartPreparation> preparation) { return false; }

    default StartIntent readForStart(String pipelineId) {
        return new StartIntent(read(pipelineId), Optional.empty(), 0);
    }

    /** Reads the current intent and the coordinates a retained transition must still match. */
    default StartIntent readForRetainedTransition(String pipelineId) {
        return readForStart(pipelineId);
    }

    /** A saved Source change can require reassembling a paused consumer without editing its Pipeline. */
    default boolean reassemblePausedSourceRoutes(io.tapstate.core.model.PipelineResource pipeline, StartIntent original) { return false; }

    /** Writes against the observed intent, or returns false if the store only supports a plain upsert. */
    default boolean commitRetainedTransition(DesiredState desired, StartIntent original) {
        return false;
    }

    default boolean commitRetainedTransition(DesiredState desired, StartIntent original, boolean stoppedAfterFailure) {
        return commitRetainedTransition(desired, original);
    }

    default ClearingStopIntent readForClearingStop(String pipelineId) {
        return new ClearingStopIntent(readForStart(pipelineId), false);
    }

    /** Writes against the observed clearing intent, or returns false if the store only supports a plain upsert. */
    default boolean commitClearingStop(DesiredState desired, ClearingStopIntent original) {
        return false;
    }

    default boolean commitClearingStop(DesiredState desired, ClearingStopIntent original, boolean stoppedAfterFailure) {
        return commitClearingStop(desired, original);
    }

    default void saveStart(DesiredState desired, StartIntent original) {
        save(desired);
    }

    default void saveStart(DesiredState desired, StartIntent original, Optional<StartPreparation> preparation) {
        saveStart(desired, original);
    }

    default void saveStart(DesiredState desired, StartIntent original, Optional<StartPreparation> preparation,
            String analyticsActorId) {
        saveStart(desired, original, preparation);
    }

    /**
     * Lists the id of every pipeline that has a stored desired intent — the set the converge side
     * reconciles. It returns ids only, not reconstructed intents, so enumerating the set never fails on
     * a single corrupt document; a corrupt intent surfaces per pipeline when its {@link #read} is taken.
     */
    List<String> pipelineIds();

    /** Coordinates of the same non-deleted intents as the ID listing, for observational joins. */
    default List<PipelineIntentStore.ScanCandidate> topologyIntents() {
        return pipelineIds().stream().map(id -> new PipelineIntentStore.ScanCandidate(id, 0)).toList();
    }

    /**
     * Removes a pipeline's desired intent, so {@link #pipelineIds} no longer offers it to the converge
     * side. This is what keeps a removed pipeline from being reconciled forever against an artifact that
     * no longer exists.
     *
     * <p>Removing an intent that is not there is a no-op, not an error: a pipeline that was never given
     * a target state has none to remove, and the caller reclaiming after a removal should not have to
     * ask first — nor should a second attempt behave differently from the first.
     */
    void delete(String pipelineId);
}
