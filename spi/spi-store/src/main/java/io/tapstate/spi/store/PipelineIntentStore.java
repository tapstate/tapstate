package io.tapstate.spi.store;

import io.tapstate.core.lifecycle.DesiredState;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Configuration-owned latest intents; cache epochs are meaningful only within the captured scope. */
public interface PipelineIntentStore {
    /** Every transaction callback attempt retains and rechecks this original authorization. */
    PipelineIntentStore guardedBy(Runnable requireActive);

    /** Includes a deletion marker so an earlier writer cannot reuse revision zero after removal. */
    Optional<PipelineIntentSnapshot> load(String pipelineId);

    /**
     * The runtime-only read also requires this scope's completed CONFIG preparation. Unsupported
     * implementations refuse rather than using the ordinary authoring read as authorization.
     */
    default Optional<PipelineIntentSnapshot> loadForActuation(String pipelineId) {
        throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_INTENT_FENCED, java.util.Map.of(), null);
    }


    /** The configuration revision belongs to the same snapshot as this runtime intent, when supported. */
    record ActuationReading(PipelineIntentSnapshot intent, java.util.OptionalLong configurationRevision) {}

    default Optional<ActuationReading> readForActuation(String pipelineId) {
        return loadForActuation(pipelineId).map(intent -> new ActuationReading(intent, java.util.OptionalLong.empty()));
    }

    /**
     * Reads runtime actuation snapshots for a bounded batch of pipeline ids from one CONFIG snapshot.
     * Absent keys indicate ids that require an individual {@link #readForActuation(String)} pass.
     */
    default Map<String, Optional<ActuationReading>> readForActuation(java.util.Collection<String> pipelineIds) {
        return Map.of();
    }

    /** Returns the retained permission even after CACHE has committed the matching Stop. */
    default Optional<StopReservation.StopPermit> stopCompletionPermit(PipelineIntentSnapshot original) {
        throw new UnsupportedOperationException("Stop completion permits require CONFIG");
    }

    /** Acquires this exact permission against the current CONFIG intent. */
    default boolean acquireStopCompletion(PipelineIntentSnapshot original, StopReservation.StopPermit permit) {
        throw new UnsupportedOperationException("Stop completion permits require CONFIG");
    }

    /** Releases this exact permission after CACHE has completed or fenced its write. */
    default void releaseStopCompletion(PipelineIntentSnapshot original, StopReservation.StopPermit permit) {
        throw new UnsupportedOperationException("Stop completion permits require CONFIG");
    }

    /** Expected zero means never written; a refusal leaves the latest value and all versions unchanged. */
    boolean compareAndSet(PipelineIntentScope scope, long expectedIntentRevision, DesiredState desired);

    enum ClearingStopWrite { SAVED, VERSION_CONFLICT, FENCED }

    /** Separately reports a changed definition when admitting a clearing Stop. */
    default ClearingStopWrite compareAndSetClearingStop(PipelineIntentScope scope, long expected, DesiredState desired) {
        return compareAndSet(scope, expected, desired) ? ClearingStopWrite.SAVED : ClearingStopWrite.FENCED;
    }

    /** Carries optional analytics through the existing intent CAS. */
    record RunAnalytics(Instant startingAt, boolean stoppedAfterFailure, PipelineRunAttempt.Dimensions dimensions,
            String analyticsActorId) {
        public RunAnalytics {
            analyticsActorId = PipelineRunAttempt.sanitizeActorId(analyticsActorId);
        }

        public RunAnalytics(Instant startingAt, boolean stoppedAfterFailure) {
            this(startingAt, stoppedAfterFailure, PipelineRunAttempt.Dimensions.EMPTY, null);
        }

        public RunAnalytics(Instant startingAt, boolean stoppedAfterFailure, PipelineRunAttempt.Dimensions dimensions) {
            this(startingAt, stoppedAfterFailure, dimensions, null);
        }

        public static final RunAnalytics NONE = new RunAnalytics(null, false);
    }

    default ClearingStopWrite compareAndSetClearingStop(PipelineIntentScope scope, long expected, DesiredState desired,
            RunAnalytics analytics) {
        return compareAndSetClearingStop(scope, expected, desired);
    }

    default boolean compareAndSet(PipelineIntentScope scope, long expected, DesiredState desired, RunAnalytics analytics) {
        return compareAndSet(scope, expected, desired);
    }

    /** Explicit starts publish their binding selection request in the same CONFIG transaction. */
    default boolean compareAndSetExplicitStart(PipelineIntentScope scope, long expected, DesiredState desired) {
        return compareAndSet(scope, expected, desired);
    }

    default boolean compareAndSetExplicitStart(PipelineIntentScope scope, long expected, DesiredState desired, RunAnalytics analytics) {
        return compareAndSetExplicitStart(scope, expected, desired);
    }

    default ConnectorBindingStore connectorBindings() {
        throw new UnsupportedOperationException("connector bindings are not supported");
    }

    record ExecutionBindings(ConnectorRunBindings bindings, long intentRevision) {}

    default Optional<ExecutionBindings> executionBindings(PipelineIntentScope scope) {
        return connectorBindings().load(scope).map(bindings -> {
            var intent = load(scope.pipelineId()).filter(value -> scope.equals(value.scope()))
                    .orElseThrow(() -> new io.tapstate.core.common.TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null));
            return new ExecutionBindings(bindings, intent.intentRevision());
        });
    }

    /** A durable request to prepare exactly the definition and intent that HTTP accepted. */
    record StartRejection(IoError code, Instant at) {}

    record PendingStart(PipelineIntentSnapshot intent, PipelinePreparationInputs inputs, StartRejection rejection) {
        public PendingStart(PipelineIntentSnapshot intent, PipelinePreparationInputs inputs) {
            this(intent, inputs, null);
        }
    }

    default boolean compareAndSetStart(PipelineIntentScope scope, long expected, DesiredState desired,
            PipelinePreparationInputs inputs) {
        throw new UnsupportedOperationException("deferred first start is not supported");
    }

    default boolean compareAndSetStart(PipelineIntentScope scope, long expected, DesiredState desired,
            PipelinePreparationInputs inputs, RunAnalytics analytics) {
        return compareAndSetStart(scope, expected, desired, inputs);
    }

    default Optional<PendingStart> pendingStart(String pipelineId) { return Optional.empty(); }

    /** Includes a committed rejection only when it carries tracked analytics. */
    default Optional<PendingStart> pendingStartForActuation(String pipelineId) {
        return pendingStart(pipelineId);
    }

    enum FirstClearResult { CLEARED, UNPROVEN }

    record PendingFirstClear(PipelineIntentSnapshot intent, boolean issued) {}

    /** An accepted clearing Stop without admitted runtime state. */
    default Optional<PendingFirstClear> pendingFirstClear(String pipelineId) { return Optional.empty(); }

    /** Publishes the result only against the original Stop intent and preparation fence. */
    default void completeFirstClear(PipelineIntentSnapshot original, boolean cacheAbsent) {
        throw new UnsupportedOperationException("first clearing Stop is not supported");
    }

    default Optional<FirstClearResult> firstClearResult(PipelineIntentSnapshot original, java.time.Duration budget) {
        return Optional.empty();
    }

    default void failStart(PendingStart pending, IoError error) {
        throw new UnsupportedOperationException("deferred first start is not supported");
    }

    /** Records an optional public diagnostic for the same pending start and under the same fence. */
    default void failStart(PendingStart pending, IoError error, Map<String, Object> params) {
        failStart(pending, error);
    }

    /** Returns the failure only when this call committed it against the original Start. */
    default Optional<StartRejection> recordStartFailure(PendingStart pending, IoError error, Map<String, Object> params) {
        failStart(pending, error, params);
        return Optional.empty();
    }

    /** Records the point after which an exact explicit start may have effects. */
    default boolean admitStartEffects(PipelineIntentSnapshot original) { return false; }

    /** Records a terminal refusal only while the original explicit start still has no effects. */
    default boolean refuseStartBeforeEffects(PipelineIntentSnapshot original,
            io.tapstate.core.lifecycle.ObservationFailure refusal) { return false; }

    /** The latest intent is readable but cannot be acted on or sent through a rebuild fallback. */
    default boolean hasStartRefusal(String pipelineId) { return false; }

    /** Only the current native full-recovery permission may publish its first RUNNING intent. */
    default boolean startRecovered(CacheRecoveryStore.FullPreparation confirmation,long expectedIntentRevision,String pipelineHash) {
        throw new io.tapstate.core.common.TapstateException(IoError.PIPELINE_INTENT_FENCED,java.util.Map.of(),null);
    }

    /** Retains only the next revision and coordinates, and removes the id from the reconcile set. */
    boolean remove(PipelineIntentScope scope, long expectedIntentRevision);

    /** Scheduling hints only; the admitted pass still reads its original intent and proves ownership. */
    record DispatchSnapshot(List<String> pipelineIds, Set<String> stopping) {
        public DispatchSnapshot {
            pipelineIds = List.copyOf(pipelineIds);
            stopping = Set.copyOf(stopping);
        }
    }

    default Optional<DispatchSnapshot> dispatchSnapshot() { return Optional.empty(); }

    /** Projects live ids only, without decoding intent bodies. */
    List<String> pipelineIds();

    /** Scheduling hint only. Zero means no new RUNNING intent to prioritize. */
    record ScanCandidate(String pipelineId, long startRevision, PipelineIntentScope scope,
            long intentRevision, io.tapstate.core.lifecycle.PipelineState targetState) {
        public ScanCandidate(String pipelineId, long startRevision) {
            this(pipelineId, startRevision, null, 0, null);
        }
    }

    /** The scheduler must still load and prove the original intent before acting. */
    default List<ScanCandidate> scanCandidates() {
        return pipelineIds().stream().map(id -> new ScanCandidate(id, 0)).toList();
    }
}
