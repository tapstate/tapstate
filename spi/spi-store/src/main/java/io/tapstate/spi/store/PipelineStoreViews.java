package io.tapstate.spi.store;

/**
 * Opens Pipeline views under the original physical scope. Read views never create state; each write
 * view retains one immutable claim through all transaction retries and never resolves a newer claim.
 */
public interface PipelineStoreViews {
    default void requireUnpreparedPipelineAbsent(PipelineIntentScope scope, Runnable requireActive) { throw unsupported(); }

    default SnapshotStateStore snapshotStates(PipelineIntentScope scope,WorkloadClaimFence original,Runnable requireActive) { throw unsupported(); }

    default SinkPreparationStore sinkPreparations(PipelineIntentScope scope,WorkloadClaimFence original,Runnable requireActive) { throw unsupported(); }

    /** Explicit coordinator preparation, before map installation; ordinary facet opening never performs DDL. */
    default void prepareOperatorDatabase(PipelineIntentScope scope, String database, WorkloadClaimFence original,
                                         String operationId, Runnable requireActive) { throw unsupported(); }

    default NestShapeStore nestShapes(PipelineIntentScope scope, String database) { throw unsupported(); }

    default NestShapeStore nestShapes(PipelineIntentScope scope, String database, WorkloadClaimFence original, Runnable requireActive) { throw unsupported(); }

    /** A fixed physical operator address; opening a view performs no schema creation or placement change. */
    default KeyedStateStore operatorState(OperatorPlacement placement) { throw unsupported(); }

    default KeyedStateStore operatorState(OperatorPlacement placement, WorkloadClaimFence original, Runnable requireActive) { throw unsupported(); }
    /** Scoped single-node NEST may retain its placement proof for this exact execution. */
    default KeyedStateStore executionBoundNestState(OperatorPlacement placement, WorkloadClaimFence original, Runnable requireActive) {
        return operatorState(placement, original, requireActive);
    }

    @FunctionalInterface
    interface NestVisitor {
        void accept(OperatorPlacement placement, String key, byte[] state, boolean pendingRelease);
    }

    /**
     * Visit every registered Nest placement at one stopped checkpoint, including empty placements
     * in the returned counts. Results are provisional until the whole call succeeds. A visitor
     * must not publish changes or persist acknowledgements. Failure invalidates all visited rows.
     */
    default java.util.Map<OperatorPlacement, Long> inspectStoppedNest(PipelineIntentScope scope,
            WorkloadClaimFence original, long stoppedEpoch, Runnable requireActive, NestVisitor visitor) {
        throw unsupported();
    }

    default RateHistoryStore pipelineRateHistory(PipelineIntentScope scope) { throw unsupported(); }

    default RateHistoryStore pipelineRateHistory(PipelineIntentScope scope, WorkloadClaimFence original, Runnable requireActive) { throw unsupported(); }

    default DerivedSchemaStore pipelineDerivedSchemas(PipelineIntentScope scope) { throw unsupported(); }

    default DerivedSchemaStore pipelineDerivedSchemas(PipelineIntentScope scope, WorkloadClaimFence original, Runnable requireActive) { throw unsupported(); }

    private static io.tapstate.core.common.TapstateException unsupported() {
        return new io.tapstate.core.common.TapstateException(IoError.WORKLOAD_CLAIM_FENCED, java.util.Map.of(), null);
    }

    StateStore pipelineStates(PipelineIntentScope scope);

    StateStore pipelineStates(PipelineIntentScope scope, WorkloadClaimFence original, Runnable requireActive);

    default StateStore pipelineStates(PipelineIntentScope scope, WorkloadClaimFence original, Runnable requireActive,
            PipelineRunAttempt attempt) {
        return pipelineStates(scope, original, requireActive);
    }

    ObservationStore pipelineObservations(PipelineIntentScope scope);

    ObservationStore pipelineObservations(PipelineIntentScope scope, WorkloadClaimFence original, Runnable requireActive);
}
