package io.tapstate.spi.store;

import java.util.Optional;

/** CONFIG lifecycle commands for deletion and its one retained result; no CACHE or connector IO in callbacks. */
public interface PipelineRetirements {
    PipelineRetirements guardedBy(Runnable requireActive);
    PipelineRetirementPreparation begin(PipelineRetirementRequest original);
    /** Begins only while the exact resting intent (a non-purging stop or consumed run) remains current in the CONFIG transaction. */
    default PipelineRetirementPreparation begin(PipelineRetirementRequest original, PipelineIntentSnapshot expectedIntent) {
        throw new UnsupportedOperationException("the retirement store must support exact intent admission");
    }
    /** Requires the same-generation receipt for the original clearing Stop. */
    default PipelineRetirementPreparation beginAfterFirstClear(PipelineRetirementRequest original,
            PipelineIntentSnapshot expectedIntent, PipelineIntentSnapshot clearingStop) {
        throw new UnsupportedOperationException("the retirement store must support first clearing Stop");
    }
    Optional<PipelineRetirementPreparation> pending(PipelineIntentScope scope,String operationId);
    void requirePending(PipelineRetirementPreparation original);
    PipelineRetirementResult complete(PipelineRetirementReceipt original);
    Optional<PipelineRetirementResult> completed(String pipelineId,String operationId);
}
