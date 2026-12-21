package io.tapstate.spi.store;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/** CONFIG first-creation facts for canonical capture contracts; no CACHE or running lease IO occurs here. */
public interface CaptureStatePreparations {
    CaptureStatePreparations guardedBy(Runnable requireActive);
    Optional<CapturePreparation> read(CacheBusinessScope scope,String captureId);

    /** Resolves a requested original shared capture strictly against a saved Source. */
    default Optional<CapturePreparation> readForSource(CacheBusinessScope scope, String sourceId, String captureId) {
        return Optional.empty();
    }
    /** Resolves a page of saved Source IDs to their verified capture preparations. */
    default Map<String, CapturePreparation> readForSources(CacheBusinessScope scope, Map<String, String> captureBySource) {
        var results = new HashMap<String, CapturePreparation>();
        captureBySource.forEach((source, capture) ->
                readForSource(scope, source, capture).ifPresent(value -> results.put(source, value)));
        return Map.copyOf(results);
    }

    CaptureCreationResult issueFirstCreate(CapturePreparationRequest original);

    /** Read-only proof of absent shared history across this binding's cache incarnations. Grants no creation right. */
    default boolean isNewSharedCapture(CapturePreparationRequest original, String captureId) {
        return false;
    }

    /** Admits the independently enabled Source's original shared capture in the same CONFIG scope. */
    default CaptureCreationResult issueForSource(CacheBusinessScope scope, String sourceId, String sourceHash,
            String artifactHash, WorkloadClaimFence originalNode) {
        throw new UnsupportedOperationException("Source-owned shared capture is not supported");
    }

    /** The chain is a lookup hint; the store must prove it from the current Source before reuse. */
    default CaptureCreationResult issueForStartup(CapturePreparationRequest original, String canonicalChain) {
        return issueFirstCreate(original);
    }
    /** Reads the retained shared origin for one exact authoring source; no capture or namespace is prepared. */
    default Optional<RequiredNoteOrigin> inspectSharedOrigin(CacheBusinessScope current,String sourceId,String sourceHash) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE,java.util.Map.of(),null);
    }
    /** Verifies the Pipeline artifact that owns local source settings before inspecting its origin. */
    default Optional<RequiredNoteOrigin> inspectSharedOrigin(CacheBusinessScope current,String sourceId,String sourceHash,
            String pipelineId,String pipelineHash) {
        return inspectSharedOrigin(current,sourceId,sourceHash);
    }
    /** Inspects trusted history for the exact retained preparation without reissuing its creation right. */
    default CaptureSharedHistory inspectSharedHistory(CapturePreparation original, String sourceId, String sourceHash) {
        throw new io.tapstate.core.common.TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE, java.util.Map.of(), null);
    }
    default CaptureSharedHistory inspectSharedHistory(CapturePreparation original,String sourceId,String sourceHash,
            String pipelineId,String pipelineHash) {
        return inspectSharedHistory(original,sourceId,sourceHash);
    }
}
