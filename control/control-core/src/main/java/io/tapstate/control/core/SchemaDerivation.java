package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.spi.store.DiscoveredSourceModel;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Works a pipeline's own model out again from the world it reads, and records it.
 *
 * <p><b>Why apply needs this at all.</b> A pipeline holds its own copy of what its sources were
 * discovered to be, rather than reading the discovery live - which is what stops the shape of a run's
 * input moving under a run already using it. The cost of a copy is that it has to be refreshed by
 * something, and the case that most needs refreshing is the one where the pipeline document itself did
 * not change: a source moved, the author re-applied, and the artifact's content hash is byte-identical.
 * Apply skips the write for that batch, so anything hung on "did we write" would fail to fire in
 * exactly the case it exists for. This runs whether or not anything was written.
 *
 * <p>The drift gate belongs to start, not apply. A refresh may still fail with a coded diagnostic,
 * including a live pipeline whose models cannot be refreshed yet. Apply has already committed its
 * artifacts when it calls this port: it reports such failures as per-pipeline warnings and attempts
 * the remaining pipelines. A failure may leave some models refreshed and others unchanged; the
 * comparison face exposes that drift, and a subsequent apply retries even when the artifact is unchanged.
 * Programmer errors remain uncaught.
 *
 * <p>Implemented above the layer that can assemble a pipeline, which is why apply reaches it through an
 * interface rather than calling it. An assembly that has no derivation to offer says so by naming
 * {@link #none()} - a service that silently derived nothing would be indistinguishable from one whose
 * every pipeline was already up to date.
 */
public interface SchemaDerivation {

    /**
     * Re-derives and records the model of one pipeline. A pipeline whose sources have never been
     * discovered records nothing and is not an error: authoring against an undiscovered source is
     * allowed, and the start that needs the model refuses on its own.
     */
    void derive(String pipelineId);

    record PublishedInputs(Map<String, Resource> definitions, Map<String, Optional<DiscoveredSourceModel>> models,
            Optional<String> managedSource) {
        public PublishedInputs {
            definitions = Map.copyOf(definitions);
            models = Map.copyOf(models);
        }
    }

    /** Only explicit target selections require an output proof before publication. */
    static boolean needsMatchFieldProof(PipelineResource pipeline, Map<String, Resource> definitions) {
        return syncTargets(pipeline, definitions).stream().anyMatch(SyncElement::hasMatchFields);
    }

    static List<SyncElement> syncTargets(PipelineResource pipeline, Map<String, Resource> definitions) {
        var sync = switch (pipeline.serve()) {
            case null -> null;
            case ServeBlock.Inline inline -> inline.sync();
            case ServeBlock.Use use -> definitions.get(use.use()) instanceof ServeResource target ? target.sync() : null;
        };
        return sync == null ? List.of() : sync;
    }

    /** Compares the database used to distinguish writers without opening a connection. */
    default boolean sameTargetDatabase(SourceResource original, SourceResource replacement) {
        return false;
    }

    default boolean writesJoinOutput(PipelineResource pipeline, PublishedInputs inputs) {
        return false;
    }

    default void validateMatchFields(PipelineResource pipeline, PublishedInputs inputs) {
        throw new TapstateException(ControlError.MALFORMED_REQUEST,
                Map.of("reason", "target match-field verification unavailable for " + pipeline.id()), null);
    }

    default void derivePublishedDraft(String pipelineId, PublishedInputs inputs, long stateGeneration) {
        derive(pipelineId);
    }

    /** Derives nothing, for an assembly that runs no derivation. Named, never defaulted. */
    static SchemaDerivation none() {
        return pipelineId -> {
        };
    }
}
