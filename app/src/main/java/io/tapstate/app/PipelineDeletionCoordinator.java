package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.*;
import java.util.*;
import java.util.function.Supplier;

/** Completes only the original deletion; no current same-name definition or execution is adopted on retry. */
final class PipelineDeletionCoordinator {
    /** Durable retirement checks stay outside stores; their callback guard performs only local checks. */
    record Isolated(Optional<PipelineRetirementRequest.CacheOriginal> cache,Runnable requireRetired,Runnable requireLocal,
                    java.util.function.Consumer<PipelineRetirementReceipt> requireReceipt) {
        Isolated {cache=Objects.requireNonNull(cache);Objects.requireNonNull(requireRetired);Objects.requireNonNull(requireLocal);Objects.requireNonNull(requireReceipt);}
    }
    @FunctionalInterface interface Isolation {
        Isolated isolate(PipelineRetirementRequest original,Optional<OperatorRunManifest> captured);
    }
    @FunctionalInterface interface ValidationRetirement {
        boolean close(PipelineRetirementPreparation original,WorkloadClaimFence node,Runnable local);
    }
    private final PipelineRetirements configuration;private final PipelineCacheRetirements cache;
    private final SrsConsumerStore consumers;private final PipelinePrivateNoteRetirement notes;
    private final Supplier<WorkloadClaimFence> node;private final Runnable activeNode;private final Isolation isolation;
    private final ValidationRetirement validation;
    PipelineDeletionCoordinator(PipelineRetirements configuration,PipelineCacheRetirements cache,SrsConsumerStore consumers,
            PipelinePrivateNoteRetirement notes,Supplier<WorkloadClaimFence> node,Runnable activeNode,Isolation isolation) {
        this(configuration,cache,consumers,notes,node,activeNode,isolation,(original,current,local) -> true);
    }
    PipelineDeletionCoordinator(PipelineRetirements configuration,PipelineCacheRetirements cache,SrsConsumerStore consumers,
            PipelinePrivateNoteRetirement notes,Supplier<WorkloadClaimFence> node,Runnable activeNode,Isolation isolation,ValidationRetirement validation) {
        this.configuration=Objects.requireNonNull(configuration);this.cache=Objects.requireNonNull(cache);this.consumers=Objects.requireNonNull(consumers);
        this.notes=Objects.requireNonNull(notes);this.node=Objects.requireNonNull(node);this.activeNode=Objects.requireNonNull(activeNode);this.isolation=Objects.requireNonNull(isolation);
        this.validation=Objects.requireNonNull(validation);
    }
    PipelineRetirementResult delete(PipelineRetirementRequest original,Optional<OperatorRunManifest> manifest) {
        return delete(original, manifest, (PipelineIntentSnapshot) null);
    }
    PipelineRetirementResult delete(PipelineRetirementRequest original,Optional<OperatorRunManifest> manifest,
            PipelineIntentSnapshot expectedIntent) {
        return delete(original, manifest, () -> expectedIntent, null);
    }
    PipelineRetirementResult delete(PipelineRetirementRequest original,Optional<OperatorRunManifest> manifest,
            Supplier<PipelineIntentSnapshot> expectedIntent) {
        return delete(original, manifest, Objects.requireNonNull(expectedIntent), null);
    }

    PipelineRetirementResult deleteAfterFirstClear(PipelineRetirementRequest original, Optional<OperatorRunManifest> manifest,
            PipelineIntentSnapshot expectedIntent, PipelineIntentSnapshot clearingStop) {
        Objects.requireNonNull(expectedIntent);
        return delete(original, manifest, () -> expectedIntent, Objects.requireNonNull(clearingStop));
    }

    private PipelineRetirementResult delete(PipelineRetirementRequest original, Optional<OperatorRunManifest> manifest,
            Supplier<PipelineIntentSnapshot> expectedIntent, PipelineIntentSnapshot clearingStop) {
        activeNode.run();var completed=configuration.completed(original.scope().pipelineId(),original.operationId());
        if(completed.isPresent())return same(original,completed.orElseThrow());
        var retired=isolation.isolate(original,manifest);retired.requireRetired().run();activeNode.run();
        var admitted = expectedIntent.get();
        PipelineRetirementPreparation preparation;
        if (clearingStop != null) {
            preparation = configuration.beginAfterFirstClear(original, admitted, clearingStop);
        } else if (admitted == null) {
            preparation = configuration.begin(original);
        } else {
            preparation = configuration.begin(original, admitted);
        }
        return execute(preparation, retired);
    }
    Optional<PipelineRetirementResult> resume(PipelineIntentScope scope,String operationId,Optional<OperatorRunManifest> manifest) {
        activeNode.run();var completed=configuration.completed(scope.pipelineId(),operationId);
        if(completed.isPresent()) {
            if(!completed.orElseThrow().scope().equals(scope))throw fenced();return completed;
        }
        var pending=configuration.pending(scope,operationId);if(pending.isEmpty())return Optional.empty();
        var original=pending.orElseThrow();var retired=isolation.isolate(original.request(),manifest);
        return Optional.of(execute(original,retired));
    }
    private PipelineRetirementResult execute(PipelineRetirementPreparation original,Isolated isolated) {
        Runnable local=() -> {activeNode.run();isolated.requireLocal().run();activeNode.run();};
        Runnable guard=() -> {activeNode.run();isolated.requireRetired().run();activeNode.run();};
        guard.run();configuration.requirePending(original);var currentNode=Objects.requireNonNull(node.get());
        long started=System.nanoTime();
        boolean waitedValidation = false;
        while(!validation.close(original,currentNode,local)) {
            waitedValidation = true;
            guard.run();
            if(System.nanoTime()-started>=java.time.Duration.ofSeconds(30).toNanos())
                throw new TapstateException(io.tapstate.runtime.engine.EngineError.JOB_STILL_ENDING,
                        Map.of("pipeline",original.request().scope().pipelineId(),"seconds",30),null);
        }
        if (waitedValidation) guard.run();
        var originalConsumers=consumers.guardedBy(local);
        var members=originalConsumers.forPipeline(original.request().scope());
        boolean detachedConsumers = false;
        for(var member:members) {
            guard.run();if(member.detached())continue;
            detachedConsumers = true;
            if (originalConsumers.detachForRetirement(original,member,currentNode,isolated.cache()).isEmpty()) throw fenced();
        }
        if (detachedConsumers) guard.run();
        var receipt = cache.retire(original, currentNode, isolated.cache());
        Runnable afterRetirement = () -> isolated.requireReceipt().accept(receipt);
        notes.delete(original, configuration, afterRetirement, local);
        return configuration.complete(receipt);
    }
    private PipelineRetirementResult same(PipelineRetirementRequest original,PipelineRetirementResult result) {
        if(!original.scope().equals(result.scope()) || !original.definitionHash().equals(result.definitionHash()))throw fenced();return result;
    }
    private static TapstateException fenced(){return new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);}
}
