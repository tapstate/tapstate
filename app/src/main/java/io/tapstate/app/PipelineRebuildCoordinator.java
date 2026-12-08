package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.*;
import java.time.*;
import java.util.*;
import java.util.function.*;

/** Executes one confirmed replacement through existing CONFIG and CACHE commands after writer retirement. */
final class PipelineRebuildCoordinator {
    /** Must prove the original job, writers, capture and hot placements retired, including on retry. */
    @FunctionalInterface interface RetiredExecution {
        void require(PipelineRebuildRequest original,Optional<OperatorRunManifest> manifest);
    }
    record Stores(ArtifactStore artifacts,SchemaStore schemas,PipelineStoreViews pipelines,SrsConsumerStore consumers,
                  PipelineStateRebuilds configuration,PipelineCacheRebuilds cache,PipelineKeyMoveWindows windows) {
        Stores {Objects.requireNonNull(artifacts);Objects.requireNonNull(schemas);Objects.requireNonNull(pipelines);Objects.requireNonNull(consumers);Objects.requireNonNull(configuration);Objects.requireNonNull(cache);Objects.requireNonNull(windows);}
    }
    private final Stores stores;
    private final PipelinePrivateNoteRetirement notes;
    private final Supplier<WorkloadClaimFence> node;
    private final Runnable requireActiveNode;
    private final RetiredExecution retired;
    private final Duration ttl;
    private final Clock clock;
    PipelineRebuildCoordinator(Stores stores,PipelinePrivateNoteRetirement notes,Supplier<WorkloadClaimFence> node,
            Runnable requireActiveNode,RetiredExecution retired,Duration ttl,Clock clock) {
        this.stores=Objects.requireNonNull(stores);this.notes=Objects.requireNonNull(notes);this.node=Objects.requireNonNull(node);
        this.requireActiveNode=Objects.requireNonNull(requireActiveNode);this.retired=Objects.requireNonNull(retired);
        this.ttl=Objects.requireNonNull(ttl);this.clock=Objects.requireNonNull(clock);
    }
    PipelinePreparation rebuild(PipelineConvergencePass pass,Optional<OperatorRunManifest> manifest) {
        requireActiveNode.run();pass.requirePipeline(pass.scope().pipelineId());
        if(!pass.intent().desired().purgeState())throw fenced();
        var closure=closure(pass.scope());var state=pass.state().read(pass.scope().pipelineId()).orElseThrow(PipelineRebuildCoordinator::fenced);
        String operation=operationId(pass.intent());
        var request=new PipelineRebuildRequest(operation,pass.intent(),pass.claim(),state.epoch(),closure.inputs(),closure.dependencies());
        retired.require(request,manifest);requireActiveNode.run();
        // Once begin freezes the old generation, cleanup can reclaim the only source
        // cursor and batches that could prove whether an unacknowledged move settled.
        stores.windows().requireClear(pass.scope().pipelineId());
        var original=stores.configuration().begin(request);
        try {
            return execute(original,manifest);
        } catch (TapstateException failure) {
            // Reconcile must retry the registered operation. The normal lifecycle failure
            // path would advance the original checkpoint epoch frozen by begin().
            throw new IllegalStateException("Pending pipeline rebuild " + operation, failure);
        }
    }
    static String operationId(PipelineIntentSnapshot intent) {
        return "full-" + CanonicalHash.ofText(intent.scope().toString() + ":" + intent.intentRevision());
    }
    /** Reading an existing pending operation never creates another generation or reissues first-creation authority. */
    Optional<PipelinePreparation> resume(PipelineIntentScope originalScope,Optional<OperatorRunManifest> manifest) {
        requireActiveNode.run();var closure=closure(originalScope);
        var pending=stores.configuration().pending(originalScope.pipelineId(),closure.inputs(),closure.dependencies());
        if(pending.isEmpty())return Optional.empty();
        if(!pending.orElseThrow().request().originalScope().equals(originalScope))throw fenced();
        // An older server may have registered the operation before checking the interval.
        stores.windows().requireClear(originalScope.pipelineId());
        return Optional.of(execute(pending.orElseThrow(),manifest));
    }
    private PipelinePreparation execute(PipelineRebuildPreparation original,Optional<OperatorRunManifest> manifest) {
        var request=original.request();var currentNode=Objects.requireNonNull(node.get(),"currentNode");
        Runnable guard=() -> {requireActiveNode.run();retired.require(request,manifest);requireActiveNode.run();};
        guard.run();stores.configuration().requirePending(original);
        for(var member:stores.consumers().guardedBy(guard).forPipeline(request.originalScope())) {
            guard.run();if(member.detached())continue;
            if (stores.consumers().guardedBy(guard).detachForRebuild(original,member,currentNode).isEmpty()) throw fenced();
        }
        var snapshot=ReadOnlyArtifactSnapshot.capture(stores.artifacts());
        var authored=StoredArtifacts.requirePipeline(snapshot,request.originalScope().pipelineId());
        var pipeline=PipelineInlining.inline(authored,snapshot);
        var desired=new HashMap<String,SourceResource>();
        var nodeConfigs=new HashMap<String,Map<String,Object>>();
        for(var ref:pipeline.sources()) {
            var namespace = RequiredNoteOwner.namespace(new PipelineNode(pipeline.id(),ref.binding()),PipelineNode.Purpose.CAPTURE);
            desired.put(namespace,PipelineSourceConfig.effective(ref,StoredArtifacts.requireSource(snapshot,ref.id())));
            nodeConfigs.put(namespace,ref.nodeConfig());
        }
        if(pipeline.serve() instanceof ServeBlock.Inline serve && serve.sync()!=null)for(var sync:serve.sync())desired.put(
                RequiredNoteOwner.namespace(new PipelineNode(pipeline.id(),PipelineConnectorNodes.syncNodeId(sync)),PipelineNode.Purpose.SYNC),StoredArtifacts.requireSource(snapshot,sync.source()));
        // View identity is retained here; its deployment-owned target is reconciled by the binding operation.
        notes.reconcile(original,Map.copyOf(desired),nodeConfigs,guard);guard.run();stores.configuration().requirePending(original);
        var direct=clearingDirectPostgres(request,snapshot,authored,pipeline);
        if(!direct.isEmpty()) {
            var originalSources=stores.cache().originalDirectSources(original,currentNode);guard.run();
            var retained=new HashMap<String,SourceResource>();
            for (var ref : pipeline.sources()) {
                String namespace = RequiredNoteOwner.namespace(new PipelineNode(pipeline.id(),ref.binding()),PipelineNode.Purpose.CAPTURE);
                if (originalSources.contains(ref.binding()) && direct.containsKey(namespace)) retained.put(namespace,direct.get(namespace));
            }
            if(!retained.isEmpty())notes.retireDirectPostgres(original,Map.copyOf(retained),nodeConfigs,guard);
        }
        var receipt=stores.cache().prepare(original,currentNode,ttl,clock.instant());guard.run();
        guard.run();return stores.configuration().complete(receipt);
    }
    /** A start may carry an accepted clearing stop until CONFIG completes its successor. */
    static boolean clearsPrivateCapture(io.tapstate.core.lifecycle.DesiredState intent) {
        return intent.purgeState() && (intent.targetState()==io.tapstate.core.lifecycle.PipelineState.STOPPED
                || intent.targetState()==io.tapstate.core.lifecycle.PipelineState.RUNNING && intent.reassemble());
    }
    /** Current definitions bound candidates; original CACHE channels separately authorize their selection. */
    static Map<String,SourceResource> clearingDirectPostgres(PipelineRebuildRequest request,ArtifactStore snapshot,
            PipelineResource authored,PipelineResource pipeline) {
        if(!clearsPrivateCapture(request.intent().desired()))return Map.of();
        var direct=new HashMap<String,SourceResource>();
        for(var ref:pipeline.sources()) {
            if(!(ref instanceof SourceRef.Spec spec) || spec.srs())continue;
            var source=StoredArtifacts.requireSource(snapshot,ref.id());
            if(!source.connector().equals("postgres"))continue;
            direct.put(RequiredNoteOwner.namespace(new PipelineNode(pipeline.id(),ref.binding()),PipelineNode.Purpose.CAPTURE),io.tapstate.core.model.PipelineSourceConfig.effective(ref,source));
        }
        if(!direct.isEmpty() && !CanonicalHash.of(authored).equals(request.intent().desired().revision()))throw fenced();
        return Map.copyOf(direct);
    }

    private record Closure(PipelinePreparationInputs inputs,Map<String,String> dependencies) {}
    private Closure closure(PipelineIntentScope original) {
        var snapshot=ReadOnlyArtifactSnapshot.capture(stores.artifacts());var authored=StoredArtifacts.requirePipeline(snapshot,original.pipelineId());
        var expanded=PipelineInlining.inline(authored,snapshot);var definitions=new LinkedHashMap<String,SourceResource>();
        expanded.sourceIds().forEach(id -> definitions.put(id,StoredArtifacts.requireSource(snapshot,id)));
        var successor=new PipelineIntentScope(original.clusterId(),original.bindingVersion(),original.cacheIncarnation(),original.pipelineId(),Math.addExact(original.stateGeneration(),1));
        var models=SourceModelSnapshot.capture(original.pipelineId(),definitions.values(),stores.schemas());
        var inputs=models.preparationInputs(successor,authored,expanded,definitions);
        var dependencies=PipelineInputClosure.dependencyHashes(snapshot,authored,inputs);
        requireActiveNode.run();return new Closure(inputs,dependencies);
    }
    private static TapstateException fenced(){return new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null);}
}
