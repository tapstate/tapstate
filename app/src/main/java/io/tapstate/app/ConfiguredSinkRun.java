package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.mongostore.MongoTargetCatalogProbe;
import io.tapstate.adapters.pdk.ConnectorNoteScopes;
import io.tapstate.adapters.pdk.PdkSinkPort;
import io.tapstate.adapters.pdk.TargetIdentityPlan;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.sink.SinkConfig;
import io.tapstate.spi.store.*;
import java.io.Serializable;
import java.util.Map;
import java.util.Objects;

/** Credential-free coordinates captured before submission; member callbacks never resolve newer note tokens. */
record ConfiguredSinkRun(ExecutionFence original,PipelineNode node,PipelineNode.Purpose purpose,
        Note primary,Note global,String artifactHash,Source source)implements Serializable {
    ConfiguredSinkRun(ExecutionFence original,PipelineNode node,PipelineNode.Purpose purpose,Note primary,Note global,String artifactHash){this(original,node,purpose,primary,global,artifactHash,null);}
    record Source(String id,String incarnation,long revision,String contentHash) implements Serializable {
        Source(SourceBindingSnapshot value){this(value.identity().sourceId(),value.identity().incarnation(),value.identity().bindingRevision(),value.contentHash());}
        Source {new SourceBindingIdentity(id,incarnation,revision);if(contentHash==null || !contentHash.matches("[0-9a-f]{64}"))throw new IllegalArgumentException("invalid original target Source");}
        boolean matches(SourceBindingSnapshot value){return id.equals(value.identity().sourceId()) && incarnation.equals(value.identity().incarnation()) && revision==value.identity().bindingRevision() && contentHash.equals(value.contentHash());}
    }
    ConfiguredSinkRun withSource(SourceBindingSnapshot original){return new ConfiguredSinkRun(this.original,node,purpose,primary,global,artifactHash,new Source(original));}
    record Note(long bindingVersion,String namespace,RequiredNoteOwner.Kind kind,String ownerId,
            long stateGeneration,long generation)implements Serializable {
        Note(RequiredNoteScope original){this(original.owner().bindingVersion(),original.owner().namespace(),original.owner().kind(),original.owner().ownerId(),original.owner().stateGeneration(),original.generation());}
        Note{new RequiredNoteScope(new RequiredNoteOwner(bindingVersion,namespace,kind,ownerId,stateGeneration),generation);}
        RequiredNoteScope token(){return new RequiredNoteScope(new RequiredNoteOwner(bindingVersion,namespace,kind,ownerId,stateGeneration),generation);}
    }
    ConfiguredSinkRun {
        Objects.requireNonNull(original,"original");Objects.requireNonNull(node,"node");Objects.requireNonNull(purpose,"purpose");
        Objects.requireNonNull(primary,"primary");Objects.requireNonNull(global,"global");
        if(original.scope()==null || purpose==PipelineNode.Purpose.CAPTURE || !node.pipelineId().equals(original.pipelineId())
                || !privateOwnerMatches(primary.token().owner(), original, node, purpose)
                || !global.token().owner().equals(new RequiredNoteOwner(original.scope().bindingVersion(),"pdk.global-state",RequiredNoteOwner.Kind.GLOBAL,original.scope().clusterId(),0))
                || artifactHash==null || !artifactHash.matches("[a-f0-9]{64}"))throw new IllegalArgumentException("configured sink coordinates must retain one original execution and note identity");
    }
    static boolean privateOwnerMatches(RequiredNoteOwner owner, ExecutionFence original, PipelineNode node,
            PipelineNode.Purpose purpose) {
        var expected = RequiredNoteOwner.forNode(original.scope().bindingVersion(), node, purpose, original.scope().stateGeneration());
        return owner.bindingVersion() == expected.bindingVersion() && owner.kind() == expected.kind()
                && owner.ownerId().equals(expected.ownerId()) && owner.stateGeneration() == expected.stateGeneration()
                && (owner.namespace().equals(expected.namespace())
                    || owner.namespace().startsWith(expected.namespace() + ".artifact-"));
    }

    /** Explicit original start preparation, after CONFIG authoring reserved every scope and before plugin code. */
    static ConfiguredSinkRun prepare(ExecutionFence original,SinkConfig config,PipelineNode.Purpose purpose,
            RequiredNoteStore notes,ConnectorProvisioner provisioner,Runnable requireActive) {
        return prepare(original,config,purpose,notes,provisioner,requireActive,false);
    }
    static ConfiguredSinkRun prepare(ExecutionFence original,SinkConfig config,PipelineNode.Purpose purpose,
            RequiredNoteStore notes,ConnectorProvisioner provisioner,Runnable requireActive,boolean recoveryPinned) {
        return prepare(original,config,purpose,notes,provisioner,requireActive,recoveryPinned,null);
    }
    static ConfiguredSinkRun prepare(ExecutionFence original,SinkConfig config,PipelineNode.Purpose purpose,
            RequiredNoteStore notes,ConnectorProvisioner provisioner,Runnable requireActive,boolean recoveryPinned,
            ConnectorRunBindings.Binding binding) {
        return provisioner.withArtifactRetention(() -> prepareRetainingArtifact(
                original, config, purpose, notes, provisioner, requireActive, recoveryPinned, binding));
    }

    private static ConfiguredSinkRun prepareRetainingArtifact(ExecutionFence original, SinkConfig config,
            PipelineNode.Purpose purpose, RequiredNoteStore notes, ConnectorProvisioner provisioner,
            Runnable requireActive, boolean recoveryPinned, ConnectorRunBindings.Binding binding) {
        Objects.requireNonNull(requireActive,"requireActive");requireActive.run();
        if(original.scope()==null || config.node()==null || !config.node().pipelineId().equals(original.pipelineId()))throw unavailable();
        var fixed=notes.guardedBy(requireActive);var scope=original.scope();
        var opened = fixed.openPipelineScopes(
                binding == null ? RequiredNoteOwner.forNode(scope.bindingVersion(), config.node(), purpose, scope.stateGeneration()) : binding.notes().owner(),
                new RequiredNoteOwner(scope.bindingVersion(), "pdk.global-state", RequiredNoteOwner.Kind.GLOBAL, scope.clusterId(), 0));
        var primary = opened.primary();
        var global = opened.global();
        var pinned = recoveryPinned ? fixed.origin(primary) : fixed.originIfPresent(primary).orElse(null);
        if (binding != null && (pinned == null || !binding.sha256().equals(pinned.artifactHash()))) throw unavailable();
        if (pinned != null && !pinned.equals(
                ConnectorNoteOrigin.capture(config.connectorId(), pinned.artifactHash(), config.settings()))) throw unavailable();
        var ref = pinned == null ? provisioner.resolveStartup(config.connectorId()) : provisioner.resolveRetained(fixed, primary, pinned);
        requireActive.run();
        var expected=ConnectorNoteOrigin.capture(config.connectorId(),ref.contentHash(),config.settings());
        if (pinned == null) provisioner.retain(ref);
        // The prepared binding already committed this exact origin and generation. Recheck any other path in storage.
        boolean preparedBinding = binding != null && binding.notes().equals(primary) && expected.equals(pinned);
        if (!preparedBinding && !expected.equals(fixed.prepareOrigin(primary, expected))) throw unavailable();
        if (pinned == null) provisioner.markBound(fixed, primary, expected);
        requireActive.run();return new ConfiguredSinkRun(original,config.node(),purpose,new Note(primary),new Note(global),ref.contentHash());
    }

    Map<String,TargetIdentityPlan> assessTargets(SinkConfig config,Map<String,io.tapstate.spi.sink.TargetTable> targets,
            RequiredNoteStore notes,ConnectorProvisioner provisioner,Runnable active) {
        return assessTargets(config,targets,notes,provisioner,active,io.tapstate.spi.capture.SourceOperationObserver.NONE);
    }
    Map<String,TargetIdentityPlan> assessTargets(SinkConfig config,Map<String,io.tapstate.spi.sink.TargetTable> targets,
            RequiredNoteStore notes,ConnectorProvisioner provisioner,Runnable active,io.tapstate.spi.capture.SourceOperationObserver observer) {
        active.run();if(!node.equals(config.node()))throw unavailable();
        var scopes = ConnectorNoteScopes.forBoundRun(notes, RequiredNoteOwner.namespace(node,purpose),
                primary.token(), global.token(), active);
        ConnectorProvisioner exact=id -> {
            active.run();if(!config.connectorId().equals(id))throw unavailable();
            var ref=provisioner.resolveStartup(id,artifactHash);active.run();return ref;
        };
        var claim=new WorkloadClaimFence(new WorkloadClaimKey(original.scope().clusterId(),WorkloadClaimType.PIPELINE_ACTUATION,original.pipelineId()),
                new WorkloadOwner(original.ownerNodeId(),original.ownerBootId()),original.claimGeneration(),original.executionGeneration(),original.topologyRevision());
        return PdkSinkPort.withRequiredNotes(exact,null,null,purpose,scopes,claim)
                .withCatalogFallback(MongoTargetCatalogProbe::read)
                .withOperationObserver(observer).assessTargets(config,targets);
    }
    private static TapstateException unavailable(){return new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE,Map.of(),null);}
}
