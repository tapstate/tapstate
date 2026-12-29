package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.control.core.ArtifactError;
import io.tapstate.control.core.LivePipelines;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.*;
import java.util.*;

/** Actual retained consumer closure, with CONFIG-only dependency checks kept separate from CACHE inspection. */
final class SharedSrsRecoveryInspector {
    private final MongoConfigurationDomain configuration;
    private final MongoCacheDomain cache;
    private final CacheBusinessScope business;
    private final Runnable active;
    private final ConnectorProvisioner connectors;

    SharedSrsRecoveryInspector(MongoConfigurationDomain configuration,MongoCacheDomain cache,CacheBusinessScope business,
            Runnable active, ConnectorProvisioner connectors) {
        this.connectors = Objects.requireNonNull(connectors);
        this.configuration=Objects.requireNonNull(configuration);this.cache=Objects.requireNonNull(cache);
        this.business=Objects.requireNonNull(business);this.active=Objects.requireNonNull(active);
    }

    StorageRecoveryCommands.Manifest inspect(StorageRecoveryCommands.Selection selection) {
        active.run();long revision=configuration.configurationRevision();
        if(selection.extent()!=StorageRecoveryCommands.Extent.SHARED_SRS)throw fenced();
        String capture=SourceCaptureIdentity.sharedCapture(selection.canonicalChain());
        var previous=configuration.capturePreparations().read(business,capture).orElseThrow(SharedSrsRecoveryInspector::fenced);
        requireSelection(selection,previous);
        var observed=snapshot(previous);
        var manifest=manifest(selection,observed,revision);
        requireRest(observed);requireConfiguration(manifest);
        if(revision!=configuration.configurationRevision())throw fenced();return manifest;
    }

    SharedSrsRecoverySnapshot snapshot(CapturePreparation previous) {
        active.run();return cache.srs(business,active).consumers().inspectSharedRecovery(previous);
    }

    StorageRecoveryCommands.Manifest manifest(StorageRecoveryCommands.Selection selection,SharedSrsRecoverySnapshot observed,long revision) {
        return manifest(selection, observed, revision, true);
    }

    private StorageRecoveryCommands.Manifest manifest(StorageRecoveryCommands.Selection selection,
            SharedSrsRecoverySnapshot observed, long revision, boolean verifyArtifact) {
        active.run();requireSelection(selection,observed.previous());
        var artifacts=ReadOnlyArtifactSnapshot.capture(configuration.artifacts());
        var definitions=definitions(artifacts,observed);
        var token=configuration.requiredNotes().guardedBy(active).open(new RequiredNoteOwner(business.bindingVersion(),
                "pdk.chain."+selection.canonicalChain(),RequiredNoteOwner.Kind.CHAIN,selection.canonicalChain(),0));
        var origin=configuration.requiredNotes().guardedBy(active).origin(token);ConnectorNoteOrigin.requireReadable(origin);
        var retainedTables = new HashMap<String, Map<String, Set<String>>>();
        for(var consumer:observed.consumers()) {
            var key=consumer.context().key();
            var pipeline=StoredArtifacts.requirePipeline(artifacts,key.pipelineId());
            if (!pipeline.sourceBindings().contains(key.sourceId())) throw fenced();
            // The observed member still owns this shared cursor during a direct interval.
            var current = pipeline.sourceReference(key.sourceId());
            var ref = SourceRef.of(current.id(), true, current.nodeConfig(), current.alias(), current.startFrom());
            var source=StoredArtifacts.requireSource(artifacts,ref.id());
            var settings=io.tapstate.core.model.PipelineSourceConfig.settings(ref,source);
            String canonical=io.tapstate.core.model.PipelineSourceConfig.chain(ref,source);
            var retained = io.tapstate.core.model.PipelineSourceConfig.directCoordinate(ref, source);
            var authored = PipelineSourceConfig.authoredChain(ref, source);
            var selected = canonical.equals(selection.canonicalChain()) ? PipelineSourceConfig.sharedReference(ref, source) : ref;
            if ((!canonical.equals(selection.canonicalChain()) && !retained.equals(selection.canonicalChain())
                    && !authored.equals(selection.canonicalChain()))
                    || !SourceCaptureIdentity.physical(source.connector(),settings).equals(observed.previous().sourceIdentityHash())
                    || !ConnectorNoteOrigin.matches(origin,source.connector(),origin.artifactHash(),settings,selected.nodeConfig()))throw fenced();
            if (!verifyArtifact) continue;
            retainedTables.computeIfAbsent(key.pipelineId(), ignored -> new HashMap<>()).put(key.sourceId(), consumer.tables());
            if (!returning(pipeline, current) && selected != ref) {
                var artifact = connectors.resolve(source.connector(), origin.artifactHash());
                if (!ConnectorNoteOrigin.inheritsNodeSettings(source.connector(), artifact, settings, ref.nodeConfig())
                        || !ConnectorNoteOrigin.sourcePreImageMatches(origin, artifact, settings, ref.nodeConfig()))
                    throw new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT, Map.of("source", source.id(),
                            "capture", observed.previous().captureId(), "pipelines", key.pipelineId()), null);
            }
        }
        if (verifyArtifact) requireSubscriptions(artifacts, observed, retainedTables, origin);
        for(var resource:artifacts.list())if(resource instanceof SourceResource source) {
            String key = source.srs() == null ? null : source.srs().key();
            String canonical = SourceCaptureIdentity.pipelineShared(source.connector(), source.config(), key, Map.of());
            String legacy = SourceCaptureIdentity.resolve(source.connector(), source.config(), key);
            if ((canonical.equals(selection.canonicalChain()) || legacy.equals(selection.canonicalChain()))
                    && (!SourceCaptureIdentity.physical(source.connector(),source.config())
                    .equals(observed.previous().sourceIdentityHash())
                    || !ConnectorNoteOrigin.matches(origin,source.connector(),origin.artifactHash(),source.config(),Map.of())))throw fenced();
        }
        String dependency=CanonicalHash.ofText(JsonWriter.write(List.of("shared-srs-recovery",observed.controlHash(),definitions,
                token.generation(),origin.connectorId(),origin.artifactHash(),CanonicalHash.ofText(Base64.getEncoder().encodeToString(origin.settings())))));
        return new StorageRecoveryCommands.Manifest(selection,observed.pipelines().keySet(),definitions,dependency,revision,observed);
    }

    /** No SRS/CACHE business reads, connector calls or member RPC: usable inside the original CONFIG guard. */
    void requireConfiguration(StorageRecoveryCommands.Manifest original) {
        requireConfiguration(original, false);
    }

    void requireConfiguration(StorageRecoveryCommands.Manifest original, boolean verifyArtifact) {
        var actual=manifest(original.selection(),original.sharedSrs(),original.configurationRevision(),verifyArtifact);
        if(!original.definitionHashes().equals(actual.definitionHashes()) || !original.dependencyHash().equals(actual.dependencyHash()))throw fenced();
        for(var pipeline:original.sharedSrs().pipelines().values()) {
            String id=pipeline.scope().pipelineId();
            var mapping=configuration.pipelineStates().read(id).orElseThrow(SharedSrsRecoveryInspector::fenced);
            var preparation=configuration.preparations().read(id).orElseThrow(SharedSrsRecoveryInspector::fenced);
            var intent=configuration.intents().load(id).orElseThrow(SharedSrsRecoveryInspector::fenced);
            if(mapping.phase()!=PipelineStateMapping.Phase.ACTIVE || mapping.stateGeneration()!=pipeline.scope().stateGeneration()
                    || preparation.phase()!=PipelinePreparation.Phase.COMPLETE || !pipeline.scope().equals(preparation.scope())
                    || intent.deleted() || !intent.scope().equals(pipeline.scope()))throw fenced();
        }
    }

    void requireRest(SharedSrsRecoverySnapshot observed) {
        active.run();
        for(var pipeline:observed.pipelines().values()) {
            var scope=pipeline.scope();String id=scope.pipelineId();
            var actual=cache.pipelineStates(scope).read(id).orElseThrow(SharedSrsRecoveryInspector::fenced);
            var intent=configuration.intents().load(id).orElseThrow(SharedSrsRecoveryInspector::fenced);
            if(intent.deleted() || !intent.scope().equals(scope))throw fenced();
            if(!LivePipelines.isAtRest(actual,intent.desired()))throw new TapstateException(ArtifactError.PIPELINE_NOT_STOPPED,
                    Map.of("id",id,"actual",StateJson.parse(actual.stateJson()).name(),"desired",intent.desired().targetState().name()),null);
        }
    }

    private Map<String,String> definitions(ReadOnlyArtifactSnapshot artifacts,SharedSrsRecoverySnapshot observed) {
        var hashes=new TreeMap<String,String>();var queue=new ArrayDeque<Resource>();
        for(String id:observed.pipelines().keySet())queue.add(StoredArtifacts.requirePipeline(artifacts,id));
        while(!queue.isEmpty()) {
            var resource=queue.remove();if(hashes.putIfAbsent(resource.id(),CanonicalHash.of(resource))!=null)continue;
            for(var edge:ReferenceGraph.declaredReferences(resource)) {
                var dependency=artifacts.get(edge.id()).orElseThrow(SharedSrsRecoveryInspector::fenced);
                if(!dependency.kind().equals(edge.kind()))throw fenced();queue.add(dependency);
            }
            if(resource instanceof PipelineResource authored) {
                var pipeline=PipelineInlining.inline(authored,artifacts);
                if(pipeline.view() instanceof ViewBlock.Inline view) {
                    String managed=artifacts.managedDefaultSourceId().orElseThrow(SharedSrsRecoveryInspector::fenced);
                    queue.add(StoredArtifacts.requireSource(artifacts,ViewTargetResolver.resolve(view,managed).sourceId()));
                }
            }
        }
        return hashes;
    }
    private static boolean returning(PipelineResource pipeline, SourceRef ref) {
        return ref instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs())
                && (pipeline.settings() == null || pipeline.settings().readMode() != ReadMode.SNAPSHOT_ONLY);
    }

    // Clearing the affected Pipeline removes its entire binding roster, including inputs on healthy chains.
    private void requireSubscriptions(ReadOnlyArtifactSnapshot artifacts, SharedSrsRecoverySnapshot observed,
            Map<String, Map<String, Set<String>>> retainedTables, RequiredNoteOrigin origin) {
        record Destination(String chain, String identity) {}
        var destinations = new HashMap<Destination, Optional<RequiredNoteOrigin>>();
        destinations.put(new Destination(observed.previous().canonicalChainId(), observed.previous().sourceIdentityHash()),
                Optional.of(origin));
        var artifactsByConnector = new HashMap<String, ConnectorRef>();
        var discoveries = new HashMap<String, Optional<DiscoveredSourceModel>>();
        for (var affected : observed.pipelines().values()) {
            var scope = affected.scope();
            var authored = StoredArtifacts.requirePipeline(artifacts, scope.pipelineId());
            var pipeline = PipelineInlining.inline(authored, artifacts);
            PipelinePreparationInputs routes = null;
            for (var ref : pipeline.sources()) {
                if (!returning(pipeline, ref)) continue;
                var source = StoredArtifacts.requireSource(artifacts, ref.id());
                // Explicit names survive a discovery gap. Membership alone does not select an input after a graph edit.
                var declared = SourceTableSelection.forOutputNames(source, null);
                var tables = PipelineTableSelection.forOutputNames(pipeline, ref, declared.tables());
                if (tables.isEmpty() && !declared.unresolved().isEmpty()) {
                    var model = discoveries.computeIfAbsent(source.id(), id -> cache.schemas(business, active).get(id));
                    var names = SourceTableSelection.forOutputNames(source, SourceDiscovery.matched(model, source));
                    tables = PipelineTableSelection.forOutputNames(pipeline, ref, names.tables());
                    if (tables.isEmpty()) {
                        var retained = retainedTables.getOrDefault(scope.pipelineId(), Map.of()).get(ref.binding());
                        if (retained == null) {
                            if (routes == null) routes = cache.retainedSourceRoutes(scope, active);
                            if (!routes.pipelineHash().equals(CanonicalHash.of(authored))
                                    || !CanonicalHash.of(source).equals(routes.sourceHashes().get(ref.binding()))) throw fenced();
                            retained = routes.selectedTables().get(ref.binding());
                        }
                        tables = PipelineTableSelection.forOutputNames(pipeline, ref, retained.stream()
                                .filter(table -> SourceTableSelection.selectsTableName(source, table)).toList());
                    }
                }
                var selection = SourceCaptureResolution.forSelectedTables(pipeline, ref, source, tables);
                if (selection.isEmpty()) continue;
                var node = StoreBackedDagSource.captureConnectorNode(pipeline, ref, source, selection.orElseThrow(), false);
                var artifact = PipelineConnectorExecutions.subscriptionArtifact(scope, node,
                        id -> artifactsByConnector.computeIfAbsent(id, connectors::resolve));
                var destination = new Destination(node.sourceSharedChain(),
                        SourceCaptureIdentity.physical(node.connectorId(), node.settings()));
                var target = destinations.computeIfAbsent(destination,
                        key -> destinationOrigin(scope, key.chain(), key.identity()));
                if (target.isPresent() && (!target.get().artifactHash().equals(artifact.contentHash())
                        || !ConnectorNoteOrigin.sourcePreImageMatches(target.get(), artifact, node.settings(), node.subscription().nodeConfig())))
                    throw new TapstateException(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT, Map.of("source", source.id(),
                            "capture", SourceCaptureIdentity.sharedCapture(destination.chain()), "pipelines", scope.pipelineId()), null);
            }
        }
    }

    private Optional<RequiredNoteOrigin> destinationOrigin(PipelineIntentScope scope, String chain, String identity) {
        String capture = SourceCaptureIdentity.sharedCapture(chain);
        return configuration.capturePreparations().read(business, capture).map(preparation -> {
            if (preparation.mode() != CapturePreparation.Mode.SHARED_SRS || !business.equals(preparation.scope())
                    || !chain.equals(preparation.canonicalChainId()) || !capture.equals(preparation.captureId())
                    || !identity.equals(preparation.sourceIdentityHash())) throw fenced();
            var fixed = configuration.requiredNotes().guardedBy(active);
            var origin = fixed.origin(fixed.open(PipelineConnectorExecutions.chainOwner(scope, chain)));
            ConnectorNoteOrigin.requireReadable(origin);
            return origin;
        });
    }

    private void requireSelection(StorageRecoveryCommands.Selection selected,CapturePreparation previous) {
        if(selected.extent()!=StorageRecoveryCommands.Extent.SHARED_SRS || previous.mode()!=CapturePreparation.Mode.SHARED_SRS
                || !business.equals(previous.scope()) || !selected.canonicalChain().equals(previous.canonicalChainId())
                || !selected.physicalChain().equals(previous.chainId())
                || !previous.captureId().equals(SourceCaptureIdentity.sharedCapture(previous.canonicalChainId())))throw fenced();
    }
    private static TapstateException fenced(){return ThreeLayerStorePort.refused();}
}
