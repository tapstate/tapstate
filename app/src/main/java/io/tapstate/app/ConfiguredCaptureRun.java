package io.tapstate.app;

import io.tapstate.adapters.pdk.*;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.spi.capture.CaptureConfig;
import io.tapstate.spi.store.*;
import java.util.Map;
import java.util.Objects;

/** Fixed necessary-note coordinates; a shared physical drive outlives its opening Pipeline. */
record ConfiguredCaptureRun(ExecutionFence original, PipelineNode node, RequiredNoteScope primary, RequiredNoteScope global,
        String connectorId, String artifactHash, ConnectorRef startupArtifact) {
    ConfiguredCaptureRun(ExecutionFence original, PipelineNode node, RequiredNoteScope primary, RequiredNoteScope global,
            String connectorId, String artifactHash) {
        this(original, node, primary, global, connectorId, artifactHash, null);
    }

    ConfiguredCaptureRun retained() {
        return startupArtifact == null ? this : new ConfiguredCaptureRun(original, node, primary, global, connectorId, artifactHash);
    }

    ConfiguredCaptureRun {
        Objects.requireNonNull(node,"node"); Objects.requireNonNull(primary,"primary"); Objects.requireNonNull(global,"global");
        if (original == null && primary.owner().kind() != RequiredNoteOwner.Kind.CHAIN
                || original != null && (original.scope()==null || !original.pipelineId().equals(node.pipelineId())
                    || !global.owner().ownerId().equals(original.scope().clusterId())
                    || global.owner().bindingVersion()!=original.scope().bindingVersion())
                || primary.owner().kind()==RequiredNoteOwner.Kind.PIPELINE && !ConfiguredSinkRun.privateOwnerMatches(
                        primary.owner(), original, node, PipelineNode.Purpose.CAPTURE)
                || connectorId==null || connectorId.isBlank() || artifactHash==null || !artifactHash.matches("[a-f0-9]{64}")
                || startupArtifact != null && (!artifactHash.equals(startupArtifact.contentHash()) || primary.owner().kind() != RequiredNoteOwner.Kind.CHAIN)
                || global.owner().kind()!=RequiredNoteOwner.Kind.GLOBAL
                || primary.owner().bindingVersion()!=global.owner().bindingVersion()
                || primary.owner().kind()==RequiredNoteOwner.Kind.GLOBAL) throw new IllegalArgumentException("invalid fixed capture notes");
    }

    /** Original start preparation opens only CONFIG-reserved scopes, before any connector code. */
    static ConfiguredCaptureRun prepare(ExecutionFence original, CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, Runnable requireOriginalStart) {
        return prepare(original,config,notes,provisioner,requireOriginalStart,false);
    }
    static ConfiguredCaptureRun prepare(ExecutionFence original,CaptureConfig config,RequiredNoteStore notes,
            ConnectorProvisioner provisioner,Runnable requireOriginalStart,boolean recoveryPinned) {
        return prepare(original, config, notes, provisioner, requireOriginalStart, recoveryPinned, false);
    }

    static ConfiguredCaptureRun prepareStartup(ExecutionFence original, CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, Runnable requireOriginalStart) {
        return prepare(original, config, notes, provisioner, requireOriginalStart, false, true);
    }

    private static ConfiguredCaptureRun prepare(ExecutionFence original, CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, Runnable requireOriginalStart, boolean recoveryPinned, boolean startup) {
        return provisioner.withArtifactRetention(() -> prepareRetainingArtifact(
                original, config, notes, provisioner, requireOriginalStart, recoveryPinned, startup));
    }

    private static ConfiguredCaptureRun prepareRetainingArtifact(ExecutionFence original, CaptureConfig config,
            RequiredNoteStore notes, ConnectorProvisioner provisioner, Runnable requireOriginalStart,
            boolean recoveryPinned, boolean startup) {
        Objects.requireNonNull(requireOriginalStart,"requireOriginalStart"); requireOriginalStart.run();
        if (original.scope()==null || config.node()==null || !original.pipelineId().equals(config.node().pipelineId())) throw unavailable();
        var fixed=notes.guardedBy(requireOriginalStart); var scope=original.scope();
        RequiredNoteOwner owner=config.sharedNotes()==null
                ? RequiredNoteOwner.forNode(scope.bindingVersion(),config.node(),PipelineNode.Purpose.CAPTURE,scope.stateGeneration())
                : new RequiredNoteOwner(scope.bindingVersion(),"pdk.chain."+config.sharedNotes().sharedBy(),
                        RequiredNoteOwner.Kind.CHAIN,config.sharedNotes().sharedBy(),0);
        var globalOwner = new RequiredNoteOwner(scope.bindingVersion(), "pdk.global-state", RequiredNoteOwner.Kind.GLOBAL, scope.clusterId(), 0);
        var captured = startup ? fixed.openCaptureScopes(owner, globalOwner)
                : new RequiredNoteStore.CaptureScopes(fixed.open(owner), fixed.open(globalOwner));
        var primary = captured.primary();
        var global = captured.global();
        var retainedScope = primary;
        var pinned = fixed.originIfPresent(primary).orElse(null);
        if (pinned == null && recoveryPinned) {
            retainedScope = fixed.open(RequiredNoteOwner.forNode(scope.bindingVersion(), config.node(),
                    PipelineNode.Purpose.CAPTURE, scope.stateGeneration()));
            pinned = fixed.origin(retainedScope);
        }
        boolean normalize = pinned != null && !matches(pinned, config, pinned.artifactHash());
        if (normalize && (retainedScope.equals(primary) || !config.nodeConfig().isEmpty())) throw unavailable();
        var artifact = pinned != null ? provisioner.resolveRetained(fixed, retainedScope, pinned)
                : startup ? provisioner.resolveCaptureStartup(config.connectorId()) : provisioner.resolve(config.connectorId());
        requireOriginalStart.run();
        if (normalize && !LegacySharedCapture.inheritedOrigin(pinned, config.connectorId(), artifact, config.settings()))
            throw unavailable();
        var expected = pinned == null || normalize
                ? ConnectorNoteOrigin.capturePipeline(config.connectorId(), artifact, config.settings(), config.nodeConfig())
                : pinned;
        if (pinned == null) provisioner.retain(artifact);
        var prepared = startup ? fixed.prepareSharedOrigin(primary, expected) : fixed.prepareOrigin(primary, expected);
        if (!expected.equals(prepared)) throw unavailable();
        if (pinned == null || !retainedScope.equals(primary)) provisioner.markBound(fixed, primary, expected);
        requireOriginalStart.run();
        return new ConfiguredCaptureRun(original, config.node(), primary, global, config.connectorId(),
                artifact.contentHash(), startup ? artifact : null);
    }

    static ConfiguredCaptureRun prepareSource(CacheBusinessScope scope, CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, ConnectorRef selected, Runnable guard) {
        return provisioner.withArtifactRetention(() -> {
            var fixed = notes.guardedBy(guard);
            String chain = config.sharedNotes().sharedBy();
            var shared = new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain,
                    RequiredNoteOwner.Kind.CHAIN, chain, 0);
            var global = new RequiredNoteOwner(scope.bindingVersion(), "pdk.global-state",
                    RequiredNoteOwner.Kind.GLOBAL, scope.clusterId(), 0);
            var captured = fixed.openCaptureScopes(shared, global);
            var primary = captured.primary();
            var retained = fixed.originIfPresent(primary).orElse(null);
            if (retained != null) {
                if (!matches(retained, config, retained.artifactHash())) throw unavailable();
                var exact = provisioner.resolveRetained(fixed, primary, retained);
                return new ConfiguredCaptureRun(null, config.node(), primary, captured.global(), config.connectorId(),
                        exact.contentHash());
            }
            var expected = ConnectorNoteOrigin.capturePipeline(config.connectorId(), selected, config.settings(), config.nodeConfig());
            provisioner.retain(selected);
            if (!expected.equals(fixed.prepareSharedOrigin(primary, expected))) throw unavailable();
            provisioner.markBound(fixed, primary, expected);
            return new ConfiguredCaptureRun(null, config.node(), primary, captured.global(), config.connectorId(),
                    selected.contentHash(), selected);
        });
    }

    static ConfiguredCaptureRun prepareBound(ExecutionFence original, CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, Runnable guard, ConnectorRunBindings.Binding binding,
            ConnectorRunBindings.Binding previous, boolean sharedStartup) {
        return provisioner.withArtifactRetention(() -> prepareBoundRetainingArtifact(
                original, config, notes, provisioner, guard, binding, previous, sharedStartup));
    }

    private static ConfiguredCaptureRun prepareBoundRetainingArtifact(ExecutionFence original, CaptureConfig config,
            RequiredNoteStore notes, ConnectorProvisioner provisioner, Runnable guard,
            ConnectorRunBindings.Binding binding, ConnectorRunBindings.Binding previous, boolean sharedStartup) {
        var fixed = notes.guardedBy(guard);
        var owner = binding.notes().owner();
        var globalOwner = new RequiredNoteOwner(original.scope().bindingVersion(), "pdk.global-state",
                RequiredNoteOwner.Kind.GLOBAL, original.scope().clusterId(), 0);
        var opened = sharedStartup ? fixed.openCaptureScopes(owner, globalOwner) : null;
        RequiredNoteScope scope = opened == null ? fixed.open(owner) : opened.primary();
        ConnectorRef artifact;
        var existing = fixed.originIfPresent(scope);
        if (existing.isEmpty()) {
            artifact = provisioner.resolve(config.connectorId(), binding.sha256());
            provisioner.retain(artifact);
            if (previous == null) {
                var origin = ConnectorNoteOrigin.capturePipeline(config.connectorId(), artifact,
                        config.settings(), config.nodeConfig());
                if (!fixed.prepareOrigin(scope, origin).equals(origin)) throw unavailable();
                provisioner.markBound(fixed, scope, origin);
            } else {
                var precedingOrigin = fixed.origin(previous.notes());
                if (!matches(precedingOrigin, config, previous.sha256())) throw unavailable();
                var origin = new RequiredNoteOrigin(config.connectorId(), binding.sha256(), precedingOrigin.settings());
                scope = fixed.prepareArtifactBinding(owner, origin, previous.notes());
            }
        } else {
            var origin = existing.orElseThrow();
            if (!matches(origin, config, binding.sha256())) throw unavailable();
            artifact = provisioner.resolveRetained(fixed, scope, origin);
        }
        var global = opened == null ? fixed.open(globalOwner) : opened.global();
        guard.run();
        return new ConfiguredCaptureRun(original, config.node(), scope, global, config.connectorId(), binding.sha256(),
                sharedStartup ? artifact : null);
    }

    /** The physical CAPTURE or private Pipeline supplies its own original guard, never its opener's live command. */
    PdkCapturePort port(CaptureConfig config, RequiredNoteStore notes, ConnectorProvisioner provisioner, Runnable requireRun) {
        Objects.requireNonNull(requireRun,"requireRun"); requireRun.run();
        if (!node.equals(config.node()) || !connectorId.equals(config.connectorId())
                || (config.sharedNotes()==null
                        ? !primary.owner().hasPurpose(PipelineNode.Purpose.CAPTURE)
                        : primary.owner().kind()!=RequiredNoteOwner.Kind.CHAIN || !primary.owner().ownerId().equals(config.sharedNotes().sharedBy()))) throw unavailable();
        String primaryName = config.sharedNotes() == null
                ? RequiredNoteOwner.namespace(node, PipelineNode.Purpose.CAPTURE) : primary.owner().namespace();
        var captured=Map.of(primaryName,primary,global.owner().namespace(),global);
        long generation = original == null ? 0 : original.scope().stateGeneration();
        java.util.function.Function<String, RequiredNoteScope> opener = namespace -> {
            var token = captured.get(namespace);
            if (token == null) throw unavailable();
            return token;
        };
        var scopes = startupArtifact == null
                ? ConnectorNoteScopes.forBoundRun(notes, primaryName, primary, global, requireRun, generation)
                : ConnectorNoteScopes.forCapture(notes, opener, requireRun, true, generation);
        var openingArtifact = new java.util.concurrent.atomic.AtomicReference<>(startupArtifact);
        ConnectorProvisioner exact=id -> {
            requireRun.run(); if (!connectorId.equals(id)) throw unavailable();
            var capturedRef = openingArtifact.getAndSet(null);
            var artifact = capturedRef == null ? provisioner.resolve(id, artifactHash)
                    : provisioner.revalidateCaptureStartup(id, capturedRef);
            requireRun.run();
            return artifact;
        };
        return PdkCapturePort.withRequiredNotes(exact,null,scopes);
    }

    /** Current discovery cannot grant a source policy without the original configuration and artifact. */
    SourceModelComparison preparedModelComparison(CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, Runnable requireRun) {
        if (startupArtifact == null) return modelComparison(config, notes, provisioner, requireRun);
        requireRun.run();
        return PdkSourceModelComparison.forVerifiedArtifact(connectorId, startupArtifact);
    }

    SourceModelComparison modelComparison(CaptureConfig config, RequiredNoteStore notes,
            ConnectorProvisioner provisioner, Runnable requireRun) {
        requireRun.run();
        if (!node.equals(config.node()) || !connectorId.equals(config.connectorId())
                || (config.sharedNotes()==null
                        ? !primary.owner().hasPurpose(PipelineNode.Purpose.CAPTURE)
                        : primary.owner().kind()!=RequiredNoteOwner.Kind.CHAIN
                                || !primary.owner().ownerId().equals(config.sharedNotes().sharedBy()))) throw unavailable();
        var artifact = provisioner.resolve(connectorId, artifactHash);
        if (!artifactHash.equals(artifact.contentHash())) throw unavailable();
        if (!matches(notes.guardedBy(requireRun).origin(primary), config, artifactHash)) throw unavailable();
        requireRun.run();
        return PdkSourceModelComparison.forVerifiedArtifact(connectorId, artifact);
    }

    private static boolean matches(RequiredNoteOrigin origin, CaptureConfig config, String artifactHash) {
        return ConnectorNoteOrigin.matches(origin, config.connectorId(), artifactHash, config.settings(), config.nodeConfig());
    }
    private static TapstateException unavailable() { return new TapstateException(IoError.NOTE_SCOPE_UNAVAILABLE,Map.of(),null); }
}
