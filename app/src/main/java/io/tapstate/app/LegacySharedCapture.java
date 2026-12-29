package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorNoteOrigin;
import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CapturePreparation;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SourceBindingIdentity;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerMembership;
import io.tapstate.spi.store.SrsConsumerStore;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** A pre-isolation capture is available only to a consumer already attached in this generation. */
final class LegacySharedCapture {
    record Retained(CapturePreparation preparation, SrsConsumerMembership member) {}

    private LegacySharedCapture() {}

    static Optional<RequiredNoteOrigin> recoveryOrigin(PipelineIntentScope scope, String source, RequiredNoteStore notes) {
        var owner = RequiredNoteOwner.forNode(scope.bindingVersion(), new PipelineNode(scope.pipelineId(), source),
                PipelineNode.Purpose.CAPTURE, scope.stateGeneration());
        return notes.originIfPresent(notes.open(owner));
    }

    static boolean matchesBase(String chain, String base, String hash) {
        return base != null && (chain.equals(base) || chain.equals(SourceCaptureIdentity.versionedSharedChain(base, hash, null)));
    }

    static boolean provesBase(ConnectorRunBindings.Binding binding, String base) {
        return binding != null && binding.chainId() != null && base != null
                && SourceCaptureIdentity.sharedCapture(binding.chainId()).equals(binding.captureId())
                && (binding.baseSharedChain() == null ? matchesBase(binding.chainId(), base, binding.sha256())
                        : base.equals(binding.baseSharedChain()));
    }

    static List<SrsConsumerMembership> active(PipelineIntentScope scope, SrsConsumerStore consumers) {
        return active(scope, consumers.forPipeline(scope));
    }

    private static List<SrsConsumerMembership> active(PipelineIntentScope scope, List<SrsConsumerMembership> history) {
        return history.stream()
                .filter(member -> !member.detached() && member.context().stateGeneration() == scope.stateGeneration()
                        && scope.pipelineId().equals(member.context().key().pipelineId()))
                .toList();
    }

    static Optional<SrsConsumerMembership> published(PipelineIntentScope scope, String node, SrsConsumerStore consumers) {
        return published(scope, node, consumers.forPipeline(scope));
    }

    static Optional<SrsConsumerMembership> published(PipelineIntentScope scope, String node, List<SrsConsumerMembership> history) {
        var members = active(scope, history).stream()
                .filter(member -> node.equals(member.context().key().sourceId())).toList();
        if (members.size() > 1) throw PipelineConnectorExecutions.rebuildRequired(scope);
        return members.stream().findFirst();
    }

    // The discriminator of an ordinary handoff is not stored in the membership. Without the binding,
    // only an independently reproducible chain or the original Source lifetime and revision prove the base.
    static void requireBase(PipelineIntentScope scope, SrsConsumerMembership member, String base, String hash,
            Supplier<Optional<SourceBindingIdentity>> current) {
        if (!matchesBase(member.context().key().miningChainId(), base, hash)
                && (member.sourceIdentity() == null || current.get().filter(member.sourceIdentity()::equals).isEmpty()))
            throw PipelineConnectorExecutions.rebuildRequired(scope);
    }

    // A handoff discriminator hides the base. Use the retained artifact and origin to distinguish
    // an inherited Source option from a separate authored configuration after membership is proved.
    static boolean inheritedHandoff(String chain, String authored, String subscription, RequiredNoteOrigin origin,
            ConnectorRef artifact, Map<String, Object> settings, Map<String, Object> requested) {
        return defaultHandoff(chain, authored, subscription, origin, artifact, settings, requested)
                && ConnectorNoteOrigin.inheritsNodeSettings(origin.connectorId(), artifact, settings, requested)
                && ConnectorNoteOrigin.sourcePreImageMatches(origin, artifact, settings, requested);
    }

    static boolean defaultHandoff(String chain, String authored, String subscription, RequiredNoteOrigin origin,
            ConnectorRef artifact, Map<String, Object> settings, Map<String, Object> requested) {
        return chain.startsWith("mcv-") && authored != null && !authored.equals(subscription)
                && !matchesBase(chain, authored, origin.artifactHash())
                && ConnectorNoteOrigin.matches(origin, origin.connectorId(), artifact.contentHash(), settings, Map.of())
                && !ConnectorNoteOrigin.matches(origin, origin.connectorId(), artifact.contentHash(), settings, requested);
    }

    static boolean authored(SourceCaptureResolution source, String chain, RequiredNoteOrigin origin,
            ConnectorRef artifact, Map<String, Object> requested) {
        String base = source.chainId().value();
        return matchesBase(chain, source.priorAuthoredChain(), origin.artifactHash())
                || chain.startsWith("mcv-") && !matchesBase(chain, base, origin.artifactHash())
                        && !inheritedHandoff(chain, source.priorAuthoredChain(), base, origin, artifact,
                                source.config().settings(), requested);
    }

    static Optional<Retained> retained(PipelineIntentScope scope, SourceCaptureResolution canonical,
            Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers,
            Supplier<RequiredNoteStore> required, java.util.function.BooleanSupplier recovery,
            Supplier<Optional<SourceBindingIdentity>> identity) {
        return retained(scope, canonical, read, consumers, required, recovery, identity,
                published(scope, canonical.sourceId(), consumers.get()));
    }

    static Optional<Retained> retained(PipelineIntentScope scope, SourceCaptureResolution canonical,
            Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers,
            Supplier<RequiredNoteStore> required, java.util.function.BooleanSupplier recovery,
            Supplier<Optional<SourceBindingIdentity>> identity, Optional<SrsConsumerMembership> current) {
        var legacy = find(scope, canonical, read, consumers);
        boolean pinned = legacy.isEmpty() && recovery.getAsBoolean();
        if (pinned) legacy = recovered(scope, canonical, read, consumers, required.get());
        if (legacy.isPresent()) {
            if (current.isPresent() && !current.get().equals(legacy.get().member()))
                throw PipelineConnectorExecutions.rebuildRequired(scope);
            return legacy;
        }
        // A handoff discriminator cannot be reconstructed from a later intent. Follow the actual reader.
        if (current.isEmpty()) return Optional.empty();
        var member = current.orElseThrow();
        var chain = member.context().key().miningChainId();
        if (!chain.startsWith("mcv-")) {
            // A replacement keeps its canonical note owner but has a different physical chain.
            String selected = canonical.chainId().value();
            return Optional.of(read.apply(SourceCaptureIdentity.sharedCapture(selected))
                    .filter(prepared -> selected.equals(prepared.canonicalChainId()) && chain.equals(prepared.chainId()))
                    .flatMap(prepared -> attached(scope, canonical, prepared, consumers))
                    .filter(value -> value.member().equals(member))
                    .orElseThrow(() -> PipelineConnectorExecutions.rebuildRequired(scope)));
        }
        if (pinned) throw PipelineConnectorExecutions.rebuildRequired(scope);
        var retained = read.apply(SourceCaptureIdentity.sharedCapture(chain))
                .filter(prepared -> chain.equals(prepared.canonicalChainId()) && chain.equals(prepared.chainId()))
                .flatMap(prepared -> attached(scope, canonical, prepared, consumers))
                .filter(value -> value.member().equals(member)).orElseThrow(ThreeLayerStorePort::refused);
        var notes = required.get();
        var origin = notes.originIfPresent(notes.open(PipelineConnectorExecutions.chainOwner(scope, chain)))
                .orElseThrow(ThreeLayerStorePort::refused);
        if (!matchesBase(chain, canonical.chainId().value(), origin.artifactHash()))
            requireBase(scope, member, canonical.priorAuthoredChain(), origin.artifactHash(), identity);
        return Optional.of(retained);
    }

    /** Recovery could publish a versioned member without a run binding. Only its private pin identifies that version. */
    static Optional<Retained> recovered(PipelineIntentScope scope, SourceCaptureResolution source,
            Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers, RequiredNoteStore notes) {
        var pin = recoveryOrigin(scope, source.sourceId(), notes);
        if (pin.isEmpty()) return Optional.empty();
        var hash = pin.orElseThrow().artifactHash();
        for (String base : new String[]{source.priorAuthoredChain(), source.chainId().value()}) {
            if (base == null) continue;
            String chain = SourceCaptureIdentity.versionedSharedChain(base, hash, null);
            var retained = read.apply(SourceCaptureIdentity.sharedCapture(chain))
                    .filter(prepared -> chain.equals(prepared.canonicalChainId()))
                    .flatMap(prepared -> attached(scope, source, prepared, consumers));
            if (retained.isPresent()) {
                var owner = PipelineConnectorExecutions.chainOwner(scope, chain);
                if (!notes.originIfPresent(notes.open(owner)).equals(pin)) throw ThreeLayerStorePort.refused();
                return retained;
            }
        }
        return Optional.empty();
    }

    /** A confirmed private origin can predate normalization of a repeated Source setting. */
    static boolean inheritedOrigin(RequiredNoteOrigin origin, String connector, ConnectorRef ref, Map<String, Object> settings) {
        if (!(settings.get("preImage") instanceof Boolean value)) return false;
        var requested = Map.<String, Object>of("preImage", value);
        return ConnectorNoteOrigin.inheritsNodeSettings(connector, ref, settings, requested)
                && origin.equals(ConnectorNoteOrigin.capturePipeline(connector, ref, settings, requested));
    }

    static List<String> previousChains(String authored, String direct, String subscription) {
        return java.util.stream.Stream.of(authored, direct).filter(chain -> chain != null && !chain.equals(subscription))
                .distinct().toList();
    }

    static Optional<Retained> find(PipelineIntentScope scope, SourceCaptureResolution source,
            Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers) {
        return find(() -> scope, source, read, consumers);
    }

    static Optional<Retained> find(Supplier<PipelineIntentScope> scope, SourceCaptureResolution source,
            Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers) {
        for (var chain : previousChains(source.priorAuthoredChain(), source.config().directCoordinate(), source.chainId().value())) {
            var retained = read.apply(SourceCaptureIdentity.sharedCapture(chain))
                    .filter(preparation -> chain.equals(preparation.canonicalChainId()))
                    .flatMap(preparation -> attached(scope.get(), source, preparation, consumers));
            if (retained.isPresent()) return retained;
        }
        return Optional.empty();
    }

    static Optional<Retained> find(PipelineIntentScope scope, SourceCaptureResolution source,
            CapturePreparation preparation, Supplier<SrsConsumerStore> consumers) {
        return legacyCoordinate(source, preparation)
                ? attached(scope, source, preparation, consumers) : Optional.empty();
    }

    static Optional<Retained> attached(PipelineIntentScope scope, SourceCaptureResolution source,
            CapturePreparation preparation, Supplier<SrsConsumerStore> consumers) {
        return member(scope, source.sourceId(), preparation, consumers.get()).map(member -> {
                    if (preparation.mode() != CapturePreparation.Mode.SHARED_SRS
                            || !preparation.scope().equals(new CacheBusinessScope(
                                    scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation()))
                            || !preparation.captureId().equals(SourceCaptureIdentity.sharedCapture(preparation.canonicalChainId()))
                            || !preparation.sourceIdentityHash().equals(SourceCaptureIdentity.physical(
                                    source.config().connectorId(), source.config().settings())))
                        throw ThreeLayerStorePort.refused();
                    return new Retained(preparation, member);
                });
    }

    static Optional<SrsConsumerMembership> member(PipelineIntentScope scope, String node,
            CapturePreparation preparation, SrsConsumerStore consumers) {
        var key = new SrsConsumerKey(preparation.chainId(), scope.pipelineId(), node);
        return consumers.findMembership(key).filter(member -> !member.detached() && member.context().key().equals(key)
                && member.context().stateGeneration() == scope.stateGeneration());
    }

    static boolean legacyCoordinate(SourceCaptureResolution source, CapturePreparation preparation) {
        return (preparation.canonicalChainId().equals(source.config().directCoordinate())
                || preparation.canonicalChainId().equals(source.priorAuthoredChain()))
                && !preparation.canonicalChainId().equals(source.chainId().value());
    }
}
