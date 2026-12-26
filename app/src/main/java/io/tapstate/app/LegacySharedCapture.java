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

    static List<SrsConsumerMembership> active(PipelineIntentScope scope, SrsConsumerStore consumers) {
        return consumers.forPipeline(scope).stream()
                .filter(member -> !member.detached() && member.context().stateGeneration() == scope.stateGeneration()
                        && scope.pipelineId().equals(member.context().key().pipelineId()))
                .toList();
    }

    static Optional<SrsConsumerMembership> published(PipelineIntentScope scope, String node, SrsConsumerStore consumers) {
        var members = active(scope, consumers).stream()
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
