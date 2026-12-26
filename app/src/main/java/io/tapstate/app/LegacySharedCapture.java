package io.tapstate.app;

import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.RequiredNoteOrigin;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CapturePreparation;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.SrsConsumerKey;
import io.tapstate.spi.store.SrsConsumerMembership;
import io.tapstate.spi.store.SrsConsumerStore;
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

    static Optional<Retained> find(PipelineIntentScope scope, SourceCaptureResolution source,
            Function<String, Optional<CapturePreparation>> read, Supplier<SrsConsumerStore> consumers) {
        if (source.priorAuthoredChain() != null) {
            var authored = read.apply(SourceCaptureIdentity.sharedCapture(source.priorAuthoredChain()))
                    .flatMap(preparation -> find(scope, source, preparation, consumers));
            if (authored.isPresent()) return authored;
        }
        String legacy = source.config().directCoordinate();
        if (legacy == null || legacy.equals(source.chainId().value())) return Optional.empty();
        return read.apply(SourceCaptureIdentity.sharedCapture(legacy))
                .flatMap(preparation -> find(scope, source, preparation, consumers));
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
