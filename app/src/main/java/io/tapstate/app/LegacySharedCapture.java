package io.tapstate.app;

import io.tapstate.core.model.canonical.SourceCaptureIdentity;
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
        var key = new SrsConsumerKey(preparation.chainId(), scope.pipelineId(), source.sourceId());
        return consumers.get().findMembership(key)
                .filter(member -> !member.detached() && member.context().key().equals(key)
                        && member.context().stateGeneration() == scope.stateGeneration())
                .map(member -> {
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

    static boolean legacyCoordinate(SourceCaptureResolution source, CapturePreparation preparation) {
        return (preparation.canonicalChainId().equals(source.config().directCoordinate())
                || preparation.canonicalChainId().equals(source.priorAuthoredChain()))
                && !preparation.canonicalChainId().equals(source.chainId().value());
    }
}
