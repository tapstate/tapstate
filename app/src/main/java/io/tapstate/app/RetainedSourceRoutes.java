package io.tapstate.app;

import io.tapstate.core.dsl.SharedReplicaInputs;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.PipelinePreparationInputs;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Resolves retained copy routes against the saved Source without editing the Pipeline definition. */
final class RetainedSourceRoutes {
    private RetainedSourceRoutes() {}

    static Set<String> directOverrides(PipelineResource authored, PipelineResource inlined,
            Map<String, SourceResource> sources, PipelinePreparationInputs retained) {
        if (authored.settings() != null && authored.settings().readMode() == ReadMode.SNAPSHOT_ONLY) return Set.of();
        var required = SharedReplicaInputs.resolve(inlined, Map.of()).stream()
                .map(SharedReplicaInputs.Dependency::node).collect(Collectors.toSet());
        boolean sameDefinition = retained.pipelineHash().equals(CanonicalHash.of(authored));
        var heldDirect = retained.directChannels().stream().map(channel -> channel.context().sourceId()).collect(Collectors.toSet());
        return authored.sources().stream().filter(ref -> ref instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs()))
                .filter(ref -> !required.contains(ref.binding()))
                .filter(ref -> !retained.selectedTables().getOrDefault(ref.binding(), Set.of()).isEmpty())
                .filter(ref -> {
                    var source = sources.get(ref.id());
                    return source != null && (!source.srsEnabled() || sameDefinition && heldDirect.contains(ref.binding()));
                }).map(SourceRef::binding).collect(Collectors.toUnmodifiableSet());
    }
}
