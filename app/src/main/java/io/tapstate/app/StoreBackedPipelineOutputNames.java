package io.tapstate.app;

import io.tapstate.control.core.PipelineOutputNames;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.spi.store.StorePort;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import io.tapstate.core.model.Resource;

/** Definition-backed output coordinates; querying them neither starts nor validates a write. */
final class StoreBackedPipelineOutputNames implements PipelineOutputNames {
    private final StoreBackedDagSource source;

    StoreBackedPipelineOutputNames(StorePort store, boolean requireMarkedStore) {
        source = new StoreBackedDagSource(store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), requireMarkedStore);
    }

    @Override
    public List<Output> of(PipelineResource pipeline) {
        return source.outputNames(pipeline);
    }

    @Override
    public Result resolve(PipelineResource pipeline) {
        return source.outputNameResult(pipeline);
    }

    @Override public Function<PipelineResource, Result> forArtifactPage(Function<String, Optional<Resource>> lookup) {
        var page = source.catalogOutputNames(null, lookup);
        return pipeline -> page.apply(pipeline).names();
    }

    @Override public Function<PipelineResource, Result> forArtifactPage(
            Function<String, Optional<Resource>> lookup,
            Set<String> referencedSourceIds) {
        var page = source.catalogOutputNames(null, lookup, referencedSourceIds);
        return pipeline -> page.apply(pipeline).names();
    }

    @Override public Function<PipelineResource, Description> forArtifactPageDescriptions(Function<String, Optional<Resource>> lookup) {
        return source.catalogOutputNames(null, lookup);
    }

    @Override public Function<PipelineResource, Description> forArtifactPageDescriptions(Function<String, Optional<Resource>> lookup,
            Set<String> referencedSourceIds) {
        return source.catalogOutputNames(null, lookup, referencedSourceIds);
    }

    @Override
    public Description describe(PipelineResource pipeline, Map<String, Resource> resources) {
        return source.outputNameDetails(pipeline, resources);
    }

    @Override
    public Function<PipelineResource, Description> forCatalog(Map<String, Resource> resources,
            Function<String, Optional<Resource>> lookup) {
        return source.catalogOutputNames(resources, lookup);
    }
}
