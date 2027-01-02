package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.dsl.PipelineInputs;
import java.util.Set;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/** Read-only names of configured outputs, without requiring a runnable write model. */
@FunctionalInterface
public interface PipelineOutputNames {
    List<Output> of(PipelineResource pipeline);

    record Output(String element, String kind, String connection, String table, String identity) { }

    record Unresolved(String pipelineId, String code, Map<String, Object> params) {
        public Unresolved {
            params = Map.copyOf(params);
        }
    }

    record Result(List<Output> outputs, List<Unresolved> unresolved) {
        public Result {
            outputs = List.copyOf(outputs);
            unresolved = List.copyOf(unresolved);
        }
    }

    /** A null key means the Nest event age cannot be attributed to this output alone. */
    record NestMeasurement(String key) { }

    /** Request-local lineage is kept separate from the output-name wire projection. */
    record Description(Result names, Map<String, Set<PipelineInputs.Input>> inputs, Set<String> qualifiedTables,
            Map<String, NestMeasurement> nestMeasurements, Set<String> physicalTables, Set<FromRef> unmatchedSelectors) {
        public Description(Result names, Map<String, Set<PipelineInputs.Input>> inputs, Set<String> qualifiedTables,
                Map<String, NestMeasurement> nestMeasurements, Set<String> physicalTables) {
            this(names, inputs, qualifiedTables, nestMeasurements, physicalTables, Set.of());
        }
        public Description(Result names, Map<String, Set<PipelineInputs.Input>> inputs, Set<String> qualifiedTables,
                Map<String, NestMeasurement> nestMeasurements) {
            this(names, inputs, qualifiedTables, nestMeasurements, Set.of());
        }
        public Description(Result names, Map<String, Set<PipelineInputs.Input>> inputs) { this(names, inputs, Set.of()); }
        public Description(Result names, Map<String, Set<PipelineInputs.Input>> inputs, Set<String> qualifiedTables) {
            this(names, inputs, qualifiedTables, Map.of());
        }
        public Description {
            var copy = new LinkedHashMap<String, Set<PipelineInputs.Input>>();
            inputs.forEach((key, value) -> copy.put(key, Set.copyOf(value)));
            inputs = Map.copyOf(copy);
            qualifiedTables = Set.copyOf(qualifiedTables);
            nestMeasurements = Map.copyOf(nestMeasurements);
            physicalTables = Set.copyOf(physicalTables);
            unmatchedSelectors = java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(unmatchedSelectors));
        }
    }

    /** Providers without physical input metadata leave freshness explicitly unavailable. */
    default Description describe(PipelineResource pipeline, Map<String, Resource> resources) {
        return new Description(resolve(pipeline), Map.of());
    }

    default Function<PipelineResource, Description> forCatalog(Map<String, Resource> resources,
            Function<String, Optional<Resource>> lookup) {
        return pipeline -> describe(pipeline, resources);
    }

    /** One artifact page may share successful reads, including absence, without requesting input lineage. */
    default Function<PipelineResource, Result> forArtifactPage(Function<String, Optional<Resource>> lookup) {
        return this::resolve;
    }

    /**
     * One artifact page may also pass the source ids that may require schema discovery so the
     * resolver can batch schema reads across the page while keeping storage-binding checks live.
     */
    default Function<PipelineResource, Result> forArtifactPage(
            Function<String, Optional<Resource>> lookup,
            Set<String> referencedSourceIds) {
        return forArtifactPage(lookup);
    }

    /** Keep selector evidence local to the graph projection, outside the output name response. */
    default Function<PipelineResource, Description> forProjection(Function<String, Optional<Resource>> lookup,
            Set<String> sources) {
        var page = sources == null ? forArtifactPage(lookup) : forArtifactPage(lookup, sources);
        return pipeline -> new Description(page.apply(pipeline), Map.of());
    }

    default Result resolve(PipelineResource pipeline) {
        try {
            return new Result(of(pipeline), List.of());
        } catch (TapstateException unavailable) {
            return new Result(List.of(), List.of(new Unresolved(
                    pipeline.id(), unavailable.code().code(), unavailable.args())));
        }
    }
}
