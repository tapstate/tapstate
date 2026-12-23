package io.tapstate.core.dsl;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.TransformResource;

import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** The selected source-node and table dependencies of the operators that use shared replicas. */
public final class SharedReplicaInputs {
    private SharedReplicaInputs() {}

    public record Dependency(String node, String table, String operator) {}

    public static Set<Dependency> resolve(PipelineResource pipeline, Map<String, Resource> resources) {
        if (pipeline.transforms() == null) {
            return Set.of();
        }
        var wiring = new Wiring(pipeline, resources);
        var result = new LinkedHashSet<Dependency>();
        for (var step : pipeline.transforms()) {
            var body = switch (step) {
                case Step.Inline inline -> inline.body();
                case Step.Use use -> resources.get(use.use()) instanceof TransformResource definition ? definition.body() : null;
            };
            if (pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.SNAPSHOT_ONLY
                    && (!(body instanceof TransformBody.Nest nest) || nest.root().embed() == null
                            || nest.root().embed().isEmpty())) continue;
            if (body instanceof TransformBody.Nest || body instanceof TransformBody.Join || body instanceof TransformBody.Aggregate) {
                wiring.reachingBindings(step.from()).forEach(input -> result.add(new Dependency(input.source(), input.table(), body.type())));
            }
        }
        return java.util.Collections.unmodifiableSet(result);
    }

    public static void requireSharedReading(PipelineResource pipeline, Map<String, Resource> resources) {
        for (var dependency : resolve(pipeline, resources)) {
            var ref = pipeline.sourceReference(dependency.node());
            var params = Map.<String, Object>of("pipeline", pipeline.id(), "source", ref.id(), "node", dependency.node(),
                    "operator", dependency.operator());
            if (ref instanceof SourceRef.Spec spec && Boolean.FALSE.equals(spec.srs())) {
                throw new TapstateException(SharedReplicaInputError.PIPELINE_SHARED_SRS_REQUIRED, params, null);
            }
            if (resources.get(ref.id()) instanceof SourceResource source && !source.srsEnabled()) {
                throw new TapstateException(SharedReplicaInputError.PIPELINE_SOURCE_SRS_DISABLED, params, null);
            }
        }
    }
}
