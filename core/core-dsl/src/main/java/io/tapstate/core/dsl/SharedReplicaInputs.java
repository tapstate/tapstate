package io.tapstate.core.dsl;

import io.tapstate.core.common.CaptureErrorDefinitions;
import io.tapstate.core.common.ProductErrorDefinition;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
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
        if (pipeline.transforms() == null || pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.SNAPSHOT_ONLY) {
            return Set.of();
        }
        var wiring = new Wiring(pipeline, resources);
        var result = new LinkedHashSet<Dependency>();
        for (var step : pipeline.transforms()) {
            var body = switch (step) {
                case Step.Inline inline -> inline.body();
                case Step.Use use -> resources.get(use.use()) instanceof TransformResource definition ? definition.body() : null;
            };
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
                throw new TapstateException(Error.PIPELINE_SHARED_SRS_REQUIRED, params, null);
            }
            if (resources.get(ref.id()) instanceof SourceResource source && !source.srsEnabled()) {
                throw new TapstateException(Error.PIPELINE_SOURCE_SRS_DISABLED, params, null);
            }
        }
    }

    public enum Error implements TapstateErrorCode {
        PIPELINE_SHARED_SRS_REQUIRED(CaptureErrorDefinitions.PIPELINE_SHARED_SRS_REQUIRED),
        PIPELINE_SOURCE_SRS_DISABLED(CaptureErrorDefinitions.PIPELINE_SOURCE_SRS_DISABLED);

        private final ProductErrorDefinition definition;
        Error(ProductErrorDefinition definition) { this.definition = definition; }
        @Override public String code() { return definition.code(); }
        @Override public Severity severity() { return definition.severity(); }
        @Override public Set<String> placeholders() { return definition.parameters(); }
    }
}
