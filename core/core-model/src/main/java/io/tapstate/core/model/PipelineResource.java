package io.tapstate.core.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * {@code kind: pipeline} — the composing runnable unit (§1, X17): references
 * pre-created sources by id (never inline), wires transforms / view / serve, carries
 * task-level settings. Minimal composition (source + view/serve) is a validate-layer rule.
 */
@Doc("Composing runnable unit that references pre-created sources by id and wires transforms, view and serve into a task.")
public record PipelineResource(
        @Doc(value = "Unique resource id across the workspace; must not contain a dot.", required = true)
        String id,
        @Doc("Optional labels and free-text description.")
        Metadata metadata,
        @Doc(value = "Pre-created sources this pipeline reads from. Each is a bare source id or an object "
                + "carrying this pipeline's own srs switch; blank drafts may omit the list.",
                required = true, key = "source")
        @YamlScalarOrList
        List<SourceRef> sources,
        @Doc("Ordered transform steps applied to the source data.")
        List<Step> transforms,
        @Doc("View configuration that shapes the pipeline output into a queryable result.")
        ViewBlock view,
        @Doc("Serve configuration that exposes the pipeline output downstream.")
        ServeBlock serve,
        @Doc("Task-level settings for this pipeline.")
        Settings settings,
        @Doc("Experimental fields, exempt from the v1 compatibility freeze.")
        Map<String, Object> experimental)
        implements Resource {

    public PipelineResource {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(sources, "sources");
        if (sources.isEmpty() && (transforms != null && !transforms.isEmpty() || view != null || serve != null)) {
            throw new IllegalArgumentException("source: must reference at least one source (X17)");
        }
        sources = List.copyOf(sources);
        transforms = transforms == null ? null : List.copyOf(transforms);
        experimental = experimental == null ? null
                : Collections.unmodifiableMap(new LinkedHashMap<>(experimental));
    }

    /**
     * The ids alone, in declaration order. Most callers only need to know which sources this
     * pipeline reads; only the capture path needs the srs switch that rides along with them.
     */
    public List<String> sourceIds() {
        List<String> ids = new ArrayList<>(sources.size());
        for (SourceRef ref : sources) {
            ids.add(ref.id());
        }
        return Collections.unmodifiableList(ids);
    }

    /** A finite Nest with relationships consumes a shared snapshot, but never follows the change tail. */
    public boolean replicaSnapshotOnly() {
        return replicaSnapshotOnly(ignored -> null);
    }

    public boolean replicaSnapshotOnly(java.util.function.Function<String, Resource> definitions) {
        if (settings == null || settings.readMode() != ReadMode.SNAPSHOT_ONLY || transforms == null) return false;
        for (var step : transforms) {
            TransformBody body = switch (step) {
                case Step.Inline inline -> inline.body();
                case Step.Use use -> definitions.apply(use.use()) instanceof TransformResource resource ? resource.body() : null;
            };
            if (body instanceof TransformBody.Nest nest && nest.root().embed() != null
                    && !nest.root().embed().isEmpty()) return true;
        }
        return false;
    }

    /** Input names used in the graph, independent of the shared Source artifact ids. */
    public List<String> sourceBindings() {
        return sources.stream().map(SourceRef::binding).distinct().toList();
    }

    public SourceRef sourceReference(String binding) {
        return sources.stream().filter(ref -> ref.binding().equals(binding)).findFirst().orElseThrow();
    }

    @Override
    public String kind() {
        return "pipeline";
    }
}
