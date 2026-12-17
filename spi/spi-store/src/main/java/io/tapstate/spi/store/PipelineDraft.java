package io.tapstate.spi.store;

import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.Resource;

import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Durable, server-owned authoring document for one Pipeline. */
public record PipelineDraft(
        String pipelineId,
        int schemaVersion,
        long revision,
        Mode mode,
        String name,
        String description,
        Graph graph,
        Wizard wizard,
        String baseArtifactHash,
        Long publishedDraftRevision,
        String publishedArtifactHash,
        Instant createdAt,
        Instant updatedAt,
        String updatedBy,
        Settings settings) {

    public static final int CURRENT_SCHEMA_VERSION = 1;

    public PipelineDraft(
            String pipelineId,
            int schemaVersion,
            long revision,
            Mode mode,
            String name,
            String description,
            Graph graph,
            Wizard wizard,
            String baseArtifactHash,
            Long publishedDraftRevision,
            String publishedArtifactHash,
            Instant createdAt,
            Instant updatedAt,
            String updatedBy) {
        this(pipelineId, schemaVersion, revision, mode, name, description, graph, wizard,
                baseArtifactHash, publishedDraftRevision, publishedArtifactHash, createdAt, updatedAt, updatedBy, null);
    }

    public PipelineDraft {
        Objects.requireNonNull(pipelineId, "pipelineId");
        if (pipelineId.isBlank()) {
            throw new IllegalArgumentException("pipelineId must not be blank");
        }
        if (schemaVersion != CURRENT_SCHEMA_VERSION) {
            throw new IllegalArgumentException("unsupported draft schema version: " + schemaVersion);
        }
        if (revision < 1) {
            throw new IllegalArgumentException("revision must be positive");
        }
        Objects.requireNonNull(mode, "mode");
        if (mode == Mode.DAG && (graph == null || wizard != null)) {
            throw new IllegalArgumentException("dag drafts require graph and no wizard payload");
        }
        if (mode == Mode.WIZARD && (wizard == null || graph != null)) {
            throw new IllegalArgumentException("wizard drafts require wizard and no graph payload");
        }
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
        Objects.requireNonNull(updatedBy, "updatedBy");
        if (updatedBy.isBlank()) {
            throw new IllegalArgumentException("updatedBy must not be blank");
        }
        if (publishedDraftRevision != null && publishedDraftRevision > revision) {
            throw new IllegalArgumentException("published revision cannot exceed draft revision");
        }
        settings = Settings.normalize(settings);
        if (settings == null && wizard != null && wizard.readMode() != null) {
            settings = new Settings(wizard.readMode(), null, Map.of());
        }
    }

    /** Returns top-level settings, falling back to legacy wizard.readMode when absent. */
    public Settings effectiveSettings() {
        if (settings != null) {
            return settings;
        }
        if (wizard != null && wizard.readMode() != null) {
            return new Settings(wizard.readMode(), null, Map.of());
        }
        return null;
    }

    /** Pipeline-level sync mode and incremental start-point settings shared by DAG and Wizard drafts. */
    public record Settings(ReadMode readMode, String startFrom, Map<String, String> sourceStartFrom) {
        public Settings(ReadMode readMode, String startFrom) {
            this(readMode, startFrom, Map.of());
        }

        public Settings {
            startFrom = startFrom == null || startFrom.isBlank() ? null : startFrom.trim();
            if (sourceStartFrom == null || sourceStartFrom.isEmpty()) {
                sourceStartFrom = Map.of();
            } else {
                Map<String, String> copy = new LinkedHashMap<>();
                sourceStartFrom.forEach((binding, value) -> {
                    requireText(binding, "sourceStartFrom binding");
                    if (value != null && !value.isBlank()) {
                        copy.put(binding, value.trim());
                    }
                });
                sourceStartFrom = Collections.unmodifiableMap(copy);
            }
        }

        public boolean isEmpty() {
            return readMode == null && startFrom == null && sourceStartFrom.isEmpty();
        }

        public static Settings normalize(Settings settings) {
            return settings == null || settings.isEmpty() ? null : settings;
        }
    }

    public enum Mode {
        DAG,
        WIZARD
    }

    public record Graph(List<Node> nodes, List<Edge> edges, Viewport viewport,
            Map<String, Map<String, Object>> sourceNodeConfigs) {
        public Graph(List<Node> nodes, List<Edge> edges, Viewport viewport) {
            this(nodes, edges, viewport, Map.of());
        }

        public Graph {
            nodes = List.copyOf(nodes);
            edges = List.copyOf(edges);
            Objects.requireNonNull(viewport, "viewport");
            sourceNodeConfigs = copySourceNodeConfigs(sourceNodeConfigs);
        }
    }

    public record Node(String id, String type, String sourceId, String table,
            Map<String, Object> config, Map<String, Object> metadata) {
        public Node {
            requireText(id, "node id");
            requireText(type, "node type");
            config = copy(config);
            metadata = copy(metadata);
        }
    }

    public record Edge(String id, String source, String target) {
        public Edge {
            requireText(id, "edge id");
            requireText(source, "edge source");
            requireText(target, "edge target");
        }
    }

    public record Viewport(double x, double y, double zoom) {
        public Viewport {
            if (!Double.isFinite(x) || !Double.isFinite(y) || !Double.isFinite(zoom) || zoom <= 0) {
                throw new IllegalArgumentException("viewport must be finite with a positive zoom");
            }
        }
    }

    public record Wizard(Root root, List<Related> related, List<Transform> transforms, Output output,
            Map<String, Map<String, Object>> sourceNodeConfigs, ReadMode readMode) {
        public Wizard(Root root, List<Related> related, List<Transform> transforms, Output output) {
            this(root, related, transforms, output, Map.of());
        }

        public Wizard(Root root, List<Related> related, List<Transform> transforms, Output output,
                Map<String, Map<String, Object>> sourceNodeConfigs) {
            this(root, related, transforms, output, sourceNodeConfigs, null);
        }

        public Wizard {
            related = List.copyOf(related);
            transforms = List.copyOf(transforms);
            sourceNodeConfigs = copySourceNodeConfigs(sourceNodeConfigs);
        }
    }

    public record Root(String id, String sourceId, String table, List<String> key,
            List<Transform> preTransforms) {
        public Root {
            requireText(id, "root id");
            key = key == null ? List.of() : List.copyOf(key);
            preTransforms = preTransforms == null ? List.of() : List.copyOf(preTransforms);
        }
    }

    public record Related(String id, String parentId, String sourceId, String table,
            Relation relation, List<Transform> preTransforms) {
        public Related {
            requireText(id, "related id");
            requireText(parentId, "related parent id");
            Objects.requireNonNull(relation, "relation");
            preTransforms = preTransforms == null ? List.of() : List.copyOf(preTransforms);
        }
    }

    /**
     * How a related table joins its parent. {@code rollup} holds the relation's rollup fields as authored:
     * field name to one function and its options, in the spelling of a nest embed's {@code rollup:}. It is
     * kept as written and judged when the draft is compiled, because a draft may be saved half-finished.
     * {@code trackKeyChanges} says whether a related row may move to another parent or element; absent
     * means the default for the shape, which is on for array and rollup relations.
     * {@code orOn} contains ordered fallback mappings. Each map relates child fields to parent fields.
     */
    public record Relation(List<FieldPair> on, Shape shape, String path, List<String> key,
            List<String> arrayKey, Map<String, Object> rollup, Boolean trackKeyChanges,
            List<Map<String, String>> orOn) {
        public Relation(List<FieldPair> on, Shape shape, String path, List<String> key,
                List<String> arrayKey, Map<String, Object> rollup, Boolean trackKeyChanges) {
            this(on, shape, path, key, arrayKey, rollup, trackKeyChanges, null);
        }

        public Relation(List<FieldPair> on, Shape shape, String path, List<String> arrayKey) {
            this(on, shape, path, List.of(), arrayKey);
        }

        /** A relation with no rollup fields, which every relation saved before they existed is. */
        public Relation(List<FieldPair> on, Shape shape, String path, List<String> key,
                List<String> arrayKey) {
            this(on, shape, path, key, arrayKey, null);
        }

        /** A relation that leaves key-change tracking at the default for its shape. */
        public Relation(List<FieldPair> on, Shape shape, String path, List<String> key,
                List<String> arrayKey, Map<String, Object> rollup) {
            this(on, shape, path, key, arrayKey, rollup, null);
        }

        /** Whether a related row may move: as written, else on exactly when the relation keeps its rows. */
        public boolean tracksKeyChanges() {
            return trackKeyChanges == null ? shape.holdsRows() : trackKeyChanges;
        }

        public Relation {
            on = List.copyOf(on);
            Objects.requireNonNull(shape, "shape");
            if (!shape.holdsRows() && arrayKey != null && !arrayKey.isEmpty()) {
                throw new IllegalArgumentException("arrayKey is only valid for array and rollup relations");
            }
            if (!shape.hasPath() && path != null && !path.isBlank()) {
                throw new IllegalArgumentException("flat and rollup relations do not have a path");
            }
            if (!shape.holdsRows() && rollup != null && !rollup.isEmpty()) {
                throw new IllegalArgumentException("rollup fields are only valid on array and rollup relations");
            }
            key = key == null ? List.of() : List.copyOf(key);
            arrayKey = arrayKey == null ? List.of() : List.copyOf(arrayKey);
            rollup = rollup == null || rollup.isEmpty() ? null : copy(rollup);
            orOn = orOn == null || orOn.isEmpty() ? null
                    : orOn.stream().map(Relation::copyAlternative).toList();
        }

        private static Map<String, String> copyAlternative(Map<String, String> alternative) {
            Map<String, String> result = new LinkedHashMap<>();
            alternative.forEach((child, parent) -> result.put(
                    Objects.requireNonNull(child, "alternative child field"),
                    Objects.requireNonNull(parent, "alternative parent field")));
            return Collections.unmodifiableMap(result);
        }
    }

    public record FieldPair(String childField, String parentField) {
        public FieldPair {
            Objects.requireNonNull(childField, "child field");
            Objects.requireNonNull(parentField, "parent field");
        }
    }

    public enum Shape {
        FLAT,
        OBJECT,
        ARRAY,
        /** Keeps the related rows only to compute the relation's rollup fields; renders no array. */
        ROLLUP;

        /** Whether matched rows are kept as many elements: an array, or a level that only rolls up. */
        public boolean holdsRows() {
            return this == ARRAY || this == ROLLUP;
        }

        /** Whether the relation renders at a target path of its own. */
        public boolean hasPath() {
            return this == OBJECT || this == ARRAY;
        }
    }

    public record Transform(String id, String type, Map<String, Object> fields, String softDelete) {
        public Transform(String id, String type, Map<String, Object> fields) {
            this(id, type, fields, null);
        }

        public Transform {
            requireText(id, "transform id");
            requireText(type, "transform type");
            if (softDelete != null && !"map".equals(type)) {
                throw new IllegalArgumentException("softDelete is only supported on Map transforms");
            }
            fields = copy(fields);
        }
    }

    public record Output(String kind, Map<String, Object> config) {
        public Output {
            requireText(kind, "output kind");
            config = copy(config);
        }
    }

    /**
     * A pipeline's definition rewritten from outside its draft -- an answer a person gave when starting it --
     * and the same change for the draft, written together or not at all.
     *
     * <p>The draft is changed only when it is based on the definition being replaced: a draft based on that
     * definition would otherwise publish the old setting straight back over the new one, while a draft based
     * on another one already conflicts with the stored definition and is left for its author to resolve.
     *
     * @param expectedArtifactHash the definition being replaced; the write is refused if it is no longer stored
     * @param artifact             the definition written in its place
     * @param artifactHash         its content hash
     * @param workspacePreconditions the content hash each resource it depends on must still have
     * @param draftChange          the same change for a draft based on {@code expectedArtifactHash}; it returns
     *                             the draft to store -- its base moved to {@code artifactHash} -- or the draft it
     *                             was given, unchanged, when the change cannot be expressed in it
     */
    public record DefinitionChange(String pipelineId, String expectedArtifactHash, Resource artifact,
            String artifactHash, Map<String, String> workspacePreconditions,
            java.util.function.UnaryOperator<PipelineDraft> draftChange) {

        public DefinitionChange {
            requireText(pipelineId, "pipeline id");
            requireText(expectedArtifactHash, "expected artifact hash");
            Objects.requireNonNull(artifact, "artifact");
            requireText(artifactHash, "artifact hash");
            workspacePreconditions = Map.copyOf(workspacePreconditions);
            Objects.requireNonNull(draftChange, "draftChange");
        }
    }

    /** Candidate Artifact and conditions used by an atomic publish operation. */
    public record Publication(String pipelineId, long expectedDraftRevision,
            String expectedArtifactHash, Resource artifact, String publishedArtifactHash,
            Instant publishedAt, String updatedBy, Map<String, String> workspacePreconditions) {
        public Publication(String pipelineId, long expectedDraftRevision, String expectedArtifactHash,
                Resource artifact, String publishedArtifactHash, Instant publishedAt, String updatedBy) {
            this(pipelineId, expectedDraftRevision, expectedArtifactHash, artifact, publishedArtifactHash,
                    publishedAt, updatedBy, Map.of());
        }

        public Publication {
            requireText(pipelineId, "pipeline id");
            if (expectedDraftRevision < 1) {
                throw new IllegalArgumentException("expected draft revision must be positive");
            }
            Objects.requireNonNull(artifact, "artifact");
            if (!pipelineId.equals(artifact.id())) {
                throw new IllegalArgumentException("publication artifact id must equal pipeline id");
            }
            requireText(publishedArtifactHash, "published artifact hash");
            Objects.requireNonNull(publishedAt, "publishedAt");
            requireText(updatedBy, "updatedBy");
            workspacePreconditions = workspacePreconditions == null ? Map.of() : Map.copyOf(workspacePreconditions);
        }
    }

    private static Map<String, Map<String, Object>> copySourceNodeConfigs(
            Map<String, Map<String, Object>> configs) {
        if (configs == null || configs.isEmpty()) {
            return Map.of();
        }
        Map<String, Map<String, Object>> result = new LinkedHashMap<>();
        configs.forEach((id, config) -> {
            requireText(id, "source node config id");
            if (config != null && !config.isEmpty()) {
                result.put(id, copy(config));
            }
        });
        return java.util.Collections.unmodifiableMap(result);
    }

    private static Map<String, Object> copy(Map<String, Object> values) {
        return values == null ? Map.of()
                : java.util.Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    private static void requireText(String value, String label) {
        Objects.requireNonNull(value, label);
        if (value.isBlank()) {
            throw new IllegalArgumentException(label + " must not be blank");
        }
    }
}
