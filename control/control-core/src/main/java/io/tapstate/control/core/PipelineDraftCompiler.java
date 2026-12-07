package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.spi.store.PipelineDraft;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/** Deterministic compiler from the server-owned Pipeline authoring model to a runnable Artifact. */
public final class PipelineDraftCompiler {

    /** Reads a relation's rollup fields under the same rules as a written nest embed's. */
    private static final DslParser ROLLUP_READER = new DslParser();
    private static final String TRANSFORM_UNION = "union";
    private static final String TRANSFORM_AGGREGATE = "aggregate";
    private static final String FIELD_SOURCE_ID = "sourceId";
    private static final String FIELD_DESTINATION_ID = "destinationId";
    private static final String FIELD_SOURCE = "source";
    private static final String FIELD_TABLE = "table";
    private static final String FIELD_DESTINATION_TABLE = "destinationTable";
    private static final int MAX_GRAPH_NODES = 512;
    private static final int MAX_GRAPH_EDGES = 2048;
    private static final int MAX_GRAPH_DEPTH = 128;
    public static final int MAX_WIZARD_RELATIONS = 512;
    public static final int MAX_WIZARD_RELATION_DEPTH = 128;

    /** Compiles one complete or incomplete draft without persisting or mutating it. */
    public PipelineResource compile(PipelineDraft draft) {
        Objects.requireNonNull(draft, "draft");
        return draft.mode() == PipelineDraft.Mode.WIZARD ? compileWizard(draft, false) : compileGraph(draft);
    }

    /** Validates an editor proposal while preserving an unfinished destination. */
    public PipelineResource compileCandidate(PipelineDraft draft) {
        Objects.requireNonNull(draft, "draft");
        return draft.mode() == PipelineDraft.Mode.WIZARD ? compileWizard(draft, true) : compileGraph(draft);
    }

    private PipelineResource compileWizard(PipelineDraft draft, boolean allowIncompleteOutput) {
        PipelineDraft.Wizard wizard = Objects.requireNonNull(draft.wizard(), "wizard payload");
        PipelineDraft.Root root = wizard.root();
        if (root == null) {
            throw new IllegalArgumentException("wizard root is required for publication");
        }
        requiredText(root.sourceId(), "wizard root source");
        requiredText(root.table(), "wizard root table");
        validateWizardIds(root, wizard.related());

        Map<String, String> inputSources = new LinkedHashMap<>();
        inputSources.put(root.id(), root.sourceId());
        Set<String> currentInputs = new LinkedHashSet<>();
        currentInputs.add(root.sourceId() + "." + root.table());
        LinkedHashSet<String> unionSources = new LinkedHashSet<>();
        addUnionSources(root.preTransforms(), unionSources);
        for (PipelineDraft.Related related : wizard.related()) {
            String sourceId = requiredText(related.sourceId(), "related source");
            String table = requiredText(related.table(), "related table");
            inputSources.put(related.id(), sourceId);
            currentInputs.add(sourceId + "." + table);
            addUnionSources(related.preTransforms(), unionSources);
        }
        addUnionSources(wizard.transforms(), unionSources);
        var bindings = sourceBindings(inputSources, unionSources, wizard.sourceNodeConfigs(), Map.of());

        WizardBranches branches = new WizardBranches(
                new LinkedHashMap<>(), new ArrayList<>(), new LinkedHashMap<>(), new LinkedHashMap<>());
        branches.outputAliases().put(root.id(), compileBranch(
                root.id(), bindings.get(root.id()).binding() + "." + root.table(),
                root.preTransforms(), branches.aliases(), branches.steps(), currentInputs));
        compileRelatedBranches(wizard, root, bindings, currentInputs, branches);

        String previous = compileWizardAssembly(draft, wizard, root, branches);
        previous = compileWizardTransforms(wizard.transforms(), previous, branches.steps(), currentInputs);
        String outputInputTable = wizardOutputInputTable(wizard, branches.steps(), branches.outputAliases(), root);
        ServeBlock serve = allowIncompleteOutput && isIncompleteWizardOutput(wizard.output())
                ? null : compileWizardOutput(wizard.output(), previous, outputInputTable);
        return new PipelineResource(draft.pipelineId(), metadata(draft),
                sourceRefs(bindings, unionSources), branches.steps(), null, serve, null, Map.of());
    }

    private record WizardBranches(
            LinkedHashMap<String, FromRef> aliases,
            List<Step> steps,
            Map<String, String> outputAliases,
            Map<String, List<PipelineDraft.Related>> children) {
    }

    private static void compileRelatedBranches(
            PipelineDraft.Wizard wizard,
            PipelineDraft.Root root,
            Map<String, SourceRef> bindings,
            Set<String> currentInputs,
            WizardBranches branches) {
        for (PipelineDraft.Related related : wizard.related()) {
            if (!related.parentId().equals(root.id()) && !containsRelated(wizard.related(), related.parentId())) {
                throw new IllegalArgumentException("related table parent does not exist: " + related.parentId());
            }
            branches.children().computeIfAbsent(related.parentId(), ignored -> new ArrayList<>()).add(related);
            branches.outputAliases().put(related.id(), compileBranch(related.id(),
                    bindings.get(related.id()).binding() + "." + related.table(), related.preTransforms(),
                    branches.aliases(), branches.steps(), currentInputs));
        }
    }

    private static String compileWizardAssembly(
            PipelineDraft draft,
            PipelineDraft.Wizard wizard,
            PipelineDraft.Root root,
            WizardBranches branches) {
        if (wizard.related().isEmpty()) {
            return branches.outputAliases().get(root.id());
        }
        if (root.key().isEmpty()) {
            throw new IllegalArgumentException("wizard root requires a document key when relations exist");
        }
        List<Embed> embeds = embedsFor(root.id(), branches.children());
        String nestId = draft.pipelineId() + "__nest";
        TransformBody.Nest nest = new TransformBody.Nest(null, null,
                new NestRoot(root.id(), root.key(), null, null, embeds));
        branches.steps().add(new Step.Inline(nestId, FromClause.aliases(branches.aliases()), nest, Map.of()));
        return nestId;
    }

    private static String compileWizardTransforms(
            List<PipelineDraft.Transform> transforms, String previous, List<Step> steps, Set<String> currentInputs) {
        String current = previous;
        for (PipelineDraft.Transform transform : transforms) {
            if (isNoOpMap(transform)) {
                continue;
            }
            Step step = compileTransform(transform, current, currentInputs);
            steps.add(step);
            current = step.id();
        }
        return current;
    }

    private static String wizardOutputInputTable(
            PipelineDraft.Wizard wizard, List<Step> steps, Map<String, String> outputAliases, PipelineDraft.Root root) {
        if (!wizard.related().isEmpty()) {
            return preservesRootRows(root.preTransforms()) ? root.table() : outputAliases.get(root.id());
        }
        String outputInputTable = root.table();
        for (Step step : steps) {
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Aggregate) {
                outputInputTable = step.id();
            }
        }
        return outputInputTable;
    }

    private static boolean preservesRootRows(List<PipelineDraft.Transform> preTransforms) {
        for (PipelineDraft.Transform transform : preTransforms) {
            if (isNoOpMap(transform)) {
                continue;
            }
            if (!"map".equals(transform.type()) && !"filter".equals(transform.type())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isIncompleteWizardOutput(PipelineDraft.Output output) {
        return output == null
                || firstText(output.config(), FIELD_SOURCE_ID, FIELD_DESTINATION_ID, FIELD_SOURCE) == null
                || firstText(output.config(), FIELD_TABLE, FIELD_DESTINATION_TABLE) == null;
    }

    private static ServeBlock compileWizardOutput(PipelineDraft.Output output, String from, String inputTable) {
        if (output == null) {
            throw new IllegalArgumentException("wizard output is required for publication");
        }
        if (!"atlas".equals(output.kind()) && !FIELD_SOURCE.equals(output.kind())) {
            throw new IllegalArgumentException("unsupported wizard output: " + output.kind());
        }
        String destinationId = firstText(output.config(), FIELD_SOURCE_ID, FIELD_DESTINATION_ID, FIELD_SOURCE);
        String destinationTable = firstText(output.config(), FIELD_TABLE, FIELD_DESTINATION_TABLE);
        if (destinationId == null || destinationTable == null) {
            throw new IllegalArgumentException("wizard output requires sourceId and table");
        }
        String syncId = wizardSyncId(output.config());
        RenameSpec rename = inputTable != null && !inputTable.equals(destinationTable)
                ? new RenameSpec(Map.of(inputTable, destinationTable), null, null, null) : null;
        String serveId = "atlas".equals(output.kind()) ? "atlas" : "target";
        return new ServeBlock.Inline(serveId, FromClause.list(FromRef.literal(from)),
                List.of(new SyncElement(syncId, destinationId,
                        outputWriteMode(output.config()), rename, null,
                        onFullLoad(output.config(), syncId))), null, null);
    }

    /**
     * The id a wizard's output publishes its sync element under: the one it names, or its destination and
     * table joined. Read by anything that has to find that element in the draft again.
     */
    static String wizardSyncId(Map<String, Object> config) {
        String syncId = firstText(config, "syncId");
        if (syncId != null) {
            return syncId;
        }
        return firstText(config, FIELD_SOURCE_ID, FIELD_DESTINATION_ID, FIELD_SOURCE) + "_"
                + firstText(config, FIELD_TABLE, FIELD_DESTINATION_TABLE);
    }

    /** The id a graph's view node publishes its view under: the one it names, or the node's own. */
    static String graphViewId(PipelineDraft.Node node) {
        String viewId = optionalText(node.metadata(), "viewId");
        return viewId == null ? node.id() : viewId;
    }

    private static String firstText(Map<String, Object> values, String... names) {
        for (String name : names) {
            Object value = values.get(name);
            if (value instanceof String text && !text.isBlank()) {
                return text;
            }
        }
        return null;
    }

    private static WriteMode outputWriteMode(Map<String, Object> config) {
        String value = firstText(config, "writeMode", "write_mode");
        if (value == null || "upsert".equals(value)) {
            return WriteMode.UPSERT;
        }
        if ("append".equals(value)) {
            return WriteMode.APPEND;
        }
        throw new IllegalArgumentException("unsupported wizard output write mode: " + value);
    }

    private static boolean containsRelated(List<PipelineDraft.Related> related, String id) {
        return related.stream().anyMatch(candidate -> candidate.id().equals(id));
    }

    private static void validateWizardIds(PipelineDraft.Root root, List<PipelineDraft.Related> related) {
        if (related.size() > MAX_WIZARD_RELATIONS) {
            throw new IllegalArgumentException("wizard exceeds the maximum related-table count of "
                    + MAX_WIZARD_RELATIONS);
        }
        Set<String> ids = new HashSet<>();
        Map<String, PipelineDraft.Related> byId = new LinkedHashMap<>();
        if (!ids.add(root.id())) {
            throw new IllegalArgumentException("duplicate wizard id: " + root.id());
        }
        for (PipelineDraft.Related child : related) {
            if (!ids.add(child.id())) {
                throw new IllegalArgumentException("duplicate wizard id: " + child.id());
            }
            byId.put(child.id(), child);
            if (child.id().equals(child.parentId())) {
                throw new IllegalArgumentException("wizard relation cannot point to itself: " + child.id());
            }
        }
        for (PipelineDraft.Related child : related) {
            String parent = child.parentId();
            Set<String> seen = new HashSet<>();
            while (!parent.equals(root.id())) {
                if (!seen.add(parent)) {
                    throw new IllegalArgumentException("wizard related table cycle at: " + child.id());
                }
                if (seen.size() > MAX_WIZARD_RELATION_DEPTH) {
                    throw new IllegalArgumentException("wizard relation depth exceeds "
                            + MAX_WIZARD_RELATION_DEPTH + " at: " + child.id());
                }
                PipelineDraft.Related parentNode = byId.get(parent);
                if (parentNode == null) {
                    throw new IllegalArgumentException("related table parent does not exist: " + parent);
                }
                parent = parentNode.parentId();
            }
        }
    }

    private static String compileBranch(String owner, String source, List<PipelineDraft.Transform> transforms,
            Map<String, FromRef> aliases, List<Step> steps, Set<String> currentInputs) {
        String previous = source;
        int index = 0;
        for (PipelineDraft.Transform transform : transforms) {
            int transformIndex = ++index;
            if (isNoOpMap(transform)) {
                continue;
            }
            String stepId = transformIndex == 1 ? owner + "__pre"
                    : owner + "__pre__" + transformIndex + "__" + transform.id();
            Step step = compileTransform(
                    new PipelineDraft.Transform(stepId, transform.type(), transform.fields(), transform.softDelete()),
                    previous, currentInputs);
            steps.add(step);
            previous = stepId;
        }
        aliases.put(owner, FromRef.literal(previous));
        return previous;
    }

    private static boolean isNoOpMap(PipelineDraft.Transform transform) {
        return "map".equals(transform.type()) && transform.fields().isEmpty() && transform.softDelete() == null;
    }

    private static String shapeName(PipelineDraft.Relation relation) {
        return relation.shape().name().toLowerCase(java.util.Locale.ROOT);
    }

    private static List<Embed> embedsFor(String parentId, Map<String, List<PipelineDraft.Related>> children) {
        List<Embed> result = new ArrayList<>();
        for (PipelineDraft.Related related : children.getOrDefault(parentId, List.of())) {
            PipelineDraft.Relation relation = related.relation();
            if (relation.shape().holdsRows() && relation.arrayKey().isEmpty()) {
                throw new IllegalArgumentException(shapeName(relation) + " relation requires an array key");
            }
            if (!relation.shape().hasPath() && relation.path() != null
                    && !relation.path().isBlank()) {
                throw new IllegalArgumentException(shapeName(relation) + " relation must not have a target path");
            }
            if (relation.shape().hasPath() && (relation.path() == null || relation.path().isBlank())) {
                throw new IllegalArgumentException("object and array relations require a target path");
            }
            if (relation.shape() == PipelineDraft.Shape.ROLLUP && relation.rollup() == null) {
                throw new IllegalArgumentException("rollup relation requires at least one rollup field");
            }
            if (relation.on().isEmpty()) {
                throw new IllegalArgumentException("relation requires at least one association condition");
            }
            for (PipelineDraft.FieldPair pair : relation.on()) {
                requiredText(pair.childField(), "related child field");
                requiredText(pair.parentField(), "related parent field");
            }
            Map<String, String> on = new LinkedHashMap<>();
            relation.on().forEach(pair -> {
                if (on.putIfAbsent(pair.childField(), pair.parentField()) != null) {
                    throw new IllegalArgumentException(
                            "related association contains duplicate child field: " + pair.childField());
                }
            });
            if (relation.orOn() != null) {
                for (Map<String, String> alternative : relation.orOn()) {
                    if (alternative.isEmpty()) {
                        throw new IllegalArgumentException("relation alternative requires at least one association condition");
                    }
                    alternative.forEach((child, parent) -> {
                        requiredText(child, "alternative child field");
                        requiredText(parent, "alternative parent field");
                    });
                }
            }
            List<String> key = relation.key().isEmpty() ? null : relation.key();
            List<String> arrayKey = relation.shape().holdsRows() ? relation.arrayKey() : null;
            EmbedAs shape = switch (relation.shape()) {
                case FLAT -> EmbedAs.FLAT;
                case OBJECT -> EmbedAs.OBJECT;
                case ARRAY -> EmbedAs.ARRAY;
                case ROLLUP -> EmbedAs.ROLLUP;
            };
            Map<String, RollupField> rollup = relation.rollup() == null ? null
                    : ROLLUP_READER.rollupFieldsFromTree(relation.rollup(),
                            "wizard.related[" + related.id() + "].relation");
            result.add(new Embed(related.id(), on,
                    shape,
                    relation.shape().hasPath() ? relation.path() : null,
                    key, arrayKey, null, relation.tracksKeyChanges() ? Boolean.TRUE : null,
                    embedsFor(related.id(), children), rollup, relation.orOn()));
        }
        return result;
    }

    private static Step compileTransform(PipelineDraft.Transform transform, String previous,
            Set<String> currentInputs) {
        if (TRANSFORM_UNION.equals(transform.type())) {
            List<String> additionalInputs = wizardUnionInputs(transform.fields());
            if (additionalInputs.stream().anyMatch(currentInputs::contains)) {
                throw new IllegalArgumentException("wizard union input duplicates an existing pipeline input");
            }
            List<FromRef> refs = new ArrayList<>();
            refs.add(FromRef.literal(previous));
            additionalInputs.stream().map(FromRef::literal).forEach(refs::add);
            currentInputs.addAll(additionalInputs);
            return Step.inline(transform.id(), new FromClause.Flow(refs), new TransformBody.Union(), Map.of());
        }
        FromClause from = FromClause.list(FromRef.literal(previous));
        TransformBody body = switch (transform.type()) {
            case "map" -> wizardMapProjection(transform);
            case "filter" -> new TransformBody.Filter(requiredText(transform.fields(), "expr"));
            case "js", "unwind", TRANSFORM_AGGREGATE -> wizardTransformBody(transform);
            default -> throw new IllegalArgumentException("unsupported wizard transform: " + transform.type());
        };
        return Step.inline(transform.id(), from, body, Map.of());
    }

    private static Map<String, SourceRef> sourceBindings(Map<String, String> nodes, Set<String> otherSources,
            Map<String, Map<String, Object>> configs, Map<String, String> existingAliases) {
        if (!nodes.keySet().containsAll(configs.keySet())) {
            throw new IllegalArgumentException("sourceNodeConfigs must reference input nodes");
        }
        Map<String, Long> uses = nodes.values().stream().collect(java.util.stream.Collectors.groupingBy(
                java.util.function.Function.identity(), java.util.stream.Collectors.counting()));
        Set<String> occupied = new HashSet<>(otherSources);
        nodes.forEach((node, source) -> {
            if (!existingAliases.containsKey(node)
                    && !requiresSourceAlias(source, uses, otherSources, configs.getOrDefault(node, Map.of()))) {
                occupied.add(source);
            }
        });
        for (String alias : existingAliases.values()) {
            if (!occupied.add(alias)) throw new IllegalArgumentException("duplicate source binding: " + alias);
        }
        occupied.addAll(nodes.values()); // Generated names avoid all physical Source IDs as well.
        Map<String, SourceRef> result = new LinkedHashMap<>();
        nodes.forEach((node, source) -> {
            String alias = existingAliases.get(node);
            var config = configs.getOrDefault(node, Map.of());
            if (alias == null && requiresSourceAlias(source, uses, otherSources, config)) {
                alias = "input_" + io.tapstate.core.model.canonical.CanonicalHash.ofText(node);
                while (!occupied.add(alias)) alias += "_";
            }
            result.put(node, SourceRef.of(source, null, config, alias));
        });
        return result;
    }

    private static boolean requiresSourceAlias(String source, Map<String, Long> uses, Set<String> otherSources,
            Map<String, Object> config) {
        return !config.isEmpty() && (uses.get(source) > 1 || otherSources.contains(source));
    }

    private static List<SourceRef> sourceRefs(Map<String, SourceRef> bindings, Set<String> otherSources) {
        Map<String, SourceRef> refs = new LinkedHashMap<>();
        bindings.values().forEach(ref -> refs.putIfAbsent(ref.binding(), ref));
        otherSources.forEach(id -> refs.putIfAbsent(id, SourceRef.bare(id)));
        return List.copyOf(refs.values());
    }

    private static void addUnionSources(List<PipelineDraft.Transform> transforms, Set<String> sourceIds) {
        for (PipelineDraft.Transform transform : transforms) {
            if (TRANSFORM_UNION.equals(transform.type())) {
                wizardUnionInputs(transform.fields()).forEach(input -> sourceIds.add(input.substring(0, input.indexOf('.'))));
            }
        }
    }

    private static List<String> wizardUnionInputs(Map<String, Object> fields) {
        Object rawInputs = fields.get("from");
        if (!(rawInputs instanceof List<?> values) || values.isEmpty()) {
            throw new IllegalArgumentException("wizard union requires at least one additional input");
        }
        Set<String> unique = new LinkedHashSet<>();
        for (Object value : values) {
            if (!(value instanceof String input) || !input.equals(input.trim())) {
                throw new IllegalArgumentException("wizard union input must be a source-qualified table reference");
            }
            int separator = input.indexOf('.');
            if (separator < 1 || separator == input.length() - 1
                    || input.substring(0, separator).isBlank() || input.substring(separator + 1).isBlank()) {
                throw new IllegalArgumentException("wizard union input must be a source-qualified table reference");
            }
            if (!unique.add(input)) {
                throw new IllegalArgumentException("wizard union inputs must be unique");
            }
        }
        return List.copyOf(unique);
    }

    private static TransformBody wizardTransformBody(PipelineDraft.Transform transform) {
        try {
            return PipelineRepresentation.body(transform.type(), transform.fields(),
                    "wizard.transform.fields");
        } catch (TapstateException error) {
            Object reason = error.args().get("reason");
            throw new IllegalArgumentException(reason instanceof String text
                    ? text : "invalid wizard " + transform.type() + " transform", error);
        }
    }

    private static TransformBody.MapProjection wizardMapProjection(PipelineDraft.Transform transform) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("fields", transform.fields());
        if (transform.softDelete() != null) {
            payload.put("soft_delete", transform.softDelete());
        }
        try {
            var projection = (TransformBody.MapProjection) PipelineRepresentation.body(
                    "map", payload, "wizard.transform");
            projection.fields().forEach((name, rule) -> {
                if (rule instanceof FieldRule.Computed computed && computed.celExpr().isBlank()) {
                    throw new IllegalArgumentException("computed map expression must be non-blank: " + name);
                }
            });
            return projection;
        } catch (TapstateException error) {
            Object reason = error.args().get("reason");
            throw new IllegalArgumentException(reason instanceof String text
                    ? text : "invalid wizard map transform", error);
        }
    }

    private static String requiredText(Map<String, Object> fields, String name) {
        Object value = fields.get(name);
        if (!(value instanceof String string) || string.isBlank()) {
            throw new IllegalArgumentException("transform field must be non-blank: " + name);
        }
        return string;
    }

    private static String requiredText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("wizard field must be non-blank: " + name);
        }
        return value;
    }

    private PipelineResource compileGraph(PipelineDraft draft) {
        PipelineDraft.Graph graph = Objects.requireNonNull(draft.graph(), "graph payload");
        if (graph.nodes().size() > MAX_GRAPH_NODES) {
            throw new IllegalArgumentException("graph exceeds the maximum node count of " + MAX_GRAPH_NODES);
        }
        if (graph.edges().size() > MAX_GRAPH_EDGES) {
            throw new IllegalArgumentException("graph exceeds the maximum edge count of " + MAX_GRAPH_EDGES);
        }
        Map<String, String> inputSources = new LinkedHashMap<>();
        Map<String, String> existingAliases = new LinkedHashMap<>();
        Map<String, PipelineDraft.Node> nodes = new LinkedHashMap<>();
        for (PipelineDraft.Node node : graph.nodes()) {
            if (nodes.put(node.id(), node) != null) {
                throw new IllegalArgumentException("duplicate graph node: " + node.id());
            }
            if ("source".equals(node.type()) && node.sourceId() != null && !node.sourceId().isBlank()) {
                inputSources.put(node.id(), node.sourceId());
                String alias = optionalText(node.metadata(), "sourceAlias");
                if (alias != null) existingAliases.put(node.id(), alias);
            }
        }
        var bindings = sourceBindings(inputSources, Set.of(), graph.sourceNodeConfigs(), existingAliases);
        Map<String, List<String>> inputs = new LinkedHashMap<>();
        for (PipelineDraft.Edge edge : graph.edges()) {
            if (!nodes.containsKey(edge.source()) || !nodes.containsKey(edge.target())) {
                throw new IllegalArgumentException("graph edge references an unknown node: " + edge.id());
            }
            inputs.computeIfAbsent(edge.target(), ignored -> new ArrayList<>()).add(edge.source());
        }
        Map<String, Step.Inline> steps = new LinkedHashMap<>();
        Map<String, List<String>> outputs = new LinkedHashMap<>();
        Set<String> visiting = new HashSet<>();
        ViewBlock view = null;
        ServeBlock serve = null;
        for (PipelineDraft.Node node : graph.nodes()) {
            if ("view".equals(node.type())) {
                if (view != null) {
                    throw new IllegalArgumentException("graph has more than one view node");
                }
                List<String> refs = graphOutputs(node.id(), nodes, inputs, outputs, visiting, steps, bindings);
                if (refs.size() != 1) {
                    throw new IllegalArgumentException("view node requires exactly one input: " + node.id());
                }
                String use = optionalText(node.config(), "use");
                String viewId = graphViewId(node);
                view = use == null
                        ? new ViewBlock.Inline(viewId, graphFromRef(refs.getFirst()),
                                optionalText(node.config(), "primaryKey", "primary_key"), null,
                                declaredWriteMode(node.config(), node.id()), onFullLoad(node.config(), node.id()))
                        : new ViewBlock.Use(viewId, use, graphFromRef(refs.getFirst()));
            } else if ("target".equals(node.type())) {
                if (serve != null) {
                    throw new IllegalArgumentException("graph has more than one target node");
                }
                List<String> refs = graphOutputs(node.id(), nodes, inputs, outputs, visiting, steps, bindings);
                if (refs.isEmpty()) {
                    throw new IllegalArgumentException("target node requires an input: " + node.id());
                }
                String targetSource = requiredNodeText(node.sourceId(), "target source", node.id());
                RenameSpec rename = graphTargetRename(node, nodes, inputs, bindings, steps);
                Set<String> occupiedIds = new HashSet<>(nodes.keySet());
                for (PipelineDraft.Node candidate : graph.nodes()) {
                    if ("view".equals(candidate.type())) {
                        String viewId = optionalText(candidate.metadata(), "viewId");
                        if (viewId != null) {
                            occupiedIds.add(viewId);
                        }
                    }
                }
                String serveId = node.id() + "__serve";
                while (occupiedIds.contains(serveId)) {
                    serveId += "_";
                }
                serve = new ServeBlock.Inline(serveId,
                        new FromClause.Flow(refs.stream().map(PipelineDraftCompiler::graphFromRef).toList()),
                        List.of(new SyncElement(node.id(), targetSource, writeMode(node.config(), node.id()), rename,
                                null, onFullLoad(node.config(), node.id()))), null, null);
            } else {
                graphOutputs(node.id(), nodes, inputs, outputs, visiting, steps, bindings);
            }
        }
        return new PipelineResource(draft.pipelineId(), metadata(draft),
                sourceRefs(bindings, Set.of()),
                List.copyOf(steps.values()), view, serve, null, Map.of());
    }

    private static RenameSpec graphTargetRename(PipelineDraft.Node target, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps) {
        Map<String, String> tableMappings = graphTargetMappings(target);
        if (!tableMappings.isEmpty()) {
            return new RenameSpec(tableMappings, null, null, null);
        }
        if (target.table() == null || target.table().isBlank()) {
            return null;
        }
        Set<String> inputTables = new LinkedHashSet<>();
        for (String input : inputs.getOrDefault(target.id(), List.of())) {
            collectOutputTables(input, nodes, inputs, bindings, steps, new HashSet<>(), inputTables);
        }
        if (inputTables.size() != 1) {
            throw new IllegalArgumentException("target table requires exactly one upstream source table: " + target.id());
        }
        String inputTable = inputTables.iterator().next();
        if (inputTable == null) {
            throw new IllegalArgumentException("target table requires a non-null upstream source table: "
                    + target.id());
        }
        if (isRegexReference(inputTable)) {
            throw new IllegalArgumentException("target table cannot rename a regex-selected source table: " + target.id());
        }
        return inputTable.equals(target.table()) ? null
                : new RenameSpec(Map.of(inputTable, target.table()), null, null, null);
    }

    private static Map<String, String> graphTargetMappings(PipelineDraft.Node target) {
        Object configured = target.config().get("tableMappings");
        if (configured == null) {
            return Map.of();
        }
        if (!(configured instanceof List<?> mappings)) {
            throw new IllegalArgumentException("target tableMappings must be a list: " + target.id());
        }
        Map<String, String> result = new LinkedHashMap<>();
        for (int index = 0; index < mappings.size(); index++) {
            Object value = mappings.get(index);
            if (!(value instanceof Map<?, ?> mapping)) {
                throw new IllegalArgumentException("target tableMappings[" + index + "] must be an object: "
                        + target.id());
            }
            String sourceTable = mapText(mapping, "sourceTable");
            String targetTable = mapText(mapping, "targetTable");
            if (sourceTable == null || targetTable == null) {
                throw new IllegalArgumentException("target tableMappings[" + index
                        + "] requires sourceTable and targetTable: " + target.id());
            }
            if (isRegexReference(sourceTable)) {
                throw new IllegalArgumentException("target tableMappings cannot rename a regex selector: "
                        + sourceTable);
            }
            if (result.putIfAbsent(sourceTable, targetTable) != null) {
                throw new IllegalArgumentException("duplicate target table mapping: " + sourceTable);
            }
        }
        return result;
    }

    private static String mapText(Map<?, ?> values, String key) {
        Object value = values.get(key);
        return value instanceof String text && !text.isBlank() ? text : null;
    }

    private static void collectOutputTables(String nodeId, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps,
            Set<String> visited, Set<String> tables) {
        if (!visited.add(nodeId)) {
            return;
        }
        PipelineDraft.Node node = nodes.get(nodeId);
        if ("source".equals(node.type())) {
            for (SourceTableSelection selection : sourceTableSelections(node)) {
                tables.add(selection.renameKey());
            }
            return;
        }
        if (TRANSFORM_AGGREGATE.equals(node.type())) {
            tables.add(graphStepId(node));
            return;
        }
        if ("nest".equals(node.type()) || "join".equals(node.type())) {
            collectNestOrJoinOutputTables(node, nodes, inputs, bindings, steps, visited, tables);
            return;
        }
        for (String input : inputs.getOrDefault(nodeId, List.of())) {
            collectOutputTables(input, nodes, inputs, bindings, steps, visited, tables);
        }
    }

    private static void collectNestOrJoinOutputTables(PipelineDraft.Node node, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps,
            Set<String> visited, Set<String> tables) {
        String nodeId = node.id();
        Step.Inline transform = steps.get(nodeId);
        if (transform == null) {
            throw new IllegalArgumentException("graph target requires a connected upstream step: " + nodeId);
        }
        String alias = switch (transform.body()) {
            case TransformBody.Nest nest -> nest.root().from();
            case TransformBody.Join join -> graphJoinFactAlias(nodeId, join.sql());
            default -> throw new IllegalStateException("expected a Nest or Join step: " + nodeId);
        };
        FromRef ref = ((FromClause.Aliases) transform.from()).aliases().get(alias);
        boolean nestOutput = "nest".equals(node.type());
        List<String> candidates = nestOutput ? List.copyOf(nodes.keySet()) : inputs.getOrDefault(nodeId, List.of());
        for (String candidateId : candidates) {
            PipelineDraft.Node candidate = nodes.get(candidateId);
            SourceRef binding = bindings.get(candidateId);
            if (binding != null) {
                SourceTableSelection selection = sourceSelectionForRef(candidate, binding, ref);
                if (selection != null) {
                    tables.add(selection.renameKey());
                    return;
                }
                continue;
            }
            if (nestOutput && !candidateId.equals(nodeId)
                    && (FromRef.literal(candidateId).equals(ref)
                            || FromRef.literal(graphStepId(candidate)).equals(ref))) {
                collectOutputTables(candidateId, nodes, inputs, bindings, steps, visited, tables);
                return;
            }
        }
        throw new IllegalArgumentException("graph " + node.type()
                + " output does not resolve to an upstream table: " + ref);
    }

    private static SourceTableSelection sourceSelectionForRef(PipelineDraft.Node source, SourceRef binding,
            FromRef ref) {
        return sourceTableSelections(source).stream()
                .filter(selection -> graphFromRef(selection.reference(binding.binding())).equals(ref))
                .findFirst().orElse(null);
    }

    private static String graphJoinFactAlias(String nodeId, String sql) {
        try {
            return SqlFrontEnd.factSource(sql).name();
        } catch (RuntimeException error) {
            throw new IllegalArgumentException("graph join fact table cannot be resolved: " + nodeId, error);
        }
    }

    private static List<String> graphOutputs(String nodeId, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, List<String>> outputs, Set<String> visiting, Map<String, Step.Inline> steps,
            Map<String, SourceRef> bindings) {
        List<String> existing = outputs.get(nodeId);
        if (existing != null) {
            return existing;
        }
        if (visiting.size() >= MAX_GRAPH_DEPTH) {
            throw new IllegalArgumentException("graph depth exceeds the maximum of " + MAX_GRAPH_DEPTH
                    + " at: " + nodeId);
        }
        if (!visiting.add(nodeId)) {
            throw new IllegalArgumentException("graph contains a cycle at: " + nodeId);
        }
        PipelineDraft.Node node = nodes.get(nodeId);
        List<String> result;
        if ("source".equals(node.type())) {
            requiredNodeText(node.sourceId(), "source id", node.id());
            String sourceId = bindings.get(node.id()).binding();
            result = sourceTableSelections(node).stream()
                    .map(selection -> selection.reference(sourceId))
                    .toList();
        } else {
            List<String> refs = new ArrayList<>();
            for (String input : inputs.getOrDefault(nodeId, List.of())) {
                refs.addAll(graphOutputs(input, nodes, inputs, outputs, visiting, steps, bindings));
            }
            if ("view".equals(node.type()) || "target".equals(node.type())) {
                result = List.copyOf(refs);
            } else {
                if (!isGraphTransform(node)) {
                    throw new IllegalArgumentException("unsupported graph node: " + node.type());
                }
                FromClause from = graphTransformFrom(node, refs, graphInputRenames(
                        inputs.getOrDefault(node.id(), List.of()), nodes, bindings));
                TransformBody body = graphTransformBody(node);
                String stepId = graphStepId(node);
                steps.put(nodeId, Step.inline(stepId, from, body, graphTransformExperimental(node)));
                result = List.of(stepId);
            }
        }
        visiting.remove(nodeId);
        outputs.put(nodeId, result);
        return result;
    }

    private static boolean isGraphTransform(PipelineDraft.Node node) {
        return switch (node.type()) {
            case "map", "filter", "js", "unwind", TRANSFORM_UNION, "join", "nest", TRANSFORM_AGGREGATE -> true;
            default -> "transform".equals(node.metadata().get("editorKind"));
        };
    }

    private static String graphStepId(PipelineDraft.Node node) {
        return optionalText(node.metadata(), "stepId") == null
                ? node.id() : optionalText(node.metadata(), "stepId");
    }

    private static Map<String, List<String>> graphInputRenames(List<String> inputIds,
            Map<String, PipelineDraft.Node> nodes, Map<String, SourceRef> bindings) {
        if (inputIds.stream().map(bindings::get).noneMatch(ref -> ref != null && ref.alias() != null)) {
            return Map.of();
        }
        Map<String, List<String>> renamed = new LinkedHashMap<>();
        for (String inputId : inputIds) {
            SourceRef ref = bindings.get(inputId);
            if (ref == null) continue;
            for (var selection : sourceTableSelections(nodes.get(inputId))) {
                String reference = selection.reference(ref.binding());
                renamed.computeIfAbsent(selection.reference(ref.id()), ignored -> new ArrayList<>()).add(reference);
                renamed.computeIfAbsent(selection.unqualifiedReference(), ignored -> new ArrayList<>()).add(reference);
            }
        }
        for (String inputId : inputIds) {
            SourceRef ref = bindings.get(inputId);
            if (ref == null || ref.alias() == null) continue;
            for (var selection : sourceTableSelections(nodes.get(inputId))) {
                String explicit = selection.reference(ref.binding());
                renamed.put(explicit, List.of(explicit));
            }
        }
        return renamed;
    }

    private static FromRef graphInputRef(String value, Map<String, List<String>> inputRenames,
            Map<String, Integer> occurrences, Map<String, Integer> used) {
        var candidates = inputRenames.get(value);
        if (candidates == null || candidates.isEmpty()) return graphFromRef(value);
        if (candidates.size() == 1) return graphFromRef(candidates.getFirst());
        var remaining = candidates.stream().filter(candidate -> candidate.equals(value)
                || !occurrences.containsKey(candidate)).toList();
        if (occurrences.getOrDefault(value, 1) != remaining.size()) {
            throw new IllegalArgumentException("graph transform reference matches multiple input nodes: " + value);
        }
        return graphFromRef(remaining.get(used.merge(value, 1, Integer::sum) - 1));
    }

    private static FromClause graphTransformFrom(PipelineDraft.Node node, List<String> graphRefs,
            Map<String, List<String>> inputRenames) {
        Object configured = node.config().get("from");
        boolean aliasMap = "join".equals(node.type()) || "nest".equals(node.type());
        if (configured != null) {
            Map<String, Integer> occurrences = new HashMap<>();
            Map<String, Integer> used = new HashMap<>();
            if (configured instanceof Map<?, ?> map) {
                map.values().forEach(value -> { if (value instanceof String ref) occurrences.merge(ref, 1, Integer::sum); });
            } else if (configured instanceof List<?> list) {
                list.forEach(value -> { if (value instanceof String ref) occurrences.merge(ref, 1, Integer::sum); });
            }
            if (aliasMap) {
                if (!(configured instanceof Map<?, ?> aliases)) {
                    throw new IllegalArgumentException("graph " + node.type()
                            + " transform requires an alias-map from: " + node.id());
                }
                Map<String, FromRef> refs = new LinkedHashMap<>();
                for (Map.Entry<?, ?> entry : aliases.entrySet()) {
                    if (!(entry.getKey() instanceof String alias) || alias.isBlank()
                            || !(entry.getValue() instanceof String ref) || ref.isBlank()) {
                        throw new IllegalArgumentException("graph transform from aliases must map names to refs: "
                                + node.id());
                    }
                    refs.put(alias, graphInputRef(ref, inputRenames, occurrences, used));
                }
                return FromClause.aliases(refs);
            }
            if (configured instanceof String ref && !ref.isBlank()) {
                return FromClause.list(graphInputRef(ref, inputRenames, occurrences, used));
            }
            if (configured instanceof List<?> values) {
                List<FromRef> refs = new ArrayList<>();
                for (Object value : values) {
                    if (!(value instanceof String ref) || ref.isBlank()) {
                        throw new IllegalArgumentException("graph transform from must contain non-blank refs: "
                                + node.id());
                    }
                    refs.add(graphInputRef(ref, inputRenames, occurrences, used));
                }
                if (!refs.isEmpty()) {
                    return new FromClause.Flow(refs);
                }
                throw new IllegalArgumentException("graph transform from must not be empty: " + node.id());
            }
            throw new IllegalArgumentException("graph transform has an invalid from value: " + node.id());
        }
        if (aliasMap) {
            throw new IllegalArgumentException("graph " + node.type()
                    + " transform requires an explicit alias-map from: " + node.id());
        }
        if (graphRefs.isEmpty()) {
            throw new IllegalArgumentException("graph node requires an input: " + node.id());
        }
        return new FromClause.Flow(graphRefs.stream().map(PipelineDraftCompiler::graphFromRef).toList());
    }

    private static FromRef graphFromRef(String value) {
        if (isRegexReference(value)) {
            return FromRef.regex(value.substring(1, value.length() - 1));
        }
        return FromRef.literal(value);
    }

    private static TransformBody graphTransformBody(PipelineDraft.Node node) {
        Object options = node.config().get("options");
        if (options != null && (!(options instanceof Map<?, ?> map) || !map.isEmpty())) {
            throw new IllegalArgumentException("graph transform options are not supported: " + node.id());
        }
        Map<String, Object> payload = new LinkedHashMap<>(node.config());
        payload.remove("from");
        payload.remove("options");
        payload.remove("experimental");
        try {
            return PipelineRepresentation.body(node.type(), payload, "graph.nodes." + node.id());
        } catch (TapstateException error) {
            Object reason = error.args().get("reason");
            throw new IllegalArgumentException(reason instanceof String text
                    ? text : "invalid graph transform: " + node.id(), error);
        }
    }

    private static Map<String, Object> graphTransformExperimental(PipelineDraft.Node node) {
        Object configured = node.config().get("experimental");
        if (configured == null) {
            return Map.of();
        }
        if (!(configured instanceof Map<?, ?> values)) {
            throw new IllegalArgumentException("graph transform experimental must be an object: " + node.id());
        }
        Map<String, Object> result = new LinkedHashMap<>();
        values.forEach((key, value) -> {
            if (!(key instanceof String name) || name.isBlank()) {
                throw new IllegalArgumentException("graph transform experimental keys must be non-blank strings: "
                        + node.id());
            }
            result.put(name, value);
        });
        return result;
    }

    private static List<SourceTableSelection> sourceTableSelections(PipelineDraft.Node node) {
        Object configured = node.config().get("tables");
        List<SourceTableSelection> selections = new ArrayList<>();
        if (configured instanceof List<?> values) {
            for (Object value : values) {
                if (value instanceof String table && !table.isBlank()) {
                    selections.add(new SourceTableSelection(table, isRegexReference(table)));
                } else if (value instanceof Map<?, ?> tableValue) {
                    String table = mapText(tableValue, "table");
                    if (table == null) {
                        throw new IllegalArgumentException("source tables require a non-blank table: " + node.id());
                    }
                    selections.add(new SourceTableSelection(table,
                            "regex".equals(tableValue.get("tableKind")) || isRegexReference(table)));
                } else {
                    throw new IllegalArgumentException("source tables must contain table names or objects: "
                            + node.id());
                }
            }
        } else if (configured != null) {
            throw new IllegalArgumentException("source tables must be a list: " + node.id());
        }
        if (selections.isEmpty()) {
            String table = requiredNodeText(node.table(), "source table", node.id());
            selections.add(new SourceTableSelection(table,
                    "regex".equals(node.config().get("tableKind")) || isRegexReference(table)));
        }
        return List.copyOf(selections);
    }

    private static boolean isRegexReference(String value) {
        return value != null && value.length() > 1 && value.startsWith("/") && value.endsWith("/");
    }

    private record SourceTableSelection(String table, boolean regex) {
        private String unqualifiedReference() {
            return regex && !isRegexReference(table) ? "/" + table + "/" : table;
        }

        private String reference(String sourceId) {
            if (!regex) {
                return sourceId + "." + table;
            }
            String selectedTable = Objects.requireNonNull(table, "table");
            String pattern = isRegexReference(selectedTable)
                    ? selectedTable.substring(1, selectedTable.length() - 1) : selectedTable;
            List<String> alternatives = topLevelAlternatives(pattern);
            String scoped = alternatives.size() == 1 ? withoutOuterAnchors(pattern)
                    : "(?:" + alternatives.stream().map(SourceTableSelection::withoutOuterAnchors)
                            .collect(java.util.stream.Collectors.joining("|")) + ")";
            return "/" + Pattern.quote(sourceId) + "\\." + scoped + "/";
        }

        private static String withoutOuterAnchors(String pattern) {
            if (pattern.startsWith("^")) pattern = pattern.substring(1);
            if (hasUnescapedTrailingAnchor(pattern)) pattern = pattern.substring(0, pattern.length() - 1);
            return pattern;
        }

        private static List<String> topLevelAlternatives(String pattern) {
            List<String> parts = new ArrayList<>();
            int depth = 0;
            boolean inClass = false;
            boolean escaped = false;
            int start = 0;
            for (int i = 0; i < pattern.length(); i++) {
                char ch = pattern.charAt(i);
                if (escaped) {
                    escaped = false;
                } else if (ch == '\\') {
                    escaped = true;
                } else if (ch == '[' && !inClass) {
                    inClass = true;
                } else if (ch == ']' && inClass) {
                    inClass = false;
                } else if (!inClass && ch == '(') {
                    depth++;
                } else if (!inClass && ch == ')') {
                    depth--;
                } else if (!inClass && depth == 0 && ch == '|') {
                    parts.add(pattern.substring(start, i));
                    start = i + 1;
                }
            }
            parts.add(pattern.substring(start));
            return parts;
        }

        private static boolean hasUnescapedTrailingAnchor(String pattern) {
            if (!pattern.endsWith("$")) {
                return false;
            }
            int escapes = 0;
            for (int i = pattern.length() - 2; i >= 0 && pattern.charAt(i) == '\\'; i--) {
                escapes++;
            }
            return escapes % 2 == 0;
        }

        private String renameKey() {
            return regex && !isRegexReference(table) ? "/" + table + "/" : table;
        }
    }

    private static String requiredNodeText(String value, String field, String nodeId) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("graph " + field + " must be non-blank: " + nodeId);
        }
        return value;
    }

    private static String optionalText(Map<String, Object> values, String... names) {
        for (String name : names) {
            Object value = values.get(name);
            if (value instanceof String text && !text.isBlank()) {
                return text;
            }
        }
        return null;
    }

    private static WriteMode writeMode(Map<String, Object> config, String nodeId) {
        String value = optionalText(config, "writeMode", "write_mode");
        if (value == null || "upsert".equals(value)) {
            return WriteMode.UPSERT;
        }
        if ("append".equals(value)) {
            return WriteMode.APPEND;
        }
        throw new IllegalArgumentException("unsupported target write mode: " + nodeId);
    }

    /**
     * A view node's write mode, null when it declares none. Unlike a target's, an absent one is left absent
     * rather than spelled out: the view is a newer place for the setting, and a draft written before it
     * existed must compile to exactly the definition it always did.
     */
    private static WriteMode declaredWriteMode(Map<String, Object> config, String nodeId) {
        return optionalText(config, "writeMode", "write_mode") == null ? null : writeMode(config, nodeId);
    }

    /**
     * What a new full load does to rows already in a node's target, null when the node does not say -- the
     * default then applies, and the published definition is the same as one that never mentioned it.
     */
    private static OnFullLoad onFullLoad(Map<String, Object> config, String nodeId) {
        String value = optionalText(config, "onFullLoad", "on_full_load");
        if (value == null) {
            return null;
        }
        for (OnFullLoad policy : OnFullLoad.values()) {
            if (policy.yaml().equals(value) || policy.name().equals(value)) {
                return policy;
            }
        }
        throw new IllegalArgumentException("unsupported full-load policy: " + nodeId);
    }

    private static Metadata metadata(PipelineDraft draft) {
        return draft.description() == null || draft.description().isBlank()
                ? new Metadata(Map.of(), draft.name()) : new Metadata(Map.of(), draft.description());
    }
}
