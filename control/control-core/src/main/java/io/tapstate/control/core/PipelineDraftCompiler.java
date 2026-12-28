package io.tapstate.control.core;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.MatchFieldsRules;
import io.tapstate.core.dsl.PipelinePhysicalTables;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.spi.store.PipelineDraft;

import java.util.ArrayList;
import java.util.Collection;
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
    private static final String TRANSFORM_FILTER = "filter";
    private static final String TRANSFORM_UNION = "union";
    private static final String TRANSFORM_AGGREGATE = "aggregate";
    private static final String FIELD_SOURCE_ID = "sourceId";
    private static final String FIELD_REASON = "reason";
    private static final String FIELD_DESTINATION_ID = "destinationId";
    private static final String FIELD_SOURCE = "source";
    private static final String NODE_TYPE_TARGET = "target";
    private static final String OUTPUT_KIND_ATLAS = "atlas";
    private static final String FIELD_TABLE = "table";
    private static final String FIELD_TABLES = "tables";
    private static final String FIELD_TABLE_KIND = "tableKind";
    private static final String TABLE_KIND_REGEX = "regex";
    private static final String FIELD_DESTINATION_TABLE = "destinationTable";
    private static final String PATH_RELATIONS = "relations";
    private static final String PATH_TRANSFORMS = "transforms";
    private static final String PATH_ROOT_TRANSFORMS = "root.transforms";
    private static final String TRANSFORMS_SUFFIX = ".transforms";
    private static final String DUPLICATE_WIZARD_ID_PREFIX = "duplicate wizard id: ";
    private static final String STORED_BINDING_CONFLICT_PREFIX = "stored source binding conflicts with draft identifier: ";
    private static final String AMBIGUOUS_STORED_BINDING_PREFIX = "ambiguous stored source binding for node ";
    private static final String GENERATED_ALIAS_FALLBACK = "input";
    private static final int MAX_GENERATED_ALIAS_LENGTH = 63;
    private static final int NODE_FINGERPRINT_LENGTH = 32;
    private static final String UNION_INVALID_REFERENCE_MESSAGE =
            "wizard union input must be a source-qualified table reference";
    private static final int MAX_GRAPH_NODES = 512;
    private static final int MAX_GRAPH_EDGES = 2048;
    private static final int MAX_GRAPH_DEPTH = 128;
    public static final int MAX_WIZARD_RELATIONS = 512;
    public static final int MAX_WIZARD_RELATION_DEPTH = 128;

    /** Closed-vocabulary structural failure for Wizard compilation; safeReason never echoes untrusted input. */
    public static final class WizardFailure extends IllegalArgumentException {
        private final String path;
        private final String reasonId;
        private final String safeReason;

        WizardFailure(String message, String path, String reasonId, String safeReason) {
            super(message);
            this.path = path == null ? "" : path;
            this.reasonId = Objects.requireNonNull(reasonId, "reasonId");
            this.safeReason = Objects.requireNonNull(safeReason, "safeReason");
        }

        public String path() {
            return path;
        }

        public String reasonId() {
            return reasonId;
        }

        public String safeReason() {
            return safeReason;
        }
    }

    /** Signals a stored-binding conflict or ambiguity that blocks publication and dependent model branches. */
    public static final class StoredBindingConflictException extends IllegalArgumentException {
        StoredBindingConflictException(String message) {
            super(message);
        }
    }

    /** Compiles one complete or incomplete draft without persisting or mutating it. */
    public PipelineResource compile(PipelineDraft draft) {
        return compile(draft, null);
    }

    /** Compiles one draft while retaining legacy auto-generated source aliases from {@code existing}. */
    public PipelineResource compile(PipelineDraft draft, PipelineResource existing) {
        Objects.requireNonNull(draft, "draft");
        return draft.mode() == PipelineDraft.Mode.WIZARD
                ? compileWizard(draft, false, existing) : compileGraph(draft, existing);
    }

    /** Validates an editor proposal while preserving an unfinished destination. */
    public PipelineResource compileCandidate(PipelineDraft draft) {
        return compileCandidate(draft, null);
    }

    /** Validates an editor proposal while retaining legacy auto-generated source aliases from {@code existing}. */
    public PipelineResource compileCandidate(PipelineDraft draft, PipelineResource existing) {
        Objects.requireNonNull(draft, "draft");
        return draft.mode() == PipelineDraft.Mode.WIZARD
                ? compileWizard(draft, true, existing) : compileGraph(draft, existing);
    }

    private record WizardInput(String id, String source, String table, List<PipelineDraft.Transform> transforms) {}

    private static List<WizardInput> wizardInputs(PipelineDraft.Wizard wizard) {
        var inputs = new ArrayList<WizardInput>();
        var root = wizard.root();
        if (root != null) inputs.add(new WizardInput(root.id(), root.sourceId(), root.table(), root.preTransforms()));
        for (var child : wizard.related()) {
            inputs.add(new WizardInput(child.id(), child.sourceId(), child.table(), child.preTransforms()));
        }
        return inputs;
    }

    /** Compile a root or child up to its last preprocessing step, before Nest consumes it. */
    public ModelBranch compileWizardRelationModel(PipelineDraft draft, String relationId) {
        return compileWizardRelationModel(draft, relationId, null);
    }

    /** Compile a root or child up to its last preprocessing step while matching {@code existing} legacy aliases. */
    public ModelBranch compileWizardRelationModel(PipelineDraft draft, String relationId, PipelineResource existing) {
        var wizard = Objects.requireNonNull(draft.wizard(), "wizard payload");
        if (wizard.related().size() > MAX_WIZARD_RELATIONS) throw new IllegalArgumentException("too many wizard relations");
        var sources = new LinkedHashMap<String, InputBinding>();
        var tables = new LinkedHashSet<String>();
        var unionSources = new LinkedHashSet<String>();
        collectUnionBindings(wizard.transforms(), unionSources);
        WizardInput selected = null;
        for (var input : wizardInputs(wizard)) {
            if (input.id().equals(relationId)) {
                if (selected != null) throw new IllegalArgumentException(DUPLICATE_WIZARD_ID_PREFIX + relationId);
                selected = input;
            }
            recordWizardInputSource(input, sources, tables);
            collectUnionBindings(input.transforms(), unionSources);
        }
        if (selected == null) throw new IllegalArgumentException("unknown wizard relation: " + relationId);
        requiredText(selected.source(), "relation source");
        requiredText(selected.table(), "relation table");
        var configs = new LinkedHashMap<>(wizard.sourceNodeConfigs());
        configs.keySet().retainAll(sources.keySet());
        var binding = resolveSourceBindings(new BindingRequest(sources, unionSources, configs, Map.of(),
                wizardReservedBindings(draft, wizard), sourceStartFromBindings(draft), existing), true)
                .bindingFor(relationId);
        var steps = new ArrayList<Step>();
        var branchSourceIds = new LinkedHashSet<String>();
        checkModelDepth(selected.transforms().size());
        String transformPath = wizardRelationTransformPath(wizard, relationId);
        addUnionSources(selected.transforms(), branchSourceIds, transformPath);
        String terminal = compileBranch(relationId, binding.binding() + "." + selected.table(),
                selected.transforms(), new LinkedHashMap<>(), steps, tables, transformPath);
        var pipeline = new PipelineResource(draft.pipelineId(), metadata(draft),
                sourceRefs(Map.of(relationId, binding), branchSourceIds), steps, null, null, null, Map.of());
        return new ModelBranch(pipeline, List.of(FromRef.literal(terminal)), null, true);
    }

    private static void recordWizardInputSource(WizardInput input, Map<String, InputBinding> sources,
            Set<String> tables) {
        if (input.source() != null && !input.source().isBlank()) {
            sources.put(input.id(), InputBinding.ofSingle(input.source(), input.table()));
            if (input.table() != null && !input.table().isBlank()) {
                tables.add(input.source() + "." + input.table());
            }
        }
    }

    /** Include union-only sources even while another Wizard input is incomplete. */
    public static Set<String> wizardModelSources(PipelineDraft.Wizard wizard) {
        var sources = new LinkedHashSet<String>();
        for (var input : wizardInputs(wizard)) {
            if (input.source() != null && !input.source().isBlank()) sources.add(input.source());
            collectUnionBindings(input.transforms(), sources);
        }
        collectUnionBindings(wizard.transforms(), sources);
        return sources;
    }

    /** Reserve union source names for stable aliases even while a sibling relation is being edited. */
    private static void collectUnionBindings(List<PipelineDraft.Transform> transforms, Set<String> names) {
        for (var transform : transforms) {
            if ("union".equals(transform.type()) && transform.fields().get("from") instanceof List<?> refs) {
                for (Object ref : refs) {
                    if (ref instanceof String text && text.indexOf('.') > 0) names.add(text.substring(0, text.indexOf('.')));
                }
            }
        }
    }

    private record WizardFlow(List<SourceRef> sources, List<Step> steps, String terminal, String outputInputTable) {
        PipelineResource pipeline(PipelineDraft draft, ServeBlock serve) {
            return new PipelineResource(draft.pipelineId(), metadata(draft),
                    applySourceStartFrom(sources, draft), steps, null, serve, compileSettings(draft), Map.of());
        }
    }

    public ModelBranch compileWizardTargetModel(PipelineDraft draft) {
        return compileWizardTargetModel(draft, null);
    }

    public ModelBranch compileWizardTargetModel(PipelineDraft draft, PipelineResource existing) {
        var wizard = draft.wizard();
        int prefix = wizardInputs(wizard).stream().mapToInt(input -> input.transforms().size()).max().orElse(0);
        checkModelDepth(prefix + (wizard.related().isEmpty() ? 0 : 1) + wizard.transforms().size());
        var flow = wizardFlow(draft, existing);
        var output = wizard.output();
        String target = output == null ? null : firstText(output.config(), FIELD_TABLE, FIELD_DESTINATION_TABLE);
        return new ModelBranch(flow.pipeline(draft, null), List.of(FromRef.literal(flow.terminal())),
                wizardRename(flow.outputInputTable(), target));
    }

    private static void checkModelDepth(int transforms) {
        if (transforms > MAX_GRAPH_DEPTH) throw new IllegalArgumentException("wizard model exceeds maximum graph depth");
    }

    private PipelineResource compileWizard(PipelineDraft draft, boolean allowIncompleteOutput,
            PipelineResource existing) {
        var flow = wizardFlow(draft, existing);
        var output = draft.wizard().output();
        ServeBlock serve = allowIncompleteOutput && isIncompleteWizardOutput(output)
                ? null : compileWizardOutput(output, flow.terminal(), flow.outputInputTable());
        return flow.pipeline(draft, serve);
    }

    private WizardFlow wizardFlow(PipelineDraft draft, PipelineResource existing) {
        PipelineDraft.Wizard wizard = Objects.requireNonNull(draft.wizard(), "wizard payload");
        PipelineDraft.Root root = wizard.root();
        if (root == null) {
            throw new WizardFailure("wizard root is required for publication",
                    "root", "missing-root", "wizard root is required");
        }
        requiredWizardText(root.sourceId(), "wizard root source",
                "root.source", "missing-root-source", "wizard root source must be non-blank");
        requiredWizardText(root.table(), "wizard root table",
                "root.table", "missing-root-table", "wizard root table must be non-blank");
        validateWizardIds(root, wizard.related());
        Map<String, List<PipelineDraft.Related>> childrenByParent = groupRelatedByParent(wizard.related());
        Map<String, String> relationPaths = relationPaths(root.id(), childrenByParent);

        var inputs = wizardSourceBindings(draft, existing, relationPaths);
        var bindings = inputs.bindings();
        var currentInputs = inputs.tables();
        WizardBranches branches = new WizardBranches(
                new LinkedHashMap<>(), new ArrayList<>(), new LinkedHashMap<>(), new LinkedHashMap<>());
        branches.outputAliases().put(root.id(), compileBranch(
                root.id(), bindings.get(root.id()).binding() + "." + root.table(),
                root.preTransforms(), branches.aliases(), branches.steps(), currentInputs, PATH_ROOT_TRANSFORMS));
        compileRelatedBranches(wizard, root, bindings, currentInputs, branches, relationPaths);

        String previous = compileWizardAssembly(draft, wizard, root, branches);
        previous = compileWizardTransforms(wizard.transforms(), previous, branches.steps(), currentInputs);
        String outputInputTable = wizardOutputInputTable(wizard, branches.steps(), branches.outputAliases(), root);
        return new WizardFlow(sourceRefs(bindings, inputs.unionSources()), branches.steps(), previous, outputInputTable);
    }

    private record WizardSources(Map<String, SourceRef> bindings, Set<String> tables, Set<String> unionSources) {}

    private static WizardSources wizardSourceBindings(PipelineDraft draft, PipelineResource existing,
            Map<String, String> relationPaths) {
        var wizard = draft.wizard();
        var root = wizard.root();
        Map<String, InputBinding> inputSources = new LinkedHashMap<>();
        Set<String> currentInputs = new LinkedHashSet<>();
        LinkedHashSet<String> unionSources = new LinkedHashSet<>();
        inputSources.put(root.id(), InputBinding.ofSingle(root.sourceId(), root.table()));
        currentInputs.add(root.sourceId() + "." + root.table());
        addUnionSources(root.preTransforms(), unionSources, PATH_ROOT_TRANSFORMS);
        for (PipelineDraft.Related related : wizard.related()) {
            String relationPath = relationPaths.getOrDefault(related.id(), PATH_RELATIONS);
            String sourceId = requiredWizardText(related.sourceId(), "related source",
                    relationPath + ".source", "missing-relation-source", "relation source must be non-blank");
            String table = requiredWizardText(related.table(), "related table",
                    relationPath + ".table", "missing-relation-table", "relation table must be non-blank");
            inputSources.put(related.id(), InputBinding.ofSingle(sourceId, table));
            currentInputs.add(sourceId + "." + table);
            addUnionSources(related.preTransforms(), unionSources, relationPath + TRANSFORMS_SUFFIX);
        }
        addUnionSources(wizard.transforms(), unionSources, PATH_TRANSFORMS);
        var bindings = sourceBindings(new BindingRequest(inputSources, unionSources, wizard.sourceNodeConfigs(),
                Map.of(), wizardReservedBindings(draft, wizard), sourceStartFromBindings(draft), existing));
        return new WizardSources(bindings, currentInputs, unionSources);
    }

    private record WizardBranches(
            LinkedHashMap<String, FromRef> aliases,
            List<Step> steps,
            Map<String, String> outputAliases,
            Map<String, List<PipelineDraft.Related>> children) {
    }

    private static Map<String, List<PipelineDraft.Related>> groupRelatedByParent(List<PipelineDraft.Related> related) {
        Map<String, List<PipelineDraft.Related>> children = new LinkedHashMap<>();
        for (PipelineDraft.Related item : related) {
            children.computeIfAbsent(item.parentId(), ignored -> new ArrayList<>()).add(item);
        }
        return children;
    }

    private static Map<String, String> relationPaths(String rootId, Map<String, List<PipelineDraft.Related>> children) {
        Map<String, String> paths = new LinkedHashMap<>();
        collectRelationPaths(rootId, PATH_RELATIONS, children, paths, new HashSet<>());
        return paths;
    }

    private static void collectRelationPaths(String parentId, String parentPath,
            Map<String, List<PipelineDraft.Related>> children, Map<String, String> paths, Set<String> visited) {
        if (!visited.add(parentId)) return;
        List<PipelineDraft.Related> directChildren = children.getOrDefault(parentId, List.of());
        for (int index = 0; index < directChildren.size(); index++) {
            PipelineDraft.Related child = directChildren.get(index);
            String childPath = parentPath + "[" + index + "]";
            paths.put(child.id(), childPath);
            collectRelationPaths(child.id(), childPath + ".children", children, paths, visited);
        }
    }

    private static String wizardRelationTransformPath(PipelineDraft.Wizard wizard, String relationId) {
        PipelineDraft.Root root = wizard.root();
        if (root != null && root.id().equals(relationId)) return PATH_ROOT_TRANSFORMS;
        if (root != null) {
            String relationPath = relationPaths(root.id(), groupRelatedByParent(wizard.related())).get(relationId);
            if (relationPath != null) return relationPath + TRANSFORMS_SUFFIX;
        }
        int index = relationIndex(wizard.related(), relationId);
        return (index >= 0 ? PATH_RELATIONS + "[" + index + "]" : PATH_RELATIONS) + TRANSFORMS_SUFFIX;
    }

    private static int relationIndex(List<PipelineDraft.Related> related, String relationId) {
        for (int index = 0; index < related.size(); index++) {
            if (related.get(index).id().equals(relationId)) return index;
        }
        return -1;
    }

    private static void compileRelatedBranches(
            PipelineDraft.Wizard wizard,
            PipelineDraft.Root root,
            Map<String, SourceRef> bindings,
            Set<String> currentInputs,
            WizardBranches branches,
            Map<String, String> relationPaths) {
        for (PipelineDraft.Related related : wizard.related()) {
            if (!related.parentId().equals(root.id()) && !containsRelated(wizard.related(), related.parentId())) {
                throw new WizardFailure("related table parent does not exist: " + related.parentId(),
                        PATH_RELATIONS, "missing-relation-parent", "related table parent does not exist");
            }
            branches.children().computeIfAbsent(related.parentId(), ignored -> new ArrayList<>()).add(related);
            int fallbackIndex = relationIndex(wizard.related(), related.id());
            String fallbackPath = fallbackIndex >= 0 ? PATH_RELATIONS + "[" + fallbackIndex + "]" : PATH_RELATIONS;
            String relationPath = relationPaths.getOrDefault(related.id(), fallbackPath);
            branches.outputAliases().put(related.id(), compileBranch(related.id(),
                    bindings.get(related.id()).binding() + "." + related.table(), related.preTransforms(),
                    branches.aliases(), branches.steps(), currentInputs, relationPath + TRANSFORMS_SUFFIX));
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
            throw new WizardFailure("wizard root requires a document key when relations exist",
                    "root.keys", "missing-root-key", "wizard root requires a non-empty keys list when relations exist");
        }
        List<Embed> embeds = embedsFor(root.id(), branches.children(), PATH_RELATIONS);
        String nestId = draft.pipelineId() + "__nest";
        TransformBody.Nest nest = new TransformBody.Nest(null, null,
                new NestRoot(root.id(), root.key(), null, null, embeds));
        branches.steps().add(new Step.Inline(nestId, FromClause.aliases(branches.aliases()), nest, Map.of()));
        return nestId;
    }

    private static String compileWizardTransforms(
            List<PipelineDraft.Transform> transforms, String previous, List<Step> steps, Set<String> currentInputs) {
        String current = previous;
        int index = 0;
        for (PipelineDraft.Transform transform : transforms) {
            int transformIndex = index++;
            if (isNoOpMap(transform)) {
                continue;
            }
            Step step = compileTransform(transform, current, currentInputs, "transforms[" + transformIndex + "]");
            steps.add(step);
            current = step.id();
        }
        return current;
    }

    private static RenameSpec wizardRename(String inputTable, String targetTable) {
        return targetTable == null || targetTable.equals(inputTable)
                ? null : new RenameSpec(Map.of(inputTable, targetTable), null, null, null);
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
            if (!"map".equals(transform.type()) && !TRANSFORM_FILTER.equals(transform.type())) {
                return false;
            }
        }
        return true;
    }

    static boolean isIncompleteWizardOutput(PipelineDraft.Output output) {
        return output == null
                || firstText(output.config(), FIELD_SOURCE_ID, FIELD_DESTINATION_ID, FIELD_SOURCE) == null
                || firstText(output.config(), FIELD_TABLE, FIELD_DESTINATION_TABLE) == null;
    }

    private static ServeBlock compileWizardOutput(PipelineDraft.Output output, String from, String inputTable) {
        if (output == null) {
            throw new WizardFailure("wizard output is required for publication",
                    FIELD_DESTINATION_TABLE, "missing-destination",
                    "destination requires destinationSourceId and destinationTable");
        }
        if (!OUTPUT_KIND_ATLAS.equals(output.kind()) && !FIELD_SOURCE.equals(output.kind())) {
            throw new WizardFailure("unsupported wizard output: " + output.kind(),
                    "destinationSourceId", "unsupported-output-kind", "unsupported wizard destination kind");
        }
        String destinationId = firstText(output.config(), FIELD_SOURCE_ID, FIELD_DESTINATION_ID, FIELD_SOURCE);
        String destinationTable = firstText(output.config(), FIELD_TABLE, FIELD_DESTINATION_TABLE);
        if (destinationId == null || destinationTable == null) {
            throw new WizardFailure("wizard output requires sourceId and table",
                    destinationId == null ? "destinationSourceId" : FIELD_DESTINATION_TABLE, "missing-destination",
                    "destination requires destinationSourceId and destinationTable");
        }
        String syncId = wizardSyncId(output.config());
        RenameSpec rename = wizardRename(inputTable, destinationTable);
        String serveId = OUTPUT_KIND_ATLAS.equals(output.kind()) ? OUTPUT_KIND_ATLAS : NODE_TYPE_TARGET;
        return new ServeBlock.Inline(serveId, FromClause.list(FromRef.literal(from)),
                List.of(syncTarget(syncId, destinationId, outputWriteMode(output.config()), rename, output.config(),
                        Set.of())), null, null);
    }

    /**
     * The id a wizard's output publishes its sync element under: the one it names, or its destination and
     * table joined. Read by anything that has to find that element in the draft again.
     */
    public static String wizardSyncId(Map<String, Object> config) {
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

    public static boolean matchesViewNode(PipelineDraft draft, String nodeId, String outputId) {
        return outputId != null && outputId.equals(viewOutputId(draft, nodeId));
    }

    public static String viewOutputId(PipelineDraft draft, String nodeId) {
        if (draft.mode() != PipelineDraft.Mode.DAG) return null;
        String output = null;
        for (var node : draft.graph().nodes()) {
            if (!node.id().equals(nodeId)) continue;
            if (output != null || !"view".equals(node.type())) return null;
            output = graphViewId(node);
        }
        return output;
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

    private static SyncElement syncTarget(String id, String destination, WriteMode mode, RenameSpec rename,
            Map<String, Object> config, Set<String> detachedTargets) {
        Object fields = PipelineRepresentation.targetOption(config, "matchFields", "match_fields");
        Object overrides = PipelineRepresentation.targetOption(config, "matchFieldsByTable", "match_fields_by_table");
        Map<String, List<String>> byTable = null;
        if (overrides != null) {
            if (!(overrides instanceof Map<?, ?> tables)) {
                throw new IllegalArgumentException("target matchFieldsByTable must be an object: " + id);
            }
            byTable = new LinkedHashMap<>();
            for (var entry : tables.entrySet()) {
                if (!(entry.getKey() instanceof String table)) {
                    throw new IllegalArgumentException("target matchFieldsByTable requires a table name: " + id);
                }
                byTable.put(table, fieldNames(entry.getValue(), id + ".matchFieldsByTable." + table));
            }
            if (byTable.keySet().removeAll(detachedTargets) && byTable.isEmpty()) byTable = null;
        }
        boolean createMatchIndex = PipelineRepresentation.booleanTargetOption(
                config, "createMatchIndex", "create_match_index", id + ".createMatchIndex");
        var element = new SyncElement(id, destination, mode, rename, null, onFullLoad(config, id), null,
                fields == null ? null : fieldNames(fields, id + ".matchFields"), byTable,
                createMatchIndex ? Boolean.TRUE : null);
        MatchFieldsRules.validateElement(element, id);
        return element;
    }

    private static List<String> fieldNames(Object value, String path) {
        if (!(value instanceof List<?> list)) {
            throw new IllegalArgumentException(path + " must be a list of field names");
        }
        List<String> fields = new ArrayList<>(list.size());
        for (Object item : list) {
            if (!(item instanceof String field)) {
                throw new IllegalArgumentException(path + " must contain string field names");
            }
            fields.add(field);
        }
        return fields;
    }

    private static WriteMode outputWriteMode(Map<String, Object> config) {
        String value = firstText(config, "writeMode", "write_mode");
        if (value == null || "upsert".equals(value)) {
            return WriteMode.UPSERT;
        }
        if ("append".equals(value)) {
            return WriteMode.APPEND;
        }
        throw new WizardFailure("unsupported wizard output write mode: " + value,
                "destinationWriteMode", "unsupported-write-mode",
                "destinationWriteMode must be upsert or append");
    }

    private static boolean containsRelated(List<PipelineDraft.Related> related, String id) {
        return related.stream().anyMatch(candidate -> candidate.id().equals(id));
    }

    private static void validateWizardIds(PipelineDraft.Root root, List<PipelineDraft.Related> related) {
        if (related.size() > MAX_WIZARD_RELATIONS) {
            throw new WizardFailure("wizard exceeds the maximum related-table count of "
                    + MAX_WIZARD_RELATIONS, PATH_RELATIONS, "too-many-relations",
                    "wizard exceeds the maximum related-table count");
        }
        Set<String> ids = new HashSet<>();
        Map<String, PipelineDraft.Related> byId = new LinkedHashMap<>();
        if (!ids.add(root.id())) {
            throw new WizardFailure(DUPLICATE_WIZARD_ID_PREFIX + root.id(),
                    PATH_RELATIONS, "duplicate-relation-id",
                    "relation id must be unique across root and all relations");
        }
        for (PipelineDraft.Related child : related) {
            if (!ids.add(child.id())) {
                throw new WizardFailure(DUPLICATE_WIZARD_ID_PREFIX + child.id(),
                        PATH_RELATIONS, "duplicate-relation-id",
                        "relation id must be unique across root and all relations");
            }
            byId.put(child.id(), child);
            if (child.id().equals(child.parentId())) {
                throw new WizardFailure("wizard relation cannot point to itself: " + child.id(),
                        PATH_RELATIONS, "self-parent-relation", "wizard relation cannot point to itself");
            }
        }
        for (PipelineDraft.Related child : related) {
            String parent = child.parentId();
            Set<String> seen = new HashSet<>();
            while (!parent.equals(root.id())) {
                if (!seen.add(parent)) {
                    throw new WizardFailure("wizard related table cycle at: " + child.id(),
                            PATH_RELATIONS, "relation-cycle", "wizard related tables form a cycle");
                }
                if (seen.size() > MAX_WIZARD_RELATION_DEPTH) {
                    throw new WizardFailure("wizard relation depth exceeds "
                            + MAX_WIZARD_RELATION_DEPTH + " at: " + child.id(),
                            PATH_RELATIONS, "relation-depth-exceeded",
                            "wizard relation nesting depth exceeded");
                }
                PipelineDraft.Related parentNode = byId.get(parent);
                if (parentNode == null) {
                    throw new WizardFailure("related table parent does not exist: " + parent,
                            PATH_RELATIONS, "missing-relation-parent", "related table parent does not exist");
                }
                parent = parentNode.parentId();
            }
        }
    }

    private static String compileBranch(String owner, String source, List<PipelineDraft.Transform> transforms,
            Map<String, FromRef> aliases, List<Step> steps, Set<String> currentInputs, String pathPrefix) {
        String previous = source;
        int index = 0;
        for (PipelineDraft.Transform transform : transforms) {
            int transformIndex = ++index;
            if (isNoOpMap(transform)) {
                continue;
            }
            String stepId = preTransformStepId(owner, transformIndex, transform.id());
            Step step = compileTransform(
                    new PipelineDraft.Transform(stepId, transform.type(), transform.fields(), transform.softDelete()),
                    previous, currentInputs, pathPrefix + "[" + (transformIndex - 1) + "]");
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

    private static List<Embed> embedsFor(String parentId, Map<String, List<PipelineDraft.Related>> children,
            String parentPath) {
        List<Embed> result = new ArrayList<>();
        List<PipelineDraft.Related> directChildren = children.getOrDefault(parentId, List.of());
        for (int index = 0; index < directChildren.size(); index++) {
            result.add(compileEmbed(directChildren.get(index), parentPath + "[" + index + "]", children));
        }
        return result;
    }

    private static Embed compileEmbed(PipelineDraft.Related related, String relationPath,
            Map<String, List<PipelineDraft.Related>> children) {
        PipelineDraft.Relation relation = related.relation();
        validateRelationShape(relation, relationPath);
        Map<String, String> on = compileRelationConditions(relation, relationPath);
        validateFallbackConditions(relation, relationPath);
        List<String> key = relation.key().isEmpty() ? null : relation.key();
        List<String> arrayKey = relation.shape().holdsRows() && !relation.arrayKey().isEmpty()
                ? relation.arrayKey() : null;
        Map<String, RollupField> rollup = relation.rollup() == null ? null
                : ROLLUP_READER.rollupFieldsFromTree(relation.rollup(),
                        "wizard.related[" + related.id() + "].relation");
        return new Embed(related.id(), on, embedShape(relation.shape()),
                relation.shape().hasPath() ? relation.path() : null,
                key, arrayKey, null, relation.tracksKeyChanges() ? Boolean.TRUE : relation.trackKeyChanges(),
                embedsFor(related.id(), children, relationPath + ".children"), rollup, relation.orOn());
    }

    private static void validateRelationShape(PipelineDraft.Relation relation, String relationPath) {
        if (relation.shape().holdsRows() && relation.arrayKey().isEmpty() && relation.key().isEmpty()) {
            throw new WizardFailure(shapeName(relation) + " relation requires an array key",
                    relationPath + ".primaryKey", "missing-array-key",
                    "sub_array and sub_rollup relations require a non-empty primaryKey");
        }
        if (!relation.shape().hasPath() && relation.path() != null && !relation.path().isBlank()) {
            throw new WizardFailure(shapeName(relation) + " relation must not have a target path",
                    relationPath + ".targetField", "forbidden-target-field",
                    "flatten and sub_rollup relations must not set targetField");
        }
        if (relation.shape().hasPath() && (relation.path() == null || relation.path().isBlank())) {
            throw new WizardFailure("object and array relations require a target path",
                    relationPath + ".targetField", "missing-target-field",
                    "object and array relations require a non-blank targetField");
        }
        if (relation.shape() == PipelineDraft.Shape.ROLLUP && relation.rollup() == null) {
            throw new WizardFailure("rollup relation requires at least one rollup field",
                    relationPath, "missing-rollup-fields",
                    "rollup relation requires at least one rollup field");
        }
    }

    private static Map<String, String> compileRelationConditions(PipelineDraft.Relation relation, String relationPath) {
        if (relation.on().isEmpty()) {
            throw new WizardFailure("relation requires at least one association condition",
                    relationPath + ".conditions", "missing-relation-conditions",
                    "relation requires at least one association condition");
        }
        Map<String, String> on = new LinkedHashMap<>();
        for (int pairIndex = 0; pairIndex < relation.on().size(); pairIndex++) {
            PipelineDraft.FieldPair pair = relation.on().get(pairIndex);
            requiredWizardText(pair.childField(), "related child field",
                    relationPath + ".conditions[" + pairIndex + "].childKey", "missing-condition-child-key",
                    "relation condition requires a non-blank childKey");
            requiredWizardText(pair.parentField(), "related parent field",
                    relationPath + ".conditions[" + pairIndex + "].parentKey", "missing-condition-parent-key",
                    "relation condition requires a non-blank parentKey");
            if (on.putIfAbsent(pair.childField(), pair.parentField()) != null) {
                throw new WizardFailure(
                        "related association contains duplicate child field: " + pair.childField(),
                        relationPath + ".conditions", "duplicate-condition-child-key",
                        "relation conditions contain a duplicate childKey");
            }
        }
        return on;
    }

    private static void validateFallbackConditions(PipelineDraft.Relation relation, String relationPath) {
        if (relation.orOn() == null) return;
        String fallbackPath = relationPath + ".fallbackGroups";
        for (Map<String, String> alternative : relation.orOn()) {
            if (alternative.isEmpty()) {
                throw new WizardFailure("relation alternative requires at least one association condition",
                        fallbackPath, "missing-fallback-condition",
                        "relation fallback alternative requires at least one condition");
            }
            alternative.forEach((child, parent) -> {
                requiredWizardText(child, "alternative child field",
                        fallbackPath, "missing-fallback-child-key",
                        "relation fallback condition requires a non-blank childKey");
                requiredWizardText(parent, "alternative parent field",
                        fallbackPath, "missing-fallback-parent-key",
                        "relation fallback condition requires a non-blank parentKey");
            });
        }
    }

    private static EmbedAs embedShape(PipelineDraft.Shape shape) {
        return switch (shape) {
            case FLAT -> EmbedAs.FLAT;
            case OBJECT -> EmbedAs.OBJECT;
            case ARRAY -> EmbedAs.ARRAY;
            case ROLLUP -> EmbedAs.ROLLUP;
        };
    }

    private static Step compileTransform(PipelineDraft.Transform transform, String previous,
            Set<String> currentInputs, String transformPath) {
        if (TRANSFORM_UNION.equals(transform.type())) {
            List<String> additionalInputs = wizardUnionInputs(transform.fields(), transformPath);
            if (additionalInputs.stream().anyMatch(currentInputs::contains)) {
                throw new WizardFailure("wizard union input duplicates an existing pipeline input",
                        transformPath + ".config.union.from", "union-duplicate-pipeline-input",
                        "wizard union input duplicates an existing pipeline input");
            }
            List<FromRef> refs = new ArrayList<>();
            refs.add(FromRef.literal(previous));
            additionalInputs.stream().map(FromRef::literal).forEach(refs::add);
            currentInputs.addAll(additionalInputs);
            return Step.inline(transform.id(), new FromClause.Flow(refs), new TransformBody.Union(), Map.of());
        }
        FromClause from = FromClause.list(FromRef.literal(previous));
        TransformBody body = switch (transform.type()) {
            case "map" -> wizardMapProjection(transform, transformPath);
            case TRANSFORM_FILTER -> new TransformBody.Filter(requiredTransformText(transform.fields(), "expr",
                    transformPath + ".config.filter.expr", "missing-filter-expr",
                    "filter transform requires a non-blank expr"));
            case "js", "unwind", TRANSFORM_AGGREGATE -> wizardTransformBody(transform);
            default -> throw new WizardFailure("unsupported wizard transform: " + transform.type(),
                    transformPath + ".type", "unsupported-transform-type", "unsupported wizard transform type");
        };
        return Step.inline(transform.id(), from, body, Map.of());
    }

    private record InputBinding(String source, String table, Set<String> literalTables, List<Pattern> regexTables, Boolean srs) {
        private static InputBinding ofSingle(String source, String table) {
            Set<String> literals = table == null || table.isBlank() || isRegexReference(table)
                    ? Set.of() : Set.of(table);
            return new InputBinding(source, table, literals, List.of(), null);
        }

        boolean selectsTable(String tableName) {
            if (literalTables.contains(tableName)) {
                return true;
            }
            for (Pattern pattern : regexTables) {
                if (pattern.matcher(tableName).matches()) {
                    return true;
                }
            }
            return false;
        }
    }

    private record ReservedBindings(Set<String> stepIds, Set<String> sourceSelectors, Set<String> explicitFromTokens) {}

    private record BindingRequest(Map<String, InputBinding> nodes, Set<String> otherSources,
            Map<String, Map<String, Object>> configs, Map<String, String> existingAliases,
            ReservedBindings reserved, Set<String> startFromBindings, PipelineResource existing) {}

    private static Set<String> sourceStartFromBindings(PipelineDraft draft) {
        PipelineDraft.Settings authored = draft.effectiveSettings();
        return authored == null || authored.readMode() == ReadMode.SNAPSHOT_ONLY || authored.sourceStartFrom().isEmpty()
                ? Set.of() : authored.sourceStartFrom().keySet();
    }

    private static ReservedBindings wizardReservedBindings(PipelineDraft draft, PipelineDraft.Wizard wizard) {
        Set<String> stepIds = new HashSet<>();
        Set<String> sourceSelectors = new HashSet<>();
        for (var input : wizardInputs(wizard)) {
            addPreTransformStepIds(input, stepIds);
            addSelectorToken(input.table(), sourceSelectors);
            collectUnionTableSelectors(input.transforms(), sourceSelectors);
        }
        if (!wizard.related().isEmpty()) {
            stepIds.add(draft.pipelineId() + "__nest");
        }
        for (var transform : wizard.transforms()) {
            if (!isNoOpMap(transform)) {
                stepIds.add(transform.id());
            }
        }
        collectUnionTableSelectors(wizard.transforms(), sourceSelectors);
        return new ReservedBindings(stepIds, sourceSelectors, Set.of());
    }

    private static void collectUnionTableSelectors(List<PipelineDraft.Transform> transforms, Set<String> names) {
        for (var transform : transforms) {
            if (TRANSFORM_UNION.equals(transform.type()) && transform.fields().get("from") instanceof List<?> refs) {
                addUnionTableRefs(refs, names);
            }
        }
    }

    private static void addUnionTableRefs(List<?> refs, Set<String> names) {
        for (Object ref : refs) {
            if (ref instanceof String text && !text.startsWith(".")) {
                int dot = text.indexOf('.');
                if (dot >= 0) {
                    addSelectorToken(text.substring(dot + 1), names);
                }
            }
        }
    }

    private static void addPreTransformStepIds(WizardInput input, Set<String> reserved) {
        int index = 0;
        for (var transform : input.transforms()) {
            int stepIndex = ++index;
            if (!isNoOpMap(transform)) {
                reserved.add(preTransformStepId(input.id(), stepIndex, transform.id()));
            }
        }
    }

    private static String preTransformStepId(String owner, int stepIndex, String transformId) {
        return stepIndex == 1 ? owner + "__pre" : owner + "__pre__" + stepIndex + "__" + transformId;
    }

    private record StoredBindingFailure(String nodeId, String sourceId, Set<String> candidateBindings,
            String message) {}

    private record ResolvedBindings(Map<String, SourceRef> bindings, Map<String, StoredBindingFailure> failures) {
        SourceRef bindingFor(String nodeId) {
            StoredBindingFailure failure = failures.get(nodeId);
            if (failure != null) {
                throw new StoredBindingConflictException(failure.message());
            }
            return bindings.get(nodeId);
        }
    }

    private static final class StoredBindingIssues {
        private final boolean defer;
        private final Map<String, StoredBindingFailure> failures = new LinkedHashMap<>();

        private StoredBindingIssues(boolean defer) {
            this.defer = defer;
        }

        void report(String nodeId, String sourceId, List<String> bindings, String message) {
            if (!defer) {
                throw new StoredBindingConflictException(message);
            }
            failures.putIfAbsent(nodeId, new StoredBindingFailure(nodeId, sourceId, Set.copyOf(bindings), message));
        }

        boolean hasFailure(String nodeId) {
            return failures.containsKey(nodeId);
        }

        Map<String, StoredBindingFailure> snapshot() {
            return Map.copyOf(failures);
        }
    }

    private static Map<String, SourceRef> sourceBindings(BindingRequest request) {
        return resolveSourceBindings(request, false).bindings();
    }

    private static ResolvedBindings resolveSourceBindings(BindingRequest request, boolean deferStoredErrors) {
        var nodes = request.nodes();
        var otherSources = request.otherSources();
        var configs = request.configs();
        var existingAliases = request.existingAliases();
        if (!nodes.keySet().containsAll(configs.keySet())) {
            throw new IllegalArgumentException("sourceNodeConfigs must reference input nodes");
        }
        Map<String, Long> uses = nodes.values().stream().collect(java.util.stream.Collectors.groupingBy(
                InputBinding::source, java.util.stream.Collectors.counting()));
        Set<String> occupied = collectOccupiedBindings(nodes, otherSources, configs, existingAliases, uses);
        // Generated and preserved aliases avoid pipeline step/view IDs so references never shadow them.
        occupied.addAll(request.reserved().stepIds());
        List<String> orderedNodeIds = nodes.keySet().stream().sorted().toList();
        var issues = new StoredBindingIssues(deferStoredErrors);
        Map<String, String> allocated = new HashMap<>(
                preserveStoredAliases(request, orderedNodeIds, uses, occupied, issues));
        preserveLegacyStartFromAliases(request, orderedNodeIds, uses, occupied, allocated, issues);
        // Newly generated aliases also avoid source table names and dotted table prefixes so they never hijack from:.
        occupied.addAll(request.reserved().sourceSelectors());
        for (String node : orderedNodeIds) {
            if (existingAliases.containsKey(node) || allocated.containsKey(node) || issues.hasFailure(node)) {
                continue;
            }
            var input = nodes.get(node);
            var config = configs.getOrDefault(node, Map.of());
            if (requiresSourceAlias(input, uses, otherSources, config)) {
                String alias = allocateSourceAlias(aliasParts(node, input), input,
                        occupied, request.reserved().explicitFromTokens());
                allocated.put(node, alias);
            }
        }
        Map<String, SourceRef> result = new LinkedHashMap<>();
        nodes.forEach((node, input) -> {
            if (issues.hasFailure(node)) {
                return;
            }
            String alias = existingAliases.getOrDefault(node, allocated.get(node));
            result.put(node, SourceRef.of(input.source(), input.srs(), configs.getOrDefault(node, Map.of()), alias));
        });
        return new ResolvedBindings(result, issues.snapshot());
    }

    private static Set<String> collectOccupiedBindings(Map<String, InputBinding> nodes, Set<String> otherSources,
            Map<String, Map<String, Object>> configs, Map<String, String> existingAliases, Map<String, Long> uses) {
        Set<String> occupied = new HashSet<>(otherSources);
        nodes.forEach((node, input) -> {
            if (!existingAliases.containsKey(node)
                    && !requiresSourceAlias(input, uses, otherSources, configs.getOrDefault(node, Map.of()))) {
                occupied.add(input.source());
            }
        });
        for (String alias : existingAliases.values()) {
            if (!occupied.add(alias)) {
                throw new IllegalArgumentException("duplicate source binding: " + alias);
            }
        }
        nodes.values().forEach(input -> occupied.add(input.source()));
        return occupied;
    }

    private static Map<String, String> preserveStoredAliases(BindingRequest request, List<String> orderedNodeIds,
            Map<String, Long> uses, Set<String> occupied, StoredBindingIssues issues) {
        if (request.existing() == null) {
            return Map.of();
        }
        Map<String, String> preserved = new LinkedHashMap<>();
        for (String node : orderedNodeIds) {
            var input = request.nodes().get(node);
            var config = request.configs().getOrDefault(node, Map.of());
            if (!request.existingAliases().containsKey(node)
                    && requiresSourceAlias(input, uses, request.otherSources(), config)) {
                preserveOneStoredAlias(node, input, request, occupied, preserved, issues);
            }
        }
        return preserved;
    }

    private static void preserveOneStoredAlias(String node, InputBinding input, BindingRequest request,
            Set<String> occupied, Map<String, String> preserved, StoredBindingIssues issues) {
        List<String> available = storedMatches(node, input, request, occupied);
        if (available.size() == 1) {
            String chosen = available.getFirst();
            occupied.add(chosen);
            preserved.put(node, chosen);
            return;
        }
        if (available.size() > 1) {
            issues.report(node, input.source(), available,
                    AMBIGUOUS_STORED_BINDING_PREFIX + node + ": " + String.join(", ", available));
            return;
        }
        List<String> conflicts = storedMatches(node, input, request, null);
        if (!conflicts.isEmpty()) {
            issues.report(node, input.source(), conflicts, STORED_BINDING_CONFLICT_PREFIX + conflicts.getFirst());
        }
    }

    private static void preserveLegacyStartFromAliases(BindingRequest request, List<String> orderedNodeIds,
            Map<String, Long> uses, Set<String> occupied, Map<String, String> allocated, StoredBindingIssues issues) {
        if (request.startFromBindings().isEmpty()) {
            return;
        }
        for (String node : orderedNodeIds) {
            if (allocated.containsKey(node) || request.existingAliases().containsKey(node) || issues.hasFailure(node)) {
                continue;
            }
            var input = request.nodes().get(node);
            var config = request.configs().getOrDefault(node, Map.of());
            if (requiresSourceAlias(input, uses, request.otherSources(), config)) {
                String legacy = legacyStartFromAliasFor(node, input, request, occupied, issues);
                if (legacy != null) {
                    occupied.add(legacy);
                    allocated.put(node, legacy);
                }
            }
        }
    }

    private static String legacyStartFromAliasFor(String node, InputBinding input, BindingRequest request,
            Set<String> occupied, StoredBindingIssues issues) {
        String legacyPrefix = legacyAliasPrefix(node);
        List<String> available = new ArrayList<>();
        List<String> conflicting = new ArrayList<>();
        for (String binding : request.startFromBindings()) {
            if (!isLegacyGeneratedAlias(binding, legacyPrefix)) {
                continue;
            }
            if (isStoredAliasAvailable(binding, input, occupied, request.reserved())) {
                available.add(binding);
            } else {
                conflicting.add(binding);
            }
        }
        if (available.size() == 1) {
            return available.getFirst();
        }
        if (available.size() > 1) {
            issues.report(node, input.source(), available,
                    AMBIGUOUS_STORED_BINDING_PREFIX + node + ": " + String.join(", ", available));
            return null;
        }
        if (!conflicting.isEmpty()) {
            issues.report(node, input.source(), conflicting, STORED_BINDING_CONFLICT_PREFIX + conflicting.getFirst());
        }
        return null;
    }

    private static List<String> storedMatches(String node, InputBinding input, BindingRequest request,
            Set<String> occupied) {
        String legacyPrefix = legacyAliasPrefix(node);
        String fingerprint = nodeFingerprint(node);
        List<String> matches = new ArrayList<>();
        for (SourceRef ref : request.existing().sources()) {
            if (!matchesStoredSource(ref, input, occupied, request.reserved())) {
                continue;
            }
            if (isLegacyGeneratedAlias(ref.alias(), legacyPrefix)
                    || isStoredReadableAlias(ref.alias(), fingerprint)) {
                matches.add(ref.alias());
            }
        }
        return matches;
    }

    private static boolean matchesStoredSource(SourceRef ref, InputBinding input, Set<String> occupied,
            ReservedBindings reserved) {
        return input.source().equals(ref.id())
                && ref.alias() != null
                && (!ref.nodeConfig().isEmpty() || input.srs() != null && ref instanceof SourceRef.Spec spec && spec.srs() != null)
                && (occupied == null || isStoredAliasAvailable(ref.alias(), input, occupied, reserved));
    }

    private static boolean isStoredAliasAvailable(String stored, InputBinding input, Set<String> occupied,
            ReservedBindings reserved) {
        return !occupied.contains(stored)
                && !reserved.sourceSelectors().contains(stored)
                && !isBlockedByExplicitFrom(stored, input, reserved.explicitFromTokens());
    }

    private static String legacyAliasPrefix(String nodeId) {
        return GENERATED_ALIAS_FALLBACK + "_" + io.tapstate.core.model.canonical.CanonicalHash.ofText(nodeId);
    }

    private static boolean isStoredReadableAlias(String alias, String fingerprint) {
        if (alias.isEmpty() || !isAsciiLetter(alias.charAt(0))) {
            return false;
        }
        String marker = "_" + fingerprint;
        if (alias.endsWith(marker)) {
            return alias.length() > marker.length();
        }
        int underscore = alias.lastIndexOf('_');
        if (underscore <= marker.length() || underscore == alias.length() - 1) {
            return false;
        }
        int suffix = parseCollisionSuffix(alias.substring(underscore + 1));
        return suffix >= 2 && alias.regionMatches(underscore - marker.length(), marker, 0, marker.length());
    }

    private static int parseCollisionSuffix(String text) {
        if (text.length() > 9 || text.startsWith("0")) {
            return -1;
        }
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch < '0' || ch > '9') {
                return -1;
            }
        }
        return Integer.parseInt(text);
    }

    private static boolean isLegacyGeneratedAlias(String alias, String prefix) {
        if (!alias.startsWith(prefix)) {
            return false;
        }
        for (int i = prefix.length(); i < alias.length(); i++) {
            if (alias.charAt(i) != '_') {
                return false;
            }
        }
        return true;
    }

    private static void addSelectorToken(String token, Set<String> reserved) {
        if (token == null || token.isBlank() || isRegexReference(token)) {
            return;
        }
        reserved.add(token);
        if (!token.startsWith(".")) {
            int dot = token.indexOf('.');
            if (dot >= 0) {
                reserved.add(token.substring(0, dot));
            }
        }
    }

    private record AliasParts(String stem, String fingerprint) {
        String base() {
            return stem + "_" + fingerprint;
        }

        String suffixed(int suffix) {
            String tail = "_" + fingerprint + "_" + suffix;
            int stemLimit = Math.min(stem.length(), MAX_GENERATED_ALIAS_LENGTH - tail.length());
            return trimTrailingUnderscores(stem.substring(0, stemLimit)) + tail;
        }
    }

    private static AliasParts aliasParts(String nodeId, InputBinding input) {
        String sourceSlug = sanitizeAliasPart(input.source());
        String tableSlug = sanitizeAliasPart(input.table());
        return new AliasParts(aliasStem(sourceSlug, tableSlug), nodeFingerprint(nodeId));
    }

    private static String aliasStem(String sourceSlug, String tableSlug) {
        if (sourceSlug.isEmpty() && tableSlug.isEmpty()) {
            return GENERATED_ALIAS_FALLBACK;
        }
        String left = sourceSlug.isEmpty() ? GENERATED_ALIAS_FALLBACK : sourceSlug;
        String prefix = isAsciiLetter(left.charAt(0)) ? "" : GENERATED_ALIAS_FALLBACK + "_";
        int stemBudget = MAX_GENERATED_ALIAS_LENGTH - prefix.length() - 1 - NODE_FINGERPRINT_LENGTH;
        if (tableSlug.isEmpty()) {
            return prefix + trimTrailingUnderscores(left.substring(0, Math.min(left.length(), stemBudget)));
        }
        int pairBudget = stemBudget - 1;
        int leftLimit = Math.min(left.length(), pairBudget - Math.min(tableSlug.length(), pairBudget / 2));
        int rightLimit = Math.min(tableSlug.length(), pairBudget - leftLimit);
        String leftPart = trimTrailingUnderscores(left.substring(0, leftLimit));
        String rightPart = trimTrailingUnderscores(tableSlug.substring(0, rightLimit));
        return prefix + leftPart + "_" + rightPart;
    }

    private static String allocateSourceAlias(AliasParts parts, InputBinding input, Set<String> occupied,
            Set<String> explicitFromTokens) {
        String base = parts.base();
        if (!isBlockedByExplicitFrom(base, input, explicitFromTokens) && occupied.add(base)) {
            return base;
        }
        int suffix = 2;
        String candidate = parts.suffixed(suffix);
        while (isBlockedByExplicitFrom(candidate, input, explicitFromTokens) || !occupied.add(candidate)) {
            candidate = parts.suffixed(++suffix);
        }
        return candidate;
    }

    private static boolean isBlockedByExplicitFrom(String candidate, InputBinding input,
            Set<String> explicitFromTokens) {
        for (String token : explicitFromTokens) {
            if (candidate.equals(token)) {
                return true;
            }
            if (!token.startsWith(".")) {
                int dot = token.indexOf('.');
                if (dot >= 0 && candidate.equals(token.substring(0, dot))
                        && !input.selectsTable(token.substring(dot + 1))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static String sanitizeAliasPart(String raw) {
        if (raw == null || raw.isBlank()) {
            return "";
        }
        StringBuilder out = new StringBuilder(raw.length());
        boolean separatorPending = false;
        for (int i = 0; i < raw.length(); i++) {
            char ch = raw.charAt(i);
            if (isAsciiAlphanumeric(ch)) {
                if (separatorPending && !out.isEmpty()) {
                    out.append('_');
                }
                out.append(Character.toLowerCase(ch));
                separatorPending = false;
            } else {
                separatorPending = true;
            }
        }
        return out.toString();
    }

    private static String trimTrailingUnderscores(String value) {
        int end = value.length();
        while (end > 0 && value.charAt(end - 1) == '_') {
            end--;
        }
        return value.substring(0, end);
    }

    private static String nodeFingerprint(String nodeId) {
        return io.tapstate.core.model.canonical.CanonicalHash.ofText(nodeId)
                .substring(0, NODE_FINGERPRINT_LENGTH);
    }

    private static boolean isAsciiLetter(char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
    }

    private static boolean isAsciiAlphanumeric(char ch) {
        return isAsciiLetter(ch) || (ch >= '0' && ch <= '9');
    }

    private static boolean requiresSourceAlias(InputBinding input, Map<String, Long> uses, Set<String> otherSources,
            Map<String, Object> config) {
        return (input.srs() != null || !config.isEmpty())
                && (uses.get(input.source()) > 1 || otherSources.contains(input.source()));
    }

    private static List<SourceRef> sourceRefs(Map<String, SourceRef> bindings, Set<String> otherSources) {
        Map<String, SourceRef> refs = new LinkedHashMap<>();
        bindings.values().forEach(ref -> refs.putIfAbsent(ref.binding(), ref));
        otherSources.forEach(id -> refs.putIfAbsent(id, SourceRef.bare(id)));
        return List.copyOf(refs.values());
    }

    private static void addUnionSources(List<PipelineDraft.Transform> transforms, Set<String> sourceIds,
            String transformPathPrefix) {
        for (int index = 0; index < transforms.size(); index++) {
            PipelineDraft.Transform transform = transforms.get(index);
            if (TRANSFORM_UNION.equals(transform.type())) {
                wizardUnionInputs(transform.fields(), transformPathPrefix + "[" + index + "]")
                        .forEach(input -> sourceIds.add(input.substring(0, input.indexOf('.'))));
            }
        }
    }

    private static List<String> wizardUnionInputs(Map<String, Object> fields, String transformPath) {
        String path = transformPath + ".config.union.from";
        Object rawInputs = fields.get("from");
        if (!(rawInputs instanceof List<?> values) || values.isEmpty()) {
            throw new WizardFailure("wizard union requires at least one additional input",
                    path, "union-empty-inputs", "wizard union requires at least one additional input");
        }
        Set<String> unique = new LinkedHashSet<>();
        for (Object value : values) {
            if (!(value instanceof String input) || !input.equals(input.trim())) {
                throw new WizardFailure(UNION_INVALID_REFERENCE_MESSAGE,
                        path, "union-invalid-reference", UNION_INVALID_REFERENCE_MESSAGE);
            }
            int separator = input.indexOf('.');
            if (separator < 1 || separator == input.length() - 1
                    || input.substring(0, separator).isBlank() || input.substring(separator + 1).isBlank()) {
                throw new WizardFailure(UNION_INVALID_REFERENCE_MESSAGE,
                        path, "union-invalid-reference", UNION_INVALID_REFERENCE_MESSAGE);
            }
            if (!unique.add(input)) {
                throw new WizardFailure("wizard union inputs must be unique",
                        path, "union-duplicate-input", "wizard union inputs must be unique");
            }
        }
        return List.copyOf(unique);
    }

    private static TransformBody wizardTransformBody(PipelineDraft.Transform transform) {
        try {
            return PipelineRepresentation.body(transform.type(), transform.fields(),
                    "wizard.transform.fields");
        } catch (TapstateException error) {
            Object reason = error.args().get(FIELD_REASON);
            throw new IllegalArgumentException(reason instanceof String text
                    ? text : "invalid wizard " + transform.type() + " transform", error);
        }
    }

    private static TransformBody.MapProjection wizardMapProjection(PipelineDraft.Transform transform,
            String transformPath) {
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
                    throw new WizardFailure("computed map expression must be non-blank: " + name,
                            transformPath + ".config.map.fields", "missing-computed-map-expr",
                            "computed map rule requires a non-blank expression");
                }
            });
            return projection;
        } catch (TapstateException error) {
            Object reason = error.args().get(FIELD_REASON);
            throw new IllegalArgumentException(reason instanceof String text
                    ? text : "invalid wizard map transform", error);
        }
    }

    private static String requiredTransformText(Map<String, Object> fields, String name,
            String path, String reasonId, String safeReason) {
        Object value = fields.get(name);
        if (!(value instanceof String string) || string.isBlank()) {
            throw new WizardFailure("transform field must be non-blank: " + name, path, reasonId, safeReason);
        }
        return string;
    }

    private static String requiredWizardText(String value, String name,
            String path, String reasonId, String safeReason) {
        if (value == null || value.isBlank()) {
            throw new WizardFailure("wizard field must be non-blank: " + name, path, reasonId, safeReason);
        }
        return value;
    }

    private static String requiredText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("wizard field must be non-blank: " + name);
        }
        return value;
    }

    private record GraphInputs(Map<String, PipelineDraft.Node> nodes, Map<String, List<String>> inputs,
            Map<String, SourceRef> bindings, Map<String, String> aliasesBySource, Map<String, String> stepNodes,
            Map<String, StoredBindingFailure> bindingFailures) {}

    public static String graphModelDiagnostic(PipelineDraft draft) {
        return draft.graph() != null && graphSizeError(draft.graph()) != null ? "draft-graph-too-large" : null;
    }

    private static String graphSizeError(PipelineDraft.Graph graph) {
        if (graph.nodes().size() > MAX_GRAPH_NODES) return "graph exceeds the maximum node count of " + MAX_GRAPH_NODES;
        if (graph.edges().size() > MAX_GRAPH_EDGES) return "graph exceeds the maximum edge count of " + MAX_GRAPH_EDGES;
        return null;
    }

    private static GraphInputs graphInputs(PipelineDraft draft, boolean requireCompleteEdges,
            PipelineResource existing) {
        return graphInputs(draft, Objects.requireNonNull(draft.graph(), "graph payload"), requireCompleteEdges, existing);
    }

    static Map<String, SourceRef> graphSourceBindings(PipelineDraft draft, PipelineDraft.Graph graph, PipelineResource existing) {
        var inputs = graphInputs(draft, graph, false, existing);
        return inputs.bindingFailures().isEmpty() ? inputs.bindings() : Map.of();
    }

    private static GraphInputs graphInputs(PipelineDraft draft, PipelineDraft.Graph graph,
            boolean requireCompleteEdges, PipelineResource existing) {
        String error = graphSizeError(graph);
        if (error != null) throw new IllegalArgumentException(error);
        Map<String, InputBinding> inputSources = new LinkedHashMap<>();
        Map<String, String> existingAliases = new LinkedHashMap<>();
        Map<String, PipelineDraft.Node> nodes = new LinkedHashMap<>();
        Set<String> stepIds = new HashSet<>();
        Set<String> sourceSelectors = new HashSet<>();
        Set<String> explicitFromTokens = new HashSet<>();
        for (PipelineDraft.Node node : graph.nodes()) {
            if (nodes.put(node.id(), node) != null) {
                throw new IllegalArgumentException("duplicate graph node: " + node.id());
            }
            if (FIELD_SOURCE.equals(node.type()) && node.sourceId() != null && !node.sourceId().isBlank()) {
                InputBinding binding = graphInputBinding(node);
                binding.literalTables().forEach(table -> addSelectorToken(table, sourceSelectors));
                inputSources.put(node.id(), binding);
                String alias = optionalText(node.metadata(), "sourceAlias");
                if (alias != null) existingAliases.put(node.id(), alias);
            } else if (isGraphTransform(node)) {
                stepIds.add(graphStepId(node));
                addGraphFromTokens(node.config().get("from"), explicitFromTokens);
            } else if ("view".equals(node.type())) {
                stepIds.add(graphViewId(node));
            }
        }
        var resolved = resolveSourceBindings(new BindingRequest(inputSources, Set.of(), graph.sourceNodeConfigs(),
                existingAliases, new ReservedBindings(stepIds, sourceSelectors, explicitFromTokens),
                sourceStartFromBindings(draft), existing), !requireCompleteEdges);
        return indexGraphInputs(graph, requireCompleteEdges, nodes, resolved);
    }

    private static InputBinding graphInputBinding(PipelineDraft.Node node) {
        Set<String> literals = new LinkedHashSet<>();
        List<Pattern> regexes = new ArrayList<>();
        for (var selection : sourceEvidenceSelections(node)) {
            addTableSelection(selection.table(), selection.regex(), literals, regexes);
        }
        Boolean srs = node.metadata().get("sourceSrs") instanceof Boolean mode ? mode : null;
        return new InputBinding(node.sourceId(), graphSourceTableHint(node), Set.copyOf(literals), List.copyOf(regexes), srs);
    }

    private static void addTableSelection(String table, boolean regex, Set<String> literals, List<Pattern> regexes) {
        if (!regex) {
            literals.add(table);
            return;
        }
        try {
            regexes.add(Pattern.compile(SourceTableSelection.scopedTablePattern(table)));
        } catch (java.util.regex.PatternSyntaxException ignored) {
            // Invalid regex syntax is diagnosed when compiling the source reference.
        }
    }

    private static void addLiteralTable(String token, Set<String> literals) {
        if (token != null && !token.isBlank() && !isRegexReference(token)) {
            literals.add(token);
        }
    }

    private static void addGraphFromTokens(Object configured, Set<String> tokens) {
        if (configured instanceof String ref) {
            addLiteralTable(ref, tokens);
        } else if (configured instanceof List<?> values) {
            addStringTokens(values, tokens);
        } else if (configured instanceof Map<?, ?> aliases) {
            addStringTokens(aliases.values(), tokens);
        }
    }

    private static void addStringTokens(Iterable<?> values, Set<String> tokens) {
        for (Object value : values) {
            if (value instanceof String ref) {
                addLiteralTable(ref, tokens);
            }
        }
    }

    private static String graphSourceTableHint(PipelineDraft.Node node) {
        Object configured = node.config().get(FIELD_TABLES);
        if (configured instanceof List<?> values && !values.isEmpty()) {
            if (values.size() > 1) {
                return null;
            }
            Object single = values.getFirst();
            if (single instanceof String table && !table.isBlank()) {
                return table;
            }
            if (single instanceof Map<?, ?> tableValue) {
                return mapText(tableValue, FIELD_TABLE);
            }
            return null;
        }
        return node.table();
    }

    private static GraphInputs indexGraphInputs(PipelineDraft.Graph graph, boolean requireCompleteEdges,
            Map<String, PipelineDraft.Node> nodes, ResolvedBindings resolved) {
        var bindings = resolved.bindings();
        Map<String, List<String>> inputs = new LinkedHashMap<>();
        for (PipelineDraft.Edge edge : graph.edges()) {
            if (requireCompleteEdges && (!nodes.containsKey(edge.source()) || !nodes.containsKey(edge.target()))) {
                throw new IllegalArgumentException("graph edge references an unknown node: " + edge.id());
            }
            inputs.computeIfAbsent(edge.target(), ignored -> new ArrayList<>()).add(edge.source());
        }
        // Canvas edges disambiguate repeated inputs. An explicit physical Source ID can also
        // stand alone when it has exactly one binding and does not name another graph input.
        var aliases = new HashMap<String, String>();
        var reserved = new HashSet<String>();
        for (var ref : bindings.values()) {
            reserved.add(ref.binding());
            String prior = aliases.putIfAbsent(ref.id(), ref.binding());
            if (prior != null && !prior.equals(ref.binding())) reserved.add(ref.id());
        }
        var stepNodes = new HashMap<String, String>();
        for (var node : nodes.values()) {
            if (isGraphTransform(node)) stepNodes.put(graphStepId(node), node.id());
        }
        aliases.keySet().removeAll(reserved);
        aliases.keySet().removeAll(stepNodes.keySet());
        return new GraphInputs(nodes, inputs, bindings, aliases, stepNodes, resolved.failures());
    }

    /** Node IDs accepted by the authoring model query. A Wizard target has a field selector once it names a table. */
    public static Set<String> modelNodeIds(PipelineDraft draft) {
        var ids = new LinkedHashSet<String>();
        if (draft.mode() == PipelineDraft.Mode.DAG) {
            draft.graph().nodes().forEach(node -> ids.add(node.id()));
        } else {
            var wizard = draft.wizard();
            if (wizard.root() != null) ids.add(wizard.root().id());
            wizard.related().forEach(child -> ids.add(child.id()));
            String target = wizardModelTarget(wizard);
            if (target != null) ids.add(target);
        }
        return java.util.Collections.unmodifiableSet(ids);
    }

    public static String wizardModelTarget(PipelineDraft.Wizard wizard) {
        var output = wizard.output();
        return output == null || firstText(output.config(), FIELD_TABLE, FIELD_DESTINATION_TABLE) == null
                ? null : wizardSyncId(output.config());
    }

    /** A routed source that declares a physical table literally or can discover it through a pattern. */
    public record ModelQualificationSource(SourceRef source, boolean confirmed) {}

    /** Physical spellings can be reserved outside a scoped model's executable inputs. */
    public record PhysicalReservations(Set<String> known, Set<String> sources,
            Map<String, List<ModelQualificationSource>> candidates) {
        private static final PhysicalReservations NONE = new PhysicalReservations(Set.of(), Set.of(), Map.of());

        public Set<String> resolve(java.util.function.Function<String, SourceResource> lookup,
                java.util.function.BiPredicate<SourceRef, String> exposed) {
            return resolve(lookup, exposed, ignored -> true);
        }

        public Set<String> resolve(java.util.function.Function<String, SourceResource> lookup,
                java.util.function.BiPredicate<SourceRef, String> exposed, java.util.function.Predicate<String> relevant) {
            var physical = new LinkedHashSet<>(known);
            for (String id : sources) {
                SourceResource source = lookup.apply(id);
                if (source == null || source.tables() == null) continue;
                for (var selector : source.tables()) {
                    if (selector instanceof TableRef.Literal literal && literal.name().contains(".")) physical.add(literal.name());
                    if (selector instanceof TableRef.Spec spec && spec.name().contains(".")) physical.add(spec.name());
                }
            }
            candidates.forEach((name, potential) -> {
                if (relevant.test(name) && !physical.contains(name) && potential.stream().anyMatch(candidate ->
                        candidate.confirmed() || exposed.test(candidate.source(), name))) physical.add(name);
            });
            return physical;
        }
    }

    private static PhysicalReservations physicalReservations(GraphInputs graph, Map<String, Step.Inline> steps,
            RenameSpec rename) {
        return physicalReservations(graph, steps, rename, Map.of());
    }

    private static PhysicalReservations physicalReservations(GraphInputs graph, Map<String, Step.Inline> steps,
            RenameSpec rename, Map<String, Set<String>> capturedScope) {
        if (rename == null || rename.map() == null || rename.map().keySet().stream().noneMatch(key -> key.contains(".")))
            return PhysicalReservations.NONE;
        var known = graphPhysicalTables(graph, steps, true);
        var candidates = new LinkedHashMap<String, List<ModelQualificationSource>>();
        for (String name : rename.map().keySet()) {
            if (name.contains(".") && !known.contains(name)) {
                candidates.put(name, graphFactSources(name, graph.nodes(), graph.inputs(), graph.bindings(), steps, capturedScope));
            }
        }
        var ids = graph.bindings().values().stream().map(SourceRef::id).collect(java.util.stream.Collectors.toSet());
        return new PhysicalReservations(Set.copyOf(known), Set.copyOf(ids), Map.copyOf(candidates));
    }

    /** A selected node's logical output references and optional destination table mapping. */
    public record ModelBranch(PipelineResource pipeline, List<FromRef> outputs, RenameSpec rename, boolean producer,
            Set<String> qualifiedTables, Map<String, List<ModelQualificationSource>> qualificationSources,
            PhysicalReservations reservations, String legacyTable) {
        public ModelBranch(PipelineResource pipeline, List<FromRef> outputs, RenameSpec rename, boolean producer,
                Set<String> qualifiedTables, Map<String, List<ModelQualificationSource>> qualificationSources,
                PhysicalReservations reservations) {
            this(pipeline, outputs, rename, producer, qualifiedTables, qualificationSources, reservations, null);
        }

        public ModelBranch(PipelineResource pipeline, List<FromRef> outputs, RenameSpec rename, boolean producer,
                Set<String> qualifiedTables, Map<String, List<ModelQualificationSource>> qualificationSources) {
            this(pipeline, outputs, rename, producer, qualifiedTables, qualificationSources, PhysicalReservations.NONE);
        }

        public ModelBranch(PipelineResource pipeline, List<FromRef> outputs, RenameSpec rename) {
            this(pipeline, outputs, rename, false);
        }

        public ModelBranch(PipelineResource pipeline, List<FromRef> outputs, RenameSpec rename, boolean producer) {
            this(pipeline, outputs, rename, producer, Set.of());
        }

        public ModelBranch(PipelineResource pipeline, List<FromRef> outputs, RenameSpec rename, boolean producer,
                Set<String> qualifiedTables) {
            this(pipeline, outputs, rename, producer, qualifiedTables, Map.of());
        }

        public ModelBranch {
            outputs = List.copyOf(outputs);
            qualifiedTables = Set.copyOf(qualifiedTables);
            var copied = new LinkedHashMap<String, List<ModelQualificationSource>>();
            qualificationSources.forEach((table, sources) -> copied.put(table, List.copyOf(sources)));
            qualificationSources = Map.copyOf(copied);
        }
    }

    /** Compile the selected DAG inputs without opening a target or requiring an unrelated branch to be runnable. */
    public ModelBranch compileGraphModelBranch(PipelineDraft draft, String nodeId) {
        return prepareGraphModelBranches(draft).apply(nodeId);
    }

    public ModelBranch compileGraphModelBranch(PipelineDraft draft, String nodeId, PipelineResource existing) {
        return prepareGraphModelBranches(draft, existing).apply(nodeId);
    }

    public java.util.function.Function<String, ModelBranch> prepareGraphModelBranches(PipelineDraft draft) {
        return prepareGraphModelBranches(draft, null);
    }

    public java.util.function.Function<String, ModelBranch> prepareGraphModelBranches(PipelineDraft draft,
            PipelineResource existing) {
        var graph = graphInputs(draft, false, existing);
        return nodeId -> compileGraphModelBranch(draft, graph, nodeId);
    }

    private ModelBranch compileGraphModelBranch(PipelineDraft draft, GraphInputs graph, String nodeId) {
        var selected = graph.nodes().get(nodeId);
        if (selected == null) throw new IllegalArgumentException("unknown graph node: " + nodeId);
        var steps = new LinkedHashMap<String, Step.Inline>();
        var outputs = new LinkedHashMap<String, List<String>>();
        var refs = graphOutputs(nodeId, graph, outputs, new HashSet<>(), steps);
        if (refs.isEmpty()) throw new IllegalArgumentException("node requires an input: " + nodeId);
        validateOutputAssemblySelections(nodeId, graph, steps, new HashSet<>());
        var active = modelBindings(graph, outputs.keySet(), steps);
        var rename = NODE_TYPE_TARGET.equals(selected.type()) && modelJoinsResolvable(steps)
                ? graphTargetNames(selected, graph, steps).rename() : null;
        var pipeline = new PipelineResource(draft.pipelineId(), metadata(draft), sourceRefs(active, Set.of()),
                List.copyOf(steps.values()), null, null, null, Map.of());
        return new ModelBranch(pipeline, refs.stream().map(PipelineDraftCompiler::graphFromRef).toList(), rename,
                !FIELD_SOURCE.equals(selected.type()) && !NODE_TYPE_TARGET.equals(selected.type()),
                qualifiedModelTables(graph, steps), modelQualificationSources(graph, steps),
                physicalReservations(graph, steps, rename),
                legacySingleTarget(selected) && !wholeNestBindings(selected, graph, steps).isEmpty() ? selected.table() : null);
    }

    private static FromRef modelJoinFact(FromClause.Aliases aliases, String sql) {
        try {
            return aliases.aliases().get(SqlFrontEnd.factSource(sql).name());
        } catch (io.tapstate.core.sql.SqlFrontEndException invalid) {
            // The model resolver retains the registered SQL diagnostic and parser cause.
            return null;
        }
    }

    private static boolean modelJoinsResolvable(Map<String, Step.Inline> steps) {
        return steps.values().stream().noneMatch(step -> step.body() instanceof TransformBody.Join join
                && step.from() instanceof FromClause.Aliases aliases && modelJoinFact(aliases, join.sql()) == null);
    }

    private static Map<String, List<ModelQualificationSource>> modelQualificationSources(GraphInputs graph,
            Map<String, Step.Inline> steps) {
        var result = new LinkedHashMap<String, List<ModelQualificationSource>>();
        for (var step : steps.values()) {
            if (!(step.body() instanceof TransformBody.Join join)
                    || !(step.from() instanceof FromClause.Aliases aliases)) continue;
            var fact = modelJoinFact(aliases, join.sql());
            if (!(fact instanceof FromRef.Literal literal)) continue;
            for (var entry : graph.bindings().entrySet()) {
                var selected = sourceSelectionForRef(graph.nodes().get(entry.getKey()), entry.getValue(), fact,
                        graph.nodes(), graph.bindings(), steps);
                if (selected != null) result.put(selected.renameKey(), graphFactSources(selected.renameKey(),
                        graph.nodes(), graph.inputs(), graph.bindings(), steps));
            }
        }
        return result;
    }

    private static Set<String> qualifiedModelTables(GraphInputs graph, Map<String, Step.Inline> steps) {
        Set<String> tables = new LinkedHashSet<>();
        for (var step : steps.values()) {
            if (!(step.body() instanceof TransformBody.Join join)
                    || !(step.from() instanceof FromClause.Aliases aliases)) continue;
            var fact = modelJoinFact(aliases, join.sql());
            if (!(fact instanceof FromRef.Literal literal)) continue;
            for (var entry : graph.bindings().entrySet()) {
                var selected = sourceSelectionForRef(graph.nodes().get(entry.getKey()), entry.getValue(), fact, graph.nodes(), graph.bindings(), steps);
                if (selected != null && qualifiedGraphFact(literal, selected.renameKey(), graph.nodes(),
                        graph.inputs(), graph.bindings(), steps)) tables.add(selected.renameKey());
            }
        }
        return Set.copyOf(tables);
    }

    private static Map<String, SourceRef> modelBindings(GraphInputs graph, Set<String> walked,
            Map<String, Step.Inline> steps) {
        var stepIds = new HashSet<String>();
        steps.values().forEach(step -> stepIds.add(step.id()));
        var referenced = new HashSet<String>();
        for (var entry : steps.entrySet()) {
            // Implicit edges were already walked. Only explicit inputs can reach other sources.
            if (!graph.nodes().get(entry.getKey()).config().containsKey("from")) continue;
            for (var input : graphReferences(entry.getValue().from())) {
                // Only discovery knows which bindings own a bare table or match a pattern.
                if (!(input instanceof FromRef.Literal literal)) {
                    checkBranchBindingFailures(graph, stepIds, referenced, true);
                    return selectedModelBindings(graph);
                }
                if (stepIds.contains(literal.ref())) continue;
                int dot = literal.ref().indexOf('.');
                if (dot <= 0) {
                    checkBranchBindingFailures(graph, stepIds, referenced, true);
                    return selectedModelBindings(graph);
                }
                referenced.add(literal.ref().substring(0, dot));
            }
        }
        checkBranchBindingFailures(graph, stepIds, referenced, false);
        var active = new LinkedHashMap<>(graph.bindings());
        active.entrySet().removeIf(entry -> !walked.contains(entry.getKey())
                && !referenced.contains(entry.getValue().binding()));
        return active;
    }

    private static Map<String, SourceRef> selectedModelBindings(GraphInputs graph) {
        var selected = new LinkedHashMap<>(graph.bindings());
        selected.entrySet().removeIf(entry -> sourceEvidenceSelections(graph.nodes().get(entry.getKey())).isEmpty());
        return selected;
    }

    private static void checkBranchBindingFailures(GraphInputs graph, Set<String> stepIds,
            Set<String> referenced, boolean allBindings) {
        for (var failure : graph.bindingFailures().values()) {
            if (allBindings || referenced.contains(failure.sourceId())
                    || failure.candidateBindings().stream()
                            .anyMatch(binding -> stepIds.contains(binding) || referenced.contains(binding))) {
                throw new StoredBindingConflictException(failure.message());
            }
        }
    }

    private PipelineResource compileGraph(PipelineDraft draft, PipelineResource existing) {
        var graph = draft.graph();
        var prepared = graphInputs(draft, true, existing);
        Map<String, Step.Inline> steps = new LinkedHashMap<>();
        Map<String, List<String>> outputs = new LinkedHashMap<>();
        Set<String> visiting = new HashSet<>();
        ViewBlock view = null;
        PipelineDraft.Node target = null;
        for (PipelineDraft.Node node : graph.nodes()) {
            if ("view".equals(node.type())) {
                if (view != null) {
                    throw new IllegalArgumentException("graph has more than one view node");
                }
                view = compileGraphView(node, graphOutputs(node.id(), prepared, outputs, visiting, steps));
            } else if (NODE_TYPE_TARGET.equals(node.type())) {
                if (target != null) {
                    throw new IllegalArgumentException("graph has more than one target node");
                }
                target = node;
                graphOutputs(node.id(), prepared, outputs, visiting, steps);
            } else {
                graphOutputs(node.id(), prepared, outputs, visiting, steps);
            }
        }
        for (var node : prepared.nodes().values()) {
            if ("view".equals(node.type()) || NODE_TYPE_TARGET.equals(node.type()))
                validateOutputAssemblySelections(node.id(), prepared, steps, new HashSet<>());
        }
        // A later view or transform can qualify the fact stream of a Join feeding this target.
        ServeBlock serve = target == null ? null : compileGraphServe(graph, target, prepared, outputs.get(target.id()), steps);
        return new PipelineResource(draft.pipelineId(), metadata(draft),
                applySourceStartFrom(sourceRefs(prepared.bindings(), Set.of()), draft),
                List.copyOf(steps.values()), view, serve, compileSettings(draft), Map.of());
    }

    private static ViewBlock compileGraphView(PipelineDraft.Node node, List<String> refs) {
        if (refs.size() != 1) {
            throw new IllegalArgumentException("view node requires exactly one input: " + node.id());
        }
        String use = optionalText(node.config(), "use");
        String viewId = graphViewId(node);
        return use == null
                ? new ViewBlock.Inline(viewId, graphFromRef(refs.getFirst()),
                        optionalText(node.config(), "primaryKey", "primary_key"), null,
                        declaredWriteMode(node.config(), node.id()), onFullLoad(node.config(), node.id()))
                : new ViewBlock.Use(viewId, use, graphFromRef(refs.getFirst()));
    }

    private static ServeBlock compileGraphServe(PipelineDraft.Graph graph, PipelineDraft.Node node,
            GraphInputs prepared, List<String> refs, Map<String, Step.Inline> steps) {
        if (refs.isEmpty()) {
            throw new IllegalArgumentException("target node requires an input: " + node.id());
        }
        String targetSource = requiredNodeText(node.sourceId(), "target source", node.id());
        GraphTargetNames names;
        try {
            names = graphTargetNames(node, prepared, steps);
        } catch (TapstateException error) {
            if (error.code() != ControlError.MALFORMED_REQUEST
                    || !(error.args().get(FIELD_REASON) instanceof String reason) || !reason.startsWith("rename"))
                throw error;
            // Keep rule validation compatible while structural input failures retain their typed identity.
            throw new IllegalArgumentException("invalid target rename: " + reason, error);
        }
        String serveId = allocateServeId(graph, prepared.nodes().keySet(), node.id());
        return new ServeBlock.Inline(serveId,
                new FromClause.Flow(refs.stream().map(PipelineDraftCompiler::graphFromRef).toList()),
                List.of(syncTarget(node.id(), targetSource, writeMode(node.config(), node.id()), names.rename(),
                        node.config(), names.detachedTargets())),
                null, null);
    }

    private static String allocateServeId(PipelineDraft.Graph graph, Set<String> nodeIds, String targetNodeId) {
        Set<String> occupiedIds = new HashSet<>(nodeIds);
        for (PipelineDraft.Node candidate : graph.nodes()) {
            if ("view".equals(candidate.type())) {
                String viewId = optionalText(candidate.metadata(), "viewId");
                if (viewId != null) {
                    occupiedIds.add(viewId);
                }
            }
        }
        String serveId = targetNodeId + "__serve";
        while (occupiedIds.contains(serveId)) {
            serveId += "_";
        }
        return serveId;
    }

    private static Settings compileSettings(PipelineDraft draft) {
        PipelineDraft.Settings authored = draft.effectiveSettings();
        if (authored == null) {
            return null;
        }
        ReadMode readMode = authored.readMode();
        String startFrom = readMode == ReadMode.SNAPSHOT_ONLY ? null : authored.startFrom();
        if (readMode == null && startFrom == null) {
            return null;
        }
        return new Settings(null, null, null, null, readMode, startFrom);
    }

    private static List<SourceRef> applySourceStartFrom(List<SourceRef> refs, PipelineDraft draft) {
        PipelineDraft.Settings authored = draft.effectiveSettings();
        if (authored == null || authored.readMode() == ReadMode.SNAPSHOT_ONLY || authored.sourceStartFrom().isEmpty()) {
            return refs;
        }
        Map<String, String> byBinding = authored.sourceStartFrom();
        List<SourceRef> result = new ArrayList<>(refs.size());
        for (SourceRef ref : refs) {
            String override = byBinding.get(ref.binding());
            if (override != null) {
                Boolean srs = ref instanceof SourceRef.Spec spec ? spec.srs() : null;
                result.add(SourceRef.of(ref.id(), srs, ref.nodeConfig(), ref.alias(), override));
            } else {
                result.add(ref);
            }
        }
        return List.copyOf(result);
    }

    private record GraphTargetNames(RenameSpec rename, Set<String> detachedTargets) {}

    private static GraphTargetNames graphTargetNames(PipelineDraft.Node target, GraphInputs graph,
            Map<String, Step.Inline> steps) {
        return graphTargetNames(target, graph, steps, Map.of());
    }

    private static GraphTargetNames graphTargetNames(PipelineDraft.Node target, GraphInputs graph,
            Map<String, Step.Inline> steps, Map<String, Set<String>> capturedScope) {
        Map<String, String> tableMappings = graphTargetMappings(target);
        if (!target.config().containsKey("rename")) {
            return new GraphTargetNames(legacyTargetRename(target, tableMappings, graph, steps), Set.of());
        }
        Object retained = target.metadata().get("retainedTableNames");
        Object literals = target.metadata().get("retainedLiteralTables");
        Set<PublishedTable> outputs = graphOutputTables(target, graph, steps, capturedScope);
        Set<String> active = selectedOutputs(outputNames(outputs), tableMappings.keySet(), retained);
        // Keep provenance through publication. An absent sibling is not a map entry and can
        // only trigger validation if it is actually selected or discovered.
        List<String> physical = new ArrayList<>();
        if (literals instanceof List<?> hidden) {
            for (Object name : hidden) {
                if (!(name instanceof String table) || !table.contains(".") || !tableMappings.containsKey(table)) continue;
                if (!active.contains(table)) tableMappings.remove(table);
                else physical.add(table);
            }
        }
        var rename = PipelineRepresentation.graphRename(target.config().get("rename"), tableMappings);
        if (rename != null && !physical.isEmpty()) {
            rename = new RenameSpec(rename.map(), rename.caseMode(), rename.prefix(), rename.suffix(), rename.replace(),
                    physical.stream().distinct().sorted().toList());
        }
        Set<String> detached = retained instanceof List<?>
                ? detachedTargets(retained, active, rename, outputs, graphPhysicalTables(graph, steps, false)) : Set.of();
        return new GraphTargetNames(rename, detached);
    }

    /** Narrow only draft-retained keys. Explicit unknown overrides must still reach writer validation. */
    static PipelineResource resolveRetainedKeys(PipelineDraft draft, PipelineResource candidate,
            PipelineResource previous, java.util.function.Function<String, SourceResource> declarations,
            java.util.function.Function<String, java.util.Optional<Set<String>>> discovered) {
        return resolveRetainedKeys(draft, candidate, previous, declarations, discovered, false);
    }

    static PipelineResource resolveRetainedKeys(PipelineDraft draft, PipelineResource candidate,
            PipelineResource previous, java.util.function.Function<String, SourceResource> declarations,
            java.util.function.Function<String, java.util.Optional<Set<String>>> discovered, boolean availableOnly) {
        if (draft == null || draft.mode() != PipelineDraft.Mode.DAG
                || !(candidate.serve() instanceof ServeBlock.Inline serve)
                || serve.sync() == null || serve.sync().size() != 1) return candidate;
        var target = draft.graph().nodes().stream().filter(node -> NODE_TYPE_TARGET.equals(node.type()))
                .findFirst().orElse(null);
        if (target == null) return candidate;
        boolean hasNest = candidate.transforms() != null && candidate.transforms().stream().anyMatch(
                step -> step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest);
        if (!hasNest && !target.config().containsKey("rename")) return candidate;
        var retained = target.metadata().get("retainedTableNames") instanceof List<?> names ? names : List.of();
        boolean literals = target.metadata().get("retainedLiteralTables") instanceof List<?> names && !names.isEmpty();
        if (!hasNest && retained.isEmpty() && !literals) return candidate;
        var graph = graphInputs(draft, true, previous);
        var steps = new LinkedHashMap<String, Step.Inline>();
        if (candidate.transforms() != null) for (var step : candidate.transforms()) {
            if (step instanceof Step.Inline inline) {
                String node = graph.stepNodes().get(step.id());
                if (node != null) steps.put(node, inline);
            }
        }
        var roots = wholeNestBindings(target, graph, steps);
        boolean legacy = legacySingleTarget(target) && !roots.isEmpty();
        if (!roots.isEmpty()) candidate = qualifyDraftNestRoots(candidate, roots, graph, discovered, availableOnly);
        if (!legacy && (!target.config().containsKey("rename") || retained.isEmpty() && !literals)) return candidate;
        var sync = serve.sync().getFirst();
        var reservations = physicalReservations(graph, steps, sync.rename());
        boolean resolved = reservations != PhysicalReservations.NONE;
        var capturedScope = new LinkedHashMap<String, Set<String>>();
        var configuredNodes = graph.nodes();
        graph.bindings().forEach((node, binding) -> {
            if (legacy && !roots.contains(binding.binding())) return;
            if (legacy || !optionalSourceSelections(configuredNodes.get(node)).isEmpty())
                discovered.apply(binding.id()).ifPresent(names -> capturedScope.put(node, names));
        });
        if (legacy) {
            if (availableOnly && graph.bindings().entrySet().stream().anyMatch(entry ->
                    roots.contains(entry.getValue().binding()) && !capturedScope.containsKey(entry.getKey())))
                return candidate;
            // A whole-binding Nest reads the captured Source, even if its canvas hint is stale.
            var names = graphOutputTables(target, graph, steps, capturedScope);
            if (outputNames(names).size() != 1 || graph.bindings().entrySet().stream().anyMatch(entry ->
                    roots.contains(entry.getValue().binding()) && !capturedScope.containsKey(entry.getKey())))
                throw new TapstateException(ControlError.MALFORMED_REQUEST,
                        Map.of(FIELD_REASON, "target table requires exactly one upstream source table"), null);
            var selected = syncTarget(target.id(), sync.source(), sync.writeMode(), legacyRename(target, names),
                    target.config(), Set.of());
            return withSelectedSync(candidate, serve, selected);
        }
        resolved |= !capturedScope.isEmpty();
        if (!resolved && steps.values().stream().noneMatch(step -> step.body() instanceof TransformBody.Join)) return candidate;
        var outputs = graphOutputTables(target, graph, steps, capturedScope);
        for (var alternate : List.copyOf(outputs)) {
            if (!alternate.alternative()) continue;
            String table = alternate.name().substring(alternate.binding().length() + 1);
            var sources = graphFactSources(table, graph.nodes(), graph.inputs(), graph.bindings(), steps, capturedScope);
            int matches = 0;
            boolean unknown = false;
            for (var source : sources) {
                if (source.confirmed()) {
                    matches++;
                    continue;
                }
                var names = discovered.apply(source.source().id());
                if (names.isEmpty()) unknown = true;
                else if (names.get().contains(table)) matches++;
            }
            // Without conclusive evidence leave all candidates for normal match-field validation.
            if (unknown && matches < 2) continue;
            outputs.remove(matches > 1 ? new PublishedTable(alternate.binding(), table, OutputForm.PROVISIONAL) : alternate);
            resolved = true;
        }
        if (!resolved) return candidate;
        // Persist authored exceptions across rediscovery; only match keys describe the current resolved output.
        var rename = sync.rename();
        reservations = physicalReservations(graph, steps, rename, capturedScope);
        var unresolved = new HashSet<String>();
        var physical = reservations.resolve(declarations, (ref, name) -> {
            var names = discovered.apply(ref.id());
            if (names.isEmpty()) unresolved.add(ref.id());
            return names.map(values -> values.contains(name)).orElse(false);
        });
        var active = selectedOutputs(outputNames(outputs), graphTargetMappings(target).keySet(), retained);
        // Keep the original keys when discovery is unavailable so the normal proof cannot be skipped.
        var detached = unresolved.isEmpty() ? detachedTargets(retained, active, rename, outputs, physical) : Set.<String>of();
        var selected = syncTarget(target.id(), sync.source(), sync.writeMode(), rename, target.config(), detached);
        return withSelectedSync(candidate, serve, selected);
    }

    private static PipelineResource withSelectedSync(PipelineResource candidate, ServeBlock.Inline serve, SyncElement selected) {
        var narrowed = new ServeBlock.Inline(serve.id(), serve.from(), List.of(selected), serve.query(), serve.push());
        return new PipelineResource(candidate.id(), candidate.metadata(), candidate.sources(), candidate.transforms(),
                candidate.view(), narrowed, candidate.settings(), candidate.experimental());
    }

    private static Set<String> graphPhysicalTables(GraphInputs graph, Map<String, Step.Inline> steps,
            boolean resolving) {
        Set<String> physical = new LinkedHashSet<>();
        for (var nodeId : graph.bindings().keySet()) {
            // The initial compiler has only the canvas. Model and publication resolution
            // also read actual Source declarations and effective whole-binding routes.
            if (!resolving || usesCanvasSelection(nodeId, graph.nodes(), graph.inputs()))
                physical.addAll(graphInputBinding(graph.nodes().get(nodeId)).literalTables());
        }
        Set<String> bindings = graph.bindings().values().stream().map(SourceRef::binding)
                .collect(java.util.stream.Collectors.toSet());
        for (var step : steps.values()) {
            for (var input : graphReferences(step.from())) {
                if (!(input instanceof FromRef.Literal literal)) continue;
                int dot = literal.ref().indexOf('.');
                if (dot > 0 && bindings.contains(literal.ref().substring(0, dot)))
                    physical.add(literal.ref().substring(dot + 1));
            }
        }
        return physical;
    }

    /** A retained physical name can still be selected by a pattern after its literal row is removed. */
    private static Set<String> selectedOutputs(Set<String> selectors, Set<String> mapped, Object retained) {
        Set<String> active = new LinkedHashSet<>();
        List<Pattern> patterns = new ArrayList<>();
        for (String selector : selectors) {
            // Unlike the graph index, this selection decides which saved overrides are detached.
            if (isRegexReference(selector)) {
                patterns.add(selectorPattern(SourceTableSelection.scopedTablePattern(selector), "source.tables"));
            } else {
                active.add(selector);
            }
        }
        if (patterns.isEmpty()) return active;
        Set<String> candidates = new LinkedHashSet<>(mapped);
        if (retained instanceof List<?> entries) {
            for (Object entry : entries) {
                if (!(entry instanceof Map<?, ?> mapping)) continue;
                String source = mapText(mapping, "sourceTable");
                if (source != null) candidates.add(source);
            }
        }
        for (String table : candidates) {
            if (patterns.stream().anyMatch(pattern -> pattern.matcher(table).matches())) active.add(table);
        }
        return active;
    }

    /** Keep inactive overrides in the editable draft. Unmarked unknown fields still require validation. */
    private static Set<String> detachedTargets(Object retained, Set<String> active, RenameSpec rename, Set<PublishedTable> outputs, Set<String> physical) {
        if (!(retained instanceof List<?> entries)) return Set.of();
        Set<String> detached = new HashSet<>();
        for (Object entry : entries) {
            if (!(entry instanceof Map<?, ?> mapping)) continue;
            String source = mapText(mapping, "sourceTable");
            String output = mapText(mapping, "targetTable");
            // Returning sources may now produce different names. Only an active physical
            // destination can reclaim a retained override, even when all owners return.
            if (source != null && output != null) detached.add(output);
        }
        for (var output : outputs) {
            for (String table : selectedOutputs(Set.of(output.name()), active, null)) {
                detached.remove(TableRename.destination(table, output.binding(), rename, physical, output.qualified()));
            }
        }
        return Set.copyOf(detached);
    }

    // A provisional fact can coexist with a direct writer for the same source table.
    private enum OutputForm { PHYSICAL, PROVISIONAL, ALTERNATIVE, QUALIFIED }

    private record PublishedTable(String binding, String name, OutputForm form) {
        private PublishedTable(String binding, String name) {
            this(binding, name, OutputForm.PHYSICAL);
        }

        boolean alternative() { return form == OutputForm.ALTERNATIVE; }
        boolean qualified() { return form == OutputForm.QUALIFIED || alternative(); }
    }

    private static Set<String> outputNames(Set<PublishedTable> outputs) {
        Set<String> names = new LinkedHashSet<>();
        outputs.forEach(output -> names.add(output.name()));
        return names;
    }

    private static Set<PublishedTable> graphOutputTables(PipelineDraft.Node target, GraphInputs graph,
            Map<String, Step.Inline> steps) {
        return graphOutputTables(target, graph, steps, Map.of());
    }

    private static Set<PublishedTable> graphOutputTables(PipelineDraft.Node target, GraphInputs graph,
            Map<String, Step.Inline> steps, Map<String, Set<String>> capturedScope) {
        Set<String> candidates = new LinkedHashSet<>(graphTargetMappings(target).keySet());
        Object retained = target.metadata().get("retainedTableNames");
        if (retained instanceof List<?> entries) {
            for (Object entry : entries) {
                if (entry instanceof Map<?, ?> mapping) {
                    String name = mapText(mapping, "sourceTable");
                    if (name != null) candidates.add(name);
                }
            }
        }
        Set<PublishedTable> tables = new LinkedHashSet<>();
        for (String input : graph.inputs().getOrDefault(target.id(), List.of())) {
            collectOutputTables(input, graph.nodes(), graph.inputs(), graph.bindings(), steps, new HashSet<>(), tables, candidates, capturedScope);
        }
        return tables;
    }

    /** Only a Filter or Map with one literal input passes through a whole Nest root binding. */
    private static Set<String> wholeNestBindings(PipelineDraft.Node target, GraphInputs graph,
            Map<String, Step.Inline> steps) {
        var byId = new HashMap<String, Step.Inline>();
        steps.values().forEach(step -> byId.put(step.id(), step));
        var roots = new LinkedHashSet<String>();
        var visited = new HashSet<String>();
        var pending = new java.util.ArrayDeque<>(graph.inputs().getOrDefault(target.id(), List.of()));
        while (!pending.isEmpty()) {
            String node = pending.remove();
            if (!visited.add(node)) continue;
            var step = steps.get(node);
            if (step == null) continue;
            if (step.body() instanceof TransformBody.Nest nest && step.from() instanceof FromClause.Aliases aliases) {
                FromRef ref = aliases.aliases().get(nest.root().from());
                var seen = new HashSet<String>();
                while (ref instanceof FromRef.Literal literal && seen.add(literal.ref())) {
                    var producer = byId.get(literal.ref());
                    if (producer == null) {
                        if (graph.bindings().values().stream().anyMatch(b -> b.binding().equals(literal.ref())))
                            roots.add(literal.ref());
                        break;
                    }
                    if (!(producer.body() instanceof TransformBody.Filter || producer.body() instanceof TransformBody.MapProjection)
                            || !(producer.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1) break;
                    ref = flow.refs().getFirst();
                }
            } else if (!(step.body() instanceof TransformBody.Join || step.body() instanceof TransformBody.Aggregate)) {
                // As in collectOutputTables, downstream flow steps carry their input names.
                // Only the walk upstream of the Nest root requires row preservation.
                var configured = graph.nodes().get(node);
                pending.addAll(configured.config().containsKey("from")
                        ? explicitProducers(configured, step.from(), graph)
                        : graph.inputs().getOrDefault(node, List.of()));
            }
        }
        return roots;
    }

    // Stored DSL uses a direct binding as the destination. New graph drafts address the
    // captured physical table explicitly so the writer need not guess which convention applies.
    private static PipelineResource qualifyDraftNestRoots(PipelineResource candidate, Set<String> roots,
            GraphInputs graph, java.util.function.Function<String, java.util.Optional<Set<String>>> discovered,
            boolean availableOnly) {
        var physical = new LinkedHashMap<String, String>();
        for (var binding : graph.bindings().values()) {
            if (!roots.contains(binding.binding())) continue;
            var captured = discovered.apply(binding.id());
            // An offline check defers only roots lacking captured evidence; keep every resolved root.
            if (availableOnly && captured.isEmpty()) continue;
            var scope = captured.orElse(Set.of());
            if (scope.size() != 1) throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of(FIELD_REASON, "target table requires exactly one upstream source table"), null);
            physical.put(binding.binding(), scope.iterator().next());
        }
        var transforms = new ArrayList<Step>();
        for (var step : candidate.transforms()) {
            if (step instanceof Step.Inline inline && inline.body() instanceof TransformBody.Nest nest
                    && inline.from() instanceof FromClause.Aliases aliases
                    && aliases.aliases().get(nest.root().from()) instanceof FromRef.Literal root
                    && physical.containsKey(root.ref())) {
                var refs = new LinkedHashMap<>(aliases.aliases());
                refs.put(nest.root().from(), FromRef.literal(root.ref() + "." + physical.get(root.ref())));
                step = new Step.Inline(inline.id(), FromClause.aliases(refs), nest, inline.execution(), inline.experimental());
            }
            transforms.add(step);
        }
        return new PipelineResource(candidate.id(), candidate.metadata(), candidate.sources(), transforms,
                candidate.view(), candidate.serve(), candidate.settings(), candidate.experimental());
    }

    private static boolean legacySingleTarget(PipelineDraft.Node target) {
        return NODE_TYPE_TARGET.equals(target.type()) && target.table() != null && !target.table().isBlank()
                && !target.config().containsKey("rename") && graphTargetMappings(target).isEmpty();
    }

    private static RenameSpec legacyTargetRename(PipelineDraft.Node target, Map<String, String> tableMappings,
            GraphInputs graph, Map<String, Step.Inline> steps) {
        if (!tableMappings.isEmpty()) {
            return new RenameSpec(tableMappings, null, null, null);
        }
        if (target.table() == null || target.table().isBlank()) {
            return null;
        }
        // The canvas may contain an obsolete table, a pattern, or several selectors.
        if (!wholeNestBindings(target, graph, steps).isEmpty()) return null;
        return legacyRename(target, graphOutputTables(target, graph, steps));
    }

    private static RenameSpec legacyRename(PipelineDraft.Node target, Set<PublishedTable> outputs) {
        Set<String> inputTables = outputNames(outputs.stream().filter(output -> !output.alternative())
                .collect(java.util.stream.Collectors.toCollection(LinkedHashSet::new)));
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
        if (outputs.size() == 1 && inputTable.equals(target.table())) return null;
        var mappings = new LinkedHashMap<String, String>();
        outputs.forEach(output -> mappings.put(output.name(), target.table()));
        return new RenameSpec(mappings, null, null, null);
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
            Set<String> visited, Set<PublishedTable> tables, Set<String> candidates, Map<String, Set<String>> capturedScope) {
        if (!visited.add(nodeId)) {
            return;
        }
        PipelineDraft.Node node = nodes.get(nodeId);
        if (FIELD_SOURCE.equals(node.type())) {
            var selections = optionalSourceSelections(node);
            var scope = capturedScope.get(nodeId);
            if (scope != null && selections.stream().anyMatch(SourceTableSelection::regex)) {
                // Discovery narrows dynamic outputs, never the declarations used to validate explicit references.
                for (var selection : selections) if (!selection.regex())
                    tables.add(new PublishedTable(bindings.get(nodeId).binding(), selection.renameKey()));
                for (String name : scope) if (sourceSelects(selections, name))
                    tables.add(new PublishedTable(bindings.get(nodeId).binding(), name));
                return;
            }
            for (SourceTableSelection selection : selections) {
                tables.add(new PublishedTable(bindings.get(nodeId).binding(), selection.renameKey()));
            }
            return;
        }
        if (TRANSFORM_AGGREGATE.equals(node.type())) {
            var upstream = new LinkedHashSet<PublishedTable>();
            var path = new HashSet<String>();
            path.add(nodeId);
            collectTransformInputTables(nodeId, nodes, inputs, bindings, steps, path, upstream, candidates, capturedScope);
            tables.add(new PublishedTable(upstream.size() == 1 ? upstream.getFirst().binding() : null, graphStepId(node)));
            return;
        }
        if ("nest".equals(node.type()) || "join".equals(node.type())) {
            collectNestOrJoinOutputTables(node, nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
            return;
        }
        collectTransformInputTables(nodeId, nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
    }

    private static void collectTransformInputTables(String nodeId, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps,
            Set<String> visited, Set<PublishedTable> tables, Set<String> candidates, Map<String, Set<String>> capturedScope) {
        Step.Inline transform = steps.get(nodeId);
        if (transform == null || !nodes.get(nodeId).config().containsKey("from")) {
            for (String input : inputs.getOrDefault(nodeId, List.of())) {
                collectOutputTables(input, nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
            }
            return;
        }
        for (FromRef ref : graphReferences(transform.from())) {
            if (ref instanceof FromRef.Literal literal) {
                var producer = steps.entrySet().stream().filter(entry -> entry.getValue().id().equals(literal.ref()))
                        .map(Map.Entry::getKey).findFirst();
                if (producer.isPresent()) {
                    collectOutputTables(producer.orElseThrow(), nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
                    continue;
                }
            }
            boolean wholeBinding = ref instanceof FromRef.Literal literal && bindings.values().stream()
                    .anyMatch(source -> literal.ref().equals(source.binding()));
            boolean qualified = !wholeBinding && ref instanceof FromRef.Literal literal && bindings.values().stream()
                    .anyMatch(source -> literal.ref().startsWith(source.binding() + "."));
            Pattern pattern = ref instanceof FromRef.Regex regex ? selectorPattern(regex.pattern(), "transforms.from") : null;
            if (pattern != null) {
                for (var producer : steps.entrySet()) {
                    if (pattern.matcher(producer.getValue().id()).matches())
                        collectOutputTables(producer.getKey(), nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
                }
            }
            for (var entry : bindings.entrySet()) {
                SourceRef source = entry.getValue();
                String binding = source.binding();
                if (wholeBinding && ref instanceof FromRef.Literal literal && !literal.ref().equals(binding)) continue;
                if (qualified && ref instanceof FromRef.Literal literal && !literal.ref().startsWith(binding + ".")) continue;
                var scope = capturedScope.get(entry.getKey());
                if (scope != null) {
                    // Explicit transform references address the captured binding, independent of the canvas selection.
                    if (ref instanceof FromRef.Literal literal && !literal.ref().equals(binding)) {
                        String name = qualified ? literal.ref().substring(binding.length() + 1) : literal.ref();
                        // A literal is a required address, not a dynamic range to erase when discovery misses it.
                        boolean absentEverywhere = capturedScope.values().stream().noneMatch(names -> names.contains(name));
                        if (scope.contains(name) || qualified || absentEverywhere)
                            tables.add(new PublishedTable(binding, name));
                    } else {
                        boolean whole = pattern == null || pattern.matcher(binding).matches();
                        for (String name : scope) {
                            if (whole || pattern.matcher(name).matches() || pattern.matcher(binding + "." + name).matches())
                                tables.add(new PublishedTable(binding, name));
                        }
                    }
                    continue;
                }
                // Explicit references can reach tables beyond the canvas selector. Keep possible
                // destinations until the captured binding scope decides which names really exist.
                for (String name : candidates) {
                    boolean possible = ref instanceof FromRef.Literal literal ? literal.ref().equals(binding)
                            || (qualified ? literal.ref().equals(binding + "." + name) : literal.ref().equals(name))
                            : pattern.matcher(binding).matches() || pattern.matcher(name).matches() || pattern.matcher(binding + "." + name).matches();
                    if (possible) tables.add(new PublishedTable(binding, name));
                }
                var sourceNode = nodes.get(entry.getKey());
                boolean selectedOwner = ref instanceof FromRef.Literal literal
                        && (wholeBinding || qualified || graphInputBinding(sourceNode).selectsTable(literal.ref()));
                var selections = selectedOwner ? optionalSourceSelections(sourceNode) : sourceEvidenceSelections(sourceNode);
                for (SourceTableSelection selection : selections) {
                    Pattern selected = selection.regex()
                            ? selectorPattern(SourceTableSelection.scopedTablePattern(selection.table()), "source.tables") : null;
                    if (ref instanceof FromRef.Literal literal) {
                        if (literal.ref().equals(binding)) {
                            tables.add(new PublishedTable(binding, selection.renameKey()));
                            continue;
                        }
                        String physical = qualified ? literal.ref().substring(binding.length() + 1) : literal.ref();
                        if (selected == null ? selection.table().equals(physical) : selected.matcher(physical).matches())
                            tables.add(new PublishedTable(binding, physical));
                    } else {
                        if (graphFromRef(selection.reference(binding)).equals(ref)
                                || pattern.matcher(binding).matches()) {
                            tables.add(new PublishedTable(binding, selection.renameKey()));
                        }
                        Set<String> names = selected == null ? Set.of(selection.table()) : candidates;
                        for (String name : names) {
                            if ((selected == null || selected.matcher(name).matches())
                                    && (pattern.matcher(name).matches() || pattern.matcher(binding + "." + name).matches()))
                                tables.add(new PublishedTable(binding, name));
                        }
                    }
                }
            }
        }
    }

    private static Pattern selectorPattern(String pattern, String field) {
        try {
            return Pattern.compile(pattern);
        } catch (java.util.regex.PatternSyntaxException invalid) {
            throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of(FIELD_REASON, field + " contains an invalid regex"), invalid);
        }
    }


    private static boolean usesCanvasSelection(String source, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs) {
        return inputs.entrySet().stream().anyMatch(entry -> entry.getValue().contains(source)
                && (!isGraphTransform(nodes.get(entry.getKey())) || !nodes.get(entry.getKey()).config().containsKey("from")));
    }

    private static boolean qualifiedGraphFact(FromRef.Literal fact, String table, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps) {
        var confirmed = new LinkedHashMap<String, Set<String>>();
        graphFactSources(table, nodes, inputs, bindings, steps).stream().filter(ModelQualificationSource::confirmed)
                .forEach(source -> confirmed.put(source.source().binding(), Set.of(table)));
        return TableRename.qualifiedFact(fact, confirmed.keySet(), confirmed);
    }

    private static List<ModelQualificationSource> graphFactSources(String table, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps) {
        return graphFactSources(table, nodes, inputs, bindings, steps, Map.of());
    }

    private static List<ModelQualificationSource> graphFactSources(String table, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps,
            Map<String, Set<String>> capturedScope) {
        var declarations = new LinkedHashMap<String, Set<String>>();
        var confirmed = new HashSet<String>();
        bindings.forEach((id, binding) -> {
            var selections = sourceEvidenceSelections(nodes.get(id));
            if (selections.isEmpty() && !capturedScope.containsKey(id)) return;
            declarations.put(binding.binding(), Set.of(table));
            if (selections.stream().anyMatch(selection -> !selection.regex() && selection.table().equals(table)))
                confirmed.add(binding.binding());
        });
        var clauses = new ArrayList<FromClause>();
        steps.values().forEach(step -> clauses.add(step.from()));
        for (var node : nodes.values()) {
            if (FIELD_SOURCE.equals(node.type())) continue;
            if (isGraphTransform(node) && node.config().containsKey("from")) {
                if (steps.containsKey(node.id())) continue;
                var tokens = new LinkedHashSet<String>();
                Object from = node.config().get("from");
                Collection<?> values = from instanceof Map<?, ?> map ? map.values()
                        : from instanceof List<?> list ? list : java.util.Collections.singletonList(from);
                for (Object value : values) if (value instanceof String token && !token.isBlank()) tokens.add(token);
                var references = new ArrayList<FromRef>();
                for (String token : tokens) {
                    if (!isRegexReference(token)) {
                        int dot = token.indexOf('.');
                        String prefix = dot < 0 ? token : token.substring(0, dot);
                        if (bindings.values().stream().noneMatch(source -> source.binding().equals(prefix))) {
                            var aliases = inputs.getOrDefault(node.id(), List.of()).stream().map(bindings::get)
                                    .filter(Objects::nonNull).filter(source -> source.id().equals(prefix)).distinct().toList();
                            if (aliases.size() != 1)
                                aliases = bindings.values().stream().filter(source -> source.id().equals(prefix)).distinct().toList();
                            if (aliases.size() == 1) token = aliases.getFirst().binding() + token.substring(prefix.length());
                        }
                    }
                    var reference = graphFromRef(token);
                    if (reference instanceof FromRef.Regex regex) {
                        try {
                            Pattern.compile(regex.pattern());
                        } catch (java.util.regex.PatternSyntaxException unfinished) {
                            // Unselected draft branches provide evidence only for valid selectors.
                            // Selected branches are validated through their compiled steps instead.
                            continue;
                        }
                    }
                    references.add(reference);
                }
                if (!references.isEmpty()) clauses.add(new FromClause.Flow(references));
                continue;
            }
            for (String id : inputs.getOrDefault(node.id(), List.of())) {
                var source = bindings.get(id);
                // Qualification evidence must not validate an unrelated draft branch.
                if (source != null && graphInputBinding(nodes.get(id)).selectsTable(table))
                    clauses.add(FromClause.list(FromRef.literal(source.binding() + "." + table)));
            }
        }
        var selected = PipelinePhysicalTables.selectedTables(declarations.keySet(), clauses, declarations);
        var result = new LinkedHashMap<String, ModelQualificationSource>();
        bindings.forEach((id, source) -> {
            String binding = source.binding();
            if (!selected.getOrDefault(binding, Set.of()).contains(table)) return;
            // A whole-binding route does not assert that the canvas table is present.
            // Qualified and canvas table routes retain their static declarations.
            boolean whole = clauses.stream().flatMap(clause -> graphReferences(clause).stream())
                    .anyMatch(ref -> ref instanceof FromRef.Literal literal ? literal.ref().equals(binding)
                            : selectorPattern(((FromRef.Regex) ref).pattern(), "transforms.from").matcher(binding).matches());
            boolean certain = capturedScope.containsKey(id) ? capturedScope.get(id).contains(table)
                    : confirmed.contains(binding) && (!whole || usesCanvasSelection(id, nodes, inputs));
            result.put(binding, new ModelQualificationSource(source, certain));
        });
        return List.copyOf(result.values());
    }

    private static void collectNestOrJoinOutputTables(PipelineDraft.Node node, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps,
            Set<String> visited, Set<PublishedTable> tables, Set<String> candidates, Map<String, Set<String>> capturedScope) {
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
        if (nestOutput) {
            for (var candidate : nodes.values()) {
                if (isGraphTransform(candidate) && !candidate.id().equals(nodeId)
                        && FromRef.literal(graphStepId(candidate)).equals(ref)) {
                    collectNestRootTables(candidate.id(), nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
                    return;
                }
            }
        }
        List<String> upstreamNodes = List.copyOf(nodes.keySet());
        for (String candidateId : upstreamNodes) {
            PipelineDraft.Node candidate = nodes.get(candidateId);
            SourceRef binding = bindings.get(candidateId);
            if (binding != null) {
                if (nestOutput && ref instanceof FromRef.Literal literal && literal.ref().equals(binding.binding())) {
                    var scope = capturedScope.get(candidateId);
                    // Retain possible whole-binding addresses until discovery supplies the actual Source scope.
                    for (String name : scope == null ? candidates : scope)
                        tables.add(new PublishedTable(binding.binding(), name));
                    if (scope != null || optionalSourceSelections(candidate).size() > 1) return;
                }
                SourceTableSelection selection = sourceSelectionForRef(candidate, binding, ref, nodes, bindings, steps);
                if (selection != null) {
                    String name = selection.renameKey();
                    if (!nestOutput && ref instanceof FromRef.Literal literal
                            && literal.ref().equals(binding.binding() + "." + name)) {
                        var sources = graphFactSources(name, nodes, inputs, bindings, steps, capturedScope);
                        if (sources.stream().filter(ModelQualificationSource::confirmed).count() > 1) {
                            tables.add(new PublishedTable(binding.binding(), literal.ref(), OutputForm.QUALIFIED));
                            return;
                        }
                        if (sources.size() > 1) {
                            tables.add(new PublishedTable(binding.binding(), literal.ref(), OutputForm.ALTERNATIVE));
                            tables.add(new PublishedTable(binding.binding(), name, OutputForm.PROVISIONAL));
                            return;
                        }
                    }
                    tables.add(new PublishedTable(binding.binding(), name));
                    return;
                }
                continue;
            }
            if (nestOutput && isGraphTransform(candidate) && !candidateId.equals(nodeId)
                    && FromRef.literal(graphStepId(candidate)).equals(ref)) {
                collectNestRootTables(candidateId, nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
                return;
            }
        }
        throw new TapstateException(ControlError.MALFORMED_REQUEST,
                Map.of(FIELD_REASON, "transforms.from does not resolve to a declared assembly input"), null);
    }

    private static void collectNestRootTables(String nodeId, Map<String, PipelineDraft.Node> nodes,
            Map<String, List<String>> inputs, Map<String, SourceRef> bindings, Map<String, Step.Inline> steps,
            Set<String> visited, Set<PublishedTable> tables, Set<String> candidates, Map<String, Set<String>> capturedScope) {
        Step.Inline root = steps.get(nodeId);
        if (root == null) {
            collectOutputTables(nodeId, nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
            return;
        }
        String current = nodeId;
        Set<String> walked = new HashSet<>();
        while (walked.add(current)) {
            Step.Inline step = steps.get(current);
            if (!(step.body() instanceof TransformBody.MapProjection || step.body() instanceof TransformBody.Filter)
                    || !(step.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1
                    || !(flow.refs().getFirst() instanceof FromRef.Literal literal)) break;
            var producer = steps.entrySet().stream().filter(entry -> entry.getValue().id().equals(literal.ref()))
                    .map(Map.Entry::getKey).findFirst();
            if (producer.isEmpty()) {
                collectTransformInputTables(current, nodes, inputs, bindings, steps, visited, tables, candidates, capturedScope);
                return;
            }
            current = producer.orElseThrow();
        }
        var upstream = new LinkedHashSet<PublishedTable>();
        collectTransformInputTables(nodeId, nodes, inputs, bindings, steps, new HashSet<>(), upstream, candidates, capturedScope);
        tables.add(new PublishedTable(upstream.size() == 1 ? upstream.getFirst().binding() : null, root.id()));
    }

    private static List<SourceTableSelection> optionalSourceSelections(PipelineDraft.Node source) {
        if ((source.table() == null || source.table().isBlank())
                && (!(source.config().get(FIELD_TABLES) instanceof List<?> list) || list.isEmpty())) return List.of();
        return sourceTableSelections(source);
    }

    /** Incomplete sibling declarations provide no qualification evidence. Selected branches use the strict parser. */
    private static List<SourceTableSelection> sourceEvidenceSelections(PipelineDraft.Node source) {
        final List<SourceTableSelection> selections;
        try {
            selections = optionalSourceSelections(source);
        } catch (IllegalArgumentException incomplete) {
            return List.of();
        }
        var evidence = new ArrayList<SourceTableSelection>();
        for (var selection : selections) {
            if (selection.regex()) {
                try {
                    Pattern.compile(SourceTableSelection.scopedTablePattern(selection.table()));
                } catch (java.util.regex.PatternSyntaxException incomplete) {
                    continue;
                }
            }
            evidence.add(selection);
        }
        return List.copyOf(evidence);
    }

    private static boolean sourceSelects(List<SourceTableSelection> selections, String table) {
        var patterns = new ArrayList<Pattern>();
        for (var selection : selections) if (selection.regex())
            patterns.add(selectorPattern(SourceTableSelection.scopedTablePattern(selection.table()), "source.tables"));
        return selections.stream().anyMatch(selection -> !selection.regex() && selection.table().equals(table))
                || patterns.stream().anyMatch(pattern -> pattern.matcher(table).matches());
    }

    private static SourceTableSelection sourceSelectionForRef(PipelineDraft.Node source, SourceRef binding,
            FromRef ref, Map<String, PipelineDraft.Node> nodes, Map<String, SourceRef> bindings,
            Map<String, Step.Inline> steps) {
        if (ref instanceof FromRef.Literal literal) {
            boolean qualified = bindings.values().stream().anyMatch(value -> literal.ref().startsWith(value.binding() + "."));
            if (qualified && !literal.ref().startsWith(binding.binding() + ".")) return null;
        }
        var selections = sourceEvidenceSelections(source);
        boolean bare = false;
        if (ref instanceof FromRef.Literal literal) {
            String token = literal.ref();
            boolean qualified = bindings.values().stream().anyMatch(value -> token.startsWith(value.binding() + "."));
            if (qualified && !token.startsWith(binding.binding() + ".")) return null;
            if (!qualified && !token.equals(binding.binding())) {
                if (bindings.values().stream().anyMatch(value -> token.equals(value.binding()))) return null;
                // Owner lookup is evidence gathering, not validation of every sibling's draft.
                long owners = bindings.entrySet().stream().filter(entry ->
                        graphInputBinding(nodes.get(entry.getKey())).selectsTable(token))
                        .map(entry -> entry.getValue().binding()).distinct().count();
                if (owners == 0) {
                    // Without an identifiable owner, keep the original malformed-selector refusal.
                    for (var selection : optionalSourceSelections(source)) if (selection.regex())
                        selectorPattern(SourceTableSelection.scopedTablePattern(selection.table()), "source.tables");
                    return null;
                }
                if (owners != 1 || !graphInputBinding(source).selectsTable(token)) return null;
                bare = true;
            }
        }
        // Validate only after the reference has selected this binding.
        selections = optionalSourceSelections(source);
        for (var selection : selections) if (selection.regex())
            selectorPattern(SourceTableSelection.scopedTablePattern(selection.table()), "source.tables");
        if (ref instanceof FromRef.Literal literal) {
            if (literal.ref().equals(binding.binding())) return selections.size() == 1 ? selections.getFirst() : null;
            if (bare) return new SourceTableSelection(literal.ref(), false);
        }
        var exact = selections.stream()
                .filter(selection -> graphFromRef(selection.reference(binding.binding())).equals(ref))
                .findFirst().orElse(null);
        if (exact != null) return exact;
        if (ref instanceof FromRef.Literal literal && literal.ref().startsWith(binding.binding() + ".")) {
            String physical = literal.ref().substring(binding.binding().length() + 1);
            if (selections.stream().anyMatch(selection -> selection.regex()
                    && selectorPattern(SourceTableSelection.scopedTablePattern(selection.table()), "source.tables")
                            .matcher(physical).matches()))
                return new SourceTableSelection(physical, false);
        }
        return null;
    }

    private static String graphJoinFactAlias(String nodeId, String sql) {
        try {
            return SqlFrontEnd.factSource(sql).name();
        } catch (RuntimeException error) {
            throw new IllegalArgumentException("graph join fact table cannot be resolved: " + nodeId, error);
        }
    }

    private static List<String> graphOutputs(String nodeId, GraphInputs graph, Map<String, List<String>> outputs,
            Set<String> visiting, Map<String, Step.Inline> steps) {
        var nodes = graph.nodes();
        var bindings = graph.bindings();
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
        if (node == null) throw new IllegalArgumentException("unknown graph input: " + nodeId);
        if (NODE_TYPE_TARGET.equals(node.type()) && java.util.stream.Stream.concat(visiting.stream(), outputs.keySet().stream())
                .anyMatch(id -> !nodeId.equals(id) && NODE_TYPE_TARGET.equals(nodes.get(id).type()))) {
            throw new IllegalArgumentException("graph has more than one target node");
        }
        List<String> result;
        if (FIELD_SOURCE.equals(node.type())) {
            StoredBindingFailure failure = graph.bindingFailures().get(node.id());
            if (failure != null) {
                throw new StoredBindingConflictException(failure.message());
            }
            requiredNodeText(node.sourceId(), "source id", node.id());
            String sourceId = bindings.get(node.id()).binding();
            result = sourceTableSelections(node).stream()
                    .map(selection -> selection.reference(sourceId))
                    .toList();
        } else {
            result = graphDownstreamOutputs(node, graph, outputs, visiting, steps);
        }
        visiting.remove(nodeId);
        outputs.put(nodeId, result);
        return result;
    }

    private static List<String> graphDownstreamOutputs(PipelineDraft.Node node, GraphInputs graph,
            Map<String, List<String>> outputs, Set<String> visiting, Map<String, Step.Inline> steps) {
        List<String> refs = new ArrayList<>();
        for (String input : graph.inputs().getOrDefault(node.id(), List.of())) {
            var upstream = graphOutputs(input, graph, outputs, visiting, steps);
            // Model queries can select an unfinished graph. Enforce the publication constraints
            // inside the walk so malformed terminal chains cannot multiply cached references.
            if ("view".equals(node.type()) && (!refs.isEmpty() || upstream.size() != 1)) {
                throw new IllegalArgumentException("view node requires exactly one input: " + node.id());
            }
            refs.addAll(upstream);
        }
        if ("view".equals(node.type()) || NODE_TYPE_TARGET.equals(node.type())) return List.copyOf(refs);
        if (!isGraphTransform(node)) throw new IllegalArgumentException("unsupported graph node: " + node.type());
        FromClause from = graphTransformFrom(node, refs, graph);
        // An explicit step reference can be the only link to its producer.
        for (String producer : explicitProducers(node, from, graph)) {
            graphOutputs(producer, graph, outputs, visiting, steps);
        }
        String stepId = checkedGraphStepId(node, graph);
        var compiled = Step.inline(stepId, from, graphTransformBody(node), graphTransformExperimental(node));
        steps.put(node.id(), compiled);
        return List.of(stepId);
    }

    private static void validateOutputAssemblySelections(String nodeId, GraphInputs graph,
            Map<String, Step.Inline> steps, Set<String> visited) {
        if (!visited.add(nodeId)) return;
        for (String input : graph.inputs().getOrDefault(nodeId, List.of()))
            validateOutputAssemblySelections(input, graph, steps, visited);
        var step = steps.get(nodeId);
        if (step == null) return;
        for (String producer : explicitProducers(graph.nodes().get(nodeId), step.from(), graph))
            validateOutputAssemblySelections(producer, graph, steps, visited);
        validateAssemblySelections(step, graph, steps);
    }

    private static void validateAssemblySelections(Step.Inline step, GraphInputs graph, Map<String, Step.Inline> steps) {
        if (!(step.body() instanceof TransformBody.Nest || step.body() instanceof TransformBody.Join)) return;
        for (var ref : graphReferences(step.from())) {
            if (!(ref instanceof FromRef.Literal literal)
                    || graph.bindings().values().stream().anyMatch(source -> source.binding().equals(literal.ref()))) continue;
            if (graph.stepNodes().containsKey(literal.ref())) continue;
            Set<String> matches = new HashSet<>();
            for (var entry : graph.bindings().entrySet()) {
                if (sourceSelectionForRef(graph.nodes().get(entry.getKey()), entry.getValue(), ref,
                        graph.nodes(), graph.bindings(), steps) != null) matches.add(entry.getValue().binding());
            }
            if (matches.size() != 1) throw new TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of(FIELD_REASON, "transforms.from does not resolve to a declared assembly input"), null);
        }
    }

    private static Set<String> explicitProducers(PipelineDraft.Node node, FromClause from, GraphInputs graph) {
        if (!node.config().containsKey("from")) return Set.of();
        var producers = new LinkedHashSet<String>();
        for (var input : graphReferences(from)) {
            if (input instanceof FromRef.Literal literal) {
                String producer = graph.stepNodes().get(literal.ref());
                if (producer != null) producers.add(producer);
            } else if (input instanceof FromRef.Regex regex) {
                Pattern pattern = selectorPattern(regex.pattern(), "transforms.from");
                graph.stepNodes().forEach((id, producer) -> {
                    if (isGraphTransform(graph.nodes().get(producer)) && pattern.matcher(id).matches())
                        producers.add(producer);
                });
            }
        }
        return producers;
    }

    private static String checkedGraphStepId(PipelineDraft.Node node, GraphInputs graph) {
        String stepId = requiredNodeText(graphStepId(node), "step id", node.id());
        // Both the execution graph and the schema resolver accept source-qualified literals.
        // A step sharing that namespace could bypass its transformation in one of them.
        int dot = stepId.indexOf('.');
        if (dot > 0) {
            String prefix = stepId.substring(0, dot);
            if (graph.bindings().values().stream().anyMatch(ref -> prefix.equals(ref.id()) || prefix.equals(ref.binding()))) {
                throw new IllegalArgumentException("graph step id conflicts with a source-qualified reference: " + stepId);
            }
        }
        return stepId;
    }

    private static Collection<FromRef> graphReferences(FromClause from) {
        return switch (from) {
            case FromClause.Flow flow -> flow.refs();
            case FromClause.Aliases aliases -> aliases.aliases().values();
        };
    }

    private static boolean isGraphTransform(PipelineDraft.Node node) {
        return switch (node.type()) {
            case "map", TRANSFORM_FILTER, "js", "unwind", TRANSFORM_UNION, "join", "nest", TRANSFORM_AGGREGATE -> true;
            default -> "transform".equals(node.metadata().get("editorKind"));
        };
    }

    private static String graphStepId(PipelineDraft.Node node) {
        String stepId = optionalText(node.metadata(), "stepId");
        return stepId == null ? node.id() : stepId;
    }

    static String authoringNode(PipelineDraft draft, PipelineResource previous, ValidationDiagnostic diagnostic) {
        if (diagnostic.params().get("node") instanceof String binding) {
            var bindings = draft.graph() == null ? wizardSourceBindings(draft, previous, Map.of()).bindings()
                    : graphSourceBindings(draft, draft.graph(), previous);
            // A shared source binding does not identify a particular table node.
            var matches = bindings.entrySet().stream()
                    .filter(entry -> entry.getValue().binding().equals(binding))
                    .map(Map.Entry::getKey).limit(2).toList();
            return matches.size() == 1 ? matches.getFirst() : null;
        }
        if (!(diagnostic.params().get("step") instanceof String step)) return null;
        if (draft.graph() == null) return wizardStepNode(draft.wizard(), step);
        String view = policyViewNode(draft.graph(), diagnostic);
        if (view != null) return view;
        return draft.graph().nodes().stream()
                .filter(node -> isGraphTransform(node) && graphStepId(node).equals(step))
                .map(PipelineDraft.Node::id).findFirst().orElse(null);
    }

    private static String policyViewNode(PipelineDraft.Graph graph, ValidationDiagnostic diagnostic) {
        if (!diagnostic.params().containsKey("policy")
                || !(diagnostic.params().get("target") instanceof String target)) return null;
        // A view can publish a different ID. Keep the aggregate anchor if a sync target shares the name.
        if (graph.nodes().stream().anyMatch(node -> NODE_TYPE_TARGET.equals(node.type()) && target.equals(node.id()))) {
            return null;
        }
        return graph.nodes().stream().filter(node -> "view".equals(node.type()) && target.equals(graphViewId(node)))
                .map(PipelineDraft.Node::id).findFirst().orElse(null);
    }

    private static String wizardStepNode(PipelineDraft.Wizard wizard, String step) {
        for (var input : wizardInputs(wizard)) {
            int index = 0;
            for (var transform : input.transforms()) {
                index++;
                if (!isNoOpMap(transform) && preTransformStepId(input.id(), index, transform.id()).equals(step)) {
                    return transform.id();
                }
            }
        }
        return wizard.transforms().stream().map(PipelineDraft.Transform::id).filter(step::equals)
                .findFirst().orElse(null);
    }

    private static Map<String, List<String>> graphInputRenames(List<String> inputIds, GraphInputs graph) {
        var nodes = graph.nodes();
        var bindings = graph.bindings();
        boolean hasLocalAlias = inputIds.stream().map(bindings::get).anyMatch(ref -> ref != null && ref.alias() != null);
        if (!hasLocalAlias && graph.aliasesBySource().isEmpty()) return Map.of();
        Map<String, List<String>> renamed = new LinkedHashMap<>();
        var explicit = new LinkedHashSet<String>();
        for (String inputId : inputIds) {
            SourceRef ref = bindings.get(inputId);
            if (ref == null) continue;
            for (var selection : sourceTableSelections(nodes.get(inputId))) {
                if (!hasLocalAlias && !graph.aliasesBySource().containsKey(selection.unqualifiedReference())) continue;
                String reference = selection.reference(ref.binding());
                renamed.computeIfAbsent(selection.reference(ref.id()), ignored -> new ArrayList<>()).add(reference);
                renamed.computeIfAbsent(selection.unqualifiedReference(), ignored -> new ArrayList<>()).add(reference);
                if (ref.alias() != null) explicit.add(reference);
            }
        }
        explicit.forEach(reference -> renamed.put(reference, List.of(reference)));
        return renamed;
    }

    private static FromRef graphInputRef(String value, Map<String, List<String>> inputRenames,
            GraphInputs graph, Map<String, Integer> occurrences, Map<String, Integer> used) {
        Objects.requireNonNull(value, "graph input reference");
        var candidates = inputRenames.get(value);
        if (candidates == null || candidates.isEmpty()) {
            if (graph.stepNodes().containsKey(value)) return FromRef.literal(value);
            var aliasesBySource = graph.aliasesBySource();
            if (aliasesBySource.isEmpty() || isRegexReference(value)) return graphFromRef(value);
            int dot = value.indexOf('.');
            String source = dot < 0 ? value : value.substring(0, dot);
            String binding = aliasesBySource.get(source);
            return FromRef.literal(binding == null ? value : binding + value.substring(source.length()));
        }
        if (candidates.size() == 1) return graphFromRef(candidates.getFirst());
        var remaining = candidates.stream().filter(candidate -> candidate.equals(value)
                || !occurrences.containsKey(candidate)).toList();
        if (occurrences.getOrDefault(value, 1) != remaining.size()) {
            throw new IllegalArgumentException("graph transform reference matches multiple input nodes: " + value);
        }
        return graphFromRef(remaining.get(used.merge(value, 1, Integer::sum) - 1));
    }

    private static FromClause graphTransformFrom(PipelineDraft.Node node, List<String> graphRefs,
            GraphInputs graph) {
        Object configured = node.config().get("from");
        boolean aliasMap = "join".equals(node.type()) || "nest".equals(node.type());
        if (configured != null) {
            var inputRenames = graphInputRenames(graph.inputs().getOrDefault(node.id(), List.of()), graph);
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
                    refs.put(alias, graphInputRef(ref, inputRenames, graph, occurrences, used));
                }
                return checkedGraphFrom(FromClause.aliases(refs));
            }
            if (configured instanceof String ref && !ref.isBlank()) {
                return checkedGraphFrom(FromClause.list(graphInputRef(ref, inputRenames, graph, occurrences, used)));
            }
            if (configured instanceof List<?> values) {
                List<FromRef> refs = new ArrayList<>();
                for (Object value : values) {
                    if (!(value instanceof String ref) || ref.isBlank()) {
                        throw new IllegalArgumentException("graph transform from must contain non-blank refs: "
                                + node.id());
                    }
                    refs.add(graphInputRef(ref, inputRenames, graph, occurrences, used));
                }
                if (!refs.isEmpty()) {
                    return checkedGraphFrom(new FromClause.Flow(refs));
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

    private static FromClause checkedGraphFrom(FromClause from) {
        for (FromRef ref : graphReferences(from)) {
            if (ref instanceof FromRef.Regex regex) selectorPattern(regex.pattern(), "transforms.from");
        }
        return from;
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
            Object reason = error.args().get(FIELD_REASON);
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
        Object configured = node.config().get(FIELD_TABLES);
        List<SourceTableSelection> selections = new ArrayList<>();
        if (configured instanceof List<?> values) {
            for (Object value : values) {
                if (value instanceof String table && !table.isBlank()) {
                    selections.add(new SourceTableSelection(table, isRegexReference(table)));
                } else if (value instanceof Map<?, ?> tableValue) {
                    String table = mapText(tableValue, FIELD_TABLE);
                    if (table == null) {
                        throw new IllegalArgumentException("source tables require a non-blank table: " + node.id());
                    }
                    selections.add(new SourceTableSelection(table, isRegexSelection(table, tableValue)));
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
            selections.add(new SourceTableSelection(table, isRegexSelection(table, node.config())));
        }
        return List.copyOf(selections);
    }

    private static boolean isRegexSelection(String table, Map<?, ?> config) {
        return TABLE_KIND_REGEX.equals(config.get(FIELD_TABLE_KIND)) || isRegexReference(table);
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
            return "/" + Pattern.quote(sourceId) + "\\." + scopedTablePattern(table) + "/";
        }

        private static String scopedTablePattern(String selectedTable) {
            String nonNullTable = Objects.requireNonNull(selectedTable, FIELD_TABLE);
            String pattern = isRegexReference(nonNullTable)
                    ? nonNullTable.substring(1, nonNullTable.length() - 1) : nonNullTable;
            List<String> alternatives = topLevelAlternatives(pattern);
            return alternatives.size() == 1 ? withoutOuterAnchors(pattern)
                    : "(?:" + alternatives.stream().map(SourceTableSelection::withoutOuterAnchors)
                            .collect(java.util.stream.Collectors.joining("|")) + ")";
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
