package io.tapstate.core.dsl;

import io.tapstate.core.common.NestErrorDefinitions;
import io.tapstate.core.common.ProductErrorDefinition;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.aggregate.RollupError;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.TransformResource;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.WriteMode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;

/**
 * Shared pure validation rules for nest trees, used by both pre-start control validation and runtime
 * topology compilation.
 *
 * <p>Declarative structural checks run unconditionally, even without discovered schemas. Checks that
 * depend on discovered table keys or columns run whenever the relevant metadata is available (or
 * always when {@code strictUndiscovered} is true).
 */
public final class NestTopologyRules {

    /** The internal namespace representing the nest root level in diagnostics. */
    public static final String ROOT_NAMESPACE = "$root";

    private static final String PATH_SEPARATOR = ".";
    private static final String ARG_EMBED_PATH = "embedPath";
    private static final String ARG_FIELDS = "fields";
    private static final String ARG_ROOT_ALIAS = "rootAlias";
    private static final String ARG_TABLE = "table";

    private NestTopologyRules() {
    }

    /** Validated structural analysis of one nest tree. */
    public record Analysis(
            List<String> rootKey,
            List<String> rootIdentity,
            Map<List<String>, AnalyzedNode> nodes) {

        public Analysis {
            rootKey = rootKey == null ? null : List.copyOf(rootKey);
            rootIdentity = rootIdentity == null ? List.of() : List.copyOf(rootIdentity);
            nodes = Collections.unmodifiableMap(new LinkedHashMap<>(nodes));
        }
    }

    /** Validated per-embed split, direction, identity, and element key. */
    public record AnalyzedNode(
            List<String> pathId,
            NestJoinSplit.SplitResult split,
            boolean referenced,
            List<String> identity,
            List<String> arrayKey) {

        public AnalyzedNode {
            pathId = List.copyOf(pathId);
            identity = identity == null ? List.of() : List.copyOf(identity);
            arrayKey = arrayKey == null ? null : List.copyOf(arrayKey);
        }
    }

    /**
     * Validates every nest transform in {@code batch} against discovered source tables.
     *
     * <p>Undiscovered sources and shape-changing upstream steps are treated as unknown metadata so
     * offline and partially discovered batches are never falsely refused.
     */
    public static void validate(
            Collection<Resource> batch, Map<String, List<DiscoveredTable>> tablesBySource) {
        Objects.requireNonNull(batch, "batch");
        Objects.requireNonNull(tablesBySource, "tablesBySource");
        Map<String, Resource> byId = new LinkedHashMap<>();
        for (Resource resource : batch) {
            byId.put(resource.id(), resource);
        }
        for (Resource resource : batch) {
            if (resource instanceof PipelineResource pipeline) {
                validatePipeline(pipeline, byId, tablesBySource);
            }
        }
    }

    /** Validates one nest transform using the default error-code mapping. */
    public static void validateNest(
            TransformBody.Nest nest,
            Function<String, NestTableMeta> tables,
            boolean strictUndiscovered) {
        analyze(nest, tables, strictUndiscovered, NestTopologyRules::defaultErrorCode);
    }

    /** Validates one nest transform with a caller-supplied error-code mapper. */
    public static void validateNest(
            TransformBody.Nest nest,
            Function<String, NestTableMeta> tables,
            boolean strictUndiscovered,
            Function<ProductErrorDefinition, TapstateErrorCode> errorMapper) {
        analyze(nest, tables, strictUndiscovered, errorMapper);
    }

    /**
     * Runs all pure structural and key-coverage checks on {@code nest} and returns the resolved
     * splits, directions, identities, and array keys.
     */
    public static Analysis analyze(
            TransformBody.Nest nest,
            Function<String, NestTableMeta> tables,
            boolean strictUndiscovered,
            Function<ProductErrorDefinition, TapstateErrorCode> errorMapper) {
        Objects.requireNonNull(nest, "nest");
        Objects.requireNonNull(tables, "tables");
        Objects.requireNonNull(errorMapper, "errorMapper");
        return new Validator(tables, strictUndiscovered, errorMapper).analyze(nest);
    }

    /** Renders a path segment list as a dotted diagnostic path, or {@code $root} when empty. */
    public static String renderPath(List<String> pathId) {
        return pathId.isEmpty() ? ROOT_NAMESPACE : String.join(PATH_SEPARATOR, pathId);
    }

    /** Whether two dotted field paths claim the same place or one lies beneath the other. */
    public static boolean pathsOverlap(String left, String right) {
        List<String> a = segments(left);
        List<String> b = segments(right);
        int common = Math.min(a.size(), b.size());
        return a.subList(0, common).equals(b.subList(0, common));
    }

    private static List<String> segments(String path) {
        return List.of(path.split("\\" + PATH_SEPARATOR, -1));
    }

    private static TapstateErrorCode defaultErrorCode(ProductErrorDefinition definition) {
        if (definition == NestErrorDefinitions.ROLLUP_ON_REFERENCE_EMBED) {
            return RollupError.ON_REFERENCE_EMBED;
        }
        if (definition == NestErrorDefinitions.ROLLUP_FIELD_CONFLICT) {
            return RollupError.FIELD_CONFLICT;
        }
        return new DefinitionErrorCode(definition);
    }

    private static void validatePipeline(
            PipelineResource pipeline,
            Map<String, Resource> byId,
            Map<String, List<DiscoveredTable>> tablesBySource) {
        List<Step> steps = pipeline.transforms();
        if (steps == null || steps.isEmpty()) {
            return;
        }
        AliasResolver resolver = new AliasResolver(pipeline, byId, tablesBySource);
        for (Step step : steps) {
            TransformBody body = bodyOf(step, byId);
            if (!(body instanceof TransformBody.Nest nest)) {
                continue;
            }
            Map<String, FromRef> aliases = step.from() instanceof FromClause.Aliases mapped
                    ? mapped.aliases() : Map.of();
            validateNest(nest, alias -> resolver.resolve(aliases.get(alias)), false,
                    NestTopologyRules::defaultErrorCode);
        }
    }

    private static TransformBody bodyOf(Step step, Map<String, Resource> byId) {
        return switch (step) {
            case Step.Inline inline -> inline.body();
            case Step.Use use -> byId.get(use.use()) instanceof TransformResource definition
                    ? definition.body() : null;
        };
    }

    /** Non-enum adapter over {@link ProductErrorDefinition} to avoid duplicate error-code enums. */
    private record DefinitionErrorCode(ProductErrorDefinition definition) implements TapstateErrorCode {
        @Override
        public String code() {
            return definition.code();
        }

        @Override
        public Severity severity() {
            return definition.severity();
        }

        @Override
        public Set<String> placeholders() {
            return definition.parameters();
        }
    }

    /** Resolves nest {@code from:} alias targets to discovered source tables, tracing pure filters. */
    private static final class AliasResolver {
        private final Map<String, Resource> byId;
        private final Map<String, List<DiscoveredTable>> tablesBySource;
        private final Map<String, Step> stepsById = new LinkedHashMap<>();
        private final String viewId;
        private final Map<String, String> sourceIdByName = new LinkedHashMap<>();
        private final Set<String> sourceIds = new LinkedHashSet<>();

        private AliasResolver(
                PipelineResource pipeline,
                Map<String, Resource> byId,
                Map<String, List<DiscoveredTable>> tablesBySource) {
            this.byId = byId;
            this.tablesBySource = tablesBySource;
            if (pipeline.transforms() != null) {
                for (Step step : pipeline.transforms()) {
                    stepsById.put(step.id(), step);
                }
            }
            this.viewId = viewIdOf(pipeline.view());
            for (SourceRef ref : pipeline.sources()) {
                sourceIds.add(ref.id());
                sourceIdByName.put(ref.binding(), ref.id());
                sourceIdByName.putIfAbsent(ref.id(), ref.id());
            }
        }

        private static String viewIdOf(ViewBlock view) {
            return switch (view) {
                case null -> null;
                case ViewBlock.Inline inline -> inline.id();
                case ViewBlock.Use use -> use.id();
            };
        }

        private NestTableMeta resolve(FromRef ref) {
            return resolveRef(ref, new HashSet<>());
        }

        private NestTableMeta resolveRef(FromRef ref, Set<String> visitedSteps) {
            if (!(ref instanceof FromRef.Literal literal)) {
                return null;
            }
            String target = literal.ref();
            Step upstream = stepsById.get(target);
            if (upstream != null) {
                return resolveFilterPassthrough(upstream, visitedSteps);
            }
            if (target.equals(viewId)) {
                return null;
            }
            return resolveSourceTable(target);
        }

        private NestTableMeta resolveFilterPassthrough(Step step, Set<String> visitedSteps) {
            if (!visitedSteps.add(step.id())) {
                return null;
            }
            TransformBody body = bodyOf(step, byId);
            if (!(body instanceof TransformBody.Filter)) {
                return null;
            }
            if (!(step.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1) {
                return null;
            }
            return resolveRef(flow.refs().getFirst(), visitedSteps);
        }

        private NestTableMeta resolveSourceTable(String refName) {
            int dot = refName.indexOf('.');
            if (dot > 0 && dot + 1 < refName.length()) {
                String prefix = refName.substring(0, dot);
                String sourceId = sourceIdByName.get(prefix);
                if (sourceId != null) {
                    return findTable(sourceId, refName.substring(dot + 1));
                }
            }
            return findUniqueBareTable(refName);
        }

        private NestTableMeta findTable(String sourceId, String tableName) {
            for (DiscoveredTable table : tablesBySource.getOrDefault(sourceId, List.of())) {
                if (table.name().equals(tableName)) {
                    return NestTableMeta.fromDiscovered(table);
                }
            }
            return null;
        }

        private NestTableMeta findUniqueBareTable(String tableName) {
            DiscoveredTable match = null;
            for (String sourceId : sourceIds) {
                for (DiscoveredTable table : tablesBySource.getOrDefault(sourceId, List.of())) {
                    if (!table.name().equals(tableName)) {
                        continue;
                    }
                    if (match != null) {
                        return null;
                    }
                    match = table;
                }
            }
            return match == null ? null : NestTableMeta.fromDiscovered(match);
        }
    }

    /** Distinguishes an explicit/discovered key, a known-keyless table, and an undiscovered table. */
    private record KeyResolution(Status status, List<String> key) {
        enum Status { RESOLVED, KEYLESS, UNDISCOVERED }

        static KeyResolution resolved(List<String> key) {
            return new KeyResolution(Status.RESOLVED, List.copyOf(key));
        }

        static KeyResolution keyless() {
            return new KeyResolution(Status.KEYLESS, null);
        }

        static KeyResolution undiscovered() {
            return new KeyResolution(Status.UNDISCOVERED, null);
        }

        boolean isKeyless() {
            return status == Status.KEYLESS;
        }

        boolean isUndiscovered() {
            return status == Status.UNDISCOVERED;
        }
    }

    private static final class TreeNode {
        private final Embed embed;
        private final List<String> pathId;
        private final List<String> parentPathId;
        private final String parentAlias;
        private final List<String> parentKey;
        private final List<TreeNode> children;
        private boolean directionKnown;
        private boolean referenced;
        private NestJoinSplit.SplitResult split;
        private List<String> identity = List.of();
        private List<String> arrayKey;

        private TreeNode(Embed embed, List<String> pathId, List<String> parentPathId,
                String parentAlias, List<String> parentKey, List<TreeNode> children) {
            this.embed = embed;
            this.pathId = pathId;
            this.parentPathId = parentPathId;
            this.parentAlias = parentAlias;
            this.parentKey = parentKey;
            this.children = children;
        }
    }

    private static final class Validator {
        private final Function<String, NestTableMeta> tables;
        private final boolean strictUndiscovered;
        private final Function<ProductErrorDefinition, TapstateErrorCode> errorMapper;

        private Validator(
                Function<String, NestTableMeta> tables,
                boolean strictUndiscovered,
                Function<ProductErrorDefinition, TapstateErrorCode> errorMapper) {
            this.tables = tables;
            this.strictUndiscovered = strictUndiscovered;
            this.errorMapper = errorMapper;
        }

        private Analysis analyze(TransformBody.Nest nest) {
            NestRoot root = nest.root();
            List<Embed> declared = childrenOf(root.embed());
            if (declared.isEmpty()) {
                return new Analysis(null, List.of(), Map.of());
            }
            KeyResolution rootRes = resolveKey(root.from(), root.key(), ROOT_NAMESPACE);
            if (rootRes.isKeyless()) {
                throw error(NestErrorDefinitions.ROOT_KEY_REQUIRED, Map.of(ARG_ROOT_ALIAS, root.from()));
            }
            List<String> rootKey = rootRes.key();
            List<TreeNode> top = buildTop(declared, root.from(), rootKey);
            List<TreeNode> all = flatten(top);

            checkAllPaths(top, all);
            for (TreeNode node : all) {
                resolveDirectionAndSplit(node);
            }
            checkFlatFieldConflicts(root.from(), List.of(), top);
            checkRollupFieldConflicts(root.from(), List.of(), top);
            checkRollupOnReference(all);

            List<String> rootIdentity = resolveRootIdentity(rootKey, top);
            resolveNonLeafIdentities(all);
            resolveArrayKeys(all);
            checkReferencedLevelsAreLeaves(all);
            checkAppendMode(root, all);

            Map<List<String>, AnalyzedNode> analyzed = new LinkedHashMap<>();
            for (TreeNode node : all) {
                analyzed.put(node.pathId, new AnalyzedNode(
                        node.pathId, node.split, node.referenced, node.identity, node.arrayKey));
            }
            return new Analysis(rootKey, rootIdentity, analyzed);
        }

        private static List<Embed> childrenOf(List<Embed> embeds) {
            return embeds == null ? List.of() : embeds;
        }

        private List<TreeNode> buildTop(List<Embed> declared, String rootAlias, List<String> rootKey) {
            List<TreeNode> top = new ArrayList<>(declared.size());
            for (Embed embed : declared) {
                top.add(buildNode(embed, List.of(), rootAlias, rootKey));
            }
            return top;
        }

        private TreeNode buildNode(Embed embed, List<String> parentPathId, String parentAlias,
                List<String> parentKey) {
            List<String> pathId = new ArrayList<>(parentPathId.size() + 1);
            pathId.addAll(parentPathId);
            pathId.add(embed.treeSegment());
            List<String> immutablePath = List.copyOf(pathId);
            List<TreeNode> children = new ArrayList<>();
            for (Embed child : childrenOf(embed.embed())) {
                children.add(buildNode(child, immutablePath, embed.from(), embed.key()));
            }
            return new TreeNode(embed, immutablePath, parentPathId, parentAlias, parentKey,
                    List.copyOf(children));
        }

        private List<TreeNode> flatten(List<TreeNode> nodes) {
            List<TreeNode> flat = new ArrayList<>();
            for (TreeNode node : nodes) {
                flat.addAll(flatten(node.children));
                flat.add(node);
            }
            return flat;
        }

        private void checkAllPaths(List<TreeNode> top, List<TreeNode> all) {
            checkPaths(top);
            for (TreeNode node : all) {
                checkPaths(node.children);
            }
        }

        private void checkPaths(List<TreeNode> children) {
            Map<String, TreeNode> stateSegments = new LinkedHashMap<>();
            for (TreeNode child : children) {
                TreeNode existing = stateSegments.putIfAbsent(child.embed.treeSegment(), child);
                if (existing != null) {
                    throw segmentConflict(existing, child);
                }
            }
            checkNestedPathOverlaps(children);
        }

        private TapstateException segmentConflict(TreeNode existing, TreeNode duplicate) {
            if (existing.embed.as() == EmbedAs.FLAT && duplicate.embed.as() == EmbedAs.FLAT
                    && existing.embed.from().equals(duplicate.embed.from())) {
                return error(NestErrorDefinitions.FLAT_EMBED_ALIAS_CONFLICT,
                        Map.of("parentPath", renderPath(duplicate.parentPathId),
                                "alias", duplicate.embed.from()));
            }
            return error(NestErrorDefinitions.EMBED_PATH_CONFLICT,
                    Map.of("path", duplicate.embed.treeSegment(),
                            "embedPathA", renderPath(existing.pathId),
                            "embedPathB", renderPath(duplicate.pathId)));
        }

        private void checkNestedPathOverlaps(List<TreeNode> children) {
            for (int i = 0; i < children.size(); i++) {
                String pathA = children.get(i).embed.path();
                if (pathA == null) {
                    continue;
                }
                for (int j = i + 1; j < children.size(); j++) {
                    String pathB = children.get(j).embed.path();
                    if (pathB != null && pathsOverlap(pathA, pathB)) {
                        List<String> segA = segments(pathA);
                        List<String> segB = segments(pathB);
                        String shorter = String.join(PATH_SEPARATOR, segA.size() <= segB.size() ? segA : segB);
                        throw error(NestErrorDefinitions.EMBED_PATH_CONFLICT,
                                Map.of("path", shorter,
                                        "embedPathA", renderPath(children.get(i).pathId),
                                        "embedPathB", renderPath(children.get(j).pathId)));
                    }
                }
            }
        }

        private void resolveDirectionAndSplit(TreeNode node) {
            if (node.embed.hasAlternatives()) {
                checkAlternativesPointAtTheChild(node);
                node.directionKnown = true;
                node.referenced = true;
                node.split = new NestJoinSplit.SplitResult(
                        NestJoinSplit.Direction.REFERENCE, node.embed.on(), List.of());
                return;
            }
            KeyResolution parentRes = resolveKey(
                    node.parentAlias, node.parentKey, renderPath(node.parentPathId));
            if (parentRes.isUndiscovered()) {
                return;
            }
            if (parentRes.isKeyless()) {
                node.directionKnown = true;
                node.referenced = false;
                node.split = NestJoinSplit.split(node.embed.on(), null, null).orElseThrow();
                return;
            }
            resolveAgainstParentKey(node, parentRes.key());
        }

        private void resolveAgainstParentKey(TreeNode node, List<String> parentKey) {
            if (NestJoinSplit.coversParentKey(node.embed.on(), parentKey)) {
                node.split = NestJoinSplit.split(node.embed.on(), parentKey, null).orElseThrow();
                node.referenced = false;
                node.directionKnown = true;
                return;
            }
            KeyResolution childRes = resolveKey(
                    node.embed.from(), node.embed.key(), renderPath(node.pathId));
            if (childRes.isUndiscovered()) {
                return;
            }
            Optional<NestJoinSplit.SplitResult> split =
                    NestJoinSplit.split(node.embed.on(), parentKey, childRes.key());
            if (split.isEmpty()) {
                Set<String> parentSide = new LinkedHashSet<>(node.embed.on().values());
                throw error(NestErrorDefinitions.EMBED_TARGET_NOT_PARENT_KEY,
                        Map.of(ARG_EMBED_PATH, renderPath(node.pathId),
                                ARG_FIELDS, String.join(", ", parentSide),
                                "parentKey", String.join(", ", parentKey)));
            }
            node.split = split.get();
            node.referenced = split.get().isReference();
            node.directionKnown = true;
        }

        private void checkAlternativesPointAtTheChild(TreeNode node) {
            KeyResolution parentRes = resolveKey(
                    node.parentAlias, node.parentKey, renderPath(node.parentPathId));
            List<String> parentKey = parentRes.key();
            if (parentKey == null) {
                return;
            }
            for (Map<String, String> alternative : node.embed.alternatives()) {
                if (NestJoinSplit.coversParentKey(alternative, parentKey)) {
                    throw error(NestErrorDefinitions.OR_ON_NOT_A_REFERENCE,
                            Map.of(ARG_EMBED_PATH, renderPath(node.pathId),
                                    ARG_FIELDS, String.join(", ", alternative.values()),
                                    "parentKey", String.join(", ", parentKey)));
                }
            }
        }

        private void checkFlatFieldConflicts(String parentAlias, List<String> parentPathId,
                List<TreeNode> children) {
            Map<String, String> occupied = occupiedParentFields(parentAlias, parentPathId, children);
            for (TreeNode child : children) {
                if (child.embed.as() != EmbedAs.FLAT) {
                    continue;
                }
                Map<String, String> contributed = knownFlatOutput(child);
                Map<String, String> found = conflicts(contributed.keySet(), occupied);
                if (!found.isEmpty()) {
                    throw flatFieldConflict(child, found);
                }
                contributed.keySet().forEach(field -> occupied.put(field, renderPath(child.pathId)));
            }
            for (TreeNode child : children) {
                checkFlatFieldConflicts(child.embed.from(), child.pathId, child.children);
            }
        }

        private Map<String, String> occupiedParentFields(String parentAlias, List<String> parentPathId,
                List<TreeNode> children) {
            Map<String, String> occupied = new LinkedHashMap<>();
            NestTableMeta parent = tables.apply(parentAlias);
            if (parent != null) {
                for (String field : new TreeSet<>(parent.fields())) {
                    occupied.putIfAbsent(field, renderPath(parentPathId) + " row");
                }
            }
            for (TreeNode child : children) {
                if (child.embed.path() != null) {
                    occupied.putIfAbsent(child.embed.path(), renderPath(child.pathId));
                }
            }
            return occupied;
        }

        private Map<String, String> knownFlatOutput(TreeNode node) {
            Map<String, String> output = new LinkedHashMap<>();
            NestTableMeta table = tables.apply(node.embed.from());
            if (table != null) {
                for (String field : new TreeSet<>(table.fields())) {
                    output.putIfAbsent(field, renderPath(node.pathId) + " row");
                }
            }
            for (TreeNode child : node.children) {
                Map<String, String> contributed = child.embed.as() == EmbedAs.FLAT
                        ? knownFlatOutput(child) : renderedOutput(child);
                Map<String, String> collisions = conflicts(contributed.keySet(), output);
                if (!collisions.isEmpty()) {
                    throw flatFieldConflict(child.embed.as() == EmbedAs.FLAT ? child : node, collisions);
                }
                contributed.forEach(output::put);
            }
            return output;
        }

        private Map<String, String> renderedOutput(TreeNode child) {
            Map<String, String> output = new LinkedHashMap<>();
            if (child.embed.path() != null) {
                output.put(child.embed.path(), renderPath(child.pathId));
            }
            for (String field : child.embed.rollupFields().keySet()) {
                output.put(field, renderPath(child.pathId) + " rollup field");
            }
            return output;
        }

        private void checkRollupFieldConflicts(String parentAlias, List<String> parentPathId,
                List<TreeNode> children) {
            String level = renderPath(parentPathId);
            Map<String, String> occupied = occupiedParentFields(parentAlias, parentPathId, children);
            for (TreeNode child : children) {
                if (child.embed.as() == EmbedAs.FLAT) {
                    knownFlatOutput(child).keySet()
                            .forEach(field -> occupied.putIfAbsent(field, renderPath(child.pathId)));
                }
            }
            for (TreeNode child : children) {
                checkChildRollupFields(child, level, occupied);
            }
            for (TreeNode child : children) {
                checkRollupFieldConflicts(child.embed.from(), child.pathId, child.children);
            }
        }

        private void checkChildRollupFields(TreeNode child, String level, Map<String, String> occupied) {
            for (String field : child.embed.rollupFields().keySet()) {
                for (Map.Entry<String, String> taken : occupied.entrySet()) {
                    if (pathsOverlap(field, taken.getKey())) {
                        throw error(NestErrorDefinitions.ROLLUP_FIELD_CONFLICT,
                                Map.of("field", field, "level", level, "other", taken.getValue()));
                    }
                }
                occupied.put(field, renderPath(child.pathId) + " rollup field");
            }
        }

        private void checkRollupOnReference(List<TreeNode> all) {
            for (TreeNode node : all) {
                boolean hasRollup = node.embed.as() == EmbedAs.ROLLUP
                        || !node.embed.rollupFields().isEmpty();
                if (node.directionKnown && node.referenced && hasRollup) {
                    throw error(NestErrorDefinitions.ROLLUP_ON_REFERENCE_EMBED,
                            Map.of(ARG_EMBED_PATH, renderPath(node.pathId)));
                }
            }
        }

        private List<String> resolveRootIdentity(List<String> rootKey, List<TreeNode> top) {
            List<TreeNode> claiming = claimants(top);
            if (rootKey == null && claiming.isEmpty()) {
                return List.of();
            }
            return identityOf(ROOT_NAMESPACE, rootKey, claiming);
        }

        private void resolveNonLeafIdentities(List<TreeNode> all) {
            for (TreeNode node : all) {
                if (node.children.isEmpty()) {
                    continue;
                }
                List<TreeNode> claiming = claimants(node.children);
                if (!claiming.isEmpty()) {
                    node.identity = identityOf(renderPath(node.pathId), null, claiming);
                } else {
                    resolveUnclaimedParentIdentity(node);
                }
            }
        }

        private void resolveUnclaimedParentIdentity(TreeNode node) {
            KeyResolution keyRes = resolveKey(
                    node.embed.from(), node.embed.key(), renderPath(node.pathId));
            if (keyRes.key() != null) {
                node.identity = keyRes.key();
            } else if (keyRes.isKeyless() && (strictUndiscovered || !node.referenced)) {
                throw arrayKeyUnresolvable(node);
            }
        }

        private void resolveArrayKeys(List<TreeNode> all) {
            for (TreeNode node : all) {
                resolveArrayKey(node);
            }
        }

        private void resolveArrayKey(TreeNode node) {
            List<String> declared = node.embed.arrayKey();
            if (declared != null && !declared.isEmpty()) {
                node.arrayKey = declared;
                return;
            }
            if (!requiresRowKeyCheck(node)) {
                return;
            }
            KeyResolution keyRes = resolveKey(
                    node.embed.from(), node.embed.key(), renderPath(node.pathId));
            if (keyRes.key() != null) {
                node.arrayKey = keyRes.key();
            } else if (keyRes.isKeyless()) {
                throw arrayKeyUnresolvable(node);
            }
        }

        private boolean requiresRowKeyCheck(TreeNode node) {
            if (strictUndiscovered) {
                return true;
            }
            if (node.directionKnown && node.referenced) {
                return false;
            }
            return node.embed.as() == EmbedAs.ARRAY
                    || node.embed.as() == EmbedAs.ROLLUP
                    || !node.children.isEmpty();
        }

        private List<TreeNode> claimants(List<TreeNode> children) {
            List<TreeNode> claiming = new ArrayList<>();
            for (TreeNode child : children) {
                if (child.directionKnown && !child.referenced) {
                    claiming.add(child);
                }
            }
            return claiming;
        }

        private List<String> identityOf(String owner, List<String> rootKey, List<TreeNode> children) {
            List<List<String>> claims = new ArrayList<>();
            if (rootKey != null) {
                claims.add(rootKey);
            }
            for (TreeNode child : children) {
                claims.add(List.copyOf(new LinkedHashSet<>(child.split.parentKeyFields())));
            }
            List<String> chosen = claims.getFirst();
            Set<String> expected = new LinkedHashSet<>(chosen);
            Set<String> named = new TreeSet<>();
            boolean agreed = true;
            for (List<String> claim : claims) {
                named.addAll(claim);
                agreed &= new LinkedHashSet<>(claim).equals(expected);
            }
            if (!agreed) {
                throw error(NestErrorDefinitions.SIBLING_EMBEDS_TARGET_DIFFERENT_PARENT_KEYS,
                        Map.of(ARG_EMBED_PATH, owner, ARG_FIELDS, String.join(", ", named)));
            }
            return chosen;
        }

        private void checkReferencedLevelsAreLeaves(List<TreeNode> all) {
            for (TreeNode node : all) {
                if (!node.directionKnown || !node.referenced || node.children.isEmpty()) {
                    continue;
                }
                List<String> beneath = new ArrayList<>(node.children.size());
                for (TreeNode child : node.children) {
                    beneath.add(renderPath(child.pathId));
                }
                throw error(NestErrorDefinitions.REFERENCED_LEVEL_CARRIES_EMBEDS,
                        Map.of(ARG_EMBED_PATH, renderPath(node.pathId),
                                ARG_TABLE, tableNameOf(node.embed.from()),
                                "children", String.join(", ", beneath)));
            }
        }

        private void checkAppendMode(NestRoot root, List<TreeNode> all) {
            if (!WriteMode.APPEND.yaml().equals(root.mode())) {
                return;
            }
            for (TreeNode node : all) {
                if (Boolean.TRUE.equals(node.embed.trackKeyChanges())) {
                    throw error(NestErrorDefinitions.APPEND_MODE_CONFLICTS_WITH_KEY_TRACKING,
                            Map.of(ARG_ROOT_ALIAS, root.from(), ARG_EMBED_PATH, renderPath(node.pathId)));
                }
            }
            if (Boolean.TRUE.equals(root.trackKeyChanges())) {
                throw error(NestErrorDefinitions.APPEND_MODE_CONFLICTS_WITH_KEY_TRACKING,
                        Map.of(ARG_ROOT_ALIAS, root.from(), ARG_EMBED_PATH, ROOT_NAMESPACE));
            }
        }

        private KeyResolution resolveKey(String alias, List<String> declared, String owner) {
            if (declared != null && !declared.isEmpty()) {
                return KeyResolution.resolved(declared);
            }
            NestTableMeta table = tables.apply(alias);
            if (table == null) {
                if (strictUndiscovered) {
                    throw new IllegalStateException("nest alias '" + alias + "' resolves to no table");
                }
                return KeyResolution.undiscovered();
            }
            if (!table.primaryKey().isEmpty()) {
                return KeyResolution.resolved(table.primaryKey());
            }
            List<List<String>> unique = table.uniqueIndexes();
            if (unique.size() == 1) {
                return KeyResolution.resolved(unique.getFirst());
            }
            if (unique.size() > 1) {
                throw ambiguousKey(owner, tableNameOf(alias, table), unique);
            }
            return KeyResolution.keyless();
        }

        private TapstateException ambiguousKey(String owner, String tableName, List<List<String>> unique) {
            List<String> candidates = new ArrayList<>(unique.size());
            for (List<String> index : unique) {
                candidates.add("(" + String.join(", ", index) + ")");
            }
            return error(NestErrorDefinitions.KEY_AMBIGUOUS,
                    Map.of(ARG_EMBED_PATH, owner, ARG_TABLE, tableName,
                            "candidates", String.join(", ", candidates)));
        }

        private TapstateException arrayKeyUnresolvable(TreeNode node) {
            return error(NestErrorDefinitions.ARRAY_KEY_UNRESOLVABLE,
                    Map.of(ARG_EMBED_PATH, renderPath(node.pathId), ARG_TABLE, tableNameOf(node.embed.from())));
        }

        private TapstateException flatFieldConflict(TreeNode flat, Map<String, String> found) {
            return error(NestErrorDefinitions.FLAT_FIELD_CONFLICT,
                    Map.of(ARG_EMBED_PATH, renderPath(flat.pathId),
                            ARG_FIELDS, String.join(", ", found.keySet()),
                            "occupiedBy", String.join(", ", new TreeSet<>(found.values()))));
        }

        private Map<String, String> conflicts(Set<String> candidates, Map<String, String> occupied) {
            Map<String, String> found = new LinkedHashMap<>();
            for (String candidate : new TreeSet<>(candidates)) {
                String owner = firstOverlappingOwner(candidate, occupied);
                if (owner != null) {
                    found.put(candidate, owner);
                }
            }
            return found;
        }

        private String firstOverlappingOwner(String candidate, Map<String, String> occupied) {
            for (String existing : new TreeSet<>(occupied.keySet())) {
                if (pathsOverlap(candidate, existing)) {
                    return occupied.get(existing);
                }
            }
            return null;
        }

        private String tableNameOf(String alias) {
            return tableNameOf(alias, tables.apply(alias));
        }

        private static String tableNameOf(String alias, NestTableMeta table) {
            return table == null || table.name().isEmpty() ? alias : table.name();
        }

        private TapstateException error(ProductErrorDefinition definition, Map<String, Object> args) {
            return new TapstateException(errorMapper.apply(definition), args, null);
        }
    }
}
