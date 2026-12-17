package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.RollupFold;
import io.tapstate.core.dsl.aggregate.RollupElement;
import io.tapstate.core.dsl.aggregate.RollupSpec;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.*;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;

import static io.tapstate.core.validation.ValidationRootCheck.*;

/**
 * One independently read object/array tree, followed by actual target traversal. No production
 * transformation, target-derived source value or restored state is used. Caller admits native
 * readers, codecs and rule scratch separately before this bounded logical root starts. Full
 * configuration preflight, timing confirmation, result publication and run control are separate.
 */
public final class ValidationNestTree {
    public record Context(ValidationObservation root, ValidationNestScope scope, String readId) {}
    public record Row(ValidationRootReader.Source source, ValidationStaticMap.Projection projection) {
        public Row {
            Objects.requireNonNull(source, "source"); Objects.requireNonNull(projection, "projection");
            if (source.row().working() != projection.row()) throw invalid("rowProjection");
        }
    }
    @FunctionalInterface public interface Rule {
        /**
         * Evidence uses the original root and this exact context scope. Array rules first run at
         * their unkeyed array path to decide participation; included rows are then rebound to their
         * validated element identity. Rules do not perform nested relationship reads.
         */
        Row apply(Context context, ValidationValues.Row original);
    }
    /** Source bindings read original physical row fields, before static projection can rename/drop them. */
    public record ArrayKeys(ValidationKeyBinding sourceRow, ValidationKeyBinding sourceElement,
                            ValidationKeyBinding targetElement, Optional<ValidationKeyBinding> targetRow,
                            boolean projectedIdentity) {
        public ArrayKeys(ValidationKeyBinding sourceRow, ValidationKeyBinding sourceElement,
                ValidationKeyBinding targetElement, Optional<ValidationKeyBinding> targetRow) {
            this(sourceRow,sourceElement,targetElement,targetRow,false);
        }
        public ArrayKeys {
            Objects.requireNonNull(sourceRow, "sourceRow"); Objects.requireNonNull(sourceElement, "sourceElement");
            Objects.requireNonNull(targetElement, "targetElement"); Objects.requireNonNull(targetRow, "targetRow");
            keyDomains(sourceElement, targetElement); targetRow.ifPresent(target -> keyDomains(sourceRow, target));
        }
    }
    public record FlatKeys(ValidationKeyBinding source, ValidationKeyBinding target) {
        public FlatKeys { keyDomains(source, target); }
    }

    public record Contribution(List<String> fields, List<RollupSpec> rollups,
                               Map<String, Set<List<String>>> inputs, Set<String> references) {
        public Contribution(List<String> fields, List<RollupSpec> rollups) {
            this(fields, rollups, Map.of(), Set.of());
        }

        public Contribution {
            fields = List.copyOf(fields);
            rollups = List.copyOf(rollups);
            inputs = Map.copyOf(inputs);
            references = Set.copyOf(references);
        }
    }

    public record Binding(ValidationNestLookupBinding lookup, ValidationNestRelationRead.Queries queries,
                          Rule rule, Optional<ArrayKeys> arrayKeys, Optional<FlatKeys> flatKeys) {
        public Binding(ValidationNestLookupBinding lookup, ValidationNestRelationRead.Queries queries,
                Rule rule, Optional<ArrayKeys> arrayKeys) {
            this(lookup, queries, rule, arrayKeys, Optional.empty());
        }

        public Binding {
            Objects.requireNonNull(lookup, "lookup"); Objects.requireNonNull(queries, "queries");
            Objects.requireNonNull(rule, "rule"); Objects.requireNonNull(arrayKeys, "arrayKeys");
            Objects.requireNonNull(flatKeys, "flatKeys");
            if (lookup.relation().shape() != EmbedAs.FLAT && flatKeys.isPresent()) throw invalid("flatKeys");
            if ((lookup.relation().shape() == EmbedAs.ARRAY) != arrayKeys.isPresent()) throw invalid("arrayKeys");
        }
    }
    public record Limits(ValidationValues.Limits row, long bytes, long operations, long checkOperations,
                         int queries, int rows, int depth, int elements, ValidationRootCheck.Limits result) {
        public Limits {
            Objects.requireNonNull(row, "row"); Objects.requireNonNull(result, "result");
            new ValidationNestBudget.Limits(bytes, operations, queries, rows, depth);
            if (checkOperations < 1 || checkOperations > operations || elements < 1 || elements > 65536) throw invalid("limits");
        }
    }
    private final ValidationNestObjectProjection.Scope scope;
    private final ValidationNestRelations.Plan plan;
    private final ValidationNestObjectProjection.RootKeys rootKeys;
    private final Map<List<String>, Binding> bindings;
    private final Limits limits;
    private final Set<String> containers;
    private final BiPredicate<String, String> compatible;
    private final ValidationStaticMap identity;
    private final Optional<ValidationFieldCheck.GeneratedId> generatedId;
    private final Map<List<String>, Contribution> contributions;
    private final Set<List<String>> flatObjects = new HashSet<>();
    private final Optional<ValidationNestFilter> filter;
    private final RollupFold.Validation rollups;
    private final RootStages rootStages;

    public record MemberProjection(String stepId, String path, String output,
            Function<List<Map<String,Object>>,Object> evaluate) {}

    /** Root relationship stages share one physical root. A map applies only to final root values. */
    public record RootStages(int firstChildren, Optional<ValidationStaticMap> outputMap, long prefixBytes,
                             Optional<MemberProjection> computed) {
        public RootStages(int firstChildren, Optional<ValidationStaticMap> outputMap, long prefixBytes) {
            this(firstChildren,outputMap,prefixBytes,Optional.empty());
        }
        public RootStages {
            Objects.requireNonNull(outputMap, "outputMap");
            if (firstChildren < 0 || prefixBytes < 0) throw invalid("rootStages");
        }
    }

    public ValidationNestTree(ValidationNestObjectProjection.Scope scope, ValidationNestRelations.Plan plan,
            ValidationNestObjectProjection.RootKeys rootKeys, Map<List<String>, Binding> bindings, Limits limits,
            Set<String> containers, BiPredicate<String, String> compatible) {
        this(scope, plan, rootKeys, bindings, limits, containers, compatible, Optional.empty());
    }

    public ValidationNestTree(ValidationNestObjectProjection.Scope scope, ValidationNestRelations.Plan plan,
            ValidationNestObjectProjection.RootKeys rootKeys, Map<List<String>, Binding> bindings, Limits limits,
            Set<String> containers, BiPredicate<String, String> compatible, Optional<ValidationFieldCheck.GeneratedId> generatedId) {
        this(scope, plan, rootKeys, bindings, limits, containers, compatible, generatedId, Map.of(), Optional.empty(), new RollupFold.Validation(), new RootStages(0, Optional.empty(), 0));
    }

    public static ValidationNestTree forFull(ValidationNestObjectProjection.Scope scope, ValidationNestRelations.Plan plan,
            ValidationNestObjectProjection.RootKeys rootKeys, Map<List<String>, Binding> bindings, Limits limits,
            Set<String> containers, BiPredicate<String, String> compatible, Optional<ValidationFieldCheck.GeneratedId> generatedId,
            Map<List<String>, Contribution> contributions) {
        return forFull(scope, plan, rootKeys, bindings, limits, containers, compatible, generatedId, contributions, Optional.empty());
    }

    public static ValidationNestTree forFull(ValidationNestObjectProjection.Scope scope, ValidationNestRelations.Plan plan,
            ValidationNestObjectProjection.RootKeys rootKeys, Map<List<String>, Binding> bindings, Limits limits,
            Set<String> containers, BiPredicate<String, String> compatible, Optional<ValidationFieldCheck.GeneratedId> generatedId,
            Map<List<String>, Contribution> contributions, Optional<ValidationNestFilter> filter) {
        var rollups = new RollupFold.Validation();
        contributions.values().forEach(contribution -> contribution.rollups().forEach(rollups::prepare));
        return forFull(scope, plan, rootKeys, bindings, limits, containers, compatible, generatedId, contributions, filter,
                rollups, new RootStages(0, Optional.empty(), 0));
    }

    public static ValidationNestTree forFull(ValidationNestObjectProjection.Scope scope, ValidationNestRelations.Plan plan,
            ValidationNestObjectProjection.RootKeys rootKeys, Map<List<String>, Binding> bindings, Limits limits,
            Set<String> containers, BiPredicate<String, String> compatible, Optional<ValidationFieldCheck.GeneratedId> generatedId,
            Map<List<String>, Contribution> contributions, Optional<ValidationNestFilter> filter, RollupFold.Validation rollups,
            RootStages rootStages) {
        return new ValidationNestTree(scope, plan, rootKeys, bindings, limits, containers, compatible, generatedId,
                Map.copyOf(contributions), filter, rollups, rootStages);
    }

    private ValidationNestTree(ValidationNestObjectProjection.Scope scope, ValidationNestRelations.Plan plan,
            ValidationNestObjectProjection.RootKeys rootKeys, Map<List<String>, Binding> bindings, Limits limits,
            Set<String> containers, BiPredicate<String, String> compatible, Optional<ValidationFieldCheck.GeneratedId> generatedId,
            Map<List<String>, Contribution> contributions, Optional<ValidationNestFilter> filter, RollupFold.Validation rollups,
            RootStages rootStages) {
        this.rollups = Objects.requireNonNull(rollups, "rollups");
        this.rootStages = rootStages;
        if (rootStages.firstChildren() > 0 && rootStages.firstChildren() >= plan.children().size())
            throw invalid("rootStages");
        this.filter = Objects.requireNonNull(filter);
        this.contributions = contributions;
        this.generatedId = Objects.requireNonNull(generatedId, "generatedId");
        this.scope = Objects.requireNonNull(scope, "scope"); this.plan = Objects.requireNonNull(plan, "plan");
        this.rootKeys = Objects.requireNonNull(rootKeys, "rootKeys"); this.limits = Objects.requireNonNull(limits, "limits");
        this.compatible = Objects.requireNonNull(compatible, "compatible");
        if (bindings == null || bindings.size() > 256 || containers == null || containers.size() > 32) throw invalid("bindings");
        var copy = new LinkedHashMap<List<String>, Binding>();
        bindings.forEach((path, binding) -> copy.put(List.copyOf(path), Objects.requireNonNull(binding, "binding")));
        this.bindings = Map.copyOf(copy); this.containers = Set.copyOf(containers);
        this.containers.forEach(type -> ValidationError.fieldName(type, "tree.containerType"));
        var used = new LinkedHashSet<List<String>>(); validate(plan.children(), used, 2, false);
        if (!used.equals(this.bindings.keySet())) throw invalid("extraBinding");
        identity = ValidationStaticMap.compile(plan.node(), new TransformBody.MapProjection(Map.of()), limits.row());
    }

    public ValidationRootCheck read(ValidationObservation root, ValidationRootReader.Query sourceQuery,
            ValidationRootReader.Query targetQuery, Clock clock, Runnable requireAuthorized, Rule rootRule,
            Function<ValidationValues.Row, ValidationRootReader.Target> targetRule) {
        return read(root,sourceQuery,targetQuery,clock,requireAuthorized,rootRule,targetRule,ValidationMethod.FULL_COLUMN,false);
    }

    /** Consume the complete ordered root groups once. Only child predicates open independent native lookups. */
    public ValidationRootCheck readOrdered(ValidationObservation root, ValidationOrderedMerge.Pair pair, ValidationMethod method,
            Clock clock, Runnable guard, Rule source, Function<ValidationValues.Row, ValidationRootReader.Target> target) {
        if (pair.source().map(group -> group.occurrences() > 1).orElse(false)
                || pair.target().map(group -> group.occurrences() > 1).orElse(false))
            return ValidationRootReader.readOrderedDirect(root,method,pair,limits.result(),guard,
                    (values,result) -> { throw invalid("duplicateContent"); });
        return read(root,ordered(pair.source(),pair.sourceRead()),ordered(pair.target(),pair.targetRead()),
                clock,guard,source,target,method,true);
    }

    private static ValidationRootReader.Query ordered(Optional<ValidationOrderedGroups.Group> group, ValidationCheckEvent.ReadBoundary read) {
        return new ValidationRootReader.Query(read.readId(),read.contractVersion(),()->new ValidationRelationReader.OrderedRow(group,read));
    }

    private ValidationRootCheck read(ValidationObservation root, ValidationRootReader.Query sourceQuery,
            ValidationRootReader.Query targetQuery, Clock clock, Runnable requireAuthorized, Rule rootRule,
            Function<ValidationValues.Row, ValidationRootReader.Target> targetRule, ValidationMethod method, boolean ordered) {
        if (!root.run().equals(scope.run()) || !root.root().mappingId().equals(scope.mapping())
                || !root.root().outputId().equals(scope.output()) || !root.root().ancestors().isEmpty()) throw invalid("root");
        Objects.requireNonNull(rootRule, "rootRule"); Objects.requireNonNull(targetRule, "targetRule");
        if (sourceQuery.readId().equals(targetQuery.readId())) throw invalid("rootReadIds");
        var session = new Session(root, sourceQuery.readId(), clock, requireAuthorized, method, ordered);
        try {
            var nodes = new IdentityHashMap<ValidationValues.Row, Node>();
            return ValidationRootReader.read(root, method, session.query(sourceQuery, true), session.query(targetQuery, false),
                    new ValidationRelationRows.Limits(limits.bytes(), limits.row()), limits.result(), clock, requireAuthorized, raw -> {
                        session.budget.row(root); session.budget.reserve(raw.accountedBytes() + rootStages.prefixBytes());
                        var classified = session.classify(rootRule, new ValidationNestScope(root), sourceQuery.readId(), raw);
                        if (classified.source().row().disposition() != ValidationRelationRows.Disposition.INCLUDED) return classified.source();
                        var physical = classified.source().row().physical().orElseThrow(() -> invalid("rootPhysicalIdentity"));
                        session.budget.reserve(3L * ValidationKey.MAX_KEY_BYTES);
                        if (!physical.keyFields().equals(rootKeys.physical().components().stream().map(ValidationKeyBinding.Component::path).toList())
                                || !bound(rootKeys.physical().read(raw)).equals(physical.actualKey())
                                || !bound(rootKeys.original().read(raw)).equals(root.root().rootKey())
                                || !bound(rootKeys.projected().read(classified.projection().row())).equals(root.root().rootKey())) throw invalid("rootIdentity");
                        var node = session.rootNode(new ValidationNestScope(root), new SampledSide(physical, raw, sourceQuery.readId()),
                                classified.projection());
                        session.budget.reserve(128); nodes.put(raw, node);
                        return session.source(node, filter);
                    }, raw -> {
                        session.budget.row(root); session.budget.reserve(raw.accountedBytes());
                        var target = Objects.requireNonNull(targetRule.apply(raw), "target classification");
                        session.budget.reserve(128L + (target.working() == raw ? 0 : target.working().accountedBytes())
                                + target.physical().retainedBytes());
                        return target;
                    }, (pair, result) -> {
                        session.budget.read(pair.sourceRead()); session.budget.read(pair.targetRead());
                        var node = nodes.get(pair.source().original());
                        if (node == null || node.view.row() != pair.source().working()) throw invalid("rootNode");
                        var physical = new ValidationCheckEvent.Side(pair.target().physical().orElseThrow(() -> invalid("targetIdentity")),
                                pair.target().original(), 1, ValidationCheckEvent.GroupStatus.COMPLETE, pair.targetRead());
                        if (ordered) result.comparisonRule(plan.node());
                        session.check(node, pair.target().working(), physical, result);
                    });
        } catch (RuntimeException | Error error) { session.budget.abort(error); throw error; }
    }

    /** The ordered count cursor already owns the actual parent row; only child lookups happen here. */
    public boolean countParticipation(ValidationObservation root, String sourceReadId, ValidationValues.Row raw,
            Clock clock, Runnable guard, Rule source) {
        return countRows(root, sourceReadId, raw, clock, guard, source, null) != 0;
    }

    /** Count only complete, independently identified members in the single admitted gather. */
    public long countExpandedMembers(ValidationObservation root, String sourceReadId, ValidationValues.Row raw,
            Clock clock, Runnable guard, Rule source, String ordinal) {
        if (filter.isPresent() || plan.children().size() != 1) throw invalid("expandedArray");
        var child = plan.children().getFirst();
        if (child.shape() != EmbedAs.ARRAY || !child.children().isEmpty()
                || child.direction() != ValidationNestRelations.Direction.GATHER) throw invalid("expandedArray");
        return countRows(root, sourceReadId, raw, clock, guard, source, Objects.requireNonNull(ordinal));
    }

    private long countRows(ValidationObservation root, String sourceReadId, ValidationValues.Row raw,
            Clock clock, Runnable guard, Rule source, String ordinal) {
        var session = new Session(root, sourceReadId, clock, guard, ValidationMethod.COUNT, false);
        try {
            session.budget.row(root);
            session.budget.reserve(raw.accountedBytes() + rootStages.prefixBytes());
            var scope = new ValidationNestScope(root);
            var classified = session.classify(source, scope, sourceReadId, raw);
            var physical = classified.source().row().physical().orElseThrow(() -> invalid("rootPhysicalIdentity"));
            if (classified.source().row().disposition() == ValidationRelationRows.Disposition.EXCLUDED) return 0;
            if (classified.source().row().disposition() == ValidationRelationRows.Disposition.INDETERMINATE)
                throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", physical.table()), null);
            var node = session.rootNode(scope, new SampledSide(physical, raw, sourceReadId), classified.projection());
            if (ordinal != null) {
                guard.run();
                if (!session.issues.isEmpty() || raw.fields().containsKey(ordinal) || node.children.size() != 1
                        || node.children.getFirst().array == null)
                    throw new TapstateException(ValidationError.READ_FAILED, Map.of("table", physical.table()), null);
                var groups = node.children.getFirst().array.groups();
                session.budget.operations(groups.size() + 1L);
                for (var group : groups) {
                    guard.run();
                    if (group.conflict()) throw new TapstateException(ValidationError.READ_FAILED,
                            Map.of("table", physical.table()), null);
                }
                return groups.size();
            }
            return switch (session.source(node, filter).row().disposition()) {
                case INCLUDED -> 1;
                case EXCLUDED -> 0;
                case INDETERMINATE -> throw new TapstateException(ValidationError.READ_FAILED,
                        Map.of("table", physical.table()), null);
            };
        } catch (RuntimeException | Error error) {
            session.budget.abort(error);
            throw error;
        }
    }

    private final class Session {
        private final ValidationObservation root;
        private final Clock clock;
        private final Runnable authorized;
        private final ValidationNestBudget budget;
        private final ValidationMethod method;
        private final Set<String> unkeyedReads = new HashSet<>();
        private final Map<Finding, ValidationRootReader.SourceIssue> issues = new LinkedHashMap<>();
        private final boolean ordered;
        Session(ValidationObservation root, String read, Clock clock, Runnable authorized, ValidationMethod method, boolean ordered) {
            this.ordered = ordered;
            this.method = method;
            this.root = root; this.clock = Objects.requireNonNull(clock, "clock"); this.authorized = Objects.requireNonNull(authorized, "authorized");
            budget = new ValidationNestBudget(root, read, new ValidationNestBudget.Limits(limits.bytes(), limits.operations(), limits.queries(), limits.rows(), limits.depth()), "nestTree");
            budget.reserve(plan.retainedBytes() + identity.retainedBytes());
        }
        ValidationRootReader.Source source(Node node, Optional<ValidationNestFilter> filter) {
            var disposition = ValidationRelationRows.Disposition.INCLUDED;
            List<Finding> uncertainty = List.of();
            if (filter.isPresent()) {
                var result = filter(node, filter.orElseThrow());
                if (result.problem() != null) {
                    disposition = ValidationRelationRows.Disposition.INDETERMINATE;
                    var sourceIssue = filterIssue(node, result.problem());
                    if (result.problem().kind() == ValidationPredicate.ProblemKind.UNAVAILABLE_FIELD) {
                        var dependency = sourceIssue.finding().location();
                        uncertainty = issues.values().stream().filter(existing -> existing.affected().stream()
                                        .anyMatch(affected -> affects(dependency, affected)))
                                .map(ValidationRootReader.SourceIssue::finding).toList();
                        if (uncertainty.isEmpty()) throw invalid("filterUnavailableWithoutSourceIssue");
                    } else {
                        issue(sourceIssue);
                        uncertainty = List.of(sourceIssue.finding());
                    }
                } else if (Boolean.FALSE.equals(result.matches())) {
                    disposition = ValidationRelationRows.Disposition.EXCLUDED;
                }
            }
            return new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(
                    disposition, node.view.row(), Optional.of(node.original.identity())), uncertainty, evidence());
        }

        ValidationRootReader.SourceIssue filterIssue(Node node, ValidationPredicate.Problem problem) {
            var scope = node.scope.observation().root();
            var path = problem.path();
            var sample = node.original;
            if (path.size() >= 2 && path.getFirst() instanceof String array && path.get(1) instanceof Integer member) {
                // The predicate ordinal follows the same complete groups used to build its source view.
                var branch = node.children.stream().filter(candidate -> path(candidate.relation).equals(List.of(array)))
                        .findFirst().orElseThrow(() -> invalid("filterMemberPath"));
                var group = branch.array.groups().get(member);
                var child = branch.members.get(group.samples().getFirst());
                scope = child.scope.observation().root();
                path = path.subList(2, path.size());
                sample = child.original;
            }
            var location = new Location(scope, path);
            var finding = new Finding(problem.kind() == ValidationPredicate.ProblemKind.MISSING_FIELD
                    ? Kind.SOURCE_FIELD_MISSING : Kind.SOURCE_FIELD_INVALID, location);
            return new ValidationRootReader.SourceIssue(finding, Optional.of(sample), List.of(location));
        }

        boolean affects(Location dependency, Location affected) {
            if (dependency.scope().equals(affected.scope())) {
                return starts(dependency.fieldPath(), affected.fieldPath()) || starts(affected.fieldPath(), dependency.fieldPath());
            }
            var dependencyAncestors = dependency.scope().ancestors();
            var affectedAncestors = affected.scope().ancestors();
            int depth = dependencyAncestors.size();
            return affectedAncestors.size() > depth && starts(affectedAncestors, dependencyAncestors)
                    && starts(affectedAncestors.get(depth).fieldPath(), dependency.fieldPath());
        }

        ValidationPredicate.Result filter(Node node, ValidationNestFilter filter) {
            budget.reserve(4L * limits.row().bytes());
            var fields = new LinkedHashMap<String, Object>();
            var unavailable = new LinkedHashSet<List<Object>>();
            long projectionBytes = 192 + 128L * filter.parentFields().stream().mapToInt(List::size).sum();
            if (projectionBytes > limits.row().bytes()) throw limit("filterProjection");
            for (var path : filter.parentFields()) {
                if (path.size() == 1 && filter.childFields().containsKey(path.getFirst())) continue;
                filterField(node, path, fields, unavailable, List.of());
            }
            for (var expected : filter.childFields().entrySet()) {
                String name = expected.getKey();
                var branch = node.children.stream().filter(candidate -> path(candidate.relation).equals(List.of(name)))
                        .findFirst().orElse(null);
                if (!known(node.view, name)) {
                    filterUnavailable(unavailable, List.of(name));
                } else if (branch == null) {
                    if (node.view.row().fields().get(name) instanceof List<?> knownEmpty && knownEmpty.isEmpty()) fields.put(name, List.of());
                    else filterUnavailable(unavailable, List.of(name));
                } else if (filter.sizedArrays().contains(name)
                        && branch.array.groups().stream().anyMatch(ValidationNestArrayMembers.SourceGroup::conflict)) {
                    filterUnavailable(unavailable, List.of(name));
                } else {
                    var members = new ArrayList<Map<String, Object>>();
                    long memberBytes = 192 + 128L * expected.getValue().stream().mapToInt(List::size).sum();
                    for (var group : branch.array.groups()) {
                        authorized.run();
                        budget.operations(1L + expected.getValue().size());
                        projectionBytes += memberBytes;
                        if (projectionBytes > limits.row().bytes()) throw limit("filterProjection");
                        if (group.conflict()) {
                            filterUnavailable(unavailable, List.of(name, members.size()));
                            members.add(Map.of());
                            continue;
                        }
                        var member = group.samples().getFirst();
                        var child = branch.members.get(member);
                        var projected = new LinkedHashMap<String, Object>();
                        var prefix = List.<Object>of(name, members.size());
                        for (var path : expected.getValue()) filterField(child, path, projected, unavailable, prefix);
                        members.add(projected);
                    }
                    fields.put(name, members);
                }
            }
            budget.operations(100_000L * filter.predicates().size());
            return filter.evaluate(ValidationValues.ownRow(fields, limits.row()), List.copyOf(unavailable), authorized);
        }

        void filterField(Node node, List<String> field, Map<String, Object> projected,
                Set<List<Object>> unavailable, List<Object> prefix) {
            budget.operations(1L + field.size() + node.children.size() + node.view.unavailablePaths().size());
            var mask = node.view.unavailablePaths().stream().filter(path -> !path.isEmpty() && starts(field, path)).findFirst();
            if (!known(node.view, field.getFirst()) || mask.isPresent()) {
                var dependency = new ArrayList<>(prefix);
                dependency.addAll(mask.orElseGet(() -> List.of(field.getFirst())));
                filterUnavailable(unavailable, dependency);
                return;
            }
            if (field.size() == 1) {
                String name = field.getFirst();
                if (node.view.row().fields().containsKey(name)) projected.put(name, node.view.row().fields().get(name));
                return;
            }
            for (var branch : node.children) {
                if (branch.child == null) continue;
                var object = path(branch.relation);
                if (field.size() <= object.size() || !starts(field, object)) continue;
                var childView = prefixes(projected, field.subList(0, object.size() + 1));
                var childPrefix = new ArrayList<>(prefix);
                childPrefix.addAll(object);
                filterField(branch.child, field.subList(object.size(), field.size()), childView, unavailable, childPrefix);
                return;
            }
        }

        void filterUnavailable(Set<List<Object>> unavailable, List<Object> path) {
            if (unavailable.size() == 256 && !unavailable.contains(path)) throw limit("filterProjection");
            unavailable.add(path);
        }

        ValidationRootReader.Query query(ValidationRootReader.Query query, boolean original) {
            return new ValidationRootReader.Query(query.readId(), query.contractVersion(), () -> {
                if (original) budget.originalQuery(query); else budget.prepare(root, () -> query);
                return query.open().get();
            });
        }
        Row classify(Rule rule, ValidationNestScope scope, String readId, ValidationValues.Row raw) {
            return retain(evaluate(rule, scope, readId, raw), scope);
        }
        Row evaluate(Rule rule, ValidationNestScope scope, String readId, ValidationValues.Row raw) {
            authorized.run();
            var row = Objects.requireNonNull(rule.apply(new Context(root, scope, readId), raw), "tree row");
            budget.reserve(row.projection().accountedBytes() + row.source().row().physical().map(ValidationPhysicalIdentity::retainedBytes).orElse(0L));
            if (row.source().evidence().observation() != null && !root.equals(row.source().evidence().observation())) throw invalid("ruleEvidenceScope");
            if (!row.source().evidence().reads().isEmpty()) throw invalid("ruleReadBoundary");
            for (var issue : row.source().evidence().issues()) {
                ruleLocation(scope, issue.finding().location());
                issue.sample().ifPresent(sample -> {
                    if (!sample.readId().equals(readId) || sample.row() != raw
                            || row.source().row().physical().isPresent() && !row.source().row().physical().orElseThrow().equals(sample.identity())) {
                        throw invalid("ruleEvidenceSample");
                    }
                });
                for (var affected : issue.affected()) ruleLocation(scope, affected);
            }
            for (var cause : row.source().uncertainty()) ruleLocation(scope, cause.location());
            return row;
        }
        Row retain(Row row, ValidationNestScope scope) {
            merge(row.source().evidence());
            if (row.source().row().disposition() == ValidationRelationRows.Disposition.INCLUDED)
                for (var path : row.projection().unavailablePaths()) requireCause(scope, path);
            return row;
        }
        void ruleLocation(ValidationNestScope scope, Location at) {
            budget.operations(1L + ValidationKey.MAX_KEY_BYTES + 1024L * (at.fieldPath().size() + scope.objectPath().size()));
            if (!at.scope().equals(scope.observation().root()) || !starts(at.fieldPath(), scope.objectPath())) throw invalid("ruleEvidenceScope");
        }
        Row memberRow(Row row, ValidationNestScope from, ValidationNestScope to) {
            var old = row.source();
            budget.reserve(512L + 4096L * (old.evidence().issues().size() + old.uncertainty().size()));
            var rebound = old.evidence().issues().stream().map(issue -> new ValidationRootReader.SourceIssue(
                    rebase(issue.finding(), from, to), issue.sample(), issue.affected().stream().map(at -> rebase(at, from, to)).toList())).toList();
            var evidence = new ValidationRootReader.SourceEvidence(root, old.evidence().reads(), rebound);
            return new Row(new ValidationRootReader.Source(old.row(), old.uncertainty().stream().map(cause -> rebase(cause, from, to)).toList(), evidence), row.projection());
        }
        Finding rebase(Finding finding, ValidationNestScope from, ValidationNestScope to) {
            return new Finding(finding.kind(), rebase(finding.location(), from, to), finding.multiplicity());
        }
        Location rebase(Location at, ValidationNestScope from, ValidationNestScope to) {
            ruleLocation(from, at);
            var path = new ArrayList<Object>(to.objectPath()); path.addAll(at.fieldPath().subList(from.objectPath().size(), at.fieldPath().size()));
            budget.reserve(128L + 1088L * path.size());
            return new Location(to.observation().root(), path);
        }
        Node rootNode(ValidationNestScope scope, SampledSide original, ValidationStaticMap.Projection input) {
            var children = plan.children();
            int split = rootStages.firstChildren();
            if (split == 0) return node(scope, original, input, children, 1);
            var first = node(scope, original, input, children.subList(0, split), 1);
            var next = node(scope, original, first.view, children.subList(split, children.size()), 1);
            budget.reserve(256L + 128L * (first.children.size() + next.children.size()
                    + first.flatChecks.size() + next.flatChecks.size() + first.liftedPaths.size() + next.liftedPaths.size()));
            var branches = new ArrayList<>(first.children);
            branches.addAll(next.children);
            var checks = new ArrayList<>(first.flatChecks);
            checks.addAll(next.flatChecks);
            var lifted = new LinkedHashSet<>(first.liftedPaths);
            lifted.addAll(next.liftedPaths);
            return new Node(scope, original, next.view, List.copyOf(branches), List.copyOf(checks), Set.copyOf(lifted));
        }

        Node node(ValidationNestScope scope, SampledSide original, ValidationStaticMap.Projection input,
                  List<ValidationNestRelations.Relation> relations, int depth) {
            authorized.run(); budget.depth(depth); budget.reserve(256L + input.accountedBytes());
            budget.reserve(256L + 2048L * (input.row().fields().size() + relations.size()));
            var fields = new ArrayList<ValidationNestFieldCheck.Field>();
            for (String name : input.row().fields().keySet()) if (known(input, name))
                fields.add(new ValidationNestFieldCheck.Field("parent", ValidationNestFieldCheck.FieldKind.PARENT, List.of(name)));
            var projected = new LinkedHashMap<String, Map<String, Object>>();
            var flatChecks = new LinkedHashMap<String, FlatCheck>();
            var liftedPaths = new LinkedHashSet<String>();
            for (int i = 0; i < relations.size(); i++) {
                var relation = relations.get(i);
                String owner = "embed-" + i;
                var contribution = contributions.get(relation.treePath());
                if (relation.outputPath().isPresent()) {
                    var outputPath = path(relation);
                    fields.add(new ValidationNestFieldCheck.Field(owner, ValidationNestFieldCheck.FieldKind.EMBED_PATH, outputPath));
                }
                if (contribution == null) continue;
                var binding = bindings.get(relation.treePath());
                var names = contribution.fields();
                if (relation.shape() == EmbedAs.FLAT) {
                    budget.depth(depth + 1);
                    var flat = flat(scope, original, input, relation, binding, contribution, depth);
                    if (flat == null) continue;
                    var values = flat.child() == null ? flat.sample().working().fields() : flat.child().view().row().fields();
                    projected.put(owner, values);
                    flatChecks.put(owner, flat);
                    var claimed = new LinkedHashSet<>(values.keySet());
                    if (flat.child() != null) {
                        claimed.addAll(flat.child().liftedPaths());
                    }
                    names = new ArrayList<>(claimed);
                } else if (relation.shape() == EmbedAs.ROLLUP && needsRollup(contribution)) {
                    budget.depth(depth + 1);
                    projected.put(owner, rollup(scope, original, input, binding, contribution));
                }
                // A rollup contributes declared fields even when its source collection is empty.
                for (String name : names) {
                    budget.reserve(256L + 4L * name.length());
                    fields.add(new ValidationNestFieldCheck.Field(owner, ValidationNestFieldCheck.FieldKind.FLAT, List.of(name)));
                }
            }
            long work = 1L + (long) fields.size() * fields.size() * 1025;
            budget.operations(work);
            var conflicts = ValidationNestFieldCheck.inspect(fields, new ValidationNestFieldCheck.Limits(limits.bytes(), Math.min(64L * 1024 * 1024, work), 1024, 1024));
            merge(prefixed(scope, ValidationRootReader.SourceEvidence.fromFieldConflicts(root, scope.observation(), conflicts, Optional.of(original))));
            var blocked = new LinkedHashSet<String>();
            for (var conflict : conflicts.conflicts()) {
                if (conflict.contributor().kind() == ValidationNestFieldCheck.FieldKind.EMBED_PATH) blocked.add(conflict.contributor().owner());
                if (conflict.occupied().kind() == ValidationNestFieldCheck.FieldKind.EMBED_PATH) blocked.add(conflict.occupied().owner());
            }
            var branches = new ArrayList<Branch>(); var output = new LinkedHashMap<String, Object>(input.row().fields());
            for (int i = 0; i < relations.size(); i++) {
                var relation = relations.get(i);
                if (relation.outputPath().isEmpty()) continue;
                var path = path(relation);
                String owner = "embed-" + i;
                var contribution = contributions.get(relation.treePath());
                if (blocked.contains(owner)) {
                    if (contribution != null && needsRollup(contribution)) blockRollupFields(scope, relation, contribution);
                    continue;
                }
                if (!known(input, path.getFirst())) { propagate(scope, List.of(path.getFirst()), path); continue; }
                budget.depth(depth + 1); budget.reserve(2L * ValidationKey.MAX_KEY_BYTES);
                var binding = bindings.get(relation.treePath());
                Branch branch = relation.shape() == EmbedAs.ARRAY ? array(scope, original, input, relation, binding, depth)
                        : object(scope, original, input, relation, binding, depth);
                if (contribution != null && needsRollup(contribution)) {
                    if (branch == null || branch.array == null || branch.array.groups().stream().anyMatch(group -> group.conflict())) {
                        blockRollupFields(scope, relation, contribution);
                    } else {
                        projected.put(owner, foldArray(scope, branch, contribution));
                    }
                }
                if (branch == null) continue;
                if (branch.preparation instanceof ValidationNestLookupBinding.NoReference) {
                    if (relation.shape() == EmbedAs.ARRAY) put(output, path, List.of());
                    continue;
                }
                if (branch.object != null && branch.object.state() == ValidationNestSingleSource.State.EMPTY) continue;
                if (branch.object != null && branch.object.state() == ValidationNestSingleSource.State.BLOCKED || branch.array == null && branch.object == null) continue;
                prefixes(output, path); budget.reserve(128L + 128L * path.size()); branches.add(branch);
                liftedPaths.add(path.getFirst());
            }
            var passedFlatFields = new HashSet<ValidationNestFieldCheck.Field>();
            for (var field : conflicts.uncontested()) {
                if (field.kind() != ValidationNestFieldCheck.FieldKind.FLAT) continue;
                passedFlatFields.add(field);
                var values = projected.get(field.owner());
                String name = field.path().getFirst();
                if (values != null && values.containsKey(name)) output.put(name, values.get(name));
            }
            var keyChecks = new ArrayList<>(flatChecks.values());
            for (var entry : flatChecks.entrySet()) {
                var child = entry.getValue().child();
                if (child == null) continue;
                for (var branch : child.children()) {
                    var branchPath = path(branch.relation());
                    if (passedFlatFields.contains(new ValidationNestFieldCheck.Field(
                            entry.getKey(), ValidationNestFieldCheck.FieldKind.FLAT, List.of(branchPath.getFirst())))) {
                        budget.reserve(128L + 128L * branchPath.size());
                        branches.add(branch);
                        liftedPaths.add(branchPath.getFirst());
                    }
                }
                keyChecks.addAll(child.flatChecks());
            }
            var masks = new LinkedHashSet<List<Object>>(input.unavailablePaths());
            for (var issue : issues.values()) for (var affected : issue.affected()) {
                budget.operations(1L + ValidationKey.MAX_KEY_BYTES + 1024L * (affected.fieldPath().size() + scope.objectPath().size() + branches.size()));
                if (!affected.scope().equals(scope.observation().root()) || !starts(affected.fieldPath(), scope.objectPath())) continue;
                var local = List.copyOf(affected.fieldPath().subList(scope.objectPath().size(), affected.fieldPath().size()));
                if (!masks.contains(local) && branches.stream().noneMatch(branch -> starts(local, path(branch.relation)))) {
                    if (masks.size() == 256) throw limit("masks");
                    budget.reserve(128L + 1088L * local.size()); masks.add(local);
                }
            }
            long bytes = input.row().accountedBytes();
            for (var flat : flatChecks.values()) {
                bytes += flat.child() == null ? flat.sample().working().accountedBytes() : flat.child().view().row().accountedBytes();
            }
            budget.reserve(3L * bytes + 4096L * (masks.size() + relations.size()) + 1024);
            var view = identity.applyPartial(ValidationValues.ownRow(output, limits.row()), new ArrayList<>(masks), input.definedFields());
            return new Node(scope, original, view, List.copyOf(branches), List.copyOf(keyChecks), Set.copyOf(liftedPaths));
        }
        FlatCheck flat(ValidationNestScope scope, SampledSide parent, ValidationStaticMap.Projection input,
                ValidationNestRelations.Relation relation, Binding binding, Contribution contribution, int depth) {
            budget.reserve(256L + 64L * contribution.fields().size());
            var fields = new LinkedHashSet<>(contribution.fields());
            flatDescendantFields(relation.children(), fields);
            var first = new ArrayList<ValidationStaticMap.Projection>(1);
            var uncertainty = new LinkedHashSet<Finding>();
            var source = readContribution(scope, input, binding, (readId, raw) -> {
                var row = classify(binding.rule(), scope, readId, raw);
                if (first.isEmpty() && row.source().row().disposition() == ValidationRelationRows.Disposition.INCLUDED)
                    first.add(row.projection());
                budget.operations(1L + row.projection().row().fields().size());
                for (String field : row.projection().row().fields().keySet()) addFlatField(fields, field);
                uncertainty.addAll(row.source().uncertainty());
                return row.source().row();
            });
            var affected = locations(scope, new ArrayList<>(fields));
            if (!prepareContribution(scope, parent, source.preparation(), affected) || source.rows().isEmpty()) return null;
            var rows = source.rows().orElseThrow();
            var reference = relation.direction() == ValidationNestRelations.Direction.REFERENCE
                    ? Optional.of(new ValidationNestSingleSource.Reference(binding.lookup().requireReferenceFields(input.row()), parent))
                    : Optional.<ValidationNestSingleSource.Reference>empty();
            var single = ValidationNestSingleSource.classify(rows, reference.isPresent() ? ValidationNestSingleSource.Relation.REFERENCE
                    : ValidationNestSingleSource.Relation.GATHER, reference, scope.location(path(relation)), affected,
                    new ArrayList<>(uncertainty), limits.bytes());
            budget.reserve(single.accountedBytes());
            // A flat relation has no keyed target member scope. Its finding is anchored to the
            // actual containing row, while the completed child read and multiplicity are separate facts.
            var parentSample = scope.objectPath().isEmpty() ? Optional.of(parent) : Optional.<SampledSide>empty();
            for (var finding : single.issues()) {
                issue(new ValidationRootReader.SourceIssue(finding.finding(), parentSample, finding.affected()));
            }
            if (single.unique().isEmpty()) return null;
            var sample = single.unique().orElseThrow();
            Node child = null;
            if (!relation.children().isEmpty()) {
                var physical = sample.physical().orElseThrow(() -> invalid("flatPhysicalIdentity"));
                unkeyedRead(rows.read().readId());
                child = node(scope, new SampledSide(physical, sample.original(), rows.read().readId()),
                        first.getFirst(), relation.children(), depth + 1);
            }
            return new FlatCheck(sample, binding.flatKeys(), child);
        }

        void flatDescendantFields(List<ValidationNestRelations.Relation> children, Set<String> fields) {
            for (var child : children) {
                var contribution = contributions.get(child.treePath());
                if (child.outputPath().isPresent()) addFlatField(fields, path(child).getFirst());
                if (contribution != null) for (String name : contribution.fields()) addFlatField(fields, name);
                if (child.shape() == EmbedAs.FLAT) flatDescendantFields(child.children(), fields);
            }
        }

        void addFlatField(Set<String> fields, String field) {
            if (!fields.contains(field)) {
                if (fields.size() == 256) throw limit("flatFields");
                budget.reserve(96L + 2L * field.length());
                fields.add(field);
            }
        }

        Map<String, Object> rollup(ValidationNestScope scope, SampledSide parent, ValidationStaticMap.Projection input,
                Binding binding, Contribution contribution) {
            var elements = new ArrayList<RollupElement>();
            var affected = locations(scope, contribution.fields());
            var source = readContribution(scope, input, binding, (readId, raw) -> {
                var row = classify(binding.rule(), scope, readId, raw);
                for (var cause : row.source().uncertainty()) {
                    issue(new ValidationRootReader.SourceIssue(cause, Optional.empty(), affected));
                }
                if (row.source().row().disposition() == ValidationRelationRows.Disposition.INCLUDED) {
                    var physical = row.source().row().physical().orElseThrow(() -> invalid("rollupIdentity"));
                    addRollupElement(elements, physical.actualKey(), row.projection().row(), contribution);
                }
                return row.source().row();
            });
            if (!prepareContribution(scope, parent, source.preparation(), affected)) return Map.of();
            if (source.rows().isPresent() && !source.rows().orElseThrow().participationComplete()) return Map.of();
            return fold(contribution.rollups(), elements);
        }

        ValidationNestRelationRead.Result readContribution(ValidationNestScope scope, ValidationStaticMap.Projection input,
                Binding binding, java.util.function.BiFunction<String, ValidationValues.Row, ValidationRelationReader.Evaluation> read) {
            final String[] readId = { null };
            var result = ValidationNestRelationRead.read(scope.observation(), binding.lookup(), input, request -> {
                var query = budget.prepare(scope.observation(), () -> binding.queries().prepare(request));
                readId[0] = query.readId();
                return query;
            }, new ValidationRelationRows.Limits(limits.bytes(), limits.row()), clock, authorized, raw -> {
                budget.row(scope.observation());
                budget.reserve(raw.accountedBytes());
                return read.apply(readId[0], raw);
            });
            result.rows().ifPresent(rows -> budget.read(rows.read()));
            return result;
        }

        boolean prepareContribution(ValidationNestScope scope, SampledSide parent, ValidationNestLookupBinding.Result preparation,
                List<Location> affected) {
            if (preparation instanceof ValidationNestLookupBinding.Invalid invalid) {
                contributionProblems(scope, parent, affected, invalid.problems());
                return false;
            }
            if (preparation instanceof ValidationNestLookupBinding.Unresolved unresolved) {
                for (var at : affected) for (String field : unresolved.fields()) propagate(scope, List.of(field), localPath(scope, at));
                contributionProblems(scope, parent, affected, unresolved.knownProblems());
                return false;
            }
            return true;
        }

        void contributionProblems(ValidationNestScope scope, SampledSide parent, List<Location> affected,
                List<ValidationKeyBinding.Problem> problems) {
            for (var problem : problems) issue(new ValidationRootReader.SourceIssue(
                    new Finding(problem.kind() == ValidationKeyBinding.ProblemKind.MISSING_FIELD
                            ? Kind.SOURCE_FIELD_MISSING : Kind.SOURCE_FIELD_INVALID, scope.location(problem.path())),
                    Optional.of(parent), affected));
        }

        private boolean needsRollup(Contribution contribution) {
            // Preflight compiles only filter dependencies for count and key comparisons.
            return method == ValidationMethod.FULL_COLUMN || filter.isPresent() && !contribution.rollups().isEmpty();
        }

        void blockRollupFields(ValidationNestScope scope, ValidationNestRelations.Relation relation, Contribution contribution) {
            for (String field : contribution.fields()) propagate(scope, path(relation), List.of(field));
        }

        Map<String, Object> foldArray(ValidationNestScope parent, Branch branch, Contribution contribution) {
            var elements = new ArrayList<RollupElement>();
            var blocked = new HashSet<String>();
            long paths = contribution.inputs().values().stream().flatMap(Set::stream).mapToLong(List::size).sum();
            for (var member : branch.members.entrySet()) {
                authorized.run();
                if (elements.size() == limits.elements()) throw limit("rollupElements");
                var child = member.getValue();
                budget.reserve(640L + 256L * paths + member.getKey().elementKey().retainedBytes());
                budget.operations(1024L * (1L + contribution.rollups().size()));
                var values = new LinkedHashMap<String, Object>();
                var missing = new LinkedHashSet<String>();
                for (var spec : contribution.rollups()) {
                    var output = parent.location(List.of(spec.field()));
                    for (var input : contribution.inputs().get(spec.field())) {
                        if (!rollupInput(child, input, values, missing, contribution.references())) {
                            propagate(child.scope.location(input), output);
                            blocked.add(spec.field());
                        }
                    }
                }
                elements.add(new RollupElement(keyParts(member.getKey().elementKey()), values, missing));
            }
            return fold(contribution.rollups().stream().filter(spec -> !blocked.contains(spec.field())).toList(), elements);
        }

        @SuppressWarnings("unchecked")
        boolean rollupInput(Node node, List<String> input, Map<String, Object> values, Set<String> missing, Set<String> references) {
            String field = input.getFirst();
            budget.operations(1L + input.size() + node.children.size());
            if (!references.contains(field)) {
                if (!known(node.view, field)) return false;
                if (node.view.row().fields().containsKey(field)) values.put(field, unwrapRollup(node.view.row().fields().get(field)));
                return true;
            }
            if (issues.containsKey(new Finding(Kind.SOURCE_REFERENCE_MISSING, node.scope.location(List.of(field))))) {
                missing.add(field);
                return true;
            }
            if (!known(node.view, field)) return false;
            var reference = node.children.stream().filter(branch -> branch.child != null && path(branch.relation).equals(List.of(field)))
                    .findFirst().orElse(null);
            if (reference == null) return true;
            var object = (Map<String, Object>) values.computeIfAbsent(field, ignored -> new LinkedHashMap<String, Object>());
            if (input.size() == 1) return true;
            String selected = input.getLast();
            if (!known(reference.child.view, selected)) return false;
            if (reference.child.view.row().fields().containsKey(selected))
                object.put(selected, unwrapRollup(reference.child.view.row().fields().get(selected)));
            return true;
        }

        List<Object> keyParts(ValidationKey key) {
            return key.parts().stream().map(ValidationKey.Part::value).toList();
        }

        Object unwrapRollup(Object value) {
            while (value instanceof ValidationValues.Typed typed) value = typed.value();
            return value;
        }

        void addRollupElement(List<RollupElement> elements, ValidationKey key, ValidationValues.Row row, Contribution contribution) {
            authorized.run();
            if (elements.size() == limits.elements()) throw limit("rollupElements");
            budget.reserve(512L + 3L * row.accountedBytes() + key.retainedBytes());
            budget.operations(1024L * (1L + contribution.rollups().size()));
            var values = new LinkedHashMap<String, Object>();
            row.fields().forEach((name, value) -> values.put(name, unwrapRollup(value)));
            elements.add(new RollupElement(keyParts(key), values, Set.of()));
        }

        Map<String, Object> fold(List<RollupSpec> rollups, List<RollupElement> elements) {
            authorized.run();
            budget.reserve(1024L + 128L * elements.size() + (long) limits.row().bytes() * rollups.size());
            var result = ValidationNestTree.this.rollups.apply(rollups, elements, "validation root", authorized, budget::operations);
            authorized.run();
            return result;
        }

        Branch array(ValidationNestScope scope, SampledSide parent, ValidationStaticMap.Projection input,
                     ValidationNestRelations.Relation relation, Binding binding, int depth) {
            var nodes = new IdentityHashMap<ValidationNestArrayMembers.Member, Node>(); var keys = binding.arrayKeys().orElseThrow();
            var result = ValidationNestArraySourceRead.read(scope, binding.lookup(), input, parent, binding.queries(),
                    new ValidationNestArraySourceRead.Limits(new ValidationRelationRows.Limits(limits.bytes(), limits.row()),
                            new ValidationNestArrayMembers.Limits(limits.bytes(), limits.elements(), limits.rows(), limits.row()), limits.rows(), 256),
                    clock, authorized, (context, raw) -> {
                        var unkeyed = scope.object(path(relation));
                        var evaluated = evaluate(binding.rule(), unkeyed, context.readId(), raw);
                        if (evaluated.source().row().disposition() != ValidationRelationRows.Disposition.INCLUDED) {
                            retain(evaluated, unkeyed);
                            return new ValidationNestArraySourceRead.Classified(evaluated.source(), Optional.empty());
                        }
                        budget.reserve(2L * ValidationKey.MAX_KEY_BYTES);
                        var identityRow = keys.projectedIdentity() ? evaluated.projection().row() : raw;
                        var rowKey = keys.sourceRow().read(identityRow); var element = keys.sourceElement().read(identityRow);
                        if (!(rowKey instanceof ValidationKeyBinding.Bound) || !(element instanceof ValidationKeyBinding.Bound)) {
                            retain(evaluated, unkeyed);
                            var causes = new LinkedHashSet<Finding>();
                            for (var key : List.of(rowKey, element)) if (key instanceof ValidationKeyBinding.Invalid invalid) {
                                for (var problem : invalid.problems()) {
                                    var at = new ArrayList<String>(path(relation)); at.addAll(problem.path());
                                    var cause = new Finding(problem.kind() == ValidationKeyBinding.ProblemKind.MISSING_FIELD
                                            ? Kind.SOURCE_FIELD_MISSING : Kind.SOURCE_FIELD_INVALID, scope.location(at));
                                    causes.add(cause); issue(new ValidationRootReader.SourceIssue(cause, Optional.empty(), List.of(scope.location(path(relation)))));
                                }
                            }
                            return new ValidationNestArraySourceRead.Classified(new ValidationRootReader.Source(
                                    new ValidationRelationReader.Evaluation(ValidationRelationRows.Disposition.INDETERMINATE, raw, Optional.empty()), new ArrayList<>(causes)), Optional.empty());
                        }
                        var memberScope = scope.member(path(relation), bound(element));
                        var classified = retain(memberRow(evaluated, unkeyed, memberScope), memberScope);
                        var physical = classified.source().row().physical().orElseThrow(() -> invalid("memberPhysicalIdentity"));
                        var child = node(memberScope, new SampledSide(physical, raw, context.readId()), classified.projection(), relation.children(), depth + 1);
                        var source = new ValidationRootReader.Source(new ValidationRelationReader.Evaluation(ValidationRelationRows.Disposition.INCLUDED,
                                child.view.row(), Optional.of(physical)), List.of());
                        var member = new ValidationNestArrayMembers.Member(Optional.of(bound(rowKey)), bound(element), physical, raw, child.view.row());
                        budget.reserve(128); nodes.put(member, child);
                        return new ValidationNestArraySourceRead.Classified(source, Optional.of(member));
                    }, (context, source) -> { /* The rule retained all evidence before returning. */ }, budget);
            if (!prepared(scope, parent, relation, result.preparation())) return null;
            result.source().ifPresent(source -> merge(ValidationRootReader.SourceEvidence.fromArraySource(root, source, limits.bytes())));
            result.uncertain().ifPresent(source -> merge(ValidationRootReader.SourceEvidence.fromUncertainArraySource(root, source, limits.bytes())));
            result.referenceProblem().ifPresent(source -> merge(ValidationRootReader.SourceEvidence.fromSingleSource(root, source)));
            return new Branch(relation, binding, result.preparation(), result.source().orElse(null), null, nodes, null);
        }
        Branch object(ValidationNestScope scope, SampledSide parent, ValidationStaticMap.Projection input,
                      ValidationNestRelations.Relation relation, Binding binding, int depth) {
            var nodes = new IdentityHashMap<ValidationValues.Row, Node>(); var uncertain = new LinkedHashSet<Finding>();
            boolean unkeyed = flatObjects.contains(relation.treePath());
            final String[] readId = { null };
            var result = ValidationNestRelationRead.read(scope.observation(), binding.lookup(), input, request -> {
                var query = budget.prepare(scope.observation(), () -> binding.queries().prepare(request));
                readId[0] = query.readId();
                if (unkeyed) unkeyedRead(readId[0]);
                return query;
            }, new ValidationRelationRows.Limits(limits.bytes(), limits.row()), clock, authorized, raw -> {
                budget.row(scope.observation()); budget.reserve(raw.accountedBytes());
                var childScope = scope.object(path(relation)); var classified = classify(binding.rule(), childScope, readId[0], raw);
                for (var cause : classified.source().uncertainty()) if (!uncertain.contains(cause)) {
                    if (uncertain.size() == 256) throw limit("uncertainty");
                    budget.reserve(512L + 1024L * cause.location().fieldPath().size()); uncertain.add(cause);
                }
                if (classified.source().row().disposition() != ValidationRelationRows.Disposition.INCLUDED) return classified.source().row();
                var physical = classified.source().row().physical().orElseThrow(() -> invalid("objectPhysicalIdentity"));
                var child = node(childScope, new SampledSide(physical, raw, readId[0]), classified.projection(), relation.children(), depth + 1);
                budget.reserve(128); nodes.put(raw, child);
                return new ValidationRelationReader.Evaluation(ValidationRelationRows.Disposition.INCLUDED, child.view.row(),
                        unkeyed ? Optional.empty() : Optional.of(physical));
            });
            if (!prepared(scope, parent, relation, result.preparation())) return null;
            if (result.rows().isEmpty()) return new Branch(relation, binding, result.preparation(), null, null, Map.of(), null);
            var rows = result.rows().orElseThrow(); budget.read(rows.read());
            var reference = relation.direction() == ValidationNestRelations.Direction.REFERENCE
                    ? Optional.of(new ValidationNestSingleSource.Reference(binding.lookup().requireReferenceFields(input.row()), parent))
                    : Optional.<ValidationNestSingleSource.Reference>empty();
            var location = scope.location(path(relation));
            var single = ValidationNestSingleSource.classify(rows, relation.direction() == ValidationNestRelations.Direction.REFERENCE
                    ? ValidationNestSingleSource.Relation.REFERENCE : ValidationNestSingleSource.Relation.GATHER,
                    reference, location, List.of(location), new ArrayList<>(uncertain), limits.bytes());
            budget.reserve(single.accountedBytes()); merge(ValidationRootReader.SourceEvidence.fromSingleSource(root, single));
            var child = single.unique().map(sample -> nodes.get(sample.original())).orElse(null);
            return new Branch(relation, binding, result.preparation(), null, single, Map.of(), child);
        }
        boolean prepared(ValidationNestScope scope, SampledSide parent, ValidationNestRelations.Relation relation, ValidationNestLookupBinding.Result preparation) {
            if (preparation instanceof ValidationNestLookupBinding.Invalid invalid) {
                problems(scope, parent, path(relation), invalid.problems()); return false;
            }
            if (preparation instanceof ValidationNestLookupBinding.Unresolved unresolved) {
                for (String field : unresolved.fields()) propagate(scope, List.of(field), path(relation));
                problems(scope, parent, path(relation), unresolved.knownProblems()); return false;
            }
            return true;
        }
        void check(Node node, ValidationValues.Row target, ValidationCheckEvent.Side physical, Builder result) {
            authorized.run(); budget.requireScope(node.scope.observation());
            budget.reserve(target.accountedBytes() + 256L * node.children.size());
            boolean atRoot = node.scope.observation().root().ancestors().isEmpty() && node.scope.objectPath().isEmpty();
            var expected = node.view;
            if (atRoot && result.method() == ValidationMethod.FULL_COLUMN && rootStages.outputMap().isPresent()) {
                var outputMap = rootStages.outputMap().orElseThrow();
                budget.reserve(outputMap.executionReservationBytes(expected.row()));
                expected = outputMap.applyPartial(expected.row(), expected.unavailablePaths(), expected.definedFields());
            }
            if (atRoot && result.method() == ValidationMethod.FULL_COLUMN && rootStages.computed().isPresent()) {
                budget.reserve(12L * limits.row().bytes());
                budget.operations(16L * limits.elements());
                var selection = rootStages.computed().orElseThrow();
                var branch = node.children.stream().filter(item -> path(item.relation).equals(List.of(selection.path())))
                        .findFirst().orElse(null);
                var fields = new LinkedHashMap<>(expected.row().fields());
                var masks = new ArrayList<>(expected.unavailablePaths());
                if (branch == null || branch.array.groups().stream().anyMatch(ValidationNestArrayMembers.SourceGroup::conflict)) {
                    propagate(node.scope, List.of(selection.path()), List.of(selection.output()));
                    masks.add(List.of(selection.output()));
                } else {
                    var members = new ArrayList<Map<String,Object>>();
                    long retained = 0;
                    for (var group : branch.array.groups()) {
                        authorized.run();
                        var row = group.samples().getFirst().values();
                        retained += 128L + row.accountedBytes();
                        if (retained > limits.row().bytes()) throw limit("memberProjection");
                        members.add(row.fields());
                    }
                    fields.put(selection.output(), selection.evaluate().apply(members));
                }
                expected = identity.applyPartial(ValidationValues.ownRow(fields, limits.row()), masks, expected.definedFields());
                authorized.run();
            }
            var checked = new ArrayList<ValidationNestCheckedSubtree>();
            if (result.method() == ValidationMethod.UNIQUE_KEY) {
                for (var flat : node.flatChecks) checkFlatKey(node, flat, target, result);
            }
            for (var branch : node.children) {
                budget.operations(limits.checkOperations());
                if (branch.array != null) {
                    var keys = branch.binding.arrayKeys().orElseThrow();
                    var proof = ValidationNestArrayFieldCheck.check(node.scope, path(branch.relation), expected.row(), physical, target,
                            keys.targetElement(), keys.targetRow(), containers, new ValidationNestTargetArray.Limits(limits.row(), limits.elements(), limits.checkOperations()),
                            budget.targetMembers(branch.array), result, group -> {
                                var source = group.sourceSamples().getFirst(); var child = branch.members.get(source);
                                if (child == null || child.view.row() != source.values()) throw invalid("memberNode");
                                check(child, group.targetSamples().getFirst().values(), physical, result);
                            });
                    checked.add(proof);
                } else {
                    // Reserve a conservative parent-sized copy before ObjectCheck owns the child view.
                    budget.row(node.scope.observation()); budget.reserve(target.accountedBytes());
                    checked.add(ValidationNestObjectFieldCheck.check(node.scope, path(branch.relation), expected.row(), branch.object,
                            physical, target, containers, new ValidationValueComparison.TraversalLimits(limits.row(), limits.checkOperations()), result,
                            (source, childTarget) -> {
                                if (branch.child == null || branch.child.view.row() != source.working()) throw invalid("objectNode");
                                check(branch.child, childTarget, physical, result);
                            }));
                }
            }
            budget.operations(limits.checkOperations());
            var sourceSample = Optional.of(node.original).filter(sample -> !unkeyedReads.contains(sample.readId()));
            if (result.method() == ValidationMethod.FULL_COLUMN) {
                // Descendants retain the Nest rule. Only the final root uses the trailing step.
                if (atRoot) {
                    var rule = rootStages.computed().map(MemberProjection::stepId);
                    if (ordered) rule = rule.or(() -> rootStages.outputMap().map(ValidationStaticMap::node))
                            .or(() -> filter.filter(value -> !value.predicates().isEmpty())
                                    .map(value -> value.predicates().getLast().node()));
                    rule.ifPresent(result::comparisonRule);
                }
                ValidationFieldCheck.checkComposed(node.scope, expected.row(), target, sourceSample, Optional.empty(),
                        atRoot ? generatedId : Optional.empty(), compatible,
                        new ValidationValueComparison.TraversalLimits(limits.row(), limits.checkOperations()),
                        expected.unavailablePaths(), expected.definedFields(), checked, result);
            }
            authorized.run();
        }
        void checkFlatKey(Node node, FlatCheck flat, ValidationValues.Row target, Builder result) {
            if (flat.keys().isEmpty()) return;
            var keys = flat.keys().orElseThrow();
            var columns = keys.source().components().stream().map(part -> part.path().getFirst()).toList();
            if (columns.stream().anyMatch(field -> !known(node.view, field))) return;
            budget.reserve(2L * ValidationKey.MAX_KEY_BYTES);
            var expected = keys.source().read(flat.sample().working());
            var actual = keys.target().read(target);
            if (expected.equals(actual)) return;
            var at = node.scope.location(List.of(columns.getFirst()));
            var kind = actual instanceof ValidationKeyBinding.Invalid bad && bad.problems().stream().allMatch(
                    problem -> problem.kind() == ValidationKeyBinding.ProblemKind.MISSING_FIELD)
                    ? Kind.TARGET_MISSING : actual instanceof ValidationKeyBinding.Invalid ? Kind.TARGET_KEY_INVALID : Kind.TARGET_IDENTITY;
            result.finding(new Finding(kind, at));
        }

        void merge(ValidationRootReader.SourceEvidence evidence) {
            if (evidence.observation() != null && !root.equals(evidence.observation())) throw invalid("evidenceRoot");
            for (var read : evidence.reads()) budget.read(read);
            for (var issue : evidence.issues()) issue(issue);
        }
        void unkeyedRead(String readId) {
            budget.reserve(128L + 2L * readId.length());
            unkeyedReads.add(readId);
        }

        void issue(ValidationRootReader.SourceIssue value) {
            // Intermediate rows without keyed output positions cannot own a physical sample here.
            if (value.sample().filter(sample -> unkeyedReads.contains(sample.readId())).isPresent()) {
                value = new ValidationRootReader.SourceIssue(value.finding(), Optional.empty(), value.affected());
            }
            var previous = issues.get(value.finding());
            if (previous == null && issues.size() == 256) throw limit("issues");
            budget.reserve(512L + 2048L * (value.affected().size() + (previous == null ? 0 : previous.affected().size()))
                    + value.sample().map(SampledSide::accountedBytes).orElse(0L));
            var affected = new LinkedHashSet<Location>(); if (previous != null) affected.addAll(previous.affected());
            for (var at : value.affected()) if (!affected.contains(at)) {
                if (affected.size() == 256) throw limit("affected"); affected.add(at);
            }
            issues.put(value.finding(), new ValidationRootReader.SourceIssue(value.finding(), previous == null ? value.sample() : previous.sample(), new ArrayList<>(affected)));
        }
        void requireCause(ValidationNestScope scope, List<Object> local) {
            var full = new ArrayList<Object>(scope.objectPath()); full.addAll(local);
            for (var issue : issues.values()) for (var at : issue.affected()) {
                budget.operations(1L + ValidationKey.MAX_KEY_BYTES + 1024L * (at.fieldPath().size() + full.size()));
                if (at.scope().equals(scope.observation().root()) && at.fieldPath().equals(full)) return;
            }
            throw invalid("unknownWithoutCause");
        }
        void propagate(ValidationNestScope scope, List<String> from, List<String> to) {
            propagate(scope.location(from), scope.location(to));
        }
        void propagate(Location from, Location to) {
            boolean found = false;
            budget.reserve(128L + 64L * issues.size());
            for (var value : new ArrayList<>(issues.values())) for (var at : value.affected()) {
                budget.operations(1L + ValidationKey.MAX_KEY_BYTES + 1024L * (at.fieldPath().size() + from.fieldPath().size()));
                if (affects(from, at)) {
                    issue(new ValidationRootReader.SourceIssue(value.finding(), value.sample(), List.of(to)));
                    found = true;
                    break;
                }
            }
            if (!found) throw invalid("unknownWithoutCause");
        }
        void problems(ValidationNestScope scope, SampledSide parent, List<String> output, List<ValidationKeyBinding.Problem> problems) {
            for (var problem : problems) issue(new ValidationRootReader.SourceIssue(new Finding(problem.kind() == ValidationKeyBinding.ProblemKind.MISSING_FIELD
                    ? Kind.SOURCE_FIELD_MISSING : Kind.SOURCE_FIELD_INVALID, scope.location(problem.path())), Optional.of(parent), List.of(scope.location(output))));
        }
        ValidationRootReader.SourceEvidence evidence() { return new ValidationRootReader.SourceEvidence(root, budget.reads(), new ArrayList<>(issues.values())); }
        ValidationRootReader.SourceEvidence prefixed(ValidationNestScope scope, ValidationRootReader.SourceEvidence evidence) {
            return new ValidationRootReader.SourceEvidence(root, evidence.reads(), evidence.issues().stream().map(issue ->
                    new ValidationRootReader.SourceIssue(new Finding(issue.finding().kind(), prefix(scope, issue.finding().location()), issue.finding().multiplicity()),
                            issue.sample(), issue.affected().stream().map(at -> prefix(scope, at)).toList())).toList());
        }
    }
    private record FlatCheck(ValidationRelationRows.Sample sample, Optional<FlatKeys> keys, Node child) {}
    private record Node(ValidationNestScope scope, SampledSide original, ValidationStaticMap.Projection view,
                        List<Branch> children, List<FlatCheck> flatChecks, Set<String> liftedPaths) {}
    private record Branch(ValidationNestRelations.Relation relation, Binding binding, ValidationNestLookupBinding.Result preparation,
                          ValidationNestArrayMembers.Source array, ValidationNestSingleSource.Result object,
                          Map<ValidationNestArrayMembers.Member, Node> members, Node child) {}
    private void validate(List<ValidationNestRelations.Relation> relations, Set<List<String>> used, int depth, boolean beneathFlat) {
        if (relations.isEmpty()) return;
        if (depth > limits.depth()) throw limit("depth");
        for (var relation : relations) {
            if ((relation.shape() == EmbedAs.FLAT || relation.shape() == EmbedAs.ROLLUP)
                    && !contributions.containsKey(relation.treePath())) throw new TapstateException(ValidationError.RULE_UNSUPPORTED,
                    Map.of("node", plan.node(), "field", relation.treePath().toString(), "rule", "nest.mixedTreeFlat"), null);
            var binding = bindings.get(relation.treePath());
            if (!used.add(relation.treePath()) || binding == null || !binding.lookup().relation().equals(relation)) throw invalid("relationBinding");
            if (beneathFlat && relation.shape() == EmbedAs.OBJECT) flatObjects.add(relation.treePath());
            path(relation);
            validate(relation.children(), used, depth + 1, beneathFlat || relation.shape() == EmbedAs.FLAT);
        }
    }
    private static Location prefix(ValidationNestScope scope, Location at) {
        var path = new ArrayList<Object>(scope.objectPath()); path.addAll(at.fieldPath()); return new Location(at.scope(), path);
    }
    private static List<Location> locations(ValidationNestScope scope, List<String> names) {
        return names.stream().map(name -> {
            var path = new ArrayList<Object>(scope.objectPath());
            path.add(name);
            return new Location(scope.observation().root(), path);
        }).toList();
    }
    private static List<String> localPath(ValidationNestScope scope, Location at) {
        return at.fieldPath().subList(scope.objectPath().size(), at.fieldPath().size()).stream().map(String.class::cast).toList();
    }
    private static boolean known(ValidationStaticMap.Projection view, String name) {
        return view.unavailablePaths().stream().noneMatch(path -> path.isEmpty() ? !view.definedFields().contains(name)
                : path.size() == 1 && path.getFirst().equals(name));
    }
    private static List<String> path(ValidationNestRelations.Relation relation) {
        if (relation.outputPath().isEmpty()) return List.of(relation.treePath().getLast());
        var path = List.of(relation.outputPath().orElseThrow().split("\\.", -1));
        if (path.size() > 32 || path.stream().anyMatch(String::isBlank)) throw invalid("path"); return path;
    }
    private static void keyDomains(ValidationKeyBinding source, ValidationKeyBinding target) {
        var left = source.components(); var right = target.components();
        if (left.size() != right.size()) throw invalid("arrayKeyDomain");
        for (int i = 0; i < left.size(); i++) if (left.get(i).domain() != right.get(i).domain()
                || left.get(i).numericPolicy() != right.get(i).numericPolicy()) throw invalid("arrayKeyDomain");
    }
    private static ValidationKey bound(ValidationKeyBinding.Result value) {
        if (value instanceof ValidationKeyBinding.Bound bound) return bound.key(); throw invalid("key");
    }
    private static boolean starts(List<?> path, List<?> prefix) { return path.size() >= prefix.size() && path.subList(0, prefix.size()).equals(prefix); }
    @SuppressWarnings("unchecked") private static Map<String, Object> prefixes(Map<String, Object> row, List<String> path) {
        Map<String, Object> current = row;
        for (int i = 0; i < path.size() - 1; i++) current = (Map<String, Object>) current.computeIfAbsent(path.get(i), ignored -> new LinkedHashMap<>());
        return current;
    }
    private static void put(Map<String, Object> row, List<String> path, Object value) { prefixes(row, path).put(path.getLast(), value); }
    private static TapstateException invalid(String field) { return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "nestTree." + field), null); }
    private static TapstateException limit(String field) { return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "nestTree." + field), null); }
}
