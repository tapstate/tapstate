package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.dsl.RollupCompiler;
import io.tapstate.core.dsl.RollupExpressions;
import io.tapstate.core.dsl.aggregate.RollupScope;
import io.tapstate.core.dsl.aggregate.RollupSpec;
import io.tapstate.core.dsl.aggregate.ValueType;
import io.tapstate.runtime.engine.validation.ValidationNestTree;
import io.tapstate.runtime.engine.validation.ValidationNestFilter;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.NestRoot;
import io.tapstate.core.model.RollupField;
import io.tapstate.core.model.RollupPick;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationOperatorBinding;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.runtime.engine.validation.ValidationNestRelations;
import io.tapstate.runtime.engine.validation.ValidationStaticMap;
import io.tapstate.runtime.probe.ValidationEvaluation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.SourceTable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Resolves plain physical Nest inputs and checks each source-side relationship independently. */
final class ValidationNestPreflight {
    record Declaration(Step.Inline step, NestRoot root, Map<String, ValidationTaskSpec.Table> inputs,
                       List<Step.Inline> prefix, List<Step.Inline> filters, Optional<Step.Inline> outputMap,
                       int firstStageChildren, ValidationNestBranches branches) {}

    record Inspection(ValidationRelationEvidence evidence, Map<List<String>, ValidationNestTree.Contribution> contributions) {}

    private ValidationNestPreflight() {}

    static String shape(EmbedAs shape) {
        return shape == EmbedAs.ROLLUP ? ValidationOperatorBinding.Shape.GROUP.name() : shape.name();
    }

    static Optional<Declaration> declare(ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, ArtifactStore artifacts) {
        var route = ValidationSelectedDeclarations.nestRoute(output);
        if (route.isEmpty()) return ValidationNestBranches.declare(output,mapping,artifacts);
        int start = ValidationSelectedDeclarations.nestStart(route);
        var step = route.get(start);
        var root = ((TransformBody.Nest) step.body()).root();
        var resolved = ValidationSelectedDeclarations.nestPhysicalAliases(output, step, route, artifacts);
        if (resolved.isEmpty()) return Optional.empty();
        var inputs = new LinkedHashMap<>(resolved.orElseThrow());
        var physicalRoot = inputs.get(root.from());
        if (physicalRoot == null || !physicalRoot.sourceId().equals(mapping.source().sourceId())
                || !physicalRoot.table().equals(mapping.source().table())) return Optional.empty();
        int firstStageChildren = 0;
        int tail = start + 1;
        if (route.size() > tail && route.get(tail).body() instanceof TransformBody.Nest next) {
            var second = route.get(tail++);
            if (!(second.from() instanceof FromClause.Aliases aliases)
                    || !FromRef.literal(step.id()).equals(aliases.aliases().get(next.root().from()))
                    || root.key() == null || root.key().isEmpty() || !root.key().equals(next.root().key())
                    || !supportsStage(root) || !supportsStage(next.root())) return Optional.empty();
            var nextAliases = new LinkedHashMap<>(aliases.aliases());
            nextAliases.remove(next.root().from());
            var rootKey = Set.copyOf(root.key());
            if (!physicalChildren(next.root().embed(), nextAliases.keySet())
                    || next.root().embed().stream().anyMatch(child -> !rootKey.equals(Set.copyOf(child.on().values()))))
                return Optional.empty();
            var nextInputs = ValidationSelectedDeclarations.physicalAliases(output, nextAliases, route.subList(start + 1, route.size()), artifacts);
            if (nextInputs.isEmpty() || !java.util.Collections.disjoint(inputs.keySet(), nextAliases.keySet())) return Optional.empty();
            inputs.putAll(nextInputs.orElseThrow());
            firstStageChildren = root.embed().size();
            var children = new ArrayList<>(root.embed());
            children.addAll(next.root().embed());
            root = new NestRoot(root.from(), root.key(), root.mode(), root.trackKeyChanges(), children);
        }
        var filters = route.subList(tail, route.size()).stream().filter(member -> member.body() instanceof TransformBody.Filter).toList();
        var outputMap = Optional.of(route.getLast()).filter(member -> member.body() instanceof TransformBody.MapProjection);
        return Optional.of(new Declaration(step, root, java.util.Collections.unmodifiableMap(inputs), route.subList(0, start), filters, outputMap, firstStageChildren, ValidationNestBranches.NONE));
    }

    private static boolean supportsStage(NestRoot root) {
        return (root.mode() == null || root.mode().equals("upsert")) && root.embed() != null && !root.embed().isEmpty()
                && root.embed().stream().allMatch(child -> (child.as() == EmbedAs.ARRAY || child.as() == EmbedAs.OBJECT)
                        && child.rollupFields().isEmpty());
    }

    private static boolean physicalChildren(List<Embed> children, Set<String> aliases) {
        return children == null || children.stream().allMatch(child -> aliases.contains(child.from())
                && physicalChildren(child.embed(), aliases));
    }

    static ValidationRelationEvidence declarations(Declaration declaration) {
        var result=new ArrayList<ValidationEvaluation.Relation>();
        declaredChildren(declaration,declaration.root().from(),List.of(),declaration.root().embed(),result);
        return new ValidationRelationEvidence(result,List.of(unverified(declaration.step().id(),"relationModels")));
    }

    private static void declaredChildren(Declaration declaration,String parent,List<String> path,List<Embed> children,
                                         List<ValidationEvaluation.Relation> result){
        if(children==null||children.isEmpty())return;
        if(path.size()>=32||children.size()>ValidationOperatorBinding.MAX_RELATIONS-result.size()){
            throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.nestRelationships"),null);
        }
        for(var child:children){
            if(result.size()==ValidationOperatorBinding.MAX_RELATIONS||child.on().size()>ValidationKey.MAX_COMPONENTS){
                throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,Map.of("limit","validation.nestRelationships"),null);
            }
            var table=declaration.inputs().get(child.from());
            if(table==null)continue;
            var member=new ArrayList<>(path);
            member.add(child.treeSegment());
            var source=new ValidationEvaluation.RelationInput(table.sourceId(),table.database(),table.schema(),table.table(),null,null,null);
            var lookup=child.on().entrySet().stream().map(pair->new ValidationEvaluation.RelationKey(pair.getValue(),pair.getKey(),null)).toList();
            result.add(new ValidationEvaluation.Relation(declaration.step().id(),child.from(),parent,member,
                    shape(child.as()),null,source,lookup,List.of(),List.of()));
            declaredChildren(declaration,child.from(),member,child.embed(),result);
        }
    }

    static Inspection inspect(Declaration declaration, Map<String, NativeValidationMetadata.Side> observed,
                              ValidationMethod method, List<ValidationEvaluation.Input> inputs) {
        var node = declaration.step().id();
        var models = new LinkedHashMap<String, SourceTable>();
        var constraints = new LinkedHashMap<String, ValidationNestRelations.Metadata>();
        var keys = new LinkedHashMap<String, Map<String, ValidationKeyBinding.Component>>();
        for (var entry : observed.entrySet()) {
            var model = entry.getValue().model().model();
            models.put(entry.getKey(), model);
            keys.put(entry.getKey(), ValidationKeyMetadata.describe(model).fields());
            constraints.put(entry.getKey(), new ValidationNestRelations.Metadata(model.primaryKey(), model.requiredUniqueKeys()));
        }
        final ValidationNestRelations.Plan plan;
        try {
            plan = ValidationNestRelations.compileFull(node, declaration.root(), declaration.inputs().keySet(),
                    constraints, new ValidationNestRelations.Limits(ValidationOperatorBinding.MAX_RELATIONS, 32, 512L * 1024));
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            return new Inspection(new ValidationRelationEvidence(List.of(), List.of(unverified(node, (String) unsupported.args().get("field")))), Map.of());
        }
        var findings = new ArrayList<ValidationEvaluation.Finding>();
        var relations = new ArrayList<ValidationEvaluation.Relation>();
        var root = models.get(plan.rootAlias());
        if (plan.rootKey().isEmpty() || !hasIdentity(root, plan.rootKey().orElseThrow())) findings.add(unverified(node, "root.key"));
        boolean scansRoot = method != ValidationMethod.COUNT || !declaration.filters().isEmpty()
                || declaration.prefix().stream().anyMatch(step -> step.body() instanceof TransformBody.Filter);
        if (!declaration.prefix().isEmpty() && !supportsPrefix(node, declaration.prefix(), plan,
                scansRoot ? root.primaryKey() : List.of()))
            findings.add(unverified(node, "nest.rootProjection"));
        var branches = declaration.branches();
        if (!branches.parts().isEmpty()) {
            for (var relation : plan.children()) {
                List<ValidationKeyBinding.Component> expected = null;
                for (var entry : branches.parts().entrySet()) {
                    String id = entry.getKey();
                    var part = entry.getValue();
                    if (!part.alias().equals(relation.alias())) continue;
                    var table = models.get(id);
                    var fields = new LinkedHashMap<>(keys.get(id));
                    var tag = branches.tagKey(id);
                    if (fields.put(part.field(),tag)!=null || table.fields().stream().anyMatch(f -> f.name().equals(part.field()))
                            || table.primaryKey().isEmpty() || !fields.keySet().containsAll(table.primaryKey())
                            || table.primaryKey().size()>=ValidationKey.MAX_COMPONENTS) {
                        findings.add(unverified(node,id+"/branchKey"));
                        continue;
                    }
                    keys.put(id,fields);
                    var member = relation.arrayKey().orElseThrow();
                    var shape = new ArrayList<>(table.primaryKey());
                    shape.addAll(member);
                    var actual = shape.stream().map(fields::get).toList();
                    if (expected!=null && !expected.equals(actual) || actual.contains(null)
                            || fields.get(member.getLast()).domain()!=ValidationKey.Kind.EXACT_NUMBER)
                        findings.add(unverified(node,id+"/branchDomains"));
                    expected = actual;
                    if (method==ValidationMethod.FULL_COLUMN) branches.selection().filter(p -> p.path().equals(relation.outputPath().orElseThrow()))
                            .filter(p -> !fields.containsKey(p.projected())).ifPresent(p -> findings.add(unverified(node,id+"/"+p.projected())));
                    var physical = new ValidationNestRelations.Relation(id,relation.parentAlias(),relation.shape(),
                            relation.outputPath(),relation.treePath(),relation.direction(),relation.join(),
                            Optional.of(table.primaryKey()),relation.arrayKey(),List.of());
                    inspectRelation(node,physical,declaration.inputs(),observed,models,keys,relations,findings);
                }
            }
            return new Inspection(new ValidationRelationEvidence(relations,findings),Map.of());
        }
        for (var relation : plan.children()) inspectRelation(node, relation, declaration.inputs(), observed, models, keys, relations, findings);
        var contributions = new LinkedHashMap<List<String>, ValidationNestTree.Contribution>();
        try {
            contributions(declaration.root().embed(), plan.children(), models, method, Map.of(), contributions);
            if (!declaration.filters().isEmpty()) {
                var needed = filterInputs(declaration, plan, models, contributions, findings, observed, inputs);
                if (method != ValidationMethod.FULL_COLUMN && !needed.isEmpty() && findings.isEmpty())
                    contributions(declaration.root().embed(), plan.children(), models, method, needed, contributions);
            }
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            findings.add(unverified(node, (String) unsupported.args().get("field")));
        }
        if (declaration.outputMap().isPresent()
                && !supportsOutputMap(declaration.outputMap().orElseThrow(), plan, root, contributions))
            findings.add(unverified(declaration.outputMap().orElseThrow().id(), "nest.outputMap"));
        return new Inspection(new ValidationRelationEvidence(relations, findings), Map.copyOf(contributions));
    }

    private static Map<List<String>, Set<String>> filterInputs(Declaration declaration, ValidationNestRelations.Plan plan,
            Map<String, SourceTable> models, Map<List<String>, ValidationNestTree.Contribution> contributions,
            List<ValidationEvaluation.Finding> findings, Map<String, NativeValidationMetadata.Side> observed,
            List<ValidationEvaluation.Input> inputs) {
        var needed = new LinkedHashMap<List<String>, Set<String>>();
        var node = declaration.step().id();
        try {
            var program = ValidationNestFilter.compile(declaration.filters(), ValidationOperatorProgram.LIMITS.predicate());
            boolean resolved = program.accepts(plan, (alias, name) ->
                    models.get(alias).fields().stream().anyMatch(field -> field.name().equals(name)), (relation, field) -> {
                var contribution = contributions.get(relation.treePath());
                if (contribution == null || !contribution.fields().contains(field)) return false;
                if (relation.shape() != EmbedAs.FLAT)
                    needed.computeIfAbsent(relation.treePath(), ignored -> new LinkedHashSet<>()).add(field);
                return true;
            });
            if (!resolved) findings.add(unverified(node, "nest.filterFields"));
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            var order = findings.isEmpty() ? ValidationMemberOrder.inspect(declaration, plan, observed, inputs) : null;
            findings.add(order != null ? order : unverified(node, "nest.filterExpression"));
        }
        return needed;
    }

    private static boolean supportsPrefix(String output, List<Step.Inline> prefix,
            ValidationNestRelations.Plan plan, List<String> physicalKey) {
        if (plan.rootKey().isEmpty()) return false;
        var required = new LinkedHashSet<>(plan.rootKey().orElseThrow());
        // A row scan rechecks the physical identity after projecting the root.
        required.addAll(physicalKey);
        for (var relation : plan.children()) {
            relation.join().forEach(pair -> required.add(pair.parent()));
            relation.outputPath().ifPresent(path -> required.add(path.split("\\.", -1)[0]));
        }
        for (var step : prefix) {
            if (!(step.body() instanceof TransformBody.MapProjection map)) continue;
            if (map.fields().keySet().stream().anyMatch(required::contains)
                    || map.fields().values().stream().anyMatch(rule -> rule instanceof FieldRule.Rename rename
                    && required.contains(rename.sourceField()))) return false;
        }
        try {
            ValidationLinearRules.compile(output, prefix, ValidationOperatorProgram.LIMITS);
            return true;
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            return false;
        }
    }

    private static boolean supportsOutputMap(Step.Inline step, ValidationNestRelations.Plan plan, SourceTable root,
            Map<List<String>, ValidationNestTree.Contribution> contributions) {
        var projection = (TransformBody.MapProjection) step.body();
        if (plan.rootKey().isEmpty()) return false;
        var protectedFields = new LinkedHashSet<>(plan.rootKey().orElseThrow());
        for (var relation : plan.children()) {
            relation.outputPath().ifPresent(path -> protectedFields.add(path.split("\\.", -1)[0]));
            var contribution = contributions.get(relation.treePath());
            if (contribution != null) protectedFields.addAll(contribution.fields());
        }
        var scalar = new LinkedHashSet<String>();
        root.fields().forEach(field -> {
            switch (field.type()) {
                case ARRAY, MAP, JSON, UNKNOWN -> { }
                default -> scalar.add(field.name());
            }
        });
        if (projection.softDelete() != null || projection.fields().keySet().stream().anyMatch(protectedFields::contains))
            return false;
        for (var entry : projection.fields().entrySet()) {
            boolean allowed = switch (entry.getValue()) {
                case FieldRule.Rename rename -> scalar.contains(rename.sourceField()) && !protectedFields.contains(rename.sourceField());
                case FieldRule.Drop ignored -> scalar.contains(entry.getKey());
                case FieldRule.Literal literal -> !(literal.value() instanceof Map<?, ?>) && !(literal.value() instanceof List<?>);
                case FieldRule.Computed ignored -> false;
            };
            if (!allowed) return false;
        }
        ValidationStaticMap.compile(step.id(), projection, ValidationOperatorProgram.ROW);
        return true;
    }

    private static void contributions(List<Embed> children, List<ValidationNestRelations.Relation> relations,
            Map<String, SourceTable> models, ValidationMethod method,
            Map<List<String>, Set<String>> needed, Map<List<String>, ValidationNestTree.Contribution> result) {
        if (children == null) return;
        for (int i = 0; i < children.size(); i++) {
            var child = children.get(i);
            var relation = relations.get(i);
            var path = relation.treePath();
            if (method != ValidationMethod.FULL_COLUMN && needed.containsKey(path))
                requireChildRollups(child, relation, needed);
            contributions(child.embed(), relation.children(), models, method, needed, result);
            var model = models.get(child.from());
            if (child.as() == EmbedAs.FLAT) {
                var fields = model.fields().stream().map(field -> field.name()).toList();
                if (fields.size() > 256) throw unsupported(child, "nest.flatFields");
                result.put(path, new ValidationNestTree.Contribution(fields, List.of()));
            } else if (!child.rollupFields().isEmpty()) {
                if (child.rollupFields().size() > 32) throw unsupported(child, "nest.rollupFields");
                var names = List.copyOf(child.rollupFields().keySet());
                var selected = method == ValidationMethod.FULL_COLUMN ? child.rollupFields().keySet() : needed.getOrDefault(path, Set.of());
                if (selected.isEmpty()) {
                    result.put(path, new ValidationNestTree.Contribution(names, List.of()));
                    continue;
                }
                var scope = rollupScope(child, relation, path, models, result);
                var specs = new ArrayList<RollupSpec>();
                var inputs = new LinkedHashMap<String, Set<List<String>>>();
                for (var item : child.rollupFields().entrySet()) {
                    if (!selected.contains(item.getKey())) continue;
                    requireShortExpressions(item.getValue());
                    try {
                        var spec = RollupCompiler.compile(item.getKey(), item.getValue(), scope);
                        var fields = new LinkedHashSet<>(RollupExpressions.validationInputs(spec.field(), spec.argument(), false, scope));
                        fields.addAll(RollupExpressions.validationInputs(spec.field(), spec.filter(), true, scope));
                        for (String order : spec.by()) fields.addAll(RollupExpressions.validationInputs(spec.field(), order, false, scope));
                        specs.add(spec);
                        inputs.put(spec.field(), Set.copyOf(fields));
                    } catch (TapstateException invalid) {
                        if (invalid.code() == ValidationError.VALUE_LIMIT_EXCEEDED) throw invalid;
                        throw unsupported(child, "nest.rollupExpression");
                    }
                }
                result.put(path, new ValidationNestTree.Contribution(names, specs, inputs, scope.referenceObjects().keySet()));
            }
        }
    }

    /** Resolve dependencies top down before compiling the selected rollups bottom up. */
    private static void requireChildRollups(Embed parent, ValidationNestRelations.Relation relation,
            Map<List<String>, Set<String>> needed) {
        if (relation.children().isEmpty()) return;
        var fields = new LinkedHashSet<String>();
        for (var name : needed.get(relation.treePath())) {
            var rule = parent.rollupFields().get(name);
            requireShortExpressions(rule);
            if (rule.argument() instanceof String value) fields.addAll(RollupExpressions.fieldsRead(value));
            if (rule.argument() instanceof RollupPick pick) {
                fields.addAll(RollupExpressions.fieldsRead(pick.value()));
                for (var order : pick.by()) fields.addAll(RollupExpressions.fieldsRead(order));
            }
            if (rule.filter() != null) fields.addAll(RollupExpressions.fieldsRead(rule.filter()));
        }
        for (int i = 0; i < relation.children().size(); i++) {
            var child = parent.embed().get(i);
            var path = relation.children().get(i).treePath();
            for (var name : child.rollupFields().keySet()) {
                if (fields.contains(name)) needed.computeIfAbsent(path, ignored -> new LinkedHashSet<>()).add(name);
            }
        }
    }

    private static RollupScope rollupScope(Embed child, ValidationNestRelations.Relation relation, List<String> path,
            Map<String, SourceTable> models, Map<List<String>, ValidationNestTree.Contribution> contributions) {
        var element = new RollupScope.Element(rollupTypes(models.get(child.from())));
        if (child.embed() != null) for (int i = 0; i < child.embed().size(); i++) {
            var nested = child.embed().get(i);
            element.addChild(nested, rollupTypes(models.get(nested.from())),
                    relation.children().get(i).direction() == ValidationNestRelations.Direction.REFERENCE);
            var nestedPath = new ArrayList<>(path);
            nestedPath.add(nested.treeSegment());
            var contribution = contributions.get(nestedPath);
            if (contribution != null) for (var spec : contribution.rollups()) element.addResult(spec.field(), spec.resultType());
        }
        return element.build();
    }

    static Map<String, ValueType> rollupTypes(SourceTable model) {
        var types = new LinkedHashMap<String, ValueType>();
        model.fields().forEach(field -> types.put(field.name(), field.numericType() != null
                && field.type() == io.tapstate.core.common.TapstateType.DECIMAL
                ? ValueType.decimal(field.numericType().scale()) : ValueType.of(field.type())));
        return types;
    }

    private static void requireShortExpressions(RollupField field) {
        if (field.argument() instanceof String argument) requireShortExpression(argument);
        if (field.argument() instanceof RollupPick pick) {
            if (pick.by().size() > 16) throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                    Map.of("limit", "nest.rollupOrder"), null);
            requireShortExpression(pick.value());
            pick.by().forEach(ValidationNestPreflight::requireShortExpression);
        }
        requireShortExpression(field.filter());
    }

    private static void requireShortExpression(String expression) {
        if (expression != null) RollupExpressions.requireValidationLength(RollupExpressions.expressionOf(expression));
    }

    private static TapstateException unsupported(Embed child, String rule) {
        return new TapstateException(ValidationError.RULE_UNSUPPORTED,
                Map.of("node", child.from(), "field", child.treeSegment(), "rule", rule), null);
    }

    private static void inspectRelation(String node, ValidationNestRelations.Relation relation,
                                        Map<String, ValidationTaskSpec.Table> tables,
                                        Map<String, NativeValidationMetadata.Side> metadata, Map<String, SourceTable> models,
                                        Map<String, Map<String, ValidationKeyBinding.Component>> keys,
                                        List<ValidationEvaluation.Relation> relations, List<ValidationEvaluation.Finding> findings) {
        var observed = metadata.get(relation.alias());
        var source = models.get(relation.alias());
        var parentKeys = keys.get(relation.parentAlias());
        var childKeys = keys.get(relation.alias());
        var pairs = new ArrayList<ValidationEvaluation.RelationKey>();
        var field = String.join("/", relation.treePath());
        for (var pair : relation.join()) {
            var parent = parentKeys.get(pair.parent());
            var child = childKeys.get(pair.child());
            if (!sameDomain(parent, child)) {
                findings.add(unverified(node, field + "/on/" + pair.child()));
                continue;
            }
            pairs.add(new ValidationEvaluation.RelationKey(pair.parent(), pair.child(), child.domain().name()));
        }
        var identity = relation.rowKey().orElse(List.of());
        var memberKey = relation.arrayKey().orElse(List.of());
        if (!hasIdentity(source, identity) || !childKeys.keySet().containsAll(identity)) {
            findings.add(unverified(node, field + "/key"));
            identity = List.of();
        }
        if (relation.shape() == EmbedAs.ARRAY && (memberKey.isEmpty() || !childKeys.keySet().containsAll(memberKey))) {
            findings.add(unverified(node, field + "/arrayKey"));
            memberKey = List.of();
        }
        var table = tables.get(relation.alias());
        var input = new ValidationEvaluation.RelationInput(table.sourceId(), table.database(), table.schema(), table.table(),
                observed.model().binding().modelVersion(), observed.model().binding().codecBinding(), observed.artifactHash());
        relations.add(new ValidationEvaluation.Relation(node, relation.alias(), relation.parentAlias(), relation.treePath(),
                shape(relation.shape()), relation.direction().name(), input, pairs, identity, memberKey));
        for (var nested : relation.children()) inspectRelation(node, nested, tables, metadata, models, keys, relations, findings);
    }

    private static boolean sameDomain(ValidationKeyBinding.Component left, ValidationKeyBinding.Component right) {
        return left != null && right != null && left.domain() == right.domain() && left.numericPolicy() == right.numericPolicy()
                && left.logicalTypes().equals(right.logicalTypes());
    }

    private static boolean hasIdentity(SourceTable model, List<String> fields) {
        return !fields.isEmpty() && (fields.equals(model.primaryKey()) || model.requiredUniqueKeys().contains(fields));
    }

    private static ValidationEvaluation.Finding unverified(String node, String field) {
        // The path can span several declared aliases. Keep the wire diagnostic bounded.
        return new ValidationEvaluation.Finding(ValidationError.FULL_BINDING_UNVERIFIED.code(),
                Map.of("node", node, "field", field.substring(0, Math.min(field.length(), 512))));
    }
}
