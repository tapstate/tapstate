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
    record Declaration(Step.Inline step, TransformBody.Nest nest, Map<String, ValidationTaskSpec.Table> inputs, List<Step.Inline> filters) {}

    record Inspection(ValidationRelationEvidence evidence, Map<List<String>, ValidationNestTree.Contribution> contributions) {}

    private ValidationNestPreflight() {}

    static String shape(EmbedAs shape) {
        return shape == EmbedAs.ROLLUP ? ValidationOperatorBinding.Shape.GROUP.name() : shape.name();
    }

    static Optional<Declaration> declare(ValidationDeclarations.Inspection output,
                                         ValidationTaskSpec.Mapping mapping, ArtifactStore artifacts) {
        var route = ValidationSelectedDeclarations.nestRoute(output);
        if (route.isEmpty()) return Optional.empty();
        var step = route.getFirst();
        var nest = (TransformBody.Nest) step.body();
        var resolved = ValidationSelectedDeclarations.physicalAliases(output, step, route, artifacts);
        if(resolved.isEmpty())return Optional.empty();
        var inputs=resolved.orElseThrow();
        var root = inputs.get(nest.root().from());
        if (root == null || !root.sourceId().equals(mapping.source().sourceId())
                || !root.table().equals(mapping.source().table())) return Optional.empty();
        return Optional.of(new Declaration(step, nest, java.util.Collections.unmodifiableMap(inputs), route.subList(1, route.size())));
    }

    static ValidationRelationEvidence declarations(Declaration declaration) {
        var result=new ArrayList<ValidationEvaluation.Relation>();
        declaredChildren(declaration,declaration.nest().root().from(),List.of(),declaration.nest().root().embed(),result);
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

    static Inspection inspect(Declaration declaration, Map<String, NativeValidationMetadata.Side> observed, ValidationMethod method) {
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
            plan = ValidationNestRelations.compileFull(node, declaration.nest().root(), declaration.inputs().keySet(),
                    constraints, new ValidationNestRelations.Limits(ValidationOperatorBinding.MAX_RELATIONS, 32, 512 * 1024));
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            return new Inspection(new ValidationRelationEvidence(List.of(), List.of(unverified(node, (String) unsupported.args().get("field")))), Map.of());
        }
        var findings = new ArrayList<ValidationEvaluation.Finding>();
        var relations = new ArrayList<ValidationEvaluation.Relation>();
        var root = models.get(plan.rootAlias());
        if (plan.rootKey().isEmpty() || !hasIdentity(root, plan.rootKey().orElseThrow())) findings.add(unverified(node, "root.key"));
        for (var relation : plan.children()) inspectRelation(node, relation, declaration.inputs(), observed, models, keys, relations, findings);
        if (!declaration.filters().isEmpty()) {
            try {
                var program = ValidationNestFilter.compile(declaration.filters(), ValidationOperatorProgram.LIMITS.predicate());
                if (!program.accepts(plan, (alias, name) ->
                        models.get(alias).fields().stream().anyMatch(field -> field.name().equals(name)))) {
                    findings.add(unverified(node, "nest.filterFields"));
                }
            } catch (TapstateException unsupported) {
                if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
                findings.add(unverified(node, "nest.filterExpression"));
            }
        }
        var contributions = new LinkedHashMap<List<String>, ValidationNestTree.Contribution>();
        try {
            contributions(declaration.nest().root().embed(), plan.children(), List.of(), models, method, contributions);
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            findings.add(unverified(node, (String) unsupported.args().get("field")));
        }
        return new Inspection(new ValidationRelationEvidence(relations, findings), Map.copyOf(contributions));
    }

    private static void contributions(List<Embed> children, List<ValidationNestRelations.Relation> relations,
            List<String> parent, Map<String, SourceTable> models, ValidationMethod method,
            Map<List<String>, ValidationNestTree.Contribution> result) {
        if (children == null) return;
        for (int i = 0; i < children.size(); i++) {
            var child = children.get(i);
            var relation = relations.get(i);
            var steps = new ArrayList<>(parent);
            steps.add(child.treeSegment());
            var path = List.copyOf(steps);
            contributions(child.embed(), relation.children(), path, models, method, result);
            var model = models.get(child.from());
            if (child.as() == EmbedAs.FLAT) {
                var fields = model.fields().stream().map(field -> field.name()).toList();
                if (fields.size() > 256) throw unsupported(child, "nest.flatFields");
                result.put(path, new ValidationNestTree.Contribution(fields, List.of()));
            } else if (!child.rollupFields().isEmpty()) {
                if (child.rollupFields().size() > 32) throw unsupported(child, "nest.rollupFields");
                var names = List.copyOf(child.rollupFields().keySet());
                if (method != ValidationMethod.FULL_COLUMN) {
                    result.put(path, new ValidationNestTree.Contribution(names, List.of()));
                    continue;
                }
                var scope = rollupScope(child, relation, path, models, result);
                var specs = new ArrayList<RollupSpec>();
                var inputs = new LinkedHashMap<String, Set<List<String>>>();
                for (var item : child.rollupFields().entrySet()) {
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

    private static Map<String, ValueType> rollupTypes(SourceTable model) {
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
