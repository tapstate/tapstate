package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.Embed;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationKey;
import io.tapstate.core.validation.ValidationOperatorBinding;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.runtime.engine.validation.ValidationNestRelations;
import io.tapstate.runtime.probe.ValidationEvaluation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.SourceTable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Resolves plain physical Nest inputs and checks each source-side relationship independently. */
final class ValidationNestPreflight {
    record Declaration(Step.Inline step, TransformBody.Nest nest, Map<String, ValidationTaskSpec.Table> inputs) {}

    private ValidationNestPreflight() {}

    static Optional<Declaration> declare(ValidationDeclarations.Inspection output,
                                         ValidationTaskSpec.Mapping mapping, ArtifactStore artifacts) {
        var selected=ValidationSelectedDeclarations.singleOperator(output);
        if(selected.isEmpty()||!(selected.orElseThrow().body() instanceof TransformBody.Nest nest))return Optional.empty();
        var step=selected.orElseThrow();
        var resolved=ValidationSelectedDeclarations.physicalAliases(output,step,artifacts);
        if(resolved.isEmpty())return Optional.empty();
        var inputs=resolved.orElseThrow();
        var root = inputs.get(nest.root().from());
        if (root == null || !root.sourceId().equals(mapping.source().sourceId())
                || !root.table().equals(mapping.source().table())) return Optional.empty();
        return Optional.of(new Declaration(step, nest, java.util.Collections.unmodifiableMap(inputs)));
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
                    child.as().name(),null,source,lookup,List.of(),List.of()));
            declaredChildren(declaration,child.from(),member,child.embed(),result);
        }
    }

    static ValidationRelationEvidence inspect(Declaration declaration, Map<String, NativeValidationMetadata.Side> observed) {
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
            plan = ValidationNestRelations.compile(node, declaration.nest().root(), declaration.inputs().keySet(),
                    constraints, new ValidationNestRelations.Limits(ValidationOperatorBinding.MAX_RELATIONS, 32, 512 * 1024));
        } catch (TapstateException unsupported) {
            if (unsupported.code() != ValidationError.RULE_UNSUPPORTED) throw unsupported;
            return new ValidationRelationEvidence(List.of(), List.of(unverified(node, (String) unsupported.args().get("field"))));
        }
        var findings = new ArrayList<ValidationEvaluation.Finding>();
        var relations = new ArrayList<ValidationEvaluation.Relation>();
        var root = models.get(plan.rootAlias());
        if (plan.rootKey().isEmpty() || !hasIdentity(root, plan.rootKey().orElseThrow())) findings.add(unverified(node, "root.key"));
        for (var relation : plan.children()) inspectRelation(node, relation, declaration.inputs(), observed, models, keys, relations, findings);
        return new ValidationRelationEvidence(relations, findings);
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
                relation.shape().name(), relation.direction().name(), input, pairs, identity, memberKey));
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
