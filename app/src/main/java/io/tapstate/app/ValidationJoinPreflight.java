package io.tapstate.app;

import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.sql.JoinKind;
import io.tapstate.core.sql.JoinPlan;
import io.tapstate.core.sql.JoinTree;
import io.tapstate.core.sql.SourceColumn;
import io.tapstate.core.sql.SqlFrontEnd;
import io.tapstate.core.sql.SqlFrontEndException;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationKeyBinding;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.runtime.probe.ValidationEvaluation;
import io.tapstate.spi.store.SourceTable;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Derives Join relationship evidence only from the selected declaration and independently read models. */
final class ValidationJoinPreflight {
    record Model(SourceTable table, String version, String codec, String artifactHash, boolean current) {}
    private ValidationJoinPreflight() {}

    static ValidationRelationEvidence declarations(Step.Inline step,Map<String,ValidationTaskSpec.Table> inputs){
        var result=inputs.entrySet().stream().map(entry->{
            var table=entry.getValue();
            var source=new ValidationEvaluation.RelationInput(table.sourceId(),table.database(),table.schema(),table.table(),null,null,null);
            return new ValidationEvaluation.Relation(step.id(),entry.getKey(),null,List.of(entry.getKey()),
                    "JOIN",null,source,List.of(),List.of(),List.of());
        }).toList();
        return new ValidationRelationEvidence(result,List.of(unverified(step.id(),"join.models")));
    }

    static ValidationRelationEvidence inspect(Step.Inline step, ValidationTaskSpec.Mapping mapping,
            Map<String, ValidationTaskSpec.Table> inputs, Map<String, Model> observed) {
        return inspect(step,mapping,inputs,observed,ignored -> {});
    }

    static ValidationRelationEvidence inspect(Step.Inline step, ValidationTaskSpec.Mapping mapping,
            Map<String, ValidationTaskSpec.Table> inputs, Map<String, Model> observed, java.util.function.Consumer<JoinPlan> compiled) {
        var findings = new ArrayList<ValidationEvaluation.Finding>();
        var relations = new ArrayList<ValidationEvaluation.Relation>();
        if (!(step.body() instanceof TransformBody.Join join) || !observed.keySet().equals(inputs.keySet())) {
            return unknown(step.id(), "join.inputs");
        }
        var schema = new LinkedHashMap<String, io.tapstate.core.sql.SourceTable>();
        for (var entry : inputs.entrySet()) {
            var actual = observed.get(entry.getKey());
            if (!actual.table().name().equals(entry.getValue().table())) {
                return unknown(step.id(), entry.getKey() + "/model");
            }
            var columns = actual.table().fields().stream()
                    .map(field -> new SourceColumn(field.name(), field.type(), true)).toList();
            schema.put(entry.getKey(), new io.tapstate.core.sql.SourceTable(entry.getKey(), columns));
        }
        // A physical spelling is usable only when it identifies one declared input.
        for (var entry : inputs.entrySet()) {
            String name = entry.getValue().table();
            if (schema.containsKey(name)) continue;
            if (inputs.values().stream().anyMatch(table -> table.table().equals(name) && !samePhysicalTable(table,entry.getValue()))) continue;
            schema.put(name, new io.tapstate.core.sql.SourceTable(name, schema.get(entry.getKey()).columns()));
        }
        final JoinPlan plan;
        try {
            if (SqlFrontEnd.unsupported(join.sql()).isPresent()) return unknown(step.id(), "sql");
            plan = SqlFrontEnd.derive(join.sql(), List.copyOf(schema.values()));
        } catch (SqlFrontEndException invalid) {
            return unknown(step.id(), "sql");
        }
        for (var source : plan.from().sources()) {
            var input = inputs.get(source.declared());
            if (input == null || source.alternativeOf() != null
                    || !source.table().equals(source.declared()) && !source.table().equals(input.table())) {
                return unknown(step.id(), "join.alias");
            }
        }
        var fact = plan.factSource();
        var physical = inputs.get(fact.declared());
        if (!physical.sourceId().equals(mapping.source().sourceId()) || !physical.table().equals(mapping.source().table())) {
            return unknown(step.id(), "join.fact");
        }
        var factModel = observed.get(fact.declared()).table();
        var factKey = identity(factModel);
        if (!observed.get(fact.declared()).current() || factKey.isEmpty() || !ValidationKeyMetadata.describe(factModel).fields().keySet().containsAll(factKey)
                || factKey.stream().anyMatch(field -> plan.publishedAs(fact.name(), field) == null)) {
            findings.add(unverified(step.id(), "join.factKey"));
        }
        boolean incompatible = visit(step.id(), plan.from(), inputs, observed, relations, findings);
        if (findings.isEmpty()) compiled.accept(plan);
        // Stale or incomplete type information cannot prove that a condition is impossible.
        boolean confirmed = incompatible && plan.from().sources().stream().allMatch(source -> {
            var model = observed.get(source.declared());
            var required = plan.readColumns().get(source.name());
            return model.current() && model.table().fields().stream().noneMatch(field ->
                    field.type() == io.tapstate.core.common.TapstateType.UNKNOWN && required.contains(field.name()));
        });
        return new ValidationRelationEvidence(relations, findings, confirmed);
    }

    private static boolean visit(String node, JoinTree tree, Map<String, ValidationTaskSpec.Table> inputs,
            Map<String, Model> observed, List<ValidationEvaluation.Relation> relations,
            List<ValidationEvaluation.Finding> findings) {
        if (!(tree instanceof JoinTree.Join join)) return false;
        boolean incompatible = visit(node, join.left(), inputs, observed, relations, findings);
        if (!(join.right() instanceof JoinTree.Source child) || join.kind() == JoinKind.FULL
                || join.hasUncapturedCondition() || join.on().isEmpty()) {
            findings.add(unverified(node, "join.condition"));
            return true;
        }
        var parents = join.left().sources().stream().map(JoinTree.Source::name).toList();
        var pairs = new ArrayList<ValidationEvaluation.RelationKey>();
        String parentAlias = null;
        String parentDeclared = null;
        for (var equality : join.on()) {
            var left = equality.left();
            var right = equality.right();
            if (left.source().equals(child.name())) {
                var swap = left;
                left = right;
                right = swap;
            }
            if (!parents.contains(left.source()) || !right.source().equals(child.name())
                    || parentAlias != null && !parentAlias.equals(left.source())) {
                findings.add(unverified(node, "join.condition"));
                return true;
            }
            parentAlias = left.source();
            String parentName = left.source();
            var parentSource = join.left().sources().stream().filter(source -> source.name().equals(parentName))
                    .findFirst().orElseThrow();
            parentDeclared=parentSource.declared();
            var parent = ValidationKeyMetadata.describe(observed.get(parentSource.declared()).table()).fields().get(left.column());
            var member = ValidationKeyMetadata.describe(observed.get(child.declared()).table()).fields().get(right.column());
            if (!compatible(parent, member)) {
                findings.add(unverified(node, child.declared() + "/on/" + right.column()));
                return incompatible || parent != null && member != null;
            }
            pairs.add(new ValidationEvaluation.RelationKey(left.column(), right.column(), member.domain().name()));
        }
        var actual = observed.get(child.declared());
        var key = dimensionKey(node, child.declared(), actual, findings);
        var input = inputs.get(child.declared());
        var source = new ValidationEvaluation.RelationInput(input.sourceId(), input.database(), input.schema(), input.table(),
                actual.version(), actual.codec(), actual.artifactHash());
        relations.add(new ValidationEvaluation.Relation(node, child.declared(), parentDeclared, List.of(child.declared()),
                "JOIN", join.kind().name(), source, pairs, key, List.of()));
        return incompatible;
    }

    private static List<String> dimensionKey(String node, String alias, Model model,
            List<ValidationEvaluation.Finding> findings) {
        var key = identity(model.table());
        if (model.current() && !key.isEmpty()
                && ValidationKeyMetadata.describe(model.table()).fields().keySet().containsAll(key)) return key;
        findings.add(unverified(node, alias + "/key"));
        return List.of();
    }

    private static boolean samePhysicalTable(ValidationTaskSpec.Table left,ValidationTaskSpec.Table right){
        return left.sourceId().equals(right.sourceId())&&java.util.Objects.equals(left.database(),right.database())
                &&java.util.Objects.equals(left.schema(),right.schema())&&left.table().equals(right.table());
    }

    private static List<String> identity(SourceTable table) {
        if (!table.primaryKey().isEmpty()) return table.primaryKey();
        return table.requiredUniqueKeys().size() == 1 ? table.requiredUniqueKeys().getFirst() : List.of();
    }

    private static boolean compatible(ValidationKeyBinding.Component left, ValidationKeyBinding.Component right) {
        return left != null && right != null && left.domain() == right.domain() && left.numericPolicy() == right.numericPolicy()
                && left.logicalTypes().equals(right.logicalTypes());
    }

    private static ValidationRelationEvidence unknown(String node, String field) {
        return new ValidationRelationEvidence(List.of(), List.of(unverified(node, field)));
    }

    private static ValidationEvaluation.Finding unverified(String node, String field) {
        return new ValidationEvaluation.Finding(ValidationError.FULL_BINDING_UNVERIFIED.code(),
                Map.of("node", node, "field", field.substring(0, Math.min(field.length(), 512))));
    }
}
