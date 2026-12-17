package io.tapstate.app;

import io.tapstate.adapters.pdk.PdkValidationCounts;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationOperatorBinding;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Physical read candidates, before proof of semantic equivalence, key order or a codec binding. */
final class ValidationInputPlan {
    private ValidationInputPlan() {}

    static String candidate(ValidationMethod method, String role, Boolean present, PdkValidationCounts.Inputs facts) {
        if (!Boolean.TRUE.equals(present)) return null;
        if (method == ValidationMethod.COUNT) {
            if (role.equals("TARGET") && facts.partitionCount()) return "NATIVE_COUNT";
            if (role.equals("DEPENDENCY")) return facts.advancedQuery() ? "LOOKUP" : null;
            if (facts.batchRead()) return "BATCH_SCAN";
        }
        if (!facts.advancedQuery()) return null;
        return role.equals("DEPENDENCY") ? "LOOKUP" : "ORDERED_SCAN";
    }

    static ValidationError refusal(ValidationMethod method, ValidationEvaluation.Input input) {
        if (Boolean.FALSE.equals(input.present())) return ValidationError.FULL_TABLE_MISSING;
        if (method == ValidationMethod.COUNT) {
            if (input.role().equals("DEPENDENCY")) return null;
            if (!input.partitionCount() && !input.batchRead() && !input.advancedQuery())
                return ValidationError.FULL_EXACT_COUNT_UNAVAILABLE;
            return null;
        }
        if (input.advancedQuery()) return null;
        if (!input.role().equals("DEPENDENCY"))
            return input.batchRead() ? ValidationError.FULL_KEY_STREAM_UNAVAILABLE : ValidationError.FULL_SCOPE_READ_UNAVAILABLE;
        return input.batchRead() ? null : ValidationError.FULL_RELATION_READ_INCOMPLETE;
    }

    /** Only a verified inner join makes a dimension row necessary to count surviving roots. */
    static ValidationEvaluation.Finding missingInnerRead(ValidationEvaluation.Input input, ValidationRelationEvidence evidence) {
        if (!input.role().equals("DEPENDENCY") || !Boolean.TRUE.equals(input.present())
                || input.advancedQuery() || input.batchRead() || !evidence.findings().isEmpty()) return null;
        for (var relation : evidence.relations()) {
            var source = relation.source();
            if ("JOIN".equals(relation.shape()) && "INNER".equals(relation.direction())
                    && input.sourceId().equals(source.sourceId()) && input.table().equals(source.table())
                    && Objects.equals(input.database(), source.database()) && Objects.equals(input.schema(), source.schema())
                    && input.artifactHash().equals(source.artifactHash())) {
                return new ValidationEvaluation.Finding(ValidationError.FULL_RELATION_READ_INCOMPLETE.code(),
                        Map.of("node", relation.node(), "table", input.table()));
            }
        }
        return null;
    }

    /** Both unconditional branches write the same source row. Overlap between different tables is not implied. */
    static ValidationEvaluation.Finding writeOrder(NativeValidationMetadata.Scope scope, ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, ValidationTaskCompiler.Confirmation confirmed,
            List<ValidationEvaluation.Input> inputs) {
        if (scope.method() != ValidationMethod.FULL_COLUMN || confirmed == null || inputs.size() != 2
                || output.sync() == null || output.sync().writeMode() == WriteMode.APPEND || !output.pending().isEmpty()
                || output.routes().size() != 2 || output.steps().size() != 3) return null;
        var keys = confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList();
        for (var route : output.routes()) {
            if (!mapping.source().sourceId().equals(route.source()) || !mapping.source().table().equals(route.table())
                    || route.steps().size() != 2 || !(route.steps().getLast().body() instanceof TransformBody.Union)
                    || !ValidationSelectedDeclarations.staticMap(route.steps().getFirst())) return null;
            var map = (TransformBody.MapProjection) route.steps().getFirst().body();
            for (var entry : map.fields().entrySet()) {
                if (entry.getValue() instanceof FieldRule.Rename rename) {
                    if (entry.getKey().equals(rename.sourceField())) continue;
                    if (keys.contains(rename.sourceField())) return null;
                }
                if (keys.contains(entry.getKey())) return null;
            }
        }
        var left = output.routes().getFirst().steps();
        var right = output.routes().getLast().steps();
        if (!left.getLast().id().equals(right.getLast().id()) || left.getFirst().id().equals(right.getFirst().id())
                || !TableRename.apply(mapping.source().table(), output.sync().rename()).equals(mapping.target().table())
                || !ValidationOperatorCompiler.hasOrderedUnionInputs(scope, inputs, output, confirmed, true)) return null;
        var first = ((TransformBody.MapProjection) left.getFirst().body()).fields();
        var second = ((TransformBody.MapProjection) right.getFirst().body()).fields();
        var target = scope.operatorModel(mapping.target());
        if (target == null || target.model().model().fields().stream().noneMatch(field ->
                field.type() == io.tapstate.core.common.TapstateType.STRING
                && first.get(field.name()) instanceof FieldRule.Literal a && a.value() instanceof String x
                && second.get(field.name()) instanceof FieldRule.Literal b && b.value() instanceof String y
                && !x.equals(y))) return null;
        var key = String.join(", ", keys);
        if (key.length() > 512) return null;
        return new ValidationEvaluation.Finding(ValidationError.FULL_WRITE_ORDER_UNAVAILABLE.code(),
                Map.of("node", left.getLast().id(), "left", left.getFirst().id(), "right", right.getFirst().id(), "key", key));
    }

    /** A lower bound on the simultaneous readers for a single physical Union, independent of current load. */
    static ValidationEvaluation.Finding unionCapacity(NativeValidationMetadata.Scope scope, ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, ValidationTaskCompiler.Confirmation confirmed,
            List<ValidationEvaluation.Input> inputs, boolean checkBranchLimit) {
        int branches = output.routes().size();
        boolean count = scope.method() == ValidationMethod.COUNT;
        if (output.sync() == null || branches < 2 || branches > ValidationOperatorBinding.MAX_RELATIONS + 1
                || inputs.size() != branches + 1) return null;
        long required = count ? NativeValidationOwnerReservations.scanCountBytes(branches) / (1024 * 1024) : branches + 1L;
        long limit = count ? ValidationMemberResources.processByteLimit() / (1024 * 1024)
                : NativeValidationOwnerReservations.ROW_CONNECTIONS_PER_TABLE;
        if (count && output.sync().writeMode() == WriteMode.APPEND) return null;
        if (required <= limit && (!checkBranchLimit || branches <= ValidationSelectedDeclarations.MAX_UNION_INPUTS)) return null;
        var step = ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        if (step == null || !(step.body() instanceof TransformBody.Union)) return null;

        var target = inputs.getLast();
        if (!"TARGET".equals(target.role()) || !Boolean.TRUE.equals(target.present())
                || !target.sourceId().equals(mapping.target().sourceId()) || !target.table().equals(mapping.target().table())) return null;
        if (count && !target.partitionCount()) return null;
        if (!count && confirmed == null) return null;

        var sources = new HashSet<List<String>>();
        for (var route : output.routes()) {
            if (route.table() == null || route.steps().size() != 1 || !route.steps().getFirst().id().equals(step.id())
                    || !TableRename.apply(route.table(), output.sync().rename()).equals(target.table())
                    || !sources.add(List.of(route.source(), route.table()))) return null;
        }
        for (var input : inputs.subList(0, branches)) {
            if (!sources.remove(List.of(input.sourceId(), input.table()))) return null;
        }
        var ordered = inputs.subList(0, count ? branches : inputs.size());
        if (!ValidationOperatorCompiler.hasOrderedUnionInputs(scope, ordered, output, confirmed, false)) return null;
        if (required <= limit) {
            return new ValidationEvaluation.Finding(ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code(),
                    Map.of("node", step.id(), "resource", "branches", "required", Integer.toString(branches),
                            "limit", Integer.toString(ValidationSelectedDeclarations.MAX_UNION_INPUTS)));
        }
        return new ValidationEvaluation.Finding(ValidationError.FULL_RESOURCE_PLAN_UNAVAILABLE.code(),
                Map.of("node", step.id(), "resource", count ? "MiB" : "connections",
                        "required", Long.toString(required), "limit", Long.toString(limit)));
    }

    static long bytes(ValidationEvaluation.Input input) {
        long bytes = 1024L + 2L * (input.sourceId().length() + input.table().length());
        if (input.database() != null) bytes += 2L * input.database().length();
        if (input.schema() != null) bytes += 2L * input.schema().length();
        for (var index : input.declaredKeys()) {
            bytes += 128;
            for (var field : index.fields()) bytes += 128L + 2L * field.length();
        }
        return bytes;
    }
}
