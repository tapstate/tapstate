package io.tapstate.app;

import dev.cel.common.CelAbstractSyntaxTree;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationTaskSpec;

/** A direct previous-row reference in a single projection or participation predicate. */
record ValidationHistoryInput(String node, String field, String destination) {
    static ValidationHistoryInput inspect(ValidationDeclarations.Inspection output) {
        var step = ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        if (step == null || output.routes().size() != 1) return null;
        if (step.body() instanceof TransformBody.Filter filter)
            return inspect(step.id(), filter.expr(), null);
        if (step.body() instanceof TransformBody.MapProjection map && map.softDelete() == null && map.fields().size() == 1) {
            var entry = map.fields().entrySet().iterator().next();
            if (entry.getValue() instanceof FieldRule.Computed computed)
                return inspect(step.id(), computed.celExpr(), entry.getKey());
        }
        return null;
    }

    /** A mixed projection may explain a refusal, but must never be skipped as a whole during replay. */
    static ValidationHistoryInput requiredInput(ValidationDeclarations.Inspection output, NativeValidationMetadata.Scope scope,
            ValidationTaskSpec.Mapping mapping, ValidationTaskCompiler.Confirmation confirmation) {
        var step = ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        if (step != null && output.routes().size() == 1 && step.body() instanceof TransformBody.MapProjection map
                && map.fields().size() > 1) {
            for (var entry : map.fields().entrySet()) {
                if (entry.getValue() instanceof FieldRule.Computed computed) {
                    var input = inspect(step.id(), computed.celExpr(), entry.getKey());
                    if (input != null && input.required(scope, mapping, confirmation)) return input;
                }
            }
            return null;
        }
        var input = inspect(output);
        return input != null && input.required(scope, mapping, confirmation) ? input : null;
    }

    private static ValidationHistoryInput inspect(String node, String expression, String destination) {
        if (expression.length() > 16384 || !expression.contains("before")) return null;
        try {
            CelAbstractSyntaxTree ast = destination == null ? RowExpressions.predicateAst(expression) : RowExpressions.valueAst(expression);
            return RowExpressions.previousRowField(ast).filter(field -> field.length() <= 512)
                    .map(field -> new ValidationHistoryInput(node, field, destination)).orElse(null);
        } catch (IllegalArgumentException unsupported) {
            // Leave syntax and unsupported constructs to the existing compiler.
            return null;
        }
    }

    boolean required(NativeValidationMetadata.Scope scope, ValidationTaskSpec.Mapping mapping,
                     ValidationTaskCompiler.Confirmation confirmation) {
        if (destination == null || scope.method() == ValidationMethod.FULL_COLUMN) return true;
        if (confirmation != null && confirmation.fields().stream().anyMatch(pair -> pair.target().equals(destination))) return true;
        var sync = scope.declarations().mapping(mapping.mappingId()).sync();
        if (sync.matchFieldsForTable(mapping.target().table()).filter(fields -> fields.contains(destination)).isPresent()) return true;
        var source = scope.operatorModel(mapping.source());
        return source != null && source.model().model().primaryKey().contains(destination);
    }
}
