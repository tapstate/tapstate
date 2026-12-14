package io.tapstate.app;

import dev.cel.common.ast.CelExpr;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationTaskSpec;
import java.util.Set;

/** A direct previous-row reference in a single projection or participation predicate. */
record ValidationHistoryInput(String node, String field, String destination) {
    private static final Set<String> COMPARISONS = Set.of("_==_", "_!=_", "_<_", "_<=_", "_>_", "_>=_");

    static ValidationHistoryInput inspect(ValidationDeclarations.Inspection output) {
        var step = ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        if (step == null || output.routes().size() != 1) return null;
        String destination = null;
        CelExpr value;
        try {
            if (step.body() instanceof TransformBody.Filter filter) {
                if (filter.expr().length() > 16384 || !filter.expr().contains("before")) return null;
                value = RowExpressions.predicateAst(filter.expr()).getExpr();
                if (value.getKind() == CelExpr.ExprKind.Kind.CALL && COMPARISONS.contains(value.call().function())) {
                    var args = value.call().args();
                    if (args.getLast().getKind() == CelExpr.ExprKind.Kind.CONSTANT) value = args.getFirst();
                    else if (args.getFirst().getKind() == CelExpr.ExprKind.Kind.CONSTANT) value = args.getLast();
                }
            } else if (step.body() instanceof TransformBody.MapProjection map && map.softDelete() == null && map.fields().size() == 1) {
                var entry = map.fields().entrySet().iterator().next();
                if (!(entry.getValue() instanceof FieldRule.Computed computed)
                        || computed.celExpr().length() > 16384 || !computed.celExpr().contains("before")) return null;
                value = RowExpressions.valueAst(computed.celExpr()).getExpr();
                destination = entry.getKey();
            } else return null;
        } catch (IllegalArgumentException unsupported) {
            // Leave syntax and unsupported constructs to the existing compiler.
            return null;
        }
        if (value.getKind() != CelExpr.ExprKind.Kind.SELECT || value.select().testOnly()) return null;
        var root = value.select().operand();
        if (root.getKind() != CelExpr.ExprKind.Kind.IDENT || !"before".equals(root.ident().name())
                || value.select().field().length() > 512) return null;
        return new ValidationHistoryInput(step.id(), value.select().field(), destination);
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
