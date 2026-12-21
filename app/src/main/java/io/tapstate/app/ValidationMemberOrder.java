package io.tapstate.app;

import dev.cel.common.ast.CelConstant;
import dev.cel.common.ast.CelExpr;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.runtime.engine.validation.ValidationNestRelations;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Recognizes a direct participation test on a position in an unordered Nest collection. */
record ValidationMemberOrder(String array, long index, String field) {
    private static final Set<String> COMPARISONS = Set.of("_==_", "_!=_", "_<_", "_<=_", "_>_", "_>=_");

    static ValidationEvaluation.Finding inspect(ValidationNestPreflight.Declaration declaration,
            ValidationNestRelations.Plan plan, Map<String, NativeValidationMetadata.Side> observed,
            List<ValidationEvaluation.Input> inputs) {
        if (!declaration.prefix().isEmpty() || declaration.firstStageChildren() != 0
                || declaration.filters().size() != 1 || declaration.outputMap().isPresent()) return null;
        var filter = declaration.filters().getFirst();
        var access = comparison(((TransformBody.Filter) filter.body()).expr());
        if (access == null || observed.get(plan.rootAlias()).model().model().fields().stream()
                .anyMatch(column -> column.name().equals(access.array()))) return null;
        for (var relation : plan.children()) {
            if (relation.shape() != EmbedAs.ARRAY || relation.direction() != ValidationNestRelations.Direction.GATHER
                    || !relation.outputPath().orElseThrow().equals(access.array()) || !relation.children().isEmpty()) continue;
            var side = observed.get(relation.alias());
            var model = side.model().model();
            var join = relation.join().stream().map(ValidationNestRelations.Pair::child).toList();
            // Every matching child has the same join values. A unique join also has no ordering choice.
            if (join.contains(access.field()) || model.fields().stream().noneMatch(column ->
                    column.name().equals(access.field()) && column.type() != TapstateType.UNKNOWN)
                    || model.indexes().stream().anyMatch(key -> key.unique() && join.containsAll(key.fields()))) return null;
            var table = declaration.inputs().get(relation.alias());
            var input = inputs.stream().filter(item -> !item.role().equals("TARGET") && item.sourceId().equals(table.sourceId())
                    && item.table().equals(table.table()) && side.artifactHash().equals(item.artifactHash())).findFirst().orElse(null);
            if (input == null || !Boolean.TRUE.equals(input.present()) || !input.indexQuery()
                    || input.declaredKeys().stream().noneMatch(key -> key.fields().equals(relation.rowKey().orElseThrow()))
                    || input.declaredKeys().stream().anyMatch(key -> join.containsAll(key.fields()))) return null;
            String path = access.array() + "[" + access.index() + "]." + access.field();
            if (path.length() > 512) return null;
            return new ValidationEvaluation.Finding(ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(),
                    Map.of("node", filter.id(), "field", path));
        }
        return null;
    }

    private static ValidationMemberOrder comparison(String expression) {
        if (!expression.contains("[")) return null;
        CelExpr test;
        try {
            test = RowExpressions.predicateAst(expression).getExpr();
        } catch (IllegalArgumentException invalid) {
            return null;
        }
        if (test.getKind() != CelExpr.ExprKind.Kind.CALL || !COMPARISONS.contains(test.call().function())) return null;
        var operands = test.call().args();
        CelExpr value;
        if (operands.getLast().getKind() == CelExpr.ExprKind.Kind.CONSTANT) value = operands.getFirst();
        else if (operands.getFirst().getKind() == CelExpr.ExprKind.Kind.CONSTANT) value = operands.getLast();
        else return null;
        if (value.getKind() != CelExpr.ExprKind.Kind.SELECT || value.select().testOnly()) return null;
        var lookup = value.select().operand();
        if (lookup.getKind() != CelExpr.ExprKind.Kind.CALL || !"_[_]".equals(lookup.call().function())) return null;
        var array = lookup.call().args().getFirst();
        var index = lookup.call().args().getLast();
        if (array.getKind() != CelExpr.ExprKind.Kind.SELECT || array.select().testOnly()
                || index.getKind() != CelExpr.ExprKind.Kind.CONSTANT || index.constant().getKind() != CelConstant.Kind.INT64_VALUE
                || index.constant().int64Value() < 0) return null;
        var row = array.select().operand();
        if (row.getKind() != CelExpr.ExprKind.Kind.IDENT || !"after".equals(row.ident().name())) return null;
        return new ValidationMemberOrder(array.select().field(), index.constant().int64Value(), value.select().field());
    }
}
