package io.tapstate.runtime.engine;

import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/** Omits processing-time and whole-image calculations from speculative admission. The writer runs the authored maps. */
record SelectedMapAdmission(List<Step.Inline> steps, Set<String> omitted) {
    static SelectedMapAdmission forFilteredPath(List<Step.Inline> steps, Function<String, RowExpressions.RowInputs> analyze) {
        var checked = new ArrayList<Step.Inline>();
        Set<String> unavailable = Set.of();
        for (var step : steps) {
            if (step.body() instanceof TransformBody.Filter filter) {
                var reads = analyze.apply(filter.expr());
                if (!reads.supportsFilterReplay() || !Collections.disjoint(unavailable, reads.columns())) return null;
                checked.add(step);
                continue;
            }
            var map = (TransformBody.MapProjection) step.body();
            var next = new LinkedHashSet<>(unavailable);
            var fields = new LinkedHashMap<>(map.fields());
            for (var rule : map.fields().values()) {
                if (rule instanceof FieldRule.Rename rename) next.remove(rename.sourceField());
            }
            for (var entry : map.fields().entrySet()) {
                String field = entry.getKey();
                boolean unavailableOutput = switch (entry.getValue()) {
                    case FieldRule.Computed computed -> {
                        var reads = analyze.apply(computed.celExpr());
                        yield !reads.supportsImageReplay() || !Collections.disjoint(unavailable, reads.columns());
                    }
                    // A missing rename source can leave an existing output-named field to pass through.
                    case FieldRule.Rename rename -> unavailable.contains(rename.sourceField()) || unavailable.contains(field);
                    default -> false;
                };
                if (unavailableOutput) {
                    next.add(field);
                    if (entry.getValue() instanceof FieldRule.Computed) fields.put(field, FieldRule.drop());
                } else next.remove(field);
            }
            next.remove(map.softDelete());
            unavailable = next;
            checked.add(fields.equals(map.fields()) ? step : Step.inline(step.id(), step.from(),
                    new TransformBody.MapProjection(fields, map.softDelete()), step.execution(), step.experimental()));
        }
        return new SelectedMapAdmission(List.copyOf(checked), Set.copyOf(unavailable));
    }
}
