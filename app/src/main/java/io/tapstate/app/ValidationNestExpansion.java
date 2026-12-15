package io.tapstate.app;

import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.runtime.probe.ValidationEvaluation;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** A single gathered array expanded into one output per member, without assuming member order. */
final class ValidationNestExpansion {
    private ValidationNestExpansion() {}

    static boolean shape(List<Step.Inline> steps) {
        if (steps.size() < 2 || steps.size() > 3
                || !(steps.getFirst().body() instanceof TransformBody.Nest nest)
                || !(steps.getLast().body() instanceof TransformBody.Unwind unwind)
                || unwind.elementKey() != null || unwind.includeArrayIndex() == null
                || Boolean.TRUE.equals(unwind.preserveNullAndEmptyArrays()) || unwind.path().contains(".")) return false;
        var root = nest.root();
        if (root == null || root.key() == null || root.key().isEmpty() || root.embed() == null || root.embed().size() != 1
                || root.mode() != null && !root.mode().equals("upsert")) return false;
        var child = root.embed().getFirst();
        if (child.as() != EmbedAs.ARRAY || !unwind.path().equals(child.path()) || !child.rollupFields().isEmpty()
                || child.embed() != null && !child.embed().isEmpty() || child.orOn() != null && !child.orOn().isEmpty()
                || Boolean.TRUE.equals(child.ignoreUpdates())) return false;
        if (steps.size() == 2) return true;
        return steps.get(1).body() instanceof TransformBody.MapProjection map && map.softDelete() == null
                && map.fields().values().stream().allMatch(rule -> rule instanceof FieldRule.Rename rename
                && root.key().contains(rename.sourceField()));
    }

    static boolean eligible(NativeValidationMetadata.Scope scope, ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, List<ValidationEvaluation.Input> inputs) {
        if (scope.method() != ValidationMethod.COUNT || output.sync().writeMode() == WriteMode.APPEND) return false;
        var steps = output.routes().getFirst().steps();
        var source = scope.operatorModel(mapping.source());
        var evidence = scope.relations(mapping.mappingId());
        if (source == null || evidence == null || !evidence.findings().isEmpty() || evidence.relations().size() != 1
                || !"GATHER".equals(evidence.relations().getFirst().direction())) return false;
        var model = source.model().model();
        var primary = model.primaryKey();
        var nest = (TransformBody.Nest) steps.getFirst().body();
        var unwind = (TransformBody.Unwind) steps.getLast().body();
        if (!primary.equals(nest.root().key()) || inputs.getFirst().declaredKeys().stream()
                .noneMatch(index -> index.fields().equals(primary))) return false;
        Map<String, FieldRule> fields = steps.size() == 3
                ? ((TransformBody.MapProjection) steps.get(1).body()).fields() : Map.of();
        var projected = new ArrayList<>(primary);
        var moved = new HashSet<String>();
        for (var entry : fields.entrySet()) {
            var original = ((FieldRule.Rename) entry.getValue()).sourceField();
            if (!moved.add(original) || entry.getKey().equals(unwind.path())) return false;
            projected.set(primary.indexOf(original), entry.getKey());
        }
        projected.add(unwind.includeArrayIndex());
        if (new HashSet<>(projected).size() != projected.size() || unwind.path().equals(unwind.includeArrayIndex())
                || model.fields().stream().anyMatch(field -> field.name().equals(unwind.path())
                || field.name().equals(unwind.includeArrayIndex()) || fields.containsKey(field.name()))) return false;
        return output.sync().matchFieldsForTable(mapping.target().table()).filter(projected::equals).isPresent()
                && inputs.getLast().declaredKeys().stream().anyMatch(index -> index.fields().equals(projected));
    }
}
