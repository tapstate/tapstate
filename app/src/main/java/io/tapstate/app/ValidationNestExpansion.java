package io.tapstate.app;

import io.tapstate.core.dsl.UnwindWriteKeys;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.WriteMode;
import io.tapstate.core.validation.ValidationError;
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
                || UnwindWriteKeys.elementLocator(unwind) == null
                || Boolean.TRUE.equals(unwind.preserveNullAndEmptyArrays()) || unwind.path().contains(".")) return false;
        var root = nest.root();
        if (root == null || root.key() == null || root.key().isEmpty() || root.embed() == null || root.embed().size() != 1
                || root.mode() != null && !root.mode().equals("upsert")) return false;
        var child = root.embed().getFirst();
        if (child.as() != EmbedAs.ARRAY || !unwind.path().equals(child.path()) || !child.rollupFields().isEmpty()
                || child.embed() != null && !child.embed().isEmpty() || child.orOn() != null && !child.orOn().isEmpty()
                || Boolean.TRUE.equals(child.ignoreUpdates())) return false;
        // Counting gathered groups is exact only when expansion uses that same member identity.
        if (unwind.elementKey() != null && !List.of(unwind.elementKey()).equals(child.arrayKey())) return false;
        if (steps.size() == 2) return true;
        return steps.get(1).body() instanceof TransformBody.MapProjection map && map.softDelete() == null
                && map.fields().values().stream().allMatch(rule -> rule instanceof FieldRule.Rename rename
                && root.key().contains(rename.sourceField()));
    }

    static boolean eligible(NativeValidationMetadata.Scope scope, ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, List<ValidationEvaluation.Input> inputs) {
        return scope.method() == ValidationMethod.COUNT && hasWriteKey(scope, output, mapping, inputs, null);
    }

    static ValidationEvaluation.Finding ordinalFinding(NativeValidationMetadata.Scope scope,
            ValidationDeclarations.Inspection output, ValidationTaskSpec.Mapping mapping,
            List<ValidationEvaluation.Input> inputs, ValidationTaskCompiler.Confirmation confirmed) {
        if (confirmed == null || scope.method() == ValidationMethod.COUNT || output.sync() == null
                || inputs.size() < 2 || inputs.size() > 3 || !shape(ValidationSelectedDeclarations.nestRoute(output))
                || !hasWriteKey(scope, output, mapping, inputs, confirmed)) return null;
        var last = output.routes().getFirst().steps().getLast();
        var unwind = (TransformBody.Unwind) last.body();
        // A separate display index affects the final values, not membership or pairing.
        if (unwind.includeArrayIndex() == null
                || unwind.elementKey() != null && scope.method() != ValidationMethod.FULL_COLUMN) return null;
        var relation = scope.relations(mapping.mappingId()).relations().getFirst();
        var join = relation.lookup().stream().map(ValidationEvaluation.RelationKey::sourceField).toList();
        // A self-relation shares the parent's physical reader metadata.
        var child = inputs.stream().filter(input -> !"TARGET".equals(input.role())
                && input.sourceId().equals(relation.source().sourceId()) && input.table().equals(relation.source().table())
                && input.artifactHash().equals(relation.source().artifactHash())).findFirst().orElse(null);
        if (child == null || child.declaredKeys().stream().noneMatch(key -> key.fields().equals(relation.physicalIdentity()))
                || child.declaredKeys().stream().anyMatch(key -> join.containsAll(key.fields()))) return null;
        if (inputs.stream().anyMatch(input -> !Boolean.TRUE.equals(input.present()) || !input.indexQuery())) return null;
        var target = scope.operatorModel(mapping.target());
        var member = scope.operatorModel(new ValidationTaskSpec.Table(child.sourceId(), child.sourceId(), child.database(),
                child.schema(), child.table(), null, null));
        if (target == null || !target.artifactHash().equals(inputs.getLast().artifactHash())
                || member == null || !member.artifactHash().equals(child.artifactHash())
                || member.model().model().indexes().stream().anyMatch(key -> key.unique() && join.containsAll(key.fields())))
            return null;
        var fields = ValidationKeyMetadata.describe(target.model().model()).fields();
        if (confirmed.fields().stream().anyMatch(pair -> !fields.containsKey(pair.target()))) return null;
        if (!fields.containsKey(unwind.includeArrayIndex())) return null;
        return new ValidationEvaluation.Finding(ValidationError.FULL_MEMBER_ORDER_UNAVAILABLE.code(),
                Map.of("node", last.id(), "field", unwind.includeArrayIndex()));
    }

    private static boolean hasWriteKey(NativeValidationMetadata.Scope scope, ValidationDeclarations.Inspection output,
            ValidationTaskSpec.Mapping mapping, List<ValidationEvaluation.Input> inputs,
            ValidationTaskCompiler.Confirmation confirmed) {
        if (output.sync().writeMode() == WriteMode.APPEND) return false;
        var steps = output.routes().getFirst().steps();
        var source = scope.operatorModel(mapping.source());
        var evidence = scope.relations(mapping.mappingId());
        if (source == null || evidence == null || !evidence.findings().isEmpty() || evidence.relations().size() != 1
                || !"GATHER".equals(evidence.relations().getFirst().direction())) return false;
        var model = source.model().model();
        var primary = model.primaryKey();
        var nest = (TransformBody.Nest) steps.getFirst().body();
        var unwind = (TransformBody.Unwind) steps.getLast().body();
        if (unwind.elementKey() != null && (!List.of(unwind.elementKey()).equals(evidence.relations().getFirst().memberIdentity())
                || unwind.elementKey().equals(unwind.path()))) return false;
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
        projected.add(UnwindWriteKeys.elementLocator(unwind));
        if (new HashSet<>(projected).size() != projected.size() || unwind.path().equals(unwind.includeArrayIndex())
                || unwind.elementKey() != null && projected.contains(unwind.includeArrayIndex())
                || model.fields().stream().anyMatch(field -> field.name().equals(unwind.path()) || field.name().equals(unwind.elementKey())
                || field.name().equals(unwind.includeArrayIndex()) || fields.containsKey(field.name()))) return false;
        if (confirmed != null && (!source.artifactHash().equals(inputs.getFirst().artifactHash())
                || !projected.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::source).toList())
                || !projected.equals(confirmed.fields().stream().map(ValidationTaskCompiler.Pair::target).toList()))) return false;
        var target = inputs.getLast();
        var match = output.sync().matchFieldsForTable(mapping.target().table());
        if (match.isEmpty() && (!Boolean.TRUE.equals(target.present()) || !target.indexQuery())) return false;
        return projected.equals(match.orElse(projected))
                && target.declaredKeys().stream().anyMatch(index -> index.fields().equals(projected));
    }
}
