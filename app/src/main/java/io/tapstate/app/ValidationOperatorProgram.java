package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import java.util.*;

import static io.tapstate.core.validation.ValidationOperatorBinding.Strategy.*;

/** Rebuilds only the selected route, with the original bindings, before opening either input. */
final class ValidationOperatorProgram {
    static final ValidationValues.Limits ROW = new ValidationValues.Limits(64L * 1024, 8192, 32);
    static final ValidationLinearRules.Limits LIMITS = new ValidationLinearRules.Limits(
            new ValidationPredicate.Limits(ROW, 100000, false), 128, 1024 * 1024);

    private ValidationOperatorProgram() {}

    static List<ValidationOperatorBinding.Rule> rules(ValidationDeclarations.Inspection output, String definition) {
        var single=ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        if (single!=null && single.body() instanceof TransformBody.Union)
            return List.of(new ValidationOperatorBinding.Rule(single.id(),"union","union-v1",CanonicalHash.ofText(definition+"/"+single.id())));
        if (single!=null && single.body() instanceof TransformBody.Join)
            return List.of(new ValidationOperatorBinding.Rule(single.id(),"join","join-v1",CanonicalHash.ofText(definition+"/"+single.id())));
        var nest = ValidationSelectedDeclarations.nestRoute(output);
        if (!nest.isEmpty()) {
            return nest.stream().map(step -> new ValidationOperatorBinding.Rule(step.id(), step.body().type(),
                    switch (step.body()) {
                        case TransformBody.Nest ignored -> "nest-v1";
                        case TransformBody.Filter ignored -> "nest-filter-v1";
                        case TransformBody.MapProjection ignored -> "nest-map-v1";
                        default -> throw invalid("nestRule");
                    },
                    CanonicalHash.ofText(definition + "/" + step.id()))).toList();
        }
        if (!output.pending().isEmpty() || output.routes().size() != 1) throw invalid("route");
        return output.routes().getFirst().steps().stream().map(step -> new ValidationOperatorBinding.Rule(
                step.id(), step.body().type(), "linear-v1", CanonicalHash.ofText(definition + "/" + step.id()))).toList();
    }

    static List<ValidationOperatorBinding.Rule> confirmed(List<ValidationOperatorBinding.Rule> rules, UUID confirmation) {
        if (confirmation==null) return rules;
        var result=new ArrayList<ValidationOperatorBinding.Rule>();
        result.add(new ValidationOperatorBinding.Rule(rules.getFirst().stepId(),"confirmed-key",confirmation.toString(),
                CanonicalHash.ofText("confirmed-key-v1/"+confirmation)));
        result.addAll(rules);
        return List.copyOf(result);
    }

    static Map<String,ValidationLinearRules> compile(ValidationSavedDeclarations saved, Map<String,ConnectorRef> artifacts) {
        var programs = new HashMap<String,ValidationLinearRules>();
        var task = saved.original().task().comparison();
        long retained = 0;
        for (var mapping : task.mappings()) {
            var binding = mapping.operator();
            if (binding == null) continue;
            var output = saved.mapping(mapping.mappingId());
            if(output.steps().isEmpty() && binding.rules().isEmpty() && binding.relations().isEmpty() && binding.branches().isEmpty()
                    && saved.original().task().settings().full().method()==ValidationMethod.COUNT){
                requireSide(mapping.source(),binding.source(),artifacts);
                requireSide(mapping.target(),binding.target(),artifacts);
                continue;
            }
            var expected = rules(output, task.dependencyHashes().get(task.pipelineId()));
            if(saved.original().task().settings().full().method()!=ValidationMethod.COUNT)
                expected=confirmed(expected,UUID.fromString(binding.rules().getFirst().version()));
            if (!binding.rules().equals(expected)) throw invalid("rules");
            requireSide(mapping.source(), binding.source(), artifacts);
            requireSide(mapping.target(), binding.target(), artifacts);
            if (ValidationReplay.needed(output) || saved.aggregates.containsKey(mapping.mappingId())) continue;
            if (!binding.branches().isEmpty()) {
                if (!(ValidationSelectedDeclarations.singleOperator(output).orElseThrow().body() instanceof TransformBody.Union))
                    throw invalid("unionShape");
                for(var branch:binding.branches()) requireSide(branch.table(),branch.read(),artifacts);
                continue;
            }
            if (saved.join(mapping.mappingId())!=null || ValidationNestPreflight.declare(output,mapping,saved.artifacts()).isPresent()) {
                for (var relation : binding.relations()) {
                    var ref=artifacts.get(relation.source().sourceId());
                    if (ref==null || !ref.contentHash().equals(relation.artifactHash())) throw invalid("relationArtifact");
                }
                var nest = ValidationSelectedDeclarations.nestRoute(output);
                if (!nest.isEmpty() && nest.stream().noneMatch(step -> step.body() instanceof TransformBody.Filter)
                        && saved.original().task().settings().full().method() == ValidationMethod.COUNT
                        && binding.source().strategy() != NATIVE_COUNT) throw invalid("nestCount");
                continue;
            }
            if (!binding.relations().isEmpty()) throw invalid("unexpectedRelations");
            if (binding.source().strategy() == NATIVE_COUNT) {
                if (output.steps().values().stream().anyMatch(step -> !(step.body() instanceof TransformBody.MapProjection)))
                    throw invalid("nativeParticipation");
            }
            var program = ValidationLinearRules.compile(output, LIMITS);
            retained += program.retainedBytes();
            if (retained > 2L * 1024 * 1024) throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                    Map.of("limit", "validation.programs"), null);
            programs.put(mapping.mappingId(), program);
        }
        return Map.copyOf(programs);
    }

    private static void requireSide(ValidationTaskSpec.Table table, ValidationOperatorBinding.Side side,
                                    Map<String,ConnectorRef> artifacts) {
        var ref = artifacts.get(table.sourceId());
        if (ref == null || !side.artifactHash().equals(ref.contentHash())) throw invalid("artifact");
        if (side.strategy() == ORDERED_SCAN && (side.physicalKey().isEmpty()
                || table.modelVersion() == null || table.codecBinding() == null)) throw invalid("scan");
    }

    static ValidationTaskSpec.Keys keys(ValidationTaskSpec.Mapping mapping) {
        var op = mapping.operator();
        if (op == null) return mapping.keys();
        var fields=op.comparisonKey().stream().map(ValidationOperatorBinding.Component::binding).toList();
        return new ValidationTaskSpec.Keys(mapping.mappingId(),fields,op.target().physicalKey());
    }

    private static TapstateException invalid(String field) {
        return new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "operator." + field), null);
    }
}
