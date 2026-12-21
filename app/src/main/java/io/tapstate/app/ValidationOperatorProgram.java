package io.tapstate.app;

import io.tapstate.adapters.pdk.ConnectorRef;
import io.tapstate.adapters.pdk.PdkValidationCounts;
import io.tapstate.core.dsl.ValidationPredicateCompiler;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.*;
import java.util.*;

import static io.tapstate.core.validation.ValidationOperatorBinding.Strategy.*;

/** Rebuilds only the selected route, with the original bindings, before opening either input. */
final class ValidationOperatorProgram {
    static final ValidationValues.Limits ROW = new ValidationValues.Limits(64L * 1024, 8192, 32);
    static final ValidationLinearRules.Limits LIMITS = new ValidationLinearRules.Limits(
            new ValidationPredicate.Limits(ROW, 100000, false), 128, 1024L * 1024);

    private ValidationOperatorProgram() {}

    static final String RANGE_VERSION = "integer-range-v1";

    /** Only the original root filter, optionally followed by one root-preserving Nest. */
    static PdkValidationCounts.Range range(ValidationDeclarations.Inspection output) {
        var steps = ValidationSelectedDeclarations.nestRoute(output);
        if (steps.isEmpty()) {
            if (output.routes().size() != 1 || output.steps().size() != 1) return null;
            steps = output.routes().getFirst().steps();
        } else if (steps.size() != 2 || !(steps.getLast().body() instanceof TransformBody.Nest)) return null;
        if (!(steps.getFirst().body() instanceof TransformBody.Filter filter)) return null;
        var predicate = ValidationPredicateCompiler.compile(steps.getFirst().id(), filter.expr(), LIMITS.predicate());
        if (!(predicate.expression() instanceof ValidationPredicate.Compare comparison)
                || !(comparison.left() instanceof ValidationPredicate.Field field) || field.binding() != -1 || field.path().size() != 1
                || !(comparison.right() instanceof ValidationPredicate.Constant literal) || !(literal.value() instanceof Long value)
                || comparison.operator() == ValidationPredicate.Operator.EQ || comparison.operator() == ValidationPredicate.Operator.NE)
            return null;
        return new PdkValidationCounts.Range(field.path().getFirst(), comparison.operator(), value);
    }

    static List<ValidationOperatorBinding.Rule> rangeRules(List<ValidationOperatorBinding.Rule> rules) {
        var first = rules.getFirst();
        var result = new ArrayList<>(rules);
        result.set(0, new ValidationOperatorBinding.Rule(first.stepId(), first.kind(), RANGE_VERSION, first.digest()));
        return List.copyOf(result);
    }

    /** A content-only child graph cannot change the number of direct, uniquely keyed parents. */
    static boolean countViewParents(ValidationDeclarations.Inspection output,ValidationTaskSpec.Mapping mapping){
        if(output.output().kind()!=ValidationDeclarations.OutputKind.VIEW || !output.pending().isEmpty()
                || output.view().writeMode()==WriteMode.APPEND || output.routes().stream().anyMatch(route->route.table()==null))return false;
        String key=output.view().primaryKey();
        var nests=output.steps().values().stream().filter(step->step.body() instanceof TransformBody.Nest).toList();
        if(nests.size()!=1)return false;
        var step=nests.getFirst();
        var root=((TransformBody.Nest)step.body()).root();
        if(!(step.from() instanceof FromClause.Aliases aliases) || !List.of(key).equals(root.key())
                || root.mode()!=null && !root.mode().equals("upsert") || root.embed()==null
                || root.embed().stream().anyMatch(child->child.as()!=EmbedAs.ARRAY || key.equals(child.path()) || child.rollupFields().containsKey(key)))return false;
        var selector=aliases.aliases().get(root.from());
        var parents=output.routes().stream().filter(route->route.selector().equals(selector)
                && !route.steps().isEmpty() && route.steps().getFirst().id().equals(step.id())).toList();
        if(parents.size()!=1)return false;
        var parent=parents.getFirst();
        if(!parent.source().equals(mapping.source().sourceId()) || !parent.table().equals(mapping.source().table()))return false;
        for(var tail:parent.steps().subList(1,parent.steps().size())){
            if(!(tail.body() instanceof TransformBody.MapProjection map) || map.softDelete()!=null ||
                    map.fields().containsKey(key) || map.fields().values().stream().anyMatch(field ->
                            field instanceof FieldRule.Rename rename && rename.sourceField().equals(key)))return false;
        }
        return true;
    }

    static List<ValidationOperatorBinding.Rule> parentCountRules(ValidationDeclarations.Inspection output,String definition){
        return List.of(new ValidationOperatorBinding.Rule(output.output().id(),"view","parent-count-v1",
                CanonicalHash.ofText(definition+"/"+output.output().id())));
    }

    static List<ValidationOperatorBinding.Rule> rules(ValidationDeclarations.Inspection output, String definition) {
        return rules(output, definition, Set.of());
    }

    static Set<String> jsonExpansions(ValidationOperatorBinding binding) {
        return binding.rules().stream().filter(rule -> rule.kind().equals("unwind") && rule.version().equals("json-array-v1"))
                .map(ValidationOperatorBinding.Rule::stepId).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    static List<ValidationOperatorBinding.Rule> rules(ValidationDeclarations.Inspection output, String definition,
                                                       Set<String> jsonExpansions) {
        if(output.output().kind()==ValidationDeclarations.OutputKind.VIEW && output.steps().isEmpty())
            return List.of(new ValidationOperatorBinding.Rule(output.output().id(),"view","view-v1",CanonicalHash.ofText(definition+"/"+output.output().id())));
        var single=ValidationSelectedDeclarations.singleOperator(output).orElse(null);
        var union = ValidationSelectedDeclarations.terminalUnion(output);
        if (union.isPresent()) {
            var steps = new LinkedHashMap<String,Step.Inline>();
            for (var route : output.routes()) {
                for (var step : route.steps()) {
                    if (step.body() instanceof TransformBody.Filter) steps.put(step.id(), step);
                }
            }
            steps.put(union.get().id(), union.get());
            return steps.values().stream().map(step -> new ValidationOperatorBinding.Rule(step.id(), step.body().type(),
                    step.body() instanceof TransformBody.Union ? "union-v1" : "linear-v1",
                    CanonicalHash.ofText(definition + "/" + step.id()))).toList();
        }
        if (single!=null && single.body() instanceof TransformBody.Join)
            return List.of(new ValidationOperatorBinding.Rule(single.id(),"join","join-v1",CanonicalHash.ofText(definition+"/"+single.id())));
        var nest = ValidationSelectedDeclarations.nestRoute(output);
        if (!nest.isEmpty()) {
            return nest.stream().map(step -> new ValidationOperatorBinding.Rule(step.id(), step.body().type(),
                    switch (step.body()) {
                        case TransformBody.Nest ignored -> "nest-v1";
                        case TransformBody.Filter ignored -> "nest-filter-v1";
                        case TransformBody.Unwind ignored -> "nest-ordinal-count-v1";
                        case TransformBody.MapProjection ignored -> "nest-map-v1";
                        default -> throw invalid("nestRule");
                    },
                    CanonicalHash.ofText(definition + "/" + step.id()))).toList();
        }
        if (output.view()!=null && output.routes().size()>1 && output.steps().values().stream()
                .anyMatch(step -> step.body() instanceof TransformBody.Nest)) {
            return output.steps().values().stream().sorted(Comparator.comparing(Step.Inline::id))
                    .map(step -> new ValidationOperatorBinding.Rule(step.id(),step.body().type(),"nest-branches-v1",
                            CanonicalHash.ofText(definition+"/"+step.id()))).toList();
        }
        if (!output.pending().isEmpty() || output.routes().size() != 1) throw invalid("route");
        return output.routes().getFirst().steps().stream().map(step -> new ValidationOperatorBinding.Rule(
                step.id(), step.body().type(), jsonExpansions.contains(step.id()) ? "json-array-v1" : "linear-v1",
                CanonicalHash.ofText(definition + "/" + step.id()))).toList();
    }

    private static final String CONFIRMED_KEY = "confirmed-key";

    static UUID confirmation(ValidationOperatorBinding binding) {
        if (binding.rules().isEmpty()) throw invalid("confirmation");
        var rule = binding.rules().getFirst();
        if (!CONFIRMED_KEY.equals(rule.kind())) throw invalid("confirmation");
        try {
            var id = UUID.fromString(rule.version());
            if (!id.toString().equals(rule.version())) throw invalid("confirmation");
            return id;
        } catch (IllegalArgumentException malformed) {
            throw new TapstateException(ValidationError.INVALID_CONTRACT, Map.of("field", "operator.confirmation"), malformed);
        }
    }

    static List<ValidationOperatorBinding.Rule> confirmed(List<ValidationOperatorBinding.Rule> rules, UUID confirmation) {
        if (confirmation==null) return rules;
        if (rules.isEmpty()) throw invalid("rules");
        var result=new ArrayList<ValidationOperatorBinding.Rule>();
        result.add(new ValidationOperatorBinding.Rule(rules.getFirst().stepId(),CONFIRMED_KEY,confirmation.toString(),
                CanonicalHash.ofText("confirmed-key-v1/"+confirmation)));
        result.addAll(rules);
        return List.copyOf(result);
    }

    static Map<List<String>, ValidationLinearRules> unionFilters(ValidationDeclarations.Inspection output) {
        var filters = new HashMap<List<String>, ValidationLinearRules>();
        for (var route : output.routes()) {
            if (route.steps().size() == 1) continue;
            var prefix = route.steps().subList(0, route.steps().size() - 1);
            filters.put(List.of(route.source(), route.table()), ValidationLinearRules.compile(output.output().id(), prefix, LIMITS));
        }
        return Map.copyOf(filters);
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
            if(saved.original().task().settings().full().method()==ValidationMethod.COUNT && countViewParents(output,mapping)){
                if(!binding.rules().equals(parentCountRules(output,task.dependencyHashes().get(task.pipelineId())))
                        || binding.source().strategy()!=NATIVE_COUNT || binding.target().strategy()!=NATIVE_COUNT
                        || !binding.relations().isEmpty() || !binding.branches().isEmpty())throw invalid("viewParentCount");
                requireSide(mapping.source(),binding.source(),artifacts);
                requireSide(mapping.target(),binding.target(),artifacts);
                continue;
            }
            var expected = rules(output, task.dependencyHashes().get(task.pipelineId()), jsonExpansions(binding));
            if(saved.original().task().settings().full().method()!=ValidationMethod.COUNT)
                expected=confirmed(expected,confirmation(binding));
            requireSide(mapping.source(), binding.source(), artifacts);
            requireSide(mapping.target(), binding.target(), artifacts);
            if (!binding.rules().isEmpty() && RANGE_VERSION.equals(binding.rules().getFirst().version())) {
                var filter = range(output);
                if (filter == null || binding.source().strategy() != NATIVE_COUNT || !binding.branches().isEmpty()
                        || !binding.relations().isEmpty() || !binding.rules().equals(rangeRules(expected)))
                    throw invalid("range");
                saved.countRanges.put(mapping.mappingId(), filter);
                continue;
            }
            if (!binding.rules().equals(expected)) throw invalid("rules");
            var history = ValidationHistoryInput.inspect(output);
            if (history == null && (ValidationReplay.needed(output) || saved.aggregates.containsKey(mapping.mappingId()))) continue;
            if (history != null && (history.destination() == null
                    || saved.original().task().settings().full().method() == ValidationMethod.FULL_COLUMN
                    || binding.target().physicalKey().stream().anyMatch(key -> key.path().getFirst().equals(history.destination()))))
                throw invalid("history");
            if (!binding.branches().isEmpty()) {
                if (ValidationSelectedDeclarations.terminalUnion(output).isEmpty()) throw invalid("unionShape");
                var filters = unionFilters(output);
                if (!filters.isEmpty()) {
                    if (binding.source().strategy() != ORDERED_SCAN || binding.branches().stream()
                            .anyMatch(branch -> branch.read().strategy() != ORDERED_SCAN)) throw invalid("unionScan");
                    for (var filter : filters.values()) retained += filter.retainedBytes();
                    if (retained > 2L * 1024 * 1024) throw new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED,
                            Map.of("limit", "validation.programs"), null);
                    saved.unionFilters.put(mapping.mappingId(), filters);
                }
                for(var branch:binding.branches()) requireSide(branch.table(),branch.read(),artifacts);
                continue;
            }
            if (saved.join(mapping.mappingId())!=null || ValidationNestPreflight.declare(output,mapping,saved.artifacts()).isPresent()) {
                for (var relation : binding.relations()) {
                    var ref=artifacts.get(relation.source().sourceId());
                    if (ref==null || !ref.contentHash().equals(relation.artifactHash())) throw invalid("relationArtifact");
                }
                var nest = ValidationSelectedDeclarations.nestRoute(output);
                if (ValidationNestExpansion.shape(nest)) {
                    if (saved.original().task().settings().full().method() != ValidationMethod.COUNT
                            || binding.source().strategy() != ORDERED_SCAN || binding.relations().size() != 1
                            || binding.relations().getFirst().shape() != ValidationOperatorBinding.Shape.ARRAY)
                        throw invalid("nestOrdinalCount");
                } else if (!nest.isEmpty() && nest.stream().noneMatch(step -> step.body() instanceof TransformBody.Filter)
                        && saved.original().task().settings().full().method() == ValidationMethod.COUNT
                        && binding.source().strategy() != NATIVE_COUNT) {
                    // A root-preserving Sync can count its verified physical stream without materializing children.
                    if (output.sync() == null || binding.source().strategy() != ORDERED_SCAN
                            || !binding.relations().isEmpty()) throw invalid("nestCount");
                }
                continue;
            }
            if (!binding.relations().isEmpty()) throw invalid("unexpectedRelations");
            if (binding.source().strategy() != ORDERED_SCAN) {
                if (output.steps().values().stream().anyMatch(step -> !(step.body() instanceof TransformBody.MapProjection)))
                    throw invalid("nativeParticipation");
            }
            // Only a non-key value projection can be omitted. Preserve the complete row and identity.
            var program = history == null ? ValidationLinearRules.compile(output, LIMITS)
                    : ValidationLinearRules.compile(output.output().id(), List.of(), LIMITS);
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
