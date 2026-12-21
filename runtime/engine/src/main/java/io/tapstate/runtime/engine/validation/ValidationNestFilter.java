package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationPredicateCompiler;
import io.tapstate.core.model.EmbedAs;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationPredicate;
import io.tapstate.core.validation.ValidationValues;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;

/** Fields needed by finite predicates over the parent, its arrays and declared object paths. */
public record ValidationNestFilter(List<ValidationPredicate> predicates, Set<List<String>> parentFields,
                                   Map<String, Set<List<String>>> childFields, Set<String> sizedArrays) {
    public ValidationNestFilter {
        predicates = List.copyOf(predicates);
        parentFields = Set.copyOf(parentFields);
        var arrays = new LinkedHashMap<String, Set<List<String>>>();
        childFields.forEach((name, fields) -> arrays.put(name, Set.copyOf(fields)));
        childFields = Map.copyOf(arrays);
        sizedArrays = Set.copyOf(sizedArrays);
    }

    public static ValidationNestFilter compile(List<Step.Inline> steps, ValidationPredicate.Limits limits) {
        var programs = new ArrayList<ValidationPredicate>();
        var parent = new LinkedHashSet<List<String>>();
        var children = new LinkedHashMap<String, Set<List<String>>>();
        var sizes = new LinkedHashSet<String>();
        for (var step : steps) {
            var filter = (TransformBody.Filter) step.body();
            var program = ValidationPredicateCompiler.compile(step.id(), filter.expr(), limits);
            collect(step.id(), program.expression(), Map.of(), parent, children, sizes);
            programs.add(program);
        }
        return new ValidationNestFilter(programs, parent, children, sizes);
    }

    public boolean accepts(ValidationNestRelations.Plan plan, BiPredicate<String, String> physicalField) {
        return accepts(plan, physicalField, (relation, field) -> false);
    }

    public boolean accepts(ValidationNestRelations.Plan plan, BiPredicate<String, String> physicalField,
                           BiPredicate<ValidationNestRelations.Relation, String> contributedField) {
        for (var path : parentFields) {
            if (path.size() == 1 && childFields.containsKey(path.getFirst())) continue;
            if (!containsField(plan.rootAlias(), plan.children(), path, physicalField, contributedField)) return false;
        }
        for (var array : childFields.entrySet()) {
            var relation = plan.children().stream().filter(child -> child.shape() == EmbedAs.ARRAY
                    && child.outputPath().orElseThrow().equals(array.getKey())).findFirst().orElse(null);
            if (relation == null || array.getValue().stream().anyMatch(path ->
                    !containsField(relation.alias(), relation.children(), path, physicalField, contributedField))) return false;
        }
        return true;
    }

    private static boolean containsField(String alias, List<ValidationNestRelations.Relation> relations,
            List<String> path, BiPredicate<String, String> physicalField,
            BiPredicate<ValidationNestRelations.Relation, String> contributedField) {
        if (path.size() == 1) {
            String field = path.getFirst();
            boolean found = physicalField.test(alias, field);
            for (var relation : relations) {
                if (relation.outputPath().filter(output -> output.equals(field) || output.startsWith(field + ".")).isPresent())
                    return false;
                if (contributedField.test(relation, field)) {
                    if (found) return false;
                    found = true;
                }
            }
            return found;
        }
        for (var relation : relations) {
            if (relation.shape() != EmbedAs.OBJECT) continue;
            var prefix = List.of(relation.outputPath().orElseThrow().split("\\.", -1));
            if (path.size() > prefix.size() && path.subList(0, prefix.size()).equals(prefix)) {
                return containsField(relation.alias(), relation.children(), path.subList(prefix.size(), path.size()), physicalField, contributedField);
            }
        }
        return false;
    }

    public ValidationPredicate.Result evaluate(ValidationValues.Row row, List<List<Object>> unavailable, Runnable guard) {
        for (var predicate : predicates) {
            guard.run();
            var result = predicate.evaluate(row, unavailable);
            if (!Boolean.TRUE.equals(result.matches())) return result;
        }
        return new ValidationPredicate.Result(true, null);
    }

    private static void collect(String step, ValidationPredicate.Expr expression, Map<Integer, String> aliases,
            Set<List<String>> parent, Map<String, Set<List<String>>> children, Set<String> sizes) {
        switch (expression) {
            case ValidationPredicate.Field field -> field(step, field.binding(), field.path(), aliases, parent, children);
            case ValidationPredicate.Present present -> field(step, present.binding(), present.path(), aliases, parent, children);
            case ValidationPredicate.ArrayElement ignored -> throw unsupported(step);
            case ValidationPredicate.ArraySize size -> {
                String name = array(step, size.array());
                children.computeIfAbsent(name, ignored -> new LinkedHashSet<>());
                sizes.add(name);
            }
            case ValidationPredicate.Exists exists -> {
                String name = array(step, exists.array());
                children.computeIfAbsent(name, ignored -> new LinkedHashSet<>());
                var nested = new HashMap<>(aliases);
                nested.put(exists.binding(), name);
                collect(step, exists.predicate(), nested, parent, children, sizes);
            }
            case ValidationPredicate.Compare compare -> {
                collect(step, compare.left(), aliases, parent, children, sizes);
                collect(step, compare.right(), aliases, parent, children, sizes);
            }
            case ValidationPredicate.And and -> {
                collect(step, and.left(), aliases, parent, children, sizes);
                collect(step, and.right(), aliases, parent, children, sizes);
            }
            case ValidationPredicate.Or or -> {
                collect(step, or.left(), aliases, parent, children, sizes);
                collect(step, or.right(), aliases, parent, children, sizes);
            }
            case ValidationPredicate.Not not -> collect(step, not.operand(), aliases, parent, children, sizes);
            case ValidationPredicate.Constant ignored -> {}
            case ValidationPredicate.FloatingLiteral ignored -> {}
        }
    }

    private static void field(String step, int binding, List<String> path, Map<Integer, String> aliases,
            Set<List<String>> parent, Map<String, Set<List<String>>> children) {
        if (binding < 0) parent.add(path);
        else {
            String array = aliases.get(binding);
            if (array == null) throw unsupported(step);
            children.get(array).add(path);
        }
    }

    private static String array(String step, ValidationPredicate.Expr value) {
        if (value instanceof ValidationPredicate.Field field && field.binding() < 0 && field.path().size() == 1)
            return field.path().getFirst();
        throw unsupported(step);
    }

    private static TapstateException unsupported(String step) {
        return new TapstateException(ValidationError.RULE_UNSUPPORTED,
                Map.of("node", step, "field", "expr", "rule", "nest.filterProjection"), null);
    }
}
