package io.tapstate.runtime.engine.validation;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ValidationPredicateCompiler;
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

/** Fields needed by finite predicates over the parent and its complete immediate array. */
public record ValidationNestFilter(List<ValidationPredicate> predicates, Set<String> parentFields,
                                   Map<String, Set<String>> childFields, Set<String> sizedArrays) {
    public ValidationNestFilter {
        predicates = List.copyOf(predicates);
        parentFields = Set.copyOf(parentFields);
        var arrays = new LinkedHashMap<String, Set<String>>();
        childFields.forEach((name, fields) -> arrays.put(name, Set.copyOf(fields)));
        childFields = Map.copyOf(arrays);
        sizedArrays = Set.copyOf(sizedArrays);
    }

    public static ValidationNestFilter compile(List<Step.Inline> steps, ValidationPredicate.Limits limits) {
        var programs = new ArrayList<ValidationPredicate>();
        var parent = new LinkedHashSet<String>();
        var children = new LinkedHashMap<String, Set<String>>();
        var sizes = new LinkedHashSet<String>();
        for (var step : steps) {
            var filter = (TransformBody.Filter) step.body();
            var program = ValidationPredicateCompiler.compile(step.id(), filter.expr(), limits);
            collect(step.id(), program.expression(), Map.of(), parent, children, sizes);
            programs.add(program);
        }
        return new ValidationNestFilter(programs, parent, children, sizes);
    }

    public boolean accepts(List<String> parent, List<String> members) {
        return parentFields.stream().allMatch(name -> parent.contains(name) || childFields.containsKey(name))
                && childFields.values().stream().allMatch(members::containsAll);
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
            Set<String> parent, Map<String, Set<String>> children, Set<String> sizes) {
        switch (expression) {
            case ValidationPredicate.Field field -> field(step, field.binding(), field.path(), aliases, parent, children);
            case ValidationPredicate.Present present -> field(step, present.binding(), present.path(), aliases, parent, children);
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
            Set<String> parent, Map<String, Set<String>> children) {
        if (path.size() != 1) throw unsupported(step);
        if (binding < 0) parent.add(path.getFirst());
        else {
            String array = aliases.get(binding);
            if (array == null) throw unsupported(step);
            children.get(array).add(path.getFirst());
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
