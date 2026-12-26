package io.tapstate.control.core;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Removes optional whole tables; selected tables and every one of their fields stay intact. */
final class AssistantContextSelection {
    private AssistantContextSelection() { }

    /** The mandatory request fits, but an optional catalog cannot be sent without a table choice. */
    static final class Required extends io.tapstate.core.common.TapstateException {
        Required() { super(ControlError.AI_CONTEXT_TOO_LARGE, Map.of(), null); }
    }

    static Map<String, Object> mandatory(Map<String, Object> context) {
        Map<String, Set<String>> tables = new LinkedHashMap<>();
        collectWizard(object(context.get("currentWizard")), tables);
        collectWizard(object(context.get("workingWizard")), tables);
        for (Object raw : list(context.get("references"))) {
            var ref = object(raw);
            tables.computeIfAbsent(text(ref.get("sourceId")), ignored -> new LinkedHashSet<>()).add(text(ref.get("table")));
        }
        Map<String, Object> result = new LinkedHashMap<>(context);
        if (java.util.Objects.equals(result.get("currentWizard"), result.get("workingWizard"))) {
            result.remove("workingWizard");
        }
        // Durable context carries necessary structured clarification separately from stale feedback.
        result.remove("lastValidationDiagnostics");
        var retained = new ArrayList<Map<String, Object>>();
        var choices = new ArrayList<Map<String, Object>>();
        for (Object raw : list(context.get("sources"))) {
            Map<String, Object> source = object(raw);
            String sourceId = text(source.get("sourceId"));
            var selected = list(source.get("tables")).stream()
                    .filter(table -> tables.getOrDefault(sourceId, Set.of()).contains(text(object(table).get("name"))))
                    .toList();
            if (!selected.isEmpty()) {
                var value = new LinkedHashMap<>(source);
                value.put("tables", selected);
                retained.add(value);
            }
            choices.add(Map.of("sourceId", sourceId, "tables", list(source.get("tables")).stream()
                    .limit(20).map(table -> text(object(table).get("name"))).toList()));
        }
        result.put("sources", List.copyOf(retained));
        if (retained.isEmpty()) {
            result.put("proposalEnabled", false);
            result.put("scopeSelectionRequired", true);
            result.put("availableSources", choices.stream().limit(30).toList());
        }
        return Map.copyOf(result);
    }

    private static void collectWizard(Map<String, Object> wizard, Map<String, Set<String>> tables) {
        Map<String, Object> root = object(wizard.get("root"));
        add(root, tables);
        collectRelations(list(wizard.get("relations")), tables);
        collectUnions(list(root.get("transforms")), tables);
        collectUnions(list(wizard.get("transforms")), tables);
    }
    private static void collectRelations(List<?> relations, Map<String, Set<String>> tables) {
        for (Object raw : relations) {
            Map<String, Object> relation = object(raw);
            add(relation, tables);
            collectUnions(list(relation.get("transforms")), tables);
            collectRelations(list(relation.get("children")), tables);
        }
    }
    private static void collectUnions(List<?> transforms, Map<String, Set<String>> tables) {
        for (Object raw : transforms) {
            Map<String, Object> transform = object(raw);
            if (!"union".equals(transform.get("type"))) continue;
            Map<String, Object> union = object(object(transform.get("config")).get("union"));
            for (Object value : list(union.get("from"))) {
                String ref = text(value);
                int separator = ref.indexOf('.');
                if (separator > 0 && separator < ref.length() - 1) {
                    tables.computeIfAbsent(ref.substring(0, separator), ignored -> new LinkedHashSet<>())
                            .add(ref.substring(separator + 1));
                }
            }
        }
    }
    private static void add(Map<String, Object> node, Map<String, Set<String>> tables) {
        String source = text(node.get("source"));
        String table = text(node.get("table"));
        if (!source.isBlank() && !table.isBlank()) {
            tables.computeIfAbsent(source, ignored -> new LinkedHashSet<>()).add(table);
        }
    }
    private static String text(Object value) { return value instanceof String text ? text : ""; }
    @SuppressWarnings("unchecked") private static Map<String, Object> object(Object value) {
        return value instanceof Map<?, ?> ? (Map<String, Object>) value : Map.of();
    }
    private static List<?> list(Object value) { return value instanceof List<?> list ? list : List.of(); }
}
