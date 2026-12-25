package io.tapstate.control.restapi;

import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.spi.store.PipelineDraft;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.tapstate.control.restapi.AssistantWizardJson.*;

/** Only the authorized catalog can prove a Wizard join. Model-supplied field names are not evidence. */
final class AssistantModelEvidence {
    private record Name(String source, String table) {}
    private record Table(List<?> primary, Map<String,String> types) {
        boolean key(List<String> declared) {
            return !primary.isEmpty() && primary.equals(declared) && types.keySet().containsAll(primary);
        }
    }

    private AssistantModelEvidence() {}

    static boolean supports(PipelineDraft.Wizard wizard, Map<String,Object> context) {
        Set<String> ambiguous = new HashSet<>();
        var inventory = inventory(context, ambiguous);
        return inventory != null && validJoins(wizard, context, inventory, ambiguous);
    }

    private static Map<Name,Table> inventory(Map<String,Object> context, Set<String> ambiguous) {
        Map<Name,Table> inventory = new HashMap<>();
        Set<String> seen = new HashSet<>();
        for (var raw : list(context.get("sources"))) {
            var source = object(raw);
            for (var element : list(source.get("tables"))) {
                var table = object(element);
                String name = text(table.get("name"));
                if (!seen.add(name)) ambiguous.add(name);
                var fields = new LinkedHashMap<String,String>();
                for (var field : list(table.get("fields"))) {
                    var info = object(field);
                    String type = text(info.get("type")).strip().toLowerCase(java.util.Locale.ROOT);
                    if (fields.put(text(info.get("name")), type) != null) return null;
                }
                inventory.put(new Name(text(source.get("sourceId")), name), new Table(list(table.get("primaryKey")), fields));
            }
        }
        return inventory;
    }

    private static boolean validJoins(PipelineDraft.Wizard wizard, Map<String,Object> context,
                                      Map<Name,Table> inventory, Set<String> ambiguous) {
        var root = wizard.root();
        if (root == null) return false;
        var table = inventory.get(new Name(root.sourceId(),root.table()));
        if (table == null || !table.key(root.key())) return false;
        if (ambiguous.contains(root.table()) && !selected(context,root.sourceId(),root.table())) return false;
        Map<String,Table> nodes = new HashMap<>();
        nodes.put(root.id(),table);
        for (var input : wizard.related()) {
            var child = inventory.get(new Name(input.sourceId(), input.table()));
            if (child == null || nodes.putIfAbsent(input.id(),child) != null) return false;
            if (ambiguous.contains(input.table()) && !selected(context,input.sourceId(),input.table())) return false;
        }
        for (var input : wizard.related()) {
            var relation = input.relation();
            var parent = nodes.get(input.parentId());
            var child = nodes.get(input.id());
            if (parent == null || relation.on().isEmpty() || relation.orOn() != null && !relation.orOn().isEmpty())
                return false;
            if (relation.shape().holdsRows()) {
                if (!child.key(relation.key()) || !parent.key(relation.on().stream()
                        .map(PipelineDraft.FieldPair::parentField).toList())) return false;
            } else if (!child.key(relation.on().stream().map(PipelineDraft.FieldPair::childField).toList())) {
                return false;
            }
            for (var pair : relation.on()) {
                String type = parent.types().get(pair.parentField());
                if (type == null || type.isBlank() || "unknown".equals(type)
                        || !type.equals(child.types().get(pair.childField()))) return false;
            }
        }
        return true;
    }

    /** Evidence is optional. Never infer a field removal from a sample, a summary or a dynamic expression. */
    static List<Map<String,Object>> outputFields(PipelineDraft.Wizard base, PipelineDraft.Wizard candidate,
                                                 Map<String,Object> context) {
        var catalog = inventory(context, new HashSet<>());
        if (catalog == null) return List.of();
        var before = directFields(base, catalog);
        var after = directFields(candidate, catalog);
        var rows = new ArrayList<Map<String,Object>>();
        after.forEach((path, names) -> {
            var row = new LinkedHashMap<String,Object>();
            row.put("path", path);
            if (before.containsKey(path)) row.put("before", before.get(path));
            row.put("after", names);
            rows.add(Map.copyOf(row));
        });
        return List.copyOf(rows);
    }

    private static Map<String,List<String>> directFields(PipelineDraft.Wizard wizard, Map<Name,Table> catalog) {
        if (wizard == null || wizard.root() == null) return Map.of();
        var fields = new LinkedHashMap<String,List<String>>();
        for (var child : wizard.related()) {
            var table = catalog.get(new Name(child.sourceId(), child.table()));
            var path = child.relation().path();
            if (table == null || table.types().isEmpty() || table.types().size() > 100
                    || !child.relation().shape().hasPath() || path == null || path.contains(".")
                    || !child.parentId().equals(wizard.root().id()) || !child.preTransforms().isEmpty()
                    || wizard.related().stream().anyMatch(row -> row.parentId().equals(child.id()))) continue;
            fields.put(path, List.copyOf(table.types().keySet()));
        }
        for (var step : wizard.transforms()) {
            if ("filter".equals(step.type())) continue;
            if (!"map".equals(step.type())) return Map.of();
            for (var rule : step.fields().entrySet()) {
                var path = rule.getKey();
                if (path.contains(".")) return Map.of();
                var current = fields.remove(path);
                if (current == null || !(rule.getValue() instanceof String value) || !value.startsWith("=")) continue;
                RowExpressions.directObjectProjection(value.substring(1), path)
                        .filter(current::containsAll).ifPresent(names -> fields.put(path, names));
            }
        }
        return fields;
    }

    private static boolean selected(Map<String,Object> context, String source, String table) {
        for (var raw : list(context.get("references"))) {
            var ref = object(raw);
            if (source.equals(ref.get("sourceId")) && table.equals(ref.get("table"))) return true;
        }
        var current = object(context.get("currentWizard"));
        return matches(object(current.get("root")), source, table)
                || selectedRelation(list(current.get("relations")), source, table);
    }

    private static boolean matches(Map<String,Object> input, String source, String table) {
        return source.equals(input.get("source")) && table.equals(input.get("table"));
    }

    private static boolean selectedRelation(List<?> relations, String source, String table) {
        for (var raw : relations) {
            var input = object(raw);
            if (matches(input,source,table) || selectedRelation(list(input.get("children")),source,table)) return true;
        }
        return false;
    }
}
