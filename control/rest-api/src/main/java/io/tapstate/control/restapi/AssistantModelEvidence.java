package io.tapstate.control.restapi;

import io.tapstate.core.dsl.NestJoinSplit;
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
    private record Table(List<?> primary, Map<String,String> types, Map<String,String> origins, Set<String> catalogFields) {
        Table(List<?> primary, Map<String,String> types) {
            this(primary, types, types.keySet().stream().collect(java.util.stream.Collectors.toMap(name -> name, name -> name)), Set.copyOf(types.keySet()));
        }
        boolean key(List<String> declared) {
            return !primary.isEmpty() && types.keySet().containsAll(declared)
                    && primary.equals(declared.stream().map(origins::get).toList());
        }
        boolean coversKey(List<String> fields) {
            if (!types.keySet().containsAll(fields)) return false;
            var on = new LinkedHashMap<String,String>();
            fields.forEach(field -> on.put(field, origins.get(field)));
            // Join predicates may reorder key columns or add equalities; declarations still use key().
            return NestJoinSplit.coversParentKey(on, primary.stream().map(Object::toString).toList());
        }
        boolean preserves(String field) {
            return origins.containsKey(field) && (!catalogFields.contains(field) || field.equals(origins.get(field)));
        }
        Table processed(List<PipelineDraft.Transform> steps) {
            var knownTypes = new LinkedHashMap<>(types);
            var knownOrigins = new LinkedHashMap<>(origins);
            for (var step : steps) {
                if ("filter".equals(step.type())) continue;
                if (!"map".equals(step.type())) return new Table(primary, Map.of(), Map.of(), catalogFields);
                var beforeTypes = new LinkedHashMap<>(knownTypes);
                var beforeOrigins = new LinkedHashMap<>(knownOrigins);
                // Every rule reads the original row; a rename consumes its source even when another
                // rule also writes that source name. Never update provenance in rule iteration order.
                for (var rule : step.fields().entrySet()) {
                    knownTypes.remove(rule.getKey());
                    knownOrigins.remove(rule.getKey());
                    if (rule.getValue() instanceof String value && value.startsWith("$")) {
                        knownTypes.remove(value.substring(1));
                        knownOrigins.remove(value.substring(1));
                    }
                }
                for (var rule : step.fields().entrySet()) {
                    if (rule.getValue() instanceof String value && value.startsWith("$")) {
                        String source = value.substring(1);
                        if (beforeTypes.containsKey(source) && beforeOrigins.containsKey(source)) {
                            knownTypes.put(rule.getKey(), beforeTypes.get(source));
                            knownOrigins.put(rule.getKey(), beforeOrigins.get(source));
                        }
                    }
                }
                if (step.softDelete() != null) {
                    knownTypes.remove(step.softDelete());
                    knownOrigins.remove(step.softDelete());
                }
            }
            return new Table(primary, knownTypes, knownOrigins, catalogFields);
        }
    }

    private AssistantModelEvidence() {}

    static boolean supports(PipelineDraft.Wizard wizard, Map<String,Object> context) {
        return supports(wizard, context, null);
    }

    static boolean supports(PipelineDraft.Wizard wizard, Map<String,Object> context, PipelineDraft.Wizard saved) {
        Set<String> ambiguous = new HashSet<>();
        var inventory = inventory(context, ambiguous);
        return validJoins(wizard, context, inventory, ambiguous, saved);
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
                    if (fields.put(text(info.get("name")), type) != null) return Map.of();
                }
                inventory.put(new Name(text(source.get("sourceId")), name), new Table(list(table.get("primaryKey")), fields));
            }
        }
        return inventory;
    }

    private static boolean validJoins(PipelineDraft.Wizard wizard, Map<String,Object> context,
                                      Map<Name,Table> inventory, Set<String> ambiguous, PipelineDraft.Wizard saved) {
        var root = wizard.root();
        if (root == null) return false;
        var table = inventory.get(new Name(root.sourceId(),root.table()));
        if (table == null) return false;
        table = table.processed(root.preTransforms());
        // Appending a single row needs no match identity. Never invent one for a keyless source.
        boolean keylessAppend = root.key().isEmpty() && wizard.related().isEmpty()
                && wizard.output() != null && "append".equals(wizard.output().config().get("writeMode"));
        if (!keylessAppend && !table.key(root.key())) return false;
        if (ambiguous.contains(root.table()) && !selected(context,root.sourceId(),root.table())) return false;
        Map<String,Table> nodes = new HashMap<>();
        nodes.put(root.id(),table);
        for (var input : wizard.related()) {
            var child = inventory.get(new Name(input.sourceId(), input.table()));
            if (child == null || nodes.putIfAbsent(input.id(),child.processed(input.preTransforms())) != null) return false;
            if (ambiguous.contains(input.table()) && !selected(context,input.sourceId(),input.table())) return false;
        }
        return wizard.related().stream().allMatch(input ->
                validBinding(input, nodes.get(input.parentId()), nodes.get(input.id()), saved, wizard));
    }

    private static boolean validBinding(PipelineDraft.Related input, Table parent, Table child,
                                         PipelineDraft.Wizard saved, PipelineDraft.Wizard candidate) {
        var relation = input.relation();
        if (parent == null || relation.on().isEmpty()) return false;
        boolean inherited = authoredBinding(saved, candidate, input);
        if (relation.orOn() != null && !relation.orOn().isEmpty() && !inherited) return false;
        if (!relation.key().isEmpty() && !child.key(relation.key())) return false;
        if (relation.arrayKey().stream().anyMatch(field -> !child.preserves(field))) return false;
        if (relation.shape().holdsRows()) {
            // An explicit array key overrides the primary key during assembly.
            if (!relation.arrayKey().isEmpty() && !child.key(relation.arrayKey()) && !inherited) return false;
            // Older saved row collections can carry just the assembly key.
            var key = relation.key().isEmpty() && inherited ? relation.arrayKey() : relation.key();
            if (!child.key(key) || !parent.coversKey(relation.on().stream()
                    .map(PipelineDraft.FieldPair::parentField).toList())) return false;
        } else if (!child.coversKey(relation.on().stream().map(PipelineDraft.FieldPair::childField).toList())) {
            return false;
        }
        var joinFields = new ArrayList<>(relation.on());
        if (relation.orOn() != null) relation.orOn().forEach(alternative -> alternative.forEach(
                (childField, parentField) -> joinFields.add(new PipelineDraft.FieldPair(childField, parentField))));
        return joinFields.stream().allMatch(pair -> compatible(parent, child, pair));
    }

    private static boolean compatible(Table parent, Table child, PipelineDraft.FieldPair pair) {
        String type = parent.types().get(pair.parentField());
        return parent.preserves(pair.parentField()) && child.preserves(pair.childField())
                && type != null && !type.isBlank() && !"unknown".equals(type)
                && type.equals(child.types().get(pair.childField()));
    }

    // The relation and both sides of its binding must already belong to the saved Wizard.
    private static boolean authoredBinding(PipelineDraft.Wizard saved, PipelineDraft.Wizard candidate,
                                             PipelineDraft.Related input) {
        if (saved == null || saved.root() == null || !saved.related().contains(input)) return false;
        if (input.parentId().equals(candidate.root().id())) {
            // Preprocessing can change without rebinding a table. Key and join provenance are
            // checked separately against the processed rows, including each fallback join.
            var prior = saved.root();
            var next = candidate.root();
            return prior.id().equals(next.id()) && prior.sourceId().equals(next.sourceId())
                    && prior.table().equals(next.table()) && prior.key().equals(next.key());
        }
        return candidate.related().stream().anyMatch(parent -> parent.id().equals(input.parentId())
                && saved.related().contains(parent));
    }

    /** Evidence is optional. Never infer a field removal from a sample, a summary or a dynamic expression. */
    static List<Map<String,Object>> outputFields(PipelineDraft.Wizard base, PipelineDraft.Wizard candidate,
                                                 Map<String,Object> context) {
        var catalog = inventory(context, new HashSet<>());
        if (catalog.isEmpty()) return List.of();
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
            var beforeStep = new LinkedHashMap<>(fields);
            for (var rule : step.fields().entrySet()) {
                fields.remove(rule.getKey());
                if (rule.getValue() instanceof String value && value.startsWith("$")) {
                    fields.remove(value.substring(1));
                }
            }
            if (step.softDelete() != null) fields.remove(step.softDelete());
            for (var rule : step.fields().entrySet()) {
                var path = rule.getKey();
                if (path.contains(".")) return Map.of();
                var current = beforeStep.get(path);
                if (path.equals(step.softDelete()) || current == null || !(rule.getValue() instanceof String value) || !value.startsWith("=")) continue;
                RowExpressions.directObjectProjection(value.substring(1), path)
                        .filter(current::containsAll).ifPresent(names -> fields.put(path, names));
            }
        }
        return fields;
    }

    /** Ask only for an ambiguous table that the compiled candidate actually needs. */
    static Map<String,Object> ambiguity(PipelineDraft.Wizard wizard, Map<String,Object> context) {
        if (wizard.root() == null) return Map.of();
        var inputs = new ArrayList<Name>();
        inputs.add(new Name(wizard.root().sourceId(), wizard.root().table()));
        wizard.related().forEach(child -> inputs.add(new Name(child.sourceId(), child.table())));
        var sources = new LinkedHashMap<String,Set<String>>();
        for (var source : list(context.get("sources"))) {
            var row = object(source);
            for (var table : list(row.get("tables"))) {
                sources.computeIfAbsent(text(object(table).get("name")), ignored -> new java.util.TreeSet<>())
                        .add(text(row.get("sourceId")));
            }
        }
        for (var input : inputs) {
            var matches = sources.get(input.table());
            if (matches == null || matches.size() < 2 || !matches.contains(input.source())
                    || selected(context, input.source(), input.table())) continue;
            var choices = matches.stream().map(source -> Map.of("sourceId", source, "table", input.table())).toList();
            // Keep the next ambiguous table discoverable without treating any alternative as selected.
            var companions = new ArrayList<Map<String,String>>();
            var unresolved = new ArrayList<Map<String,String>>();
            for (var other : inputs.stream().distinct().toList()) {
                if (other.table().equals(input.table())) continue;
                var alternatives = sources.getOrDefault(other.table(), Set.of());
                if (!alternatives.contains(other.source())) continue;
                if (alternatives.size() == 1 || selected(context, other.source(), other.table())) {
                    companions.add(Map.of("sourceId", other.source(), "table", other.table()));
                } else {
                    for (String source : alternatives) unresolved.add(Map.of("sourceId", source, "table", other.table()));
                }
            }
            var feedback = new LinkedHashMap<String,Object>();
            feedback.put("state", "needs-input");
            feedback.put("reason", "ambiguous-table");
            feedback.put("choices", choices);
            feedback.put("companionTables", companions);
            if (!unresolved.isEmpty()) feedback.put("unresolvedTables", unresolved);
            var prior = object(context.get("necessaryClarification"));
            if (prior.containsKey("originTurnId")) feedback.put("originTurnId", prior.get("originTurnId"));
            return Map.copyOf(feedback);
        }
        return Map.of();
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
