package io.tapstate.control.restapi;

import io.tapstate.core.dsl.NestJoinSplit;
import io.tapstate.core.dsl.RowExpressions;
import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.PipelineDraft;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static io.tapstate.control.restapi.AssistantWizardJson.*;

/** Only the authorized catalog can prove a Wizard join. Model-supplied field names are not evidence. */
final class AssistantModelEvidence {
    private static final String FILTER = "filter";
    private static final String MAP = "map";
    private static final String SOURCE_ID = "sourceId";
    private static final String TABLE = "table";
    private static final String ORIGIN_TURN_ID = "originTurnId";

    private record Name(String source, String table) {
        Map<String,String> reference() {
            return Map.of(SOURCE_ID, source, TABLE, table);
        }
    }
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
            var current = this;
            for (var step : steps) {
                if (FILTER.equals(step.type())) continue;
                if (!MAP.equals(step.type())) return new Table(primary, Map.of(), Map.of(), catalogFields);
                current = current.mapped(step);
            }
            return current;
        }

        private Table mapped(PipelineDraft.Transform step) {
            var mappedTypes = new LinkedHashMap<>(types);
            var mappedOrigins = new LinkedHashMap<>(origins);
            removeConsumed(step, mappedTypes.keySet());
            removeConsumed(step, mappedOrigins.keySet());
            for (var rule : step.fields().entrySet()) {
                if (rule.getValue() instanceof String value && value.startsWith("$")) {
                    String source = value.substring(1);
                    if (types.containsKey(source) && origins.containsKey(source)) {
                        mappedTypes.put(rule.getKey(), types.get(source));
                        mappedOrigins.put(rule.getKey(), origins.get(source));
                    }
                }
            }
            if (step.softDelete() != null) {
                mappedTypes.remove(step.softDelete());
                mappedOrigins.remove(step.softDelete());
            }
            return new Table(primary, mappedTypes, mappedOrigins, catalogFields);
        }
    }

    private AssistantModelEvidence() {}

    static boolean supports(PipelineDraft.Wizard wizard, Map<String,Object> context) {
        return supports(wizard, context, null);
    }

    static boolean supports(PipelineDraft.Wizard wizard, Map<String,Object> context, PipelineDraft.Wizard saved) {
        return supports(wizard, context, saved, wizard.readMode());
    }

    static boolean supports(PipelineDraft.Wizard wizard, Map<String,Object> context,
            PipelineDraft.Wizard saved, ReadMode mode) {
        Set<String> ambiguous = new HashSet<>();
        var inventory = inventory(context, ambiguous);
        return validJoins(wizard, context, inventory, ambiguous, saved)
                && validJoinedReads(wizard, mode == ReadMode.SNAPSHOT_ONLY);
    }

    // A dynamic expression can compile yet fail on an assembled row. Only follow known
    // shapes through direct moves. Arbitrary transforms may change the row completely.
    private static boolean validJoinedReads(PipelineDraft.Wizard wizard, boolean snapshotOnly) {
        Set<String> arrays = new HashSet<>();
        Set<String> optional = new HashSet<>();
        for (var child : wizard.related()) {
            if (!child.parentId().equals(wizard.root().id())) continue;
            var relation = child.relation();
            if (relation.shape() == PipelineDraft.Shape.ARRAY) arrays.add(relation.path());
            if (relation.shape() == PipelineDraft.Shape.OBJECT) optional.add(relation.path());
        }
        return validTransformReads(wizard.transforms(), arrays, optional, snapshotOnly);
    }

    private static boolean validTransformReads(
            List<PipelineDraft.Transform> steps, Set<String> arrays, Set<String> optional, boolean afterOnly) {
        Set<String> nullable = new HashSet<>();
        for (var step : steps) {
            if (arrays.isEmpty() && optional.isEmpty() && nullable.isEmpty()) break;
            if (FILTER.equals(step.type())) {
                var reads = RowExpressions.filterMemberReads(text(step.fields().get("expr")), arrays, optional, nullable);
                if (reads.unsafe()) return false;
                // Map runs for both images of an update. Presence in after proves nothing about before.
                afterOnly |= reads.afterOnly();
                if (afterOnly) {
                    optional.removeAll(reads.presentAfter());
                    nullable.removeAll(reads.presentAfter());
                }
            } else if (MAP.equals(step.type())) {
                if (!validMapReads(step, arrays, optional, nullable)) return false;
                var projected = new HashSet<String>();
                step.fields().forEach((name, value) -> {
                    if ((optional.contains(name) || nullable.contains(name))
                            && value instanceof String expression && expression.startsWith("=")
                            && RowExpressions.directObjectProjection(expression.substring(1), name, nullable.contains(name)).isPresent())
                        projected.add(name);
                });
                moveColumns(step, arrays);
                moveColumns(step, optional);
                moveColumns(step, nullable);
                projected.remove(step.softDelete());
                nullable.addAll(projected);
            } else break;
        }
        return true;
    }

    private static boolean validMapReads(
            PipelineDraft.Transform step, Set<String> arrays, Set<String> optional, Set<String> nullable) {
        for (var value : step.fields().values()) {
            if (!(value instanceof String expression) || !expression.startsWith("=")) continue;
            if (RowExpressions.unsafeValueMemberRead(expression.substring(1), arrays, optional, nullable)) return false;
        }
        return true;
    }

    // Map rules read the same input row. Remove all overwritten and moved names before
    // tracing outputs, including when another rule writes a name consumed by a move.
    private static void removeConsumed(PipelineDraft.Transform step, Set<String> columns) {
        columns.removeAll(step.fields().keySet());
        for (var value : step.fields().values()) {
            if (value instanceof String move && move.startsWith("$")) columns.remove(move.substring(1));
        }
    }

    private static void moveColumns(PipelineDraft.Transform step, Set<String> columns) {
        if (columns.isEmpty()) return;
        var before = new HashSet<>(columns);
        removeConsumed(step, columns);
        step.fields().forEach((name, value) -> {
            if (value instanceof String move && move.startsWith("$") && before.contains(move.substring(1)))
                columns.add(name);
        });
        columns.remove(step.softDelete());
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
                inventory.put(new Name(text(source.get(SOURCE_ID)), name), new Table(list(table.get("primaryKey")), fields));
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
                validBinding(input, nodes.get(input.parentId()), nodes.get(input.id()),
                        authoredBinding(saved, wizard, input, inventory)));
    }

    private static boolean validBinding(PipelineDraft.Related input, Table parent, Table child, boolean inherited) {
        var relation = input.relation();
        if (parent == null || relation.on().isEmpty()) return false;
        if (relation.orOn() != null && !relation.orOn().isEmpty() && !inherited) return false;
        if (!relation.key().isEmpty() && !child.key(relation.key())) return false;
        if (relation.arrayKey().stream().anyMatch(field -> !child.preserves(field))) return false;
        if (!validJoinKey(relation, parent, child, inherited)) return false;
        return joinFields(relation).stream().allMatch(pair -> compatible(parent, child, pair));
    }

    private static boolean validJoinKey(PipelineDraft.Relation relation, Table parent, Table child,
                                        boolean inherited) {
        if (!relation.shape().holdsRows()) {
            return child.coversKey(relation.on().stream().map(PipelineDraft.FieldPair::childField).toList());
        }
        // An explicit array key overrides the primary key during assembly.
        if (!relation.arrayKey().isEmpty() && !child.key(relation.arrayKey()) && !inherited) return false;
        // Older saved row collections can carry just the assembly key.
        var key = relation.key().isEmpty() && inherited ? relation.arrayKey() : relation.key();
        return child.key(key) && parent.coversKey(relation.on().stream()
                .map(PipelineDraft.FieldPair::parentField).toList());
    }

    private static List<PipelineDraft.FieldPair> joinFields(PipelineDraft.Relation relation) {
        var fields = new ArrayList<>(relation.on());
        if (relation.orOn() != null) relation.orOn().forEach(alternative -> alternative.forEach(
                (childField, parentField) -> fields.add(new PipelineDraft.FieldPair(childField, parentField))));
        return fields;
    }

    private static boolean compatible(Table parent, Table child, PipelineDraft.FieldPair pair) {
        String type = parent.types().get(pair.parentField());
        return parent.preserves(pair.parentField()) && child.preserves(pair.childField())
                && type != null && !type.isBlank() && !"unknown".equals(type)
                && type.equals(child.types().get(pair.childField()));
    }

    // The relation and both sides of its binding must already belong to the saved Wizard.
    private static boolean authoredBinding(PipelineDraft.Wizard saved, PipelineDraft.Wizard candidate,
                                             PipelineDraft.Related input, Map<Name,Table> inventory) {
        if (saved == null || saved.root() == null) return false;
        var pairs = joinFields(input.relation());
        var childFields = pairs.stream().map(PipelineDraft.FieldPair::childField).toList();
        if (!savedBinding(saved, input, inventory, childFields)) return false;

        var parentFields = pairs.stream().map(PipelineDraft.FieldPair::parentField).toList();
        if (input.parentId().equals(candidate.root().id())) {
            var prior = saved.root();
            var next = candidate.root();
            return prior.id().equals(next.id()) && Objects.equals(prior.sourceId(), next.sourceId())
                    && Objects.equals(prior.table(), next.table()) && prior.key().equals(next.key())
                    && sameOrigins(inventory.get(new Name(next.sourceId(), next.table())),
                            prior.preTransforms(), next.preTransforms(), parentFields);
        }
        return candidate.related().stream().anyMatch(parent -> parent.id().equals(input.parentId())
                && savedBinding(saved, parent, inventory, parentFields));
    }

    private static boolean savedBinding(PipelineDraft.Wizard saved, PipelineDraft.Related input,
                                        Map<Name,Table> inventory, List<String> fields) {
        var identity = new ArrayList<>(input.relation().arrayKey());
        identity.addAll(fields);
        return saved.related().stream().anyMatch(prior -> prior.id().equals(input.id())
                && prior.parentId().equals(input.parentId())
                && Objects.equals(prior.sourceId(), input.sourceId())
                && Objects.equals(prior.table(), input.table())
                && prior.relation().equals(input.relation())
                && sameOrigins(inventory.get(new Name(input.sourceId(), input.table())),
                        prior.preTransforms(), input.preTransforms(), identity));
    }

    // An unchanged alias can hide a different column behind a join or an assembly key.
    private static boolean sameOrigins(Table table, List<PipelineDraft.Transform> prior,
                                       List<PipelineDraft.Transform> next, List<String> fields) {
        if (prior.equals(next)) return true;
        var before = table.processed(prior).origins();
        var after = table.processed(next).origins();
        return fields.stream().allMatch(key -> before.containsKey(key) && before.get(key).equals(after.get(key)));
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

    private record OutputFields(List<String> names, PipelineDraft.Shape shape, boolean nullable) {}

    private static Map<String,List<String>> directFields(PipelineDraft.Wizard wizard, Map<Name,Table> catalog) {
        if (wizard == null || wizard.root() == null) return Map.of();
        var fields = new LinkedHashMap<String,OutputFields>();
        for (var child : wizard.related()) {
            var table = catalog.get(new Name(child.sourceId(), child.table()));
            var path = child.relation().path();
            if (table == null || table.types().isEmpty()
                    || !child.relation().shape().hasPath() || path == null || path.contains(".")
                    || !child.parentId().equals(wizard.root().id()) || !child.preTransforms().isEmpty()
                    || wizard.related().stream().anyMatch(row -> row.parentId().equals(child.id()))) continue;
            fields.put(path, new OutputFields(List.copyOf(table.types().keySet()), child.relation().shape(), false));
        }
        for (var step : wizard.transforms()) {
            if (FILTER.equals(step.type())) continue;
            if (!MAP.equals(step.type()) || !projectDirectFields(fields, step)) return Map.of();
        }
        var names = new LinkedHashMap<String,List<String>>();
        fields.forEach((path, evidence) -> names.put(path, evidence.names()));
        return names;
    }

    private static boolean projectDirectFields(Map<String,OutputFields> fields, PipelineDraft.Transform step) {
        var beforeStep = new LinkedHashMap<>(fields);
        removeConsumed(step, fields.keySet());
        if (step.softDelete() != null) fields.remove(step.softDelete());
        for (var rule : step.fields().entrySet()) {
            var path = rule.getKey();
            if (path.contains(".")) return false;
            var current = beforeStep.get(path);
            if (path.equals(step.softDelete()) || current == null || current.shape() != PipelineDraft.Shape.OBJECT
                    || !(rule.getValue() instanceof String value) || !value.startsWith("=")) continue;
            // Projecting an absent child can turn it into an explicit null for the next map.
            RowExpressions.directObjectProjection(value.substring(1), path, current.nullable())
                    .filter(current.names()::containsAll)
                    .ifPresent(names -> fields.put(path, new OutputFields(names, current.shape(), true)));
        }
        return true;
    }

    /** Ask only for an ambiguous table that the compiled candidate actually needs. */
    static Map<String,Object> ambiguity(Map<String,Set<String>> proposed, Map<String,Set<String>> saved,
                                        Map<String,Object> context) {
        // Use the same input inventory as schema discovery, including Union steps on every branch.
        var inputs = names(proposed);
        var known = new HashSet<>(names(saved));
        for (var raw : list(context.get("references"))) {
            var ref = object(raw);
            known.add(new Name(text(ref.get(SOURCE_ID)), text(ref.get(TABLE))));
        }
        var sources = tableSources(context);
        for (var input : inputs) {
            var matches = sources.get(input.table());
            if (matches == null || matches.size() < 2 || !matches.contains(input.source())
                    || known.contains(input)) continue;
            return ambiguityFeedback(input, inputs, sources, known, context);
        }
        return Map.of();
    }

    private static List<Name> names(Map<String,Set<String>> inputs) {
        var names = new ArrayList<Name>();
        inputs.forEach((source, tables) -> tables.forEach(table -> names.add(new Name(source, table))));
        return names;
    }

    private static Map<String,Set<String>> tableSources(Map<String,Object> context) {
        var sources = new LinkedHashMap<String,Set<String>>();
        for (var source : list(context.get("sources"))) {
            var row = object(source);
            for (var table : list(row.get("tables"))) {
                sources.computeIfAbsent(text(object(table).get("name")), ignored -> new java.util.TreeSet<>())
                        .add(text(row.get(SOURCE_ID)));
            }
        }
        return sources;
    }

    private static Map<String,Object> ambiguityFeedback(Name input, List<Name> inputs,
                                                        Map<String,Set<String>> sources, Set<Name> known,
                                                        Map<String,Object> context) {
        var choices = sources.get(input.table()).stream()
                .map(source -> new Name(source, input.table()).reference()).toList();
        // Keep the next ambiguous table discoverable without treating any alternative as selected.
        var companions = new ArrayList<Map<String,String>>();
        var unresolved = new ArrayList<Map<String,String>>();
        for (var other : inputs) {
            if (other.table().equals(input.table())) continue;
            var alternatives = sources.getOrDefault(other.table(), Set.of());
            if (!alternatives.contains(other.source())) continue;
            if (alternatives.size() == 1 || known.contains(other)) {
                companions.add(other.reference());
            } else {
                for (String source : alternatives) unresolved.add(new Name(source, other.table()).reference());
            }
        }
        var feedback = new LinkedHashMap<String,Object>();
        feedback.put("state", "needs-input");
        feedback.put("reason", "ambiguous-table");
        feedback.put("choices", choices);
        feedback.put("companionTables", companions);
        if (!unresolved.isEmpty()) feedback.put("unresolvedTables", unresolved);
        var prior = object(context.get("necessaryClarification"));
        if (prior.containsKey(ORIGIN_TURN_ID)) feedback.put(ORIGIN_TURN_ID, prior.get(ORIGIN_TURN_ID));
        return Map.copyOf(feedback);
    }

    private static boolean selected(Map<String,Object> context, String source, String table) {
        for (var raw : list(context.get("references"))) {
            var ref = object(raw);
            if (source.equals(ref.get(SOURCE_ID)) && table.equals(ref.get(TABLE))) return true;
        }
        var current = object(context.get("currentWizard"));
        return matches(object(current.get("root")), source, table)
                || selectedRelation(list(current.get("relations")), source, table);
    }

    private static boolean matches(Map<String,Object> input, String source, String table) {
        return source.equals(input.get("source")) && table.equals(input.get(TABLE));
    }

    private static boolean selectedRelation(List<?> relations, String source, String table) {
        for (var raw : relations) {
            var input = object(raw);
            if (matches(input,source,table) || selectedRelation(list(input.get("children")),source,table)) return true;
        }
        return false;
    }
}
