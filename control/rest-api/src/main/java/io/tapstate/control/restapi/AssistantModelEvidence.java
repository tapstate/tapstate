package io.tapstate.control.restapi;

import io.tapstate.spi.store.PipelineDraft;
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
        Map<Name,Table> inventory = new HashMap<>();
        Set<String> ambiguous = new HashSet<>();
        Set<String> seen = new HashSet<>();
        for (var raw : list(context.get("sources"))) {
            var source = object(raw);
            for (var element : list(source.get("tables"))) {
                var table = object(element);
                String name = text(table.get("name"));
                if (!seen.add(name)) ambiguous.add(name);
                var fields = new HashMap<String,String>();
                for (var field : list(table.get("fields"))) {
                    var info = object(field);
                    String type = text(info.get("type")).strip().toLowerCase(java.util.Locale.ROOT);
                    if (fields.put(text(info.get("name")), type) != null) return false;
                }
                inventory.put(new Name(text(source.get("sourceId")), name), new Table(list(table.get("primaryKey")), fields));
            }
        }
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
