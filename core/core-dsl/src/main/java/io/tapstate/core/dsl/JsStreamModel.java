package io.tapstate.core.dsl;

import io.tapstate.core.model.TransformBody;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Projects the event-level AST results into the same stream walk used by the editor. */
final class JsStreamModel {
    private JsStreamModel() {}

    static NodeModelDerivation.StreamOutput derive(String node, String script, Map<String, NodeColumns> columns,
            List<NodeModelEvidence.Input> inputs, JsNodeModel.Analyzer analyzer) {
        var upstream = NodeColumns.merged(columns.values());
        var input = inputs.size() == 1 ? inputs.getFirst().model()
                : NodeModelEvidence.transform(node, new TransformBody.Union(), upstream, inputs, null);
        if (input.uncertainty() == NodeModelEvidence.Reason.JS_NO_ROWS) {
            // Still parse and bound downstream scripts so syntax and budget diagnostics are never hidden.
            var checked = JsNodeModel.derive(script, Map.of(), Map.of(), analyzer);
            var checkedExits = scriptExits(checked);
            boolean syntaxOrLimit = checked.operations().values().stream().anyMatch(result ->
                    result.diagnostic() == JsNodeModel.Diagnostic.SYNTAX || result.diagnostic() == JsNodeModel.Diagnostic.LIMIT);
            var reason = syntaxOrLimit ? NodeModelEvidence.Reason.JS_PARTIAL : NodeModelEvidence.Reason.JS_NO_ROWS;
            var output = syntaxOrLimit ? NodeColumns.unknown("js: " + node + " failed static script analysis")
                    : NodeColumns.known(Map.of());
            var evidence = new NodeModelEvidence(Map.of(), List.of(), reason, Map.of(node, checkedExits));
            return new NodeModelDerivation.StreamOutput(output, NodeModelEvidence.withScriptHistory(evidence, inputs));
        }
        var row = new LinkedHashMap<String, JsNodeModel.Field>();
        input.fields().forEach((name, field) -> row.put(name, new JsNodeModel.Field(field.type(),
                field.presence() == NodeModelEvidence.Presence.REQUIRED ? JsNodeModel.Presence.REQUIRED : JsNodeModel.Presence.CONDITIONAL,
                switch (field.nullability()) {
                    case NON_NULL -> JsNodeModel.Nulls.NON_NULL;
                    case NULL_ONLY -> JsNodeModel.Nulls.NULL_ONLY;
                    default -> JsNodeModel.Nulls.MAY_BE_NULL;
                }, null)));
        boolean openInput = !upstream.known() || input.uncertainty() == NodeModelEvidence.Reason.UNKNOWN_OUTPUT;
        boolean afterMayBeAbsent = openInput || (input.uncertainty() == NodeModelEvidence.Reason.JS_PARTIAL
                && (input.fields().isEmpty() || input.fields().values().stream()
                        .noneMatch(field -> field.presence() == NodeModelEvidence.Presence.REQUIRED)));
        var derived = JsNodeModel.derive(script, row, row, afterMayBeAbsent, openInput, analyzer);
        var exits = scriptExits(derived);
        var fields = new LinkedHashMap<String, NodeModelEvidence.Field>();
        var declarations = new LinkedHashMap<String, String>();
        var origins = new LinkedHashMap<String, String>();
        var retained = new LinkedHashMap<String, List<String>>();
        var rows = derived.rows();
        if (rows != null) rows.fields().forEach((name, field) -> {
            var slot = field.retainedInput();
            var original = slot == null ? null : input.fields().get(slot.field());
            var nullability = switch (field.nulls()) {
                case NULL_ONLY -> NodeModelEvidence.Nullability.NULL_ONLY;
                case NON_NULL -> NodeModelEvidence.Nullability.NON_NULL;
                case MAY_BE_NULL -> NodeModelEvidence.Nullability.MAY_BE_NULL;
            };
            boolean required = !rows.sometimesAbsent() && field.presence() == JsNodeModel.Presence.REQUIRED;
            fields.put(name, new NodeModelEvidence.Field(field.type(), nullability,
                    required ? NodeModelEvidence.Presence.REQUIRED : NodeModelEvidence.Presence.CONDITIONAL,
                    original == null ? null : original.origin()));
            declarations.put(name, DeclaredColumnType.declaredType(field.type(), !required || field.nulls() != JsNodeModel.Nulls.NON_NULL));
            if (derived.retainedRowFields().contains(name) && unchangedOldImage(name, derived)) {
                retained.put(name, List.of(name));
                var origin = upstream.origins().get(name);
                if (origin != null) origins.put(name, origin);
            }
        });
        boolean emitsAnyEvent = derived.operations().values().stream().anyMatch(result ->
                result.output() == null || result.output().maxEmissions() > 0);
        boolean partial = !derived.complete() || rows != null && (rows.sometimesAbsent() || rows.additionalFieldsUnknown())
                || (rows == null && emitsAnyEvent);
        var reason = partial ? NodeModelEvidence.Reason.JS_PARTIAL
                : rows == null ? NodeModelEvidence.Reason.JS_NO_ROWS : input.uncertainty();
        var evidence = new NodeModelEvidence(fields, NodeModelEvidence.project(input.identities(), retained),
                reason, Map.of(node, exits));
        boolean expanded = derived.operations().values().stream().anyMatch(result ->
                result.output() != null && result.output().maxEmissions() > 1);
        boolean unknownColumns = (rows == null && !derived.complete())
                || (rows != null && rows.additionalFieldsUnknown());
        NodeColumns output;
        if (unknownColumns) {
            output = NodeColumns.unknown("js: " + node + " has open or unproven output fields");
        } else {
            var preservedValues = new java.util.LinkedHashSet<String>();
            var unchanged = new java.util.LinkedHashSet<String>();
            if (rows != null && !rows.sometimesAbsent()) rows.fields().forEach((name, field) -> {
                if (new JsNodeModel.Slot(JsNodeModel.Role.AFTER, name).equals(field.retainedInput())
                        && upstream.unchangedFields().contains(name)) {
                    preservedValues.add(name);
                    if (derived.complete() && !expanded && unchangedOldImage(name, derived)) {
                        unchanged.add(name);
                    }
                }
            });
            output = new NodeColumns(declarations, List.of(), null, origins, upstream.expanded() || expanded,
                    only(upstream.numericTypes(), preservedValues), unchanged,
                    only(upstream.stringTypes(), preservedValues), List.of(), List.of(),
                    only(upstream.legacyDecimalDeclarations(), unchanged));
        }
        return new NodeModelDerivation.StreamOutput(output, NodeModelEvidence.withScriptHistory(evidence, inputs));
    }

    private static Map<JsNodeModel.Case, NodeModelEvidence.ScriptExit> scriptExits(JsNodeModel.Derived derived) {
        var exits = new EnumMap<JsNodeModel.Case, NodeModelEvidence.ScriptExit>(JsNodeModel.Case.class);
        derived.operations().forEach((kind, result) -> {
            var output = result.output();
            exits.put(kind, new NodeModelEvidence.ScriptExit(output == null ? null : output.minEmissions(),
                    output == null ? null : output.maxEmissions(), result.diagnostic(), result.detail(),
                    result.line(), result.column()));
        });
        return exits;
    }

    private static <T> Map<String, T> only(Map<String, T> descriptors, java.util.Set<String> carried) {
        var result = new LinkedHashMap<String, T>();
        descriptors.forEach((name, value) -> {
            if (carried.contains(name)) result.put(name, value);
        });
        return result;
    }

    private static boolean unchangedOldImage(String name, JsNodeModel.Derived derived) {
        for (var kind : List.of(JsNodeModel.Case.UPDATE, JsNodeModel.Case.DELETE)) {
            var output = derived.operations().get(kind).output();
            if (output == null || output.maxEmissions() > 1) return false;
            if (output.maxEmissions() == 0) continue;
            if (output.before() == null || output.before().sometimesAbsent()) return false;
            var field = output.before().fields().get(name);
            if (field == null || !new JsNodeModel.Slot(JsNodeModel.Role.BEFORE, name).equals(field.retainedInput())) return false;
        }
        return true;
    }
}
