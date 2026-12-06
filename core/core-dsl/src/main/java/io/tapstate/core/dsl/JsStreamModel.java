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
            return new NodeModelDerivation.StreamOutput(NodeColumns.known(Map.of()), input);
        }
        var row = new LinkedHashMap<String, JsNodeModel.Field>();
        input.fields().forEach((name, field) -> row.put(name, new JsNodeModel.Field(field.type(),
                field.presence() == NodeModelEvidence.Presence.REQUIRED ? JsNodeModel.Presence.REQUIRED : JsNodeModel.Presence.CONDITIONAL,
                switch (field.nullability()) {
                    case NON_NULL -> JsNodeModel.Nulls.NON_NULL;
                    case NULL_ONLY -> JsNodeModel.Nulls.NULL_ONLY;
                    default -> JsNodeModel.Nulls.MAY_BE_NULL;
                }, null)));
        var derived = JsNodeModel.derive(script, row, row, analyzer);
        var exits = new EnumMap<JsNodeModel.Case, NodeModelEvidence.ScriptExit>(JsNodeModel.Case.class);
        derived.operations().forEach((kind, result) -> {
            var output = result.output();
            exits.put(kind, new NodeModelEvidence.ScriptExit(output == null ? null : output.minEmissions(),
                    output == null ? null : output.maxEmissions(), result.diagnostic(), result.detail()));
        });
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
        boolean partial = !derived.complete() || rows != null && (rows.sometimesAbsent() || rows.additionalFieldsUnknown());
        var reason = partial ? NodeModelEvidence.Reason.JS_PARTIAL
                : rows == null ? NodeModelEvidence.Reason.JS_NO_ROWS : input.uncertainty();
        var evidence = new NodeModelEvidence(fields, NodeModelEvidence.project(input.identities(), retained),
                reason, Map.of(node, exits));
        boolean expanded = derived.operations().values().stream().anyMatch(result ->
                result.output() != null && result.output().maxEmissions() > 1);
        var preservedValues = new java.util.LinkedHashSet<String>();
        if (rows != null && !rows.sometimesAbsent()) rows.fields().forEach((name, field) -> {
            if (new JsNodeModel.Slot(JsNodeModel.Role.AFTER, name).equals(field.retainedInput())
                    && upstream.unchangedFields().contains(name)) preservedValues.add(name);
        });
        var output = new NodeColumns(declarations, List.of(), null, origins, upstream.expanded() || expanded,
                only(upstream.numericTypes(), preservedValues), preservedValues,
                only(upstream.stringTypes(), preservedValues), List.of(), List.of(),
                only(upstream.legacyDecimalDeclarations(), preservedValues));
        return new NodeModelDerivation.StreamOutput(output, NodeModelEvidence.withScriptHistory(evidence, inputs));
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
            if (output == null || output.minEmissions() != 1 || output.maxEmissions() != 1
                    || output.before() == null || output.before().sometimesAbsent()) return false;
            var field = output.before().fields().get(name);
            if (field == null || !new JsNodeModel.Slot(JsNodeModel.Role.BEFORE, name).equals(field.retainedInput())) return false;
        }
        return true;
    }
}
