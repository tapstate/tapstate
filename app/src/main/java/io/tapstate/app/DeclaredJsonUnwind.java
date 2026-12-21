package io.tapstate.app;

import io.tapstate.adapters.pdk.PdkValidationJson;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ConvertedValue;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.validation.ValidationValues;
import io.tapstate.spi.store.SourceTable;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** An expansion consumes a declared JSON field only while its original type is still known. */
final class DeclaredJsonUnwind {
    private DeclaredJsonUnwind() {}

    static Set<String> fields(SourceTable table) {
        var fields = new HashSet<String>();
        for (var field : table.fields()) if (field.type() == TapstateType.JSON) fields.add(field.name());
        return Set.copyOf(fields);
    }

    static Set<String> through(Set<String> fields, TransformBody body) {
        if (fields.isEmpty() || body instanceof TransformBody.Filter || body instanceof TransformBody.Union) return fields;
        var result = new HashSet<>(fields);
        if (body instanceof TransformBody.MapProjection map) {
            var rules = map.outputFields();
            result.removeAll(rules.keySet());
            for (var rule : rules.values()) if (rule instanceof FieldRule.Rename rename) result.remove(rename.sourceField());
            rules.forEach((name, rule) -> {
                if (rule instanceof FieldRule.Rename rename && fields.contains(rename.sourceField())) result.add(name);
            });
        } else if (body instanceof TransformBody.Unwind unwind) {
            result.remove(unwind.path());
            result.remove(unwind.elementKey());
            result.remove(unwind.includeArrayIndex());
        } else return Set.of();
        return Set.copyOf(result);
    }

    static Set<String> steps(SourceTable table, List<Step.Inline> route) {
        var fields = fields(table);
        var ids = new HashSet<String>();
        for (var step : route) {
            if (step.body() instanceof TransformBody.Unwind unwind && fields.contains(unwind.path())) ids.add(step.id());
            fields = through(fields, step.body());
        }
        return Set.copyOf(ids);
    }

    static Envelope decode(Envelope event, String path, String connector, ValidationValues.Limits limits) {
        var before = decode(event.before(), path, connector, event.src(), limits);
        var after = decode(event.after(), path, connector, event.src(), limits);
        if (before == event.before() && after == event.after()) return event;
        return new Envelope(event.op(), event.ts(), event.src(), before, after, event.schema(), event.positions(), event.removed());
    }

    private static Map<String, Object> decode(Map<String, Object> row, String path, String connector,
                                              String table, ValidationValues.Limits limits) {
        if (row == null) return null;
        Object value = row.get(path);
        while (value instanceof ConvertedValue carrier) value = carrier.value();
        if (!(value instanceof String text)) return row;
        var decoded = PdkValidationJson.expansion(text, connector, table + "." + path, limits);
        if (!(decoded instanceof List<?>)) return row;
        var copy = new LinkedHashMap<>(row);
        copy.put(path, decoded);
        return copy;
    }
}
