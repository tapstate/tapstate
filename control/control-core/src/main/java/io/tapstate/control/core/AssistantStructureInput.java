package io.tapstate.control.core;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Converts an explicitly selected JSON example to structure before persistence or provider dispatch. */
public final class AssistantStructureInput {
    private static final Set<String> TYPES = Set.of("<string>", "<boolean>", "<integer>", "<number>", "<null>");
    private int nodes;

    private AssistantStructureInput() { }

    public static String normalize(String input) {
        if (input == null || input.isBlank() || input.length() > 24000) throw invalid();
        try {
            Object parsed = JsonReader.parseUnique(input);
            if (!(parsed instanceof Map<?, ?>)) throw invalid();
            String result = JsonWriter.write(new AssistantStructureInput().shape(parsed, 0));
            if (result.length() > 24000 || result.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 65536) {
                throw invalid();
            }
            return result;
        } catch (IllegalArgumentException invalid) {
            throw invalid();
        }
    }

    private Object shape(Object value, int depth) {
        if (depth > 8 || ++nodes > 1024) throw invalid();
        if (value instanceof Map<?, ?> object) return objectShape(object, depth);
        if (value instanceof List<?> array) return arrayShape(array, depth);
        if (value == null) return "<null>";
        if (value instanceof Boolean) return "<boolean>";
        if (value instanceof Number number) return number instanceof Double || number instanceof java.math.BigDecimal
                ? "<number>" : "<integer>";
        // Browser-generated placeholders remain idempotent; all other strings lose their values.
        return TYPES.contains(value) ? value : "<string>";
    }

    private Map<String, Object> objectShape(Map<?, ?> object, int depth) {
        var result = new LinkedHashMap<String, Object>();
        for (var entry : object.entrySet()) {
            String key = (String) entry.getKey();
            if (key.isBlank() || key.length() > 128 || ConversationState.sensitive(key)
                    || key.codePoints().anyMatch(Character::isISOControl)
                    || ConversationState.credentialName(key)) throw invalid();
            result.put(key, shape(entry.getValue(), depth + 1));
        }
        return result;
    }

    private List<Object> arrayShape(List<?> array, int depth) {
        if (array.isEmpty()) return List.of();
        var items = array.iterator();
        Object first = shape(items.next(), depth + 1);
        // A mixed array has no single provable shape. Check every item before retaining the structure.
        while (items.hasNext()) if (!first.equals(shape(items.next(), depth + 1))) throw invalid();
        return List.of(first);
    }

    private static TapstateException invalid() {
        return new TapstateException(ControlError.MALFORMED_REQUEST,
                Map.of("reason", "provide a bounded JSON object without sensitive fields or mixed structures"), null);
    }
}
