package io.tapstate.control.core;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Converts an explicitly selected JSON example to structure before persistence or provider dispatch. */
public final class AssistantStructureInput {
    private static final Set<String> SECRET_NAMES = Set.of("password", "passwd", "secret", "token",
            "apikey", "authorization", "cookie", "privatekey", "credential", "credentials");
    private AssistantStructureInput() { }

    public static String normalize(String input) {
        if (input == null || input.isBlank() || input.length() > 24000) throw invalid();
        try {
            Object parsed = JsonReader.parseUnique(input);
            if (!(parsed instanceof Map<?, ?>)) throw invalid();
            String result = JsonWriter.write(shape(parsed, 0, new int[1]));
            if (result.length() > 24000 || result.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 65536) {
                throw invalid();
            }
            return result;
        } catch (IllegalArgumentException invalid) {
            throw invalid();
        }
    }

    private static Object shape(Object value, int depth, int[] nodes) {
        if (depth > 8 || ++nodes[0] > 1024) throw invalid();
        if (value instanceof Map<?, ?> object) {
            var result = new LinkedHashMap<String, Object>();
            for (var entry : object.entrySet()) {
                String key = (String) entry.getKey();
                String normalized = key.toLowerCase(Locale.ROOT).replace("_", "").replace("-", "");
                if (key.isBlank() || key.length() > 128 || ConversationState.sensitive(key)
                        || key.codePoints().anyMatch(Character::isISOControl)
                        || SECRET_NAMES.contains(normalized) || normalized.endsWith("password")
                        || normalized.endsWith("secret") || normalized.endsWith("token")
                        || normalized.endsWith("apikey") || normalized.endsWith("privatekey")) throw invalid();
                result.put(key, shape(entry.getValue(), depth + 1, nodes));
            }
            return result;
        }
        if (value instanceof List<?> array) {
            var shapes = new ArrayList<Object>();
            for (Object item : array) {
                Object next = shape(item, depth + 1, nodes);
                if (!shapes.contains(next)) shapes.add(next);
                // A mixed array has no single provable shape. Ask for a separate example.
                if (shapes.size() > 1) throw invalid();
            }
            return List.copyOf(shapes);
        }
        if (value == null) return "<null>";
        if (value instanceof Boolean) return "<boolean>";
        if (value instanceof Number number) return number instanceof Double || number instanceof java.math.BigDecimal
                ? "<number>" : "<integer>";
        // Browser-generated placeholders remain idempotent; all other strings lose their values.
        if (Set.of("<string>", "<boolean>", "<integer>", "<number>", "<null>").contains(value)) return value;
        return "<string>";
    }

    private static TapstateException invalid() {
        return new TapstateException(ControlError.MALFORMED_REQUEST,
                Map.of("reason", "provide a bounded JSON object without sensitive fields or mixed structures"), null);
    }
}
