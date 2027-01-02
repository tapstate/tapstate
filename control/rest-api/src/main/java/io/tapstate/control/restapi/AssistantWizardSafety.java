package io.tapstate.control.restapi;

import io.tapstate.control.core.ConversationState;
import java.util.List;
import java.util.Map;

/** Check the Wizard wire structure before deriving display text, diffs or model input. */
final class AssistantWizardSafety {
    private AssistantWizardSafety() {}

    static boolean sensitive(Map<String, Object> wizard) {
        for (var field : wizard.entrySet()) {
            boolean unsafe = switch (field.getKey()) {
                case "root" -> input(AssistantWizardJson.object(field.getValue()));
                case "related" -> AssistantWizardJson.list(field.getValue()).stream()
                        .map(AssistantWizardJson::object).anyMatch(AssistantWizardSafety::input);
                case "transforms" -> transforms(field.getValue());
                default -> sensitiveField(field.getKey(), field.getValue());
            };
            if (unsafe) return true;
        }
        return false;
    }

    private static boolean input(Map<String, Object> input) {
        return input.entrySet().stream().anyMatch(entry -> "preTransforms".equals(entry.getKey())
                ? transforms(entry.getValue()) : sensitiveField(entry.getKey(), entry.getValue()));
    }

    private static boolean transforms(Object steps) {
        for (Object step : AssistantWizardJson.list(steps)) {
            var transform = AssistantWizardJson.object(step);
            for (var entry : transform.entrySet()) {
                if ("fields".equals(entry.getKey()) && "map".equals(transform.get("type"))) {
                    if (mapFields(AssistantWizardJson.object(entry.getValue()))) return true;
                } else if (sensitiveField(entry.getKey(), entry.getValue())) return true;
            }
        }
        return false;
    }

    private static boolean mapFields(Map<String, Object> fields) {
        // Only the direct false value of a Map output is a deletion. Nested literals remain data.
        return fields.entrySet().stream().anyMatch(entry -> Boolean.FALSE.equals(entry.getValue())
                ? ConversationState.sensitive(entry.getKey()) : sensitiveField(entry.getKey(), entry.getValue()));
    }

    private static boolean sensitiveField(String name, Object value) {
        return ConversationState.credentialName(name) || ConversationState.sensitive(name) || sensitiveValue(value);
    }

    private static boolean sensitiveValue(Object value) {
        if (value instanceof Map<?, ?> map)
            return map.entrySet().stream().anyMatch(e -> sensitiveField(e.getKey().toString(), e.getValue()));
        if (value instanceof List<?> values) return values.stream().anyMatch(AssistantWizardSafety::sensitiveValue);
        return value instanceof String text && ConversationState.sensitive(text);
    }
}
