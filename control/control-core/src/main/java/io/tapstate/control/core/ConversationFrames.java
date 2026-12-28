package io.tapstate.control.core;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Only the persisted event vocabulary may be replayed. Delivery adds sequence and localized text later. */
final class ConversationFrames {
    private static final Set<String> DATA = Set.of("type", "data");
    private static final Set<String> STATUS = Set.of("state", "status", "reason", "originTurnId",
            "choices", "companionTables", "unresolvedTables", "diagnostics");
    private static final Set<String> PROPOSAL = Set.of("valid", "candidateWizard", "validation", "diff",
            "modelQuery", "comparisonBase", "outputFields", "baseRevision");

    private ConversationFrames() {}

    static boolean readable(Map<?,?> frame) {
        if (!(frame.get("type") instanceof String type)) return false;
        return switch (type) {
            case "text-start", "text-end" -> frame.size() == 2 && text(frame, "id");
            case "text-delta" -> frame.size() == 2 && frame.get("delta") instanceof String;
            case "finish" -> terminal(frame);
            case "data-proposal" -> proposal(frame);
            default -> frame.keySet().equals(DATA) && frame.get("data") instanceof Map<?,?> data
                    && readableData(type, data);
        };
    }

    private static boolean readableData(String type, Map<?,?> data) {
        return switch (type) {
            case "data-progress" -> data.size() == 2 && oneOf(data.get("stage"), "sources", "design", "validation")
                    && oneOf(data.get("state"), "started", "completed");
            case "data-decision" -> data.size() == 2 && text(data, "sourceTurnId")
                    && oneOf(data.get("action"), "confirm", "replace", "withdraw");
            case "data-status" -> status(data);
            default -> false;
        };
    }

    private static boolean status(Map<?,?> data) {
        if (!"needs-input".equals(data.get("state")) || !STATUS.containsAll(data.keySet())) return false;
        for (var key : List.of("choices", "companionTables", "unresolvedTables", "diagnostics")) {
            if (data.containsKey(key) && !(data.get(key) instanceof List<?>)) return false;
        }
        return (!data.containsKey("originTurnId") || text(data, "originTurnId"))
                && (!data.containsKey("status") || "needs-input".equals(data.get("status")))
                && (data.containsKey("reason") ? oneOf(data.get("reason"), "select-tables", "ambiguous-table")
                                              : data.containsKey("diagnostics"));
    }

    private static boolean proposal(Map<?,?> frame) {
        if (!text(frame, "proposalId") || !(frame.get("data") instanceof Map<?,?> data)
                || !PROPOSAL.containsAll(data.keySet()) || !(data.get("candidateWizard") instanceof Map<?,?>)) return false;
        return frame.size() == 3 || frame.size() == 5 && Boolean.TRUE.equals(frame.get("titleChanged"))
                && ConversationCodec.positiveLong(frame.get("version"));
    }

    private static boolean terminal(Map<?,?> frame) {
        if (!"failed".equals(frame.get("state"))) {
            return frame.size() == 2 && oneOf(frame.get("state"), "completed", "cancelled", "interrupted");
        }
        if (!(frame.get("code") instanceof String code) || !code.matches("TS[0-9]{7}")) return false;
        return frame.size() == 3 || frame.size() == 4 && ControlError.MALFORMED_REQUEST.code().equals(code)
                && ConversationState.INVALID_INPUT.equals(frame.get("params"));
    }

    private static boolean text(Map<?,?> fields, String key) {
        return fields.get(key) instanceof String value && !value.isBlank();
    }

    private static boolean oneOf(Object value, String... options) {
        return value instanceof String text && List.of(options).contains(text);
    }
}
