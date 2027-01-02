package io.tapstate.control.core;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Selects a contiguous suffix without changing the durable transcript or reordering messages. */
final class AssistantRequestBudget {
    record Capacity(long window, long output, long safety, int bytes) {
        Capacity {
            if (window <= 0 || output <= 0 || safety < 0 || bytes <= 0) {
                throw new IllegalArgumentException("Invalid model capacity");
            }
        }
        boolean fits(byte[] payload) {
            // UTF-8 byte fallback contributes at most one token per byte. Charge every serialized
            // byte, including JSON escaping and tools, plus a separate protocol safety allowance.
            return payload.length <= bytes && payload.length <= window - output - safety;
        }
    }
    record Selected(Map<String, Object> body, int historyGroups, int bytes) { }

    private AssistantRequestBudget() { }

    static Selected select(Capacity capacity, List<List<Map<String, String>>> history, String latest,
            Function<List<Map<String, String>>, Map<String, Object>> bodyFactory,
            Function<Map<String, Object>, byte[]> serialize) {
        if (latest == null || latest.isBlank() || latest.length() > 24000) {
            throw new io.tapstate.core.common.TapstateException(ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "text must contain 1 to 24000 UTF-16 code units"), null);
        }
        var selected = new ArrayList<Map<String, String>>();
        selected.add(Map.of("role", "user", "content", latest));
        Map<String, Object> body = bodyFactory.apply(List.copyOf(selected));
        byte[] bytes = serialize.apply(body);
        if (!capacity.fits(bytes)) throw AiProviderService.error(ControlError.AI_CONTEXT_TOO_LARGE);
        int count = 0;
        for (int index = history.size() - 1; index >= 0; index--) {
            var group = history.get(index);
            if (!complete(group)) break;
            var next = new ArrayList<>(group);
            next.addAll(selected);
            Map<String, Object> candidate = bodyFactory.apply(List.copyOf(next));
            byte[] candidateBytes = serialize.apply(candidate);
            if (!capacity.fits(candidateBytes)) break;
            selected = next;
            body = candidate;
            bytes = candidateBytes;
            count++;
        }
        return new Selected(body, count, bytes.length);
    }

    private static boolean complete(List<Map<String, String>> group) {
        if (group.isEmpty() || !"user".equals(group.getFirst().get("role"))
                || !"assistant".equals(group.getLast().get("role"))) return false;
        return group.stream().allMatch(message -> List.of("user", "assistant").contains(message.get("role"))
                && message.get("content") != null && !message.get("content").isBlank()
                && message.keySet().equals(java.util.Set.of("role", "content")));
    }
}
