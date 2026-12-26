package io.tapstate.control.core;

import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class AssistantRequestBudgetTest {
    private static List<Map<String, String>> group(String question) {
        return List.of(Map.of("role", "user", "content", question),
                Map.of("role", "assistant", "content", "answer"));
    }
    private static byte[] bytes(Map<String, Object> body) {
        return JsonWriter.write(body).getBytes(StandardCharsets.UTF_8);
    }
    @Test void windowsSelectAContiguousSuffixAndPreserveInterleavedMessagesInTheirOriginalOrder() {
        var history = List.of(group("old".repeat(80)), List.of(
                Map.of("role", "user", "content", "question"),
                Map.of("role", "user", "content", "correction"),
                Map.of("role", "assistant", "content", "corrected answer")), group("recent"));
        var narrow = AssistantRequestBudget.select(new AssistantRequestBudget.Capacity(500, 40, 20, 10000),
                history, "latest", messages -> Map.of("messages", messages), AssistantRequestBudgetTest::bytes);
        var wide = AssistantRequestBudget.select(new AssistantRequestBudget.Capacity(2000, 40, 20, 10000),
                history, "latest", messages -> Map.of("messages", messages), AssistantRequestBudgetTest::bytes);
        assertThat(narrow.historyGroups()).isEqualTo(2);
        assertThat(wide.historyGroups()).isEqualTo(3);
        assertThat(narrow.body().get("messages").toString())
                .containsSubsequence("question", "correction", "corrected answer", "recent", "latest");
        assertThat(history).hasSize(3);
    }
    @Test void countsUtf8EscapingToolsAndMandatoryRequirementsWithoutTruncation() {
        String latest = "\u4e2d\u6587\ud83d\ude80\\\"";
        var required = Map.of("required", "id-at-end", "tool", "\\\"".repeat(80));
        assertThatThrownBy(() -> AssistantRequestBudget.select(
                new AssistantRequestBudget.Capacity(10000, 40, 20, 100), List.of(), latest,
                messages -> Map.of("messages", messages, "context", required), AssistantRequestBudgetTest::bytes))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.AI_CONTEXT_TOO_LARGE));
        assertThatThrownBy(() -> AssistantRequestBudget.select(
                new AssistantRequestBudget.Capacity(10000, 40, 20, 10000), List.of(), "x".repeat(24001),
                messages -> Map.of("messages", messages), AssistantRequestBudgetTest::bytes))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ControlError.MALFORMED_REQUEST));
    }
    @Test void anOrphanOrIncompleteGroupCannotReachTheProviderOrSkipAMiddleGroup() {
        var history = List.of(group("old"), List.of(Map.of("role", "assistant", "content", "orphan")), group("new"));
        var selected = AssistantRequestBudget.select(new AssistantRequestBudget.Capacity(10000, 40, 20, 10000),
                history, "latest", messages -> Map.of("messages", messages), AssistantRequestBudgetTest::bytes);
        assertThat(selected.historyGroups()).isEqualTo(1);
        assertThat(selected.body().toString()).contains("new", "latest").doesNotContain("orphan", "old");
    }
}
