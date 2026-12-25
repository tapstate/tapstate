package io.tapstate.control.core;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class AssistantContextSelectionTest {
    @Test void removesOnlyWholeOptionalTablesAndKeepsRequiredRelationKeysAtTheEnd() {
        var mandatoryTable = Map.of("name", "customers", "primaryKey", List.of("id"), "fields", List.of(
                Map.of("name", "name", "type", "string"), Map.of("name", "phone", "type", "string"),
                Map.of("name", "id", "type", "integer")));
        var wizard = Map.of("root", Map.of("source", "src", "table", "orders"), "relations", List.of(
                Map.of("source", "src", "table", "customers", "children", List.of())));
        var context = Map.<String, Object>of("sources", List.of(Map.of("sourceId", "src", "tables", List.of(
                Map.of("name", "orders", "fields", List.of()), mandatoryTable,
                Map.of("name", "unselected", "fields", List.of(Map.of("name", "huge", "type", "x".repeat(20000))))))),
                "currentWizard", wizard, "workingWizard", wizard,
                "effectiveRequirements", List.of(Map.of("sourceTurnId", "early-confirmation", "text", "name and phone only")),
                "necessaryClarification", Map.of("questionId", "unresolved"),
                "lastValidationDiagnostics", List.of(Map.of("code", "stale")), "proposalEnabled", true);
        var reduced = AssistantContextSelection.mandatory(context);
        assertThat(reduced).containsEntry("effectiveRequirements", context.get("effectiveRequirements"))
                .containsEntry("necessaryClarification", context.get("necessaryClarification"))
                .doesNotContainKeys("workingWizard", "lastValidationDiagnostics");
        assertThat(reduced.toString()).doesNotContain("unselected").contains("customers", "id");
        var source = (Map<?, ?>) ((List<?>) reduced.get("sources")).getFirst();
        assertThat(((List<?>) source.get("tables")).contains(mandatoryTable)).isTrue();
        assertThat(context).containsKeys("workingWizard", "lastValidationDiagnostics");
    }
}
