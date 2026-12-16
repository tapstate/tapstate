package io.tapstate.mcpcore;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.core.ControlOperations;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class McpOperationExecutorPreviewTest {

    @Test
    void previewRunFailedPreservesNonBlankSolutionAndOmitsBlankOrMissingSolution() {
        List<Map<String, Object>> withSolutionEvents = List.of(
                Map.of("runId", "r1", "candidateHash", "h1", "seq", 0, "kind", "run.failed",
                        "payload", Map.of(
                                "code", "TS0490002",
                                "reason", "The embeds under items join on case_no.",
                                "solution", "Join on the parent's key.",
                                "params", Map.of("embedPath", "items"))));
        McpResult withSolution = executePreview(withSolutionEvents);
        assertThat(withSolution.error()).isTrue();
        assertThat(withSolution.body())
                .containsEntry("code", "TS0490002")
                .containsEntry("message", "The embeds under items join on case_no.")
                .containsEntry("solution", "Join on the parent's key.")
                .containsEntry("params", Map.of("embedPath", "items"));

        List<Map<String, Object>> blankSolutionEvents = List.of(
                Map.of("runId", "r2", "candidateHash", "h2", "seq", 0, "kind", "run.failed",
                        "payload", Map.of(
                                "code", "TS0360001",
                                "reason", "Explicit refusal",
                                "solution", "   ")));
        McpResult blankSolution = executePreview(blankSolutionEvents);
        assertThat(blankSolution.error()).isTrue();
        assertThat(blankSolution.body())
                .containsEntry("code", "TS0360001")
                .containsEntry("message", "Explicit refusal")
                .doesNotContainKey("solution");
    }

    private static McpResult executePreview(List<Map<String, Object>> events) {
        ControlTransport transport = new ControlTransport() {
            @Override
            public ControlResponse get(String path) {
                throw new AssertionError("unexpected GET " + path);
            }

            @Override
            public ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash) {
                return new ControlResponse.Success(200, events);
            }

            @Override
            public ControlResponse delete(String path, String expectedContentHash) {
                throw new AssertionError("unexpected DELETE " + path);
            }
        };
        McpOperationExecutor executor = new McpOperationExecutor(transport, VariableExpander.disabled());
        return executor.execute(ControlOperations.PIPELINE_PREVIEW, Map.of(
                "pipelineId", "orders",
                "drafts", List.of(Map.of("content", "kind: pipeline"))));
    }
}
