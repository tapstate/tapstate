package io.tapstate.mcpcore;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.client.StorageControlClient;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.Scope;
import io.tapstate.core.common.McpErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class McpOperationCatalogTest {

    @Test
    void remoteOnPremProjectionExcludesStorageConfigurationAndAdminOperations() {
        List<Operation> readOps = McpOperationCatalog.remoteOnPremOperations(false);
        List<Operation> writeOps = McpOperationCatalog.remoteOnPremOperations(true);

        assertThat(readOps).hasSize(23);
        assertThat(writeOps).hasSize(37);
        assertThat(readOps).allSatisfy(op -> {
            assertThat(op.scope()).isEqualTo(Scope.READ);
            assertThat(op.id()).isNotIn(StorageControlClient.OPERATIONS);
        });
        assertThat(writeOps).allSatisfy(op -> {
            assertThat(op.scope()).isNotEqualTo(Scope.ADMIN);
            assertThat(op.id()).isNotIn(StorageControlClient.OPERATIONS);
        });
        assertThat(readOps).extracting(McpOperationCatalog::toolName)
                .contains("source_get", "source_schema", "source_list", "connector_list",
                        "pipeline_preview", "pipeline_status", "data_browser_find")
                .doesNotContain("source_create", "source_update", "source_delete", "source_discover_schema",
                        "pipeline_delete", "pipeline_draft_delete",
                        "artifact_apply", "storage_status", "token_create");
        assertThat(writeOps).extracting(McpOperationCatalog::toolName)
                .contains("source_get", "source_create", "source_update", "source_delete", "source_schema",
                        "source_discover_schema", "artifact_apply", "pipeline_preview",
                        "pipeline_start", "pipeline_stop", "pipeline_pause", "pipeline_resume",
                        "pipeline_delete", "pipeline_draft_delete")
                .doesNotContain("storage_status", "configuration_export", "token_create");
    }

    @Test
    void cloudReadOnlyExtensionsAreFifteenReadOnlySchemaConnectorDataPreviewAndObservabilityOperations() {
        List<Operation> extensions = McpOperationCatalog.cloudReadOnlyExtensions();
        assertThat(extensions).hasSize(15);
        assertThat(extensions).allSatisfy(op -> {
            assertThat(op.scope()).isEqualTo(Scope.READ);
            assertThat(op.schema()).isNotNull();
            assertThat(op.description()).isNotBlank();
        });
        assertThat(extensions).extracting(Operation::id).containsExactlyInAnyOrder(
                ControlOperations.SOURCE_SCHEMA.id(),
                ControlOperations.CONNECTOR_LIST.id(),
                ControlOperations.CONNECTOR_GET.id(),
                ControlOperations.CONNECTION_TEST_RESULT.id(),
                ControlOperations.DATA_BROWSER_COLLECTIONS.id(),
                ControlOperations.DATA_BROWSER_FIND.id(),
                ControlOperations.DATA_BROWSER_STATS.id(),
                ControlOperations.PIPELINE_PREVIEW.id(),
                ControlOperations.PIPELINE_START_CHECKS.id(),
                ControlOperations.PIPELINE_STATUS.id(),
                ControlOperations.PIPELINE_METRICS.id(),
                ControlOperations.PIPELINE_SNAPSHOT.id(),
                ControlOperations.PIPELINE_LOGS.id(),
                ControlOperations.PIPELINE_METRICS_HISTORY.id(),
                ControlOperations.PIPELINE_EXPLAIN.id());
    }

    @Test
    void cloudWriteExtensionsIncludeProbesLifecycleAndConditionalDeletesOnly() {
        List<Operation> extensions = McpOperationCatalog.cloudWriteExtensions();
        assertThat(extensions).hasSize(9);
        assertThat(extensions).allSatisfy(op -> {
            assertThat(op.scope()).isEqualTo(Scope.WRITE);
            assertThat(op.schema()).isNotNull();
            assertThat(op.description()).isNotBlank();
        });
        assertThat(extensions).extracting(Operation::id).containsExactlyInAnyOrder(
                ControlOperations.SOURCE_DISCOVER_SCHEMA.id(),
                ControlOperations.CONNECTION_TEST.id(),
                ControlOperations.SOURCE_DELETE.id(),
                ControlOperations.PIPELINE_DELETE.id(),
                ControlOperations.PIPELINE_DRAFT_DELETE.id(),
                ControlOperations.PIPELINE_START.id(),
                ControlOperations.PIPELINE_STOP.id(),
                ControlOperations.PIPELINE_PAUSE.id(),
                ControlOperations.PIPELINE_RESUME.id());
    }

    @Test
    void disabledVariableExpanderNeverExpandsOrMutatesPlaceholders() {
        VariableExpander disabled = VariableExpander.disabled();
        Map<String, Object> input = Map.of("password", "${DB_PASSWORD}", "nested", List.of("${SECRET}"));
        assertThat(disabled.expand(input)).isSameAs(input);
        assertThat(disabled.containsReference(input)).isFalse();
        assertThat(disabled.restoreReferences(input, input)).isSameAs(input);
    }

    @Test
    void controlTransportDefaultsDelegatePostsAndRejectUnsupportedPutOrStorage() {
        List<String> calls = new ArrayList<>();
        ControlTransport minimal = new ControlTransport() {
            @Override
            public ControlResponse get(String path) {
                return new ControlResponse.Success(200, Map.of("get", path));
            }

            @Override
            public ControlResponse post(String path, Object body, RequestBudget budget, String expectedContentHash) {
                calls.add(path + ":" + budget + ":" + expectedContentHash);
                return new ControlResponse.Success(200, Map.of("path", path));
            }

            @Override
            public ControlResponse delete(String path, String expectedContentHash) {
                return new ControlResponse.Success(204, null);
            }
        };

        assertThat(minimal.post("/api/a", Map.of(), RequestBudget.LIGHT)).isInstanceOf(ControlResponse.Success.class);
        assertThat(minimal.postNdjson("/api/b", Map.of(), RequestBudget.HEAVY))
                .isInstanceOf(ControlResponse.Success.class);
        assertThat(calls).containsExactly("/api/a:LIGHT:null", "/api/b:HEAVY:null");

        assertThat(minimal.delete("/api/sources/orders", "h1", Map.of()))
                .isInstanceOf(ControlResponse.Success.class);
        assertThat(minimal.delete("/api/sources/orders", "h1", null))
                .isInstanceOf(ControlResponse.Success.class);
        assertThatThrownBy(() -> minimal.delete("/api/pipelines/orders", "h1", Map.of("If-Draft-Match", "\"none\"")))
                .isInstanceOf(TapstateException.class)
                .extracting(ex -> ((TapstateException) ex).code())
                .isEqualTo(ControlError.MALFORMED_REQUEST);
        assertThatThrownBy(() -> minimal.put("/api/sources/orders", Map.of(), RequestBudget.HEAVY, "h1"))
                .isInstanceOf(TapstateException.class)
                .extracting(ex -> ((TapstateException) ex).code())
                .isEqualTo(ControlError.MALFORMED_REQUEST);
        assertThatThrownBy(() -> minimal.executeStorage("storage.status", Map.of()))
                .isInstanceOf(TapstateException.class)
                .extracting(ex -> ((TapstateException) ex).code())
                .isEqualTo(ControlError.MALFORMED_REQUEST);
    }

    @Test
    void mcpResultRendersProductErrorDefinitionsAndBlankCodeRejections() {
        McpResult coded = McpResult.coded(
                McpErrorDefinitions.INVALID_SERVER_RESPONSE, Map.of("operation", "pipeline.preview"));
        assertThat(coded.error()).isTrue();
        assertThat(coded.body())
                .containsEntry("code", McpErrorDefinitions.INVALID_SERVER_RESPONSE.code())
                .containsKey("message");

        McpResult rejected = McpResult.from(new ControlResponse.Rejected(502, "", "", Map.of(), Map.of()));
        assertThat(rejected.error()).isTrue();
        assertThat(rejected.body())
                .containsEntry("code", McpErrorDefinitions.SERVER_REJECTED.code())
                .containsEntry("params", Map.of("status", 502));
    }
}
