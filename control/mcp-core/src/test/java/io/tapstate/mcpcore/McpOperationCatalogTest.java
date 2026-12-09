package io.tapstate.mcpcore;

import io.tapstate.control.client.StorageControlClient;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.Scope;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class McpOperationCatalogTest {

    @Test
    void remoteOnPremProjectionExcludesStorageConfigurationAndAdminOperations() {
        List<Operation> readOps = McpOperationCatalog.remoteOnPremOperations(false);
        List<Operation> writeOps = McpOperationCatalog.remoteOnPremOperations(true);

        assertThat(readOps).hasSize(23);
        assertThat(writeOps).hasSize(34);
        assertThat(readOps).allSatisfy(op -> {
            assertThat(op.scope()).isEqualTo(Scope.READ);
            assertThat(StorageControlClient.OPERATIONS).doesNotContain(op.id());
        });
        assertThat(writeOps).allSatisfy(op -> {
            assertThat(op.scope()).isNotEqualTo(Scope.ADMIN);
            assertThat(StorageControlClient.OPERATIONS).doesNotContain(op.id());
        });
        assertThat(readOps).extracting(McpOperationCatalog::toolName)
                .contains("source_get", "source_schema", "source_list", "connector_list",
                        "pipeline_preview", "pipeline_status", "data_browser_find")
                .doesNotContain("source_create", "source_update", "source_discover_schema",
                        "artifact_apply", "storage_status", "token_create");
        assertThat(writeOps).extracting(McpOperationCatalog::toolName)
                .contains("source_get", "source_create", "source_update", "source_schema",
                        "source_discover_schema", "artifact_apply", "pipeline_preview", "pipeline_start")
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
    void cloudWriteExtensionsAreNarrowProbeOperationsOnly() {
        List<Operation> extensions = McpOperationCatalog.cloudWriteExtensions();
        assertThat(extensions).hasSize(2);
        assertThat(extensions).allSatisfy(op -> {
            assertThat(op.scope()).isEqualTo(Scope.WRITE);
            assertThat(op.schema()).isNotNull();
            assertThat(op.description()).isNotBlank();
        });
        assertThat(extensions).extracting(Operation::id).containsExactlyInAnyOrder(
                ControlOperations.SOURCE_DISCOVER_SCHEMA.id(),
                ControlOperations.CONNECTION_TEST.id());
    }

    @Test
    void disabledVariableExpanderNeverExpandsOrMutatesPlaceholders() {
        VariableExpander disabled = VariableExpander.disabled();
        Map<String, Object> input = Map.of("password", "${DB_PASSWORD}", "nested", List.of("${SECRET}"));
        assertThat(disabled.expand(input)).isSameAs(input);
        assertThat(disabled.containsReference(input)).isFalse();
        assertThat(disabled.restoreReferences(input, input)).isSameAs(input);
    }
}
