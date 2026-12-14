package io.tapstate.mcpcore;

import io.tapstate.control.client.StorageControlClient;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Frontend;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.Scope;

import java.util.List;

/** Canonical MCP operation projections shared by local stdio, On-Prem HTTP, and Cloud hosted MCP adapters. */
public final class McpOperationCatalog {

    private static final List<Operation> CLOUD_READ_ONLY_EXTENSIONS = List.of(
            ControlOperations.SOURCE_SCHEMA,
            ControlOperations.CONNECTOR_LIST,
            ControlOperations.CONNECTOR_GET,
            ControlOperations.CONNECTION_TEST_RESULT,
            ControlOperations.DATA_BROWSER_COLLECTIONS,
            ControlOperations.DATA_BROWSER_FIND,
            ControlOperations.DATA_BROWSER_STATS,
            ControlOperations.PIPELINE_PREVIEW,
            ControlOperations.PIPELINE_START_CHECKS,
            ControlOperations.PIPELINE_STATUS,
            ControlOperations.PIPELINE_METRICS,
            ControlOperations.PIPELINE_SNAPSHOT,
            ControlOperations.PIPELINE_LOGS,
            ControlOperations.PIPELINE_METRICS_HISTORY,
            ControlOperations.PIPELINE_EXPLAIN);

    private static final List<Operation> CLOUD_WRITE_EXTENSIONS = List.of(
            ControlOperations.SOURCE_DISCOVER_SCHEMA,
            ControlOperations.CONNECTION_TEST,
            ControlOperations.SOURCE_DELETE,
            ControlOperations.PIPELINE_DELETE,
            ControlOperations.PIPELINE_DRAFT_DELETE,
            ControlOperations.PIPELINE_START,
            ControlOperations.PIPELINE_STOP,
            ControlOperations.PIPELINE_PAUSE,
            ControlOperations.PIPELINE_RESUME);

    private McpOperationCatalog() {
    }

    /** Stable MCP tool identifier derived from an operation id. */
    public static String toolName(Operation operation) {
        return operation.id().replace('.', '_').replace('-', '_');
    }

    /** Operations exposed by the local stdio sidecar, including local storage/configuration tools. */
    public static List<Operation> stdioOperations(boolean allowWrite) {
        return ControlOperations.registry().exposedOn(Frontend.MCP).stream()
                .filter(operation -> operation.scope() == Scope.READ
                        || allowWrite && operation.scope() == Scope.WRITE)
                .toList();
    }

    /**
     * Remote-safe operations exposed by the built-in On-Prem Streamable HTTP {@code /mcp} endpoint.
     * Excludes storage/configuration lifecycle verbs and all admin-scoped operations.
     */
    public static List<Operation> remoteOnPremOperations(boolean allowWrite) {
        return stdioOperations(allowWrite).stream()
                .filter(operation -> !StorageControlClient.OPERATIONS.contains(operation.id()))
                .filter(operation -> operation.scope() != Scope.ADMIN)
                .toList();
    }

    /** Read-only schema, connector, data-browser, and pipeline observability operations shared with Cloud MCP. */
    public static List<Operation> cloudReadOnlyExtensions() {
        return CLOUD_READ_ONLY_EXTENSIONS;
    }

    /** Write operations shared with Cloud MCP under workload:write (probes, lifecycle execution, and deletions). */
    public static List<Operation> cloudWriteExtensions() {
        return CLOUD_WRITE_EXTENSIONS;
    }
}
