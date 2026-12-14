package io.tapstate.mcp;

import io.modelcontextprotocol.server.McpServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema;
import io.tapstate.control.core.ControlApiSchema;
import io.tapstate.control.core.Operation;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.mcpcore.McpOperationCatalog;
import io.tapstate.mcpcore.McpResult;

import java.util.List;

/** Programmatic Spring AI tool projection derived exclusively from the operation registry. */
final class McpToolCatalog {

    private McpToolCatalog() {
    }

    static List<Operation> operations(boolean allowWrite) {
        return McpOperationCatalog.stdioOperations(allowWrite);
    }

    static String toolName(Operation operation) {
        return McpOperationCatalog.toolName(operation);
    }

    static List<SyncToolSpecification> specifications(
            boolean allowWrite, McpOperationExecutor executor) {
        return operations(allowWrite).stream()
                .map(operation -> specification(operation, executor))
                .toList();
    }

    private static SyncToolSpecification specification(
            Operation operation, McpOperationExecutor executor) {
        McpSchema.Tool tool = McpSchema.Tool.builder(toolName(operation))
                .description(operation.description())
                .inputSchema(ControlApiSchema.resolve(operation.schema().params()))
                .outputSchema(ControlApiSchema.resolve(operation.schema().result()))
                .build();
        return new SyncToolSpecification(tool, (exchange, request) -> {
            McpResult result = executor.execute(operation, request.arguments());
            return McpSchema.CallToolResult.builder()
                    .addTextContent(JsonWriter.write(result.body()))
                    .structuredContent(result.body())
                    .isError(result.error())
                    .build();
        });
    }
}
