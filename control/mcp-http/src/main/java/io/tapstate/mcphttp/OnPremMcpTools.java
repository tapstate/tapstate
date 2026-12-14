package io.tapstate.mcphttp;

import io.modelcontextprotocol.common.McpTransportContext;
import io.modelcontextprotocol.server.McpStatelessServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema;
import io.tapstate.control.core.ControlApiSchema;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.Scope;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.mcpcore.ControlTransport;
import io.tapstate.mcpcore.McpOperationCatalog;
import io.tapstate.mcpcore.McpOperationExecutor;
import io.tapstate.mcpcore.McpResult;
import io.tapstate.mcpcore.VariableExpander;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Remote-safe On-Prem HTTP MCP tool catalog built directly from the shared operation registry. */
final class OnPremMcpTools {

    static final String AUTHENTICATED_SESSION = OnPremMcpTools.class.getName() + ".session";

    private static final System.Logger LOG = System.getLogger(OnPremMcpTools.class.getName());

    private final List<Operation> readOperations;
    private final List<Operation> writeOperations;
    private final McpOperationExecutor executor;
    private final OnPremMcpContextBinder binder;

    OnPremMcpTools(ControlTransport transport, OnPremMcpContextBinder binder) {
        this.readOperations = McpOperationCatalog.remoteOnPremOperations(false);
        this.writeOperations = McpOperationCatalog.remoteOnPremOperations(true);
        // Remote HTTP callers must never expand server-side environment variables.
        this.executor = new McpOperationExecutor(
                Objects.requireNonNull(transport, "transport"),
                VariableExpander.disabled());
        this.binder = Objects.requireNonNull(binder, "binder");
    }

    boolean supports(String tool) {
        if (tool == null || tool.isBlank()) {
            return false;
        }
        return writeOperations.stream().anyMatch(operation -> McpOperationCatalog.toolName(operation).equals(tool));
    }

    boolean requiresWrite(String tool) {
        if (tool == null || tool.isBlank()) {
            return false;
        }
        return writeOperations.stream()
                .filter(operation -> McpOperationCatalog.toolName(operation).equals(tool))
                .findFirst()
                .map(operation -> operation.scope() == Scope.WRITE)
                .orElse(false);
    }

    List<Operation> operations(boolean allowWrite) {
        return allowWrite ? writeOperations : readOperations;
    }

    List<SyncToolSpecification> specifications(boolean allowWrite) {
        return operations(allowWrite).stream()
                .map(this::specification)
                .toList();
    }

    private SyncToolSpecification specification(Operation operation) {
        McpSchema.Tool tool = McpSchema.Tool.builder(McpOperationCatalog.toolName(operation))
                .description(operation.description())
                .inputSchema(ControlApiSchema.resolve(operation.schema().params()))
                .outputSchema(ControlApiSchema.resolve(operation.schema().result()))
                .build();
        return new SyncToolSpecification(tool, (context, request) -> invoke(operation, context, request));
    }

    @SuppressWarnings("java:S1181")
    private McpSchema.CallToolResult invoke(
            Operation operation,
            McpTransportContext context,
            McpSchema.CallToolRequest request) {
        var session = (OnPremMcpAuthenticator.AuthenticatedSession) context.get(AUTHENTICATED_SESSION);
        if (session == null) {
            throw new IllegalStateException("On-Prem MCP request was not authenticated");
        }
        try {
            Map<String, Object> arguments = request.arguments() == null ? Map.of() : request.arguments();
            McpResult result = binder.runAs(session, () -> executor.execute(operation, arguments));
            return render(result.body(), result.error());
        } catch (Throwable failure) {
            String correlationId = UUID.randomUUID().toString();
            // Log exception class and correlation id only so credentials in messages can never leak.
            LOG.log(System.Logger.Level.ERROR,
                    "On-Prem HTTP MCP callback failed: correlationId={0}, operation={1}, exception={2}",
                    correlationId, operation.id(), failure.getClass().getName());
            return render(Map.of(
                    "code", McpSchema.ErrorCodes.INTERNAL_ERROR,
                    "correlationId", correlationId), true);
        }
    }

    private static McpSchema.CallToolResult render(Map<String, Object> body, boolean error) {
        return McpSchema.CallToolResult.builder()
                .addTextContent(JsonWriter.write(body))
                .structuredContent(body)
                .isError(error)
                .build();
    }
}
