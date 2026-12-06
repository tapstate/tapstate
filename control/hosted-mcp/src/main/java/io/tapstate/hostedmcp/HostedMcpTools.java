package io.tapstate.hostedmcp;

import io.modelcontextprotocol.server.McpStatelessServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema;
import io.tapstate.control.core.ControlApiSchema;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.ListBounds;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.Scope;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.util.List;
import java.util.Map;

/** A read-only hosted projection of existing registered operations. */
final class HostedMcpTools {
    static final String VERIFIED_REQUEST = HostedMcpTools.class.getName() + ".verified";
    private static final List<Operation> OPERATIONS = ControlOperations.registry()
            .exposedOn(io.tapstate.control.core.Frontend.MCP).stream()
            .filter(operation -> operation == ControlOperations.SOURCE_LIST || operation == ControlOperations.PIPELINE_LIST)
            .toList();
    private static final System.Logger LOG = System.getLogger(HostedMcpTools.class.getName());
    private final HostedMcpReadAccess reads;

    HostedMcpTools(HostedMcpReadAccess reads) {
        this.reads = reads;
    }

    static boolean supports(String tool) {
        return OPERATIONS.stream().anyMatch(operation -> name(operation).equals(tool));
    }

    List<SyncToolSpecification> specifications() {
        return OPERATIONS.stream().map(operation -> {
            if (operation.scope() != Scope.READ) throw new IllegalStateException("Hosted read profile contains a write");
            McpSchema.Tool tool = McpSchema.Tool.builder(name(operation))
                    .description(operation.description())
                    .inputSchema(ControlApiSchema.resolve(operation.schema().params()))
                    .build();
            return new SyncToolSpecification(tool, (context, request) -> {
                var verified = (HostedMcpCredentialVerifier.VerifiedRequest) context.get(VERIFIED_REQUEST);
                if (verified == null) throw new IllegalStateException("Hosted request was not authenticated");
                try {
                    Map<String, Object> arguments = request.arguments() == null ? Map.of() : request.arguments();
                    int limit = bound(arguments, "limit", ListBounds.DEFAULT_LIMIT, 1, ListBounds.MAX_LIMIT);
                    int offset = bound(arguments, "offset", 0, 0, Integer.MAX_VALUE);
                    return result(reads.execute(verified.subject(), verified.clusterId(), operation, offset, limit), false);
                } catch (TapstateException failure) {
                    // Runtime arguments and rendered messages may contain connection details.
                    return result(Map.of("code", failure.code().code()), true);
                } catch (Throwable failure) {
                    String correlationId = java.util.UUID.randomUUID().toString();
                    // Keep exception identity for diagnosis without logging credentials from its message.
                    LOG.log(System.Logger.Level.ERROR, "Hosted MCP callback failed: correlationId={0}, operation={1}, exception={2}",
                            correlationId, operation.id(), failure.getClass().getName());
                    return result(Map.of("code", McpSchema.ErrorCodes.INTERNAL_ERROR, "correlationId", correlationId), true);
                }
            });
        }).toList();
    }

    private static McpSchema.CallToolResult result(Object body, boolean error) {
        return McpSchema.CallToolResult.builder().addTextContent(JsonWriter.write(body))
                .structuredContent(body).isError(error).build();
    }

    private static String name(Operation operation) {
        return operation.id().replace('.', '_');
    }

    private static int bound(Map<String, Object> arguments, String name, int fallback, int minimum, int maximum) {
        Object value = arguments.get(name);
        if (value == null) return fallback;
        if (!(value instanceof Number number) || number.doubleValue() != number.longValue()
                || number.longValue() < minimum || number.longValue() > maximum) {
            throw new io.tapstate.core.common.TapstateException(io.tapstate.control.core.ControlError.MALFORMED_REQUEST,
                    Map.of("reason", name + " is outside its supported range"), null);
        }
        return number.intValue();
    }
}
