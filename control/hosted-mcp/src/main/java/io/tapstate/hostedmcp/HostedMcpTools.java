package io.tapstate.hostedmcp;

import io.modelcontextprotocol.server.McpStatelessServerFeatures.SyncToolSpecification;
import io.modelcontextprotocol.spec.McpSchema;
import io.tapstate.control.core.ControlApiSchema;
import io.tapstate.control.core.ControlOperations;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.control.core.Scope;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Hosted MCP tool catalog projecting read and narrow authoring operations. */
final class HostedMcpTools {
    static final String VERIFIED_REQUEST = HostedMcpTools.class.getName() + ".verified";
    static final Operation SOURCE_PROFILE_LIST = new Operation(
            "source-profile.list",
            Scope.READ,
            false,
            null,
            "List Cluster-local snapshot Source connection profiles configured by the operator without disclosing credentials.",
            Map.of());

    private static final List<Operation> OPERATIONS = List.of(
            ControlOperations.SOURCE_LIST,
            SOURCE_PROFILE_LIST,
            ControlOperations.SOURCE_CREATE,
            ControlOperations.PIPELINE_LIST,
            ControlOperations.PIPELINE_GET,
            ControlOperations.PIPELINE_DRAFT_LIST,
            ControlOperations.PIPELINE_DRAFT_GET,
            ControlOperations.PIPELINE_DRAFT_CREATE,
            ControlOperations.PIPELINE_DRAFT_REPLACE,
            ControlOperations.PIPELINE_DRAFT_PREVIEW,
            ControlOperations.PIPELINE_DRAFT_PUBLISH);

    private static final System.Logger LOG = System.getLogger(HostedMcpTools.class.getName());
    private static final String TYPE_STRING = "string";
    private static final String TYPE_OBJECT = "object";
    private static final String DESCRIPTION = "description";
    private static final String PIPELINE_ID = "pipelineId";
    private static final String REVISION = "revision";
    private static final String PIPELINE_DRAFT_ID_DESC = "Pipeline draft identifier";
    private final HostedMcpAccess access;

    HostedMcpTools(HostedMcpAccess access) {
        this.access = Objects.requireNonNull(access, "access");
    }

    static boolean supports(String tool) {
        return OPERATIONS.stream().anyMatch(operation -> name(operation).equals(tool));
    }

    static boolean requiresWrite(String tool) {
        return OPERATIONS.stream()
                .filter(operation -> name(operation).equals(tool))
                .findFirst()
                .map(operation -> operation.scope() == Scope.WRITE)
                .orElse(false);
    }

    List<SyncToolSpecification> specifications() {
        return OPERATIONS.stream().map(operation -> {
            McpSchema.Tool tool = McpSchema.Tool.builder(name(operation))
                    .description(description(operation))
                    .inputSchema(inputSchema(operation))
                    .build();
            return new SyncToolSpecification(tool, (context, request) -> invoke(operation, context, request));
        }).toList();
    }

    @SuppressWarnings("java:S1181")
    private McpSchema.CallToolResult invoke(Operation operation,
            io.modelcontextprotocol.common.McpTransportContext context, McpSchema.CallToolRequest request) {
        var verified = (HostedMcpCredentialVerifier.VerifiedRequest) context.get(VERIFIED_REQUEST);
        if (verified == null) {
            throw new IllegalStateException("Hosted request was not authenticated");
        }
        try {
            Map<String, Object> arguments = request.arguments() == null ? Map.of() : request.arguments();
            return result(access.execute(verified, operation, arguments), false);
        } catch (TapstateException failure) {
            // Runtime arguments and rendered messages may contain connection details.
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("code", failure.code().code());
            if (failure.code() == PipelineDraftError.INVALID
                    && failure.getCause() instanceof TapstateException cause) {
                body.put("detailCode", cause.code().code());
            }
            return result(body, true);
        } catch (Throwable failure) {
            String correlationId = java.util.UUID.randomUUID().toString();
            // Keep exception identity for diagnosis without logging credentials from its message.
            LOG.log(System.Logger.Level.ERROR,
                    "Hosted MCP callback failed: correlationId={0}, operation={1}, exception={2}",
                    correlationId, operation.id(), failure.getClass().getName());
            return result(Map.of("code", McpSchema.ErrorCodes.INTERNAL_ERROR,
                    "correlationId", correlationId), true);
        }
    }

    private static McpSchema.CallToolResult result(Object body, boolean error) {
        return McpSchema.CallToolResult.builder().addTextContent(JsonWriter.write(body))
                .structuredContent(body).isError(error).build();
    }

    static String name(Operation operation) {
        return operation.id().replace('.', '_').replace('-', '_');
    }

    private static String description(Operation operation) {
        if (operation == ControlOperations.SOURCE_CREATE) {
            return "Create one snapshot Source from an operator-configured Cluster connection profile. "
                    + "Requires workload:write. Rejects CDC mode and custom connection settings; duplicate IDs "
                    + "preserve the existing Source.";
        }
        if (operation == ControlOperations.PIPELINE_GET) {
            return "Read one applied Pipeline's content hash, referenced Source summaries, and lifecycle state "
                    + "without disclosing Source credentials.";
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_GET) {
            return "Read one editable Pipeline draft, including its current revision, mode, graph or wizard "
                    + "definition, and publication markers.";
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_CREATE) {
            return "Create one editable Pipeline draft (DAG or Wizard) without publishing or starting execution. "
                    + "Requires workload:write. Duplicate IDs preserve any existing draft or Pipeline.";
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_REPLACE) {
            return "Edit an existing Pipeline draft using its expectedRevision precondition. Requires workload:write. "
                    + "Refuses stale revisions with a conflict so concurrent Web Console edits are preserved.";
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PREVIEW) {
            return "Compile and validate one saved Pipeline draft revision into canonical tapstate/v1 DSL "
                    + "without mutating state or contacting connectors.";
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PUBLISH) {
            return "Atomically publish a reviewed Pipeline draft revision as a new stopped Pipeline. "
                    + "Requires workload:write. Refuses republishing over an existing Pipeline and never starts "
                    + "execution or contacts connectors.";
        }
        return operation.description();
    }

    private static Map<String, Object> inputSchema(Operation operation) {
        if (operation == ControlOperations.SOURCE_LIST
                || operation == ControlOperations.PIPELINE_LIST
                || operation == ControlOperations.PIPELINE_DRAFT_LIST) {
            return ControlApiSchema.resolve(ControlOperations.PIPELINE_LIST.schema().params());
        }
        if (operation == SOURCE_PROFILE_LIST) {
            return object(List.of(), Map.of(), false);
        }
        if (operation == ControlOperations.SOURCE_CREATE) {
            Map<String, Object> props = new LinkedHashMap<>();
            props.put("id", string("New Source artifact identifier"));
            props.put("profileId", string("Operator-configured Cluster connection profile identifier"));
            props.put("mode", Map.of(
                    "type", TYPE_STRING,
                    "enum", List.of("snapshot"),
                    DESCRIPTION, "Source ingestion mode; hosted creation supports snapshot only"));
            props.put(DESCRIPTION, string("Optional free-text Source description"));
            return object(List.of("id", "profileId"), props, false);
        }
        if (operation == ControlOperations.PIPELINE_GET) {
            return object(List.of("id"), Map.of("id", string("Applied Pipeline identifier")), false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_GET) {
            return object(List.of(PIPELINE_ID), Map.of(PIPELINE_ID, string(PIPELINE_DRAFT_ID_DESC)), false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_CREATE) {
            return draftSchema(false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_REPLACE) {
            return draftSchema(true);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PREVIEW) {
            Map<String, Object> props = new LinkedHashMap<>();
            props.put(PIPELINE_ID, string(PIPELINE_DRAFT_ID_DESC));
            props.put(REVISION, positiveInteger("Draft revision to compile and validate"));
            return object(List.of(PIPELINE_ID, REVISION), props, false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PUBLISH) {
            Map<String, Object> props = new LinkedHashMap<>();
            props.put(PIPELINE_ID, string(PIPELINE_DRAFT_ID_DESC));
            props.put(REVISION, positiveInteger("Reviewed draft revision to publish"));
            return object(List.of(PIPELINE_ID, REVISION), props, false);
        }
        throw new IllegalStateException("No input schema for hosted operation: " + operation.id());
    }

    private static Map<String, Object> draftSchema(boolean requireExpectedRevision) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(PIPELINE_ID, string("Pipeline identifier"));
        if (requireExpectedRevision) {
            props.put("expectedRevision", positiveInteger(
                    "Last read draft revision; write is refused if the draft has moved on"));
        }
        props.put("schemaVersion", Map.of(
                "type", "integer",
                "minimum", 1,
                "maximum", 1,
                DESCRIPTION, "Draft schema version (defaults to 1)"));
        props.put("mode", Map.of(
                "type", TYPE_STRING,
                "enum", List.of("dag", "wizard"),
                DESCRIPTION, "Authoring mode matching the Console builder"));
        props.put("name", nullableString("Optional display name"));
        props.put(DESCRIPTION, nullableString("Optional free-text description"));
        props.put("graph", Map.of(
                "type", TYPE_OBJECT,
                DESCRIPTION, "DAG authoring payload (required when mode is dag, omitted when wizard)"));
        props.put("wizard", Map.of(
                "type", TYPE_OBJECT,
                DESCRIPTION, "Wizard authoring payload (required when mode is wizard, omitted when dag)"));
        props.put("baseArtifactHash", nullableString("Optional base applied Pipeline content hash"));
        List<String> required = requireExpectedRevision
                ? List.of(PIPELINE_ID, "expectedRevision", "mode")
                : List.of(PIPELINE_ID, "mode");
        return object(required, props, false);
    }

    private static Map<String, Object> object(
            List<String> required, Map<String, Object> properties, boolean additionalProperties) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", TYPE_OBJECT);
        schema.put("properties", properties);
        schema.put("additionalProperties", additionalProperties);
        if (!required.isEmpty()) {
            schema.put("required", required);
        }
        return schema;
    }

    private static Map<String, Object> string(String description) {
        return Map.of("type", TYPE_STRING, "minLength", 1, DESCRIPTION, description);
    }

    private static Map<String, Object> nullableString(String description) {
        return Map.of("oneOf", List.of(string(description), Map.of("type", "null")));
    }

    private static Map<String, Object> positiveInteger(String description) {
        return Map.of("type", "integer", "minimum", 1, DESCRIPTION, description);
    }
}
