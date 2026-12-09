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
import io.tapstate.mcpcore.McpOperationCatalog;
import io.tapstate.mcpcore.McpResult;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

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

    private static final List<Operation> FULL_OPERATIONS = List.of(
            ControlOperations.SOURCE_LIST,
            ControlOperations.SOURCE_GET,
            SOURCE_PROFILE_LIST,
            ControlOperations.SOURCE_CREATE,
            ControlOperations.SOURCE_UPDATE,
            ControlOperations.PIPELINE_LIST,
            ControlOperations.PIPELINE_GET,
            ControlOperations.PIPELINE_DRAFT_LIST,
            ControlOperations.PIPELINE_DRAFT_GET,
            ControlOperations.PIPELINE_DRAFT_CREATE,
            ControlOperations.PIPELINE_DRAFT_REPLACE,
            ControlOperations.PIPELINE_DRAFT_PREVIEW,
            ControlOperations.PIPELINE_DRAFT_PUBLISH);

    private static final List<Operation> READ_ONLY_OPERATIONS = List.of(
            ControlOperations.SOURCE_LIST,
            ControlOperations.PIPELINE_LIST,
            ControlOperations.PIPELINE_DRAFT_LIST);

    private static final System.Logger LOG = System.getLogger(HostedMcpTools.class.getName());
    private static final String TYPE = "type";
    private static final String TYPE_STRING = "string";
    private static final String TYPE_OBJECT = "object";
    private static final String DESCRIPTION = "description";
    private static final String PIPELINE_ID = "pipelineId";
    private static final String REVISION = "revision";
    private static final String TABLES = "tables";
    private static final String PIPELINE_DRAFT_ID_DESC = "Pipeline draft identifier";
    private static final Map<Operation, String> DESCRIPTIONS = Map.of(
            ControlOperations.SOURCE_GET,
            "Read one Source's connector, optional mode, optional description, table selectors, and contentHash "
                    + "without disclosing connection settings or credentials.",
            ControlOperations.SOURCE_CREATE,
            "Create one snapshot Source from an operator-configured Cluster connection profile, optionally "
                    + "declaring table selectors and a description. Requires workload:write. Rejects CDC mode "
                    + "and custom connection settings; duplicate IDs preserve the existing Source.",
            ControlOperations.SOURCE_UPDATE,
            "Update an existing snapshot Source's table selectors, description, or operator-configured "
                    + "connection profile using expectedContentHash optimistic concurrency control without "
                    + "disclosing or accepting raw connection credentials. Requires workload:write.",
            ControlOperations.PIPELINE_GET,
            "Read one applied Pipeline's content hash, referenced Source summaries, and lifecycle state "
                    + "without disclosing Source credentials.",
            ControlOperations.PIPELINE_DRAFT_GET,
            "Read one editable Pipeline draft, including its current revision, mode, graph or wizard "
                    + "definition, and publication markers.",
            ControlOperations.PIPELINE_DRAFT_CREATE,
            "Create one editable Pipeline draft (DAG or Wizard) without publishing or starting execution. "
                    + "Requires workload:write. Duplicate IDs preserve any existing draft or Pipeline.",
            ControlOperations.PIPELINE_DRAFT_REPLACE,
            "Edit an existing Pipeline draft using its expectedRevision precondition. Requires workload:write. "
                    + "Refuses stale revisions with a conflict so concurrent Web Console edits are preserved.",
            ControlOperations.PIPELINE_DRAFT_PREVIEW,
            "Compile and validate one saved Pipeline draft revision into canonical tapstate/v1 DSL "
                    + "without mutating state or contacting connectors.",
            ControlOperations.PIPELINE_DRAFT_PUBLISH,
            "Atomically publish a reviewed Pipeline draft revision as a new stopped Pipeline. "
                    + "Requires workload:write. Refuses republishing over an existing Pipeline and never starts "
                    + "execution or contacts connectors.");
    private final HostedMcpAccess access;
    private final HostedMcpReadExtensions readExtensions;
    private final Set<String> readExtensionIds;
    private final List<Operation> operations;

    HostedMcpTools(HostedMcpAccess access) {
        this(access, null);
    }

    HostedMcpTools(HostedMcpAccess access, HostedMcpReadExtensions readExtensions) {
        this(access, readExtensions, combineOperations(readExtensions != null));
    }

    private HostedMcpTools(HostedMcpAccess access, HostedMcpReadExtensions readExtensions, List<Operation> operations) {
        this.access = Objects.requireNonNull(access, "access");
        this.readExtensions = readExtensions;
        this.readExtensionIds = readExtensions == null
                ? Set.of()
                : McpOperationCatalog.cloudReadOnlyExtensions().stream()
                        .map(Operation::id)
                        .collect(Collectors.toUnmodifiableSet());
        this.operations = List.copyOf(Objects.requireNonNull(operations, "operations"));
    }

    static HostedMcpTools readOnly(HostedMcpAccess access) {
        return new HostedMcpTools(access, null, READ_ONLY_OPERATIONS);
    }

    private static List<Operation> combineOperations(boolean includeReadExtensions) {
        if (!includeReadExtensions) {
            return FULL_OPERATIONS;
        }
        List<Operation> combined = new ArrayList<>(FULL_OPERATIONS);
        combined.addAll(McpOperationCatalog.cloudReadOnlyExtensions());
        return List.copyOf(combined);
    }

    boolean supports(String tool) {
        return operations.stream().anyMatch(operation -> name(operation).equals(tool));
    }

    boolean requiresWrite(String tool) {
        return operations.stream()
                .filter(operation -> name(operation).equals(tool))
                .findFirst()
                .map(operation -> operation.scope() == Scope.WRITE)
                .orElse(false);
    }

    List<SyncToolSpecification> specifications() {
        return specifications(true);
    }

    List<SyncToolSpecification> specifications(boolean allowWrite) {
        return operations.stream()
                .filter(operation -> allowWrite || operation.scope() == Scope.READ)
                .map(operation -> {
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
            if (readExtensions != null && readExtensionIds.contains(operation.id())) {
                McpResult extension = readExtensions.execute(verified, operation, arguments);
                if (!extension.error()) {
                    return result(extension.body(), false);
                }
                return result(sanitizedExtensionError(extension.body()), true);
            }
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

    private static Map<String, Object> sanitizedExtensionError(Map<String, Object> errorBody) {
        Map<String, Object> safe = new LinkedHashMap<>();
        Object code = errorBody.get("code");
        safe.put("code", code instanceof String text && !text.isBlank() ? text : McpSchema.ErrorCodes.INTERNAL_ERROR);
        if (errorBody.get("message") instanceof String message && !message.isBlank()) {
            safe.put("message", message);
        }
        if (errorBody.get("solution") instanceof String solution && !solution.isBlank()) {
            safe.put("solution", solution);
        }
        if (errorBody.get("status") instanceof Number status) {
            safe.put("status", status);
        }
        return safe;
    }

    private static McpSchema.CallToolResult result(Object body, boolean error) {
        return McpSchema.CallToolResult.builder().addTextContent(JsonWriter.write(body))
                .structuredContent(body).isError(error).build();
    }

    static String name(Operation operation) {
        return operation.id().replace('.', '_').replace('-', '_');
    }

    private static String description(Operation operation) {
        return DESCRIPTIONS.getOrDefault(operation, operation.description());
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
        if (operation == ControlOperations.SOURCE_GET) {
            return object(List.of("id"), Map.of("id", string("Source artifact identifier")), false);
        }
        if (operation == ControlOperations.SOURCE_CREATE) {
            return sourceCreateSchema();
        }
        if (operation == ControlOperations.SOURCE_UPDATE) {
            return sourceUpdateSchema();
        }
        if (operation == ControlOperations.PIPELINE_GET) {
            return object(List.of("id"), Map.of("id", string("Applied Pipeline identifier")), false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_GET) {
            return object(List.of(PIPELINE_ID), Map.of(PIPELINE_ID, string(PIPELINE_DRAFT_ID_DESC)), false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_CREATE
                || operation == ControlOperations.PIPELINE_DRAFT_REPLACE) {
            return draftSchema(operation == ControlOperations.PIPELINE_DRAFT_REPLACE);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PREVIEW) {
            Map<String, Object> props = new LinkedHashMap<>();
            props.put(PIPELINE_ID, string(PIPELINE_DRAFT_ID_DESC));
            props.put(REVISION, positiveInteger("Draft revision to compile and validate"));
            return object(List.of(PIPELINE_ID, REVISION), props, false);
        }
        if (operation == ControlOperations.PIPELINE_DRAFT_PUBLISH) {
            return draftPublishSchema();
        }
        if (McpOperationCatalog.cloudReadOnlyExtensions().contains(operation)) {
            return ControlApiSchema.resolve(operation.schema().params());
        }
        throw new IllegalStateException("No input schema for hosted operation: " + operation.id());
    }

    private static Map<String, Object> sourceCreateSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("id", string("New Source artifact identifier"));
        props.put("profileId", string("Operator-configured Cluster connection profile identifier"));
        props.put("mode", Map.of(
                TYPE, TYPE_STRING,
                "enum", List.of("snapshot"),
                DESCRIPTION, "Source ingestion mode; hosted creation supports snapshot only"));
        props.put(DESCRIPTION, nullableString("Optional free-text Source description"));
        props.put(TABLES, sourceTablesSchema("Optional table selector array (literal, regex, or spec entries)"));
        return object(List.of("id", "profileId"), props, false);
    }

    private static Map<String, Object> sourceUpdateSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("id", string("Existing Source artifact identifier"));
        props.put("expectedContentHash", string("Current Source contentHash from source_get or source_create"));
        props.put("profileId", nullableString(
                "Optional operator-configured connection profile identifier; omit to keep existing connection"));
        props.put("mode", Map.of(
                TYPE, TYPE_STRING,
                "enum", List.of("snapshot"),
                DESCRIPTION, "Source ingestion mode; hosted updates support snapshot only"));
        props.put(DESCRIPTION, nullableString(
                "Optional free-text Source description; pass null to clear or omit to keep unchanged"));
        props.put(TABLES, sourceTablesSchema(
                "Optional table selector array (literal, regex, or spec entries); pass null to clear or omit to keep"));
        return object(List.of("id", "expectedContentHash"), props, false);
    }

    private static Map<String, Object> sourceTablesSchema(String description) {
        return Map.of(
                "oneOf", List.of(
                        Map.of(TYPE, "array", "items", Map.of(TYPE, TYPE_OBJECT)),
                        Map.of(TYPE, "null")),
                DESCRIPTION, description);
    }

    private static Map<String, Object> draftPublishSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(PIPELINE_ID, string(PIPELINE_DRAFT_ID_DESC));
        props.put(REVISION, positiveInteger("Reviewed draft revision to publish"));
        return object(List.of(PIPELINE_ID, REVISION), props, false);
    }

    private static Map<String, Object> draftSchema(boolean requireExpectedRevision) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put(PIPELINE_ID, string("Pipeline identifier"));
        if (requireExpectedRevision) {
            props.put("expectedRevision", positiveInteger(
                    "Last read draft revision; write is refused if the draft has moved on"));
        }
        props.put("schemaVersion", Map.of(
                TYPE, "integer",
                "minimum", 1,
                "maximum", 1,
                DESCRIPTION, "Draft schema version (defaults to 1)"));
        props.put("mode", Map.of(
                TYPE, TYPE_STRING,
                "enum", List.of("dag", "wizard"),
                DESCRIPTION, "Authoring mode matching the Console builder"));
        props.put("name", nullableString("Optional display name"));
        props.put(DESCRIPTION, nullableString("Optional free-text description"));
        props.put("graph", Map.of(
                TYPE, TYPE_OBJECT,
                DESCRIPTION, "DAG authoring payload (required when mode is dag, omitted when wizard)"));
        props.put("wizard", Map.of(
                TYPE, TYPE_OBJECT,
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
        schema.put(TYPE, TYPE_OBJECT);
        schema.put("properties", properties);
        schema.put("additionalProperties", additionalProperties);
        if (!required.isEmpty()) {
            schema.put("required", required);
        }
        return schema;
    }

    private static Map<String, Object> string(String description) {
        return Map.of(TYPE, TYPE_STRING, "minLength", 1, DESCRIPTION, description);
    }

    private static Map<String, Object> nullableString(String description) {
        return Map.of("oneOf", List.of(string(description), Map.of(TYPE, "null")));
    }

    private static Map<String, Object> positiveInteger(String description) {
        return Map.of(TYPE, "integer", "minimum", 1, DESCRIPTION, description);
    }
}
