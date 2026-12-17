package io.tapstate.mcpcore;

import io.tapstate.control.client.ControlResponse;
import io.tapstate.control.client.RequestBudget;
import io.tapstate.control.client.StorageControlClient;
import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.ListBounds;
import io.tapstate.control.core.Operation;
import io.tapstate.control.core.PipelinePreviewService;
import io.tapstate.core.common.McpErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.LifecycleError;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalWriter;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** Executes one registered MCP operation through a pluggable control transport and variable-expansion policy. */
public final class McpOperationExecutor {

    private static final Set<String> PREVIEW_REQUEST_FIELDS =
            Set.of("pipelineId", "outputId", "rootLimit", "sampleId", "drafts", "draftModel");
    private static final Set<String> PREVIEW_DRAFT_FIELDS =
            Set.of("source", "content", "expectedContentHash");
    private static final Set<String> SOURCE_CREATE_FIELDS = Set.of(
            "id", "metadata", "connector", "config", "mode", "tables",
            "options", "srs", "execution", "experimental", "clearSecrets");
    private static final Set<String> SOURCE_UPDATE_FIELDS = Set.of(
            "id", "expectedContentHash", "metadata", "connector", "config", "mode", "tables",
            "options", "srs", "execution", "experimental", "clearSecrets");
    private static final Set<String> SOURCE_DELETE_FIELDS = Set.of("id", "expectedContentHash");
    private static final Set<String> PIPELINE_DELETE_FIELDS =
            Set.of("id", "expectedContentHash", "expectedDraftRevision");
    private static final Set<String> PIPELINE_DRAFT_DELETE_FIELDS = Set.of("pipelineId", "expectedRevision");
    private static final String FIELD_METADATA = "metadata";
    private static final String FIELD_LABELS = "labels";
    private static final String FIELD_DESCRIPTION = "description";
    private static final Set<String> SOURCE_METADATA_FIELDS = Set.of(FIELD_LABELS, FIELD_DESCRIPTION);
    private static final List<String> SOURCE_PRESERVED_FIELDS = List.of(
            "mode", "tables", "srs", "execution", "experimental");

    private final ControlTransport transport;
    private final VariableExpander expander;
    private final DslParser parser = new DslParser();
    private final CanonicalWriter writer = new CanonicalWriter();

    public McpOperationExecutor(ControlTransport transport, VariableExpander expander) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.expander = Objects.requireNonNull(expander, "expander");
    }

    public McpResult execute(Operation operation, Map<String, Object> arguments) {
        Objects.requireNonNull(operation, "operation");
        Map<String, Object> args = arguments == null ? Map.of() : arguments;
        try {
            if (StorageControlClient.OPERATIONS.contains(operation.id())) {
                return McpResult.from(transport.executeStorage(operation.id(), args));
            }
            return switch (operation.id()) {
                case "system.version" -> get("/version");
                case "connector.list" -> get("/api/connectors");
                case "connector.get" -> get("/api/connectors/" + segment(required(args, "id")));
                case "source.list" -> sourceList(args);
                case "source.get" -> get("/api/sources/" + segment(required(args, "id")));
                case "source.create" -> sourceCreate(args);
                case "source.update" -> sourceUpdate(args);
                case "source.delete" -> sourceDelete(args);
                case "source.draft" -> sourceDraft(args);
                case "source.schema" -> get("/api/sources/" + segment(required(args, "id")) + "/schema");
                case "source.discover-schema" -> post(
                        "/api/sources/" + segment(required(args, "id")) + ":discover-schema",
                        null,
                        RequestBudget.CONNECTION);
                case "connection.test" -> connectionWrite(args, "/api/connections:test");
                case "connection.test-result" -> get(
                        "/api/connections/" + segment(required(args, "id")) + "/test-result");
                case "connection.discover-schema" -> connectionWrite(
                        args, "/api/connections:discover-schema");
                case "connection.schema" -> get(
                        "/api/connections/" + segment(required(args, "id")) + "/schema");
                case "artifact.validate" -> post(
                        "/api/artifacts:validate", args, RequestBudget.HEAVY).withWarningText();
                case "artifact.apply" -> post("/api/artifacts:apply", args, RequestBudget.HEAVY).withWarningText();
                case "artifact.get" -> get("/api/artifacts/" + segment(required(args, "id")));
                case "artifact.delete" -> artifactDelete(args);
                case "pipeline.list" -> get(listPath("/api/pipelines:artifacts", args));
                case "pipeline.delete" -> pipelineDelete(args);
                case "pipeline-draft.delete" -> pipelineDraftDelete(args);
                case "pipeline.preview" -> pipelinePreview(args);
                case "pipeline.start" -> pipelineStart(args);
                case "pipeline.start-checks" -> pipelineStartChecks(args);
                case "pipeline.stop" -> pipelineStop(args);
                case "pipeline.pause" -> pipelineAction(args, "pause");
                case "pipeline.resume" -> pipelineAction(args, "resume");
                case "pipeline.status" -> pipelineRead(args, "status");
                case "pipeline.metrics" -> pipelineRead(args, "metrics");
                case "pipeline.snapshot" -> pipelineRead(args, "snapshot");
                case "pipeline.logs" -> pipelineLogs(args);
                case "pipeline.metrics.history" -> pipelineHistory(args);
                case "pipeline.explain" -> pipelineRead(args, "explain");
                case "data-browser.collections" -> get(collectionsOf(args));
                case "data-browser.stats" -> get(collectionOf(args) + "/stats");
                case "data-browser.find" -> post(
                        collectionOf(args) + ":find", readRequest(args), RequestBudget.HEAVY);
                default -> McpResult.coded(
                        ControlError.MALFORMED_REQUEST,
                        Map.of("reason", "unsupported MCP operation: " + operation.id()));
            };
        } catch (PreviewArtifactFetchFailure failure) {
            return failure.result;
        } catch (TapstateException error) {
            return McpResult.coded(error.code(), error.args());
        }
    }

    private McpResult pipelinePreview(Map<String, Object> arguments) {
        rejectUnknownKeys(arguments, PREVIEW_REQUEST_FIELDS, "pipeline preview request");
        String pipelineId = required(arguments, "pipelineId");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("pipelineId", pipelineId);
        putOptionalString(body, arguments, "outputId");
        if (arguments.get("rootLimit") != null) {
            long rootLimit = integerArgument(arguments, "rootLimit", 0);
            if (rootLimit < 1 || rootLimit > PipelinePreviewService.MAX_ROOT_LIMIT) {
                throw malformedListArgument(
                        "rootLimit must be between 1 and " + PipelinePreviewService.MAX_ROOT_LIMIT);
            }
            body.put("rootLimit", (int) rootLimit);
        }
        String sampleId = optionalString(arguments, "sampleId");
        if (sampleId != null) {
            if (sampleId.length() > PipelinePreviewService.MAX_SAMPLE_ID_LENGTH) {
                throw malformedListArgument(
                        "sampleId exceeds the " + PipelinePreviewService.MAX_SAMPLE_ID_LENGTH + " character limit");
            }
            body.put("sampleId", sampleId);
        }
        Object rawDraftModel = arguments.get("draftModel");
        if (rawDraftModel != null) {
            if (!(rawDraftModel instanceof Map<?, ?>)) {
                throw malformedListArgument("draftModel must be an object");
            }
            body.put("draftModel", rawDraftModel);
        }
        List<Map<String, Object>> drafts = resolvePreviewDrafts(pipelineId, arguments.get("drafts"));
        if (drafts == null) {
            return previewPipelineArtifactError(pipelineId);
        }
        body.put("drafts", drafts);
        ControlResponse response = transport.postNdjson("/api/artifacts:preview", body, RequestBudget.CONNECTION);
        if (!(response instanceof ControlResponse.Success success)) {
            return McpResult.from(response);
        }
        return aggregatePreviewEvents(pipelineId, success.body());
    }

    private List<Map<String, Object>> resolvePreviewDrafts(String pipelineId, Object rawDrafts) {
        if (rawDrafts == null) {
            return loadAppliedPipelineDraft(pipelineId);
        }
        if (!(rawDrafts instanceof List<?> list)) {
            throw malformedListArgument("drafts must be an array");
        }
        if (list.isEmpty()) {
            return loadAppliedPipelineDraft(pipelineId);
        }
        if (list.size() > PipelinePreviewService.MAX_DRAFTS) {
            throw malformedListArgument(
                    "drafts exceed the " + PipelinePreviewService.MAX_DRAFTS + " resource limit");
        }
        List<Map<String, Object>> drafts = new ArrayList<>(list.size());
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> raw)) {
                throw malformedListArgument("each draft must be an object");
            }
            rejectUnknownKeys(raw, PREVIEW_DRAFT_FIELDS, "draft");
            Object rawContent = raw.get("content");
            if (!(rawContent instanceof String content) || content.isBlank()) {
                throw malformedListArgument("each draft must carry non-blank content");
            }
            // Draft YAML is forwarded verbatim; server-side environment expansion is never applied here.
            Map<String, Object> draft = new LinkedHashMap<>();
            draft.put("content", content);
            putOptionalRawString(draft, raw, "source");
            putOptionalRawString(draft, raw, "expectedContentHash");
            drafts.add(draft);
        }
        return List.copyOf(drafts);
    }

    private List<Map<String, Object>> loadAppliedPipelineDraft(String pipelineId) {
        ControlResponse response = transport.get("/api/artifacts/" + segment(pipelineId));
        if (response instanceof ControlResponse.Rejected rejected && rejected.status() == 404) {
            return null;
        }
        if (!(response instanceof ControlResponse.Success success)) {
            throw new PreviewArtifactFetchFailure(McpResult.from(response));
        }
        if (!(success.body() instanceof Map<?, ?> artifact)) {
            throw new PreviewArtifactFetchFailure(invalidServerResponse("pipeline.preview"));
        }
        if (artifact.get("kind") instanceof String kind && !"pipeline".equals(kind)) {
            throw malformedListArgument("pipelineId must identify a Pipeline resource");
        }
        if (!(artifact.get("canonicalForm") instanceof String yaml) || yaml.isBlank()) {
            throw new PreviewArtifactFetchFailure(invalidServerResponse("pipeline.preview"));
        }
        return List.of(Map.of("source", pipelineId + ".tap.yml", "content", yaml));
    }

    private static McpResult previewPipelineArtifactError(String pipelineId) {
        return McpResult.coded(
                ControlError.MALFORMED_REQUEST,
                Map.of("reason", "applied Pipeline '" + pipelineId
                        + "' was not found; pass drafts to preview an uncommitted candidate"));
    }

    private static McpResult aggregatePreviewEvents(String requestedPipelineId, Object rawEvents) {
        if (!(rawEvents instanceof List<?> events) || events.isEmpty()) {
            return invalidServerResponse("pipeline.preview");
        }
        PreviewAccumulator accumulator = new PreviewAccumulator(requestedPipelineId);
        for (Object rawEvent : events) {
            if (!(rawEvent instanceof Map<?, ?> event) || !(event.get("kind") instanceof String kind)) {
                return invalidServerResponse("pipeline.preview");
            }
            accumulator.accept(event, kind);
            if (accumulator.failed != null) {
                return accumulator.failed;
            }
            if (accumulator.completed) {
                break;
            }
        }
        if (!accumulator.completed) {
            return invalidServerResponse("pipeline.preview");
        }
        return McpResult.success(accumulator.toSummary());
    }

    private static final class PreviewArtifactFetchFailure extends RuntimeException {
        private final transient McpResult result;

        private PreviewArtifactFetchFailure(McpResult result) {
            this.result = result;
        }
    }

    private static final class PreviewAccumulator {
        private String pipelineId;
        private String runId;
        private String candidateHash;
        private String outputId;
        private String outputKind;
        private Integer rootLimit;
        private String consistency;
        private Long rowCount;
        private Map<String, Object> sample;
        private Map<String, Object> result;
        private final List<Map<String, Object>> steps = new ArrayList<>();
        private List<Object> identities;
        private boolean completed;
        private McpResult failed;

        private PreviewAccumulator(String requestedPipelineId) {
            this.pipelineId = requestedPipelineId;
        }

        private void accept(Map<?, ?> event, String kind) {
            runId = nonBlankString(event.get("runId"), runId);
            candidateHash = nonBlankString(event.get("candidateHash"), candidateHash);
            Map<?, ?> payload = event.get("payload") instanceof Map<?, ?> map ? map : Map.of();
            switch (kind) {
                case "run.accepted" -> acceptRunAccepted(payload);
                case "compile.completed" -> acceptCompileCompleted(payload);
                case "identity.completed" -> acceptIdentityCompleted(payload);
                case "sample.completed" -> sample = stringKeyMap(payload);
                case "step.completed" -> steps.add(stringKeyMap(payload));
                case "result.completed" -> acceptResultCompleted(payload);
                case "run.completed" -> acceptRunCompleted(payload);
                case "run.failed" -> failed = buildFailure(payload);
                default -> {
                    // Forward-compatible: ignore additive progress events.
                }
            }
        }

        private void acceptRunAccepted(Map<?, ?> payload) {
            pipelineId = nonBlankString(payload.get("pipelineId"), pipelineId);
            rootLimit = boundedRootLimit(payload.get("rootLimit"), rootLimit);
            consistency = nonBlankString(payload.get("consistency"), consistency);
        }

        private void acceptCompileCompleted(Map<?, ?> payload) {
            candidateHash = nonBlankString(payload.get("candidateHash"), candidateHash);
            if (!(payload.get("executionSpec") instanceof Map<?, ?> spec)) {
                return;
            }
            outputId = nonBlankString(spec.get("outputId"), outputId);
            String kind = nonBlankString(spec.get("outputKind"), null);
            if ("view".equals(kind) || "sync".equals(kind)) {
                outputKind = kind;
            }
            rootLimit = boundedRootLimit(spec.get("rootLimit"), rootLimit);
            consistency = nonBlankString(spec.get("consistency"), consistency);
        }

        private void acceptIdentityCompleted(Map<?, ?> payload) {
            if (payload.get("targets") instanceof List<?> targets) {
                identities = List.copyOf(targets);
            }
        }

        private void acceptResultCompleted(Map<?, ?> payload) {
            result = stringKeyMap(payload);
            Long rows = nonNegativeLong(payload.get("rowCount"));
            if (rows != null) {
                rowCount = rows;
            }
        }

        private void acceptRunCompleted(Map<?, ?> payload) {
            Long rows = nonNegativeLong(payload.get("rowCount"));
            if (rows != null) {
                rowCount = rows;
            }
            completed = true;
        }

        private McpResult buildFailure(Map<?, ?> payload) {
            Map<String, Object> body = new LinkedHashMap<>();
            String code = nonBlankString(payload.get("code"), McpErrorDefinitions.INVALID_SERVER_RESPONSE.code());
            String message = nonBlankString(payload.get("reason"), "The pipeline preview failed.");
            body.put("code", code);
            body.put("message", message);
            String solution = nonBlankString(payload.get("solution"), null);
            if (solution != null) {
                body.put("solution", solution);
            }
            body.put("params", payload.get("params") instanceof Map<?, ?> params ? stringKeyMap(params) : Map.of());
            if (runId != null) {
                body.put("runId", runId);
            }
            if (pipelineId != null) {
                body.put("pipelineId", pipelineId);
            }
            if (candidateHash != null) {
                body.put("candidateHash", candidateHash);
            }
            return new McpResult(true, body);
        }

        private Map<String, Object> toSummary() {
            Map<String, Object> summary = new LinkedHashMap<>();
            summary.put("status", "completed");
            if (runId != null) {
                summary.put("runId", runId);
            }
            summary.put("pipelineId", pipelineId);
            if (candidateHash != null) {
                summary.put("candidateHash", candidateHash);
            }
            if (outputId != null) {
                summary.put("outputId", outputId);
            }
            if (outputKind != null) {
                summary.put("outputKind", outputKind);
            }
            if (rootLimit != null) {
                summary.put("rootLimit", rootLimit);
            }
            if (consistency != null) {
                summary.put("consistency", consistency);
            }
            summary.put("rowCount", resolvedRowCount());
            if (sample != null) {
                summary.put("sample", sample);
            }
            if (result != null) {
                summary.put("result", result);
            }
            summary.put("steps", List.copyOf(steps));
            if (identities != null) {
                summary.put("identities", identities);
            }
            return summary;
        }

        private long resolvedRowCount() {
            if (rowCount != null) {
                return rowCount;
            }
            if (result != null && result.get("documents") instanceof List<?> docs) {
                return docs.size();
            }
            return 0L;
        }

        private static String nonBlankString(Object value, String fallback) {
            return value instanceof String text && !text.isBlank() ? text : fallback;
        }

        private static Integer boundedRootLimit(Object value, Integer fallback) {
            if (value instanceof Number number) {
                long parsed = number.longValue();
                if (parsed >= 1 && parsed <= PipelinePreviewService.MAX_ROOT_LIMIT) {
                    return (int) parsed;
                }
            }
            return fallback;
        }

        private static Long nonNegativeLong(Object value) {
            if (value instanceof Number number && number.longValue() >= 0) {
                return number.longValue();
            }
            return null;
        }

        private static Map<String, Object> stringKeyMap(Map<?, ?> source) {
            Map<String, Object> copy = new LinkedHashMap<>();
            source.forEach((key, value) -> copy.put(String.valueOf(key), value));
            return copy;
        }
    }

    private static void rejectUnknownKeys(Map<?, ?> map, Set<String> allowed, String label) {
        for (Object key : map.keySet()) {
            if (!(key instanceof String name) || !allowed.contains(name)) {
                throw malformedListArgument(label + " contains an unknown field");
            }
        }
    }

    private static String optionalString(Map<String, Object> arguments, String name) {
        Object value = arguments.get(name);
        if (value == null) {
            return null;
        }
        if (!(value instanceof String text) || text.isBlank()) {
            throw malformedListArgument("`" + name + "` must be a non-blank string");
        }
        return text;
    }

    private static void putOptionalString(Map<String, Object> target, Map<String, Object> arguments, String name) {
        String value = optionalString(arguments, name);
        if (value != null) {
            target.put(name, value);
        }
    }

    private static void putOptionalRawString(Map<String, Object> target, Map<?, ?> source, String name) {
        Object value = source.get(name);
        if (value == null) {
            return;
        }
        if (!(value instanceof String text) || text.isBlank()) {
            throw malformedListArgument("`" + name + "` must be a non-blank string");
        }
        target.put(name, text);
    }

    private McpResult pipelineAction(Map<String, Object> arguments, String action) {
        return post(
                "/api/pipelines/" + segment(required(arguments, "id")) + ":" + action,
                null,
                RequestBudget.LIGHT);
    }

    private McpResult pipelineStart(Map<String, Object> arguments) {
        String path = "/api/pipelines/" + segment(required(arguments, "id")) + ":start";
        Object decisions = arguments.get("decisions");
        Object expected = arguments.get("expectedContentHash");
        String expectedContentHash = expected instanceof String text && !text.isBlank() ? text : null;
        if (decisions == null || decisions instanceof List<?> none && none.isEmpty()) {
            return McpResult.from(transport.post(path, null, RequestBudget.HEAVY, expectedContentHash));
        }
        if (!(decisions instanceof List<?> answers) || answers.stream().anyMatch(answer -> !(answer instanceof Map<?, ?>))) {
            throw malformedListArgument("`decisions` must be an array of {finding, action} objects");
        }
        return McpResult.from(transport.post(path, Map.of("decisions", answers), RequestBudget.HEAVY,
                required(arguments, "expectedContentHash")));
    }

    private McpResult pipelineStop(Map<String, Object> arguments) {
        String id = required(arguments, "id");
        if (!(arguments.get("purgeState") instanceof Boolean purgeState)) {
            return McpResult.coded(LifecycleError.PURGE_STATE_NOT_STATED, Map.of("pipeline", id));
        }
        return post(
                "/api/pipelines/" + segment(id) + ":stop",
                Map.of("purgeState", purgeState),
                RequestBudget.LIGHT);
    }

    private McpResult artifactDelete(Map<String, Object> arguments) {
        String id = required(arguments, "id");
        String expectedContentHash = required(arguments, "expectedContentHash");
        ControlResponse response = transport.delete(
                "/api/artifacts/" + segment(id), expectedContentHash);
        if (!(response instanceof ControlResponse.Success)) {
            return McpResult.from(response);
        }
        Map<String, Object> removed = new LinkedHashMap<>();
        removed.put("id", id);
        removed.put("removed", true);
        removed.put("expectedContentHash", expectedContentHash);
        return McpResult.success(removed);
    }

    private McpResult sourceDelete(Map<String, Object> arguments) {
        rejectUnknownKeys(arguments, SOURCE_DELETE_FIELDS, "source delete request");
        String id = required(arguments, "id");
        String expectedContentHash = required(arguments, "expectedContentHash");
        ControlResponse response = transport.delete("/api/sources/" + segment(id), expectedContentHash);
        if (!(response instanceof ControlResponse.Success)) {
            return McpResult.from(response);
        }
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", true);
        deleted.put("id", id);
        deleted.put("kind", "source");
        deleted.put("expectedContentHash", expectedContentHash);
        return McpResult.success(deleted);
    }

    private McpResult pipelineDelete(Map<String, Object> arguments) {
        rejectUnknownKeys(arguments, PIPELINE_DELETE_FIELDS, "pipeline delete request");
        String id = required(arguments, "id");
        String expectedContentHash = required(arguments, "expectedContentHash");
        OptionalLong expectedDraftRevision = optionalPositiveLong(arguments, "expectedDraftRevision");
        String ifDraftMatch = expectedDraftRevision.isPresent()
                ? "\"" + expectedDraftRevision.getAsLong() + "\""
                : "\"none\"";
        ControlResponse response = transport.delete(
                "/api/pipelines/" + segment(id),
                expectedContentHash,
                Map.of("If-Draft-Match", ifDraftMatch));
        if (!(response instanceof ControlResponse.Success)) {
            return McpResult.from(response);
        }
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", true);
        deleted.put("id", id);
        deleted.put("kind", "pipeline");
        deleted.put("expectedContentHash", expectedContentHash);
        deleted.put("draftDeleted", expectedDraftRevision.isPresent());
        if (expectedDraftRevision.isPresent()) {
            deleted.put("expectedDraftRevision", expectedDraftRevision.getAsLong());
        }
        return McpResult.success(deleted);
    }

    private McpResult pipelineDraftDelete(Map<String, Object> arguments) {
        rejectUnknownKeys(arguments, PIPELINE_DRAFT_DELETE_FIELDS, "pipeline draft delete request");
        String pipelineId = required(arguments, "pipelineId");
        long expectedRevision = requiredPositiveLong(arguments, "expectedRevision");
        ControlResponse response = transport.delete(
                "/api/pipelines/" + segment(pipelineId) + "/draft",
                String.valueOf(expectedRevision));
        if (!(response instanceof ControlResponse.Success)) {
            return McpResult.from(response);
        }
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", true);
        deleted.put("pipelineId", pipelineId);
        deleted.put("kind", "pipeline-draft");
        deleted.put("expectedRevision", expectedRevision);
        return McpResult.success(deleted);
    }

    private static long requiredPositiveLong(Map<String, Object> arguments, String name) {
        long parsed = integerArgument(arguments, name, 0L);
        if (parsed < 1) {
            throw malformedListArgument("`" + name + "` must be a positive integer");
        }
        return parsed;
    }

    private static OptionalLong optionalPositiveLong(Map<String, Object> arguments, String name) {
        if (arguments.get(name) == null) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(requiredPositiveLong(arguments, name));
    }

    private McpResult connectionWrite(Map<String, Object> arguments, String path) {
        Map<String, Object> expanded = new LinkedHashMap<>(arguments);
        expanded.put("settings", expander.expand(arguments.get("settings")));
        return post(path, expanded, RequestBudget.CONNECTION);
    }

    private McpResult sourceCreate(Map<String, Object> arguments) {
        rejectUnknownKeys(arguments, SOURCE_CREATE_FIELDS, "source create request");
        required(arguments, "id");
        required(arguments, "connector");
        Object rawConfig = arguments.get("config");
        if (!(rawConfig instanceof Map<?, ?>)) {
            throw malformedListArgument("`config` must be an object");
        }
        Map<String, Object> payload = new LinkedHashMap<>(arguments);
        payload.put("config", expander.expand(rawConfig));
        return post("/api/sources", payload, RequestBudget.HEAVY);
    }

    private McpResult sourceUpdate(Map<String, Object> arguments) {
        rejectUnknownKeys(arguments, SOURCE_UPDATE_FIELDS, "source update request");
        String id = required(arguments, "id");
        String expectedContentHash = required(arguments, "expectedContentHash");
        String requestedConnector = arguments.containsKey("connector") ? required(arguments, "connector") : null;
        boolean hasConfig = arguments.containsKey("config");
        if (hasConfig && !(arguments.get("config") instanceof Map<?, ?>)) {
            throw malformedListArgument("`config` must be an object");
        }
        if (arguments.containsKey(FIELD_METADATA)) {
            validateMetadataArgument(arguments.get(FIELD_METADATA));
        }
        Map<?, ?> current = Map.of();
        if (needsSourceSnapshot(arguments)) {
            ControlResponse fetched = transport.get("/api/sources/" + segment(id));
            if (!(fetched instanceof ControlResponse.Success success)) {
                return McpResult.from(fetched);
            }
            if (!(success.body() instanceof Map<?, ?> body)) {
                return invalidServerResponse("source.update");
            }
            current = body;
        }
        Optional<McpResult> connectorError = validateConnectorChange(requestedConnector, hasConfig, current);
        if (connectorError.isPresent()) {
            return connectorError.orElseThrow();
        }
        Map<String, Object> payload = buildSourceUpdatePayload(
                id, requestedConnector, hasConfig, arguments, current);
        return McpResult.from(transport.put(
                "/api/sources/" + segment(id), payload, RequestBudget.HEAVY, expectedContentHash));
    }

    private static Optional<McpResult> validateConnectorChange(
            String requestedConnector, boolean hasConfig, Map<?, ?> current) {
        if (requestedConnector == null || hasConfig) {
            return Optional.empty();
        }
        if (!(current.get("connector") instanceof String currentConnector) || currentConnector.isBlank()) {
            return Optional.of(invalidServerResponse("source.update"));
        }
        if (!requestedConnector.equals(currentConnector)) {
            throw malformedListArgument("changing connector requires supplying config");
        }
        return Optional.empty();
    }

    private Map<String, Object> buildSourceUpdatePayload(
            String id,
            String requestedConnector,
            boolean hasConfig,
            Map<String, Object> arguments,
            Map<?, ?> current) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("id", id);
        payload.put("connector", requestedConnector != null
                ? requestedConnector
                : current.get("connector"));
        payload.put("config", hasConfig
                ? expander.expand(arguments.get("config"))
                : current.get("config"));
        if (arguments.containsKey(FIELD_METADATA)) {
            payload.put(FIELD_METADATA, mergeMetadata(arguments.get(FIELD_METADATA), current.get(FIELD_METADATA)));
        } else if (current.containsKey(FIELD_METADATA)) {
            payload.put(FIELD_METADATA, current.get(FIELD_METADATA));
        }
        for (String field : SOURCE_PRESERVED_FIELDS) {
            if (arguments.containsKey(field)) {
                payload.put(field, arguments.get(field));
            } else if (current.containsKey(field)) {
                payload.put(field, current.get(field));
            }
        }
        if (arguments.containsKey("options")) {
            payload.put("options", arguments.get("options"));
        }
        if (arguments.containsKey("clearSecrets")) {
            payload.put("clearSecrets", arguments.get("clearSecrets"));
        }
        return payload;
    }

    private static void validateMetadataArgument(Object raw) {
        if (raw == null) {
            return;
        }
        if (!(raw instanceof Map<?, ?> rawMap)) {
            throw malformedListArgument("`metadata` must be an object or null");
        }
        rejectUnknownKeys(rawMap, SOURCE_METADATA_FIELDS, "source metadata");
    }

    private static Object mergeMetadata(Object requested, Object currentMetadata) {
        if (requested == null) {
            return null;
        }
        Map<?, ?> requestedMap = (Map<?, ?>) requested;
        Map<String, Object> merged = new LinkedHashMap<>();
        if (currentMetadata instanceof Map<?, ?> currentMap) {
            currentMap.forEach((key, value) -> merged.put(String.valueOf(key), value));
        }
        if (requestedMap.containsKey(FIELD_LABELS)) {
            merged.put(FIELD_LABELS, requestedMap.get(FIELD_LABELS));
        }
        if (requestedMap.containsKey(FIELD_DESCRIPTION)) {
            Object description = requestedMap.get(FIELD_DESCRIPTION);
            merged.put(FIELD_DESCRIPTION,
                    description instanceof String text && text.isBlank() ? null : description);
        }
        return merged;
    }

    private static boolean needsSourceSnapshot(Map<String, Object> arguments) {
        if (!arguments.containsKey("connector") || !arguments.containsKey("config")
                || needsMetadataSnapshot(arguments)) {
            return true;
        }
        for (String field : SOURCE_PRESERVED_FIELDS) {
            if (!arguments.containsKey(field)) {
                return true;
            }
        }
        return false;
    }

    private static boolean needsMetadataSnapshot(Map<String, Object> arguments) {
        if (!arguments.containsKey(FIELD_METADATA)) {
            return true;
        }
        return arguments.get(FIELD_METADATA) instanceof Map<?, ?> map
                && (!map.containsKey(FIELD_LABELS) || !map.containsKey(FIELD_DESCRIPTION));
    }

    private McpResult sourceDraft(Map<String, Object> arguments) {
        String connector = required(arguments, "connector");
        List<String> secretFields = connectorSecretFields(connector);
        if (secretFields == null) {
            return McpResult.coded(
                    McpErrorDefinitions.CONNECTOR_SPEC_UNAVAILABLE,
                    Map.of("connector", connector));
        }
        Object originalConfig = arguments.get("config");
        Map<String, Object> expanded = new LinkedHashMap<>(arguments);
        expanded.put("config", expander.expand(originalConfig));
        return redactSourceDraft(
                post("/api/sources:draft", expanded, RequestBudget.HEAVY),
                secretFields,
                connector,
                originalConfig);
    }

    private McpResult sourceList(Map<String, Object> arguments) {
        McpResult result = get(listPath("/api/sources", arguments));
        if (result.error()) {
            return result;
        }
        Object rawItems = result.body().get("items");
        if (!(rawItems instanceof List<?> items)) {
            return invalidServerResponse("source.list");
        }
        List<Map<String, Object>> summaries = new java.util.ArrayList<>(items.size());
        for (Object rawItem : items) {
            if (!(rawItem instanceof Map<?, ?> item)
                    || !(item.get("id") instanceof String id)
                    || !(item.get("connector") instanceof String connector)) {
                return invalidServerResponse("source.list");
            }
            Map<String, Object> summary = new LinkedHashMap<>();
            summary.put("id", id);
            Object rawMetadata = item.get("metadata");
            if (rawMetadata instanceof Map<?, ?> metadata) {
                Map<String, Object> projectedMetadata = new LinkedHashMap<>();
                Object labels = metadata.get("labels");
                if (labels != null) {
                    projectedMetadata.put("labels", labels);
                }
                Object description = metadata.get("description");
                if (description instanceof String text && !text.isEmpty()) {
                    projectedMetadata.put("description", text);
                }
                if (!projectedMetadata.isEmpty()) {
                    summary.put("metadata", projectedMetadata);
                }
            }
            summary.put("connector", connector);
            summaries.add(summary);
        }
        return McpResult.success(Map.of("items", summaries));
    }

    private static McpResult invalidServerResponse(String operation) {
        return McpResult.coded(McpErrorDefinitions.INVALID_SERVER_RESPONSE, Map.of("operation", operation));
    }

    private static String listPath(String path, Map<String, Object> arguments) {
        return path + "?limit=" + listLimit(arguments) + "&offset=" + listOffset(arguments);
    }

    private static int listLimit(Map<String, Object> arguments) {
        long value = integerArgument(arguments, "limit", ListBounds.DEFAULT_LIMIT);
        return (int) Math.max(1, Math.min(ListBounds.MAX_LIMIT, value));
    }

    private static int listOffset(Map<String, Object> arguments) {
        long value = integerArgument(arguments, "offset", 0);
        if (value < 0 || value > Integer.MAX_VALUE) {
            throw malformedListArgument("offset must be between 0 and " + Integer.MAX_VALUE);
        }
        return (int) value;
    }

    private static long integerArgument(Map<String, Object> arguments, String name, long defaultValue) {
        Object value = arguments.get(name);
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }
        if (value instanceof java.math.BigInteger big && big.bitLength() <= 63) {
            return big.longValue();
        }
        if (value instanceof java.math.BigDecimal decimal && decimal.stripTrailingZeros().scale() <= 0) {
            java.math.BigInteger exact = decimal.toBigInteger();
            if (exact.bitLength() <= 63) {
                return exact.longValue();
            }
        }
        if (value instanceof Float || value instanceof Double) {
            double number = ((Number) value).doubleValue();
            // Long.MAX_VALUE widens to 0x1.0p63d in IEEE 754; use exclusive upper bound so 2^63 never clamps.
            if (Double.isFinite(number) && number == Math.rint(number)
                    && number >= -0x1.0p63d && number < 0x1.0p63d) {
                return (long) number;
            }
        }
        throw malformedListArgument("`" + name + "` must be an integer");
    }

    private static TapstateException malformedListArgument(String reason) {
        return new TapstateException(ControlError.MALFORMED_REQUEST, Map.of("reason", reason), null);
    }

    private List<String> connectorSecretFields(String connector) {
        McpResult result = get("/api/connectors/" + segment(connector));
        if (result.error()) {
            return null;
        }
        Object config = result.body().get("config");
        if (!(config instanceof List<?> fields)) {
            return null;
        }
        List<String> secrets = new java.util.ArrayList<>();
        for (Object field : fields) {
            if (!(field instanceof Map<?, ?> view)
                    || !(view.get("name") instanceof String name)
                    || !(view.get("secret") instanceof Boolean secret)) {
                return null;
            }
            if (secret) {
                secrets.add(name);
            }
        }
        return List.copyOf(secrets);
    }

    private McpResult redactSourceDraft(
            McpResult result,
            List<String> secretFields,
            String connector,
            Object originalConfig) {
        if (result.error()
                || (secretFields.isEmpty() && !expander.containsReference(originalConfig))) {
            return result;
        }
        Object value = result.body().get("yaml");
        if (!(value instanceof String yaml)) {
            return McpResult.coded(
                    McpErrorDefinitions.CONNECTOR_SPEC_UNAVAILABLE,
                    Map.of("connector", connector));
        }
        try {
            Resource resource = parser.parse(yaml);
            if (!(resource instanceof SourceResource source)) {
                return McpResult.coded(
                        McpErrorDefinitions.CONNECTOR_SPEC_UNAVAILABLE,
                        Map.of("connector", connector));
            }
            Object restoredConfig = expander.restoreReferences(source.config(), originalConfig);
            if (!(restoredConfig instanceof Map<?, ?> restored)) {
                return McpResult.coded(
                        McpErrorDefinitions.CONNECTOR_SPEC_UNAVAILABLE,
                        Map.of("connector", connector));
            }
            Map<String, Object> config = new LinkedHashMap<>();
            restored.forEach((key, item) -> config.put(String.valueOf(key), item));
            secretFields.forEach(config::remove);
            SourceResource redacted = new SourceResource(
                    source.id(),
                    source.metadata(),
                    source.connector(),
                    config,
                    source.mode(),
                    source.tables(),
                    source.srs(),
                    source.execution(),
                    source.experimental());
            Map<String, Object> body = new LinkedHashMap<>(result.body());
            body.put("yaml", writer.write(redacted));
            return new McpResult(false, body);
        } catch (RuntimeException error) {
            return McpResult.coded(
                    McpErrorDefinitions.CONNECTOR_SPEC_UNAVAILABLE,
                    Map.of("connector", connector));
        }
    }

    private McpResult pipelineRead(Map<String, Object> arguments, String view) {
        return get("/api/pipelines/" + segment(required(arguments, "id")) + "/" + view);
    }

    private McpResult pipelineStartChecks(Map<String, Object> arguments) {
        String path = "/api/pipelines/" + segment(required(arguments, "id")) + "/start-checks";
        Object intent = arguments.get("intent");
        if (intent instanceof String text && !text.isBlank()) {
            path += "?intent=" + segment(text);
        }
        return get(path);
    }

    private McpResult pipelineLogs(Map<String, Object> arguments) {
        String path = "/api/pipelines/" + segment(required(arguments, "id")) + "/logs";
        Object limit = arguments.get("limit");
        if (limit instanceof Number number) {
            path += "?limit=" + Math.max(1, Math.min(200, number.intValue()));
        }
        return get(path);
    }

    private McpResult pipelineHistory(Map<String, Object> arguments) {
        String id = required(arguments, "id");
        StringBuilder path = new StringBuilder("/api/pipelines/")
                .append(segment(id))
                .append("/metrics/history?from=")
                .append(segment(required(arguments, "from")))
                .append("&to=")
                .append(segment(required(arguments, "to")));
        optionalText(path, arguments, "resolution");
        if (arguments.containsKey("limit")) {
            path.append("&limit=").append(integerArgument(arguments, "limit", 0));
        }
        Object selected = arguments.get("table");
        if (selected != null) {
            if (!(selected instanceof List<?> tables)) {
                throw malformedListArgument("`table` must be an array of strings");
            }
            for (Object table : tables) {
                if (!(table instanceof String value) || value.isBlank()) {
                    throw malformedListArgument("`table` entries must be non-blank strings");
                }
                path.append("&table=").append(segment(value));
            }
        }
        optionalText(path, arguments, "cursor");
        return get(path.toString());
    }

    private static void optionalText(
            StringBuilder path, Map<String, Object> arguments, String name) {
        Object value = arguments.get(name);
        if (value == null) {
            return;
        }
        if (!(value instanceof String text) || text.isBlank()) {
            throw malformedListArgument("`" + name + "` must be a non-blank string");
        }
        path.append('&').append(name).append('=').append(segment(text));
    }

    private static String collectionsOf(Map<String, Object> arguments) {
        return "/api/sources/" + segment(required(arguments, "sourceId")) + "/collections";
    }

    private static String collectionOf(Map<String, Object> arguments) {
        return collectionsOf(arguments) + "/" + segment(required(arguments, "collection"));
    }

    private static Map<String, Object> readRequest(Map<String, Object> arguments) {
        Map<String, Object> body = new LinkedHashMap<>();
        for (String asked : List.of("filter", "sort", "limit")) {
            Object value = arguments.get(asked);
            if (value != null) {
                body.put(asked, value);
            }
        }
        return body;
    }

    private McpResult get(String path) {
        return McpResult.from(transport.get(path));
    }

    private McpResult post(String path, Object body, RequestBudget budget) {
        return McpResult.from(transport.post(path, body, budget));
    }

    private static String required(Map<String, Object> arguments, String name) {
        Object value = arguments.get(name);
        if (!(value instanceof String text) || text.isBlank()) {
            throw new TapstateException(
                    ControlError.MALFORMED_REQUEST,
                    Map.of("reason", "a non-blank `" + name + "` is required"),
                    null);
        }
        return text;
    }

    private static String segment(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
