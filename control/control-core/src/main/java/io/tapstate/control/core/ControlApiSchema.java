package io.tapstate.control.core;

import io.tapstate.core.lifecycle.PipelineRunStage;
import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.ExecutionSpec;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** JSON Schema document for control-operation parameters and results. */
public final class ControlApiSchema {

    private static final Map<String, SchemaRef> REFS = refs();
    private static final Map<String, Object> DEFINITIONS = definitions();

    private ControlApiSchema() {
    }

    /** Returns the request/result references for a registered operation with a schema. */
    public static SchemaRef ref(String operationId) {
        SchemaRef ref = REFS.get(operationId);
        if (ref == null) {
            throw new IllegalArgumentException("no control schema for operation: " + operationId);
        }
        return ref;
    }

    /** Returns the complete deterministic Draft 2020-12 schema document. */
    public static Map<String, Object> document() {
        Map<String, Object> document = new LinkedHashMap<>();
        document.put("$schema", "https://json-schema.org/draft/2020-12/schema");
        document.put("$id", "https://tapstate.io/schema/control/v1");
        document.put("$defs", DEFINITIONS);
        return immutableMap(document);
    }

    /** Resolves a local definition reference for protocol adapters. */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> resolve(String ref) {
        String prefix = "#/$defs/";
        if (ref == null || !ref.startsWith(prefix)) {
            throw new IllegalArgumentException("unsupported control schema ref: " + ref);
        }
        Object definition = DEFINITIONS.get(ref.substring(prefix.length()));
        if (!(definition instanceof Map<?, ?> map)) {
            throw new IllegalArgumentException("unknown control schema ref: " + ref);
        }
        return (Map<String, Object>) map;
    }

    private static Map<String, SchemaRef> refs() {
        Map<String, SchemaRef> refs = new LinkedHashMap<>();
        bind(refs, "system.version", "SystemVersion");
        StorageOperationSchemas.STEMS.forEach((id, stem) -> bind(refs, id, stem));
        bind(refs, "connector.list", "ConnectorList");
        bind(refs, "connector.get", "ConnectorGet");
        bind(refs, "source.list", "SourceList");
        bind(refs, "source.get", "SourceGet");
        bind(refs, "source.reveal-config", "SourceRevealConfig");
        bind(refs, "source.create", "SourceCreate");
        bind(refs, "source.update", "SourceUpdate");
        bind(refs, "source.delete", "SourceDelete");
        bind(refs, "source.draft", "SourceDraft");
        bind(refs, "source.schema", "SourceSchema");
        bind(refs, "source.discover-schema", "SourceDiscoverSchema");
        bind(refs, "connection.test", "ConnectionTest");
        bind(refs, "connection.test-result", "ConnectionTestResult");
        bind(refs, "connection.discover-schema", "ConnectionDiscoverSchema");
        bind(refs, "connection.schema", "ConnectionSchema");
        bind(refs, "artifact.validate", "ArtifactValidate");
        bind(refs, "artifact.apply", "ArtifactApply");
        bind(refs, "artifact.delete", "ArtifactDelete");
        bind(refs, "artifact.get", "ArtifactGet");
        bind(refs, "pipeline.list", "PipelineList");
        bind(refs, "pipeline.delete", "PipelineDelete");
        bind(refs, "pipeline-draft.delete", "PipelineDraftDelete");
        bind(refs, "pipeline.preview", "PipelinePreview");
        bind(refs, "pipeline.start", "PipelineStart");
        bind(refs, "pipeline.start-checks", "PipelineStartChecks");
        bind(refs, "pipeline.stop", "PipelineStop");
        bind(refs, "pipeline.pause", "PipelinePause");
        bind(refs, "pipeline.resume", "PipelineResume");
        bind(refs, "pipeline.status", "PipelineStatus");
        bind(refs, "pipeline.run-progress", "PipelineRunProgress");
        bind(refs, "pipeline.metrics", "PipelineMetrics");
        bind(refs, "pipeline.snapshot", "PipelineSnapshot");
        bind(refs, "pipeline.logs", "PipelineLogs");
        bind(refs, "pipeline.metrics.history", "PipelineMetricsHistory");
        bind(refs, "pipeline.explain", "PipelineExplain");
        bind(refs, "data-browser.collections", "DataBrowserCollections");
        bind(refs, "data-browser.find", "DataBrowserFind");
        bind(refs, "data-browser.stats", "DataBrowserStats");
        return immutableMap(refs);
    }

    private static void bind(Map<String, SchemaRef> refs, String operationId, String stem) {
        refs.put(operationId, new SchemaRef("#/$defs/" + stem + "Request", "#/$defs/" + stem + "Result"));
    }

    private static Map<String, Object> definitions() {
        Map<String, Object> defs = new LinkedHashMap<>();
        Map<String, Object> empty = object(List.of(), Map.of(), false);
        Map<String, Object> opaque = object(List.of(), Map.of(), true);
        Map<String, Object> id = string("Tapstate resource identifier");
        Map<String, Object> listRequest = object(
                List.of(),
                Map.of(
                        "limit", integer(1, ListBounds.MAX_LIMIT,
                                "Maximum number of items to return. Defaults to " + ListBounds.DEFAULT_LIMIT),
                        "offset", integer(0, Integer.MAX_VALUE,
                                "Number of matching items to skip before returning the page")),
                false);
        Map<String, Object> sourceMetadata = object(List.of(), Map.of(
                "labels", Map.of("type", "object", "additionalProperties", Map.of("type", "string")),
                "description", string("Free-text Source description")), false);
        Map<String, Object> sourceSummary = object(
                List.of("id", "connector"),
                Map.of(
                        "id", id,
                        "metadata", sourceMetadata,
                        "connector", string("Registered connector id")),
                false);
        Map<String, Object> sourceListResult = object(
                List.of("items"), Map.of("items", array(sourceSummary)), false);

        // Open rather than closed: the two reserved fields of the version answer are empty until what
        // fills them lands, and a document that typed them would have to describe an absent value.
        pair(defs, "SystemVersion", empty, object(
                List.of("version"),
                Map.of("version", string("Product release this server was built from")),
                true));
        pair(defs, "ConnectorList", empty, opaque);
        pair(defs, "ConnectorGet", object(List.of("id"), Map.of("id", id), false), opaque);
        pair(defs, "SourceList", listRequest, sourceListResult);
        pair(defs, "SourceGet", object(List.of("id"), Map.of("id", id), false), opaque);
        pair(defs, "SourceRevealConfig", object(
                List.of("id", "grant"),
                Map.of(
                        "id", id,
                        "grant", string("Short-lived, one-time grant bound to this Source")),
                false), object(
                        List.of("id", "config"),
                        Map.of(
                                "id", id,
                                "config", object(List.of(), Map.of(), true)),
                        false));

        Map<String, Object> sourceMode = enumString("snapshot", "cdc", "stream", "file", "api");
        Map<String, Object> table = object(List.of("type"), Map.of(
                "type", enumString("literal", "regex", "spec"),
                "name", string("Literal table name"),
                "pattern", string("Regular expression selecting tables"),
                "filter", string("Row filter expression"),
                "pk", array(string("Primary-key field name")),
                "options", opaque), false);
        Map<String, Object> sourceSrs = object(List.of(), Map.of(
                "key", string("Shared Record Store key"),
                "retention", string("Shared Record Store retention duration"),
                "schemaEvolution", enumString("track", "ignore"),
                "queryable", Map.of("type", "boolean"),
                "enabled", Map.of("type", "boolean")), false);
        Map<String, Object> sourceExecution = execution();
        Map<String, Object> sourceClearSecrets = array(string("Config secret field to clear"));

        Map<String, Object> sourceProperties = new LinkedHashMap<>();
        sourceProperties.put("id", id);
        sourceProperties.put("metadata", sourceMetadata);
        sourceProperties.put("connector", string("Registered connector id"));
        sourceProperties.put("config", object(List.of(), Map.of(), true));
        sourceProperties.put("mode", sourceMode);
        sourceProperties.put("tables", array(table));
        sourceProperties.put("options", opaque);
        sourceProperties.put("srs", sourceSrs);
        sourceProperties.put("execution", sourceExecution);
        sourceProperties.put("experimental", opaque);
        sourceProperties.put("clearSecrets", sourceClearSecrets);
        Map<String, Object> sourceRequest =
                object(List.of("id", "connector", "config"), sourceProperties, false);
        pair(defs, "SourceCreate", sourceRequest, opaque);

        Map<String, Object> sourceUpdateProperties = new LinkedHashMap<>();
        sourceUpdateProperties.put("id", id);
        sourceUpdateProperties.put("expectedContentHash",
                string("Current Source contentHash from source_get, source_create, or artifact_get"));
        Map<String, Object> sourceUpdateMetadata = withDescription(object(List.of(), Map.of(
                "labels", nullable(Map.of("type", "object", "additionalProperties", Map.of("type", "string"))),
                "description", nullable(Map.of("type", "string",
                        "description", "Free-text Source description; pass null or empty string to clear"))), false),
                "Updated Source metadata; omitted nested fields keep their current values. Pass null to clear metadata.");
        sourceUpdateProperties.put("metadata", nullable(sourceUpdateMetadata));
        sourceUpdateProperties.put("connector",
                string("Registered connector id; omit to keep the current connector. Changing connector requires supplying config."));
        sourceUpdateProperties.put("config", withDescription(object(List.of(), Map.of(), true),
                "Updated connector connection settings including user-supplied credentials; required when "
                        + "changing connector, or omit to keep current settings and secrets for the same "
                        + "connector. When supplied for the same connector, omitted secret fields remain "
                        + "preserved unless listed in clearSecrets."));
        sourceUpdateProperties.put("mode", nullable(sourceMode));
        sourceUpdateProperties.put("tables", nullable(array(table)));
        sourceUpdateProperties.put("options", nullable(opaque));
        sourceUpdateProperties.put("srs", nullable(sourceSrs));
        sourceUpdateProperties.put("execution", nullable(sourceExecution));
        sourceUpdateProperties.put("experimental", nullable(opaque));
        sourceUpdateProperties.put("clearSecrets", sourceClearSecrets);
        pair(defs, "SourceUpdate",
                object(List.of("id", "expectedContentHash"), sourceUpdateProperties, false),
                opaque);

        Map<String, Object> sourceDeleteRequest = object(
                List.of("id", "expectedContentHash"),
                Map.of(
                        "id", id,
                        "expectedContentHash",
                        string("Content hash of the Source version being removed, as returned by source_get, "
                                + "source_create, source_update, or artifact_get")),
                false);
        Map<String, Object> sourceDeleteResult = object(
                List.of("deleted", "id", "kind", "expectedContentHash"),
                Map.of(
                        "deleted", Map.of("type", "boolean", "description", "Always true when deletion succeeded"),
                        "id", id,
                        "kind", enumString("source"),
                        "expectedContentHash", string("Source contentHash matched during deletion")),
                false);
        pair(defs, "SourceDelete", sourceDeleteRequest, sourceDeleteResult);

        pair(defs, "SourceDraft", sourceRequest, object(
                List.of("yaml"),
                Map.of("yaml", string("Canonical tapstate/v1 Source YAML"),
                        "pipelineInputHint", string("Guidance for using a Source without a mode as a Pipeline input")),
                false));
        pair(defs, "SourceSchema", object(List.of("id"), Map.of("id", id), false), opaque);
        pair(defs, "SourceDiscoverSchema", object(List.of("id"), Map.of("id", id), false), opaque);

        Map<String, Object> connectionProperties = new LinkedHashMap<>();
        connectionProperties.put("id", id);
        connectionProperties.put("connectorId", string("Connector id"));
        connectionProperties.put("settings", object(List.of(), Map.of(), true));
        Map<String, Object> connectionRequest = object(
                List.of("id", "connectorId", "settings"), connectionProperties, false);
        pair(defs, "ConnectionTest", connectionRequest, opaque);
        pair(defs, "ConnectionDiscoverSchema", connectionRequest, opaque);
        pair(defs, "ConnectionTestResult", object(List.of("id"), Map.of("id", id), false), opaque);
        pair(defs, "ConnectionSchema", object(List.of("id"), Map.of("id", id), false), opaque);

        // The precondition is declared here, not merely tolerated by the server: this object refuses
        // undeclared properties, so a field the schema omits is one a schema-checking caller is told never
        // to send. It stays out of the required list — a draft without one applies the way it always did.
        Map<String, Object> draft = object(
                List.of("content"),
                Map.of(
                        "source", string("Origin label for diagnostics"),
                        "content", string("tapstate/v1 YAML"),
                        "expectedContentHash",
                        string("Content hash of the stored version this draft edits, as returned by a read "
                                + "of it; omit to apply unconditionally")),
                false);
        Map<String, Object> artifactRequest = object(
                List.of("drafts"), Map.of("drafts", array(draft),
                        "resolveStored", Map.of("type", "boolean", "default", false,
                                "description", "Set true to resolve missing dependencies from saved resources in this "
                                        + "workspace. Use the same value for validation and apply.")), false);
        pair(defs, "ArtifactValidate", artifactRequest, opaque);
        pair(defs, "ArtifactApply", artifactRequest, opaque);

        // Both arguments are required. A delete carries an id and nothing else, so without the hash the
        // caller would be discarding a version it never read; making it optional is the same thing for any
        // caller that omits what it may omit.
        Map<String, Object> deleteRequest = object(
                List.of("id", "expectedContentHash"),
                Map.of(
                        "id", id,
                        "expectedContentHash",
                        string("Content hash of the version being removed, as returned by a read of it")),
                false);
        pair(defs, "ArtifactDelete", deleteRequest, opaque);

        // The read's result is spelled out rather than left opaque: a caller reads this schema to learn
        // that a hash comes back at all, and that hash is the only route to the precondition the removal
        // above demands. An opaque result would leave the two halves connected only by prose.
        Map<String, Object> artifactResult = object(
                List.of("id", "kind", "canonicalForm", "contentHash"),
                Map.of(
                        "id", id,
                        "kind", string("Resource kind: source, pipeline, transform, view or serve"),
                        "canonicalForm", string("Canonical tapstate/v1 YAML as held by the store"),
                        "contentHash",
                        string("Content hash of those canonical bytes; pass back as a precondition")),
                false);
        pair(defs, "ArtifactGet", object(List.of("id"), Map.of("id", id), false), artifactResult);

        Map<String, Object> pipelineId = object(List.of("id"), Map.of("id", id), false);
        pair(defs, "PipelineList", listRequest, opaque);
        Map<String, Object> pipelineDeleteProps = new LinkedHashMap<>();
        pipelineDeleteProps.put("id", id);
        pipelineDeleteProps.put("expectedContentHash",
                string("Content hash of the applied Pipeline version being removed, as returned by pipeline_get, "
                        + "pipeline_list, or artifact_get"));
        pipelineDeleteProps.put("expectedDraftRevision", nullable(positiveInteger(
                "Current authoring draft revision if a draft exists for this Pipeline; omit or pass null only "
                        + "when no authoring draft exists")));
        Map<String, Object> pipelineDeleteResultProps = new LinkedHashMap<>();
        pipelineDeleteResultProps.put("deleted",
                Map.of("type", "boolean", "description", "Always true when deletion succeeded"));
        pipelineDeleteResultProps.put("id", id);
        pipelineDeleteResultProps.put("kind", enumString("pipeline"));
        pipelineDeleteResultProps.put("expectedContentHash",
                string("Applied Pipeline contentHash matched during deletion"));
        pipelineDeleteResultProps.put("draftDeleted",
                Map.of("type", "boolean", "description", "True when a companion authoring draft was also removed"));
        pipelineDeleteResultProps.put("expectedDraftRevision",
                positiveInteger("Companion authoring draft revision matched and removed, when present"));
        pair(defs, "PipelineDelete",
                object(List.of("id", "expectedContentHash"), pipelineDeleteProps, false),
                object(List.of("deleted", "id", "kind", "expectedContentHash", "draftDeleted"),
                        pipelineDeleteResultProps, false));

        Map<String, Object> pipelineDraftDeleteProps = new LinkedHashMap<>();
        pipelineDraftDeleteProps.put("pipelineId", string("Pipeline draft identifier"));
        pipelineDraftDeleteProps.put("expectedRevision", positiveInteger(
                "Last read draft revision; deletion is refused if the draft has moved on"));
        Map<String, Object> pipelineDraftDeleteResultProps = new LinkedHashMap<>();
        pipelineDraftDeleteResultProps.put("deleted",
                Map.of("type", "boolean", "description", "Always true when deletion succeeded"));
        pipelineDraftDeleteResultProps.put("pipelineId", string("Pipeline draft identifier"));
        pipelineDraftDeleteResultProps.put("kind", enumString("pipeline-draft"));
        pipelineDraftDeleteResultProps.put("expectedRevision",
                positiveInteger("Authoring draft revision matched during deletion"));
        pair(defs, "PipelineDraftDelete",
                object(List.of("pipelineId", "expectedRevision"), pipelineDraftDeleteProps, false),
                object(List.of("deleted", "pipelineId", "kind", "expectedRevision"),
                        pipelineDraftDeleteResultProps, false));
        pair(defs, "PipelinePreview", pipelinePreviewRequest(draft, opaque), pipelinePreviewResult(opaque));
        // A start carries the answers to its start checks, and the definition they were given against.
        // Neither is required, because a start with nothing to answer is a bare one; answers without the
        // precondition are refused, because an answer belongs to the definition its report was evaluated on.
        Map<String, Object> decision = object(
                List.of("finding", "action"),
                Map.of(
                        "finding", string("The key of the finding answered, as the start checks report it"),
                        "action", string("The id of the answer chosen, one that finding offers")),
                false);
        Map<String, Object> decisions = new LinkedHashMap<>(array(decision));
        decisions.put("description", "Answers to the questions the start checks ask, each one chosen by the "
                + "person starting the Pipeline");
        Map<String, Object> startRequest = object(
                List.of("id"),
                Map.of(
                        "id", id,
                        "decisions", decisions,
                        "expectedContentHash",
                        string("The contentHash of the start check report the answers were given against; "
                                + "required with decisions")),
                false);
        pair(defs, "PipelineStart", startRequest, opaque);
        Map<String, Object> intent = new LinkedHashMap<>(enumString("start", "rerun"));
        intent.put("description", "Which start to check: a plain start (the default), or a rerun from the "
                + "beginning -- a stop that clears this pipeline's state followed by a start");
        pair(defs, "PipelineStartChecks",
                object(List.of("id"), Map.of("id", id, "intent", intent), false), opaque);
        Map<String, Object> stopRequest = object(
                List.of("id", "purgeState"),
                Map.of("id", id, "purgeState", Map.of("type", "boolean", "description",
                        "Clear this pipeline's resume position and operator state as it stops. "
                                + "Required: there is no default, because the next run either continues "
                                + "from where this one stopped or reads the whole source again.")),
                false);
        pair(defs, "PipelineStop", stopRequest, opaque);
        pair(defs, "PipelinePause", pipelineId, opaque);
        pair(defs, "PipelineResume", pipelineId, opaque);
        pair(defs, "PipelineStatus", pipelineId, opaque);
        pair(defs, "PipelineRunProgress", pipelineId, runProgressResult());
        pair(defs, "PipelineMetrics", pipelineId, opaque);
        pair(defs, "PipelineSnapshot", pipelineId, opaque);
        Map<String, Object> logsRequest = object(
                List.of("id"),
                Map.of("id", id, "limit", integer(1, 200, "Maximum lines, capped by the server")),
                false);
        pair(defs, "PipelineLogs", logsRequest, opaque);
        pair(defs, "PipelineMetricsHistory", historyRequest(id), historyResult());
        pair(defs, "PipelineExplain", pipelineId, explanationResult());

        Map<String, Object> sourceId = string("Declared Source whose own database is read");
        Map<String, Object> collection = string("Collection in that source's database");
        pair(defs, "DataBrowserCollections",
                object(List.of("sourceId"), Map.of("sourceId", sourceId), false),
                object(List.of("collections"),
                        Map.of("collections", array(collectionEntry())), false));
        pair(defs, "DataBrowserStats",
                object(List.of("sourceId", "collection"),
                        Map.of("sourceId", sourceId, "collection", collection), false),
                opaque);

        Map<String, Object> findProperties = new LinkedHashMap<>();
        findProperties.put("sourceId", sourceId);
        findProperties.put("collection", collection);
        findProperties.put("filter", filter());
        findProperties.put("sort", object(
                List.of("field", "dir"),
                Map.of("field", string(
                                "Field to order by. A nested one is reached by pathing to it. A field "
                                        + "whose own name holds a dot cannot be ordered by at all and "
                                        + "is refused rather than served in an order nobody applied."),
                        "dir", enumString("asc", "desc")),
                false));
        findProperties.put("limit", integer(1, DataBrowserService.MAX_LIMIT,
                "Rows to read, capped by the server. Absent reads " + DataBrowserService.DEFAULT_LIMIT
                        + ". This is a preview of the first rows, not a page: there is no way to ask "
                        + "for the next ones."));
        pair(defs, "DataBrowserFind",
                object(List.of("sourceId", "collection"), findProperties, false),
                opaque);
        defs.putAll(StorageOperationSchemas.definitions());
        return immutableMap(defs);
    }

    private static Map<String, Object> pipelinePreviewRequest(
            Map<String, Object> draft, Map<String, Object> opaque) {
        Map<String, Object> sampleId = new LinkedHashMap<>(string(
                "Optional sample cache key to reuse sampled input rows across repeated previews"));
        sampleId.put("maxLength", PipelinePreviewService.MAX_SAMPLE_ID_LENGTH);
        Map<String, Object> drafts = new LinkedHashMap<>(array(draft));
        drafts.put("maxItems", PipelinePreviewService.MAX_DRAFTS);
        drafts.put("description", "Optional uncommitted tapstate/v1 YAML workspace drafts to preview without "
                + "saving or applying. Omit or pass empty to preview the already-applied Pipeline identified "
                + "by pipelineId using its stored definition and referenced Sources.");
        Map<String, Object> draftModel = object(
                List.of("nodeId", "revision"),
                Map.of(
                        "nodeId", string("Selected Builder draft node identifier"),
                        "revision", positiveInteger("Selected Builder draft revision"),
                        "candidate", withDescription(opaque, "Optional unsaved Builder draft candidate object")),
                false);
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("pipelineId", string("Identifier of the Pipeline to preview"));
        properties.put("outputId", string(
                "Target view or sync output identifier; optional when the Pipeline defines a single previewable output"));
        properties.put("rootLimit", integer(1, PipelinePreviewService.MAX_ROOT_LIMIT,
                "Maximum root rows to sample, capped by the server. Absent reads "
                        + PipelinePreviewService.DEFAULT_ROOT_LIMIT
                        + "; pass a smaller value such as 5-20 for concise previews."));
        properties.put("sampleId", immutableMap(sampleId));
        properties.put("drafts", immutableMap(drafts));
        properties.put("draftModel", withDescription(draftModel, "Optional Builder draft model selection"));
        return object(List.of("pipelineId"), properties, false);
    }

    private static Map<String, Object> pipelinePreviewResult(Map<String, Object> opaque) {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("status", withDescription(enumString("completed"), "Terminal preview run status"));
        properties.put("runId", string("Preview run identifier"));
        properties.put("pipelineId", string("Previewed Pipeline identifier"));
        properties.put("candidateHash", string("Content hash of the compiled candidate closure"));
        properties.put("outputId", string("Selected preview output identifier"));
        properties.put("outputKind", withDescription(enumString("view", "sync"), "Selected preview output kind"));
        properties.put("rootLimit", integer(1, PipelinePreviewService.MAX_ROOT_LIMIT,
                "Effective root row sample limit"));
        properties.put("consistency", string("Preview consistency guarantee"));
        properties.put("rowCount", withDescription(nonNegativeInteger(),
                "Number of output documents produced by the preview"));
        properties.put("sample", withDescription(opaque,
                "Bounded sampling statistics (sampleId, cacheHit, rootRows, inputRows, rootTruncated, etc.)"));
        properties.put("result", withDescription(opaque,
                "Preview output payload (format, documents, logicalDocuments, complete, rowCount, rootRows, "
                        + "truncated, and optional models)"));
        properties.put("steps", withDescription(array(opaque),
                "Per-step execution trace summaries and bounded node samples"));
        properties.put("identities", withDescription(array(opaque),
                "Resolved target identity projections, when present"));
        return object(List.of("status", "pipelineId", "rowCount", "steps"), properties, false);
    }

    private static Map<String, Object> historyRequest(Map<String, Object> id) {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("id", id);
        properties.put("from", instant("Inclusive beginning of the requested retained window"));
        properties.put("to", instant("Exclusive end of the requested retained window"));
        properties.put("resolution", enumString("auto", "raw", "PT5M", "PT30M", "PT1H", "PT3H", "PT6H"));
        properties.put("limit", integer(1, PipelineHistoryQuery.MAX_LIMIT,
                "Maximum total output points in this response page"));
        Map<String, Object> table = new LinkedHashMap<>(array(string(
                "Exact, case-sensitive table key whose target-acknowledged lag is requested")));
        table.put("maxItems", PipelineHistoryQuery.MAX_TABLES);
        table.put("uniqueItems", true);
        properties.put("table", immutableMap(table));
        properties.put("cursor", string("Opaque continuation token; repeat every other query argument unchanged"));
        return object(List.of("id", "from", "to"), properties, false);
    }

    private static Map<String, Object> historyResult() {
        Map<String, Object> rate = object(
                List.of("delta", "averageRate", "maxRate"),
                Map.of(
                        "delta", nonNegativeNumber(),
                        "averageRate", nonNegativeNumber(),
                        "maxRate", nonNegativeNumber()),
                false);
        Map<String, Object> lag = object(
                List.of("table", "observedAt", "last", "max"),
                Map.of(
                        "table", string("Exact table key"),
                        "observedAt", instant("Time of the last real lag sample represented here"),
                        "last", nonNegativeInteger(),
                        "max", nonNegativeInteger()),
                false);
        Map<String, Object> pointProperties = new LinkedHashMap<>();
        pointProperties.put("intervalStart", instant("Inclusive beginning of the measured interval"));
        pointProperties.put("intervalEnd", instant("Exclusive end of the measured interval"));
        pointProperties.put("recordsOut", rate);
        pointProperties.put("bytesOut", rate);
        pointProperties.put("lag", array(lag));
        pointProperties.put("cdcDelivery", object(List.of("sampleCount", "averageMillis"),
                Map.of("sampleCount", positiveInteger("Confirmed CDC deliveries in this point"),
                        "averageMillis", nonNegativeNumber()), false));
        Map<String, Object> point = object(
                List.of("intervalStart", "intervalEnd", "lag"), pointProperties, false);
        Map<String, Object> segment = object(
                List.of("intervalStart", "intervalEnd", "startReason", "points"),
                Map.of(
                        "intervalStart", instant("Inclusive beginning of this continuous segment"),
                        "intervalEnd", instant("Exclusive end of this continuous segment"),
                        "startReason", enumString(
                                "WINDOW_START", "CONTINUATION", "COUNTER_RESET", "GAP"),
                        "points", array(point)),
                false);
        Map<String, Object> gap = object(
                List.of("intervalStart", "intervalEnd", "reason"),
                Map.of(
                        "intervalStart", instant("Beginning of the missing-sample interval"),
                        "intervalEnd", instant("End of the missing-sample interval"),
                        "reason", enumString("SAMPLE_GAP")),
                false);
        Map<String, Object> unavailable = object(
                List.of("metric"),
                Map.of(
                        "metric", enumString("records.out", "bytes.out", "lag"),
                        "table", string("Table key when the unavailable series is table lag")),
                false);
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("pipelineId", string("Pipeline identifier"));
        properties.put("from", instant("Normalized requested beginning"));
        properties.put("to", instant("Normalized requested end"));
        properties.put("effectiveFrom", instant("Retention-clipped beginning used by this cursor walk"));
        properties.put("effectiveTo", instant("Server-now-clipped end used by this cursor walk"));
        properties.put("retentionCutoff", instant("Samples before this instant are not readable"));
        properties.put("effectiveResolution", enumString("PT1M", "PT5M", "PT30M", "PT1H", "PT3H", "PT6H"));
        properties.put("status", enumString("OK", "NO_RETAINED_SAMPLES"));
        properties.put("consistency", enumString("EVENTUAL"));
        properties.put("segments", array(segment));
        properties.put("gaps", array(gap));
        properties.put("unavailable", array(unavailable));
        properties.put("nextCursor", nullable(string("Opaque continuation token")));
        return object(List.of(
                "pipelineId", "from", "to", "effectiveFrom", "effectiveTo", "retentionCutoff",
                "effectiveResolution", "status", "consistency", "segments", "gaps", "unavailable",
                "nextCursor"), properties, false);
    }

    private static Map<String, Object> explanationResult() {
        Map<String, Object> evidence = object(
                List.of("source", "field", "value"),
                Map.of(
                        "source", enumString("status", "metrics", "snapshot", "lifecycle"),
                        "field", string("Field read from that source"),
                        "value", Map.of("description", "JSON-typed value exactly as the evidence carried it")),
                false);
        Map<String, Object> next = object(
                List.of("action", "message"),
                Map.of(
                        "action", enumString("OPEN_PIPELINE_LOGS", "CHECK_SERVER", "CHECK_TARGET"),
                        "message", string("Catalog-rendered next-step text")),
                false);
        Map<String, Object> pending = object(
                List.of("reason"),
                Map.of("reason", enumString(
                        "START_CAPACITY", "STOP_CAPACITY", "START_PENDING", "STOP_PENDING")),
                false);
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("pipelineId", string("Pipeline identifier"));
        properties.put("state", enumString("NEW", "RUNNING", "PAUSED", "STOPPED", "COMPLETED", "FAILED"));
        properties.put("kind", enumString(
                "OBSERVATION_STALE", "CODED_FAILURE", "RECONCILE_FAILURES", "NO_MOVEMENT",
                "FRONTIER_STALLED", "NO_MATCH"));
        properties.put("message", string("Catalog-rendered explanation"));
        properties.put("observedAt", instant("Time of the single observation used by the explanation"));
        properties.put("observedAgeMillis", nonNegativeInteger());
        properties.put("freshness", enumString("FRESH", "STALE", "UNKNOWN"));
        properties.put("evidence", array(evidence));
        properties.put("cannotSay", array(string("A fact this observation cannot establish")));
        properties.put("next", nullable(next));
        properties.put("pending", pending);
        properties.put("plan", executionPlan());
        properties.put("awaitingRebalance", array(string(
                "Stable id of a member that joined after the run was planned and is given no part of it until a "
                        + "rebalance")));
        return object(List.of(
                "pipelineId", "state", "kind", "message", "freshness", "evidence", "cannotSay", "next"),
                properties, false);
    }

    /**
     * The plan a pipeline's current run was submitted on: why each node runs as wide as it does. Absent when no
     * run has one recorded, and so are the values a run does not have - a run on a single member is fenced by
     * nothing and names no generations, and a node run as one processor for the cluster has no per-member count.
     */
    private static Map<String, Object> executionPlan() {
        Map<String, Object> batch = new LinkedHashMap<>();
        batch.put("maxRecords", positiveInteger("The most records the node takes its input in at once"));
        batch.put("maxWaitMillis", withDescription(nonNegativeInteger(),
                "The longest the node waits for a batch to fill, in milliseconds"));
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("node", string("Pipeline node id"));
        node.put("requested", positiveInteger("Target total number of processors the node was given"));
        node.put("requestedOrigin", withDescription(enumString("explicit", "node-default"),
                "Whether the pipeline's author wrote the target, or it is the default for the node's kind"));
        node.put("scope", withDescription(enumString("total-one", "native"),
                "One processor for the whole cluster, or the same number of processors on every member"));
        node.put("memberCount", positiveInteger("Members the width was worked out for"));
        node.put("computedLocal", positiveInteger(
                "Processors per member; absent for a node run as one processor for the cluster"));
        node.put("effective", positiveInteger("Processors the node runs in total"));
        node.put("reasons", array(string("Why the width is what it is: requested-one, source-reads-not-split, "
                + "single-target-keyless, key-not-derivable, match-key-order, state-has-one-writer, rounded-up, rounded-down, "
                + "or budget:<name>")));
        node.put("batch", object(List.of("maxRecords", "maxWaitMillis"), batch, false));
        Map<String, Object> resources = new LinkedHashMap<>();
        resources.put("writers", positiveInteger("Processors writing the sink's rows, across the run"));
        resources.put("connectorMode", withDescription(enumString("isolated", "shared"),
                "Whether each writer opens a connector of its own, or the writers on one member share one"));
        resources.put("connectorInstances", positiveInteger("Connectors the writers open, across the run"));
        resources.put("bufferedRecords", withDescription(nonNegativeInteger(),
                "Most records the writers hold between them: two batches each, one forming and one being written"));
        resources.put("edgeQueueRecords", withDescription(nonNegativeInteger(),
                "Most records the queues of the edges into the sink hold: one full queue from every processor "
                        + "sending into it to every processor it takes its input on"));
        Map<String, Object> change = new LinkedHashMap<>();
        change.put("previousEffective", positiveInteger("Processors the node ran in total in the run before"));
        change.put("causes", array(withDescription(enumString(
                "members-changed", "target-changed", "capability-changed"),
                "An input of the working-out that moved: the member count, the node's target, or what bounds it")));
        node.put("change", withDescription(object(List.of("previousEffective", "causes"), change, false),
                "How the node's width moved from the run before; absent where it did not move or there was none"));
        node.put("resources", withDescription(object(List.of(
                "writers", "connectorMode", "connectorInstances", "bufferedRecords", "edgeQueueRecords"),
                resources, false), "What a sink holds open and buffers at its width, as upper bounds; absent for "
                + "any node but a sink. A connector's own connection pool is sized inside the connector and is "
                + "not counted"));
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("claimGeneration", withDescription(nonNegativeInteger(),
                "Generation of the claim the run was submitted under; absent where nothing fences the run"));
        properties.put("executionGeneration", withDescription(nonNegativeInteger(),
                "The run's own generation, moved by every submission; absent where nothing fences the run"));
        properties.put("topologyRevision", withDescription(nonNegativeInteger(),
                "Committed topology the claim was held under; absent where nothing fences the run"));
        properties.put("members", array(string("Stable id of a member the widths were worked out for")));
        properties.put("nodes", array(object(List.of(
                "node", "requested", "requestedOrigin", "scope", "memberCount", "effective", "reasons", "batch"),
                node, false)));
        properties.put("plannedAt", instant("When the run was planned"));
        Map<String, Object> replaced = new LinkedHashMap<>();
        replaced.put("executionGeneration", withDescription(nonNegativeInteger(),
                "The replaced run's generation; absent where nothing fenced it"));
        replaced.put("members", array(string("Stable id of a member its widths were worked out for")));
        replaced.put("plannedAt", instant("When the replaced run was planned"));
        properties.put("replaces", withDescription(object(List.of("members", "plannedAt"), replaced, false),
                "The run this plan replaced, after a lost member, a stop or a restart; absent where there was none"));
        return object(List.of("members", "nodes", "plannedAt"), properties, false);
    }

    /**
     * One collection of a listing. Three of the four are answered only when something answered them,
     * and the schema is where a caller with no person behind it is told what their absence means —
     * read as an empty answer, an absent field list becomes "this collection has no fields", which is
     * a claim nobody made and which stops the caller from looking any further.
     */
    private static Map<String, Object> collectionEntry() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("name", string("Collection name, as the connector reports it"));
        properties.put("kind", Map.of(
                "type", "string",
                "enum", List.of("view"),
                "description", "What this collection is, for the collections this workspace declares. "
                        + "Absent for a collection no declaration covers — the listing shows "
                        + "everything the database holds, and a database holds more than a workspace "
                        + "authored, so an absent kind means this one was not made here rather than "
                        + "that it is of some unknown class. Other kinds join this list as they "
                        + "arrive."));
        properties.put("fields", Map.of(
                "type", "array",
                "items", Map.of("type", "string"),
                "description", "The collection's top-level fields, array fields included. Absent when "
                        + "nothing has been discovered on this source's connection, or when the latest "
                        + "discovery never named this collection — which is not the same as the "
                        + "collection having no fields. To learn the shape anyway, read the "
                        + "collection's first page and look at a row."));
        properties.put("description", string(
                "What whoever declared this collection wrote about it. Absent for a collection no view "
                        + "declares, which is most of them — a database holds far more than a workspace "
                        + "authored."));
        return object(List.of("name"), properties, false);
    }

    /**
     * A read's filter: one term, or one combination of them. Written out rather than referenced so the
     * document stands alone wherever a protocol adapter hands it over — a local reference would dangle
     * once the surrounding definitions are left behind.
     *
     * <p>The nesting stops where the vocabulary stops: a conjunction holds terms and alternatives, an
     * alternative holds terms, and there is no third level to write.
     */
    private static Map<String, Object> filter() {
        Map<String, Object> term = term();
        Map<String, Object> alternative = object(
                List.of("any"), Map.of("any", array(term)), false);
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.putAll(termProperties());
        properties.put("all", array(oneOf(term, alternative)));
        properties.put("any", array(term));
        Map<String, Object> filter = new LinkedHashMap<>(object(List.of(), properties, false));
        filter.put("description", "Either one term (`field`, `op`, `value`) or one combination of them "
                + "(`all` or `any`), never both in the same object. This is the whole vocabulary; a "
                + "query document in the database's own language is refused rather than forwarded.");
        return immutableMap(filter);
    }

    private static Map<String, Object> term() {
        return object(List.of("field", "op", "value"), termProperties(), false);
    }

    private static Map<String, Object> termProperties() {
        Map<String, Object> properties = new LinkedHashMap<>();
        properties.put("field", string(
                "Field to test. A dot steps into a nested document, so a field whose own name holds "
                        + "one is named by escaping it: `price\\.usd`. Written here that is "
                        + "\"price\\\\.usd\", because a lone backslash is not an escape JSON allows."
                        + " Matching on such a field reads every row: an index is written the same way a "
                        + "path is, so a name holding a dot cannot have one."));
        properties.put("op", enumString(
                "eq", "ne", "gt", "gte", "lt", "lte", "in", "exists", "contains"));
        properties.put("value", Map.of("description",
                "What to test against. `in` takes a non-empty list, `exists` takes true or false, "
                        + "`contains` takes text; the rest take the value itself."));
        return properties;
    }

    private static Map<String, Object> oneOf(Map<String, Object> left, Map<String, Object> right) {
        return Map.of("oneOf", List.of(left, right));
    }

    private static void pair(
            Map<String, Object> defs, String stem, Map<String, Object> request, Map<String, Object> result) {
        defs.put(stem + "Request", request);
        defs.put(stem + "Result", result);
    }

    private static Map<String, Object> object(
            List<String> required, Map<String, Object> properties, boolean additionalProperties) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "object");
        schema.put("properties", immutableMap(properties));
        schema.put("additionalProperties", additionalProperties);
        if (!required.isEmpty()) {
            schema.put("required", List.copyOf(required));
        }
        return immutableMap(schema);
    }

    /**
     * A node's execution block as a request carries it, held to what binding it accepts: the cluster-wide width,
     * and the batch the node forms - its rows and its wait, spelled as a whole number and a unit.
     */
    private static Map<String, Object> execution() {
        Map<String, Object> batch = object(List.of(), Map.of(
                "maxRecords", integer(1, BatchSpec.MAX_RECORDS_LIMIT,
                        "The most rows one batch holds. Defaults to " + BatchSpec.DEFAULT_MAX_RECORDS),
                "maxWait", Map.of("type", "string", "pattern", BatchSpec.MAX_WAIT_PATTERN, "description",
                        "How long a batch may wait for more rows after its first one, such as 0ms, 50ms or 2s; "
                                + "at most 60s. Defaults to " + BatchSpec.DEFAULT_MAX_WAIT)), false);
        return object(List.of(), Map.of(
                "parallelism", integer(1, ExecutionSpec.MAX_PARALLELISM,
                        "Target total number of processors for the node across the whole cluster"),
                "batch", batch), false);
    }

    private static Map<String, Object> runProgressResult() {
        Map<String, Object> stage = enumString(Arrays.stream(PipelineRunStage.values()).map(Enum::name).toArray(String[]::new));
        Map<String, Object> activity = object(List.of("stage", "since"),
                Map.of("stage", stage, "since", nullable(instant("When the current activity began, if known"))), false);
        Map<String, Object> milestone = object(List.of("stage", "reachedAt"),
                Map.of("stage", stage, "reachedAt", nullable(instant("When the milestone was first observed, if known"))), false);
        Map<String, Object> counts = object(List.of("landed", "total"),
                Map.of("landed", nonNegativeInteger(), "total", nonNegativeInteger()), false);
        return object(List.of("availability", "runId", "version", "active", "milestones", "initialLoad", "failedStage", "awaitingMilestones"),
                Map.of("availability", enumString("AVAILABLE", "UNAVAILABLE"),
                        "runId", nullable(string("Opaque identifier for the explicit run")),
                        "version", nullable(nonNegativeInteger()),
                        "active", array(activity), "milestones", array(milestone),
                        "initialLoad", nullable(counts), "failedStage", nullable(stage),
                        "awaitingMilestones", Map.of("type", "boolean")), false);
    }

    private static Map<String, Object> string(String description) {
        return Map.of("type", "string", "minLength", 1, "description", description);
    }

    private static Map<String, Object> instant(String description) {
        return Map.of("type", "string", "format", "date-time", "description", description);
    }

    private static Map<String, Object> nonNegativeNumber() {
        return Map.of("type", "number", "minimum", 0);
    }

    private static Map<String, Object> nonNegativeInteger() {
        return Map.of("type", "integer", "minimum", 0);
    }

    private static Map<String, Object> positiveInteger(String description) {
        return Map.of("type", "integer", "minimum", 1, "description", description);
    }

    private static Map<String, Object> withDescription(Map<String, Object> schema, String description) {
        Map<String, Object> described = new LinkedHashMap<>(schema);
        described.put("description", description);
        return immutableMap(described);
    }

    private static Map<String, Object> nullable(Map<String, Object> value) {
        return Map.of("oneOf", List.of(value, Map.of("type", "null")));
    }

    private static Map<String, Object> enumString(String... values) {
        return Map.of("type", "string", "enum", List.of(values));
    }

    private static Map<String, Object> array(Map<String, Object> items) {
        return Map.of("type", "array", "items", items);
    }

    private static Map<String, Object> integer(int minimum, int maximum, String description) {
        return Map.of("type", "integer", "minimum", minimum, "maximum", maximum, "description", description);
    }

    private static <K, V> Map<K, V> immutableMap(Map<K, V> source) {
        return Collections.unmodifiableMap(new LinkedHashMap<>(source));
    }
}
