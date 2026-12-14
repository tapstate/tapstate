package io.tapstate.control.core;

import io.tapstate.core.model.BatchSpec;
import io.tapstate.core.model.ExecutionSpec;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class ControlApiSchemaTest {

    private static final Set<String> MCP_OPERATIONS = Set.of(
            "storage.status", "storage.test", "storage.setup.commit", "storage.setup.status", "storage.setup.activate", "storage.recovery.plan", "storage.recovery.confirm", "storage.recovery.status",
            "configuration.export", "configuration.import.preflight", "configuration.import.commit", "configuration.import.status", "system.version",
            "connector.list", "connector.get",
            "source.create", "source.draft", "source.list", "source.get", "source.schema", "source.discover-schema", "source.update", "source.delete",
            "connection.test", "connection.test-result", "connection.discover-schema", "connection.schema",
            "artifact.validate", "artifact.apply", "artifact.delete", "artifact.get",
            "pipeline.list", "pipeline.delete", "pipeline-draft.delete", "pipeline.preview", "pipeline.start", "pipeline.start-checks", "pipeline.stop", "pipeline.pause",
            "pipeline.resume", "pipeline.status", "pipeline.metrics",
            "pipeline.snapshot", "pipeline.logs", "pipeline.metrics.history", "pipeline.explain",
            "data-browser.collections", "data-browser.find", "data-browser.stats");

    @Test
    void mcpSurfaceIsTheOnlineAuthoringClosureAndTheReadFace() {
        Set<String> actual = ControlOperations.registry().exposedOn(Frontend.MCP).stream()
                .map(Operation::id)
                .collect(Collectors.toSet());

        assertThat(actual).isEqualTo(MCP_OPERATIONS);
    }

    /**
     * A draft may carry the same per-resource precondition the removal takes, and the schema has to say
     * so. This is not decoration: the draft object is {@code additionalProperties: false}, so a field the
     * schema does not declare is one a schema-checking caller is told never to send — the server would
     * accept it and no caller would ever offer it. It stays optional, because a draft without one is the
     * behaviour every existing caller already has.
     */
    @Test
    void anApplyDraftMayDeclareThePreconditionItIsEditingAgainst() {
        Map<?, ?> draft = applyDraftSchema();

        Map<?, ?> properties = (Map<?, ?>) draft.get("properties");
        assertThat(properties.keySet().stream().map(String::valueOf).toList())
                .contains("expectedContentHash");
        assertThat(draft.get("additionalProperties")).isEqualTo(false);
        List<?> required = (List<?>) draft.get("required");
        assertThat(required.stream().map(String::valueOf).toList())
                .as("a draft without a precondition keeps today's behaviour")
                // The list is pinned as non-empty by naming what does stay required: on an empty one
                // the absence below holds vacuously, so a schema that lost its required fields
                // altogether would read as proof that the precondition is optional.
                .contains("content")
                .doesNotContain("expectedContentHash");
    }

    private static Map<?, ?> applyDraftSchema() {
        Map<?, ?> request = ControlApiSchema.resolve(
                ControlOperations.registry().resolve("artifact.apply").schema().params());
        Map<?, ?> drafts = (Map<?, ?>) ((Map<?, ?>) request.get("properties")).get("drafts");
        return (Map<?, ?>) drafts.get("items");
    }

    @Test
    void everyMcpOperationHasResolvableRequestAndResultSchemaRefs() {
        Map<String, Object> document = ControlApiSchema.document();
        assertThat(document).containsEntry("$schema", "https://json-schema.org/draft/2020-12/schema");
        assertThat(document.get("$defs")).isInstanceOf(Map.class);
        Map<?, ?> definitions = (Map<?, ?>) document.get("$defs");

        for (Operation operation : ControlOperations.registry().exposedOn(Frontend.MCP)) {
            assertThat(operation.description()).as(operation.id() + " description").isNotBlank();
            assertThat(operation.schema()).as(operation.id()).isNotNull();
            assertThat(operation.schema().params()).as(operation.id() + " params").startsWith("#/$defs/");
            assertThat(operation.schema().result()).as(operation.id() + " result").startsWith("#/$defs/");
            assertThat(definitions.containsKey(
                    operation.schema().params().substring("#/$defs/".length()))).isTrue();
            assertThat(definitions.containsKey(
                    operation.schema().result().substring("#/$defs/".length()))).isTrue();
        }
    }

    @Test
    void runProgressHasItsOwnReadScopedRestContract() {
        var registry = ControlOperations.registry();
        var operation = registry.resolve("pipeline.run-progress");
        assertThat(operation.scope()).isEqualTo(Scope.READ);
        assertThat(operation.audited()).isFalse();
        assertThat(operation.exposure()).containsOnlyKeys(Frontend.REST);
        assertThat(registry.exposedOn(Frontend.CLI)).doesNotContain(operation);
        assertThat(registry.exposedOn(Frontend.MCP)).doesNotContain(operation);
        assertThat(operation.schema()).isNotEqualTo(registry.resolve("pipeline.status").schema());

        var params = ControlApiSchema.resolve(operation.schema().params());
        assertThat(params).containsEntry("required", List.of("id")).containsEntry("additionalProperties", false);
        var result = ControlApiSchema.resolve(operation.schema().result());
        assertThat(result).containsEntry("additionalProperties", false).containsEntry("required",
                List.of("availability", "runId", "version", "active", "milestones", "initialLoad", "failedStage", "awaitingMilestones"));
        Map<?, ?> fields = (Map<?, ?>) result.get("properties");
        assertThat(((Map<?, ?>) fields.get("availability")).get("enum")).isEqualTo(List.of("AVAILABLE", "UNAVAILABLE"));
        for (String field : List.of("active", "milestones")) {
            Map<?, ?> item = (Map<?, ?>) ((Map<?, ?>) fields.get(field)).get("items");
            assertThat(item.get("additionalProperties")).isEqualTo(false);
            assertThat(item.get("required")).isEqualTo(List.of("stage", field.equals("active") ? "since" : "reachedAt"));
        }
    }

    @Test
    void observabilityReadsPublishClosedTypedSchemas() {
        Map<?, ?> historyRequest = ControlApiSchema.resolve(
                ControlOperations.PIPELINE_METRICS_HISTORY.schema().params());
        assertThat(historyRequest.get("additionalProperties")).isEqualTo(false);
        assertThat(historyRequest.get("required")).isEqualTo(List.of("id", "from", "to"));
        Map<?, ?> requestProperties = (Map<?, ?>) historyRequest.get("properties");
        assertThat(requestProperties.keySet().stream().map(String::valueOf).toList())
                .containsExactlyInAnyOrder("id", "from", "to", "resolution", "limit", "table", "cursor");
        assertThat(((Map<?, ?>) requestProperties.get("limit")).get("maximum"))
                .isEqualTo(PipelineHistoryQuery.MAX_LIMIT);
        assertThat(((Map<?, ?>) requestProperties.get("table")).get("maxItems"))
                .isEqualTo(PipelineHistoryQuery.MAX_TABLES);

        Map<?, ?> historyResult = ControlApiSchema.resolve(
                ControlOperations.PIPELINE_METRICS_HISTORY.schema().result());
        assertThat(historyResult.get("additionalProperties")).isEqualTo(false);
        assertThat(((List<?>) historyResult.get("required")).stream().map(String::valueOf).toList())
                .contains("segments", "gaps", "unavailable", "nextCursor", "consistency");
        Map<?, ?> historyProperties = (Map<?, ?>) historyResult.get("properties");
        Map<?, ?> segments = (Map<?, ?>) historyProperties.get("segments");
        Map<?, ?> segment = (Map<?, ?>) segments.get("items");
        Map<?, ?> segmentProperties = (Map<?, ?>) segment.get("properties");
        Map<?, ?> startReason = (Map<?, ?>) segmentProperties.get("startReason");
        assertThat(((List<?>) startReason.get("enum")).stream().map(String::valueOf).toList())
                .containsExactly("WINDOW_START", "CONTINUATION", "COUNTER_RESET", "GAP");

        Map<?, ?> explainResult = ControlApiSchema.resolve(ControlOperations.PIPELINE_EXPLAIN.schema().result());
        assertThat(explainResult.get("additionalProperties")).isEqualTo(false);
        assertThat(((List<?>) explainResult.get("required")).stream().map(String::valueOf).toList())
                .contains("kind", "evidence", "cannotSay", "next", "freshness");
        Map<?, ?> evidence = (Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) explainResult.get("properties"))
                .get("evidence")).get("items");
        assertThat(((List<?>) evidence.get("required")).stream().map(String::valueOf).toList())
                .containsExactly("source", "field", "value");
    }

    /**
     * The delete tool's argument names are published the moment the tool is, and a remote model calls it
     * by those names alone. Both are required: an id with no precondition would let a caller discard a
     * version it never read, which is the one thing the conditional delete exists to prevent, and an
     * optional precondition is indistinguishable from none for a model that omits what it may omit.
     */
    @Test
    void artifactDeleteRequiresBothTheIdAndThePreconditionItWillBeCalledWith() {
        Map<?, ?> definitions = (Map<?, ?>) ControlApiSchema.document().get("$defs");
        Map<?, ?> request = (Map<?, ?>) definitions.get("ArtifactDeleteRequest");
        Map<?, ?> properties = (Map<?, ?>) request.get("properties");

        assertThat(properties.keySet().stream().map(String::valueOf).toList())
                .containsExactlyInAnyOrder("id", "expectedContentHash");
        assertThat(request.get("required")).isEqualTo(java.util.List.of("id", "expectedContentHash"));
        assertThat(request.get("additionalProperties"))
                .as("an unknown argument must be refused, not silently dropped")
                .isEqualTo(false);
    }

    @Test
    void resourceDeleteSchemasRequireOptimisticConcurrencyPreconditions() {
        Map<?, ?> sourceDelete = ControlApiSchema.resolve(ControlOperations.SOURCE_DELETE.schema().params());
        assertThat(sourceDelete.get("additionalProperties")).isEqualTo(false);
        assertThat(sourceDelete.get("required")).isEqualTo(List.of("id", "expectedContentHash"));
        Map<?, ?> sourceResult = ControlApiSchema.resolve(ControlOperations.SOURCE_DELETE.schema().result());
        assertThat(sourceResult.get("required")).isEqualTo(List.of("deleted", "id", "kind", "expectedContentHash"));

        Map<?, ?> pipelineDelete = ControlApiSchema.resolve(ControlOperations.PIPELINE_DELETE.schema().params());
        assertThat(pipelineDelete.get("additionalProperties")).isEqualTo(false);
        assertThat(pipelineDelete.get("required")).isEqualTo(List.of("id", "expectedContentHash"));
        Map<?, ?> pipelineDeleteProps = (Map<?, ?>) pipelineDelete.get("properties");
        assertThat(pipelineDeleteProps.keySet().stream().map(String::valueOf).toList())
                .containsExactlyInAnyOrder("id", "expectedContentHash", "expectedDraftRevision");
        Map<?, ?> pipelineResult = ControlApiSchema.resolve(ControlOperations.PIPELINE_DELETE.schema().result());
        assertThat(pipelineResult.get("required"))
                .isEqualTo(List.of("deleted", "id", "kind", "expectedContentHash", "draftDeleted"));

        Map<?, ?> draftDelete = ControlApiSchema.resolve(ControlOperations.PIPELINE_DRAFT_DELETE.schema().params());
        assertThat(draftDelete.get("additionalProperties")).isEqualTo(false);
        assertThat(draftDelete.get("required")).isEqualTo(List.of("pipelineId", "expectedRevision"));
        Map<?, ?> draftDeleteProps = (Map<?, ?>) draftDelete.get("properties");
        assertThat(((Map<?, ?>) draftDeleteProps.get("expectedRevision")).get("minimum")).isEqualTo(1);
        Map<?, ?> draftResult = ControlApiSchema.resolve(ControlOperations.PIPELINE_DRAFT_DELETE.schema().result());
        assertThat(draftResult.get("required"))
                .isEqualTo(List.of("deleted", "pipelineId", "kind", "expectedRevision"));
    }

    @Test
    void sourceDraftDescriptionMakesTheServerOwnTheLiveConnectorContract() {
        assertThat(ControlOperations.SOURCE_DRAFT.description())
                .contains("known connector", "live connector contract", "canonical YAML");
    }

    @Test
    void sourceDraftLeavesOnlyConnectorConfigOpenForTheLiveContract() {
        Map<?, ?> definitions = (Map<?, ?>) ControlApiSchema.document().get("$defs");
        Map<?, ?> request = (Map<?, ?>) definitions.get("SourceDraftRequest");
        Map<?, ?> properties = (Map<?, ?>) request.get("properties");
        Map<?, ?> config = (Map<?, ?>) properties.get("config");

        assertThat(request.get("additionalProperties")).isEqualTo(false);
        assertThat(request.get("required")).isEqualTo(java.util.List.of("id", "connector", "config"));
        assertThat(properties.keySet().stream().map(String::valueOf).toList()).containsExactlyInAnyOrder(
                "id", "metadata", "connector", "config", "mode", "tables",
                "options", "srs", "execution", "experimental", "clearSecrets");
        assertThat(config.get("type")).isEqualTo("object");
        assertThat(config.get("additionalProperties")).isEqualTo(true);
        assertThat(definitions.get("SourceDraftResult")).isEqualTo(Map.of(
                "type", "object",
                "properties", Map.of(
                        "yaml", Map.of("type", "string", "minLength", 1,
                                "description", "Canonical tapstate/v1 Source YAML"),
                        "pipelineInputHint", Map.of("type", "string", "minLength", 1,
                                "description", "Guidance for using a Source without a mode as a Pipeline input")),
                "additionalProperties", false,
                "required", java.util.List.of("yaml")));
    }

    /**
     * A Source request carries the execution block a Source draft binds - the batch its source reads in - with the
     * bounds the draft is held to, for creating a Source as for drafting one: a caller that checks its request
     * against this schema would otherwise be told never to send the field at all.
     */
    @Test
    void sourceRequestsDescribeTheExecutionBlockASourceDraftBinds() {
        Map<?, ?> definitions = (Map<?, ?>) ControlApiSchema.document().get("$defs");
        for (String stem : java.util.List.of("SourceCreateRequest", "SourceDraftRequest")) {
            Map<?, ?> execution = (Map<?, ?>) ((Map<?, ?>) ((Map<?, ?>) definitions.get(stem)).get("properties"))
                    .get("execution");
            assertThat(execution).as(stem).isNotNull();
            assertThat(execution.get("additionalProperties")).as(stem).isEqualTo(false);
            Map<?, ?> properties = (Map<?, ?>) execution.get("properties");
            Map<?, ?> parallelism = (Map<?, ?>) properties.get("parallelism");
            assertThat(parallelism.get("minimum")).as(stem).isEqualTo(1);
            assertThat(parallelism.get("maximum")).as(stem).isEqualTo(ExecutionSpec.MAX_PARALLELISM);
            Map<?, ?> batch = (Map<?, ?>) properties.get("batch");
            assertThat(batch.get("additionalProperties")).as(stem).isEqualTo(false);
            Map<?, ?> limits = (Map<?, ?>) batch.get("properties");
            assertThat(((Map<?, ?>) limits.get("maxRecords")).get("maximum")).as(stem)
                    .isEqualTo(BatchSpec.MAX_RECORDS_LIMIT);
            assertThat(((Map<?, ?>) limits.get("maxWait")).get("pattern")).as(stem)
                    .isEqualTo(BatchSpec.MAX_WAIT_PATTERN);
        }
    }

    @Test
    void sourceDraftSchemaConstrainsNestedFieldsButKeepsExtensionMapsOpen() {
        Map<?, ?> definitions = (Map<?, ?>) ControlApiSchema.document().get("$defs");
        Map<?, ?> request = (Map<?, ?>) definitions.get("SourceDraftRequest");
        Map<?, ?> properties = (Map<?, ?>) request.get("properties");

        Map<?, ?> metadata = (Map<?, ?>) properties.get("metadata");
        assertThat(metadata.get("additionalProperties")).isEqualTo(false);
        assertThat(((Map<?, ?>) metadata.get("properties")).keySet().stream().map(String::valueOf).toList())
                .containsExactlyInAnyOrder("labels", "description");

        Map<?, ?> table = (Map<?, ?>) ((Map<?, ?>) properties.get("tables")).get("items");
        assertThat(((Map<?, ?>) ((Map<?, ?>) table.get("properties")).get("type")).get("enum"))
                .isEqualTo(java.util.List.of("literal", "regex", "spec"));

        Map<?, ?> srs = (Map<?, ?>) properties.get("srs");
        assertThat(((Map<?, ?>) ((Map<?, ?>) srs.get("properties")).get("schemaEvolution")).get("enum"))
                .isEqualTo(java.util.List.of("track", "ignore"));
        assertThat(((Map<?, ?>) ((Map<?, ?>) srs.get("properties")).get("queryable")).get("type"))
                .isEqualTo("boolean");
        assertThat(((Map<?, ?>) properties.get("options")).get("additionalProperties"))
                .isEqualTo(true);
    }

    /**
     * The schema is where a caller picks the field it will match on, which makes it the one place the
     * choice can be priced before it is made. A name holding a dot is already described here, because
     * addressing it needs a spelling nobody guesses; what the description did not say is that reading on
     * it is the expensive spelling too. An index is written the same way a path is, so such a name cannot
     * have one, and every read matching on it walks the collection. That cost is invisible in the answer
     * - the rows are correct - so a caller told how to address the field and not what it costs will reach
     * for it exactly as readily as for an indexed one.
     */
    @Test
    void sourceUpdateSchemaAlignsWithWebFormAndRequiresOptimisticConcurrencyHash() {
        Map<?, ?> request = ControlApiSchema.resolve(ControlOperations.SOURCE_UPDATE.schema().params());
        assertThat(request.get("additionalProperties")).isEqualTo(false);
        assertThat(request.get("required")).isEqualTo(List.of("id", "expectedContentHash"));
        Map<?, ?> properties = (Map<?, ?>) request.get("properties");
        assertThat(properties.keySet().stream().map(String::valueOf).toList()).containsExactlyInAnyOrder(
                "id", "expectedContentHash", "metadata", "connector", "config", "mode", "tables",
                "options", "srs", "execution", "experimental", "clearSecrets");
        Map<?, ?> config = (Map<?, ?>) properties.get("config");
        assertThat(config.get("type")).isEqualTo("object");
        assertThat(config.get("additionalProperties")).isEqualTo(true);
        assertThat(ControlOperations.SOURCE_UPDATE.description())
                .contains("changing connector requires supplying config");
        assertThat(String.valueOf(((Map<?, ?>) properties.get("connector")).get("description")))
                .contains("Changing connector requires supplying config");
        assertThat(String.valueOf(config.get("description")))
                .contains("changing connector");
        assertThat(String.valueOf(properties.get("metadata")))
                .contains("omitted nested fields keep their current values");
    }

    @Test
    void pipelinePreviewDeclaresBoundedClosedRequestAndStructuredResultSchemas() {
        Map<?, ?> request = ControlApiSchema.resolve(ControlOperations.PIPELINE_PREVIEW.schema().params());
        assertThat(request.get("additionalProperties")).isEqualTo(false);
        assertThat(request.get("required")).isEqualTo(List.of("pipelineId"));
        Map<?, ?> requestProps = (Map<?, ?>) request.get("properties");
        assertThat(requestProps.keySet().stream().map(String::valueOf).toList())
                .containsExactlyInAnyOrder("pipelineId", "outputId", "rootLimit", "sampleId", "drafts", "draftModel");
        assertThat(((Map<?, ?>) requestProps.get("rootLimit")).get("minimum")).isEqualTo(1);
        assertThat(((Map<?, ?>) requestProps.get("rootLimit")).get("maximum"))
                .isEqualTo(PipelinePreviewService.MAX_ROOT_LIMIT);
        assertThat(((Map<?, ?>) requestProps.get("sampleId")).get("maxLength"))
                .isEqualTo(PipelinePreviewService.MAX_SAMPLE_ID_LENGTH);
        assertThat(((Map<?, ?>) requestProps.get("drafts")).get("maxItems"))
                .isEqualTo(PipelinePreviewService.MAX_DRAFTS);

        Map<?, ?> result = ControlApiSchema.resolve(ControlOperations.PIPELINE_PREVIEW.schema().result());
        assertThat(result.get("additionalProperties")).isEqualTo(false);
        assertThat(result.get("required")).isEqualTo(List.of("status", "pipelineId", "rowCount", "steps"));
        Map<?, ?> resultProps = (Map<?, ?>) result.get("properties");
        assertThat(resultProps.keySet().stream().map(String::valueOf).toList())
                .containsExactlyInAnyOrder("status", "runId", "pipelineId", "candidateHash", "outputId",
                        "outputKind", "rootLimit", "consistency", "rowCount", "sample", "result", "steps", "identities");
    }

    @Test
    void theFilterFieldSaysWhatMatchingOnANameHoldingADotCosts() {
        Map<?, ?> definitions = (Map<?, ?>) ControlApiSchema.document().get("$defs");
        Map<?, ?> request = (Map<?, ?>) definitions.get("DataBrowserFindRequest");
        Map<?, ?> filter = (Map<?, ?>) ((Map<?, ?>) request.get("properties")).get("filter");
        Map<?, ?> field = (Map<?, ?>) ((Map<?, ?>) filter.get("properties")).get("field");

        assertThat(String.valueOf(field.get("description")))
                .as("that matching on such a field reads the whole collection")
                .contains("every row")
                .as("and why, so it reads as a property of the name rather than of this one read")
                .contains("index");
    }
}
