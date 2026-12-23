package io.tapstate.e2e;

import io.tapstate.core.common.JsonReader;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.TableRename;
import io.tapstate.core.model.TransformBody;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Editor drafts are created, read back and published through the public API. */
class PipelineDraftAuthoringRoundTripIT {

    private static final String PIPELINE_ID = "editor_draft_round_trip";

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void aDagDraftKeepsItsModeMetadataAndGraphAcrossAnHttpRead(Tiers tier) {
        try (var storage = PreparedNativeStore.create("e2e", "e2e-password"); ServerHandle server = tier.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);

            Map<String, Object> graph = Map.of(
                    "nodes", java.util.List.of(Map.of(
                            "id", "source-orders",
                            "type", "source",
                            "sourceId", "orders-mysql",
                            "table", "orders",
                            "config", Map.of("connectorId", "orders-mysql"),
                            "metadata", Map.of("label", "Orders"))),
                    "edges", java.util.List.of(),
                    // JSON round-trips numeric values as doubles, so model the
                    // persisted viewport values the same way in this contract test.
                    "viewport", Map.of("x", 0.0, "y", 0.0, "zoom", 1.0));
            Map<String, Object> saved = control.createPipelineDraft(PIPELINE_ID, Map.of(
                    "pipelineId", PIPELINE_ID,
                    "mode", "dag",
                    "name", "Orders editor draft",
                    "description", "Persisted independently of compiled DSL",
                    "graph", graph));

            Map<String, Object> persistedGraph = new HashMap<>(graph);
            persistedGraph.put("sourceNodeConfigs", Map.of());
            assertThat(saved)
                    .containsEntry("pipelineId", PIPELINE_ID)
                    .containsEntry("mode", "dag")
                    .containsEntry("name", "Orders editor draft")
                    .containsEntry("description", "Persisted independently of compiled DSL")
                    .containsEntry("revision", 1L)
                    .containsEntry("graph", persistedGraph);

            Map<String, Object> status = control.pipelineStatus(PIPELINE_ID);
            assertThat(status).containsEntry("state", "NEW")
                    .containsEntry("displayState", "DRAFT")
                    .containsEntry("hasArtifact", false)
                    .doesNotContainKey("observedState");
        }
    }

    @Test
    void aWizardDraftPublishesAMarkerOnlyMap(@TempDir Path directory) throws Exception {
        String pipeline = "wizard_soft_delete";
        Path input = Files.createDirectory(directory.resolve("input"));
        Path output = Files.createDirectory(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve("orders.csv"), "id,name\n1,Ada\n");

        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input),
                    "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));

            var map = Map.of("id", "mark-deleted", "type", "map", "fields", Map.of(), "softDelete", "is_deleted");
            var stored = control.createPipelineDraft(pipeline, wizardDraft(pipeline, map));
            assertThat(((Map<?, ?>) stored.get("wizard")).get("transforms")).isEqualTo(List.of(map));

            String endpoint = "/api/pipelines/" + pipeline + "/draft";
            var preview = control.sourceResponse("POST", endpoint + ":preview", Map.of("revision", 1), null);
            assertThat(preview.statusCode()).as(preview.body()).isEqualTo(200);
            assertThat(preview.body()).contains("soft_delete: is_deleted");

            var published = control.sourceResponse("POST", endpoint + ":publish", Map.of("revision", 1), null);
            assertThat(published.statusCode()).as(published.body()).isEqualTo(200);
            assertThat(control.artifact(pipeline).orElseThrow().canonicalForm())
                    .contains("soft_delete: is_deleted");

            verifyMarkerUpdates(control, pipeline, endpoint);
        }
    }

    @Test
    void aDagDraftPreviewsAndPublishesTheConfiguredAggregateTargetTable(@TempDir Path directory)
            throws Exception {
        String pipeline = "aggregate_target_rename";
        Path input = Files.createDirectory(directory.resolve("input"));
        Path output = Files.createDirectory(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve("orders.csv"), "id,seq\n1,10\n2,20\n");

        try (var storage = PreparedNativeStore.create();
                var server = InProcessServer.startPrepared(storage, List.of("--spring.main.web-application-type=servlet"))) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input),
                    "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));

            var graph = Map.of(
                    "nodes", List.of(
                            Map.of("id", "source", "type", "source", "sourceId", "input", "table", "orders",
                                    "metadata", Map.of("sourceSrs", false)),
                            Map.of("id", "agg-node", "type", "aggregate",
                                    "config", Map.of("key", List.of("id"), "groupBy", Map.of("seq", "$seq"),
                                            "fields", Map.of("order_count", Map.of("count", true))),
                                    "metadata", Map.of("editorKind", "transform", "stepId", "orders_by_seq")),
                            Map.of("id", "target", "type", "target", "sourceId", "output", "table", "orders_summary",
                                    "config", Map.of("onFullLoad", "clear"))),
                    "edges", List.of(
                            Map.of("id", "source-aggregate", "source", "source", "target", "agg-node"),
                            Map.of("id", "aggregate-target", "source", "agg-node", "target", "target")),
                    "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
            control.createPipelineDraft(pipeline, Map.of("pipelineId", pipeline, "mode", "dag", "graph", graph));
            String endpoint = "/api/pipelines/" + pipeline + "/draft";
            var appendGraph = new Document(graph);
            var appendNodes = new java.util.ArrayList<Object>((List<?>) graph.get("nodes"));
            appendNodes.set(2, Map.of("id", "target", "type", "target", "sourceId", "output", "table", "orders_summary"));
            appendGraph.put("nodes", appendNodes);
            var append = Map.of("pipelineId", pipeline, "mode", "dag", "graph", appendGraph);
            var rebuild = Document.parse(control.sourceRequest("POST", endpoint + ":preview",
                    Map.of("revision", 1, "configurationCheck", true, "candidate", append), null, 200).body());
            assertThat(rebuild.getList("findings", Document.class)).singleElement().satisfies(finding -> {
                assertThat(finding).containsEntry("code", "TS0500012").containsEntry("behavior", "BLOCK");
                assertThat(finding.get("subject", Document.class)).containsEntry("nodeId", "agg-node")
                        .containsEntry("step", "orders_by_seq").containsEntry("path", "on_full_load")
                        .containsEntry("target", "target");
                assertThat(finding.getString("solution")).contains("on_full_load: clear");
            });

            var checked = Document.parse(control.sourceRequest("POST", endpoint + ":preview",
                    Map.of("revision", 1, "configurationCheck", true), null, 200).body());
            var refusal = Document.parse(control.sourceRequest("POST", endpoint + ":publish",
                    Map.of("revision", 1), null, 400).body());
            assertThat(checked.getList("findings", Document.class)).singleElement().satisfies(finding -> {
                assertThat(finding).containsEntry("code", "TS0350018").containsEntry("params", refusal.get("params"));
                assertThat(finding.get("subject", Document.class)).containsEntry("nodeId", "source")
                        .containsEntry("source", "input").containsEntry("operator", "aggregate");
            });
            assertThat(refusal.getString("code")).isEqualTo("TS0350018");
            assertThat(control.artifact(pipeline)).isEmpty();

            var repaired = new Document(graph);
            var shared = new java.util.ArrayList<Object>((List<?>) graph.get("nodes"));
            shared.set(0, Map.of("id", "source", "type", "source", "sourceId", "input", "table", "orders"));
            repaired.put("nodes", shared);
            control.sourceRequest("PUT", endpoint, Map.of("pipelineId", pipeline, "mode", "dag", "graph", repaired),
                    "\"1\"", 200);
            var preview = control.sourceRequest("POST", endpoint + ":preview", Map.of("revision", 2), null, 200);
            assertAggregateTarget((String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl"));
            control.sourceRequest("POST", endpoint + ":publish", Map.of("revision", 2), null, 200);
            assertAggregateTarget(control.artifact(pipeline).orElseThrow().canonicalForm());
        }
    }

    private static void assertAggregateTarget(String dsl) {
        var resource = (PipelineResource) new DslParser().parse(dsl);
        var serve = (ServeBlock.Inline) resource.serve();
        assertThat(TableRename.apply("orders_by_seq", serve.sync().getFirst().rename()))
                .isEqualTo("orders_summary");
    }

    private record MarkerUpdate(String entered, String stored, Map<String, Object> fields) { }

    private static void verifyMarkerUpdates(ControlPlane control, String pipeline, String endpoint) {
        int revision = 1;
        var cases = List.of(new MarkerUpdate("", null, Map.of()),
                new MarkerUpdate(" \t\u00A0", null, Map.of()),
                new MarkerUpdate("deleted row", "deleted row", Map.of("is_deleted", "$name")),
                new MarkerUpdate("is_deleted", "is_deleted", Map.of()));
        for (var example : cases) {
            var transform = Map.of("id", "mark-deleted", "type", "map", "fields", example.fields(),
                    "softDelete", example.entered());
            control.sourceRequest("PUT", endpoint, wizardDraft(pipeline, transform), "\"" + revision + "\"", 200);
            revision++;
            var reopened = control.pipelineDraft(pipeline).orElseThrow();
            var steps = (List<?>) ((Map<?, ?>) reopened.get("wizard")).get("transforms");
            var savedMap = (Map<?, ?>) steps.getFirst();
            assertThat(savedMap.get("softDelete")).isEqualTo(example.stored());
            assertThat(savedMap.get("fields")).isEqualTo(example.fields());

            var request = Map.of("revision", revision);
            var preview = control.sourceRequest("POST", endpoint + ":preview", request, null, 200);
            assertMarker((String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl"), example.stored());
            control.sourceRequest("POST", endpoint + ":publish", request, null, 200);
            assertMarker(control.artifact(pipeline).orElseThrow().canonicalForm(), example.stored());
        }

        var before = control.pipelineDraft(pipeline).orElseThrow();
        for (Object invalid : List.of(42, " is_deleted ", "is_deleted")) {
            var invalidMap = Map.of("id", "mark-deleted", "type", "map", "fields", Map.of("is_deleted", "$name"),
                    "softDelete", invalid);
            control.sourceRequest("PUT", endpoint, wizardDraft(pipeline, invalidMap), "\"" + revision + "\"", 400);
            assertThat(control.pipelineDraft(pipeline)).contains(before);
        }
    }

    private static void assertMarker(String dsl, String expected) {
        var resource = (PipelineResource) new DslParser().parse(dsl);
        List<Step> transforms = resource.transforms() == null ? List.of() : resource.transforms();
        var projections = transforms.stream().filter(Step.Inline.class::isInstance)
                .map(Step.Inline.class::cast).map(Step.Inline::body)
                .filter(TransformBody.MapProjection.class::isInstance).map(TransformBody.MapProjection.class::cast)
                .map(TransformBody.MapProjection::softDelete).toList();
        if (expected == null) {
            assertThat(projections).isEmpty();
        } else {
            assertThat(projections).containsExactly(expected);
        }
    }

    private static Map<String, Object> wizardDraft(String pipeline, Map<String, ?> map) {
        return Map.of("pipelineId", pipeline, "mode", "wizard",
                "wizard", Map.of("root", Map.of("id", "root", "sourceId", "input", "table", "orders",
                                "key", List.of("id"), "preTransforms", List.of()),
                        "related", List.of(), "transforms", List.of(map),
                        "output", Map.of("kind", "source", "config", Map.of("sourceId", "output", "table", "orders"))));
    }
}
