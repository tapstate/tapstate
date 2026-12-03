package io.tapstate.e2e;

import io.tapstate.testsupport.DockerGate;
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
            var stored = control.createPipelineDraft(pipeline, Map.of("pipelineId", pipeline, "mode", "wizard",
                    "wizard", Map.of("root", Map.of("id", "root", "sourceId", "input", "table", "orders",
                                    "key", List.of("id"), "preTransforms", List.of()),
                            "related", List.of(), "transforms", List.of(map),
                            "output", Map.of("kind", "source", "config", Map.of("sourceId", "output", "table", "orders")))));
            assertThat(((Map<?, ?>) stored.get("wizard")).get("transforms")).isEqualTo(List.of(map));

            String endpoint = "/api/pipelines/" + pipeline + "/draft";
            var preview = control.sourceResponse("POST", endpoint + ":preview", Map.of("revision", 1), null);
            assertThat(preview.statusCode()).as(preview.body()).isEqualTo(200);
            assertThat(preview.body()).contains("soft_delete: is_deleted");

            var published = control.sourceResponse("POST", endpoint + ":publish", Map.of("revision", 1), null);
            assertThat(published.statusCode()).as(published.body()).isEqualTo(200);
            assertThat(control.artifact(pipeline).orElseThrow().canonicalForm())
                    .contains("soft_delete: is_deleted");
        }
    }
}
