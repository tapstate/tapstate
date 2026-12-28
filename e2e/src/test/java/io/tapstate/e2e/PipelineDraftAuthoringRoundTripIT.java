package io.tapstate.e2e;

import io.tapstate.control.core.ControlError;
import io.tapstate.control.core.PipelineDraftError;
import io.tapstate.core.common.JsonReader;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.lifecycle.LifecycleVerb;
import io.tapstate.core.lifecycle.PipelineState;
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
    void rejectedRenameRulesKeepTheSavedDraftAndOmitRawValuesFromHttpErrors() {
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            String incompleteId = "incomplete_target";
            var incomplete = Map.<String, Object>of("pipelineId", incompleteId, "mode", "dag", "graph", Map.of(
                    "nodes", List.of(Map.of("id", "target", "type", "target", "sourceId", "output")),
                    "edges", List.of(), "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
            var stored = control.createPipelineDraft(incompleteId, incomplete);
            assertBlockedModel(control, incompleteId, null, "incomplete-draft-node");
            for (var example : Map.of(
                    "bad_case", Map.entry(Map.of("case", "private-case-value"), "rename.case has an unsupported value"),
                    "null_replace", Map.entry(java.util.Collections.singletonMap("replace", null), "rename.replace must be an object"),
                    "bad_replace", Map.entry(Map.of("replace", Map.of("from", "", "to", "ignored")), "rename.replace.from must be non-empty"),
                    "bad_field", Map.entry(Map.of("private-key", "ignored"), "rename contains an unsupported rule"))
                    .entrySet()) {
                String id = example.getKey();
                var target = Map.of("id", "target", "type", "target", "sourceId", "output",
                        "table", "orders", "config", Map.of("rename", example.getValue().getKey()));
                var draft = namingDraft(id, List.of("orders"), target);
                var saved = control.createPipelineDraft(id, draft);
                assertBlockedModel(control, id, null, ControlError.MALFORMED_REQUEST.code());
                // A candidate ignored in favor of the saved graph would yield incomplete-draft-node.
                var candidate = namingDraft(incompleteId, List.of("orders"), target);
                assertBlockedModel(control, incompleteId, candidate, ControlError.MALFORMED_REQUEST.code());
                assertBlockedModel(control, incompleteId, null, "incomplete-draft-node");
                assertThat(control.pipelineDraft(incompleteId)).contains(stored);
                assertThat(control.artifact(incompleteId)).isEmpty();
                for (String action : List.of("preview", "publish")) {
                    var response = control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:" + action,
                            Map.of("revision", 1), null, 400);
                    assertThat(response.body()).doesNotContain("private-", "ignored");
                    Map<Object, Object> error = new HashMap<>((Map<?, ?>) JsonReader.parse(response.body()));
                    assertThat(error).containsEntry("code", PipelineDraftError.INVALID.code())
                            .containsEntry("message", "Pipeline draft '" + id
                                    + "' cannot be compiled: invalid target rename: " + example.getValue().getValue() + ".")
                            .containsEntry("params", Map.of("id", id,
                                    "reason", "invalid target rename: " + example.getValue().getValue()));
                    assertThat(control.pipelineDraft(id)).contains(saved);
                    assertThat(control.artifact(id)).isEmpty();
                }
            }
        }
    }

    @Test
    void explicitFilterRequiresItsNamedTableEvenOutsideTheCanvasPattern(@TempDir Path directory) throws Exception {
        Path input = Files.createDirectories(directory.resolve("input"));
        Path output = Files.createDirectories(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve("orders.csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input, List.of("orders", "customers"), Map.of()),
                    "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            assertThat(control.connectionSchemaTables("input")).containsExactly("orders");
            String id = "explicit_filter";
            var keys = Map.of("live_customers", List.of("seq"));
            var target = Map.of("id", "target", "type", "target", "sourceId", "output", "table", "live_customers",
                    "config", Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", keys),
                    "metadata", Map.of("retainedTableNames", List.of(Map.of(
                            "sourceTable", "customers", "targetTable", "live_customers"))));
            var graph = Map.of("nodes", List.of(Map.of("id", "source", "type", "source", "sourceId", "input",
                            "table", "/ord.*/", "config", Map.of("tables", List.of("/ord.*/"))),
                    Map.of("id", "kept", "type", "filter", "config", Map.of("from", "customers", "expr", "after.id != ''")), target),
                    "edges", List.of(Map.of("id", "s-f", "source", "source", "target", "kept"),
                            Map.of("id", "f-t", "source", "kept", "target", "target")),
                    "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
            var candidate = Map.<String, Object>of("pipelineId", id, "mode", "dag", "graph", graph);
            var saved = control.createPipelineDraft(id, candidate);
            String url = "/api/pipelines/" + id + "/draft:";
            var savedPreview = control.sourceResponse("POST", url + "preview", Map.of("revision", 1), null);
            var pendingPreview = control.sourceResponse("POST", url + "preview", Map.of("revision", 1, "candidate", candidate), null);
            var refused = control.sourceResponse("POST", url + "publish", Map.of("revision", 1), null);
            String missing = io.tapstate.core.common.ActuationErrorDefinitions.SOURCE_TABLE_NOT_DISCOVERED.code();
            for (var result : List.of(savedPreview, pendingPreview)) {
                assertThat(result.statusCode()).as(result.body()).isEqualTo(400);
                var error = new HashMap<Object, Object>((Map<?, ?>) JsonReader.parse(result.body()));
                assertThat(error).containsEntry("code", PipelineDraftError.INVALID.code())
                        .containsEntry("params", Map.of("id", id, "reason", missing));
            }
            // Publication returns the original discovery error instead of a draft wrapper.
            assertThat(refused.statusCode()).as(refused.body()).isEqualTo(500);
            var failure = new HashMap<Object, Object>((Map<?, ?>) JsonReader.parse(refused.body()));
            assertThat(failure).containsEntry("code", missing)
                    .containsEntry("params", Map.of("source", "input", "table", "customers"));
            assertThat(failure.get("message").toString()).contains("input", "customers");
            assertThat(control.artifact(id)).isEmpty();
            assertThat(control.pipelineDraft(id)).contains(saved);
            FileEndpoints.replaceTable(input.resolve("customers.csv"), "id,seq\n1,2\n");
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            for (var request : List.of(Map.of("revision", 1), Map.of("revision", 1, "candidate", candidate))) {
                var preview = control.sourceRequest("POST", url + "preview", request, null, 200);
                var resolved = (PipelineResource) new DslParser().parse((String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl"));
                assertThat(((ServeBlock.Inline) resolved.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(keys);
            }
            control.sourceRequest("POST", url + "publish", Map.of("revision", 1), null, 200);
            var published = (PipelineResource) new DslParser().parse(control.artifact(id).orElseThrow().canonicalForm());
            assertThat(((ServeBlock.Inline) published.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(keys);
        }
    }

    @Test
    void publishingExplicitSelectorsKeepsOnlySelectedMatchKeys(@TempDir Path directory) throws Exception {
        Path input = Files.createDirectories(directory.resolve("input"));
        Path output = Files.createDirectories(directory.resolve("output"));
        List<String> names = List.of("old_orders", "old_items", "old_region.orders", "orders", "input.orders");
        for (String name : names) FileEndpoints.replaceTable(input.resolve(name + ".csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input, names, Map.of()),
                    "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            var fields = Map.of("live_old_orders", List.of("id"), "live_old_items", List.of("id"),
                    "special", List.of("id"), "live_orders", List.of("id"), "live_input.orders", List.of("id"));
            var retained = List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"),
                    Map.of("sourceTable", "old_items", "targetTable", "live_old_items"),
                    Map.of("sourceTable", "old_region.orders", "targetTable", "special"),
                    Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                    Map.of("sourceTable", "input.orders", "targetTable", "live_input.orders"));
            int index = 0;
            for (String from : List.of("/old_(orders|region[.]orders)/", "input.orders", "input.input.orders")) {
                String id = "selected_output_" + index++;
                var selections = from.startsWith("/") ? List.of("/old_.*/") : List.of("orders", "input.orders");
                var config = Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", fields,
                        "tableMappings", List.of(Map.of("sourceTable", "old_region.orders", "targetTable", "special")));
                var target = Map.of("id", "target", "type", "target", "sourceId", "output", "table", "unused",
                        "config", config, "metadata", Map.of("retainedTableNames", retained,
                                "retainedLiteralTables", List.of("old_region.orders")));
                var graph = Map.of("nodes", List.of(Map.of("id", "source", "type", "source", "sourceId", "input",
                                "table", selections.getFirst(), "config", Map.of("tables", selections.stream()
                                        .map(table -> Map.of("table", table)).toList())),
                        Map.of("id", "kept", "type", "filter", "config", Map.of("from", from, "expr", "after.id != ''")), target),
                        "edges", List.of(Map.of("id", "s-f", "source", "source", "target", "kept"),
                                Map.of("id", "f-t", "source", "kept", "target", "target")),
                        "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
                var draft = control.createPipelineDraft(id, Map.of("pipelineId", id, "mode", "dag", "graph", graph));
                var expected = from.startsWith("/") ? Map.of("live_old_orders", List.of("id"), "special", List.of("id"))
                        : Map.of(from.equals("input.orders") ? "live_orders" : "live_input.orders", List.of("id"));
                var preview = control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:preview",
                        Map.of("revision", 1), null, 200);
                var previewed = (PipelineResource) new DslParser().parse((String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl"));
                assertThat(((ServeBlock.Inline) previewed.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(expected);
                control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:publish", Map.of("revision", 1), null, 200);
                var published = (PipelineResource) new DslParser().parse(control.artifact(id).orElseThrow().canonicalForm());
                assertThat(((ServeBlock.Inline) published.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(expected);
                var savedGraph = (Map<?, ?>) control.pipelineDraft(id).orElseThrow().get("graph");
                assertThat(((Map<?, ?>) ((List<?>) savedGraph.get("nodes")).getLast()).get("config")).isEqualTo(config);
                assertThat(draft.get("revision")).isEqualTo(1L);
            }
        }
    }

    @Test
    void rejectedFromSelectorsKeepTheDraftAndUseSafeDiagnosticsAtEveryHttpEntry() {
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            String id = "invalid_from_selector";
            var malformed = selectorDraft(id, "/[private-value/");
            var saved = control.createPipelineDraft(id, malformed);
            assertBlockedModel(control, id, null, ControlError.MALFORMED_REQUEST.code());
            String incompleteId = "selector_candidate_host";
            var incomplete = Map.<String, Object>of("pipelineId", incompleteId, "mode", "dag", "graph", Map.of(
                    "nodes", List.of(Map.of("id", "target", "type", "target", "sourceId", "output")),
                    "edges", List.of(), "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
            var original = control.createPipelineDraft(incompleteId, incomplete);
            assertBlockedModel(control, incompleteId, selectorDraft(incompleteId, "/[private-value/"),
                    ControlError.MALFORMED_REQUEST.code());
            assertBlockedModel(control, incompleteId, null, "incomplete-draft-node");
            for (String action : List.of("preview", "publish")) {
                var response = control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:" + action,
                        Map.of("revision", 1), null, 400);
                assertThat(response.body()).doesNotContain("private-", "Unclosed", "PatternSyntaxException");
                var error = new HashMap<Object, Object>((Map<?, ?>) JsonReader.parse(response.body()));
                assertThat(error).containsEntry("code", PipelineDraftError.INVALID.code())
                        .containsEntry("params", Map.of("id", id, "reason", "transforms.from contains an invalid regex"));
                assertThat(control.pipelineDraft(id)).contains(saved);
                assertThat(control.pipelineDraft(incompleteId)).contains(original);
                assertThat(control.artifact(id)).isEmpty();
                assertThat(control.artifact(incompleteId)).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void uncoveredAssemblyInputsKeepTheDraftAndOmitTheSubmittedReference(boolean retained,
            @TempDir Path directory) throws Exception {
        Path input = Files.createDirectories(directory.resolve("input"));
        Path crm = Files.createDirectories(directory.resolve("crm"));
        Path output = Files.createDirectories(directory.resolve("output"));
        var tables = List.of("old_orders", "private-orders");
        for (String name : tables) FileEndpoints.replaceTable(input.resolve(name + ".csv"), "id,seq\n1,1\n");
        FileEndpoints.replaceTable(crm.resolve("customers.csv"), "id,seq\n1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            // Discovery knows the table. Only the draft's source selection excludes it.
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID, Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input, tables, Map.of()),
                    "crm.tap.yml", Workspaces.cdcSourceYaml("crm", crm, List.of("customers"), Map.of()),
                    "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            control.discoverSchema("crm", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", crm.toString()));
            String host = "unresolved_candidate";
            var incomplete = Map.<String, Object>of("pipelineId", host, "mode", "dag", "graph", Map.of(
                    "nodes", List.of(Map.of("id", "target", "type", "target", "sourceId", "output")),
                    "edges", List.of(), "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
            var original = control.createPipelineDraft(host, incomplete);
            for (String type : List.of("join", "nest")) {
                String id = "unresolved_" + type;
                var saved = control.createPipelineDraft(id, uncoveredDraft(id, type, retained));
                for (String action : List.of("preview", "publish")) {
                    var response = control.sourceRequest("POST", "/api/pipelines/" + id + "/draft:" + action,
                            Map.of("revision", 1), null, 400);
                    assertThat(response.body()).doesNotContain("private-", "Literal[");
                    var error = new HashMap<Object, Object>((Map<?, ?>) JsonReader.parse(response.body()));
                    String reason = "transforms.from does not resolve to a declared assembly input";
                    assertThat(error).containsEntry("code", PipelineDraftError.INVALID.code())
                            .containsEntry("message", "Pipeline draft '" + id + "' cannot be compiled: " + reason + ".")
                            .containsEntry("params", Map.of("id", id, "reason", reason));
                    assertThat(control.pipelineDraft(id)).contains(saved);
                    assertThat(control.artifact(id)).isEmpty();
                }
                assertBlockedModel(control, id, null, ControlError.MALFORMED_REQUEST.code());
                assertBlockedModel(control, host, uncoveredDraft(host, type, retained), ControlError.MALFORMED_REQUEST.code());
                assertThat(control.pipelineDraft(host)).contains(original);
                assertThat(control.artifact(host)).isEmpty();
            }
        }
    }

    private static Map<String, Object> uncoveredDraft(String id, String type, boolean retained) {
        var nodes = new java.util.ArrayList<Map<String, Object>>();
        var edges = new java.util.ArrayList<Map<String, String>>();
        nodes.add(Map.of("id", "source", "type", "source", "sourceId", "input", "table", "/old_.*/"));
        edges.add(Map.of("id", "source-assembly", "source", "source", "target", "assembled"));
        Map<String, Object> body;
        if (type.equals("join")) {
            nodes.add(Map.of("id", "dimension", "type", "source", "sourceId", "crm", "table", "customers"));
            edges.add(Map.of("id", "dimension-assembly", "source", "dimension", "target", "assembled"));
            body = Map.of("from", Map.of("o", "input.private-orders", "c", "crm.customers"),
                    "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id");
        } else {
            body = Map.of("from", Map.of("o", "input.private-orders"),
                    "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()));
        }
        nodes.add(Map.of("id", "assembled", "type", type, "config", body));
        var target = new HashMap<String, Object>();
        target.putAll(Map.of("id", "target", "type", "target", "sourceId", "output", "table", "live_old_orders"));
        var config = new HashMap<String, Object>();
        config.put("rename", Map.of("prefix", "live_"));
        target.put("config", config);
        if (retained) {
            config.put("matchFieldsByTable", Map.of("live_old_orders", List.of("id")));
            target.put("metadata", Map.of("retainedTableNames", List.of(
                    Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"))));
        }
        nodes.add(target);
        edges.add(Map.of("id", "assembly-target", "source", "assembled", "target", "target"));
        return Map.of("pipelineId", id, "mode", "dag", "graph", Map.of("nodes", nodes, "edges", edges,
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
    }

    private static Map<String, Object> selectorDraft(String pipeline, String from) {
        return Map.of("pipelineId", pipeline, "mode", "dag", "graph", Map.of("nodes", List.of(
                Map.of("id", "source", "type", "source", "sourceId", "input", "table", "orders"),
                Map.of("id", "kept", "type", "filter", "config", Map.of("from", from, "expr", "after.id > 0")),
                Map.of("id", "target", "type", "target", "sourceId", "output", "table", "live_orders",
                        "config", Map.of("rename", Map.of("prefix", "live_"),
                                "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                        "metadata", Map.of("retainedTableNames", List.of(
                                Map.of("sourceTable", "orders", "targetTable", "live_orders"))))),
                "edges", List.of(Map.of("id", "s-f", "source", "source", "target", "kept"),
                        Map.of("id", "f-t", "source", "kept", "target", "target")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
    }

    private static void assertBlockedModel(ControlPlane control, String id, Map<String, Object> candidate, String reason) {
        String url = "/api/pipelines/" + id + "/draft:node-models";
        var request = new HashMap<String, Object>();
        request.put("revision", 1);
        request.put("nodeIds", List.of("target"));
        if (candidate != null) request.put("candidate", candidate);
        var output = new HashMap<Object, Object>();
        Await.until("draft target model classification", () -> {
            var response = control.sourceRequest("POST", url, request, null, 200);
            assertThat(response.body()).doesNotContain("private-", "ignored");
            var rows = (List<?>) ((Map<?, ?>) JsonReader.parse(response.body())).get("outputs");
            assertThat(rows).hasSize(1);
            output.clear();
            output.putAll((Map<?, ?>) rows.getFirst());
            return !List.of("QUEUED", "DERIVING").contains(output.get("phase"));
        }, output::toString);
        assertThat(output).containsEntry("nodeId", "target").containsEntry("phase", "BLOCKED")
                .containsEntry("diagnostic", reason);
        assertThat(output.get("model")).isNull();
        assertThat(output.get("modelId")).isNull();
        assertThat(output.get("table")).isNull();
        assertThat(output.get("stream")).isNull();
    }

    @Test
    void publishingANewNestRootLeavesDetachedMatchKeysInTheDraft(@TempDir Path directory) throws Exception {
        String pipeline = "renamed_nest";
        Path input = Files.createDirectories(directory.resolve("input"));
        Path output = Files.createDirectories(directory.resolve("output"));
        FileEndpoints.replaceTable(input.resolve("customers.csv"), "id,seq\n1,1\n");
        FileEndpoints.replaceTable(input.resolve("orders.csv"), "id,customer_id,seq\n2,1,1\n");
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input,
                    List.of("customers", "orders"), Map.of()), "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));
            var target = Map.of("id", "target", "type", "target", "sourceId", "output", "table", "live_customers",
                    "config", Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_orders", List.of("id"))),
                    "metadata", Map.of("retainedTableNames", List.of(Map.of(
                            "sourceTable", "orders", "targetTable", "live_orders"))));
            var nest = Map.of("id", "assembled", "type", "nest", "config", Map.of(
                    "from", Map.of("c", "input.customers", "o", "input.orders"),
                    "root", Map.of("from", "c", "key", List.of("id"), "embed", List.of(Map.of(
                            "from", "o", "as", "array", "path", "orders", "on", Map.of("id", "customer_id"),
                            "key", List.of("id"))))));
            var graph = Map.of("nodes", List.of(
                            Map.of("id", "customers", "type", "source", "sourceId", "input", "table", "customers"),
                            Map.of("id", "orders", "type", "source", "sourceId", "input", "table", "orders"), nest, target),
                    "edges", List.of(Map.of("id", "c-in", "source", "customers", "target", "assembled"),
                            Map.of("id", "o-in", "source", "orders", "target", "assembled"),
                            Map.of("id", "out", "source", "assembled", "target", "target")),
                    "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
            control.createPipelineDraft(pipeline, Map.of("pipelineId", pipeline, "mode", "dag", "graph", graph));
            var result = control.sourceResponse("POST", "/api/pipelines/" + pipeline + "/draft:publish",
                    Map.of("revision", 1), null);
            assertThat(result.statusCode()).as(result.body()).isEqualTo(200);
            var published = (PipelineResource) new DslParser().parse(control.artifact(pipeline).orElseThrow().canonicalForm());
            var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
            assertThat(TableRename.apply("customers", sync.rename())).isEqualTo("live_customers");
            assertThat(sync.matchFieldsByTable()).isNullOrEmpty();
            var saved = (Map<?, ?>) control.pipelineDraft(pipeline).orElseThrow().get("graph");
            var persisted = (Map<?, ?>) ((List<?>) saved.get("nodes")).getLast();
            assertThat(persisted.get("metadata")).isEqualTo(target.get("metadata"));
            assertThat(persisted.get("config")).isEqualTo(target.get("config"));
        }
    }

    @Test
    void aDraftAppliesTableNamingRulesToNewSelectionsAndKeepsExplicitNames(@TempDir Path directory)
            throws Exception {
        String pipeline = "naming_rules";
        Path input = Files.createDirectory(directory.resolve("input"));
        Path output = Files.createDirectory(directory.resolve("output"));
        List<String> tables = List.of("old_orders", "old_items", "old_returns");
        for (int i = 0; i < tables.size(); i++) {
            FileEndpoints.replaceTable(input.resolve(tables.get(i) + ".csv"), "id,seq\n1," + (i + 1) + "\n");
        }
        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            var control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of("input.tap.yml", Workspaces.cdcSourceYaml("input", input, tables, Map.of()),
                    "output.tap.yml", Workspaces.targetYaml("output", output)));
            control.discoverSchema("input", E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));

            String blank = "blank_output";
            var invalid = Map.of("id", "target", "type", "target", "sourceId", "output", "table", "old_orders",
                    "config", Map.of("rename", Map.of("replace", Map.of("from", "old_orders", "to", ""))));
            var original = control.createPipelineDraft(blank, namingDraft(blank, List.of("old_orders"), invalid));
            for (String action : List.of("preview", "publish")) {
                var response = control.sourceRequest("POST", "/api/pipelines/" + blank + "/draft:" + action,
                        Map.of("revision", 1), null, 400);
                var error = new HashMap<Object, Object>((Map<?, ?>) JsonReader.parse(response.body()));
                String reason = io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code()
                        + " at serve.sync[0].rename (expected a non-blank target table name)";
                if (action.equals("preview")) {
                    assertThat(error).containsEntry("code", PipelineDraftError.INVALID.code())
                            .containsEntry("message", "Pipeline draft '" + blank + "' cannot be compiled: " + reason + ".")
                            .containsEntry("params", Map.of("id", blank, "reason", reason));
                } else {
                    // Publication reports the underlying workspace diagnostic directly.
                    assertThat(error).containsEntry("code", io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code())
                            .containsEntry("params", Map.of("value", "old_orders", "path", "serve.sync[0].rename",
                                    "expected", "a non-blank target table name"));
                    assertThat(error.get("message").toString()).contains("expected a non-blank target table name");
                }
                assertThat(control.pipelineDraft(blank)).contains(original);
                assertThat(control.artifact(blank)).isEmpty();
            }

            var rules = Map.of("replace", Map.of("from", "old_", "to", ""), "case", "upper",
                    "prefix", "live_", "suffix", "_v1");
            var config = Map.of("rename", rules, "tableMappings",
                    List.of(Map.of("sourceTable", "old_items", "targetTable", "custom_lines")));
            var target = Map.of("id", "target", "type", "target", "sourceId", "output",
                    "table", "live_ORDERS_v1", "config", config);
            var saved = control.createPipelineDraft(pipeline, namingDraft(pipeline, tables.subList(0, 2), target));
            var savedNodes = (List<?>) ((Map<?, ?>) saved.get("graph")).get("nodes");
            Map<Object, Object> persisted = new HashMap<>((Map<?, ?>) savedNodes.getLast());
            assertThat(persisted).containsEntry("config", config);

            String endpoint = "/api/pipelines/" + pipeline + "/draft";
            control.sourceRequest("PUT", endpoint, namingDraft(pipeline, tables, persisted), "\"1\"", 200);
            var preview = control.sourceRequest("POST", endpoint + ":preview", Map.of("revision", 2), null, 200);
            var dsl = (String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl");
            assertThat(dsl).contains("replace:", "custom_lines").doesNotContain("live_RETURNS_v1");
            control.sourceRequest("POST", endpoint + ":publish", Map.of("revision", 2), null, 200);
            var published = (PipelineResource) new DslParser().parse(control.artifact(pipeline).orElseThrow().canonicalForm());
            var rename = ((ServeBlock.Inline) published.serve()).sync().getFirst().rename();
            assertThat(rename.map()).containsExactlyEntriesOf(Map.of("old_items", "custom_lines"));
            assertThat(TableRename.apply("old_returns", rename)).isEqualTo("live_RETURNS_v1");

            control.lifecycle(pipeline, LifecycleVerb.START);
            var landed = List.of("live_ORDERS_v1", "custom_lines", "live_RETURNS_v1");
            Await.until("all three named tables contain data", () -> landed.stream().allMatch(table -> {
                Path file = output.resolve(table + ".csv");
                try {
                    return Files.exists(file) && Files.readAllLines(file).size() >= 2;
                } catch (java.io.IOException error) {
                    throw new java.io.UncheckedIOException(error);
                }
            }), () -> String.valueOf(control.pipelineStatus(pipeline)));
            control.stop(pipeline, false);
            Await.until("naming pipeline stopped before server shutdown",
                    () -> control.state(pipeline).filter(PipelineState.STOPPED::equals).isPresent(),
                    () -> String.valueOf(control.pipelineStatus(pipeline)));
            for (int i = 0; i < landed.size(); i++) {
                assertThat(Files.readAllLines(output.resolve(landed.get(i) + ".csv")))
                        .containsExactly("id,seq", "1," + (i + 1));
            }

            var editedRules = new HashMap<String, Object>(rules);
            editedRules.put("prefix", "next_");
            var editedConfig = Map.of("rename", editedRules, "tableMappings", config.get("tableMappings"));
            persisted.put("config", editedConfig);
            persisted.put("table", "next_ORDERS_v1");
            var current = control.pipelineDraft(pipeline).orElseThrow();
            long revision = ((Number) current.get("revision")).longValue();
            control.sourceRequest("PUT", endpoint, namingDraft(pipeline, tables, persisted), "\"" + revision + "\"", 200);
            var edited = control.pipelineDraft(pipeline).orElseThrow();
            var editedNodes = (List<?>) ((Map<?, ?>) edited.get("graph")).get("nodes");
            assertThat(((Map<?, ?>) editedNodes.getLast()).get("config")).isEqualTo(editedConfig);
            var request = Map.of("revision", revision + 1);
            var updatedPreview = control.sourceRequest("POST", endpoint + ":preview", request, null, 200);
            assertThat((String) ((Map<?, ?>) JsonReader.parse(updatedPreview.body())).get("dsl"))
                    .contains("next_", "custom_lines").doesNotContain("live_", "next_RETURNS_v1");
            control.sourceRequest("POST", endpoint + ":publish", request, null, 200);
            var updated = (PipelineResource) new DslParser().parse(control.artifact(pipeline).orElseThrow().canonicalForm());
            var updatedNames = ((ServeBlock.Inline) updated.serve()).sync().getFirst().rename();
            assertThat(updatedNames.map()).containsExactlyEntriesOf(Map.of("old_items", "custom_lines"));
            assertThat(tables.stream().map(name -> TableRename.apply(name, updatedNames)))
                    .containsExactly("next_ORDERS_v1", "custom_lines", "next_RETURNS_v1");
        }
    }

    private static Map<String, Object> namingDraft(String pipeline, List<String> tables, Map<?, ?> target) {
        var source = Map.of("id", "source", "type", "source", "sourceId", "input", "table", tables.getFirst(),
                "config", Map.of("tables", tables.stream().map(table -> Map.of("table", table)).toList()));
        return Map.of("pipelineId", pipeline, "mode", "dag", "graph", Map.of(
                "nodes", List.of(source, target),
                "edges", List.of(Map.of("id", "copy", "source", "source", "target", "target")),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1)));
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
