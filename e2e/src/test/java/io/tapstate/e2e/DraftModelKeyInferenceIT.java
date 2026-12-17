package io.tapstate.e2e;

import io.tapstate.core.common.JsonReader;
import io.tapstate.testsupport.DockerGate;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Draft node-model HTTP responses carry derived field provenance, candidate keys, and unavailable-key reasons. */
class DraftModelKeyInferenceIT {

    private static final String PIPELINE_ID = "draft_key_inference";
    private static final String INPUT_SOURCE = "input";
    private static final String OUTPUT_SOURCE = "output";
    private static final String ORDERS_TABLE = "orders";
    private static final String ITEMS_TABLE = "items";
    private static final String TARGET_NODE = "target";
    private static final String ID_FIELD = "id";
    private static final String ORDER_NO = "order_no";
    private static final String SOURCE_KEY = "source";
    private static final String TABLE_KEY = "table";
    private static final String FIELDS_KEY = "fields";
    private static final String SOURCE_FIELD_KEY = "sourceField";
    private static final String TYPE_KEY = "type";
    private static final String CANDIDATE_KEYS = "candidateKeys";
    private static final String UNAVAILABLE_KEYS = "unavailableKeys";
    private static final String FIELD_EVIDENCE = "fieldEvidence";
    private static final String SOURCE_IDENTITY = "sourceIdentity";
    private static final String ORIGIN_KEY = "origin";
    private static final String NULLABILITY_KEY = "nullability";
    private static final String PRESENCE_KEY = "presence";
    private static final String FIELD_KEY = "field";
    private static final String SOURCE_ID_KEY = "sourceId";
    private static final String PROJECT_NODE = "project";
    private static final String NESTED_NODE = "nested";

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void draftNodeModelsTraceRenamedDroppedAndNestedSourceKeysOverHttp(@TempDir Path directory) throws Exception {
        Path input = Files.createDirectory(directory.resolve(INPUT_SOURCE));
        Path output = Files.createDirectory(directory.resolve(OUTPUT_SOURCE));
        FileEndpoints.replaceTable(input.resolve("orders.csv"), "id,customer,amount\n1,Ada,12\n");
        FileEndpoints.replaceTable(input.resolve("items.csv"), "id,order_id,sku\n10,1,book\n");

        try (var storage = PreparedNativeStore.create(); var server = InProcessServer.startPrepared(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            control.apply(Map.of(
                    "input.tap.yml", Workspaces.cdcSourceYaml(
                            INPUT_SOURCE, input, List.of(ORDERS_TABLE, ITEMS_TABLE), Map.of()),
                    "output.tap.yml", Workspaces.targetYaml(OUTPUT_SOURCE, output)));
            control.discoverSchema(INPUT_SOURCE, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", input.toString()));

            Map<String, Object> renamedGraph = mapGraph(Map.of(ORDER_NO, Map.of(SOURCE_FIELD_KEY, ID_FIELD)));
            control.createPipelineDraft(PIPELINE_ID, dagDraft(renamedGraph));

            String endpoint = "/api/pipelines/" + PIPELINE_ID + "/draft:node-models";
            verifyRenamedKey(queryTargetModel(control, endpoint, renamedGraph));
            verifyDroppedKey(queryTargetModel(control, endpoint,
                    mapGraph(Map.of(ID_FIELD, false, "buyer", Map.of(SOURCE_FIELD_KEY, "customer")))));
            verifyNestedRootKey(queryTargetModel(control, endpoint, nestGraph()));
        }
    }

    private static void verifyRenamedKey(Map<?, ?> model) {
        List<?> candidates = (List<?>) model.get(CANDIDATE_KEYS);
        assertThat(candidates).hasSize(1);
        Map<?, ?> key = (Map<?, ?>) candidates.getFirst();
        assertThat(key.get(SOURCE_KEY)).isEqualTo(INPUT_SOURCE);
        assertThat(key.get(TABLE_KEY)).isEqualTo(ORDERS_TABLE);
        assertThat(key.get("outputNames")).isEqualTo(List.of(List.of(ORDER_NO)));
        assertThat(key.get("unavailable")).isNull();
        Map<?, ?> identity = (Map<?, ?>) key.get(SOURCE_IDENTITY);
        assertThat(identity.get("kind")).isEqualTo("PRIMARY_KEY");
        assertThat(identity.get(FIELDS_KEY)).isEqualTo(List.of(ID_FIELD));
        assertThat((List<?>) model.get(UNAVAILABLE_KEYS)).isEmpty();

        Map<?, ?> evidence = (Map<?, ?>) ((Map<?, ?>) model.get(FIELD_EVIDENCE)).get(ORDER_NO);
        assertThat(evidence.get(ORIGIN_KEY))
                .isEqualTo(Map.of(SOURCE_KEY, INPUT_SOURCE, TABLE_KEY, ORDERS_TABLE, FIELD_KEY, ID_FIELD));
        assertThat(evidence.get(NULLABILITY_KEY)).isEqualTo("NON_NULL");
        assertThat(evidence.get(PRESENCE_KEY)).isEqualTo("REQUIRED");
    }

    private static void verifyDroppedKey(Map<?, ?> model) {
        assertThat((List<?>) model.get(CANDIDATE_KEYS)).isEmpty();
        List<?> unavailableKeys = (List<?>) model.get(UNAVAILABLE_KEYS);
        assertThat(unavailableKeys).hasSize(1);
        Map<?, ?> dropped = (Map<?, ?>) unavailableKeys.getFirst();
        assertThat(dropped.get(SOURCE_KEY)).isEqualTo(INPUT_SOURCE);
        assertThat(dropped.get(TABLE_KEY)).isEqualTo(ORDERS_TABLE);
        assertThat(dropped.get("unavailable")).isEqualTo("INCOMPLETE_COMPONENTS");
        assertThat(((Map<?, ?>) dropped.get(SOURCE_IDENTITY)).get(FIELDS_KEY)).isEqualTo(List.of(ID_FIELD));

        Map<?, ?> buyer = (Map<?, ?>) ((Map<?, ?>) model.get(FIELD_EVIDENCE)).get("buyer");
        assertThat(buyer.get(ORIGIN_KEY))
                .isEqualTo(Map.of(SOURCE_KEY, INPUT_SOURCE, TABLE_KEY, ORDERS_TABLE, FIELD_KEY, "customer"));
    }

    private static void verifyNestedRootKey(Map<?, ?> model) {
        List<?> candidates = (List<?>) model.get(CANDIDATE_KEYS);
        assertThat(candidates).hasSize(1);
        Map<?, ?> key = (Map<?, ?>) candidates.getFirst();
        assertThat(key.get(SOURCE_KEY)).isEqualTo(INPUT_SOURCE);
        assertThat(key.get(TABLE_KEY)).isEqualTo(ORDERS_TABLE);
        assertThat(key.get("outputNames")).isEqualTo(List.of(List.of(ID_FIELD)));
        assertThat((List<?>) model.get(UNAVAILABLE_KEYS)).isEmpty();

        Map<?, ?> fields = (Map<?, ?>) model.get(FIELD_EVIDENCE);
        Map<?, ?> idEvidence = (Map<?, ?>) fields.get(ID_FIELD);
        assertThat(idEvidence.get(ORIGIN_KEY))
                .isEqualTo(Map.of(SOURCE_KEY, INPUT_SOURCE, TABLE_KEY, ORDERS_TABLE, FIELD_KEY, ID_FIELD));
        assertThat(idEvidence.get(NULLABILITY_KEY)).isEqualTo("NON_NULL");
        Map<?, ?> itemsEvidence = (Map<?, ?>) fields.get(ITEMS_TABLE);
        assertThat(itemsEvidence.get(TYPE_KEY)).isEqualTo("ARRAY");
    }

    private static Map<?, ?> queryTargetModel(ControlPlane control, String endpoint, Map<String, Object> graph) {
        var response = control.sourceRequest("POST", endpoint, Map.of(
                "revision", 1,
                "nodeIds", List.of(TARGET_NODE),
                "candidate", dagDraft(graph)), null, 200);
        Map<?, ?> body = (Map<?, ?>) JsonReader.parse(response.body());
        List<?> outputs = (List<?>) body.get("outputs");
        assertThat(outputs).hasSize(1);
        Map<?, ?> row = (Map<?, ?>) outputs.getFirst();
        assertThat(row.get("nodeId")).isEqualTo(TARGET_NODE);
        assertThat(row.get("diagnostic")).isNull();
        assertThat(row.get("modelId")).isNotNull();
        return (Map<?, ?>) row.get("model");
    }

    private static Map<String, Object> dagDraft(Map<String, Object> graph) {
        return Map.of("pipelineId", PIPELINE_ID, "mode", "dag", "graph", graph);
    }

    private static Map<String, Object> mapGraph(Map<String, Object> fields) {
        return Map.of(
                "nodes", List.of(
                        Map.of(ID_FIELD, "orders-src", TYPE_KEY, SOURCE_KEY, SOURCE_ID_KEY, INPUT_SOURCE,
                                TABLE_KEY, ORDERS_TABLE),
                        Map.of(ID_FIELD, PROJECT_NODE, TYPE_KEY, "map", "config", Map.of(FIELDS_KEY, fields)),
                        Map.of(ID_FIELD, TARGET_NODE, TYPE_KEY, TARGET_NODE, SOURCE_ID_KEY, OUTPUT_SOURCE,
                                TABLE_KEY, "orders_out")),
                "edges", List.of(
                        Map.of(ID_FIELD, "e1", SOURCE_KEY, "orders-src", TARGET_NODE, PROJECT_NODE),
                        Map.of(ID_FIELD, "e2", SOURCE_KEY, PROJECT_NODE, TARGET_NODE, TARGET_NODE)),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
    }

    private static Map<String, Object> nestGraph() {
        return Map.of(
                "nodes", List.of(
                        Map.of(ID_FIELD, ORDERS_TABLE, TYPE_KEY, SOURCE_KEY, SOURCE_ID_KEY, INPUT_SOURCE,
                                TABLE_KEY, ORDERS_TABLE),
                        Map.of(ID_FIELD, ITEMS_TABLE, TYPE_KEY, SOURCE_KEY, SOURCE_ID_KEY, INPUT_SOURCE,
                                TABLE_KEY, ITEMS_TABLE),
                        Map.of(ID_FIELD, NESTED_NODE, TYPE_KEY, "nest",
                                "config", Map.of(
                                        "from", Map.of("o", INPUT_SOURCE + "." + ORDERS_TABLE,
                                                "i", INPUT_SOURCE + "." + ITEMS_TABLE),
                                        "root", Map.of(
                                                "from", "o",
                                                "key", List.of(ID_FIELD),
                                                "embed", List.of(Map.of(
                                                        "from", "i",
                                                        "as", "array",
                                                        "path", ITEMS_TABLE,
                                                        "on", Map.of(ID_FIELD, "order_id"),
                                                        "key", List.of(ID_FIELD))))),
                                "metadata", Map.of("editorKind", "transform")),
                        Map.of(ID_FIELD, TARGET_NODE, TYPE_KEY, TARGET_NODE, SOURCE_ID_KEY, OUTPUT_SOURCE,
                                TABLE_KEY, "orders_nested")),
                "edges", List.of(
                        Map.of(ID_FIELD, "e-orders", SOURCE_KEY, ORDERS_TABLE, TARGET_NODE, NESTED_NODE),
                        Map.of(ID_FIELD, "e-items", SOURCE_KEY, ITEMS_TABLE, TARGET_NODE, NESTED_NODE),
                        Map.of(ID_FIELD, "e-out", SOURCE_KEY, NESTED_NODE, TARGET_NODE, TARGET_NODE)),
                "viewport", Map.of("x", 0, "y", 0, "zoom", 1));
    }
}
