package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.core.common.JsonReader;
import io.tapstate.testsupport.DockerGate;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.bson.Document;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Bounded previews execute candidate transforms on both server tiers without changing the workspace. */
class BoundedPipelinePreviewIT {

    private static final String SOURCE_ID = "preview_source";
    private static final String PIPELINE_ID = "preview_pipeline";
    private static final String OUTPUT_ID = "preview_view";
    private static final String SAMPLE_ID = "preview-e2e-sample";

    @BeforeAll
    static void requireDocker() {
        DockerGate.require();
    }

    @Test
    void wizardCustomerProjectionPreservesOrderGrainAndItemsWhileExcludingFutureFields(@TempDir Path directory)
            throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("model-source"));
            Files.writeString(source.resolve("orders.csv"), """
                    id,customer_id,status,total
                    10086,2048,paid,727
                    20000,4096,paid,50
                    """);
            Files.writeString(source.resolve("customers.csv"), """
                    id,name,phone,city,level
                    2048,Ada,555-0100,London,gold
                    4096,Grace,555-0200,Boston,silver
                    """);
            Files.writeString(source.resolve("order_items.csv"), """
                    id,order_id,product,quantity,price
                    line-1,10086,keyboard,2,299
                    line-2,10086,mouse,1,129
                    line-3,20000,notebook,1,50
                    """);
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            Path target = source.resolve("never-written-target");
            control.apply(Map.of("source.tap.yml", """
                    version: tapstate/v1
                    kind: source
                    id: preview_source
                    connector: e2e_file
                    config: { uri: "%s" }
                    mode: cdc
                    tables: [ orders, customers, order_items ]
                    """.formatted(source), "target.tap.yml", targetYaml(target)));
            var customer = Map.of("id", "customer", "parentId", "root", "sourceId", SOURCE_ID,
                    "table", "customers", "preTransforms", List.of(), "relation", Map.of(
                            "shape", "object", "path", "customer", "key", List.of("id"),
                            "on", List.of(Map.of("childField", "id", "parentField", "customer_id"))));
            var items = Map.of("id", "items", "parentId", "root", "sourceId", SOURCE_ID,
                    "table", "order_items", "preTransforms", List.of(), "relation", Map.of(
                            "shape", "array", "path", "items", "key", List.of("id"),
                            "on", List.of(Map.of("childField", "order_id", "parentField", "id"))));
            var draft = Map.<String, Object>of("pipelineId", PIPELINE_ID, "mode", "wizard", "name", "Order model",
                    "wizard", Map.of("root", Map.of("id", "root", "sourceId", SOURCE_ID, "table", "orders",
                                    "key", List.of("id"), "preTransforms", List.of()),
                            "related", List.of(customer, items), "transforms", List.of(),
                            "output", Map.of("kind", "source", "config", Map.of("sourceId", "preview_target",
                                    "table", "order_documents", "syncId", "preview_sync", "writeMode", "upsert"))));
            Map<String, Object> saved = control.createPipelineDraft(PIPELINE_ID, draft);
            var artifactsBefore = control.artifactIds();
            String originalDsl = compiledWizardPreview(control, null);
            var originalEvents = control.preview(PIPELINE_ID, "preview_sync", 2, SAMPLE_ID + "-model-original",
                    List.of(new ControlPlane.PreviewDraft("pipeline.tap.yml", originalDsl)));
            var originalRows = documents(payload(originalEvents, "result.completed"));
            assertThat(originalRows).hasSize(2);
            Map<String, Object> originalOrder = documentBy(originalRows, "id", "10086");
            assertThat((Map<?, ?>) originalOrder.get("customer")).hasSize(5);
            assertThat((List<?>) originalOrder.get("items")).hasSize(2);

            // The later source field is not named in any deletion rule or in the reviewed proposal.
            Files.writeString(source.resolve("customers.csv"), """
                    id,name,phone,city,level,future_field
                    2048,Ada,555-0100,London,gold,future-private-value
                    4096,Grace,555-0200,Boston,silver,other-private-value
                    """);
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            var futureEvents = control.preview(PIPELINE_ID, "preview_sync", 2, SAMPLE_ID + "-model-future-control",
                    List.of(new ControlPlane.PreviewDraft("pipeline.tap.yml", compiledWizardPreview(control, null))));
            var futureRows = documents(payload(futureEvents, "result.completed"));
            assertThat(futureRows).hasSize(2);
            Map<String, Object> futureOrder = documentBy(futureRows, "id", "10086");
            assertThat(((Map<?, ?>) futureOrder.get("customer")).get("future_field")).isEqualTo("future-private-value");

            var candidate = new java.util.LinkedHashMap<>(saved);
            var candidateWizard = new java.util.LinkedHashMap<>((Map<String, Object>) saved.get("wizard"));
            candidateWizard.put("transforms", List.of(Map.of("id", "customer-only", "type", "map", "fields",
                    Map.of("customer", "={'name': after.customer.name, 'phone': after.customer.phone}"))));
            candidate.put("wizard", candidateWizard);
            String projectedDsl = compiledWizardPreview(control, candidate);
            assertThat(projectedDsl).contains("customer-only", "after.customer.name", "after.customer.phone")
                    .doesNotContain("future_field", "future-private-value");
            var projectedEvents = control.preview(PIPELINE_ID, "preview_sync", 2, SAMPLE_ID + "-model-projected",
                    List.of(new ControlPlane.PreviewDraft("pipeline.tap.yml", projectedDsl)));
            assertThat(projectedEvents).extracting(event -> event.get("kind"))
                    .as("projected Wizard preview events: %s", projectedEvents)
                    .endsWith("result.completed", "run.completed");
            var projectedRows = documents(payload(projectedEvents, "result.completed"));
            assertThat(projectedRows).hasSize(2);
            for (String id : List.of("10086", "20000")) {
                var before = documentBy(futureRows, "id", id);
                var after = documentBy(projectedRows, "id", id);
                var expected = new java.util.LinkedHashMap<>(before);
                var beforeCustomer = (Map<?, ?>) before.get("customer");
                expected.put("customer", Map.of("name", beforeCustomer.get("name"), "phone", beforeCustomer.get("phone")));
                assertThat(after).isEqualTo(expected);
                assertThat((List<?>) after.get("items")).containsExactlyInAnyOrderElementsOf((List) before.get("items"));
            }
            assertThat((List<?>) documentBy(projectedRows, "id", "10086").get("items")).hasSize(2);
            assertThat(control.pipelineDraft(PIPELINE_ID)).hasValue(saved);
            assertThat(control.artifactIds()).isEqualTo(artifactsBefore);
            assertThat(target).doesNotExist();
        }
    }

    private static String compiledWizardPreview(ControlPlane control, Map<String, Object> candidate) {
        Map<String, Object> body = candidate == null ? null : Map.of("revision", 1, "candidate", candidate);
        var response = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE_ID + "/draft:preview", body, null, 200);
        return (String) ((Map<?, ?>) JsonReader.parse(response.body())).get("dsl");
    }

    @Test
    void aPlainMapKeyRenameCompletesADefaultSyncPreview(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("orders.csv"), "id,company_name\norder-1,Northwind\norder-2,Contoso\n");
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            String pipeline = """
                    version: tapstate/v1
                    kind: pipeline
                    id: preview_pipeline
                    source: preview_source
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: renamed_orders
                        from: [ orders ]
                        type: map
                        fields:
                          ORDER_ID: $id
                          company: $company_name
                    serve:
                      from: renamed_orders
                      sync:
                        - { id: preview_sync, source: preview_target }
                    """;
            List<Map<String, Object>> events = control.preview(PIPELINE_ID, "preview_sync", 1,
                    SAMPLE_ID + "-plain-rename", List.of(
                            new ControlPlane.PreviewDraft("source.tap.yml", """
                                    version: tapstate/v1
                                    kind: source
                                    id: preview_source
                                    connector: e2e_file
                                    config: { uri: "%s" }
                                    mode: cdc
                                    tables: [ orders ]
                                    """.formatted(source)),
                            new ControlPlane.PreviewDraft("pipeline.tap.yml", pipeline),
                            new ControlPlane.PreviewDraft("target.tap.yml",
                                    targetYaml(source.resolve("preview-target")))));

            assertThat(events).extracting(event -> event.get("kind"))
                    .as("default sync preview events: %s", events)
                    .startsWith("run.accepted", "compile.completed", "sample.completed")
                    .endsWith("result.completed", "run.completed");
            assertThat(((Number) payload(events, "sample.completed").get("rootRows")).intValue()).isEqualTo(1);
            assertThat(documents(payload(events, "result.completed")))
                    .isEqualTo(List.of(Map.of("ORDER_ID", "order-1", "company", "Northwind")));
            assertThat(control.artifactIds()).doesNotContain(SOURCE_ID, PIPELINE_ID, "preview_target");
            assertThat(source.resolve("preview-target")).doesNotExist();
        }
    }

    @Test
    void previewsNestWithSingleTableAliasedSourceReferences(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("orders.csv"), "id,customer_id,amount\norder-1,cust-1,42\n");
            Files.writeString(source.resolve("customers.csv"), "id,name\ncust-1,Northwind\n");
            Files.writeString(source.resolve("order_items.csv"), "id,order_id,sku\nitem-1,order-1,SKU-1\n");
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));

            String pipeline = """
                    version: tapstate/v1
                    kind: pipeline
                    id: preview_pipeline
                    source:
                      - id: preview_source
                        as: input_orders
                        srs: true
                        nodeConfig: { fail_cdc: false }
                      - id: preview_source
                        srs: true
                      - id: preview_source
                        as: input_items
                        srs: true
                        nodeConfig: { fail_cdc: false }
                    settings: { read_mode: snapshot_and_cdc }
                    transforms:
                      - id: order_tree
                        type: nest
                        from:
                          root: input_orders.orders
                          customer: preview_source.customers
                          items: input_items.order_items
                        root:
                          from: root
                          key: [ id ]
                          embed:
                            - from: customer
                              on: { id: customer_id }
                              as: object
                              path: customer
                            - from: items
                              on: { order_id: id }
                              as: array
                              path: items
                              key: [ id ]
                    serve:
                      from: order_tree
                      sync:
                        - { id: preview_sync, source: preview_target }
                    """;
            List<Map<String, Object>> events = control.preview(PIPELINE_ID, "preview_sync", 2,
                    SAMPLE_ID + "-aliased-sources", List.of(
                            new ControlPlane.PreviewDraft("source.tap.yml", """
                                    version: tapstate/v1
                                    kind: source
                                    id: preview_source
                                    connector: e2e_file
                                    config: { uri: "%s" }
                                    mode: cdc
                                    tables: [ orders, customers, order_items ]
                                    """.formatted(source)),
                            new ControlPlane.PreviewDraft("pipeline.tap.yml", pipeline),
                            new ControlPlane.PreviewDraft("target.tap.yml",
                                    targetYaml(source.resolve("preview-target")))));

            assertThat(events).extracting(event -> event.get("kind"))
                    .as("aliased source nest preview events: %s", events)
                    .startsWith("run.accepted", "compile.completed", "sample.completed")
                    .endsWith("result.completed", "run.completed");
            List<?> rows = documents(payload(events, "result.completed"));
            assertThat(rows).hasSize(1);
            Map<String, Object> doc = documentBy(rows, "id", "order-1");
            assertThat(doc.get("customer"))
                    .asInstanceOf(InstanceOfAssertFactories.MAP)
                    .containsEntry("name", "Northwind");
            assertThat((List<?>) doc.get("items")).hasSize(1);
            assertThat(source.resolve("preview-target")).doesNotExist();
        }
    }

    @Test
    void previewsOrderedNestAlternativesFromAStoredWizardDraft(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("wallets.csv"), """
                    id,primary_code,hub_ref,old_ref,tenant
                    primary,code,hub,old,tenant-a
                    hub-first,missing,hub,old,tenant-a
                    legacy,missing,missing,old,tenant-a
                    unmatched,missing,missing,old,tenant-b
                    """);
            Files.writeString(source.resolve("locations.csv"), """
                    id,code,hub_id,old_id,tenant,name
                    loc-1,code,h1,o1,unused,Primary
                    loc-2,c2,hub,o2,unused,Hub
                    loc-3,c3,h3,old,tenant-a,Legacy
                    """);
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            String sourceYaml = """
                    version: tapstate/v1
                    kind: source
                    id: preview_source
                    connector: e2e_file
                    config: { uri: "%s" }
                    mode: cdc
                    tables: [ wallets, locations ]
                    """.formatted(source);
            Path target = source.resolve("preview-target");
            control.apply(Map.of("source.tap.yml", sourceYaml, "target.tap.yml", targetYaml(target)));
            var alternatives = List.of(Map.of("hub_id", "hub_ref"), Map.of("old_id", "old_ref", "tenant", "tenant"));
            var relation = Map.of("on", List.of(Map.of("childField", "code", "parentField", "primary_code")),
                    "orOn", alternatives, "shape", "object", "path", "location", "key", List.of("id"));
            var root = Map.of("id", "wallet", "sourceId", SOURCE_ID, "table", "wallets",
                    "key", List.of("id"), "preTransforms", List.of());
            var location = Map.of("id", "location", "parentId", "wallet", "sourceId", SOURCE_ID,
                    "table", "locations", "relation", relation, "preTransforms", List.of());
            var output = Map.of("kind", "source", "config",
                    Map.of("sourceId", "preview_target", "table", "wallet_docs", "syncId", "preview_sync"));
            var draft = Map.<String, Object>of("pipelineId", PIPELINE_ID, "mode", "wizard", "name", "Wallets",
                    "wizard", Map.of("root", root, "related", List.of(location), "transforms", List.of(),
                            "output", output));
            var saved = control.createPipelineDraft(PIPELINE_ID, draft);
            var savedWizard = (Map<?, ?>) saved.get("wizard");
            var savedLocation = (Map<?, ?>) ((List<?>) savedWizard.get("related")).getFirst();
            assertThat(((Map<?, ?>) savedLocation.get("relation")).get("orOn")).isEqualTo(alternatives);

            var preview = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE_ID + "/draft:preview",
                    null, null, 200);
            String pipelineDsl = (String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl");
            var events = control.preview(PIPELINE_ID, "preview_sync", 4, SAMPLE_ID + "-wizard-or-on", List.of(
                    new ControlPlane.PreviewDraft("pipeline.tap.yml", pipelineDsl)));

            assertThat(events).extracting(event -> event.get("kind"))
                    .as("Wizard Nest preview events: %s", events).endsWith("result.completed", "run.completed");
            List<?> rows = documents(payload(events, "result.completed"));
            assertThat(rows).hasSize(4);
            assertThat(((Map<?, ?>) documentBy(rows, "id", "primary").get("location")).get("name"))
                    .isEqualTo("Primary");
            assertThat(((Map<?, ?>) documentBy(rows, "id", "hub-first").get("location")).get("name"))
                    .isEqualTo("Hub");
            assertThat(((Map<?, ?>) documentBy(rows, "id", "legacy").get("location")).get("name"))
                    .isEqualTo("Legacy");
            assertThat(documentBy(rows, "id", "unmatched").get("location")).isNull();
            assertThat(target).doesNotExist();
        }
    }

    @Test
    void previewsGroupedAggregateFromAStoredWizardDraft(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("orders.csv"), """
                    id,region,amount,status,updated_at
                    o1,APAC,100,paid,2026-01-01T10:00:00Z
                    o2,APAC,250,shipped,2026-01-02T10:00:00Z
                    o3,EU,80,paid,2026-01-01T12:00:00Z
                    """);
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            String sourceYaml = """
                    version: tapstate/v1
                    kind: source
                    id: preview_source
                    connector: e2e_file
                    config: { uri: "%s" }
                    mode: cdc
                    tables: [ orders ]
                    """.formatted(source);
            Path target = source.resolve("preview-target");
            control.apply(Map.of("source.tap.yml", sourceYaml, "target.tap.yml", targetYaml(target)));

            var root = Map.of("id", "root", "sourceId", SOURCE_ID, "table", "orders",
                    "key", List.of("id"), "preTransforms", List.of());
            var aggregateStep = Map.of("id", "sales_by_region", "type", "aggregate", "fields", Map.of(
                    "groupBy", Map.of("region", "$region"),
                    "fields", Map.of(
                            "order_count", Map.of("count", true),
                            "revenue", Map.of("sum", "=int(after.amount)"),
                            "latest_status", Map.of("last", Map.of("value", "$status", "by", "$updated_at")))));
            var output = Map.of("kind", "source", "config", Map.of(
                    "sourceId", "preview_target",
                    "table", "sales_by_region",
                    "syncId", "preview_sync",
                    "writeMode", "upsert",
                    "onFullLoad", "clear"));
            var draft = Map.<String, Object>of("pipelineId", PIPELINE_ID, "mode", "wizard", "name", "Sales",
                    "wizard", Map.of("root", root, "related", List.of(), "transforms", List.of(aggregateStep),
                            "output", output));
            control.createPipelineDraft(PIPELINE_ID, draft);

            var preview = control.sourceRequest("POST", "/api/pipelines/" + PIPELINE_ID + "/draft:preview",
                    null, null, 200);
            String pipelineDsl = (String) ((Map<?, ?>) JsonReader.parse(preview.body())).get("dsl");
            var events = control.preview(PIPELINE_ID, "preview_sync", 3, SAMPLE_ID + "-wizard-aggregate", List.of(
                    new ControlPlane.PreviewDraft("pipeline.tap.yml", pipelineDsl)));

            assertThat(events).extracting(event -> event.get("kind"))
                    .as("Wizard Aggregate preview events: %s", events).endsWith("result.completed", "run.completed");
            List<?> rows = documents(payload(events, "result.completed"));
            assertThat(rows).hasSize(2);
            Map<String, Object> apac = documentBy(rows, "region", "APAC");
            assertThat(((Number) apac.get("order_count")).longValue()).isEqualTo(2L);
            assertThat(((Number) apac.get("revenue")).doubleValue()).isEqualTo(350.0);
            assertThat(apac).containsEntry("latest_status", "shipped");
            Map<String, Object> eu = documentBy(rows, "region", "EU");
            assertThat(((Number) eu.get("order_count")).longValue()).isEqualTo(1L);
            assertThat(((Number) eu.get("revenue")).doubleValue()).isEqualTo(80.0);
            assertThat(eu).containsEntry("latest_status", "paid");
            assertThat(target).doesNotExist();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"join", "nest"})
    void aMapAfterAStatefulStepMaterializesOnItsRenamedKey(String operator, @TempDir Path directory)
            throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("orders.csv"), "id,customer_id,amount\norder-1,customer-1,12\n");
            Files.writeString(source.resolve("customers.csv"), "id,name\ncustomer-1,Northwind\n");
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));

            String assembly = operator.equals("join") ? """
                  - id: assembled_orders
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      SELECT o.id AS id, o.customer_id AS customer_id, o.amount AS amount
                      FROM o JOIN c ON o.customer_id = c.id
                """ : """
                  - id: assembled_orders
                    type: nest
                    from: { o: orders, c: customers }
                    root:
                      from: o
                      key: [ id ]
                      embed:
                        - { from: c, on: { id: customer_id }, as: object, path: customer }
                """;
            String pipeline = """
                    version: tapstate/v1
                    kind: pipeline
                    id: preview_pipeline
                    source: preview_source
                    transforms:
                    """ + assembly + """
                      - id: projected_orders
                        type: map
                        from: assembled_orders
                        fields:
                          order_key: $id
                          customer_id: false
                          customer: false
                          tag: x
                          amount: "=int(after.amount)"
                    serve:
                      from: projected_orders
                      sync: [{ id: preview_sync, source: preview_target }]
                    """;
            List<Map<String, Object>> events = control.preview(PIPELINE_ID, "preview_sync", 1,
                    SAMPLE_ID + "-projected-" + operator, List.of(
                            new ControlPlane.PreviewDraft("source.tap.yml", """
                                    version: tapstate/v1
                                    kind: source
                                    id: preview_source
                                    connector: e2e_file
                                    config: { uri: "%s" }
                                    mode: cdc
                                    tables: [ orders, customers ]
                                    """.formatted(source)),
                            new ControlPlane.PreviewDraft("pipeline.tap.yml", pipeline),
                            new ControlPlane.PreviewDraft("target.tap.yml",
                                    targetYaml(source.resolve("preview-target")))));

            assertThat(events).extracting(event -> event.get("kind"))
                    .as("%s preview events: %s", operator, events)
                    .endsWith("result.completed", "run.completed");
            assertThat(documents(payload(events, "result.completed")))
                    .isEqualTo(List.of(Map.of("order_key", "order-1", "tag", "x", "amount", 12L)));
        }
    }

    @Test
    void previewDoesNotReadUnrelatedTransformDefinitions(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create();
                ServerHandle server = InProcessServer.startPrepared(storage);
                var observer = MongoClients.create(storage.configurationUri())) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectories(directory.resolve("source"));
            Files.writeString(source.resolve("orders.csv"), "id,customer_id,company_name,amount\n"
                    + "order-1,customer-1,Northwind,12\n"
                    + "order-2,customer-2,Contoso,7\n"
                    + "order-3,customer-3,Fabrikam,9\n");
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));
            var drafts = new java.util.LinkedHashMap<String, String>();
            drafts.put("preview_source.tap.yml", sourceYaml(source).replace(
                    "tables: [ orders, customers, orders_archive, order_items, item_labels ]", "tables: [ orders ]"));
            List<String> unrelatedIds = List.of("unrelated_one", "unrelated_two", "unrelated_three");
            for (String id : unrelatedIds) {
                drafts.put(id + ".tap.yml", """
                        version: tapstate/v1
                        kind: transform
                        id: %s
                        type: filter
                        expr: "true"
                        """.formatted(id));
            }
            control.apply(drafts);

            var database = observer.getDatabase(storage.configurationDatabase());
            database.runCommand(new Document("profile", 1)
                    .append("filter", new Document("command.find", "transform_definitions")));
            try {
                assertThat(database.getCollection("transform_definitions")
                        .find(new Document("_id", unrelatedIds.getFirst())).first()).isNotNull();
                var unrelatedLookup = new Document("command.find", "transform_definitions")
                        .append("command.filter._id", new Document("$in", unrelatedIds));
                var profile = database.getCollection("system.profile");
                long before = profile.countDocuments(unrelatedLookup);
                assertThat(before).as("the profiler records an exact unrelated-definition lookup").isEqualTo(1);

                List<Map<String, Object>> events = control.preview(PIPELINE_ID, OUTPUT_ID, 2, SAMPLE_ID,
                        List.of(new ControlPlane.PreviewDraft("preview_pipeline.tap.yml", pipelineYaml())));

                assertThat(events).extracting(event -> event.get("kind"))
                        .endsWith("result.completed", "run.completed");
                List<?> documents = documents(payload(events, "result.completed"));
                assertThat(documents).hasSize(2);
                assertDocument(documents.get(0), "order-1", "Northwind", 24);
                assertDocument(documents.get(1), "order-2", "Contoso", 14);
                assertThat(profile.countDocuments(unrelatedLookup))
                        .as("preview reads its dependency closure without looking up unrelated definitions")
                        .isEqualTo(before);
            } finally {
                database.runCommand(new Document("profile", 0));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Tiers.class)
    void runsTheUnsavedCandidateWithABoundedSourceSampleOnBothTiers(Tiers tier, @TempDir Path directory)
            throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = tier.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));

            Path source = Files.createDirectories(directory.resolve("source"));
            Files.writeString(source.resolve("orders.csv"), "id,customer_id,company_name,amount\n"
                    + "order-1,customer-1,Northwind,12\n"
                    + "order-2,customer-2,Contoso,7\n"
                    + "order-3,customer-3,Fabrikam,9\n");
            Files.writeString(source.resolve("customers.csv"), "id,name\n"
                    + "customer-1,Northwind Ltd\n"
                    + "customer-2,Contoso Ltd\n"
                    + "customer-3,Fabrikam Ltd\n");
            Files.writeString(source.resolve("orders_archive.csv"), "id,customer_id,company_name,amount\n"
                    + "order-4,customer-3,Fabrikam,5\n");
            Files.writeString(source.resolve("order_items.csv"), "id,order_id,sku\n"
                    + "item-1,order-1,sku-a\n"
                    + "item-2,order-1,sku-b\n"
                    + "item-3,order-2,sku-c\n");
            Files.writeString(source.resolve("item_labels.csv"), "id,item_id,label\n"
                    + "label-1,item-1,fragile\n"
                    + "label-2,item-1,gift\n"
                    + "label-3,item-3,priority\n");
            Map<String, Object> settings = Map.of("uri", source.toString());
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, settings);

            assertSampleAndCache(control, source);
            assertJavascriptAndFilters(control, source);
            assertUnionSample(control, source);
            assertJoinedAndNested(control, source);
            assertUnwindSample(control, source);

            assertThat(control.artifactIds())
                    .as("preview compiles drafts without applying them to the artifact store")
                    .doesNotContain(SOURCE_ID, PIPELINE_ID);
            assertThat(Files.exists(source.resolve("preview-target")))
                    .as("preview replaces the target sink and never creates a target directory")
                    .isFalse();
        }
    }

    @Test
    void reportsDroppedCompositeAssociationKeysThroughThePreviewApi(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("bmsql_oorder.csv"), """
                    o_id,o_w_id,o_d_id,o_c_id
                    order-1,w1,d2,c3
                    """);
            Files.writeString(source.resolve("bmsql_customer.csv"), """
                    customer_id,c_w_id,c_d_id,c_id,c_name,c_credit
                    row-1,w1,d2,c3,Matched,500
                    row-2,w9,d2,c3,Other warehouse,20
                    """);
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));

            for (String field : List.of("c_w_id", "c_d_id", "c_id")) {
                List<Map<String, Object>> rejected = previewCompositeAssociation(control, source,
                        "c_credit: false, " + field + ": false", "en");
                assertThat(rejected).extracting(event -> event.get("kind"))
                        .as("invalid candidate events: %s", rejected)
                        .containsExactly("run.accepted", "compile.completed", "run.failed");
                assertThat(payload(rejected, "run.failed"))
                        .containsEntry("code", "TS0360036")
                        .containsEntry("params", Map.of("relation", "customer", "field", field,
                                "transform", "customer__pre", "droppedField", field));
            }

            String dropped = "c_credit: false, c_d_id: false";
            var simplified = payload(previewCompositeAssociation(control, source, dropped, "zh-CN"), "run.failed");
            var traditional = payload(previewCompositeAssociation(control, source, dropped, "zh-TW"), "run.failed");
            var expected = Map.of("relation", "customer", "field", "c_d_id",
                    "transform", "customer__pre", "droppedField", "c_d_id");
            assertThat(simplified).containsEntry("code", "TS0360036").containsEntry("params", expected);
            assertThat(traditional).containsEntry("code", "TS0360036").containsEntry("params", expected);
            assertThat((String) simplified.get("reason")).contains("\u5173\u8054\u952e", "c_d_id");
            assertThat((String) traditional.get("reason")).contains("\u95dc\u806f\u9375", "c_d_id");

            List<Map<String, Object>> restored = previewCompositeAssociation(control, source, "c_credit: false", null);
            assertThat(restored).extracting(event -> event.get("kind"))
                    .as("restored candidate events: %s", restored)
                    .endsWith("result.completed", "run.completed");
            Map<?, ?> order = documentBy(documents(payload(restored, "result.completed")), "o_id", "order-1");
            assertThat(order.get("c_name")).isEqualTo("Matched");
            assertThat(order.containsKey("c_credit")).isFalse();
        }
    }

    @Test
    void reportsInvalidNestTopologyBeforeSamplingWithLocalizedGuidance(@TempDir Path directory) throws Exception {
        try (var storage = PreparedNativeStore.create(); ServerHandle server = Tiers.IN_PROCESS.launch(storage)) {
            ControlPlane control = new ControlPlane(server.baseUrl());
            storage.loginAndAwaitBusiness(control);
            control.registerConnector(E2eConnectorJar.CONNECTOR_ID,
                    Files.readAllBytes(E2eConnectorJar.buildInto(directory)));
            Path source = Files.createDirectory(directory.resolve("source"));
            Files.writeString(source.resolve("cases.csv"), """
                    hospital_code,case_no,patient_name
                    h1,c1,Alice
                    """);
            Files.writeString(source.resolve("items.csv"), """
                    id,hospital_code,case_no,sku
                    item-1,h1,c1,sku-a
                    """);
            control.discoverSchema(SOURCE_ID, E2eConnectorJar.CONNECTOR_ID, Map.of("uri", source.toString()));

            Path unreachable = directory.resolve("missing-source");
            Path target = source.resolve("preview-target");
            // The file connector discovers the first column as the key. Resolve that key during
            // preview so this exercises the streamed diagnostic before any sample can be read.
            String alternatives = "on: { case_no: case_no }, orOn: [{ case_no: case_no, hospital_code: hospital_code }]";
            Map<String, Object> expectedParams = Map.of(
                    "embedPath", "items",
                    "fields", "case_no, hospital_code",
                    "parentKey", "hospital_code");

            // With an explicit parent key the same error is known before the NDJSON stream opens.
            var explicit = compositeNestDrafts(unreachable, target, alternatives, "key: [hospital_code]");
            assertCompositeNestRefusal(control, explicit, "en", expectedParams,
                    "Embed items lists orOn alternatives, and one of them matches on case_no, hospital_code, which identifies its parent (hospital_code).",
                    "Use orOn only where the parent points at one shared row, such as a location looked up by code or by hub id. An embed that gathers several rows under its parent matches on one condition; give it a single on.");
            List<Map<String, Object>> englishEvents = previewCompositeNest(
                    control, unreachable, target, alternatives, "en");
            assertThat(englishEvents).extracting(event -> event.get("kind"))
                    .as("invalid nest topology events: %s", englishEvents)
                    .containsExactly("run.accepted", "compile.completed", "run.failed");
            Map<String, Object> english = payload(englishEvents, "run.failed");
            assertThat(english)
                    .containsEntry("code", "TS0490028")
                    .containsEntry("params", expectedParams);
            assertThat((String) english.get("reason"))
                    .contains("items", "case_no, hospital_code", "(hospital_code)")
                    .doesNotContain("the preview could not be completed safely");
            assertThat((String) english.get("solution"))
                    .contains("Use orOn only where the parent points at one shared row");

            Map<String, Object> simplified = payload(
                    previewCompositeNest(control, unreachable, target, alternatives, "zh-CN"), "run.failed");
            Map<String, Object> traditional = payload(
                    previewCompositeNest(control, unreachable, target, alternatives, "zh-TW"), "run.failed");
            assertThat(simplified).containsEntry("code", "TS0490028").containsEntry("params", expectedParams);
            assertThat(traditional).containsEntry("code", "TS0490028").containsEntry("params", expectedParams);
            assertThat((String) simplified.get("reason")).contains("\u7236\u7ea7\u952e hospital_code");
            assertThat((String) simplified.get("solution")).contains("\u624d\u4f7f\u7528 orOn");
            assertThat((String) traditional.get("reason")).contains("\u7236\u5c64\u7d22\u5f15\u9375 hospital_code");
            assertThat((String) traditional.get("solution")).contains("\u624d\u4f7f\u7528 orOn");

            List<Map<String, Object>> repaired = previewCompositeNest(
                    control, source, target, "on: { hospital_code: hospital_code, case_no: case_no }", "en");
            assertThat(repaired).extracting(event -> event.get("kind"))
                    .as("repaired nest preview events: %s", repaired)
                    .startsWith("run.accepted", "compile.completed", "sample.completed")
                    .endsWith("result.completed", "run.completed");
            Map<?, ?> caseDoc = documentBy(documents(payload(repaired, "result.completed")), "case_no", "c1");
            assertThat((List<?>) caseDoc.get("items")).hasSize(1);
            assertThat(target).doesNotExist();
        }
    }

    private static void assertCompositeNestRefusal(
            ControlPlane control, List<ControlPlane.PreviewDraft> drafts, String language,
            Map<String, Object> expectedParams, String message, String solution) {
        var response = control.previewResponse(PIPELINE_ID, "preview_sync", 5, SAMPLE_ID + "-composite-nest",
                drafts, language);
        assertThat(response.statusCode()).as("preview refusal for %s: %s", language, response.body()).isEqualTo(400);
        assertThat(response.headers().firstValue("content-type").orElse("")).startsWith("application/json");
        assertThat(JsonReader.parse(response.body())).asInstanceOf(InstanceOfAssertFactories.MAP)
                .containsEntry("code", "TS0490028")
                .containsEntry("params", expectedParams)
                .containsEntry("message", message)
                .containsEntry("solution", solution);
    }

    private static List<Map<String, Object>> previewCompositeNest(
            ControlPlane control, Path source, Path target, String relation, String language) {
        return control.preview(PIPELINE_ID, "preview_sync", 5, SAMPLE_ID + "-composite-nest",
                compositeNestDrafts(source, target, relation, ""), language);
    }

    private static List<ControlPlane.PreviewDraft> compositeNestDrafts(
            Path source, Path target, String relation, String key) {
        String sourceDraft = """
                version: tapstate/v1
                kind: source
                id: preview_source
                connector: e2e_file
                config: { uri: "%s" }
                mode: cdc
                tables: [ cases, items ]
                """.formatted(source);
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                transforms:
                  - id: case_fields
                    type: map
                    from: cases
                    fields: { name: $patient_name }
                  - id: case_tree
                    type: nest
                    from: { c: case_fields, i: items }
                    root:
                      from: c
                      %s
                      embed:
                        - { from: i, %s, as: array, path: items }
                serve:
                  from: case_tree
                  sync:
                    - { id: preview_sync, source: preview_target }
                """.formatted(key, relation);
        return List.of(new ControlPlane.PreviewDraft("source.tap.yml", sourceDraft),
                new ControlPlane.PreviewDraft("pipeline.tap.yml", pipeline),
                new ControlPlane.PreviewDraft("target.tap.yml", targetYaml(target)));
    }

    private static List<Map<String, Object>> previewCompositeAssociation(
            ControlPlane control, Path source, String fields, String language) {
        String sourceDraft = """
                version: tapstate/v1
                kind: source
                id: preview_source
                connector: e2e_file
                config: { uri: "%s" }
                mode: cdc
                tables: [ bmsql_oorder, bmsql_customer ]
                """.formatted(source);
        String pipeline = """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                transforms:
                  - id: customer__pre
                    from: [ bmsql_customer ]
                    type: map
                    fields: { %s }
                  - id: order_tree
                    type: nest
                    from: { root: bmsql_oorder, customer: customer__pre }
                    root:
                      from: root
                      key: [ o_id ]
                      embed:
                        - from: customer
                          on: { c_w_id: o_w_id, c_d_id: o_d_id, c_id: o_c_id }
                          key: [ c_w_id, c_d_id, c_id ]
                          as: flat
                view:
                  id: preview_view
                  from: order_tree
                  primary_key: o_id
                """.formatted(fields);
        return control.preview(PIPELINE_ID, OUTPUT_ID, 1, SAMPLE_ID + "-composite",
                List.of(new ControlPlane.PreviewDraft("source.tap.yml", sourceDraft),
                        new ControlPlane.PreviewDraft("pipeline.tap.yml", pipeline)), language);
    }

    private static void assertSampleAndCache(ControlPlane control, Path source) throws Exception {
        List<ControlPlane.PreviewDraft> drafts = List.of(
                new ControlPlane.PreviewDraft("preview_source.tap.yml", sourceYaml(source)),
                new ControlPlane.PreviewDraft("preview_pipeline.tap.yml", pipelineYaml()));
        List<Map<String, Object>> events = control.preview(
                PIPELINE_ID, OUTPUT_ID, 2, SAMPLE_ID, drafts);

        assertThat(events).extracting(event -> event.get("kind"))
                .as("preview events including terminal failure payload: %s", events)
                .startsWith("run.accepted", "compile.completed", "sample.completed")
                .endsWith("result.completed", "run.completed");
        List<Long> sequences = events.stream()
                .map(event -> ((Number) event.get("seq")).longValue())
                .toList();
        assertThat(sequences)
                .containsExactlyElementsOf(java.util.stream.LongStream.range(0, events.size()).boxed().toList());
        assertThat(events).extracting(event -> event.get("runId"))
                .containsOnly(events.getFirst().get("runId"));
        assertThat(events).extracting(event -> event.get("candidateHash"))
                .containsOnly(events.getFirst().get("candidateHash"));

        Map<String, Object> sample = payload(events, "sample.completed");
        assertThat(sample).containsEntry("complete", true).containsEntry("rootTruncated", true);
        assertThat(((Number) sample.get("rootRows")).intValue()).isEqualTo(2);
        assertThat(((Number) sample.get("queryCount")).intValue()).isEqualTo(1);

        Map<String, Object> result = payload(events, "result.completed");
        assertThat(result).containsEntry("format", "logical-json").containsEntry("complete", true);
        assertThat(((Number) result.get("rowCount")).intValue()).isEqualTo(2);
        assertThat(result.get("documents")).isInstanceOf(List.class);
        List<?> documents = (List<?>) result.get("documents");
        assertThat(documents).hasSize(2);
        assertDocument(documents.get(0), "order-1", "Northwind", 24);
        assertDocument(documents.get(1), "order-2", "Contoso", 14);

        List<Map<String, Object>> cached = control.preview(PIPELINE_ID, OUTPUT_ID, 2, SAMPLE_ID, drafts);
        assertThat(payload(cached, "sample.completed")).containsEntry("cacheHit", true);
        assertThat(payload(cached, "result.completed").get("documents")).isEqualTo(documents);

    }

    private static void assertJavascriptAndFilters(ControlPlane control, Path source) throws Exception {
        List<ControlPlane.PreviewDraft> javascriptDrafts = List.of(
                new ControlPlane.PreviewDraft("preview_source.tap.yml", sourceYaml(source)),
                new ControlPlane.PreviewDraft("preview_pipeline.tap.yml", javascriptPipelineYaml()));
        List<Map<String, Object>> javascriptEvents = control.preview(
                PIPELINE_ID, OUTPUT_ID, 2, SAMPLE_ID + "-javascript", javascriptDrafts);
        Map<String, Object> javascriptResult = payload(javascriptEvents, "result.completed");
        assertThat(javascriptResult).containsEntry("format", "logical-json");
        assertThat(javascriptResult.get("documents")).isInstanceOf(List.class);
        List<?> javascriptDocuments = (List<?>) javascriptResult.get("documents");
        assertThat(javascriptDocuments).hasSize(2);
        assertDocument(javascriptDocuments.get(0), "order-1", "Northwind", 24);
        assertDocument(javascriptDocuments.get(1), "order-2", "Contoso", 14);

        Map<String, Object> filtered = result(control, source, filterPipelineYaml(), OUTPUT_ID,
                SAMPLE_ID + "-filter", false);
        assertThat(filtered).containsEntry("complete", true);
        assertThat(((Number) filtered.get("rowCount")).intValue()).isEqualTo(1);
        assertThat(values(documents(filtered), "id"))
                .containsExactly("order-1");

        Map<String, Object> allFiltered = result(control, source, emptyFilterPipelineYaml(), OUTPUT_ID,
                SAMPLE_ID + "-filter-empty", false);
        assertThat(allFiltered).containsEntry("complete", true);
        assertThat(((Number) allFiltered.get("rowCount")).intValue()).isZero();
        assertThat(documents(allFiltered)).isEmpty();

    }

    private static void assertUnionSample(ControlPlane control, Path source) throws Exception {
        Map<String, Object> union = result(control, source, unionPipelineYaml(), OUTPUT_ID,
                SAMPLE_ID + "-union", false);
        assertThat(union).containsEntry("complete", true);
        assertThat(((Number) union.get("rowCount")).intValue()).isEqualTo(4);
        assertThat(values(documents(union), "id"))
                .containsExactlyInAnyOrder("order-1", "order-2", "order-3", "order-4");
        List<Map<String, Object>> boundedUnion = control.preview(PIPELINE_ID, OUTPUT_ID, 2,
                SAMPLE_ID + "-union-bounded", List.of(
                        new ControlPlane.PreviewDraft("preview_source.tap.yml", sourceYaml(source)),
                        new ControlPlane.PreviewDraft("preview_pipeline.tap.yml", unionPipelineYaml())));
        Map<String, Object> unionSample = payload(boundedUnion, "sample.completed");
        assertThat(((Number) unionSample.get("rootRows")).intValue()).isEqualTo(2);
        assertThat(unionSample).containsEntry("rootTruncated", true);
        List<String> unionRootKeys = ((List<?>) unionSample.get("rootSourceKeys")).stream()
                .map(String::valueOf)
                .toList();
        assertThat(unionRootKeys).hasSize(2)
                .containsExactlyElementsOf(unionRootKeys.stream().sorted().toList());

    }

    private static void assertJoinedAndNested(ControlPlane control, Path source) throws Exception {
        Map<String, Object> joined = result(control, source, joinPipelineYaml(), OUTPUT_ID,
                SAMPLE_ID + "-join", false);
        assertThat(joined).containsEntry("complete", true);
        assertThat(((Number) joined.get("rowCount")).intValue()).isEqualTo(3);
        Map<?, ?> joinedOrder = documentBy(documents(joined), "order_id", "order-1");
        assertThat(joinedOrder.get("customer_name")).isEqualTo("Northwind Ltd");

        Map<String, Object> nested = result(control, source, nestedPipelineYaml(), OUTPUT_ID,
                SAMPLE_ID + "-nest", false);
        assertThat(nested).containsEntry("complete", true);
        assertThat(((Number) nested.get("rowCount")).intValue()).isEqualTo(3);
        Map<?, ?> firstOrder = documentBy(documents(nested), "id", "order-1");
        List<?> items = (List<?>) firstOrder.get("items");
        assertThat(items).hasSize(2);
        Map<?, ?> firstItem = documentBy(items, "id", "item-1");
        assertThat(values((List<?>) firstItem.get("labels"), "label"))
                .containsExactlyInAnyOrder("fragile", "gift");
        Map<?, ?> secondItem = documentBy(items, "id", "item-2");
        assertThat((List<?>) secondItem.get("labels")).isEmpty();
        assertThat((List<?>) documentBy(documents(nested), "id", "order-3").get("items")).isEmpty();

    }

    private static void assertUnwindSample(ControlPlane control, Path source) throws Exception {
        Map<String, Object> unwound = result(control, source, unwindPipelineYaml(), "preview_sync",
                SAMPLE_ID + "-unwind", true, true);
        assertThat(unwound).containsEntry("format", "logical-json").containsEntry("complete", true)
                .containsEntry("logicalDocuments", unwound.get("documents"));
        assertThat(((Number) unwound.get("rowCount")).intValue()).isEqualTo(6);
        assertThat(values(documents(unwound), "item_index").stream()
                .map(Number.class::cast)
                .map(Number::intValue)
                .toList())
                .containsExactly(0, 1, 0, 1, 0, 1);
        assertThat(values(documents(unwound), "items"))
                .contains("first-item", "second-item");

    }

    private static void assertDocument(Object value, String id, String company, int doubledAmount) {
        assertThat(value).isInstanceOf(Map.class);
        Map<?, ?> document = (Map<?, ?>) value;
        assertThat(document.get("id")).isEqualTo(id);
        assertThat(document.get("company")).isEqualTo(company);
        assertThat(document.containsKey("amount")).isFalse();
        assertThat(document.get("doubled_amount")).isInstanceOf(Number.class);
        assertThat(((Number) document.get("doubled_amount")).intValue()).isEqualTo(doubledAmount);
    }

    private static Map<String, Object> payload(List<Map<String, Object>> events, String kind) {
        Map<String, Object> event = events.stream()
                .filter(candidate -> kind.equals(candidate.get("kind")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("preview emitted no " + kind + " event: " + events));
        if (!(event.get("payload") instanceof Map<?, ?> payload)) {
            throw new AssertionError(kind + " carried no payload object: " + event);
        }
        return payload.entrySet().stream().collect(java.util.stream.Collectors.toMap(
                entry -> String.valueOf(entry.getKey()), Map.Entry::getValue));
    }

    private static Map<String, Object> result(
            ControlPlane control, Path directory, String pipelineYaml, String outputId, String sampleId,
            boolean includeTarget) {
        return result(control, directory, pipelineYaml, outputId, sampleId, includeTarget, false);
    }

    private static Map<String, Object> result(
            ControlPlane control, Path directory, String pipelineYaml, String outputId, String sampleId,
            boolean includeTarget, boolean expectIdentity) {
        List<ControlPlane.PreviewDraft> drafts = new java.util.ArrayList<>();
        drafts.add(new ControlPlane.PreviewDraft("preview_source.tap.yml", sourceYaml(directory)));
        drafts.add(new ControlPlane.PreviewDraft("preview_pipeline.tap.yml", pipelineYaml));
        if (includeTarget) {
            drafts.add(new ControlPlane.PreviewDraft(
                    "preview_target.tap.yml", targetYaml(directory.resolve("preview-target"))));
        }
        List<Map<String, Object>> events = control.preview(PIPELINE_ID, outputId, 100, sampleId, drafts);
        Object[] prefix = expectIdentity
                ? new String[] {"run.accepted", "compile.completed", "identity.completed", "sample.completed"}
                : new String[] {"run.accepted", "compile.completed", "sample.completed"};
        assertThat(events).extracting(event -> event.get("kind"))
                .startsWith(prefix).endsWith("result.completed", "run.completed");
        if (expectIdentity) {
            List<?> targets = (List<?>) payload(events, "identity.completed").get("targets");
            assertThat(targets).hasSize(1);
            assertThat(targets.getFirst()).asInstanceOf(org.assertj.core.api.InstanceOfAssertFactories.MAP)
                    .containsEntry("status", "not-required").containsEntry("generatedFields", List.of());
        }
        return payload(events, "result.completed");
    }

    private static List<?> documents(Map<String, Object> result) {
        assertThat(result.get("documents")).isInstanceOf(List.class);
        return (List<?>) result.get("documents");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> documentBy(List<?> documents, String key, Object value) {
        return documents.stream()
                .map(entry -> (Map<String, Object>) entry)
                .filter(document -> value.equals(document.get(key)))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no preview document matched " + key + "=" + value));
    }

    private static List<Object> values(List<?> documents, String key) {
        return documents.stream()
                .map(Map.class::cast)
                .map(document -> document.get(key))
                .toList();
    }

    private static String sourceYaml(Path directory) {
        return """
                version: tapstate/v1
                kind: source
                id: preview_source
                connector: e2e_file
                config: { uri: "%s" }
                mode: cdc
                tables: [ orders, customers, orders_archive, order_items, item_labels ]
                """.formatted(directory);
    }

    private static String targetYaml(Path directory) {
        return """
                version: tapstate/v1
                kind: source
                id: preview_target
                connector: e2e_file
                config: { uri: "%s" }
                """.formatted(directory);
    }

    private static String pipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: projected_orders
                    from: [ orders ]
                    type: map
                    fields:
                      id: $id
                      company: $company_name
                      doubled_amount: "=int(after.amount) * 2"
                      amount: false
                view:
                  id: preview_view
                  from: projected_orders
                  primary_key: id
                """;
    }

    private static String javascriptPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: scripted_orders
                    from: [ orders ]
                    type: js
                    script: |
                      function process(record, ctx) {
                        record.after.company = record.after.company_name;
                        record.after.doubled_amount = Number(record.after.amount) * 2;
                        delete record.after.company_name;
                        delete record.after.amount;
                        return record;
                      }
                view:
                  id: preview_view
                  from: scripted_orders
                  primary_key: id
                """;
    }

    private static String filterPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: large_orders, from: [orders], type: filter, expr: "int(after.amount) >= 10" }
                view:
                  id: preview_view
                  from: large_orders
                  primary_key: id
                """;
    }

    private static String emptyFilterPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: no_orders, from: [orders], type: filter, expr: "false" }
                view:
                  id: preview_view
                  from: no_orders
                  primary_key: id
                """;
    }

    private static String unionPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - { id: all_orders, from: [orders, orders_archive], type: union }
                view:
                  id: preview_view
                  from: all_orders
                  primary_key: id
                """;
    }

    private static String joinPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: joined_orders
                    type: join
                    from: { o: orders, c: customers }
                    engine: builtin
                    sql: |
                      SELECT o.id AS order_id, o.amount AS amount, c.name AS customer_name
                      FROM o JOIN c ON o.customer_id = c.id
                view:
                  id: preview_view
                  from: joined_orders
                  primary_key: order_id
                """;
    }

    private static String nestedPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: order_tree
                    type: nest
                    from: { o: orders, i: order_items, l: item_labels }
                    root:
                      from: o
                      key: [ id ]
                      embed:
                        - from: i
                          on: { order_id: id }
                          as: array
                          path: items
                          arrayKey: [ id ]
                          embed:
                            - { from: l, on: { item_id: id }, as: array, path: labels, arrayKey: [ id ] }
                view:
                  id: preview_view
                  from: order_tree
                  primary_key: id
                """;
    }

    private static String unwindPipelineYaml() {
        return """
                version: tapstate/v1
                kind: pipeline
                id: preview_pipeline
                source: preview_source
                settings: { read_mode: snapshot_and_cdc }
                transforms:
                  - id: decorated_orders
                    from: [orders]
                    type: map
                    fields:
                      items: ["first-item", "second-item"]
                  - { id: expanded_orders, from: [decorated_orders], type: unwind, path: items,
                      include_array_index: item_index }
                serve:
                  from: expanded_orders
                  sync:
                    - id: preview_sync
                      source: preview_target
                      write_mode: upsert
                """;
    }

}
