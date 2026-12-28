package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.Edge;
import com.hazelcast.jet.core.Vertex;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.event.SourceOrder;
import io.tapstate.core.model.FieldRule;
import io.tapstate.core.model.ExecutionSpec;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.core.model.ViewResource;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.CatalogStore;
import io.tapstate.spi.store.ConnectionTestResultStore;
import io.tapstate.spi.store.ConnectorCatalogStore;
import io.tapstate.spi.store.ConnectorSpecStore;
import io.tapstate.spi.store.ConnectorRegistry;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.ConnectionTestItem;
import io.tapstate.spi.store.ConnectionTestResult;
import io.tapstate.spi.store.ConnectionTester;
import io.tapstate.spi.store.DerivedSchema;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.ConsumerProgressKind;
import io.tapstate.spi.store.SrsConsumerId;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.PipelineLayoutStore;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.SrsLogStore;
import io.tapstate.spi.store.SrsMetaStore;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.StorePort;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Structure-assert coverage for the store-backed DAG source: it loads a stored pipeline artifact and its
 * referenced source and target artifacts, then hands them to the engine's DAG builder. These tests assert
 * the built graph's vertex and edge topology against an in-memory artifact store, without running a Jet job
 * - the leaves (SRS source vertex, transform port, sink writer) are built but never opened here.
 */
class StoreBackedDagSourceTest {

    @Test
    void aKeepStateRestartDoesNotAnnounceANewSnapshotBoundBeforeOlderPendingChanges() {
        FakeStorePort store = new FakeStorePort();
        String consumer = SrsConsumerId.of("p", "crm_source").value();
        store.meta().create("crm", null);
        store.meta().openEpoch("crm");
        store.meta().upsertConsumerOffset("crm", new ConsumerOffset(consumer,
                Map.of("support_case", 2L), null, List.of("support_case"), "before-batch", 1L,
                Map.of("support_case", new ChainPosition(new SourceOrder(1, 1), "low")),
                ConsumerProgressKind.SRS));
        store.meta().openEpoch("crm");

        assertThat(new StoreBackedDagSource(store).sourceContextEpoch("crm", consumer, "support_case"))
                .isEqualTo(1L);
        assertThat(store.meta().read("crm").orElseThrow().epoch()).isEqualTo(2L);
    }

    @Test
    void cdcOnlyRestartUsesItsTablesConfirmedEpochWithoutBorrowingAnotherTable() {
        FakeStorePort store = new FakeStorePort();
        String consumer = SrsConsumerId.of("p", "crm_source").value();
        store.meta().create("crm", null);
        store.meta().openEpoch("crm");
        store.meta().openEpoch("crm");
        store.meta().upsertConsumerOffset("crm", new ConsumerOffset(consumer,
                Map.of("support_case", 2L, "emailmessage", 1_000L), null, List.of(), null, 0L,
                Map.of("support_case", new ChainPosition(new SourceOrder(1, 1), "low"),
                        "emailmessage", new ChainPosition(new SourceOrder(2, 1_000), "mail")),
                ConsumerProgressKind.SRS));

        StoreBackedDagSource source = new StoreBackedDagSource(store);
        assertThat(source.sourceContextEpoch("crm", consumer, "support_case")).isEqualTo(1L);
        assertThat(source.sourceContextEpoch("crm", consumer, "emailmessage")).isEqualTo(2L);
    }

    @Test
    void aFullReloadUsesItsNewSnapshotEpochOverRetainedOlderChanges() {
        FakeStorePort store = new FakeStorePort();
        String consumer = SrsConsumerId.of("p", "crm_source").value();
        store.meta().create("crm", null);
        store.meta().openEpoch("crm");
        store.meta().openEpoch("crm");
        store.meta().upsertConsumerOffset("crm", new ConsumerOffset(consumer,
                Map.of("support_case", 2L), null, List.of(), "fresh-seam", 2L,
                Map.of("support_case", new ChainPosition(new SourceOrder(1, 1), "low")),
                ConsumerProgressKind.SRS));

        assertThat(new StoreBackedDagSource(store).sourceContextEpoch("crm", consumer, "support_case"))
                .isEqualTo(2L);
    }

    @Test
    void aResumedTableUsesItsNewerConfirmedGenerationAfterTheSnapshot() {
        FakeStorePort store = new FakeStorePort();
        String consumer = SrsConsumerId.of("p", "crm_source").value();
        store.meta().create("crm", null);
        store.meta().openEpoch("crm");
        store.meta().openEpoch("crm");
        store.meta().upsertConsumerOffset("crm", new ConsumerOffset(consumer,
                Map.of("support_case", 2L), null, List.of("support_case"), "old-seam", 1L,
                Map.of("support_case", new ChainPosition(new SourceOrder(2, 1), "high")),
                ConsumerProgressKind.SRS));

        assertThat(new StoreBackedDagSource(store).sourceContextEpoch("crm", consumer, "support_case"))
                .isEqualTo(2L);
    }

    @Test
    void exposesPreviewSourcesReachableThroughInlineTransformsWithoutOpeningConnectors() {
        FakeStorePort store = new FakeStorePort();
        SourceResource sourceResource = cdcSource("orders_src", "orders");
        store.artifacts().save(sourceResource);
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())))));
        Step.Inline filter = Step.inline("filter", FromClause.list(FromRef.literal("orders_src.orders")),
                new TransformBody.Filter("true"), null);
        PipelineResource pipeline = new PipelineResource("preview_pipeline", null,
                List.of(new SourceRef.Spec("orders_src", true, Map.of("preImage", false))), List.of(filter),
                new ViewBlock.Inline("orders_view", FromRef.literal("filter"), "id", null),
                null, null, null);
        StoreBackedDagSource dagSource = new StoreBackedDagSource(store, io.tapstate.runtime.engine.nest.NestSettings
                .defaults(), store.artifacts());

        assertThat(dagSource.previewSourceTables(pipeline)).singleElement().satisfies(table -> {
            assertThat(table.sourceKey()).isEqualTo("orders_src");
            assertThat(table.settings()).containsEntry("preImage", false);
            assertThat(table.schema().fields()).extracting(io.tapstate.spi.capture.FieldSchema::name)
                    .containsExactly("id");
        });
        assertThat(dagSource.previewInputSourceKeys(pipeline)).containsExactly("orders_src");
        assertThat(dagSource.previewCompiledJoins(pipeline)).isEmpty();
        assertThat(dagSource.previewStateMapNames(pipeline)).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"qualified", "source", "multiple", "regex"})
    void unwindBindsQualifiedReferencesAndEveryMergedSourceKey(String selection) throws Exception {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(cdcSource("customers_src", "customers"));
        for (String table : List.of("orders", "customers")) {
            String key = table.equals("orders") ? "o_id" : "c_id";
            store.schemas.save(new DiscoveredSourceModel(table + "_src", "mysql", 1L,
                    new SourceModel(List.of(new SourceTable(table, List.of(
                            new SourceField(key, "bigint", TapstateType.INT64),
                            new SourceField("items", "array", TapstateType.STRING)), List.of(key), List.of())))));
        }
        FromClause from = switch (selection) {
            case "qualified" -> FromClause.list(FromRef.literal("orders_src.orders"));
            case "source" -> FromClause.list(FromRef.literal("orders_src"));
            case "multiple" -> FromClause.list(FromRef.literal("orders"), FromRef.literal("customers"));
            default -> FromClause.list(FromRef.regex("orders|customers"));
        };
        Step.Inline expand = Step.inline("expand", from,
                new TransformBody.Unwind("items", "item_no", false, null, null), null);
        PipelineResource pipeline = new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true), SourceRef.spec("customers_src", true)),
                List.of(expand), null, null, null, null);
        var port = new StoreBackedDagSource(store).transformBinding(pipeline, expand).get();
        List<String> streams = from.equals(FromClause.list(FromRef.literal("orders_src.orders")))
                || from.equals(FromClause.list(FromRef.literal("orders_src")))
                ? List.of("orders") : List.of("orders", "customers");
        for (String stream : streams) {
            String key = stream.equals("orders") ? "o_id" : "c_id";
            var event = new io.tapstate.core.event.Envelope(
                    io.tapstate.core.event.Op.UPDATE, 1L, stream,
                    Map.of(key, 1L, "items", List.of("a")),
                    Map.of(key, 2L, "items", List.of("a")), null);
            org.assertj.core.api.Assertions.assertThatCode(() -> port.transform(event))
                    .as("%s via %s", stream, from).doesNotThrowAnyException();
            var deleted = port.transform(new io.tapstate.core.event.Envelope(
                    io.tapstate.core.event.Op.DELETE, 1L, stream, event.before(), null, null));
            assertThat(deleted).singleElement().satisfies(row -> {
                assertThat(row.op()).isEqualTo(io.tapstate.core.event.Op.DELETE);
                assertThat(row.before()).containsEntry(key, 1L);
            });
            assertThatThrownBy(() -> port.transform(new io.tapstate.core.event.Envelope(
                    io.tapstate.core.event.Op.DELETE, 1L, stream, Map.of(key, 1L), null, null)))
                    .isInstanceOf(TapstateException.class)
                    .hasMessageContaining("TS0450007");
            var output = port.transform(event);
            assertThat(output).as("%s via %s", stream, from)
                    .extracting(io.tapstate.core.event.Envelope::op)
                    .containsExactly(io.tapstate.core.event.Op.DELETE, io.tapstate.core.event.Op.INSERT);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "absent, false", "present, true", "generated, true", "dropped, false"
    })
    void aRenameOverwritesTheUnwindParentKeyOnlyWhenItsSourceCanReachIt(
            String region, boolean overwritten) throws Exception {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        List<SourceField> fields = new ArrayList<>(List.of(
                new SourceField("o_id", "bigint", TapstateType.INT64),
                new SourceField("items", "array", TapstateType.ARRAY)));
        if (region.equals("present") || region.equals("dropped")) {
            fields.add(new SourceField("o_region", "varchar", TapstateType.STRING));
        }
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders", fields, List.of("o_id"), List.of())))));
        List<Step> steps = new ArrayList<>();
        String upstream = "orders";
        if (region.equals("generated") || region.equals("dropped")) {
            FieldRule rule = region.equals("generated") ? FieldRule.literal("east") : FieldRule.drop();
            steps.add(Step.inline("prepare", FromClause.list(FromRef.literal(upstream)),
                    new TransformBody.MapProjection(Map.of("o_region", rule)), null));
            upstream = "prepare";
        }
        Step.Inline rename = Step.inline("rename", FromClause.list(FromRef.literal(upstream)),
                new TransformBody.MapProjection(Map.of("o_id", FieldRule.rename("o_region"))), null);
        Step.Inline expand = Step.inline("expand", FromClause.list(FromRef.literal("rename")),
                new TransformBody.Unwind("items", null, false, "sku", null), null);
        steps.add(rename);
        steps.add(expand);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)),
                steps, null, null, null, null);
        var source = new StoreBackedDagSource(store);
        if (overwritten) {
            assertThatThrownBy(() -> source.transformBinding(pipeline, expand))
                    .isInstanceOf(TapstateException.class)
                    .hasMessageContaining("TS0360008");
        } else {
            List<Map<String, String>> items = List.of(Map.of("sku", "same"));
            Map<String, Object> before = new LinkedHashMap<>(Map.of("o_id", 1L, "items", items));
            Map<String, Object> after = new LinkedHashMap<>(Map.of("o_id", 2L, "items", items));
            if (region.equals("dropped")) {
                before.put("o_region", "east");
                after.put("o_region", "east");
            }
            var event = new io.tapstate.core.event.Envelope(io.tapstate.core.event.Op.UPDATE, 1L, "orders",
                    before, after, null);
            for (Step projection : steps.subList(0, steps.size() - 1)) {
                event = source.transformBinding(pipeline, projection).get().transform(event).getFirst();
            }
            assertThat(source.transformBinding(pipeline, expand).get().transform(event))
                    .extracting(io.tapstate.core.event.Envelope::op)
                    .containsExactly(io.tapstate.core.event.Op.DELETE, io.tapstate.core.event.Op.INSERT);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"absent,false", "before,false", "after,false", "after,true"})
    void aRenameAfterJavaScriptChecksActualParentKeyOverwrites(String replacementImage, boolean stableAlias) throws Exception {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders", List.of(
                        new SourceField("o_id", "bigint", TapstateType.INT64),
                        new SourceField("items", "array", TapstateType.ARRAY)), List.of("o_id"), List.of())))));
        String mutation = replacementImage.equals("absent") ? "" : "r." + replacementImage + ".o_region = 'east';";
        Step.Inline script = Step.inline("script", FromClause.list(FromRef.literal("orders")),
                new TransformBody.Js("function process(r, ctx) { " + mutation + " return r; }"), null);
        Map<String, FieldRule> relayRules = new LinkedHashMap<>(Map.of("region", FieldRule.rename("o_region")));
        if (stableAlias) relayRules.put("order_key", FieldRule.computed("after.o_id"));
        Step.Inline relay = Step.inline("relay", FromClause.list(FromRef.literal("script")),
                new TransformBody.MapProjection(relayRules), null);
        Step.Inline rename = Step.inline("rename", FromClause.list(FromRef.literal("relay")),
                new TransformBody.MapProjection(Map.of("o_id", FieldRule.rename("region"))), null);
        Step.Inline expand = Step.inline("expand", FromClause.list(FromRef.literal("rename")),
                new TransformBody.Unwind("items", null, false, "sku", null), null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)),
                List.of(script, relay, rename, expand), null, null, null, null);
        var source = new StoreBackedDagSource(store);
        var items = List.of(Map.of("sku", "same"));
        var update = new io.tapstate.core.event.Envelope(io.tapstate.core.event.Op.UPDATE, 1L, "orders",
                Map.of("o_id", 1L, "items", items), Map.of("o_id", 2L, "items", items), null);
        try (var scriptPort = source.transformBinding(pipeline, script).get();
             var relayPort = source.transformBinding(pipeline, relay).get();
             var renamePort = source.transformBinding(pipeline, rename).get();
             var expandPort = source.transformBinding(pipeline, expand).get()) {
            var relayed = relayPort.transform(scriptPort.transform(update).getFirst()).getFirst();
            if (replacementImage.equals("absent") || stableAlias) {
                String key = stableAlias ? "order_key" : "o_id";
                var events = expandPort.transform(renamePort.transform(relayed).getFirst());
                assertThat(events).extracting(io.tapstate.core.event.Envelope::op)
                        .containsExactly(io.tapstate.core.event.Op.DELETE, io.tapstate.core.event.Op.INSERT);
                assertThat(events.getFirst().before()).containsEntry(key, 1L);
                assertThat(events.getLast().after()).containsEntry(key, 2L);
            } else {
                assertThatThrownBy(() -> renamePort.transform(relayed))
                        .isInstanceOf(TapstateException.class)
                        .hasMessageContaining("TS0360008");
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"DELETE,false", "UPDATE,false", "DELETE,true", "UPDATE,true"})
    void projectionCannotManufactureAnUnwindsBeforeImage(String operation, boolean computed) throws Exception {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("customer", "varchar", TapstateType.STRING)), List.of("id"), List.of())))));
        Step.Inline map = Step.inline("map", FromClause.list(FromRef.literal("orders_src.orders")),
                new TransformBody.MapProjection(Map.of("items", computed
                        ? FieldRule.computed("[after.id]") : FieldRule.literal(List.of("a")))), null);
        Step.Inline rename = Step.inline("rename", FromClause.list(FromRef.literal("map")),
                new TransformBody.MapProjection(Map.of("order_id", FieldRule.rename("id"))), null);
        Step.Inline expand = Step.inline("expand", FromClause.list(FromRef.literal("rename")),
                new TransformBody.Unwind("items", "item_no", false, null, null), null);
        PipelineResource pipeline = new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(map, rename, expand),
                null, null, null, null);
        StoreBackedDagSource source = new StoreBackedDagSource(store);
        var port = source.transformBinding(pipeline, map).get();
        var op = io.tapstate.core.event.Op.valueOf(operation);
        assertThatThrownBy(() -> port.transform(new io.tapstate.core.event.Envelope(op, 1L, "orders",
                Map.of("id", 1L), op == io.tapstate.core.event.Op.UPDATE ? Map.of("id", 1L) : null, null)))
                .isInstanceOf(TapstateException.class)
                .hasMessageContaining("TS0450007");
        assertThat(port.transform(new io.tapstate.core.event.Envelope(op, 1L, "orders",
                Map.of("id", 1L, "customer", "ada"),
                op == io.tapstate.core.event.Op.UPDATE ? Map.of("id", 1L, "customer", "ada") : null,
                null))).hasSize(1);
        PipelineResource ordinary = new PipelineResource("ordinary", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(map), null, null, null, null);
        assertThat(source.transformBinding(ordinary, map).get().transform(
                new io.tapstate.core.event.Envelope(op, 1L, "orders", Map.of("id", 1L),
                        op == io.tapstate.core.event.Op.UPDATE ? Map.of("id", 1L) : null, null))).hasSize(1);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"DELETE", "UPDATE"})
    void completeSourceImagesStayValidAfterEarlierProjection(String operation) throws Exception {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("customer", "varchar", TapstateType.STRING)), List.of("id"), List.of())))));
        Step.Inline drop = Step.inline("drop", FromClause.list(FromRef.literal("orders")),
                new TransformBody.MapProjection(Map.of("customer", FieldRule.drop())), null);
        Step.Inline add = Step.inline("add", FromClause.list(FromRef.literal("drop")),
                new TransformBody.MapProjection(Map.of("items", FieldRule.literal(List.of("a")))), null);
        Step.Inline expand = Step.inline("expand", FromClause.list(FromRef.literal("add")),
                new TransformBody.Unwind("items", "item_no", false, null, null), null);
        PipelineResource pipeline = new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(drop, add, expand), null, null, null, null);
        StoreBackedDagSource source = new StoreBackedDagSource(store);
        var first = source.transformBinding(pipeline, drop).get();
        var second = source.transformBinding(pipeline, add).get();
        var last = source.transformBinding(pipeline, expand).get();
        var op = io.tapstate.core.event.Op.valueOf(operation);
        var event = new io.tapstate.core.event.Envelope(op, 1L, "orders",
                Map.of("id", 1L, "customer", "ada"),
                op == io.tapstate.core.event.Op.UPDATE ? Map.of("id", 1L, "customer", "ada") : null, null);
        org.assertj.core.api.Assertions.assertThatCode(() -> {
            var result = last.transform(second.transform(first.transform(event).getFirst()).getFirst());
            assertThat(result).singleElement().satisfies(row -> {
                assertThat(row.op()).isEqualTo(op);
                assertThat(row.before()).containsEntry("id", 1L).containsEntry("items", "a");
            });
        }).doesNotThrowAnyException();
        assertThatThrownBy(() -> first.transform(new io.tapstate.core.event.Envelope(
                op, 1L, "orders", Map.of("id", 1L),
                op == io.tapstate.core.event.Op.UPDATE ? Map.of("id", 1L) : null, null)))
                .isInstanceOf(TapstateException.class)
                .hasMessageContaining("TS0450007");
        Step.Inline mixed = Step.inline("add", FromClause.list(FromRef.literal("drop"), FromRef.literal("orders")),
                add.body(), null);
        PipelineResource mixedPipeline = new PipelineResource("mixed", null,
                List.of(SourceRef.spec("orders_src", true)), List.of(drop, mixed, expand), null, null, null, null);
        assertThatThrownBy(() -> source.transformBinding(mixedPipeline, mixed))
                .isInstanceOf(TapstateException.class)
                .hasMessageContaining("TS0360008");
    }

    @Test
    void builds_a_real_source_transform_sink_dag_from_the_stored_pipeline() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier("orders_dest"));
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(filter("keep_even", "row.id % 2 == 0", FromRef.literal("orders_src"))),
                null,
                serve(FromRef.literal("keep_even"), sync("sync_1", "orders_dest")),
                null, null));
        discovered(store, "orders_src", "orders");
        OpenRingGenerations.forSources(store, "orders_src");

        DAG dag = new StoreBackedDagSource(store).dagFor("p");

        assertThat(vertexNames(dag))
                .containsExactlyInAnyOrder("orders_src", "keep_even", "serve.sync_1");
        assertThat(edges(dag)).containsExactlyInAnyOrder(
                edge("orders_src", "keep_even"),
                edge("keep_even", "serve.sync_1"));
    }

    @Test
    void building_the_dag_copies_each_read_source_table_into_the_pipelines_own_record() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier("orders_dest"));
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(filter("keep_even", "row.id % 2 == 0", FromRef.literal("orders_src"))),
                null,
                serve(FromRef.literal("keep_even"), sync("sync_1", "orders_dest")),
                null, null));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64)),
                        List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "orders_src");

        new StoreBackedDagSource(store).dagFor("p");

        assertThat(store.derivedSchemas.latest("p", "orders_src.orders"))
                .get()
                .extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL"));
        // Filed under the qualified id, never under the vertex name. This source selects one table, so
        // the graph names its vertex "orders_src" - the assertion above proves the copy does not follow
        // that name, which would go missing the day a second table is selected and read as never
        // recorded rather than as a change.
        assertThat(store.derivedSchemas.latest("p", "orders_src")).isEmpty();
    }

    @Test
    void every_read_table_gets_its_own_copy_matching_its_own_physical_table() {
        // Two sources and three tables between them. The case above reads one table of one source, so
        // it holds for a build that copies whatever it happens to reach first; what a pipeline needs is
        // one copy per table it reads, each matching that table rather than a neighbour of the same
        // shape. A copy missing here is a source node with no recorded shape at all, which reads as a
        // table nobody has discovered - an ordinary state, investigated on the source side.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("shop_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customers")),
                null, null));
        store.artifacts().save(cdcSource("events_src", "events"));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource(
                "three", null,
                List.of(SourceRef.spec("shop_src", true), SourceRef.spec("events_src", true)),
                List.of(Step.inline("all", FromClause.list(
                                FromRef.literal("shop_src.orders"),
                                FromRef.literal("shop_src.customers"),
                                FromRef.literal("events_src.events")),
                        new TransformBody.Union(), null)),
                null,
                serve(FromRef.literal("all"), sync("sync_1", "dest")),
                null, null));
        store.schemas.save(new DiscoveredSourceModel("shop_src", "mysql", 1L, new SourceModel(List.of(
                new SourceTable("orders", List.of(new SourceField("o_id", "bigint", TapstateType.INT64)),
                        List.of("o_id"), List.of()),
                new SourceTable("customers", List.of(
                        new SourceField("c_id", "bigint", TapstateType.INT64),
                        new SourceField("c_name", "varchar", TapstateType.STRING)),
                        List.of("c_id"), List.of())))));
        store.schemas.save(new DiscoveredSourceModel("events_src", "mysql", 1L, new SourceModel(List.of(
                new SourceTable("events", List.of(
                        new SourceField("e_id", "bigint", TapstateType.INT64),
                        new SourceField("kind", "varchar", TapstateType.STRING)),
                        List.of("e_id"), List.of())))));
        OpenRingGenerations.forSources(store, "shop_src", "events_src");

        new StoreBackedDagSource(store).dagFor("three");

        // Each copy carries its own table's columns. Written out per table rather than as three
        // non-empty checks: three copies that all hold the same table would satisfy a count.
        assertThat(store.derivedSchemas.latest("three", "shop_src.orders"))
                .get().extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("o_id", "INT64 NULL"));
        assertThat(store.derivedSchemas.latest("three", "shop_src.customers"))
                .get().extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("c_id", "INT64 NULL", "c_name", "STRING NULL"));
        assertThat(store.derivedSchemas.latest("three", "events_src.events"))
                .get().extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("e_id", "INT64 NULL", "kind", "STRING NULL"));
    }

    @Test
    void rediscovery_alone_leaves_every_nodes_complete_record_unchanged() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        store.artifacts().save(new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("trimmed", FromClause.list(FromRef.literal("orders_src")),
                                new TransformBody.MapProjection(Map.of("region", FieldRule.drop())), null),
                        filter("keep_even", "row.id % 2 == 0", FromRef.literal("trimmed"))),
                new ViewBlock.Inline("order_state", FromRef.literal("keep_even"), "id", null),
                null, null, null));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64),
                                new SourceField("region", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "orders_src");
        new StoreBackedDagSource(store).dagFor("p");
        Map<String, DerivedSchema> before = new LinkedHashMap<>();
        for (String node : List.of("orders_src.orders", "trimmed", "keep_even", "order_state")) {
            DerivedSchema recorded = store.derivedSchemas.latest("p", node).orElseThrow();
            before.put(node, new DerivedSchema(recorded.version(), recorded.schema(), recorded.statement(),
                    recorded.derivedFrom(), recorded.derivedBy()));
        }
        assertThat(before.get("orders_src.orders").schema())
                .containsExactly(Map.entry("id", "INT64 NULL"), Map.entry("region", "STRING NULL"));
        for (String node : List.of("trimmed", "keep_even", "order_state")) {
            assertThat(before.get(node).schema()).containsExactly(Map.entry("id", "INT64 NULL"));
        }

        DiscoveredSourceModel changed = new DiscoveredSourceModel("orders_src", "mysql", 2L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "varchar", TapstateType.STRING),
                                new SourceField("note", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of()))));
        store.schemas.save(changed);

        // A new apply, start or accept intentionally refreshes the records. Rediscovery alone must
        // not: reading a live view of the physical model would change these already recorded nodes.
        assertThat(store.schemas.get("orders_src")).contains(changed);
        before.forEach((node, snapshot) -> {
            DerivedSchema after = store.derivedSchemas.latest("p", node).orElseThrow();
            assertThat(after).as("complete record for %s", node).isEqualTo(snapshot);
            assertThat(after.schema()).as("column order for %s", node)
                    .containsExactlyEntriesOf(snapshot.schema());
        });
    }

    @Test
    void every_step_records_the_model_it_derives_rather_than_only_the_nodes_that_read() {
        // A pipeline with no join in it. A source node is recorded by the copy and a join step by the
        // drift check - two of the eight node kinds - so a pipeline built out of the other six has a
        // recorded model for what it reads and none for anything it does to it. Asserted shape by
        // shape rather than by counting records: a walk that filed its upstream unchanged under each
        // step id would satisfy "every step has one" while saying the dropped column is still there.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier("orders_dest"));
        Map<String, FieldRule> dropRegion = new LinkedHashMap<>();
        dropRegion.put("region", FieldRule.drop());
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("trimmed", FromClause.list(FromRef.literal("orders_src")),
                                new TransformBody.MapProjection(dropRegion), null),
                        filter("keep_even", "row.id % 2 == 0", FromRef.literal("trimmed"))),
                null,
                serve(FromRef.literal("keep_even"), sync("sync_1", "orders_dest")),
                null, null));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64),
                                new SourceField("region", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "orders_src");

        new StoreBackedDagSource(store).dagFor("p");

        assertThat(store.derivedSchemas.latest("p", "orders_src.orders"))
                .get().extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL", "region", "STRING NULL"));
        assertThat(store.derivedSchemas.latest("p", "trimmed"))
                .get().extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL"));
        // A step that reshapes nothing still records. What a reader asks of a step is what the
        // pipeline produces there, and a step with no record answers that nobody ever derived one -
        // which is the same answer a step that failed to derive gives.
        assertThat(store.derivedSchemas.latest("p", "keep_even"))
                .get().extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL"));
    }

    @Test
    void a_view_declared_by_reference_materializes_like_an_inline_one() {
        // The wizard writes this form whenever an author reuses an existing view, so it is not a
        // grammar curiosity: the reference must reach the builder already expanded.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        store.artifacts().save(new ViewResource("order_state", null, "order_id", null, null));
        store.artifacts().save(new PipelineResource(
                "p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Use(null, "order_state", FromRef.literal("orders_src")),
                null, null, null));

        DAG dag = new StoreBackedDagSource(store).dagFor("p");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("orders_src", "route.view.order_state",
                "view.order_state");
        assertThat(edges(dag)).containsExactlyInAnyOrderElementsOf(routed("view.order_state",
                edge("orders_src", "route.view.order_state")));
    }

    @Test
    void a_serve_declared_by_reference_writes_like_an_inline_one() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier("orders_dest"));
        store.artifacts().save(new ServeResource(
                "publish", null, List.of(sync("sync_1", "orders_dest")), null, null, null));
        store.artifacts().save(new PipelineResource(
                "p", null, List.of(SourceRef.spec("orders_src", true)), null, null,
                new ServeBlock.Use(null, "publish", FromRef.literal("orders_src")),
                null, null));
        discovered(store, "orders_src", "orders");

        DAG dag = new StoreBackedDagSource(store).dagFor("p");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("orders_src", "serve.sync_1");
        assertThat(edges(dag)).containsExactly(edge("orders_src", "serve.sync_1"));
    }

    @Test
    void a_view_without_a_managed_store_to_land_in_says_so_by_name() {
        // The store is the deployment's rather than the author's, so its absence is a deployment
        // condition an operator can act on - not an invariant that should crash bare.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(new PipelineResource(
                "p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "id", null),
                null, null, null));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("p"))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code().code())
                        .isEqualTo("TS0360022"));
    }

    @Test
    void aBoundDefaultTargetCannotBeRedirectedByAnAuthoredStoreLabel() {
        for (String bound : List.of("views", "atlas-store")) {
            FakeStorePort store = seededViewPipeline();
            store.artifacts.managedDefault = bound;
            store.artifacts().save(connectionSupplier(bound));
            store.artifacts().save(new SourceResource("forged", new io.tapstate.core.model.Metadata(Map.of("store", "true"), null),
                    "mongodb", Map.of("uri", "mongodb://forged/other"), null, null, null, null));
            List<String> reached = new ArrayList<>();
            var source = new StoreBackedDagSource(store, (id, connector, settings) -> reached.add(id));
            source.dagFor("p");
            assertThat(reached).containsExactly(bound);
        }
    }

    @Test
    void a_declared_view_materializes_into_the_managed_state_store() {
        // No serve block anywhere: declaring the view is the whole instruction, and the store it lands
        // in is the deployment's own rather than anything the pipeline names.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "id", null),
                null, null, null));

        DAG dag = new StoreBackedDagSource(store).dagFor("p");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("orders_src", "route.view.order_state",
                "view.order_state");
        assertThat(edges(dag)).containsExactlyInAnyOrderElementsOf(routed("view.order_state",
                edge("orders_src", "route.view.order_state")));
    }

    @Test
    void a_view_whose_store_is_registered_but_unreachable_says_so_by_its_own_name() {
        // A different condition from "not configured", and deliberately a different code: that one says
        // nobody set the store up, this one says it is set up and not answering. Collapsing them would
        // send an operator to check a configuration that is already correct.
        FakeStorePort store = seededViewPipeline();

        assertThatThrownBy(() -> new StoreBackedDagSource(store, refusing("connection refused")).dagFor("p"))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code().code())
                        .isEqualTo("TS0360023"));
    }

    @Test
    void a_script_carries_the_chain_on_at_the_shape_that_reached_it() {
        // A script settles its own columns while it runs, so nothing can derive what it emits. Left at
        // that, the record stops at the script and stops for everything below it too - the step after
        // it derives from an unknown and is unknown itself - so one script blanks the rest of the
        // pipeline's model. It carries the shape that reached it instead, and says in the record that
        // this is what it did: the columns below a script rest on an assumption the script can break,
        // and a reader has to be able to see which row that assumption entered at.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier("orders_dest"));
        Map<String, FieldRule> dropRegion = new LinkedHashMap<>();
        dropRegion.put("region", FieldRule.drop());
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("scripted", FromClause.list(FromRef.literal("orders_src")),
                                new TransformBody.Js("emit(record)"), null),
                        Step.inline("trimmed", FromClause.list(FromRef.literal("scripted")),
                                new TransformBody.MapProjection(dropRegion), null)),
                null,
                serve(FromRef.literal("trimmed"), sync("sync_1", "orders_dest")),
                null, null));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64),
                                new SourceField("region", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "orders_src");

        new StoreBackedDagSource(store).dagFor("p");

        assertThat(store.derivedSchemas.latest("p", "scripted"))
                .get()
                .extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL", "region", "STRING NULL"));
        // Named as carried rather than derived. Without this the row is indistinguishable from a step
        // that actually works its columns out, and the assumption it rests on disappears.
        assertThat(store.derivedSchemas.latest("p", "scripted"))
                .get()
                .extracting(DerivedSchema::derivedBy)
                .isEqualTo("carried-through-1");
        // The step below it is the point of carrying at all: it derives, and it derives from the
        // carried shape rather than from an unknown.
        assertThat(store.derivedSchemas.latest("p", "trimmed"))
                .get()
                .extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL"));
    }

    @Test
    void a_view_records_a_model_of_its_own_although_it_is_not_a_step() {
        // A view is a block beside the steps rather than one of them, so a walk written as "every
        // transform step" reaches every node but this one - and a node nobody asks about produces no
        // error when its model is missing. It stores the rows it is handed, so what it stores is what
        // reached it, and a reader asking what this pipeline keeps in the managed store is asking here.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        Map<String, FieldRule> dropRegion = new LinkedHashMap<>();
        dropRegion.put("region", FieldRule.drop());
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("trimmed", FromClause.list(FromRef.literal("orders_src")),
                        new TransformBody.MapProjection(dropRegion), null)),
                new ViewBlock.Inline("order_state", FromRef.literal("trimmed"), "id", null),
                null, null, null));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64),
                                new SourceField("region", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of())))));
        OpenRingGenerations.forSources(store, "orders_src");

        new StoreBackedDagSource(store).dagFor("p");

        // The step above it drops a column, so the view's own columns are not the source's. Asserted
        // that way rather than as "the view has a record": a walk that filed what reached the pipeline
        // under the view's id would satisfy the weaker reading while describing rows it never stores.
        assertThat(store.derivedSchemas.latest("p", "order_state"))
                .get()
                .extracting(DerivedSchema::schema)
                .isEqualTo(Map.of("id", "INT64 NULL"));
    }

    @Test
    void a_connector_reporting_a_failed_check_is_what_unreachable_means() {
        // The test above hands in a refusal already formed, so it proves the build asks and propagates --
        // not that a real probe turns a connector's FAILED verdict into this code. Drive the real probe
        // over a tester that answers FAILED, and require the reason to carry what the connector said:
        // an implementation that reports the failure without it sends the operator away with nothing to
        // act on, and would pass an assertion that only looked at the code.
        FakeStorePort store = seededViewPipeline();
        ConnectionTester failing = config -> new ConnectionTestResult(
                config.id(), config.connectorId(), ConnectionTestResult.Outcome.FAILED,
                List.of(new ConnectionTestItem("reachable", ConnectionTestItem.Status.FAILED,
                        "connection refused by mongo:27017", null, null, null)),
                0L);

        assertThatThrownBy(() -> new StoreBackedDagSource(
                store, StoreReachability.probing(failing, Duration.ofSeconds(5))).dagFor("p"))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> {
                    TapstateException coded = (TapstateException) e;
                    assertThat(coded.code().code()).isEqualTo("TS0360023");
                    assertThat(String.valueOf(coded.args().get("reason")))
                            .as("what the connector said, carried through to the operator")
                            .contains("connection refused by mongo:27017");
                });
    }

    @Test
    void a_connector_that_passes_lets_the_pipeline_build() {
        // The real probe's other direction: without this, a probing() that threw unconditionally would
        // satisfy every refusal test above while breaking every working deployment.
        FakeStorePort store = seededViewPipeline();
        ConnectionTester passing = config -> new ConnectionTestResult(
                config.id(), config.connectorId(), ConnectionTestResult.Outcome.PASSED, List.of(), 0L);

        DAG dag = new StoreBackedDagSource(
                store, StoreReachability.probing(passing, Duration.ofSeconds(5))).dagFor("p");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("orders_src", "route.view.order_state",
                "view.order_state");
    }

    @Test
    void a_store_that_never_answers_is_given_up_on_rather_than_waited_out() {
        // The requirement is a diagnosis, not a hang: a connector's own test carries no deadline, so a
        // store that accepts the connection and then goes quiet would otherwise park the start forever.
        // Asserting the elapsed time is what discriminates -- a probe with no bound still produces this
        // exact exception eventually, and a test that only checked the code would pass on it.
        FakeStorePort store = seededViewPipeline();
        StoreReachability neverAnswers = (id, connectorId, settings) -> {
            try {
                Thread.sleep(Duration.ofMinutes(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };

        long startedAt = System.nanoTime();
        assertThatThrownBy(() -> new StoreBackedDagSource(
                store, StoreReachability.bounded(neverAnswers, Duration.ofMillis(200))).dagFor("p"))
                .isInstanceOf(TapstateException.class)
                .satisfies(e -> assertThat(((TapstateException) e).code().code())
                        .isEqualTo("TS0360023"));
        assertThat(Duration.ofNanos(System.nanoTime() - startedAt))
                .as("the start gave up on its own rather than waiting for the probe")
                .isLessThan(Duration.ofMinutes(1));
    }

    @Test
    void giving_up_actually_interrupts_the_probe_rather_than_abandoning_it() throws InterruptedException {
        // Giving up on the answer and giving up on the work are different things, and only the second
        // frees the thread. Left un-interrupted, a probe against a store that never replies keeps running
        // for as long as its connector takes -- invisible, because the caller already returned. Asserting
        // the timeout alone cannot see that: it passes identically either way.
        FakeStorePort store = seededViewPipeline();
        java.util.concurrent.CountDownLatch interrupted = new java.util.concurrent.CountDownLatch(1);
        StoreReachability neverAnswers = (id, connectorId, settings) -> {
            try {
                Thread.sleep(Duration.ofMinutes(5));
            } catch (InterruptedException e) {
                interrupted.countDown();
                Thread.currentThread().interrupt();
            }
        };

        assertThatThrownBy(() -> new StoreBackedDagSource(
                store, StoreReachability.bounded(neverAnswers, Duration.ofMillis(200))).dagFor("p"))
                .isInstanceOf(TapstateException.class);

        assertThat(interrupted.await(5, java.util.concurrent.TimeUnit.SECONDS))
                .as("the probe was interrupted, not merely left behind")
                .isTrue();
    }

    @Test
    void a_store_that_answers_is_not_refused() {
        // The refusals above are worth nothing if the healthy case does not pass them: a probe wired to
        // reject everything would satisfy both of them and break every working deployment.
        FakeStorePort store = seededViewPipeline();

        DAG dag = new StoreBackedDagSource(store, StoreReachability.assumingReachable()).dagFor("p");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("orders_src", "route.view.order_state",
                "view.order_state");
    }

    /** A pipeline whose only instruction is a view, with the managed store registered and plain. */
    private FakeStorePort seededViewPipeline() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        store.artifacts().save(new PipelineResource(
                "p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "id", null),
                null, null, null));
        return store;
    }

    /** A reachability check that reports the store unreachable for the given reason. */
    private static StoreReachability refusing(String reason) {
        return (id, connectorId, settings) -> {
            throw new TapstateException(ActuationError.VIEW_STORE_UNREACHABLE,
                    Map.of("store", id, "reason", reason), null);
        };
    }

    @Test
    void builds_a_job_for_a_source_that_reads_no_chain_of_its_own() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier("orders_dest"));
        store.artifacts().save(new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                null,
                null,
                serve(FromRef.literal("orders_src"), sync("sync_1", "orders_dest")),
                null, null));
        discovered(store, "orders_src", "orders");

        // No chain record: a graph may be inspected before its capture opens anything. A source with no
        // buffered rows and no ring writer still builds; its absent generation orders nothing.
        DAG dag = new StoreBackedDagSource(store).dagFor("p");

        assertThat(vertexNames(dag)).contains("orders_src");
    }

    @Test
    void refuses_legacy_aggregate_progress_before_a_multi_sink_dag_can_run() {
        FakeStorePort store = new FakeStorePort();
        SourceResource source = cdcSource("orders_src", "orders");
        PipelineResource pipeline = new PipelineResource(
                "p", null,
                List.of(SourceRef.spec("orders_src", true)),
                null,
                null,
                serve(
                        FromRef.literal("orders_src"),
                        sync("fast", "fast_dest"),
                        sync("slow", "slow_dest")),
                null, null);
        store.artifacts().save(source);
        store.artifacts().save(connectionSupplier("fast_dest"));
        store.artifacts().save(connectionSupplier("slow_dest"));
        store.artifacts().save(pipeline);
        discovered(store, "orders_src", "orders");
        String chain = SourceCaptureResolution.of(source).chainId().value();
        store.meta().create(chain, null);
        store.meta().advanceSinkAcked(
                chain, SOURCE_NODE, "orders", new ChainPosition(new SourceOrder(1, 100), "t100"));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("p"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code())
                        .isEqualTo(IoError.SINK_WRITER_PROGRESS_AMBIGUOUS));
        assertThat(store.meta().ringDoneThrough(chain, SOURCE_NODE))
                .containsEntry("orders", 100L);
    }

    @Test
    void a_multi_sink_pipeline_cleared_of_its_legacy_progress_can_run_again() {
        FakeStorePort store = new FakeStorePort();
        String chain = servedBy(store, "fast", "slow");
        store.meta().advanceSinkAcked(
                chain, SOURCE_NODE, "orders", new ChainPosition(new SourceOrder(1, 100), "t100"));
        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("p"))
                .isInstanceOf(TapstateException.class);

        // Clearing what the pipeline holds on the chain is the store's half of loading it all again.
        store.meta().detachConsumer(chain, "p");

        assertThat(vertexNames(new StoreBackedDagSource(store).dagFor("p"))).contains("orders_src");
    }

    @Test
    void a_single_sink_resumes_from_progress_it_alone_can_have_made() {
        FakeStorePort store = new FakeStorePort();
        String chain = servedBy(store, "only");
        store.meta().advanceSinkAcked(
                chain, SOURCE_NODE, "orders", new ChainPosition(new SourceOrder(1, 100), "t100"));

        assertThat(vertexNames(new StoreBackedDagSource(store).dagFor("p"))).contains("orders_src");
    }

    @Test
    void a_position_at_the_loads_seam_is_no_progress_that_two_sinks_could_disagree_on() {
        FakeStorePort store = new FakeStorePort();
        String chain = servedBy(store, "fast", "slow");
        // Where a direct channel's capture records the load's seam before any run of its sinks has begun.
        store.meta().advanceSinkAcked(chain, SOURCE_NODE, new ChainPosition(SourceOrder.snapshotRow(1), "seam"));

        assertThat(vertexNames(new StoreBackedDagSource(store).dagFor("p"))).contains("orders_src");
    }

    @Test
    void a_ring_cursor_alone_is_no_progress_that_two_sinks_could_disagree_on() {
        FakeStorePort store = new FakeStorePort();
        String chain = servedBy(store, "fast", "slow");
        store.meta().startRingAfter(chain, SOURCE_NODE, "orders", 40);

        assertThat(vertexNames(new StoreBackedDagSource(store).dagFor("p"))).contains("orders_src");
    }

    @Test
    void a_load_marked_finished_for_every_sink_at_once_is_refused_like_a_position() {
        FakeStorePort store = new FakeStorePort();
        String chain = servedBy(store, "fast", "slow");
        store.meta().markSnapshotComplete(chain, SOURCE_NODE, "orders");

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("p"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code())
                        .isEqualTo(IoError.SINK_WRITER_PROGRESS_AMBIGUOUS));
    }

    @Test
    void progress_kept_writer_by_writer_is_not_mistaken_for_legacy_progress() {
        FakeStorePort store = new FakeStorePort();
        String chain = servedBy(store, "fast", "slow");
        store.meta().advanceSinkAcked(
                chain, SOURCE_NODE, "orders", new ChainPosition(new SourceOrder(1, 100), "t100"));
        store.meta().beginWriterRun(
                chain, SOURCE_NODE, "g1", Map.of("orders", List.of("serve.fast#0", "serve.slow#0")));

        assertThat(vertexNames(new StoreBackedDagSource(store).dagFor("p"))).contains("orders_src");
    }

    /** Where pipeline {@code p} keeps what it read from orders_src: under that source node's own name. */
    private static final String SOURCE_NODE = SrsConsumerId.of("p", "orders_src").value();

    /** Pipeline {@code p} reading orders_src into one serve sink per name, its chain created; answers the chain. */
    private static String servedBy(FakeStorePort store, String... sinks) {
        SourceResource source = cdcSource("orders_src", "orders");
        SyncElement[] elements = new SyncElement[sinks.length];
        for (int i = 0; i < sinks.length; i++) {
            elements[i] = sync(sinks[i], sinks[i] + "_dest");
            store.artifacts().save(connectionSupplier(sinks[i] + "_dest"));
        }
        store.artifacts().save(source);
        store.artifacts().save(new PipelineResource(
                "p", null, List.of(SourceRef.spec("orders_src", true)), null, null,
                serve(FromRef.literal("orders_src"), elements), null, null));
        discovered(store, "orders_src", "orders");
        String chain = SourceCaptureResolution.of(source).chainId().value();
        store.meta().create(chain, null);
        return chain;
    }

    @Test
    void expands_a_multi_table_source_into_one_source_vertex_per_table() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("multi_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null));
        store.artifacts().save(connectionSupplier("orders_dest"));
        store.artifacts().save(new PipelineResource(
                "multi", null, List.of(SourceRef.spec("multi_src", true)), null, null,
                serve(FromRef.literal("multi_src"), sync("sync_1", "orders_dest")), null, null));
        discovered(store, "multi_src", "orders", "customers");

        DAG dag = new StoreBackedDagSource(store).dagFor("multi");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder(
                "multi_src.orders", "multi_src.customers", "route.serve.sync_1", "serve.sync_1");
        assertThat(edges(dag)).containsExactlyInAnyOrderElementsOf(routed("serve.sync_1",
                edge("multi_src.orders", "route.serve.sync_1"),
                "multi_src.customers->route.serve.sync_1#0,1"));
    }

    @Test
    void two_keyless_tables_renamed_into_one_target_table_are_written_by_one_writer() {
        // Written into one table, two keyless tables leave nothing to tell that table's rows apart by, so one
        // writer writes them all. Written into two - as in the case above - each table's rows go to a writer of
        // their own and the sink runs wide. What decides it is the table a stream lands in, not the stream.
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("multi_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders_eu"), TableRef.literal("orders_us")), null, null));
        store.artifacts().save(connectionSupplier("orders_dest"));
        RenameSpec intoOne = new RenameSpec(Map.of("orders_eu", "orders", "orders_us", "orders"), null, null, null);
        store.artifacts().save(new PipelineResource(
                "merged", null, List.of(SourceRef.spec("multi_src", true)), null, null,
                serve(FromRef.literal("multi_src"), new SyncElement("sync_1", "orders_dest", null, intoOne, null)),
                null, null));
        discovered(store, "multi_src", "orders_eu", "orders_us");

        DAG dag = new StoreBackedDagSource(store).dagFor("merged");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder(
                "multi_src.orders_eu", "multi_src.orders_us", "serve.sync_1");
    }

    @Test
    void a_view_asking_for_one_writer_runs_it_with_no_router() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        store.artifacts().save(new PipelineResource(
                "p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "id", null,
                        new ExecutionSpec(1, null)),
                null, null, null));

        DAG dag = new StoreBackedDagSource(store).dagFor("p");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("orders_src", "view.order_state");
    }

    @Test
    void keeps_an_explicit_multi_table_serve_subset_on_one_sink_path() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("multi_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null));
        store.artifacts().save(connectionSupplier("orders_dest"));
        store.artifacts().save(new PipelineResource(
                "multi_subset", null, List.of(SourceRef.bare("multi_src")), null, null,
                new ServeBlock.Inline(
                        "serve",
                        FromClause.list(
                                FromRef.literal("multi_src.orders"),
                                FromRef.literal("multi_src.customers")),
                        List.of(sync("sync_1", "orders_dest")), null, null),
                null, null));
        discovered(store, "multi_src", "orders", "customers");

        DAG dag = new StoreBackedDagSource(store).dagFor("multi_subset");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder(
                "multi_src.orders", "multi_src.customers", "route.serve.sync_1", "serve.sync_1");
        assertThat(edges(dag)).containsExactlyInAnyOrderElementsOf(routed("serve.sync_1",
                edge("multi_src.orders", "route.serve.sync_1"),
                "multi_src.customers->route.serve.sync_1#0,1"));
    }

    @Test
    void omitted_tables_expand_to_the_latest_discovered_source_schema() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("all_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, null, null, null));
        store.schemas.save(new DiscoveredSourceModel("all_src", "mysql", 1L, new SourceModel(List.of(
                new SourceTable("orders", List.of(), List.of(), List.of()),
                new SourceTable("customers", List.of(), List.of(), List.of())))));
        store.artifacts().save(connectionSupplier("all_dest"));
        store.artifacts().save(new PipelineResource(
                "all", null, List.of(SourceRef.spec("all_src", true)), null, null,
                serve(FromRef.literal("all_src"), sync("sync_1", "all_dest")), null, null));

        DAG dag = new StoreBackedDagSource(store).dagFor("all");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder(
                "all_src.orders", "all_src.customers", "route.serve.sync_1", "serve.sync_1");
        assertThat(edges(dag)).containsExactlyInAnyOrderElementsOf(routed("serve.sync_1",
                edge("all_src.orders", "route.serve.sync_1"),
                "all_src.customers->route.serve.sync_1#0,1"));
    }

    @Test
    void from_regex_expands_selected_source_tables_instead_of_failing_the_dag_build() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("players_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC,
                List.of(TableRef.literal("Player"), TableRef.literal("PlayerCard"), TableRef.literal("Orders")), null, null));
        store.artifacts().save(connectionSupplier("players_dest"));
        store.artifacts().save(new PipelineResource(
                "players", null, List.of(SourceRef.spec("players_src", true)), null, null,
                serve(FromRef.regex("Player.*"), sync("sync_1", "players_dest")), null, null));
        discovered(store, "players_src", "Player", "PlayerCard", "Orders");

        DAG dag = new StoreBackedDagSource(store).dagFor("players");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder(
                "players_src.Player", "players_src.PlayerCard", "route.serve.sync_1", "serve.sync_1");
        assertThat(edges(dag)).containsExactlyInAnyOrderElementsOf(routed("serve.sync_1",
                edge("players_src.Player", "route.serve.sync_1"),
                "players_src.PlayerCard->route.serve.sync_1#0,1"));
    }

    @Test
    void qualified_from_regex_reaches_a_single_selected_table() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource(
                "selected", null, List.of(SourceRef.spec("src", true)), null, null,
                serve(FromRef.regex("src\\.orders"), sync("sync_1", "dest")), null, null));
        discovered(store, "src", "orders", "customers");

        DAG dag = new StoreBackedDagSource(store).dagFor("selected");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("src", "serve.sync_1");
        assertThat(edges(dag)).containsExactly(edge("src", "serve.sync_1"));
    }

    @Test
    void aSourceWithNoReferencedTableOpensNoVertex() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("src_a", "orders"));
        store.artifacts().save(cdcSource("src_b", "customers"));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource(
                "selected", null, List.of(SourceRef.spec("src_a", true), SourceRef.spec("src_b", true)),
                null, null, serve(FromRef.literal("orders"), sync("sync_1", "dest")), null, null));
        discovered(store, "src_a", "orders");
        discovered(store, "src_b", "customers");

        DAG dag = new StoreBackedDagSource(store).dagFor("selected");

        assertThat(vertexNames(dag)).containsExactlyInAnyOrder("src_a", "serve.sync_1");
    }

    @Test
    void rejects_an_unqualified_table_selected_by_two_sources() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("src_a", "orders"));
        store.artifacts().save(cdcSource("src_b", "orders"));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource(
                "ambiguous", null, List.of(SourceRef.spec("src_a", true), SourceRef.spec("src_b", true)), null, null,
                serve(FromRef.literal("orders"), sync("sync_1", "dest")), null, null));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("ambiguous"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> assertThat(((TapstateException) thrown).code().code())
                        .isEqualTo("TS0360009"));
    }

    @Test
    void rejects_a_qualified_reference_to_a_table_not_selected_by_its_source() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("src_a", "orders"));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource(
                "missing", null, List.of(SourceRef.spec("src_a", true)), null, null,
                serve(FromRef.literal("src_a.customers"), sync("sync_1", "dest")), null, null));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("missing"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> {
                    TapstateException coded = (TapstateException) thrown;
                    assertThat(coded.code().code()).isEqualTo("TS0360005");
                    assertThat(coded.args()).containsEntry("source", "src_a");
                    assertThat(coded.args()).containsEntry("table", "customers");
                });
    }

    @Test
    void reports_a_coded_error_when_the_pipeline_artifact_is_absent() {
        FakeStorePort store = new FakeStorePort();

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("ghost"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> {
                    TapstateException coded = (TapstateException) thrown;
                    assertThat(coded.code().code()).isEqualTo("TS0360002");
                    assertThat(coded.args()).containsEntry("pipeline", "ghost");
                });
    }

    @Test
    void reports_a_coded_error_when_the_artifact_is_not_a_pipeline() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("orders_src"))
                .isInstanceOf(TapstateException.class)
                .satisfies(thrown -> {
                    TapstateException coded = (TapstateException) thrown;
                    assertThat(coded.code().code()).isEqualTo("TS0360003");
                    assertThat(coded.args()).containsEntry("pipeline", "orders_src");
                    assertThat(coded.args()).containsEntry("kind", "source");
                });
    }

    /**
     * The connectors a pipeline's sinks open are what every member a run takes part on must be able to load: each
     * sync element's target source's, and the managed store's a view materializes into. The source it reads from
     * is not among them - its connector is opened by the capture, on one member only - and a start carries the
     * same set it was worked out from, taken from the artifacts the start froze.
     */
    @Test
    void the_connectors_a_start_needs_on_every_member_are_its_sync_targets_and_its_views_store() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("orders_src", "orders"));
        store.artifacts().save(new SourceResource("orders_dest", null, "postgres", Map.of("host", "d"),
                null, null, null, null));
        store.artifacts().save(new SourceResource("orders_copy", null, "oracle", Map.of("host", "e"),
                null, null, null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                Map.of("uri", "m"), null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true)),
                null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "id", null),
                serve(FromRef.literal("order_state"), sync("sync_1", "orders_dest"), sync("sync_2", "orders_copy")),
                null, null));
        store.schemas.save(new DiscoveredSourceModel("orders_src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())))));
        StoreBackedDagSource source = new StoreBackedDagSource(store);

        Map<String, String> bySink = Map.of(
                "view.order_state", "mongodb", "serve.sync_1", "postgres", "serve.sync_2", "oracle");
        assertThat(source.sinkConnectors("p")).containsExactlyInAnyOrderEntriesOf(bySink);
        assertThat(source.prepareStart("p", "tapstate").sinkConnectors()).isEqualTo(bySink);
    }

    /**
     * How wide a run is worked out when its start is planned, which a start does before it opens anything for the
     * run: a width it cannot honour is refused there, and nothing is left to build. Refused only while building the
     * topology, it would already have opened the capture the topology reads from.
     */
    @Test
    void aWidthTheRunCannotHonourIsRefusedWhenItsStartIsPlanned() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("src", "orders"));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource("too_wide", null, List.of(SourceRef.spec("src", true)),
                List.of(Step.inline("w", FromClause.list(FromRef.literal("orders")), new TransformBody.Filter("true"),
                        new ExecutionSpec(1000, null), null)),
                null, serve(FromRef.literal("w"), sync("sync_1", "dest")), null, null));
        // Keyed, so the rows reaching the step could be spread by key: what is refused is the width alone.
        store.schemas.save(new DiscoveredSourceModel("src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders",
                        List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())))));

        DagSource.StartPreparation prepared = new StoreBackedDagSource(store).prepareStart("too_wide", "tapstate");

        assertThatThrownBy(prepared::plan)
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ActuationError.NO_SAFE_PARALLELISM);
                    assertThat(refused.args()).containsEntry("node", "w").containsEntry("requested", 1000);
                });
    }

    @Test
    void operatorPreparationAndTheDeferredTopologyKeepTheSameOriginalMembers() {
        FakeStorePort store = new FakeStorePort();
        store.artifacts().save(cdcSource("src", "orders")); store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("src", true)), null,
                null, serve(FromRef.literal("src"), sync("sync", "dest")), null, null));
        store.schemas.save(new DiscoveredSourceModel("src", "mysql", 1L,
                new SourceModel(List.of(new SourceTable("orders", List.of(new SourceField("id", "bigint", TapstateType.INT64)),
                        List.of("id"), List.of())))));
        var members = new java.util.ArrayList<>(List.of("node-a", "node-b"));
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var source = new StoreBackedDagSource(store, io.tapstate.runtime.engine.nest.NestSettings.defaults(),
                StoreReachability.assumingReachable(), io.tapstate.runtime.srs.SourcePlacement.anyMember(),
                () -> { reads.incrementAndGet(); return members; }, io.tapstate.core.lifecycle.ParallelismBudget.DEFAULTS);
        var planned = source.prepareStart("p", "tapstate").plan();
        assertThat(planned.members()).containsExactly("node-a", "node-b");
        members.clear(); members.add("replacement");
        assertThat(planned.build(null).planned().members()).containsExactly("node-a", "node-b");
        assertThat(planned.members()).containsExactly("node-a", "node-b"); assertThat(reads.get()).isOne();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"src.orders", "unrelated"})
    void discoveredDottedReservationsDecideQualifiedCollisionBeforeBinding(String discoveredTable) {
        var store = new FakeStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("items")), null, null));
        store.artifacts().save(new SourceResource("other", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.regex("src[.]orders|unrelated")), null, null));
        store.artifacts().save(connectionSupplier("dest"));
        store.artifacts().save(connectionSupplier(ViewTargetResolver.STATE_STORE_SOURCE_ID));
        var rule = new RenameSpec(Map.of("src.orders", "live_items"), null, "live_", null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("src"), SourceRef.bare("other")), null,
                new ViewBlock.Inline("separate", FromRef.literal("other"), "id", null),
                serve(FromRef.literal("src"), new SyncElement("sink", "dest", null, rule, null)), null, null);
        store.artifacts().save(pipeline);
        discovered(store, "src", "orders", "items");
        discovered(store, "other", discoveredTable);
        var bound = new java.util.ArrayList<String>();
        var bindCalls = new java.util.concurrent.atomic.AtomicInteger();
        var binder = new StoreBackedDagSource.SinkWriterBinder() {
            @Override public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(String connector,
                    Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode, io.tapstate.spi.sink.DdlPolicy ddl,
                    io.tapstate.spi.sink.TargetTable table, io.tapstate.core.model.PipelineNode node) {
                bindCalls.incrementAndGet();
                if (table != null) bound.add(table.name());
                return () -> null;
            }
            @Override public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(String connector,
                    Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode, io.tapstate.spi.sink.DdlPolicy ddl,
                    Map<String, io.tapstate.spi.sink.TargetTable> tables, io.tapstate.core.model.PipelineNode node) {
                bindCalls.incrementAndGet();
                tables.values().forEach(table -> bound.add(table.name()));
                return () -> null;
            }
        };
        var source = new StoreBackedDagSource(store, binder);
        if (discoveredTable.equals("src.orders")) {
            assertThat(source.writeTargets(pipeline)).filteredOn(target -> target.kind()
                    == io.tapstate.control.core.PipelineWriteTargets.WriteTarget.Kind.SYNC)
                    .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table)
                    .containsExactlyInAnyOrder("live_orders", "live_items");
            assertThatThrownBy(() -> source.dagFor("p")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ActuationError.VIEW_KEY_NOT_FEED_IDENTITY));
            assertThat(bound).isEmpty();
            assertThat(bindCalls.get()).isZero();
            store.artifacts().save(new PipelineResource("p", null, pipeline.sources(), null,
                    new ViewBlock.Inline("separate", FromRef.regex(".*"), "id", null), pipeline.serve(), null, null));
            assertThatThrownBy(() -> source.dagFor("p")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(ActuationError.VIEW_FED_BY_MANY_TABLES));
            assertThat(bindCalls.get()).isZero();
            var runnable = new PipelineResource("p", null, pipeline.sources(),
                    List.of(Step.inline("separate", FromClause.list(FromRef.literal("other")), new TransformBody.Filter("true"), null)),
                    null, pipeline.serve(), null, null);
            store.artifacts().save(runnable);
            source.dagFor("p");
            assertThat(bound).containsExactlyInAnyOrder("live_orders", "live_items");
        } else {
            assertThatThrownBy(() -> source.dagFor("p")).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION));
        }
        if (!discoveredTable.equals("src.orders")) {
            assertThat(bound).isEmpty();
            assertThat(bindCalls.get()).isZero();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"missing", "src.orders", "unrelated"})
    void keyedPublicationPreservesUnresolvedSiblingDiscovery(String sibling) {
        var store = new InMemoryStorePort();
        var parser = new io.tapstate.core.dsl.DslParser();
        for (String document : List.of(
                "version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\nconfig: {host: h}\ntables: [orders, items]\n",
                "version: tapstate/v1\nkind: source\nid: other\nconnector: mysql\nmode: cdc\nconfig: {host: h}\ntables: ['/src[.]orders|unrelated/']\n",
                "version: tapstate/v1\nkind: source\nid: dest\nconnector: mongodb\nconfig: {uri: u}\n")) store.artifacts().save(parser.parse(document));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                Map.of("uri", "u"), null, null, null, null));
        var before = store.artifacts().list();
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64));
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1L, new SourceModel(List.of("orders", "items").stream()
                .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
        if (!sibling.equals("missing")) store.schemas().save(new DiscoveredSourceModel("other", "mysql", 1L,
                new SourceModel(List.of(new SourceTable(sibling, fields, List.of("id"), List.of())))));
        var graph = new io.tapstate.spi.store.PipelineDraft.Graph(List.of(
                new io.tapstate.spi.store.PipelineDraft.Node("src", "source", "src", "orders", Map.of("tables", List.of("orders", "items")), Map.of("sourceSrs", true)),
                new io.tapstate.spi.store.PipelineDraft.Node("other", "source", "other", "/src[.]orders|unrelated/", Map.of(), Map.of("sourceSrs", true)),
                new io.tapstate.spi.store.PipelineDraft.Node("view", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                new io.tapstate.spi.store.PipelineDraft.Node("target", "target", "dest", null,
                        Map.of("rename", Map.of("prefix", "live_"), "tableMappings", List.of(Map.of("sourceTable", "src.orders", "targetTable", "live_items")),
                                "matchFields", List.of("id")), Map.of())),
                List.of(new io.tapstate.spi.store.PipelineDraft.Edge("o-v", "other", "view"),
                        new io.tapstate.spi.store.PipelineDraft.Edge("s-t", "src", "target")), new io.tapstate.spi.store.PipelineDraft.Viewport(0, 0, 1));
        var draft = new io.tapstate.spi.store.PipelineDraft("p", 1, 1, io.tapstate.spi.store.PipelineDraft.Mode.DAG,
                "P", null, graph, null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        var drafts = org.mockito.Mockito.mock(io.tapstate.spi.store.PipelineDraftStore.class);
        org.mockito.Mockito.when(drafts.get("p")).thenReturn(java.util.Optional.of(draft));
        org.mockito.Mockito.when(drafts.publishWithGeneration(org.mockito.Mockito.any())).thenAnswer(call -> {
            io.tapstate.spi.store.PipelineDraft.Publication publication = call.getArgument(0);
            store.artifacts().save(publication.artifact());
            return new io.tapstate.spi.store.PipelineDraftStore.Published(io.tapstate.spi.store.PipelineDraftMutation.PUBLISHED, 0L);
        });
        var audit = new io.tapstate.control.core.AuditGate(record -> {}, java.time.Clock.systemUTC());
        var apply = new io.tapstate.control.core.ApplyService(io.tapstate.core.catalog.TapstateCatalog::load,
                store.artifacts(), audit, store.schemas(), io.tapstate.control.core.PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
        var service = new io.tapstate.control.core.PipelineDraftService(drafts, audit, apply);
        if (sibling.equals("src.orders")) {
            service.publish("p", 1, null, "author");
            assertThat(store.artifacts().get("p")).isPresent();
        } else {
            assertThatThrownBy(() -> service.publish("p", 1, null, "author")).isInstanceOfSatisfying(TapstateException.class, error -> {
                if (sibling.equals("missing")) {
                    assertThat(error.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED);
                    assertThat(error.args()).containsEntry("source", "other");
                } else assertThat(error.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION);
            });
            org.mockito.Mockito.verify(drafts, org.mockito.Mockito.never()).publishWithGeneration(org.mockito.Mockito.any());
            assertThat(store.artifacts().get("p")).isEmpty();
            assertThat(store.artifacts().list()).containsExactlyInAnyOrderElementsOf(before);
        }
    }

    // ---- fixtures ----------------------------------------------------------------------

    private static SourceResource cdcSource(String id, String table) {
        return new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal(table)), null, null);
    }

    private static SourceResource connectionSupplier(String id) {
        return new SourceResource(id, null, "mysql", Map.of("host", "d"), null, null, null, null);
    }

    private static ServeBlock serve(FromRef from, SyncElement... sync) {
        return new ServeBlock.Inline(null, from, List.of(sync), null, null);
    }

    private static SyncElement sync(String id, String source) {
        return new SyncElement(id, source, null, null, null);
    }

    private static Step filter(String id, String expr, FromRef... from) {
        return Step.inline(id, FromClause.list(from), new TransformBody.Filter(expr), null);
    }

    /** Persists the source model a production sync start requires before constructing its DAG. */
    private static void discovered(FakeStorePort store, String sourceId, String... tables) {
        List<SourceTable> discovered = new ArrayList<>();
        for (String table : tables) {
            discovered.add(new SourceTable(table, List.of(), List.of(), List.of()));
        }
        store.schemas.save(new DiscoveredSourceModel(
                sourceId, "mysql", 1L, new SourceModel(discovered)));
    }

    private static List<String> vertexNames(DAG dag) {
        List<String> names = new ArrayList<>();
        for (Vertex v : dag) {
            names.add(v.getName());
        }
        return names;
    }

    /** All edges as {@code "src->dest#srcOrd,destOrd"} strings, for order-insensitive assertions. */
    private static List<String> edges(DAG dag) {
        List<String> out = new ArrayList<>();
        for (Vertex v : dag) {
            for (Edge e : dag.getOutboundEdges(v.getName())) {
                out.add(e.getSourceName() + "->" + e.getDestName()
                        + "#" + e.getSourceOrdinal() + "," + e.getDestOrdinal());
            }
        }
        return out;
    }

    private static String edge(String src, String dest) {
        return src + "->" + dest + "#0,0";
    }

    /**
     * {@code into} - the edges reaching the router in front of {@code sink} - and the two edges from that router
     * into the sink: a sink running several writers reads through a router of its own, which spreads a keyed
     * table's snapshot rows over the writers and sends everything else to the writer its key belongs to.
     */
    private static List<String> routed(String sink, String... into) {
        List<String> all = new ArrayList<>(List.of(into));
        all.add(edge("route." + sink, sink));
        all.add("route." + sink + "->" + sink + "#1,1");
        return all;
    }

    /** In-memory artifact store keyed by top-level id; the other sub-stores are not exercised. */
    private static final class FakeArtifactStore implements ArtifactStore {
        private String managedDefault;
        @Override public Optional<String> managedDefaultSourceId() { return Optional.ofNullable(managedDefault); }

        private final Map<String, Resource> byId = new LinkedHashMap<>();

        @Override
        public void saveAll(List<Resource> artifacts) {
            for (Resource artifact : artifacts) {
                byId.put(artifact.id(), artifact);
            }
        }

        @Override
        public Optional<Resource> get(String id) {
            return Optional.ofNullable(byId.get(id));
        }

        @Override
        public List<Resource> list() {
            return List.copyOf(byId.values());
        }
    }

    /** A {@link StorePort} exposing only a real artifact store; every other sub-store is out of scope here. */
    private static final class FakeStorePort implements StorePort {

        private final FakeArtifactStore artifacts = new FakeArtifactStore();
        private final InMemorySchemaStore schemas = new InMemorySchemaStore();

        @Override
        public ArtifactStore artifacts() {
            return artifacts;
        }

        @Override
        public StateStore state() {
            throw new UnsupportedOperationException();
        }

        @Override
        public DesiredStore desired() {
            throw new UnsupportedOperationException();
        }

        @Override
        public CatalogStore catalog() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SchemaStore schemas() {
            return schemas;
        }

        @Override
        public ConnectorRegistry connectors() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorCatalogStore connectorCatalog() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectorSpecStore connectorSpecs() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ConnectionTestResultStore connectionTestResults() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ObservationStore observations() {
            throw new UnsupportedOperationException();
        }

        @Override
        public io.tapstate.spi.store.RateHistoryStore rateHistory() {
            throw new UnsupportedOperationException();
        }

        @Override
        public PipelineLayoutStore layouts() {
            throw new UnsupportedOperationException();
        }

        private final SrsMetaStore meta = new InMemorySrsMetaStore();
        private final SrsLogStore srsLog = new InMemorySrsLogStore();
        private final InMemoryDerivedSchemaStore derivedSchemas = new InMemoryDerivedSchemaStore();
        private final InMemoryKeyedStateStore keyedState = new InMemoryKeyedStateStore();
        private final InMemoryNestDeadLetterStore nestDeadLetters = new InMemoryNestDeadLetterStore();

        @Override
        public SrsMetaStore meta() {
            return meta;
        }

        @Override
        public SrsLogStore srsLog() {
            return srsLog;
        }

        @Override
        public io.tapstate.spi.store.DerivedSchemaStore derivedSchemas() {
            return derivedSchemas;
        }

        @Override
        public io.tapstate.spi.store.KeyedStateStore keyedState() {
            return keyedState;
        }

        @Override
        public io.tapstate.spi.store.NestDeadLetterStore nestDeadLetters() {
            return nestDeadLetters;
        }
    }
}
