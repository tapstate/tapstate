package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.hazelcast.function.SupplierEx;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.control.core.PipelineDraftCompiler;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.DslException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.core.lifecycle.ParallelismBudget;
import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RenameCase;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.Step;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.TransformBody;
import io.tapstate.core.model.ViewBlock;
import io.tapstate.runtime.engine.PipelineDagBuilder;
import io.tapstate.runtime.engine.SinkTarget;
import io.tapstate.runtime.engine.SinkAckFactory;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.runtime.srs.SourcePlacement;
import io.tapstate.spi.store.RequiredNoteStore;
import io.tapstate.spi.sink.SinkWriter;
import io.tapstate.spi.sink.TargetField;
import io.tapstate.spi.sink.TargetIndex;
import io.tapstate.spi.sink.TargetTable;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Coverage for how the store-backed DAG source feeds a sink's resolved target models: the write-side target
 * tables resolved from the pipeline sources' discovered models reach the sink binder, so the sink creates
 * each target by that model and keys an upsert on its primary key. A materializing start refuses any reaching
 * source whose model has not been discovered, whether it writes a view or a sync.
 */
class StoreBackedDagSourceTargetModelTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"orders,false,false", "order_history,false,false", "orders,true,false", "order_history,true,false", "orders,false,true"})
    void publishResolvesRetainedJoinKeysFromTheSameDiscoveryAsTheWriter(String sibling, boolean restrictSource, boolean direct) {
        var store = new InMemoryStorePort();
        var right = new SourceResource("right", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null);
        var left = new SourceResource("left", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(restrictSource ? TableRef.literal(sibling) : TableRef.regex("ord.*")), null, null);
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                Map.of("uri", "u"), null, null, null, null));
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64, null),
                new SourceField("order_no", "INT", TapstateType.INT64), new SourceField("summary_no", "INT", TapstateType.INT64));
        for (var source : List.of(right, left)) {
            store.artifacts().save(source);
            var tables = source == right ? List.of("orders", "customers") : restrictSource ? List.of("orders", "order_history") : List.of(sibling);
            store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 1L, new SourceModel(tables.stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
            var chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
            store.meta().openEpoch(chain);
        }
        var active = sibling.equals("orders") ? "summary" : "orders";
        var overrides = direct ? Map.of("orders", List.of("order_no"), "summary", List.of("summary_no"))
                : Map.of("summary", List.of("id"), "orders", List.of("id"));
        var edges = new ArrayList<>(List.of(new PipelineDraft.Edge("l-v", "left-node", "separate"),
                new PipelineDraft.Edge("r-j", "right-node", "join-node"), new PipelineDraft.Edge("j-t", "join-node", "target")));
        if (direct) edges.add(new PipelineDraft.Edge("r-t", "right-node", "target"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", "/ord.*/", Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("join-node", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id, o.summary_no FROM o LEFT JOIN c ON o.id = c.id"), Map.of("stepId", "joined")),
                new PipelineDraft.Node("target", "target", "mongo", "summary",
                        Map.of("rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                                "matchFieldsByTable", overrides),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "orders"),
                                Map.of("sourceTable", "right.orders", "targetTable", "summary")))),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                edges, new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        var artifacts = previewAndPublish(store, draft);
        var published = artifacts.getLast();
        for (var pipeline : artifacts) {
            var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
            assertThat(sync.matchFieldsByTable()).isEqualTo(direct ? overrides : Map.of(active, List.of("id")));
        }
        assertThat(draft.graph().nodes().get(3).config())
                .containsEntry("matchFieldsByTable", overrides);
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        assertThat(dag.writeTargets(published)).anySatisfy(written -> assertThat(written.table()).isEqualTo(active));
        var view = (ViewBlock.Inline) published.view();
        var bindable = new ViewBlock.Inline(view.id(), FromRef.literal("left"), view.primaryKey(), view.storage(), view.execution());
        store.artifacts().save(new PipelineResource(published.id(), published.metadata(), published.sources(),
                published.transforms(), bindable, published.serve(), published.settings(), published.experimental()));
        dag.dagFor("flow");
        assertThat(bound.get("joined").name()).isEqualTo(active);
        if (direct) {
            assertThat(bound.get("right.orders").writeKey()).containsExactly("order_no");
            assertThat(bound.get("joined").writeKey()).containsExactly("summary_no");
        }
        assertThat(bound.get("joined").fields()).filteredOn(TargetField::primaryKey)
                .extracting(TargetField::name).containsExactly("id");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"orders,/order_history/", "order_history,/order_history/", "orders,orders", "order_history,orders"})
    void explicitSiblingFilterControlsPublishedJoinQualification(String sibling, String canvas) {
        var store = new InMemoryStorePort();
        var right = new SourceResource("right", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null);
        var left = new SourceResource("left", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.regex("ord.*")), null, null);
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                Map.of("uri", "u"), null, null, null, null));
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64, null));
        for (var source : List.of(right, left)) {
            store.artifacts().save(source);
            var tables = source == right ? List.of("orders", "customers") : List.of(sibling);
            store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 1L, new SourceModel(tables.stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
            var chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
            store.meta().openEpoch(chain);
        }
        var active = sibling.equals("orders") ? "summary" : "orders";
        var overrides = Map.of("summary", List.of("id"), "orders", List.of("id"));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("left-node", "source", "left", canvas, Map.of(), Map.of()),
                new PipelineDraft.Node("right-node", "source", "right", "orders", Map.of("tables", List.of("orders", "customers")), Map.of()),
                new PipelineDraft.Node("join-node", "join", null, null, Map.of("from", Map.of("o", "right.orders", "c", "right.customers"),
                        "engine", "builtin", "sql", "SELECT o.id FROM o LEFT JOIN c ON o.id = c.id"), Map.of("stepId", "joined")),
                new PipelineDraft.Node("target", "target", "mongo", "summary",
                        Map.of("rename", Map.of("replace", Map.of("from", "right.orders", "to", "summary")),
                                "matchFieldsByTable", overrides),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "orders"),
                                Map.of("sourceTable", "right.orders", "targetTable", "summary")))),
                new PipelineDraft.Node("left-filter", "filter", null, null, Map.of("from", "left", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("separate", "view", null, null, Map.of("primaryKey", "id"), Map.of())),
                List.of(new PipelineDraft.Edge("l-f", "left-node", "left-filter"), new PipelineDraft.Edge("f-v", "left-filter", "separate"), new PipelineDraft.Edge("r-j", "right-node", "join-node"),
                        new PipelineDraft.Edge("j-t", "join-node", "target")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        var artifacts = previewAndPublish(store, draft);
        var published = artifacts.getLast();
        for (var pipeline : artifacts) {
            var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
            assertThat(sync.matchFieldsByTable()).isEqualTo(Map.of(active, List.of("id")));
        }
        assertThat(draft.graph().nodes().get(3).config())
                .containsEntry("matchFieldsByTable", overrides);
        for (long revision : List.of(1L, 2L)) {
            var request = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph,
                    null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            assertThat(new DraftModelPlanner(store).plan(request, java.util.Set.of("target"))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.output().table()).isEqualTo(active);
            });
        }
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        assertThat(dag.writeTargets(published)).anySatisfy(written -> assertThat(written.table()).isEqualTo(active));
        var view = (ViewBlock.Inline) published.view();
        var bindable = new ViewBlock.Inline(view.id(), FromRef.literal("left"), view.primaryKey(), view.storage(), view.execution());
        store.artifacts().save(new PipelineResource(published.id(), published.metadata(), published.sources(),
                published.transforms(), bindable, published.serve(), published.settings(), published.experimental()));
        dag.dagFor("flow");
        assertThat(bound.get("joined").name()).isEqualTo(active);
        assertThat(bound.get("joined").fields()).filteredOn(TargetField::primaryKey)
                .extracting(TargetField::name).containsExactly("id");
    }

    @Test
    void capturedRegexSelectionReclaimsTheRetainedWritersNonDefaultKey() {
        for (String selection : List.of("orders", "/orders/", "/customers/", "/.*/")) {
            var store = new InMemoryStorePort();
            var source = new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex(selection.equals("/customers/") ? ".*" : "ord.*")), null, null);
            store.artifacts().save(source);
            store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("order_no", "INT", TapstateType.INT64));
            store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 1L, new SourceModel(List.of("orders", "customers").stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
            String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            store.meta().create(chain, null);
            store.meta().openEpoch(chain);
            var input = new PipelineDraft.Node("source", "source", "orders_src", selection,
                    Map.of("tables", List.of(selection)), Map.of("sourceSrs", true));
            var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_orders",
                    Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_orders", List.of("order_no"))),
                    Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_orders"))));
            var graph = new PipelineDraft.Graph(List.of(input, target), List.of(new PipelineDraft.Edge("out", "source", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            for (var pipeline : previewAndPublish(store, draft)) {
                var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
                if (selection.equals("/customers/")) assertThat(sync.matchFieldsByTable()).isNullOrEmpty();
                else assertThat(sync.matchFieldsByTable()).isEqualTo(Map.of("live_orders", List.of("order_no")));
            }
            if (!selection.equals("/customers/")) {
                var bound = new LinkedHashMap<String, TargetTable>();
                var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
                dag.validateStart("flow");
                dag.dagFor("flow");
                assertThat(bound).containsOnlyKeys("orders");
                assertThat(bound.get("orders").name()).isEqualTo("live_orders");
                assertThat(bound.get("orders").matchFields()).containsExactly("order_no");
            }
        }
    }

    @Test
    void explicitWholeBindingReclaimsKeysOutsideTheCanvasSelection() {
        for (String from : List.of("orders_src", "/orders_src/", "/(orders|customers)/", "/orders/")) {
            var store = new InMemoryStorePort();
            var source = new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex(".*")), null, null);
            store.artifacts().save(source);
            store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("customer_no", "INT", TapstateType.INT64));
            store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 1L, new SourceModel(List.of("orders", "customers").stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
            String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            store.meta().create(chain, null); store.meta().openEpoch(chain);
            var input = new PipelineDraft.Node("source", "source", "orders_src", "/ord.*/", Map.of("tables", List.of("/ord.*/")), Map.of("sourceSrs", true));
            var filter = new PipelineDraft.Node("kept", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of());
            var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_customers",
                    Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_customers", List.of("customer_no"))),
                    Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_customers", "targetTable", "live_customers"))));
            var graph = new PipelineDraft.Graph(List.of(input, filter, target), List.of(new PipelineDraft.Edge("in", "source", "kept"), new PipelineDraft.Edge("out", "kept", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            assertThat(new PipelineDraftCompiler().compile(draft).sourceBindings()).contains("orders_src");
            for (var pipeline : previewAndPublish(store, draft)) {
                var keys = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable();
                if (from.equals("/orders/")) assertThat(keys).isNullOrEmpty();
                else assertThat(keys).isEqualTo(Map.of("live_customers", List.of("customer_no")));
            }
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            dag.validateStart("flow"); dag.dagFor("flow");
            if (from.equals("/orders/")) assertThat(bound.values()).noneSatisfy(table -> assertThat(table.name()).isEqualTo("live_customers"));
            else assertThat(bound.values()).anySatisfy(table -> {
                assertThat(table.name()).isEqualTo("live_customers");
                assertThat(table.matchFields()).containsExactly("customer_no");
            });
        }
    }

    @Test
    void wholeBindingDottedExceptionsSurviveWithAndWithoutMatchOverrides() {
        for (boolean keyed : List.of(false, true)) for (String from : List.of("orders_src", "orders_src.region.customers", "/orders/")) {
            var store = new InMemoryStorePort();
            var source = new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex(".*")), null, null);
            store.artifacts().save(source);
            store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("customer_no", "INT", TapstateType.INT64));
            store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 1L, new SourceModel(List.of("orders", "region.customers").stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
            String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            store.meta().create(chain, null); store.meta().openEpoch(chain);
            var input = new PipelineDraft.Node("source", "source", "orders_src", "/ord.*/", Map.of("tables", List.of("/ord.*/")), Map.of("sourceSrs", true));
            var filter = new PipelineDraft.Node("kept", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of());
            var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "custom_lines",
                    new java.util.LinkedHashMap<>(keyed ? Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"),
                            "tableMappings", List.of(Map.of("sourceTable", "region.customers", "targetTable", "custom_lines")),
                            "matchFieldsByTable", Map.of("custom_lines", List.of("customer_no"))) : Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"),
                            "tableMappings", List.of(Map.of("sourceTable", "region.customers", "targetTable", "custom_lines")))),
                    Map.of("retainedLiteralTables", List.of("region.customers"), "retainedTableNames", List.of(Map.of("sourceTable", "region.customers", "targetTable", "custom_lines"))));
            var graph = new PipelineDraft.Graph(List.of(input, filter, target), List.of(new PipelineDraft.Edge("in", "source", "kept"), new PipelineDraft.Edge("out", "kept", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            assertThat(new PipelineDraftCompiler().compile(draft).sourceBindings()).contains("orders_src");
            if (from.equals("orders_src.region.customers")) {
                assertThat(new DraftModelPlanner(store).plan(draft, java.util.Set.of("warehouse"))).singleElement().satisfies(plan -> {
                    assertThat(plan.diagnostic()).isNull();
                    assertThat(plan.output().table()).isEqualTo("custom_lines");
                });
            }
            for (var pipeline : previewAndPublish(store, draft)) {
                var keys = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable();
                if (from.equals("/orders/")) assertThat(keys).isNullOrEmpty();
                else {
                    assertThat(((ServeBlock.Inline) pipeline.serve()).sync().getFirst().rename().map()).containsEntry("region.customers", "custom_lines");
                    if (keyed) assertThat(keys).isEqualTo(Map.of("custom_lines", List.of("customer_no")));
                }
            }
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            dag.validateStart("flow"); dag.dagFor("flow");
            if (from.equals("/orders/")) assertThat(bound.values()).noneSatisfy(table -> assertThat(table.name()).isEqualTo("custom_lines"));
            else assertThat(bound.values()).anySatisfy(table -> {
                assertThat(table.name()).isEqualTo("custom_lines");
                assertThat(table.writeKey()).containsExactly(keyed ? "customer_no" : "id");
            });
        }
    }

    @Test
    void publicationRetainsPatternCoveredDottedExceptionsAcrossRediscovery() {
        var store = new InMemoryStorePort();
        var source = new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null);
        store.artifacts().save(source);
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64));
        store.schemas().save(discovered(source.id(), "mysql", new SourceTable("orders", fields, List.of("id"), List.of())));
        var input = new PipelineDraft.Node("source", "source", source.id(), "/.*orders/", Map.of("tables", List.of("/.*orders/")), Map.of("sourceSrs", true));
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_orders", Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"),
                "tableMappings", List.of(Map.of("sourceTable", "orders_src.orders", "targetTable", "special"))), Map.of("retainedLiteralTables", List.of("orders_src.orders")));
        var graph = new PipelineDraft.Graph(List.of(input, target), List.of(new PipelineDraft.Edge("out", "source", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        for (var pipeline : previewAndPublish(store, draft)) {
            var rename = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst().rename();
            assertThat(rename.map()).containsEntry("orders_src.orders", "special");
            assertThat(rename.literalTables()).contains("orders_src.orders");
        }
        store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 2L, new SourceModel(List.of("orders", "orders_src.orders").stream()
                .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
        String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
        store.meta().create(chain, null); store.meta().openEpoch(chain);
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
        assertThat(bound.get("orders_src.orders").name()).isEqualTo("special");
    }

    @Test
    void missingSiblingReservationCannotEraseTheOnlyRetainedMatchKey() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("other", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null));
        for (String id : List.of("mongo", ViewTargetResolver.STATE_STORE_SOURCE_ID))
            store.artifacts().save(new SourceResource(id, null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.schemas().save(discovered("src", "mysql", new SourceTable("orders", List.of(new SourceField("id", "INT", TapstateType.INT64),
                new SourceField("external_no", "INT", TapstateType.INT64)), List.of("id"), List.of())));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "src", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("o", "source", "other", "/.*orders/", Map.of(), Map.of()),
                new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                new PipelineDraft.Node("t", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_"),
                        "tableMappings", List.of(Map.of("sourceTable", "src.orders", "targetTable", "archive")),
                        "matchFieldsByTable", Map.of("live_orders", List.of("external_no"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"))))),
                List.of(new PipelineDraft.Edge("o-v", "o", "v"), new PipelineDraft.Edge("s-t", "s", "t")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        var service = publicationService(store, draft);
        assertThatThrownBy(() -> service.publish("flow", 1, null, "author")).isInstanceOfSatisfying(TapstateException.class, failure -> {
            assertThat(failure.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED);
            assertThat(failure.args()).containsEntry("source", "other");
        });
        assertThat(store.artifacts().get("flow")).isEmpty();
        assertThat(service.find("flow")).contains(draft);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"/order_history/,src.orders,live_orders", "src.orders,customers,archive"})
    void capturedWholeBindingReservationKeepsTheNonDefaultKey(String canvas, String discovered, String expected) {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("other", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null));
        for (String id : List.of("mongo", ViewTargetResolver.STATE_STORE_SOURCE_ID))
            store.artifacts().save(new SourceResource(id, null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.schemas().save(discovered("src", "mysql", new SourceTable("orders", List.of(new SourceField("id", "INT", TapstateType.INT64),
                new SourceField("external_no", "INT", TapstateType.INT64)), List.of("id"), List.of())));
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "src", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("o", "source", "other", canvas, Map.of(), Map.of()),
                new PipelineDraft.Node("f", "filter", null, null, Map.of("from", "other", "expr", "after.id > 0"), Map.of()),
                new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                new PipelineDraft.Node("t", "target", "mongo", expected, Map.of("rename", Map.of("prefix", "live_"),
                        "tableMappings", List.of(Map.of("sourceTable", "src.orders", "targetTable", "archive")),
                        "matchFieldsByTable", Map.of(expected, List.of("external_no"))),
                        Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", expected))))),
                List.of(new PipelineDraft.Edge("o-f", "o", "f"), new PipelineDraft.Edge("f-v", "f", "v"), new PipelineDraft.Edge("s-t", "s", "t")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        store.schemas().save(discovered("other", "mysql", new SourceTable(discovered, List.of(new SourceField("id", "INT", TapstateType.INT64)), List.of("id"), List.of())));
        for (String id : List.of("src", "other")) {
            var source = (SourceResource) store.artifacts().get(id).orElseThrow();
            String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
            store.meta().openEpoch(chain);
        }
        for (var pipeline : previewAndPublish(store, draft))
            assertThat(((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(Map.of(expected, List.of("external_no")));
        for (long revision : List.of(1L, 2L)) {
            var request = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph,
                    null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            assertThat(new DraftModelPlanner(store).plan(request, java.util.Set.of("t"))).singleElement().satisfies(plan -> {
                assertThat(plan.diagnostic()).isNull();
                assertThat(plan.output().table()).isEqualTo(expected);
            });
        }
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
        assertThat(bound.get("orders").name()).isEqualTo(expected);
        assertThat(bound.get("orders").writeKey()).containsExactly("external_no");
    }

    @Test
    void missingCapturedAssemblyTableKeepsItsDiscoveryDiagnostic() {
        for (String kind : List.of("filter", "nest", "join")) {
            var store = new InMemoryStorePort();
            store.artifacts().save(new SourceResource("mysql", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex("old_.*")), null, null));
            store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            store.schemas().save(discovered("mysql", "mysql", new SourceTable("old_items", List.of(new SourceField("id", "INT", TapstateType.INT64)), List.of("id"), List.of())));
            var config = kind.equals("filter") ? Map.<String,Object>of("from", "mysql.old_orders", "expr", "after.id > 0") : kind.equals("nest") ? Map.<String,Object>of("from", Map.of("o", "mysql.old_orders"), "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of()))
                    : Map.<String,Object>of("from", Map.of("o", "mysql.old_orders", "c", "mysql.old_items"), "engine", "builtin", "sql", "SELECT o.* FROM o LEFT JOIN c ON o.id = c.id");
            var graph = new PipelineDraft.Graph(List.of(new PipelineDraft.Node("s", "source", "mysql", "/old_.*/", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("a", kind, null, null, config, Map.of()),
                    new PipelineDraft.Node("t", "target", "mongo", "live_old_orders", Map.of("rename", Map.of("prefix", "live_"), "matchFieldsByTable", Map.of("live_old_orders", List.of("external_no"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_old_orders"))))),
                    List.of(new PipelineDraft.Edge("s-a", "s", "a"), new PipelineDraft.Edge("a-t", "a", "t")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            var drafts = org.mockito.Mockito.mock(io.tapstate.spi.store.PipelineDraftStore.class);
            var service = publicationService(store, draft, drafts);
            for (Runnable action : List.<Runnable>of(() -> service.preview("flow", 1), () -> service.previewCandidate("flow", draft)))
                assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(io.tapstate.control.core.PipelineDraftError.INVALID);
                    assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                        assertThat(cause.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED);
                        assertThat(cause.args()).containsEntry("source", "mysql").containsEntry("table", "old_orders");
                    });
                });
            assertThatThrownBy(() -> service.publish("flow", 1, null, "author")).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED);
                assertThat(failure.args()).containsEntry("source", "mysql").containsEntry("table", "old_orders");
                assertThat(failure.getCause()).isNull();
            });
            org.mockito.Mockito.verify(drafts, org.mockito.Mockito.never()).publishWithGeneration(org.mockito.Mockito.any());
            assertThat(store.artifacts().get("flow")).isEmpty();
            assertThat(service.find("flow")).contains(draft);
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64));
            store.schemas().save(new DiscoveredSourceModel("mysql", "mysql", 2L, new SourceModel(List.of("old_orders", "old_items").stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
            var source = (SourceResource) store.artifacts().get("mysql").orElseThrow();
            String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            store.meta().create(chain, null); store.meta().openEpoch(chain);
            for (var pipeline : List.of(service.preview("flow", 1), service.previewCandidate("flow", draft), service.publish("flow", 1, null, "author").artifact()))
                assertThat(((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(Map.of("live_old_orders", List.of("external_no")));
            org.mockito.Mockito.verify(drafts).publishWithGeneration(org.mockito.Mockito.any());
            if (kind.equals("filter")) {
                var bound = new LinkedHashMap<String, TargetTable>();
                new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
                assertThat(bound.values()).singleElement().satisfies(table -> {
                    assertThat(table.name()).isEqualTo("live_old_orders");
                    assertThat(table.writeKey()).containsExactly("external_no");
                });
            }
        }
    }

    @Test
    void exactBindingFiltersDoNotClaimSameNamedPhysicalTablesFromAnotherSource() {
        for (String from : List.of("src", "other.src")) {
            var store = new InMemoryStorePort();
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64));
            for (String id : List.of("src", "other")) {
                var source = new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null);
                store.artifacts().save(source);
                store.schemas().save(discovered(id, "mysql", new SourceTable(id.equals("src") ? "orders" : "src", fields, List.of("id"), List.of())));
                String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
                if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
                store.meta().openEpoch(chain);
            }
            for (String id : List.of("mongo", ViewTargetResolver.STATE_STORE_SOURCE_ID))
                store.artifacts().save(new SourceResource(id, null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("s", "source", "src", "/ord.*/", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("o", "source", "other", "src", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("f", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                    new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                    new PipelineDraft.Node("t", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_orders", List.of("external_no"), "live_src", List.of("external_no"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"), Map.of("sourceTable", "src", "targetTable", "live_src"))))),
                    List.of(new PipelineDraft.Edge("s-f", "s", "f"), new PipelineDraft.Edge("f-t", "f", "t"), new PipelineDraft.Edge("o-v", "o", "v")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            String expected = from.equals("src") ? "live_orders" : "live_src";
            for (var pipeline : previewAndPublish(store, draft))
                assertThat(((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(Map.of(expected, List.of("external_no")));
            var bound = new LinkedHashMap<String, TargetTable>();
            new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
            assertThat(bound.values()).anySatisfy(table -> {
                assertThat(table.name()).isEqualTo(expected);
                assertThat(table.writeKey()).containsExactly("external_no");
            });
        }
    }

    @Test
    void nestRootsThroughFiltersUseExactSourceBindingBeforePhysicalTableNames() {
        for (String from : List.of("src", "other.src")) {
            var store = new InMemoryStorePort();
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64), new SourceField("sibling_id", "INT", TapstateType.INT64));
            for (String id : List.of("src", "other")) {
                var source = new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null);
                store.artifacts().save(source);
                store.schemas().save(discovered(id, "mysql", new SourceTable(id.equals("src") ? "orders" : "src", fields, List.of(id.equals("src") ? "id" : "sibling_id"), List.of())));
                String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
                if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
                store.meta().openEpoch(chain);
            }
            for (String id : List.of("mongo", ViewTargetResolver.STATE_STORE_SOURCE_ID))
                store.artifacts().save(new SourceResource(id, null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("s", "source", "src", "/ord.*/", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("o", "source", "other", "src", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("f", "filter", null, null, Map.of("from", from, "expr", "after.id > 0"), Map.of()),
                    new PipelineDraft.Node("nested", "nest", null, null, Map.of("from", Map.of("root", "f"),
                            "root", Map.of("from", "root", "key", List.of(from.equals("src") ? "id" : "sibling_id"), "embed", List.of())), Map.of()),
                    new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "sibling_id"), Map.of()),
                    new PipelineDraft.Node("t", "target", "mongo", "live_orders", Map.of("rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_orders", List.of("external_no"), "live_src", List.of("external_no"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"), Map.of("sourceTable", "src", "targetTable", "live_src"))))),
                    List.of(new PipelineDraft.Edge("s-f", "s", "f"), new PipelineDraft.Edge("f-n", "f", "nested"), new PipelineDraft.Edge("n-t", "nested", "t"), new PipelineDraft.Edge("o-v", "o", "v")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            String expected = from.equals("src") ? "live_orders" : "live_src";
            for (var pipeline : previewAndPublish(store, draft))
                assertThat(((ServeBlock.Inline) pipeline.serve()).sync().getFirst().matchFieldsByTable()).isEqualTo(Map.of(expected, List.of("external_no")));
            var bound = new LinkedHashMap<String, TargetTable>();
            new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
            assertThat(bound.values()).anySatisfy(table -> {
                assertThat(table.name()).isEqualTo(expected);
                assertThat(table.writeKey()).containsExactly("external_no");
            });
        }
    }

    @Test
    void nestRootsKeepResolvedDottedPhysicalNamesAndKeys() {
        for (String from : List.of("other", "other.src.orders")) {
            var store = new InMemoryStorePort();
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64), new SourceField("sibling_id", "INT", TapstateType.INT64));
            for (String id : List.of("src", "other")) {
                var source = new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex(".*")), null, null);
                store.artifacts().save(source);
                store.schemas().save(discovered(id, "mysql", new SourceTable(id.equals("src") ? "orders" : "src.orders", fields, List.of(id.equals("src") ? "id" : "sibling_id"), List.of())));
                String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
                if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
                store.meta().openEpoch(chain);
            }
            for (String id : List.of("mongo", ViewTargetResolver.STATE_STORE_SOURCE_ID))
                store.artifacts().save(new SourceResource(id, null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var graph = new PipelineDraft.Graph(List.of(
                    new PipelineDraft.Node("s", "source", "src", "orders", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("o", "source", "other", "src.orders", Map.of(), Map.of("sourceSrs", true)),
                    new PipelineDraft.Node("f", "filter", null, null, Map.of("from", from, "expr", "after.sibling_id > 0"), Map.of()),
                    new PipelineDraft.Node("nested", "nest", null, null, Map.of("from", Map.of("root", "f"),
                            "root", Map.of("from", "root", "key", List.of("sibling_id"), "embed", List.of())), Map.of()),
                    new PipelineDraft.Node("v", "view", null, null, Map.of("primaryKey", "id"), Map.of()),
                    new PipelineDraft.Node("t", "target", "mongo", "live_src.orders", Map.of("rename", Map.of("prefix", "live_"),
                            "matchFieldsByTable", Map.of("live_src.orders", List.of("external_no"), "live_orders", List.of("id"))),
                            Map.of("retainedTableNames", List.of(Map.of("sourceTable", "src.orders", "targetTable", "live_src.orders"), Map.of("sourceTable", "orders", "targetTable", "live_orders"))))),
                    List.of(new PipelineDraft.Edge("s-v", "s", "v"), new PipelineDraft.Edge("o-f", "o", "f"), new PipelineDraft.Edge("f-n", "f", "nested"), new PipelineDraft.Edge("n-t", "nested", "t")), new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                    java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
            for (var pipeline : previewAndPublish(store, draft))
                assertThat(((ServeBlock.Inline) pipeline.serve()).sync()).anySatisfy(sync -> {
                    assertThat(sync.source()).isEqualTo("mongo");
                    assertThat(sync.matchFieldsByTable()).isEqualTo(Map.of("live_src.orders", List.of("external_no")));
                });
            var saved = (PipelineResource) store.artifacts().get("flow").orElseThrow();
            assertThat(((ViewBlock.Inline) saved.view()).from()).isEqualTo(FromRef.literal("src.orders"));
            var bound = new LinkedHashMap<String, TargetTable>();
            new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
            assertThat(bound.values()).anySatisfy(table -> {
                assertThat(table.name()).isEqualTo("live_src.orders");
                assertThat(table.writeKey()).containsExactly("external_no");
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src, map, archive", "src, inferred, archive", "src, plain, src", "src, old_orders, src",
            "src, src, blank", "src.old_orders, src, old_orders", "src.old_orders, old_orders, blank"})
    void storedNestKeepsItsOriginalBindingDestination(String ref, String rule, String expected) {
        var store = new InMemoryStorePort();
        var source = new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.regex("old_orders")), null, null);
        store.artifacts().save(source);
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64));
        store.schemas().save(discovered("src", "mysql", new SourceTable("old_orders", fields, List.of("id"), List.of())));
        var chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
        store.meta().create(chain, null);
        store.meta().openEpoch(chain);
        var parser = new DslParser();
        String rename = switch (rule) {
            case "map", "inferred" -> ", rename: {map: {src: archive}}";
            case "plain" -> "";
            default -> ", rename: {replace: {from: " + rule + ", to: ''}}";
        };
        if (!expected.equals("blank") && !rule.equals("inferred")) rename += ", match_fields_by_table: {" + expected + ": [external_no]}";
        var original = parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, srs: true}]
                transforms:
                  - id: nested
                    type: nest
                    from: {r: %s}
                    root: {from: r, key: [external_no], embed: []}
                serve: {from: nested, sync: [{id: sink, source: mongo%s}]}
                """.formatted(ref, rename));
        var stored = (PipelineResource) parser.parse(new CanonicalWriter().write(original));
        store.artifacts().save(stored);
        if (expected.equals("blank")) {
            assertRefusedBeforeBinding(store, DslError.ILLEGAL_VALUE);
            return;
        }
        assertThat(new StoreBackedDagSource(store).outputNames(stored)).singleElement()
                .satisfies(output -> assertThat(output.table()).isEqualTo(expected));
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");
        assertThat(bound.values()).singleElement().satisfies(table -> {
            assertThat(table.name()).isEqualTo(expected);
            assertThat(table.writeKey()).containsExactly("external_no");
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"filter, order_history, 1", "map, order_history, 1",
            "direct, /ord.*/, 1", "filter, /ord.*/, 1", "direct, multiple, 1", "direct, /ord.*/, 0", "direct, /ord.*/, 2",
            "forward, order_history, 1", "js, order_history, 1", "rule, order_history, -1", "rule, order_history, 0", "rule, order_history, 2"})
    void legacyNestUsesOneCapturedRoot(String via, String canvas, int matches) {
        var store = new InMemoryStorePort();
        var source = new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.regex("ord.*")), null, null);
        store.artifacts().save(source);
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64));
        var tables = new ArrayList<SourceTable>();
        tables.add(new SourceTable("customers", fields, List.of("id"), List.of()));
        if (matches > 0) tables.add(new SourceTable("orders", fields, List.of("id"), List.of()));
        if (matches > 1) tables.add(new SourceTable("order_history", fields, List.of("id"), List.of()));
        if (matches >= 0) store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1L, new SourceModel(tables)));
        var nodes = new ArrayList<PipelineDraft.Node>();
        var edges = new ArrayList<PipelineDraft.Edge>();
        boolean multi = canvas.equals("multiple");
        nodes.add(new PipelineDraft.Node("s", "source", "src", multi ? "/orders/" : canvas,
                multi ? Map.of("tables", List.of("/orders/", "/order_history/")) : Map.of(), Map.of("sourceSrs", true)));
        boolean forwarded = via.equals("forward") || via.equals("js");
        boolean withRule = forwarded || via.equals("rule");
        boolean direct = via.equals("direct") || withRule;
        if (!direct) {
            nodes.add(new PipelineDraft.Node("f", via, null, null, via.equals("filter")
                    ? Map.of("from", "src", "expr", "after.id > 0")
                    : Map.of("from", "src", "fields", Map.of("id", "$id")), Map.of()));
            edges.add(new PipelineDraft.Edge("s-f", "s", "f"));
        }
        nodes.add(new PipelineDraft.Node("nested", "nest", null, null, Map.of("from", Map.of("r", direct ? "src" : "f"),
                "root", Map.of("from", "r", "key", List.of("id"), "embed", List.of())), Map.of()));
        if (forwarded) nodes.add(new PipelineDraft.Node("forward", via.equals("js") ? "js" : "filter", null, null,
                via.equals("js") ? Map.of("from", "nested", "script", "function process(record, ctx) { return record; }")
                        : Map.of("from", "nested", "expr", "after.id > 0"), Map.of()));
        nodes.add(new PipelineDraft.Node("t", "target", "mongo", "live_orders", withRule
                ? Map.of("rename", Map.of("replace", Map.of("from", "ord", "to", "live_ord"))) : Map.of(), Map.of()));
        edges.add(new PipelineDraft.Edge("in", direct ? "s" : "f", "nested"));
        edges.add(new PipelineDraft.Edge("out", forwarded ? "forward" : "nested", "t"));
        var graph = new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        if (matches != 1) {
            var service = publicationService(store, draft);
            var malformed = io.tapstate.control.core.ControlError.MALFORMED_REQUEST;
            String reason = "target table requires exactly one upstream source table";
            for (Runnable op : List.<Runnable>of(() -> service.preview("flow", 1), () -> service.previewCandidate("flow", draft))) {
                assertThatThrownBy(op::run).isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(io.tapstate.control.core.PipelineDraftError.INVALID);
                    assertThat(error.args()).containsEntry("reason", malformed.code() + ": " + reason);
                    assertThat(error.getCause()).isInstanceOfSatisfying(TapstateException.class, cause -> {
                        assertThat(cause.code()).isEqualTo(malformed);
                        assertThat(cause.args()).containsOnlyKeys("reason").containsEntry("reason", reason);
                    });
                });
            }
            assertThatThrownBy(() -> service.publish("flow", 1, null, "author"))
                    .isInstanceOfSatisfying(TapstateException.class, error -> {
                        assertThat(error.code()).isEqualTo(malformed);
                        assertThat(error.args()).containsOnlyKeys("reason").containsEntry("reason", reason);
                    });
            assertThat(store.artifacts().get("flow")).isEmpty();
            return;
        }
        var chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
        store.meta().create(chain, null);
        store.meta().openEpoch(chain);
        assertThat(new DraftModelPlanner(store).plan(draft, java.util.Set.of("t"))).singleElement().satisfies(plan -> {
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.output().table()).isEqualTo("live_orders");
        });
        for (var pipeline : previewAndPublish(store, draft)) {
            var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
            if (withRule) assertThat(sync.rename().replace().to()).isEqualTo("live_ord");
            else assertThat(sync.rename().map()).isEqualTo(Map.of("orders", "live_orders"));
            assertThat(new StoreBackedDagSource(store).outputNames(pipeline)).singleElement()
                    .satisfies(output -> assertThat(output.table()).isEqualTo("live_orders"));
        }
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
        assertThat(bound.values()).singleElement().satisfies(table -> {
            assertThat(table.name()).isEqualTo("live_orders");
            assertThat(table.writeKey()).containsExactly("id");
        });
    }

    @Test
    void directNestSourceBindingsUseTheirPhysicalNameForRenamingAndKeys() {
        for (String from : List.of("src", "src.old_orders", "old_orders")) {
            for (String mode : List.of("replacement", "map", "plain", "legacy")) {
                boolean legacy = mode.equals("legacy");
                if (legacy && !from.equals("src")) continue;
                var store = new InMemoryStorePort();
                var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64));
                var source = new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC, List.of(TableRef.regex("old_orders")), null, null);
                store.artifacts().save(source);
                store.schemas().save(discovered("src", "mysql", new SourceTable("old_orders", fields, List.of("id"), List.of())));
                String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
                store.meta().create(chain, null); store.meta().openEpoch(chain);
                store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
                String expected = mode.equals("plain") ? "old_orders" : "live_orders";
                var config = new LinkedHashMap<String, Object>();
                if (mode.equals("replacement")) config.put("rename", Map.of("replace", Map.of("from", "old_", "to", "live_")));
                if (mode.equals("map")) config.put("tableMappings", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_orders")));
                if (!legacy) config.put("matchFieldsByTable", Map.of(expected, List.of("external_no")));
                var graph = new PipelineDraft.Graph(List.of(
                        new PipelineDraft.Node("s", "source", "src", legacy ? "order_history" : "old_orders", Map.of(), Map.of("sourceSrs", true)),
                        new PipelineDraft.Node("nested", "nest", null, null, Map.of("from", Map.of("root", from),
                                "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of())), Map.of()),
                        new PipelineDraft.Node("t", "target", "mongo", expected, config,
                                legacy ? Map.of() : Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", expected))))),
                        List.of(new PipelineDraft.Edge("s-n", "s", "nested"), new PipelineDraft.Edge("n-t", "nested", "t")), new PipelineDraft.Viewport(0, 0, 1));
                var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                        java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
                if (legacy) assertThat(new DraftModelPlanner(store).plan(draft, java.util.Set.of("t")))
                        .singleElement().satisfies(plan -> assertThat(plan.output().table()).isEqualTo(expected));
                for (var pipeline : previewAndPublish(store, draft)) {
                    var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
                    if (legacy) assertThat(sync.rename().map()).containsOnlyKeys("old_orders").containsEntry("old_orders", expected);
                    else assertThat(sync.matchFieldsByTable()).as("%s %s", from, mode).isEqualTo(Map.of(expected, List.of("external_no")));
                }
                var bound = new LinkedHashMap<String, TargetTable>();
                new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
                assertThat(bound.values()).anySatisfy(table -> {
                    assertThat(table.name()).as("%s %s", from, mode).isEqualTo(expected);
                    assertThat(table.writeKey()).containsExactly(legacy ? "id" : "external_no");
                });
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"/ord.*/, false", "/order_history/, false", "/ord.*/, true", "/order_history/, true", "/orders/, false"})
    void dynamicNestRootBindingsRetainKeysFromTheCapturedPhysicalSelection(String canvas, boolean dotted) {
        for (boolean filtered : List.of(false, true)) {
            for (boolean aliased : List.of(false, true)) {
                var store = new InMemoryStorePort();
                var source = new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                        List.of(TableRef.regex("ord.*")), null, null);
                store.artifacts().save(source);
                store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
                var fields = List.of(new SourceField("id", "INT", TapstateType.INT64), new SourceField("external_no", "INT", TapstateType.INT64));
                String binding = aliased ? "selected" : "src";
                var nodes = new ArrayList<PipelineDraft.Node>();
                var metadata = new LinkedHashMap<String, Object>();
                metadata.put("sourceSrs", true);
                if (aliased) metadata.put("sourceAlias", binding);
                boolean multiple = canvas.equals("/orders/");
                nodes.add(new PipelineDraft.Node("s", "source", "src", canvas,
                        multiple ? Map.of("tables", List.of(canvas, "/order_history/")) : Map.of(), metadata));
                if (filtered) nodes.add(new PipelineDraft.Node("f", "filter", null, null,
                        Map.of("from", binding, "expr", "after.id > 0"), Map.of()));
                nodes.add(new PipelineDraft.Node("nested", "nest", null, null,
                        Map.of("from", Map.of("root", filtered ? "f" : binding),
                                "root", Map.of("from", "root", "key", List.of("id"), "embed", List.of())), Map.of()));
                String physical = dotted ? "orders.region" : "orders";
                String expected = dotted ? "custom_lines" : "live_orders";
                var config = new LinkedHashMap<String, Object>();
                config.put("rename", Map.of("prefix", "live_"));
                config.put("matchFieldsByTable", Map.of(expected, List.of("external_no")));
                var targetMetadata = new LinkedHashMap<String, Object>();
                targetMetadata.put("retainedTableNames", List.of(Map.of("sourceTable", dotted ? physical : "old_orders", "targetTable", expected)));
                if (dotted) {
                    config.put("tableMappings", List.of(Map.of("sourceTable", physical, "targetTable", expected)));
                    targetMetadata.put("retainedLiteralTables", List.of(physical));
                }
                nodes.add(new PipelineDraft.Node("t", "target", "mongo", expected, config, targetMetadata));
                var edges = filtered ? List.of(new PipelineDraft.Edge("s-f", "s", "f"), new PipelineDraft.Edge("f-n", "f", "nested"), new PipelineDraft.Edge("n-t", "nested", "t"))
                        : List.of(new PipelineDraft.Edge("s-n", "s", "nested"), new PipelineDraft.Edge("n-t", "nested", "t"));
                var graph = new PipelineDraft.Graph(nodes, edges, new PipelineDraft.Viewport(0, 0, 1));
                var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                        java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
                store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1L, new SourceModel(List.of(
                        new SourceTable(physical, fields, List.of("id"), List.of()),
                        new SourceTable("customers", fields, List.of("id"), List.of())))));
                String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
                store.meta().create(chain, null); store.meta().openEpoch(chain);
                if (multiple) for (long revision : List.of(1L, 2L)) {
                    var request = new PipelineDraft("flow", 1, revision, PipelineDraft.Mode.DAG, "Flow", null, graph,
                            null, null, null, null, java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
                    assertThat(new DraftModelPlanner(store).plan(request, java.util.Set.of("t"))).singleElement().satisfies(plan -> {
                        assertThat(plan.diagnostic()).isNull();
                        assertThat(plan.output().table()).isEqualTo(expected);
                        assertThat(plan.deriveJson().get()).contains("external_no");
                    });
                }
                for (var pipeline : previewAndPublish(store, draft)) {
                    var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
                    assertThat(sync.matchFieldsByTable())
                            .as("canvas=%s dotted=%s filtered=%s aliased=%s", canvas, dotted, filtered, aliased).isEqualTo(Map.of(expected, List.of("external_no")));
                    if (dotted) {
                        assertThat(sync.rename().map()).containsEntry(physical, expected);
                        assertThat(sync.rename().literalTables()).contains(physical);
                    }
                }
                var bound = new LinkedHashMap<String, TargetTable>();
                new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
                assertThat(bound.values()).singleElement().satisfies(table -> {
                    assertThat(table.name()).isEqualTo(expected);
                    assertThat(table.writeKey()).containsExactly("external_no");
                });
            }
        }
    }

    private static io.tapstate.control.core.PipelineDraftService publicationService(InMemoryStorePort store, PipelineDraft draft) {
        return publicationService(store, draft, org.mockito.Mockito.mock(io.tapstate.spi.store.PipelineDraftStore.class));
    }

    private static io.tapstate.control.core.PipelineDraftService publicationService(InMemoryStorePort store, PipelineDraft draft,
            io.tapstate.spi.store.PipelineDraftStore drafts) {
        org.mockito.Mockito.when(drafts.get(draft.pipelineId())).thenReturn(java.util.Optional.of(draft));
        org.mockito.Mockito.when(drafts.publishWithGeneration(org.mockito.Mockito.any())).thenAnswer(call -> {
            PipelineDraft.Publication publication = call.getArgument(0);
            store.artifacts().save(publication.artifact());
            return new io.tapstate.spi.store.PipelineDraftStore.Published(
                    io.tapstate.spi.store.PipelineDraftMutation.PUBLISHED, 0L);
        });
        var audit = new io.tapstate.control.core.AuditGate(record -> {}, java.time.Clock.systemUTC());
        var apply = new io.tapstate.control.core.ApplyService(io.tapstate.core.catalog.TapstateCatalog::load,
                store.artifacts(), audit, store.schemas(), io.tapstate.control.core.PlanAdvisories.none(),
                new StoreBackedDerivedSchemas(store, audit));
        return new io.tapstate.control.core.PipelineDraftService(drafts, audit, apply);
    }

    private static List<PipelineResource> previewAndPublish(InMemoryStorePort store, PipelineDraft draft) {
        var service = publicationService(store, draft);
        var preview = service.preview(draft.pipelineId(), 1);
        var proposed = service.previewCandidate(draft.pipelineId(), draft);
        var published = service.publish(draft.pipelineId(), 1, null, "author").artifact();
        return List.of(preview, proposed, published);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void storedDeclarationDecidesWhichRetainedKeyIsPublished(boolean declared) {
        var store = new InMemoryStorePort();
        var tables = declared ? List.of("orders", "orders_src.orders") : List.of("orders");
        var source = new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                tables.stream().<TableRef>map(TableRef::literal).toList(), null, null);
        store.artifacts().save(source);
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        var fields = List.of(new SourceField("id", "INT", TapstateType.INT64),
                new SourceField("order_no", "INT", TapstateType.INT64), new SourceField("legacy_no", "INT", TapstateType.INT64));
        store.schemas().save(new DiscoveredSourceModel(source.id(), "mysql", 1L, new SourceModel(tables.stream()
                .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList())));
        OpenRingGenerations.forSources(store, "orders_src");
        var overrides = Map.of("live_orders", List.of("order_no"), "archive", List.of("legacy_no"));
        var input = new PipelineDraft.Node("source", "source", "orders_src", "orders", Map.of(), Map.of("sourceSrs", true));
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_orders",
                Map.of("writeMode", "upsert", "rename", Map.of("prefix", "live_"), "matchFieldsByTable", overrides,
                        "tableMappings", List.of(Map.of("sourceTable", "orders_src.orders", "targetTable", "archive"))),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "live_orders"),
                        Map.of("sourceTable", "orders_src.orders", "targetTable", "archive"))));
        var graph = new PipelineDraft.Graph(List.of(input, target),
                List.of(new PipelineDraft.Edge("out", "source", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        String active = declared ? "live_orders" : "archive";
        for (var pipeline : previewAndPublish(store, draft)) {
            var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
            assertThat(sync.matchFieldsByTable()).isEqualTo(Map.of(active, overrides.get(active)));
        }
        assertThat(target.config()).containsEntry("matchFieldsByTable", overrides);
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("flow");
        dag.dagFor("flow");
        assertThat(bound.get("orders").name()).isEqualTo(active);
        assertThat(bound.get("orders").matchFields()).isEqualTo(overrides.get(active));
    }

    @Test
    void regexSiblingDiscoveryDecidesJoinQualificationBeforeAnyWriterBinds() {
        for (String discoveredLeft : List.of("order_history", "orders")) {
            var store = new InMemoryStorePort();
            var right = new SourceResource("right", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null);
            var left = new SourceResource("left", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex("ord.*")), null, null);
            var target = new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null);
            var pipeline = (PipelineResource) new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [right, left]
                    transforms:
                      - {id: shaped, type: join, from: {o: right.orders, c: right.customers}, engine: builtin,
                         sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                    view: {id: separate, from: '/left[.]ord.*/', primary_key: id}
                    serve: {from: shaped, sync: [{id: sink, source: orders_dest,
                      rename: {replace: {from: right.orders, to: ''}}}]}
                    """);
            for (var resource : List.of(right, left, target, pipeline)) store.artifacts().save(resource);
            store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                    Map.of("uri", "u"), null, null, null, null));
            var fields = List.of(new SourceField("id", "INT", TapstateType.INT64, null));
            var rightTables = List.of("orders", "customers").stream()
                    .map(name -> new SourceTable(name, fields, List.of("id"), List.of())).toList();
            store.schemas().save(new DiscoveredSourceModel("right", "mysql", 0L, new SourceModel(rightTables)));
            store.schemas().save(discovered("left", "mysql", new SourceTable(discoveredLeft, fields, List.of("id"), List.of())));
            for (var source : List.of(right, left)) {
                String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
                if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
                store.meta().openEpoch(chain);
            }
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            if (discoveredLeft.equals("orders")) {
                assertRefusedBeforeBinding(store, DslError.ILLEGAL_VALUE);
                assertThatThrownBy(() -> dag.dagFor("p")).isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(DslError.ILLEGAL_VALUE));
                assertThat(bound).isEmpty();
            } else {
                assertThat(dag.writeTargets(pipeline)).anySatisfy(written -> assertThat(written.table()).isEqualTo("orders"));
                // Regex views retain their independent feed-identity admission rule. The
                // binding form selects the same discovered rows under this source selector.
                var originalView = (ViewBlock.Inline) pipeline.view();
                var bindableView = new ViewBlock.Inline(originalView.id(), FromRef.literal("left"),
                        originalView.primaryKey(), originalView.storage(), originalView.execution());
                store.artifacts().save(new PipelineResource(pipeline.id(), pipeline.metadata(), pipeline.sources(),
                        pipeline.transforms(), bindableView, pipeline.serve(), pipeline.settings(), pipeline.experimental()));
                dag.dagFor("p");
                assertThat(bound.get("shaped").name()).isEqualTo("orders");
                assertThat(bound.get("shaped").fields()).filteredOn(TargetField::primaryKey)
                        .extracting(TargetField::name).containsExactly("id");
            }
            assertThatCode(() -> io.tapstate.core.dsl.Workspace.of(List.of(right, left, target, pipeline)))
                    .doesNotThrowAnyException();
        }
    }

    @Test
    void everyStartChecksCurrentSourceEvidenceBeforeBindingOrRecordingAnExplicitKey() {
        var store = seededPipeline(new SyncElement("sync_1", "orders_dest", null, null, null,
                null, null, null, Map.of("orders", List.of("external_order_no"))));
        var fields = List.of(new SourceField("external_order_no", "bigint", TapstateType.INT64),
                new SourceField("id", "bigint", TapstateType.INT64));
        store.schemas().save(discovered("orders_src", "mysql",
                new SourceTable("orders", fields, List.of("external_order_no"), List.of())));
        var bound = new ArrayList<TargetTable>();
        var source = new StoreBackedDagSource(store, capturingBinder(bound));
        assertThatThrownBy(() -> source.prepareStart("p", "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(ActuationError.SYNC_MATCH_PLAN_UNVERIFIED);
                    assertThat(failure.args()).containsEntry("pipeline", "p").containsEntry("node", "sync_1");
                });
        // Non-unique container field is still rejected before recording or binding.
        var containerFields = List.of(new SourceField("external_order_no", "json", TapstateType.JSON),
                new SourceField("id", "bigint", TapstateType.INT64));
        store.schemas().save(discovered("orders_src", "mysql",
                new SourceTable("orders", containerFields, List.of("id"), List.of())));
        assertThatThrownBy(() -> source.prepareStart("p", "default"))
                .isInstanceOfSatisfying(DslException.class, failure -> {
                    assertThat(failure.path()).endsWith("orders.match_fields");
                    assertThat(failure.args()).containsEntry("value", "external_order_no");
                });
        assertThat(store.derivedSchemas().latest("p", "orders_src.orders")).isEmpty();
        assertThat(bound).isEmpty();

        // Non-unique top-level scalar field is accepted as plain-upsert match key.
        store.schemas().save(discovered("orders_src", "mysql",
                new SourceTable("orders", fields, List.of("id"), List.of())));
        source.prepareStart("p", "default");
    }

    @Test
    void standalonePreviewChecksTheCurrentKeyWithoutADraft() {
        var store = seededPipeline(new SyncElement("sync_1", "orders_dest", null, null, null,
                null, null, List.of("number"), null));
        var pipeline = (PipelineResource) store.artifacts().get("p").orElseThrow();
        var fields = List.of(new SourceField("number", "bigint", TapstateType.INT64),
                new SourceField("tenant", "bigint", TapstateType.INT64));
        var source = new StoreBackedDagSource(store);
        store.schemas().save(discovered("orders_src", "mysql",
                new SourceTable("orders", fields, List.of("number"), List.of())));
        assertThat(source.previewDag(pipeline, "samples", "rows", null, "preview")).isNotNull();
        // Partial/non-unique scalar match field is allowed in standalone preview too.
        store.schemas().save(discovered("orders_src", "mysql",
                new SourceTable("orders", fields, List.of("tenant", "number"), List.of())));
        assertThat(source.previewDag(pipeline, "samples", "rows", null, "preview")).isNotNull();
        // Container match field is still refused before writing any derived schema.
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders",
                List.of(new SourceField("number", "json", TapstateType.MAP),
                        new SourceField("tenant", "bigint", TapstateType.INT64)),
                List.of("tenant"), List.of())));
        assertThatThrownBy(() -> source.previewDag(pipeline, "samples", "rows", null, "preview"))
                .isInstanceOfSatisfying(DslException.class, failure ->
                        assertThat(failure.path()).isEqualTo("sync_1.orders.match_fields"));
        assertThat(store.derivedSchemas().latest("p", "orders_src.orders")).isEmpty();
    }

    @Test
    void recoveredBindingsOfOnePhysicalTableValidateTheirOwnOutputKeys() {
        var store = new InMemoryStorePort();
        var src = new SourceResource("src", null, "mongodb", Map.of("uri", "u"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null);
        store.artifacts().save(src);
        store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "v"), null, null, null, null));
        var fields = List.of(new SourceField("id", "long", TapstateType.INT64),
                new SourceField("number", "long", TapstateType.INT64));
        var original = new SourceTable("orders", fields, List.of("id"), List.of());
        var current = new SourceTable("orders", fields, List.of("number"), List.of());
        var withoutId = new SourceTable("orders", List.of(new SourceField("number", "long", TapstateType.INT64)),
                List.of("number"), List.of());
        store.schemas().save(discovered(src.id(), src.connector(), current));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [{id: src, as: left, srs: true}, {id: src, as: right, srs: true}]
                serve:
                  from: [left.orders, right.orders]
                  sync:
                    - id: sync_1
                      source: dest
                      rename:
                        map: {left.orders: archive, right.orders: recent}
                      match_fields_by_table: {archive: [id], recent: [number]}
                """);
        store.artifacts().save(pipeline);
        var retained = new java.util.HashMap<String, SourceTable>();
        retained.put("orders", original);
        var root = StoreBackedDagSource.scopedRoot(store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false, () -> List.of("local"), ParallelismBudget.DEFAULTS,
                mock(RequiredNoteStore.class), mock(ConnectorProvisioner.class),
                store.artifacts(), ignored -> false, (fence, epochs) -> SinkAckFactory.NONE,
                (pass, definitions, snapshot) -> new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(),
                        snapshot.withRetainedTables("left", src, retained)));
        var pass = mock(PipelineConvergencePass.class, RETURNS_DEEP_STUBS);
        when(pass.scope().pipelineId()).thenReturn("p");
        when(pass.intent().desired().revision()).thenReturn(CanonicalHash.of(pipeline));
        when(pass.derivedSchemas()).thenReturn(store.derivedSchemas());

        assertThatThrownBy(() -> root.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ActuationError.SYNC_MATCH_PLAN_UNVERIFIED));
        retained.put("orders", withoutId);
        assertThatThrownBy(() -> root.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(DslException.class,
                        failure -> assertThat(failure.path()).isEqualTo("sync_1.archive.match_fields"));
    }

    @Test
    void nestWithJsFlattenCustomerSupportsNonUniqueDerivedFieldUniquePkAndCreateMatchIndex() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("tpcc", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customer")), null, null));
        store.artifacts().save(new SourceResource("mongo_dst", null, "mongodb-atlas", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(new SourceResource("pg_dst", null, "postgres", Map.of("host", "pg"),
                null, null, null, null));
        store.schemas().save(new DiscoveredSourceModel("tpcc", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("o_w_id", "int", TapstateType.INT64),
                        new SourceField("o_d_id", "int", TapstateType.INT64),
                        new SourceField("o_id", "int", TapstateType.INT64),
                        new SourceField("o_c_id", "int", TapstateType.INT64)),
                        List.of("o_w_id", "o_d_id", "o_id"), List.of()),
                new SourceTable("customer", List.of(
                        new SourceField("c_w_id", "int", TapstateType.INT64),
                        new SourceField("c_d_id", "int", TapstateType.INT64),
                        new SourceField("c_id", "int", TapstateType.INT64),
                        new SourceField("c_first", "varchar", TapstateType.STRING)),
                        List.of("c_w_id", "c_d_id", "c_id"), List.of())))));

        String baseYaml = """
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{id: tpcc, srs: true}]
                transforms:
                  - id: nest_orders
                    from: {o: tpcc.orders, c: tpcc.customer}
                    type: nest
                    root:
                      from: o
                      key: [o_w_id, o_d_id, o_id]
                      embed:
                        - from: c
                          as: object
                          path: customer
                          on: {c_w_id: o_w_id, c_d_id: o_d_id, c_id: o_c_id}
                          key: [c_w_id, c_d_id, c_id]
                  - id: flatten_customer
                    from: nest_orders
                    type: js
                    script: |
                      function process(record, ctx) {
                        if (record.op !== 'd' && record.op !== 'ddl' && record.after && record.after.customer) {
                          var c = record.after.customer;
                          if (c.c_id != null) record.after.customer_id = c.c_id;
                          if (c.c_first != null) record.after.customer_first = c.c_first;
                        }
                        return record;
                      }
                serve:
                  from: flatten_customer
                  sync:
                    - id: sync_out
                      source: %s
                      rename: {map: {orders: orders_enriched}}
                      match_fields: %s
                      create_match_index: true
                """;

        // 1. JS-derived non-unique scalar field (customer_id) succeeds in writeTargets, previewDag, and prepareStart.
        var nonUniquePipeline = (PipelineResource) new DslParser().parse(
                baseYaml.formatted("p_non_unique", "mongo_dst", "[customer_id]"));
        store.artifacts().save(nonUniquePipeline);
        OpenRingGenerations.forSources(store, "tpcc");
        var boundNonUnique = new ArrayList<Map<String, TargetTable>>();
        var dagSource = new StoreBackedDagSource(store, mapCapturingBinder(boundNonUnique));
        assertThat(dagSource.writeTargets(nonUniquePipeline)).hasSize(1);
        assertThat(dagSource.previewDag(nonUniquePipeline, "samples", "rows", null, "prev")).isNotNull();
        var pass = mock(PipelineConvergencePass.class);
        var owner = new io.tapstate.spi.store.WorkloadOwner("node", "boot");
        var nonUniqueClaim = new io.tapstate.spi.store.WorkloadClaimFence(
                new io.tapstate.spi.store.WorkloadClaimKey("cluster-a", io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, "p_non_unique"),
                owner, 1L, 1L, 1L);
        var nonUniqueScope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", "p_non_unique", 1L);
        when(pass.claim()).thenReturn(nonUniqueClaim);
        when(pass.scope()).thenReturn(nonUniqueScope);
        when(pass.intent()).thenReturn(new io.tapstate.spi.store.PipelineIntentSnapshot(nonUniqueScope, 1,
                new io.tapstate.core.lifecycle.DesiredState("p_non_unique",
                        io.tapstate.core.lifecycle.PipelineState.RUNNING, CanonicalHash.of(nonUniquePipeline))));
        when(pass.derivedSchemas()).thenReturn(store.derivedSchemas());
        when(pass.sinkPreparations(org.mockito.ArgumentMatchers.any()))
                .thenReturn(mock(io.tapstate.spi.store.SinkPreparationStore.class));
        when(pass.nestShapes(org.mockito.ArgumentMatchers.anyString())).thenReturn(new io.tapstate.spi.store.NestShapeStore() {
            @Override public java.util.Optional<java.util.Set<String>> read(String step) { return java.util.Optional.empty(); }
            @Override public java.util.Optional<java.util.Set<String>> recordIfAbsent(String step, java.util.Set<String> paths) { return java.util.Optional.empty(); }
        });
        when(pass.guardOriginal(nonUniqueClaim)).thenReturn(() -> {});
        var nonUniquePrepared = dagSource.prepareStart(pass, "default");
        stubCapturedBindings(nonUniquePrepared, pass, nonUniqueScope, nonUniqueClaim);
        boundNonUnique.clear();
        var plannedNonUnique = nonUniquePrepared.plan()
                .dagBuilder().apply(new ExecutionFence(nonUniqueScope, nonUniqueClaim));
        assertSyncMatchBinding(plannedNonUnique, boundNonUnique, List.of("customer_id"),
                false, SinkTarget.MatchMode.NON_UNIQUE);
        // Direct unscoped plannedDagFor also preserves VerifiedMatchPlan (streams, routing, uniqueMatchKey=false).
        boundNonUnique.clear();
        var unscopedNonUnique = dagSource.plannedDagFor("p_non_unique", null);
        assertSyncMatchBinding(unscopedNonUnique, boundNonUnique, List.of("customer_id"),
                false, SinkTarget.MatchMode.NON_UNIQUE);

        // 2. Proven unique composite PK after Nest + JS on MongoDB and JDBC targets succeeds too.
        for (String dest : List.of("mongo_dst", "pg_dst")) {
            String pid = "p_unique_" + dest;
            var uniquePipeline = (PipelineResource) new DslParser().parse(
                    baseYaml.formatted(pid, dest, "[o_w_id, o_d_id, o_id]"));
            store.artifacts().save(uniquePipeline);
            var uniqueClaim = new io.tapstate.spi.store.WorkloadClaimFence(
                    new io.tapstate.spi.store.WorkloadClaimKey("cluster-a", io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, pid),
                    owner, 1L, 1L, 1L);
            var uniqueScope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", pid, 1L);
            when(pass.claim()).thenReturn(uniqueClaim);
            when(pass.scope()).thenReturn(uniqueScope);
            when(pass.intent()).thenReturn(new io.tapstate.spi.store.PipelineIntentSnapshot(uniqueScope, 1,
                    new io.tapstate.core.lifecycle.DesiredState(pid,
                            io.tapstate.core.lifecycle.PipelineState.RUNNING, CanonicalHash.of(uniquePipeline))));
            when(pass.guardOriginal(uniqueClaim)).thenReturn(() -> {});
            var uniquePrepared = dagSource.prepareStart(pass, "default");
            stubCapturedBindings(uniquePrepared, pass, uniqueScope, uniqueClaim);
            boundNonUnique.clear();
            var plannedUnique = uniquePrepared.plan()
                    .dagBuilder().apply(new ExecutionFence(uniqueScope, uniqueClaim));
            assertSyncMatchBinding(plannedUnique, boundNonUnique, List.of("o_w_id", "o_d_id", "o_id"),
                    true, SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
            // Uncoordinated unique selections also succeed on direct unscoped plannedDagFor with safe routing.
            boundNonUnique.clear();
            var unscopedUnique = dagSource.plannedDagFor(pid, null);
            assertSyncMatchBinding(unscopedUnique, boundNonUnique, List.of("o_w_id", "o_d_id", "o_id"),
                    true, SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        }

        // 3. Container field (customer: MAP) and absent field are still rejected with DslException.
        for (String badMatch : List.of("[customer]", "[missing_field]")) {
            var badPipeline = (PipelineResource) new DslParser().parse(
                    baseYaml.formatted("p_bad", "mongo_dst", badMatch));
            store.artifacts().save(badPipeline);
            assertThatThrownBy(() -> dagSource.writeTargets(badPipeline))
                    .isInstanceOfSatisfying(DslException.class, failure ->
                            assertThat(failure.path()).isEqualTo("sync_out.orders_enriched.match_fields"));
        }
    }

    @Test
    void postgresTargetWithProvenUniqueMatchFieldsUsesUncoordinatedUniqueTableOrderedMode() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("mysql_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null));
        store.artifacts().save(new SourceResource("pg_dst", null, "postgres", Map.of("host", "pg"),
                null, null, null, null));
        store.artifacts().save(new SourceResource("mongo_dst", null, "mongodb-atlas", Map.of("uri", "u"),
                null, null, null, null));
        store.schemas().save(new DiscoveredSourceModel("mysql_src", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("order_no", "varchar", TapstateType.STRING),
                        new SourceField("amount", "int", TapstateType.INT64)),
                        List.of("id"),
                        List.of(new io.tapstate.spi.store.SourceIndex("uq_order_no", List.of("order_no"), true)),
                        null, List.of(List.of("order_no"))),
                new SourceTable("customers", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("cust_no", "varchar", TapstateType.STRING)),
                        List.of("id"),
                        List.of(new io.tapstate.spi.store.SourceIndex("uq_cust_no", List.of("cust_no"), true)),
                        null, List.of(List.of("cust_no")))))));
        OpenRingGenerations.forSources(store, "mysql_src");

        var parallelPg = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pg_unique_parallel
                source: [{id: mysql_src, srs: true}]
                serve:
                  from: [mysql_src.orders, mysql_src.customers]
                  sync:
                    - id: sync_pg
                      source: pg_dst
                      execution: {parallelism: 4}
                      match_fields_by_table:
                        orders: [order_no]
                        customers: [cust_no]
                """);
        store.artifacts().save(parallelPg);
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dagSource = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        var planned = dagSource.plannedDagFor("pg_unique_parallel", null);

        assertThat(planned.shape().isNative("serve.sync_pg")).isTrue();
        assertThat(planned.shape().effectiveOf("serve.sync_pg")).isEqualTo(4);
        assertThat(planned.shape().sinkTargetsOf("serve.sync_pg").get("orders")).satisfies(target -> {
            assertThat(target.table()).isEqualTo("orders");
            assertThat(target.keyColumns()).containsExactly("order_no");
            assertThat(target.matchMode()).isEqualTo(SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
            assertThat(target.uncoordinatedUniqueMatchFields()).isTrue();
            assertThat(target.explicitMatchFields()).isFalse();
            assertThat(target.nonUniqueMatchFields()).isFalse();
        });
        assertThat(planned.shape().sinkTargetsOf("serve.sync_pg").get("customers")).satisfies(target -> {
            assertThat(target.table()).isEqualTo("customers");
            assertThat(target.keyColumns()).containsExactly("cust_no");
            assertThat(target.matchMode()).isEqualTo(SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        });
        assertThat(bound).singleElement().satisfies(targets -> {
            assertThat(targets.get("orders").matchFields()).containsExactly("order_no");
            assertThat(targets.get("orders").uniqueMatchKey()).isTrue();
            assertThat(targets.get("customers").matchFields()).containsExactly("cust_no");
            assertThat(targets.get("customers").uniqueMatchKey()).isTrue();
        });

        var serialPg = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: pg_unique_serial
                source: [{id: mysql_src, srs: true}]
                serve:
                  from: mysql_src.orders
                  sync:
                    - id: sync_pg
                      source: pg_dst
                      execution: {parallelism: 1}
                      match_fields: [order_no]
                """);
        store.artifacts().save(serialPg);
        bound.clear();
        var plannedSerial = dagSource.plannedDagFor("pg_unique_serial", null);
        assertThat(plannedSerial.shape().isNative("serve.sync_pg")).isFalse();
        assertThat(plannedSerial.shape().sinkTargets().get("serve.sync_pg").get("orders").matchMode())
                .isEqualTo(SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        assertThat(bound).singleElement().satisfies(targets -> {
            assertThat(targets.get("orders").matchFields()).containsExactly("order_no");
            assertThat(targets.get("orders").uniqueMatchKey()).isTrue();
        });

        var mixedTargets = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: mixed_mongo_pg_unique
                source: [{id: mysql_src, srs: true}]
                serve:
                  from: mysql_src.orders
                  sync:
                    - id: sync_mongo
                      source: mongo_dst
                      rename: {map: {orders: orders_mongo}}
                      execution: {parallelism: 4}
                      match_fields: [order_no]
                    - id: sync_pg
                      source: pg_dst
                      rename: {map: {orders: orders_pg}}
                      execution: {parallelism: 4}
                      match_fields: [order_no]
                """);
        store.artifacts().save(mixedTargets);
        bound.clear();
        var plannedMixed = dagSource.plannedDagFor("mixed_mongo_pg_unique", null);
        assertThat(plannedMixed.shape().sinkTargetsOf("serve.sync_mongo").get("orders").matchMode())
                .isEqualTo(SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        assertThat(plannedMixed.shape().sinkTargetsOf("serve.sync_pg").get("orders").matchMode())
                .isEqualTo(SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
        assertThat(bound).hasSize(2).allSatisfy(targets -> {
            assertThat(targets.get("orders").matchFields()).containsExactly("order_no");
            assertThat(targets.get("orders").uniqueMatchKey()).isTrue();
        });

        // Verify PdkSinkWriterFactory & FencedSinkWriterFactory selected-key verification capabilities.
        var pgOrderTable = bound.getLast().get("orders");
        var pgFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of("orders", pgOrderTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(pgFactory.supportsParallelKeyMoves()).isFalse();
        assertThat(pgFactory.supportsSelectedKeyVerification()).isTrue();
        assertThat(pgFactory.defersCreation("orders")).isFalse();

        var decimal = new io.tapstate.core.common.NumericType(64, true, true, false,
                new java.math.BigDecimal("-99999999999999.9999"),
                new java.math.BigDecimal("99999999999999.9999"), 18, 4);
        var deferredTable = new TargetTable("orders_dec", List.of(
                new TargetField("id", "bigint", true, TapstateType.INT64),
                new TargetField("order_no", "varchar", false, TapstateType.STRING),
                TargetField.deferredDecimal("amount", decimal)),
                List.of(), null, List.of("order_no"), "hash", true, true);
        var mongoFactory = new PdkSinkWriterFactory("mongodb-atlas", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of("orders", deferredTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(mongoFactory.supportsParallelKeyMoves()).isTrue();
        assertThat(mongoFactory.supportsSelectedKeyVerification()).isTrue();
        assertThat(mongoFactory.defersCreation("orders")).isTrue();
        assertThat(mongoFactory.defersCreation("missing")).isFalse();

        var oracleFactory = new PdkSinkWriterFactory("oracle", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of("orders", pgOrderTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(oracleFactory.supportsParallelKeyMoves()).isFalse();
        assertThat(oracleFactory.supportsSelectedKeyVerification()).isFalse();
        assertThatThrownBy(() -> oracleFactory.prepareTargetConstraints(null, Map.of()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("verifiable upsert sink");
        var seenConstraints = new java.util.ArrayList<io.tapstate.spi.sink.TargetKeyConstraints>();
        assertThatThrownBy(() -> oracleFactory.verifyBeforePeerClear(null, Map.of("orders", seenConstraints::add)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(seenConstraints).singleElement().satisfies(c -> assertThat(c.exactScalarEquality()).isFalse());

        var viewFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of("orders", pgOrderTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.VIEW);
        assertThat(viewFactory.supportsSelectedKeyVerification()).isFalse();
        var appendFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.APPEND,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of("orders", pgOrderTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(appendFactory.supportsSelectedKeyVerification()).isFalse();
        var ddlApplyFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.APPLY, Map.of("orders", pgOrderTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(ddlApplyFactory.supportsSelectedKeyVerification()).isFalse();
        var emptyFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of(), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(emptyFactory.supportsSelectedKeyVerification()).isFalse();
        var unwindUniqueTable = new TargetTable("orders_unwound", pgOrderTable.fields(), List.of(),
                new io.tapstate.spi.sink.UnwindIdentity(List.of("id"), "pos"),
                List.of("order_no"), "hash", true, false);
        var unwindFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL, Map.of("orders", unwindUniqueTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(unwindFactory.supportsSelectedKeyVerification()).isFalse();
        var nonUniqueUnwindTable = new TargetTable("orders_unwound", pgOrderTable.fields(), List.of(),
                new io.tapstate.spi.sink.UnwindIdentity(List.of("id"), "pos"),
                List.of("order_no"), "hash", false, false);
        var mixedPgFactory = new PdkSinkWriterFactory("postgres", Map.of(), io.tapstate.spi.sink.WriteMode.UPSERT,
                io.tapstate.spi.sink.DdlPolicy.FAIL,
                Map.of("orders", pgOrderTable, "items", nonUniqueUnwindTable), null,
                io.tapstate.spi.sink.OnFullLoad.APPEND, true, PipelineNode.Purpose.SYNC);
        assertThat(mixedPgFactory.supportsSelectedKeyVerification()).isTrue();

        var fenced = (io.tapstate.runtime.engine.PreparesTargets) FencedSinkWriterFactory.heldTo(
                mongoFactory, new ExecutionFence("p", 1, 1));
        assertThat(fenced.supportsSelectedKeyVerification()).isTrue();
        assertThat(fenced.defersCreation("orders")).isTrue();
    }

    @Test
    void downgradedInferredNestPeersAlignRoutingMatchModeWithBoundWriterTarget() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("tpcc", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customer")), null, null));
        store.artifacts().save(new SourceResource("mongo_exp", null, "mongodb-atlas",
                Map.of("isUri", true, "uri", "mongodb://mongo-a:27017/db_exp"), null, null, null, null));
        store.artifacts().save(new SourceResource("mongo_distinct", null, "mongodb-atlas",
                Map.of("isUri", true, "uri", "mongodb://mongo-b:27017/db_distinct"), null, null, null, null));
        store.artifacts().save(new SourceResource("mongo_shared_1", null, "mongodb-atlas",
                Map.of("isUri", true, "uri", "mongodb://mongo-c:27017/db_shared"), null, null, null, null));
        store.artifacts().save(new SourceResource("mongo_shared_2", null, "mongodb-atlas",
                Map.of("isUri", true, "uri", "mongodb://mongo-c:27017/db_shared"), null, null, null, null));
        store.schemas().save(new DiscoveredSourceModel("tpcc", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("o_id", "int", TapstateType.INT64),
                        new SourceField("o_c_id", "int", TapstateType.INT64)),
                        List.of("o_id"), List.of()),
                new SourceTable("customer", List.of(
                        new SourceField("c_id", "int", TapstateType.INT64),
                        new SourceField("c_first", "varchar", TapstateType.STRING)),
                        List.of("c_id"), List.of())))));
        OpenRingGenerations.forSources(store, "tpcc");

        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: nest_downgraded_inferred_peers
                source: [{id: tpcc, srs: true}]
                transforms:
                  - id: nest_orders
                    from: {o: tpcc.orders, c: tpcc.customer}
                    type: nest
                    root:
                      from: o
                      key: [o_id]
                      embed:
                        - from: c
                          as: object
                          path: customer
                          on: {c_id: o_c_id}
                          key: [c_id]
                serve:
                  from: nest_orders
                  sync:
                    - id: sync_explicit
                      source: mongo_exp
                      execution: {parallelism: 2}
                      match_fields: [o_id]
                    - id: sync_distinct_peer
                      source: mongo_distinct
                      execution: {parallelism: 2}
                    - id: sync_shared_peer_1
                      source: mongo_shared_1
                      execution: {parallelism: 2}
                    - id: sync_shared_peer_2
                      source: mongo_shared_2
                      execution: {parallelism: 2}
                """);
        store.artifacts().save(pipeline);
        var boundByNode = new LinkedHashMap<String, Map<String, TargetTable>>();
        StoreBackedDagSource.SinkWriterBinder capturing = new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public SupplierEx<SinkWriter> bind(String connectorId, Map<String, Object> settings,
                    io.tapstate.spi.sink.WriteMode writeMode, io.tapstate.spi.sink.DdlPolicy ddl,
                    TargetTable target, PipelineNode node) {
                boundByNode.put(node.nodeId(), target == null ? Map.of() : Map.of(target.name(), target));
                return (SupplierEx<SinkWriter>) () -> null;
            }

            @Override
            public SupplierEx<SinkWriter> bind(String connectorId, Map<String, Object> settings,
                    io.tapstate.spi.sink.WriteMode writeMode, io.tapstate.spi.sink.DdlPolicy ddl,
                    Map<String, TargetTable> targets, PipelineNode node) {
                boundByNode.put(node.nodeId(), targets);
                return (SupplierEx<SinkWriter>) () -> null;
            }
        };
        var dagSource = new StoreBackedDagSource(store, capturing);
        var pass = mock(PipelineConvergencePass.class);
        var owner = new io.tapstate.spi.store.WorkloadOwner("node", "boot");
        var claim = new io.tapstate.spi.store.WorkloadClaimFence(
                new io.tapstate.spi.store.WorkloadClaimKey("cluster-a",
                        io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, "nest_downgraded_inferred_peers"),
                owner, 1L, 1L, 1L);
        var scope = new io.tapstate.spi.store.PipelineIntentScope(
                "cluster-a", 1, "cache-a", "nest_downgraded_inferred_peers", 1L);
        when(pass.claim()).thenReturn(claim);
        when(pass.scope()).thenReturn(scope);
        when(pass.intent()).thenReturn(new io.tapstate.spi.store.PipelineIntentSnapshot(scope, 1,
                new io.tapstate.core.lifecycle.DesiredState("nest_downgraded_inferred_peers",
                        io.tapstate.core.lifecycle.PipelineState.RUNNING, CanonicalHash.of(pipeline))));
        when(pass.derivedSchemas()).thenReturn(store.derivedSchemas());
        when(pass.sinkPreparations(org.mockito.ArgumentMatchers.any()))
                .thenReturn(mock(io.tapstate.spi.store.SinkPreparationStore.class));
        when(pass.nestShapes(org.mockito.ArgumentMatchers.anyString())).thenReturn(new io.tapstate.spi.store.NestShapeStore() {
            @Override public java.util.Optional<java.util.Set<String>> read(String step) { return java.util.Optional.empty(); }
            @Override public java.util.Optional<java.util.Set<String>> recordIfAbsent(String step, java.util.Set<String> paths) { return java.util.Optional.empty(); }
        });
        when(pass.guardOriginal(claim)).thenReturn(() -> {});
        var prepared = dagSource.prepareStart(pass, "default");
        stubCapturedBindings(prepared, pass, scope, claim);
        var planned = prepared.plan().dagBuilder().apply(new ExecutionFence(scope, claim));

        // Explicit writer and distinct inferred peer stay coordinated unique on both routing and writer binding.
        for (String coordinatedNode : List.of("sync_explicit", "sync_distinct_peer")) {
            assertThat(planned.shape().sinkTargetsOf("serve." + coordinatedNode).values()).singleElement()
                    .satisfies(sinkTarget -> {
                        assertThat(sinkTarget.matchMode()).isEqualTo(SinkTarget.MatchMode.COORDINATED_UNIQUE);
                        assertThat(sinkTarget.keyColumns()).containsExactly("o_id");
                    });
            assertThat(boundByNode.get(coordinatedNode).values()).singleElement().satisfies(table -> {
                assertThat(table.matchFields()).containsExactly("o_id");
                assertThat(table.uniqueMatchKey()).isTrue();
            });
        }
        // Downgraded inferred peers targeting the same DB+collection via different connection IDs
        // classify as NON_UNIQUE on both routing and writer binding.
        for (String sharedNode : List.of("sync_shared_peer_1", "sync_shared_peer_2")) {
            assertThat(planned.shape().sinkTargetsOf("serve." + sharedNode).values()).singleElement()
                    .satisfies(sinkTarget -> {
                        assertThat(sinkTarget.matchMode()).isEqualTo(SinkTarget.MatchMode.NON_UNIQUE);
                        assertThat(sinkTarget.keyColumns()).containsExactly("o_id");
                    });
            assertThat(boundByNode.get(sharedNode).values()).singleElement().satisfies(table -> {
                assertThat(table.matchFields()).containsExactly("o_id");
                assertThat(table.uniqueMatchKey()).isFalse();
            });
        }
    }

    private static void assertSyncMatchBinding(DagSource.PlannedDag planned, List<Map<String, TargetTable>> bound,
            List<String> expectedKey, boolean expectedUnique, SinkTarget.MatchMode expectedMode) {
        assertThat(planned.shape().sinkTargetsOf("serve.sync_out").values()).singleElement()
                .satisfies(sinkTarget -> {
                    assertThat(sinkTarget.keyColumns()).containsExactlyElementsOf(expectedKey);
                    assertThat(sinkTarget.matchMode()).isEqualTo(expectedMode);
                    assertThat(sinkTarget.explicitMatchFields())
                            .isEqualTo(expectedMode == SinkTarget.MatchMode.COORDINATED_UNIQUE);
                    assertThat(sinkTarget.uncoordinatedUniqueMatchFields())
                            .isEqualTo(expectedMode == SinkTarget.MatchMode.UNCOORDINATED_UNIQUE);
                    assertThat(sinkTarget.nonUniqueMatchFields())
                            .isEqualTo(expectedMode == SinkTarget.MatchMode.NON_UNIQUE);
                });
        assertThat(bound).singleElement().satisfies(targets ->
                assertThat(targets.values()).singleElement().satisfies(table -> {
                    assertThat(table.matchFields()).containsExactlyElementsOf(expectedKey);
                    assertThat(table.uniqueMatchKey()).isEqualTo(expectedUnique);
                    assertThat(table.createMatchIndex()).isTrue();
                }));
        bound.clear();
    }

    private static void stubCapturedBindings(DagSource.StartPreparation prepared, PipelineConvergencePass pass,
            io.tapstate.spi.store.PipelineIntentScope scope, io.tapstate.spi.store.WorkloadClaimFence claim) {
        var artifacts = prepared.artifactSnapshot().orElseThrow();
        var pipeline = (PipelineResource) artifacts.get(scope.pipelineId()).orElseThrow();
        var sources = new LinkedHashMap<String, PipelineCaptureBindings.LoggedSource>();
        for (String id : pipeline.sourceIds()) {
            var source = (SourceResource) artifacts.get(id).orElseThrow();
            var resolution = SourceCaptureResolution.forPipeline(pipeline, source,
                    prepared.sourceModels().orElseThrow().model(source)).orElseThrow();
            var context = new io.tapstate.spi.store.SrsConsumerContext(
                    new io.tapstate.spi.store.SrsConsumerKey(resolution.chainId().value(), pipeline.id(), id),
                    scope.stateGeneration());
            var membership = new io.tapstate.spi.store.SrsConsumerMembership(
                    context, 1, false, java.util.Set.copyOf(resolution.tables()), claim);
            var floors = new LinkedHashMap<String, Long>();
            resolution.tables().forEach(table -> floors.put(table, -1L));
            sources.put(id, new PipelineCaptureBindings.LoggedSource(
                    io.tapstate.spi.store.SrsConsumerRun.of(scope, membership), 1, floors));
        }
        when(pass.captureBindings(claim)).thenReturn(
                new PipelineCaptureBindings(new ExecutionFence(scope, claim), sources, true));
    }

    @Test
    void twoStreamsSharingOnePhysicalTableResumeWithRetainedNonUniqueSelection() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders_a"), TableRef.literal("orders_b")), null, null));
        store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        var cols = List.of(
                new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("tag", "varchar", TapstateType.STRING));
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders_a", cols, List.of("id"), List.of()),
                new SourceTable("orders_b", cols, List.of("id"), List.of())))));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: shared_p
                source: [{id: src, srs: true}]
                serve:
                  from: [src.orders_a, src.orders_b]
                  sync:
                    - id: sync_1
                      source: dest
                      rename: {map: {orders_a: all_orders, orders_b: all_orders}}
                      match_fields: [id]
                """);
        store.artifacts().save(pipeline);
        OpenRingGenerations.forSources(store, "src");

        // First start computes non-unique deterministic origin hash across both streams.
        var bound = new ArrayList<Map<String, TargetTable>>();
        new StoreBackedDagSource(store, mapCapturingBinder(bound)).plannedDagFor("shared_p", null);
        var firstBound = bound.getLast().values().iterator().next();
        assertThat(firstBound.uniqueMatchKey()).isFalse();
        assertThat(firstBound.matchFields()).containsExactly("id");
        assertThat(firstBound.matchOriginHash()).isNotBlank();

        // Restart with the retained physical table entry must succeed for both streams writing all_orders.
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", "shared_p", 1L);
        var retained = new java.util.ArrayList<io.tapstate.spi.store.SinkPreparationStore.Input>();
        retained.add(new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(scope, PipelineNode.Purpose.SYNC, "sync_1", "all_orders"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("id"), firstBound.matchOriginHash()));
        var root = StoreBackedDagSource.scopedRoot(store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false, () -> List.of("local"), ParallelismBudget.DEFAULTS,
                mock(RequiredNoteStore.class), mock(ConnectorProvisioner.class),
                store.artifacts(), ignored -> false, (fence, epochs) -> SinkAckFactory.NONE,
                (p, defs, snap) -> new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), snap, retained));
        var pass = mock(PipelineConvergencePass.class, RETURNS_DEEP_STUBS);
        when(pass.scope()).thenReturn(scope);
        when(pass.intent().desired().revision()).thenReturn(CanonicalHash.of(pipeline));
        when(pass.derivedSchemas()).thenReturn(store.derivedSchemas());
        assertThatCode(() -> root.prepareStart(pass, "default")).doesNotThrowAnyException();

        // Changing the selection or having an unmapped retained table is still rejected.
        retained.set(0, new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(scope, PipelineNode.Purpose.SYNC, "sync_1", "all_orders"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("tag"), "1".repeat(64)));
        assertThatThrownBy(() -> root.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
    }

    @Test
    void sharedPhysicalTableWithExtraColumnReconcilesOnePreparationInputAndRejectsTypeConflict() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders_a"), TableRef.literal("orders_b")), null, null));
        store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders_a", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("tag", "varchar", TapstateType.STRING),
                        new SourceField("note", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of()),
                new SourceTable("orders_b", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("tag", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of())))));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: shared_extra_col
                source: [{id: src, srs: true}]
                serve:
                  from: [src.orders_a, src.orders_b]
                  sync:
                    - id: sync_1
                      source: dest
                      rename: {map: {orders_a: all_orders, orders_b: all_orders}}
                      match_fields: [id]
                """);
        store.artifacts().save(pipeline);
        OpenRingGenerations.forSources(store, "src");

        var bound = new ArrayList<Map<String, TargetTable>>();
        var planned = new StoreBackedDagSource(store, mapCapturingBinder(bound)).plannedDagFor("shared_extra_col", null);
        // Routing remains keyed by stream while both streams bind one reconciled preparation model.
        assertThat(planned.shape().sinkTargetsOf("serve.sync_1")).containsOnlyKeys("orders_a", "orders_b");
        var boundTargets = bound.getLast();
        assertThat(boundTargets).containsOnlyKeys("orders_a", "orders_b");
        assertThat(boundTargets.get("orders_a")).isEqualTo(boundTargets.get("orders_b"));
        assertThat(boundTargets.get("orders_a").fields()).extracting(TargetField::name)
                .containsExactly("id", "tag", "note");

        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", "shared_extra_col", 1L);
        var factory = new PdkSinkWriterFactory("mongodb", Map.of("uri", "u"),
                io.tapstate.spi.sink.WriteMode.UPSERT, io.tapstate.spi.sink.DdlPolicy.FAIL,
                boundTargets, new PipelineNode("shared_extra_col", "sync_1"),
                io.tapstate.spi.sink.OnFullLoad.APPEND, true);
        var inputs = factory.preparationInputs(scope);
        assertThat(inputs).hasSize(1);
        assertThat(inputs.getFirst().key().target()).isEqualTo("all_orders");

        // Incompatible column types across streams sharing one physical table fail closed during planning.
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 2, new SourceModel(List.of(
                new SourceTable("orders_a", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("amount", "bigint", TapstateType.INT64)),
                        List.of("id"), List.of()),
                new SourceTable("orders_b", List.of(
                        new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("amount", "varchar", TapstateType.STRING)),
                        List.of("id"), List.of())))));
        assertThatThrownBy(() -> new StoreBackedDagSource(store, mapCapturingBinder(new ArrayList<>()))
                .plannedDagFor("shared_extra_col", null))
                .isInstanceOf(DslException.class)
                .hasMessageContaining("all_orders")
                .hasMessageContaining("incompatible-field:amount");
    }

    @Test
    void nestWithNonUniqueExplicitAndInferredPeerSurvivesRestartRecovery() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customer")), null, null));
        store.artifacts().save(new SourceResource("dest_a", null, "mongodb-atlas", Map.of("uri", "u1"),
                null, null, null, null));
        store.artifacts().save(new SourceResource("dest_b", null, "mongodb-atlas", Map.of("uri", "u2"),
                null, null, null, null));
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("o_id", "bigint", TapstateType.INT64),
                        new SourceField("o_c_id", "bigint", TapstateType.INT64)),
                        List.of("o_id"), List.of()),
                new SourceTable("customer", List.of(
                        new SourceField("c_id", "bigint", TapstateType.INT64),
                        new SourceField("c_name", "varchar", TapstateType.STRING)),
                        List.of("c_id"), List.of())))));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: nest_non_unique_peer
                source: [{id: src, srs: true}]
                transforms:
                  - id: nest_orders
                    from: {o: src.orders, c: src.customer}
                    type: nest
                    root:
                      from: o
                      key: [o_id]
                      embed:
                        - from: c
                          as: object
                          path: customer
                          on: {c_id: o_c_id}
                          key: [c_id]
                serve:
                  from: nest_orders
                  sync:
                    - id: sync_non_unique
                      source: dest_a
                      rename: {map: {orders: orders_by_customer}}
                      match_fields: [o_c_id]
                    - id: sync_inferred
                      source: dest_b
                      rename: {map: {orders: orders_by_id}}
                """);
        store.artifacts().save(pipeline);
        OpenRingGenerations.forSources(store, "src");

        // First start succeeds and retains only the explicit non-unique selection.
        var bound = new ArrayList<Map<String, TargetTable>>();
        new StoreBackedDagSource(store, mapCapturingBinder(bound)).plannedDagFor("nest_non_unique_peer", null);
        var nonUniqueTarget = bound.stream()
                .flatMap(map -> map.values().stream())
                .filter(t -> t.name().equals("orders_by_customer"))
                .findFirst().orElseThrow();
        assertThat(nonUniqueTarget.uniqueMatchKey()).isFalse();
        assertThat(nonUniqueTarget.matchFields()).containsExactly("o_c_id");
        assertThat(nonUniqueTarget.matchOriginHash()).isNotBlank();
        var inferredTarget = bound.stream()
                .flatMap(map -> map.values().stream())
                .filter(t -> t.name().equals("orders_by_id"))
                .findFirst().orElseThrow();
        assertThat(inferredTarget.matchFields()).isNull();

        // Ordinary restart with retained roster (with or without an empty receipt for the inferred peer) succeeds.
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", "nest_non_unique_peer", 1L);
        var retained = new ArrayList<io.tapstate.spi.store.SinkPreparationStore.Input>();
        retained.add(new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(
                        scope, PipelineNode.Purpose.SYNC, "sync_non_unique", "orders_by_customer"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("o_c_id"), nonUniqueTarget.matchOriginHash()));
        var root = StoreBackedDagSource.scopedRoot(store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false, () -> List.of("local"), ParallelismBudget.DEFAULTS,
                mock(RequiredNoteStore.class), mock(ConnectorProvisioner.class),
                store.artifacts(), ignored -> false, (fence, epochs) -> SinkAckFactory.NONE,
                (p, defs, snap) -> new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), snap, retained));
        var pass = mock(PipelineConvergencePass.class, RETURNS_DEEP_STUBS);
        when(pass.scope()).thenReturn(scope);
        when(pass.intent().desired().revision()).thenReturn(CanonicalHash.of(pipeline));
        when(pass.derivedSchemas()).thenReturn(store.derivedSchemas());
        assertThatCode(() -> root.prepareStart(pass, "default")).doesNotThrowAnyException();

        retained.add(new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(
                        scope, PipelineNode.Purpose.SYNC, "sync_inferred", "orders_by_id"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true, List.of(), null));
        assertThatCode(() -> root.prepareStart(pass, "default")).doesNotThrowAnyException();

        // Changing the non-unique selection still fails recovery.
        retained.set(0, new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(
                        scope, PipelineNode.Purpose.SYNC, "sync_non_unique", "orders_by_customer"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("o_id"), "1".repeat(64)));
        assertThatThrownBy(() -> root.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SYNC_MATCH_CHANGE_UNVERIFIED));

        // A unique Nest still rejects an unretained inferred peer on restart.
        var uniqueNest = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: nest_unique_peer
                source: [{id: src, srs: true}]
                transforms:
                  - id: nest_orders
                    from: {o: src.orders, c: src.customer}
                    type: nest
                    root:
                      from: o
                      key: [o_id]
                      embed:
                        - from: c
                          as: object
                          path: customer
                          on: {c_id: o_c_id}
                          key: [c_id]
                serve:
                  from: nest_orders
                  sync:
                    - id: sync_unique
                      source: dest_a
                      rename: {map: {orders: orders_unique}}
                      match_fields: [o_id]
                    - id: sync_inferred
                      source: dest_b
                      rename: {map: {orders: orders_by_id}}
                """);
        store.artifacts().save(uniqueNest);
        var uniqueBound = new ArrayList<Map<String, TargetTable>>();
        var uniqueScope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", "nest_unique_peer", 1L);
        var uniqueClaim = new io.tapstate.spi.store.WorkloadClaimFence(
                new io.tapstate.spi.store.WorkloadClaimKey("cluster-a", io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, "nest_unique_peer"),
                new io.tapstate.spi.store.WorkloadOwner("node", "boot"), 1L, 1L, 1L);
        var uniquePass = mock(PipelineConvergencePass.class, RETURNS_DEEP_STUBS);
        when(uniquePass.claim()).thenReturn(uniqueClaim);
        when(uniquePass.scope()).thenReturn(uniqueScope);
        when(uniquePass.intent()).thenReturn(new io.tapstate.spi.store.PipelineIntentSnapshot(uniqueScope, 1,
                new io.tapstate.core.lifecycle.DesiredState("nest_unique_peer",
                        io.tapstate.core.lifecycle.PipelineState.RUNNING, CanonicalHash.of(uniqueNest))));
        when(uniquePass.derivedSchemas()).thenReturn(store.derivedSchemas());
        when(uniquePass.sinkPreparations(org.mockito.ArgumentMatchers.any()))
                .thenReturn(mock(io.tapstate.spi.store.SinkPreparationStore.class));
        when(uniquePass.nestShapes(org.mockito.ArgumentMatchers.anyString())).thenReturn(new io.tapstate.spi.store.NestShapeStore() {
            @Override public java.util.Optional<java.util.Set<String>> read(String step) { return java.util.Optional.empty(); }
            @Override public java.util.Optional<java.util.Set<String>> recordIfAbsent(String step, java.util.Set<String> paths) { return java.util.Optional.empty(); }
        });
        when(uniquePass.guardOriginal(uniqueClaim)).thenReturn(() -> {});
        var uniqueDagSource = new StoreBackedDagSource(store, mapCapturingBinder(uniqueBound));
        var uniquePrepared = uniqueDagSource.prepareStart(uniquePass, "default");
        stubCapturedBindings(uniquePrepared, uniquePass, uniqueScope, uniqueClaim);
        uniquePrepared.plan().dagBuilder().apply(new ExecutionFence(uniqueScope, uniqueClaim));
        var uniqueTarget = uniqueBound.stream()
                .flatMap(map -> map.values().stream())
                .filter(t -> t.name().equals("orders_unique"))
                .findFirst().orElseThrow();
        var retainedInferredTarget = uniqueBound.stream()
                .flatMap(map -> map.values().stream())
                .filter(t -> t.name().equals("orders_by_id"))
                .findFirst().orElseThrow();
        assertThat(retainedInferredTarget.matchFields()).containsExactly("o_id");
        assertThat(retainedInferredTarget.matchOriginHash()).isNotBlank();

        // A non-unique Nest also rejects a previously retained inferred-peer entry (downgrade from unique Nest).
        retained.set(0, new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(
                        scope, PipelineNode.Purpose.SYNC, "sync_non_unique", "orders_by_customer"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("o_c_id"), nonUniqueTarget.matchOriginHash()));
        retained.set(1, new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(
                        scope, PipelineNode.Purpose.SYNC, "sync_inferred", "orders_by_id"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("o_id"), retainedInferredTarget.matchOriginHash()));
        assertThatThrownBy(() -> root.prepareStart(pass, "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SYNC_MATCH_CHANGE_UNVERIFIED));

        // A unique Nest still rejects an unretained inferred peer on restart.
        var uniqueRetained = List.of(new io.tapstate.spi.store.SinkPreparationStore.Input(
                new io.tapstate.spi.store.SinkPreparationStore.Key(
                        uniqueScope, PipelineNode.Purpose.SYNC, "sync_unique", "orders_unique"),
                "0".repeat(64), io.tapstate.core.model.OnFullLoad.APPEND, true,
                List.of("o_id"), uniqueTarget.matchOriginHash()));
        var uniqueRoot = StoreBackedDagSource.scopedRoot(store, NestSettings.defaults(), StoreReachability.assumingReachable(),
                SourcePlacement.anyMember(), false, () -> List.of("local"), ParallelismBudget.DEFAULTS,
                mock(RequiredNoteStore.class), mock(ConnectorProvisioner.class),
                store.artifacts(), ignored -> false, (fence, epochs) -> SinkAckFactory.NONE,
                (p, defs, snap) -> new StoreBackedDagSource.CapturedStartGuard.Inspection(Map.of(), snap, uniqueRetained));
        assertThatThrownBy(() -> uniqueRoot.prepareStart(uniquePass, "default"))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.spi.store.IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
    }

    @Test
    void nestWithUniqueAndNullableNonUniqueDestinationsExcludesNonUniqueFromOutputHistory() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.literal("customer")), null, null));
        store.artifacts().save(new SourceResource("dest_a", null, "mongodb-atlas", Map.of("uri", "u1"),
                null, null, null, null));
        store.artifacts().save(new SourceResource("dest_b", null, "mongodb-atlas", Map.of("uri", "u2"),
                null, null, null, null));
        store.schemas().save(new DiscoveredSourceModel("src", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(
                        new SourceField("o_id", "bigint", TapstateType.INT64),
                        new SourceField("o_c_id", "bigint", TapstateType.INT64)),
                        List.of("o_id"), List.of()),
                new SourceTable("customer", List.of(
                        new SourceField("c_id", "bigint", TapstateType.INT64),
                        new SourceField("c_name", "varchar", TapstateType.STRING)),
                        List.of("c_id"), List.of())))));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: mixed_nest
                source: [{id: src, srs: true}]
                transforms:
                  - id: nest_orders
                    from: {o: src.orders, c: src.customer}
                    type: nest
                    root:
                      from: o
                      key: [o_id]
                      embed:
                        - from: c
                          as: object
                          path: customer
                          on: {c_id: o_c_id}
                          key: [c_id]
                serve:
                  from: nest_orders
                  sync:
                    - id: sync_unique
                      source: dest_a
                      rename: {map: {orders: orders_unique}}
                      match_fields: [o_id]
                    - id: sync_non_unique
                      source: dest_b
                      rename: {map: {orders: orders_by_customer}}
                      match_fields: [o_c_id]
                """);
        store.artifacts().save(pipeline);
        OpenRingGenerations.forSources(store, "src");

        var bound = new ArrayList<Map<String, TargetTable>>();
        var dagSource = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        var owner = new io.tapstate.spi.store.WorkloadOwner("node", "boot");
        var claim = new io.tapstate.spi.store.WorkloadClaimFence(
                new io.tapstate.spi.store.WorkloadClaimKey("cluster-a", io.tapstate.spi.store.WorkloadClaimType.PIPELINE_ACTUATION, "mixed_nest"),
                owner, 1L, 1L, 1L);
        var scope = new io.tapstate.spi.store.PipelineIntentScope("cluster-a", 1, "cache-a", "mixed_nest", 1L);
        var pass = mock(PipelineConvergencePass.class);
        when(pass.claim()).thenReturn(claim);
        when(pass.scope()).thenReturn(scope);
        when(pass.intent()).thenReturn(new io.tapstate.spi.store.PipelineIntentSnapshot(scope, 1,
                new io.tapstate.core.lifecycle.DesiredState("mixed_nest",
                        io.tapstate.core.lifecycle.PipelineState.RUNNING, CanonicalHash.of(pipeline))));
        when(pass.derivedSchemas()).thenReturn(store.derivedSchemas());
        when(pass.sinkPreparations(org.mockito.ArgumentMatchers.any()))
                .thenReturn(mock(io.tapstate.spi.store.SinkPreparationStore.class));
        when(pass.nestShapes(org.mockito.ArgumentMatchers.anyString())).thenReturn(new io.tapstate.spi.store.NestShapeStore() {
            @Override public java.util.Optional<java.util.Set<String>> read(String step) { return java.util.Optional.empty(); }
            @Override public java.util.Optional<java.util.Set<String>> recordIfAbsent(String step, java.util.Set<String> paths) { return java.util.Optional.empty(); }
        });
        when(pass.guardOriginal(claim)).thenReturn(() -> {});
        var prepared = dagSource.prepareStart(pass, "default");
        stubCapturedBindings(prepared, pass, scope, claim);
        var planned = prepared.plan().dagBuilder().apply(new ExecutionFence(scope, claim));

        assertThat(planned.shape().sinkTargetsOf("serve.sync_unique").values()).singleElement()
                .satisfies(target -> {
                    assertThat(target.explicitMatchFields()).isTrue();
                    assertThat(target.nonUniqueMatchFields()).isFalse();
                });
        assertThat(planned.shape().sinkTargetsOf("serve.sync_non_unique").values()).singleElement()
                .satisfies(target -> {
                    assertThat(target.explicitMatchFields()).isFalse();
                    assertThat(target.nonUniqueMatchFields()).isTrue();
                });

        var model = new TargetTable("orders", List.of(
                new TargetField("o_id", "bigint", true),
                new TargetField("o_c_id", "bigint", false)));
        var verified = new StoreBackedDagSource.VerifiedMatchPlan(
                Map.of("nest_orders", model),
                Map.of(
                        new StoreBackedDagSource.MatchTarget("sync_unique", "orders_unique"),
                        new StoreBackedDagSource.VerifiedKey(List.of("o_id"), "a".repeat(64), true),
                        new StoreBackedDagSource.MatchTarget("sync_non_unique", "orders_by_customer"),
                        new StoreBackedDagSource.VerifiedKey(List.of("o_c_id"), "b".repeat(64), false)),
                java.util.Set.of("o_id"), true);
        var boundNests = StoreBackedDagSource.bindNestOutputs(
                prepared.operatorPlan().orElseThrow().compiledNests(), verified, pipeline,
                Map.of(), ignored -> List.of(), new LinkedHashMap<>(), false);
        assertThat(boundNests.get("nest_orders").outputs())
                .extracting(io.tapstate.runtime.engine.nest.NestBinding.OutputTarget::node,
                        io.tapstate.runtime.engine.nest.NestBinding.OutputTarget::key)
                .containsExactly(tuple("sync_unique", List.of("o_id")));
    }

    @Test
    void aPlainMapPublishesItsRenamedPrimaryKeyToTheSyncTarget() {
        InMemoryStorePort store = seededProjectingPipeline(
                Map.of("ORDER_ID", io.tapstate.core.model.FieldRule.rename("id")));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target ->
                assertThat(target.fields()).extracting(TargetField::name, TargetField::primaryKey)
                        .containsExactly(tuple("ORDER_ID", true)));
    }

    @Test
    void aPlainMapPublishesItsPureReadComputedPrimaryKeyToTheSyncTarget() {
        Map<String, io.tapstate.core.model.FieldRule> rules = new LinkedHashMap<>();
        rules.put("ORDER_ID", io.tapstate.core.model.FieldRule.computed("after.id"));
        rules.put("id", io.tapstate.core.model.FieldRule.drop());
        InMemoryStorePort store = seededProjectingPipeline(rules);
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target ->
                assertThat(target.fields()).extracting(TargetField::name, TargetField::primaryKey)
                        .containsExactly(tuple("ORDER_ID", true)));
    }

    @Test
    void aPlainMapPublishesSameNamedPureReadComputedPrimaryKeyToTheSyncTarget() {
        InMemoryStorePort store = seededProjectingPipeline(
                Map.of("id", io.tapstate.core.model.FieldRule.computed("after.id")));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64)),
                List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target ->
                assertThat(target.fields()).extracting(TargetField::name, TargetField::primaryKey)
                        .containsExactly(tuple("id", true)));
    }

    @Test
    void aPlainMapCannotPublishOnlyTheSurvivingPartOfACompositeKey() {
        for (var rule : List.of(io.tapstate.core.model.FieldRule.drop(),
                io.tapstate.core.model.FieldRule.literal(0),
                io.tapstate.core.model.FieldRule.computed("after.tenant + 1"),
                io.tapstate.core.model.FieldRule.rename("other"))) {
            InMemoryStorePort store = seededProjectingPipeline(
                    Map.of("tenant", rule), io.tapstate.core.model.WriteMode.APPEND);
            store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                    new SourceField("id", "INT"), new SourceField("tenant", "INT"),
                    new SourceField("other", "INT")), List.of("id", "tenant"), List.of())));
            List<TargetTable> bound = new ArrayList<>();

            new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

            assertThat(bound).singleElement().satisfies(target -> {
                assertThat(target.fields()).as("key rule %s", rule).noneMatch(TargetField::primaryKey);
                assertThat(target.indexes()).as("key rule %s", rule).noneMatch(TargetIndex::unique);
            });
        }
    }

    @Test
    void aPlainMapCannotPublishARenamedSubsetOfACompositeKey() {
        for (var rule : List.of(io.tapstate.core.model.FieldRule.drop(),
                io.tapstate.core.model.FieldRule.literal("fixed"),
                io.tapstate.core.model.FieldRule.computed("after.region + '-copy'"),
                io.tapstate.core.model.FieldRule.rename("other"))) {
            Map<String, io.tapstate.core.model.FieldRule> rules = new LinkedHashMap<>();
            rules.put("ORDER_ID", io.tapstate.core.model.FieldRule.rename("id"));
            rules.put("region", rule);
            InMemoryStorePort store = seededProjectingPipeline(
                    rules, io.tapstate.core.model.WriteMode.APPEND);
            store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                    new SourceField("id", "INT"), new SourceField("region", "VARCHAR"),
                    new SourceField("other", "VARCHAR")), List.of("id", "region"), List.of())));
            List<TargetTable> bound = new ArrayList<>();

            new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

            assertThat(bound).singleElement().satisfies(target -> {
                assertThat(target.fields()).extracting(TargetField::name)
                        .as("key rule %s", rule).contains("ORDER_ID").doesNotContain("id");
                assertThat(target.fields()).as("key rule %s", rule).noneMatch(TargetField::primaryKey);
                assertThat(target.indexes()).as("key rule %s", rule).noneMatch(TargetIndex::unique);
            });
        }
    }

    @Test
    void aPlainMapPublishesItsCompletelyRenamedCompositeKeyToTheSyncTarget() {
        Map<String, io.tapstate.core.model.FieldRule> rules = new LinkedHashMap<>();
        rules.put("ORDER_ID", io.tapstate.core.model.FieldRule.rename("id"));
        rules.put("REGION", io.tapstate.core.model.FieldRule.rename("region"));
        InMemoryStorePort store = seededProjectingPipeline(rules);
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "INT"), new SourceField("region", "VARCHAR")),
                List.of("id", "region"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target -> {
            assertThat(target.fields()).extracting(TargetField::name, TargetField::primaryKey)
                    .containsExactly(tuple("ORDER_ID", true), tuple("REGION", true));
            assertThat(target.indexes()).extracting(TargetIndex::fields, TargetIndex::unique)
                    .containsExactly(tuple(List.of("ORDER_ID", "REGION"), true));
        });
    }

    /**
     * The same keyless target a preview refuses still reaches a sync that matches writes on a key.
     * Preview is not part of every run, so without this the rows are written to a target nothing can
     * match them against - the collapse the publisher stopped producing a partial key for.
     */
    @Test
    void anUpsertSyncRefusesAStreamWhosePublishedIdentityWasLost() {
        InMemoryStorePort store = seededProjectingPipeline(
                Map.of("tenant", io.tapstate.core.model.FieldRule.drop()));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "INT"), new SourceField("tenant", "INT")),
                List.of("id", "tenant"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        assertThatThrownBy(() -> new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0360035");
    }

    /** Append never matches a write to an existing row, so a key it never needs is not required. */
    @Test
    void anAppendSyncIsNotJudgedForAStreamWhosePublishedIdentityWasLost() {
        InMemoryStorePort store = seededProjectingPipeline(
                Map.of("tenant", io.tapstate.core.model.FieldRule.drop()),
                io.tapstate.core.model.WriteMode.APPEND);
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "INT"), new SourceField("tenant", "INT")),
                List.of("id", "tenant"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target ->
                assertThat(target.fields()).noneMatch(TargetField::primaryKey));
    }

    /** A source that never declared a key lost nothing here; this refusal is about identity going away. */
    @Test
    void anUpsertSyncDoesNotJudgeASourceThatNeverDeclaredAKey() {
        InMemoryStorePort store = seededProjectingPipeline(Map.of());
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "INT"), new SourceField("tenant", "INT")),
                List.of(), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target ->
                assertThat(target.fields()).noneMatch(TargetField::primaryKey));
    }

    @Test
    void boundedStringMetadataReachesTheSinkOnlyForDirectSourceValues() {
        var string = new io.tapstate.core.common.StringType(36L, false, true, 255L, 2);
        for (boolean computed : List.of(false, true)) {
            InMemoryStorePort store = seededProjectingPipeline(computed
                    ? Map.of("code", io.tapstate.core.model.FieldRule.computed("after.code + 'x'"))
                    : Map.of("renamed", io.tapstate.core.model.FieldRule.rename("code")));
            store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                    new SourceField("id", "varchar(36)", io.tapstate.core.common.TapstateType.STRING, null, null, string),
                    new SourceField("code", "varchar(36)", io.tapstate.core.common.TapstateType.STRING, null, null, string)),
                    List.of("id"), List.of())));
            List<TargetTable> bound = new ArrayList<>();
            new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");
            assertThat(bound.getFirst().fields().stream().filter(TargetField::primaryKey).findFirst().orElseThrow().stringType())
                    .isEqualTo(string);
            String output = computed ? "code" : "renamed";
            assertThat(bound.getFirst().fields().stream().filter(field -> field.name().equals(output)).findFirst().orElseThrow().stringType())
                    .isEqualTo(computed ? null : string);
        }
    }

    @Test
    void unionChecksEveryForkBeforeInheritingSourceUniqueness() {
        for (boolean changedFirst : List.of(false, true)) {
            InMemoryStorePort store = seededPipeline();
            store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)),
                    List.of(Step.inline("shared", FromClause.list(FromRef.literal("orders_src")),
                                    new TransformBody.Filter("true"), null),
                            Step.inline("unchanged", FromClause.list(FromRef.literal("shared")),
                                    new TransformBody.Filter("true"), null),
                            Step.inline("changed", FromClause.list(FromRef.literal("shared")),
                                    new TransformBody.MapProjection(Map.of("code", io.tapstate.core.model.FieldRule.literal(0))), null),
                            Step.inline("merged", FromClause.list(FromRef.literal(changedFirst ? "changed" : "unchanged"),
                                            FromRef.literal(changedFirst ? "unchanged" : "changed")),
                                    new TransformBody.Union(), null)),
                    null, new ServeBlock.Inline(null, FromRef.literal("merged"),
                            List.of(new SyncElement("sync_1", "orders_dest", null, null, null)), null, null), null, null));
            store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                    new SourceField("id", "INT"), new SourceField("code", "INT")), List.of("id"),
                    List.of(new io.tapstate.spi.store.SourceIndex("code_unique", List.of("code"), true)))));
            List<TargetTable> bound = new ArrayList<>();
            new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");
            assertThat(bound.getFirst().indexes()).as("changed fork first: %s", changedFirst)
                    .containsExactly(new TargetIndex(List.of("id"), true));
        }
    }

    @Test
    void changingASecondaryUniqueColumnDoesNotConstrainDistinctOutputRows() {
        for (var rule : List.of(io.tapstate.core.model.FieldRule.literal(0),
                io.tapstate.core.model.FieldRule.computed("after.code % 2"),
                io.tapstate.core.model.FieldRule.rename("other"))) {
            InMemoryStorePort store = seededProjectingPipeline(Map.of("code", rule));
            store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                    new SourceField("id", "INT"), new SourceField("code", "INT"),
                    new SourceField("other", "INT")), List.of("id"),
                    List.of(new io.tapstate.spi.store.SourceIndex("code_unique", List.of("code"), true),
                            new io.tapstate.spi.store.SourceIndex("composite_unique", List.of("code", "id"), true),
                            new io.tapstate.spi.store.SourceIndex("code_search", List.of("code"), false)))));
            List<TargetTable> bound = new ArrayList<>();
            new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");
            assertThat(bound.getFirst().indexes()).as("projection %s", rule)
                    .containsExactly(new TargetIndex(List.of("id"), true), new TargetIndex(List.of("code"), false));
        }
    }

    @Test
    void unchangedSecondaryUniqueColumnsRemainConstrained() {
        InMemoryStorePort store = seededProjectingPipeline(Map.of("other",
                io.tapstate.core.model.FieldRule.literal(0)));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "INT"), new SourceField("code", "INT"),
                new SourceField("other", "INT")), List.of("id"),
                List.of(new io.tapstate.spi.store.SourceIndex("code_unique", List.of("code"), true)))));
        List<TargetTable> bound = new ArrayList<>();
        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");
        // The unique bit survives the projection because the column did not change. What it is worth
        // does not travel with it: the source named the index plainly, so nothing proved the claim.
        assertThat(bound.getFirst().indexes()).containsExactly(
                new TargetIndex(List.of("id"), true), new TargetIndex(List.of("code"), true, false));
    }

    @Test
    void directProjectionRetainsNumericMetadataButRecomputedSameNameDoesNot() {
        var number = new io.tapstate.core.common.NumericType(null, true, false, null,
                new java.math.BigDecimal("-99999999999999.9999"), new java.math.BigDecimal("99999999999999.9999"), 18, 4);
        for (boolean computed : List.of(false, true)) {
            InMemoryStorePort store = seededProjectingPipeline(computed
                    ? Map.of("amount", io.tapstate.core.model.FieldRule.computed("after.amount + 1"))
                    : Map.of("total", io.tapstate.core.model.FieldRule.rename("amount")));
            store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                    new SourceField("id", "INT", io.tapstate.core.common.TapstateType.INT64),
                    new SourceField("amount", "DECIMAL(18,4)", io.tapstate.core.common.TapstateType.DECIMAL, null, number)),
                    List.of("id"), List.of())));
            List<TargetTable> bound = new ArrayList<>();
            new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");
            String output = computed ? "amount" : "total";
            TargetField field = bound.getFirst().fields().stream().filter(f -> f.name().equals(output)).findFirst().orElseThrow();
            assertThat(field.numericType()).isEqualTo(computed ? null : number);
            assertThat(field.type()).isNull();
        }
    }

    @Test
    void aScriptDoesNotDeclareItsSourceDecimalRangeAsAnOutputType() {
        String script = "function process(r, ctx) { r.after.amount = 100000000.00; return r; }";
        var sourceValue = new java.math.BigDecimal("1.00");
        var output = io.tapstate.adapters.transform.StatelessTransforms.js(script)
                .transform(io.tapstate.core.event.Envelope.insert(1L, "orders",
                        new LinkedHashMap<>(Map.of("id", 1L, "amount", sourceValue)), null))
                .getFirst().after().get("amount");
        assertThat(new java.math.BigDecimal(output.toString()))
                .isGreaterThan(new java.math.BigDecimal("99999999.99"));

        InMemoryStorePort store = seededPipeline();
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("scripted", FromClause.list(FromRef.literal("orders_src")),
                        new TransformBody.Js(script), null)), null,
                new ServeBlock.Inline(null, FromRef.literal("scripted"),
                        List.of(new SyncElement("sync_1", "orders_dest", null, null, null)), null, null),
                null, null));
        var decimal = new io.tapstate.core.common.NumericType(null, true, null, null,
                new java.math.BigDecimal("-99999999.99"), new java.math.BigDecimal("99999999.99"), 10, 2);
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "decimal(10,2)", io.tapstate.core.common.TapstateType.DECIMAL,
                        null, decimal),
                new SourceField("amount", "decimal(10,2)", io.tapstate.core.common.TapstateType.DECIMAL,
                        null, decimal),
                new SourceField("unbounded", "decimal", io.tapstate.core.common.TapstateType.DECIMAL)),
                List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound.getFirst().fields()).containsExactlyInAnyOrder(
                TargetField.deferredDecimal("amount", decimal),
                new TargetField("id", null, true, io.tapstate.core.common.TapstateType.DECIMAL),
                new TargetField("unbounded", null, false, io.tapstate.core.common.TapstateType.DECIMAL));
    }

    @Test
    void a_view_target_is_keyed_by_the_source_tables_that_reach_it() {
        // The sink resolves a target by the table the row came from, so a view - which collapses every
        // upstream table into one collection - must answer to each of those table names. Keyed by the
        // view's own name instead, every lookup misses and the rows land under the source table: the
        // right rows, silently in the wrong collection.
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null,
                "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "order_id", null),
                null, null, null));
        List<Map<String, TargetTable>> bound = new ArrayList<>();

        new StoreBackedDagSource(store, mapCapturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(targets -> {
            assertThat(targets).containsOnlyKeys("orders");
            assertThat(targets.get("orders").name()).isEqualTo("order_state");
        });
    }

    @Test
    void a_view_target_carries_the_key_index_the_collection_is_read_by() {
        // The index travels with the target model rather than being applied out of band, so whoever
        // creates the collection creates its index in the same act.
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null,
                "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "order_id", null),
                null, null, null));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).singleElement().satisfies(target -> {
            assertThat(target.name()).isEqualTo("order_state");
            assertThat(target.indexes()).containsExactly(new TargetIndex(List.of("order_id"), true));
        });
    }

    @Test
    void feeds_the_resolved_target_model_to_the_sink_binder() {
        InMemoryStorePort store = seededPipeline();
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"),
                List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).containsExactly(new TargetTable("orders", List.of(
                new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                new TargetField("amount", "DECIMAL", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void a_column_a_projection_drops_is_not_in_the_target_the_sink_is_built_from() {
        // A target is created to the shape the pipeline actually produces, not to the shape of the
        // table it started from. A projection that drops a column is the plainest case of the two
        // differing, and building from the source table instead creates a column no write ever fills -
        // which no count, state or code reports, because every row still arrives and is written.
        InMemoryStorePort store = seededProjectingPipeline(
                Map.of("amount", io.tapstate.core.model.FieldRule.drop()));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"),
                List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        // The type is still the one the source declared for the column: what a projection changes is
        // which columns travel, and a target built to a type nobody discovered is a different change.
        assertThat(bound).containsExactly(new TargetTable("orders", List.of(
                new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void an_expansion_puts_the_column_that_tells_its_rows_apart_into_the_targets_key() {
        // The end of the chain this whole rule runs along. An expansion emits several rows carrying
        // one parent's key, so a target keyed on the parent alone keeps the last of each parent's
        // rows and loses the rest - filling the table, reporting nothing, and reading exactly like a
        // step that never ran. The column that does tell them apart is one the source table has not
        // got, so it can only get into the key by the node saying so.
        InMemoryStorePort store = seededExpandingPipeline();
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("items", "JSON")),
                List.of("id"),
                List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        // Key columns lead, because that is the order the sink matches an upsert in. Names and key
        // flags only: whether a column keeps the word the source declared for it is a separate rule
        // with its own cases, and pinning it here would make this one fail for a reason that has
        // nothing to do with what it is about.
        assertThat(bound).singleElement().satisfies(target -> {
            assertThat(target.name()).isEqualTo("orders");
            assertThat(target.fields()).extracting(TargetField::name, TargetField::primaryKey)
                    .containsExactly(
                            tuple("id", true), tuple("item_no", true), tuple("items", false));
        });
    }

    @Test
    void anUpsertSyncRefusesADroppedUnwindLocator() {
        InMemoryStorePort store = seededPipeline();
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("explode", FromClause.list(FromRef.literal("orders_src")),
                                new TransformBody.Unwind("items", "item_no", null, null, null), null),
                        Step.inline("project", FromClause.list(FromRef.literal("explode")),
                                new TransformBody.MapProjection(Map.of("item_no",
                                        io.tapstate.core.model.FieldRule.drop())), null)),
                null, new ServeBlock.Inline(null, FromRef.literal("project"),
                        List.of(new SyncElement("sync_1", "orders_dest", null, null, null)), null, null),
                null, null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders",
                List.of(new SourceField("id", "INT"), new SourceField("items", "JSON")),
                List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        Throwable refusal = catchThrowable(() -> new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p"));

        assertThat(refusal).as("upsert must refuse the dropped Unwind locator (published primary keys %s)",
                        bound.stream().map(target -> target.fields().stream().filter(TargetField::primaryKey)
                                .map(TargetField::name).toList()).toList())
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ActuationError.SYNC_OUTPUT_IDENTITY_UNRESOLVED));
    }

    @Test
    void upsertSyncAllowsDroppedSourcePrimaryKeyWhenExplicitMatchFieldsSupplyWriteKey() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb-atlas", Map.of("uri", "u1"),
                null, null, null, null));
        store.artifacts().save(new SourceResource("archive_dest", null, "mongodb-atlas", Map.of("uri", "u2"),
                null, null, null, null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders", List.of(
                new SourceField("id", "bigint", TapstateType.INT64),
                new SourceField("tag", "varchar", TapstateType.STRING)),
                List.of("id"), List.of())));
        OpenRingGenerations.forSources(store, "orders_src");

        // Explicit match_fields on a renamed target supplies an effective write key even when map drops source PK.
        var explicitWithAppend = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: drop_pk_explicit
                source: [{id: orders_src, srs: true}]
                transforms:
                  - id: drop_pk
                    from: orders_src
                    type: map
                    fields:
                      id: false
                      tag: $tag
                serve:
                  from: drop_pk
                  sync:
                    - id: sync_upsert
                      source: orders_dest
                      write_mode: upsert
                      rename: {prefix: dst_}
                      match_fields_by_table:
                        dst_orders: [tag]
                    - id: sync_append
                      source: archive_dest
                      write_mode: append
                """);
        store.artifacts().save(explicitWithAppend);
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dagSource = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        assertThat(dagSource.writeTargets(explicitWithAppend)).isNotEmpty();
        var planned = dagSource.plannedDagFor("drop_pk_explicit", null);
        assertThat(planned.shape().sinkTargetsOf("serve.sync_upsert").values()).singleElement().satisfies(target -> {
            assertThat(target.table()).isEqualTo("dst_orders");
            assertThat(target.keyColumns()).containsExactly("tag");
            assertThat(target.nonUniqueMatchFields()).isTrue();
        });
        assertThat(bound.getFirst().get("orders").writeKey()).containsExactly("tag");

        // Inferred upsert without match_fields still fails with SYNC_OUTPUT_IDENTITY_UNRESOLVED.
        var inferredUpsert = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: drop_pk_inferred
                source: [{id: orders_src, srs: true}]
                transforms:
                  - id: drop_pk
                    from: orders_src
                    type: map
                    fields:
                      id: false
                      tag: $tag
                serve:
                  from: drop_pk
                  sync:
                    - id: sync_inferred
                      source: orders_dest
                      write_mode: upsert
                """);
        store.artifacts().save(inferredUpsert);
        assertThatThrownBy(() -> dagSource.plannedDagFor("drop_pk_inferred", null))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ActuationError.SYNC_OUTPUT_IDENTITY_UNRESOLVED));

        // Mixed serve block with one explicit upsert and one inferred upsert still fails for the inferred writer.
        var mixedUpsert = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: drop_pk_mixed
                source: [{id: orders_src, srs: true}]
                transforms:
                  - id: drop_pk
                    from: orders_src
                    type: map
                    fields:
                      id: false
                      tag: $tag
                serve:
                  from: drop_pk
                  sync:
                    - id: sync_explicit
                      source: orders_dest
                      write_mode: upsert
                      match_fields: [tag]
                    - id: sync_inferred
                      source: archive_dest
                      write_mode: upsert
                """);
        store.artifacts().save(mixedUpsert);
        assertThatThrownBy(() -> dagSource.plannedDagFor("drop_pk_mixed", null))
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(ActuationError.SYNC_OUTPUT_IDENTITY_UNRESOLVED));
    }

    @Test
    void refuses_a_sync_start_when_the_source_schema_was_never_discovered() {
        InMemoryStorePort store = seededPipeline();

        assertThatThrownBy(() -> new StoreBackedDagSource(store).validateStart("p"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0360004")
                .hasMessageContaining("orders_src");
    }

    @Test
    void requires_discovery_only_for_the_source_that_reaches_sync() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("address_src"));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));

        assertThatCode(() -> new StoreBackedDagSource(store).validateStart("p"))
                .doesNotThrowAnyException();
    }

    @Test
    void follows_a_transform_chain_to_the_source_that_reaches_sync() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("keep_recent"),
                Step.inline("keep_recent", FromClause.list(FromRef.literal("address_src")),
                        new TransformBody.Filter("true"), null));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));

        assertThatCode(() -> new StoreBackedDagSource(store).validateStart("p"))
                .doesNotThrowAnyException();
    }

    @Test
    void still_requires_every_source_that_reaches_sync_through_a_union() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("merged"),
                Step.inline("merged", FromClause.list(FromRef.literal("orders"), FromRef.literal("PlayerAddress")),
                        new TransformBody.Union(), null));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).validateStart("p"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0360004")
                .hasMessageContaining("orders_src");
    }

    @Test
    void requires_discovery_for_a_view_source_when_sync_reads_another_source() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("address_src"));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.bare("orders_src"), SourceRef.bare("address_src")), null,
                new ViewBlock.Inline("orders_view", FromRef.literal("orders_src"), "id", null),
                new ServeBlock.Inline(null, FromRef.literal("address_src"), List.of(new SyncElement(
                        "sync_1", "orders_dest", null, null, null)), null, null),
                null, null));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).validateStart("p"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0360004")
                .hasMessageContaining("orders_src");
    }

    @Test
    void refuses_a_view_over_a_literal_table_when_the_source_schema_was_never_discovered() {
        InMemoryStorePort store = seededViewPipeline();

        assertThatThrownBy(() -> new StoreBackedDagSource(store).validateStart("p"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0360004")
                .hasMessageContaining("orders_src");
    }

    /**
     * A start's checks ask where a pipeline writes before the start is accepted, so the question meets every
     * pipeline a start can be asked for - one whose source was never discovered included. It is refused the
     * way the start itself would be, with a code a check turns into a finding that says the targets could
     * not be checked; any other failure fails the start.
     */
    @Test
    void names_no_write_target_of_a_sync_whose_source_schema_was_never_discovered() {
        InMemoryStorePort store = seededPipeline();

        assertNotDiscovered(() -> new StoreBackedPipelineWriteTargets(store)
                .of(StoredArtifacts.requirePipeline(store.artifacts(), "p")));
    }

    /** A view's collection is named without the source's model, but the start is refused all the same. */
    @Test
    void names_no_write_target_of_a_view_whose_source_schema_was_never_discovered() {
        InMemoryStorePort store = seededViewPipeline();

        assertNotDiscovered(() -> new StoreBackedPipelineWriteTargets(store)
                .of(StoredArtifacts.requirePipeline(store.artifacts(), "p")));
    }

    private static void assertNotDiscovered(org.assertj.core.api.ThrowableAssert.ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                refused -> {
                    assertThat(refused.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED);
                    assertThat(refused.args()).containsEntry("source", "orders_src");
                });
    }

    @Test
    void discoveredTablesCannotCollapseIntoOneReplacementTarget() {
        assertRefusedBeforeBinding(discoveredCopy(List.of("old_orders", "orders"), stripOld()), DslError.COMPOSITION);
    }

    @Test
    void discoveredCaseOnlyRulesCannotMergePhysicalDestinations() {
        var sink = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(null, RenameCase.UPPER, null, null), null);
        var store = discoveredCopy(List.of("orders", "ORDERS"), sink);
        assertRefusedBeforeBinding(store, DslError.COMPOSITION);
        var pipeline = StoredArtifacts.requirePipeline(store.artifacts(), "p");
        var models = Map.of("orders", new TargetTable("orders", List.of()),
                "ORDERS", new TargetTable("ORDERS", List.of()));
        assertThatThrownBy(() -> TargetModelResolver.syncTargets(pipeline, models, models.keySet(), sink, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                    assertThat(error.args().get("detail").toString()).contains("ORDERS", "orders_dest");
                });
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(discoveredCopy(List.of("orders", "items"), sink),
                capturingMapBinder(bound)).dagFor("p");
        assertThat(bound.values()).extracting(TargetTable::name).containsExactlyInAnyOrder("ORDERS", "ITEMS");
    }

    @Test
    void discoveredExplicitMappingCannotCaptureAnUnchangedTable() {
        var sink = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(Map.of("orders", "archive"), null, null, null), null);
        assertRefusedBeforeBinding(discoveredCopy(List.of("orders", "archive"), sink), DslError.COMPOSITION);
        var keyed = new SyncElement("warehouse", "orders_dest", null, sink.rename(), null, null, null,
                List.of("id"), null);
        assertRefusedBeforeBinding(discoveredCopy(List.of("orders", "archive"), keyed), DslError.COMPOSITION);
        var shared = Map.of("orders_eu", "orders", "orders_us", "orders");
        var legacy = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(shared, null, null, null), null);
        assertRefusedBeforeBinding(discoveredCopy(List.of("orders_eu", "orders_us", "orders"), legacy),
                DslError.COMPOSITION);
        var replaced = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(shared, null, null, null, new RenameSpec.Replacement("old_", "")),
                null, null, null, List.of("id"), null);
        assertRefusedBeforeBinding(discoveredCopy(List.of("orders_eu", "orders_us"), replaced),
                DslError.COMPOSITION);
    }

    @Test
    void aPatternDoesNotTurnARetainedDottedLiteralIntoAnAlias() {
        checkRetainedDottedLiteral(Map.of());
        checkRetainedDottedLiteral(Map.of("special", List.of("id")));
    }

    private static void checkRetainedDottedLiteral(Map<String, List<String>> keys) {
        checkRetainedDottedLiteral(keys, false);
    }

    @Test
    void retainedAggregateMatchFieldsFollowThePublishedNameAcrossBindings() {
        var source = new PipelineDraft.Node("source", "source", "orders_src", "orders", Map.of(), Map.of("sourceSrs", true));
        var other = new PipelineDraft.Node("other", "source", "items_src", "items", Map.of(), Map.of("sourceSrs", true));
        var aggregate = new PipelineDraft.Node("group", "aggregate", null, null,
                Map.of("key", List.of("id"), "groupBy", Map.of("region", "$region"),
                        "fields", Map.of("order_count", Map.of("count", true))),
                Map.of("editorKind", "transform", "stepId", "orders_by_region"));
        var fields = Map.of("live_orders_by_region", List.of("region"));
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_orders_by_region",
                Map.of("writeMode", "upsert", "onFullLoad", "clear", "rename", Map.of("prefix", "live_"),
                        "matchFieldsByTable", fields),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders_by_region",
                        "targetTable", "live_orders_by_region"))));
        var graph = new PipelineDraft.Graph(List.of(source, other, aggregate, target),
                List.of(new PipelineDraft.Edge("in", "source", "group"), new PipelineDraft.Edge("out", "group", "warehouse"),
                        new PipelineDraft.Edge("other_out", "other", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
        var instant = java.time.Instant.EPOCH;
        var draft = new PipelineDraft("p", 1, 1, PipelineDraft.Mode.DAG, "p", "", graph, null,
                null, null, null, instant, instant, "test");
        var published = (PipelineResource) new DslParser().parse(
                new CanonicalWriter().write(new PipelineDraftCompiler().compile(draft)));
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).isEqualTo(fields);
        var store = seededPipeline(sync);
        store.artifacts().save(published);
        store.artifacts().save(new SourceResource("items_src", null, "mysql", Map.of("host", "other"),
                SourceMode.CDC, List.of(TableRef.literal("items")), null, null));
        OpenRingGenerations.forSources(store, "items_src");
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders",
                List.of(new SourceField("id", "INT"), new SourceField("region", "INT")), List.of("id"), List.of())));
        store.schemas().save(discovered("items_src", "mysql", new SourceTable("items",
                List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound.get("orders_by_region").name()).isEqualTo("live_orders_by_region");
        assertThat(bound.get("orders_by_region").matchFields()).containsExactly("region");
    }

    @Test
    void aReturningQualifiedExceptionPublishesAndBindsItsMatchKey() {
        var source = new PipelineDraft.Node("source", "source", "orders_src", "orders",
                Map.of("tables", List.of("orders")), Map.of("sourceSrs", true));
        var fields = Map.of("archive", List.of("order_no"));
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "archive",
                Map.of("writeMode", "upsert", "rename", Map.of(), "matchFieldsByTable", fields,
                        "tableMappings", List.of(Map.of("sourceTable", "orders_src.orders", "targetTable", "archive"))),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "orders", "targetTable", "archive"))));
        var graph = new PipelineDraft.Graph(List.of(source, target),
                List.of(new PipelineDraft.Edge("out", "source", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
        var instant = java.time.Instant.EPOCH;
        var draft = new PipelineDraft("p", 1, 1, PipelineDraft.Mode.DAG, "p", "", graph, null,
                null, null, null, instant, instant, "test");
        var published = (PipelineResource) new DslParser().parse(
                new CanonicalWriter().write(new PipelineDraftCompiler().compile(draft)));
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).isEqualTo(fields);
        var store = discoveredCopy(List.of("orders"), sync);
        store.artifacts().save(published);
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders",
                List.of(new SourceField("id", "INT"), new SourceField("order_no", "INT")), List.of("id"), List.of())));
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound.get("orders").name()).isEqualTo("archive");
        assertThat(bound.get("orders").matchFields()).containsExactly("order_no");
    }

    @Test
    void authoredIdentityAndDottedMappingMayStillShareOneDestination() {
        for (boolean keyed : List.of(true, false)) {
            var rule = new RenameSpec(Map.of("orders", "orders", "orders_src.orders", "orders"), null, null, null);
            var sink = new SyncElement("warehouse", "orders_dest", null, rule, null, null, null,
                    keyed ? List.of("id") : null, null);
            var store = discoveredCopy(List.of("orders", "orders_src.orders"), sink);
            if (!keyed) {
                var tables = List.of("orders", "orders_src.orders").stream().map(name ->
                        new SourceTable(name, List.of(new SourceField("id", "INT")), List.of(), List.of())).toList();
                store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 0L, new SourceModel(tables)));
            }
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            dag.validateStart("p");
            dag.dagFor("p");
            assertThat(bound).containsOnlyKeys("orders", "orders_src.orders");
            assertThat(bound.values()).allSatisfy(table -> {
                assertThat(table.name()).isEqualTo("orders");
                if (keyed) assertThat(table.matchFields()).containsExactly("id");
                else assertThat(table.writeKey()).isEmpty();
            });
        }
    }

    @Test
    void absentSiblingCannotIntroduceABlankMapEntry() {
        checkRetainedDottedLiteral(Map.of(), false, "special", true);
    }

    @Test
    void generatedSiblingCannotAuthorizeExplicitSharing() {
        checkRetainedDottedLiteral(Map.of(), true);
        checkRetainedDottedLiteral(Map.of("live_orders", List.of("id")), true);
        checkRetainedDottedLiteral(Map.of(), true, "live_orders");
        checkRetainedDottedLiteral(Map.of("live_orders", List.of("id")), true, "live_orders");
    }

    private static void checkRetainedDottedLiteral(Map<String, List<String>> keys, boolean collide) {
        checkRetainedDottedLiteral(keys, collide, "special");
    }

    private static void checkRetainedDottedLiteral(Map<String, List<String>> keys, boolean collide, String destination) {
        checkRetainedDottedLiteral(keys, collide, destination, false);
    }

    private static void checkRetainedDottedLiteral(Map<String, List<String>> keys, boolean collide, String destination,
            boolean delete) {
        String dotted = "orders_src.orders";
        var source = new PipelineDraft.Node("source", "source", "orders_src", "/.*orders/",
                Map.of("tables", List.of("/.*orders/")), Map.of("sourceSrs", true));
        var config = new LinkedHashMap<String, Object>();
        config.put("writeMode", "upsert");
        config.put("rename", delete ? Map.of("replace", Map.of("from", "orders", "to", "")) : Map.of("prefix", "live_"));
        var literal = Map.of("sourceTable", dotted, "targetTable", destination);
        config.put("tableMappings", collide ? List.of(literal,
                Map.of("sourceTable", "other_orders", "targetTable", "live_orders")) : List.of(literal));
        if (!keys.isEmpty()) config.put("matchFieldsByTable", keys);
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "/.*orders/", config,
                Map.of("retainedLiteralTables", List.of(dotted)));
        var graph = new PipelineDraft.Graph(List.of(source, target),
                List.of(new PipelineDraft.Edge("out", "source", "warehouse")), new PipelineDraft.Viewport(0, 0, 1));
        var instant = java.time.Instant.EPOCH;
        var draft = new PipelineDraft("p", 1, 1, PipelineDraft.Mode.DAG, "p", "", graph, null,
                null, null, null, instant, instant, "test");
        var published = (PipelineResource) new DslParser().parse(
                new CanonicalWriter().write(new PipelineDraftCompiler().compile(draft)));
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        assertThat(sync.rename().literalTables()).containsExactly(dotted);
        if (delete) {
            assertThat(sync.rename().map()).containsExactlyEntriesOf(Map.of(dotted, "special"));
            var store = discoveredCopy(List.of(dotted), sync);
            store.artifacts().save(published);
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            dag.validateStart("p");
            dag.dagFor("p");
            assertThat(bound.get(dotted).name()).isEqualTo("special");
            var both = discoveredCopy(List.of(dotted, "orders"), sync);
            both.artifacts().save(published);
            assertRefusedBeforeBinding(both, DslError.ILLEGAL_VALUE);
            return;
        }
        if (collide) {
            for (var names : List.of(List.of("orders", "other_orders"), List.of("other_orders", "orders", dotted))) {
                var store = discoveredCopy(names, sync);
                store.artifacts().save(published);
                assertRefusedBeforeBinding(store, DslError.COMPOSITION);
            }
            return;
        }
        for (var names : List.of(List.of("orders"), List.of("orders", dotted))) {
            var store = discoveredCopy(names, sync);
            store.artifacts().save(published);
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            if (!keys.isEmpty() && !names.contains(dotted)) {
                assertThatThrownBy(() -> dag.validateStart("p")).isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code()).isEqualTo(ActuationError.SYNC_MATCH_TABLE_UNKNOWN));
                assertThat(bound).isEmpty();
                continue;
            }
            dag.validateStart("p");
            dag.dagFor("p");
            assertThat(bound.get("orders").name()).isEqualTo("live_orders");
            if (names.contains(dotted)) assertThat(bound.get(dotted).name()).isEqualTo("special");
            else assertThat(bound).containsOnlyKeys("orders");
        }
    }

    @Test
    void explicitSharedMappingCanCoverTheSameTableInTwoSources() {
        checkTwoSources(false);
    }

    @Test
    void affixesAloneCannotMergeTwoSourcesOfTheSameTable() {
        checkTwoSources(true);
    }

    private static void checkTwoSources(boolean affixOnly) {
        for (boolean keyed : List.of(false, true)) {
            for (var ids : List.of(List.of("left", "right"), List.of("right", "left"))) {
                var store = new InMemoryStorePort();
                for (String id : ids) {
                    store.artifacts().save(new SourceResource(id, null, "mysql", Map.of("host", "h"),
                            SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
                    store.schemas().save(discovered(id, "mysql", new SourceTable("orders",
                            List.of(new SourceField("id", "INT")), keyed ? List.of("id") : List.of(), List.of())));
                }
                store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u"),
                        null, null, null, null));
                var sync = new SyncElement("sync_1", "dest", null,
                        affixOnly ? new RenameSpec(null, null, "live_", null)
                                : new RenameSpec(Map.of("orders", "combined"), null, null, null), null, null, null,
                        keyed ? List.of("id") : null, null);
                store.artifacts().save(new PipelineResource("p", null, ids.stream().<SourceRef>map(SourceRef::bare).toList(),
                        null, null, new ServeBlock.Inline(null, FromClause.list(
                                FromRef.literal(ids.getFirst() + ".orders"), FromRef.literal(ids.getLast() + ".orders")),
                                List.of(sync), null, null), null, null));
                OpenRingGenerations.forSources(store, "left", "right");
                if (affixOnly) {
                    assertRefusedBeforeBinding(store, DslError.COMPOSITION);
                    continue;
                }
                var bound = new LinkedHashMap<String, TargetTable>();
                var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
                dag.validateStart("p");
                dag.dagFor("p");
                assertThat(bound).containsOnlyKeys("left.orders", "right.orders");
                assertThat(bound.values()).allSatisfy(table -> {
                    assertThat(table.name()).isEqualTo("combined");
                    if (keyed) assertThat(table.writeKey()).containsExactly("id");
                    else assertThat(table.writeKey()).isEmpty();
                });
            }
        }
    }

    @Test
    void bindingAndProducerSelectionsRetainTheWritersMatchKey() {
        for (String from : List.of("orders_src", "/chosen_.*/", "orders_src.orders")) {
            boolean dotted = from.equals("orders_src.orders");
            boolean step = from.startsWith("/");
            var input = dotted ? List.of("orders", "orders_src.orders") : List.of("old_orders", "old_items");
            var selectors = dotted ? input : List.of("/old_.*/");
            var source = new PipelineDraft.Node("src", "source", "orders_src", selectors.getFirst(),
                    Map.of("tables", selectors), Map.of("sourceSrs", true));
            var selected = new PipelineDraft.Node("chosen_orders", "filter", null, null,
                    Map.of("from", "orders_src.old_orders", "expr", "after.id > 0"), Map.of());
            var filter = new PipelineDraft.Node("kept", "filter", null, null,
                    Map.of("from", from, "expr", "after.id > 0"), Map.of());
            String first = dotted ? "orders" : "old_orders";
            String second = input.getLast();
            String other = dotted ? "archive" : "live_old_items";
            var config = new LinkedHashMap<String, Object>();
            config.put("writeMode", "upsert");
            config.put("rename", Map.of("prefix", "live_"));
            config.put("matchFieldsByTable", Map.of("live_" + first, List.of("tag"), other, List.of("tag")));
            if (dotted) config.put("tableMappings", List.of(Map.of("sourceTable", second, "targetTable", other)));
            var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_" + first, config,
                    Map.of("retainedTableNames", List.of(Map.of("sourceTable", first, "targetTable", "live_" + first),
                            Map.of("sourceTable", second, "targetTable", other))));
            var edges = new ArrayList<PipelineDraft.Edge>();
            if (step) edges.add(new PipelineDraft.Edge("chosen", "src", "chosen_orders"));
            edges.add(new PipelineDraft.Edge("in", step ? "chosen_orders" : "src", "kept"));
            edges.add(new PipelineDraft.Edge("out", "kept", "warehouse"));
            var graph = new PipelineDraft.Graph(step ? List.of(source, selected, filter, target) : List.of(source, filter, target),
                    edges, new PipelineDraft.Viewport(0, 0, 1));
            var instant = java.time.Instant.EPOCH;
            var draft = new PipelineDraft("p", 1, 1, PipelineDraft.Mode.DAG, "p", "", graph, null,
                    null, null, null, instant, instant, "test");
            var published = (PipelineResource) new DslParser().parse(
                    new CanonicalWriter().write(new PipelineDraftCompiler().compile(draft)));
            var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
            var wanted = step || dotted ? List.of(first) : input;
            assertThat(sync.matchFieldsByTable()).as(from).containsOnlyKeys(
                    wanted.stream().map(table -> "live_" + table).toList());
            var store = discoveredCopy(input, sync);
            store.artifacts().save(published);
            var models = input.stream().map(name -> new SourceTable(name, List.of(
                    new SourceField("id", "bigint", TapstateType.INT64),
                    new SourceField("tag", "varchar", TapstateType.STRING)), List.of("id"), List.of())).toList();
            store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 0L, new SourceModel(models)));
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            dag.validateStart("p");
            dag.dagFor("p");
            assertThat(bound.values()).as(from).extracting(TargetTable::name)
                    .containsExactlyInAnyOrderElementsOf(wanted.stream().map(table -> "live_" + table).toList());
            assertThat(bound.values()).allSatisfy(table -> assertThat(table.writeKey()).containsExactly("tag"));
        }
    }

    @Test
    void aNarrowerFilterPatternRetainsOnlyTheMatchingWritersKey() {
        var source = new PipelineDraft.Node("src", "source", "orders_src", "/old_.*/",
                Map.of("tables", List.of("/old_.*/")), Map.of("sourceSrs", true));
        var filter = new PipelineDraft.Node("kept", "filter", null, null,
                Map.of("from", "/old_orders/", "expr", "after.id > 0"), Map.of());
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_orders",
                Map.of("writeMode", "upsert", "rename", Map.of("replace", Map.of("from", "old_", "to", "live_")),
                        "matchFieldsByTable", Map.of("live_orders", List.of("tag"), "live_items", List.of("missing"))),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_orders"),
                        Map.of("sourceTable", "old_items", "targetTable", "live_items"))));
        var graph = new PipelineDraft.Graph(List.of(source, filter, target),
                List.of(new PipelineDraft.Edge("in", "src", "kept"), new PipelineDraft.Edge("out", "kept", "warehouse")),
                new PipelineDraft.Viewport(0, 0, 1));
        var instant = java.time.Instant.EPOCH;
        var draft = new PipelineDraft("p", 1, 1, PipelineDraft.Mode.DAG, "p", "", graph, null,
                null, null, null, instant, instant, "test");
        var published = (PipelineResource) new DslParser().parse(
                new CanonicalWriter().write(new PipelineDraftCompiler().compile(draft)));
        var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
        assertThat(sync.matchFieldsByTable()).isEqualTo(Map.of("live_orders", List.of("tag")));
        var store = discoveredCopy(List.of("old_orders", "old_items"), sync);
        store.artifacts().save(published);
        var models = List.of("old_orders", "old_items").stream().map(name -> new SourceTable(name,
                List.of(new SourceField("id", "bigint", TapstateType.INT64),
                        new SourceField("tag", "varchar", TapstateType.STRING)), List.of("id"), List.of())).toList();
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 0L, new SourceModel(models)));
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound.values()).singleElement().satisfies(table -> {
            assertThat(table.name()).isEqualTo("live_orders");
            assertThat(table.matchFields()).containsExactly("tag");
        });
    }

    @Test
    void switchingToASelectorKeepsOnlyTheMatchedWriterOverride() {
        var target = new PipelineDraft.Node("warehouse", "target", "orders_dest", "live_orders",
                Map.of("writeMode", "upsert", "rename", Map.of("replace", Map.of("from", "old_", "to", "live_")),
                        "matchFieldsByTable", Map.of("live_orders", List.of("tag"))),
                Map.of("retainedTableNames", List.of(Map.of("sourceTable", "old_orders", "targetTable", "live_orders"))));
        var instant = java.time.Instant.EPOCH;
        for (String selection : List.of("/old_.*/", "/old_customers/")) {
            var source = new PipelineDraft.Node("source", "source", "orders_src", selection,
                    Map.of("tables", List.of(selection)), Map.of("sourceSrs", true));
            var graph = new PipelineDraft.Graph(List.of(source, target),
                    List.of(new PipelineDraft.Edge("out", "source", "warehouse")),
                    new PipelineDraft.Viewport(0, 0, 1));
            var draft = new PipelineDraft("p", 1, 1, PipelineDraft.Mode.DAG, "p", "", graph, null,
                    null, null, null, instant, instant, "test");
            var published = (PipelineResource) new DslParser().parse(
                    new CanonicalWriter().write(new PipelineDraftCompiler().compile(draft)));
            var sync = ((ServeBlock.Inline) published.serve()).sync().getFirst();
            var store = discoveredCopy(List.of("old_orders", "old_customers"), sync);
            store.artifacts().save(published);
            var tables = List.of("old_orders", "old_customers").stream().map(name -> new SourceTable(name,
                    List.of(new SourceField("id", "bigint", TapstateType.INT64),
                            new SourceField("tag", "varchar", TapstateType.STRING)), List.of("id"), List.of())).toList();
            store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 0L, new SourceModel(tables)));
            var bound = new LinkedHashMap<String, TargetTable>();
            var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
            dag.validateStart("p");
            dag.dagFor("p");
            assertThat(bound.get("old_customers").name()).isEqualTo("live_customers");
            assertThat(bound.get("old_customers").writeKey()).containsExactly("id");
            if (selection.equals("/old_.*/")) {
                assertThat(sync.matchFieldsByTable()).isEqualTo(Map.of("live_orders", List.of("tag")));
                assertThat(bound.get("old_orders").name()).isEqualTo("live_orders");
                assertThat(bound.get("old_orders").writeKey()).containsExactly("tag");
            } else {
                assertThat(sync.matchFieldsByTable()).isNullOrEmpty();
                assertThat(bound).containsOnlyKeys("old_customers");
            }
        }
    }

    @Test
    void qualifiedMappingsAllowOnlyTheExplicitMembersOfALegacySharedWriter() {
        var rule = new RenameSpec(Map.of("orders_src.orders_eu", "orders", "orders_src.orders_us", "orders"),
                null, null, null);
        for (boolean keyed : List.of(false, true)) {
            var sink = new SyncElement("warehouse", "orders_dest", null, rule, null, null, null,
                    keyed ? List.of("id") : null, null);
            var names = List.of("orders_eu", "orders_us");
            var store = discoveredCopy(names, sink);
            if (!keyed) {
                var tables = names.stream().map(name -> new SourceTable(name, List.of(new SourceField("id", "INT")),
                        List.of(), List.of())).toList();
                store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 0L, new SourceModel(tables)));
            }
            var bound = new ArrayList<Map<String, TargetTable>>();
            var dag = new StoreBackedDagSource(store, mapCapturingBinder(bound));
            dag.validateStart("p");
            dag.dagFor("p");
            assertThat(bound).singleElement().satisfies(targets -> {
                assertThat(targets).containsOnlyKeys("orders_eu", "orders_us");
                assertThat(targets.values()).allSatisfy(table -> {
                    assertThat(table.name()).isEqualTo("orders");
                    if (keyed) assertThat(table.matchFields()).containsExactly("id");
                    else assertThat(table.writeKey()).isEmpty();
                });
            });
            assertRefusedBeforeBinding(discoveredCopy(List.of("orders_eu", "orders_us", "orders"), sink),
                    DslError.COMPOSITION);
        }
    }

    @Test
    void differentSyncsCannotClaimAnAffixedNameOnTheSameConnection() {
        var prefixed = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(null, null, "live_", null), null);
        var tables = List.of("orders", "live_orders");
        var unchanged = new SyncElement("second", "orders_dest", null, null, null);
        assertRefusedBeforeBinding(discoveredCopy(tables, prefixed, unchanged), DslError.COMPOSITION);

        var other = new SyncElement("second", "other_dest", null, null, null);
        var separate = discoveredCopy(tables, prefixed, other);
        separate.artifacts().save(new SourceResource("other_dest", null, "mongodb", Map.of("uri", "other"),
                null, null, null, null));
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dag = new StoreBackedDagSource(separate, mapCapturingBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).hasSize(2);
        assertThat(bound.stream().flatMap(targets -> targets.values().stream()).map(TargetTable::name))
                .containsExactlyInAnyOrder("orders", "live_orders", "live_orders", "live_live_orders");
    }

    @Test
    void aLiteralTableCannotSilentlyReplaceAnotherBindingsQualifiedStream() {
        var store = discoveredCopy(List.of("orders", "orders_src.orders"), stripOld());
        store.artifacts().save(new SourceResource("right", null, "mysql", Map.of("host", "other"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.schemas().save(discovered("right", "mysql", new SourceTable("orders",
                List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        OpenRingGenerations.forSources(store, "right");
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [orders_src, right]
                serve:
                  from: [orders_src.orders, orders_src.orders_src.orders, right.orders]
                  sync:
                    - id: sink
                      source: orders_dest
                      rename:
                        map: {orders_src.orders: special, right.orders: right_orders}
                        literalTables: [orders_src.orders]
                        prefix: live_
                """);
        store.artifacts().save(pipeline);
        assertRefusedBeforeBinding(store, DslError.COMPOSITION);
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(io.tapstate.control.core.PipelineOutputNames.Output::table)
                .containsExactly("right_orders");
        assertThat(result.unresolved()).anySatisfy(error -> assertThat(error.code()).isEqualTo(DslError.COMPOSITION.code()));
    }

    @Test
    void nestedRootRetainsQualifiedKey() {
        var store = discoveredCopy(List.of("orders", "items"), stripOld());
        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("s", "source", "orders_src", "orders", Map.of("tables", List.of("orders", "items")), Map.of()),
                new PipelineDraft.Node("first", "nest", null, null, Map.of("from", Map.of("r", "orders_src.orders", "c", "orders_src.items"),
                        "root", Map.of("from", "r", "key", List.of("id"), "embed", List.of(Map.of("from", "c",
                                "on", Map.of("id", "id"), "as", "array", "path", "children")))), Map.of("stepId", "first")),
                new PipelineDraft.Node("second", "nest", null, null, Map.of("from", Map.of("outer", "first"),
                        "root", Map.of("from", "outer", "key", List.of("id"), "embed", List.of())), Map.of("stepId", "second")),
                new PipelineDraft.Node("t", "target", "orders_dest", "archive", Map.of("rename", Map.of("prefix", "live_"), "tableMappings",
                        List.of(Map.of("sourceTable", "orders_src.first", "targetTable", "archive")),
                        "matchFieldsByTable", Map.of("archive", List.of("id"))), Map.of("retainedTableNames",
                        List.of(Map.of("sourceTable", "orders_src.first", "targetTable", "archive"))))),
                List.of(new PipelineDraft.Edge("a", "s", "first"), new PipelineDraft.Edge("b", "first", "second"),
                        new PipelineDraft.Edge("c", "second", "t")), new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("flow", 1, 1, PipelineDraft.Mode.DAG, "Flow", null, graph, null, null, null, null,
                java.time.Instant.EPOCH, java.time.Instant.EPOCH, "author");
        for (var pipeline : previewAndPublish(store, draft)) {
            var sync = ((ServeBlock.Inline) pipeline.serve()).sync().getFirst();
            assertThat(sync.matchFieldsByTable()).containsEntry("archive", List.of("id"));
        }
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("flow");
        assertThat(bound.values()).singleElement().satisfies(target -> {
            assertThat(target.name()).isEqualTo("archive");
            assertThat(target.writeKey()).containsExactly("id");
        });
    }

    @Test
    void qualifiedAssemblyUsesPhysicalName() {
        var store = discoveredCopy(List.of("orders"), stripOld());
        for (String source : List.of("src", "peer")) {
            var resource = new SourceResource(source, null, "mysql", Map.of("host", source), SourceMode.CDC,
                    List.of(TableRef.regex(".*")), null, null);
            store.artifacts().save(resource);
            var tables = List.of("orders", "src.orders").stream().map(name -> {
                String key = name.equals("orders") ? "id" : "literal_id";
                return new SourceTable(name, List.of(new SourceField(key, "INT")), List.of(key), List.of());
            }).toList();
            store.schemas().save(new DiscoveredSourceModel(source, "mysql", 1L, new SourceModel(tables)));
            var chain = SourceCaptureResolution.of(resource, SourceDiscovery.model(store, resource)).chainId().value();
            if (store.meta().read(chain).isEmpty()) store.meta().create(chain, null);
            store.meta().openEpoch(chain);
        }
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, peer]
                transforms:
                  - {id: shaped, type: nest, from: {r: src.src.orders}, root: {from: r, key: [literal_id], embed: []}}
                serve:
                  from: [src.orders, shaped, peer]
                  sync: [{id: sink, source: orders_dest, rename: {replace: {from: src., to: literal_}, map: {peer.orders: peer_orders, peer.src.orders: peer_literal}}}]
                """);
        store.artifacts().save(pipeline);
        var bound = new LinkedHashMap<String, TargetTable>();
        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");
        assertThat(bound.values()).extracting(TargetTable::name)
                .containsExactlyInAnyOrder("orders", "literal_orders", "peer_orders", "peer_literal");
        assertThat(bound.values()).anySatisfy(target -> {
            assertThat(target.name()).isEqualTo("literal_orders");
            assertThat(target.writeKey()).containsExactly("literal_id");
        });
    }

    @Test
    void assembledFactsRespectUnselectedDottedSiblings() {
        var store = discoveredCopy(List.of("orders", "orders_src.orders", "customers"), stripOld());
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("orders_src.orders"), TableRef.literal("customers")),
                null, null));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: orders_src
                transforms:
                  - id: shaped
                    type: join
                    from: {o: orders_src.orders, c: orders_src.customers}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                serve:
                  from: shaped
                  sync: [{id: sink, source: orders_dest, rename: {map: {orders_src.orders: archive}, prefix: live_}}]
                """);
        store.artifacts().save(pipeline);
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        assertThat(dag.outputNames(pipeline)).singleElement().satisfies(output -> assertThat(output.table()).isEqualTo("live_orders"));
        assertThat(new StoreBackedPipelineWriteTargets(store).of(pipeline)).singleElement()
                .satisfies(output -> assertThat(output.table()).isEqualTo("live_orders"));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound.get("shaped").name()).isEqualTo("live_orders");
    }

    @Test
    void aWholeBindingViewReservesItsDottedTableWhenTheOtherSourceIsWritten() {
        var store = discoveredCopy(List.of("orders"), stripOld());
        store.artifacts().save(new SourceResource("other", null, "mysql", Map.of("host", "other"),
                SourceMode.CDC, List.of(TableRef.literal("orders_src.orders")), null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                Map.of("uri", "u"), null, null, null, null));
        store.schemas().save(discovered("other", "mysql", new SourceTable("orders_src.orders",
                List.of(new SourceField("id", "INT", TapstateType.INT64)), List.of("id"), List.of())));
        OpenRingGenerations.forSources(store, "other");
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [orders_src, other]
                view: {id: separate, from: other, primary_key: id}
                serve:
                  from: orders_src.orders
                  sync: [{id: sink, source: orders_dest, rename: {map: {orders_src.orders: archive}, prefix: live_}}]
                """);
        store.artifacts().save(pipeline);
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        assertThat(dag.writeTargets(pipeline)).anySatisfy(written -> assertThat(written.table()).isEqualTo("live_orders"));
        dag.dagFor("p");
        assertThat(bound.get("orders").name()).isEqualTo("live_orders");
    }

    @Test
    void anUnselectedDeclaredDottedSiblingStillOwnsItsMapping() {
        var sink = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(Map.of("orders_src.orders", "archive"), null, null, null), null);
        var store = discoveredCopy(List.of("orders", "orders_src.orders", "archive"), sink);
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("orders_src.orders"), TableRef.literal("archive")),
                null, null));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: orders_src
                serve:
                  from: [orders, archive]
                  sync: [{id: warehouse, source: orders_dest, rename: {map: {orders_src.orders: archive}}}]
                """));
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).containsOnlyKeys("orders", "archive");
        assertThat(bound.get("orders").name()).isEqualTo("orders");
    }

    @Test
    void aLiteralDottedTableDoesNotAlsoRenameItsUnqualifiedSibling() {
        var sink = new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(Map.of("orders_src.orders", "special"), null, "live_", null), null);
        var bound = new LinkedHashMap<String, TargetTable>();
        var store = discoveredCopy(List.of("orders", "orders_src.orders"), sink);
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound.get("orders").name()).isEqualTo("live_orders");
        assertThat(bound.get("orders_src.orders").name()).isEqualTo("special");
    }

    @Test
    void discoveredTablesCannotProduceABlankReplacementTarget() {
        assertRefusedBeforeBinding(discoveredCopy(List.of("old_"), stripOld()), DslError.ILLEGAL_VALUE);
    }

    @Test
    void keyedSyncPreservesTheRenameCollisionBeforeWriterBinding() {
        var keyed = new SyncElement("keyed", "orders_dest", null,
                new RenameSpec(Map.of("old_orders", "orders"), null, null, null), null,
                null, null, List.of("id"), null);
        for (var sinks : List.of(List.of(keyed, stripOld()), List.of(stripOld(), keyed))) {
            assertRefusedBeforeBinding(discoveredCopy(List.of("old_orders"), sinks.toArray(SyncElement[]::new)),
                    DslError.COMPOSITION, "orders", "orders_dest");
        }
    }

    @Test
    void discoveredReplacementCannotClaimAnotherSyncOnTheSameConnection() {
        var other = new SyncElement("other", "orders_dest", null,
                new RenameSpec(Map.of("old_orders", "orders"), null, null, null), null);
        assertRefusedBeforeBinding(discoveredCopy(List.of("old_orders"), other, stripOld()), DslError.COMPOSITION);
    }

    @Test
    void theResolvedWriterRejectsACollisionExceptForAnExplicitUnion() {
        var sink = stripOld();
        var models = Map.of("old_orders", new TargetTable("old_orders", List.of()),
                "orders", new TargetTable("orders", List.of()));
        var store = discoveredCopy(List.of("old_orders", "orders"), sink);
        var ordinary = StoredArtifacts.requirePipeline(store.artifacts(), "p");
        assertThatThrownBy(() -> TargetModelResolver.syncTargets(ordinary, models, models.keySet(), sink, Map.of()))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(DslError.COMPOSITION);
                    assertThat(error.args()).containsEntry("path", "serve.sync.rename");
                    assertThat(error.args().get("detail").toString()).contains("orders", "orders_dest");
                });
        var union = Step.inline("combined", FromClause.list(FromRef.literal("orders_src.old_orders"),
                FromRef.literal("orders_src.orders")), new TransformBody.Union(), null);
        var merged = new PipelineResource("p", null, ordinary.sources(), List.of(union), null,
                new ServeBlock.Inline(null, FromRef.literal("combined"), List.of(sink), null, null), null, null);
        store.artifacts().save(merged);
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).containsOnlyKeys("orders", "old_orders");
        assertThat(bound.values()).extracting(TargetTable::name).containsExactly("orders", "orders");
    }

    @Test
    void explicitOverridesAllowDistinctDiscoveredTargetsAfterReplacement() {
        var rule = new RenameSpec(Map.of("orders", "archive"), null, null, null,
                new RenameSpec.Replacement("old_", ""));
        var store = discoveredCopy(List.of("old_orders", "orders"),
                new SyncElement("warehouse", "orders_dest", null, rule, null));
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound.get("old_orders").name()).isEqualTo("orders");
        assertThat(bound.get("orders").name()).isEqualTo("archive");
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void plainDynamicSyncsSurviveWorkspaceAndWriterBinding(boolean reversed, boolean mixed) {
        var first = new SyncElement("first", "orders_dest", null, null, null);
        var second = new SyncElement("second", "orders_dest", null, null, null);
        var syncs = reversed ? List.of(second, first) : List.of(first, second);
        var store = discoveredCopy(List.of("orders"), first, second);
        if (mixed) store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders"), TableRef.regex("extra_.*")), null, null));
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)), null, null,
                new ServeBlock.Inline(null, FromRef.literal("orders_src.orders"), syncs, null, null), null, null);
        io.tapstate.core.dsl.Workspace.of(List.of(store.artifacts().get("orders_src").orElseThrow(),
                store.artifacts().get("orders_dest").orElseThrow(), pipeline));
        store.artifacts().save(pipeline);
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dag = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).hasSize(2).allSatisfy(tables ->
                assertThat(tables.values()).extracting(TargetTable::name).containsExactly("orders"));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void plainSyncsForTwoDynamicSourcesSurviveWorkspaceAndBindBothModels(boolean reverseSources, boolean reverseSinks) {
        var store = new InMemoryStorePort();
        var ids = reverseSources ? List.of("right", "left") : List.of("left", "right");
        for (String id : ids) {
            store.artifacts().save(new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                    List.of(TableRef.regex("orders")), null, null));
            store.schemas().save(discovered(id, "mysql", new SourceTable("orders",
                    List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        }
        store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
        var first = new SyncElement("first", "dest", null, null, null);
        var second = new SyncElement("second", "dest", null, null, null);
        var pipeline = new PipelineResource("p", null, ids.stream().<SourceRef>map(SourceRef::bare).toList(), null, null,
                new ServeBlock.Inline(null, FromClause.list(FromRef.literal(ids.getFirst() + ".orders"),
                        FromRef.literal(ids.getLast() + ".orders")),
                        reverseSinks ? List.of(second, first) : List.of(first, second), null, null), null, null);
        io.tapstate.core.dsl.Workspace.of(List.of(store.artifacts().get("left").orElseThrow(),
                store.artifacts().get("right").orElseThrow(), store.artifacts().get("dest").orElseThrow(), pipeline));
        store.artifacts().save(pipeline);
        for (String id : ids) {
            var source = (SourceResource) store.artifacts().get(id).orElseThrow();
            var chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            if (store.meta().read(chain).isEmpty()) {
                store.meta().create(chain, null);
                store.meta().openEpoch(chain);
            }
        }
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dag = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).hasSize(2).allSatisfy(models -> {
            assertThat(models).containsOnlyKeys("left.orders", "right.orders");
            assertThat(models.values()).allSatisfy(model -> {
                assertThat(model.name()).isEqualTo("orders");
                assertThat(model.fields()).extracting(TargetField::name).containsExactly("id");
            });
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void dynamicDirectNestBindsTwoPlainWritersAfterWorkspaceValidation(boolean reversed) {
        var store = new InMemoryStorePort();
        var source = new SourceResource("src", null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                List.of(TableRef.regex("old_.*")), null, null);
        var destination = new SourceResource("dst", null, "mongodb", Map.of("uri", "u"), null, null, null, null);
        store.artifacts().save(source);
        store.artifacts().save(destination);
        store.schemas().save(discovered("src", "mysql", new SourceTable("old_orders",
                List.of(new SourceField("id", "INT", TapstateType.INT64)), List.of("id"), List.of())));
        String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
        store.meta().create(chain, null);
        store.meta().openEpoch(chain);
        String syncs = reversed ? "{id: second, source: dst}, {id: first, source: dst}"
                : "{id: first, source: dst}, {id: second, source: dst}";
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                transforms: [{id: nested, type: nest, from: {r: src}, root: {from: r, key: [id], embed: []}}]
                serve: {from: nested, sync: [%s]}
                """.formatted(syncs));
        io.tapstate.core.dsl.Workspace.of(List.of(source, destination, pipeline));
        store.artifacts().save(pipeline);
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dag = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).hasSize(2).allSatisfy(models -> {
            assertThat(models.values()).extracting(TargetTable::name).containsExactly("src");
            assertThat(models.values()).allSatisfy(model ->
                    assertThat(model.fields()).extracting(TargetField::name).containsExactly("id"));
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void bareDynamicOwnersResolveBeforeBindingTwoPlainWriters(boolean reversed) {
        var store = new InMemoryStorePort();
        var parser = new DslParser();
        var a = (SourceResource) parser.parse("version: tapstate/v1\nkind: source\nid: a\nconnector: mysql\nmode: cdc\nconfig: {host: a}\ntables: ['/orders|archive/']\n");
        var b = (SourceResource) parser.parse("version: tapstate/v1\nkind: source\nid: b\nconnector: mysql\nmode: cdc\nconfig: {host: b}\ntables: ['/orders|other/']\n");
        var dst = new SourceResource("dst", null, "mongodb", Map.of("uri", "u"), null, null, null, null);
        for (var source : List.of(a, b)) {
            store.artifacts().save(source);
            store.schemas().save(discovered(source.id(), "mysql", new SourceTable(source == a ? "orders" : "other",
                    List.of(new SourceField("id", "INT", TapstateType.INT64)), List.of("id"), List.of())));
            String chain = SourceCaptureResolution.of(source, SourceDiscovery.model(store, source)).chainId().value();
            store.meta().create(chain, null);
            store.meta().openEpoch(chain);
        }
        store.artifacts().save(dst);
        String plain = reversed ? "{id: second, source: dst}, {id: first, source: dst}"
                : "{id: first, source: dst}, {id: second, source: dst}";
        var pipeline = (PipelineResource) parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: ["
                + (reversed ? "b, a" : "a, b") + "]\nserve: {from: [orders, b.other], sync: [" + plain + "]}\n");
        io.tapstate.core.dsl.Workspace.of(List.of(a, b, dst, pipeline));
        store.artifacts().save(pipeline);
        var bound = new ArrayList<Map<String, TargetTable>>();
        var dag = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).hasSize(2).allSatisfy(models -> {
            assertThat(models.values()).extracting(TargetTable::name).containsExactlyInAnyOrder("orders", "other");
            assertThat(models.values()).allSatisfy(model ->
                    assertThat(model.fields()).extracting(TargetField::name).containsExactly("id"));
        });
    }

    @Test
    void aSeparateRenameDoesNotInvalidatePreviouslyStoredPlainSyncs() {
        var first = new SyncElement("first", "orders_dest", null, null, null);
        var second = new SyncElement("second", "orders_dest", null, null, null);
        var third = new SyncElement("third", "orders_dest", null,
                new RenameSpec(null, null, "live_", null), null);
        var bound = new ArrayList<Map<String, TargetTable>>();
        var store = discoveredCopy(List.of("orders"), first, second, third);
        var dag = new StoreBackedDagSource(store, mapCapturingBinder(bound));
        dag.validateStart("p");
        dag.dagFor("p");
        assertThat(bound).extracting(tables -> tables.get("orders").name())
                .containsExactlyInAnyOrder("orders", "orders", "live_orders");

        // A plain claim still has to be visible to the renamed sink in either order.
        var colliding = List.of("orders", "live_orders");
        assertRefusedBeforeBinding(discoveredCopy(colliding, first, second, third), DslError.COMPOSITION);
        assertRefusedBeforeBinding(discoveredCopy(colliding, third, first, second), DslError.COMPOSITION);
    }

    @Test
    void ignoredPhysicalOverridesCannotAuthorizeASharedJoinWriter() {
        for (String inputs : List.of("shaped, right.items", "right.items, shaped")) {
            var store = new InMemoryStorePort();
            for (String id : List.of("right", "left")) {
                var names = id.equals("right") ? List.of("orders", "items") : List.of("orders");
                store.artifacts().save(new SourceResource(id, null, "mysql", Map.of("host", "h"), SourceMode.CDC,
                        names.stream().map(TableRef::literal).map(TableRef.class::cast).toList(), null, null));
                var tables = names.stream().map(name -> new SourceTable(name,
                        List.of(new SourceField("id", "INT")), List.of("id"), List.of())).toList();
                store.schemas().save(new DiscoveredSourceModel(id, "mysql", 0L, new SourceModel(tables)));
            }
            store.artifacts().save(new SourceResource("dst", null, "mongodb", Map.of("host", "d"), null, null, null, null));
            store.artifacts().save(new DslParser().parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [right, left]
                    transforms:
                      - {id: shaped, type: join, from: {o: right.orders, c: left.orders}, engine: builtin,
                         sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                    serve:
                      from: [%s]
                      sync:
                        - id: sink
                          source: dst
                          rename: {prefix: live_, literalTables: [right.orders], map: {right.orders: live_right.orders, items: live_right.orders}}
                    """.formatted(inputs)));
            OpenRingGenerations.forSources(store, "right", "left");
            assertRefusedBeforeBinding(store, DslError.COMPOSITION, "live_right.orders");
        }
    }

    private static SyncElement stripOld() {
        return new SyncElement("warehouse", "orders_dest", null,
                new RenameSpec(null, null, null, null, new RenameSpec.Replacement("old_", "")), null);
    }

    private static InMemoryStorePort discoveredCopy(List<String> tables, SyncElement... sync) {
        var store = seededPipeline(sync);
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.regex(".*")), null, null));
        var models = tables.stream().map(name -> new SourceTable(name,
                List.of(new SourceField("id", "INT")), List.of("id"), List.of())).toList();
        store.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 0L, new SourceModel(models)));
        return store;
    }

    private static void assertRefusedBeforeBinding(InMemoryStorePort store, DslError code, String... details) {
        var bound = new LinkedHashMap<String, TargetTable>();
        var dag = new StoreBackedDagSource(store, capturingMapBinder(bound));
        var pipeline = StoredArtifacts.requirePipeline(store.artifacts(), "p");
        for (Runnable attempt : List.<Runnable>of(() -> dag.dagFor("p"), () -> dag.validateStart("p"),
                () -> dag.prepareStart("p", "test"), () -> dag.writeTargets(pipeline))) {
            assertThatThrownBy(attempt::run).isInstanceOfSatisfying(TapstateException.class, failure -> {
                assertThat(failure.code()).isEqualTo(code);
                assertThat(failure.args().get("path").toString()).startsWith("serve.sync").endsWith(".rename");
                if (details.length > 0) assertThat(failure.args().get("detail").toString()).contains(details);
            });
            assertThat(bound).isEmpty();
            for (String id : pipeline.sourceIds()) {
                for (var table : store.schemas().get(id).orElseThrow().model().tables()) {
                    assertThat(store.derivedSchemas().latest("p", SourceSchemaCopy.nodeId(id, table.name()))).isEmpty();
                }
            }
        }
    }

    @Test
    void bindsTheTargetAfterLiteralReplacementCaseAndAffixes() {
        var rule = new RenameSpec(null, RenameCase.UPPER, "ods_", "_v1",
                new RenameSpec.Replacement("order", "invoice"));
        var store = seededPipeline(new SyncElement("warehouse", "orders_dest", null, rule, null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).extracting(TargetTable::name).containsExactly("ods_INVOICES_v1");
    }

    @Test
    void gives_each_sync_its_own_renamed_target_model() {
        InMemoryStorePort store = seededPipeline(
                new SyncElement("mongo", "orders_dest", null,
                        new RenameSpec(Map.of("orders", "player_address"), null, null, null), null),
                new SyncElement("warehouse", "orders_dest", null,
                        new RenameSpec(null, RenameCase.LOWER, "ods_", null), null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        List<TargetTable> bound = new ArrayList<>();

        new StoreBackedDagSource(store, capturingBinder(bound)).dagFor("p");

        assertThat(bound).containsExactly(
                new TargetTable("player_address", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))),
                new TargetTable("ods_orders", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void a_published_wizard_artifact_with_a_qualified_rename_still_binds_its_target_collection() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("mysql", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("AA_0716")), null, null));
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(new PipelineResource("k2", null, List.of(SourceRef.bare("mysql")), null,
                null, new ServeBlock.Inline("target", FromRef.literal("mysql.AA_0716"),
                        List.of(new SyncElement("mongo_k2", "mongo", null,
                                new RenameSpec(Map.of("mysql.AA_0716", "k2"), null, null, null), null)),
                        null, null), null, null));
        store.schemas().save(discovered("mysql", "mysql", new SourceTable("AA_0716",
                List.of(new SourceField("ID", "INT")), List.of("ID"), List.of())));
        OpenRingGenerations.forSources(store, "mysql");
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("k2");

        assertThat(bound).containsOnlyKeys("AA_0716");
        assertThat(bound.get("AA_0716").name()).isEqualTo("k2");
    }

    @Test
    void a_qualified_rename_routes_the_sink_by_the_collection_its_writers_bind() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("mysql", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("AA_0716")), null, null));
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        SyncElement sync = new SyncElement("mongo_k2", "mongo", null,
                new RenameSpec(Map.of("mysql.AA_0716", "k2"), null, null, null), null);
        store.artifacts().save(new PipelineResource("k2", null, List.of(SourceRef.bare("mysql")), null,
                null, new ServeBlock.Inline("target", FromRef.literal("mysql.AA_0716"), List.of(sync), null, null),
                null, null));
        store.schemas().save(discovered("mysql", "mysql", new SourceTable("AA_0716",
                List.of(new SourceField("ID", "INT")), List.of("ID"), List.of())));
        OpenRingGenerations.forSources(store, "mysql");

        DagSource.PlannedDag planned = new StoreBackedDagSource(store).plannedDagFor("k2", null);

        // A sink's writers share out its rows by the table each lands in and that table's key, so the plan has
        // to name the table they are bound to: naming another would let two streams renamed into one collection
        // be split across writers by the tables they started from.
        assertThat(planned.shape().sinkTargetsOf(PipelineDagBuilder.serveVertex(sync, 0)))
                .isEqualTo(Map.of("AA_0716", new SinkTarget("k2", List.of("ID"))));
    }

    @Test
    void differentSourceIdentityNamesRemainIsolatedAfterUnion() {
        InMemoryStorePort store = new InMemoryStorePort();
        for (String id : List.of("a", "b")) {
            String table = "orders_" + id;
            store.artifacts().save(new SourceResource(id, null, "mysql", Map.of("host", "h"),
                    SourceMode.CDC, List.of(TableRef.literal(table)), null, null));
            store.schemas().save(discovered(id, "mysql", new SourceTable(table,
                    List.of(new SourceField("id", "bigint", io.tapstate.core.common.TapstateType.INT64),
                            new SourceField("items", "array", io.tapstate.core.common.TapstateType.JSON)),
                    List.of("id"), List.of())));
        }
        store.artifacts().save(new SourceResource("dest", null, "postgres", Map.of("host", "h"), null, null, null, null));
        var a = Step.inline("ua", FromClause.list(FromRef.literal("a.orders_a")),
                new TransformBody.Unwind("items", "position", false, null, null, "original_a"), null);
        var b = Step.inline("ub", FromClause.list(FromRef.literal("b.orders_b")),
                new TransformBody.Unwind("items", "position", false, null, null, "original_b"), null);
        var union = Step.inline("combined", FromClause.list(FromRef.literal("ua"), FromRef.literal("ub")),
                new TransformBody.Union(), null);
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("a", true), SourceRef.spec("b", true)),
                List.of(a, b, union), null, new ServeBlock.Inline(null, FromRef.literal("combined"),
                        List.of(new SyncElement("out", "dest", null, null, null)), null, null), null, null));
        OpenRingGenerations.forSources(store, "a", "b");
        Map<String, TargetTable> bound = new LinkedHashMap<>();
        var source = new StoreBackedDagSource(store, capturingMapBinder(bound));
        assertThat(source.derivedNodesOf("p")).containsKeys("ua", "ub", "combined");
        source.plannedDagFor("p", null);
        assertThat(bound.values()).extracting(TargetTable::name).containsExactlyInAnyOrder("orders_a", "orders_b");
        for (TargetTable target : bound.values()) {
            assertThat(target.unwindIdentity().sourceIdField()).isEqualTo(target.name().replace("orders_", "original_"));
            var facts = new io.tapstate.adapters.pdk.TargetIdentityFacts(true, false, List.of("id", "position"),
                    java.util.Set.of(), java.util.Set.of("id", "position", "items"), List.of(List.of("id", "position")),
                    java.util.Set.of(), false, true, false, false, java.util.Set.of("id", "position"));
            assertThat(io.tapstate.adapters.pdk.TargetIdentityResolver.resolve(target, facts).status()).isEqualTo("not-required");
        }
    }

    @Test
    void aUnionPreparesOneCompatibleTargetWithoutClaimingBranchKeysAreUniqueAcrossAppends() {
        for (boolean reordered : List.of(false, true)) {
            for (boolean projected : List.of(false, true)) verifyUnionTargets(projected, reordered);
        }
    }

    @Test
    void unionStillRequiresDistinctMatchingColumnsAndOrderedUpsertKeys() {
        var sync = new SyncElement("out", "dest", io.tapstate.core.model.WriteMode.UPSERT, null, null);
        var union = Step.inline("merged", FromClause.list(FromRef.literal("left.orders"), FromRef.literal("right.orders")),
                new TransformBody.Union(), null);
        var pipeline = new PipelineResource("p", null, List.of(SourceRef.bare("left"), SourceRef.bare("right")),
                List.of(union), null, new ServeBlock.Inline(null, FromRef.literal("merged"), List.of(sync), null, null),
                null, null);
        var id = new TargetField("id", "int", true);
        var tenant = new TargetField("tenant", "int", true);
        var score = new TargetField("score", "int", false);
        var label = new TargetField("label", "varchar", false);
        var left = new TargetTable("orders", List.of(id, tenant, score, label));
        for (var fields : List.of(List.of(tenant, id, label, score), List.of(id, tenant, label, label),
                List.of(id, tenant, label, new TargetField("score", "varchar", false)),
                List.of(id, tenant, label, new TargetField("points", "int", false)))) {
            var right = new TargetTable("orders", fields);
            for (var order : List.of(List.of("left.orders", "right.orders"), List.of("right.orders", "left.orders"))) {
                assertThatThrownBy(() -> TargetModelResolver.syncTargets(pipeline,
                        Map.of("left.orders", left, "right.orders", right), order, sync, Map.of()))
                        .as("%s in %s", fields, order).isInstanceOfSatisfying(TapstateException.class,
                                failure -> assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION));
            }
        }
    }

    private void verifyUnionTargets(boolean projected, boolean reordered) {
        for (var mode : io.tapstate.core.model.WriteMode.values()) {
            InMemoryStorePort store = new InMemoryStorePort();
            for (String id : List.of("left", "right")) {
                String spelling = id.equals("left") ? "integer" : "int";
                store.artifacts().save(new SourceResource(id, null, "fixture", Map.of("host", id),
                        SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
                var key = new SourceField("id", spelling, io.tapstate.core.common.TapstateType.INT64);
                var score = new SourceField("score", spelling, io.tapstate.core.common.TapstateType.INT64);
                var label = new SourceField("label", "varchar", io.tapstate.core.common.TapstateType.STRING);
                var fields = List.of(key, score);
                if (reordered) fields = id.equals("left") ? List.of(key, score, label) : List.of(key, label, score);
                store.schemas().save(discovered(id, "fixture", new SourceTable("orders", fields, List.of("id"),
                        List.of(new io.tapstate.spi.store.SourceIndex("unique_score", List.of("score"), true)))));
            }
            store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u"), null, null, null, null));
            var sync = new SyncElement("out", "dest", mode, null, null);
            var union = Step.inline("merged", FromClause.list(FromRef.literal("left.orders"), FromRef.literal("right.orders")),
                    new TransformBody.Union(), null);
            var projection = Step.inline("projected", FromClause.list(FromRef.literal("merged")),
                    new TransformBody.MapProjection(Map.of("tag", io.tapstate.core.model.FieldRule.literal("checked"))), null);
            store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.bare("left"), SourceRef.bare("right")),
                    projected ? List.of(union, projection) : List.of(union), null,
                    new ServeBlock.Inline(null, FromRef.literal(projected ? "projected" : "merged"), List.of(sync), null, null),
                    null, null));
            OpenRingGenerations.forSources(store, "left", "right");
            Map<String, TargetTable> bound = new LinkedHashMap<>();
            var plan = new StoreBackedDagSource(store, capturingMapBinder(bound)).plannedDagFor("p", null);
            assertThat(bound).containsOnlyKeys("left.orders", "right.orders");
            assertThat(bound.values().stream().distinct()).hasSize(1);
            var target = bound.get("left.orders");
            if (reordered) {
                assertThat(target.fields()).extracting(field -> field.name()).containsSubsequence("id", "score", "label");
            }
            var expected = mode == io.tapstate.core.model.WriteMode.APPEND ? List.<String>of() : List.of("id");
            assertThat(target.writeKey()).isEqualTo(expected);
            String vertex = PipelineDagBuilder.serveVertex(sync, 0);
            if (mode == io.tapstate.core.model.WriteMode.UPSERT) {
                assertThat(plan.shape().sinkTargetsOf(vertex)).isEqualTo(Map.of(
                        "left.orders", new SinkTarget("orders", expected),
                        "right.orders", new SinkTarget("orders", expected)));
            } else {
                assertThat(plan.shape().isNative(vertex)).isFalse();
                assertThat(target.indexes()).noneMatch(TargetIndex::unique);
                assertThat(target.fields()).noneMatch(TargetField::primaryKey);
            }
        }
    }

    @Test
    void qualified_sync_renames_keep_same_table_sources_in_distinct_targets() {
        for (List<String> sourceIds : List.of(List.of("left", "right"), List.of("right", "left"))) {
            InMemoryStorePort store = new InMemoryStorePort();
            for (String sourceId : sourceIds) {
                store.artifacts().save(new SourceResource(sourceId, null, "mysql", Map.of("host", "h"),
                        SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
                store.schemas().save(discovered(sourceId, "mysql", new SourceTable("orders",
                        List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
            }
            store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "u"),
                    null, null, null, null));
            SyncElement sync = new SyncElement("sync_1", "dest", null,
                    new RenameSpec(Map.of("left.orders", "left_orders", "right.orders", "right_orders"),
                            null, null, null), null);
            store.artifacts().save(new PipelineResource("p", null,
                    sourceIds.stream().<SourceRef>map(SourceRef::bare).toList(),
                    List.of(Step.inline("merged", FromClause.list(
                                    FromRef.literal("left.orders"), FromRef.literal("right.orders")),
                            new TransformBody.Union(), null)), null,
                    new ServeBlock.Inline(null, FromRef.literal("merged"), List.of(sync), null, null),
                    null, null));
            OpenRingGenerations.forSources(store, "left", "right");
            Map<String, TargetTable> bound = new LinkedHashMap<>();

            DagSource.PlannedDag planned = new StoreBackedDagSource(store, capturingMapBinder(bound))
                    .plannedDagFor("p", null);

            assertThat(planned.shape().sinkTargetsOf(PipelineDagBuilder.serveVertex(sync, 0)))
                    .as("source order: %s", sourceIds)
                    .isEqualTo(Map.of("left.orders", new SinkTarget("left_orders", List.of("id")),
                            "right.orders", new SinkTarget("right_orders", List.of("id"))));
            assertThat(bound).containsOnlyKeys("left.orders", "right.orders");
            assertThat(bound.get("left.orders").name()).isEqualTo("left_orders");
            assertThat(bound.get("right.orders").name()).isEqualTo("right_orders");
            PipelineResource pipeline = (PipelineResource) store.artifacts().get("p").orElseThrow();
            assertThat(new StoreBackedPipelineWriteTargets(store).of(pipeline))
                    .extracting(io.tapstate.control.core.PipelineWriteTargets.WriteTarget::table)
                    .containsExactlyInAnyOrder("left_orders", "right_orders");
        }
    }

    @Test
    void a_legacy_qualified_rename_cannot_choose_between_two_sources_of_the_same_table() {
        InMemoryStorePort store = new InMemoryStorePort();
        for (String sourceId : List.of("mysql_a", "mysql_b")) {
            store.artifacts().save(new SourceResource(sourceId, null, "mysql", Map.of("host", "h"),
                    SourceMode.CDC, List.of(TableRef.literal("AA_0716")), null, null));
        }
        store.artifacts().save(new SourceResource("mongo", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(new PipelineResource("ambiguous", null,
                List.of(SourceRef.bare("mysql_a"), SourceRef.bare("mysql_b")), null, null,
                new ServeBlock.Inline("target", FromRef.literal("AA_0716"),
                        List.of(new SyncElement("mongo_k2", "mongo", null,
                                new RenameSpec(Map.of("mysql_a.AA_0716", "k2"), null, null, null), null)),
                        null, null), null, null));

        assertThatThrownBy(() -> new StoreBackedDagSource(store).dagFor("ambiguous"))
                .isInstanceOf(io.tapstate.core.common.TapstateException.class)
                .hasMessageContaining("TS0360009");
    }

    @Test
    void renames_with_the_table_of_the_source_the_serve_block_reads() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("address_src"));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound).containsEntry("PlayerAddress", new TargetTable(
                "player_address", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void binds_the_model_of_the_source_the_serve_block_reads_not_the_first_discovered_one() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("address_src"));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders", List.of(new SourceField("total", "DECIMAL")), List.of("total"), List.of())));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound).containsEntry("PlayerAddress", new TargetTable(
                "player_address", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void renames_with_the_table_a_serve_block_reaches_through_a_transform_chain() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("keep_recent"),
                Step.inline("keep_recent", FromClause.list(FromRef.literal("address_src")),
                        new TransformBody.Filter("true"), null));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound).containsEntry("PlayerAddress", new TargetTable(
                "player_address", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void renames_with_the_table_a_serve_block_names_directly() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("PlayerAddress"));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound).containsEntry("PlayerAddress", new TargetTable(
                "player_address", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void binds_the_qualified_table_of_a_non_first_source() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("address_src.PlayerAddress"));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT")), List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound).containsEntry("PlayerAddress", new TargetTable(
                "player_address", List.of(new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void binds_target_models_for_all_sources_when_a_step_merges_several_upstreams() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("merged"),
                Step.inline("merged", FromClause.list(FromRef.literal("orders"), FromRef.literal("PlayerAddress")),
                        new TransformBody.Union(), null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders", List.of(new SourceField("id", "INT"), new SourceField("total", "DECIMAL")),
                List.of("id"), List.of())));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable(
                "PlayerAddress", List.of(new SourceField("id", "INT"), new SourceField("street", "VARCHAR")),
                List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound)
                .containsEntry("orders", new TargetTable("orders", List.of(
                        new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                        new TargetField("total", "DECIMAL", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))))
                .containsEntry("PlayerAddress", new TargetTable("player_address", List.of(
                        new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN),
                        new TargetField("street", "VARCHAR", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void each_serve_input_contributes_its_own_transformed_table_model() {
        InMemoryStorePort store = seededMultiSourcePipeline(FromRef.literal("orders_src"));
        store.artifacts().save(new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true), SourceRef.spec("address_src", true)),
                List.of(Step.inline("address_projection", FromClause.list(FromRef.literal("address_src")),
                        new TransformBody.MapProjection(Map.of("street", io.tapstate.core.model.FieldRule.drop())),
                        null)), null,
                new ServeBlock.Inline(null,
                        FromClause.list(FromRef.literal("orders_src"), FromRef.literal("address_projection")),
                        List.of(new SyncElement("sync_1", "orders_dest", null,
                                new RenameSpec(Map.of("PlayerAddress", "player_address"), null, null, null), null)),
                        null, null), null, null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"), List.of())));
        store.schemas().save(discovered("address_src", "mysql", new SourceTable("PlayerAddress",
                List.of(new SourceField("id", "INT"), new SourceField("street", "VARCHAR"),
                        new SourceField("city", "VARCHAR")), List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        assertThat(bound).containsOnlyKeys("orders", "PlayerAddress")
                .containsEntry("orders", new TargetTable("orders", List.of(
                        new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN), new TargetField("amount", "DECIMAL", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))))
                .containsEntry("PlayerAddress", new TargetTable("player_address", List.of(
                        new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN), new TargetField("city", "VARCHAR", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    @Test
    void serve_inputs_from_different_forks_of_one_table_combine_their_projected_columns() {
        InMemoryStorePort store = seededPipeline();
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("amounts", FromClause.list(FromRef.literal("orders_src")),
                                new TransformBody.MapProjection(Map.of(
                                        "region", io.tapstate.core.model.FieldRule.drop(),
                                        "obsolete", io.tapstate.core.model.FieldRule.drop())), null),
                        Step.inline("regions", FromClause.list(FromRef.literal("orders_src")),
                                new TransformBody.MapProjection(Map.of(
                                        "amount", io.tapstate.core.model.FieldRule.drop(),
                                        "obsolete", io.tapstate.core.model.FieldRule.drop())), null)),
                null, new ServeBlock.Inline(null,
                        FromClause.list(FromRef.literal("amounts"), FromRef.literal("regions")),
                        List.of(new SyncElement("sync_1", "orders_dest", null, null, null)), null, null),
                null, null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable("orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL"),
                        new SourceField("region", "VARCHAR"), new SourceField("obsolete", "VARCHAR")),
                List.of("id"), List.of())));
        Map<String, TargetTable> bound = new LinkedHashMap<>();

        new StoreBackedDagSource(store, capturingMapBinder(bound)).dagFor("p");

        // The second fork contributes region, while neither fork carries obsolete. Keeping only the
        // first reference or restoring the wholesale physical model gives a different target shape.
        assertThat(bound).containsOnlyKeys("orders").containsEntry("orders", new TargetTable("orders", List.of(
                new TargetField("id", "INT", true, io.tapstate.core.common.TapstateType.UNKNOWN), new TargetField("amount", "DECIMAL", false, io.tapstate.core.common.TapstateType.UNKNOWN),
                new TargetField("region", "VARCHAR", false, io.tapstate.core.common.TapstateType.UNKNOWN)), List.of(new io.tapstate.spi.sink.TargetIndex(List.of("id"), true))));
    }

    // ---- fixtures ----------------------------------------------------------------------

    /**
     * The topology is the only place that knows which node a sink is, so the binder is where that has to
     * be handed over. A sink whose node never arrived opens its connector scoped to nothing and writes
     * every row correctly, so nothing about the data says the identity went missing.
     */
    @Test
    void the_node_a_sync_element_is_names_the_pipeline_and_the_element() {
        InMemoryStorePort store = seededPipeline();
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"),
                List.of())));
        List<PipelineNode> bound = new ArrayList<>();

        new StoreBackedDagSource(store, nodeCapturingBinder(bound)).dagFor("p");

        assertThat(bound).containsExactly(new PipelineNode("p", "sync_1"));
    }

    /**
     * An element that declares no id of its own is named by the source it writes to. Left unnamed it
     * would have no node at all, and a sync element without an id is the ordinary shape — the id is only
     * required when a query backend refers to it.
     */
    @Test
    void a_sync_element_with_no_id_is_named_by_the_source_it_writes_to() {
        InMemoryStorePort store = seededPipeline(new SyncElement(null, "orders_dest", null, null, null));
        store.schemas().save(discovered("orders_src", "mysql", new SourceTable(
                "orders",
                List.of(new SourceField("id", "INT"), new SourceField("amount", "DECIMAL")),
                List.of("id"),
                List.of())));
        List<PipelineNode> bound = new ArrayList<>();

        new StoreBackedDagSource(store, nodeCapturingBinder(bound)).dagFor("p");

        assertThat(bound).containsExactly(new PipelineNode("p", "orders_dest"));
    }

    /** A view's sink is a node too, named by the view — the same seam, reached by the other binding. */
    @Test
    void the_node_a_view_sink_is_names_the_pipeline_and_the_view() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null,
                "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "order_id", null),
                null, null, null));
        List<PipelineNode> bound = new ArrayList<>();

        new StoreBackedDagSource(store, nodeCapturingBinder(bound)).dagFor("p");

        assertThat(bound).containsExactly(new PipelineNode("p", "order_state"));
    }

    private static StoreBackedDagSource.SinkWriterBinder nodeCapturingBinder(List<PipelineNode> bound) {
        return (connectorId, settings, writeMode, ddl, target, node) -> {
            bound.add(node);
            return (SupplierEx<SinkWriter>) () -> null;
        };
    }

    /** The single-source pipeline above with one projection step between the source and the sink. */
    private static InMemoryStorePort seededProjectingPipeline(
            Map<String, io.tapstate.core.model.FieldRule> rules) {
        return seededProjectingPipeline(rules, null);
    }

    private static InMemoryStorePort seededProjectingPipeline(
            Map<String, io.tapstate.core.model.FieldRule> rules,
            io.tapstate.core.model.WriteMode writeMode) {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("project", FromClause.list(FromRef.literal("orders_src")),
                        new TransformBody.MapProjection(new LinkedHashMap<>(rules)), null)),
                null,
                new ServeBlock.Inline(null, FromRef.literal("project"),
                        List.of(new SyncElement("sync_1", "orders_dest", writeMode, null, null)),
                        null, null),
                null, null));
        OpenRingGenerations.forSources(store, "orders_src");
        return store;
    }

    /** The same one-source, one-sink pipeline with an expansion between them. */
    private static InMemoryStorePort seededExpandingPipeline() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null,
                List.of(SourceRef.spec("orders_src", true)),
                List.of(Step.inline("explode", FromClause.list(FromRef.literal("orders_src")),
                        new TransformBody.Unwind("items", "item_no", null, null, null), null)),
                null,
                new ServeBlock.Inline(null, FromRef.literal("explode"),
                        List.of(new SyncElement("sync_1", "orders_dest", null, null, null)), null, null),
                null, null));
        OpenRingGenerations.forSources(store, "orders_src");
        return store;
    }

    private static InMemoryStorePort seededPipeline() {
        return seededPipeline(new SyncElement("sync_1", "orders_dest", null, null, null));
    }

    private static InMemoryStorePort seededPipeline(SyncElement... syncElements) {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true)), null, null,
                new ServeBlock.Inline(null, FromRef.literal("orders_src"),
                        List.of(syncElements), null, null),
                null, null));
        OpenRingGenerations.forSources(store, "orders_src");
        return store;
    }

    /** A pipeline writing only a view over one literal table, its source never discovered. */
    private static InMemoryStorePort seededViewPipeline() {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource(ViewTargetResolver.STATE_STORE_SOURCE_ID, null,
                "mongodb", Map.of("uri", "u"), null, null, null, null));
        store.artifacts().save(new PipelineResource("p", null, List.of(SourceRef.bare("orders_src")), null,
                new ViewBlock.Inline("order_state", FromRef.literal("orders_src"), "id", null),
                null, null, null));
        return store;
    }

    /**
     * A two-source pipeline whose sink renames {@code PlayerAddress}. Both selected source tables are bound,
     * while only {@code address_src} carries the renamed table.
     */
    private static InMemoryStorePort seededMultiSourcePipeline(FromRef serveFrom, Step... transforms) {
        InMemoryStorePort store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("orders_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("orders")), null, null));
        store.artifacts().save(new SourceResource("address_src", null, "mysql", Map.of("host", "h"),
                SourceMode.CDC, List.of(TableRef.literal("PlayerAddress")), null, null));
        store.artifacts().save(new SourceResource("orders_dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));
        store.artifacts().save(pipelineOf(serveFrom, transforms));
        return store;
    }

    /** That pipeline on its own: two sources, and one sink renaming {@code PlayerAddress}. */
    private static PipelineResource pipelineOf(FromRef serveFrom, Step... transforms) {
        return new PipelineResource("p", null, List.of(SourceRef.spec("orders_src", true), SourceRef.spec("address_src", true)),
                transforms.length == 0 ? null : List.of(transforms), null,
                new ServeBlock.Inline(null, serveFrom, List.of(new SyncElement(
                        "sync_1", "orders_dest", null,
                        new RenameSpec(Map.of("PlayerAddress", "player_address"), null, null, null), null)),
                        null, null),
                null, null);
    }

    /** A binder that records the target it is handed and returns a sink supplier the build never opens. */
    /**
     * Captures the whole target map rather than a single model. The sink looks a target up by the table a
     * row came from, so which keys the map carries is the load-bearing part - a map holding the right model
     * under the wrong key is indistinguishable from a correct one until rows actually move.
     */
    private static StoreBackedDagSource.SinkWriterBinder mapCapturingBinder(
            List<Map<String, TargetTable>> bound) {
        return new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public SupplierEx<SinkWriter> bind(String connectorId, Map<String, Object> settings,
                    io.tapstate.spi.sink.WriteMode writeMode, io.tapstate.spi.sink.DdlPolicy ddl,
                    TargetTable target, PipelineNode node) {
                bound.add(target == null ? Map.of() : Map.of(target.name(), target));
                return (SupplierEx<SinkWriter>) () -> null;
            }

            @Override
            public SupplierEx<SinkWriter> bind(String connectorId, Map<String, Object> settings,
                    io.tapstate.spi.sink.WriteMode writeMode, io.tapstate.spi.sink.DdlPolicy ddl,
                    Map<String, TargetTable> targets, PipelineNode node) {
                bound.add(targets);
                return (SupplierEx<SinkWriter>) () -> null;
            }
        };
    }

    private static StoreBackedDagSource.SinkWriterBinder capturingBinder(List<TargetTable> bound) {
        return (connectorId, settings, writeMode, ddl, target, node) -> {
            bound.add(target);
            return (SupplierEx<SinkWriter>) () -> null;
        };
    }

    private static StoreBackedDagSource.SinkWriterBinder capturingMapBinder(Map<String, TargetTable> bound) {
        return new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public SupplierEx<SinkWriter> bind(
                    String connectorId, Map<String, Object> settings, io.tapstate.spi.sink.WriteMode writeMode,
                    io.tapstate.spi.sink.DdlPolicy ddl, TargetTable target, PipelineNode node) {
                if (target != null) {
                    bound.put(target.name(), target);
                }
                return (SupplierEx<SinkWriter>) () -> null;
            }

            @Override
            public SupplierEx<SinkWriter> bind(
                    String connectorId, Map<String, Object> settings, io.tapstate.spi.sink.WriteMode writeMode,
                    io.tapstate.spi.sink.DdlPolicy ddl, Map<String, TargetTable> targets, PipelineNode node) {
                bound.putAll(targets);
                return (SupplierEx<SinkWriter>) () -> null;
            }
        };
    }

    @Test
    void validateMatchFieldsFallbackIgnoresKeylessEmbeddedChildrenJoinDimensionsAndAggregateInputs() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("hpi", null, "postgres", Map.of("host", "h"),
                SourceMode.CDC, List.of(
                        TableRef.literal("cpi_case"),
                        TableRef.literal("discharge_information"),
                        TableRef.literal("audit_log")), null, null));
        store.artifacts().save(new SourceResource("atlas_dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null));

        var caseTable = new SourceTable("cpi_case", List.of(
                new SourceField("hospital_code", "varchar", TapstateType.STRING),
                new SourceField("case_no", "varchar", TapstateType.STRING)),
                List.of("hospital_code", "case_no"), List.of());
        var dischargeTable = new SourceTable("discharge_information", List.of(
                new SourceField("hospital_code", "varchar", TapstateType.STRING),
                new SourceField("case_no", "varchar", TapstateType.STRING),
                new SourceField("specialty", "varchar", TapstateType.STRING)),
                List.of(), List.of());
        var auditTable = new SourceTable("audit_log", List.of(
                new SourceField("code", "varchar", TapstateType.STRING)),
                List.of(), List.of());

        var model = new DiscoveredSourceModel("hpi", "postgres", 0L,
                new SourceModel(List.of(caseTable, dischargeTable, auditTable)));
        store.schemas().save(model);
        var definitions = new LinkedHashMap<String, io.tapstate.core.model.Resource>();
        store.artifacts().list().forEach(r -> definitions.put(r.id(), r));
        var capture = new io.tapstate.control.core.SchemaDerivation.PublishedInputs(
                definitions, Map.of("hpi", java.util.Optional.of(model)), java.util.Optional.empty());
        var dagSource = new StoreBackedDagSource(store);

        // Filter precedes nest so startsWithNest is false; cpi_case falls back to implicit key
        // while audit_log carries explicit match_fields_by_table.
        var nestWithKeylessChild = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: filtered_nest
                source: [{id: hpi, srs: true}]
                transforms:
                  - id: active_cases
                    type: filter
                    from: hpi.cpi_case
                    expr: "after.hospital_code != ''"
                  - id: case_nest
                    type: nest
                    from:
                      root: active_cases
                      child: hpi.discharge_information
                    root:
                      from: root
                      embed:
                        - from: child
                          on: { hospital_code: hospital_code, case_no: case_no }
                          as: object
                          path: discharge_information
                serve:
                  from: [case_nest, hpi.audit_log]
                  sync:
                    - id: sync_atlas
                      source: atlas_dest
                      match_fields_by_table:
                        audit_log: [code]
                """);
        assertThatCode(() -> dagSource.validateMatchFields(nestWithKeylessChild, capture))
                .doesNotThrowAnyException();

        var joinWithKeylessDimension = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: joined_cases
                source: [{id: hpi, srs: true}]
                transforms:
                  - id: case_join
                    type: join
                    from:
                      c: hpi.cpi_case
                      d: hpi.discharge_information
                    engine: builtin
                    sql: |
                      SELECT c.hospital_code, c.case_no, d.specialty
                      FROM c LEFT JOIN d
                        ON c.hospital_code = d.hospital_code AND c.case_no = d.case_no
                serve:
                  from: [case_join, hpi.audit_log]
                  sync:
                    - id: sync_atlas
                      source: atlas_dest
                      match_fields_by_table:
                        audit_log: [code]
                """);
        assertThatCode(() -> dagSource.validateMatchFields(joinWithKeylessDimension, capture))
                .doesNotThrowAnyException();

        var aggregateOverKeylessInput = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: aggregated_discharges
                source: [{id: hpi, srs: true}]
                transforms:
                  - id: by_hospital
                    type: aggregate
                    from: hpi.discharge_information
                    key: [hospital_code, case_no, specialty]
                    groupBy:
                      hospital_code: $hospital_code
                    fields:
                      total: { count: true }
                serve:
                  from: [by_hospital, hpi.audit_log]
                  sync:
                    - id: sync_atlas
                      source: atlas_dest
                      match_fields_by_table:
                        audit_log: [code]
                """);
        assertThatCode(() -> dagSource.validateMatchFields(aggregateOverKeylessInput, capture))
                .doesNotThrowAnyException();

        // A keyless root without root.key is still refused with UPSERT_NEEDS_KEY.
        var keylessRootModel = new DiscoveredSourceModel("hpi", "postgres", 0L, new SourceModel(List.of(
                new SourceTable("cpi_case", caseTable.fields(), List.of(), List.of()),
                new SourceTable("discharge_information", dischargeTable.fields(),
                        List.of("hospital_code", "case_no"), List.of()),
                auditTable)));
        var keylessRootCapture = new io.tapstate.control.core.SchemaDerivation.PublishedInputs(
                definitions, Map.of("hpi", java.util.Optional.of(keylessRootModel)), java.util.Optional.empty());
        assertThatThrownBy(() -> dagSource.validateMatchFields(nestWithKeylessChild, keylessRootCapture))
                .isInstanceOfSatisfying(DslException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.UPSERT_NEEDS_KEY);
                    assertThat(failure.args()).containsEntry("table", "cpi_case").containsEntry("source", "hpi");
                });
    }

    @Test
    void joinAliasHandlingAgreesAcrossWriteKeyValidationMatchFallbackAndCompileJoin() {
        var store = new InMemoryStorePort();
        var sourceResource = new SourceResource("hpi", null, "postgres", Map.of("host", "h"),
                SourceMode.CDC, List.of(
                        TableRef.literal("cpi_case"),
                        TableRef.literal("discharge_information"),
                        TableRef.literal("audit_log")), null, null);
        var targetResource = new SourceResource("atlas_dest", null, "mongodb", Map.of("uri", "u"),
                null, null, null, null);
        store.artifacts().save(sourceResource);
        store.artifacts().save(targetResource);

        var caseTable = new SourceTable("cpi_case", List.of(
                new SourceField("hospital_code", "varchar", TapstateType.STRING),
                new SourceField("case_no", "varchar", TapstateType.STRING)),
                List.of("hospital_code", "case_no"), List.of());
        var dischargeTable = new SourceTable("discharge_information", List.of(
                new SourceField("hospital_code", "varchar", TapstateType.STRING),
                new SourceField("case_no", "varchar", TapstateType.STRING),
                new SourceField("specialty", "varchar", TapstateType.STRING)),
                List.of(), List.of());
        var auditTable = new SourceTable("audit_log", List.of(
                new SourceField("code", "varchar", TapstateType.STRING)),
                List.of(), List.of());
        var model = new DiscoveredSourceModel("hpi", "postgres", 0L,
                new SourceModel(List.of(caseTable, dischargeTable, auditTable)));
        store.schemas().save(model);
        OpenRingGenerations.forSources(store, "hpi");

        Map<String, List<io.tapstate.core.dsl.DiscoveredTable>> discoveredTables = Map.of("hpi", List.of(
                new io.tapstate.core.dsl.DiscoveredTable("cpi_case",
                        Map.of("hospital_code", TapstateType.STRING, "case_no", TapstateType.STRING),
                        List.of("hospital_code", "case_no"), null),
                new io.tapstate.core.dsl.DiscoveredTable("discharge_information",
                        Map.of("hospital_code", TapstateType.STRING, "case_no", TapstateType.STRING,
                                "specialty", TapstateType.STRING),
                        List.of(), null),
                new io.tapstate.core.dsl.DiscoveredTable("audit_log",
                        Map.of("code", TapstateType.STRING), List.of(), null)));

        var dagSource = new StoreBackedDagSource(store, capturingBinder(new ArrayList<>()));

        // Valid SQL spellings naming the declared DSL aliases pass WriteKeyRules, validateMatchFields,
        // compileJoin, and full DAG compilation.
        Map<String, String> validJoins = new LinkedHashMap<>();
        validJoins.put("join_bare_aliases", """
                SELECT c.hospital_code, c.case_no, d.specialty
                FROM c LEFT JOIN d
                  ON c.hospital_code = d.hospital_code AND c.case_no = d.case_no
                """);
        validJoins.put("join_aliased_tables", """
                SELECT c.hospital_code, c.case_no, d.specialty
                FROM cpi_case AS c LEFT JOIN discharge_information AS d
                  ON c.hospital_code = d.hospital_code AND c.case_no = d.case_no
                """);
        validJoins.put("join_right_swap", """
                SELECT c.hospital_code, c.case_no, d.specialty
                FROM d RIGHT JOIN c
                  ON d.hospital_code = c.hospital_code AND d.case_no = c.case_no
                """);
        for (var entry : validJoins.entrySet()) {
            PipelineResource pipeline = joinCasePipeline(entry.getKey(), entry.getValue(), false);
            PipelineResource matchPipeline = joinCasePipeline(entry.getKey() + "_match", entry.getValue(), true);
            store.artifacts().save(pipeline);
            var definitions = new LinkedHashMap<String, io.tapstate.core.model.Resource>();
            definitions.put(sourceResource.id(), sourceResource);
            definitions.put(targetResource.id(), targetResource);
            definitions.put(matchPipeline.id(), matchPipeline);
            var capture = new io.tapstate.control.core.SchemaDerivation.PublishedInputs(
                    definitions, Map.of("hpi", java.util.Optional.of(model)), java.util.Optional.empty());

            assertThatCode(() -> io.tapstate.core.dsl.WriteKeyRules.validate(
                    List.of(sourceResource, targetResource, pipeline), discoveredTables))
                    .doesNotThrowAnyException();
            assertThatCode(() -> dagSource.validateMatchFields(matchPipeline, capture))
                    .doesNotThrowAnyException();
            StoreBackedDagSource.CompiledJoin compiled = dagSource.compiledJoinsOf(pipeline.id()).get("case_join");
            assertThat(compiled.factTable()).isEqualTo("cpi_case");
            assertThat(compiled.factKeyColumns()).containsExactly("hospital_code", "case_no");
            assertThat(compiled.dimensionRowKeyColumns()).isEmpty();
            assertThatCode(() -> dagSource.dagFor(pipeline.id())).doesNotThrowAnyException();
        }

        // Undeclared SQL aliases are neither newly admitted by WriteKeyRules / validateMatchFields
        // nor accepted by compileJoin / dagFor.
        Map<String, List<String>> invalidJoins = new LinkedHashMap<>();
        invalidJoins.put("join_realiased_both", List.of("cs", """
                SELECT cs.hospital_code, cs.case_no, ds.specialty
                FROM c AS cs LEFT JOIN d AS ds
                  ON cs.hospital_code = ds.hospital_code AND cs.case_no = ds.case_no
                """));
        invalidJoins.put("join_realiased_dim", List.of("ds", """
                SELECT c.hospital_code, c.case_no, ds.specialty
                FROM c LEFT JOIN d AS ds
                  ON c.hospital_code = ds.hospital_code AND c.case_no = ds.case_no
                """));
        invalidJoins.put("join_uppercase_aliases", List.of("C", """
                SELECT C.hospital_code, C.case_no, D.specialty
                FROM C LEFT JOIN D
                  ON C.hospital_code = D.hospital_code AND C.case_no = D.case_no
                """));
        for (var entry : invalidJoins.entrySet()) {
            String expectedUndeclared = entry.getValue().get(0);
            String sql = entry.getValue().get(1);
            PipelineResource pipeline = joinCasePipeline(entry.getKey(), sql, false);
            PipelineResource matchPipeline = joinCasePipeline(entry.getKey() + "_match", sql, true);
            store.artifacts().save(pipeline);
            var definitions = new LinkedHashMap<String, io.tapstate.core.model.Resource>();
            definitions.put(sourceResource.id(), sourceResource);
            definitions.put(targetResource.id(), targetResource);
            definitions.put(matchPipeline.id(), matchPipeline);
            var capture = new io.tapstate.control.core.SchemaDerivation.PublishedInputs(
                    definitions, Map.of("hpi", java.util.Optional.of(model)), java.util.Optional.empty());

            assertThatThrownBy(() -> io.tapstate.core.dsl.WriteKeyRules.validate(
                    List.of(sourceResource, targetResource, pipeline), discoveredTables))
                    .isInstanceOfSatisfying(DslException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.UPSERT_NEEDS_KEY);
                        assertThat(failure.args()).containsEntry("table", "discharge_information");
                    });
            assertThatThrownBy(() -> dagSource.validateMatchFields(matchPipeline, capture))
                    .isInstanceOfSatisfying(DslException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.ILLEGAL_VALUE);
                        assertThat(failure.args()).containsEntry("value", ActuationError.JOIN_SOURCE_NOT_DECLARED.code());
                    });
            assertThatThrownBy(() -> dagSource.compiledJoinsOf(pipeline.id()))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ActuationError.JOIN_SOURCE_NOT_DECLARED);
                        assertThat(failure.args()).containsEntry("step", "case_join")
                                .containsEntry("name", expectedUndeclared);
                    });
            assertThatThrownBy(() -> dagSource.dagFor(pipeline.id()))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(ActuationError.JOIN_SOURCE_NOT_DECLARED);
                        assertThat(failure.args()).containsEntry("step", "case_join")
                                .containsEntry("name", expectedUndeclared);
                    });
        }
    }

    private static PipelineResource joinCasePipeline(String id, String sql, boolean withAuditMatchFallback) {
        String serveBlock = withAuditMatchFallback
                ? """
                  from: [case_join, hpi.audit_log]
                  sync:
                    - id: sync_atlas
                      source: atlas_dest
                      match_fields_by_table:
                        audit_log: [code]
                """
                : """
                  from: case_join
                  sync:
                    - id: sync_atlas
                      source: atlas_dest
                      write_mode: upsert
                """;
        return (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: [{id: hpi, srs: true}]
                transforms:
                  - id: case_join
                    type: join
                    from:
                      c: hpi.cpi_case
                      d: hpi.discharge_information
                    engine: builtin
                    sql: |
                %s
                serve:
                %s
                """.formatted(id, sql.indent(6), serveBlock));
    }

    private static DiscoveredSourceModel discovered(String connectionId, String connectorId, SourceTable table) {
        return new DiscoveredSourceModel(connectionId, connectorId, 0L, new SourceModel(List.of(table)));
    }
}
