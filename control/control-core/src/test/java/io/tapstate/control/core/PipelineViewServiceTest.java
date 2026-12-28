package io.tapstate.control.core;

import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.RenameCase;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.spi.store.DataBrowserTableInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import java.util.stream.Stream;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.FromRef;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.RenameCase;
import io.tapstate.core.model.RenameSpec;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.model.ServeResource;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.SyncElement;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.ArtifactBatchWrite;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.DataBrowserTableInfo;
import io.tapstate.spi.store.PipelineLayout;
import io.tapstate.spi.store.PipelineLayoutStore;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.StoredArtifactRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PipelineViewServiceTest {

    @Test
    void anUnexpandedBindingIsNeverRenamedAsAPhysicalTable() {
        for (boolean filtered : List.of(false, true)) {
            for (String declaration : List.of("", "tables: ['/old_.*/']")) {
                var store = new ReadOnlyArtifactStore();
                var parser = new io.tapstate.core.dsl.DslParser();
                store.seed(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mysql\nmode: cdc\n" + declaration));
                store.seed(parser.parse("""
                        version: tapstate/v1
                        kind: pipeline
                        id: p
                        source: src
                        %s
                        serve:
                          from: %s
                          sync:
                            - source: target
                              rename: {prefix: live_, suffix: _v1, case: upper, replace: {from: old_, to: ''}}
                        """.formatted(filtered ? "transforms: [{id: kept, type: filter, from: src, expr: 'after.id > 0'}]" : "",
                                filtered ? "kept" : "src")));
                var view = new PipelineViewService(new ArtifactQueryService(store), new PipelineRepresentation()).get("p");
                var target = view.dag().nodes().stream().filter(node -> node.type().equals("target")).findFirst().orElseThrow();
                assertThat(target.label()).isEqualTo("src");
                assertThat(target.id()).isEqualTo("target:target:src");
                assertThat(view.dag().edges()).anySatisfy(edge -> assertThat(edge.target()).isEqualTo(target.id()));
            }
        }
    }

    @Test
    void sourceDeclarationOrderKeepsTargetIdentityAndEdgesStableForWholeBindings() {
        for (boolean filtered : List.of(false, true)) {
            for (var names : List.of(List.of("old_orders", "old_items"), List.of("old_items", "old_orders"))) {
                var store = new ReadOnlyArtifactStore();
                var parser = new io.tapstate.core.dsl.DslParser();
                store.seed(new SourceResource("inventory", null, "mysql", Map.of(), io.tapstate.core.model.SourceMode.CDC,
                        names.stream().map(TableRef::literal).map(TableRef.class::cast).toList(), null, null));
                var filter = io.tapstate.core.model.Step.inline("kept", io.tapstate.core.model.FromClause.list(FromRef.literal("src")),
                        new io.tapstate.core.model.TransformBody.Filter("after.id > 0"), null);
                var rename = new RenameSpec(Map.of("old_items", "custom_lines"), RenameCase.UPPER,
                        "live_", "_v1", new RenameSpec.Replacement("old_", ""));
                store.seed(new PipelineResource("p", null, List.of(SourceRef.of("inventory", null, Map.of(), "src")),
                        filtered ? List.of(filter) : List.of(), null, new ServeBlock.Inline("serve",
                                FromRef.literal(filtered ? "kept" : "src"), List.of(new SyncElement("sink", "target", null, rename, null)),
                                null, null), null, null));
                var service = new PipelineViewService(new ArtifactQueryService(store), new PipelineRepresentation());
                var expected = names.stream().map(name -> name.equals("old_orders") ? "live_ORDERS_v1" : "custom_lines").toList();
                for (int read = 0; read < 2; read++) {
                    var view = service.get("p");
                    var target = view.dag().nodes().stream().filter(node -> node.type().equals("target")).findFirst().orElseThrow();
                    String id = "target:target:" + expected.getFirst();
                    assertThat(target.tableRefs()).containsExactlyElementsOf(expected);
                    assertThat(target.id()).isEqualTo(id);
                    assertThat(target.label()).isEqualTo(expected.getFirst());
                    assertThat(view.dag().edges()).filteredOn(edge -> edge.target().startsWith("target:"))
                            .singleElement().satisfies(edge -> {
                                assertThat(edge.target()).isEqualTo(id);
                                assertThat(edge.source()).isEqualTo(filtered ? "transform:kept" : "source:src:src");
                                assertThat(edge.id()).contains(id);
                            });
                }
            }
        }
    }

    @Test
    void pipelineViewReservesUnselectedDottedPhysicalNames() {
        var store = new ReadOnlyArtifactStore();
        var parser = new io.tapstate.core.dsl.DslParser();
        store.seed(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mysql
                mode: cdc
                tables: [orders, src.orders, archive]
                """));
        store.seed(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: src
                serve:
                  from: [orders, archive]
                  sync: [{id: sink, source: target, rename: {map: {src.orders: archive}}}]
                """));
        var service = new PipelineViewService(new ArtifactQueryService(store), new PipelineRepresentation());
        assertThat(service.get("p").dag().nodes()).filteredOn(node -> "target".equals(node.type()))
                .singleElement().satisfies(node -> assertThat(node.tableRefs()).containsExactly("orders", "archive"));
    }

    @Test
    void bareSelectionsKeepTheirUniqueSourceForQualifiedExceptions() {
        var store = new ReadOnlyArtifactStore();
        var parser = new io.tapstate.core.dsl.DslParser();
        for (String[] source : List.of(new String[]{"east", "old_orders"}, new String[]{"west", "old_items"}))
            store.seed(parser.parse("version: tapstate/v1\nkind: source\nid: " + source[0]
                    + "\nconnector: mysql\nmode: cdc\ntables: [" + source[1] + "]\n"));
        store.seed(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [east, west]
                serve:
                  from: [old_orders, old_items]
                  sync:
                    - id: sink
                      source: target
                      rename:
                        map: {east.old_orders: archive}
                        replace: {from: old_, to: ''}
                """));
        var service = new PipelineViewService(new ArtifactQueryService(store), new PipelineRepresentation());
        assertThat(service.get("p").dag().nodes()).filteredOn(node -> "target".equals(node.type()))
                .singleElement().satisfies(node -> assertThat(node.tableRefs()).containsExactly("archive", "items"));
    }

    @Test
    void viewCatalogReportsTheSyncRenamedCollection() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        var parser = new io.tapstate.core.dsl.DslParser();
        store.seed(parser.parse("""
                version: tapstate/v1
                kind: source
                id: mysql_source
                connector: mysql
                config: { database: acceptance }
                mode: cdc
                tables: [ ACC_COMPOSITE ]
                """));
        store.seed(parser.parse("""
                version: tapstate/v1
                kind: source
                id: atlas-store
                connector: mongodb
                config: { uri: "mongodb://localhost:27017/tapstate_acc" }
                """));
        store.seed(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: acc_copy_mysql
                source: mysql_source
                serve:
                  from: ACC_COMPOSITE
                  sync:
                    - id: acc_copy_mysql_to_store
                      source: atlas-store
                      rename: { prefix: "mysql_" }
                """));
        ArtifactQueryService artifacts = new ArtifactQueryService(store);
        EmptySchemaStore schemas = new EmptySchemaStore();
        DataBrowserService browser = new DataBrowserService(store, schemas,
                config -> List.of("mysql_ACC_COMPOSITE"),
                (config, collection) -> new io.tapstate.spi.store.DataBrowserTableInfo(null, null, null),
                (config, query) -> { throw new AssertionError("Listing views must not read rows"); },
                (config, request, listener) -> { throw new AssertionError("Listing views must not follow rows"); });
        ViewCatalogService views = new ViewCatalogService(artifacts,
                new PipelineObservationQueryService(artifacts, new InMemoryObservationStore()),
                browser, copyOutputNames(store));

        assertThat(views.list()).singleElement().satisfies(view -> {
            assertThat(view.id()).isEqualTo("acc_copy_mysql:acc_copy_mysql_to_store:ACC_COMPOSITE");
            assertThat(view.kind()).isEqualTo("replica");
            assertThat(view.location().storeId()).isEqualTo("atlas-store");
            assertThat(view.location().database()).isEqualTo("tapstate_acc");
            assertThat(view.location().collection())
                    .as("the view must point to the collection written after the sync rename")
                    .isEqualTo("mysql_ACC_COMPOSITE");
        });
    }

    @Test
    void listsDistinctSourcesAndReusableServeInTypedBatchesWithoutPerRowPointReads() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        var parser = new io.tapstate.core.dsl.DslParser();
        for (int i = 0; i < 4; i++) {
            store.seed(source("src_" + i, "Source " + i, "mysql"));
        }
        store.seed(source("shared_sink", "Shared Sink", "mongodb"));
        store.seed(new ServeResource("reusable_serve", null,
                List.of(new SyncElement("sync_out", "shared_sink", null, null, null)), null, null, null));
        for (int i = 0; i < 4; i++) {
            store.seed(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: pipe_%d
                    source: src_%d
                    serve:
                      use: reusable_serve
                      from: src_%d
                    """.formatted(i, i, i)));
        }
        store.seed(pipeline("pipe_missing", List.of("missing_source")));

        var capturedSources = new java.util.LinkedHashSet<String>();
        PipelineOutputNames outputNames = new PipelineOutputNames() {
            @Override public List<Output> of(PipelineResource pipeline) { return List.of(); }
            @Override public java.util.function.Function<PipelineResource, Result> forArtifactPage(
                    java.util.function.Function<String, Optional<Resource>> lookup,
                    java.util.Set<String> referencedSourceIds) {
                capturedSources.addAll(referencedSourceIds);
                return pipeline -> {
                    for (SourceRef ref : pipeline.sources()) lookup.apply(ref.id());
                    if (pipeline.serve() instanceof ServeBlock.Use use) {
                        var serve = lookup.apply(use.use());
                        assertThat(serve).isPresent();
                    }
                    return new Result(List.of(), List.of());
                };
            }
        };

        PipelineViewService service = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation(), null, outputNames);
        List<PipelineView> listed = service.list(0, 10);

        assertThat(listed).hasSize(5);
        assertThat(store.batchCalls)
                .as("1st hop: input sources + reusable serves; sink-only shared_sink is skipped")
                .isEqualTo(2);
        assertThat(store.getCalls)
                .as("only the missing source falls back to typed and generic point lookups")
                .isEqualTo(2);
        assertThat(capturedSources).containsExactlyInAnyOrder("src_0", "src_1", "src_2", "src_3");
        assertThat(listed.stream().filter(v -> v.id().equals("pipe_missing")).findFirst().orElseThrow()
                .sources().getFirst().resolved()).isFalse();
    }

    @Test
    void artifactPagesPreservePointReadMismatchRejectionForSourceAliases() {
        var store = new ReadOnlyArtifactStore();
        store.seed(source("canonical_src", "Canonical", "mysql"));
        store.seed(source("peer_src", "Peer", "mysql"));
        store.pointAliases.put("legacy_src", "canonical_src");
        store.seed(pipeline("a", List.of("legacy_src")));
        store.seed(pipeline("b", List.of("peer_src")));
        var service = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation(), null, null);

        assertThatThrownBy(() -> service.get("a"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source summaries must match");
        assertThatThrownBy(() -> service.list(0, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source summaries must match");
        assertThatThrownBy(() -> service.list(0, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source summaries must match");
        assertThat(service.list(1, 1).getFirst().sources()).singleElement().satisfies(summary -> {
            assertThat(summary.resolved()).isTrue();
            assertThat(summary.id()).isEqualTo("peer_src");
        });
    }

    @Test
    void defaultBatchSpiMethodsPreserveSingleLookupSemantics() {
        SourceResource first = source("s1", "First", "mysql");
        SourceResource second = source("s2", "Second", "postgres");
        ArtifactStore minimalArtifacts = new ArtifactStore() {
            @Override public ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) { throw new UnsupportedOperationException(); }
            @Override public ArtifactMutation create(Resource artifact) { throw new UnsupportedOperationException(); }
            @Override public ArtifactMutation replace(String id, String expectedContentHash, Resource replacement) { throw new UnsupportedOperationException(); }
            @Override public ArtifactMutation delete(String id, String expectedContentHash) { throw new UnsupportedOperationException(); }
            @Override public void saveAll(List<Resource> artifacts) { throw new UnsupportedOperationException(); }
            @Override public Optional<Resource> get(String id) {
                return "s1".equals(id) ? Optional.of(first) : "s2".equals(id) ? Optional.of(second) : Optional.empty();
            }
            @Override public Optional<String> managedDefaultSourceId() { return Optional.of("s2"); }
            @Override public List<Resource> list() { return List.of(first, second); }
        };
        assertThat(minimalArtifacts.readableInventory("source", java.util.Set.of()).resources()).isEmpty();
        var batch = minimalArtifacts.readableInventory("source", java.util.Set.of("s1", "s2", "absent"));
        assertThat(batch.resources()).extracting(Resource::id).containsExactlyInAnyOrder("s1", "s2");
        assertThat(batch.managedDefaultSourceId()).contains("s2");
        assertThat(minimalArtifacts.readableInventory("source", java.util.Set.of("s1"), false).resources())
                .extracting(Resource::id).containsExactly("s1");

        var model = new io.tapstate.spi.store.DiscoveredSourceModel("s1", "mysql", 1L,
                new io.tapstate.spi.store.SourceModel(List.of()));
        io.tapstate.spi.store.SchemaStore minimalSchemas = new io.tapstate.spi.store.SchemaStore() {
            @Override public void save(io.tapstate.spi.store.DiscoveredSourceModel discovered) { throw new UnsupportedOperationException(); }
            @Override public Optional<io.tapstate.spi.store.DiscoveredSourceModel> get(String connectionId) {
                return "s1".equals(connectionId) ? Optional.of(model) : Optional.empty();
            }
        };
        assertThat(minimalSchemas.getAll(java.util.Set.of())).isEmpty();
        assertThat(minimalSchemas.getAll(java.util.Set.of("s1", "absent")))
                .containsOnly(Map.entry("s1", model));

        PipelineOutputNames minimalNames = pipeline -> List.of();
        assertThat(minimalNames.forArtifactPage(id -> Optional.empty(), java.util.Set.of("s1"))
                .apply(pipeline("p", List.of("s1"))).outputs()).isEmpty();
    }

    @Test
    void listsPipelinesInStableIdOrderAndKeepsDeclaredSourceOrder() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(source("orders", "Orders", "mysql"));
        store.seed(source("customers", "Customers", "postgres"));
        store.seed(pipeline("nightly", List.of("customers", "orders")));
        store.seed(pipeline("daily", List.of("orders", "customers")));
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation());

        List<PipelineView> listed = pipelines.list();

        assertThat(listed).extracting(PipelineView::id).containsExactly("daily", "nightly");
        assertThat(listed.getFirst().sources()).extracting(PipelineSourceSummary::id)
                .containsExactly("orders", "customers");
        assertThat(listed.get(1).sources()).extracting(PipelineSourceSummary::id)
                .containsExactly("customers", "orders");
    }

    @Test
    void findsAPipelineWithCanonicalHashAndResolvedSourceSummaries() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(source("orders", "Orders", "mysql"));
        store.seed(pipeline("daily", List.of("orders")));
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation());

        PipelineView view = pipelines.find("daily").orElseThrow();

        assertThat(view.id()).isEqualTo("daily");
        assertThat(view.contentHash()).hasSize(64);
        assertThat(view.sources()).containsExactly(
                new PipelineSourceSummary(
                        "orders", new Metadata(Map.of("team", "sales"), "Orders"), "mysql"));
    }

    @Test
    void listAttachesAvailableRuntimeStatusAndLeavesUnobservedPipelinesUnavailable() {
        ReadOnlyArtifactStore artifacts = new ReadOnlyArtifactStore();
        artifacts.seed(source("orders", "Orders", "mysql"));
        artifacts.seed(pipeline("running", List.of("orders")));
        artifacts.seed(pipeline("pending", List.of("orders")));
        InMemoryObservationStore observations = new InMemoryObservationStore();
        observations.save(new Observation("running", PipelineState.RUNNING, Map.of(), Map.of(), Map.of()));

        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(artifacts),
                new PipelineRepresentation(),
                new PipelineObservationQueryService(new ArtifactQueryService(artifacts), observations));

        List<PipelineView> listed = pipelines.list();
        assertThat(listed).extracting(PipelineView::id).containsExactly("pending", "running");
        assertThat(listed.get(0).status()).isNull();
        assertThat(listed.get(1).status())
                .isEqualTo(new PipelineStatus("running", PipelineState.RUNNING, null));
    }

    @Test
    void doesNotTreatNonPipelineArtifactsAsPipelineViews() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(source("orders", "Orders", "mysql"));
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation());

        assertThat(pipelines.find("orders")).isEmpty();
    }

    @Test
    void marksMissingOrWrongKindSourceReferencesAsUnresolved() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(pipeline("missing", List.of("absent")));
        store.seed(pipeline("wrong_kind", List.of("not_a_source")));
        store.seed(pipeline("not_a_source", List.of("another_source")));
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation());

        assertThat(pipelines.find("missing").orElseThrow().sources())
                .containsExactly(PipelineSourceSummary.unresolved("absent"));
        assertThat(pipelines.find("wrong_kind").orElseThrow().sources())
                .containsExactly(PipelineSourceSummary.unresolved("not_a_source"));
    }

    @Test
    void listKeepsHealthyPipelinesVisibleWhenAnotherPipelineHasADanglingSource() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(source("orders", "Orders", "mysql"));
        store.seed(pipeline("healthy", List.of("orders")));
        store.seed(pipeline("broken", List.of("missing")));
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation());

        List<PipelineView> listed = pipelines.list();

        assertThat(listed).extracting(PipelineView::id).containsExactly("broken", "healthy");
        assertThat(listed.getFirst().sources()).containsExactly(PipelineSourceSummary.unresolved("missing"));
        assertThat(listed.get(1).sources()).containsExactly(
                new PipelineSourceSummary("orders", new Metadata(Map.of("team", "sales"), "Orders"), "mysql"));
    }

    @Test
    void listKeepsReadablePipelinesAvailableWhenAStoredArtifactIsUnreadable() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(source("orders", "Orders", "mysql"));
        store.seed(pipeline("daily", List.of("orders")));
        store.seedUnreadable("corrupt", "pipeline", "not: [valid");
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(store), new PipelineRepresentation());

        assertThat(pipelines.list()).extracting(PipelineView::id).containsExactly("daily");
    }

    @Test
    void editorLayoutDoesNotReadRuntimeObservations() {
        var artifacts = new ReadOnlyArtifactStore();
        artifacts.seed(pipeline("daily", List.of()));
        var observations = new InMemoryObservationStore();
        var query = new ArtifactQueryService(artifacts);
        var view = new PipelineViewService(query, new PipelineRepresentation(),
                new PipelineObservationQueryService(query, observations));
        var layouts = new PipelineLayoutService(view, new InMemoryPipelineLayoutStore());

        assertThat(layouts.get("daily").nodes()).isEmpty();
        layouts.save("daily", Map.of(), null);
        assertThat(observations.reads).isZero();
    }

    @Test
    void savesEditorLayoutWithoutChangingThePipelineArtifactOrAcceptingAnUnknownPipeline() {
        ReadOnlyArtifactStore artifacts = new ReadOnlyArtifactStore();
        artifacts.seed(source("orders", "Orders", "mysql"));
        artifacts.seed(pipeline("daily", List.of("orders")));
        PipelineViewService pipelines = new PipelineViewService(
                new ArtifactQueryService(artifacts), new PipelineRepresentation());
        InMemoryPipelineLayoutStore layouts = new InMemoryPipelineLayoutStore();
        PipelineLayoutService service = new PipelineLayoutService(pipelines, layouts);

        String before = pipelines.get("daily").contentHash();
        PipelineLayoutView layout = service.save("daily", Map.of(
                "source:orders", new PipelineLayoutView.NodePosition(120.0, 240.0)),
                new PipelineLayoutView.Viewport(-10.0, 20.0, 0.75));

        assertThat(service.get("daily")).isEqualTo(layout);
        assertThat(layouts.get("daily")).hasValueSatisfying(stored -> {
            assertThat(stored.pipelineId()).isEqualTo(layout.pipelineId());
            assertThat(stored.nodes()).containsEntry(
                    "source:orders", new PipelineLayout.NodePosition(120.0, 240.0));
            assertThat(stored.viewport()).isEqualTo(new PipelineLayout.Viewport(-10.0, 20.0, 0.75));
        });
        assertThat(pipelines.get("daily").contentHash()).isEqualTo(before);
        assertThatThrownBy(() -> service.get("ghost"))
                .isInstanceOfSatisfying(TapstateException.class, error -> {
                    assertThat(error.code()).isEqualTo(PipelineError.NOT_FOUND);
                    assertThat(error.args()).containsEntry("id", "ghost");
                });
    }

    @ParameterizedTest
    @MethodSource("collectionRenames")
    void viewCatalogUsesTheRenamedCollectionForInlineAndReusableServe(RenameSpec rename, String collection) {
        for (boolean reusable : List.of(false, true)) {
            ReadOnlyArtifactStore store = replicaSources();
            List<SyncElement> sync = List.of(new SyncElement("sink", "atlas-store", null, rename, null));
            ServeBlock serve;
            if (reusable) {
                store.seed(new ServeResource("shared_serve", null, sync, null, null, null));
                serve = new ServeBlock.Use(null, "shared_serve", FromRef.literal("ACC_COMPOSITE"));
            } else {
                serve = new ServeBlock.Inline(null, FromRef.literal("ACC_COMPOSITE"), sync, null, null);
            }
            store.seed(new PipelineResource("copy", null, List.of(SourceRef.bare("mysql_source")),
                    null, null, serve, null, null));
            List<String> statsRequests = new ArrayList<>();

            assertThat(replicaCatalog(store, List.of(collection), statsRequests).list())
                    .as("reusable serve: %s", reusable).singleElement().satisfies(view -> {
                        assertThat(view.id()).isEqualTo("copy:sink:ACC_COMPOSITE");
                        assertThat(view.location()).isEqualTo(
                                new ViewCatalogItem.Location("atlas-store", "tapstate_acc", collection));
                        assertThat(view.documents()).isEqualTo(7L);
                        assertThat(view.sizeBytes()).isEqualTo(42L);
                    });
            assertThat(statsRequests).containsExactly("atlas-store/" + collection);
        }
    }

    private static Stream<Arguments> collectionRenames() {
        return Stream.of(
                Arguments.of(null, "ACC_COMPOSITE"),
                Arguments.of(new RenameSpec(null, RenameCase.LOWER, "Raw_", "_v1"), "Raw_acc_composite_v1"),
                Arguments.of(new RenameSpec(Map.of("ACC_COMPOSITE", "chosen"), RenameCase.UPPER,
                        "ignored_", "_ignored"), "chosen"),
                Arguments.of(new RenameSpec(Map.of(), null, null, "_archive"), "ACC_COMPOSITE_archive"),
                Arguments.of(new RenameSpec(null, RenameCase.PASCAL, null, null), "AccComposite"),
                Arguments.of(new RenameSpec(null, RenameCase.LOWER, "Raw_", "_v1",
                        new RenameSpec.Replacement("ACC_", "")), "Raw_composite_v1"));
    }

    @Test
    void viewCatalogDistinguishesPipelinesCopyingTheSameTableWithDifferentPrefixes() {
        ReadOnlyArtifactStore store = replicaSources();
        for (String prefix : List.of("mysql_", "ora_", "pg_")) {
            store.seed(new PipelineResource("copy_" + prefix, null, List.of(SourceRef.bare("mysql_source")),
                    null, null, new ServeBlock.Inline(null, FromRef.literal("ACC_COMPOSITE"),
                            List.of(new SyncElement("sink", "atlas-store", null,
                                    new RenameSpec(null, null, prefix, null), null)), null, null), null, null));
        }
        List<String> collections = List.of("mysql_ACC_COMPOSITE", "ora_ACC_COMPOSITE", "pg_ACC_COMPOSITE");
        List<String> statsRequests = new ArrayList<>();

        List<ViewCatalogItem> listed = replicaCatalog(store, collections, statsRequests).list();

        assertThat(listed).extracting(view -> view.location().collection()).containsExactlyElementsOf(collections);
        assertThat(listed).extracting(ViewCatalogItem::id).containsExactly(
                "copy_mysql_:sink:ACC_COMPOSITE", "copy_ora_:sink:ACC_COMPOSITE", "copy_pg_:sink:ACC_COMPOSITE");
        assertThat(statsRequests).containsExactly(
                "atlas-store/mysql_ACC_COMPOSITE", "atlas-store/ora_ACC_COMPOSITE", "atlas-store/pg_ACC_COMPOSITE");
    }

    private static PipelineOutputNames copyOutputNames(ReadOnlyArtifactStore store) {
        return pipeline -> {
            ServeBlock.Inline serve;
            if (pipeline.serve() instanceof ServeBlock.Inline inline) {
                serve = inline;
            } else {
                ServeBlock.Use use = (ServeBlock.Use) pipeline.serve();
                ServeResource resource = (ServeResource) store.get(use.use()).orElseThrow();
                serve = new ServeBlock.Inline(null, use.from(), resource.sync(), null, null);
            }
            return serve.sync().stream().map(sync -> new PipelineOutputNames.Output(sync.id(), "replica",
                    sync.source(), io.tapstate.core.model.TableRename.apply("ACC_COMPOSITE", sync.rename()),
                    sync.id() + ":ACC_COMPOSITE")).toList();
        };
    }

    private static ReadOnlyArtifactStore replicaSources() {
        ReadOnlyArtifactStore store = new ReadOnlyArtifactStore();
        store.seed(new SourceResource("mysql_source", null, "mysql", Map.of(), null,
                List.of(new TableRef.Literal("ACC_COMPOSITE")), null, null));
        store.seed(new SourceResource("atlas-store", null, "mongodb",
                Map.of("uri", "mongodb://localhost:27017/tapstate_acc"), null, null, null, null));
        return store;
    }

    private static ViewCatalogService replicaCatalog(ReadOnlyArtifactStore store,
            List<String> collections, List<String> statsRequests) {
        ArtifactQueryService artifacts = new ArtifactQueryService(store);
        EmptySchemaStore schemas = new EmptySchemaStore();
        DataBrowserService browser = new DataBrowserService(store, schemas, config -> collections,
                (config, collection) -> {
                    statsRequests.add(config.id() + "/" + collection);
                    return new DataBrowserTableInfo(7L, 42L, 6L);
                },
                (config, query) -> { throw new AssertionError("Listing views must not read rows"); },
                (config, request, listener) -> { throw new AssertionError("Listing views must not follow rows"); });
        return new ViewCatalogService(artifacts,
                new PipelineObservationQueryService(artifacts, new InMemoryObservationStore()),
                browser, copyOutputNames(store));
    }

    private static SourceResource source(String id, String description, String connector) {
        return new SourceResource(
                id,
                new Metadata(Map.of("team", "sales"), description),
                connector,
                Map.of(),
                null,
                null,
                null,
                null);
    }

    private static PipelineResource pipeline(String id, List<String> sourceIds) {
        return new PipelineResource(id, null,
                sourceIds.stream().map(sourceId -> (SourceRef) SourceRef.bare(sourceId)).toList(),
                null, null, null, null, null);
    }

    private static final class ReadOnlyArtifactStore implements ArtifactStore {

        private final Map<String, Resource> resources = new LinkedHashMap<>();
        private final Map<String, String> pointAliases = new LinkedHashMap<>();
        private final List<StoredArtifactRecord> unreadable = new ArrayList<>();

        void seed(Resource resource) {
            resources.put(resource.id(), resource);
        }

        void seedUnreadable(String id, String kind, String canonicalForm) {
            unreadable.add(new StoredArtifactRecord(id, kind, canonicalForm, null, false));
        }

        @Override
        public ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) {
            throw new AssertionError("Pipeline view queries must not write artifacts");
        }

        @Override
        public ArtifactMutation create(Resource artifact) {
            throw new AssertionError("Pipeline view queries must not write artifacts");
        }

        @Override
        public ArtifactMutation replace(String id, String expectedContentHash, Resource replacement) {
            throw new AssertionError("Pipeline view queries must not write artifacts");
        }

        @Override
        public ArtifactMutation delete(String id, String expectedContentHash) {
            throw new AssertionError("Pipeline view queries must not write artifacts");
        }

        @Override
        public void saveAll(List<Resource> artifacts) {
            throw new AssertionError("Pipeline view queries must not write artifacts");
        }

        @Override
        public Optional<Resource> get(String id) {
            getCalls++;
            return Optional.ofNullable(resources.get(pointAliases.getOrDefault(id, id)));
        }

        private int getCalls;
        private int batchCalls;

        @Override
        public ReadableInventory readableInventory(String kind, java.util.Set<String> ids) {
            batchCalls++;
            var found = new ArrayList<Resource>();
            for (String id : ids) {
                Resource resource = resources.get(id);
                if (resource != null && kind.equals(resource.kind())) found.add(resource);
            }
            return new ReadableInventory(found, Optional.empty(), Optional.empty(),
                    found.stream().map(Resource::id).collect(java.util.stream.Collectors.toUnmodifiableSet()));
        }

        @Override
        public ReadableInventory readableInventory(String kind) {
            var found = resources.values().stream().filter(r -> kind.equals(r.kind())).toList();
            return new ReadableInventory(found, Optional.empty());
        }

        @Override
        public List<Resource> list() {
            unreadable.forEach(row -> new io.tapstate.core.dsl.DslParser().parse(row.canonicalForm()));
            return List.copyOf(resources.values());
        }

        @Override
        public List<StoredArtifactRecord> listStored() {
            List<StoredArtifactRecord> rows = resources.values().stream()
                    .map(StoredArtifactRecord::of)
                    .collect(java.util.stream.Collectors.toCollection(ArrayList::new));
            rows.addAll(unreadable);
            return List.copyOf(rows);
        }
    }

    private static final class InMemoryPipelineLayoutStore implements PipelineLayoutStore {

        private final Map<String, PipelineLayout> layouts = new LinkedHashMap<>();

        @Override
        public Optional<PipelineLayout> get(String pipelineId) {
            return Optional.ofNullable(layouts.get(pipelineId));
        }

        @Override
        public void save(PipelineLayout layout) {
            layouts.put(layout.pipelineId(), layout);
        }

        @Override
        public void delete(String pipelineId) {
            layouts.remove(pipelineId);
        }
    }

    private static final class InMemoryObservationStore implements ObservationStore {

        private final Map<String, Observation> observations = new LinkedHashMap<>();
        private int reads;

        @Override
        public void save(Observation observation) {
            observations.put(observation.pipelineId(), observation);
        }

        @Override
        public Optional<Observation> read(String pipelineId) {
            reads++;
            return Optional.ofNullable(observations.get(pipelineId));
        }

        @Override
        public void delete(String pipelineId) {
            observations.remove(pipelineId);
        }
    }
}
