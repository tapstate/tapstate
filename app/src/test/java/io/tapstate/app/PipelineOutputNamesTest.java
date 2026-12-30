package io.tapstate.app;

import io.tapstate.control.core.*;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.dsl.ValidationDeclarations;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.StorePort;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.spi.store.DataBrowserTableInfo;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.dsl.PipelineInputs;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class PipelineOutputNamesTest {
    @Test
    void artifactDetailSharesDiscoveredModelsAndRefreshesThemOnTheNextRequest() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mongodb
                config: {uri: "mongodb://localhost/input"}
                tables: ["/(orders|customers|addresses)/"]
                """));
        var orders = new io.tapstate.spi.store.SourceTable("orders",
                List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of());
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(orders,
                        new io.tapstate.spi.store.SourceTable("customers", orders.fields(), orders.primaryKey(), List.of()),
                        new io.tapstate.spi.store.SourceTable("addresses", orders.fields(), orders.primaryKey(), List.of())))));
        var pipeline = pipeline(store, """
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers, a: addresses}
                    root:
                      from: o
                      key: [id]
                      embed:
                        - {from: c, on: {id: id}, as: object, path: customer}
                        - {from: a, on: {id: id}, as: object, path: address}
                serve:
                  from: assembled
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """);
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var expected = resolver.resolve(pipeline);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()),
                new PipelineRepresentation(), null, resolver);
        int artifactReads = ((InMemoryArtifactStore) store.artifacts()).reads().getOrDefault("src", 0);
        int before = store.schemaStore().reads();
        var first = service.get("p");
        assertThat(first.outputTargets()).isEqualTo(expected);
        assertThat(first.outputTargets().unresolved()).isEmpty();
        assertThat(first.outputTargets().outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
        assertThat(store.schemaStore().reads() - before).as("one discovery snapshot per detail projection").isEqualTo(1);
        assertThat(((InMemoryArtifactStore) store.artifacts()).reads().getOrDefault("src", 0) - artifactReads)
                .as("one typed summary and one generic lookup preserve their distinct identity semantics").isEqualTo(2);
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 1L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("order_items",
                        orders.fields(), orders.primaryKey(), List.of())))));
        before = store.schemaStore().reads();
        var refreshed = service.get("p");
        assertThat(refreshed.outputTargets().outputs()).isEmpty();
        assertThat(refreshed.outputTargets().unresolved()).isNotEmpty();
        assertThat(store.schemaStore().reads() - before).as("the next detail request refreshes discovery").isEqualTo(1);
    }


    @Test
    void artifactListSharesSourceModelsWithinItsPageAndRefreshesThemOnTheNextRequest() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: shared
                connector: mongodb
                config: {uri: "mongodb://localhost/shared"}
                tables: ["/order.*/"]
                """));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("shared", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))));
        for (String id : List.of("a", "b", "c")) store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: %s
                source: shared
                serve:
                  from: shared
                  sync: [{id: sink, source: target}]
                """.formatted(id)));
        var query = new ArtifactQueryService(store.artifacts());
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var service = new PipelineViewService(query, new PipelineRepresentation(), null, resolver);
        int before = store.schemaStore().reads();
        var first = service.list(0, 3);
        assertThat(first).extracting(PipelineView::id).containsExactly("a", "b", "c");
        assertThat(store.schemaStore().reads() - before).as("one shared discovery per artifact page").isEqualTo(1);
        for (var view : first) {
            var pipeline = (PipelineResource) store.artifacts().get(view.id()).orElseThrow();
            assertThat(view.outputTargets()).isEqualTo(resolver.resolve(pipeline));
        }
        before = store.schemaStore().reads();
        assertThat(service.list(1, 1)).extracting(PipelineView::id).containsExactly("b");
        assertThat(store.schemaStore().reads() - before).as("a later request rereads the shared discovery").isEqualTo(1);
        before = store.schemaStore().reads();
        assertThat(service.list(10, 2)).isEmpty();
        assertThat(store.schemaStore().reads()).isEqualTo(before);
    }

    @Test
    void artifactPagesKeepPartialOutputsAndReferencedArtifactDiagnostics() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/missing.*/"]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: partial
                source: [src, unknown]
                serve:
                  from: [src.orders, unknown]
                  sync: [{id: sink, source: target}]
                """));
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var expected = new java.util.LinkedHashMap<String, PipelineOutputNames.Result>();
        for (var resource : store.artifacts().list()) if (resource instanceof PipelineResource pipeline)
            expected.put(pipeline.id(), resolver.resolve(pipeline));
        var query = new ArtifactQueryService(store.artifacts());
        var listed = new PipelineViewService(query, new PipelineRepresentation(), null, resolver).list(0, 10);
        assertThat(listed).hasSize(1);
        for (var view : listed) assertThat(view.outputTargets()).isEqualTo(expected.get(view.id()));
        assertThat(expected.get("partial").outputs()).hasSize(1);
        assertThat(expected.get("partial").unresolved()).isNotEmpty();
        for (String reference : List.of("missing", "src")) {
            var damaged = sources();
            var pipeline = (PipelineResource) parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: use-%s
                    source: src
                    serve: {use: %s, from: orders}
                    """.formatted(reference, reference));
            damaged.artifacts().save(pipeline);
            var original = new StoreBackedPipelineOutputNames(damaged, false);
            var failure = org.assertj.core.api.Assertions.catchThrowable(() -> original.resolve(pipeline));
            assertThat(failure).isNotNull();
            var service = new PipelineViewService(new ArtifactQueryService(damaged.artifacts()), new PipelineRepresentation(), null, original);
            assertThatThrownBy(() -> service.list(0, 10)).isExactlyInstanceOf(failure.getClass()).hasMessage(failure.getMessage());
        }
    }

    @Test
    void artifactPageKeepsHealthyOutputsWhenAnotherDiscoveryIsUnreadable() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: broken
                connector: mongodb
                tables: [orders]
                """));
        for (String source : List.of("src", "broken")) {
            store.artifacts().save(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p-%s
                    source: %s
                    serve:
                      from: %s
                      sync: [{id: sink, source: target}]
                    """.formatted(source, source, source)));
        }
        var schemas = mock(SchemaStore.class, delegatesTo(store.schemas()));
        var ids = Set.of("src", "broken");
        var failure = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "broken"), null);
        doThrow(failure).when(schemas).getAll(ids);
        doThrow(failure).when(schemas).get("broken");
        var withBrokenSchema = mock(StorePort.class, delegatesTo(store));
        doReturn(schemas).when(withBrokenSchema).schemas();
        var resolver = new StoreBackedPipelineOutputNames(withBrokenSchema, false);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(),
                null, resolver);

        var rows = service.list(0, 2);
        assertThat(rows).extracting(PipelineView::id).containsExactly("p-broken", "p-src");
        assertThat(rows.getFirst().outputTargets().outputs()).isEmpty();
        assertThat(rows.getFirst().outputTargets().unresolved()).singleElement()
                .satisfies(diagnostic -> assertThat(diagnostic.params()).containsEntry("id", "broken"));
        assertThat(rows.getLast().outputTargets().outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactlyInAnyOrder("orders", "customers");
        assertThat(rows.getLast().outputTargets().unresolved()).isEmpty();
        for (var view : List.of(rows.getFirst(), service.get("p-broken"))) {
            assertThat(view.dag().nodes()).anyMatch(node -> node.type().equals("target"));
            assertThat(view.dag().edges()).isNotEmpty();
        }
        verify(schemas).getAll(ids);
    }

    @Test
    void artifactPageKeepsHealthyRowsWhenAReusableViewIsUnreadable() {
        var store = sources();
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target}]
                """);
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: uses-broken
                source: src
                view: {id: view, use: broken-view, from: src}
                """));
        var artifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        var failure = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "broken-view"), null);
        doThrow(failure).when(artifacts).readableInventory("view", Set.of("broken-view"));
        doThrow(failure).when(artifacts).get("broken-view");
        var service = new PipelineViewService(new ArtifactQueryService(artifacts), new PipelineRepresentation(),
                null, new StoreBackedPipelineOutputNames(store, false));
        var expected = service.get("uses-broken").outputTargets();
        assertThat(expected.unresolved()).singleElement()
                .satisfies(diagnostic -> assertThat(diagnostic.params()).containsEntry("id", "broken-view"));

        var rows = service.list(0, 2);
        assertThat(rows).extracting(PipelineView::id).containsExactly("p", "uses-broken");
        assertThat(rows.getFirst().outputTargets().outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactlyInAnyOrder("orders", "customers");
        assertThat(rows.getLast().outputTargets()).isEqualTo(expected);
    }

    @Test
    void artifactPageKeepsHealthyRowsWhenAReusableServeStoreIsUnavailableWhileSourceUnavailableStillFails() {
        var store = sources();
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target}]
                """);
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: uses-unavailable-serve
                source: src
                serve: {use: unavailable-serve, from: src}
                """));
        var serveArtifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        var serveFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "serve timeout"), null);
        doThrow(serveFailure).when(serveArtifacts).readableInventory("serve", Set.of("unavailable-serve"));
        doThrow(serveFailure).when(serveArtifacts).get("unavailable-serve");
        var serveService = new PipelineViewService(new ArtifactQueryService(serveArtifacts),
                new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(store, false));
        var expected = serveService.get("uses-unavailable-serve").outputTargets();
        assertThat(expected.unresolved()).singleElement()
                .satisfies(diagnostic -> assertThat(diagnostic.code()).isEqualTo(IoError.STORE_UNAVAILABLE.code()));

        var rows = serveService.list(0, 2);
        assertThat(rows).extracting(PipelineView::id).containsExactly("p", "uses-unavailable-serve");
        assertThat(rows.getFirst().outputTargets().outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactlyInAnyOrder("orders", "customers");
        assertThat(rows.getLast().outputTargets()).isEqualTo(expected);

        var sourceArtifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        var sourceFailure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "source timeout"), null);
        doThrow(sourceFailure).when(sourceArtifacts).readableInventory("source", Set.of("src"));
        doThrow(sourceFailure).when(sourceArtifacts).readableInventory("source", "src");
        var sourceService = new PipelineViewService(new ArtifactQueryService(sourceArtifacts),
                new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(store, false));
        assertThatThrownBy(() -> sourceService.list(0, 2))
                .isInstanceOf(TapstateException.class)
                .satisfies(error -> assertThat(((TapstateException) error).code()).isEqualTo(IoError.STORE_UNAVAILABLE));
    }

    @Test
    void artifactPageVerifiesManagedDefaultSourceThroughBindingInsteadOfRowMarker() {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: views
                connector: mongodb
                """));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p-sync
                source: src
                serve:
                  from: src
                  sync: [{id: sink, source: target}]
                """));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p-view
                source: src
                view: {id: orders_view, from: src.orders, primary_key: id}
                """));
        var artifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        // Simulate a stale systemRole marker on input source `src` while the verified binding points to `views`.
        doReturn(new ArtifactStore.ReadableInventory(
                List.of(store.artifacts().get("src").orElseThrow()),
                Optional.empty(),
                Optional.of("src"),
                Set.of("src")))
                .when(artifacts).readableInventory("source", Set.of("src"));
        doReturn(Optional.of("views")).when(artifacts).managedDefaultSourceId();
        var boundStore = mock(StorePort.class, delegatesTo(store));
        doReturn(artifacts).when(boundStore).artifacts();
        var service = new PipelineViewService(new ArtifactQueryService(artifacts),
                new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(boundStore, false));

        var rows = service.list(0, 2);
        assertThat(rows).extracting(PipelineView::id).containsExactly("p-sync", "p-view");
        assertThat(rows.getFirst().outputTargets().unresolved()).isEmpty();
        assertThat(rows.getFirst().outputTargets().outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactlyInAnyOrder("orders", "customers");
        assertThat(rows.getLast().outputTargets().unresolved()).isEmpty();
        assertThat(rows.getLast().outputTargets().outputs()).singleElement().satisfies(output -> {
            assertThat(output.connection()).isEqualTo("views");
            assertThat(output.table()).isEqualTo("orders_view");
        });
        verify(artifacts, times(1)).managedDefaultSourceId();
    }

    @Test
    void artifactPageKeepsHealthyOutputsWhenBatchSchemaReadIsUnavailable() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: flaky
                connector: mongodb
                tables: [orders]
                """));
        for (String source : List.of("src", "flaky")) {
            store.artifacts().save(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p-%s
                    source: %s
                    serve:
                      from: %s
                      sync: [{id: sink, source: target}]
                    """.formatted(source, source, source)));
        }
        var schemas = mock(SchemaStore.class, delegatesTo(store.schemas()));
        var ids = Set.of("src", "flaky");
        var failure = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "schema timeout"), null);
        doThrow(failure).when(schemas).getAll(ids);
        doThrow(failure).when(schemas).get("flaky");
        var withUnavailableSchema = mock(StorePort.class, delegatesTo(store));
        doReturn(schemas).when(withUnavailableSchema).schemas();
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()),
                new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(withUnavailableSchema, false));

        var rows = service.list(0, 2);
        assertThat(rows).extracting(PipelineView::id).containsExactly("p-flaky", "p-src");
        assertThat(rows.getFirst().outputTargets().outputs()).isEmpty();
        assertThat(rows.getLast().outputTargets().outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactlyInAnyOrder("orders", "customers");
        assertThat(rows.getLast().outputTargets().unresolved()).isEmpty();
        verify(schemas).getAll(ids);
    }

    @Test
    void artifactPageSkipsUnreadableSinkOnlySourceReferencedByReusableServe() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: serve
                id: shared-serve
                sync: [{id: sink, source: broken-sink}]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p-reusable
                source: src
                serve: {use: shared-serve, from: src}
                """));
        var artifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        var unreadableSink = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "broken-sink"), null);
        doThrow(unreadableSink).when(artifacts).readableInventory("source", Set.of("broken-sink"));
        doThrow(unreadableSink).when(artifacts).get("broken-sink");
        var service = new PipelineViewService(new ArtifactQueryService(artifacts),
                new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(store, false));

        var rows = service.list(0, 2);
        assertThat(rows).singleElement().satisfies(row -> {
            assertThat(row.id()).isEqualTo("p-reusable");
            assertThat(row.outputTargets().unresolved()).isEmpty();
            assertThat(row.outputTargets().outputs()).extracting(PipelineOutputNames.Output::connection)
                    .containsOnly("broken-sink");
            assertThat(row.outputTargets().outputs()).extracting(PipelineOutputNames.Output::table)
                    .containsExactlyInAnyOrder("orders", "customers");
        });
        verify(artifacts).readableInventory("source", Set.of("src"));
        verify(artifacts).readableInventory("serve", Set.of("shared-serve"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void hostedMcpPipelineListPreservesProjectionAndReadFailureSemanticsOverBatchedPage() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: broken-schema-src
                connector: mongodb
                tables: [orders]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p-healthy
                source: src
                serve:
                  from: src
                  sync: [{id: sink, source: target}]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p-broken-schema
                source: broken-schema-src
                serve:
                  from: broken-schema-src
                  sync: [{id: sink, source: target}]
                """));
        var req = new io.tapstate.hostedmcp.HostedMcpCredentialVerifier.VerifiedRequest(
                "user", "org", "cluster", "call-1", Set.of("workload:read"),
                java.time.Instant.now().plusSeconds(60));

        // 1. Successful artifact prefetch with batched SchemaStore.getAll failure isolates the schema error.
        var schemas = mock(SchemaStore.class, delegatesTo(store.schemas()));
        var schemaIds = Set.of("src", "broken-schema-src");
        var schemaFailure = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "broken-schema-src"), null);
        doThrow(schemaFailure).when(schemas).getAll(schemaIds);
        doThrow(schemaFailure).when(schemas).get("broken-schema-src");
        var schemaWrappedStore = mock(StorePort.class, delegatesTo(store));
        doReturn(schemas).when(schemaWrappedStore).schemas();
        var schemaHosted = new io.tapstate.hostedmcp.HostedMcpOperations(
                null,
                new PipelineViewService(new ArtifactQueryService(store.artifacts()),
                        new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(schemaWrappedStore, false)),
                null,
                new AuditGate(record -> { }, java.time.Clock.systemUTC()),
                java.time.Clock.systemUTC());
        var schemaResponse = (Map<String, Object>) schemaHosted.execute(
                req, ControlOperations.PIPELINE_LIST, Map.of("offset", 0, "limit", 10));
        var schemaItems = (List<Map<String, Object>>) schemaResponse.get("items");
        assertThat(schemaItems).extracting(item -> item.get("id")).containsExactly("p-broken-schema", "p-healthy");
        assertThat(schemaItems).allSatisfy(item -> assertThat((String) item.get("contentHash")).isNotBlank());
        verify(schemas).getAll(schemaIds);

        // 2. Reusable-view preload failure stays isolated on its row and keeps pipeline_list healthy.
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p-broken-view
                source: src
                view: {id: view, use: broken-view, from: src}
                """));
        var viewArtifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        var viewFailure = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "broken-view"), null);
        doThrow(viewFailure).when(viewArtifacts).readableInventory("view", Set.of("broken-view"));
        doThrow(viewFailure).when(viewArtifacts).get("broken-view");
        var viewHosted = new io.tapstate.hostedmcp.HostedMcpOperations(
                null,
                new PipelineViewService(new ArtifactQueryService(viewArtifacts),
                        new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(store, false)),
                null,
                new AuditGate(record -> { }, java.time.Clock.systemUTC()),
                java.time.Clock.systemUTC());
        var viewResponse = (Map<String, Object>) viewHosted.execute(
                req, ControlOperations.PIPELINE_LIST, Map.of("offset", 0, "limit", 10));
        var viewItems = (List<Map<String, Object>>) viewResponse.get("items");
        assertThat(viewItems).extracting(item -> item.get("id"))
                .containsExactly("p-broken-schema", "p-broken-view", "p-healthy");
        assertThat(viewItems).allSatisfy(item -> assertThat((String) item.get("contentHash")).isNotBlank());

        // 3. Unreadable declared input source still propagates DOCUMENT_UNREADABLE.
        var unreadableSourceArtifacts = mock(ArtifactStore.class, delegatesTo(store.artifacts()));
        var sourceFailure = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "src"), null);
        doThrow(sourceFailure).when(unreadableSourceArtifacts).readableInventory("source", Set.of("src", "broken-schema-src"));
        doThrow(sourceFailure).when(unreadableSourceArtifacts).readableInventory("source", "src");
        var failingHosted = new io.tapstate.hostedmcp.HostedMcpOperations(
                null,
                new PipelineViewService(new ArtifactQueryService(unreadableSourceArtifacts),
                        new PipelineRepresentation(), null, new StoreBackedPipelineOutputNames(store, false)),
                null,
                new AuditGate(record -> { }, java.time.Clock.systemUTC()),
                java.time.Clock.systemUTC());
        assertThatThrownBy(() -> failingHosted.execute(req, ControlOperations.PIPELINE_LIST, Map.of("offset", 0, "limit", 10)))
                .isInstanceOf(TapstateException.class)
                .satisfies(error -> assertThat(((TapstateException) error).code()).isEqualTo(IoError.DOCUMENT_UNREADABLE));
    }

    @Test
    void undiscoveredUnwindListsOnlyItsDeclaredOutputWhileStartStillRequiresDiscovery() {
        var store = sources();
        var pipeline = pipeline(store, """
                transforms:
                  - id: expanded
                    type: unwind
                    from: orders
                    path: items
                    element_key: sku
                serve:
                  from: expanded
                  sync: [{id: sink, source: target, rename: {prefix: unwind_}}]
                """);
        var resolver = new StoreBackedDagSource(store);
        assertThat(resolver.outputNames(pipeline)).singleElement().satisfies(output -> {
            assertThat(output.table()).isEqualTo("unwind_orders");
            assertThat(output.identity()).isEqualTo("sink:orders");
        });
        assertThat(catalog(store).list()).singleElement().satisfies(row -> {
            assertThat(row.id()).isEqualTo("p:sink:orders");
            assertThat(row.location()).isEqualTo(new ViewCatalogItem.Location("target", "dest", "unwind_orders"));
            assertThat(row.documents()).isNull();
            assertThat(row.status().state()).isEqualTo("not-loaded");
        });
        assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .hasMessageContaining("TS0360004");
    }

    @Test
    void nestAndJoinUseTheRootAndFactRatherThanTheirStepIds() {
        for (String transform : List.of("""
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                """, """
                transforms:
                  - id: assembled
                    type: join
                    from: {o: orders, c: customers}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.customer_id = c.id
                """)) {
            var store = sources();
            var pipeline = pipeline(store, transform + """
                    serve:
                      from: assembled
                      sync: [{id: sink, source: target, rename: {prefix: shaped_}}]
                    """);
            assertThat(new StoreBackedDagSource(store).outputNames(pipeline)).singleElement()
                    .satisfies(output -> assertThat(output.table()).isEqualTo("shaped_orders"));
        }
    }

    @Test
    void partialMapDoesNotFilterOutputsAndEachSinkUsesItsOwnRename() {
        var store = sources();
        var pipeline = pipeline(store, """
                serve:
                  from: [orders, customers]
                  sync:
                    - {id: one, source: target, rename: {map: {orders: chosen}, prefix: pre_}}
                    - {id: two, source: target, rename: {case: upper, suffix: _COPY}}
                """);
        assertThat(new StoreBackedDagSource(store).outputNames(pipeline))
                .extracting(PipelineOutputNames.Output::table)
                .containsExactly("chosen", "pre_customers", "ORDERS_COPY", "CUSTOMERS_COPY");
    }

    @Test
    void unavailableDiscoveryIsReportedWithoutDroppingHealthyPipelines() {
        var store = sources();
        pipeline(store, """
                serve:
                  from: orders
                  sync: [{id: sink, source: target}]
                """);
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                config: {uri: "mongodb://localhost/input"}
                tables: ["/order.*/"]
                """));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: unresolved
                source: unknown
                serve:
                  from: unknown
                  sync: [{id: sink, source: target}]
                """));
        var result = catalog(store).catalog();
        assertThat(result.items()).singleElement().satisfies(row -> assertThat(row.pipelineId()).isEqualTo("p"));
        assertThat(result.unresolved()).singleElement().satisfies(problem -> {
            assertThat(problem.pipelineId()).isEqualTo("unresolved");
            assertThat(problem.code()).isEqualTo("TS0360004");
            assertThat(problem.params()).containsEntry("source", "unknown");
        });
    }

    @Test
    void knownSyncSurvivesAnUnavailableInputInTheSamePipeline() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/customer.*/"]
                """));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: partial
                source: [src, unknown]
                serve:
                  from: [src.orders, unknown]
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """);
        store.artifacts().save(pipeline);
        var report = catalog(store).catalog();
        assertThat(report.items()).singleElement().satisfies(row ->
                assertThat(row.location().collection()).isEqualTo("out_orders"));
        assertThat(report.unresolved()).singleElement().satisfies(problem -> {
            assertThat(problem.code()).isEqualTo("TS0360004");
            assertThat(problem.params()).containsEntry("source", "unknown");
        });
        assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .hasMessageContaining("TS0360004");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("customers",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        var recovered = catalog(store).catalog();
        assertThat(recovered.items()).extracting(row -> row.location().collection())
                .containsExactlyInAnyOrder("out_orders", "out_customers");
        assertThat(recovered.unresolved()).isEmpty();
    }

    @Test
    void mixedSelectorsRetainKnownTablesWithinOneSourceBeforeDiscovery() {
        for (String selectors : List.of("[orders, \"/customer.*/\"]",
                "[{name: orders}, \"/customer.*/\"]", "[\"/customer.*/\", orders]")) {
            var store = sources();
            var parser = new DslParser();
            store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mongodb\nmode: cdc\ntables: "
                    + selectors + "\n"));
            var pipeline = pipeline(store, """
                    serve:
                      from: [src.orders, src]
                      sync: [{id: sink, source: target, rename: {prefix: out_}}]
                    """);
            var resolver = new StoreBackedDagSource(store);
            var before = resolver.outputNameResult(pipeline);
            assertThat(before.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
            assertThat(before.unresolved()).singleElement().satisfies(problem -> {
                assertThat(problem.code()).isEqualTo("TS0360004");
                assertThat(problem.params()).containsEntry("source", "src");
            });
            assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                    .hasMessageContaining("TS0360004");
            assertThatThrownBy(() -> resolver.validateStart(pipeline.id()))
                    .hasMessageContaining("TS0360004");
            discoverOrdersAndCustomers(store);
            var after = resolver.outputNameResult(pipeline);
            assertThat(after.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders", "out_customers");
            assertThat(after.unresolved()).isEmpty();
            assertThat(after.outputs().getFirst().identity()).isEqualTo(before.outputs().getFirst().identity());
        }
    }

    @Test
    void explicitKnownReferencesDoNotDependOnOtherSelectorsOfTheSameSource() {
        for (String from : List.of("src.orders", "orders")) {
            var store = mixedSourceStore("[orders, \"/customer.*/\"]");
            var pipeline = pipeline(store, "serve: {from: " + from
                    + ", sync: [{id: sink, source: target, rename: {prefix: out_}}]}\n");
            var report = new StoreBackedDagSource(store).outputNameResult(pipeline);
            assertThat(report.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
            assertThat(report.unresolved()).isEmpty();
            assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                    .hasMessageContaining("TS0360004");
        }
    }

    @Test
    void wholeSourceAndRegexReferencesReportTheirUnexpandedMembers() {
        for (String from : List.of("src", "\"/.*/\"", "[src.orders, src.customers]")) {
            var store = mixedSourceStore("[orders, \"/customer.*/\"]");
            var pipeline = pipeline(store, "serve: {from: " + from
                    + ", sync: [{id: sink, source: target, rename: {prefix: out_}}]}\n");
            var report = new StoreBackedDagSource(store).outputNameResult(pipeline);
            assertThat(report.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
            assertThat(report.unresolved()).singleElement().satisfies(problem ->
                    assertThat(problem.code()).isEqualTo("TS0360004"));
        }
    }

    @Test
    void absentQualifiedTableInACompleteSelectionIsStillDiagnosed() {
        var store = sources();
        var pipeline = pipeline(store, "serve: {from: src.absent, sync: [{id: sink, source: target}]}\n");
        var report = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(report.outputs()).isEmpty();
        assertThat(report.unresolved()).singleElement().satisfies(problem -> {
            assertThat(problem.code()).isEqualTo("TS0360005");
            assertThat(problem.params()).containsEntry("source", "src").containsEntry("table", "absent");
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void targetRemainsWiredWhileTablesLoad(boolean reusable) {
        var store = mixedSourceStore("['/old_.*/']");
        String sync = "sync: [{id: sink, source: target, rename: {prefix: live_}}, {id: backup, source: target, rename: {prefix: archive_}}]";
        if (reusable) store.artifacts().save(new DslParser().parse(
                "version: tapstate/v1\nkind: serve\nid: publish\n" + sync + "\n"));
        pipeline(store, "serve: {from: src, " + (reusable ? "use: publish" : sync) + "}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.outputTargets().outputs()).isEmpty();
            var targets = view.dag().nodes().stream().filter(n -> n.type().equals("target")).toList();
            assertThat(targets).hasSize(2).allSatisfy(node -> {
                assertThat(node.id()).startsWith("target:target:");
                assertThat(node.label()).isEqualTo("src");
            });
            assertThat(view.dag().edges()).extracting(edge -> edge.target())
                    .containsExactlyInAnyOrderElementsOf(targets.stream().map(node -> node.id()).toList()).doesNotHaveDuplicates();
            assertThat(view.dag().edges()).extracting(edge -> edge.label()).containsExactlyInAnyOrder("sink", "backup");
        }
    }

    @Test
    void reusableSyncKeepsItsOutputWhenTheViewHasTheSameId() {
        var store = sources();
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: serve\nid: publish\n"
                + "sync: [{id: orders_view, source: target, rename: {prefix: out_}}]"));
        pipeline(store, "view: {id: orders_view, from: src.orders, primary_key: id}\nserve: {use: publish, from: '/^orders$/'}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.outputTargets().outputs()).extracting(PipelineOutputNames.Output::element)
                    .containsExactly("orders_view", "orders_view");
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target"))
                    .extracting(node -> node.label()).containsExactly("out_orders");
        }
    }

    @Test
    void pendingRegexDoesNotConsumeADottedPhysicalName() {
        var store = mixedSourceStore("[src.orders, '/^orders$/']");
        pipeline(store, "serve: {from: [src.src.orders, '/^orders$/'], sync: [{id: sink, source: target}]}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                    .satisfies(node -> assertThat(node.tableRefs()).containsExactly("src.orders", "/^orders$/"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void clearedRulesKeepDiscoveredTargets(boolean reusable) {
        var store = mixedSourceStore("[orders, '/old_.*/']");
        var names = List.of("orders", "old_items");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(names.stream().map(name -> new io.tapstate.spi.store.SourceTable(name,
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())).toList())));
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null, resolver);
        for (String rule : List.of(", rename: {prefix: live_}", "", ", rename: {}")) {
            String sync = "sync: [{id: sink, source: target" + rule + "}]";
            if (reusable) store.artifacts().save(new DslParser().parse(
                    "version: tapstate/v1\nkind: serve\nid: publish\n" + sync + "\n"));
            var flow = pipeline(store, "serve: {from: src, " + (reusable ? "use: publish" : sync) + "}\n");
            var expected = rule.contains("prefix") ? List.of("live_orders", "live_old_items") : names;
            assertThat(new StoreBackedDagSource(store).writeTargets(flow)).extracting(t -> t.table())
                    .containsExactlyElementsOf(expected);
            for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
                assertThat(view.outputTargets().outputs()).extracting(t -> t.table()).containsExactlyElementsOf(expected);
                assertThat(view.dag().edges()).isNotEmpty();
                assertThat(view.dag().nodes()).filteredOn(n -> n.type().equals("target")).singleElement()
                        .satisfies(node -> assertThat(node.tableRefs()).containsExactlyElementsOf(expected));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "explicit", "dynamic", "regex", "bare", "qualifiedRegex"})
    void displayedDagRetainsUnexpandedSelectorsBesideHealthyResolvedOutputs(String mode) {
        boolean healthy = !mode.equals("missing");
        boolean dynamic = mode.equals("dynamic") || mode.equals("regex");
        var store = dynamic ? mixedSourceStore("['/ord.*/']") : sources();
        if (dynamic) store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())))));
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: broken\nconnector: mongodb\ntables: ['/unavailable.*/']\n"));
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, broken]\nserve: {from: "
                + (mode.equals("qualifiedRegex") ? "[src.orders, '/^broken[.]orders$/']" : mode.equals("bare") ? "[orders, broken]" : mode.equals("regex") ? "['/ord.*/', broken]" : dynamic ? "[src, broken]" : healthy ? "[src.orders, broken]" : "broken")
                + ", sync: [{id: sink, source: target, rename: {" + (mode.equals("bare") ? "map: {src.orders: out_orders}" : "prefix: out_") + "}}]}\n"));
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.outputTargets().unresolved()).anySatisfy(problem ->
                    assertThat(problem.params()).containsEntry("source", "broken"));
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement().satisfies(node -> {
                if (healthy) {
                    assertThat(node.label()).isEqualTo("out_orders");
                    assertThat(node.tableRefs()).containsExactly("out_orders", mode.equals("qualifiedRegex") ? "/^broken[.]orders$/" : "broken");
                } else {
                    assertThat(node.label()).isEqualTo("broken");
                    assertThat(node.id()).isEqualTo("target:target:out_broken");
                }
            });
        }
    }

    private static InMemoryStorePort mixedSourceStore(String selectors) {
        var store = sources();
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mongodb\nmode: cdc\ntables: "
                + selectors + "\n"));
        return store;
    }

    @org.junit.jupiter.params.ParameterizedTest
    @ValueSource(strings = {"/ord.*/", "src.orders", "orders"})
    void targetStaysWiredUntilDiscovery(String selector) {
        var store = mixedSourceStore("['/ord.*/']");
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\n"
                + "serve: {from: '" + selector + "', sync: [{id: sink, source: target, rename: {prefix: out_}}]}\n"));
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                    .satisfies(node -> assertThat(node.label()).isEqualTo(selector));
            assertThat(view.dag().edges()).isNotEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void pendingSelectorsRemainWiredBesideDottedOutputsOrAfterDiscovery(boolean dotted) {
        var store = mixedSourceStore(dotted ? "[src.orders, '/^orders$/']" : "[orders]");
        pipeline(store, dotted
                ? "serve: {from: [src.src.orders, src.orders], sync: [{source: target, rename: {literalTables: [src.orders], map: {src.orders: special}}}]}"
                : "serve: {from: '/^items$/', sync: [{source: target}]}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement().satisfies(node -> {
                if (dotted) assertThat(node.tableRefs()).containsExactly("special", "src.orders");
                else assertThat(node.label()).isEqualTo("/^items$/");
            });
            assertThat(view.dag().edges()).isNotEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"collision", "blank", "partial", "bare"})
    void rejectedOrPendingTargetsKeepTheirSourceEdges(String mode) {
        boolean bare = mode.equals("bare");
        boolean partial = bare || mode.equals("partial");
        var store = mixedSourceStore(bare ? "[orders, '/customer.*/']" : partial ? "[orders]" : mode.equals("blank") ? "[old_]" : "[old_orders, orders]");
        pipeline(store, bare ? "serve: {from: [orders, customers], sync: [{source: target}]}" : partial
                ? "serve: {from: [src.orders, '/^items$/'], sync: [{source: target}]}"
                : "serve: {from: src, sync: [{source: target, rename: {replace: {from: old_, to: ''}}}]}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.outputTargets().outputs()).hasSize(partial ? 1 : 0);
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement().satisfies(node -> {
                if (partial) assertThat(node.tableRefs()).containsExactly("orders", bare ? "customers" : "/^items$/");
                else assertThat(node.label()).isEqualTo("src");
            });
            assertThat(view.dag().edges()).isNotEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void partialDiscoveryKeepsOnlyPendingSelectors(boolean regex) {
        var store = mixedSourceStore("[orders, '/customer.*/']");
        String pending = regex ? "/^customers$/" : "src.customers";
        pipeline(store, "serve: {from: [orders, '" + pending + "'], sync: [{id: sink, source: target, rename: {map: {src.orders: archive}}}]}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                    .satisfies(node -> assertThat(node.tableRefs()).containsExactly("archive", pending));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aPendingBindingIsNotTheKnownTablesOwner(boolean whole) {
        var store = mixedSourceStore("[orders]");
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mongodb\ntables: ['/ord.*/']"));
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, other]\n"
                + (whole ? "serve: {from: [src, other.orders], sync: [{source: target}]}"
                : "serve: {from: [src.orders, other.orders], sync: [{source: target, rename: {prefix: out_}}]}")));
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst()))
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                    .satisfies(node -> assertThat(node.tableRefs()).containsExactly(whole ? "orders" : "out_orders", "other.orders"));
    }

    @Test
    void unmatchedBareTableStaysVisibleUntilDiscovery() {
        var store = mixedSourceStore("['/.*/']");
        pipeline(store, "serve: {from: [orders, customers], sync: [{source: target, rename: {prefix: live_}}]}");
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var names : List.of(List.of("orders"), List.of("orders", "customers"))) {
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", names.size(),
                    new io.tapstate.spi.store.SourceModel(names.stream().map(name -> new io.tapstate.spi.store.SourceTable(
                            name, List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())).toList())));
            for (var view : List.of(service.get("p"), service.list(0, 10).getFirst()))
                assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                        .satisfies(node -> assertThat(node.tableRefs()).containsExactly("live_orders",
                                names.size() == 1 ? "customers" : "live_customers"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"src", "local"})
    void onlyUnresolvedQualifiedReferencesStayOnTheGraph(String binding) {
        var store = mixedSourceStore(binding.equals("src") ? "[orders, '/customer.*/']" : "[orders]");
        String source = binding.equals("src") ? "src" : "[{id: src, as: local}]";
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: " + source
                + "\nserve: {from: [" + binding + ".orders, " + binding + ".customers], sync: [{source: target, rename: {prefix: out_}}]}"));
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst()))
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                    .satisfies(node -> assertThat(node.tableRefs()).containsExactly("out_orders", binding + ".customers"));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"other.clients", "'/^clients$/'"})
    void otherBindingsUnservedTableCannotStealAnAlias(String clients) {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mongodb\ntables: [src.orders, clients]"));
        var task = (PipelineResource) parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, other]\n"
                + "serve: {from: [src.orders, " + clients + "], sync: [{source: target, rename: {map: {src.orders: archive}}}]}");
        Map.of("src", List.of("orders", "customers"), "other", List.of("src.orders", "clients")).forEach((id, tables) ->
                store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel(id, "mongodb", 0L,
                        new io.tapstate.spi.store.SourceModel(tables.stream().map(table -> new io.tapstate.spi.store.SourceTable(
                                table, List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())).toList()))));
        var dag = new StoreBackedDagSource(store);
        assertThat(dag.outputNames(task)).extracting(row -> row.table()).containsExactlyInAnyOrder("archive", "clients");
        assertThat(dag.writeTargets(task)).extracting(row -> row.table()).containsExactlyInAnyOrder("archive", "clients");
    }

    @ParameterizedTest
    @CsvSource({"src.orders, 'f, other.customers', other.customers",
            "other.customers, 'src.orders, f', customers", "'[src.orders, other.customers]', f, customers",
            "'[src.orders, other.customers]', /^f$/, customers",
            "'[src.orders, other.customers]', managed, customers",
            "src.orders, 'other.customers, src.orders', other.customers",
            "reusable, 'src.orders, f', customers",
            "direct, 'src.orders, managed', managed",
            "other.customers, 'src.orders, managed', managed"})
    void pendingInputStaysVisibleAlongsideResolvedTables(String inputs, String terminals, String pending) {
        var store = sources();
        var parser = new DslParser();
        if (inputs.equals("reusable")) store.artifacts().save(parser.parse(
                "version: tapstate/v1\nkind: transform\nid: keep\ntype: filter\nexpr: 'true'"));
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mongodb\nmode: cdc\ntables: ['/cust.*/']"));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, other]
                %s
                serve: {from: [%s], sync: [{source: target}]}
                """.formatted(inputs.equals("direct") ? "view: {id: managed, from: other.customers, primary_key: id}"
                        : inputs.equals("reusable") ? "transforms: [{id: f, use: keep, from: other.customers}]"
                        : "transforms: [{id: f, type: filter, from: " + inputs + ", expr: 'true'}]"
                                + (terminals.contains("managed") ? "\nview: {id: managed, from: f, primary_key: id}" : ""), terminals)));
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        var initial = service.get("p").dag();
        for (boolean discovered : List.of(false, true)) {
            String expected = discovered ? "customers" : pending;
            for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
                var names = discovered && terminals.startsWith("other.") ? List.of(expected, "orders") : List.of("orders", expected);
                assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                        .satisfies(node -> assertThat(node.tableRefs()).containsExactlyElementsOf(names));
                assertThat(view.dag().nodes()).extracting("id").containsExactlyElementsOf(
                        initial.nodes().stream().map(node -> node.id()).toList());
                assertThat(view.dag().edges()).isEqualTo(initial.edges());
            }
            if (discovered) break;
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("other", "mongodb", 0L,
                    new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("customers",
                            List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())))));
        }
    }

    @Test
    void transformedCatalogKeepsPreviouslyValidSyncs() {
        var store = mixedSourceStore("['/ord.*/']");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())))));
        var task = pipeline(store, "transforms: [{id: f, type: filter, from: src.orders, expr: 'true'}]\n"
                + "serve: {from: f, sync: [{id: a, source: target}, {id: b, source: target, rename: {map: {orders: orders}}}]}");
        var dag = new StoreBackedDagSource(store);
        assertThat(dag.writeTargets(task)).hasSize(2);
        assertThat(dag.outputNameResult(task).unresolved()).isEmpty();
        assertThat(dag.outputNames(task)).hasSize(2);
    }

    @Test
    void unionAndUnwindKeepTheResolvableBranchAndDoNotInventTheMissingOne() {
        var store = sources();
        var pipeline = partialPipeline(store, """
                transforms:
                  - {id: merged, type: union, from: [src.orders, unknown]}
                  - {id: expanded, type: unwind, from: merged, path: items, element_key: sku}
                serve:
                  from: expanded
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """, "customer.*");
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
        assertThat(result.unresolved()).hasSize(1);
        assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .hasMessageContaining("TS0360004");
    }

    @Test
    void unavailableSourceCannotSilentlyDisambiguateABareTableOrJoinFact() {
        for (String from : List.of("[orders, src.customers]", "[shaped, src.customers]")) {
            var store = sources();
            var pipeline = partialPipeline(store, """
                    transforms:
                      - id: shaped
                        type: join
                        from: {o: src.orders, c: unknown.orders}
                        engine: builtin
                        sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                    serve:
                      from: %s
                      sync: [{id: sink, source: target, rename: {prefix: out_}}]
                    """.formatted(from), "order.*");
            var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
            assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_customers");
            assertThat(result.unresolved()).singleElement().satisfies(problem ->
                    assertThat(problem.params()).containsEntry("source", "unknown"));
        }
    }

    @Test
    void partialRegexDoesNotClaimCompletenessOrSuppressExplicitKnownOutput() {
        var store = sources();
        var pipeline = partialPipeline(store, """
                serve:
                  from: [src.orders, "/customer.*/"]
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """, "customer.*");
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactly("out_orders", "out_customers");
        assertThat(result.unresolved()).singleElement().satisfies(problem ->
                assertThat(problem.code()).isEqualTo("TS0360004"));
    }

    @Test
    void unavailableNestRootIsNotNamedAfterItsUnresolvedReference() {
        var store = sources();
        var pipeline = partialPipeline(store, """
                transforms:
                  - id: shaped
                    type: nest
                    from: {o: unknown.orders, c: src.customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                serve:
                  from: [shaped, src.customers]
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """, "order.*");
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_customers");
        assertThat(result.unresolved()).hasSize(1);
    }

    @Test
    void unselectedTableCannotMakeAQualifiedFactNameAmbiguous() {
        var store = sources();
        var pipeline = partialPipeline(store, """
                transforms:
                  - id: shaped
                    type: join
                    from: {o: src.orders, c: unknown.order_items}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                serve:
                  from: shaped
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """, "order.*");
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
        assertThat(result.unresolved()).isEmpty();
        assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .hasMessageContaining("TS0360004");
    }

    @Test
    void cyclicForwardingRetainsTheTerminalAndItsEdge() {
        var store = sources();
        pipeline(store, """
                transforms:
                  - {id: first, type: filter, from: second, expr: 'true'}
                  - {id: second, type: filter, from: first, expr: 'true'}
                serve: {from: first, sync: [{id: sink, source: target}]}
                """);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst()))
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement().satisfies(node -> {
                assertThat(node.label()).isEqualTo("first");
                assertThat(view.dag().edges()).anyMatch(edge -> edge.target().equals(node.id()));
            });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void filteredOverlappingCapturesKeepHealthyOutputs(boolean pending) {
        var store = sources();
        var parser = new DslParser();
        for (String id : List.of("src", "peer")) {
            var tables = id.equals("peer") ? "[orders]" : "[orders, src.orders, '/items/']";
            store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mongodb\ntables: " + tables));
        }
        StringBuilder body = new StringBuilder("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, peer]\ntransforms:\n");
        body.append("  - {id: s0, type: filter, expr: 'true', from: [src.orders, peer.orders")
                .append(pending ? ", src.items" : "").append("]}\n");
        if (!pending) {
            body.append("  - {id: s1, type: filter, from: s0, expr: 'true'}\n");
            for (int i = 2; i <= 45; i++)
                body.append("  - {id: s" + i + ", type: union, from: [s" + (i - 1) + ", s" + (i - 2) + "]}\n");
        }
        body.append("serve: {from: " + (pending ? "s0" : "s45") + ", sync: [{id: sink, source: target, "
                + "rename: {map: {peer.orders: sibling}, replace: {from: old_, to: ''}}}]}");
        var pipeline = (PipelineResource) parser.parse(body.toString());
        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(10), () -> {
            var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
            assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactlyInAnyOrder("orders", "sibling");
            assertThat(result.unresolved().isEmpty()).isEqualTo(!pending);
        });
    }

    @Test
    void reconvergingUnionDagIsResolvedWithoutEnumeratingEveryPath() {
        var store = sources();
        StringBuilder body = new StringBuilder("transforms:\n");
        body.append("  - {id: s0, type: filter, from: src.orders, expr: 'true'}\n");
        body.append("  - {id: s1, type: filter, from: s0, expr: 'true'}\n");
        for (int index = 2; index <= 45; index++) {
            body.append("  - {id: s").append(index).append(", type: union, from: [s")
                    .append(index - 1).append(", s").append(index - 2).append("]}\n");
        }
        body.append("serve: {from: s45, sync: [{id: sink, source: target, rename: {prefix: out_}}]}\n");
        var pipeline = pipeline(store, body.toString());
        org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(10), () -> {
            var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
            assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("out_orders");
            assertThat(result.unresolved()).isEmpty();
            store.artifacts().save(new DslParser().parse(
                    "version: tapstate/v1\nkind: serve\nid: publish\nsync: [{id: sink, source: target, rename: {prefix: out_}}]"));
            pipeline(store, body.substring(0, body.indexOf("serve:")) + "serve: {from: s45, use: publish}");
            var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                    new StoreBackedPipelineOutputNames(store, false));
            for (var view : List.of(service.get("p"), service.list(0, 10).getFirst()))
                assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement()
                        .satisfies(node -> assertThat(node.label()).isEqualTo("out_orders"));
        });
    }

    private static PipelineResource partialPipeline(InMemoryStorePort store, String body, String selector) {
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: unknown\nconnector: mongodb\ntables: [\"/"
                + selector + "/\"]\n"));
        var pipeline = (PipelineResource) parser.parse(
                "version: tapstate/v1\nkind: pipeline\nid: partial\nsource: [src, unknown]\n" + body);
        store.artifacts().save(pipeline);
        return pipeline;
    }

    @Test
    void knownManagedViewSurvivesAnUnresolvedSyncInTheSamePipeline() {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/order.*/"]
                """));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: mixed
                source: [src, unknown]
                view: {id: managed, from: src.orders, primary_key: _id, storage: {warm: {collection: known}}}
                serve: {from: unknown, sync: [{id: sink, source: target}]}
                """);
        store.artifacts().save(pipeline);
        var result = catalog(store).catalog();
        assertThat(result.items()).singleElement().satisfies(row -> assertThat(row.location().collection()).isEqualTo("known"));
        assertThat(result.unresolved()).hasSize(1);
    }

    @Test
    void qualifiedJoinPreservesTheDrivingSourceWhenPhysicalNamesRepeat() {
        assertQualifiedJoin(", rename: {map: {left.orders: wrong, right.orders: correct}}", "correct");
    }

    @Test
    void qualifiedJoinKeepsItsExistingDefaultWriteAddress() {
        assertQualifiedJoin("", "right.orders");
        assertQualifiedJoin(", rename: {replace: {from: orders, to: invoices}}", "right.invoices");
        assertQualifiedJoin(", rename: {map: {right.orders: archive}, replace: {from: orders, to: invoices}}", "archive");
    }

    @Test
    void aDirectOutputCanQualifyTheFactOfAnotherOutput() {
        var store = sources();
        discoverOrdersAndCustomers(store);
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: joined
                source: [{id: src, as: left}, {id: src, as: right}]
                transforms:
                  - {id: j, from: {o: right.orders, c: left.customers}, type: join, engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                serve: {from: [j, left.orders], sync: [{source: target, rename: {replace: {from: orders, to: invoices}}}]}
                """);
        store.artifacts().save(pipeline);
        assertThat(new StoreBackedPipelineWriteTargets(store).of(pipeline)).extracting(target -> target.table())
                .containsExactlyInAnyOrder("right.invoices", "invoices");
    }

    @Test
    void qualifiedNestUsesTheConfiguredRootSourcesRename() {
        assertQualifiedOutput("""
                  - id: shaped
                    type: nest
                    from: {o: right.orders, c: left.orders}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: id}, as: object, path: related}]
                """, ", rename: {map: {left.orders: wrong, right.orders: correct}}", "correct");
    }

    private static void assertQualifiedJoin(String rename, String expected) {
        assertQualifiedOutput("""
                  - id: shaped
                    type: join
                    from: {o: right.orders, c: left.orders}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                """, rename, expected);
    }

    private static void assertQualifiedOutput(String transform, String rename, String expected) {
        var store = sources();
        var parser = new DslParser();
        for (String id : List.of("left", "right")) {
            store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mongodb\ntables: [orders]\n"));
        }
        String yaml = """
                version: tapstate/v1
                kind: pipeline
                id: joined
                source: [left, right]
                transforms:
                %sserve:
                  from: shaped
                  sync: [{id: sink, source: target%s}]
                """.formatted(transform, rename);
        var pipeline = (PipelineResource) parser.parse(yaml);
        assertThat(new StoreBackedDagSource(store).outputNames(pipeline)).singleElement()
                .satisfies(output -> assertThat(output.table()).isEqualTo(expected));
        if (rename.contains("replace:")) {
            var resources = new java.util.LinkedHashMap<String, io.tapstate.core.model.Resource>();
            store.artifacts().list().forEach(resource -> resources.put(resource.id(), resource));
            var aliases = (PipelineResource) parser.parse(yaml.replace("[left, right]", "[{id: right, as: left}, {id: right, as: right}]"));
            for (var graph : List.of(pipeline, aliases)) {
                resources.put(graph.id(), graph);
                var output = ValidationDeclarations.inspect(graph, resources,
                        ValidationDeclarations.selectedOutput(graph, resources, "sink"), ValidationDeclarations.Limits.defaults());
                assertThat(ValidationSelectedDeclarations.syncTable(graph, output, "right", "orders", null)).isEqualTo(expected);
            }
        }
        store.artifacts().save(pipeline);
        for (String source : List.of("left", "right")) {
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel(source, "mongodb", 0L,
                    new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                            List.of(new io.tapstate.spi.store.SourceField("id", "INT", io.tapstate.core.common.TapstateType.INT64, null)),
                            List.of("id"), List.of())))));
        }
        assertThat(new StoreBackedPipelineWriteTargets(store).of(pipeline)).singleElement()
                .satisfies(target -> assertThat(target.table()).isEqualTo(expected));
        OpenRingGenerations.forSources(store, "left", "right");
        Map<String, io.tapstate.spi.sink.TargetTable> bound = new java.util.LinkedHashMap<>();
        var binder = new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(
                    String connector, Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode,
                    io.tapstate.spi.sink.DdlPolicy ddl, io.tapstate.spi.sink.TargetTable target,
                    io.tapstate.core.model.PipelineNode node) {
                throw new AssertionError("Expected a stream-keyed binding");
            }

            @Override
            public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(
                    String connector, Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode,
                    io.tapstate.spi.sink.DdlPolicy ddl, Map<String, io.tapstate.spi.sink.TargetTable> targets,
                    io.tapstate.core.model.PipelineNode node) {
                bound.putAll(targets);
                return () -> null;
            }
        };
        new StoreBackedDagSource(store, binder).dagFor("joined");
        assertThat(bound).containsOnlyKeys("shaped");
        assertThat(bound.get("shaped").name()).isEqualTo(expected);
    }

    @Test
    void reusableServeAndChainedTransformsKeepTheExplicitTargetAndStableIdentity() {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: serve
                id: publish
                sync: [{id: sink, source: target, rename: {map: {orders: exact_name}, prefix: ignored_}}]
                """));
        var pipeline = pipeline(store, """
                transforms:
                  - {id: first, type: filter, from: src.orders, expr: "true"}
                  - {id: second, type: unwind, from: first, path: items, element_key: sku}
                serve: {use: publish, from: second}
                """);
        assertThat(new StoreBackedDagSource(store).outputNames(pipeline)).singleElement().satisfies(output -> {
            assertThat(output.table()).isEqualTo("exact_name");
            assertThat(output.identity()).isEqualTo("sink:orders");
        });
    }

    @Test
    void renamedMirrorOutputsKeepOnlyTheirOriginalInputLag() {
        var store = sources();
        var pipeline = pipeline(store, """
                serve:
                  from: [orders, customers]
                  sync: [{id: sink, source: target, rename: {map: {orders: chosen}, prefix: out_}}]
                """);
        var resources = store.artifacts().list().stream().collect(java.util.stream.Collectors.toMap(io.tapstate.core.model.Resource::id, value -> value));
        var description = new StoreBackedPipelineOutputNames(store, false).describe(pipeline, resources);
        for (var output : description.names().outputs()) {
            String original = output.table().equals("chosen") ? "orders" : "customers";
            assertThat(description.inputs().get(output.identity())).containsExactly(new PipelineInputs.Input("src", original));
        }
        lag(store, Map.of("orders", 1L, "customers", 900L, "unrelated", 9999L));
        var rows = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list();
        assertThat(rows).hasSize(2);
        assertThat(rows.stream().filter(row -> row.location().collection().equals("chosen")).findFirst().orElseThrow().status().eventAgeSeconds()).isEqualTo(2);
        assertThat(rows.stream().filter(row -> row.location().collection().equals("out_customers")).findFirst().orElseThrow().status().eventAgeSeconds()).isEqualTo(901);
    }

    @ParameterizedTest
    @ValueSource(strings = {"nest", "join"})
    void aMaterializedAssemblyKeepsRootAndLookupInputLineage(String assembly) {
        boolean nest = assembly.equals("nest");
        String transform = nest ? """
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                """ : """
                transforms:
                  - id: assembled
                    type: join
                    from: {o: orders, c: customers}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.customer_id = c.id
                """;
        var store = sources();
        var pipeline = pipeline(store, transform + """
                serve:
                  from: assembled
                  sync: [{id: sink, source: target, rename: {prefix: shaped_}}]
                """);
        var resources = store.artifacts().list().stream().collect(java.util.stream.Collectors.toMap(io.tapstate.core.model.Resource::id, value -> value));
        var description = new StoreBackedPipelineOutputNames(store, false).describe(pipeline, resources);
        var output = description.names().outputs().getFirst();
        assertThat(description.inputs().get(output.identity())).containsExactlyInAnyOrder(
                new PipelineInputs.Input("src", "orders"), new PipelineInputs.Input("src", "customers"));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));

        lag(store, Map.of("assembled", 5L, "orders", 1L, "customers", 900L, "unrelated", 9999L));
        var status = query.list().getFirst().status();
        assertThat(status.state()).isEqualTo("fresh");
        assertThat(status.eventAgeSeconds()).isEqualTo(nest ? 6L : 901L);
        assertThat(status.aggregation()).isEqualTo(nest ? null : "max-input-table-event-age");

        lag(store, nest ? Map.of("orders", 1L, "customers", 900L) : Map.of("assembled", 5L, "orders", 1L));
        assertThat(query.list().getFirst().status().reason()).isEqualTo("measurement-unavailable");
    }

    @Test
    void aNestViewUsesItsConfirmedOutputEventInsteadOfSiblingTableMetrics() {
        var store = sources();
        pipeline(store, """
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                serve:
                  from: [assembled, customers]
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """);
        var clock = Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC);
        var query = catalog(store, clock);

        lag(store, Map.of("assembled", 5L, "customers", 900L));
        assertThat(query.list()).anySatisfy(row -> {
            assertThat(row.location().collection()).isEqualTo("out_orders");
            assertThat(row.status().state()).isEqualTo("fresh");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(6);
            assertThat(row.status().aggregation()).isNull();
        }).anySatisfy(row -> {
            assertThat(row.location().collection()).isEqualTo("out_customers");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(901);
            assertThat(row.status().aggregation()).isEqualTo("max-input-table-event-age");
        });

        lag(store, Map.of("customers", 900L, "orders", 1L));
        assertThat(query.list()).anySatisfy(row -> {
            assertThat(row.location().collection()).isEqualTo("out_orders");
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
            assertThat(row.status().eventAgeSeconds()).isNull();
        });
    }

    @Test
    void viewsSharingANestStreamRequireEvidenceForTheirOwnTarget() {
        var store = sources();
        pipeline(store, """
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                serve:
                  from: [assembled, customers]
                  sync:
                    - {id: first, source: target, rename: {prefix: first_}}
                    - {id: second, source: target, rename: {prefix: second_}}
                """);
        lag(store, Map.of("assembled", 5L, "orders", 10L, "customers", 900L));
        var rows = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list();
        assertThat(rows.stream().filter(row -> row.location().collection().endsWith("_orders")).toList())
                .hasSize(2).allSatisfy(row -> {
                    assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                    assertThat(row.status().eventAgeSeconds()).isNull();
                });
    }

    @ParameterizedTest
    @CsvSource({"managed, mongodb://localhost/views, 'uri: mongodb://localhost/views', combined, true",
            "target, mongodb://localhost/views, 'uri: \"mongodb://sink:secret@LOCALHOST:27017/views?authSource=admin\"', combined, true",
            "target, mongodb://localhost/views, 'isUri: false, host: LOCALHOST:27017, database: views', combined, true",
            "target, mongodb://localhost/views, 'uri: \"mongodb://otherhost,localhost/views\"', combined, true",
            "target, mongodb://localhost/views, 'uri: mongodb://localhost/dest', combined, false",
            "target, mongodb://localhost/views, 'uri: mongodb://otherhost/views', combined, false",
            "managed, mongodb://localhost/views, 'uri: mongodb://localhost/views', copied, false",
            "target, mongodb+srv://views.example.invalid/views, 'uri: mongodb+srv://VIEWS.EXAMPLE.INVALID/views', combined, true",
            "target, mongodb+srv://views.example.invalid/views, 'uri: \"mongodb+srv://views.example.invalid/views?srvServiceName=other\"', combined, false"})
    void aNestViewRequiresExclusiveWritesToItsStoreAndCollection(
            String syncStore, String viewUri, String syncConfig, String syncCollection, boolean shared) {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: target
                connector: mongodb
                config: {%s}
                """.formatted(syncConfig)));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: managed
                metadata: {labels: {store: "true"}}
                connector: mongodb
                config: {uri: "%s"}
                """.formatted(viewUri)));
        var pipeline = pipeline(store, """
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                view: {id: combined, from: assembled, primary_key: id}
                serve:
                  from: customers
                  sync: [{id: sink, source: %s, rename: {map: {customers: %s}}}]
                """.formatted(syncStore, syncCollection));
        var bindings = buildViewFixture(store, pipeline);
        assertThat(bindings.get("combined")).containsEntry("assembled", "combined");
        assertThat(bindings.get("sink")).containsEntry("customers", syncCollection);
        lag(store, Map.of("assembled", 5L, "orders", 1L, "customers", 900L));
        var rows = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list();

        assertThat(rows).hasSize(2).anySatisfy(row -> {
            assertThat(row.id()).isEqualTo("p:combined");
            assertThat(row.location().collection()).isEqualTo("combined");
            assertThat(row.location().storeId()).isEqualTo("managed");
            if (shared) {
                assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                assertThat(row.status().eventAgeSeconds()).isNull();
            } else {
                assertThat(row.status().reason()).isEqualTo("observed");
                assertThat(row.status().eventAgeSeconds()).isEqualTo(6);
            }
        }).anySatisfy(row -> {
            assertThat(row.id()).isEqualTo("p:sink:customers");
            assertThat(row.location().collection()).isEqualTo(syncCollection);
            assertThat(row.location().storeId()).isEqualTo(syncStore);
            assertThat(row.status().eventAgeSeconds()).isEqualTo(901);
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"orders", "forwarded"})
    void aPassthroughNestUsesTheStreamItsSinkConfirms(String root) {
        var store = sources();
        var pipeline = pipeline(store, """
                transforms:
                  - {id: forwarded, type: nest, from: {o: orders}, root: {from: o, key: [id]}}
                  - {id: materialized, type: nest, from: {input: %s}, root: {from: input, key: [id]}}
                view: {id: combined, from: materialized, primary_key: id}
                """.formatted(root));
        assertThat(buildViewFixture(store, pipeline).get("combined")).containsEntry("orders", "combined");
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));

        lag(store, Map.of("orders", 5L, "materialized", 900L));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.status().reason()).isEqualTo("observed");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(6);
        });

        lag(store, Map.of("materialized", 900L));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
            assertThat(row.status().eventAgeSeconds()).isNull();
        });
    }

    @Test
    void aPassthroughNestRequiresAnExclusiveSinkForItsRootStream() {
        var store = sources();
        pipeline(store, """
                transforms:
                  - {id: forwarded, type: nest, from: {o: orders}, root: {from: o, key: [id]}}
                view: {id: combined, from: forwarded, primary_key: id}
                serve:
                  from: orders
                  sync: [{id: sink, source: target}]
                """);
        lag(store, Map.of("orders", 5L, "forwarded", 900L));
        var rows = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list();

        assertThat(rows).anySatisfy(row -> {
            assertThat(row.id()).isEqualTo("p:combined");
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
            assertThat(row.status().eventAgeSeconds()).isNull();
        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"orders", "customers"})
    void aPassthroughNestCountsEveryStreamForwardedByAnotherSink(String root) {
        var store = sources();
        var pipeline = pipeline(store, """
                transforms:
                  - {id: selected, type: nest, from: {one: %s}, root: {from: one, key: [id]}}
                  - {id: merged, type: union, from: [orders, customers]}
                  - {id: forwarded, type: nest, from: {both: merged}, root: {from: both, key: [id]}}
                view: {id: combined, from: selected, primary_key: id}
                serve:
                  from: forwarded
                  sync: [{id: sink, source: target}]
                """.formatted(root));
        var bindings = buildViewFixture(store, pipeline);
        assertThat(bindings.get("combined")).containsEntry(root, "combined");
        assertThat(bindings.get("sink")).containsKeys("orders", "customers");
        lag(store, Map.of("orders", 5L, "customers", 20L));
        assertThat(catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list())
                .filteredOn(row -> row.id().equals("p:combined")).singleElement().satisfies(row -> {
                    assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                    assertThat(row.status().eventAgeSeconds()).isNull();
                });
    }

    @Test
    void aNestViewWaitsForLookupSnapshotDeliveryEvenWithoutAnEstimate() {
        var store = sources();
        var pipeline = pipeline(store, """
                transforms:
                  - id: assembled
                    type: nest
                    from: {o: orders, c: customers}
                    root:
                      from: o
                      key: [id]
                      embed: [{from: c, on: {id: customer_id}, as: object, path: customer}]
                view: {id: combined, from: assembled, primary_key: id}
                """);
        buildViewFixture(store, pipeline);
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var landed = new TableSnapshot(5, 5L, 100, true);

        lag(store, Map.of("assembled", 5L), Map.of("orders", landed,
                "customers", new TableSnapshot(2, null, null, false)));
        var loading = query.list().getFirst().status();
        assertThat(loading.state()).isEqualTo("loading");
        assertThat(loading.reason()).isEqualTo("snapshot-loading");
        assertThat(loading.percent()).isNull();
        assertThat(loading.eventAgeSeconds()).isNull();

        lag(store, Map.of("assembled", 5L), Map.of("orders", landed, "customers", landed,
                "unrelated", new TableSnapshot(2, null, null, false)));
        var fresh = query.list().getFirst().status();
        assertThat(fresh.state()).isEqualTo("fresh");
        assertThat(fresh.eventAgeSeconds()).isEqualTo(6);
    }

    @Test
    void sameNamedTablesInDifferentSourcesRequireTheirOriginalQualifiedMeasurement() {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: second
                connector: mongodb
                config: {uri: "mongodb://localhost/second"}
                tables: [orders]
                """));
        var pipeline = (PipelineResource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, second]
                serve:
                  from: [src.orders, second.orders]
                  sync: [{id: sink, source: target, rename: {map: {src.orders: first_orders, second.orders: second_orders}}}]
                """);
        store.artifacts().save(pipeline);
        lag(store, Map.of("orders", 5L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        assertThat(query.list()).hasSize(2).allSatisfy(row -> {
            assertThat(row.status().eventAgeSeconds()).isNull();
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
        });
        lag(store, Map.of("src.orders", 1L, "second.orders", 900L));
        var rows = query.list();
        assertThat(rows.stream().filter(row -> row.location().collection().equals("first_orders")).findFirst().orElseThrow().status().eventAgeSeconds()).isEqualTo(2);
        assertThat(rows.stream().filter(row -> row.location().collection().equals("second_orders")).findFirst().orElseThrow().status().eventAgeSeconds()).isEqualTo(901);
    }

    @Test
    void aSingleTableSourceReferenceKeepsItsPhysicalInputThroughAViewAlias() {
        var store = mixedSourceStore("[orders]");
        var pipeline = pipeline(store, """
                view: {id: managed, from: src, primary_key: id}
                serve: {from: managed, sync: [{id: sink, source: target}]}
                """);
        var resources = store.artifacts().list().stream().collect(java.util.stream.Collectors.toMap(io.tapstate.core.model.Resource::id, value -> value));
        var description = new StoreBackedPipelineOutputNames(store, false).describe(pipeline, resources);
        assertThat(description.names().outputs()).hasSize(2);
        assertThat(description.inputs().values()).allSatisfy(inputs ->
                assertThat(inputs).containsExactly(new PipelineInputs.Input("src", "orders")));
        lag(store, Map.of("orders", 7L));
        assertThat(catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list())
                .allSatisfy(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(8));
    }

    @Test
    void aPendingSiblingDoesNotHideTheKnownAlias() {
        var store = mixedSourceStore("[orders, '/src[.]orders/']");
        pipeline(store, "serve: {from: src.orders, sync: [{source: target, rename: {map: {src.orders: archive}}}]}");
        assertThat(catalog(store, Clock.fixed(LAG_AT, ZoneOffset.UTC)).list())
                .extracting(row -> row.location().collection()).containsExactly("archive");
    }

    @Test
    void hiddenCaptureCannotOwnTheSelectedSnapshot() {
        var store = mixedSourceStore("[orders, src.orders, src.src.orders]");
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: peer\nconnector: mongodb\ntables: [orders]"));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, peer]
                serve: {from: [src.orders, peer.orders, src.src.src.orders], sync: [{source: target, rename: {map: {peer.orders: sibling}}}]}
                """));
        lag(store, Map.of("src.src.orders", 3L, "src.src.src.orders", 900L),
                Map.of("src.src.orders", new TableSnapshot(5, 5L, 100, true),
                        "src.src.src.orders", new TableSnapshot(2, null, null, false)));
        assertThat(catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list())
                .filteredOn(row -> row.location().collection().equals("src.src.orders")).singleElement().satisfies(row -> {
                    assertThat(row.status().reason()).isEqualTo("observed");
                    assertThat(row.status().eventAgeSeconds()).isEqualTo(4L);
                });
    }

    @Test
    void qualifiedStreamMeasurementsSurviveRepeatedDottedNames() {
        var store = sources();
        for (String id : List.of("src", "peer")) store.artifacts().save(new DslParser().parse(
                "version: tapstate/v1\nkind: source\nid: " + id + "\nconnector: mongodb\ntables: [orders, src.orders]"));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, peer]
                serve: {from: [src, peer], sync: [{source: target, rename: {map: {peer.orders: b, src.src.orders: c, peer.src.orders: d}}}]}
                """));
        lag(store, Map.of("src.orders", 1L, "peer.orders", 2L, "src.src.orders", 3L, "peer.src.orders", 4L));
        assertThat(catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list())
                .extracting(row -> row.status().eventAgeSeconds()).containsExactlyInAnyOrder(2L, 3L, 4L, 5L);
    }

    @Test
    void pendingDottedSiblingCannotDonateItsNameToAnUnqualifiedTable() {
        var store = mixedSourceStore("[orders, '/src[.]orders/']");
        pipeline(store, "serve: {from: src, sync: [{source: target, rename: {prefix: live_, literalTables: [src.orders], map: {src.orders: archive}}}]}");
        var result = catalog(store, Clock.fixed(LAG_AT, ZoneOffset.UTC)).catalog();
        assertThat(result.unresolved()).isNotEmpty();
        assertThat(result.items()).extracting(row -> row.location().collection()).containsExactly("live_orders");
    }

    @Test
    void catalogIsolatesConflictingDiscoveredLandings() {
        var store = mixedSourceStore("[old_orders, orders, customers]");
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target, rename: {replace: {from: old_, to: ''}}}]
                """);
        lag(store, Map.of("old_orders", 2L, "orders", 6L, "customers", 4L));
        var result = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
        assertThat(result.unresolved()).singleElement().satisfies(problem ->
                assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION.code()));
        assertThat(result.items()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("customers");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(5L);
        });
    }

    @Test
    void dottedLiteralAndSiblingHaveIndependentCatalogHealthAndLag() {
        var store = mixedSourceStore("[orders, src.orders]");
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target, rename: {map: {src.orders: special}, literalTables: [src.orders], prefix: live_}}]
                """);
        lag(store, Map.of("orders", 1L, "src.orders", 900L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var rows = query.list();
        assertThat(rows).extracting(row -> row.id()).containsExactlyInAnyOrder("p:sink:orders", "p:sink:src.orders");
        assertThat(rows).allSatisfy(row -> {
            var plain = row.id().equals("p:sink:orders");
            assertThat(row.location().collection()).isEqualTo(plain ? "live_orders" : "special");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(plain ? 2L : 901L);
            assertThat(query.healthTarget("p", row.id()).orElseThrow().view().location()).isEqualTo(row.location());
        });
        lag(store, Map.of("src.orders", 77L));
        assertThat(query.list()).allSatisfy(row -> {
            if (row.id().equals("p:sink:orders")) {
                assertThat(row.status().eventAgeSeconds()).isNull();
                assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
            } else assertThat(row.status().eventAgeSeconds()).isEqualTo(78L);
        });
        lag(store, Map.of("orders", 5L, "src.orders", 90L),
                Map.of("src.orders", new TableSnapshot(2, null, null, false)));
        assertThat(query.list()).allSatisfy(row -> {
            if (row.id().equals("p:sink:orders")) assertThat(row.status().eventAgeSeconds()).isEqualTo(6L);
            else assertThat(row.status().reason()).isEqualTo("snapshot-loading");
        });
    }

    @Test
    void collidingPhysicalTargetsKeepEveryContributingInputMeasurement() {
        var store = sources();
        var pipeline = pipeline(store, """
                serve:
                  from: [orders, customers]
                  sync: [{id: sink, source: target, rename: {map: {orders: combined, customers: combined}}}]
                """);
        var resources = store.artifacts().list().stream().collect(java.util.stream.Collectors.toMap(io.tapstate.core.model.Resource::id, value -> value));
        var description = new StoreBackedPipelineOutputNames(store, false).describe(pipeline, resources);
        assertThat(description.names().outputs()).singleElement().satisfies(output -> {
            assertThat(output.identity()).isEqualTo("sink:orders");
            assertThat(description.inputs().get(output.identity())).containsExactlyInAnyOrder(
                    new PipelineInputs.Input("src", "orders"), new PipelineInputs.Input("src", "customers"));
        });
        lag(store, Map.of("orders", 1L, "customers", 900L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        assertThat(query.list()).singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(901));
        lag(store, Map.of("orders", 1L));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.status().eventAgeSeconds()).isNull();
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
        });
    }

    @Test
    void anUnavailableDisjointBranchDoesNotHideAProvenOutputButPossibleCollisionsDo() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/customer.*/"]
                """));
        String definition = """
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, unknown]
                serve:
                  from: [src.orders, unknown]
                  sync: [{id: sink, source: target, rename: %s}]
                """;
        store.artifacts().save(parser.parse(definition.formatted("{prefix: out_}")));
        lag(store, Map.of("src.orders", 7L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        assertThat(query.catalog().unresolved()).hasSize(1);
        assertThat(query.list()).singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(8));
        store.artifacts().save(parser.parse(definition.formatted("{prefix: out_, map: {customers: distinct, unknown.customers: out_orders}}")));
        assertThat(query.list()).singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(8));
        for (String rule : List.of("{prefix: out_, map: {unknown.customers: out_orders}}",
                "{prefix: out_, replace: {from: customer_, to: ''}}")) {
            store.artifacts().save(parser.parse(definition.formatted(rule)));
            assertUncertainOrders(query.catalog(), ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED.code(), "source");
        }

        var schemas = mock(SchemaStore.class, delegatesTo(store.schemas()));
        var broken = mock(StorePort.class, delegatesTo(store));
        doReturn(schemas).when(broken).schemas();
        doThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "unknown", "field", "schema"), null))
                .when(schemas).get("unknown");
        var failed = catalog(broken, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
        assertUncertainOrders(failed, IoError.DOCUMENT_UNREADABLE.code(), "id");
        assertThat(failed.unresolved()).singleElement().satisfies(problem ->
                assertThat(problem.params()).containsEntry("id", "unknown").containsEntry("field", "schema"));
        verify(schemas).get("unknown");

        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("customer_lines",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        var recovered = query.catalog();
        assertThat(recovered.unresolved()).isEmpty();
        assertThat(recovered.items()).extracting(row -> row.location().collection())
                .containsExactlyInAnyOrder("out_orders", "out_lines");
        assertThat(recovered.items()).filteredOn(row -> row.location().collection().equals("out_orders"))
                .singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(8));
    }

    private static void assertUncertainOrders(ViewCatalogService.Catalog report, String code, String argument) {
        assertThat(report.unresolved()).singleElement().satisfies(problem -> {
            assertThat(problem.pipelineId()).isEqualTo("p");
            assertThat(problem.code()).isEqualTo(code);
            assertThat(problem.params()).containsEntry(argument, "unknown");
        });
        assertThat(report.items()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("out_orders");
            assertThat(row.status().eventAgeSeconds()).isNull();
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
        });
    }

    @Test
    void anUnavailableSeparateViewCannotInvalidateAnIndependentSync() {
        for (String caseRule : List.of("", "case: lower, ")) {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/customer.*/"]
                """));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, unknown]
                view: {id: managed, from: unknown.customers, primary_key: id}
                serve:
                  from: src.orders
                  sync: [{id: sink, source: target, rename: {%sprefix: out_, map: {unknown.customers: out_orders}}}]
                """.formatted(caseRule)));
        lag(store, Map.of("src.orders", 7L));
        assertThat(catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).list()
                .stream().filter(row -> row.location().collection().equals("out_orders")).toList())
                .singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(8));
        }
    }

    @Test
    void anUnresolvedQualifiedJoinCannotHideBehindACollidingKnownTarget() {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/order.*/"]
                """));
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, unknown]
                transforms:
                  - id: assembled
                    type: join
                    from: {o: unknown.orders, c: src.orders}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                serve:
                  from: [src.orders, assembled]
                  sync: [{id: sink, source: target, rename: {map: {src.orders: unknown.orders}}}]
                """));
        lag(store, Map.of("src.orders", 7L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("unknown.orders");
            assertThat(row.status().eventAgeSeconds()).isNull();
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
        });
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        lag(store, Map.of("src.orders", 7L, "unknown.orders", 900L));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("unknown.orders");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(901);
        });
    }

    private static final Instant LAG_AT = Instant.parse("2026-10-29T00:00:00Z");
    private static void lag(InMemoryStorePort store, Map<String, Long> tables) {
        lag(store, tables, Map.of());
    }

    private static void lag(InMemoryStorePort store, Map<String, Long> tables, Map<String, TableSnapshot> snapshot) {
        var points = tables.entrySet().stream().map(entry -> MetricPoint.reading(
                Map.of(MetricAttributes.PIPELINE_ID, "p", MetricAttributes.TABLE_ID, entry.getKey()), LAG_AT, entry.getValue())).toList();
        store.observations().save(new Observation("p", PipelineState.RUNNING, Map.of(), snapshot, Map.of(), null, LAG_AT,
                List.of(new MetricFact("tapstate.pipeline.lag", MetricType.GAUGE, "s", points))));
    }

    private static Map<String, Map<String, String>> buildViewFixture(InMemoryStorePort store, PipelineResource pipeline) {
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: views
                connector: mongodb
                config: {uri: "mongodb://localhost/default_views"}
                """));
        io.tapstate.core.dsl.Workspace.of(store.artifacts().list());
        var fields = List.of(new io.tapstate.spi.store.SourceField("id", "long"),
                new io.tapstate.spi.store.SourceField("customer_id", "long"));
        var tables = List.of("orders", "customers").stream()
                .map(table -> new io.tapstate.spi.store.SourceTable(table, fields, List.of("id"), List.of())).toList();
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(tables)));
        OpenRingGenerations.forSources(store, "src");
        Map<String, Map<String, String>> bindings = new java.util.HashMap<>();
        var binder = new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(
                    String connector, Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode,
                    io.tapstate.spi.sink.DdlPolicy ddl, io.tapstate.spi.sink.TargetTable target,
                    io.tapstate.core.model.PipelineNode node) {
                throw new AssertionError("Expected a stream-keyed binding");
            }

            @Override
            public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(
                    String connector, Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode,
                    io.tapstate.spi.sink.DdlPolicy ddl, Map<String, io.tapstate.spi.sink.TargetTable> targets,
                    io.tapstate.core.model.PipelineNode node) {
                var collections = new java.util.HashMap<String, String>();
                targets.forEach((stream, target) -> collections.put(stream, target.name()));
                bindings.put(node.nodeId(), collections);
                return () -> null;
            }
        };
        new StoreBackedDagSource(store, binder).dagFor(pipeline.id());
        return bindings;
    }

    private static InMemoryStorePort sources() {
        var store = new InMemoryStorePort();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mongodb
                mode: cdc
                config: {uri: "mongodb://localhost/input"}
                tables: [orders, customers]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: target
                connector: mongodb
                config: {uri: "mongodb://localhost/dest"}
                """));
        return store;
    }

    private static PipelineResource pipeline(InMemoryStorePort store, String body) {
        var pipeline = (PipelineResource) new DslParser().parse(
                "version: tapstate/v1\nkind: pipeline\nid: p\nsource: src\n" + body);
        store.artifacts().save(pipeline);
        return pipeline;
    }

    private static ViewCatalogService catalog(InMemoryStorePort store) { return catalog(store, Clock.systemUTC()); }

    private static ViewCatalogService catalog(StorePort store, Clock clock) {
        var artifacts = new ArtifactQueryService(store.artifacts());
        var browser = new DataBrowserService(store.artifacts(), store.schemas(), config -> List.of(),
                (config, collection) -> new DataBrowserTableInfo(7L, 42L, 6L),
                (config, query) -> { throw new AssertionError("must not read rows"); },
                (config, request, listener) -> { throw new AssertionError("must not follow rows"); });
        return new ViewCatalogService(artifacts, new PipelineObservationQueryService(artifacts, store.observations()),
                browser, new StoreBackedPipelineOutputNames(store, false), clock);
    }

    private static void discoverOrdersAndCustomers(InMemoryStorePort store) {
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("orders", List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of()),
                        new io.tapstate.spi.store.SourceTable("customers", List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
    }
}
