package io.tapstate.app;

import io.tapstate.control.core.*;
import io.tapstate.core.dsl.DslParser;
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
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                    new io.tapstate.spi.store.SourceModel(List.of(
                            new io.tapstate.spi.store.SourceTable("orders", List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of()),
                            new io.tapstate.spi.store.SourceTable("customers", List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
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

    @Test
    void clearedRulesKeepDiscoveredTargets() {
        var store = mixedSourceStore("[orders, '/old_.*/']");
        var names = List.of("orders", "old_items");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(names.stream().map(name -> new io.tapstate.spi.store.SourceTable(name,
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())).toList())));
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null, resolver);
        for (String rule : List.of(", rename: {prefix: live_}", "", ", rename: {}")) {
            var flow = pipeline(store, "serve: {from: src, sync: [{id: sink, source: target" + rule + "}]}\n");
            var expected = rule.contains("prefix") ? List.of("live_orders", "live_old_items") : names;
            assertThat(new StoreBackedDagSource(store).writeTargets(flow)).extracting(t -> t.table())
                    .containsExactlyElementsOf(expected);
            for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
                assertThat(view.outputTargets().outputs()).extracting(t -> t.table()).containsExactlyElementsOf(expected);
                assertThat(view.dag().nodes()).filteredOn(n -> n.type().equals("target")).singleElement()
                        .satisfies(node -> assertThat(node.tableRefs()).containsExactlyElementsOf(expected));
            }
        }
    }

    private static InMemoryStorePort mixedSourceStore(String selectors) {
        var store = sources();
        store.artifacts().save(new DslParser().parse("version: tapstate/v1\nkind: source\nid: src\nconnector: mongodb\nmode: cdc\ntables: "
                + selectors + "\n"));
        return store;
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
    void explicitDottedRoutesReservePhysicalNamesBeforeDiscovery() {
        var store = mixedSourceStore("[orders, \"/src[.]orders/\"]");
        var pipeline = pipeline(store, """
                serve:
                  from: [src.orders, src.src.orders]
                  sync: [{id: sink, source: target, rename: {map: {src.orders: special}, prefix: live_}}]
                """);
        var dag = new StoreBackedDagSource(store);
        var partial = dag.outputNameResult(pipeline);
        assertThat(partial.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("live_orders");
        assertThat(partial.unresolved()).anySatisfy(problem -> {
            assertThat(problem.code()).isEqualTo("TS0360004");
            assertThat(problem.params()).containsEntry("source", "src");
        });
        assertThatThrownBy(() -> new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .isInstanceOfSatisfying(TapstateException.class,
                        error -> assertThat(error.code().code()).isEqualTo("TS0360004"));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        lag(store, Map.of("src.orders", 77L));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("live_orders");
            assertThat(row.status().eventAgeSeconds()).isNull();
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
        });
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 2L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("orders", List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of()),
                        new io.tapstate.spi.store.SourceTable("src.orders", List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))));
        var complete = dag.outputNameResult(pipeline);
        assertThat(complete.outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactly("live_orders", "special");
        assertThat(complete.unresolved()).isEmpty();
        lag(store, Map.of("orders", 5L, "src.orders", 77L));
        assertThat(query.list()).hasSize(2).allSatisfy(row ->
                assertThat(row.status().eventAgeSeconds()).isEqualTo(
                        row.location().collection().equals("live_orders") ? 6L : 78L));
        assertThat(new StoreBackedPipelineWriteTargets(store).of(pipeline))
                .extracting(PipelineWriteTargets.WriteTarget::table).containsExactly("live_orders", "special");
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
    void qualifiedJoinReplacementReachesTheCatalogAndWriter() {
        var target = assertQualifiedJoin(", rename: {replace: {from: right.orders, to: summary}},"
                + " match_fields_by_table: {summary: [id]}", "summary");
        assertThat(target.matchFields()).containsExactly("id");
    }

    @Test
    void generatedJoinQualificationCannotConsumeALiteralOnlyOverride() {
        assertQualifiedJoin(", rename: {map: {right.orders: archive}, literalTables: [right.orders], prefix: live_}",
                "live_right.orders");
    }

    @Test
    void directAndJoinedFactHaveSeparateHealthAndLag() {
        var store = sources();
        var parser = new DslParser();
        for (String id : List.of("left", "right")) {
            store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mongodb\ntables: [orders]\n"));
        }
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [left, right]
                transforms:
                  - id: shaped
                    type: join
                    from: {o: right.orders, c: left.orders}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                serve:
                  from: [right.orders, shaped]
                  sync: [{id: sink, source: target, rename: {replace: {from: right.orders, to: summary}}}]
                """));
        lag(store, Map.of("right.orders", 1L, "left.orders", 900L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var rows = query.list();
        assertThat(rows).extracting(row -> row.id()).hasSize(2).doesNotHaveDuplicates();
        assertThat(rows).extracting(row -> row.location().collection()).containsExactlyInAnyOrder("orders", "summary");
        assertThat(rows).allSatisfy(row -> {
            assertThat(query.healthTarget("p", row.id()).orElseThrow().view().location()).isEqualTo(row.location());
            assertThat(row.status().eventAgeSeconds()).isEqualTo(row.location().collection().equals("orders") ? 2L : 901L);
        });
    }

    @Test
    void qualifiedJoinKeepsItsExistingDefaultWriteAddress() {
        assertQualifiedJoin("", "right.orders");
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

    private static io.tapstate.spi.sink.TargetTable assertQualifiedJoin(String rename, String expected) {
        return assertQualifiedOutput("""
                  - id: shaped
                    type: join
                    from: {o: right.orders, c: left.orders}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                """, rename, expected);
    }

    @Test
    void aViewOnAnotherSourceQualifiesTheJoinFactForTheWriter() {
        var target = assertQualifiedOutput("""
                  - id: shaped
                    type: join
                    from: {o: right.orders, c: right.customers}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                """, ", rename: {replace: {from: right.orders, to: summary}}, match_fields_by_table: {summary: [id]}",
                "summary", true);
        assertThat(target.matchFields()).containsExactly("id");
    }

    private static io.tapstate.spi.sink.TargetTable assertQualifiedOutput(String transform, String rename, String expected) {
        return assertQualifiedOutput(transform, rename, expected, false);
    }

    private static io.tapstate.spi.sink.TargetTable assertQualifiedOutput(String transform, String rename, String expected,
            boolean separateView) {
        var store = sources();
        if (separateView) {
            store.artifacts().save(new io.tapstate.core.model.SourceResource(
                    ViewTargetResolver.STATE_STORE_SOURCE_ID, null, "mongodb",
                    Map.of("uri", "mongodb://localhost/views"), null, null, null, null));
            transform += "view: {id: separate, from: left.orders, primary_key: id}\n";
        }
        var parser = new DslParser();
        for (String id : List.of("left", "right")) {
            store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mongodb\ntables: "
                    + (separateView && id.equals("right") ? "[orders, customers]" : "[orders]") + "\n"));
        }
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: joined
                source: [left, right]
                transforms:
                %sserve:
                  from: shaped
                  sync: [{id: sink, source: target%s}]
                """.formatted(transform, rename));
        assertThat(new StoreBackedDagSource(store).outputNames(pipeline)).hasSize(separateView ? 2 : 1)
                .anySatisfy(output -> assertThat(output.table()).isEqualTo(expected));
        store.artifacts().save(pipeline);
        for (String source : List.of("left", "right")) {
            var names = separateView && source.equals("right") ? List.of("orders", "customers") : List.of("orders");
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel(source, "mongodb", 0L,
                    new io.tapstate.spi.store.SourceModel(names.stream().map(name -> new io.tapstate.spi.store.SourceTable(name,
                            List.of(new io.tapstate.spi.store.SourceField("id", "INT", io.tapstate.core.common.TapstateType.INT64, null)),
                            List.of("id"), List.of())).toList())));
        }
        var written = new StoreBackedPipelineWriteTargets(store).of(pipeline);
        if (!separateView) assertThat(written).hasSize(1);
        assertThat(written).anySatisfy(target -> assertThat(target.table()).isEqualTo(expected));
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
        if (!separateView) assertThat(bound).containsOnlyKeys("shaped");
        assertThat(bound.get("shaped").name()).isEqualTo(expected);
        return bound.get("shaped");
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
    void aNestThatAssemblesRowsStillConflictsWithItsDirectRootInTheCatalog() {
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
                serve:
                  from: [orders, assembled]
                  sync: [{id: sink, source: target, rename: {prefix: live_}}]
                """);
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).isEmpty();
        assertThat(result.unresolved()).singleElement().satisfies(problem ->
                assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION.code()));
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
    void aMissingBindingReservesItsDeclaredDottedNameBeforeItHasAnyVertices() {
        for (String inputs : List.of("[src, unknown]", "[unknown, src]")) {
            var store = mixedSourceStore("[orders]");
            var pipeline = partialPipeline(store, """
                    serve:
                      from: %s
                      sync: [{id: sink, source: target, rename: {map: {src.orders: special}, prefix: live_}}]
                    """.formatted(inputs), "orders");
            store.artifacts().save(new DslParser().parse("""
                    version: tapstate/v1
                    kind: source
                    id: unknown
                    connector: mongodb
                    mode: cdc
                    tables: [src.orders]
                    """));
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 1L,
                    new io.tapstate.spi.store.SourceModel(List.of())));
            var dag = new StoreBackedDagSource(store);
            var before = dag.outputNameResult(pipeline);
            assertThat(before.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("live_orders");
            assertThat(before.unresolved()).anySatisfy(issue -> assertThat(issue.params()).containsEntry("source", "unknown"));
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 2L,
                    new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("src.orders",
                            List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))));
            var after = dag.outputNameResult(pipeline);
            assertThat(after.outputs()).containsAll(before.outputs());
            assertThat(after.outputs()).extracting(PipelineOutputNames.Output::table)
                    .containsExactlyInAnyOrder("live_orders", "special");
            assertThat(after.unresolved()).isEmpty();
        }
    }

    @Test
    void declaredDottedMeasurementsStayReservedWhileTheSiblingIsMissing() {
        var store = mixedSourceStore("[orders, src.orders]");
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target, rename: {map: {src.orders: special}, prefix: live_}}]
                """);
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 2L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "integer")), List.of("id"), List.of())))));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        lag(store, Map.of("src.orders", 77L), Map.of("src.orders", new TableSnapshot(2, null, null, false)));
        assertThat(query.list()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("live_orders");
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
            assertThat(row.status().eventAgeSeconds()).isNull();
        });
        lag(store, Map.of("orders", 5L, "src.orders", 77L));
        assertThat(query.list()).singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(6L));
    }

    @Test
    void invalidDottedLandingCannotSupplyFreshnessForItsHealthySibling() {
        var store = mixedSourceStore("[orders, src.orders]");
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target, rename: {replace: {from: src.orders, to: ''}}}]
                """);
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        lag(store, Map.of("src.orders", 77L));
        var result = query.catalog();
        assertThat(result.unresolved()).singleElement().satisfies(problem -> {
            assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code());
            assertThat(problem.params()).containsEntry("value", "src.orders");
        });
        assertThat(result.items()).singleElement().satisfies(row -> {
            assertThat(row.location().collection()).isEqualTo("orders");
            assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
        });
        lag(store, Map.of("orders", 5L, "src.orders", 90L),
                Map.of("src.orders", new TableSnapshot(2, null, null, false)));
        assertThat(query.list()).singleElement().satisfies(row ->
                assertThat(row.status().eventAgeSeconds()).isEqualTo(6L));
    }

    @Test
    void dottedLiteralAndSiblingHaveIndependentCatalogHealthAndLag() {
        var store = mixedSourceStore("[orders, src.orders]");
        pipeline(store, """
                serve:
                  from: src
                  sync: [{id: sink, source: target, rename: {map: {src.orders: special}, prefix: live_}}]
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
    void aBlankDiscoveredReplacementIsIsolatedFromHealthyCatalogEntries() {
        var store = sources();
        pipeline(store, """
                serve:
                  from: src.orders
                  sync: [{id: sink, source: target}]
                """);
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: dynamic
                connector: mongodb
                tables: ["/old_.*/"]
                """));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("dynamic", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of("old_", "old_lines").stream()
                        .map(name -> new io.tapstate.spi.store.SourceTable(name,
                                List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of()))
                        .toList())));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: bad
                source: dynamic
                serve:
                  from: dynamic
                  sync: [{id: sink, source: target, rename: {replace: {from: old_, to: ''}}}]
                """));
        var result = catalog(store).catalog();
        assertThat(result.items()).extracting(row -> row.pipelineId() + "." + row.location().collection())
                .containsExactlyInAnyOrder("p.orders", "bad.lines");
        assertThat(result.unresolved()).singleElement().satisfies(problem -> {
            assertThat(problem.pipelineId()).isEqualTo("bad");
            assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code());
            assertThat(problem.params()).containsEntry("expected", "a non-blank target table name")
                    .containsEntry("path", "serve.sync.rename").containsEntry("value", "old_");
        });
    }

    @Test
    void aMissingJoinFactUsesOnlyTheQualificationItWouldReceiveOnDiscovery() {
        for (String target : List.of("src.orders", "orders")) {
            var store = mixedSourceStore("[old_orders, items]");
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 1L,
                    new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("items",
                            List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())))));
            pipeline(store, """
                    transforms:
                      - id: assembled
                        type: join
                        from: {o: src.old_orders, i: src.items}
                        engine: builtin
                        sql: SELECT o.id FROM o LEFT JOIN i ON o.id = i.id
                    serve:
                      from: [src.items, assembled]
                      sync: [{id: sink, source: target, rename: {replace: {from: old_, to: ''}, map: {items: %s}}}]
                    """.formatted(target));
            lag(store, Map.of("items", 7L));
            var result = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
            assertThat(result.unresolved()).anySatisfy(problem -> {
                assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
                assertThat(problem.params()).containsEntry("table", "old_orders");
            });
            assertThat(result.items()).singleElement().satisfies(row -> {
                assertThat(row.location().collection()).isEqualTo(target);
                if (target.equals("orders")) assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                else assertThat(row.status().eventAgeSeconds()).isEqualTo(8L);
            });
        }
    }

    @Test
    void anUnselectedDottedDeclarationDoesNotReserveAnotherBindingsMeasurements() {
        var store = mixedSourceStore("[orders]");
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: peer
                connector: mongodb
                mode: cdc
                tables: [orders, src.orders]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, peer]
                serve:
                  from: [src, peer.orders]
                  sync: [{id: sink, source: target, rename: {map: {peer.orders: peer_orders}}}]
                """));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var ages = Map.of("src.orders", 7L, "peer.orders", 16L);
        lag(store, ages);
        assertThat(query.list()).hasSize(2).anySatisfy(row -> {
            assertThat(row.location().collection()).isEqualTo("orders");
            assertThat(row.status().eventAgeSeconds()).isEqualTo(8L);
        });
        lag(store, ages, Map.of("src.orders", new TableSnapshot(2, 4L, 50, false)));
        assertThat(query.list()).anySatisfy(row -> {
            assertThat(row.location().collection()).isEqualTo("orders");
            assertThat(row.status().reason()).isEqualTo("snapshot-loading");
            assertThat(row.status().percent()).isEqualTo(50);
        });
    }

    @Test
    void aBlankSiblingDoesNotHideLagForADisjointMissingTable() {
        var store = mixedSourceStore("[old_items, '/old_.*/']");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of("old_", "old_orders").stream()
                        .map(name -> new io.tapstate.spi.store.SourceTable(name,
                                List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of()))
                        .toList())));
        lag(store, Map.of("old_orders", 7L));
        for (String target : List.of("items", "orders")) {
            pipeline(store, """
                    serve:
                      from: src
                      sync: [{id: sink, source: target, rename: {replace: {from: old_, to: ''}, map: {old_items: %s}}}]
                    """.formatted(target));
            var report = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
            assertThat(report.unresolved()).anySatisfy(problem -> {
                assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code());
                assertThat(problem.params()).containsEntry("path", "serve.sync.rename").containsEntry("value", "old_");
            }).anySatisfy(problem -> {
                assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
                assertThat(problem.params()).containsEntry("table", "old_items");
            });
            assertThat(report.items()).singleElement().satisfies(row -> {
                assertThat(row.location().collection()).isEqualTo("orders");
                if ("orders".equals(target)) assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                else assertThat(row.status().eventAgeSeconds()).isEqualTo(8);
            });
        }
    }

    @Test
    void missingPhysicalNamesAreNotReinterpretedAsQualifiedReferences() {
        var store = mixedSourceStore("[/orders/, src.orders]");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        lag(store, Map.of("orders", 7L));
        for (String replacement : List.of("archive_", "")) {
            pipeline(store, """
                    serve:
                      from: src
                      sync: [{id: sink, source: target, rename: {replace: {from: 'src.', to: '%s'}}}]
                    """.formatted(replacement));
            var report = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
            assertThat(report.unresolved()).singleElement().satisfies(problem -> {
                assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
                assertThat(problem.params()).containsEntry("table", "src.orders");
            });
            assertThat(report.items()).singleElement().satisfies(row -> {
                assertThat(row.location().collection()).isEqualTo("orders");
                if (replacement.isEmpty()) assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                else assertThat(row.status().eventAgeSeconds()).isEqualTo(8L);
            });
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void qualifiedDottedInputsHaveIndependentMeasurements(boolean blankSiblings) {
        var store = sources();
        var parser = new DslParser();
        for (String source : List.of("src", "peer")) {
            store.artifacts().save(parser.parse("""
                    version: tapstate/v1
                    kind: source
                    id: %s
                    connector: mongodb
                    mode: cdc
                    tables: ["/.*/"]
                    """.formatted(source)));
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel(source, "mongodb", 0L,
                    new io.tapstate.spi.store.SourceModel(List.of("orders", "src.orders").stream()
                            .map(name -> new io.tapstate.spi.store.SourceTable(name,
                                    List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of()))
                            .toList())));
        }
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, peer]
                serve:
                  from: [src, peer]
                  sync:
                    - id: sink
                      source: target
                      rename:
                        %s
                """.formatted(blankSiblings
                        ? "map: {peer.orders: peer_orders}\n        replace: {from: src.orders, to: ''}"
                        : "map: {peer.orders: peer_orders, src.src.orders: literal, peer.src.orders: peer_literal}")));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var ages = Map.of("src.orders", 7L, "peer.orders", 16L, "src.src.orders", 24L, "peer.src.orders", 31L);
        var expected = Map.of("orders", 8L, "peer_orders", 17L, "literal", 25L, "peer_literal", 32L);
        lag(store, ages);
        if (blankSiblings) assertThat(query.catalog().unresolved()).isNotEmpty().allSatisfy(problem -> {
            assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.ILLEGAL_VALUE.code());
            assertThat(problem.params()).containsEntry("value", "src.orders");
        });
        else assertThat(query.catalog().unresolved()).isEmpty();
        int size = blankSiblings ? 2 : 4;
        assertThat(query.list()).hasSize(size).allSatisfy(row ->
                assertThat(row.status().eventAgeSeconds()).isEqualTo(expected.get(row.location().collection())));
        lag(store, ages, Map.of("src.orders", new TableSnapshot(2, 4L, 50, false),
                "peer.orders", new TableSnapshot(1, 4L, 25, false),
                "src.src.orders", new TableSnapshot(3, 4L, 75, false),
                "peer.src.orders", new TableSnapshot(1, 5L, 20, false)));
        var progress = Map.of("orders", 50, "peer_orders", 25, "literal", 75, "peer_literal", 20);
        assertThat(query.list()).hasSize(size).allSatisfy(row -> {
            assertThat(row.status().reason()).isEqualTo("snapshot-loading");
            assertThat(row.status().percent()).isEqualTo(progress.get(row.location().collection()));
        });
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void finiteMissingSelectionsOnlyHideLagForPossibleRenameCollisions(boolean explicit) {
        var store = sources();
        store.artifacts().save(new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: src
                connector: mongodb
                mode: cdc
                config: {uri: "mongodb://localhost/input"}
                tables: %s
                """.formatted(explicit ? "[old_orders, old_items, old_returns]" : "[old_orders, old_items]")));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("old_orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        lag(store, Map.of("old_orders", 7L));
        for (String target : List.of("custom_lines", "orders")) {
            pipeline(store, """
                    serve:
                      from: %s
                      sync: [{id: sink, source: target, rename: {replace: {from: old_, to: ''}, map: {old_items: %s}}}]
                    """.formatted(explicit ? "[src.old_orders, src.old_items, src.old_returns]" : "src", target));
            var report = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
            assertThat(report.unresolved()).hasSize(explicit ? 2 : 1).allSatisfy(problem -> {
                assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
                assertThat(problem.params().get("table")).isIn("old_items", "old_returns");
            });
            assertThat(report.items()).singleElement().satisfies(row -> {
                assertThat(row.location().collection()).isEqualTo("orders");
                if ("orders".equals(target)) assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                else assertThat(row.status().eventAgeSeconds()).isEqualTo(8);
            });
        }
    }

    @Test
    void pendingSourcesOnTheSameConnectionMayOverlapAnotherSync() {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: unknown
                connector: mongodb
                tables: ["/customer_.*_arch/"]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: other
                connector: mongodb
                config: {uri: "mongodb://localhost/other"}
                """));
        lag(store, Map.of("src.orders", 7L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        for (var connection : List.of("other", "target")) {
            store.artifacts().save(parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: p
                    source: [src, unknown]
                    serve:
                      from: [src.orders, unknown]
                      sync:
                        - {id: sink, source: target, rename: {prefix: customer_}}
                        - {id: other_sink, source: %s, rename: {replace: {from: _arch, to: ''}}}
                    """.formatted(connection)));
            assertThat(query.list()).filteredOn(row -> row.location().collection().equals("customer_orders"))
                    .singleElement().satisfies(row -> {
                        if ("other".equals(connection)) assertThat(row.status().eventAgeSeconds()).isEqualTo(8);
                        else assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                    });
        }
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("customer_lines_arch",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        assertThat(query.list()).filteredOn(row -> row.location().collection().equals("customer_orders"))
                .singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(8));
    }

    @Test
    void anUnusedMapEntryCannotExemptACrossSyncJoinConflict() {
        var store = sources();
        pipeline(store, """
                transforms:
                  - id: assembled
                    type: join
                    from: {o: src.orders, c: src.customers}
                    engine: builtin
                    sql: SELECT o.id FROM o LEFT JOIN c ON o.id = c.id
                serve:
                  from: assembled
                  sync:
                    - {id: sink, source: target, rename: {map: {other: orders}}}
                    - {id: duplicate, source: target}
                """);
        lag(store, Map.of("src.orders", 7L));
        var report = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
        assertThat(report.unresolved()).anySatisfy(problem ->
                assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION.code()));
        assertThat(report.items()).isEmpty();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"a.orders, b.orders, c.customers", "a, b, c"})
    void ambiguousStreamIdentityKeepsIndependentCatalogOutputAndRejectsStart(String selected) {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: a
                connector: mongodb
                config: {uri: "mongodb://localhost/a"}
                tables: [orders, a.orders]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: b
                connector: mongodb
                config: {uri: "mongodb://localhost/b"}
                tables: [orders]
                """));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: source
                id: c
                connector: mongodb
                config: {uri: "mongodb://localhost/c"}
                tables: [customers]
                """));
        var fields = List.of(new io.tapstate.spi.store.SourceField("id", "INT"));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("a", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("orders", fields, List.of("id"), List.of()),
                        new io.tapstate.spi.store.SourceTable("a.orders", fields, List.of("id"), List.of())))));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("b", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("orders", fields, List.of("id"), List.of())))));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("c", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(
                        new io.tapstate.spi.store.SourceTable("customers", fields, List.of("id"), List.of())))));
        var pipeline = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [a, b, c]
                serve:
                  from: [%s]
                  sync: [{id: sink, source: target, rename: {prefix: out_}}]
                """.formatted(selected));
        store.artifacts().save(pipeline);
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.unresolved()).anySatisfy(problem ->
                assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION.code()));
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table)
                .containsExactly("out_orders", "out_customers");
        var resources = store.artifacts().list().stream().collect(java.util.stream.Collectors.toMap(
                io.tapstate.core.model.Resource::id, value -> value));
        var details = new StoreBackedDagSource(store).outputNameDetails(pipeline, resources);
        String ordersIdentity = details.names().outputs().stream()
                .filter(output -> output.table().equals("out_orders"))
                .findFirst().orElseThrow().identity();
        assertThat(details.inputs().get(ordersIdentity))
                .containsExactly(new PipelineInputs.Input("b", "orders"));
        var catalog = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        assertThat(catalog.list()).extracting(row -> row.location().collection())
                .containsExactly("out_orders", "out_customers");
        assertThat(catalog.healthTarget("p", "p:" + ordersIdentity)).isPresent()
                .get().satisfies(target -> assertThat(target.view().location().collection()).isEqualTo("out_orders"));
        lag(store, Map.of("orders", 4L));
        assertThat(catalog.list()).filteredOn(row -> row.location().collection().equals("out_orders"))
                .singleElement().satisfies(row -> {
                    assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                    assertThat(row.status().eventAgeSeconds()).isNull();
                });
        lag(store, Map.of("b.orders", 4L));
        assertThat(catalog.list()).filteredOn(row -> row.location().collection().equals("out_orders"))
                .singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(5L));
        var bound = new java.util.ArrayList<Map<String, io.tapstate.spi.sink.TargetTable>>();
        var binder = new StoreBackedDagSource.SinkWriterBinder() {
            @Override
            public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(
                    String connector, Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode,
                    io.tapstate.spi.sink.DdlPolicy ddl, io.tapstate.spi.sink.TargetTable target,
                    io.tapstate.core.model.PipelineNode node) {
                throw new AssertionError("Expected stream-keyed bindings");
            }

            @Override
            public com.hazelcast.function.SupplierEx<io.tapstate.spi.sink.SinkWriter> bind(
                    String connector, Map<String, Object> config, io.tapstate.spi.sink.WriteMode mode,
                    io.tapstate.spi.sink.DdlPolicy ddl, Map<String, io.tapstate.spi.sink.TargetTable> targets,
                    io.tapstate.core.model.PipelineNode node) {
                bound.add(targets);
                return () -> null;
            }
        };
        var dag = new StoreBackedDagSource(store, binder);
        assertThatThrownBy(() -> dag.validateStart("p")).isInstanceOf(TapstateException.class)
                .hasMessageContaining(io.tapstate.core.dsl.DslError.COMPOSITION.code());
        assertThat(bound).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"cust_no,false", "id,false", "cust_no,true", "id,true"})
    void chainedNestsCompareTheirInheritedKeys(String key, boolean join) {
        var store = sources();
        var fields = List.of(new io.tapstate.spi.store.SourceField("id", "long"),
                new io.tapstate.spi.store.SourceField("cust_no", "long"));
        var tables = List.of("orders", "customers").stream()
                .map(table -> new io.tapstate.spi.store.SourceTable(table, fields, List.of("id"), List.of())).toList();
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(tables)));
        var flow = pipeline(store, """
                transforms:
                  - %s
                  - {id: second, type: nest, from: {a: first}, root: {from: a, key: [id]}}
                  - {id: third, type: nest, from: {b: first}, root: {from: b, key: [%s]}}
                serve:
                  from: [second, third, orders]
                  sync: [{id: sink, source: target, rename: {prefix: live_}}]
                """.formatted(join ? "{id: first, type: join, from: {r: customers, c: orders}, engine: builtin, "
                        + "sql: 'SELECT r.id, r.cust_no FROM r LEFT JOIN c ON r.id = c.id'}"
                        : "{id: first, type: nest, from: {r: customers, c: orders}, root: {from: r, key: [id], embed: [{from: c, on: {id: id}, as: array, path: children}]}}", key));
        var result = new StoreBackedDagSource(store).outputNameResult(flow);
        if ("id".equals(key)) {
            assertThat(result.unresolved()).isEmpty();
            assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactlyInAnyOrder("live_orders", "live_first");
        } else {
            assertThat(result.unresolved()).anySatisfy(problem ->
                    assertThat(problem.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS.code()));
            assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("live_orders");
        }
    }

    @Test
    void pendingAggregateCannotDonateIncompleteLag() {
        var store = sources();
        pipeline(store, """
                transforms: [{id: totals, type: aggregate, from: src, key: [id], fields: {total: {count: true}}}]
                serve:
                  from: [src.orders, totals]
                  sync: [{id: sink, source: target, on_full_load: clear, rename: {map: {orders: combined, totals: combined}}}]
                """);
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        for (boolean complete : List.of(false, true)) {
            var tables = complete ? List.of("orders", "customers") : List.of("orders");
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", tables.size(),
                    new io.tapstate.spi.store.SourceModel(tables.stream().map(name -> new io.tapstate.spi.store.SourceTable(name,
                            List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())).toList())));
            lag(store, Map.of("orders", 1L, "customers", 900L));
            assertThat(query.list()).singleElement().satisfies(row -> {
                assertThat(row.location().collection()).isEqualTo("combined");
                if (complete) assertThat(row.status().eventAgeSeconds()).isEqualTo(901);
                else assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
            });
        }
    }

    @Test
    void aggregateIgnoresUnrelatedMissingTable() {
        var store = sources();
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())))));
        var flow = pipeline(store, """
                transforms: [{id: totals, type: aggregate, from: /orders/, key: [id], fields: {total: {count: true}}}]
                serve: {from: totals, sync: [{id: sink, source: target, on_full_load: clear, rename: {prefix: live_}}]}
                """);
        var result = new StoreBackedDagSource(store).outputNameResult(flow);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("live_totals");
        assertThat(result.unresolved()).anySatisfy(problem -> assertThat(problem.params()).containsEntry("table", "customers"));
    }

    @Test
    void literalOnlyExceptionCannotCreateHistoricSharing() {
        var store = sources();
        var parser = new DslParser();
        for (String id : List.of("left", "right")) {
            store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: " + id
                    + "\nconnector: mongodb\ntables: " + (id.equals("left") ? "[orders]" : "[orders, items]") + "\n"));
        }
        var flow = (PipelineResource) parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [left, right]
                transforms:
                  - {id: shaped, type: join, from: {o: right.orders, c: left.orders}, engine: builtin,
                     sql: 'SELECT o.id FROM o LEFT JOIN c ON o.id = c.id'}
                serve:
                  from: [right.items, shaped]
                  sync: [{id: sink, source: target, rename: {literalTables: [right.orders], map: {right.orders: archive, items: right.orders}}}]
                """);
        store.artifacts().save(flow);
        var result = new StoreBackedDagSource(store).outputNameResult(flow);
        assertThat(result.unresolved()).anySatisfy(problem ->
                assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION.code()));
        assertThat(result.outputs()).isEmpty();
    }

    @Test
    void incompatibleLandingKeysExcludeOnlyTheSharedTable() {
        var store = sources();
        var fields = List.of(new io.tapstate.spi.store.SourceField("id", "long"),
                new io.tapstate.spi.store.SourceField("cust_no", "long"));
        var tables = List.of("orders", "customers").stream()
                .map(table -> new io.tapstate.spi.store.SourceTable(table, fields, List.of("id"), List.of())).toList();
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(tables)));
        var pipeline = pipeline(store, """
                transforms:
                  - {id: forwarded, type: nest, from: {input: customers}, root: {from: input, key: [cust_no]}}
                serve:
                  from: [forwarded, customers, orders]
                  sync: [{id: sink, source: target, rename: {prefix: live_}}]
                """);
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("live_orders");
        assertThat(result.unresolved()).anySatisfy(problem ->
                assertThat(problem.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS.code()));
        assertThat(catalog(store).list()).extracting(row -> row.location().collection()).containsExactly("live_orders");
    }

    @Test
    void conflictingPassthroughLandingDoesNotHideIndependentCatalogOutput() {
        var store = sources();
        var pipeline = pipeline(store, """
                transforms:
                  - {id: scripted, from: orders, type: js, script: "function process(r){return r;}"}
                  - {id: forwarded, type: nest, from: {input: scripted}, root: {from: input, key: [id]}}
                serve:
                  from: [orders, forwarded, customers]
                  sync: [{id: sink, source: target}]
                """);
        var result = new StoreBackedDagSource(store).outputNameResult(pipeline);
        assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table).containsExactly("customers");
        assertThat(result.unresolved()).anySatisfy(problem ->
                assertThat(problem.code()).isEqualTo(ActuationError.STREAM_LANDS_TWO_WAYS.code()));
        assertThat(catalog(store).list()).extracting(row -> row.location().collection()).containsExactly("customers");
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

    @ParameterizedTest
    @ValueSource(strings = {"src.orders", "unrelated"})
    void unresolvedSiblingReservationWithholdsCatalogDestinationUntilDiscovery(String discovered) {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: unknown\nconnector: mongodb\ntables: ['/src[.]orders|unrelated/']\n"));
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, unknown]\nview: {id: managed, from: unknown, primary_key: id}\nserve: {from: src.orders, sync: [{id: sink, source: target, rename: {prefix: live_, map: {src.orders: archive}}}]}\n"));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        lag(store, Map.of("src.orders", 7L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var before = query.catalog();
        assertThat(before.items()).extracting(row -> row.location().collection()).doesNotContain("archive", "live_orders");
        assertThat(before.unresolved()).anySatisfy(problem -> {
            assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED.code());
            assertThat(problem.params()).containsEntry("source", "unknown");
        });
        var schemas = mock(SchemaStore.class, delegatesTo(store.schemas()));
        var broken = mock(StorePort.class, delegatesTo(store));
        doReturn(schemas).when(broken).schemas();
        var original = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "unknown", "field", "schema"), null);
        doThrow(original).when(schemas).get("unknown");
        var failed = catalog(broken, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC)).catalog();
        assertThat(failed.items()).extracting(row -> row.location().collection()).doesNotContain("archive", "live_orders");
        assertThat(failed.unresolved()).anySatisfy(problem -> {
            assertThat(problem.code()).isEqualTo(original.code().code());
            assertThat(problem.params()).containsEntry("id", "unknown").containsEntry("field", "schema");
        });
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable(discovered,
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        // Once discovered, the dotted physical table owns its raw metric spelling.
        lag(store, Map.of("orders", 7L, "src.orders", discovered.equals("src.orders") ? 900L : 7L));
        var recovered = query.catalog();
        assertThat(recovered.unresolved()).isEmpty();
        String destination = discovered.equals("src.orders") ? "live_orders" : "archive";
        assertThat(recovered.items()).filteredOn(row -> row.location().collection().equals(destination))
                .singleElement().satisfies(row -> {
                    if (discovered.equals("src.orders")) {
                        assertThat(row.status().eventAgeSeconds()).isNull();
                        assertThat(row.status().reason()).isEqualTo("measurement-unavailable");
                    } else assertThat(row.status().eventAgeSeconds()).isEqualTo(8);
                });
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"src.orders,false", "unrelated,false", "orders,true", "unrelated,true"})
    void anUnresolvedAliasAlsoWithholdsLagForItsPossibleSibling(String discovered, boolean join) {
        var store = mixedSourceStore("[orders, items]");
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: unknown\nconnector: mongodb\ntables: ['/%s|unrelated/']\n".formatted(join ? "orders" : "src[.]orders")));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, unknown]
                view: {id: managed, from: unknown, primary_key: id}
                %s
                serve:
                  from: [%s, src.items]
                  sync: [{id: sink, source: target, rename: {%s}}]
                """.formatted(join ? "transforms: [{id: assembled, type: join, from: {o: src.orders, i: src.items}, "
                        + "engine: builtin, sql: 'SELECT o.id FROM o LEFT JOIN i ON o.id = i.id'}]" : "",
                        join ? "assembled" : "src.orders", join ? "replace: {from: old_, to: ''}, map: {items: orders}"
                                : "prefix: live_, map: {src.orders: archive, items: live_orders}")));
        String destination = join ? "orders" : "live_orders";
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of("orders", "items").stream().map(name ->
                        new io.tapstate.spi.store.SourceTable(name, List.of(new io.tapstate.spi.store.SourceField("id", "INT")),
                                List.of("id"), List.of())).toList())));
        lag(store, Map.of("src.items", 2L, "orders", 7L));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        assertThat(query.catalog().items()).filteredOn(row -> row.location().collection().equals(destination))
                .singleElement().satisfies(row -> assertThat(row.status().reason()).isEqualTo("measurement-unavailable"));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("unknown", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable(discovered,
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        var recovered = query.catalog();
        if (join != "unrelated".equals(discovered)) {
            assertThat(recovered.unresolved()).isEmpty();
            assertThat(recovered.items()).filteredOn(row -> row.location().collection().equals(destination))
                    .singleElement().satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(3));
        } else {
            assertThat(recovered.items()).extracting(row -> row.location().collection()).doesNotContain(destination);
            assertThat(recovered.unresolved()).anySatisfy(problem ->
                    assertThat(problem.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION.code()));
        }
    }

    @Test
    void aggregateAndDirectTargetsAgreeAcrossReaders() {
        var store = sources();
        var flow = pipeline(store, """
                transforms:
                  - {id: combined, type: union, from: [src.orders, src.customers]}
                  - {id: totals, type: aggregate, from: combined, key: [id], fields: {total: {count: true}}}
                serve:
                  from: [src.orders, totals]
                  sync: [{id: sink, source: target, on_full_load: clear, rename: {prefix: live_}}]
                """);
        var bindings = buildViewFixture(store, flow);
        assertThat(bindings.values()).singleElement().satisfies(outputs ->
                assertThat(outputs.values()).containsExactlyInAnyOrder("live_orders", "live_totals"));
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null, resolver);
        assertThat(catalog(store).list()).extracting(row -> row.location().collection())
                .containsExactlyInAnyOrder("live_orders", "live_totals");
        for (var projected : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(projected.dag().nodes()).filteredOn(node -> node.type().equals("target"))
                    .singleElement().satisfies(node -> assertThat(node.tableRefs())
                            .containsExactlyInAnyOrder("live_orders", "live_totals"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void discoveryDecidesTheAggregateOwner(boolean extra) {
        var store = mixedSourceStore("[orders, '/extra_.*/']");
        var flow = pipeline(store, """
                transforms: [{id: totals, type: aggregate, from: src, key: [id], fields: {total: {count: true}}}]
                serve:
                  from: totals
                  sync:
                    - {id: one, source: target, on_full_load: clear, rename: {map: {src.totals: archive}}}
                    - {id: two, source: target, on_full_load: clear, rename: {map: {totals: archive}}}
                """);
        io.tapstate.core.dsl.Workspace.of(store.artifacts().list());
        var names = extra ? List.of("orders", "extra_orders") : List.of("orders");
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(names.stream().map(name -> new io.tapstate.spi.store.SourceTable(name,
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())).toList())));
        var dag = new StoreBackedDagSource(store);
        if (extra) assertThat(dag.writeTargets(flow)).extracting(target -> target.table())
                .containsExactlyInAnyOrder("totals", "archive");
        else assertThatThrownBy(() -> dag.writeTargets(flow)).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(io.tapstate.core.dsl.DslError.COMPOSITION));
    }

    @ParameterizedTest
    @CsvSource({"true,src.orders", "true,unrelated", "false,unrelated"})
    void pendingViewCannotDonateItsDottedMeasurement(boolean possible, String discovered) {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mongodb\ntables: ['/"
                + (possible ? "src[.]orders|" : "") + "unrelated/']\n"));
        store.artifacts().save(parser.parse("""
                version: tapstate/v1
                kind: pipeline
                id: p
                source: [src, other]
                view: {id: managed, from: other, primary_key: id}
                serve: {from: src.orders, sync: [{id: sink, source: target, rename: {prefix: live_}}]}
                """));
        var query = catalog(store, Clock.fixed(LAG_AT.plusSeconds(1), ZoneOffset.UTC));
        var ages = Map.of("src.orders", 7L);
        lag(store, ages);
        assertThat(query.list()).filteredOn(row -> row.location().collection().equals("live_orders")).singleElement()
                .satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo(possible ? null : 8L));
        lag(store, ages, Map.of("src.orders", new TableSnapshot(2, 4L, 50, false)));
        assertThat(query.list()).filteredOn(row -> row.location().collection().equals("live_orders")).singleElement()
                .satisfies(row -> assertThat(row.status().percent()).isEqualTo(possible ? null : 50));
        store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("other", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable(discovered,
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        lag(store, ages);
        assertThat(query.list()).filteredOn(row -> row.location().collection().equals("live_orders")).singleElement()
                .satisfies(row -> assertThat(row.status().eventAgeSeconds()).isEqualTo("unrelated".equals(discovered) ? 8L : null));
    }

    @ParameterizedTest
    @CsvSource({"direct,matching", "direct,disjoint", "direct,missing", "filtered,matching", "filtered,disjoint", "filtered,missing"})
    void displayedDagUsesResolvedPhysicalReservations(String route, String discovery) {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mongodb\ntables: ['/src[.]orders|unrelated/']\n"));
        String transforms = route.equals("filtered") ? "transforms: [{id: kept, type: filter, from: src.orders, expr: 'after.id > 0'}]\n" : "";
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, other]\n"
                + transforms + "view: {id: managed, from: other, primary_key: id}\nserve: {from: "
                + (route.equals("filtered") ? "kept" : "src.orders") + ", sync: [{id: sink, source: target, rename: {prefix: live_, map: {src.orders: archive}}}]}\n"));
        if (!discovery.equals("missing")) store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("other", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable(
                        discovery.equals("matching") ? "src.orders" : "unrelated",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null, resolver);
        for (var projected : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            var targets = projected.dag().nodes().stream().filter(node -> node.type().equals("target") && "target".equals(node.detail())).toList();
            if (discovery.equals("missing")) {
                assertThat(targets).isEmpty();
                assertThat(projected.dag().nodes()).extracting(PipelineDagNode::id)
                        .contains("source:src:orders");
                assertThat(projected.outputTargets().unresolved()).anySatisfy(problem -> {
                    assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED.code());
                    assertThat(problem.params()).containsEntry("source", "other");
                });
            } else {
                String expected = discovery.equals("matching") ? "live_orders" : "archive";
                assertThat(targets).singleElement().satisfies(node -> {
                    assertThat(node.label()).isEqualTo(expected);
                    assertThat(node.id()).isEqualTo("target:target:" + expected);
                });
                assertThat(projected.dag().edges()).anySatisfy(edge -> {
                    assertThat(edge.target()).isEqualTo(targets.getFirst().id());
                    assertThat(edge.id()).contains(targets.getFirst().id());
                    if (route.equals("filtered")) assertThat(edge.source()).isEqualTo("transform:kept");
                });
            }
            var ids = projected.dag().nodes().stream().map(PipelineDagNode::id).collect(java.util.stream.Collectors.toSet());
            assertThat(projected.dag().edges()).allSatisfy(edge -> {
                assertThat(ids).contains(edge.source(), edge.target());
            });
        }
    }

    @ParameterizedTest
    @CsvSource({"direct,matching", "direct,disjoint", "direct,missing", "filtered,matching", "filtered,disjoint", "filtered,missing"})
    void displayedDagWithholdsConcreteNamesBesideUnexpandedSelectors(String route, String discovery) {
        var store = sources();
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: other\nconnector: mongodb\ntables: ['/src[.]orders|unrelated/']\n"));
        String transforms = route.equals("filtered") ? "transforms: [{id: kept, type: filter, from: src.orders, expr: 'after.id > 0'}]\n" : "";
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, other]\n"
                + transforms + "view: {id: managed, from: other, primary_key: id}\nserve: {from: "
                + "[" + (route.equals("filtered") ? "kept" : "src.orders") + ", other], sync: [{id: sink, source: target, rename: {prefix: live_, map: {src.orders: archive}}}]}\n"));
        if (!discovery.equals("missing")) store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("other", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable(
                        discovery.equals("matching") ? "src.orders" : "unrelated",
                        List.of(new io.tapstate.spi.store.SourceField("id", "INT")), List.of("id"), List.of())))));
        var resolver = new StoreBackedPipelineOutputNames(store, false);
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null, resolver);
        for (var projected : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            var targets = projected.dag().nodes().stream().filter(node -> node.type().equals("target") && "target".equals(node.detail())).toList();
            if (discovery.equals("missing")) {
                assertThat(targets).singleElement().satisfies(node -> assertThat(node.label()).isEqualTo("other"));
                assertThat(targets).allSatisfy(node -> assertThat(node.tableRefs()).doesNotContain("archive", "live_orders"));
                assertThat(projected.dag().nodes()).extracting(PipelineDagNode::id)
                        .contains("source:src:orders");
                assertThat(projected.outputTargets().unresolved()).anySatisfy(problem -> {
                    assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_SCHEMA_NOT_DISCOVERED.code());
                    assertThat(problem.params()).containsEntry("source", "other");
                });
            } else {
                String expected = discovery.equals("matching") ? "live_orders" : "archive";
                assertThat(targets).singleElement().satisfies(node -> {
                    assertThat(node.label()).isEqualTo(expected);
                    assertThat(node.id()).isEqualTo("target:target:" + expected);
                });
                assertThat(projected.dag().edges()).anySatisfy(edge -> {
                    assertThat(edge.target()).isEqualTo(targets.getFirst().id());
                    assertThat(edge.id()).contains(targets.getFirst().id());
                    if (route.equals("filtered")) assertThat(edge.source()).isEqualTo("transform:kept");
                });
            }
            var ids = projected.dag().nodes().stream().map(PipelineDagNode::id).collect(java.util.stream.Collectors.toSet());
            assertThat(projected.dag().edges()).allSatisfy(edge -> {
                assertThat(ids).contains(edge.source(), edge.target());
            });
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "explicit", "dynamic"})
    void displayedDagRetainsUnexpandedSelectorsBesideHealthyResolvedOutputs(String mode) {
        boolean healthy = !mode.equals("missing");
        boolean dynamic = mode.equals("dynamic");
        var store = dynamic ? mixedSourceStore("['/ord.*/']") : sources();
        if (dynamic) store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", 0L,
                new io.tapstate.spi.store.SourceModel(List.of(new io.tapstate.spi.store.SourceTable("orders",
                        List.of(new io.tapstate.spi.store.SourceField("id", "long")), List.of("id"), List.of())))));
        var parser = new DslParser();
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: source\nid: broken\nconnector: mongodb\ntables: ['/unavailable.*/']\n"));
        store.artifacts().save(parser.parse("version: tapstate/v1\nkind: pipeline\nid: p\nsource: [src, broken]\nserve: {from: "
                + (dynamic ? "[src, broken]" : healthy ? "[src.orders, broken]" : "broken") + ", sync: [{id: sink, source: target, rename: {prefix: out_}}]}\n"));
        var service = new PipelineViewService(new ArtifactQueryService(store.artifacts()), new PipelineRepresentation(), null,
                new StoreBackedPipelineOutputNames(store, false));
        for (var view : List.of(service.get("p"), service.list(0, 10).getFirst())) {
            assertThat(view.outputTargets().unresolved()).anySatisfy(problem ->
                    assertThat(problem.params()).containsEntry("source", "broken"));
            assertThat(view.dag().nodes()).filteredOn(node -> node.type().equals("target")).singleElement().satisfies(node -> {
                if (healthy) {
                    assertThat(node.label()).isEqualTo("out_orders");
                    assertThat(node.tableRefs()).containsExactly("out_orders", "broken");
                } else {
                    assertThat(node.label()).isEqualTo("broken");
                    assertThat(node.id()).isEqualTo("target:target:broken");
                }
            });
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void incompleteAggregatesDoNotHideOrMisnameHealthyOutputs(boolean union) {
        var store = mixedSourceStore(union ? "[orders, items, returns]" : "[orders, items]");
        var flow = pipeline(store, """
                transforms:
                  %s- {id: totals, type: aggregate, from: %s, key: [id], fields: {total: {count: true}}}
                serve:
                  from: [src.orders, totals]
                  sync: [{id: sink, source: target, on_full_load: clear, rename: {map: {src.totals: archive}, prefix: live_}}]
                """.formatted(union ? "- {id: grouped, type: union, from: [src.orders, src.items, src.returns]}\n  " : "",
                        union ? "grouped" : "src"));
        var tables = union ? List.of("orders", "items", "returns") : List.of("orders", "items");
        var dag = new StoreBackedDagSource(store);
        for (int n : List.of(tables.size() - 1, tables.size())) {
            store.schemas().save(new io.tapstate.spi.store.DiscoveredSourceModel("src", "mongodb", n,
                    new io.tapstate.spi.store.SourceModel(tables.subList(0, n).stream().map(name ->
                            new io.tapstate.spi.store.SourceTable(name, List.of(new io.tapstate.spi.store.SourceField("id", "long")),
                                    List.of("id"), List.of())).toList())));
            var result = dag.outputNameResult(flow);
            if (n < tables.size()) {
                assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table)
                        .contains("live_orders").doesNotContain("archive");
                assertThat(result.unresolved()).anySatisfy(problem ->
                        assertThat(problem.code()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code()));
            } else {
                assertThat(result.outputs()).extracting(PipelineOutputNames.Output::table)
                        .containsExactlyInAnyOrder("live_orders", "live_totals");
                assertThat(dag.writeTargets(flow)).extracting(target -> target.table())
                        .containsExactlyInAnyOrder("live_orders", "live_totals");
            }
        }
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
}
