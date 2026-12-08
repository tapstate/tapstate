package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorePort;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DraftModelPlannerTest {

    @Test
    void branchLevelTapstateExceptionAndNestAliasConflictDoNotBlockHealthyBranches() {
        var store = new InMemoryStorePort();
        seed(store, "salesdb", "orders", "returns");
        seed(store, "people", "contacts");
        seed(store, "corruptdb", "broken");

        var schemas = Mockito.mock(SchemaStore.class);
        Mockito.when(schemas.get(Mockito.anyString())).thenAnswer(invocation -> {
            String source = invocation.getArgument(0);
            if ("corruptdb".equals(source)) {
                throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", source, "field", "model"), null);
            }
            return store.schemas().get(source);
        });
        var mixedStore = Mockito.mock(StorePort.class);
        Mockito.when(mixedStore.artifacts()).thenReturn(store.artifacts());
        Mockito.when(mixedStore.schemas()).thenReturn(schemas);

        var graph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("healthySource", "source", "people", "contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("healthyTarget", "target", null, "archive_contacts", Map.of(), Map.of()),
                new PipelineDraft.Node("corruptSource", "source", "corruptdb", "broken", Map.of(), Map.of()),
                new PipelineDraft.Node("corruptTarget", "target", null, "archive_broken", Map.of(), Map.of()),
                new PipelineDraft.Node("ordersSource", "source", "salesdb", "orders", Map.of(), Map.of()),
                new PipelineDraft.Node("returnsSource", "source", "salesdb", "returns", Map.of(), Map.of()),
                new PipelineDraft.Node("nestOne", "nest", null, null, Map.of(
                        "from", Map.of("o", "salesdb.orders"),
                        "root", Map.of("from", "o", "key", List.of("id"), "embed", List.of())), Map.of()),
                new PipelineDraft.Node("nestTwo", "nest", null, null, Map.of(
                        "from", Map.of("o", "salesdb.returns", "prev", "nestOne"),
                        "root", Map.of("from", "prev", "key", List.of("id"), "embed", List.of())), Map.of()),
                new PipelineDraft.Node("clashingNestTarget", "target", null, "archive_nest", Map.of(), Map.of())),
                List.of(
                        new PipelineDraft.Edge("e1", "healthySource", "healthyTarget"),
                        new PipelineDraft.Edge("e2", "corruptSource", "corruptTarget"),
                        new PipelineDraft.Edge("e4", "ordersSource", "nestOne"),
                        new PipelineDraft.Edge("e5", "returnsSource", "nestTwo"),
                        new PipelineDraft.Edge("e6", "nestOne", "nestTwo"),
                        new PipelineDraft.Edge("e7", "nestTwo", "clashingNestTarget")),
                new PipelineDraft.Viewport(0, 0, 1));
        var draft = new PipelineDraft("sync", 1, 1, PipelineDraft.Mode.DAG, "sync", null, graph, null, null, null,
                null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");

        var planned = new DraftModelPlanner(mixedStore)
                .plan(draft, Set.of("healthyTarget", "corruptTarget", "clashingNestTarget"));

        assertThat(planned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("healthyTarget");
            assertThat(plan.output().table()).isEqualTo("archive_contacts");
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(planned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("corruptTarget");
            assertThat(plan.diagnostic()).isEqualTo(IoError.DOCUMENT_UNREADABLE.code());
            assertThat(plan.deriveJson()).isNull();
        });
        assertThat(planned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("clashingNestTarget");
            assertThat(plan.diagnostic()).isEqualTo("conflicting-nest-alias");
            assertThat(plan.deriveJson()).isNull();
        });

        // A transient store failure must still propagate so background refresh retries.
        for (IoError transientError : List.of(
                IoError.STORE_UNAVAILABLE,
                IoError.STORE_UNAUTHORIZED,
                IoError.STORE_QUOTA_EXCEEDED,
                IoError.SCHEMA_READ_CONTENTION,
                IoError.CACHE_AUTH_FENCED,
                IoError.CACHE_BUSINESS_FENCED)) {
            var failingSchemas = Mockito.mock(SchemaStore.class);
            Mockito.when(failingSchemas.get("people")).thenThrow(
                    new TapstateException(transientError, Map.of("detail", "transient"), null));
            var unavailableStore = Mockito.mock(StorePort.class);
            Mockito.when(unavailableStore.artifacts()).thenReturn(store.artifacts());
            Mockito.when(unavailableStore.schemas()).thenReturn(failingSchemas);
            assertThatThrownBy(() -> new DraftModelPlanner(unavailableStore).plan(draft, Set.of("healthyTarget")))
                    .isInstanceOfSatisfying(TapstateException.class,
                            error -> assertThat(error.code()).isEqualTo(transientError));
        }
    }

    @Test
    void missingTableOnSameSourceNodeDoesNotFailDiscoveredSiblingModel() {
        var store = new InMemoryStorePort();
        store.artifacts().save(new SourceResource("crm", null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("missing")), null, null));
        store.schemas().save(new DiscoveredSourceModel("crm", "mysql", 1, new SourceModel(List.of(
                new SourceTable("orders", List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())))));

        // Both direct source->target and source->filter->target must isolate crm.missing from crm.orders.
        var directGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "crm", null, Map.of("tables", List.of("orders", "missing")), Map.of()),
                new PipelineDraft.Node("tgt", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "src", "tgt")),
                new PipelineDraft.Viewport(0, 0, 1));
        var directDraft = new PipelineDraft("sync_direct", 1, 1, PipelineDraft.Mode.DAG, "sync_direct", null, directGraph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");
        var directPlanned = new DraftModelPlanner(store).plan(directDraft, Set.of("tgt"));

        assertThat(directPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isEqualTo("orders");
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(directPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isNull();
            assertThat(plan.diagnostic()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
        });

        var filteredGraph = new PipelineDraft.Graph(List.of(
                new PipelineDraft.Node("src", "source", "crm", null, Map.of("tables", List.of("orders", "missing")), Map.of()),
                new PipelineDraft.Node("flt", "filter", null, null, Map.of("expr", "id > 0"), Map.of()),
                new PipelineDraft.Node("tgt", "target", null, null, Map.of(), Map.of())),
                List.of(new PipelineDraft.Edge("e1", "src", "flt"), new PipelineDraft.Edge("e2", "flt", "tgt")),
                new PipelineDraft.Viewport(0, 0, 1));
        var filteredDraft = new PipelineDraft("sync_filtered", 1, 1, PipelineDraft.Mode.DAG, "sync_filtered", null, filteredGraph,
                null, null, null, null, Instant.EPOCH, Instant.EPOCH.plusSeconds(1), "author");
        var filteredPlanned = new DraftModelPlanner(store).plan(filteredDraft, Set.of("tgt"));

        assertThat(filteredPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isEqualTo("orders");
            assertThat(plan.diagnostic()).isNull();
            assertThat(plan.deriveJson()).isNotNull();
            assertThat(plan.deriveJson().get()).contains("\"id\"");
        });
        assertThat(filteredPlanned).anySatisfy(plan -> {
            assertThat(plan.output().node()).isEqualTo("tgt");
            assertThat(plan.output().table()).isNull();
            assertThat(plan.diagnostic()).isEqualTo(ActuationError.SOURCE_TABLE_NOT_DISCOVERED.code());
        });
    }

    @Test
    void capturedSourcesPreservesDistinctBindingAndArtifactIdForAliasedSources() {
        var store = new InMemoryStorePort();
        seed(store, "pg_main", "orders");
        store.artifacts().save(new SourceResource("dest", null, "mongodb", Map.of("uri", "mongodb://test"),
                SourceMode.CDC, List.of(), null, null));
        String yaml = """
                version: tapstate/v1
                kind: pipeline
                id: aliased_regex
                source:
                  - { id: pg_main, as: crm }
                transforms:
                  - { id: by_binding, from: /crm\\..*/, type: filter, expr: "true" }
                  - { id: by_source, from: /pg_main\\..*/, type: filter, expr: "true" }
                serve:
                  from: [ by_binding, by_source ]
                  sync:
                    - { id: out, source: dest }
                """;
        store.artifacts().save(new DslParser().parse(yaml));
        store.derivedSchemas().record("aliased_regex", SourceSchemaCopy.nodeId("crm", "orders"),
                Map.of("id", "INT64 NOT NULL"), "source", "pg_main", "test");

        var dag = new StoreBackedDagSource(store, NestSettings.defaults());
        dag.refreshStepSchemas(dag.copySourceSchemas("aliased_regex"));

        assertThat(store.derivedSchemas().latest("aliased_regex", "by_binding")).isPresent()
                .get().satisfies(schema -> assertThat(schema.schema()).containsKey("id"));
        assertThat(store.derivedSchemas().latest("aliased_regex", "by_source")).isPresent()
                .get().satisfies(schema -> assertThat(schema.schema()).containsKey("id"));
    }

    private static void seed(InMemoryStorePort store, String source, String... tables) {
        store.artifacts().save(new SourceResource(source, null, "mysql", Map.of("host", "test"), SourceMode.CDC,
                java.util.Arrays.stream(tables).<TableRef>map(TableRef::literal).toList(), null, null));
        var models = java.util.Arrays.stream(tables).map(name -> new SourceTable(name,
                List.of(new SourceField("id", "bigint", TapstateType.INT64)), List.of("id"), List.of())).toList();
        store.schemas().save(new DiscoveredSourceModel(source, "mysql", 1, new SourceModel(models)));
    }
}
