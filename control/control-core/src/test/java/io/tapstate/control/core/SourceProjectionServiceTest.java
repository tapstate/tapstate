package io.tapstate.control.core;

import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslError;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.event.ChainPosition;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.Observation;
import io.tapstate.core.model.Metadata;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.CanonicalWriter;
import io.tapstate.spi.store.ArtifactBatchWrite;
import io.tapstate.spi.store.ArtifactMutation;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.spi.store.ArtifactWrite;
import io.tapstate.spi.store.DesiredStore;
import io.tapstate.spi.store.ObservationStore;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SrsMetaStore;
import io.tapstate.spi.store.ConsumerOffset;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SchemaVersion;
import io.tapstate.spi.store.SrsMeta;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class SourceProjectionServiceTest {

    private final TapstateCatalog catalog = TapstateCatalog.load();
    private final RecordingArtifactStore store = new RecordingArtifactStore();
    private final InMemorySchemaStore schemas = new InMemorySchemaStore();
    private final SourceProjectionService sources = new SourceProjectionService(
            new ApplyService(() -> catalog, store, new AuditGate(record -> { }, Clock.systemUTC()),
                    schemas, PlanAdvisories.none(), SchemaDerivation.none()),
            new ArtifactQueryService(store),
            new ArtifactMutationService(store, new EmptyDesiredStore(), new EmptyStateStore(),
                    new EmptyObservationStore(), new EmptySrsMetaStore(),
                    new AuditGate(record -> { }, Clock.systemUTC()), DataBrowserFollows.NONE),
            new SourceRepresentation(() -> catalog));

    @Test
    void conversationVisibilityRechecksTablesWithOneTypedInventoryPerBoundary() {
        var customer = ConversationDependencies.capture(java.util.Set.of("sales"), Map.of("sales", java.util.Set.of("customers")));
        var orders = ConversationDependencies.capture(java.util.Set.of("sales"), Map.of("sales", java.util.Set.of("orders")));
        var sourceOnly = ConversationDependencies.capture(java.util.Set.of("sales"), Map.of());
        var queries = new ArtifactQueryService(store);
        var projection = new SourceProjectionService(
                new ApplyService(() -> catalog, store, new AuditGate(record -> {}, Clock.systemUTC()),
                        schemas, PlanAdvisories.none(), SchemaDerivation.none()), queries,
                new ArtifactMutationService(store, new EmptyDesiredStore(), new EmptyStateStore(),
                        new EmptyObservationStore(), new EmptySrsMetaStore(),
                        new AuditGate(record -> {}, Clock.systemUTC()), DataBrowserFollows.NONE),
                new SourceRepresentation(() -> { throw new AssertionError("visibility must not render the catalog"); }));
        java.util.function.Consumer<List<io.tapstate.core.model.TableRef>> configure = tables -> store.seed(
                new SourceResource("sales", null, "mongodb", Map.of(), null, tables, null, null));
        configure.accept(List.of(io.tapstate.core.model.TableRef.literal("orders"),
                io.tapstate.core.model.TableRef.spec("customers", null, null)));
        var before = projection.conversationVisibility();
        for (int i = 0; i < 100; i++) {
            assertThat(before.test(customer)).isTrue();
            assertThat(before.test(orders)).isTrue();
        }
        assertThat(store.inventoryReads).isEqualTo(1);
        assertThat(before.test(java.util.Set.of("sales"))).isFalse();
        configure.accept(List.of(io.tapstate.core.model.TableRef.literal("orders")));
        var narrowed = projection.conversationVisibility();
        assertThat(narrowed.test(customer)).isFalse();
        assertThat(narrowed.test(orders)).isTrue();
        assertThat(narrowed.test(sourceOnly)).isTrue();
        configure.accept(List.of(io.tapstate.core.model.TableRef.regex("customer.*")));
        assertThat(projection.conversationVisibility().test(customer)).isTrue();
        assertThat(projection.conversationVisibility().test(orders)).isFalse();
        configure.accept(List.of(io.tapstate.core.model.TableRef.regex("[")));
        assertThat(projection.conversationVisibility().test(customer)).isFalse();
        configure.accept(null);
        assertThat(projection.conversationVisibility().test(java.util.Set.of("sales"))).isTrue();
        assertThat(projection.conversationVisibility().test(customer)).isTrue();
        store.resources.clear();
        assertThat(projection.conversationVisibility().test(customer)).isFalse();
        assertThat(projection.conversationVisibility().test(sourceOnly)).isFalse();
        assertThat(ConversationDependencies.sourceIds(customer)).containsExactly("sales");
    }

    @Test
    void managedTargetDisplayComesFromAuthorityAndCannotBeSelectedAsAnInput() {
        store.managedDefault = "views";
        store.seed(new SourceResource("views", null, "mongodb", Map.of("uri", "mongodb://user:private@host/master"), null, null, null, null));
        store.seed(new SourceResource("forged", new Metadata(Map.of("store", "true"), null), "mongodb", Map.of("uri", "mongodb://other/master"), null, null, null, null));
        assertThat(sources.get("views").metadata().labels()).containsEntry("store", "true");
        assertThat(sources.get("forged").metadata().labels()).doesNotContainKey("store");
        assertThat(((SourceResource)store.get("views").orElseThrow()).metadata()).isNull();
        var apply = new ApplyService(() -> catalog, store, new AuditGate(record -> {}, Clock.systemUTC()),
                schemas, PlanAdvisories.none(), SchemaDerivation.none());
        var failure = catchThrowable(() -> apply.planPreviewWorkspace(List.of(new ArtifactDraft(null,
                "version: tapstate/v1\nkind: pipeline\nid: p\nsource: views\nview: {from: orders, primary_key: id}\n"))));
        assertThat(failure).isInstanceOf(TapstateException.class);
        assertThat(((TapstateException)failure).code()).isEqualTo(ControlError.MALFORMED_REQUEST);
    }

    @Test
    void createAndReplaceUseGenericConditionalWrites() {
        SourceView created = sources.create("alice", input("orders", "before"));

        assertThat(store.batchWrites).singleElement().satisfies(write -> {
            assertThat(write.resource().id()).isEqualTo("orders");
            assertThat(write.intent()).isEqualTo(ArtifactWrite.Intent.CREATE_ONLY);
        });

        store.batchWrites.clear();
        SourceView replaced = sources.replace(
                "alice", "orders", created.contentHash(), input("orders", "after"));

        assertThat(replaced.metadata().description()).isEqualTo("after");
        assertThat(store.batchWrites).singleElement().satisfies(write -> {
            assertThat(write.intent()).isEqualTo(ArtifactWrite.Intent.REPLACE_ONLY);
            assertThat(write.expectedContentHash()).isEqualTo(created.contentHash());
        });
    }

    @Test
    void candidateWorkspaceFailureWritesNothing() {
        SourceView created = sources.create("alice", input("orders", "before"));
        store.seed((Resource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: nightly
                source: orders
                settings: { schedule: "0 2 * * *" }
                transforms:
                  - id: selected
                    type: filter
                    from: [orders]
                    expr: "op != 'd'"
                view:
                  id: orders_view
                  from: selected
                  primary_key: id
                  storage:
                    warm:
                      collection: orders_view
                """));
        store.batchWrites.clear();

        Throwable failure = catchThrowable(() -> sources.replace(
                "alice", "orders", created.contentHash(), input("orders", "after", "cdc")));

        assertThat(failure).isInstanceOf(TapstateException.class);
        TapstateException diagnostic = (TapstateException) failure;
        assertThat(diagnostic.code()).isEqualTo(DslError.MODE_MISMATCH);
        assertThat(diagnostic.args())
                .containsEntry("field", "schedule")
                .containsEntry("mode", "cdc")
                .containsEntry("path", "settings.schedule");
        assertThat(store.batchWrites).isEmpty();
        assertThat(hash(store.get("orders").orElseThrow())).isEqualTo(created.contentHash());
    }

    @Test
    void creatingAnUnrelatedSourceDoesNotRevalidateAnExistingPipelineRuntimeGate() {
        store.seed((Resource) new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: mysql_feynman
                connector: mysql
                config: { host: localhost, database: feynman, username: app }
                mode: cdc
                """));
        store.seed((Resource) new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: mongodb_target
                connector: mongodb
                config: { host: localhost, database: warehouse }
                mode: cdc
                """));
        store.seed((Resource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: existing_sync
                source: mysql_feynman
                serve:
                  from: BB_0727
                  sync:
                    - id: mongodb_BB_0727
                      source: mongodb_target
                """));
        schemas.save(new DiscoveredSourceModel(
                "mysql_feynman", "mysql", 0L, new SourceModel(List.of(new SourceTable(
                        "BB_0727", List.of(new SourceField("value", "varchar")),
                        List.of(), List.of())))));

        SourceView created = sources.create("alice", input("test_1", "new source"));

        assertThat(created.id()).isEqualTo("test_1");
        assertThat(store.get("test_1")).isPresent();
    }

    @Test
    void replacingASourceUsedByAPipelineStillEnforcesThePipelineRuntimeGate() {
        SourceView created = sources.create("alice", input("mysql_feynman", "before"));
        store.seed((Resource) new DslParser().parse("""
                version: tapstate/v1
                kind: source
                id: mongodb_target
                connector: mongodb
                config: { host: localhost, database: warehouse }
                mode: cdc
                """));
        store.seed((Resource) new DslParser().parse("""
                version: tapstate/v1
                kind: pipeline
                id: existing_sync
                source: mysql_feynman
                serve:
                  from: orders
                  sync:
                    - id: mongodb_orders
                      source: mongodb_target
                """));
        schemas.save(new DiscoveredSourceModel(
                "mysql_feynman", "mysql", 0L, new SourceModel(List.of(new SourceTable(
                        "orders", List.of(new SourceField("value", "varchar")),
                        List.of(), List.of())))));

        Throwable failure = catchThrowable(() -> sources.replace(
                "alice", "mysql_feynman", created.contentHash(), input("mysql_feynman", "after")));

        assertThat(failure).isInstanceOf(TapstateException.class);
        assertThat(((TapstateException) failure).code()).isEqualTo(DslError.UPSERT_NEEDS_KEY);
        assertThat(store.get("mysql_feynman")).isPresent();
    }

    @Test
    void deleteDelegatesToTheGenericArtifactDeletionPath() {
        SourceView created = sources.create("alice", input("orders", "before"));

        sources.delete("alice", "orders", created.contentHash());

        assertThat(store.deletes).containsExactly(created.contentHash());
        assertThat(store.get("orders")).isEmpty();
    }

    private static SourceInput input(String id, String description) {
        return input(id, description, "snapshot");
    }

    private static SourceInput input(String id, String description, String mode) {
        return new SourceInput(
                id,
                new Metadata(Map.of("team", "data"), description),
                "mysql",
                Map.of("host", "localhost", "port", "3306", "database", "orders", "username", "app"),
                mode,
                List.of(new SourceTableDraft("literal", "orders", null, null, null, null)),
                Map.of(),
                null,
                Map.of(),
                List.of());
    }

    private static String hash(Resource resource) {
        return CanonicalHash.of(resource);
    }

    private static final class RecordingArtifactStore implements ArtifactStore {
        int inventoryReads;
        @Override public ReadableInventory readableInventory(String kind) {
            inventoryReads++;
            return ArtifactStore.super.readableInventory(kind);
        }
        String managedDefault;
        @Override public Optional<String> managedDefaultSourceId() { return Optional.ofNullable(managedDefault); }

        private final Map<String, Resource> resources = new LinkedHashMap<>();
        private final List<ArtifactWrite> batchWrites = new ArrayList<>();
        private final List<String> deletes = new ArrayList<>();

        void seed(Resource resource) {
            resources.put(resource.id(), resource);
        }

        @Override
        public synchronized ArtifactBatchWrite writeAll(List<ArtifactWrite> writes) {
            batchWrites.addAll(writes);
            for (ArtifactWrite write : writes) {
                Resource current = resources.get(write.resource().id());
                if (write.intent() == ArtifactWrite.Intent.CREATE_ONLY && current != null) {
                    return ArtifactBatchWrite.refused(write.resource().id(), ArtifactMutation.ALREADY_EXISTS);
                }
                if (write.intent() == ArtifactWrite.Intent.REPLACE_ONLY) {
                    if (current == null) {
                        return ArtifactBatchWrite.refused(write.resource().id(), ArtifactMutation.NOT_FOUND);
                    }
                    if (!hash(current).equals(write.expectedContentHash())) {
                        return ArtifactBatchWrite.refused(write.resource().id(), ArtifactMutation.VERSION_CONFLICT);
                    }
                }
            }
            writes.forEach(write -> resources.put(write.resource().id(), write.resource()));
            return ArtifactBatchWrite.applied();
        }

        @Override
        public synchronized ArtifactMutation delete(String id, String expectedContentHash) {
            deletes.add(expectedContentHash);
            Resource current = resources.get(id);
            if (current == null) {
                return ArtifactMutation.NOT_FOUND;
            }
            if (!hash(current).equals(expectedContentHash)) {
                return ArtifactMutation.VERSION_CONFLICT;
            }
            resources.remove(id);
            return ArtifactMutation.DELETED;
        }

        @Override
        public void saveAll(List<Resource> artifacts) {
            artifacts.forEach(resource -> resources.put(resource.id(), resource));
        }

        @Override
        public Optional<Resource> get(String id) {
            return Optional.ofNullable(resources.get(id));
        }

        @Override
        public List<Resource> list() {
            return List.copyOf(resources.values());
        }

        private static String hash(Resource resource) {
            return CanonicalHash.of(resource);
        }
    }

    private static final class InMemorySchemaStore implements SchemaStore {
        private final Map<String, DiscoveredSourceModel> models = new LinkedHashMap<>();

        @Override
        public Optional<DiscoveredSourceModel> get(String sourceId) {
            return Optional.ofNullable(models.get(sourceId));
        }

        @Override
        public void save(DiscoveredSourceModel model) {
            models.put(model.connectionId(), model);
        }
    }

    private static final class EmptyDesiredStore implements DesiredStore {
        @Override public Optional<DesiredState> read(String pipelineId) { return Optional.empty(); }
        @Override public void save(DesiredState desired) { }
        @Override public List<String> pipelineIds() { return List.of(); }
        @Override public void delete(String pipelineId) { }
    }

    private static final class EmptyStateStore implements StateStore {
        @Override public Optional<CheckpointDoc> read(String pipelineId) { return Optional.empty(); }
        @Override public void create(String pipelineId, String stateJson, Instant touchTime) { }
        @Override public CasOutcome compareAndSwap(
                String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
            throw new UnsupportedOperationException();
        }
        @Override public void delete(String pipelineId) { }
    }

    private static final class EmptyObservationStore implements ObservationStore {
        @Override public Optional<Observation> read(String pipelineId) { return Optional.empty(); }
        @Override public void save(Observation observation) { }
        @Override public void delete(String pipelineId) { }
    }

    private static final class EmptySrsMetaStore implements SrsMetaStore {
        @Override public Optional<SrsMeta> read(String miningChainId) { return Optional.empty(); }
        @Override public void create(String miningChainId, String retention) { }
        @Override public void advanceSourceReadOffset(String miningChainId, ChainPosition sourceReadOffset) { }
        @Override public void rewindSourceReadOffset(String miningChainId, String token) { }
        @Override public void upsertConsumerOffset(String miningChainId, ConsumerOffset offset) { }
        @Override public void advanceConsumerReadSeq(
                String miningChainId, String pipelineId, String table, long lastReadSeq) { }
        @Override public void advanceSinkAcked(String miningChainId, String pipelineId, ChainPosition position) { }
        @Override public void setCdcStart(
                String miningChainId, String pipelineId, String cdcStartPosition, long snapshotEpoch) { }
        @Override public long openEpoch(String miningChainId) { return 0; }
        @Override public void appendSchemaVersion(String miningChainId, SchemaVersion version) { }
        @Override public void markSnapshotComplete(String miningChainId, String pipelineId, String table) { }
        @Override public List<String> miningChainIdsWithConsumer(String pipelineId) { return List.of(); }
        @Override public void detachConsumer(String miningChainId, String pipelineId) { }
        @Override public void dropChain(String miningChainId) { }
    }
}
