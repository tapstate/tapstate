package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.control.core.ApplyService;
import io.tapstate.control.core.ArtifactDraft;
import io.tapstate.control.core.ArtifactOutcome;
import io.tapstate.control.core.AuditGate;
import io.tapstate.control.core.PlanAdvisories;
import io.tapstate.core.catalog.TapstateCatalog;
import io.tapstate.core.common.TapstateType;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.SourceField;
import io.tapstate.spi.store.SourceModel;
import io.tapstate.spi.store.SourceTable;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.StorePort;
import io.tapstate.testsupport.ContainerLabels;
import io.tapstate.testsupport.RequiresDocker;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Clock;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

@RequiresDocker
class ResolveStoredViewStoreIT {
    @Test
    void singlePipelineApplyResolvesItsImplicitViewStore() throws Exception {
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))) {
            ContainerLabels.configure(mongo);
            mongo.start();
            var settings = new MongoConnectionSettings(
                    mongo.getReplicaSetUrl("resolve_stored_view"), null, Duration.ofSeconds(5));
            var scope = new StorageSetupScope("cluster-view", "installation-view", "setup-view", 1);
            try (var domain = MongoConfigurationBootstrap.prepare(settings, scope.clusterId(),
                    scope.installationId(), scope.operationId(), scope.generation())) {
                var parser = new DslParser();
                var atlas = (SourceResource) parser.parse("""
                        version: tapstate/v1
                        kind: source
                        id: atlas-store
                        connector: mongodb
                        config: { uri: 'mongodb://localhost/materialized' }
                        """);
                var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                        "mongodb://localhost/cache", "cache", null);
                domain.bindings().commitWithFirstCache(scope, StorageBinding.Mode.CLOUD, cache, atlas);
                domain.bindings().complete(scope);
                var artifacts = domain.artifacts();
                assertThat(artifacts.managedDefaultSourceId()).contains(atlas.id());
                artifacts.saveAll(List.of(parser.parse("""
                        version: tapstate/v1
                        kind: source
                        id: orders_src
                        connector: mysql
                        config: { host: localhost }
                        mode: cdc
                        tables: [orders]
                        """), parser.parse("""
                        version: tapstate/v1
                        kind: source
                        id: archive
                        connector: mongodb
                        config: { uri: 'mongodb://localhost/archive' }
                        """)));
                var ports = new InMemoryStorePort();
                ports.schemas().save(new DiscoveredSourceModel("orders_src", "mysql", 1,
                        new SourceModel(List.of(new SourceTable("orders",
                                List.of(new SourceField("id", "bigint", TapstateType.INT64)),
                                List.of("id"), List.of())))));
                StorePort store = mock(StorePort.class, delegatesTo(ports));
                doReturn(artifacts).when(store).artifacts();
                var audit = new AuditGate(record -> {}, Clock.systemUTC());
                var apply = new ApplyService(TapstateCatalog::load, artifacts, audit, store.schemas(),
                        PlanAdvisories.none(), new StoreBackedDerivedSchemas(store, audit));
                String yaml = """
                        version: tapstate/v1
                        kind: pipeline
                        id: view_and_sync
                        source: orders_src
                        view:
                          id: order_view
                          from: orders
                          primary_key: id
                          storage:
                            warm:
                              collection: orders
                        serve:
                          from: orders
                          sync: [{ id: out, source: archive, match_fields: [id] }]
                        """;
                PipelineResource pipeline = (PipelineResource) parser.parse(yaml);
                assertThat(artifacts.draftPublicationInventory(pipeline)).isPresent();
                var drafts = List.of(new ArtifactDraft("pipeline", yaml));
                var checked = apply.validate(drafts, true);
                assertThat(checked.valid()).as("validation diagnostics: %s", checked.diagnostics()).isTrue();
                assertThat(artifacts.get(pipeline.id())).isEmpty();
                var applied = apply.apply("alice", drafts, true);
                assertThat(applied.outcomes()).singleElement().satisfies(outcome -> {
                    assertThat(outcome.id()).isEqualTo(pipeline.id());
                    assertThat(outcome.change()).isEqualTo(ArtifactOutcome.Change.CREATED);
                });
                assertThat(artifacts.get(atlas.id()).map(CanonicalHash::of)).contains(CanonicalHash.of(atlas));
            }
        }
    }
}
