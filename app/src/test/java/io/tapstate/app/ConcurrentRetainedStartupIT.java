package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.testsupport.RequiresDocker;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.utility.DockerImageName;

@RequiresDocker
class ConcurrentRetainedStartupIT {
    @Test
    void aPeerOpeningDuringHistoryPreparationAdmitsBusinessWithoutLogin() {
        try (var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0"))) {
            mongo.start();
            var store = NativeAppStorage.create(mongo, "concurrent", StorageBinding.Mode.OP, "retained");
            var properties = new MongoProperties();
            properties.setUri(store.configurationUri());
            var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,
                    store.cacheUri(), store.cacheDatabase(), null);
            var timeout = Duration.ofSeconds(5);
            try (var client = MongoClients.create(store.cacheUri());
                 var first = MongoConfigurationDomain.openForBusinessStartup(
                         new MongoConnectionSettings(store.configurationUri(), null, timeout), store.clusterId());
                 var domain = MongoCacheDomain.connect(cache, timeout, "first");
                 var peer = new StorageRoot(properties, CloudRuntimeSettings.resolve(new CloudProperties()), null,
                         BootId.fresh(), new MetricsHistoryProperties(), new RandomTokenSecrets(), Clock.systemUTC(), new byte[32])) {
                var schemas = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(client.getDatabase(store.cacheDatabase()));
                var key = new Document("_id", "business");
                var entered = new AtomicBoolean();
                var business = org.mockito.Mockito.mock(StorageRuntime.Business.class);
                org.mockito.Mockito.when(business.available()).thenReturn(true);
                // Yield the first opener at its first checkpoint after the real journal commit.
                first.openClusterRecoveryStorage(store.preparation(), domain, () -> {
                    if (entered.get()) return;
                    var schema = schemas.find(key).first();
                    if (!"PREPARING".equals(schema.getString("phase"))) return;
                    assertThat(schema).containsKey("clusterRecoveryPreparation");
                    entered.set(true);
                    peer.loadExisting(ignored -> business);
                });
                assertThat(entered).isTrue();
                assertThat(schemas.find(key).first().getString("phase")).isEqualTo("READY");
                assertThat(peer.phase()).isEqualTo(StorageRoot.Phase.BUSINESS_READY);
                org.mockito.Mockito.verify(business).start();
            }
        }
    }
}
