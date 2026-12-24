package io.tapstate.e2e;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.app.BCryptPasswordHasher;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.spi.store.User;
import java.time.Duration;
import java.util.Map;

/** Prepares native storage through actual initialization ports; this does not exercise the installation UI. */
public final class NativeMongoStorageFixture {
    static final String USER = "admin", PASSWORD = "native-restart-password";

    private NativeMongoStorageFixture() {}

    /** Called by the released application loader so the origin writes its own storage layout. */
    public static void main(String[] args) {
        var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, args[1], args[2], null);
        prepare(args[0], cache, args[3], args[4], args[5], args[6]);
    }

    static void prepare(String configUri, StorageBinding.Connection cacheBinding, String targetUri, String cluster) {
        prepare(configUri, cacheBinding, targetUri, cluster, USER, PASSWORD);
    }

    static void prepare(String configUri, StorageBinding.Connection cacheBinding, String targetUri, String cluster,
            String username, String password) {
        prepare(configUri, cacheBinding, targetUri, cluster, username, password, false);
    }

    static void prepare(String configUri, StorageBinding.Connection cacheBinding, String targetUri, String cluster,
            String username, String password, boolean currentSetup) {
        var target = new SourceResource("views", null, "mongodb", Map.of("isUri", true, "uri", targetUri), null, null, null, null);
        prepare(configUri, cacheBinding, target, cluster, username, password, StorageBinding.Mode.OP, currentSetup);
    }

    static void prepareCloud(String configUri, StorageBinding.Connection cacheBinding, String targetUri, String cluster) {
        var target = new SourceResource(StorageBinding.defaultSourceId(StorageBinding.Mode.CLOUD), null, "mongodb", Map.of("isUri", true, "uri", targetUri), null, null, null, null);
        prepare(configUri, cacheBinding, target, cluster, null, null, StorageBinding.Mode.CLOUD, false);
    }

    static void prepare(String configUri, StorageBinding.Connection cacheBinding, SourceResource target, String cluster,
            String username, String password) {
        prepare(configUri, cacheBinding, target, cluster, username, password, StorageBinding.Mode.OP, false);
    }

    private static void prepare(String configUri, StorageBinding.Connection cacheBinding, SourceResource target, String cluster,
            String username, String password, StorageBinding.Mode mode, boolean currentSetup) {
        var scope = new StorageSetupScope(cluster, "installation", "setup", 1);
        try (var configuration = MongoConfigurationBootstrap.prepare(
                new MongoConnectionSettings(configUri, null, Duration.ofSeconds(5)), cluster, "installation", "setup", 1)) {
            var committed = configuration.bindings().commitWithFirstCache(scope, mode, cacheBinding, target);
            try (var cache = MongoCacheDomain.connect(cacheBinding, Duration.ofSeconds(5), "fixture")) {
                cache.prepareFirstAuth(committed.firstCreation().orElseThrow());
                if (currentSetup) {
                    configuration.prepareInitialValidationSchema(committed.preparation(), cache, () -> {});
                    configuration.prepareInitialValidationAlertHandoff(committed.preparation(), () -> {});
                } else {
                    cache.prepareInitialBusiness(committed.preparation(), () -> {});
                }
                configuration.bindings().complete(scope);
                if (currentSetup) configuration.prepareClusterRecoveryStorage(committed.preparation(), cache, () -> {});
            }
            if (mode == StorageBinding.Mode.OP) configuration.firstAdmin().create(configuration.firstAdmin().load().orElseThrow().scope(),
                    new User(username, new BCryptPasswordHasher().hash(password), "admin"));
        }
    }
}
