package io.tapstate.e2e;

import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.StorageBinding;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.bson.Document;

/** One explicit native installation per scenario; server restarts reuse it without preparing again. */
final class PreparedNativeStore implements AutoCloseable {
    private final String configurationDatabase;
    private final String cacheDatabase;
    private final String masterDatabase;
    private final String cluster;
    private final String username;
    private final String password;
    private final SourceResource borrowedMaster;
    private final Function<String, String> uriForDatabase;
    private final boolean separateConfiguration;
    private boolean retainConnectors;
    private Path connectorDirectory;

    private PreparedNativeStore(String cluster, String username, String password, SourceResource borrowedMaster,
            Function<String, String> uriForDatabase, boolean separateConfiguration) {
        String identity = "e2e_" + UUID.randomUUID().toString().replace("-", "");
        configurationDatabase = identity + "_config";
        cacheDatabase = identity + "_cache";
        masterDatabase = identity + "_master";
        this.cluster = cluster; this.username = username; this.password = password;
        this.borrowedMaster = borrowedMaster;
        this.uriForDatabase = uriForDatabase;
        this.separateConfiguration = separateConfiguration;
    }

    PreparedNativeStore retainingConnectorDirectory() {
        retainConnectors = true;
        return this;
    }

    synchronized Path connectorDirectory() {
        if (retainConnectors && connectorDirectory == null) connectorDirectory = ServerHandle.privateStagingDirectory();
        return connectorDirectory;
    }

    private void discardConnectorDirectory() {
        if (connectorDirectory != null) ServerHandle.discardStagingDirectory(connectorDirectory);
    }

    static PreparedNativeStore createCloud() {
        return createCloud(SharedMongo::replicaSetUrl, false);
    }

    /** CONFIG faults can be isolated from the local CACHE and application data domains. */
    static PreparedNativeStore createCloud(Function<String, String> configurationUris) {
        return createCloud(configurationUris, true);
    }

    private static PreparedNativeStore createCloud(Function<String, String> configurationUris, boolean separateConfiguration) {
        var result = new PreparedNativeStore("e2e-" + UUID.randomUUID(), null, null, null,
                database -> database.endsWith("_config") ? configurationUris.apply(database) : SharedMongo.replicaSetUrl(database),
                separateConfiguration);
        try {
            var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, result.cacheUri(), result.cacheDatabase, null);
            NativeMongoStorageFixture.prepareCloud(result.configurationUri(), cache, result.masterUri(), result.cluster);
            return result;
        } catch (RuntimeException | Error failure) {
            try { result.close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    static PreparedNativeStore createCurrentOnPrem() {
        return install("e2e-" + UUID.randomUUID(), "e2e", "e2e-password", null, SharedMongo::replicaSetUrl, true);
    }

    static PreparedNativeStore create() {
        return create("e2e", "e2e-password");
    }

    static PreparedNativeStore createFromRelease(Path jar, Path directory) throws Exception {
        return createFromRelease(jar, directory, "e2e-" + UUID.randomUUID());
    }

    static PreparedNativeStore createFromRelease(Path jar, Path directory, String clusterId) throws Exception {
        var result = new PreparedNativeStore(clusterId, "e2e", "e2e-password", null,
                SharedMongo::replicaSetUrl, false);
        try {
            var fixtureClasses = Path.of(NativeMongoStorageFixture.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path output = directory.resolve("released-storage.log");
            var initializer = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Xmx256m", "-XX:ActiveProcessorCount=2", "-Dloader.path=" + fixtureClasses,
                    "-Dloader.main=" + NativeMongoStorageFixture.class.getName(), "-cp", jar.toString(),
                    "org.springframework.boot.loader.launch.PropertiesLauncher", result.configurationUri(),
                    result.cacheUri(), result.cacheDatabase(), result.masterUri(), result.clusterId(),
                    result.username(), result.password())
                    .redirectErrorStream(true).redirectOutput(output.toFile()).start();
            try {
                if (!initializer.waitFor(45, java.util.concurrent.TimeUnit.SECONDS) || initializer.exitValue() != 0)
                    throw new AssertionError("Released storage preparation failed: " + java.nio.file.Files.readString(output));
            } finally {
                if (initializer.isAlive()) initializer.destroyForcibly().waitFor();
            }
            return result;
        } catch (Exception | Error failure) {
            try { result.close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    /** Uses the scenario's own Mongo server so a fault reaches all three installed domains. */
    static PreparedNativeStore createOn(NetworkedMongo server) {
        return install("e2e-" + UUID.randomUUID(), "e2e", "e2e-password", null, server::uriForThisHost);
    }

    static PreparedNativeStore createOn(org.testcontainers.containers.MongoDBContainer mongo) {
        return createOn(mongo::getReplicaSetUrl);
    }

    static PreparedNativeStore createOn(Function<String, String> replicaSetUri) {
        return install("e2e-" + UUID.randomUUID(), "e2e", "e2e-password", null, replicaSetUri);
    }

    static PreparedNativeStore create(String username, String password) {
        return create("e2e-" + UUID.randomUUID(), username, password);
    }

    static PreparedNativeStore create(String cluster, String username, String password) {
        return install(cluster, username, password, null);
    }

    /** The scenario owns this target, including an endpoint currently unavailable after installation. */
    static PreparedNativeStore withBorrowedMaster(String cluster, String username, String password, SourceResource target) {
        return install(cluster, username, password, java.util.Objects.requireNonNull(target));
    }

    private static PreparedNativeStore install(String cluster, String username, String password, SourceResource target) {
        return install(cluster, username, password, target, SharedMongo::replicaSetUrl);
    }

    private static PreparedNativeStore install(String cluster, String username, String password, SourceResource target,
            Function<String, String> uriForDatabase) {
        return install(cluster, username, password, target, uriForDatabase, false);
    }

    private static PreparedNativeStore install(String cluster, String username, String password, SourceResource target,
            Function<String, String> uriForDatabase, boolean currentSetup) {
        var result = new PreparedNativeStore(cluster, username, password, target, uriForDatabase, false);
        try {
            var cache = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, result.cacheUri(), result.cacheDatabase, null);
            if (target == null) NativeMongoStorageFixture.prepare(result.configurationUri(), cache, result.masterUri(), cluster, username, password, currentSetup);
            else NativeMongoStorageFixture.prepare(result.configurationUri(), cache, target, cluster, username, password);
            return result;
        } catch (RuntimeException | Error failure) {
            try { result.close(); } catch (RuntimeException cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    String configurationUri() { return uriForDatabase.apply(configurationDatabase); }
    String cacheUri() { return uriForDatabase.apply(cacheDatabase); }
    String masterUri() { requireOwnedMaster(); return uriForDatabase.apply(masterDatabase); }
    String configurationDatabase() { return configurationDatabase; }
    String cacheDatabase() { return cacheDatabase; }
    String masterDatabase() { requireOwnedMaster(); return masterDatabase; }
    private void requireOwnedMaster() {
        if (borrowedMaster != null) throw new IllegalStateException("the scenario owns the borrowed master endpoint");
    }
    String clusterId() { return cluster; }
    String username() { return username; }
    String password() { return password; }

    /** Reads the retained connector identity from its original native note scope. */
    Optional<byte[]> chainNote(String chain, String key) {
        String namespace = "pdk.chain." + chain;
        try (var configuration = MongoConfigurationDomain.openExisting(
                    new MongoConnectionSettings(configurationUri(), null, Duration.ofSeconds(5)));
                var client = MongoClients.create(configurationUri())) {
            long binding = configuration.bindings().load().orElseThrow().bindingVersion();
            var database = client.getDatabase(configurationDatabase);
            var id = new Document("bindingVersion", binding).append("namespace", namespace);
            if (SystemCollections.PDK_NOTE_SCOPES.on(database)
                    .find(new Document("_id", id)).first() == null) return Optional.empty();
            var owner = new RequiredNoteOwner(binding, namespace, RequiredNoteOwner.Kind.CHAIN, chain, 0);
            var scope = configuration.requiredNotes().open(owner);
            return Optional.ofNullable(configuration.requiredNotes().read(scope, key).bytes());
        }
    }

    void loginAndAwaitBusiness(ControlPlane control) {
        control.login(username, password);
        awaitBusiness(control);
    }

    void awaitBusiness(ControlPlane control) {
        var last = new java.util.concurrent.atomic.AtomicReference<java.util.Map<?, ?>>();
        Await.until("the prepared installation to admit business work", () -> {
            var observed = control.storageStatusDuringStartup();
            if (observed.isEmpty()) {
                last.set(java.util.Map.of("code", io.tapstate.control.core.ControlError.STORAGE_UNAVAILABLE.code()));
                return false;
            }
            var status = observed.get();
            last.set(status);
            if (!cluster.equals(status.get("clusterId"))) throw new AssertionError("the server opened a different installation");
            return "READY".equals(status.get("businessPhase"));
        }, () -> String.valueOf(last.get()));
    }

    /** The surrounding try-with-resources must close every server before closing this owner. */
    @Override public void close() {
        try (var config = MongoClients.create(configurationUri());
             var local = separateConfiguration ? MongoClients.create(cacheUri()) : null) {
            var owned = borrowedMaster == null ? List.of(configurationDatabase, cacheDatabase, masterDatabase)
                    : List.of(configurationDatabase, cacheDatabase);
            for (String database : owned) {
                var client = separateConfiguration && !configurationDatabase.equals(database) ? local : config;
                client.getDatabase(database).drop();
            }
        } finally {
            discardConnectorDirectory();
        }
    }

    /** A disposal attempt shares its remaining allowance across the original databases. */
    void close(long deadline) {
        try (var config = MongoClients.create(configurationUri());
             var local = separateConfiguration ? MongoClients.create(cacheUri()) : null) {
            var owned=borrowedMaster==null?List.of(configurationDatabase,cacheDatabase,masterDatabase)
                    :List.of(configurationDatabase,cacheDatabase);
            for(String database:owned){
                long remaining=deadline-System.nanoTime();
                if(remaining<=0)throw new AssertionError("the owned database disposal deadline expired");
                var client = separateConfiguration && !configurationDatabase.equals(database) ? local : config;
                client.getDatabase(database).withTimeout(remaining,java.util.concurrent.TimeUnit.NANOSECONDS).drop();
            }
        } finally {
            discardConnectorDirectory();
        }
    }
}
