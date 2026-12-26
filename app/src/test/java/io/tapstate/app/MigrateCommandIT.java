package io.tapstate.app;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationBootstrap;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.core.alerting.AlarmKey;
import io.tapstate.core.alerting.AlertChannelPolicy.Deployment;
import io.tapstate.core.model.SourceResource;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageSetupScope;
import io.tapstate.testsupport.RequiresDocker;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests read-only inspection modes and explicit CONFIG marker preparation against a real store.
 */
@RequiresDocker
class MigrateCommandIT {

    private static final DockerImageName MONGO_IMAGE = DockerImageName.parse("mongo:7.0");

    @Container
    private static final MongoDBContainer REPLICA_SET = new MongoDBContainer(MONGO_IMAGE);

    private static MongoClient client;

    @AfterAll
    static void closeClient() {
        if (client != null) {
            client.close();
        }
    }

    @Test
    void listingWhatThisBuildCarriesNeedsNoStoreAtAll() {
        // Asked of a build, not of an installation -- which is what the release comparison needs, and
        // why it must answer with nothing running and nothing configured.
        Output output = run("migrate", "--list", "--tapstate.store.mongo.uri=mongodb://127.0.0.1:1/nowhere");

        assertThat(output.exitCode).isZero();
        assertThat(output.out).contains("1 V1BaselineIndexes");
    }

    @Test
    void statusOnAStoreNobodyHasMigratedReportsWhatWouldRunAndTouchesNothing() {
        String database = "migrate_status";
        drop(database);

        Output output = run("migrate", "--status", uriArgument(database));

        assertThat(output.exitCode).isZero();
        assertThat(output.out).contains("installed: 0")
                .contains("supported: "
                        + io.tapstate.adapters.mongostore.migration.MigrationRunner.SUPPORTED_VERSION)
                .contains("V1BaselineIndexes").contains("V2StructuredArtifacts")
                .contains("V3RecordedSrsSwitches")
                .contains("V4DiscardInventedPositions")
                .contains("V5SplitSourceSchemas").contains("V6SplitDerivedSchemas")
                .contains("V7RepairBlankPipelines").contains("V8DiscardViewSchemaPolicies")
                .contains("V9RateHistoryIndexes")
                .contains("V10SrsConsumerOffsetIndexes")
                .contains("V11RateHistoryKeysetIndex")
                .contains("V12EncryptSourceConfigs");
        assertThat(collectionNames(database))
                .as("the command is read-only; it must not bring the store part way forward while "
                        + "reporting on it")
                .isEmpty();
    }

    @Test
    void aDryRunNamesTheIndexesItWouldBuildWithoutBuildingThem() {
        String database = "migrate_dryrun";
        drop(database);

        Output output = run("migrate", "--dry-run", uriArgument(database));

        assertThat(output.exitCode).isZero();
        assertThat(output.out).contains("sessions.secretHash_issuer_idx").contains("(to build)");
        assertThat(collectionNames(database)).isEmpty();
    }

    @Test
    void afterAStartHasMigratedTheStoreThereIsNothingPending() {
        String database = "migrate_done";
        drop(database);
        try (io.tapstate.adapters.mongostore.MongoConnection connection =
                new io.tapstate.adapters.mongostore.MongoConnection(
                        new io.tapstate.adapters.mongostore.MongoConnectionSettings(
                                uri(database), null, java.time.Duration.ofSeconds(5)))) {
            connection.verify();
        }

        Output output = run("migrate", "--status", uriArgument(database));

        assertThat(output.out)
                .contains("installed: "
                        + io.tapstate.adapters.mongostore.migration.MigrationRunner.SUPPORTED_VERSION)
                .contains("pending:   none");
    }

    @Test
    void aStoreThatCannotBeReachedIsReportedAsACodedDiagnosticRatherThanAStack() {
        // The state this command is most often reached in is one where something is wrong. A driver
        // stack here would be the same answer as no answer.
        Output output = run("migrate", "--status",
                "--tapstate.store.mongo.uri=mongodb://127.0.0.1:1/nowhere?replicaSet=rs0",
                "--tapstate.store.mongo.server-selection-timeout=1s");

        assertThat(output.exitCode).isEqualTo(1);
        assertThat(output.err).contains("Cannot reach the store");
        assertThat(output.err).doesNotContain("com.mongodb");
    }

    @Test
    void directoryInspectsOnlyTheInstalledConfigWithoutAdvancingIt(@org.junit.jupiter.api.io.TempDir Path work) {
        String database = "migrate_installed";
        drop(database);
        var files = InstallationFiles.initialize(work.resolve("installation"));
        var scope = files.stage().scope();
        files.saveConnection(uri(database), null);
        var hash = OnPremInstallation.configurationHash(OnPremInstallation.connection(files));
        files.saveStage(files.stage().withHandoff(InstallationFiles.Handoff.RESTARTED, hash));
        var settings = new MongoConnectionSettings(uri(database), null, Duration.ofSeconds(5));
        try (var config = MongoConfigurationBootstrap.prepare(settings, scope.clusterId(), scope.installationId(),
                scope.operationId(), scope.generation())) {
            assertThat(config.clusterId()).isEqualTo(scope.clusterId());
        }
        var markers = client().getDatabase(database).getCollection("schema_migrations");
        markers.updateOne(new Document("_id", "config"), new Document("$set", new Document("installedVersion", 4))
                .append("$unset", new Document("builderConversations", "").append("conversationBaseVersion", "")));
        try (var config = MongoConfigurationDomain.open(settings, scope.clusterId())) {
            assertThat(config.schemaVersion()).isEqualTo(4);
        }

        var before = snapshot(database);
        String directory = "--tapstate.installation.directory=" + files.directory();
        for (String mode : List.of("--status", "--dry-run", "")) {
            var result = mode.isEmpty() ? run("migrate", directory) : run("migrate", mode, directory);
            assertThat(result.exitCode()).as(result.err()).isZero();
            assertThat(result.out().lines().toList()).containsExactly("installed: 4", "supported: 7",
                    (mode.equals("--dry-run") ? "would run: none" : "pending:   none")
                            + " (manual CONFIG activations excluded)");
            assertThat(snapshot(database)).isEqualTo(before);
        }

        var other = new StorageSetupScope("another-cluster", scope.installationId(), scope.operationId(), scope.generation());
        files.saveStage(files.stage().withScope(other));
        var refused = run("migrate", "--status", directory);
        assertThat(refused.exitCode()).isOne();
        assertThat(refused.out()).isEmpty();
        assertThat(refused.err()).isNotBlank().doesNotContain("localhost");
        assertThat(snapshot(database)).isEqualTo(before);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"", "migrate_explicit", "migrate_other"})
    void explicitUriRetainsLegacyInspectionWithAnInheritedDirectory(String installedDatabase,
            @org.junit.jupiter.api.io.TempDir Path work) {
        String database = "migrate_explicit";
        Path directory = work;
        if (!installedDatabase.isEmpty()) {
            var files = InstallationFiles.initialize(work.resolve("installation"));
            files.saveConnection(uri(installedDatabase), null);
            var hash = OnPremInstallation.configurationHash(OnPremInstallation.connection(files));
            files.saveStage(files.stage().withHandoff(InstallationFiles.Handoff.RESTARTED, hash));
            directory = files.directory();
        }
        drop(database);
        client().getDatabase(database).getCollection("system_meta")
                .insertOne(new Document("_id", "schema").append("installedVersion", 12));
        var before = snapshot(database);
        for (String mode : List.of("--status", "--dry-run")) {
            var result = run("migrate", mode, "--tapstate.installation.directory=" + directory, uriArgument(database));
            assertThat(result.exitCode()).as(result.err()).isZero();
            assertThat(result.out().lines().toList()).containsExactly("installed: 12", "supported: 12",
                    mode.equals("--dry-run") ? "would run: none" : "pending:   none");
            assertThat(snapshot(database)).isEqualTo(before);
        }
    }

    private record CollectionSnapshot(List<Document> indexes, List<Document> documents) { }

    private static Map<String, CollectionSnapshot> snapshot(String database) {
        var result = new java.util.TreeMap<String, CollectionSnapshot>();
        for (var name : collectionNames(database)) {
            var collection = client().getDatabase(database).getCollection(name);
            result.put(name, new CollectionSnapshot(collection.listIndexes().into(new ArrayList<>()),
                    collection.find().sort(new Document("_id", 1)).into(new ArrayList<>())));
        }
        return result;
    }

    @Test
    void explicitConfigPreparationBackfillsTheExistingMarkerWithoutStartingTheServer() {
        String database = "migrate_component_identity";
        drop(database);
        var settings = new io.tapstate.adapters.mongostore.MongoConnectionSettings(uri(database), null, java.time.Duration.ofSeconds(5));
        try (var configuration = io.tapstate.adapters.mongostore.MongoConfigurationBootstrap.prepare(
                settings, "cluster", "installation", "setup", 1)) {
            assertThat(configuration.clusterId()).isEqualTo("cluster");
        }
        var markers = client().getDatabase(database).getCollection("schema_migrations");
        var key = new org.bson.Document("_id", "config");
        markers.updateOne(key, new org.bson.Document("$unset", new org.bson.Document("aiOnly", "")));
        var old = markers.find(key).first();
        String flag = "--prepare-config-component-identity";

        var conflicting = run("migrate", "--dry-run", flag, uriArgument(database));
        assertThat(conflicting.exitCode()).isEqualTo(1);
        assertThat(conflicting.err()).contains("Choose either CONFIG component preparation or one migration inspection mode");
        assertThat(markers.find(key).first()).isEqualTo(old);
        var migration = run("migrate", flag, uriArgument(database));
        assertThat(migration.exitCode()).as(migration.err()).isZero();
        assertThat(migration.out()).contains("CONFIG component identity recorded");
        assertThat(markers.find(key).first()).isEqualTo(new org.bson.Document(old).append("aiOnly", true));
        var replay = run("migrate", flag, uriArgument(database));
        assertThat(replay.exitCode()).as(replay.err()).isZero();
        assertThat(replay.out()).contains("requires no update");
    }

    @Test
    void validationAlertMaintenanceUsesTheRetainedCloudInstallation() {
        String database = "migrate_validation_alerts_config";
        String cacheDatabase = "migrate_validation_alerts_cache";
        String cluster = "validation-alerts-cluster";
        var setup = new StorageSetupScope(cluster, "cloud-" + cluster, "initial", 1);
        drop(database);
        drop(cacheDatabase);
        var settings = new MongoConnectionSettings(uri(database), null, Duration.ofSeconds(10));
        var cacheTarget = new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB, uri(cacheDatabase), cacheDatabase, null);
        var rules = client().getDatabase(database).getCollection("alert_rules");
        var markers = client().getDatabase(database).getCollection("schema_migrations");
        var key = new Document("_id", "config");
        try (var configuration = MongoConfigurationBootstrap.prepareWithAlerts(settings, cluster, setup.installationId(),
                setup.operationId(), setup.generation(), new AlarmKey.Scope("original-org", cluster), Deployment.CLOUD_MANAGED);
                var cache = MongoCacheDomain.connect(cacheTarget, Duration.ofSeconds(5), "migrate-validation-alerts")) {
            var binding = configuration.bindings().commitWithFirstCache(setup, StorageBinding.Mode.CLOUD, cacheTarget,
                    new SourceResource("atlas-store", null, "mongodb-atlas", Map.of("uri", "mongodb://source.invalid/target"),
                            null, null, null, null));
            cache.prepareFirstAuth(binding.firstCreation().orElseThrow());
            configuration.prepareInitialValidationSchema(binding.preparation(), cache, () -> {});
            configuration.bindings().complete(setup);
        }
        // The old pipeline default can already have been retired and collected.
        rules.deleteMany(new Document("body.typeId",
                new Document("$in", List.of("pipeline.failed", "validation.failed", "cluster.engine-unavailable"))));
        var oldRules = rules.find().into(new ArrayList<>());
        var original = markers.find(key).first();

        var status = validationAlerts(database, cluster, "--validation-alerts-status");
        assertThat(status.exitCode).as(status.err).isZero();
        assertThat(status.out).contains("NOT PREPARED");
        var invalid = validationAlerts(database, cluster, "--prepare-validation-alerts=not-a-uuid");
        assertThat(invalid.exitCode).isOne();
        assertThat(markers.find(key).first()).isEqualTo(original);
        assertThat(rules.find()).containsExactlyInAnyOrderElementsOf(oldRules);

        String operation = UUID.randomUUID().toString();
        var prepared = validationAlerts(database, cluster, "--prepare-validation-alerts=" + operation);
        assertThat(prepared.exitCode).as(prepared.err).isZero();
        assertThat(prepared.out).contains("READY", operation);
        assertThat(rules.countDocuments()).isEqualTo(oldRules.size() + 2);
        assertThat(rules.find(new Document("_id.authorityId", "original-org")).into(new ArrayList<>())).hasSize(oldRules.size() + 2);
        var ready = markers.find(key).first();
        var readback = validationAlerts(database, cluster, "--validation-alerts-status");
        assertThat(readback.out).contains("READY", operation);
        assertThat(validationAlerts(database, cluster, "--prepare-validation-alerts=" + UUID.randomUUID()).exitCode).isOne();
        assertThat(markers.find(key).first()).isEqualTo(ready);
        assertThat(rules.countDocuments()).isEqualTo(oldRules.size() + 2);
    }

    private static Output validationAlerts(String database, String cluster, String flag) {
        return run("migrate", flag, "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=isolated-fixture", "--tapstate.cloud.cluster-id=" + cluster,
                "--tapstate.cloud.atlas-uri=" + uri(database));
    }

    // ---- fixtures ----

    private record Output(int exitCode, String out, String err) {
    }

    private static Output run(String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode = MigrateCommand.run(args,
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        return new Output(exitCode, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private static String uri(String database) {
        String base = REPLICA_SET.getReplicaSetUrl();
        return base.substring(0, base.lastIndexOf('/') + 1) + database;
    }

    private static String uriArgument(String database) {
        return "--tapstate.store.mongo.uri=" + uri(database);
    }

    private static MongoClient client() {
        if (client == null) {
            client = MongoClients.create(REPLICA_SET.getReplicaSetUrl());
        }
        return client;
    }

    private static void drop(String database) {
        client().getDatabase(database).drop();
    }

    private static List<String> collectionNames(String database) {
        List<String> names = new ArrayList<>();
        client().getDatabase(database).listCollectionNames().into(names);
        return names;
    }
}
