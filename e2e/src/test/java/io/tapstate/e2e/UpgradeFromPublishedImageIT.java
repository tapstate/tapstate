package io.tapstate.e2e;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.adapters.mongostore.SystemMetaStore;
import io.tapstate.testsupport.DockerGate;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;

/** A released native installation keeps carrying its original pipeline; a legacy store is refused intact. */
class UpgradeFromPublishedImageIT {
    private static final String LEGACY_IMAGE = "ghcr.io/tapstate/tapstate:0.4.5@sha256:"
            + "542b3e90a3db8f49e7875be035a82cb1d8f843edf1790f888d02d7ee8a79f2e7";
    private static final String EXAMPLE = "rows-cross-from-a-source-file-to-a-target-file";
    private static final String CONNECTORS_DIRECTORY = "tapstate.e2e.connectors-dir";
    private static final String PIPELINE = "e2e_pipeline";
    private static final String USER = "e2e";
    private static final String PASSWORD = "e2e-password";
    private static final Duration TIMEOUT = Duration.ofMinutes(2);
    private static final Duration POLL = Duration.ofMillis(250);

    @TempDir Path workspace;
    private String previousConnectorsDirectory;

    @BeforeAll
    static void requireTheUpgradeLane() {
        UpgradeLaneGate.require();
        DockerGate.require();
    }

    @AfterEach
    void restoreTheConnectorsDirectory() {
        if (previousConnectorsDirectory == null) {
            System.clearProperty(CONNECTORS_DIRECTORY);
        } else {
            System.setProperty(CONNECTORS_DIRECTORY, previousConnectorsDirectory);
        }
    }

    @Test
    void offlineInspectionPreservesTheStoppedRelease() throws Exception {
        stageConnector();
        var jar = RealProcessServer.bootJar();
        try (var mongo = NetworkedMongo.start();
                var installation = new NativeUpgradeInstallation(mongo, NativeUpgradeInstallation.OP_09);
                var client = MongoClients.create(mongo.uriForThisHost(NativeUpgradeInstallation.CONFIG))) {
            try (var release = installation.install(workspace, null, USER, PASSWORD)) {
                new Example("offline").driveThrough(login(release));
                release.stopGracefully();
            }

            var config = client.getDatabase(NativeUpgradeInstallation.CONFIG);
            assertThat(UpgradeStoreImage.configVersion(config)).containsEntry("installedVersion", 4);
            String explicitUri = "--tapstate.store.mongo.uri=" + mongo.uriForContainers(NativeUpgradeInstallation.CONFIG);
            assertOfflineInspection(installation, jar, client, 4, explicitUri);

            SystemCollections.SCHEMA_MIGRATIONS.on(config).updateOne(new Document("_id", "config"),
                    new Document("$set", new Document("installedVersion", 8)));
            assertOfflineInspection(installation, jar, client, 8, explicitUri);
        }
    }

    private static void assertOfflineInspection(NativeUpgradeInstallation installation, Path jar,
            MongoClient client, int installed, String explicitUri) throws IOException, InterruptedException {
        var stopped = snapshot(client);
        var stoppedFiles = installation.fileHashes();
        assertThat(stoppedFiles).as("files in the stopped installation").isNotEmpty();
        String qualifier = installed < 7 ? " (manual CONFIG activations excluded)" : "";
        for (var args : List.of(List.of("migrate", "--status"), List.of("migrate", "--dry-run"),
                List.of("migrate", "--status", explicitUri))) {
            String report = installation.runCommand(jar, args.toArray(String[]::new));
            var lines = report.lines().dropWhile(line -> !line.startsWith("installed:")).toList();
            if (args.contains(explicitUri)) {
                // The explicit URI selects the legacy namespace even in the installed CONFIG database.
                assertThat(lines).as("explicit URI inspection with %s", args)
                        .startsWith("installed: 0", "supported: 12", "pending:   V1BaselineIndexes")
                        .hasSize(14).endsWith("           V12EncryptSourceConfigs");
            } else {
                assertThat(lines).as("offline CONFIG inspection with %s", args)
                        .containsExactly("installed: " + installed, "supported: 7",
                                (args.contains("--dry-run") ? "would run: none" : "pending:   none") + qualifier);
            }
            assertThat(snapshot(client)).as("%s leaves the stopped databases intact", args)
                    .isEqualTo(stopped);
            assertThat(installation.fileHashes()).as("%s leaves the installation files intact", args)
                    .isEqualTo(stoppedFiles);
        }
    }

    @Test
    void aStoreTheReleasedBuildWroteBecomesWhatAFreshInstallOfThisBuildWouldHave() throws Exception {
        stageConnector();
        var jar = RealProcessServer.bootJar();
        try (var upgradedMongo = NetworkedMongo.start();
                var freshMongo = NetworkedMongo.start();
                var upgraded = new NativeUpgradeInstallation(upgradedMongo, NativeUpgradeInstallation.OP_09);
                var fresh = new NativeUpgradeInstallation(freshMongo, NativeUpgradeInstallation.OP_09);
                var upgradedClient = MongoClients.create(upgradedMongo.uriForThisHost(NativeUpgradeInstallation.CONFIG));
                var freshClient = MongoClients.create(freshMongo.uriForThisHost(NativeUpgradeInstallation.CONFIG))) {
            var releasedExample = new Example("upgraded");
            Map<String, String> originalArtifacts;
            try (var release = upgraded.install(workspace, null, USER, PASSWORD)) {
                var control = login(release);
                releasedExample.driveThrough(control);
                originalArtifacts = artifactHashes(control);
                release.stopGracefully();
            }

            var config = upgradedClient.getDatabase(NativeUpgradeInstallation.CONFIG);
            assertThat(UpgradeStoreImage.configVersion(config).getInteger("installedVersion"))
                    .as("the release writes a native CONFIG v4 store").isEqualTo(4);
            try (var candidate = upgraded.start(workspace, jar)) {
                candidate.awaitStorageEntry("LOGIN");
                var control = login(candidate);
                // The original pipeline must carry this row without another apply, start or discovery.
                releasedExample.rowInsertedAfterTheUpgradeCrosses();
                assertThat(artifactHashes(control)).isEqualTo(originalArtifacts);
                candidate.stopGracefully();
            }

            releasedExample.requireTargetRows();
            // Running an older installation does not opt it into private history.
            assertThat(UpgradeStoreImage.configVersion(config)).doesNotContainKey("conversationBaseVersion");
            // Bring the retained installation to the same optional features as a fresh setup
            // before comparing all collections and indexes, including validation handoffs.
            upgraded.runCommand(jar, "migrate", "--enable-stop-completion");
            upgraded.runCommand(jar, "migrate", "--prepare-validation-alerts=" + java.util.UUID.randomUUID());
            upgraded.runCommand(jar, "migrate", "--enable-builder-conversations");
            assertThat(UpgradeStoreImage.configVersion(config)).containsEntry("installedVersion", 7)
                    .containsEntry("conversationBaseVersion", 5);

            var freshExample = new Example("fresh");
            try (var candidate = fresh.install(workspace, jar, USER, PASSWORD)) {
                freshExample.driveThrough(login(candidate));
                freshExample.rowInsertedAfterTheUpgradeCrosses();
                candidate.stopGracefully();
            }

            freshExample.requireTargetRows();
            var freshConfig = freshClient.getDatabase(NativeUpgradeInstallation.CONFIG);
            assertThat(UpgradeStoreImage.configVersion(config).getInteger("installedVersion"))
                    .isEqualTo(UpgradeStoreImage.configVersion(freshConfig).getInteger("installedVersion"));
            for (String database : NativeUpgradeInstallation.DATABASES) {
                assertThat(UpgradeStoreImage.catalog(upgradedClient.getDatabase(database)))
                        .as("collections and index definitions in %s", database)
                        .isEqualTo(UpgradeStoreImage.catalog(freshClient.getDatabase(database)));
            }
            assertThat(resourceShapes(config)).isEqualTo(resourceShapes(freshConfig));
        }
    }

    @Test
    void aRealLegacyStoreIsRefusedWithoutBeingChanged() throws Exception {
        Path connector = stageConnector();
        String database = "e2e_legacy_release";
        try (var mongo = NetworkedMongo.start();
                var client = MongoClients.create(mongo.uriForThisHost(database))) {
            var store = client.getDatabase(database);
            Path data = Files.createDirectory(workspace.resolve("legacy-source"));
            try (var release = PublishedImageServer.start(
                    LEGACY_IMAGE, mongo.network(), mongo.uriForContainers(database), connector, workspace)) {
                release.bootstrapFirstAdmin(USER, PASSWORD);
                var control = login(release);
                control.apply(Map.of("legacy.tap.yml", """
                        version: tapstate/v1
                        kind: source
                        id: legacy_file
                        connector: e2e_file
                        config: { uri: "%s" }
                        mode: cdc
                        tables: [orders]
                        """.formatted(data)));
                assertThat(control.artifact("legacy_file")).isPresent();
                release.stopGracefully();
            }
            assertThat(new SystemMetaStore(store).installedVersion()).isEmpty();
            assertThat(SystemCollections.ARTIFACTS.on(store)
                    .countDocuments(new Document("canonical", new Document("$exists", true)))).isPositive();
            var original = UpgradeStoreImage.snapshot(store);
            try (var candidate = RealProcessServer.startPrepared(mongo.uriForThisHost(database),
                    "127.0.0.1", port -> java.util.List.of("--tapstate.hz.member-port=0"))) {
                LegacyStoreRefusal.requireRefused(candidate, USER, PASSWORD);
            }
            assertThat(UpgradeStoreImage.snapshot(store)).as("the real legacy store").isEqualTo(original);
        }
    }

    private static Map<String, Map<String, Object>> snapshot(MongoClient client) {
        var stores = new TreeMap<String, Map<String, Object>>();
        for (String database : NativeUpgradeInstallation.DATABASES) {
            stores.put(database, UpgradeStoreImage.snapshot(client.getDatabase(database)));
        }
        return stores;
    }

    private Path stageConnector() throws IOException {
        Path connectorStage = Files.createDirectory(workspace.resolve("connectors"));
        previousConnectorsDirectory = System.setProperty(CONNECTORS_DIRECTORY, connectorStage.toString());
        return E2eConnectorJar.buildInto(connectorStage);
    }

    private static ControlPlane login(ServerHandle server) {
        var control = new ControlPlane(server.baseUrl());
        control.login(USER, PASSWORD);
        return control;
    }

    private static Map<String, String> artifactHashes(ControlPlane control) {
        return Map.of("src_file", control.artifact("src_file").orElseThrow().contentHash(),
                "tgt_file", control.artifact("tgt_file").orElseThrow().contentHash(),
                PIPELINE, control.artifact(PIPELINE).orElseThrow().contentHash());
    }

    private static Map<String, Set<String>> resourceShapes(MongoDatabase config) {
        var shapes = new TreeMap<String, Set<String>>();
        for (String name : Set.of("sources", "pipelines")) {
            for (Document resource : config.getCollection(name).find()) {
                var fields = new java.util.TreeSet<String>();
                collectFieldPaths("", resource, fields);
                shapes.put(name + "/" + resource.get("_id"), fields);
            }
        }
        assertThat(shapes).containsKeys("sources/src_file", "sources/tgt_file", "pipelines/" + PIPELINE);
        return shapes;
    }

    private static void collectFieldPaths(String prefix, Document document, Set<String> into) {
        for (Map.Entry<String, Object> field : document.entrySet()) {
            String path = prefix.isEmpty() ? field.getKey() : prefix + "." + field.getKey();
            into.add(path);
            if (field.getValue() instanceof Document nested) collectFieldPaths(path, nested, into);
        }
    }

    private final class Example {
        private final Path sourceDirectory;
        private final Path targetDirectory;

        private Example(String name) throws IOException {
            sourceDirectory = Files.createDirectory(workspace.resolve(name + "-source"));
            targetDirectory = Files.createDirectory(workspace.resolve(name + "-target"));
        }

        private void driveThrough(ControlPlane control) throws IOException {
            Map<String, String> environment = new LinkedHashMap<>();
            environment.put("SRC_DIR", sourceDirectory.toString());
            environment.put("TGT_DIR", targetDirectory.toString());
            UnaryOperator<String> env = environment::get;
            var binding = new HttpTierBinding(
                    control, workspace, Map.of(E2eConnectorJar.CONNECTOR_ID, new FileEndpoints()), env);
            var example = Path.of("examples", EXAMPLE);
            try (var files = Files.list(example)) {
                for (Path file : files.toList()) {
                    Files.copy(file, workspace.resolve(file.getFileName()), StandardCopyOption.REPLACE_EXISTING);
                }
            }
            new E2eExecutor(binding, new FilePipelineLoader(workspace), TIMEOUT, POLL)
                    .execute(EnvelopeParser.parse(Files.readString(example.resolve("spec.e2e.yml"))));
        }

        private void rowInsertedAfterTheUpgradeCrosses() {
            var files = new FileEndpoints();
            var source = EndpointAddress.uri(sourceDirectory.toString());
            var target = EndpointAddress.uri(targetDirectory.toString());
            assertThat(files.count(target, "orders")).as("target count before the post-upgrade write").isEqualTo(3);
            assertThat(files.fetch(target, "orders", Map.of("id", 8))).isEmpty();
            // A new source row must actually reach the target. The fixture admits only even ids.
            long insertedAt = System.nanoTime();
            files.cdc(source, "orders", CdcOp.INSERT, 2);
            Await.until("a row written after the upgrade to reach the target", TIMEOUT,
                    () -> files.count(target, "orders") == 4
                            && files.fetch(target, "orders", Map.of("id", 8)).isPresent(),
                    () -> "target rows=" + files.count(target, "orders"));
            requireTargetRows();
            System.out.printf("Post-replacement target reached four exact rows in %s%n",
                    Duration.ofNanos(System.nanoTime() - insertedAt));
        }

        private void requireTargetRows() {
            var files = new FileEndpoints();
            var source = EndpointAddress.uri(sourceDirectory.toString());
            var target = EndpointAddress.uri(targetDirectory.toString());
            assertThat(files.count(target, "orders")).isEqualTo(4);
            for (long id : new long[] {2, 4, 6, 8}) {
                var key = Map.<String, Object>of("id", id);
                var expected = files.fetch(source, "orders", key);
                assertThat(expected).isPresent();
                assertThat(files.fetch(target, "orders", key)).isEqualTo(expected);
            }
        }
    }
}
