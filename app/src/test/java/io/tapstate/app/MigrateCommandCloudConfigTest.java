package io.tapstate.app;

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClients;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mockStatic;

class MigrateCommandCloudConfigTest {

    @Test
    void migrateUsesTheSameAllOrNothingCloudConfigurationGateAsServerStartup() {
        Output partial = run(
                "migrate", "--list",
                "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=sentinel-token");

        assertThat(partial.exitCode()).isEqualTo(1);
        assertThat(partial.err()).contains("managed Cloud startup configuration is incomplete");
        assertThat(partial.err()).doesNotContain("sentinel-token");
    }

    @Test
    void aCompleteCloudConfigurationCanInspectTheBuildWithoutOpeningTheStore() {
        Output complete = run(
                "migrate", "--list",
                "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=sentinel-token",
                "--tapstate.cloud.atlas-uri=mongodb://user:sentinel-password@atlas.example/" + "c".repeat(63),
                "--tapstate.cloud.cluster-id=migrate-cluster");

        assertThat(complete.exitCode()).isZero();
        assertThat(complete.out()).contains("V1BaselineIndexes");
        assertThat(complete.out()).doesNotContain("sentinel-token", "sentinel-password");
        assertThat(complete.err()).isEmpty();
    }

    @Test
    void migrateCannotAcceptTheOldThreeValueConfigurationWithoutAClusterId() {
        Output partial = run(
                "migrate", "--list",
                "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=sentinel-token",
                "--tapstate.cloud.atlas-uri=mongodb://user:sentinel-password@atlas.example/metadata");

        assertThat(partial.exitCode()).isEqualTo(1);
        assertThat(partial.err()).contains("managed Cloud startup configuration is incomplete");
        assertThat(partial.err()).doesNotContain("sentinel-token", "sentinel-password");
    }

    private static Output run(String... args) {
        return run(CloudFixtureEnvironment.isolated(), args);
    }

    @Test
    void migrateAcceptsTheSdkClusterIdAliasWithTheOtherThreeValues() {
        var environment = CloudFixtureEnvironment.isolated();
        environment.getPropertySources().addFirst(new SystemEnvironmentPropertySource(
                "sdk-cluster-env", Map.of("CLUSTER_ID", "migrate-alias-cluster")));
        Output complete = run(environment,
                "migrate", "--list",
                "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=sentinel-token",
                "--tapstate.cloud.atlas-uri=mongodb://user:sentinel-password@atlas.example/metadata");
        assertThat(complete.exitCode()).isZero();
        assertThat(complete.err()).isEmpty();
        assertThat(complete.out()).contains("V1BaselineIndexes");
    }

    @Test
    void firstClearingStopActivationUsesTheConfiguredClusterAndReportsReplay() {
        String[] args = {"migrate", "--enable-first-clearing-stop",
                "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=sentinel-token",
                "--tapstate.cloud.atlas-uri=mongodb://user:sentinel-password@atlas.example/metadata",
                "--tapstate.cloud.cluster-id=migrate-cluster"};
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            configuration.when(() -> MongoConfigurationDomain.enableFirstClearingStop(
                    any(MongoConnectionSettings.class), eq("migrate-cluster"))).thenReturn(true, false);
            var activated = run(args);
            assertThat(activated.exitCode()).isZero();
            assertThat(activated.out()).contains("First clearing Stop enabled.");
            assertThat(activated.err()).isEmpty();
            var replay = run(args);
            assertThat(replay.exitCode()).isZero();
            assertThat(replay.out()).contains("First clearing Stop is already enabled.");
            assertThat(replay.err()).isEmpty();
        }
    }

    @Test
    void conversationPreparationRendersTheCodedStorageFailureWithoutClaimingSuccess() {
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            var denied = new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.STORE_UNAVAILABLE,
                    Map.of("detail", "MongoCommandException code=13"), null);
            configuration.when(() -> MongoConfigurationDomain.enableBuilderConversations(
                    any(MongoConnectionSettings.class), org.mockito.ArgumentMatchers.isNull())).thenThrow(denied);
            var result = run("migrate", "--enable-builder-conversations");
            assertThat(result.exitCode()).isEqualTo(1);
            assertThat(result.err()).contains("MongoCommandException code=13").doesNotContain("mongodb://");
            assertThat(result.out()).doesNotContain("Builder conversations enabled");
        }
    }

    @Test
    void stopCompletionActivationUsesSeparateOfflineMode() {
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            configuration.when(() -> MongoConfigurationDomain.enableStopCompletion(
                    any(MongoConnectionSettings.class), org.mockito.ArgumentMatchers.isNull())).thenReturn(true);
            var conflict = run("migrate", "--enable-stop-completion", "--enable-first-clearing-stop");
            assertThat(conflict.exitCode()).isEqualTo(1);
            configuration.verifyNoInteractions();
            var enabled = run("migrate", "--enable-stop-completion");
            assertThat(enabled.exitCode()).isZero();
            assertThat(enabled.out()).contains("Durable Stop completion enabled.");
            configuration.verify(() -> MongoConfigurationDomain.enableStopCompletion(
                    any(MongoConnectionSettings.class), org.mockito.ArgumentMatchers.isNull()));
        }
    }

    @Test
    void firstClearingStopActivationRefusesEveryOtherMigrationModeBeforeOpeningConfig() {
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            for (String mode : java.util.List.of("--status", "--dry-run", "--list",
                    "--prepare-config-component-identity")) {
                var conflict = run("migrate", "--enable-first-clearing-stop", mode);
                assertThat(conflict.exitCode()).isEqualTo(1);
                assertThat(conflict.err()).contains("Choose either CONFIG component preparation");
            }
            configuration.verifyNoInteractions();
        }
    }

    @Test
    void validationStatusUsesTheOriginalManagedClusterAndReportsEachRetainedPhase() {
        var operation = java.util.UUID.fromString("b30ed1b3-bc9b-4a52-8dd8-65c014f03b3f");
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            configuration.when(() -> MongoConfigurationDomain.inspectValidationSuccessHandoff(
                    any(MongoConnectionSettings.class), eq("migrate-cluster"))).thenReturn(
                            new MongoConfigurationDomain.ValidationSuccessHandoffStatus(null, false),
                            new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, false),
                            new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, true));

            var absent = validationCloud("--validation-alerts-status");
            var preparing = validationCloud("--validation-alerts-status");
            var ready = validationCloud("--validation-alerts-status");

            assertThat(absent.exitCode()).isZero();
            assertThat(absent.out()).contains("Validation alerts: NOT PREPARED").doesNotContain("Operation:");
            assertThat(preparing.exitCode()).isZero();
            assertThat(preparing.out()).contains("Validation alerts: PREPARING", "Operation: " + operation);
            assertThat(ready.exitCode()).isZero();
            assertThat(ready.out()).contains("Validation alerts: READY", "Operation: " + operation);
            configuration.verify(() -> MongoConfigurationDomain.inspectValidationSuccessHandoff(
                    any(MongoConnectionSettings.class), eq("migrate-cluster")), org.mockito.Mockito.times(3));
            configuration.verifyNoMoreInteractions();
        }
    }

    @Test
    void validationPreparationPassesTheOriginalOperationAndManagedInstallation() {
        var operation = java.util.UUID.fromString("b30ed1b3-bc9b-4a52-8dd8-65c014f03b3f");
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            configuration.when(() -> MongoConfigurationDomain.prepareValidationAlerts(
                    any(MongoConnectionSettings.class), eq("migrate-cluster"), eq("cloud-migrate-cluster"),
                    eq(io.tapstate.spi.store.StorageBinding.Mode.CLOUD), eq(operation)))
                    .thenReturn(new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, true));

            var result = validationCloud("--prepare-validation-alerts=" + operation);

            assertThat(result.exitCode()).isZero();
            assertThat(result.out()).contains("Validation alerts: READY", "Operation: " + operation);
            assertThat(result.err()).isEmpty();
            configuration.verify(() -> MongoConfigurationDomain.prepareValidationAlerts(
                    any(MongoConnectionSettings.class), eq("migrate-cluster"), eq("cloud-migrate-cluster"),
                    eq(io.tapstate.spi.store.StorageBinding.Mode.CLOUD), eq(operation)));
            configuration.verifyNoMoreInteractions();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"--status", "--list", "--dry-run",
            "--prepare-config-component-identity", "--enable-first-clearing-stop", "--enable-stop-completion",
            "--prepare-validation-alerts=b30ed1b3-bc9b-4a52-8dd8-65c014f03b3f"})
    void validationStatusRejectsCompetingModesBeforeTouchingConfig(String competing) {
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            var result = validationCloud("--validation-alerts-status", competing);
            assertThat(result.exitCode()).isEqualTo(1);
            assertThat(result.err()).contains("Choose either");
            configuration.verifyNoInteractions();
        }
    }

    @Test
    void validationPreparationRejectsMalformedNoncanonicalAndRepeatedOperationIds() {
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            String valid = "--prepare-validation-alerts=b30ed1b3-bc9b-4a52-8dd8-65c014f03b3f";
            var malformed = validationCloud("--prepare-validation-alerts");
            var noncanonical = validationCloud("--prepare-validation-alerts=B30ED1B3-BC9B-4A52-8DD8-65C014F03B3F");
            var repeated = validationCloud(valid, valid);
            assertThat(malformed.exitCode()).isEqualTo(1);
            assertThat(noncanonical.exitCode()).isEqualTo(1);
            assertThat(repeated.exitCode()).isEqualTo(1);
            assertThat(noncanonical.err()).doesNotContain("B30ED1B3").contains("Choose either");
            configuration.verifyNoInteractions();
        }
    }

    @Test
    void localValidationMaintenanceRequiresOriginalInstallationFiles() {
        try (var configuration = mockStatic(MongoConfigurationDomain.class)) {
            var result = run("migrate", "--validation-alerts-status");
            assertThat(result.exitCode()).isEqualTo(1);
            assertThat(result.out()).doesNotContain("Validation alerts:");
            assertThat(result.err()).isNotBlank();
            configuration.verifyNoInteractions();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"--status", "--dry-run"})
    void offlineInspectionTargetsTheInstalledStore(String mode, @org.junit.jupiter.api.io.TempDir Path work) {
        var files = InstallationFiles.initialize(work.resolve("installation"));
        files.saveConnection("mongodb://mongo:27017/tapstate_config?replicaSet=rs0", null);
        var hash = OnPremInstallation.configurationHash(OnPremInstallation.connection(files));
        files.locked(() -> {
            files.saveStage(files.stage().withHandoff(InstallationFiles.Handoff.RESTARTED, hash));
            return null;
        });

        // Stop at the driver boundary so a fallback never contacts a developer's local store.
        try (var clients = mockStatic(MongoClients.class)) {
            clients.when(() -> MongoClients.create(any(MongoClientSettings.class)))
                    .thenThrow(new MongoTimeoutException("offline fixture"));
            var result = run("migrate", mode, "--tapstate.installation.directory=" + files.directory());

            assertThat(result.exitCode()).isOne();
            assertThat(result.err()).as("offline inspection target for %s", mode)
                    .contains("Cannot reach the store at mongo:27017.");
        }
    }

    @Test
    void directoryInspectionUsesRetainedTrustAndTimeoutAndRefusesChangedBinding(@org.junit.jupiter.api.io.TempDir Path work) {
        var files = InstallationFiles.initialize(work.resolve("installation"));
        String uri = "mongodb://mongo:27017/config?tls=true";
        files.saveConnection(uri, "retained-ca");
        var stage = files.stage().withHandoff(InstallationFiles.Handoff.RESTARTED,
                OnPremInstallation.configurationHash(OnPremInstallation.connection(files)));
        files.saveStage(stage);
        String directory = "--tapstate.installation.directory=" + files.directory();
        var settings = new MongoConnectionSettings(uri, files.caFile().toString(), java.time.Duration.ofSeconds(7));
        try (var config = mockStatic(MongoConfigurationDomain.class); var clients = mockStatic(MongoClients.class)) {
            var behind = new MongoConfigurationDomain.SchemaVersions(5, 6);
            config.when(() -> MongoConfigurationDomain.inspectSchema(settings, stage.scope().clusterId()))
                    .thenReturn(behind, behind, new MongoConfigurationDomain.SchemaVersions(6, 6));
            var status = run("migrate", directory, "--tapstate.store.mongo.server-selection-timeout=7s");
            assertThat(status.exitCode()).as(status.err()).isZero();
            assertThat(status.out()).contains("installed: 5", "pending:   none (manual CONFIG activations excluded)");
            var dryRun = run("migrate", "--dry-run", directory, "--tapstate.store.mongo.uri=",
                    "--tapstate.store.mongo.server-selection-timeout=7s");
            assertThat(dryRun.exitCode()).as(dryRun.err()).isZero();
            assertThat(dryRun.out()).contains("installed: 5", "supported: 6",
                    "would run: none (manual CONFIG activations excluded)");
            var current = run("migrate", "--status", directory, "--tapstate.store.mongo.server-selection-timeout=7s");
            assertThat(current.exitCode()).as(current.err()).isZero();
            assertThat(current.out().lines()).containsExactly("installed: 6", "supported: 6", "pending:   none");
            config.verify(() -> MongoConfigurationDomain.inspectSchema(settings, stage.scope().clusterId()),
                    org.mockito.Mockito.times(3));

            var incomplete = InstallationFiles.initialize(work.resolve("incomplete"));
            assertThat(run("migrate", "--status", "--tapstate.installation.directory=" + incomplete.directory())
                    .exitCode()).isOne();
            files.saveStage(stage.withHandoff(stage.handoff(), "0".repeat(64)));
            assertThat(run("migrate", "--dry-run", directory).exitCode()).isOne();
            assertThat(run("migrate", "--status", directory).exitCode()).isOne();
            assertThat(run("migrate", "--status", directory + "-missing").exitCode()).isOne();
            assertThat(run("migrate", "--list", directory).exitCode()).isZero();
            config.verifyNoMoreInteractions();
            clients.verifyNoInteractions();
        }
    }

    @Test
    void explicitUriSkipsInstallationSelection(@org.junit.jupiter.api.io.TempDir Path work) {
        var files = InstallationFiles.initialize(work.resolve("installation"));
        String directory = "--tapstate.installation.directory=" + files.directory();
        String uri = "mongodb://mongo:27017/config";
        String matching = "--tapstate.store.mongo.uri=" + uri;
        try (var config = mockStatic(MongoConfigurationDomain.class); var clients = mockStatic(MongoClients.class)) {
            clients.when(() -> MongoClients.create(any(MongoClientSettings.class)))
                    .thenThrow(new MongoTimeoutException("offline fixture"));
            assertThat(run("migrate", "--status", directory, matching).err()).contains("mongo:27017");
            files.saveConnection(uri, null);
            var stage = files.stage().withHandoff(InstallationFiles.Handoff.RESTARTED,
                    OnPremInstallation.configurationHash(OnPremInstallation.connection(files)));
            files.saveStage(stage);
            assertThat(run("migrate", "--dry-run", directory, matching).err()).contains("mongo:27017");
            assertThat(run("migrate", "--status", directory, "--tapstate.store.mongo.uri=mongodb://other.invalid/config")
                    .err()).contains("Cannot reach the store at other.invalid.");
            files.saveStage(stage.withHandoff(stage.handoff(), "0".repeat(64)));
            assertThat(run("migrate", "--status", directory, matching).err()).contains("mongo:27017");
            config.verifyNoInteractions();
        }
    }

    @Test
    void explicitAndCloudUrisStillOverrideAnInheritedDirectory() {
        try (var clients = mockStatic(MongoClients.class)) {
            clients.when(() -> MongoClients.create(any(MongoClientSettings.class)))
                    .thenThrow(new MongoTimeoutException("offline fixture"));
            var explicit = localInstall("/unused/fixture");
            explicit.getPropertySources().addFirst(new SystemEnvironmentPropertySource("explicit-uri",
                    Map.of("TAPSTATE_STORE_MONGO_URI", "mongodb://legacy.invalid:27018/store")));
            assertThat(run(explicit, "migrate", "--status").err()).contains("legacy.invalid:27018");
            assertThat(run(localInstall("/unused/fixture"), "migrate", "--dry-run",
                    "--tapstate.cloud.base-url=https://cloud.example", "--tapstate.cloud.token=fixture",
                    "--tapstate.cloud.cluster-id=migrate-cluster", "--tapstate.cloud.atlas-uri=mongodb://atlas.invalid:27019/meta")
                    .err()).contains("atlas.invalid:27019");
            assertThat(run("migrate").err()).contains("localhost:27017");
        }
    }

    @Test
    void onPremPreparationLocksTheOriginalInstallationWhileStatusOnlyInspectsIt() {
        String uri = "mongodb://fixture.invalid/config";
        var scope = new io.tapstate.spi.store.StorageSetupScope("installed-cluster", "installed-id", "bootstrap", 1);
        String originalHash = OnPremInstallation.configurationHash(new io.tapstate.spi.store.StorageBinding.Connection(
                io.tapstate.spi.store.StorageBinding.Connection.Kind.MONGODB, uri, "config", null));
        var original = new InstallationFiles.Stage(scope, InstallationFiles.Handoff.CONFIGURED, originalHash, null);
        var operation = java.util.UUID.fromString("b30ed1b3-bc9b-4a52-8dd8-65c014f03b3f");
        try (var installations = org.mockito.Mockito.mockConstruction(InstallationFiles.class, (files, context) -> {
            org.mockito.Mockito.when(files.stage()).thenReturn(original);
            org.mockito.Mockito.when(files.configurationUri()).thenReturn(java.util.Optional.of(uri));
            org.mockito.Mockito.when(files.configurationCa()).thenReturn(java.util.Optional.empty());
            org.mockito.Mockito.when(files.locked(any())).thenAnswer(call ->
                    call.<java.util.function.Supplier<?>>getArgument(0).get());
        }); var configuration = mockStatic(MongoConfigurationDomain.class)) {
            configuration.when(() -> MongoConfigurationDomain.inspectValidationSuccessHandoff(
                    any(MongoConnectionSettings.class), eq("installed-cluster"))).thenReturn(
                            new MongoConfigurationDomain.ValidationSuccessHandoffStatus(null, false));
            configuration.when(() -> MongoConfigurationDomain.prepareValidationAlerts(
                    any(MongoConnectionSettings.class), eq("installed-cluster"), eq("installed-id"),
                    eq(io.tapstate.spi.store.StorageBinding.Mode.OP), eq(operation))).thenReturn(
                            new MongoConfigurationDomain.ValidationSuccessHandoffStatus(operation, true));

            var status = run(localInstall("/unused/fixture"), "migrate", "--validation-alerts-status");
            var prepared = run(localInstall("/unused/fixture"), "migrate", "--prepare-validation-alerts=" + operation);

            assertThat(status.exitCode()).isZero();
            assertThat(status.out()).contains("Validation alerts: NOT PREPARED");
            assertThat(prepared.exitCode()).isZero();
            assertThat(prepared.out()).contains("Validation alerts: READY", "Operation: " + operation);
            assertThat(installations.constructed()).hasSize(2);
            org.mockito.Mockito.verify(installations.constructed().getFirst(), org.mockito.Mockito.never()).locked(any());
            org.mockito.Mockito.verify(installations.constructed().getLast()).locked(any());
            configuration.verify(() -> MongoConfigurationDomain.prepareValidationAlerts(
                    any(MongoConnectionSettings.class), eq("installed-cluster"), eq("installed-id"),
                    eq(io.tapstate.spi.store.StorageBinding.Mode.OP), eq(operation)));
        }
    }

    @Test
    void onPremValidationMaintenanceRefusesInvalidPathsAndChangedBindingWithoutOpeningConfig() {
        var scope = new io.tapstate.spi.store.StorageSetupScope("installed-cluster", "installed-id", "bootstrap", 1);
        var original = new InstallationFiles.Stage(scope, InstallationFiles.Handoff.CONFIGURED, "e".repeat(64), null);
        try (var installations = org.mockito.Mockito.mockConstruction(InstallationFiles.class, (files, context) -> {
            org.mockito.Mockito.when(files.stage()).thenReturn(original);
            org.mockito.Mockito.when(files.configurationUri()).thenReturn(java.util.Optional.of("mongodb://fixture.invalid/config"));
            org.mockito.Mockito.when(files.configurationCa()).thenReturn(java.util.Optional.empty());
        }); var configuration = mockStatic(MongoConfigurationDomain.class)) {
            var invalid = run(localInstall("invalid" + (char) 0), "migrate", "--validation-alerts-status");
            var moved = run(localInstall("/unused/fixture"), "migrate", "--validation-alerts-status");

            assertThat(invalid.exitCode()).isEqualTo(1);
            assertThat(moved.exitCode()).isEqualTo(1);
            assertThat(installations.constructed()).hasSize(1);
            configuration.verifyNoInteractions();
        }
    }

    private static ConfigurableEnvironment localInstall(String path) {
        var environment = CloudFixtureEnvironment.isolated();
        environment.getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource(
                "local-installation", Map.of(OnPremInstallation.DIRECTORY_PROPERTY, path)));
        return environment;
    }

    private static Output validationCloud(String... modes) {
        var args = new java.util.ArrayList<>(java.util.List.of("migrate",
                "--tapstate.cloud.base-url=https://cloud.example",
                "--tapstate.cloud.token=sentinel-token",
                "--tapstate.cloud.atlas-uri=mongodb://user:sentinel-password@atlas.example/metadata",
                "--tapstate.cloud.cluster-id=migrate-cluster"));
        args.addAll(java.util.List.of(modes));
        return run(args.toArray(String[]::new));
    }

    private static Output run(ConfigurableEnvironment environment, String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int exitCode = MigrateCommand.run(args,
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8), environment);
        return new Output(exitCode, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    private record Output(int exitCode, String out, String err) {
    }
}
