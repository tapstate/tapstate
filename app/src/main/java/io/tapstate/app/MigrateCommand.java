package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnection;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.migration.MigrationRunner;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.core.common.Severity;
import io.tapstate.core.common.TapstateException;
import io.tapstate.messages.MessageCatalog;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;

import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Offline inspection and explicit CONFIG maintenance run through the server binary.
 *
 * <p>Two reasons, and the second is the one that decided it. The CLI is compiled ahead of time and does
 * not carry a store driver, so it could not open the store to answer. And the moment these questions
 * matter most is the moment the server will not start — it refused because the store is at a version
 * this build does not know, or because another member has been holding the migration lock for twenty
 * minutes. A tool that only runs when the server runs is not there when it is needed.
 *
 * <p>Its inspection modes remain read-only. The explicit CONFIG component preparation mode records
 * one identity marker without starting the server.
 */
final class MigrateCommand {

    /** The bare argument that selects this mode. */
    static final String VERB = "migrate";

    private static final String STATUS = "--status";
    private static final String DRY_RUN = "--dry-run";
    private static final String LIST = "--list";
    private static final String PREPARE_COMPONENT_IDENTITY = "--prepare-config-component-identity";
    private static final String ENABLE_FIRST_CLEAR = "--enable-first-clearing-stop";
    private static final String VALIDATION_ALERTS_STATUS = "--validation-alerts-status";
    private static final String PREPARE_VALIDATION_ALERTS = "--prepare-validation-alerts";
    private static final String ENABLE_STOP_COMPLETION = "--enable-stop-completion";
    private static final String ENABLE_START_ADMISSION = "--enable-start-admission";

    private enum Maintenance {
        COMPONENT_IDENTITY, FIRST_CLEAR, STOP_COMPLETION, START_ADMISSION
    }

    /** Exit code when a coded diagnostic was reported, matching the rest of the binary. */
    private static final int EXIT_CODED_DIAGNOSTIC = 1;

    private MigrateCommand() {
    }

    /** Whether these arguments ask for the inspection rather than for a server. */
    static boolean isRequested(String[] args) {
        return Arrays.asList(args).contains(VERB);
    }

    /**
     * Runs the inspection and returns the process exit code. The store's own settings are resolved the
     * way the server resolves them -- the same property sources, the same defaults -- rather than being
     * read again here, so an operator cannot end up inspecting a different store from the one that
     * refused to start.
     */
    static int run(String[] args, PrintStream out, PrintStream err) {
        return run(args, out, err, null);
    }

    static int run(String[] args, PrintStream out, PrintStream err, ConfigurableEnvironment environment) {
        SpringApplication application = new SpringApplication(SettingsOnly.class);
        if (environment != null) {
            application.setEnvironment(environment);
        }
        application.setWebApplicationType(WebApplicationType.NONE);
        application.setBannerMode(Banner.Mode.OFF);
        try (ConfigurableApplicationContext context = application.run(args)) {
            MongoProperties properties = context.getBean(MongoProperties.class);
            CloudRuntimeSettings cloud = CloudRuntimeSettings.resolve(
                    context.getBean(CloudProperties.class), context.getEnvironment().getProperty("CLUSTER_ID"));
            var given = Arrays.asList(args);
            var maintenance = List.of(PREPARE_COMPONENT_IDENTITY, ENABLE_FIRST_CLEAR, ENABLE_STOP_COMPLETION, ENABLE_START_ADMISSION)
                    .stream().filter(given::contains).toList();
            var validationPreparation = given.stream().filter(argument -> argument.equals(PREPARE_VALIDATION_ALERTS)
                    || argument.startsWith(PREPARE_VALIDATION_ALERTS + "=")).toList();
            boolean validationStatus = given.contains(VALIDATION_ALERTS_STATUS);
            if (validationStatus || !validationPreparation.isEmpty()) {
                if (given.contains(STATUS) || given.contains(DRY_RUN) || given.contains(LIST)
                        || !maintenance.isEmpty()
                        || validationPreparation.size() > 1 || validationStatus && !validationPreparation.isEmpty()) {
                    throw new TapstateException(BootError.MIGRATION_MODE_CONFLICT, Map.of(), null);
                }
                UUID operation = validationStatus ? null : validationOperation(validationPreparation.getFirst());
                var status = validationAlerts(properties, cloud, context.getEnvironment(), operation);
                out.println("Validation alerts: " + (status.ready() ? "READY" : status.operationId() == null ? "NOT PREPARED" : "PREPARING"));
                if (status.operationId() != null) out.println("Operation: " + status.operationId());
            } else if (!maintenance.isEmpty()) {
                if (given.contains(STATUS) || given.contains(DRY_RUN) || given.contains(LIST) || maintenance.size() != 1) {
                    throw new TapstateException(BootError.MIGRATION_MODE_CONFLICT, java.util.Map.of(), null);
                }
                var mode = switch (maintenance.getFirst()) {
                    case ENABLE_FIRST_CLEAR -> Maintenance.FIRST_CLEAR;
                    case ENABLE_STOP_COMPLETION -> Maintenance.STOP_COMPLETION;
                    case ENABLE_START_ADMISSION -> Maintenance.START_ADMISSION;
                    default -> Maintenance.COMPONENT_IDENTITY;
                };
                boolean recorded = prepareConfiguration(properties, cloud, context.getEnvironment(), mode);
                out.println(switch (mode) {
                    case FIRST_CLEAR -> recorded ? "First clearing Stop enabled." : "First clearing Stop is already enabled.";
                    case STOP_COMPLETION -> recorded ? "Durable Stop completion enabled." : "Durable Stop completion is already enabled.";
                    case START_ADMISSION -> recorded ? "Start admission enabled." : "Start admission is already enabled.";
                    case COMPONENT_IDENTITY -> recorded ? "CONFIG component identity recorded." : "CONFIG component identity requires no update.";
                });
            } else {
                report(args, properties, cloud, context.getEnvironment(), out);
            }
            return 0;
        } catch (TapstateException e) {
            MessageCatalog.Rendered rendered = MessageCatalog.bundled().render(e.code(), e.args());
            err.println(rendered.message());
            if (rendered.solution() != null) {
                err.println(rendered.solution());
            }
            return e.code().severity() == Severity.ERROR ? EXIT_CODED_DIAGNOSTIC : 0;
        }
    }

    private static UUID validationOperation(String flag) {
        String value = flag.substring(Math.min(flag.length(), PREPARE_VALIDATION_ALERTS.length() + 1));
        try {
            var operation = UUID.fromString(value);
            if (operation.toString().equals(value)) return operation;
        } catch (IllegalArgumentException invalid) {
            // Use the existing coded migration-mode diagnostic without echoing the argument.
        }
        throw new TapstateException(BootError.MIGRATION_MODE_CONFLICT, Map.of(), null);
    }

    private static MongoConfigurationDomain.ValidationSuccessHandoffStatus validationAlerts(MongoProperties properties,
            CloudRuntimeSettings cloud, ConfigurableEnvironment environment, UUID operation) {
        if (cloud.cloud()) {
            var settings = new MongoConnectionSettings(cloud.atlasUri(), properties.getTlsCaFile(), properties.getServerSelectionTimeout());
            return validationAlerts(settings, cloud.clusterId(), "cloud-" + cloud.clusterId(), StorageBinding.Mode.CLOUD, operation);
        }
        String directory = environment.getProperty(OnPremInstallation.DIRECTORY_PROPERTY);
        if (directory == null || directory.isBlank()) throw InstallationFiles.refused();
        var files = installationFiles(directory);
        // Inspecting the installation files requires only reads; an explicit preparation uses the original installation lock.
        if (operation == null) return installedValidationAlerts(files, properties, null);
        return files.locked(() -> installedValidationAlerts(files, properties, operation));
    }

    private static MongoConfigurationDomain.ValidationSuccessHandoffStatus installedValidationAlerts(InstallationFiles files,
            MongoProperties properties, UUID operation) {
        var stage = verifiedStage(files);
        return validationAlerts(OnPremInstallation.settings(files, properties), stage.scope().clusterId(),
                stage.scope().installationId(), StorageBinding.Mode.OP, operation);
    }

    private static MongoConfigurationDomain.ValidationSuccessHandoffStatus validationAlerts(MongoConnectionSettings settings,
            String cluster, String installation, StorageBinding.Mode mode, UUID operation) {
        return operation == null ? MongoConfigurationDomain.inspectValidationSuccessHandoff(settings, cluster)
                : MongoConfigurationDomain.prepareValidationAlerts(settings, cluster, installation, mode, operation);
    }

    private static boolean prepareConfiguration(MongoProperties properties, CloudRuntimeSettings cloud,
            ConfigurableEnvironment environment, Maintenance mode) {
        String directory = environment.getProperty(OnPremInstallation.DIRECTORY_PROPERTY);
        if (!cloud.cloud() && directory != null && !directory.isBlank()) {
            var files = installationFiles(directory);
            return files.locked(() -> {
                var stage = verifiedStage(files);
                return prepareConfiguration(OnPremInstallation.settings(files, properties), stage.scope().clusterId(), mode);
            });
        }
        return prepareConfiguration(new MongoConnectionSettings(
                cloud.metadataUri(properties.getUri()), properties.getTlsCaFile(), properties.getServerSelectionTimeout()),
                cloud.cloud() ? cloud.clusterId() : null, mode);
    }

    private static boolean prepareConfiguration(MongoConnectionSettings settings, String clusterId, Maintenance mode) {
        return switch (mode) {
            case COMPONENT_IDENTITY -> MongoConfigurationDomain.prepareConfigComponentIdentity(settings, clusterId);
            case FIRST_CLEAR -> MongoConfigurationDomain.enableFirstClearingStop(settings, clusterId);
            case STOP_COMPLETION -> MongoConfigurationDomain.enableStopCompletion(settings, clusterId);
            case START_ADMISSION -> MongoConfigurationDomain.enableStartAdmission(settings, clusterId);
        };
    }

    private static Path installationPath(String directory) {
        try { return Path.of(directory).toAbsolutePath().normalize(); }
        catch (java.nio.file.InvalidPathException invalid) { throw InstallationFiles.refused(); }
    }

    private static InstallationFiles installationFiles(String directory) {
        return new InstallationFiles(installationPath(directory));
    }

    private static InstallationFiles inspectionFiles(ConfigurableEnvironment environment) {
        String directory = environment.getProperty(OnPremInstallation.DIRECTORY_PROPERTY);
        if (directory == null || directory.isBlank()) return null;
        Path path = installationPath(directory);
        String explicit = environment.getProperty("tapstate.store.mongo.uri");
        if (explicit == null || explicit.isBlank()) return new InstallationFiles(path);

        // A legacy invocation may inherit an unused directory. Never bypass a partial installation.
        if (Files.notExists(path.resolve("owner.lock"), LinkOption.NOFOLLOW_LINKS)
                && Files.notExists(path.resolve("stage.json"), LinkOption.NOFOLLOW_LINKS)
                && Files.notExists(path.resolve("configuration.uri"), LinkOption.NOFOLLOW_LINKS)) return null;
        var files = new InstallationFiles(path);
        if (files.configurationUri().filter(explicit::equals).isEmpty()) throw InstallationFiles.refused();
        return files;
    }

    private static InstallationFiles.Stage verifiedStage(InstallationFiles files) {
        var stage = files.stage();
        if (!OnPremInstallation.configurationHash(OnPremInstallation.connection(files)).equals(stage.configurationHash()))
            throw InstallationFiles.refused();
        return stage;
    }

    private static void report(String[] args, MongoProperties properties, CloudRuntimeSettings cloud,
            ConfigurableEnvironment environment, PrintStream out) {
        List<String> given = Arrays.asList(args);
        if (given.contains(LIST)) {
            // Answerable without a store at all, and deliberately so: at release time this is what one
            // build carries, asked of a build rather than of an installation.
            printChangeSets(out, "carries", MigrationRunner.changeSets().stream()
                    .map(changeSet -> changeSet.version() + " " + changeSet.changeSetName()).toList());
            return;
        }
        var files = cloud.cloud() ? null : inspectionFiles(environment);
        if (files != null) {
            var stage = verifiedStage(files);
            var versions = MongoConfigurationDomain.inspectSchema(
                    OnPremInstallation.settings(files, properties), stage.scope().clusterId());
            out.println("installed: " + versions.installed());
            out.println("supported: " + versions.supported());
            String automatic = versions.installed() < versions.supported()
                    ? "none (manual CONFIG activations excluded)" : "none";
            printChangeSets(out, given.contains(DRY_RUN) ? "would run" : "pending", List.of(automatic));
            return;
        }
        try (MongoConnection connection = new MongoConnection(new MongoConnectionSettings(
                cloud.metadataUri(properties.getUri()),
                properties.getTlsCaFile(), properties.getServerSelectionTimeout()))) {
            connection.verifyConnectivity();
            MigrationRunner.Status status = connection.systemDataStatus();
            out.println("installed: " + status.installed());
            out.println("supported: " + status.supported());
            if (given.contains(DRY_RUN)) {
                printChangeSets(out, "would run", connection.systemDataDryRun());
            } else {
                // --status, and the default when neither is named: what has not run yet.
                printChangeSets(out, "pending", status.pending());
            }
        }
    }

    /**
     * One labelled block. The label is passed rather than fixed because the three modes are answering
     * three different questions, and calling all of them "pending" would report a changeset that has
     * already run as one that has not -- which is the opposite of the answer, and the release
     * comparison is one of the readers.
     */
    private static void printChangeSets(PrintStream out, String label, List<String> lines) {
        String heading = String.format("%-11s", label + ":");
        String indent = " ".repeat(heading.length());
        if (lines.isEmpty()) {
            out.println(heading + "none");
            return;
        }
        out.println(heading + lines.get(0));
        for (String line : lines.subList(1, lines.size())) {
            out.println(indent + line);
        }
    }

    /**
     * Enough of an application context to resolve the store settings and nothing else: no web server,
     * no cluster, no store bean. The point of this mode is to work on an installation the full context
     * refuses to come up on, so it must not bring that context up to find out.
     */
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({MongoProperties.class, CloudProperties.class})
    static class SettingsOnly {
    }
}
