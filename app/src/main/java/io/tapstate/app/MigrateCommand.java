package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.mongostore.MongoConnection;
import io.tapstate.adapters.mongostore.MongoConnectionSettings;
import io.tapstate.adapters.mongostore.migration.MigrationRunner;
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
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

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
            if (!maintenance.isEmpty()) {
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
                report(args, properties, cloud, out);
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

    private static boolean prepareConfiguration(MongoProperties properties, CloudRuntimeSettings cloud,
            ConfigurableEnvironment environment, Maintenance mode) {
        String directory = environment.getProperty(OnPremInstallation.DIRECTORY_PROPERTY);
        if (!cloud.cloud() && directory != null && !directory.isBlank()) {
            InstallationFiles files;
            try { files = new InstallationFiles(Path.of(directory)); }
            catch (java.nio.file.InvalidPathException invalid) { throw InstallationFiles.refused(); }
            return files.locked(() -> {
                var stage = files.stage();
                if (!OnPremInstallation.configurationHash(OnPremInstallation.connection(files)).equals(stage.configurationHash()))
                    throw InstallationFiles.refused();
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

    private static void report(
            String[] args, MongoProperties properties, CloudRuntimeSettings cloud, PrintStream out) {
        List<String> given = Arrays.asList(args);
        if (given.contains(LIST)) {
            // Answerable without a store at all, and deliberately so: at release time this is what one
            // build carries, asked of a build rather than of an installation.
            printChangeSets(out, "carries", MigrationRunner.changeSets().stream()
                    .map(changeSet -> changeSet.version() + " " + changeSet.changeSetName()).toList());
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
