package io.tapstate.e2e;

import com.github.dockerjava.api.exception.NotFoundException;
import org.testcontainers.DockerClientFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** A disposable OP installation shared by the published and candidate processes. */
final class NativeUpgradeInstallation implements AutoCloseable {
    static final String OP_09 = "ghcr.io/tapstate/tapstate:0.9.0@sha256:"
            + "5948a5162593162d967d715f7e3895220df108cc6df265a56f04b6eeaf92394e";
    static final String OP_08 = "ghcr.io/tapstate/tapstate:0.8.0@sha256:"
            + "34b653d43859b4f9179c7712b6a562d8687f4a9ea2893cbb1210aedb66d86978";
    static final String STATE = "/var/lib/tapstate";
    static final String INSTALLATION = STATE + "/installation";
    static final String IMAGE_JAR = "/opt/tapstate/tapstate.jar";
    // The native installation smoke driver creates these namespaces inside the private Mongo server.
    static final String CONFIG = "image_smoke_configuration";
    static final String CACHE = "image_smoke_cache";
    static final String MASTER = "image_smoke_master";
    static final List<String> DATABASES = List.of(CONFIG, CACHE, MASTER);

    private static final String CONTAINER_OWNER = "io.tapstate.e2e.native-upgrade";
    private static final String INSTALL_DRIVER = "../deploy/docker/native-install-smoke.py";
    private final NetworkedMongo mongo;
    private final String image;
    private final String volume = "tapstate-e2e-upgrade-" + UUID.randomUUID();
    private final String backup = volume + "-backup";
    private final String restored = volume + "-restored";
    private String activeVolume = volume;
    private boolean hasBackup;

    NativeUpgradeInstallation(NetworkedMongo mongo, String image) {
        this.mongo = mongo;
        this.image = image;
        DockerClientFactory.instance().client().createVolumeCmd().withName(volume).exec();
    }

    PublishedImageServer install(Path workspace, Path candidate, String username, String password)
            throws IOException, InterruptedException {
        runCommand(candidate, "installation", "--initialize");
        var server = start(workspace, candidate);
        try {
            requireSuccess(command(List.of("python3", INSTALL_DRIVER, "install", "--server", server.containerId(),
                    "--mongo", mongo.uriForContainers("{database}"), "--username", username,
                    "--password", password)), "first-time OP setup");
            return server;
        } catch (IOException | InterruptedException | RuntimeException | Error failure) {
            try {
                server.close();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    PublishedImageServer start(Path workspace, Path candidate) {
        return PublishedImageServer.startNative(image, mongo.network(), activeVolume, workspace, candidate);
    }

    void enableFirstClearingStop(Path candidate) throws IOException, InterruptedException {
        runCommand(candidate, "migrate", "--enable-first-clearing-stop");
    }

    void requireOldVersionRefusal(String... secrets) throws IOException, InterruptedException {
        var refusal = runOwnedContainer(imageCommand(null, "installation", "--authorize"));
        assertThat(Arrays.stream(secrets).noneMatch(refusal.output()::contains))
                .as("old-binary diagnostics do not contain credentials or key material").isTrue();
        assertThat(refusal.exitCode()).as("published binary rejects the newer CONFIG").isEqualTo(1);
        assertThat(refusal.output()).contains("The store holds system data at version 4,", "up to 3");
        System.out.println("Published rollback binary refused CONFIG v4 (supports up to v3).");
    }

    void backup() throws IOException, InterruptedException {
        mongo.backupNativeInstallation();
        DockerClientFactory.instance().client().createVolumeCmd().withName(backup).exec();
        hasBackup = true;
        requireSuccess(runOwnedContainer(List.of("--user", "0:0",
                "-v", volume + ":" + STATE + ":ro", "-v", backup + ":/backup",
                "--entrypoint", "tar", image, "-C", STATE, "-cf", "/backup/state.tar", ".")),
                "back up the stopped installation volume");
    }

    void restore() throws IOException, InterruptedException {
        mongo.restoreNativeInstallation();
        DockerClientFactory.instance().client().createVolumeCmd().withName(restored).exec();
        activeVolume = restored;
        requireSuccess(runOwnedContainer(List.of("--user", "0:0",
                "-v", activeVolume + ":" + STATE, "-v", backup + ":/backup:ro",
                "--entrypoint", "tar", image, "-C", STATE, "-xf", "/backup/state.tar")),
                "restore the stopped installation volume");
    }

    private void runCommand(Path candidate, String... action) throws IOException, InterruptedException {
        requireSuccess(runOwnedContainer(imageCommand(candidate, action)), String.join(" ", action));
    }

    private List<String> imageCommand(Path candidate, String... action) {
        var args = new ArrayList<>(List.of("--network", mongo.network().getId(),
                "-e", "JAVA_TOOL_OPTIONS=-Xmx768m -XX:ActiveProcessorCount=2",
                "-v", activeVolume + ":" + STATE));
        if (candidate != null) {
            args.addAll(List.of("-v", candidate + ":" + IMAGE_JAR + ":ro"));
        }
        args.add(image);
        args.addAll(List.of(action));
        args.add("--tapstate.installation.directory=" + INSTALLATION);
        return args;
    }

    private CommandResult runOwnedContainer(List<String> arguments) throws IOException, InterruptedException {
        String name = volume + "-" + UUID.randomUUID();
        var args = new ArrayList<>(List.of("docker", "run", "--rm", "--name", name,
                "--label", CONTAINER_OWNER + "=" + volume));
        args.addAll(arguments);
        try {
            return command(args);
        } finally {
            var docker = DockerClientFactory.instance().client();
            try {
                var container = docker.inspectContainerCmd(name).exec();
                if (!volume.equals(container.getConfig().getLabels().get(CONTAINER_OWNER))) {
                    throw new AssertionError("refusing to clean up an unowned upgrade helper " + name);
                }
                docker.removeContainerCmd(container.getId()).withForce(true).exec();
            } catch (NotFoundException alreadyRemoved) {
                // Docker removes a successful --rm container before returning to the caller.
            }
        }
    }

    private static CommandResult command(List<String> args) throws IOException, InterruptedException {
        Path output = Files.createTempFile("native-upgrade-command", ".log");
        try {
            Process process = new ProcessBuilder(args).redirectErrorStream(true).redirectOutput(output.toFile()).start();
            try {
                if (!process.waitFor(180, TimeUnit.SECONDS)) {
                    throw new AssertionError("native upgrade fixture command timed out: " + args.getFirst());
                }
                return new CommandResult(process.exitValue(), Files.readString(output));
            } finally {
                if (process.isAlive()) process.destroyForcibly();
            }
        } finally {
            Files.deleteIfExists(output);
        }
    }

    private static void requireSuccess(CommandResult result, String action) {
        assertThat(result.exitCode()).as("%s: %s", action, result.output()).isZero();
    }

    @Override
    public void close() {
        var docker = DockerClientFactory.instance().client();
        try {
            if (!volume.equals(activeVolume)) docker.removeVolumeCmd(restored).exec();
        } finally {
            try {
                if (hasBackup) docker.removeVolumeCmd(backup).exec();
            } finally {
                docker.removeVolumeCmd(volume).exec();
            }
        }
    }

    private record CommandResult(int exitCode, String output) {}
}
