package io.tapstate.e2e;

import com.github.dockerjava.api.exception.NotFoundException;
import org.testcontainers.DockerClientFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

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
    private static final Pattern SAFE_DIAGNOSTIC = Pattern.compile(
            "\\bTS[0-9]{7}\\b|Starting Bootstrap|Started Bootstrap|First clearing Stop enabled\\."
                    + "|First clearing Stop is already enabled\\.|Installation authorization saved"
                    + "|Verified CACHE-only setup|native installation smoke [a-z-]+ failed");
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
            requireSuccess(command("first-time OP setup", List.of("python3", INSTALL_DRIVER, "install", "--server", server.containerId(),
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
        var refusal = runOwnedContainer("published rollback refusal", imageCommand(null, "installation", "--authorize"));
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
        requireSuccess(runOwnedContainer("installation backup", List.of("--user", "0:0",
                "-v", volume + ":" + STATE + ":ro", "-v", backup + ":/backup",
                "--entrypoint", "tar", image, "-C", STATE, "-cf", "/backup/state.tar", ".")),
                "back up the stopped installation volume");
    }

    void restore() throws IOException, InterruptedException {
        mongo.restoreNativeInstallation();
        DockerClientFactory.instance().client().createVolumeCmd().withName(restored).exec();
        activeVolume = restored;
        requireSuccess(runOwnedContainer("installation restore", List.of("--user", "0:0",
                "-v", activeVolume + ":" + STATE, "-v", backup + ":/backup:ro",
                "--entrypoint", "tar", image, "-C", STATE, "-xf", "/backup/state.tar")),
                "restore the stopped installation volume");
    }

    List<String> fileHashes() throws IOException, InterruptedException {
        var result = runOwnedContainer("installation file hashes", List.of("--user", "0:0",
                "-v", activeVolume + ":" + STATE + ":ro", "--entrypoint", "find", image,
                STATE, "-type", "f", "-exec", "sha256sum", "{}", "+"));
        requireSuccess(result, "hash the stopped installation files");
        return result.output().lines().sorted().toList();
    }

    String runCommand(Path candidate, String... action) throws IOException, InterruptedException {
        String activity = String.join(" ", action);
        var result = runOwnedContainer(activity, imageCommand(candidate, action));
        requireSuccess(result, activity);
        return result.output();
    }

    private List<String> imageCommand(Path candidate, String... action) {
        boolean inspection = action.length >= 2 && action[0].equals("migrate")
                && (action[1].equals("--status") || action[1].equals("--dry-run"));
        var args = new ArrayList<>(List.of("--network", mongo.network().getId(),
                "-e", "JAVA_TOOL_OPTIONS=-Xmx768m -XX:ActiveProcessorCount=2",
                "-v", activeVolume + ":" + STATE + (inspection ? ":ro" : "")));
        if (inspection) {
            // Stage reads take an exclusive lock on the original inode. Keep logs off the volume.
            args.addAll(List.of("-e", "TAPSTATE_LOG_DIR=/tmp/logs",
                    "--mount", "type=volume,src=" + activeVolume + ",dst=" + INSTALLATION
                            + "/owner.lock,volume-subpath=installation/owner.lock,volume-nocopy"));
        }
        if (candidate != null) {
            args.addAll(List.of("-v", candidate + ":" + IMAGE_JAR + ":ro"));
        }
        args.add(image);
        args.addAll(List.of(action));
        args.add("--tapstate.installation.directory=" + INSTALLATION);
        return args;
    }

    private CommandResult runOwnedContainer(String activity, List<String> arguments) throws IOException, InterruptedException {
        String name = volume + "-" + UUID.randomUUID();
        var args = new ArrayList<>(List.of("docker", "run", "--rm", "--name", name,
                "--label", CONTAINER_OWNER + "=" + volume));
        args.addAll(arguments);
        try {
            return command(activity, args);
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

    private static CommandResult command(String activity, List<String> args) throws IOException, InterruptedException {
        Path output = Files.createTempFile("native-upgrade-command", ".log");
        try {
            Process process = new ProcessBuilder(args).redirectErrorStream(true).redirectOutput(output.toFile()).start();
            try {
                try {
                    if (!process.waitFor(180, TimeUnit.SECONDS)) {
                        throw new AssertionError("native upgrade fixture command timed out: " + activity);
                    }
                    return new CommandResult(process.exitValue(), Files.readString(output));
                } finally {
                    if (process.isAlive()) process.destroyForcibly();
                }
            } catch (InterruptedException | AssertionError failure) {
                try {
                    retainInterruptedCommand(activity, output);
                } catch (IOException | UncheckedIOException retentionFailure) {
                    failure.addSuppressed(retentionFailure);
                }
                throw failure;
            }
        } finally {
            Files.deleteIfExists(output);
        }
    }

    private static void retainInterruptedCommand(String activity, Path output) throws IOException {
        Path scenes = Path.of(System.getProperty("tapstate.e2e.build-directory", "target"), "failure-scenes");
        Files.createDirectories(scenes);
        // CI uploads these files. Keep only known phase markers and coded diagnostics from raw output.
        // A killed helper can leave a partial UTF-8 character. Decode with replacement.
        try (var reader = new BufferedReader(new InputStreamReader(Files.newInputStream(output),
                StandardCharsets.UTF_8))) {
            var diagnostics = reader.lines().flatMap(line -> SAFE_DIAGNOSTIC.matcher(line).results())
                    .map(result -> result.group()).distinct().toList();
            Files.writeString(scenes.resolve(output.getFileName()),
                    "Interrupted or timed out: " + activity + "\n"
                            + "Captured bytes: " + Files.size(output) + "\n"
                            + String.join("\n", diagnostics) + "\n");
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
