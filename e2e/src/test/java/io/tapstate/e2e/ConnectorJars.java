package io.tapstate.e2e;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;

/**
 * Finds the runtime jar a specification asks to register.
 *
 * <p>Connector jars are not in this repository and are not published where the build can fetch them,
 * so the directory holding them is named from outside - the same shape the product uses for its own
 * seed directory. A specification that names a connector it cannot be given fails saying exactly
 * that, rather than registering nothing and failing later for a reason that reads like a product bug.
 */
final class ConnectorJars {

    /** Names the directory holding connector runtime jars. */
    private static final String DIRECTORY_PROPERTY = "tapstate.e2e.connectors-dir";

    private ConnectorJars() {
    }

    /**
     * Whether a connectors directory has been named at all - the signal that a real-connector run was
     * intended. Whether the jars in it actually resolve is a separate question {@link #bytesFor}
     * answers; a named-but-broken directory is the case a gate must fail on rather than skip.
     */
    static boolean directoryNamed() {
        String configured = System.getProperty(DIRECTORY_PROPERTY);
        return configured != null && !configured.isBlank();
    }

    /**
     * Whether the named directory resolves exactly one jar for the connector id, without reading it.
     * The gate uses this to decide run-vs-fail; {@link #bytesFor} then reads the bytes to register, so
     * this avoids loading whole jars only to test existence.
     */
    static boolean resolves(String connectorId) {
        try {
            find(directory(), connectorId);
            return true;
        } catch (RuntimeException notResolvable) {
            return false;
        }
    }

    /** The same exact artifact selection for adapter-level integration witnesses. */
    static Path pathFor(String connectorId) {
        return find(directory(), connectorId);
    }

    /** The bytes of the jar whose file name identifies the connector id. */
    static byte[] bytesFor(String connectorId) {
        Path jar = pathFor(connectorId);
        try {
            return Files.readAllBytes(jar);
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the " + connectorId + " connector at " + jar, e);
        }
    }

    /** A native installation's managed Mongo target uses the separately supplied connector input. */
    static byte[] managedMongoBytes() {
        String supplied = System.getProperty("tapstate.e2e.managed-mongo-jar");
        if (supplied == null || supplied.isBlank()) {
            if (!directoryNamed()) throw new EnvelopeException(
                    "a managed Mongo target requires tapstate.e2e.managed-mongo-jar or " + DIRECTORY_PROPERTY);
            return bytesFor("mongodb");
        }
        try { return Files.readAllBytes(Path.of(supplied)); }
        catch (IOException failure) { throw new UncheckedIOException("cannot read the managed Mongo connector at " + supplied, failure); }
    }

    /** Signed Join needs qualified capture images as well as a qualified destination. */
    static byte[] signedJoinBytes(String id) throws NoSuchAlgorithmException {
        String release = System.getProperty("tapstate.test.cloud-release-dir",
                System.getenv("TAPSTATE_TEST_CLOUD_RELEASE_DIR"));
        byte[] bytes = release == null ? bytesFor(id) : releaseBytes(release, id);
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        System.out.println("tapstate.signed-join-sha256=" + id + ":" + digest);
        return bytes;
    }

    private static byte[] releaseBytes(String release, String id) {
        String setting = "tapstate.test.cloud-release-dir or TAPSTATE_TEST_CLOUD_RELEASE_DIR";
        if (release.isBlank()) throw new EnvelopeException(setting + " must not be blank");
        Path jar = Path.of(release, "connectors", id + "-connector.jar");
        try {
            return Files.readAllBytes(jar);
        } catch (IOException failure) {
            throw new EnvelopeException("Cannot read signed Join connector at " + jar + ". Check " + setting, failure);
        }
    }

    /** SRS release witnesses can use the locked connector without replacing the shard's upstream input. */
    static byte[] srsReleaseMongoBytes() throws IOException, NoSuchAlgorithmException {
        String supplied = System.getProperty("tapstate.e2e.srs-release-mongo-jar");
        byte[] bytes = supplied == null ? bytesFor("mongodb") : Files.readAllBytes(Path.of(supplied));
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        System.out.println("tapstate.srs-release-mongodb-sha256=" + digest);
        return bytes;
    }

    private static Path directory() {
        String configured = System.getProperty(DIRECTORY_PROPERTY);
        if (configured == null || configured.isBlank()) {
            throw new EnvelopeException(
                    "this specification registers a connector, but no " + DIRECTORY_PROPERTY
                            + " says where connector jars are");
        }
        Path directory = Path.of(configured);
        if (!Files.isDirectory(directory)) {
            throw new EnvelopeException(DIRECTORY_PROPERTY + " names " + directory + ", which is not a directory");
        }
        return directory;
    }

    private static Path find(Path directory, String connectorId) {
        try (var entries = Files.list(directory)) {
            List<Path> matches = entries
                    .filter(path -> {
                        String name = path.getFileName().toString();
                        return name.equals(connectorId + ".jar")
                                || name.equals(connectorId + "-connector.jar")
                                || (name.startsWith(connectorId + "-connector-") && name.endsWith(".jar"));
                    })
                    .sorted()
                    .toList();
            if (matches.isEmpty()) {
                throw new EnvelopeException("no " + connectorId + " connector jar in " + directory);
            }
            // Two jars for one id would make the registered one depend on directory order, and a
            // specification cannot be reproducible if which product it tests is decided that way.
            if (matches.size() > 1) {
                throw new EnvelopeException(
                        "more than one " + connectorId + " connector jar in " + directory + ": " + matches);
            }
            return matches.getFirst();
        } catch (IOException e) {
            throw new UncheckedIOException("cannot list " + directory, e);
        }
    }
}
