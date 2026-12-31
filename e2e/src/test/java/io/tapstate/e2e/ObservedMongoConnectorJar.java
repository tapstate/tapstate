package io.tapstate.e2e;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.jar.JarEntry;
import java.util.jar.Attributes;
import java.util.jar.JarInputStream;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;

/** Packages compiled observer classes with the original connector bytes, never rewriting them. */
final class ObservedMongoConnectorJar {
    private static final String PACKAGE = "io/tapstate/e2e/mongowitness/";

    private ObservedMongoConnectorJar() {}

    static byte[] build(byte[] original, Path witness) throws IOException, URISyntaxException {
        return build(original, witness, null);
    }

    static byte[] build(byte[] original, Path witness, String wrapperVersion) throws IOException, URISyntaxException {
        Path delegate = witness.resolveSibling(witness.getFileName() + ".mongodb.jar");
        return build(original, witness, delegate, "mongo-write-witness-path.txt", wrapperVersion);
    }

    static byte[] observeFirstFiling(byte[] original, Path witness) throws IOException, URISyntaxException {
        Path delegate = witness.resolveSibling(witness.getFileName() + ".mongodb.jar");
        return build(original, witness, delegate, "mongo-first-filing-write-witness-path.txt", null);
    }

    static byte[] observeRoots(byte[] original, Path file) throws IOException, URISyntaxException {
        return build(original, file, file.resolveSibling("roots-mongodb.jar"), "mongo-root-writes.txt", null);
    }

    static byte[] buildWriteGate(byte[] original, Path permit) throws IOException, URISyntaxException {
        Path delegate = permit.getParent().resolveSibling("gated-mongodb.jar");
        return build(original, permit, delegate, "mongo-write-permit-path.txt", null);
    }

    static byte[] buildLatencyProbe(byte[] original, Path witness, Path delegate, boolean multipleInputs, boolean unwind,
            boolean aggregateLatency, boolean nestLatency, boolean joinDimensionLatency) throws IOException, URISyntaxException {
        if (joinDimensionLatency) {
            return build(original, witness, delegate, "mongo-join-dimension-live-witness-path.txt", null);
        }
        if (nestLatency) {
            return build(original, witness, delegate, "mongo-nest-live-witness-path.txt", null);
        }
        if (aggregateLatency) {
            return build(original, witness, delegate, "mongo-aggregate-live-witness-path.txt", null);
        }
        String resource;
        if (unwind) {
            resource = "mongo-unwind-latency-witness-path.txt";
        } else {
            resource = multipleInputs ? "mongo-union-latency-witness-path.txt" : "mongo-latency-witness-path.txt";
        }
        return build(original, witness, delegate, resource, null);
    }

    static byte[] buildBacklogProbe(byte[] original, Path witness, Path delegate, BenchmarkBacklogProbe.Mode mode)
            throws IOException, URISyntaxException {
        String resource = switch (mode) {
            case UNWIND -> "mongo-unwind-backlog-witness-path.txt";
            case AGGREGATE -> "mongo-aggregate-backlog-witness-path.txt";
            case NEST -> "mongo-nest-backlog-witness-path.txt";
            default -> "mongo-backlog-witness-path.txt";
        };
        return build(original, witness, delegate, resource, null);
    }

    static byte[] buildSnapshotProbe(byte[] original, Path witness, Path delegate, BenchmarkSnapshotProbe.Mode mode)
            throws IOException, URISyntaxException {
        String resource = switch (mode) {
            case DIRECT -> "mongo-snapshot-witness-path.txt";
            case FILTERED, JOIN -> "mongo-filter-snapshot-witness-path.txt";
            case UNWIND -> "mongo-unwind-snapshot-witness-path.txt";
            case AGGREGATE -> "mongo-aggregate-snapshot-witness-path.txt";
            case NEST -> "mongo-nest-snapshot-witness-path.txt";
        };
        return build(original, witness, delegate, resource, null);
    }

    static byte[] buildRelationalSnapshotProbe(byte[] original, Path witness, Path delegate)
            throws IOException, URISyntaxException {
        return build(original, witness, delegate, "mongo-relational-snapshot-witness-path.txt", null);
    }

    private static byte[] build(byte[] original, Path witness, Path delegate, String resourceName, String wrapperVersion)
            throws IOException, URISyntaxException {
        Manifest manifest;
        byte[] spec = null;
        try (JarInputStream in = new JarInputStream(new ByteArrayInputStream(original))) {
            manifest = in.getManifest();
            for (JarEntry entry; (entry = in.getNextJarEntry()) != null;) {
                if (entry.getName().equals("spec.json")) spec = in.readAllBytes();
            }
        }
        if (manifest == null || spec == null) throw new AssertionError("real Mongo jar must carry its manifest and spec");
        // The product owns this loader and closes its manifest class path too, even for a capability
        // probe that never initializes or stops the connector. The test directory owns the bytes.
        Files.write(delegate, original);
        manifest.getMainAttributes().put(Attributes.Name.CLASS_PATH, delegate.toAbsolutePath().toUri().toString());
        if (wrapperVersion != null) {
            manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, wrapperVersion);
        }
        var resource = ObservedMongoConnectorJar.class.getClassLoader().getResource(PACKAGE);
        if (resource == null) throw new AssertionError("observer package was not compiled");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JarOutputStream out = new JarOutputStream(bytes, manifest);
             var classes = Files.list(Path.of(resource.toURI()))) {
            for (Path file : classes.filter(Files::isRegularFile).sorted().toList()) {
                put(out, PACKAGE + file.getFileName(), Files.readAllBytes(file));
            }
            put(out, "observed-mongo-spec.json", spec);
            put(out, resourceName, witness.toAbsolutePath().toString().getBytes(StandardCharsets.UTF_8));
        }
        return bytes.toByteArray();
    }

    private static void put(JarOutputStream out, String name, byte[] bytes) throws IOException {
        out.putNextEntry(new JarEntry(name));
        out.write(bytes);
        out.closeEntry();
    }
}
