package io.tapstate.app;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.nio.file.attribute.UserPrincipal;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Immutable artifacts on a provisioned private volume that supports shared file locks,
 * hard links, and durable directory sync. Callers provide the current CONFIG authorization
 * while holding the volume lock and validate the manifest's actual replay effects.
 */
final class KeyMoveRecoveryEvidenceFiles {
    private static final int MAX_ENTRIES = 10_000;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final long VOLUME_LIMIT = 1L << 30;
    private static final Set<PosixFilePermission> FILE_MODE = PosixFilePermissions.fromString("rw-------");
    private static final Set<PosixFilePermission> DIRECTORY_MODE = PosixFilePermissions.fromString("rwx------");
    private static final ReentrantLock JVM_LOCK = new ReentrantLock();

    record Identity(String cluster, String pipeline, UUID operation) {
        Identity {
            requireDigest(cluster);
            requireDigest(pipeline);
            Objects.requireNonNull(operation);
        }
    }

    record Proof(UUID volume, Identity identity, int size, int entries, String sha256) {
        Proof {
            Objects.requireNonNull(volume);
            Objects.requireNonNull(identity);
            if (size < 1 || size > MAX_BYTES || entries < 1 || entries > MAX_ENTRIES)
                throw new IllegalArgumentException("Evidence exceeds its record or size limit");
            requireDigest(sha256);
        }
    }

    private final Path root;
    private final UUID volume;
    private final Object rootIdentity;
    private final FileStore fileStore;
    private final UserPrincipal owner;

    KeyMoveRecoveryEvidenceFiles(Path root, UUID volume) throws IOException {
        Objects.requireNonNull(volume);
        if (!attributes(root).isDirectory()) throw new IOException("Evidence root is not a directory");
        this.root = root.toRealPath();
        this.volume = volume;
        var rootAttributes = attributes(this.root);
        this.rootIdentity = rootAttributes.fileKey();
        this.owner = rootAttributes.owner();
        this.fileStore = Files.getFileStore(this.root);
        if (rootIdentity == null) throw new IOException("Evidence volume identity is unavailable");
        verifyVolume();
    }

    Proof publishManifest(Identity identity, KeyMoveRecoveryManifest manifest, Runnable requirePreparing) throws IOException {
        if (!identity.operation().equals(manifest.header().operation()))
            throw new IOException("Evidence manifest belongs to a different operation");
        return publish(identity, manifest.encode(), manifest.entries().size(), requirePreparing);
    }

    KeyMoveRecoveryManifest readManifest(Proof proof, KeyMoveRecoveryManifest.Header expectedHeader,
            Runnable requireRead) throws IOException {
        var manifest = KeyMoveRecoveryManifest.decode(read(proof, requireRead));
        if (!proof.identity().operation().equals(expectedHeader.operation())
                || !manifest.header().equals(expectedHeader) || manifest.entries().size() != proof.entries()) {
            throw new IOException("Evidence manifest does not match the approved replay range");
        }
        return manifest;
    }

    Proof publish(Identity id, byte[] manifest, int entries, Runnable requirePreparing) throws IOException {
        if (manifest.length > MAX_BYTES) throw new IOException("Evidence exceeds its byte limit");
        byte[] content = manifest.clone();
        requireRows(content, entries);
        var proof = new Proof(volume, id, content.length, entries, digest(content));
        return locked(() -> {
            requirePreparing.run();
            Path directory = operationDirectory(id, true);
            Path destination = directory.resolve(id.operation() + ".jsonl");
            if (exists(destination)) {
                readVerified(destination, proof);
                requirePreparing.run();
                removePublishedLinks(destination, id);
                sync(directory);
                return proof;
            }
            requireSpace(content.length);
            Path staging = Files.createTempFile(directory, id.operation() + "-", ".tmp",
                    PosixFilePermissions.asFileAttribute(FILE_MODE));
            try {
                try (var out = FileChannel.open(staging, WRITE, NOFOLLOW_LINKS)) {
                    var buffer = ByteBuffer.wrap(content);
                    while (buffer.hasRemaining()) out.write(buffer);
                    out.force(true);
                }
                requirePreparing.run();
                verifyVolume();
                // Publishing the already synced inode cannot overwrite previous evidence.
                Files.createLink(destination, staging);
                sync(directory);
            } finally {
                Files.deleteIfExists(staging);
                sync(directory);
            }
            return proof;
        });
    }

    byte[] read(Proof proof, Runnable requireRead) throws IOException {
        requireVolume(proof);
        return locked(() -> {
            requireRead.run();
            return readVerified(file(proof), proof);
        });
    }

    void remove(Proof proof, Runnable requireCleaning) throws IOException {
        requireVolume(proof);
        locked(() -> {
            requireCleaning.run();
            Path path = file(proof);
            if (exists(path)) {
                readVerified(path, proof);
                requireCleaning.run();
                removePublishedLinks(path, proof.identity());
                sync(path.getParent());
                Files.delete(path);
            }
            sync(path.getParent());
            return null;
        });
    }

    private Path file(Proof proof) throws IOException {
        return operationDirectory(proof.identity(), false).resolve(proof.identity().operation() + ".jsonl");
    }

    private Path operationDirectory(Identity id, boolean create) throws IOException {
        Path cluster = childDirectory(root, id.cluster(), create);
        return childDirectory(cluster, id.pipeline(), create);
    }

    private Path childDirectory(Path parent, String name, boolean create) throws IOException {
        Path child = parent.resolve(name);
        if (create && !exists(child)) {
            Files.createDirectory(child, PosixFilePermissions.asFileAttribute(DIRECTORY_MODE));
        }
        requirePrivate(child, true);
        if (create) sync(parent);
        return child;
    }

    private void requireVolume(Proof proof) throws IOException {
        if (!volume.equals(proof.volume())) throw new IOException("Evidence references a different volume");
    }

    private void verifyVolume() throws IOException {
        if (!rootIdentity.equals(attributes(root).fileKey())) throw new IOException("Evidence volume was replaced");
        requirePrivate(root, true);
        Path marker = root.resolve("volume-id");
        requirePrivate(marker, false);
        byte[] value = readBounded(marker, 38);
        if (!(volume + "\n").equals(new String(value, US_ASCII))) throw new IOException("Evidence volume ID mismatch");
    }

    private <T> T locked(IoOperation<T> action) throws IOException {
        JVM_LOCK.lock();
        try {
            verifyVolume();
            Path lockPath = root.resolve("publisher.lock");
            requirePrivate(lockPath, false);
            var identity = attributes(lockPath).fileKey();
            if (identity == null) throw new IOException("Evidence publication lock identity is unavailable");
            try (var channel = FileChannel.open(lockPath, WRITE, NOFOLLOW_LINKS); var ignored = channel.lock()) {
                verifyVolume();
                if (!identity.equals(attributes(lockPath).fileKey())) throw new IOException("Evidence publication lock changed");
                return action.run();
            }
        } finally {
            JVM_LOCK.unlock();
        }
    }

    private void requireSpace(int bytes) throws IOException {
        long remaining = VOLUME_LIMIT - bytes;
        try (var paths = Files.walk(root)) {
            var iterator = paths.iterator();
            while (iterator.hasNext()) {
                var attributes = attributes(iterator.next());
                if (attributes.isDirectory()) continue;
                if (!attributes.isRegularFile()) throw new IOException("Unexpected entry on the evidence volume");
                remaining -= attributes.size();
                if (remaining < 0) throw new IOException("Evidence volume quota exhausted");
            }
        } catch (java.io.UncheckedIOException failedWalk) {
            throw failedWalk.getCause();
        }
    }

    private byte[] readVerified(Path file, Proof proof) throws IOException {
        requirePrivate(file, false);
        byte[] content = readBounded(file, proof.size() + 1);
        if (content.length != proof.size() || !digest(content).equals(proof.sha256()))
            throw new IOException("Evidence does not match its saved size and digest");
        requireRows(content, proof.entries());
        return content;
    }

    private static byte[] readBounded(Path file, int length) throws IOException {
        try (var input = Files.newInputStream(file, READ, NOFOLLOW_LINKS)) {
            return input.readNBytes(length);
        }
    }

    private static void requireRows(byte[] manifest, int entries) throws IOException {
        if (entries < 1 || entries > MAX_ENTRIES || manifest.length == 0)
            throw new IOException("Evidence exceeds its record limit");
        int lines = 0;
        int start = 0;
        for (int i = 0; i < manifest.length; i++) {
            if (manifest[i] == '\n') {
                if (i == start || ++lines > entries + 1) throw new IOException("Evidence has an invalid record count");
                start = i + 1;
            }
        }
        if (start != manifest.length || lines != entries + 1)
            throw new IOException("Evidence must contain one header and all declared entries");
    }

    static String digest(byte[] content) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(content));
        } catch (NoSuchAlgorithmException missing) {
            throw new IllegalStateException("SHA-256 is unavailable", missing);
        }
    }

    private static void requireDigest(String value) {
        if (value == null || !value.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("Invalid evidence digest");
    }

    private static boolean exists(Path path) throws IOException {
        try {
            attributes(path);
            return true;
        } catch (NoSuchFileException missing) {
            return false;
        }
    }

    /** A crash after linking can leave a second name for this exact published inode. */
    private void removePublishedLinks(Path published, Identity id) throws IOException {
        Object inode = attributes(published).fileKey();
        if (inode == null) throw new IOException("Published evidence identity is unavailable");
        try (var staging = Files.newDirectoryStream(published.getParent(), id.operation() + "-*.tmp")) {
            for (Path candidate : staging) {
                var attrs = attributes(candidate);
                if (attrs.isRegularFile() && inode.equals(attrs.fileKey())) {
                    requirePrivate(candidate, false);
                    Files.delete(candidate);
                }
            }
        }
    }

    private static PosixFileAttributes attributes(Path path) throws IOException {
        return Files.readAttributes(path, PosixFileAttributes.class, NOFOLLOW_LINKS);
    }

    private void requirePrivate(Path path, boolean directory) throws IOException {
        var attrs = attributes(path);
        if (!(directory ? attrs.isDirectory() : attrs.isRegularFile())
                || !attrs.permissions().equals(directory ? DIRECTORY_MODE : FILE_MODE)
                || !owner.equals(attrs.owner()) || !fileStore.equals(Files.getFileStore(path)))
            throw new IOException("Evidence path is not a private " + (directory ? "directory" : "file"));
    }

    private static void sync(Path directory) throws IOException {
        try (var handle = FileChannel.open(directory, READ, NOFOLLOW_LINKS)) {
            handle.force(true);
        }
    }

    @FunctionalInterface
    private interface IoOperation<T> {
        T run() throws IOException;
    }
}
