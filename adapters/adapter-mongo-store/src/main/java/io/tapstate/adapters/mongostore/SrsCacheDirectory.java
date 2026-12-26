package io.tapstate.adapters.mongostore;

import io.tapstate.core.model.canonical.CanonicalHash;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;
import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** One local slot per reserved node. Never search for old slots or interpret cached bytes on restart. */
final class SrsCacheDirectory implements AutoCloseable {
    // Closing a second channel to the same file can drop the first POSIX lock in this JVM.
    private static final Set<Path> HELD = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final Path root;
    private final FileChannel owner;
    private final FileLock lock;
    private final String header;

    private SrsCacheDirectory(Path root, FileChannel owner, FileLock lock, String header) {
        this.root = root;
        this.owner = owner;
        this.lock = lock;
        this.header = header;
    }

    static SrsCacheDirectory acquire(Path parent, String cluster, String node) throws IOException {
        if (!valid(cluster) || !valid(node) || !parent.isAbsolute() || !parent.normalize().equals(parent.toRealPath())
                || !Set.of("apfs", "ext4", "xfs", "tmpfs", "overlay", "btrfs").contains(Files.getFileStore(parent).type())) return null;
        parent = parent.normalize();
        int mode = (int) Files.getAttribute(parent, "unix:mode", NOFOLLOW_LINKS);
        var parentOwner = Files.getOwner(parent, NOFOLLOW_LINKS).getName();
        if (!parentOwner.equals("root") && !parentOwner.equals(System.getProperty("user.name"))) return null;
        if ((mode & 0022) != 0 && (mode & 01000) == 0) return null;
        String id = CanonicalHash.ofText(cluster + "/" + node);
        Path root = parent.resolve("tapstate-srs-node-v1-" + id);
        var privateMode = PosixFilePermissions.fromString("rwx------");
        boolean fresh = false;
        try {
            Files.createDirectory(root, PosixFilePermissions.asFileAttribute(privateMode));
            fresh = true;
        } catch (FileAlreadyExistsException existing) {
            // Never adopt an existing directory by name alone.
        }
        var attrs = Files.readAttributes(root, PosixFileAttributes.class, NOFOLLOW_LINKS);
        if (!attrs.isDirectory() || !attrs.permissions().equals(privateMode) || attrs.fileKey() == null
                || !attrs.owner().getName().equals(System.getProperty("user.name"))) return null;
        Path marker = root.resolve("owner");
        if (!fresh && (!Files.isRegularFile(marker, NOFOLLOW_LINKS) || !safe(marker, root))) return null;
        if (!HELD.add(root)) return null;
        SrsCacheDirectory slot = null;
        try {
            slot = lock(root, marker, fresh, id + ":" + attrs.fileKey() + ":");
            return slot;
        } finally {
            if (slot == null) HELD.remove(root);
        }
    }

    private static SrsCacheDirectory lock(Path root, Path marker, boolean fresh, String header) throws IOException {
        var channel = fresh ? FileChannel.open(marker, CREATE_NEW, READ, WRITE, NOFOLLOW_LINKS)
                : FileChannel.open(marker, READ, WRITE, NOFOLLOW_LINKS);
        boolean acquired = false;
        try {
            var lock = channel.tryLock();
            if (lock == null) return null;
            var slot = new SrsCacheDirectory(root, channel, lock, header);
            if (!fresh && !slot.reset()) return null;
            acquired = true;
            return slot;
        } finally {
            if (!acquired) channel.close();
        }
    }

    private static boolean valid(String id) {
        return id != null && id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,255}");
    }

    Path data() { return root.resolve("data"); }

    private static boolean safe(Path path, Path root) throws IOException {
        var attrs = Files.readAttributes(path, PosixFileAttributes.class, NOFOLLOW_LINKS);
        return !attrs.isSymbolicLink() && attrs.fileKey() != null && attrs.owner().equals(Files.getOwner(root, NOFOLLOW_LINKS))
                && Files.getFileStore(path).equals(Files.getFileStore(root))
                && (attrs.isDirectory() || attrs.isRegularFile() && Files.getAttribute(path, "unix:nlink", NOFOLLOW_LINKS).equals(1));
    }

    private List<Path> contents() throws IOException {
        if (Files.notExists(data(), NOFOLLOW_LINKS)) return List.of();
        try (var paths = Files.walk(data(), 8)) {
            return paths.limit(33).sorted(Comparator.reverseOrder()).toList();
        }
    }

    private String fingerprint(List<Path> paths) throws IOException {
        if (paths.size() > 32) return null;
        var names = new StringBuilder();
        for (var path : paths) {
            if (Files.isSymbolicLink(path) || !safe(path, root)) return null;
            names.append(root.relativize(path)).append(':')
                    .append(Files.readAttributes(path, PosixFileAttributes.class, NOFOLLOW_LINKS).fileKey()).append('\n');
        }
        return CanonicalHash.ofText(names.toString());
    }

    boolean record() throws IOException {
        String digest = fingerprint(contents());
        if (digest == null || !lock.isValid()) return false;
        var bytes = ByteBuffer.wrap((header + digest).getBytes(UTF_8));
        owner.truncate(0);
        while (bytes.hasRemaining()) owner.write(bytes);
        owner.force(true);
        return true;
    }

    private boolean reset() throws IOException {
        if (owner.size() > 512) return false;
        var bytes = ByteBuffer.allocate(512);
        if (owner.read(bytes) != owner.size()) return false;
        String proof = UTF_8.decode(bytes.flip()).toString();
        if (!proof.startsWith(header) || proof.length() != header.length() + 64) return false;
        try (var entries = Files.list(root)) {
            if (entries.anyMatch(p -> !p.equals(data()) && !p.equals(root.resolve("owner")))) return false;
        }
        var paths = contents();
        String digest = fingerprint(paths);
        if (digest == null || !proof.equals(header + digest) || !lock.isValid()) return false;
        for (var path : paths) Files.delete(path);
        return true;
    }

    @Override public void close() throws IOException {
        owner.close();
        HELD.remove(root);
    }
}
