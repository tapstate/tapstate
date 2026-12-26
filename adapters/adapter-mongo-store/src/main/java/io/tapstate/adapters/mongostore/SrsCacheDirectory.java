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
    private final Object markerKey;
    private final Object rootKey;
    // A layout change in the pinned Ehcache release must fail closed, not expand ownership.
    private static final Path BODY = Path.of("file", "bodies_97caeec49f2aa12eac0a9eb9494ca9da1fb3a92d");
    private static final Path STORE = BODY.resolve("offheap-disk-store");
    private static final Set<Path> DIRECTORIES = Set.of(Path.of(""), Path.of("file"), BODY, STORE);
    private static final Set<Path> FILES = Set.of(Path.of(".lock"), STORE.resolve("ehcache-disk-store.meta"),
            STORE.resolve("ehcache-disk-store.data"));

    private SrsCacheDirectory(Path root, FileChannel owner, FileLock lock, String id, Object rootKey, Object markerKey) {
        this.root = root;
        this.owner = owner;
        this.lock = lock;
        this.rootKey = rootKey;
        this.markerKey = markerKey;
        this.header = id + ":" + rootKey + ":" + markerKey + ":";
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
        if (fresh) Files.createFile(marker);
        if (!Files.isRegularFile(marker, NOFOLLOW_LINKS) || !safe(marker, root)) return null;
        if (!HELD.add(root)) return null;
        SrsCacheDirectory slot = null;
        try {
            slot = lock(root, marker, fresh, id, attrs.fileKey());
            return slot;
        } finally {
            if (slot == null) HELD.remove(root);
        }
    }

    private static SrsCacheDirectory lock(Path root, Path marker, boolean fresh, String id, Object rootKey) throws IOException {
        Object markerKey = key(marker);
        var channel = FileChannel.open(marker, READ, WRITE, NOFOLLOW_LINKS);
        boolean acquired = false;
        try {
            var lock = channel.tryLock();
            if (lock == null) return null;
            var slot = new SrsCacheDirectory(root, channel, lock, id, rootKey, markerKey);
            if (!slot.held() || (!fresh && !slot.reset())) return null;
            acquired = true;
            return slot;
        } finally {
            if (!acquired) channel.close();
        }
    }

    private static Object key(Path path) throws IOException {
        return Files.readAttributes(path, PosixFileAttributes.class, NOFOLLOW_LINKS).fileKey();
    }

    boolean held() {
        try {
            return lock.isValid() && rootKey.equals(key(root)) && markerKey.equals(key(root.resolve("owner")));
        } catch (IOException | RuntimeException missing) {
            return false;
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
        if (!paths.isEmpty() && paths.size() != DIRECTORIES.size() + FILES.size()) return null;
        var names = new StringBuilder();
        for (var path : paths) {
            var expected = Files.isDirectory(path, NOFOLLOW_LINKS) ? DIRECTORIES : FILES;
            if (!expected.contains(data().relativize(path)) || !safe(path, root)) return null;
            names.append(root.relativize(path)).append(':')
                    .append(Files.readAttributes(path, PosixFileAttributes.class, NOFOLLOW_LINKS).fileKey()).append('\n');
        }
        return CanonicalHash.ofText(names.toString());
    }

    boolean record() throws IOException {
        if (!held() || !expectedEntries()) return false;
        String digest = fingerprint(contents());
        if (digest == null || !held()) return false;
        var bytes = ByteBuffer.wrap((header + digest).getBytes(UTF_8));
        owner.truncate(0);
        while (bytes.hasRemaining()) owner.write(bytes);
        owner.force(true);
        // An interrupt during force may leave the full digest but release the channel lock.
        return held() && owner.write(ByteBuffer.wrap(new byte[]{'\n'})) == 1 && held();
    }

    private boolean reset() throws IOException {
        if (!recognized()) return false;
        var paths = contents();
        if (!matches(paths)) return false;
        for (var path : paths) {
            if (!held()) return false;
            Files.delete(path);
        }
        return held();
    }

    boolean canCloseTier() throws IOException {
        return recognized() && matches(contents());
    }

    private boolean recognized() throws IOException {
        if (!held() || owner.size() > 512) return false;
        var bytes = ByteBuffer.allocate(512);
        if (owner.read(bytes, 0) != owner.size()) return false;
        String proof = UTF_8.decode(bytes.flip()).toString();
        if (!proof.startsWith(header) || proof.length() != header.length() + 65) return false;
        return expectedEntries() && held();
    }

    private boolean expectedEntries() throws IOException {
        try (var entries = Files.list(root)) {
            return entries.allMatch(p -> p.equals(data()) || p.equals(root.resolve("owner")));
        }
    }

    private boolean matches(List<Path> paths) throws IOException {
        String digest = fingerprint(paths);
        if (digest == null || !held()) return false;
        var expected = (header + digest + '\n').getBytes(UTF_8);
        var actual = ByteBuffer.allocate(expected.length);
        return owner.size() == expected.length && owner.read(actual, 0) == expected.length
                && java.util.Arrays.equals(actual.array(), expected) && held();
    }

    @Override public void close() throws IOException {
        owner.close();
        HELD.remove(root);
    }
}
