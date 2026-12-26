package io.tapstate.adapters.mongostore;

import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.SrsModel;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.bson.Document;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.ehcache.Cache;
import org.ehcache.CacheManager;
import org.ehcache.PersistentCacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.units.MemoryUnit;

/** A process-wide pool for immutable bodies. Only a current Mongo proof can select a digest. */
final class SrsModelCache implements AutoCloseable {
    private static final JsonWriterSettings JSON = JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final int MAX_ENTRY_BYTES = 64 * 1024;
    private final CacheManager manager;
    private final Cache<String, SrsModel> heap;
    private PersistentCacheManager files;
    private volatile Cache<String, byte[]> disk;
    private SrsCacheDirectory directory;
    private volatile boolean closed;

    private record Identity(String cluster, String node) {}
    private static Identity admitted;
    private static SrsModelCache initialized;
    private static volatile boolean conflictingIdentity;

    static synchronized void bind(String cluster, String node) {
        var next = new Identity(cluster, node);
        if (admitted == null) {
            admitted = next;
            if (initialized != null) initialized.attach();
        } else if (!admitted.equals(next)) conflictingIdentity = true;
    }

    private static synchronized SrsModelCache initializeNode() {
        initialized = new SrsModelCache(256);
        if (admitted != null && !conflictingIdentity) initialized.attach();
        return initialized;
    }

    private synchronized void attach() {
        if (!closed) openDisk(System.getProperty("java.io.tmpdir"), admitted.cluster(), admitted.node(), 128);
    }

    private static final class Node {
        static final SrsModelCache INSTANCE = start();

        private static SrsModelCache start() {
            try {
                // Register before allocating resources. A hook racing initialization waits for this class.
                // A concurrent halt can interrupt destructive tier teardown. Keep the complete
                // inventory and lock until process exit for a verified cold rebuild.
                Runtime.getRuntime().addShutdownHook(new Thread(() -> INSTANCE.closed = true, "srs-model-cache-close"));
                return initializeNode();
            } catch (RuntimeException unavailable) {
                // The first publication may already have committed when shutdown starts.
                return new SrsModelCache();
            }
        }
    }

    private SrsModelCache() {
        manager = null;
        heap = null;
        closed = true;
    }

    static SrsModelCache node() {
        return Node.INSTANCE;
    }

    SrsModelCache(int entries) {
        manager = CacheManagerBuilder.newCacheManagerBuilder()
                .withCache("models", CacheConfigurationBuilder.newCacheConfigurationBuilder(
                        String.class, SrsModel.class, ResourcePoolsBuilder.heap(entries)))
                .build(true);
        heap = manager.getCache("models", String.class, SrsModel.class);
    }

    void openDisk(String parent, String cluster, String node, int diskMiB) {
        try {
            directory = SrsCacheDirectory.acquire(Path.of(parent), cluster, node);
            if (directory == null) return;
            Files.createDirectory(directory.data());
            files = CacheManagerBuilder.newCacheManagerBuilder()
                    .with(CacheManagerBuilder.persistence(directory.data().toFile())).build(true);
            var tier = files.createCache("bodies", CacheConfigurationBuilder.newCacheConfigurationBuilder(
                    String.class, byte[].class, ResourcePoolsBuilder.newResourcePoolsBuilder().disk(diskMiB, MemoryUnit.MB, false)));
            if (directory.record()) disk = tier;
            else closeDisk();
        } catch (IOException | RuntimeException unavailable) {
            closeDisk();
        }
    }

    private boolean diskAvailable() {
        return disk != null && !conflictingIdentity && directory.held();
    }

    // The content hash covers the exact chain, incarnation, table, epoch, version, ring and sequence.
    static String token(CacheBusinessScope scope, String hash) {
        return CanonicalHash.ofText(new Document("cluster", scope.clusterId()).append("binding", scope.bindingVersion())
                .append("incarnation", scope.cacheIncarnation()).append("hash", hash).toJson());
    }

    SrsModel get(CacheBusinessScope scope, String token) {
        if (closed || token == null) return null;
        try {
            var hit = heap.get(token);
            if (hit != null || !diskAvailable()) return hit;
            var bytes = disk.get(token);
            if (bytes == null || bytes.length > MAX_ENTRY_BYTES) return null;
            var model = restore(scope, token, bytes);
            if (model == null) {
                invalidate(token);
                return null;
            }
            heap.put(token, model);
            return model;
        } catch (RuntimeException unavailable) {
            return null;
        }
    }

    void invalidate(String token) {
        if (closed) return;
        try {
            heap.remove(token);
            if (diskAvailable()) disk.remove(token);
        } catch (RuntimeException unavailable) {
            // Authority is always determined outside the cache.
        }
    }

    static SrsModel restore(CacheBusinessScope scope, String token, byte[] bytes) {
        try {
            var row = Document.parse(new String(bytes, StandardCharsets.UTF_8));
            var model = MongoSrsModelStore.decodeBody(row);
            if (!scope.cacheIncarnation().equals(model.key().cacheIncarnation())
                    || !token.equals(token(scope, row.getString("contentHash")))) return null;
            return model;
        } catch (RuntimeException unusable) {
            // A missing, damaged or stopped tier grants no read permission.
            return null;
        }
    }

    String committed(CacheBusinessScope scope, SrsModel model) {
        if (closed) return null;
        try {
            var row = MongoSrsModelStore.document(model);
            var token = token(scope, row.getString("contentHash"));
            if (heap.get(token) != null) return token;
            var bytes = row.toJson(JSON).getBytes(StandardCharsets.UTF_8);
            if (bytes.length > MAX_ENTRY_BYTES) return null;
            heap.put(token, model);
            if (diskAvailable()) disk.put(token, bytes);
            return token;
        } catch (RuntimeException unavailable) {
            // Cache admission cannot turn a successful database commit into a failed write.
            return null;
        }
    }

    @Override public synchronized void close() {
        if (closed) return;
        closed = true;
        try {
            manager.close();
        } finally {
            closeDisk();
        }
    }

    private void closeDisk() {
        disk = null;
        try {
            // Even close deletes tier files. If ownership was lost, leave the isolated
            // manager inactive and let process exit release its remaining handles.
            if (files != null && directory.canCloseTier()) {
                files.close();
                if (!directory.held()) return;
                Files.deleteIfExists(directory.data().resolve("file"));
                if (!directory.held()) return;
                Files.deleteIfExists(directory.data().resolve(".clean"));
                if (!directory.held()) return;
                Files.deleteIfExists(directory.data());
                directory.record();
            }
        } catch (IOException | RuntimeException ignored) {
            // Leave incomplete teardown for the next ownership check.
        } finally {
            if (directory != null) {
                try { directory.close(); } catch (IOException ignored) {
                    // Process exit releases any remaining lock.
                }
            }
            directory = null;
            files = null;
        }
    }
}
