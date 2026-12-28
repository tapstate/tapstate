package io.tapstate.adapters.pdk;

import io.tapdata.entity.schema.TapTable;
import io.tapstate.core.common.PreparedTargetModel;
import io.tapstate.core.common.TapstateException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;
import org.ehcache.Cache;
import org.ehcache.CacheManager;
import org.ehcache.PersistentCacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.units.MemoryUnit;

/** Connector objects never cross an open boundary or enter a disk serializer. */
final class PdkRuntimeModels implements AutoCloseable {
    private static final System.Logger LOG = System.getLogger(PdkRuntimeModels.class.getName());
    private static final int SMALL = 64 * 1024;
    private static final int LARGE = 8 * 1024 * 1024;
    private static Pool shared;
    private static long sequence;
    private static int users;
    private static final int RESERVE = 256 * 1024 * 1024;
    private static long reserved;
    private RandomAccessFile originals;
    private Path file;
    private long size;

    private final List<Entry<?>> pending = new ArrayList<>(2);
    private final List<Long> keys = new ArrayList<>();
    private Pool pool;
    private boolean closed;

    private record Pool(Path directory, CacheManager manager, Cache<Long, Object> small,
                        Cache<Long, Object> large, Cache<Long, byte[]> disk) {
        static Pool open() {
            try {
                return open(Files.createTempDirectory("tapstate-pdk-models-",
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))));
            } catch (IOException | RuntimeException failure) {
                unavailable(failure);
                // A missing disk tier must not turn every initial descriptor into a permanent heap entry.
                return open(null);
            }
        }

        private static Pool open(Path path) {
            CacheManager manager = null;
            try {
                var hot = CacheManagerBuilder.newCacheManagerBuilder()
                        .withClassLoader(PdkRuntimeModels.class.getClassLoader())
                        .withCache("tables", CacheConfigurationBuilder.newCacheConfigurationBuilder(
                                Long.class, Object.class, ResourcePoolsBuilder.heap(32)))
                        .withCache("wide", CacheConfigurationBuilder.newCacheConfigurationBuilder(
                                Long.class, Object.class, ResourcePoolsBuilder.heap(1)));
                manager = path == null ? hot.build(false) : hot.with(CacheManagerBuilder.persistence(path.toFile()))
                        .withCache("bodies", CacheConfigurationBuilder.newCacheConfigurationBuilder(
                                Long.class, byte[].class, ResourcePoolsBuilder.newResourcePoolsBuilder()
                                        .disk(64, MemoryUnit.MB, false))).build(false);
                manager.init();
                return new Pool(path, manager, manager.getCache("tables", Long.class, Object.class),
                        manager.getCache("wide", Long.class, Object.class),
                        manager.getCache("bodies", Long.class, byte[].class));
            } catch (RuntimeException failure) {
                dispose(path, manager);
                throw failure;
            }
        }

        static void dispose(Path path, CacheManager manager) {
            if (manager != null) {
                try {
                    manager.close();
                } catch (RuntimeException failure) {
                    unavailable(failure);
                }
            }
            if (path == null) return;
            if (manager instanceof PersistentCacheManager persistent) {
                try {
                    persistent.destroy();
                } catch (Exception failure) {
                    unavailable(failure);
                }
            }
            try {
                Files.deleteIfExists(path.resolve(".clean"));
                Files.deleteIfExists(path);
            } catch (Exception failure) {
                unavailable(failure);
            }
        }
    }

    private static void unavailable(Exception failure) {
        LOG.log(System.Logger.Level.DEBUG, "Disposable connector model cache unavailable", failure);
    }

    private static synchronized Pool acquire() {
        if (shared == null) shared = Pool.open();
        users++;
        return shared;
    }

    private static synchronized long nextKey() {
        return ++sequence;
    }

    private static synchronized void release() {
        if (--users == 0) {
            var retired = shared;
            shared = null;
            Pool.dispose(retired.directory, retired.manager);
        }
    }

    <T> Supplier<T> table(PdkConnector connector, TapTable table, ConnectorError error, Function<TapTable, T> project) {
        var observed = project.apply(table);
        String id = connector.connectorId();
        var loader = connector.connector().getClass().getClassLoader();
        byte[] body;
        try {
            body = ConnectorOffsetCodec.toToken(id, table).getBytes(StandardCharsets.US_ASCII);
        } catch (TapstateException unsupported) {
            // A connector may attach non-serializable attributes to its own descriptor.
            return () -> observed;
        }
        var original = freeze(body, id, error);
        Function<byte[], T> decode = bytes -> project.apply(
                (TapTable) ConnectorOffsetCodec.fromToken(id, new String(bytes, StandardCharsets.US_ASCII), loader));
        return bind(body, observed, original, decode);
    }

    // The connector contract does not guarantee that a second discovery observes the same table.
    // Own one private file per open, independent of the evictable cache. Never reopen it by name.
    synchronized FrozenModel freeze(byte[] bytes, String connector, ConnectorError error) {
        if (closed) throw new IllegalStateException("connector model session closed");
        return new FrozenModel(bytes, compressed -> pin(compressed, connector, error));
    }

    private Supplier<byte[]> pin(byte[] compressed, String connector, ConnectorError error) {
        int length = compressed.length;
        synchronized (PdkRuntimeModels.class) {
            if (reserved + length > RESERVE) return () -> compressed;
            try {
                if (pool == null) pool = acquire();
                if (pool.directory == null) return () -> compressed;
                if (originals == null) {
                    file = Files.createTempFile(pool.directory, "open-", ".bin",
                            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                    originals = new RandomAccessFile(file.toFile(), "rw");
                }
                long offset = size;
                originals.seek(offset);
                originals.write(compressed);
                reserved += length;
                size += length;
                String digest = PreparedTargetModel.hash(compressed);
                return () -> read(offset, length, digest, connector, error);
            } catch (IOException | RuntimeException failure) {
                unavailable(failure);
                return () -> compressed;
            }
        }
    }

    private synchronized byte[] read(long offset, int length, String digest, String connector, ConnectorError error) {
        if (closed) throw new IllegalStateException("connector model session closed");
        try {
            var bytes = new byte[length];
            originals.seek(offset);
            originals.readFully(bytes);
            if (!digest.equals(PreparedTargetModel.hash(bytes))) throw new IOException("model checksum mismatch");
            return bytes;
        } catch (IOException failure) {
            throw new TapstateException(error, java.util.Map.of(ConnectorError.Parameters.CONNECTOR, connector,
                    ConnectorError.Parameters.DETAIL, "The original connector model could not be read"), failure);
        }
    }

    private void retire() {
        try {
            if (originals != null) originals.close();
            if (file != null) Files.deleteIfExists(file);
        } catch (IOException failure) {
            unavailable(failure);
        } finally {
            synchronized (PdkRuntimeModels.class) {
                reserved -= size;
            }
        }
    }

    /** A capability private to this reader or writer. Its digest is never recovered from the cache. */
    final class Entry<T> {
        private final long key = nextKey();
        private final String digest;
        private Runnable warm;
        private final Cache<Long, Object> hot;

        Entry(byte[] body) {
            digest = PreparedTargetModel.hash(body);
            hot = body.length <= SMALL ? pool.small : pool.large;
            keys.add(key);
        }

        @SuppressWarnings("unchecked") // Each key is allocated once and populated only through this entry.
        synchronized T get(Supplier<byte[]> original, Function<byte[], T> decode) {
            byte[] bytes = null;
            synchronized (PdkRuntimeModels.this) {
                if (closed) throw new IllegalStateException("connector model session closed");
                warm();
                try {
                    var value = hot.get(key);
                    if (value != null) return (T) value;
                    if (pool.disk != null) bytes = pool.disk.get(key);
                } catch (RuntimeException failure) {
                    unavailable(failure);
                }
            }
            // Serialize misses for this key only. The original may require a remote receipt read.
            boolean missing = bytes == null || !digest.equals(PreparedTargetModel.hash(bytes));
            if (missing) {
                bytes = original.get();
                if (!digest.equals(PreparedTargetModel.hash(bytes)))
                    throw new IllegalStateException("frozen model changed");
            }
            var value = decode.apply(bytes);
            synchronized (PdkRuntimeModels.this) {
                if (!closed) save(bytes, value, missing);
            }
            return value;
        }

        // The first demand can take over a queued warm without waiting for the executor.
        private void warm() {
            synchronized (PdkRuntimeModels.this) {
                if (warm == null) return;
                pending.remove(this);
                if (!closed) warm.run();
                warm = null;
            }
        }

        private void seed(byte[] body, T initial, Executor prefetch) {
            if (prefetch != null && body.length <= SMALL && WARMS.tryAcquire()) {
                pending.add(this);
                warm = () -> save(body, initial, true);
                try {
                    prefetch.execute(() -> {
                        try { warm(); } finally { WARMS.release(); }
                    });
                    return;
                } catch (java.util.concurrent.RejectedExecutionException rejected) {
                    WARMS.release();
                    pending.remove(this);
                    warm = null;
                }
            }
            save(body, initial, true);
        }

        private void save(byte[] bytes, T value, boolean disk) {
            try {
                // Oversized observations share the single wide hot slot. Their frozen original is the backing copy.
                if (disk && bytes.length <= LARGE && pool.disk != null) pool.disk.put(key, bytes);
                hot.put(key, value);
            } catch (RuntimeException failure) {
                unavailable(failure);
            }
        }
    }

    private static final java.util.concurrent.Semaphore WARMS = new java.util.concurrent.Semaphore(2);

    synchronized <T> Supplier<T> bind(byte[] body, T initial, Supplier<byte[]> original, Function<byte[], T> decode) {
        if (closed) throw new IllegalStateException("connector model session closed");
        var entry = seed(body, initial, null);
        return entry == null ? () -> decode.apply(original.get()) : () -> entry.get(original, decode);
    }

    synchronized <T> Entry<T> seed(byte[] body, T initial, Executor prefetch) {
        if (closed) return null;
        try {
            if (pool == null) pool = acquire();
        } catch (RuntimeException failure) {
            unavailable(failure);
            return null;
        }
        var entry = new Entry<T>(body);
        entry.seed(body, initial, prefetch);
        return entry;
    }

    static synchronized int activeSessions() { return users; }

    synchronized Path directory() {
        return pool == null ? null : pool.directory;
    }

    synchronized void invalidate() {
        if (pool == null) return;
        for (long key : keys) {
            try {
                pool.small.remove(key);
                pool.large.remove(key);
                if (pool.disk != null) pool.disk.remove(key);
            } catch (RuntimeException failure) {
                unavailable(failure);
            }
        }
    }

    @Override public synchronized void close() {
        if (closed) return;
        closed = true;
        pending.forEach(entry -> entry.warm = null);
        pending.clear();
        if (pool == null) return;
        try {
            invalidate();
        } finally {
            retire();
            keys.clear();
            pool = null;
            release();
        }
    }
}
