package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.SrsModel;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsPublishedModels;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.bson.RawBsonDocument;
import org.bson.codecs.DocumentCodec;
import org.ehcache.Cache;
import org.ehcache.PersistentCacheManager;
import org.ehcache.config.builders.CacheConfigurationBuilder;
import org.ehcache.config.builders.CacheManagerBuilder;
import org.ehcache.config.builders.ResourcePoolsBuilder;
import org.ehcache.config.units.MemoryUnit;
import org.ehcache.spi.serialization.Serializer;

/** One disposable process pool. Only live capture and reader sessions own entries. */
final class MongoSrsModelCache implements SrsPublishedModels {
    private static final int MAX_BINDINGS = 8192;
    private static final int SMALL = 64 * 1024;
    private static final int LARGE = 2 * 1024 * 1024;
    private static final int DISK_ONLY = 8 * 1024 * 1024;
    private static final DocumentCodec CODEC = new DocumentCodec();
    private static final System.Logger LOG = System.getLogger(MongoSrsModelCache.class.getName());
    private static Pool shared;
    private static int sessions;

    // The digest covers the exact key, ring, sequence and immutable schema.
    private final Map<SrsModelKey, String> hashes = new HashMap<>();
    private Pool pool;
    private boolean closed;

    synchronized Path directory() {
        return pool == null ? null : pool.directory;
    }

    @Override public synchronized void remember(SrsModel model) {
        if (closed) return;
        try {
            if (pool == null) pool = acquire();
            pool.remember(model, hashes);
        } catch (IOException | RuntimeException failure) {
            LOG.log(System.Logger.Level.DEBUG, "SRS local model cache unavailable, using the original store", failure);
            close();
        }
    }

    @Override public synchronized Optional<SrsModel> find(SrsModelKey key) {
        var hash = hashes.get(key);
        return hash == null ? Optional.empty() : Optional.ofNullable(lookup(hash)).filter(m -> key.equals(m.key()));
    }

    /** This lookup never substitutes for the original MongoDB row, context or range proof. */
    static synchronized SrsModel lookup(String hash) {
        return shared == null ? null : shared.get(hash);
    }

    static synchronized void refill(String hash, SrsModel verified) {
        if (shared != null) shared.refill(hash, verified);
    }

    @Override public synchronized void close() {
        closed = true;
        if (pool == null) return;
        try {
            pool.drop(hashes);
        } finally {
            hashes.clear();
            pool = null;
            release();
        }
    }

    private static synchronized Pool acquire() throws IOException {
        if (shared == null) {
            var directory = Files.createTempDirectory("tapstate-srs-models-",
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
            PersistentCacheManager manager = null;
            try {
                manager = CacheManagerBuilder.newCacheManagerBuilder()
                        .with(CacheManagerBuilder.persistence(directory.toFile()))
                        .withCache("small", configuration(32))
                        .withCache("large", configuration(1))
                        .withCache("wide", configuration(0)).build(false);
                manager.init();
                shared = new Pool(directory, manager);
            } catch (RuntimeException failure) {
                dispose(directory, manager);
                throw failure;
            }
        }
        sessions++;
        return shared;
    }

    private static CacheConfigurationBuilder<String, Body> configuration(int entries) {
        var resources = entries == 0 ? ResourcePoolsBuilder.newResourcePoolsBuilder() : ResourcePoolsBuilder.heap(entries);
        return CacheConfigurationBuilder.newCacheConfigurationBuilder(String.class, Body.class,
                resources.disk(32, MemoryUnit.MB, false)).withValueSerializer(new BodyCodec());
    }

    private static synchronized void release() {
        if (--sessions == 0) {
            var retired = shared;
            shared = null;
            dispose(retired.directory, retired.manager);
        }
    }

    static void dispose(Path directory, PersistentCacheManager manager) {
        if (manager != null) {
            try {
                manager.close();
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.DEBUG, "Could not retire the disposable model cache", failure);
            }
            try {
                manager.destroy();
            } catch (Exception failure) {
                LOG.log(System.Logger.Level.DEBUG, "Could not retire the disposable model cache", failure);
            }
        }
        try {
            Files.deleteIfExists(directory.resolve(".clean"));
            Files.deleteIfExists(directory);
        } catch (Exception failure) {
            LOG.log(System.Logger.Level.DEBUG, "Could not retire the disposable model cache", failure);
        }
    }

    // Serialize admission and disk promotion across sessions. Never hold this monitor over MongoDB I/O.
    private static final class Pool {
        private final Path directory;
        private final PersistentCacheManager manager;
        private final Cache<String, Body> small;
        private final Cache<String, Body> large;
        private final Cache<String, Body> wide;
        private int bindings;
        private final Map<String, Slot> owners = new HashMap<>();

        Pool(Path directory, PersistentCacheManager manager) {
            this.directory = directory;
            this.manager = manager;
            small = manager.getCache("small", String.class, Body.class);
            large = manager.getCache("large", String.class, Body.class);
            wide = manager.getCache("wide", String.class, Body.class);
        }

        synchronized void remember(SrsModel model, Map<SrsModelKey, String> hashes) {
            String current = hashes.get(model.key());
            if (current != null && get(current) == model) return;
            if (bindings >= MAX_BINDINGS && current == null) return;
            var row = MongoSrsModelStore.document(model);
            String hash = row.getString("contentHash");
            if (current != null && !current.equals(hash)) throw new IllegalStateException("immutable model changed");
            int size = new RawBsonDocument(row, CODEC).getByteBuffer().remaining();
            if (size > DISK_ONLY) return;
            var tier = size <= SMALL ? small : large;
            Slot slot = owners.computeIfAbsent(hash, ignored -> new Slot(size <= LARGE ? tier : wide));
            if (current == null) {
                hashes.put(model.key(), hash);
                slot.users++;
                bindings++;
            }
            slot.cache.put(hash, new Body(hash, model));
        }

        synchronized SrsModel get(String hash) {
            Slot slot = owners.get(hash);
            if (slot == null) return null;
            try {
                var body = slot.cache.get(hash);
                return body != null && hash.equals(body.hash) ? body.model : null;
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.DEBUG, "Could not read a disposable model copy", failure);
                return null;
            }
        }

        synchronized void refill(String hash, SrsModel verified) {
            var slot = owners.get(hash);
            if (slot == null) return;
            try {
                slot.cache.putIfAbsent(hash, new Body(hash, verified));
            } catch (RuntimeException failure) {
                LOG.log(System.Logger.Level.DEBUG, "SRS model copy bypassed", failure);
            }
        }

        synchronized void drop(Map<SrsModelKey, String> hashes) {
            for (String hash : hashes.values()) {
                Slot slot = owners.get(hash);
                bindings--;
                if (--slot.users != 0) continue;
                owners.remove(hash);
                try {
                    slot.cache.remove(hash);
                } catch (RuntimeException failure) {
                    LOG.log(System.Logger.Level.DEBUG, "Could not invalidate a disposable model copy", failure);
                }
            }
        }
    }

    private static final class Slot {
        private final Cache<String, Body> cache;
        private int users;
        Slot(Cache<String, Body> cache) { this.cache = cache; }
    }

    private record Body(String hash, SrsModel model) {}

    private static final class BodyCodec implements Serializer<Body> {
        @Override public ByteBuffer serialize(Body body) {
            return new RawBsonDocument(MongoSrsModelStore.document(body.model), CODEC).getByteBuffer().asNIO();
        }

        @Override public Body read(ByteBuffer buffer) {
            if (buffer.remaining() > DISK_ONLY) throw new IllegalArgumentException("invalid model copy size");
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            var row = new RawBsonDocument(bytes).decode(CODEC);
            return new Body(row.getString("contentHash"), MongoSrsModelStore.decodeBody(row, null));
        }

        @Override public boolean equals(Body body, ByteBuffer buffer) {
            return body.equals(read(buffer));
        }
    }
}
