package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.client.MongoDatabase;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageConnectionProbe;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.bson.Document;

/** A short-lived, always-aborted permission probe; it never runs storage migrations. */
public final class MongoStorageConnectionProbe implements StorageConnectionProbe {
    private static final SecureRandom SUGGESTION_SUFFIXES = new SecureRandom();
    private static final int PING_TARGET = 5;
    private static final int PING_MINIMUM = 3;
    private static final long PING_TIMEOUT_NANOS = Duration.ofSeconds(2).toNanos();
    private static final long PING_ROUND_NANOS = Duration.ofSeconds(12).toNanos();
    private final Duration timeout;
    private final java.util.function.Function<String,com.mongodb.ConnectionString> parser;
    public MongoStorageConnectionProbe(Duration timeout) { this(timeout, com.mongodb.ConnectionString::new); }
    MongoStorageConnectionProbe(Duration timeout, java.util.function.Function<String,com.mongodb.ConnectionString> parser) {
        this.timeout = Objects.requireNonNull(timeout, "timeout"); this.parser = Objects.requireNonNull(parser, "parser");
    }
    @Override public StorageBinding.Connection normalize(StorageBinding.Connection candidate) {
        return MongoStorageConnectionInput.normalizeDatabase(candidate, parser);
    }
    @Override public StorageBinding.Connection validate(StorageBinding.Connection candidate) {
        return MongoStorageConnectionInput.validate(candidate);
    }
    @Override public void test(StorageBinding.Connection normalized) {
        try (var connection = MongoConnection.forCache(normalized, timeout, null)) {
            connection.verifyConnectivity();
            connection.verifyStoragePermissions();
        }
    }

    @Override public CacheTestResult testCache(StorageBinding.Connection normalized) {
        return testCache(normalized, null);
    }

    @Override public CacheTestResult profileCache(StorageBinding.Connection normalized) {
        return testCache(normalized, new CacheProbeRollback());
    }

    private CacheTestResult testCache(StorageBinding.Connection normalized, CacheProbeRollback rollback) {
        try (var connection = rollback == null ? MongoConnection.forCache(normalized, timeout, null)
                : MongoConnection.forCachePreflight(normalized, timeout, rollback)) {
            connection.verifyConnectivity();
            String database = normalized.database();
            boolean occupied;
            try {
                occupied = hasCollections(connection.database());
            } catch (MongoException unavailable) {
                throw MongoProbeDiagnostics.listCollectionsFailure(unavailable, database);
            }
            if (occupied) {
                Optional<String> suggestion = CacheDatabaseSuggestions.find(database,
                        () -> SUGGESTION_SUFFIXES.nextInt(100_000, 1_000_000),
                        candidate -> hasCollections(connection.client().getDatabase(candidate)));
                return CacheTestResult.occupied(suggestion.orElse(null));
            }
            if (rollback == null) {
                connection.verifyStoragePermissions();
                return CacheTestResult.emptyDatabase();
            }
            Write write;
            try {
                write = connection.measureStoragePermissions();
            } catch (io.tapstate.core.common.TapstateException failure) {
                var unknown = rollback.unconfirmed(database);
                if (unknown == null) throw failure;
                return new CacheTestResult(true, null, new CacheProfile(null, null, unknown, failure));
            }
            var unknown = rollback.unconfirmed(database);
            return new CacheTestResult(true, null,
                    new CacheProfile(unknown == null ? measurePing(connection.database()) : null, write, unknown));
        }
    }

    private static Ping measurePing(MongoDatabase database) {
        return measurePing(database, null);
    }

    static Ping measurePing(MongoDatabase database, java.util.concurrent.atomic.AtomicLong elapsed) {
        var samples = new ArrayList<Long>(PING_TARGET);
        long deadline = System.nanoTime() + PING_ROUND_NANOS;
        for (int i = 0; i < PING_TARGET; i++) {
            long start = System.nanoTime();
            long remaining = deadline - start;
            if (remaining <= 0) break;
            try {
                if (elapsed != null) elapsed.set(-1);
                database.withTimeout(Math.min(remaining, PING_TIMEOUT_NANOS), TimeUnit.NANOSECONDS)
                        .runCommand(new Document("ping", 1));
                long end = System.nanoTime();
                long nanos = elapsed == null ? end - start : elapsed.get();
                if (deadline - end >= 0 && nanos >= 0) samples.add(nanos);
            } catch (MongoException unavailable) {
                // A failed command does not contribute a latency sample.
            }
        }
        samples.sort(Long::compareTo);
        int size = samples.size();
        Long median = null;
        if (size >= PING_MINIMUM) {
            long upper = samples.get(size / 2);
            long lower = samples.get((size - 1) / 2);
            median = lower + (upper - lower) / 2;
        }
        return new Ping(size, PING_TARGET, PING_MINIMUM, median);
    }

    static Ping unavailablePing() { return new Ping(0, PING_TARGET, PING_MINIMUM, null); }

    private static boolean hasCollections(MongoDatabase database) {
        return database.listCollectionNames().first() != null;
    }

}
