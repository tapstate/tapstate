package io.tapstate.spi.store;

import io.tapstate.core.common.TapstateException;

/** Formal storage checks using the same normalized settings as the permanent storage client. */
public interface StorageConnectionProbe {
    record CacheTestResult(boolean empty, String suggestedDatabase, CacheProfile profile) {
        public CacheTestResult(boolean empty, String suggestedDatabase) {
            this(empty, suggestedDatabase, null);
        }
        public CacheTestResult {
            if (empty && suggestedDatabase != null) throw new IllegalArgumentException("empty cache cannot have a suggestion");
            if (suggestedDatabase != null && suggestedDatabase.isBlank()) suggestedDatabase = null;
        }
        public static CacheTestResult emptyDatabase() { return new CacheTestResult(true, null); }
        public static CacheTestResult occupied(String suggestedDatabase) {
            return new CacheTestResult(false, suggestedDatabase);
        }
    }

    /** Measurements for this explicit preflight. Durations retain their precision for classification. */
    record CacheProfile(Ping ping, Write write, UnconfirmedRollback rollback, TapstateException failure) {
        public CacheProfile(Ping ping, Write write, UnconfirmedRollback rollback) {
            this(ping, write, rollback, null);
        }
    }
    record Ping(int samples, int target, int minimum, Long medianNanos) {}
    record Write(long elapsedNanos, int bsonBytes) {}
    record UnconfirmedRollback(String database, String probeId, int attempts, String sessionId, Long transactionNumber) {}

    StorageBinding.Connection normalize(StorageBinding.Connection candidate);
    /** Checks local syntax and policy only, without DNS, clients or connector initialization. */
    default StorageBinding.Connection validate(StorageBinding.Connection candidate) { return candidate; }
    /** Actual transactional CRUD and index privileges; temporary probe work is always aborted and closed. */
    void test(StorageBinding.Connection normalized);

    /** Checks a fresh CACHE candidate; the suggestion is present only when its name was verified empty. */
    default CacheTestResult testCache(StorageBinding.Connection normalized) {
        throw new io.tapstate.core.common.TapstateException(IoError.CACHE_BUSINESS_FENCED, java.util.Map.of(), null);
    }

    /** Explicit preflight may measure the candidate; commit-time checks use testCache. */
    default CacheTestResult profileCache(StorageBinding.Connection normalized) {
        return testCache(normalized);
    }
}
