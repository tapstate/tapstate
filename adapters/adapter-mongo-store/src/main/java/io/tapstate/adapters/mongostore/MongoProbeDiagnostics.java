package io.tapstate.adapters.mongostore;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoTimeoutException;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.StorageProbeFailure;

/** Copies fixed driver facts before storage-facing sanitization drops driver objects and text. */
final class MongoProbeDiagnostics {
    private MongoProbeDiagnostics() {}
    static StorageProbeFailure capture(TapstateException classified, StorageProbeFailure.Step step, MongoException original) {
        Throwable cause = original.getCause();
        return new StorageProbeFailure(classified.code(), classified.args(), step, type(original), original.getCode(),
                type(cause), cause instanceof MongoException mongo ? mongo.getCode() : -1);
    }
    static StorageProbeFailure listCollectionsFailure(MongoException original, String database) {
        var classified = original.getCode() == 13
                ? new TapstateException(StoreError.CACHE_LIST_COLLECTIONS_DENIED, java.util.Map.of("database", database), null)
                : StoreIo.coded(original);
        return capture(classified, StorageProbeFailure.Step.LIST_COLLECTIONS, original);
    }
    private static StorageProbeFailure.DriverType type(Throwable failure) {
        if (failure == null) return StorageProbeFailure.DriverType.NONE;
        if (failure instanceof MongoSecurityException) return StorageProbeFailure.DriverType.SECURITY;
        if (failure instanceof MongoCommandException) return StorageProbeFailure.DriverType.COMMAND;
        if (failure instanceof MongoTimeoutException) return StorageProbeFailure.DriverType.TIMEOUT;
        return StorageProbeFailure.DriverType.OTHER;
    }
}
