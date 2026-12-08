package io.tapstate.adapters.mongostore;

import com.mongodb.MongoClientSettings;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/** The three model subscriptions can wait on the same pool as a save and its refresh. */
record ModelWatchTiming(long awaitMillis, long idleMillis) {
    static final ModelWatchTiming DEFAULT = new ModelWatchTiming(30_000, 0);

    static ModelWatchTiming forClient(MongoClientSettings settings) {
        int size = settings.getConnectionPoolSettings().getMaxSize();
        boolean sharedByAllWaiters = size > 0 && size <= 3;
        long wait = sharedByAllWaiters ? 100 : DEFAULT.awaitMillis();
        Long timeout = settings.getTimeout(TimeUnit.MILLISECONDS);
        if (timeout != null && timeout > 0) wait = Math.min(wait, Math.max(1, timeout / 4));
        // Release the socket between short polls so an idle subscription leaves capacity
        // for a complete sequence of reads and writes, even with a single connection.
        return new ModelWatchTiming(wait, wait <= 100 ? 400 : 0);
    }

    void idle() {
        if (idleMillis > 0) LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(idleMillis));
    }
}
