package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandSucceededEvent;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.StorageBinding;
import io.tapstate.spi.store.StorageConnectionProbe.Ping;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** One dedicated pool for the active binding. Its only application command is ping. */
public final class MongoCacheLatencyProbe implements AutoCloseable {
    private final StorageBinding.Connection binding;
    private final AtomicLong elapsed = new AtomicLong(-1);
    private MongoClient client;

    public MongoCacheLatencyProbe(StorageBinding.Connection binding) {
        this.binding = binding;
    }

    public Ping measure() {
        try {
            if (client == null) {
                client = MongoConnection.forCache(binding, Duration.ofSeconds(2), "cache-latency")
                        .openCacheLatencyClient(new CommandListener() {
                            @Override public void commandSucceeded(CommandSucceededEvent event) {
                                if ("ping".equals(event.getCommandName())) {
                                    elapsed.set(event.getElapsedTime(TimeUnit.NANOSECONDS));
                                }
                            }
                        });
            }
            // The driver command timer starts after server selection and connection checkout.
            return MongoStorageConnectionProbe.measurePing(client.getDatabase(binding.database()), elapsed);
        } catch (TapstateException | MongoException unavailable) {
            return MongoStorageConnectionProbe.unavailablePing();
        }
    }

    @Override public void close() {
        if (client != null) {
            client.close();
            client = null;
        }
    }
}
