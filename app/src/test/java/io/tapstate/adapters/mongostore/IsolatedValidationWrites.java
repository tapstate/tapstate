package io.tapstate.adapters.mongostore;

import org.testcontainers.containers.MongoDBContainer;

/** Binds the two disposable domains owned by one validation integration fixture. */
public final class IsolatedValidationWrites {
    private IsolatedValidationWrites() {}
    public static AutoCloseable open(MongoDBContainer mongo, String suffix, MongoConfigurationDomain config,
                                     MongoCacheDomain cache) {
        if (!mongo.isRunning() || !suffix.matches("[0-9a-f]{32}") || !config.databaseName().equals("owner_cfg_" + suffix))
            throw new IllegalArgumentException("missing isolated validation domains");
        return config.permitOperatorValidation(cache);
    }
}
