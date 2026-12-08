package io.tapstate.adapters.mongostore;

import org.bson.Document;

import java.util.Set;

/** The v5 compatibility boundary is crossed before either domain accepts recovery work. */
final class MongoKeyMoveRecoverySchema {
    static final int VERSION = 5;
    static final String FIELD = "keyMoveRecovery";

    private MongoKeyMoveRecoverySchema() {}

    static void requireSupported(Document schema) {
        if (!Integer.valueOf(VERSION).equals(schema.get("installedVersion"))) {
            if (schema.containsKey(FIELD)) throw MongoPipelineIntentStore.unreadable();
            return;
        }
        var value = schema.get(FIELD, Document.class);
        if (value == null || !value.keySet().equals(Set.of("version", "phase", "clusterId", "bindingVersion", "cacheIncarnation"))
                || !Integer.valueOf(1).equals(value.get("version"))
                || !Set.of("PREPARING", "ACTIVE", "DISABLED").contains(value.get("phase"))
                || !(value.get("clusterId") instanceof String cluster) || cluster.isBlank()
                || !(value.get("bindingVersion") instanceof Long binding) || binding < 1
                || !(value.get("cacheIncarnation") instanceof String cache) || cache.isBlank())
            throw MongoPipelineIntentStore.unreadable();
    }
}
