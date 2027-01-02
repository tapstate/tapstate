package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

/** A binary compatibility fence that preserves the installation's existing CONFIG feature level. */
final class MongoStartAdmissionSchema {
    static final int VERSION = 6;
    static final String BASE = "startAdmissionBaseVersion";

    private MongoStartAdmissionSchema() {}

    static int baseVersion(Document schema) {
        if (schema == null || !(schema.get("installedVersion") instanceof Integer)) {
            throw unreadable();
        }
        int installed = MongoAiConversationSchema.installedBaseVersion(schema);
        if (installed != VERSION) {
            if (schema.containsKey(BASE)) throw unreadable();
            return installed;
        }
        if (!(schema.get(BASE) instanceof Integer base) || base < 1 || base >= VERSION) {
            throw unreadable();
        }
        return base;
    }

    static Document enablement(Document schema) {
        if (enabled(schema)) return null;
        String field = schema.containsKey(MongoAiConversationSchema.BASE)
                ? MongoAiConversationSchema.BASE : "installedVersion";
        return new Document(field, VERSION).append(BASE, baseVersion(schema));
    }

    static Document updateBase(Document schema, Document update) {
        if (update.containsKey("installedVersion") && (enabled(schema) || schema.containsKey(MongoAiConversationSchema.BASE))) {
            update.append(enabled(schema) ? BASE : MongoAiConversationSchema.BASE, update.remove("installedVersion"));
        }
        return update;
    }

    static boolean enabled(ClientSession session, MongoDatabase database) {
        return enabled(SystemCollections.SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "config")).first());
    }

    static boolean enabled(Document schema) {
        return baseVersion(schema) != MongoAiConversationSchema.installedBaseVersion(schema);
    }

    private static io.tapstate.core.common.TapstateException unreadable() {
        return new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE,
                java.util.Map.of("id", "config", "field", BASE), null);
    }

}
