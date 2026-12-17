package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.Document;

import java.util.Map;

/** Keeps the binary compatibility fence separate from CONFIG's component composition. */
final class MongoFirstClearingStopSchema {
    static final int VERSION = 4;
    private static final String ENABLEMENT = "firstClearingStop";
    private static final String COMPONENT_VERSION = "componentVersion";

    private MongoFirstClearingStopSchema() {}

    static Document enablement(String clusterId, int componentVersion) {
        return enablement(clusterId, componentVersion, VERSION);
    }

    static Document enablement(String clusterId, int componentVersion, int installedVersion) {
        return new Document("installedVersion", installedVersion)
                .append(ENABLEMENT, marker(clusterId)).append(COMPONENT_VERSION, componentVersion);
    }

    static Document stopCompletionUpgrade(Document schema) {
        return MongoStartAdmissionSchema.updateBase(schema, new Document("installedVersion", MongoStopReservation.CONFIG_VERSION)
                .append(COMPONENT_VERSION, componentVersion(schema)));
    }

    private static Document marker(String clusterId) {
        return new Document("formatVersion", 1).append("clusterId", clusterId);
    }

    static boolean enabled(ClientSession session, MongoDatabase database, String clusterId) {
        return enabled(SystemCollections.SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "config")).first(), clusterId);
    }

    static boolean enabled(Document schema, String clusterId) {
        componentVersion(schema);
        if (!schema.containsKey(ENABLEMENT)) return false;
        if (!marker(clusterId).equals(schema.get(ENABLEMENT))) throw unreadable();
        return true;
    }

    static int componentVersion(Document schema) {
        int installed = MongoStartAdmissionSchema.baseVersion(schema);
        if (installed == VERSION || installed == MongoStopReservation.CONFIG_VERSION) {
            if (!(schema.get(COMPONENT_VERSION) instanceof Integer component) || component < 1 || component > 3)
                throw unreadable();
            if (installed == VERSION || schema.containsKey(ENABLEMENT)) {
                if (!(schema.get(ENABLEMENT) instanceof Document marker)
                        || !(marker.get("clusterId") instanceof String cluster) || cluster.isBlank()
                        || !marker(cluster).equals(marker)) throw unreadable();
            }
            return component;
        }
        if (installed < 1 || installed > 3 || schema.containsKey(ENABLEMENT) || schema.containsKey(COMPONENT_VERSION))
            throw unreadable();
        return installed;
    }

    static Document validationVersionUpdate(Document schema) {
        return MongoStartAdmissionSchema.updateBase(schema, new Document(componentVersion(schema) != MongoStartAdmissionSchema.baseVersion(schema)
                ? COMPONENT_VERSION : "installedVersion", MongoValidationSchema.preparedConfigurationVersion(schema)));
    }

    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "config", "field", ENABLEMENT), null);
    }
}
