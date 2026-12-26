package io.tapstate.adapters.mongostore;

import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.Document;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** A separate compatibility fence; activating history never activates another CONFIG feature. */
final class MongoAiConversationSchema {
    static final int VERSION = 7;
    static final String BASE = "conversationBaseVersion";
    static final String FIELD = "builderConversations";
    private static final String READY = "READY";
    private static final String PREPARING = "PREPARING";
    static final List<SystemCollections> TABLES = List.of(
            SystemCollections.AI_PIPELINE_BINDINGS, SystemCollections.AI_CONVERSATIONS,
            SystemCollections.AI_TURNS, SystemCollections.AI_ATTEMPTS, SystemCollections.AI_PARTS,
            SystemCollections.AI_ACTIONS, SystemCollections.AI_USAGE_LIMITS);

    private MongoAiConversationSchema() {}

    static Document begin(Document schema, String cluster, String key, String operation) {
        int base = installedBaseVersion(schema);
        if (schema.containsKey(FIELD)) throw refused();
        return new Document("installedVersion", VERSION).append(BASE, base)
                .append(FIELD, new Document("formatVersion", 1).append("clusterId", cluster)
                        .append("keyId", key).append("operationId", operation)
                        .append("phase", PREPARING).append("cursor", 0));
    }

    static int installedBaseVersion(Document schema) {
        if (schema == null || !(schema.get("installedVersion") instanceof Integer version)) throw refused();
        if (version != VERSION) {
            if (schema.containsKey(BASE) || schema.containsKey(FIELD)) throw refused();
            return version;
        }
        if (!(schema.get(BASE) instanceof Integer base) || base < 1 || base >= VERSION
                || !(schema.get(FIELD) instanceof Document)) throw refused();
        return base;
    }

    static boolean ready(Document schema, String cluster, String key) {
        installedBaseVersion(schema);
        if (!schema.containsKey(FIELD)) return false;
        var m = schema.get(FIELD, Document.class);
        if (!m.keySet().equals(Set.of("formatVersion","clusterId","keyId","operationId","phase","cursor"))
                || !Integer.valueOf(1).equals(m.get("formatVersion")) || !cluster.equals(m.get("clusterId"))
                || !key.equals(m.get("keyId")) || !(m.get("operationId") instanceof String op) || op.isBlank()
                || !(m.get("cursor") instanceof Integer cursor) || cursor < 0 || cursor > TABLES.size()) throw refused();
        if (READY.equals(m.get("phase")) && cursor == TABLES.size()) return true;
        if (!PREPARING.equals(m.get("phase"))) throw refused();
        return false;
    }

    static void verify(MongoDatabase db) {
        verify(db, TABLES);
    }

    private static void verify(MongoDatabase db, List<SystemCollections> tables) {
        var names = MongoStructureInspection.namespaces(tables, tables, Duration.ZERO);
        if (!MongoStructureInspection.inspect(db, names, new MongoReadBudget(Duration.ofSeconds(20))).isEmpty())
            throw refused();
    }

    /** Only bootstrap and isolated maintenance enter here. Persist a cursor after each verified DDL. */
    static void prepare(MongoConnection connection, String cluster, String operation) {
        StoreIo.run(() -> prepareInStore(connection, cluster, operation));
    }

    private static void prepareInStore(MongoConnection connection, String cluster, String operation) {
        var db = connection.database();
        var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(db);
        var selector = new Document("_id", "config");
        for (int i = 0; i <= TABLES.size(); i++) {
            var original = schemas.find(selector).first();
            if (original == null) throw refused();
            if (!original.containsKey(FIELD)) return;
            var marker = original.get(FIELD, Document.class);
            var key = marker.getString("keyId");
            if (!operation.equals(marker.get("operationId"))) throw refused();
            if (ready(original, cluster, key)) return;
            var next = prepareNextMarker(db, marker);
            persistProgress(connection, cluster, key, original, next);
        }
    }

    private static Document prepareNextMarker(MongoDatabase db, Document marker) {
        int cursor = marker.getInteger("cursor");
        var next = new Document(marker);
        if (cursor < TABLES.size()) {
            var table = TABLES.get(cursor);
            var existing = db.listCollectionNames().into(new java.util.HashSet<>());
            if (!existing.contains(table.collectionName())) {
                try { table.prepareCollectionOn(db); }
                catch (com.mongodb.MongoCommandException concurrent) {
                    if (concurrent.getErrorCode() != 48) throw concurrent;
                    // A peer may have created the same namespace after the inventory read.
                }
            }
            var handle = table.on(db);
            if (handle.find().limit(1).first() != null) throw refused();
            for (var index : table.indexes()) IndexEnsure.createIfAbsent(handle, index);
            verify(db, List.of(table));
            next.put("cursor", cursor + 1);
        } else {
            verify(db);
            next.put("phase", READY);
        }
        return next;
    }

    private static void persistProgress(MongoConnection connection, String cluster, String key,
            Document original, Document next) {
        var db = connection.database();
        var schemas = SystemCollections.SCHEMA_MIGRATIONS.on(db);
        var budget = new MongoReadBudget(Duration.ofSeconds(10));
        budget.transaction(connection.client(), session -> {
            var id = new Document("_id", "cluster");
            var identity = SystemCollections.CONFIG_CLUSTER_IDENTITY.on(db).find(session, id).first();
            var keys = SystemCollections.CLUSTER_KEYS.on(db).find(session, id).first();
            if (identity == null || !cluster.equals(identity.get("clusterId"))
                    || keys == null || !cluster.equals(keys.get("clusterId")) || !key.equals(keys.get("keyId")))
                throw refused();
            ConfigurationVersion.requireWritable(session, SystemCollections.CONFIGURATION_VERSION.on(db), connection.client());
            if (schemas.updateOne(session, original, new Document("$set", new Document(FIELD, next)))
                    .getMatchedCount() != 1) {
                var current = schemas.find(session, new Document("_id", "config")).first();
                if (!sameOperationAdvanced(original, current, cluster, key)) throw refused();
            }
            return true;
        });
    }

    private static boolean sameOperationAdvanced(Document original, Document current, String cluster, String key) {
        if (current == null || !current.containsKey(FIELD)) return false;
        boolean completed = ready(current, cluster, key);
        var before = original.get(FIELD, Document.class);
        var after = current.get(FIELD, Document.class);
        var advanced = new Document(before).append("phase", after.get("phase")).append("cursor", after.get("cursor"));
        if (!new Document(original).append(FIELD, advanced).equals(current)) return false;
        return after.getInteger("cursor") > before.getInteger("cursor")
                || completed && PREPARING.equals(before.getString("phase"));
    }

    static TapstateException refused() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "config", "field", FIELD), null);
    }
}
