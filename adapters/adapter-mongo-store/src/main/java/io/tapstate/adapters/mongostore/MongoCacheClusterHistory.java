package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import org.bson.Document;

import java.util.List;
import java.util.Map;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_NODE_REGISTRY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE;

/** The Cluster and Pipeline roots share the transaction that establishes their preparation. */
final class MongoCacheClusterHistory {
    static final List<SystemCollections> TABLES = List.of(CACHE_CLUSTER_EXECUTION_PROFILES, CACHE_CLUSTER_NODE_REGISTRY,
            CACHE_CLUSTER_CAPACITY_OCCUPANCY, CACHE_CLUSTER_RECOVERY_QUEUE);
    private static final int FORMAT_VERSION = 2;
    private final MongoDatabase database;

    MongoCacheClusterHistory(MongoDatabase database) {
        this.database = database;
    }

    void seedCluster(ClientSession session, CacheBusinessScope scope, String preparationId) {
        var scopeKey = clusterScope(scope);
        CACHE_CLUSTER_EXECUTION_PROFILES.on(database).insertOne(session,
                root(scope.clusterId(), scopeKey, preparationId).append("phase", "GENESIS")
                        .append("profileGeneration", 0L).append("enqueueSequence", 0L));
        CACHE_CLUSTER_NODE_REGISTRY.on(database).insertOne(session,
                root(scope.clusterId(), scopeKey, preparationId).append("rowCount", 0L));
    }

    void seedPipeline(ClientSession session, PipelineIntentScope scope, String preparationId) {
        var scopeKey = MongoPipelinePreparationFacts.scope(scope);
        CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(database).insertOne(session,
                root(scopeKey, scopeKey, preparationId).append("receiptCount", 0L));
        CACHE_CLUSTER_RECOVERY_QUEUE.on(database).insertOne(session,
                root(scopeKey, scopeKey, preparationId).append("state", "IDLE"));
    }

    void requireCluster(ClientSession session, CacheBusinessScope scope, String preparationId) {
        var scopeKey = clusterScope(scope);
        var profile = requireRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, scope.clusterId(), scopeKey, preparationId);
        var registry = requireRoot(session, CACHE_CLUSTER_NODE_REGISTRY, scope.clusterId(), scopeKey, preparationId);
        requireCounter(profile, "profileGeneration");
        requireCounter(profile, "enqueueSequence");
        requireCounter(registry, "rowCount");
    }

    PipelineRoots requirePipeline(ClientSession session, PipelineIntentScope scope, String preparationId) {
        var scopeKey = MongoPipelinePreparationFacts.scope(scope);
        var capacity = requireRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, scopeKey, scopeKey, preparationId);
        var queue = requireRoot(session, CACHE_CLUSTER_RECOVERY_QUEUE, scopeKey, scopeKey, preparationId);
        requireCounter(capacity, "receiptCount");
        if (!(queue.get("state") instanceof String state) || state.isBlank()) throw unreadable("state");
        return new PipelineRoots(capacity, queue);
    }

    private Document requireRoot(ClientSession session, SystemCollections resource, Object id, Document scope, String preparationId) {
        var row = resource.on(database).find(session, new Document("_id", id)).first();
        if (row == null || !Integer.valueOf(FORMAT_VERSION).equals(row.get("formatVersion"))
                || !scope.equals(row.get("scope")) || !preparationId.equals(row.get("preparationId"))
                || !(row.get("revision") instanceof Long revision) || revision < 0) {
            throw unreadable(resource.collectionName());
        }
        return row;
    }

    private static void requireCounter(Document row, String field) {
        if (!(row.get(field) instanceof Long count) || count < 0) throw unreadable(field);
    }

    private static TapstateException unreadable(String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "cluster-history", "field", field), null);
    }

    private static Document root(Object id, Document scope, String preparationId) {
        return new Document("_id", id).append("scope", scope).append("preparationId", preparationId)
                .append("formatVersion", FORMAT_VERSION).append("revision", 0L);
    }

    private static Document clusterScope(CacheBusinessScope scope) {
        return new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                .append("cacheIncarnation", scope.cacheIncarnation());
    }

    record PipelineRoots(Document capacity, Document queue) { }
}
