package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.ClusterExecutionProfile;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaim;
import org.bson.Document;

import java.util.List;
import java.util.Map;
import java.util.Date;

import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_CAPACITY_OCCUPANCY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_EXECUTION_PROFILES;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_NODE_REGISTRY;
import static io.tapstate.adapters.mongostore.SystemCollections.CACHE_CLUSTER_RECOVERY_QUEUE;

/** The Cluster and Pipeline roots share the transaction that establishes their preparation. */
final class MongoCacheClusterHistory {
    static final List<SystemCollections> TABLES = List.of(CACHE_CLUSTER_EXECUTION_PROFILES, CACHE_CLUSTER_NODE_REGISTRY,
            CACHE_CLUSTER_CAPACITY_OCCUPANCY, CACHE_CLUSTER_RECOVERY_QUEUE);
    private static final int FORMAT_VERSION = 2;
    private static final String LEGACY_PAUSED_EXECUTION = "legacyPausedExecution";
    static final String PROFILE_REJECTION = "lastProfileRejection";
    private static final String BOOTSTRAP_READY_GENERATION = "bootstrapReadyGeneration";
    private final MongoDatabase database;

    MongoCacheClusterHistory(MongoDatabase database) {
        this.database = database;
    }

    boolean published(ClientSession session) {
        return MongoCacheClusterRecoveryPreparation.published(SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "business")).projection(new Document("installedVersion", 1)).first());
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
        seedPipeline(session, scope, preparationId, null);
    }

    void seedPipeline(ClientSession session, PipelineIntentScope scope, String preparationId, LegacyPausedExecution legacyPaused) {
        var scopeKey = MongoPipelinePreparationFacts.scope(scope);
        var capacity = initialCapacity(scopeKey, preparationId);
        if (legacyPaused != null) capacity.append(LEGACY_PAUSED_EXECUTION, legacyPaused.document());
        CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(database).insertOne(session, capacity);
        CACHE_CLUSTER_RECOVERY_QUEUE.on(database).insertOne(session,
                root(scopeKey, scopeKey, preparationId).append("state", "IDLE"));
    }

    record LegacyPausedExecution(long executionGeneration, long claimGeneration, long membershipRevision) {
        private Document document() {
            return new Document("executionGeneration", executionGeneration)
                    .append("claimGeneration", claimGeneration).append("membershipRevision", membershipRevision);
        }
    }

    static LegacyPausedExecution originalPausedExecution(Document capacity) {
        if (!Long.valueOf(0L).equals(capacity.get("revision")) || !capacity.containsKey(LEGACY_PAUSED_EXECUTION)) return null;
        if (!(capacity.get(LEGACY_PAUSED_EXECUTION) instanceof Document stored)
                || !(stored.get("executionGeneration") instanceof Long execution) || execution < 1
                || !(stored.get("claimGeneration") instanceof Long claim) || claim < 1
                || !(stored.get("membershipRevision") instanceof Long membership) || membership < 1) {
            throw unreadable(LEGACY_PAUSED_EXECUTION);
        }
        var original = new LegacyPausedExecution(execution, claim, membership);
        if (!original.document().equals(stored)) throw unreadable(LEGACY_PAUSED_EXECUTION);
        var initial = initialCapacity(capacity.get("scope", Document.class), capacity.getString("preparationId"))
                .append(LEGACY_PAUSED_EXECUTION, stored);
        return initial.equals(capacity) ? original : null;
    }

    private static Document initialCapacity(Document scope, String preparationId) {
        return root(scope, scope, preparationId).append("receiptCount", 0L);
    }

    void requireCluster(ClientSession session, CacheBusinessScope scope, String preparationId) {
        var scopeKey = clusterScope(scope);
        var profile = requireRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, scope.clusterId(), scopeKey, preparationId);
        var registry = requireRoot(session, CACHE_CLUSTER_NODE_REGISTRY, scope.clusterId(), scopeKey, preparationId);
        requireCounter(profile, "profileGeneration");
        requireCounter(profile, "enqueueSequence");
        requireCounter(registry, "rowCount");
    }

    Document profile(ClientSession session, CacheBusinessScope scope, String preparationId) {
        var root = requireRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, scope.clusterId(), clusterScope(scope), preparationId);
        requireCounter(root, "profileGeneration");
        requireCounter(root, "enqueueSequence");
        long generation = root.getLong("profileGeneration");
        bootstrapReady(root);
        if (generation == 0 && "GENESIS".equals(root.get("phase")) && !root.containsKey("profileHash")) return root;
        if (generation == 0 || !"ACTIVE".equals(root.get("phase")) || !(root.get("authorizationUntil") instanceof Date)
                || !(root.get("inputs") instanceof Document facts) || !(root.get("profileHash") instanceof String hash))
            throw unreadable("executionProfile");
        var inputs = new java.util.TreeMap<String, String>();
        for (var entry : facts.entrySet()) {
            if (!(entry.getValue() instanceof String value) || entry.getKey().isBlank() || value.isBlank())
                throw unreadable("executionProfile");
            inputs.put(entry.getKey(), value);
        }
        if (inputs.isEmpty() || !hash.equals(new ClusterExecutionProfile(inputs).hash())) throw unreadable("executionProfile");
        return root;
    }

    boolean registryMissingForReset(ClientSession session, CacheBusinessScope scope, String preparationId) {
        if (CACHE_CLUSTER_NODE_REGISTRY.on(database).find(session, new Document("_id", scope.clusterId())).first() == null)
            return true;
        var root = requireRoot(session, CACHE_CLUSTER_NODE_REGISTRY, scope.clusterId(), clusterScope(scope), preparationId);
        requireCounter(root, "rowCount");
        var rows = new Document("scope", clusterScope(scope)).append("_id.nodeId", new Document("$exists", true));
        long actual = CACHE_CLUSTER_NODE_REGISTRY.on(database).countDocuments(session, rows);
        if (actual > root.getLong("rowCount")) throw unreadable("nodeRegistry");
        return actual < root.getLong("rowCount");
    }

    void addMissingPipelineHistory(ClientSession session, io.tapstate.spi.store.PipelinePreparation pipeline,
                                   java.util.Set<String> missing) {
        var scope = MongoPipelinePreparationFacts.scope(pipeline.scope());
        var key = new Document("_id", scope);
        var capacity = CACHE_CLUSTER_CAPACITY_OCCUPANCY.on(database).find(session, key).first();
        if (capacity == null) {
            missing.add(CACHE_CLUSTER_CAPACITY_OCCUPANCY.collectionName());
        } else {
            capacity = requireRoot(session, CACHE_CLUSTER_CAPACITY_OCCUPANCY, scope, scope, pipeline.preparationId());
            if (Long.valueOf(1).equals(capacity.get("receiptCount")) && !capacity.containsKey("reservation"))
                missing.add(CACHE_CLUSTER_CAPACITY_OCCUPANCY.collectionName());
            else MongoCacheClusterCapacityStore.reservation(capacity);
        }
        if (CACHE_CLUSTER_RECOVERY_QUEUE.on(database).find(session, key).first() == null)
            missing.add(CACHE_CLUSTER_RECOVERY_QUEUE.collectionName());
        else MongoCacheClusterRecoveryStore.decode(requireRoot(session, CACHE_CLUSTER_RECOVERY_QUEUE,
                scope, scope, pipeline.preparationId()));
    }

    Document registry(ClientSession session, CacheBusinessScope scope, String preparationId) {
        var registry = requireRoot(session, CACHE_CLUSTER_NODE_REGISTRY, scope.clusterId(), clusterScope(scope), preparationId);
        requireCounter(registry, "rowCount");
        var rows = new Document("scope", clusterScope(scope)).append("_id.nodeId", new Document("$exists", true));
        if (CACHE_CLUSTER_NODE_REGISTRY.on(database).countDocuments(session, rows) != registry.getLong("rowCount"))
            throw unreadable("nodeRegistry");
        return registry;
    }

    boolean canAdvanceProfile(ClientSession session, Document original, CacheBusinessScope scope) {
        var profile = CACHE_CLUSTER_EXECUTION_PROFILES.on(database);
        if (original.getLong("profileGeneration") != 0 && profile.find(session,
                new Document("_id", scope.clusterId()).append("$expr",
                        new Document("$lte", List.of("$authorizationUntil", "$$NOW")))).first() == null) return false;
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var eligible = new Document("_id.clusterId", scope.clusterId()).append("$or", List.of(
                new Document("leaseUntil", new Document("$not", new Document("$type", "date"))),
                new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")))));
        return claims.find(session, eligible).projection(new Document("_id", 1)).first() == null;
    }

    void reserveNode(ClientSession session, CacheBusinessScope scope, String preparationId, Document original,
            Document registry, WorkloadClaim claim, ClusterExecutionProfile candidate, long generation) {
        var registration = CACHE_CLUSTER_NODE_REGISTRY.on(database);
        var id = new Document("nodeId", claim.owner().nodeId());
        var previous = registration.find(session, new Document("_id", id)).first();
        var row = new Document("_id", id).append("scope", clusterScope(scope)).append("preparationId", preparationId)
                .append("formatVersion", FORMAT_VERSION).append("profileGeneration", generation)
                .append("bootId", claim.owner().bootId()).append("claimGeneration", claim.claimGeneration());
        if (previous == null) registration.insertOne(session, row);
        else {
            if (!clusterScope(scope).equals(previous.get("scope")) || !preparationId.equals(previous.get("preparationId"))
                    || !Integer.valueOf(FORMAT_VERSION).equals(previous.get("formatVersion"))
                    || !(previous.get("profileGeneration") instanceof Long) || !(previous.get("claimGeneration") instanceof Long)
                    || !(previous.get("bootId") instanceof String)) throw unreadable("nodeRegistry");
            if (!previous.equals(row) && registration.replaceOne(session, previous, row).getMatchedCount() != 1)
                throw unreadable("nodeRegistry");
        }
        if (previous == null) {
            long count = registry.getLong("rowCount");
            if (count == Long.MAX_VALUE) throw unreadable("nodeRegistry");
            replaceRoot(session, CACHE_CLUSTER_NODE_REGISTRY, registry, new Document(registry).append("rowCount", count + 1));
        }
        var next = new Document(original).append("phase", "ACTIVE").append("profileGeneration", generation)
                .append("profileHash", candidate.hash()).append("inputs", new Document(candidate.inputs()));
        if (generation != original.getLong("profileGeneration")) {
            next.remove("authorizationUntil");
            next.remove(PROFILE_REJECTION);
            next.remove(BOOTSTRAP_READY_GENERATION);
        }
        recordAuthorization(next, claim);
        replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, original, next);
    }

    static boolean bootstrapReady(Document profile) {
        if (!profile.containsKey(BOOTSTRAP_READY_GENERATION)) return false;
        if (!(profile.get(BOOTSTRAP_READY_GENERATION) instanceof Long ready) || ready < 1
                || !ready.equals(profile.get("profileGeneration"))) throw unreadable(BOOTSTRAP_READY_GENERATION);
        return true;
    }

    void recordBootstrapReady(ClientSession session, Document profile) {
        replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile,
                new Document(profile).append(BOOTSTRAP_READY_GENERATION, profile.getLong("profileGeneration")));
    }

    void recordProfileRejection(ClientSession session, Document profile, io.tapstate.spi.store.WorkloadOwner owner,
            ClusterExecutionProfile candidate, Date now) {
        var rejection = new Document("nodeId", owner.nodeId()).append("bootId", owner.bootId())
                .append("candidateProfileHash", candidate.hash()).append("observedAt", now);
        replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile, new Document(profile).append(PROFILE_REJECTION, rejection));
    }

    void touchNode(ClientSession session, CacheBusinessScope scope, String preparationId, WorkloadClaim claim) {
        var profile = profile(session, scope, preparationId);
        if (profile.getLong("profileGeneration") == 0) return;
        requireNode(session, scope, preparationId, profile.getLong("profileGeneration"), claim);
        var next = new Document(profile);
        recordAuthorization(next, claim);
        replaceRoot(session, CACHE_CLUSTER_EXECUTION_PROFILES, profile, next);
    }

    void requireNode(ClientSession session, CacheBusinessScope scope, String preparationId, long generation, WorkloadClaim claim) {
        var key = new Document("nodeId", claim.owner().nodeId());
        var row = CACHE_CLUSTER_NODE_REGISTRY.on(database).find(session, new Document("_id", key)
                .append("scope", clusterScope(scope)).append("preparationId", preparationId).append("formatVersion", FORMAT_VERSION)
                .append("profileGeneration", generation).append("bootId", claim.owner().bootId())
                .append("claimGeneration", claim.claimGeneration())).first();
        if (row == null) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
    }

    private static void recordAuthorization(Document row, WorkloadClaim claim) {
        var until = Date.from(claim.leaseUntil());
        if (!(row.get("authorizationUntil") instanceof Date current) || until.after(current)) row.put("authorizationUntil", until);
    }

    void replaceRoot(ClientSession session, SystemCollections resource, Document original, Document next) {
        long revision = original.getLong("revision");
        if (revision == Long.MAX_VALUE || resource.on(database).replaceOne(session, original,
                next.append("revision", revision + 1)).getMatchedCount() != 1) throw unreadable(resource.collectionName());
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
