package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.bson.Document;

/** The durable write fence for single-process NEST state saves. */
final class MongoLocalNestWrites {
    static final String FIELD = "localNestWriter";
    private static final String CLAIM = "claim";
    private static final String WRITES = "writes";

    private MongoLocalNestWrites() {}

    static boolean valid(Object value, PipelineIntentScope scope) {
        if (!(value instanceof Document writer) || writer.size() != 2
                || !(writer.get("claim") instanceof Document claim)
                || !(writer.get("writes") instanceof Long writes) || writes < 0) return false;
        var fence = WorkloadClaimDocuments.readPipeline(claim);
        return scope.clusterId().equals(fence.key().clusterId()) && scope.pipelineId().equals(fence.key().resourceId())
                && fence.executionGeneration() > 0;
    }

    /** The lease proof already wrote the canonical claim, so a revocation cannot miss a late insert. */
    static void publish(ClientSession session, MongoDatabase database, Document address, String preparation,
            WorkloadClaimFence fence) {
        var fences = SystemCollections.CACHE_NEST_WRITE_FENCES.on(database);
        var id = new Document("_id", address);
        var claim = WorkloadClaimDocuments.stored(fence);
        var current = fences.find(session, id).first();
        if (current != null && preparation.equals(current.get("preparationId")) && claim.equals(current.get(CLAIM))) return;
        fences.updateOne(session, id, new Document("$set",
                new Document("preparationId", preparation).append(CLAIM, claim).append(WRITES, 0L)),
                new UpdateOptions().upsert(true));
    }

    /** Orders this placement's state commits against the transaction that revokes its write authority. */
    static boolean fence(ClientSession session, MongoDatabase database, Document address, String preparation,
            WorkloadClaimFence original) {
        var filter = new Document("_id", address).append("preparationId", preparation)
                .append(CLAIM, WorkloadClaimDocuments.stored(original))
                .append(WRITES, new Document("$type", "long").append("$gte", 0L).append("$lt", Long.MAX_VALUE));
        return SystemCollections.CACHE_NEST_WRITE_FENCES.on(database)
                .updateOne(session, filter, new Document("$inc", new Document(WRITES, 1L))).getMatchedCount() == 1;
    }

    static void revokeOther(ClientSession session, MongoDatabase database, PipelineIntentScope scope, WorkloadClaimFence retained) {
        var other = new Document("$ne", WorkloadClaimDocuments.stored(retained));
        SystemCollections.CACHE_NEST_WRITE_FENCES.on(database).deleteMany(session, placements(scope).append(CLAIM, other));
        revokeLegacy(session, database, inventory(scope).append(FIELD + ".claim", other));
    }

    static void revoke(ClientSession session, MongoDatabase database, PipelineIntentScope scope) {
        revoke(session, database, scope, null);
    }

    /** Reuses the already-read operator inventory root to skip empty fence and legacy-field writes. */
    static void revoke(ClientSession session, MongoDatabase database, PipelineIntentScope scope, Document inventoryRoot) {
        boolean mayHaveFences = inventoryRoot == null || !inventoryRoot.getList("shapes", Document.class).isEmpty();
        if (mayHaveFences) {
            SystemCollections.CACHE_NEST_WRITE_FENCES.on(database).deleteMany(session, placements(scope));
        }
        if (inventoryRoot == null || inventoryRoot.containsKey(FIELD)) {
            revokeLegacy(session, database, inventory(scope));
        }
    }

    static void revoke(ClientSession session, MongoDatabase database, CacheBusinessScope scope) {
        SystemCollections.CACHE_NEST_WRITE_FENCES.on(database).deleteMany(session,
                new Document("_id.scope.clusterId", scope.clusterId()).append("_id.scope.bindingVersion", scope.bindingVersion())
                        .append("_id.scope.cacheIncarnation", scope.cacheIncarnation()));
        revokeLegacy(session, database, new Document("_id.clusterId", scope.clusterId()).append("_id.bindingVersion", scope.bindingVersion())
                .append("_id.cacheIncarnation", scope.cacheIncarnation()));
    }

    static Document placements(PipelineIntentScope scope) {
        var filter = new Document();
        MongoPipelinePreparationFacts.scope(scope).forEach((key, value) -> filter.put("_id.scope." + key, value));
        return filter;
    }

    private static Document inventory(PipelineIntentScope scope) {
        return new Document("_id", MongoPipelinePreparationFacts.scope(scope));
    }

    private static void revokeLegacy(ClientSession session, MongoDatabase database, Document filter) {
        filter.append(FIELD, new Document("$exists", true));
        SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).updateMany(session, filter,
                new Document("$unset", new Document(FIELD, "")));
    }
}
