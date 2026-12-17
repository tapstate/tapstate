package io.tapstate.adapters.mongostore;

import io.tapstate.spi.store.ProcessNodeSession;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;

import java.util.List;
import java.util.Map;

/** The one Mongo shape and live-claim filter shared by durable store-side workload fences. */
final class WorkloadClaimDocuments {

    private WorkloadClaimDocuments() {
    }

    /** The exact live claim named by {@code fence}, with lease time judged by the Mongo server. */
    static Document live(WorkloadClaimFence fence) {
        Document id = new Document("clusterId", fence.key().clusterId())
                .append("resourceType", fence.key().type().name())
                .append("resourceId", fence.key().resourceId());
        var exact = new Document("_id", id)
                .append("ownerNodeId", fence.owner().nodeId())
                .append("ownerBootId", fence.owner().bootId())
                .append("claimGeneration", fence.claimGeneration())
                .append("executionGeneration", fence.executionGeneration())
                .append("topologyRevision", fence.topologyRevision());
        if (ProcessNodeSession.owns(fence))
            return exact.append("leaseUntil", java.util.Date.from(ProcessNodeSession.PROCESS_OWNED));
        return exact.append("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")));
    }

    static Document livePipeline(ClientSession session, MongoDatabase database, WorkloadClaimFence fence) {
        return livePipeline(session, SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database), fence);
    }

    static Document livePipeline(ClientSession session, MongoCollection<Document> claims, WorkloadClaimFence fence) {
        return new MongoWorkloadClaimStore(claims).inStrictSession(session).nodeBackedFilter(fence)
                .orElseGet(() -> live(fence));
    }

    static com.mongodb.client.result.UpdateResult proveCapture(ClientSession session, MongoCollection<Document> claims,
            WorkloadClaimFence fence, Document update) {
        var timed = claims.updateOne(session, live(fence), update);
        if (timed.getMatchedCount() == 1 || !MongoWorkloadClaimStore.canUseNodeLease(fence)) return timed;
        return new MongoWorkloadClaimStore(claims).inStrictSession(session).nodeBackedFilter(fence)
                .map(filter -> claims.updateOne(session, filter, update)).orElse(timed);
    }

    static WorkloadClaimFence readNode(Document stored) {
        var node = read(stored, WorkloadClaimType.NODE_SESSION);
        if (!node.key().resourceId().equals(node.owner().nodeId())) throw unreadable();
        return node;
    }
    static WorkloadClaimFence readCapture(Document stored) { return read(stored, WorkloadClaimType.CAPTURE); }
    static WorkloadClaimFence readPipeline(Document stored) { return read(stored, WorkloadClaimType.PIPELINE_ACTUATION); }
    static WorkloadClaimFence readRecovery(Document stored) { return read(stored, WorkloadClaimType.CLUSTER_RECOVERY); }
    private static WorkloadClaimFence read(Document stored, WorkloadClaimType type) {
        try {
            if (!(stored.get("claimGeneration") instanceof Long claim) || !(stored.get("executionGeneration") instanceof Long execution)
                    || !(stored.get("topologyRevision") instanceof Long topology)) throw unreadable();
            var fence = new WorkloadClaimFence(new WorkloadClaimKey(stored.getString("clusterId"), type,
                    stored.getString("resourceId")), new WorkloadOwner(stored.getString("ownerNodeId"), stored.getString("ownerBootId")),
                    claim, execution, topology);
            if (!stored.equals(stored(fence))) throw unreadable();
            return fence;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }

    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "workload", "field", "claim-fence"), null);
    }

    /** The canonical persisted form of one workload claim fence. */
    static Document stored(WorkloadClaimFence fence) {
        return new Document("clusterId", fence.key().clusterId())
                .append("resourceType", fence.key().type().name())
                .append("resourceId", fence.key().resourceId())
                .append("ownerNodeId", fence.owner().nodeId())
                .append("ownerBootId", fence.owner().bootId())
                .append("claimGeneration", fence.claimGeneration())
                .append("executionGeneration", fence.executionGeneration())
                .append("topologyRevision", fence.topologyRevision());
    }
}
