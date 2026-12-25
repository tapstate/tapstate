package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import io.tapstate.spi.store.ProcessNodeSession;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import org.bson.Document;

/** Local admission for single-process capture, with a per-ring fence on the append transaction. */
final class MongoSrsAppendFences {
    static final String FIELD = "localAppend";
    static final String FENCE = FIELD + ".fence";
    static final String WRITES = FIELD + ".writes";

    private record Local(WorkloadClaimFence capture, WorkloadClaimFence node) {}
    private final ConcurrentHashMap<WorkloadClaimKey, Local> local = new ConcurrentHashMap<>();

    void opened(WorkloadClaimFence capture, WorkloadClaimFence node) {
        local.compute(capture.key(), (key, previous) -> previous == null
                || previous.capture().claimGeneration() <= capture.claimGeneration()
                ? new Local(capture, node) : previous);
    }

    void closed(WorkloadClaimFence capture) {
        local.computeIfPresent(capture.key(), (key, previous) -> capture.equals(previous.capture()) ? null : previous);
    }

    boolean owns(WorkloadClaimFence capture) {
        if (capture == null) return false;
        var entry = local.get(capture.key());
        return entry != null && capture.equals(entry.capture()) && ProcessNodeSession.owns(entry.node());
    }

    static Document stamp(WorkloadClaimFence capture) {
        return new Document("fence", WorkloadClaimDocuments.stored(capture)).append("writes", 0L);
    }

    static void install(ClientSession session, MongoDatabase database, String chain, WorkloadClaimFence capture) {
        var filter = ringPrefix(chain).append(FENCE, new Document("$ne", WorkloadClaimDocuments.stored(capture)));
        SystemCollections.SRS_LOG_BOUNDS.on(database).updateMany(session, filter, new Document("$set", new Document(FIELD, stamp(capture))));
    }

    static void revoke(ClientSession session, MongoDatabase database, String chain, WorkloadClaimFence capture) {
        revoke(session, database, ringPrefix(chain).append(FENCE, WorkloadClaimDocuments.stored(capture)));
    }

    static void revokeScope(ClientSession session, MongoDatabase database, String clusterId) {
        revoke(session, database, new Document(FENCE + ".clusterId", clusterId));
    }

    private static void revoke(ClientSession session, MongoDatabase database, Document filter) {
        SystemCollections.SRS_LOG_BOUNDS.on(database).updateMany(session, filter, new Document("$unset", new Document(FIELD, "")));
    }

    /** Only heads carry the fence: tails have a distinct prefix, so installing or revoking it never writes what trim writes. */
    private static Document ringPrefix(String chain) {
        return new Document("_id", Pattern.compile("^" + Pattern.quote(MongoSrsLogBounds.headId("srs." + chain + "."))));
    }

    static boolean validStamp(Object value) {
        return value instanceof Document stamp && stamp.size() == 2 && stamp.get("fence") instanceof Document fence
                && typeCheckedFence(fence) && stamp.get("writes") instanceof Long writes && writes >= 0;
    }

    private static boolean typeCheckedFence(Document fence) {
        return fence.size() == 8 && "CAPTURE".equals(fence.get("resourceType"))
                && fence.get("clusterId") instanceof String && fence.get("resourceId") instanceof String
                && fence.get("ownerNodeId") instanceof String && fence.get("ownerBootId") instanceof String
                && fence.get("claimGeneration") instanceof Long && fence.get("executionGeneration") instanceof Long
                && fence.get("topologyRevision") instanceof Long;
    }
}
