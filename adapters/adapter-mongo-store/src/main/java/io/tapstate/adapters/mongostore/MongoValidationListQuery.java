package io.tapstate.adapters.mongostore;

import io.tapstate.core.validation.ValidationMode;
import io.tapstate.spi.store.ValidationTaskStore;
import org.bson.Document;
import java.util.List;

final class MongoValidationListQuery {
    private static final String TASK_ID = "_id.taskId";

    private MongoValidationListQuery() {}

    static Document tasks(String cluster, String pipeline, boolean includeClosed) {
        var scope = pipelineScope(cluster, pipeline);
        return includeClosed ? scope : scope.append("closed", new Document("$ne", true));
    }

    static List<Document> latest(String cluster, String pipeline, List<String> ids, ValidationMode mode) {
        var match = pipelineScope(cluster, pipeline)
                .append(TASK_ID, new Document("$in", ids)).append("admission.mode", mode.name());
        var order = new Document(TASK_ID, 1).append("terminalMetadata.endedAt.seconds", -1)
                .append("terminalMetadata.endedAt.nanos", -1).append("_id.runId", 1);
        return List.of(new Document("$match", match), new Document("$sort", order),
                new Document("$group", new Document("_id", "$_id.taskId").append("latest", new Document("$first", "$$ROOT"))),
                new Document("$replaceRoot", new Document("newRoot", "$latest")));
    }

    /** A new admission can advance a mode sequence without changing the configuration revision. */
    static Document closeFence(Document id, ValidationTaskStore.Snapshot observed, long revision) {
        return new Document("_id", id).append("revision", revision)
                .append("modes.full.nextStartSequence", observed.full().nextStartSequence())
                .append("modes.incremental.nextStartSequence", observed.incremental().nextStartSequence())
                // This endpoint can drain FULL only. Never silently seal active incremental work.
                .append("modes.incremental.permission.phase", new Document("$nin", List.of("OPEN", "BORN")));
    }

    private static Document pipelineScope(String cluster, String pipeline) {
        return new Document("_id.clusterId", cluster).append("_id.pipelineId", pipeline);
    }
}
