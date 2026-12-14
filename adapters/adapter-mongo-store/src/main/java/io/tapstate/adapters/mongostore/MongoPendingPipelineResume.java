package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.ClusterMembershipStore.NativeMember;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PendingPipelineResume;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.util.Map;
import org.bson.Document;

/** One private resume marker in the existing CACHE pipeline checkpoint. */
final class MongoPendingPipelineResume {
    static final String FIELD = "pendingResume";

    private MongoPendingPipelineResume() {}

    static Document encode(PendingPipelineResume resume) {
        return new Document("epoch", resume.acceptedEpoch()).append("revision", resume.intentRevision())
                .append("intent", MongoDesiredStore.toDocument(resume.intent()))
                .append("original", WorkloadClaimDocuments.stored(resume.original()))
                .append("originalRevision", resume.originalRevision())
                .append("profile", resume.profileGeneration()).append("job", resume.jobId())
                .append("nativeExecution", resume.nativeExecution()).append("rebuild", resume.rebuild())
                .append("successor", resume.successor()).append("members", resume.members().stream().map(member ->
                        new Document("node", member.nodeId()).append("boot", member.bootId())
                                .append("uuid", member.uuid()).append("address", member.address())).toList());
    }

    static PendingPipelineResume read(Document state) {
        if (state.get(FIELD) == null) return null;
        try {
            var value = state.get(FIELD, Document.class);
            var resume = new PendingPipelineResume(value.getLong("epoch"), value.getLong("revision"),
                    MongoDesiredStore.toDesired(value.get("intent", Document.class)),
                    WorkloadClaimDocuments.readPipeline(value.get("original", Document.class)), value.getString("originalRevision"),
                    value.getLong("profile"), value.getLong("job"), value.getLong("nativeExecution"),
                    value.getList("members", Document.class).stream().map(member -> new NativeMember(
                            member.getString("node"), member.getString("boot"), member.getString("uuid"),
                            member.getString("address"))).toList(), value.getBoolean("rebuild"), value.getLong("successor"));
            if (!Long.valueOf(resume.acceptedEpoch()).equals(state.get("epoch")) || !encode(resume).equals(value))
                throw unreadable();
            return resume;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw unreadable();
        }
    }

    static Document advanced(Document state, Document writes, WorkloadClaimFence before,
            WorkloadClaimFence after, long revision) {
        var pending = read(state);
        if (pending == null) return writes;
        if (pending.intentRevision() != revision || pending.successor() != 0
                || pending.original().executionGeneration() != before.executionGeneration())
            throw MongoCachePipelineAccess.fenced();
        return writes.append(FIELD, new Document(state.get(FIELD, Document.class))
                .append("successor", after.executionGeneration()));
    }

    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "pipeline", "field", FIELD), null);
    }
}
