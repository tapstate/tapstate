package io.tapstate.adapters.mongostore;

import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.StopReservation;
import io.tapstate.spi.store.StopReservation.StopPermit;
import org.bson.Document;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Private BSON shared by the CACHE reservation and its CONFIG completion permit. */
final class MongoStopReservation {
    static final String PERMIT = "stopCompletionPermit";
    static final String RESERVATION = "stopReservation";
    static final int CONFIG_VERSION = 5;
    private static final String REVISION = "intentRevision";
    private static final String CHECKPOINT_EPOCH = "checkpointEpoch";
    private static final String TOKEN = "token";
    private static final String FORMAT_VERSION = "formatVersion";
    private static final String JOB_ID = "jobId";
    private static final String SCOPE = "scope";
    private static final String EXECUTION = "execution";
    private static final String REBUILD_STAMP = "rebuildStamp";
    private static final String COMPLETED = "completed";
    private static final Set<String> PERMIT_FIELDS = Set.of(REVISION, CHECKPOINT_EPOCH, TOKEN);
    private static final Set<String> RESERVATION_FIELDS =
            Set.of(FORMAT_VERSION, PERMIT, JOB_ID, SCOPE, EXECUTION, REBUILD_STAMP, COMPLETED);

    private MongoStopReservation() { }

    static Document encodePermit(StopPermit permit) {
        return bounded(PERMIT, new Document(REVISION, permit.intentRevision())
                .append(CHECKPOINT_EPOCH, permit.checkpointEpoch()).append(TOKEN, permit.token().toString()), 256);
    }

    static StopPermit readPermit(Document row) {
        return row.containsKey(PERMIT) ? requirePermit(row) : null;
    }

    private static StopPermit requirePermit(Document row) {
        if (!(row.get(PERMIT) instanceof Document value) || !value.keySet().equals(PERMIT_FIELDS)
                || !(value.get(REVISION) instanceof Long revision) || revision < 1
                || !(value.get(CHECKPOINT_EPOCH) instanceof Long epoch) || epoch < 1 || epoch >= Long.MAX_VALUE - 1
                || !(value.get(TOKEN) instanceof String token)
                || size(PERMIT, value) > 256) throw unreadable(row, PERMIT);
        try {
            UUID id = UUID.fromString(token);
            if (!id.toString().equals(token)) throw unreadable(row, PERMIT);
            return new StopPermit(revision, epoch, id);
        } catch (IllegalArgumentException invalid) {
            throw unreadable(row, PERMIT);
        }
    }

    static Document encode(StopReservation reservation) {
        return bounded(RESERVATION, new Document(FORMAT_VERSION, 1)
                .append(PERMIT, encodePermit(reservation.permit()))
                .append(JOB_ID, reservation.subject().jobId())
                .append(SCOPE, MongoPipelinePreparationFacts.scope(reservation.subject().scope()))
                .append(EXECUTION, reservation.subject().execution() == null ? null
                        : WorkloadClaimDocuments.stored(reservation.subject().execution()))
                .append(REBUILD_STAMP, reservation.rebuildStamp())
                .append(COMPLETED, reservation.completed()), 4096);
    }

    static StopReservation read(Document row) {
        if (!row.containsKey(RESERVATION)) return null;
        if (!(row.get(RESERVATION) instanceof Document value) || !value.keySet().equals(RESERVATION_FIELDS)
                || !Integer.valueOf(1).equals(value.get(FORMAT_VERSION))
                || !(value.get(SCOPE) instanceof Document scope)
                || value.get(EXECUTION) != null && !(value.get(EXECUTION) instanceof Document)
                || !(value.get(COMPLETED) instanceof Boolean completed)
                || value.get(JOB_ID) != null && !(value.get(JOB_ID) instanceof Long)
                || value.get(REBUILD_STAMP) != null && !(value.get(REBUILD_STAMP) instanceof Long stamp && stamp >= 0)
                || size(RESERVATION, value) > 4096) throw unreadable(row, RESERVATION);
        var permit = requirePermit(value);
        boolean settled = completed.booleanValue();
        long checkpointEpoch = permit.checkpointEpoch() + (settled ? 1 : 0);
        if (!Long.valueOf(checkpointEpoch).equals(row.get("epoch"))) throw unreadable(row, RESERVATION);
        try {
            var physical = MongoPipelinePreparationFacts.scope(scope);
            if (!subjectBelongsTo(physical, MongoPipelinePreparationFacts.scope(row.get(SCOPE, Document.class))))
                throw unreadable(row, RESERVATION);
            var execution = value.get(EXECUTION, Document.class);
            var subject = new StopReservation.Subject(value.getLong(JOB_ID), physical,
                    execution == null ? null : WorkloadClaimDocuments.readPipeline(execution));
            return new StopReservation(permit, subject, value.getLong(REBUILD_STAMP), settled);
        } catch (IllegalArgumentException invalid) {
            throw unreadable(row, RESERVATION);
        }
    }

    static boolean subjectBelongsTo(PipelineIntentScope subject, PipelineIntentScope checkpoint) {
        return subject.clusterId().equals(checkpoint.clusterId()) && subject.bindingVersion() == checkpoint.bindingVersion()
                && subject.cacheIncarnation().equals(checkpoint.cacheIncarnation()) && subject.pipelineId().equals(checkpoint.pipelineId())
                && subject.stateGeneration() <= checkpoint.stateGeneration();
    }

    private static int size(String field, Document value) {
        return MongoConnectionDiagnostic.bsonSize(new Document(field, value));
    }

    private static Document bounded(String field, Document value, int limit) {
        if (size(field, value) > limit) throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", field), null);
        return value;
    }

    private static TapstateException unreadable(Document row, String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", row.get("_id") instanceof String id ? id : "pipeline", "field", field), null);
    }
}
