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
    private static final Set<String> PERMIT_FIELDS = Set.of("intentRevision", "checkpointEpoch", "token");
    private static final Set<String> RESERVATION_FIELDS =
            Set.of("formatVersion", PERMIT, "jobId", "scope", "execution", "rebuildStamp", "completed");

    private MongoStopReservation() { }

    static Document encodePermit(StopPermit permit) {
        return bounded(PERMIT, new Document("intentRevision", permit.intentRevision())
                .append("checkpointEpoch", permit.checkpointEpoch()).append("token", permit.token().toString()), 256);
    }

    static StopPermit readPermit(Document row) {
        if (!row.containsKey(PERMIT)) return null;
        if (!(row.get(PERMIT) instanceof Document value) || !value.keySet().equals(PERMIT_FIELDS)
                || !(value.get("intentRevision") instanceof Long revision) || revision < 1
                || !(value.get("checkpointEpoch") instanceof Long epoch) || epoch < 1 || epoch >= Long.MAX_VALUE - 1
                || !(value.get("token") instanceof String token)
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
        return bounded(RESERVATION, new Document("formatVersion", 1)
                .append(PERMIT, encodePermit(reservation.permit()))
                .append("jobId", reservation.subject().jobId())
                .append("scope", MongoPipelinePreparationFacts.scope(reservation.subject().scope()))
                .append("execution", reservation.subject().execution() == null ? null
                        : WorkloadClaimDocuments.stored(reservation.subject().execution()))
                .append("rebuildStamp", reservation.rebuildStamp())
                .append("completed", reservation.completed()), 4096);
    }

    static StopReservation read(Document row) {
        if (!row.containsKey(RESERVATION)) return null;
        if (!(row.get(RESERVATION) instanceof Document value) || !value.keySet().equals(RESERVATION_FIELDS)
                || !Integer.valueOf(1).equals(value.get("formatVersion"))
                || !(value.get("scope") instanceof Document scope)
                || value.get("execution") != null && !(value.get("execution") instanceof Document)
                || !(value.get("completed") instanceof Boolean completed)
                || value.get("jobId") != null && !(value.get("jobId") instanceof Long)
                || value.get("rebuildStamp") != null && !(value.get("rebuildStamp") instanceof Long stamp && stamp >= 0)
                || size(RESERVATION, value) > 4096) throw unreadable(row, RESERVATION);
        var permit = readPermit(value);
        long checkpointEpoch = permit.checkpointEpoch() + (completed ? 1 : 0);
        if (!Long.valueOf(checkpointEpoch).equals(row.get("epoch"))) throw unreadable(row, RESERVATION);
        try {
            var physical = MongoPipelinePreparationFacts.scope(scope);
            if (!subjectBelongsTo(physical, MongoPipelinePreparationFacts.scope(row.get("scope", Document.class))))
                throw unreadable(row, RESERVATION);
            var execution = value.get("execution", Document.class);
            var subject = new StopReservation.Subject(value.getLong("jobId"), physical,
                    execution == null ? null : WorkloadClaimDocuments.readPipeline(execution));
            return new StopReservation(permit, subject, value.getLong("rebuildStamp"), completed);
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
