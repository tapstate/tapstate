package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.spi.store.ValidationReportAdmission.Start;
import org.bson.Document;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** CONFIG space for original FULL completions, independent of execution and delivery quotas. */
final class MongoValidationSuccessHandoffStore {
    static final int RESERVATION_SLOTS = 4096;
    static final int RESERVATION_BYTES = 16 * 1024;
    static final int BATCH_SLOTS = 256;
    static final int MAX_BATCH_TARGETS = 100;
    static final int MAX_BATCH_BYTES = 8 * 1024 * 1024;
    static final long BATCH_BUDGET = 128L * 1024 * 1024;
    static final String SCAN_INDEX = "validation_success_handoffs_phase";
    private static final String QUOTA = "quota";
    private static final String RESERVED = "RESERVED";

    private final MongoDatabase database;
    private final MongoCollection<Document> rows;
    private final String cluster;

    MongoValidationSuccessHandoffStore(MongoDatabase database, String cluster) {
        this.database = database;
        this.rows = SystemCollections.VALIDATION_SUCCESS_HANDOFFS.on(database);
        this.cluster = cluster;
    }

    void initialize(ClientSession session) {
        rows.insertOne(session, new Document("_id", QUOTA).append("clusterId", cluster)
                .append("reservations", 0).append("batches", 0).append("batchBytes", 0L));
    }

    /** Must join the caller's original CONFIG admission transaction. */
    boolean reserve(ClientSession session, Start original) {
        requireReady(session);
        if (!cluster.equals(original.task().clusterId()) || original.run().mode() != ValidationMode.FULL)
            throw MongoValidationSchema.refused();
        var row = reservation(original);
        var existing = rows.find(session, id(row)).first();
        if (existing != null) {
            if (!row.get("original").equals(existing.get("original"))) throw MongoValidationSchema.refused();
            return false;
        }
        charge(session, new Document("reservations", new Document("$lt", RESERVATION_SLOTS)),
                new Document("reservations", 1), "validation.successHandoffReservations");
        rows.insertOne(session, row);
        return true;
    }

    /** The retained phase is at most one bounded page in immutable key order. */
    List<Start> pending(ClientSession session, String after, int limit) {
        requireReady(session);
        if (limit < 1 || limit > MAX_BATCH_TARGETS) throw new IllegalArgumentException("handoff page size");
        var filter = new Document("phase", RESERVED);
        if (after != null) filter.append("_id", new Document("$gt", after));
        var result = new ArrayList<Start>();
        for (var row : rows.find(session, filter).sort(new Document("_id", 1)).hintString(SCAN_INDEX).limit(limit)) {
            var original = MongoValidationAdmissionStore.decodeIdentity(row.get("original", Document.class));
            if (!cluster.equals(original.task().clusterId()) || !key(original).equals(row.get("_id")))
                throw MongoValidationSchema.refused();
            result.add(original);
        }
        return List.copyOf(result);
    }

    /** Writes one immutable batch. The caller owns atomic publication of the complete target set. */
    boolean putBatch(ClientSession session, Start original, int ordinal, List<Document> targets) {
        requireReady(session);
        var reservation = rows.find(session, new Document("_id", key(original))).first();
        if (reservation == null || !cluster.equals(original.task().clusterId())
                || !MongoValidationAdmissionStore.identity(original).equals(reservation.get("original")))
            throw MongoValidationSchema.refused();
        var row = batch(original, ordinal, targets);
        var existing = rows.find(session, id(row)).first();
        if (existing != null) {
            if (!row.equals(existing)) throw MongoValidationSchema.refused();
            return false;
        }
        int bytes = MongoValidationTaskCodec.bsonBytes(row);
        charge(session, new Document("batches", new Document("$lt", BATCH_SLOTS))
                        .append("batchBytes", new Document("$lte", BATCH_BUDGET - bytes)),
                new Document("batches", 1).append("batchBytes", (long) bytes), "validation.successHandoffBatches");
        rows.insertOne(session, row);
        return true;
    }

    static String key(Start original) {
        var preimage = MongoValidationAdmissionStore.reportId(original.run())
                .append("taskGeneration", original.task().generation().toString());
        return CanonicalHash.ofText(preimage.toJson());
    }

    static Document reservation(Start original) {
        var row = new Document("_id", key(original)).append("phase", RESERVED)
                .append("original", MongoValidationAdmissionStore.identity(original));
        // Budget the eventual original completion fact with the largest encoded timestamp.
        var completed = new Document(row).append("completedAt", new Document("seconds", Instant.MAX.getEpochSecond())
                .append("nanos", Instant.MAX.getNano()));
        if (MongoValidationTaskCodec.bsonBytes(completed) > RESERVATION_BYTES)
            throw capacity("validation.successHandoffReservationBytes");
        return row;
    }

    static Document batch(Start original, int ordinal, List<Document> targets) {
        if (ordinal < 0 || ordinal >= BATCH_SLOTS || targets.isEmpty() || targets.size() > MAX_BATCH_TARGETS)
            throw capacity("validation.successHandoffBatchTargets");
        long payloadBytes = 0;
        for (var target : targets) {
            int bytes = MongoValidationTaskCodec.bsonBytes(target);
            payloadBytes += bytes;
            if (bytes > io.tapstate.core.alerting.AlertIntent.MAX_BYTES || payloadBytes > MAX_BATCH_BYTES)
                throw capacity("validation.successHandoffBatchBytes");
        }
        var key = new Document("reservation", key(original)).append("ordinal", ordinal);
        var row = new Document("_id", key).append("targets", targets);
        if (MongoValidationTaskCodec.bsonBytes(row) > MAX_BATCH_BYTES)
            throw capacity("validation.successHandoffBatchBytes");
        return row;
    }

    void requireQuota(ClientSession session) {
        var quota = rows.find(session, new Document("_id", QUOTA)).first();
        if (quota == null || !quota.keySet().equals(Set.of("_id", "clusterId", "reservations", "batches", "batchBytes"))
                || !cluster.equals(quota.get("clusterId"))
                || !(quota.get("reservations") instanceof Integer runs) || runs < 0 || runs > RESERVATION_SLOTS
                || !(quota.get("batches") instanceof Integer batches) || batches < 0 || batches > BATCH_SLOTS
                || !(quota.get("batchBytes") instanceof Long bytes) || bytes < 0 || bytes > BATCH_BUDGET)
            throw MongoValidationSchema.refused();
    }

    private void requireReady(ClientSession session) {
        if (!session.hasActiveTransaction()) throw new IllegalStateException("handoff storage needs the original CONFIG transaction");
        var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "config")).first();
        var validation = MongoValidationSchema.readyConfiguration(schema);
        if (!cluster.equals(MongoValidationSchema.scope(validation).clusterId())
                || !validation.containsKey(MongoValidationSuccessHandoffPreparation.FIELD))
            throw MongoValidationSchema.refused();
        requireQuota(session);
    }

    private void charge(ClientSession session, Document bounds, Document increment, String field) {
        bounds.append("_id", QUOTA).append("clusterId", cluster);
        if (rows.updateOne(session, bounds, new Document("$inc", increment)).getMatchedCount() != 1)
            throw capacity(field);
    }

    private static Document id(Document row) { return new Document("_id", row.get("_id")); }

    private static TapstateException capacity(String field) {
        return new TapstateException(ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", field), null);
    }
}
