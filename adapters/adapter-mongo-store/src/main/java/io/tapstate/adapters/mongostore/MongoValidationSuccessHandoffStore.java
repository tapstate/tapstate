package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.spi.store.CacheBusinessScope;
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
    private static final String COMPLETED = "COMPLETED";

    record Entry(Start original, CacheBusinessScope scope, Instant completedAt) {
        String key() { return MongoValidationSuccessHandoffStore.key(original); }
    }

    record Progress(int deliveryBatches,int nextDelivery,int recoveryTargets,int nextRecovery) {
        int recoveryBatches(){return (recoveryTargets+MAX_BATCH_TARGETS-1)/MAX_BATCH_TARGETS;}
        boolean complete(){return nextDelivery==deliveryBatches&&nextRecovery==recoveryTargets;}
    }

    Document completedRow(ClientSession session,Start original,Instant completedAt){
        if(!enabled(session))return null;
        var row=rows.find(session,new Document("_id",key(original)).append("phase",COMPLETED)).first();
        if(row!=null){
            var entry=entry(row);
            if(!original.equals(entry.original())||!completedAt.equals(entry.completedAt()))throw MongoValidationSchema.refused();
        }
        return row;
    }

    Progress progress(Document row){
        if(row==null||!row.containsKey("deliveryBatches"))return null;
        var progress=new Progress(row.getInteger("deliveryBatches"),row.getInteger("nextDelivery"),
                row.getInteger("recoveryTargets"),row.getInteger("nextRecovery"));
        if(progress.deliveryBatches()<0||progress.recoveryTargets()<0||progress.deliveryBatches()+progress.recoveryBatches()>BATCH_SLOTS
                ||progress.nextDelivery()<0||progress.nextDelivery()>progress.deliveryBatches()
                ||progress.nextRecovery()<0||progress.nextRecovery()>progress.recoveryTargets())throw MongoValidationSchema.refused();
        return progress;
    }

    void freeze(ClientSession session,Document row,Start original,List<Document> deliveries,List<Document> recovery){
        int batch=0;
        for(var targets:List.of(deliveries,recovery))
            for(int offset=0;offset<targets.size();offset+=MAX_BATCH_TARGETS)
                putBatch(session,original,batch++,targets.subList(offset,Math.min(offset+MAX_BATCH_TARGETS,targets.size())));
        int deliveryBatches=(deliveries.size()+MAX_BATCH_TARGETS-1)/MAX_BATCH_TARGETS;
        var initial=new Document("deliveryBatches",deliveryBatches).append("nextDelivery",0)
                .append("recoveryTargets",recovery.size()).append("nextRecovery",0);
        if(MongoValidationTaskCodec.bsonBytes(new Document(row).append("deliveryBatches",deliveryBatches)
                .append("nextDelivery",0).append("recoveryTargets",recovery.size()).append("nextRecovery",0))>RESERVATION_BYTES)
            throw capacity("validation.successHandoffReservationBytes");
        if(rows.updateOne(session,row,new Document("$set",initial)).getMatchedCount()!=1)throw MongoValidationSchema.refused();
    }

    List<Document> deliveryBatch(ClientSession session,Start original,Progress progress){
        return readBatch(session,original,progress.nextDelivery()).getList("targets",Document.class);
    }

    Document recoveryTarget(ClientSession session,Start original,Progress progress){
        if(progress.nextRecovery()==progress.recoveryTargets())return null;
        var batch=readBatch(session,original,progress.deliveryBatches()+progress.nextRecovery()/MAX_BATCH_TARGETS);
        return batch.getList("targets",Document.class).get(progress.nextRecovery()%MAX_BATCH_TARGETS);
    }

    void advance(ClientSession session,Document row,boolean recovery){
        if(rows.updateOne(session,row,new Document("$inc",new Document(recovery?"nextRecovery":"nextDelivery",1)))
                .getMatchedCount()!=1)throw MongoValidationSchema.refused();
    }

    private Document readBatch(ClientSession session,Start original,int ordinal){
        var row=rows.find(session,new Document("_id",new Document("reservation",key(original)).append("ordinal",ordinal))).first();
        if(row==null||row.getList("targets",Document.class).isEmpty()
                ||MongoValidationTaskCodec.bsonBytes(row)>MAX_BATCH_BYTES)throw MongoValidationSchema.refused();
        return row;
    }

    void release(ClientSession session,Document row,Start original,Progress progress){
        if(!progress.complete())throw MongoValidationSchema.refused();
        int batches=progress.deliveryBatches()+progress.recoveryBatches();
        long bytes=0;
        for(int index=0;index<batches;index++){
            var batch=readBatch(session,original,index);
            bytes+=MongoValidationTaskCodec.bsonBytes(batch);
            if(rows.deleteOne(session,id(batch)).getDeletedCount()!=1)throw MongoValidationSchema.refused();
        }
        if(rows.deleteOne(session,row).getDeletedCount()!=1 || rows.updateOne(session,
                new Document("_id",QUOTA).append("clusterId",cluster).append("reservations",new Document("$gt",0))
                        .append("batches",new Document("$gte",batches)).append("batchBytes",new Document("$gte",bytes)),
                new Document("$inc",new Document("reservations",-1).append("batches",-batches).append("batchBytes",-bytes)))
                .getMatchedCount()!=1)throw MongoValidationSchema.refused();
    }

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

    /** Reuses the original CONFIG permission's writable transaction. */
    boolean reserveIfPrepared(ClientSession session, Start original, CacheBusinessScope scope) {
        return reserveIfPrepared(session, original, scope, false);
    }

    boolean reserveIfPrepared(ClientSession session, Start original, CacheBusinessScope scope, boolean required) {
        if (!enabled(session)) {
            if (required) throw MongoValidationSchema.refused();
            return false;
        }
        return reserve(session, original, scope);
    }

    boolean requireReservationIfPrepared(ClientSession session, Start original, CacheBusinessScope scope, Document schema) {
        if (!enabled(schema)) return false;
        var row = rows.find(session, new Document("_id", key(original))).first();
        if (row == null) throw MongoValidationSchema.unreadable("success-handoff-reservation");
        requireOriginal(row, original, scope);
        return true;
    }

    private boolean reserve(ClientSession session, Start original, CacheBusinessScope scope) {
        requireQuota(session);
        if (!cluster.equals(original.task().clusterId()) || !cluster.equals(scope.clusterId())
                || original.run().mode() != ValidationMode.FULL) throw MongoValidationSchema.refused();
        var row = reservation(original, scope);
        var existing = rows.find(session, id(row)).first();
        if (existing != null) {
            requireOriginal(existing, original, scope);
            return false;
        }
        charge(session, new Document("reservations", new Document("$lt", RESERVATION_SLOTS)),
                new Document("reservations", 1), "validation.successHandoffReservations");
        rows.insertOne(session, row);
        return true;
    }

    List<Entry> pending(ClientSession session, String after, int limit) {
        return page(session, RESERVED, after, limit);
    }

    List<Entry> completed(ClientSession session, String after, int limit) {
        return page(session, COMPLETED, after, limit);
    }

    private List<Entry> page(ClientSession session, String phase, String after, int limit) {
        if (limit < 1 || limit > MAX_BATCH_TARGETS) throw new IllegalArgumentException("handoff page size");
        if (!enabled(session)) return List.of();
        requireQuota(session);
        var filter = new Document("phase", phase);
        if (after != null) filter.append("_id", new Document("$gt", after));
        var result = new ArrayList<Entry>();
        for (var row : rows.find(session, filter).sort(new Document("_id", 1)).hintString(SCAN_INDEX).limit(limit))
            result.add(entry(row));
        return List.copyOf(result);
    }

    boolean confirmsCompletion(ClientSession session, Start original, Instant completedAt) {
        if (!enabled(session)) return false;
        var row=rows.find(session,new Document("_id",key(original)).append("phase",COMPLETED)).first();
        if(row==null)return false;
        var retained=entry(row);
        return original.equals(retained.original()) && completedAt.equals(retained.completedAt());
    }

    boolean awaitingTerminal(ClientSession session, Start original) {
        var row = rows.find(session, new Document("_id", key(original))).first();
        if (row == null) return false;
        var entry = entry(row);
        if (!original.equals(entry.original())) throw MongoValidationSchema.refused();
        return entry.completedAt() == null;
    }

    /** Receives a proven CACHE result after the original CACHE transaction has committed. */
    boolean settle(ClientSession session, Start original, CacheBusinessScope scope,
            MongoValidationControlStore.HandoffEvidence evidence) {
        var prepared = enabled(session);
        var row = prepared ? rows.find(session, new Document("_id", key(original))).first() : null;
        if (row == null) {
            if (evidence.required() && evidence.terminal() == ValidationRunState.COMPLETED)
                throw MongoValidationSchema.unreadable("success-handoff-reservation");
            return false;
        }
        var current = requireOriginal(row, original, scope);
        if (evidence.terminal() == ValidationRunState.COMPLETED) {
            var endedAt = evidence.endedAt();
            if (endedAt == null) throw MongoValidationSchema.refused();
            if (current.completedAt() != null) {
                if (!endedAt.equals(current.completedAt())) throw MongoValidationSchema.refused();
                return false;
            }
            var completion = new Document("phase", COMPLETED).append("completedAt", time(endedAt));
            if (rows.updateOne(session, row, new Document("$set", completion)).getMatchedCount() != 1)
                throw MongoValidationSchema.refused();
            return true;
        }
        if (current.completedAt() != null) {
            if (evidence.terminal() != null) throw MongoValidationSchema.refused();
            return false;
        }
        if (evidence.terminal() == null && !evidence.fencedWithoutRun()) return false;
        requireQuota(session);
        if (rows.deleteOne(session, row).getDeletedCount() != 1 || rows.updateOne(session,
                new Document("_id", QUOTA).append("clusterId", cluster).append("reservations", new Document("$gt", 0)),
                new Document("$inc", new Document("reservations", -1))).getMatchedCount() != 1)
            throw MongoValidationSchema.refused();
        return true;
    }

    private Entry requireOriginal(Document row, Start original, CacheBusinessScope scope) {
        var recorded = entry(row);
        if (!original.equals(recorded.original()) || !scope.equals(recorded.scope())) throw MongoValidationSchema.refused();
        return recorded;
    }

    private Entry entry(Document row) {
        var original = MongoValidationAdmissionStore.decodeIdentity(row.get("original", Document.class));
        if (!cluster.equals(original.task().clusterId()) || original.run().mode() != ValidationMode.FULL
                || !key(original).equals(row.get("_id")) || MongoValidationTaskCodec.bsonBytes(row) > RESERVATION_BYTES)
            throw MongoValidationSchema.refused();
        if (!(row.get("bindingVersion") instanceof Long version) || version < 1 || version == Long.MAX_VALUE
                || !(row.get("cacheIncarnation") instanceof String incarnation) || incarnation.isBlank())
            throw MongoValidationSchema.unreadable("success-handoff-scope");
        var scope = new CacheBusinessScope(cluster, version, incarnation);
        if (RESERVED.equals(row.get("phase")) && !row.containsKey("completedAt")) return new Entry(original, scope, null);
        if (COMPLETED.equals(row.get("phase")) && row.get("completedAt") instanceof Document time
                && time.get("seconds") instanceof Long seconds && time.get("nanos") instanceof Integer nanos
                && nanos >= 0 && nanos < 1_000_000_000
                && seconds >= Instant.MIN.getEpochSecond() && seconds <= Instant.MAX.getEpochSecond())
            return new Entry(original, scope, Instant.ofEpochSecond(seconds, nanos));
        throw MongoValidationSchema.refused();
    }

    /** Writes one immutable batch. The caller owns atomic publication of the complete target set. */
    boolean putBatch(ClientSession session, Start original, int ordinal, List<Document> targets) {
        requireReady(session);
        var reservation = rows.find(session, new Document("_id", key(original))).first();
        if (reservation == null || !cluster.equals(original.task().clusterId())
                || !MongoValidationAdmissionStore.identity(original).equals(reservation.get("original"))
                || entry(reservation).completedAt() == null)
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

    static Document reservation(Start original, CacheBusinessScope scope) {
        var row = new Document("_id", key(original)).append("phase", RESERVED)
                .append("original", MongoValidationAdmissionStore.identity(original))
                .append("bindingVersion", scope.bindingVersion()).append("cacheIncarnation", scope.cacheIncarnation());
        // Budget the eventual original completion fact with the largest encoded timestamp.
        var completed = new Document(row).append("phase", COMPLETED).append("completedAt", time(Instant.MAX));
        if (MongoValidationTaskCodec.bsonBytes(completed) > RESERVATION_BYTES)
            throw capacity("validation.successHandoffReservationBytes");
        return row;
    }

    private static Document time(Instant instant) {
        return new Document("seconds", instant.getEpochSecond()).append("nanos", instant.getNano());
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

    boolean enabled(ClientSession session) {
        if (!session.hasActiveTransaction()) throw new IllegalStateException("handoff storage needs the original CONFIG transaction");
        var schema = SystemCollections.SCHEMA_MIGRATIONS.on(database)
                .find(session, new Document("_id", "config")).first();
        return enabled(schema);
    }

    private boolean enabled(Document schema) {
        if (!MongoValidationSchema.configurationDeclaresValidation(schema)) return false;
        var validation = MongoValidationSchema.readyConfiguration(schema);
        if (!cluster.equals(MongoValidationSchema.scope(validation).clusterId())) throw MongoValidationSchema.refused();
        return MongoValidationSuccessHandoffPreparation.ready(validation);
    }

    private void requireReady(ClientSession session) {
        if (!enabled(session)) throw MongoValidationSchema.refused();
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
