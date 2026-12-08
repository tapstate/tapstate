package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoException;
import com.mongodb.MongoWriteException;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoClient;
import com.mongodb.client.ClientSession;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CasOutcome;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StateStore;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The MongoDB pipeline-state store: one checkpoint document per pipeline, whose transitions land only
 * through an epoch-fencing compare-and-swap. The atomic conditional update on the stored epoch is the
 * fence — it is what makes two owners that both believe they hold the pipeline unable to both write.
 *
 * <p>The document is keyed by the pipeline id (as {@code _id}) and carries the state payload
 * ({@code stateJson}), the monotonic fencing epoch ({@code epoch}), and the last-write timestamp
 * ({@code touchMillis}). The epoch alone decides the swap; the state and the timestamp never do, so a
 * lagging clock or a stale state view cannot corrupt the fencing decision.
 *
 * <p>Driver IO failures during read / create / swap are translated into coded io diagnostics, so no
 * driver type escapes the module (rule R3). A create that collides with an existing checkpoint and a
 * swap on an unseeded pipeline are caller ordering errors — surfaced bare (an {@code
 * IllegalStateException}), not laundered into an io code that would hide the defect.
 */
public final class MongoStateStore implements StateStore, StateStore.UnscopedStopAdmissions {

    private static final String STOP_ADMISSION = "unscopedStopAdmission";

    private static final FindOneAndUpdateOptions RETURN_AFTER =
            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER);

    private final MongoCollection<Document> collection;
    private final MongoClient client;
    private final MongoCollection<Document> workloadClaims;

    public MongoStateStore(MongoCollection<Document> collection) {
        this(null, collection, null);
    }

    public MongoStateStore(MongoClient client, MongoCollection<Document> collection,
            MongoCollection<Document> workloadClaims) {
        this.collection = Objects.requireNonNull(collection, "collection");
        this.client = client;
        this.workloadClaims = workloadClaims;
    }

    @Override
    public Optional<CheckpointDoc> read(String pipelineId) {
        return readRow(pipelineId).map(MongoStateStore::toCheckpoint);
    }

    @Override
    public Optional<Reading> readForStopAdmission(String pipelineId) {
        return readRow(pipelineId).map(document -> {
            var checkpoint = toCheckpoint(document);
            return new Reading(checkpoint, firstStopAdmissionEpoch(document, checkpoint));
        });
    }

    private Optional<Document> readRow(String pipelineId) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        return Optional.ofNullable(StoreIo.call(() -> collection.find(new Document("_id", pipelineId)).first()));
    }

    private static Long firstStopAdmissionEpoch(Document document, CheckpointDoc checkpoint) {
        if (!document.containsKey(STOP_ADMISSION)) return null;
        if (!(document.get(STOP_ADMISSION) instanceof Document admission)
                || !(admission.get("firstEpoch") instanceof Long first)
                || !(admission.get("checkpointEpoch") instanceof Long at)
                || first < 0 || first >= at || at > checkpoint.epoch()) {
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", checkpoint.pipelineId(), "field", STOP_ADMISSION), null);
        }
        return at == checkpoint.epoch() ? first : null;
    }

    @Override
    public void create(String pipelineId, String stateJson, Instant touchTime) {
        // Insert-only: insertOne fails on a duplicate _id, so a checkpoint that already exists is never
        // overwritten — overwriting would reset the fencing epoch that compareAndSwap maintains.
        Document document = toDocument(CheckpointDoc.initial(pipelineId, stateJson, touchTime));
        try {
            collection.insertOne(document);
        } catch (MongoException e) {
            throw classifyInsertFailure(e, pipelineId);
        }
    }

    /**
     * Classifies a failed seed insert: a duplicate {@code _id} is a caller ordering error (the pipeline
     * was already seeded), surfaced bare like the unseeded-swap ordering error — not laundered into an
     * io code that would hide it; any other driver failure is a coded io diagnostic.
     */
    static RuntimeException classifyInsertFailure(MongoException e, String pipelineId) {
        if (e instanceof MongoWriteException write && write.getError().getCategory() == ErrorCategory.DUPLICATE_KEY) {
            return new IllegalStateException(
                    "create on an already-seeded pipeline: " + pipelineId + " (create is insert-only)", e);
        }
        return StoreIo.coded(e);
    }

    @Override
    public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson, Instant touchTime) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        Objects.requireNonNull(nextStateJson, "nextStateJson");
        Objects.requireNonNull(touchTime, "touchTime");
        var update = new Document("$set", new Document("stateJson", nextStateJson)
                .append("touchMillis", touchTime.toEpochMilli()))
                .append("$unset", new Document(STOP_ADMISSION, ""))
                .append("$inc", new Document("epoch", 1L));
        return swap(pipelineId, expectedEpoch, update);
    }

    @Override
    public CasOutcome admitStop(Reading original, Instant at) {
        var checkpoint = original.checkpoint();
        long first = original.firstAdmissionEpoch() == null ? checkpoint.epoch() : original.firstAdmissionEpoch();
        var admission = new Document("firstEpoch", first)
                .append("checkpointEpoch", Math.addExact(checkpoint.epoch(), 1));
        var update = new Document("$set", new Document("touchMillis", at.toEpochMilli()).append(STOP_ADMISSION, admission))
                .append("$inc", new Document("epoch", 1L));
        return swap(checkpoint.pipelineId(), checkpoint.epoch(), update);
    }

    private CasOutcome swap(String pipelineId, long expectedEpoch, Document update) {
        Document filter = new Document("_id", pipelineId).append("epoch", expectedEpoch);
        Document applied = StoreIo.call(() -> collection.findOneAndUpdate(filter, update, RETURN_AFTER));
        if (applied != null) {
            return new CasOutcome.Applied(toCheckpoint(applied));
        }
        // No document matched the expected epoch. Read back to tell a fenced writer (a newer epoch
        // superseded it) from an ordering error (the pipeline was never seeded). The fence itself was
        // already decided by the atomic update above; this read only supplies the diagnostic epoch.
        Document current = StoreIo.call(() -> collection.find(new Document("_id", pipelineId)).first());
        if (current == null) {
            throw new IllegalStateException(
                    "compareAndSwap on an unseeded pipeline: " + pipelineId + " (create must seed it first)");
        }
        return new CasOutcome.Fenced(toCheckpoint(current).epoch());
    }

    @Override
    public CasOutcome compareAndSwap(String pipelineId, long expectedEpoch, String nextStateJson,
            Instant touchTime, WorkloadClaimFence fence) {
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(nextStateJson, "nextStateJson");
        Objects.requireNonNull(touchTime, "touchTime");
        if (!pipelineId.equals(fence.key().resourceId()) || fence.key().type() != WorkloadClaimType.PIPELINE_ACTUATION) {
            throw new IllegalArgumentException("a checkpoint transition requires this pipeline's actuation fence");
        }
        if (client == null || workloadClaims == null) {
            throw new IllegalStateException("workload-fenced checkpoints require the store's shared Mongo client");
        }
        return StoreIo.call(() -> {
            try (ClientSession session = client.startSession()) {
                return session.withTransaction(() -> {
                    // Reuse the existing fence-proof counter. A write makes a takeover conflict with
                    // this transaction; a read of the claim alone would only prove an old snapshot.
                    boolean owned = workloadClaims.updateOne(session, WorkloadClaimDocuments.livePipeline(session, workloadClaims, fence),
                            new Document("$inc", new Document("fencedSinkEffects", 1L))).getMatchedCount() == 1;
                    if (owned) {
                        Document applied = collection.findOneAndUpdate(session,
                                new Document("_id", pipelineId).append("epoch", expectedEpoch),
                                new Document("$set", new Document("stateJson", nextStateJson)
                                        .append("touchMillis", touchTime.toEpochMilli()))
                                        .append("$inc", new Document("epoch", 1L)), RETURN_AFTER);
                        if (applied != null) {
                            return new CasOutcome.Applied(toCheckpoint(applied));
                        }
                    }
                    Document current = collection.find(session, new Document("_id", pipelineId)).first();
                    if (current == null) {
                        throw new IllegalStateException("compareAndSwap on an unseeded pipeline: " + pipelineId);
                    }
                    return new CasOutcome.Fenced(toCheckpoint(current).epoch());
                });
            }
        });
    }

    @Override
    public void delete(String pipelineId) {
        Objects.requireNonNull(pipelineId, "pipelineId");
        // Unconditional by design: the fencing epoch guards transitions of a live pipeline, and this is
        // reached only once the pipeline no longer exists, so there is no epoch left to hold. deleteOne on
        // a missing _id removes nothing and reports so without failing, which is the no-op an unseeded
        // pipeline is meant to be.
        StoreIo.run(() -> collection.deleteOne(new Document("_id", pipelineId)));
    }

    /** Maps a checkpoint to its stored document: the pipeline id as {@code _id}, the rest as fields. */
    static Document toDocument(CheckpointDoc checkpoint) {
        return new Document("_id", checkpoint.pipelineId())
                .append("stateJson", checkpoint.stateJson())
                .append("epoch", checkpoint.epoch())
                .append("touchMillis", checkpoint.touchTime().toEpochMilli());
    }

    /** Reconstructs a checkpoint from its stored document. */
    static CheckpointDoc toCheckpoint(Document document) {
        String id = document.getString("_id");
        String stateJson = document.getString("stateJson");
        Long epoch = document.getLong("epoch");
        Long touchMillis = document.getLong("touchMillis");
        if (stateJson == null || epoch == null || touchMillis == null) {
            // A stored checkpoint missing a field this version requires is store corruption, surfaced
            // as a coded io diagnostic rather than a bare unboxing crash while reconstructing.
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", String.valueOf(id),
                            "field", stateJson == null ? "stateJson" : epoch == null ? "epoch" : "touchMillis"), null);
        }
        return new CheckpointDoc(id, stateJson, epoch, Instant.ofEpochMilli(touchMillis), leaseRecovery(document));
    }

    static CheckpointDoc.LeaseRecovery leaseRecovery(Document document) {
        if (document.get("leaseRecovery") == null) return null;
        try {
            var raw = document.get("leaseRecovery", Document.class);
            return new CheckpointDoc.LeaseRecovery(raw.getLong("intentRevision"), raw.getLong("failedExecution"),
                    raw.getInteger("attempts"), Instant.ofEpochMilli(raw.getLong("retryAfter")));
        } catch (NullPointerException | ClassCastException | IllegalArgumentException invalid) {
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", String.valueOf(document.get("_id")), "field", "leaseRecovery"), null);
        }
    }
}
