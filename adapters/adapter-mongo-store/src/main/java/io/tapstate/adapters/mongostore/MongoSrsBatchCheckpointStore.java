package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsBatchCheckpointStore;
import io.tapstate.spi.store.SrsChainState;
import io.tapstate.spi.store.SrsCaptureCheckpoint;
import io.tapstate.spi.store.SrsRetentionPolicy;
import io.tapstate.spi.store.WorkloadClaimFence;
import org.bson.Document;
import org.bson.types.Binary;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/** The cache index is derived from original capture checkpoints. */
final class MongoSrsBatchCheckpointStore implements SrsBatchCheckpointStore {
    static final String TOKEN_INDEX = "srs_batch_checkpoint_token";
    private static final int MAX_LOOKUP_CANDIDATES = 16;
    private static final int PRUNE_PAGE = 128;
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    private final Runnable requireActive;
    private record PruneCursor(long revision, Document after, Document through) { }
    private final Map<String, PruneCursor> pruneAfter = new java.util.concurrent.ConcurrentHashMap<>();

    MongoSrsBatchCheckpointStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope, Runnable requireActive) {
        this.client = client;
        this.database = database;
        this.scope = scope;
        this.requireActive = requireActive;
    }

    /** The caller has already fenced the chain and validated the final frontier in this transaction. */
    static void publish(MongoDatabase database, ClientSession session, SrsChainState held,
            List<SrsCaptureCheckpoint> batches, Instant committedAt) {
        String chain = held.miningChainId();
        var previous = held.checkpoint();
        for (var batch : batches) {
            var order = batch.position().order();
            if (order.epoch() != held.epoch() || !batch.tables().keySet().equals(held.servingTables()))
                throw unproved(chain);
            if (previous != null && previous.position().order().epoch() == held.epoch()) {
                long next = Math.max(0, previous.position().order().seq()) + 1;
                if (order.seq() != next || !batch.continues(previous, held.servingTables())) throw unproved(chain);
            } else if (order.seq() != io.tapstate.core.event.SourceOrder.SNAPSHOT_SEQ && order.seq() != 1) {
                throw unproved(chain);
            }
            previous = batch;
        }
        var rows = evidenceRows(held, batches, committedAt);
        SystemCollections.SRS_BATCH_CHECKPOINTS.on(database).insertMany(session, rows);
    }

    /** An uncertain commit may be retried with the original revision. Never recreate expired evidence. */
    static void verifyCommitted(MongoDatabase database, ClientSession session, SrsChainState held,
            List<SrsCaptureCheckpoint> batches) {
        var expected = evidenceRows(held, batches, held.checkpointAt());
        var ids = expected.stream().map(row -> row.get("_id")).toList();
        var actual = SystemCollections.SRS_BATCH_CHECKPOINTS.on(database)
                .find(session, new Document("_id", new Document("$in", ids)))
                .sort(new Document("_id", 1)).into(new ArrayList<>());
        if (!actual.equals(expected)) throw unproved(held.miningChainId());
    }

    private static List<Document> evidenceRows(SrsChainState held, List<SrsCaptureCheckpoint> batches, Instant committedAt) {
        String chain = held.miningChainId();
        if (batches.size() > MAX_BATCHES) throw unproved(chain);
        long bytes = 0;
        var rows = new ArrayList<Document>(batches.size());
        for (var batch : batches) {
            bytes += SrsBatchCheckpointStore.evidenceBytes(chain, held.captureId(), batch);
            if (bytes > MAX_EVIDENCE_BYTES) throw unproved(chain);
            rows.add(row(chain, held.captureId(), batch, committedAt));
        }
        return rows;
    }

    @Override public void index(String chain, WorkloadClaimFence fence, List<SrsCaptureCheckpoint> batches,
            SrsCaptureCheckpoint coveredBy, Instant committedAt) {
        if (batches.isEmpty()) return;
        requireActive.run();
        var chains = new MongoSrsChainStore(client, database, scope);
        StoreIo.run(() -> {
            try (var session = client.startSession()) {
                session.withTransaction(() -> {
                    requireActive.run();
                    chains.prove(session, fence);
                    var root = chains.requireRoot(session, chain);
                    chains.requireCapture(root, fence);
                    var held = MongoSrsChainStore.decode(root, scope, new MongoSrsModelContexts(database, scope));
                    if (!fence.equals(WorkloadClaimDocuments.readCapture(root.get("captureFence", Document.class)))
                            || held.checkpoint() == null || !covers(held.checkpoint(), coveredBy)) {
                        throw unproved(chain);
                    }
                    MongoSrsChainStore.requireCaptureRunning(root);
                    var policy = MongoSrsChainStore.readRetentionPolicy(root);
                    var now = Instant.now();
                    var updates = new ArrayList<UpdateOneModel<Document>>();
                    for (var batch : batches) {
                        if (!covers(coveredBy, batch)) throw unproved(chain);
                        if (policy.isPresent() && expired(policy.orElseThrow(), batch.tables().keySet(), committedAt, now)) continue;
                        var row = row(chain, fence.key().resourceId(), batch, committedAt);
                        // Divergent evidence at the same identity cannot overwrite the original receipt.
                        var original = new Document(row);
                        original.remove("committedAt");
                        updates.add(new UpdateOneModel<>(original, new Document("$setOnInsert", row),
                                new UpdateOptions().upsert(true)));
                    }
                    if (!updates.isEmpty()) SystemCollections.SRS_BATCH_CHECKPOINTS.on(database).bulkWrite(session,
                            updates, new BulkWriteOptions().ordered(true));
                    requireActive.run();
                    return null;
                }, TRANSACTION);
            }
        });
    }

    @Override public void prune(String chain, long policyRevision, Instant now, WorkloadClaimFence fence) {
        requireActive.run();
        var chains = new MongoSrsChainStore(client, database, scope);
        var cursor = pruneAfter.get(chain);
        var after = cursor != null && cursor.revision() == policyRevision ? cursor : null;
        var next = StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    requireActive.run();
                    chains.prove(session, fence);
                    var root = chains.reserveRetentionRevision(session, chain, policyRevision, fence);
                    if (root == null) return after;
                    var policy = MongoSrsChainStore.readRetentionPolicy(root).orElseThrow();
                    var collection = SystemCollections.SRS_BATCH_CHECKPOINTS.on(database);
                    var originalRange = new Document("$gte", batchId(chain, 0, Long.MIN_VALUE))
                            .append("$lt", batchId(chain, Long.MAX_VALUE, Long.MAX_VALUE));
                    var last = after == null ? collection.find(session, new Document("_id", originalRange)
                                    .append("captureId", fence.key().resourceId()))
                            .sort(new Document("_id", -1)).limit(1).first() : null;
                    if (after == null && last == null) return null;
                    var through = after == null ? last.get("_id", Document.class) : after.through();
                    var range = new Document("$lte", through);
                    if (after == null) range.append("$gte", batchId(chain, 0, Long.MIN_VALUE));
                    else range.append("$gt", after.after());
                    var page = collection.find(session, new Document("_id", range)
                                    .append("captureId", fence.key().resourceId()))
                            .sort(new Document("_id", 1)).limit(PRUNE_PAGE).into(new ArrayList<>());
                    var remove = new ArrayList<Document>();
                    for (var row : page) {
                        var vector = tableSequences(row, chain);
                        if (!(row.get("committedAt") instanceof Date committed)) throw unproved(chain);
                        if (expired(policy, vector.keySet(), committed.toInstant(), now)) {
                            remove.add(row.get("_id", Document.class));
                        }
                    }
                    if (!remove.isEmpty()) collection.deleteMany(session, new Document("_id", new Document("$in", remove)));
                    requireActive.run();
                    // A finite pass revisits retained rows even while new batches keep arriving.
                    return page.size() == PRUNE_PAGE && !page.getLast().get("_id", Document.class).equals(through)
                            ? new PruneCursor(policyRevision, page.getLast().get("_id", Document.class), through) : null;
                }, TRANSACTION);
            }
        });
        if (next == null) pruneAfter.remove(chain);
        else pruneAfter.put(chain, next);
    }

    private static boolean expired(SrsRetentionPolicy policy, Set<String> tables, Instant committed, Instant now) {
        int maxDays = 0;
        for (String table : tables) {
            var days = policy.daysByTable().get(table);
            if (days == null) return false;
            maxDays = Math.max(maxDays, days);
        }
        return maxDays > 0 && !committed.isAfter(now.minus(maxDays, ChronoUnit.DAYS));
    }

    private static boolean covers(SrsCaptureCheckpoint covering, SrsCaptureCheckpoint batch) {
        var later = covering.position().order();
        var earlier = batch.position().order();
        if (later.epoch() != earlier.epoch() || later.seq() < earlier.seq()) return false;
        if (later.equals(earlier)) return covering.equals(batch);
        for (var entry : batch.tables().entrySet()) {
            var at = covering.tables().get(entry.getKey());
            if (at == null || at.sequence() < entry.getValue().sequence()) return false;
        }
        return true;
    }

    @Override public Optional<Map<String, Long>> exact(String chain, String captureId, String token, Set<String> tables) {
        requireActive.run();
        var result = StoreIo.call(() -> exact(null, chain, captureId, token, tables));
        requireActive.run();
        return result;
    }

    /** Uses the caller's CACHE snapshot when the result will govern a protected position change. */
    Optional<Map<String, Long>> exact(ClientSession session, String chain, String captureId, String token, Set<String> tables) {
        var lookup = new Document("captureId", captureId).append("tokenHash", hash(token));
        var collection = SystemCollections.SRS_BATCH_CHECKPOINTS.on(database);
        var candidates = session == null ? collection.withReadConcern(ReadConcern.MAJORITY).find(lookup)
                : collection.find(session, lookup);
        var rows = candidates.hintString(TOKEN_INDEX).limit(MAX_LOOKUP_CANDIDATES + 1).into(new ArrayList<>());
        if (rows.size() > MAX_LOOKUP_CANDIDATES) return Optional.empty();
        Map<String, Long> match = null;
        for (var row : rows) {
            if (!token.equals(row.get("token")) || !chain.equals(row.get("chain"))) continue;
            var vector = tableSequences(row, chain);
            if (match != null && !match.equals(vector)) return Optional.empty();
            match = vector;
        }
        if (match == null || !match.keySet().containsAll(tables)) return Optional.empty();
        match.keySet().retainAll(tables);
        return Optional.of(Map.copyOf(match));
    }

    private static Map<String, Long> tableSequences(Document row, String chain) {
        var vector = new TreeMap<String, Long>();
        if (!(row.get("tables") instanceof List<?> entries)) throw unproved(chain);
        for (var item : entries) {
            if (!(item instanceof Document entry) || !(entry.get("table") instanceof String table)
                    || !(entry.get("sequence") instanceof Long sequence) || sequence < -1
                    || vector.putIfAbsent(table, sequence) != null) throw unproved(chain);
        }
        return vector;
    }

    private static Document row(String chain, String capture, SrsCaptureCheckpoint checkpoint, Instant committedAt) {
        var order = checkpoint.position().order();
        var token = checkpoint.position().token();
        var id = batchId(chain, order.epoch(), order.seq());
        var tables = new TreeMap<>(checkpoint.tables()).entrySet().stream()
                .map(entry -> new Document("table", entry.getKey()).append("sequence", entry.getValue().sequence()))
                .toList();
        return new Document("_id", id).append("captureId", capture).append("chain", chain).append("tokenHash", hash(token))
                .append("token", token).append("tables", tables).append("committedAt", Date.from(committedAt));
    }

    private static Document batchId(String chain, long epoch, long batch) {
        return new Document("chain", chain).append("epoch", epoch).append("batch", batch);
    }

    private static Binary hash(String token) {
        return new Binary(HexFormat.of().parseHex(CanonicalHash.ofText(token)));
    }

    private static TapstateException unproved(String chain) {
        return new TapstateException(IoError.SRS_CHECKPOINT_UNPROVEN, Map.of("chain", chain), null);
    }
}
