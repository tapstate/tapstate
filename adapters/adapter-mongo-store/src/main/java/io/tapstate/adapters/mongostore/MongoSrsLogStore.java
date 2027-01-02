package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.DeleteManyModel;
import com.mongodb.client.model.InsertOneModel;
import com.mongodb.client.model.UpdateOneModel;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.WriteModel;
import com.mongodb.client.result.UpdateResult;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Op;
import io.tapstate.core.event.RowDelta;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogBatch;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsLogDetails;
import io.tapstate.spi.store.SrsLogRecord;
import io.tapstate.spi.store.SrsLogExpiry;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.LongSupplier;

import static io.tapstate.adapters.mongostore.MongoSrsLogBounds.LARGEST_SEQUENCE;
import static io.tapstate.adapters.mongostore.MongoSrsLogBounds.LAST_RETIRED_TIME;
import static io.tapstate.adapters.mongostore.MongoSrsLogBounds.MAX_TRIMMED_EVENT_TIME;
import static io.tapstate.adapters.mongostore.MongoSrsLogBounds.TRIMMED_THROUGH;
import static io.tapstate.adapters.mongostore.MongoSrsLogBounds.TRIMMED_TIME_COMPLETE;

/**
 * The MongoDB durable change log: one document per change, keyed by the ring it was written to and the
 * sequence that ring assigned. The key is a compound {@code _id} -- {@code {ring, seq}} -- so a change
 * is looked up by exact key and cannot be written twice at the same position, both on the index Mongo
 * maintains for every collection.
 *
 * <p>BSON compares documents field by field in declaration order, so every change key of one ring forms a
 * contiguous run of the {@code _id} index ordered by sequence. Bounded reads and trimming use that run;
 * this holds only while every key is built with {@code ring} before {@code seq}, so exactly one place
 * builds one. Independent string-keyed bounds documents in the same collection preserve the largest
 * written sequence and retired prefix even when every change is trimmed. They use the existing index
 * and are outside every change-key range.
 *
 * <p>Driver IO failures are translated into coded io diagnostics, so no driver type escapes the module
 * (rule R3). A stored document that cannot be read back into its model is coded
 * {@code io.document-unreadable}.
 *
 * <p>A record carrying a capture fence is appended inside a transaction that first writes to the matching
 * live workload claim, judged by Mongo server time. The claim write and the log write commit together, and a
 * takeover writes that same claim, so the two are ordered: replacing the owner generation makes every later
 * append from the old process fail even if that process is still alive.
 */
public final class MongoSrsLogStore implements SrsLogExpiry {

    private final MongoSrsLease lease;
    private final MongoSrsCdcCapabilities capabilities;
    private record EvidenceReader(WorkloadClaimFence fence, long epoch) {}
    private final java.util.concurrent.ConcurrentMap<io.tapstate.spi.store.WorkloadClaimKey, EvidenceReader> disabledEvidence =
            new java.util.concurrent.ConcurrentHashMap<>();

    private static final class EvidenceWriteRejected extends RuntimeException {
        private final TapstateException original;

        EvidenceWriteRejected(TapstateException original) {
            super(null, null, false, false);
            this.original = original;
        }
    }

    /** Aborts an append whose direct insert found one of the batch's sequences already stored. */
    private static final class StoredEventFound extends RuntimeException {
        StoredEventFound() {
            super(null, null, false, false);
        }
    }
    private final java.util.concurrent.atomic.AtomicReference<ProvenModels> provenModels = new java.util.concurrent.atomic.AtomicReference<>();
    private static final String RING = "ring";
    private static final String SEQ = "seq";
    private static final int TRIM_BATCH_SIZE = 512;
    private static final int EXPIRY_PAGES = 4;
    private static final long EXPIRY_TURN_NANOS = java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(100);
    private static final int DAILY_RETENTION_DAYS = 30;
    private static final long DAILY_COVERAGE = Long.MIN_VALUE;

    private static final TransactionOptions DURABLE_APPEND = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true))
            .build();

    /**
     * What a fenced append writes to its claim to prove it. A counter, so that the write always changes the
     * document: a write that changes nothing is not made at all, and would conflict with nothing.
     */
    private static final Document PROVE_THE_CLAIM = new Document("$inc", new Document("fencedAppends", 1L));

    private final MongoClient client;
    private final MongoCollection<Document> collection;
    private final MongoCollection<Document> workloadClaims;
    private final MongoCollection<Document> boundsCollection;
    private final boolean split;
    private final MongoSrsModelStore models;
    private final MongoCollection<Document> gaps;
    private final MongoCollection<Document> daily;
    private final java.time.Clock clock;

    public MongoSrsLogStore(MongoCollection<Document> collection) {
        this(null, collection, null);
    }

    /** Production constructor enabling an atomic live-claim check around every fenced append. */
    public MongoSrsLogStore(
            MongoClient client,
            MongoCollection<Document> collection,
            MongoCollection<Document> workloadClaims) {
        this(client, collection, collection, workloadClaims, false, null, MongoSrsLease.perTransaction());
    }

    /** Events and bounds are independent resources committed on this exact cache client. */
    public MongoSrsLogStore(MongoClient client, MongoCollection<Document> events,
            MongoCollection<Document> bounds, MongoCollection<Document> workloadClaims) {
        this(Objects.requireNonNull(client, "client"), events, bounds,
                Objects.requireNonNull(workloadClaims, "workloadClaims"), true, null, MongoSrsLease.perTransaction());
    }

    /** The business assembly supplies the same client's fixed actual-model view. */
    public MongoSrsLogStore(MongoClient client, MongoCollection<Document> events,
            MongoCollection<Document> bounds, MongoCollection<Document> workloadClaims, MongoSrsModelStore models) {
        this(client, events, bounds, workloadClaims, models, MongoSrsLease.perTransaction());
    }

    /** As above, with the fenced append's validation proved once per {@code lease} rather than on every transaction. */
    MongoSrsLogStore(MongoClient client, MongoCollection<Document> events, MongoCollection<Document> bounds,
            MongoCollection<Document> workloadClaims, MongoSrsModelStore models, MongoSrsLease lease) {
        this(client, events, bounds, workloadClaims, models, lease, null, java.time.Clock.systemUTC());
    }

    MongoSrsLogStore(MongoClient client, MongoCollection<Document> events, MongoCollection<Document> bounds,
            MongoCollection<Document> workloadClaims, MongoSrsModelStore models, MongoSrsLease lease,
            MongoCollection<Document> daily, java.time.Clock clock) {
        this(Objects.requireNonNull(client, "client"), events, bounds, Objects.requireNonNull(workloadClaims, "workloadClaims"),
                true, Objects.requireNonNull(models, "models"), Objects.requireNonNull(lease, "lease"), daily, clock);
        String database = events.getNamespace().getDatabaseName();
        if (!models.belongsTo(client, database) || !bounds.getNamespace().getDatabaseName().equals(database)
                || !workloadClaims.getNamespace().getDatabaseName().equals(database)
                || (daily != null && !daily.getNamespace().getDatabaseName().equals(database))) {
            throw new IllegalArgumentException("SRS events, bounds, claims and models require one cache client and database");
        }
    }

    private MongoSrsLogStore(MongoClient client, MongoCollection<Document> collection,
            MongoCollection<Document> bounds, MongoCollection<Document> workloadClaims, boolean split, MongoSrsModelStore models,
            MongoSrsLease lease) {
        this(client, collection, bounds, workloadClaims, split, models, lease, null, java.time.Clock.systemUTC());
    }

    private MongoSrsLogStore(MongoClient client, MongoCollection<Document> collection,
            MongoCollection<Document> bounds, MongoCollection<Document> workloadClaims, boolean split, MongoSrsModelStore models,
            MongoSrsLease lease, MongoCollection<Document> daily, java.time.Clock clock) {
        this.client = client;
        this.split = split;
        this.models = models;
        this.lease = lease;
        this.capabilities = models == null ? null : models.cdcCapabilities();
        if (split && collection.getNamespace().equals(bounds.getNamespace())) {
            throw new IllegalArgumentException("SRS events and bounds require independent collections");
        }
        this.boundsCollection = Objects.requireNonNull(bounds, "bounds")
                .withReadConcern(ReadConcern.MAJORITY).withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
        this.collection = Objects.requireNonNull(collection, "collection")
                .withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
        this.workloadClaims = workloadClaims;
        this.daily = daily;
        gaps = daily == null ? null : SystemCollections.SRS_LOG_GAPS.on(
                client.getDatabase(collection.getNamespace().getDatabaseName()));
        this.clock = Objects.requireNonNull(clock, "clock");
        if ((client == null) != (workloadClaims == null)) {
            throw new IllegalArgumentException("client and workloadClaims must be supplied together");
        }
    }

    @Override
    public void store(String ring, long seq, SrsLogRecord record) {
        storeAll(ring, seq, List.of(Objects.requireNonNull(record, "record")));
    }

    @Override
    public void storeAll(String ring, long firstSeq, List<SrsLogRecord> records) {
        Objects.requireNonNull(ring, "ring");
        Objects.requireNonNull(records, "records");
        List<SrsLogRecord> original = List.copyOf(records);
        if (original.isEmpty()) {
            return;
        }
        if (split && firstSeq < 0) throw new IllegalArgumentException("SRS sequence must be non-negative");
        WorkloadClaimFence fence = original.getFirst().captureFence();
        List<WriteModel<Document>> writes = new ArrayList<>(original.size() + 1);
        List<Document> documents = new ArrayList<>(original.size());
        long lastSeq = Math.addExact(firstSeq, original.size() - 1L);
        long seq = firstSeq;
        for (SrsLogRecord record : original) {
            Objects.requireNonNull(record, "record");
            if (!Objects.equals(fence, record.captureFence())) {
                throw new IllegalArgumentException("one SRS log batch must carry one workload claim fence");
            }
            Document key = key(ring, seq++);
            Document document = toDocument(key, record);
            documents.add(document);
            // A literal replacement pipeline preserves replacement semantics while keeping these
            // statements in the same driver UPDATE batch as the monotonic bounds update below.
            writes.add(new UpdateOneModel<>(new Document("_id", key),
                    List.of(new Document("$replaceWith", new Document("$literal", document))),
                    new UpdateOptions().upsert(true)));
        }
        if (split) {
            var reader = new EvidenceReader(fence, original.getFirst().epoch());
            boolean useEvidence = capabilities != null && fence != null && reader.epoch() > 0
                    && !reader.equals(disabledEvidence.get(fence.key()));
            try {
                appendSplitInsertingFirst(ring, firstSeq, lastSeq, original, writes, documents, reader, useEvidence, null);
            } catch (EvidenceWriteRejected stopped) {
                disableEvidence(reader, stopped.original);
                appendSplitInsertingFirst(ring, firstSeq, lastSeq, original, writes, documents, reader, false, stopped);
            }
            return;
        }
        // The high-water mark shares the append's existing bulk write and, for fenced capture, its
        // transaction. It survives deletion of every retained row without allocating a sequence remotely.
        writes.add(appendBounds(ring, lastSeq));
        if (fence == null) {
            StoreIo.run(() -> collection.bulkWrite(writes, new BulkWriteOptions().ordered(true)));
            return;
        }
        fenced(fence, session -> collection.bulkWrite(session, writes, new BulkWriteOptions().ordered(true)));
    }

    private void appendDailyCount(ClientSession session, String ring, long inserted, boolean fresh) {
        long day = utcDay();
        daily.bulkWrite(session, List.of(
                openDailyCoverage(ring, day, fresh),
                new UpdateOneModel<>(dailyKey(ring, day),
                        new Document("$inc", new Document("count", inserted)), new UpdateOptions().upsert(true))));
    }

    @Override public void openDailyCoverage(String ring, WorkloadClaimFence fence) {
        if (daily == null) return;
        if (fence == null || fence.key().type() != WorkloadClaimType.CAPTURE) throw MongoCacheWorkloadClaimStore.claimFenced();
        transaction(fence, session -> {
            models.requireCaptureForTrim(session, ring, fence);
            var observed = splitBounds(session, ring);
            daily.bulkWrite(session, List.of(openDailyCoverage(ring, utcDay(), observed.largestSequence() == -1)));
            return null;
        });
    }

    private static UpdateOneModel<Document> openDailyCoverage(String ring, long day, boolean complete) {
        return new UpdateOneModel<>(dailyKey(ring, DAILY_COVERAGE), new Document("$setOnInsert",
                new Document("firstDay", day).append("firstDayComplete", complete)), new UpdateOptions().upsert(true));
    }

    @Override public Map<java.time.LocalDate, Long> dailyCounts(String ring, java.time.LocalDate start, java.time.LocalDate end) {
        long first = start.toEpochDay();
        long last = end.toEpochDay();
        if (last < first || last - first >= DAILY_RETENTION_DAYS) throw new IllegalArgumentException("invalid UTC SRS count range");
        if (daily == null) return Map.of();
        long today = utcDay();
        long oldest = Math.max(first, today - DAILY_RETENTION_DAYS + 1);
        long newest = Math.min(last, today);
        if (oldest > newest) return Map.of();
        return transaction(null, session -> {
            if (models != null) models.checkRing(session, ring, null);
            var query = new Document("$or", List.of(dailyKey(ring, DAILY_COVERAGE), dailyRange(ring, oldest, newest)));
            var counts = new java.util.TreeMap<java.time.LocalDate, Long>();
            Long firstDay = null;
            boolean firstDayComplete = false;
            for (var row : daily.find(session, query)) {
                var id = row.get("_id", Document.class);
                long at = id.getLong("day");
                if (at == DAILY_COVERAGE) {
                    firstDay = row.getLong("firstDay");
                    firstDayComplete = Boolean.TRUE.equals(row.getBoolean("firstDayComplete"));
                }
                else counts.put(java.time.LocalDate.ofEpochDay(at), row.getLong("count"));
            }
            if (firstDay == null) return Map.of();
            long firstCompleteDay = firstDayComplete ? firstDay : firstDay + 1;
            counts.headMap(java.time.LocalDate.ofEpochDay(firstCompleteDay)).clear();
            for (long day = Math.max(oldest, firstCompleteDay); day <= newest; day++) {
                counts.putIfAbsent(java.time.LocalDate.ofEpochDay(day), 0L);
            }
            return java.util.Collections.unmodifiableMap(counts);
        });
    }

    @Override public Optional<SrsLogDetails> details(String ring, int days) {
        if (days != 7 && days != 14 && days != 30) throw new IllegalArgumentException("unsupported SRS day range");
        if (models == null) return Optional.empty();
        var endpoints = transaction(null, session -> {
            var boundary = splitBounds(session, ring);
            long first = boundary.trimmedThrough() + 1;
            long last = boundary.largestSequence();
            if (first > last) return new Endpoints(null, last < 0 ? null : last, null, null);
            var filter = new Document("_id", new Document("$in", List.of(key(ring, first), key(ring, last))));
            Long firstTime = null;
            Long lastTime = null;
            boolean firstPresent = false;
            for (var row : collection.find(session, filter).projection(new Document("ts", 1))) {
                long sequence = splitSequence(row);
                Long time = row.get("ts") instanceof Long value && value > 0 ? value : null;
                if (sequence == first) {
                    firstTime = time;
                    firstPresent = true;
                }
                if (sequence == last) lastTime = time;
            }
            return new Endpoints(firstPresent ? first : null, last, firstTime, lastTime);
        });
        String name = collection.getNamespace().getCollectionName();
        var statistics = StoreIo.call(() -> {
            try {
                return client.getDatabase(collection.getNamespace().getDatabaseName()).runCommand(new Document("collStats", name));
            } catch (com.mongodb.MongoCommandException unavailable) {
                return new Document();
            }
        });
        var today = java.time.LocalDate.ofEpochDay(utcDay());
        return Optional.of(new SrsLogDetails(name, nonnegative(statistics.get("count")), nonnegative(statistics.get("size")),
                endpoints.first(), endpoints.last(), endpoints.firstTime(), endpoints.lastTime(), endpoints.lastTime(),
                dailyCounts(ring, today.minusDays(days - 1L), today)));
    }

    private static Long nonnegative(Object value) {
        return value instanceof Number number && number.longValue() >= 0 ? number.longValue() : null;
    }

    @Override public Map<String, Long> lastDurableTimes(java.util.Set<String> rings) {
        if (rings.isEmpty()) return Map.of();
        return transaction(null, session -> {
            var bounds = inspectRetainedBounds(session, client.getDatabase(collection.getNamespace().getDatabaseName()), rings).byRing();
            var keys = bounds.entrySet().stream().filter(entry -> entry.getValue().largestSequence() > entry.getValue().trimmedThrough())
                    .map(entry -> key(entry.getKey(), entry.getValue().largestSequence())).toList();
            if (keys.isEmpty()) return Map.of();
            var zerosExcluded = new java.util.HashMap<String, Long>();
            for (var row : collection.find(session, new Document("_id", new Document("$in", keys))).projection(new Document("ts", 1))) {
                if (row.get("ts") instanceof Long time && time > 0)
                    zerosExcluded.put(row.get("_id", Document.class).getString("ring"), time);
            }
            return Map.copyOf(zerosExcluded);
        });
    }

    private record Endpoints(Long first, Long last, Long firstTime, Long lastTime) {}

    @Override public void pruneDailyCounts(String ring, WorkloadClaimFence fence) {
        if (daily == null) return;
        if (fence == null || fence.key().type() != WorkloadClaimType.CAPTURE) throw MongoCacheWorkloadClaimStore.claimFenced();
        transaction(fence, session -> {
            models.requireCaptureForTrim(session, ring, fence);
            pruneDaily(session, ring);
            return null;
        });
    }

    private void pruneDaily(ClientSession session, String ring) {
        if (daily != null) daily.deleteMany(session, dailyRange(ring, DAILY_COVERAGE + 1, utcDay() - DAILY_RETENTION_DAYS));
    }

    private long utcDay() { return java.time.LocalDate.ofInstant(clock.instant(), java.time.ZoneOffset.UTC).toEpochDay(); }

    private static Document dailyId(String ring, long day) { return new Document("ring", ring).append("day", day); }

    private static Document dailyKey(String ring, long day) { return new Document("_id", dailyId(ring, day)); }

    private static Document dailyRange(String ring, long first, long last) {
        return new Document("_id", new Document("$gte", dailyId(ring, first)).append("$lte", dailyId(ring, last)));
    }

    /**
     * Appends with a direct insert of the batch. When one of its sequences is already stored, that transaction aborts
     * and the whole append runs again in a new one with the literal replacement upserts, which tell new, identical and
     * replaced events apart. A fenced transaction checks capture ownership, and the failure ends the append lease,
     * so the new transaction also proves the structure and models again.
     */
    private void appendSplitInsertingFirst(String ring, long firstSeq, long lastSeq, List<SrsLogRecord> original,
            List<WriteModel<Document>> writes, List<Document> documents, EvidenceReader reader, boolean useEvidence,
            EvidenceWriteRejected firstFailure) {
        try {
            appendSplit(ring, firstSeq, lastSeq, original, writes, documents, reader, useEvidence, firstFailure, true);
        } catch (StoredEventFound stored) {
            appendSplit(ring, firstSeq, lastSeq, original, writes, documents, reader, useEvidence, firstFailure, false);
        }
    }

    private void appendSplit(String ring, long firstSeq, long lastSeq, List<SrsLogRecord> original,
            List<WriteModel<Document>> writes, List<Document> documents, EvidenceReader reader, boolean useEvidence,
            EvidenceWriteRejected firstFailure, boolean insert) {
        WorkloadClaimFence fence = reader.fence();
        boolean localAppend = firstFailure == null && lease.ownsAppend(fence);
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        // The ring, bounds and model checks are the append's proof: run on the first fenced append after its
        // lease ran out, and on any append naming a model the standing lease has not proved; skipped
        // otherwise, where the claim compare-and-set alone fences the write and every event is still held
        // to the model range the proof established for it.
        var named = new java.util.LinkedHashSet<ProvenModel>();
        for (SrsLogRecord record : original) named.add(new ProvenModel(ring, identity(record)));
        if (capabilities != null && fence != null && named.stream().anyMatch(model -> model.identity().epoch() != reader.epoch())) {
            throw new IllegalArgumentException("one fenced SRS log batch must carry one capture epoch");
        }
        ProvenModels[] standing = {null};
        var proven = new java.util.HashMap<ProvenModel, MongoSrsModelStore.EventModelRange>();
        transaction(fence, true, localAppend, false, before -> {
            var known = provenModels.get();
            if (known == null || known.lease() != before || !Objects.equals(known.fence(), fence)) return false;
            standing[0] = known;
            return known.ranges().keySet().containsAll(named);
        }, (session, proving, facts) -> {
            if (proving) {
                splitBounds(session, ring);
                proven.clear();
                if (models != null) for (SrsLogRecord record : original) {
                    proven.computeIfAbsent(new ProvenModel(ring, identity(record)), ignored -> models.requireEvent(session, ring, record, true));
                }
            }
            if (models != null) {
                var ranges = proving ? proven : standing[0].ranges();
                long at = firstSeq;
                for (SrsLogRecord record : original) ranges.get(new ProvenModel(ring, identity(record))).requireAt(at++, ring, record);
            }
            var eventWrites = writeEvents(session, writes, documents, insert);
            boolean allNew = eventWrites.upserted() == original.size();
            if (firstFailure != null && !allNew) throw firstFailure.original;
            appendSplitBounds(session, ring, firstSeq, lastSeq, fence, localAppend);
            if (daily != null && eventWrites.upserted() > 0) {
                appendDailyCount(session, ring, eventWrites.upserted(), firstSeq == 0 && eventWrites.firstUpserted());
            }
            boolean firstAttempt = attempts.getAndIncrement() == 0;
            boolean identical = eventWrites.matched() == original.size() && eventWrites.modified() == 0;
            // Disabling new coverage cannot authorize a replacement to inherit older coverage.
            if (capabilities != null && fence != null && reader.epoch() > 0 && !identical && (useEvidence || !allNew)) {
                try {
                    capabilities.append(session, ring, reader.epoch(), fence, firstSeq, lastSeq, allNew);
                } catch (com.mongodb.MongoException rejected) {
                    if (useEvidence && allNew && firstAttempt && definiteEvidenceRejection(rejected)
                            && MongoStructureFailureScope.confirmPreCommitAbort(session)) {
                        throw new EvidenceWriteRejected(StoreIo.coded(rejected));
                    }
                    throw rejected;
                }
            }
            return null;
        }, (before, published) -> {
            if (published == null || models == null) return;
            // The ranges proved under the lease that still stood carry over: an owner's change would have
            // ended that lease, and a lease that ran out starts from only what this proof read.
            var ranges = new java.util.HashMap<ProvenModel, MongoSrsModelStore.EventModelRange>();
            if (standing[0] != null && standing[0].lease() == before) ranges.putAll(standing[0].ranges());
            ranges.putAll(proven);
            provenModels.set(new ProvenModels(fence, published, Map.copyOf(ranges)));
        });
    }

    /** What writing a batch of events did: how many it created, whether the first one, and how many it replaced. */
    private record EventWrites(int upserted, boolean firstUpserted, int matched, int modified) {}

    /**
     * Writes the batch's events in the append transaction. An insert writes every event as new, which is cheaper per
     * event on the server; a duplicate key means one is already stored and aborts the transaction, so the append is
     * redone with the upserts. A concurrent writer of the same sequences makes the insert fail with a write conflict,
     * which the transaction retries. The literal replacement upserts tell new, identical and replaced events apart.
     */
    private EventWrites writeEvents(ClientSession session, List<WriteModel<Document>> writes, List<Document> documents,
            boolean insert) {
        if (insert) {
            List<WriteModel<Document>> inserts = new ArrayList<>(documents.size());
            for (Document document : documents) inserts.add(new InsertOneModel<>(document));
            try {
                // An ordered, acknowledged bulk write in a transaction inserts every document or throws.
                collection.bulkWrite(session, inserts, new BulkWriteOptions().ordered(true));
            } catch (MongoBulkWriteException failure) {
                if (failure.getWriteErrors().stream()
                        .anyMatch(error -> ErrorCategory.fromErrorCode(error.getCode()) == ErrorCategory.DUPLICATE_KEY)) {
                    throw new StoredEventFound();
                }
                throw failure;
            }
            return new EventWrites(documents.size(), true, 0, 0);
        }
        var result = collection.bulkWrite(session, writes, new BulkWriteOptions().ordered(true));
        return new EventWrites(result.getUpserts().size(),
                !result.getUpserts().isEmpty() && result.getUpserts().getFirst().getIndex() == 0,
                result.getMatchedCount(), result.getModifiedCount());
    }

    private static boolean definiteEvidenceRejection(com.mongodb.MongoException failure) {
        if (failure.hasErrorLabel(com.mongodb.MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)
                || failure.hasErrorLabel(com.mongodb.MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)) return false;
        int code;
        if (failure instanceof com.mongodb.MongoWriteException write) code = write.getError().getCode();
        else if (failure instanceof com.mongodb.MongoCommandException command) code = command.getErrorCode();
        else return false;
        // Only direct endpoint rejections are eligible, never transport, timeout or write concern errors.
        return code == 13 || code == 26 || code == 121 || code == 10334 || code == 17419;
    }

    @Override
    public void declareCdcCapabilities(String ring, long epoch, WorkloadClaimFence fence,
            Map<Op, io.tapstate.core.event.CdcEventCapability> evidence) {
        if (capabilities == null) return;
        Objects.requireNonNull(fence, "fence");
        if (epoch < 1 || fence.key().type() != WorkloadClaimType.CAPTURE) {
            throw new IllegalArgumentException("CDC capabilities require an assigned capture epoch and fence");
        }
        try {
            transaction(fence, session -> {
                models.requireCapabilityWriter(session, ring, fence, epoch);
                long last = splitBounds(session, ring).largestSequence();
                try {
                    capabilities.declare(session, ring, epoch, fence, last, evidence);
                } catch (com.mongodb.MongoException unavailable) {
                    throw new EvidenceWriteRejected(StoreIo.coded(unavailable));
                }
                return null;
            });
        } catch (EvidenceWriteRejected unavailable) {
            // A reopened reader must not inherit a grant that other ring owners can still use.
            disableEvidence(new EvidenceReader(fence, epoch), unavailable.original);
        }
    }

    private void disableEvidence(EvidenceReader reader, TapstateException original) {
        var fence = reader.fence();
        boolean exclusiveProcess = lease.ownsAppend(fence);
        if (!capabilities.disable(fence, reader.epoch()) && !exclusiveProcess) {
            throw original;
        }
        disabledEvidence.put(fence.key(), reader);
    }

    @Override
    public List<io.tapstate.spi.store.SrsCdcCapabilityRange> cdcCapabilityRanges(String ring, long first, long last) {
        if (capabilities == null) return List.of();
        if (first < 0 || last < first) throw new IllegalArgumentException("invalid CDC capability replay interval");
        var bounds = bounds(ring);
        if (last <= bounds.trimmedThrough() || first > bounds.largestSequence()) return List.of();
        return capabilities.ranges(ring, Math.max(first, bounds.trimmedThrough() + 1), Math.min(last, bounds.largestSequence()));
    }

    @Override
    public Map<Op, io.tapstate.core.event.CdcEventCapability> activeCdcCapabilities(String ring, long epoch) {
        if (capabilities == null || epoch < 1) return Map.of();
        try {
            if (MongoReadBudget.supportsSnapshotReads(client)) {
                try (var session = client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())) {
                    return activeCdcCapabilities(session, ring, epoch);
                }
            }
            try (var session = client.startSession()) {
                return session.withTransaction(() -> activeCdcCapabilities(session, ring, epoch), DURABLE_APPEND);
            }
        } catch (TapstateException | MongoException unavailable) {
            // Tail evidence is optional. The existing replay readiness checks own the control failure.
            return Map.of();
        }
    }

    private Map<Op, io.tapstate.core.event.CdcEventCapability> activeCdcCapabilities(ClientSession session,
            String ring, long epoch) {
        long tail = splitBounds(session, ring).largestSequence();
        var available = capabilities.active(session, ring, epoch, tail);
        if (available.size() != 1) return Map.of();
        var proof = available.getFirst();
        var fence = proof.fence();
        models.requireCapabilityWriter(session, ring, fence, epoch);
        var live = workloadClaims.find(session, WorkloadClaimDocuments.live(fence)).first();
        if (live == null && MongoWorkloadClaimStore.canUseNodeLease(fence)) {
            live = new MongoWorkloadClaimStore(workloadClaims).inStrictSession(session).nodeBackedFilter(fence)
                    .map(filter -> workloadClaims.find(session, filter).first()).orElse(null);
        }
        return live == null ? Map.of() : proof.evidence();
    }

    @Override
    public Optional<SrsLogRecord> load(String ring, long seq) {
        Objects.requireNonNull(ring, "ring");
        if (split) return reading((session, facts) -> {
            splitBounds(session, ring, facts);
            return loadInSession(session, ring, seq, facts);
        });
        Document document = StoreIo.call(() -> collection.find(new Document("_id", key(ring, seq))).first());
        return document == null ? Optional.empty() : Optional.of(toRecord(document));
    }

    @Override
    public long largestSequence(String ring) {
        return bounds(ring).largestSequence();
    }

    @Override public long trimmedThrough(String ring) {
        if (!split) return bounds(ring).trimmedThrough();
        if (models != null) models.checkActive();
        var tail = StoreIo.call(() -> boundsCollection.find(MongoSrsLogBounds.tailKey(ring)).first());
        if (tail == null) throw unreadableSplit("bounds");
        return MongoSrsLogBounds.trimmedThrough(tail);
    }

    @Override
    public SrsLogBounds ringInitializationBounds(String ring) {
        Objects.requireNonNull(ring,"ring");
        if(!split || models==null)return bounds(ring);
        return transaction(null,session -> {
            if(!models.isolatedRingForInitialization(session,ring))return splitBounds(session,ring);
            var stored=MongoSrsLogBounds.read(session,boundsCollection,ring);
            if(stored==null)throw unreadableSplit("bounds");
            return stored;
        });
    }

    @Override
    public SrsLogBounds bounds(String ring) {
        Objects.requireNonNull(ring, "ring");
        if (split) return transaction(null, session -> splitBounds(session, ring));
        Document bounds = StoreIo.call(() -> collection.find(MongoSrsLogBounds.headKey(ring)).first());
        if (bounds != null) {
            try {
                return new SrsLogBounds(bounds.getLong(LARGEST_SEQUENCE), bounds.getLong(TRIMMED_THROUGH));
            } catch (RuntimeException e) {
                throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                        Map.of("id", MongoSrsLogBounds.headId(ring), "field", "bounds"), e);
            }
        }
        // Older logs have no independent bounds record. Their surviving highest sequence is known,
        // while nothing proves a retired prefix or the original generation of those records.
        return new SrsLogBounds(largestRetainedSequence(ring), -1L);
    }

    @Override public Optional<Map<String, SrsLogBounds>> publishedBounds(String chain, java.util.Set<String> rings) {
        if (models == null || rings.size() < 2 || rings.size() > 32) return Optional.empty();
        var selected = java.util.Set.copyOf(rings);
        return transaction(null, session -> publishedBounds(session, chain, selected, null));
    }

    Optional<Map<String, SrsLogBounds>> publishedBounds(ClientSession session, String chain,
            java.util.Set<String> rings, Document heldRoot) {
        if (rings.size() < 2 || rings.size() > 32) return Optional.empty();
        boolean proved = heldRoot == null ? models.provePublishedRings(session, chain, rings)
                : models.provePublishedRings(session, heldRoot, chain, rings);
        if (!proved) return Optional.empty();
        var pairs = new MongoSrsLogBounds.Pairs(rings);
        var keys = pairs.ids();
        for (var found : boundsCollection.aggregate(session, List.of(
                new Document("$match", new Document("_id", new Document("$in", keys))),
                new Document("$limit", keys.size() + 1),
                new Document("$project", new Document("row", "$$ROOT")
                        .append("matches", MongoSrsModelStore.exactMatches(keys, "$_id")))))) {
            var row = found.get("row", Document.class);
            if (!List.of(row.get("_id")).equals(found.get("matches")) || !pairs.add(row)) return Optional.empty();
        }
        // An incomplete pair leaves the ring to the strict per-ring read, as a missing document always did.
        return pairs.complete() ? Optional.of(pairs.bounds()) : Optional.empty();
    }

    private long largestRetainedSequence(String ring) {
        Document last = StoreIo.call(() -> collection.find(ringRange(ring, Long.MAX_VALUE))
                .sort(new Document("_id", -1))
                .limit(1)
                .first());
        if (last == null) {
            return -1L;
        }
        return sequenceOf(last);
    }

    @Override
    public SrsLogBatch readBatch(String ring, long firstSeq, int maxSize) {
        Objects.requireNonNull(ring, "ring");
        if (firstSeq < 0 || maxSize < 1) {
            throw new IllegalArgumentException("an SRS log read requires a non-negative sequence and positive size");
        }
        if (split) return reading((session, facts) -> {
            SrsLogBounds observed = splitBounds(session, ring, facts);
            if (firstSeq > observed.largestSequence()) return new SrsLogBatch(observed, Map.of());
            long last = Math.min(observed.largestSequence(), firstSeq + Math.min(Long.MAX_VALUE - firstSeq, maxSize - 1L));
            Document range = new Document("_id", new Document("$gte", key(ring, firstSeq)).append("$lte", key(ring, last)));
            var rows = collection.find(session, range).sort(new Document("_id", 1)).into(new ArrayList<>());
            Map<Long, SrsLogRecord> records = new LinkedHashMap<>();
            var ranges = new java.util.HashMap<ModelIdentity, MongoSrsModelStore.EventModelRange>();
            for (Document row : rows) {
                SrsLogRecord event = splitRecord(row);
                long at = splitSequence(row);
                if (models != null) {
                    var identity = new ModelIdentity(event.epoch(), event.schemaVer(), event.captureFence());
                    var modelRange = ranges.computeIfAbsent(identity, ignored -> models.requireEvent(session, ring, event, false, facts));
                    modelRange.requireAt(at, ring, event);
                }
                records.put(at, event);
            }
            return new SrsLogBatch(observed, records);
        });
        SrsLogBounds observed = bounds(ring);
        if (firstSeq > observed.largestSequence()) {
            return new SrsLogBatch(observed, Map.of());
        }
        long room = Long.MAX_VALUE - firstSeq;
        long lastSeq = Math.min(observed.largestSequence(), firstSeq + Math.min(room, maxSize - 1L));
        Document range = new Document("_id", new Document("$gte", key(ring, firstSeq))
                .append("$lte", key(ring, lastSeq)));
        List<Document> documents = StoreIo.call(() -> collection.find(range)
                .sort(new Document("_id", 1)).into(new ArrayList<>()));
        Map<Long, SrsLogRecord> records = new LinkedHashMap<>();
        for (Document document : documents) {
            records.put(sequenceOf(document), toRecord(document));
        }
        return new SrsLogBatch(observed, records);
    }

    @Override
    public void trim(String ring, long throughSeq) {
        Objects.requireNonNull(ring, "ring");
        if (split) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        trimLegacy(ring, throughSeq, null);
    }

    @Override
    public void trim(String ring, long throughSeq, WorkloadClaimFence originalCaptureFence) {
        Objects.requireNonNull(ring, "ring");
        if (originalCaptureFence == null || originalCaptureFence.key().type() != WorkloadClaimType.CAPTURE) {
            throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        }
        if (!split) {
            trimLegacy(ring, throughSeq, originalCaptureFence);
            return;
        }
        long limit = throughSeq;
        while (true) {
            long requested = limit;
            TrimPage page = transaction(originalCaptureFence, session -> {
                var identity = models == null ? null : models.requireCaptureForTrim(session, ring, originalCaptureFence);
                var observed = splitBounds(session, ring);
                long cut = Math.min(requested, observed.largestSequence());
                if (cut <= observed.trimmedThrough()) return null;
                if (identity == null) return retirePage(session, ring, observed, cut, null, null, null, "ack");
                cut = models.confirmedTrimCut(session, identity, cut);
                if (cut <= observed.trimmedThrough()) return null;
                // A missing policy can mean publication is still pending for a longer shared window.
                var root = models.retentionRoot(session, identity, ring);
                Integer days = MongoSrsChainStore.readRetentionPolicy(root)
                        .map(policy -> policy.daysByTable().get(identity.table())).orElse(null);
                if (days == null) return null;
                long cutoff = clock.instant().minus(days, java.time.temporal.ChronoUnit.DAYS).toEpochMilli();
                return retirePage(session, ring, observed, cut, cutoff, identity.table(), root, "ack");
            });
            if (page == null) return;
            if (capabilities != null) capabilities.trim(ring, page.through(), originalCaptureFence);
            if (!page.more()) return;
            limit = page.limit();
        }
    }

    @Override public Result trimExpiredTurn(String chain, String ring, String table, long policyRevision, java.time.Instant now,
            WorkloadClaimFence fence) {
        return trimExpiredTurn(chain, ring, table, policyRevision, now, fence, System::nanoTime);
    }

    Result trimExpiredTurn(String chain, String ring, String table, long policyRevision, java.time.Instant now,
            WorkloadClaimFence fence, LongSupplier ticker) {
        if (models == null || fence == null || fence.key().type() != WorkloadClaimType.CAPTURE) {
            throw MongoCacheWorkloadClaimStore.claimFenced();
        }
        // Freeze the first observed high-water mark. Each page rechecks the claim and retention revision.
        long limit = Long.MAX_VALUE;
        boolean trimmedAny = false;
        long started = ticker.getAsLong();
        int pages = 0;
        do {
            long requested = limit;
            TrimPage page = transaction(fence, session ->
                    trimExpiredPage(session, chain, ring, table, policyRevision, now, fence, requested));
            if (page == null) return new Result(trimmedAny, true);
            if (page.trimmed()) {
                trimmedAny = true;
                if (capabilities != null) capabilities.trim(ring, page.through(), fence);
            }
            if (!page.more()) return new Result(trimmedAny, page.appended());
            limit = page.limit();
            // Never interrupt a transaction to meet the deadline. Yield before starting another page.
        } while (++pages < EXPIRY_PAGES && ticker.getAsLong() - started < EXPIRY_TURN_NANOS);
        return new Result(trimmedAny, true);
    }

    private TrimPage trimExpiredPage(ClientSession session, String chain, String ring, String table,
            long policyRevision, java.time.Instant now, WorkloadClaimFence fence, long requested) {
        var root = models.reserveRetentionRevision(session, chain, policyRevision, fence);
        if (root == null) return null;
        var selected = MongoSrsChainStore.readRetentionPolicy(root).orElseThrow();
        Integer days = selected.daysByTable().get(table);
        if (days == null) return null;
        models.requireRetentionRing(root, table, ring);
        var observed = splitBounds(session, ring);
        if (selected.trimOnly() && requested == Long.MAX_VALUE) pruneDaily(session, ring);
        long cut = Math.min(requested, observed.largestSequence());
        if (cut <= observed.trimmedThrough()) {
            return new TrimPage(observed.trimmedThrough(), cut, false, false, observed.largestSequence() > cut);
        }
        long throughTime = now.minus(days, java.time.temporal.ChronoUnit.DAYS).toEpochMilli();
        return retirePage(session, ring, observed, cut, throughTime, table, root, "expiry");
    }

    private record TrimPage(long through, long limit, boolean more, boolean trimmed, boolean appended) {}

    private TrimPage retirePage(ClientSession session, String ring, SrsLogBounds observed, long limit,
            Long expiredAt, String table, Document root, String reason) {
        long first = observed.trimmedThrough() + 1;
        var page = new Retirement(observed);
        var range = new Document("_id", new Document("$gte", key(ring, first)).append("$lte", key(ring, limit)));
        // Charge physical rows, not sequence numbers. A hole spanning millions of keys is one index seek.
        try (var rows = collection.find(session, range).projection(new Document("ts", 1))
                .sort(new Document("_id", 1)).limit(TRIM_BATCH_SIZE).iterator()) {
            while (rows.hasNext()) {
                var row = rows.next();
                long sequence = splitSequence(row);
                var time = row.get("ts") instanceof Long value ? value : null;
                if (sequence != page.through + 1 && !page.cross(session, ring, table, root, sequence, time, reason)) break;
                // Zero denotes a legacy unknown timestamp. Never pass a malformed or fresh event on expiry.
                if (expiredAt != null && (time == null || time < 0 || time > 0 && time > expiredAt)) break;
                page.retire(sequence, time);
            }
        }
        boolean trimmed = page.through > observed.trimmedThrough();
        if (trimmed) {
            page.publish(session, ring);
            collection.deleteMany(session, new Document("_id",
                    new Document("$gte", key(ring, first)).append("$lte", key(ring, page.through))));
        }
        return new TrimPage(page.through, limit, page.through < limit && page.rows == TRIM_BATCH_SIZE,
                trimmed, page.through == limit && observed.largestSequence() > limit);
    }

    private final class Retirement {
        private long through;
        private long maxTime;
        private boolean complete;
        private int rows;
        private Long lastTime;
        private Document chain;
        private long confirmed;
        private String tableName;
        private final List<Document> missing = new ArrayList<>();

        Retirement(SrsLogBounds observed) {
            through = observed.trimmedThrough();
            maxTime = observed.maxTrimmedEventTime();
            complete = observed.trimmedTimeComplete();
        }

        void retire(long sequence, Long time) {
            rows++;
            through = sequence;
            lastTime = knownTime(time);
            if (lastTime == null) complete = false;
            else maxTime = Math.max(maxTime, lastTime);
        }

        boolean cross(ClientSession session, String ring, String table, Document root,
                long next, Long time, String reason) {
            // Standalone split stores have no capture models or management policy. Their
            // caller already supplied an explicit confirmed cut, including a non-zero base.
            if (models == null) {
                complete = false;
                return true;
            }
            if (gaps == null || table == null || through < 0) return false;
            if (chain == null) {
                chain = root;
                tableName = table;
                var checkpoint = chain.get("checkpoint", Document.class);
                if (checkpoint == null) return false;
                var frontier = MongoSrsChainStore.checkpointFrom(checkpoint).tables().get(table);
                if (frontier == null || !frontier.model().miningChainId().equals(chain.getString("_id"))) return false;
                confirmed = frontier.sequence();
            }
            if (confirmed < next) return false;
            if (rows == 0) {
                lastTime = boundsCollection.find(session, MongoSrsLogBounds.tailKey(ring)).first().getLong(LAST_RETIRED_TIME);
            }
            missing.add(new Document("_id", key(ring, through + 1)).append("last", next - 1)
                    .append("beforeTime", lastTime).append("afterTime", knownTime(time))
                    .append("recordedAt", clock.millis()).append("reason", reason));
            through = next - 1;
            complete = false;
            lastTime = null;
            return true;
        }

        void publish(ClientSession session, String ring) {
            var values = new Document(TRIMMED_THROUGH, through).append(MAX_TRIMMED_EVENT_TIME, maxTime)
                    .append(TRIMMED_TIME_COMPLETE, complete).append(LAST_RETIRED_TIME, lastTime);
            // Without its tail the ring would lose these events without advancing its retired prefix.
            if (boundsCollection.updateOne(session, MongoSrsLogBounds.tailKey(ring), new Document("$set", values))
                    .getMatchedCount() != 1) throw unreadableSplit("bounds");
            if (!missing.isEmpty()) {
                var expires = new java.util.Date(clock.millis() + GAP_HISTORY_MILLIS);
                missing.forEach(row -> row.put("retireAt", expires));
                gaps.insertMany(session, missing);
                recordNotice(session, ring, chain.getString("_id"), tableName, missing);
            }
        }
    }

    private static Long knownTime(Long time) { return time != null && time > 0 ? time : null; }

    @Override public List<Gap> gaps(String ring, Long before, int limit) {
        if (limit < 1 || limit > 513) throw new IllegalArgumentException("invalid gap page size");
        if (gaps == null || before != null && before <= 0) return List.of();
        return transaction(null, session -> {
            splitBounds(session, ring);
            var filter = ringRange(ring, before == null ? Long.MAX_VALUE : before - 1);
            var result = new ArrayList<Gap>();
            for (var doc : gaps.find(session, filter).sort(new Document("_id", -1)).limit(limit)) {
                result.add(new Gap(splitSequence(doc), doc.getLong("last"), doc.getLong("beforeTime"),
                        doc.getLong("afterTime"), doc.getLong("recordedAt"), doc.getString("reason")));
            }
            return List.copyOf(result);
        });
    }

    private static final long GAP_HISTORY_MILLIS = java.time.Duration.ofDays(30).toMillis();
    private static final long GROUP_MILLIS = java.time.Duration.ofMinutes(5).toMillis();

    // A due digest is immutable across retries. While its delivery is pending, coalesce all
    // later intervals into one successor. A missing receiver cannot grow a queue per table.
    private void recordNotice(ClientSession session, String ring, String chain, String table, List<Document> ranges) {
        var key = new Document("_id", new Document("notice", ring));
        var state = gaps.find(session, key).first();
        long now = clock.millis();
        if (state == null) state = new Document(key).append("chain", chain).append("table", table).append("ring", ring);
        state.remove("retireAt");
        if (!state.containsKey("due")) {
            state.put("due", Math.max(now, state.get("nextAllowed", 0L)));
        }
        String slot = state.containsKey("current") && state.getLong("due") <= now ? "following" : "current";
        var summary = state.get(slot, Document.class);
        var first = ranges.getFirst();
        var last = ranges.getLast();
        if (summary == null) {
            summary = new Document("first", splitSequence(first)).append("beforeTime", first.get("beforeTime"))
                    .append("count", 0L).append("intervals", 0L).append("largest", 0L);
            state.put(slot, summary);
        }
        long count = summary.getLong("count");
        long largest = summary.getLong("largest");
        for (var range : ranges) {
            long size = range.getLong("last") - splitSequence(range) + 1;
            count = Math.addExact(count, size);
            largest = Math.max(largest, size);
        }
        summary.put("intervals", summary.getLong("intervals") + ranges.size());
        summary.put("count", count);
        summary.put("largest", largest);
        summary.put("last", last.getLong("last"));
        summary.put("afterTime", last.get("afterTime"));
        gaps.replaceOne(session, key, state,
                new com.mongodb.client.model.ReplaceOptions().upsert(true));
    }

    @Override public List<GapNotice> dueGapNotices(int limit) {
        if (limit < 1 || limit > 64) throw new IllegalArgumentException("invalid notice limit");
        if (gaps == null) return List.of();
        return transaction(null, session -> {
            var result = new ArrayList<GapNotice>();
            for (var row : gaps.find(session, new Document("due", new Document("$lte", clock.millis())))
                    .sort(new Document("due", 1).append("_id", 1)).limit(limit)) {
                var current = row.get("current", Document.class);
                result.add(new GapNotice(row.getString("ring"), row.getString("chain"), row.getString("table"),
                        current.getLong("first"), current.getLong("last"), current.getLong("count"),
                        current.getLong("intervals"), current.getLong("largest"), current.getLong("beforeTime"),
                        current.getLong("afterTime"), row.getLong("due")));
            }
            return List.copyOf(result);
        });
    }

    @Override public void acknowledgeGapNotice(GapNotice notice) {
        transaction(null, session -> {
            var key = new Document("_id", new Document("notice", notice.ring())).append("due", notice.due())
                    .append("current.first", notice.first()).append("current.last", notice.last());
            var state = gaps.find(session, key).first();
            if (state == null) return null;
            long now = clock.millis();
            state.put("nextAllowed", now + GROUP_MILLIS);
            if (state.containsKey("following")) {
                state.put("current", state.remove("following"));
                state.put("due", now + GROUP_MILLIS);
            } else {
                state.remove("current");
                state.remove("due");
                state.put("retireAt", new java.util.Date(now + GAP_HISTORY_MILLIS));
            }
            gaps.replaceOne(session, key, state);
            return null;
        });
    }

    private void trimLegacy(String ring, long throughSeq, WorkloadClaimFence fence) {
        SrsLogBounds observed = bounds(ring);
        long cut = Math.min(throughSeq, observed.largestSequence());
        if (cut < 0) return;
        // Publish the retired prefix before deleting it. A fenced owner commits both with its claim.
        List<WriteModel<Document>> writes = List.of(
                new UpdateOneModel<>(MongoSrsLogBounds.headKey(ring),
                        new Document("$max", new Document(LARGEST_SEQUENCE, observed.largestSequence())
                                .append(TRIMMED_THROUGH, cut)), new UpdateOptions().upsert(true)),
                new DeleteManyModel<>(ringRange(ring, cut)));
        if (fence == null) StoreIo.run(() -> collection.bulkWrite(writes, new BulkWriteOptions().ordered(true)));
        else fenced(fence, session -> collection.bulkWrite(session, writes, new BulkWriteOptions().ordered(true)));
    }

    SrsLogBounds boundsInSession(ClientSession session, String ring) { return splitBounds(session, ring); }
    SrsLogBounds boundsInSession(ClientSession session, String ring, MongoSrsReadFacts facts) { return splitBounds(session, ring, facts); }

    /** Strict retained bounds only; absence is hashed as absence and never converted into an old high-water mark. */
    record RetainedBounds(Map<String,SrsLogBounds> byRing,List<Document> rows) {
        RetainedBounds {byRing=Map.copyOf(byRing);rows=List.copyOf(rows);}
    }
    static RetainedBounds inspectRetainedBounds(ClientSession session,com.mongodb.client.MongoDatabase database,java.util.Set<String> rings) {
        if(rings.isEmpty())return new RetainedBounds(Map.of(),List.of());
        var pairs=new MongoSrsLogBounds.Pairs(rings);
        var rows=SystemCollections.SRS_LOG_BOUNDS.on(database).find(session,new Document("_id",new Document("$in",pairs.ids()))).into(new ArrayList<>());
        for(var row:rows) if(!pairs.add(row))throw unreadableSplit("bounds");
        return new RetainedBounds(pairs.bounds(),rows);
    }

    Optional<SrsLogRecord> loadInSession(ClientSession session, String ring, long sequence, MongoSrsReadFacts facts) {
        var filter = new Document("_id", key(ring, sequence));
        var event = facts == null ? Optional.<Document>empty() : facts.prefetchedEvent(session, collection, filter);
        return event.or(() -> Optional.ofNullable(collection.find(session, filter).first()))
                .map(row -> checkedRecord(session, ring, row, facts));
    }

    private SrsLogBounds splitBounds(ClientSession session, String ring) {
        return splitBounds(session, ring, null);
    }
    private SrsLogBounds splitBounds(ClientSession session, String ring, MongoSrsReadFacts facts) {
        SrsLogBounds stored;
        if (models != null) stored = models.checkRing(session, ring, facts);
        else if (facts == null) stored = MongoSrsLogBounds.read(session, boundsCollection, ring);
        else stored = MongoSrsLogBounds.read(filter -> facts.bounds(session, boundsCollection, filter), ring);
        if (stored == null) {
            if (collection.find(session, ringRange(ring, Long.MAX_VALUE)).limit(1).first() != null) throw unreadableSplit("bounds");
            return new SrsLogBounds(-1L, -1L);
        }
        return stored;
    }

    /** The caller has proved each ring's exact retained model, sole context and current anchor in this session. */
    Map<String, SrsLogBounds> boundsForProvenRings(ClientSession session, java.util.Set<String> rings, MongoSrsReadFacts facts) {
        var pairs = new MongoSrsLogBounds.Pairs(rings);
        try (var rows = boundsCollection.find(session, new Document("_id", new Document("$in", pairs.ids()))).batchSize(64).iterator()) {
            while (rows.hasNext()) {
                if (models != null) models.checkActive();
                var row = rows.next();
                if (!pairs.add(row)) throw unreadableSplit("bounds");
                if (facts != null) facts.seed(SystemCollections.SRS_LOG_BOUNDS, row);
            }
        }
        return pairs.bounds();
    }

    private record ModelIdentity(long epoch, long version, WorkloadClaimFence fence) {}
    private static ModelIdentity identity(SrsLogRecord record) { return new ModelIdentity(record.epoch(), record.schemaVer(), record.captureFence()); }
    /** One model as an append names it: the ring it writes and the epoch, version and fence its events carry. */
    private record ProvenModel(String ring, ModelIdentity identity) {}
    /** The model ranges the append proofs established under one lease; trusted only while that exact lease stands. */
    private record ProvenModels(WorkloadClaimFence fence, MongoSrsLease.Lease lease, Map<ProvenModel, MongoSrsModelStore.EventModelRange> ranges) {}

    private SrsLogRecord checkedRecord(ClientSession session, String ring, Document stored, MongoSrsReadFacts facts) {
        SrsLogRecord event = splitRecord(stored);
        if (models != null) models.requireEvent(session, ring, event, false, facts).requireAt(splitSequence(stored), ring, event);
        return event;
    }

    private static long splitSequence(Document stored) {
        if (!(stored.get("_id") instanceof Document id) || !id.keySet().equals(java.util.Set.of(RING, SEQ))
                || !(id.get(RING) instanceof String) || !(id.get(SEQ) instanceof Long sequence) || sequence < 0) throw unreadableSplit("event");
        return sequence;
    }

    static SrsLogRecord splitRecord(Document stored) {
        splitSequence(stored);
        if (stored.containsKey("captureFence")) {
            if (!(stored.get("captureFence") instanceof Document fence)
                    || !fence.keySet().equals(java.util.Set.of("clusterId", "resourceType", "resourceId", "ownerNodeId", "ownerBootId",
                            "claimGeneration", "executionGeneration", "topologyRevision"))
                    || !(fence.get("claimGeneration") instanceof Long claim) || claim < 1
                    || !(fence.get("executionGeneration") instanceof Long execution) || execution < 0
                    || !(fence.get("topologyRevision") instanceof Long topology) || topology < 0) throw unreadableSplit("event");
        }
        try { return toRecord(stored); }
        catch (RuntimeException invalid) { throw unreadableSplit("event"); }
    }

    private <T> T transaction(WorkloadClaimFence fence, java.util.function.Function<ClientSession, T> action) {
        return transaction(fence, false, false, false, before -> false, (session, proving, facts) -> action.apply(session),
                (before, published) -> {});
    }

    /**
     * A read-only transaction whose checks share one attempt's facts: the business identity, exact chain, context and
     * bounds rows are read once in its snapshot. A retry starts a new snapshot, so it starts with new facts.
     */
    private <T> T reading(BiFunction<ClientSession, MongoSrsReadFacts, T> action) {
        return transaction(null, false, false, true, before -> false, (session, proving, facts) -> action.apply(session, facts),
                (before, published) -> {});
    }

    /** One attempt of a transaction: its session, whether it proves, and the read facts it shares, if any. */
    @FunctionalInterface
    private interface Attempt<T> {
        T run(ClientSession session, boolean proving, MongoSrsReadFacts facts);
    }

    /**
     * One transaction of this store. It proves (structure, identity, the action's own checks, identity again)
     * unless it is a {@code leasable} fenced write under a standing append lease, which carries the claim
     * compare-and-set and its payload alone. A proving leasable write publishes the lease once it has
     * committed; whatever a leasable write throws ends the lease, so the next one proves again. With
     * {@code shareFacts} each attempt gets its own read facts, and the closing identity check reuses the opening one
     * from that attempt's snapshot while still checking that this process is active.
     */
    private <T> T transaction(WorkloadClaimFence fence, boolean leasable, boolean localAppend, boolean shareFacts,
            java.util.function.Predicate<MongoSrsLease.Lease> covers,
            Attempt<T> action,
            java.util.function.BiConsumer<MongoSrsLease.Lease, MongoSrsLease.Lease> proved) {
        return MongoStructureFailureScope.inspectOnFailure(client, () -> {
            boolean leased = leasable && fence != null && models != null && lease.enabled();
            MongoSrsLease.Lease before = leased ? lease.observe() : null;
            long startedNanos = System.nanoTime();
            try {
                return StoreIo.call(() -> {
                    try {
                        if (models != null) models.beforeSession();
                        try (var session = client.startSession()) {
                            long[] claimRemaining = {0L};
                            boolean[] validated = {false};
                            T result = session.withTransaction(() -> {
                                MongoStructureFailureScope.beginCallback();
                                MongoSrsReadFacts facts = shareFacts && models != null ? models.readFacts(session) : null;
                                if (models != null) {
                                    if (leased) models.checkActive();
                                    else models.beforeAttempt(session, facts);
                                }
                                if (localAppend) {
                                    if (!lease.ownsAppend(fence)) throw MongoCacheWorkloadClaimStore.claimFenced();
                                } else if (fence != null) {
                                    if (WorkloadClaimDocuments.proveCapture(session, workloadClaims, fence, PROVE_THE_CLAIM).getMatchedCount() != 1) {
                                        throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
                                    }
                                }
                                // A retry or an intervening model publication must not use an invalidated proof.
                                boolean proving = !leased || !lease.stands(before) || !covers.test(before);
                                validated[0] = proving;
                                if (leased && proving) models.beforeAttempt(session, null);
                                if (leased && proving) claimRemaining[0] = localAppend ? Long.MAX_VALUE
                                        : MongoSrsLease.remainingMillis(workloadClaims, session, fence);
                                T value = action.run(session, proving, facts);
                                if (models != null) {
                                    if (proving) models.checkDomain(session, facts);
                                    else models.checkActive();
                                }
                                return value;
                            }, DURABLE_APPEND);
                            if (leased && validated[0]) proved.accept(before, lease.proved(before, startedNanos, claimRemaining[0]));
                            return result;
                        }
                    } catch (RuntimeException failure) { if (models != null) models.checkActive(); throw failure; }
                });
            } catch (RuntimeException failure) {
                if (leased) lease.drop();
                throw failure;
            }
        });
    }
    private static TapstateException unreadableSplit(String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "srs-log", "field", field), null);
    }

    private static UpdateOneModel<Document> appendBounds(String ring, long lastSeq) {
        return new UpdateOneModel<>(MongoSrsLogBounds.headKey(ring),
                new Document("$max", new Document(LARGEST_SEQUENCE, lastSeq))
                        .append("$setOnInsert", new Document(TRIMMED_THROUGH, -1L)),
                new UpdateOptions().upsert(true));
    }

    /**
     * Advances the head and checks the append against the tail. The tail is only read: trim writes it, so the two
     * never write one document. A snapshot read suffices because ring sequences only increase.
     */
    private void appendSplitBounds(ClientSession session, String ring, long firstSeq, long lastSeq,
            WorkloadClaimFence fence, boolean localAppend) {
        var tail = boundsCollection.find(session, MongoSrsLogBounds.tailKey(ring)).first();
        if (tail != null && MongoSrsLogBounds.trimmedThrough(tail) >= firstSeq) throw MongoCacheWorkloadClaimStore.claimFenced();
        var advance = new Document("$max", new Document(LARGEST_SEQUENCE, lastSeq));
        UpdateResult head;
        if (localAppend) {
            // Even an idempotent retry must write the fence document and conflict with revocation.
            head = boundsCollection.updateOne(session, MongoSrsLogBounds.headKey(ring)
                            .append(MongoSrsAppendFences.FENCE, WorkloadClaimDocuments.stored(fence)),
                    advance.append("$inc", new Document(MongoSrsAppendFences.WRITES, 1L)));
            if (head.getMatchedCount() != 1) throw MongoCacheWorkloadClaimStore.claimFenced();
        } else {
            head = boundsCollection.updateOne(session, MongoSrsLogBounds.headKey(ring), advance, new UpdateOptions().upsert(true));
        }
        boolean created = head.getUpsertedId() != null;
        if (created == (tail != null)) throw unreadableSplit("bounds");
        if (created) boundsCollection.insertOne(session, MongoSrsLogBounds.emptyTail(ring));
    }

    /** The controlled physical chain owns the complete per-table ring prefix, including orphaned rows. */
    static void requireEmptyPhysicalNamespace(ClientSession session,com.mongodb.client.MongoDatabase database,String chain) {
        var rings=java.util.regex.Pattern.compile("^"+java.util.regex.Pattern.quote("srs."+chain+"."));
        if(SystemCollections.SRS_EVENTS.on(database).find(session,new Document("_id.ring",rings)).projection(new Document("_id",1)).first()!=null
                || SystemCollections.SRS_LOG_BOUNDS.on(database).find(session,MongoSrsLogBounds.prefixFilter("srs."+chain+"."))
                        .projection(new Document("_id",1)).first()!=null)
            throw unreadableSplit("replacement-namespace");
    }

    private static long sequenceOf(Document document) {
        Object id = document.get("_id");
        if (!(id instanceof Document key) || !(key.get(SEQ) instanceof Number seq)) {
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", String.valueOf(id), "field", "_id.seq"), null);
        }
        return seq.longValue();
    }

    /**
     * The key of one change. Field order is load-bearing: {@code ring} first is what makes one ring a
     * contiguous run of the {@code _id} index, and {@code seq} second is what orders that run.
     */
    static Document key(String ring, long seq) {
        return new Document(RING, ring).append(SEQ, seq);
    }

    /**
     * The keys of one ring up to and including {@code throughSeq}, as a bounded range over {@code _id}.
     * The lower bound carries the smallest sequence rather than being open, so the range cannot reach
     * into the ring that sorts before this one.
     */
    static Document ringRange(String ring, long throughSeq) {
        return new Document("_id", new Document("$gte", key(ring, Long.MIN_VALUE))
                .append("$lte", key(ring, throughSeq)));
    }

    private static Document toDocument(Document key, SrsLogRecord record) {
        Document document = new Document("_id", key)
                .append("op", record.op().symbol())
                .append("ts", record.ts())
                .append("schemaVer", record.schemaVer());
        if (record.epoch() > 0) {
            document.append("epoch", record.epoch());
        }
        if (record.captureFence() != null) {
            document.append("captureFence", WorkloadClaimDocuments.stored(record.captureFence()));
        }
        // The nullable fields are written only when present, never as explicit nulls -- the same shape the
        // meta store uses, so a reader tells "no position" from "a position that is the empty string".
        if (record.srcToken() != null) {
            document.append("srcToken", record.srcToken());
        }
        if (record.before() != null) {
            document.append("before", RowImages.toDocument(record.before()));
        }
        if (record.after() != null) {
            document.append("after", RowImages.toDocument(record.after()));
        }
        if (record.rowDelta() != null) {
            var delta = record.rowDelta();
            var evidence = new Document("key", delta.stableKey())
                    .append("set", delta.assignments()).append("unset", delta.removals());
            if (delta.completeImages()) evidence.append("completeImages", true);
            document.append("rowDelta", evidence);
        }
        return document;
    }

    private static SrsLogRecord toRecord(Document document) {
        try {
            return new SrsLogRecord(
                    document.getString("srcToken"),
                    Op.fromSymbol(document.getString("op")),
                    document.getLong("ts"),
                    rowImage(document, "before"),
                    rowImage(document, "after"),
                    document.getLong("schemaVer"),
                    readFence(document.get("captureFence", Document.class)),
                    document.containsKey("epoch") ? document.getLong("epoch") : 0L,
                    readRowDelta(document.get("rowDelta", Document.class)));
        } catch (RuntimeException e) {
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE,
                    Map.of("id", String.valueOf(document.get("_id")), "field", "record"), e);
        }
    }

    private static RowDelta readRowDelta(Document document) {
        return document == null ? null : new RowDelta(document.getString("key"),
                document.getList("set", String.class), document.getList("unset", String.class),
                document.getBoolean("completeImages", false));
    }

    private static Map<String, Object> rowImage(Document document, String field) {
        Document image = document.get(field, Document.class);
        return image == null ? null : RowImages.toRow(image);
    }

    /**
     * Commits {@code write} only together with proof that the claim {@code fence} names is still that owner's
     * and still leased -- and the proof is a write to the claim, not a read of it.
     *
     * <p>Under snapshot isolation a read conflicts with no write. An owner that read its claim live just
     * before the lease ran out went on to commit its append after a new owner had taken the claim over: the
     * takeover wrote the claim, the append only read it, and nothing set the two against each other. Writing
     * the claim puts both on one document, so they are ordered. An append that comes after the takeover finds
     * the claim is no longer its own and is refused; one that comes first commits before the takeover can.
     *
     * <p>Run as a transaction the driver retries. The owner's own renewals write the same document, and one
     * landing inside an append makes the append's write conflict; the retry proves the claim again, so the
     * append lands if the claim is still this owner's and is refused if it is not.
     */
    private void fenced(WorkloadClaimFence fence, java.util.function.Consumer<ClientSession> write) {
        if (client == null || workloadClaims == null) {
            throw new IllegalStateException("a fenced SRS log write requires the workload-claim collection");
        }
        StoreIo.run(() -> {
            try (ClientSession session = client.startSession()) {
                session.withTransaction(() -> {
                    UpdateResult proved = WorkloadClaimDocuments.proveCapture(session, workloadClaims, fence, PROVE_THE_CLAIM);
                    if (proved.getMatchedCount() != 1) {
                        throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
                    }
                    write.accept(session);
                    return null;
                }, DURABLE_APPEND);
            }
        });
    }

    private static WorkloadClaimFence readFence(Document fence) {
        if (fence == null) {
            return null;
        }
        return new WorkloadClaimFence(
                new WorkloadClaimKey(
                        fence.getString("clusterId"),
                        WorkloadClaimType.valueOf(fence.getString("resourceType")),
                        fence.getString("resourceId")),
                new WorkloadOwner(fence.getString("ownerNodeId"), fence.getString("ownerBootId")),
                number(fence, "claimGeneration"),
                number(fence, "executionGeneration"),
                number(fence, "topologyRevision"));
    }

    private static long number(Document document, String field) {
        Number value = document.get(field, Number.class);
        if (value == null) {
            throw new IllegalStateException("capture fence has no " + field);
        }
        return value.longValue();
    }
}
