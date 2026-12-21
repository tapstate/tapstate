package io.tapstate.adapters.mongostore;

import com.mongodb.MongoException;
import com.mongodb.MongoWriteException;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.ClientSession;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.ProcessNodeSession;
import io.tapstate.spi.store.WorkloadClaimAttempt;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimStore;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import org.bson.Document;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Mongo server-time implementation of the cluster-scoped workload-claim port. */
public final class MongoWorkloadClaimStore implements WorkloadClaimStore {
    // A legacy reader sees an expired lease. Only an exact live node session can authorize this row.
    static final String NODE_LEASE_GENERATION = "nodeLeaseGeneration";
    private static final long NODE_BACKED_LEASE_MILLIS = -1L;

    private static final int DUPLICATE_KEY = 11000;
    private static final String LEASE_REMAINING = "leaseRemainingMillis";
    private static final List<String> CONTEXT_FIELDS = List.of("contextExecutionGeneration", "executionClaimGeneration",
            "executionNodeIds", "failureClaimGeneration", "failureAfterMemberLoss");
    private final MongoCollection<Document> collection;
    private final ClientSession session;
    private final boolean strict;

    public MongoWorkloadClaimStore(MongoCollection<Document> collection) {
        this(collection, null, false);
    }

    private MongoWorkloadClaimStore(MongoCollection<Document> collection, ClientSession session, boolean strict) {
        this.session = session; this.strict = strict;
        this.collection = Objects.requireNonNull(collection, "collection")
                .withReadPreference(ReadPreference.primary())
                .withReadConcern(ReadConcern.MAJORITY)
                .withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
    }

    /** A callback-local view; the owning cache domain controls transaction scope and authorization. */
    MongoWorkloadClaimStore inSession(ClientSession original) {
        return new MongoWorkloadClaimStore(collection, Objects.requireNonNull(original, "session"), strict);
    }

    /** New-layout domains reject damaged facts before any update can default or reconstruct them. */
    MongoWorkloadClaimStore inStrictSession(ClientSession original) {
        return new MongoWorkloadClaimStore(collection, Objects.requireNonNull(original, "session"), true);
    }

    private void validateExisting(WorkloadClaimKey key) { if (strict) read(key); }

    @Override
    public WorkloadClaimAttempt acquire(
            WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision, Duration ttl) {
        validate(key, owner, topologyRevision, ttl);
        validateExisting(key);
        Document id = id(key);
        Document eligible = new Document("$and", List.of(
                new Document("_id", id),
                new Document("$or", List.of(
                        ownerFilter(owner),
                        new Document("$expr", new Document("$lte", List.of("$leaseUntil", "$$NOW")))))));
        Document updated = findOneAndUpdate(eligible, acquirePipeline(key, owner, topologyRevision, ttl), false);
        if (updated != null) {
            return WorkloadClaimAttempt.acquired(read(updated));
        }

        // A duplicate-key error aborts a caller-owned transaction. An existing other tenure is a
        // normal refusal, so report it before attempting the insert-only upsert below.
        Optional<WorkloadClaimReading> held = read(key);
        if (held.isPresent()) return WorkloadClaimAttempt.refused(held.get().claim());

        Document absent = new Document("$and", List.of(
                new Document("_id", id),
                new Document("ownerNodeId", new Document("$exists", false))));
        try {
            updated = rawFindOneAndUpdate(absent, acquirePipeline(key, owner, topologyRevision, ttl), true);
        } catch (MongoException raced) {
            if (session != null) throw raced;
            if (!duplicateKey(raced)) {
                throw StoreIo.coded(raced);
            }
            updated = null;
        }
        if (updated != null) {
            return WorkloadClaimAttempt.acquired(read(updated));
        }
        WorkloadClaim current = read(key).map(WorkloadClaimReading::claim).orElseThrow(
                () -> new IllegalStateException("contended workload claim vanished: " + key));
        return WorkloadClaimAttempt.refused(current);
    }

    @Override public WorkloadClaimAttempt acquireProcessNode(WorkloadClaimKey key, WorkloadOwner owner, Duration proofWindow) {
        if (!strict || session == null || key.type() != WorkloadClaimType.NODE_SESSION)
            throw MongoCacheWorkloadClaimStore.claimFenced();
        var old = read(key);
        if (old.isPresent() && old.get().leased()) return WorkloadClaimAttempt.refused(old.get().claim());
        var granted = acquire(key, owner, 0, proofWindow);
        if (!granted.acquired()) return granted;
        // Both operations share the original transaction; only the boot identity is committed.
        var update = new Document("$set", new Document("leaseUntil", Date.from(ProcessNodeSession.PROCESS_OWNED)));
        var row = collection.findOneAndUpdate(session, expected(granted.claim()), update,
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        if (row == null) throw MongoCacheWorkloadClaimStore.claimFenced();
        return WorkloadClaimAttempt.acquired(decodeStrict(row));
    }

    /** Existing-only continuation for a retained preparation; this method has no absent-key branch. */
    WorkloadClaimAttempt acquireExisting(WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision, Duration ttl) {
        validate(key, owner, topologyRevision, ttl);
        var existing = read(key).orElseThrow(() -> new io.tapstate.core.common.TapstateException(
                io.tapstate.spi.store.IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null));
        if (existing.leased() && key.type() == WorkloadClaimType.PIPELINE_ACTUATION
                && key.clusterId().equals(existing.claim().owner().nodeId()) && nodeBacked(stored(key)))
            return WorkloadClaimAttempt.refused(existing.claim());
        return acquireExisting(key, owner, topologyRevision, ttl, existing);
    }

    WorkloadClaimAttempt acquireRetainedCapture(WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision,
            Duration ttl, Document observed) {
        validate(key, owner, topologyRevision, ttl);
        if (session == null || !strict || key.type() != WorkloadClaimType.CAPTURE)
            throw new IllegalStateException("retained capture admission requires its original transaction");
        var current = reading(observed);
        if (nodeBacked(observed) && current.leased()) return WorkloadClaimAttempt.refused(current.claim());
        return acquireExisting(key, owner, topologyRevision, ttl, current);
    }

    private WorkloadClaimAttempt acquireExisting(WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision,
            Duration ttl, WorkloadClaimReading existing) {
        Document eligible = new Document("_id", id(key)).append("$or", List.of(ownerFilter(owner),
                new Document("$expr", new Document("$lte", List.of("$leaseUntil", "$$NOW")))));
        Document updated = findOneAndUpdate(eligible, acquirePipeline(key, owner, topologyRevision, ttl), false);
        return updated == null ? WorkloadClaimAttempt.refused(existing.claim()) : WorkloadClaimAttempt.acquired(read(updated));
    }

    WorkloadClaimAttempt acquireNodeBacked(WorkloadClaimKey key, MongoCachePipelinePreparations.VerifiedNode proof, long topologyRevision) {
        var verifiedParent = proof.claim();
        var node = WorkloadClaimFence.from(verifiedParent);
        if (session == null || !strict || (key.type() != WorkloadClaimType.PIPELINE_ACTUATION && key.type() != WorkloadClaimType.CAPTURE)
                || !key.clusterId().equals(node.owner().nodeId())) throw MongoCacheWorkloadClaimStore.claimFenced();
        var captured = claimWithParent(key);
        var row = captured == null ? stored(key) : new Document(captured.claim());
        var original = decodeStrict(row);
        var current = captured == null ? read(key).orElseThrow(MongoCacheWorkloadClaimStore::claimFenced)
                : observedPipelineReading(captured.claim(), captured.node());
        if (captured != null) row.remove(LEASE_REMAINING);
        boolean sameSession = nodeBacked(row) && original.owner().equals(node.owner())
                && Long.valueOf(node.claimGeneration()).equals(row.get(NODE_LEASE_GENERATION));
        if (current.leased() && sameSession) return WorkloadClaimAttempt.acquired(current.claim());
        if (current.leased() && !original.owner().equals(node.owner())) return WorkloadClaimAttempt.refused(current.claim());
        var replacement = new Document(row).append("ownerNodeId", node.owner().nodeId())
                .append("ownerBootId", node.owner().bootId()).append("claimGeneration", Math.addExact(original.claimGeneration(), 1L))
                .append("topologyRevision", topologyRevision).append("leaseUntil", new Date(NODE_BACKED_LEASE_MILLIS))
                .append(NODE_LEASE_GENERATION, node.claimGeneration());
        if (collection.replaceOne(session, row, replacement).getMatchedCount() != 1)
            throw MongoCacheWorkloadClaimStore.claimFenced();
        if (ProcessNodeSession.isProcessIdentity(verifiedParent)) {
            // The parent was fenced in this callback and the exact replacement just won its CAS.
            var parent = new WorkloadClaimReading(verifiedParent, ProcessNodeSession.proofWindow(verifiedParent));
            if (!parent.leased()) throw MongoCacheWorkloadClaimStore.claimFenced();
            return WorkloadClaimAttempt.acquired(withLease(decodeStrict(replacement), proof.serverTime().plus(parent.leaseRemaining())));
        }
        var effective = readPipelineForAdmission(key).filter(WorkloadClaimReading::leased).orElseThrow(MongoCacheWorkloadClaimStore::claimFenced);
        return WorkloadClaimAttempt.acquired(effective.claim());
    }

    private Optional<WorkloadClaimReading> readPipelineForAdmission(WorkloadClaimKey key) {
        if (session == null || !strict) return read(key);
        var captured = claimWithParent(key);
        if (captured == null) return read(key);
        return Optional.of(observedPipelineReading(captured.claim(), captured.node()));
    }

    private record ClaimWithParent(Document claim, Document node) {}

    private ClaimWithParent claimWithParent(WorkloadClaimKey key) {
        var limit = new Document("$lte", List.of(new Document("$bsonSize", "$$ROOT"), 64 * 1024));
        var inline = new Document("$project", new Document("_id", 0).append("row", new Document("$cond",
                java.util.Arrays.asList(limit, "$$ROOT", null))));
        var nodeId = new Document("clusterId", key.clusterId()).append("resourceType", WorkloadClaimType.NODE_SESSION.name())
                .append("resourceId", "$$owner");
        var stages = List.of(new Document("$match", new Document("_id", id(key))), new Document("$limit", 1), leaseRemaining(true), inline,
                new Document("$lookup", new Document("from", collection.getNamespace().getCollectionName())
                        .append("let", new Document("owner", "$row.ownerNodeId"))
                        .append("pipeline", List.of(new Document("$match", new Document("$expr", new Document("$eq", List.of("$_id", nodeId)))),
                                new Document("$limit", 1), leaseRemaining(true), inline)).append("as", "node")));
        var captured = collection.aggregate(session, stages).first();
        if (captured == null) return null;
        if (!(captured.get("row") instanceof Document original)) return null;
        var nodes = captured.getList("node", Document.class);
        Document node = nodes.isEmpty() ? null : nodes.getFirst().get("row", Document.class);
        if (!nodes.isEmpty() && node == null) return null;
        if (nodeBacked(original)) {
            var canonical = id(new WorkloadClaimKey(key.clusterId(), WorkloadClaimType.NODE_SESSION, original.getString("ownerNodeId")));
            if (node == null || !canonical.equals(node.get("_id"))) return null;
        }
        return new ClaimWithParent(original, node);
    }

    Optional<WorkloadClaim> acquireNewValidationExecution(WorkloadClaim previous, WorkloadOwner owner,
            long topologyRevision, Duration ttl) {
        var key = previous.key();
        validate(key, owner, topologyRevision, ttl);
        if (key.type() != io.tapstate.spi.store.WorkloadClaimType.VALIDATION || session == null || !strict)
            throw new IllegalStateException("validation acquisition needs the original CACHE transaction");
        if (previous.claimGeneration() == Long.MAX_VALUE || previous.executionGeneration() == Long.MAX_VALUE)
            throw MongoCacheWorkloadClaimStore.claimFenced();
        long claim = previous.claimGeneration() + 1;
        long execution = previous.executionGeneration() + 1;
        var filter = expected(previous).append("topologyRevision", previous.topologyRevision());
        if (!owner.equals(previous.owner()))
            filter.append("$expr", new Document("$lte", List.of("$leaseUntil", "$$NOW")));
        var next = new Document("ownerNodeId", owner.nodeId()).append("ownerBootId", owner.bootId())
                .append("claimGeneration", claim).append("executionGeneration", execution)
                .append("topologyRevision", topologyRevision).append("leaseUntil", leaseUntil(ttl))
                .append("contextExecutionGeneration", execution).append("executionClaimGeneration", claim)
                .append("executionNodeIds", List.of(owner.nodeId()))
                .append("failureClaimGeneration", 0L).append("failureAfterMemberLoss", false);
        return Optional.ofNullable(findOneAndUpdate(filter, List.of(new Document("$set", next)), false)).map(this::read);
    }

    @Override
    public Optional<WorkloadClaim> renew(WorkloadClaim expected, Duration ttl) {
        Objects.requireNonNull(expected, "expected");
        positive(ttl);
        validateExisting(expected.key());
        Document filter = liveExpected(expected, expected.topologyRevision());
        Document lease = new Document("$set", new Document("leaseUntil", leaseUntil(ttl)));
        Document renewed = findOneAndUpdate(filter, List.of(lease), false);
        return Optional.ofNullable(renewed).map(this::read);
    }

    /** Starts the owning transaction with the exact live-lease write, then validates its original facts. */
    Optional<Renewal> renewBeforeReads(WorkloadClaim expected, Duration ttl) {
        Objects.requireNonNull(expected, "expected"); positive(ttl);
        if (session == null || !strict) throw new IllegalStateException("renewal-first requires a strict caller transaction");
        var update = List.of(new Document("$set", new Document("leaseUntil", leaseUntil(ttl))));
        // Check the only field this write replaces before updating it. All other fields
        // are validated on the postimage and a failed validation aborts the transaction.
        var live = liveExpected(expected, expected.topologyRevision()).append("$expr",
                new Document("$eq", List.of(new Document("$type", "$leaseUntil"), "date")));
        var row = collection.findOneAndUpdate(session, live, update,
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
        if (row == null) { validateExisting(expected.key()); return Optional.empty(); }
        return Optional.of(new Renewal(read(row), row));
    }

    record Renewal(WorkloadClaim claim, Document row) {}

    @Override
    public boolean release(WorkloadClaim expected) {
        Objects.requireNonNull(expected, "expected");
        validateExisting(expected.key());
        Document filter = expected(expected);
        return findOneAndUpdate(filter, expireLease(), false) != null;
    }

    Document insertPipelineReservation(Document fields, Date now, Duration ttl) {
        var row = new Document(fields).append("leaseUntil", leaseUntil(now, ttl));
        collection.insertOne(session, row);
        return row;
    }

    boolean issuePipelineLease(Document expected, Document fields, Date now, Duration ttl) {
        return issuePipelineLease(expected, fields, Set.of(), now, ttl);
    }

    boolean issuePipelineLease(Document expected, Document fields, Set<String> unsetFields, Date now, Duration ttl) {
        var updated = new Document(fields).append("leaseUntil", leaseUntil(now, ttl));
        var update = new Document("$set", updated);
        if (!unsetFields.isEmpty()) {
            var removed = new Document();
            unsetFields.forEach(field -> removed.append(field, ""));
            update.append("$unset", removed);
        }
        return collection.updateOne(session, expected, update).getMatchedCount() == 1;
    }

    boolean retirePipelineLease(Document expected, Document fields) {
        var retired = new Document(fields).append("leaseUntil", new Date(0));
        return collection.updateOne(session, expected, new Document("$set", retired)).getMatchedCount() == 1;
    }

    boolean revokeSharedConsumerLease(Document expected) {
        var update = new Document("$set", new Document("leaseUntil", new Date(0)))
                .append("$inc", new Document("fencedConsumerWrites", 1L));
        return collection.updateOne(session, expected, update).getMatchedCount() == 1;
    }

    boolean revokePipelineLease(Document expected) {
        return collection.updateOne(session, expected, expireLease()).getMatchedCount() == 1;
    }

    void revokeCacheLeases(String clusterId) {
        // Use the canonical key, including claims with damaged duplicated fields.
        collection.updateMany(session, new Document("_id.clusterId", clusterId), expireLease());
    }

    private static List<Document> expireLease() {
        return List.of(new Document("$set", new Document("leaseUntil", "$$NOW")));
    }

    private static Date leaseUntil(Date now, Duration ttl) {
        return Date.from(now.toInstant().plusMillis(ttl.toMillis()));
    }

    @Override
    public Optional<WorkloadClaim> advanceExecution(
            WorkloadClaim expected, long topologyRevision, Set<String> executionNodeIds) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(executionNodeIds, "executionNodeIds");
        if (topologyRevision < 0) {
            throw new IllegalArgumentException("topologyRevision must not be negative");
        }
        validateExisting(expected.key());
        Document advanced = findOneAndUpdate(liveOrNodeBacked(expected, topologyRevision),
                List.of(executionAdvanceUpdate(executionNodeIds)), false);
        return Optional.ofNullable(advanced).map(this::effectiveClaim);
    }

    /** Acquires the original finite Pipeline tenure before establishing a validation snapshot. */
    Optional<ExecutionAdvance> advanceExecutionBeforeReads(WorkloadClaim expected, long topologyRevision,
            Set<String> executionNodeIds) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(executionNodeIds, "executionNodeIds");
        if (topologyRevision < 0) throw new IllegalArgumentException("topologyRevision must not be negative");
        if (session == null || !strict || expected.key().type() != WorkloadClaimType.PIPELINE_ACTUATION)
            throw new IllegalStateException("execution-first requires a strict Pipeline transaction");
        var fence = WorkloadClaimFence.from(expected);
        if (canUseNodeLease(fence) && expected.topologyRevision() == topologyRevision) {
            var captured = claimWithParent(expected.key());
            if (captured != null && nodeBacked(captured.claim()) && captured.node() != null) {
                var parent = observedReading(captured.node());
                var before = captured.claim();
                if (ProcessNodeSession.isProcessIdentity(parent.claim()) && parent.leased()
                        && fence.equals(WorkloadClaimFence.from(decodeStrict(before)))
                        && expected.owner().equals(parent.claim().owner())
                        && Long.valueOf(parent.claim().claimGeneration()).equals(before.get(NODE_LEASE_GENERATION))) {
                    var after = collection.findOneAndUpdate(session, exactNodeBackedFilter(fence, before),
                            List.of(executionAdvanceUpdate(executionNodeIds)),
                            new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
                    if (after != null) return Optional.of(new ExecutionAdvance(withLease(decodeStrict(after), parentDeadline(captured.node(), parent)), before, after));
                }
            }
        }
        var before = collection.findOneAndUpdate(session, liveExpected(expected, topologyRevision),
                List.of(executionAdvanceUpdate(executionNodeIds)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE));
        if (before == null) return Optional.empty();
        // The update must not repair malformed execution context or failure facts before validation.
        read(before);
        var row = collection.find(session, new Document("_id", id(expected.key()))).first();
        return Optional.of(new ExecutionAdvance(read(row), before, row));
    }

    record ExecutionAdvance(WorkloadClaim claim, Document before, Document row) {}

    private static Document executionAdvanceUpdate(Set<String> executionNodeIds) {
        Document nextGeneration = new Document("$add", List.of(
                new Document("$ifNull", List.of("$executionGeneration", 0L)), 1L));
        return new Document("$set", new Document("executionGeneration", nextGeneration)
                .append("contextExecutionGeneration", nextGeneration)
                .append("executionClaimGeneration", "$claimGeneration")
                .append("executionNodeIds", executionNodeIds.stream().sorted().toList())
                .append("failureClaimGeneration", 0L)
                .append("failureAfterMemberLoss", false));
    }

    @Override
    public Optional<WorkloadClaim> recordExecutionFailure(WorkloadClaim expected, boolean afterMemberLoss) {
        Objects.requireNonNull(expected, "expected");
        validateExisting(expected.key());
        Document unrecorded = new Document("$eq", List.of(
                new Document("$ifNull", List.of("$failureClaimGeneration", 0L)), 0L));
        Document next = new Document("$set", new Document("failureClaimGeneration",
                new Document("$cond", List.of(unrecorded, "$claimGeneration", "$failureClaimGeneration")))
                .append("failureAfterMemberLoss", new Document("$cond", List.of(
                        unrecorded, afterMemberLoss, "$failureAfterMemberLoss"))));
        Document sameExecution = new Document("$expr", new Document("$eq", List.of(
                "$contextExecutionGeneration", "$executionGeneration")));
        Document filter = new Document("$and", List.of(
                liveOrNodeBacked(expected, expected.topologyRevision()), sameExecution));
        Document recorded = findOneAndUpdate(filter, List.of(next), false);
        return Optional.ofNullable(recorded).map(this::effectiveClaim);
    }

    @Override
    public Optional<WorkloadClaimReading> read(WorkloadClaimKey key) {
        return Optional.ofNullable(readWithRemainingLease(key)).map(this::reading);
    }

    /** Keep the stored claim available to a caller that also has to validate its preparation. */
    Document readWithRemainingLease(WorkloadClaimKey key) {
        Objects.requireNonNull(key, "key");
        // An aggregation rather than a find, for one field: how long this lease still has to run has to be
        // worked out where $$NOW is -- on the server that holds the lease -- so that no clock of ours is
        // ever subtracted from a deadline of theirs.
        List<Document> pipeline = List.of(
                new Document("$match", new Document("_id", id(key))),
                leaseRemaining());
        return io(() -> (session == null ? collection.aggregate(pipeline)
                : collection.aggregate(session, pipeline)).first());
    }

    /**
     * One aggregation for every key: the same match on the whole id and the same lease arithmetic as
     * {@link #read}, so each claim comes back as its own read would answer it, and every lease in the
     * answer is measured against the one {@code $$NOW} the server evaluated the aggregation at.
     *
     * <p>The ids are built by {@link #id}, which is not a tidiness: BSON compares sub-documents field by
     * field in order, so an id assembled in any other order matches nothing -- and matching nothing is also
     * what a key nobody has claimed answers, so every claim would read as unowned. Each document is filed
     * back under the key whose id it matched, which is the key it was asked for.
     */
    @Override
    public Map<WorkloadClaimKey, WorkloadClaimReading> readAll(Collection<WorkloadClaimKey> keys) {
        return readAll(keys, (key, row) -> {});
    }

    /** Run a scoped caller's checks on the same rows as the lease calculation. */
    Map<WorkloadClaimKey, WorkloadClaimReading> readAll(Collection<WorkloadClaimKey> keys,
            java.util.function.BiConsumer<WorkloadClaimKey, Document> requireScope) {
        return readAll(keys, requireScope, this::readWithRemainingLease);
    }

    /** Batch SRS status lease proofs can read each shared parent once in the same CACHE snapshot. */
    Map<WorkloadClaimKey, WorkloadClaimReading> readAllSharingParents(Collection<WorkloadClaimKey> keys) {
        if (session == null || !session.hasActiveTransaction()) {
            throw new IllegalStateException("shared parent proof requires the original CACHE transaction");
        }
        Map<WorkloadClaimKey, Optional<Document>> parents = new java.util.HashMap<>();
        return readAll(keys, (key, row) -> {}, key -> parents.computeIfAbsent(key,
                parent -> Optional.ofNullable(readWithRemainingLease(parent))).orElse(null));
    }

    private Map<WorkloadClaimKey, WorkloadClaimReading> readAll(Collection<WorkloadClaimKey> keys,
            java.util.function.BiConsumer<WorkloadClaimKey, Document> requireScope,
            java.util.function.Function<WorkloadClaimKey, Document> readParent) {
        Objects.requireNonNull(keys, "keys");
        Map<Document, WorkloadClaimKey> asked = new LinkedHashMap<>();
        for (WorkloadClaimKey key : keys) {
            asked.put(id(Objects.requireNonNull(key, "key")), key);
        }
        Map<WorkloadClaimKey, WorkloadClaimReading> readings = new LinkedHashMap<>();
        if (asked.isEmpty()) {
            return readings;
        }
        List<Document> pipeline = List.of(
                new Document("$match", new Document("_id",
                        new Document("$in", new ArrayList<>(asked.keySet())))),
                leaseRemaining());
        List<Document> found = io(() -> (session == null ? collection.aggregate(pipeline)
                : collection.aggregate(session, pipeline)).into(new ArrayList<>()));
        for (Document document : found) {
            var key = asked.get(document.get("_id", Document.class));
            requireScope.accept(key, document);
            readings.put(key, reading(document, readParent));
        }
        return readings;
    }

    /** How long a lease still has to run, worked out on the server, where {@code $$NOW} is. */
    private Document leaseRemaining() { return leaseRemaining(strict); }

    static Document leaseRemaining(boolean strict) {
        Document remaining = new Document("$subtract", List.of("$leaseUntil", "$$NOW"));
        if (strict) remaining = new Document("$cond", List.of(
                new Document("$eq", List.of(new Document("$type", "$leaseUntil"), "date")), remaining, 0L));
        return new Document("$set", new Document(LEASE_REMAINING, remaining));
    }

    private Document findOneAndUpdate(Document filter, List<Document> update, boolean upsert) {
        return io(() -> rawFindOneAndUpdate(filter, update, upsert));
    }

    /** Let a caller-owned transaction observe Mongo retry labels before IO errors are translated. */
    private <T> T io(java.util.function.Supplier<T> operation) {
        return session == null ? StoreIo.call(operation) : operation.get();
    }

    private Document rawFindOneAndUpdate(Document filter, List<Document> update, boolean upsert) {
        var options = new FindOneAndUpdateOptions().upsert(upsert).returnDocument(ReturnDocument.AFTER);
        return session == null ? collection.findOneAndUpdate(filter, update, options)
                : collection.findOneAndUpdate(session, filter, update, options);
    }

    private static List<Document> acquirePipeline(
            WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision, Duration ttl) {
        Document sameOwner = new Document("$and", List.of(
                new Document("$eq", List.of("$ownerNodeId", owner.nodeId())),
                new Document("$eq", List.of("$ownerBootId", owner.bootId())),
                new Document("$gt", List.of("$leaseUntil", "$$NOW"))));
        Document generation = new Document("$cond", List.of(
                sameOwner,
                new Document("$ifNull", List.of("$claimGeneration", 1L)),
                new Document("$add", List.of(
                        new Document("$ifNull", List.of("$claimGeneration", 0L)), 1L))));
        Document fields = new Document("clusterId", key.clusterId())
                .append("resourceType", key.type().name())
                .append("resourceId", key.resourceId())
                .append("ownerNodeId", owner.nodeId())
                .append("ownerBootId", owner.bootId())
                .append("claimGeneration", generation)
                .append("executionGeneration",
                        new Document("$ifNull", List.of("$executionGeneration", 0L)))
                .append("topologyRevision", topologyRevision)
                .append("leaseUntil", leaseUntil(ttl));
        return List.of(new Document("$set", fields));
    }

    private static Document liveExpected(WorkloadClaim expected, long topologyRevision) {
        return new Document("$and", List.of(
                expected(expected),
                new Document("topologyRevision", topologyRevision),
                new Document("$expr", new Document("$gt", List.of("$leaseUntil", "$$NOW")))));
    }

    private Document stored(WorkloadClaimKey key) {
        var filter = new Document("_id", id(key));
        return io(() -> (session == null ? collection.find(filter) : collection.find(session, filter)).first());
    }

    static boolean nodeBacked(Document row) {
        return row != null && new Date(NODE_BACKED_LEASE_MILLIS).equals(row.get("leaseUntil"))
                && row.containsKey(NODE_LEASE_GENERATION);
    }

    static boolean canUseNodeLease(WorkloadClaimFence expected) {
        return (expected.key().type() == WorkloadClaimType.PIPELINE_ACTUATION || expected.key().type() == WorkloadClaimType.CAPTURE)
                && expected.key().clusterId().equals(expected.owner().nodeId());
    }

    Optional<Document> nodeBackedFilter(WorkloadClaimFence fence) {
        if (!canUseNodeLease(fence)) return Optional.empty();
        var captured = session != null && strict ? claimWithParent(fence.key()) : null;
        var row = captured == null ? stored(fence.key()) : captured.claim();
        if (!nodeBacked(row) || !fence.equals(WorkloadClaimFence.from(decodeStrict(row))))
            return Optional.empty();
        var parent = captured == null ? nodeLease(row)
                : Optional.of(observedReading(captured.node())).filter(WorkloadClaimReading::leased)
                        .filter(value -> fence.owner().equals(value.claim().owner())
                                && Long.valueOf(value.claim().claimGeneration()).equals(row.get(NODE_LEASE_GENERATION)));
        if (parent.isEmpty()) return Optional.empty();
        var filter = exactNodeBackedFilter(fence, row);
        if (fence.key().type() == WorkloadClaimType.CAPTURE) {
            if (!(row.get("capturePreparation") instanceof Document marker)) throw MongoCapturePreparationFacts.unreadable();
            var prepared = MongoCapturePreparationFacts.annex(marker);
            if (!fence.key().resourceId().equals(prepared.captureId()) || !fence.key().clusterId().equals(prepared.scope().clusterId()))
                throw MongoCacheWorkloadClaimStore.claimFenced();
            filter.append("capturePreparation", marker);
            if (!ProcessNodeSession.isProcessIdentity(parent.orElseThrow().claim()))
                filter.append("$expr", new Document("$gt", List.of(Date.from(parent.orElseThrow().claim().leaseUntil()), "$$NOW")));
        }
        return Optional.of(filter);
    }

    private static Document exactNodeBackedFilter(WorkloadClaimFence fence, Document row) {
        return new Document("_id", id(fence.key())).append("ownerNodeId", fence.owner().nodeId())
                .append("ownerBootId", fence.owner().bootId()).append("claimGeneration", fence.claimGeneration())
                .append("executionGeneration", fence.executionGeneration()).append("topologyRevision", fence.topologyRevision())
                .append("leaseUntil", row.get("leaseUntil")).append(NODE_LEASE_GENERATION, row.get(NODE_LEASE_GENERATION));
    }

    private Document liveOrNodeBacked(WorkloadClaim expected, long topologyRevision) {
        return nodeBackedFilter(WorkloadClaimFence.from(expected)).orElseGet(() -> liveExpected(expected, topologyRevision));
    }

    Optional<WorkloadClaimReading> nodeLease(Document row) {
        return liveParent(row).map(ParentLease::reading);
    }

    private record ParentLease(WorkloadClaimReading reading, java.time.Instant deadline) {
        WorkloadClaimReading forChild(WorkloadClaim child) {
            return new WorkloadClaimReading(withLease(child, deadline), reading.leaseRemaining());
        }
    }

    private Optional<ParentLease> liveParent(Document row) {
        return liveParent(row, this::readWithRemainingLease);
    }

    private Optional<ParentLease> liveParent(Document row, java.util.function.Function<WorkloadClaimKey, Document> readParent) {
        var pipeline = decodeStrict(row);
        if (!canUseNodeLease(WorkloadClaimFence.from(pipeline))
                || !(row.get(NODE_LEASE_GENERATION) instanceof Long generation) || generation < 1) throw unreadableClaim();
        var nodeKey = new WorkloadClaimKey(pipeline.key().clusterId(), WorkloadClaimType.NODE_SESSION, pipeline.owner().nodeId());
        var document = readParent.apply(nodeKey);
        if (document == null) return Optional.empty();
        var node = nodeSessionReading(document);
        if (!node.leased() || !node.claim().key().equals(nodeKey) || !node.claim().owner().equals(pipeline.owner())
                || node.claim().claimGeneration() != generation) return Optional.empty();
        return Optional.of(new ParentLease(node, parentDeadline(document, node)));
    }

    private WorkloadClaim effectiveClaim(Document row) {
        var original = read(row);
        return nodeBacked(row) ? liveParent(row).map(parent -> withLease(original, parent.deadline())).orElse(original) : original;
    }

    private static java.time.Instant parentDeadline(Document row, WorkloadClaimReading parent) {
        var stored = parent.claim().leaseUntil();
        if (!ProcessNodeSession.isProcessIdentity(parent.claim())) return stored;
        // The original aggregation projected leaseUntil - $$NOW, even for a process identity.
        return sampledAt(row).plus(parent.leaseRemaining());
    }

    static java.time.Instant sampledAt(Document row) {
        return date(row, "leaseUntil").toInstant().minusMillis(number(row, LEASE_REMAINING));
    }

    private static WorkloadClaim withLease(WorkloadClaim claim, java.time.Instant until) {
        return new WorkloadClaim(claim.key(), claim.owner(), claim.claimGeneration(), claim.executionGeneration(),
                claim.topologyRevision(), until, claim.contextExecutionGeneration(),
                claim.executionClaimGeneration(), claim.executionNodeIds(), claim.failureClaimGeneration(), claim.failureAfterMemberLoss());
    }

    private static Document expected(WorkloadClaim expected) {
        return new Document("_id", id(expected.key()))
                .append("ownerNodeId", expected.owner().nodeId())
                .append("ownerBootId", expected.owner().bootId())
                .append("claimGeneration", expected.claimGeneration())
                .append("executionGeneration", expected.executionGeneration());
    }

    private static Document ownerFilter(WorkloadOwner owner) {
        return new Document("ownerNodeId", owner.nodeId()).append("ownerBootId", owner.bootId());
    }

    static Document id(WorkloadClaimKey key) {
        return new Document("clusterId", key.clusterId())
                .append("resourceType", key.type().name())
                .append("resourceId", key.resourceId());
    }

    private static Document leaseUntil(Duration ttl) {
        return new Document("$dateAdd", new Document("startDate", "$$NOW")
                .append("unit", "millisecond")
                .append("amount", ttl.toMillis()));
    }

    /** Decode a document already read by the caller's transaction, preserving the strict view's validation. */
    WorkloadClaim decodeStored(Document document) { return read(document); }

    private WorkloadClaim read(Document document) {
        return strict ? decodeStrict(document) : decode(document);
    }

    static WorkloadClaim decodeStrict(Document document) {
        try {
            for (String field : List.of("claimGeneration", "executionGeneration", "topologyRevision")) {
                if (!(document.get(field) instanceof Long value) || value < 0 || (field.equals("claimGeneration") && value == 0)) throw unreadableClaim();
            }
            boolean publishedContext = document.getLong("executionGeneration") > 0 || CONTEXT_FIELDS.stream().anyMatch(document::containsKey);
            if (publishedContext && CONTEXT_FIELDS.stream().anyMatch(field -> !document.containsKey(field))) throw unreadableClaim();
            for (String field : List.of("contextExecutionGeneration", "executionClaimGeneration", "failureClaimGeneration")) {
                if (document.containsKey(field) && (!(document.get(field) instanceof Long value) || value < 0)) throw unreadableClaim();
            }
            if (!(document.get("leaseUntil") instanceof Date)) throw unreadableClaim();
            if (document.containsKey("failureAfterMemberLoss") && !(document.get("failureAfterMemberLoss") instanceof Boolean)) throw unreadableClaim();
            if (document.containsKey("executionNodeIds")) {
                if (!(document.get("executionNodeIds") instanceof List<?> nodes) || nodes.stream().anyMatch(node -> !(node instanceof String text) || text.isBlank())
                        || new java.util.HashSet<>(nodes).size() != nodes.size()) throw unreadableClaim();
            }
            WorkloadClaim result = decode(document);
            if (!id(result.key()).equals(document.get("_id"))) throw unreadableClaim();
            return result;
        } catch (NullPointerException | IllegalArgumentException | ClassCastException | IllegalStateException invalid) {
            throw unreadableClaim();
        }
    }

    private static io.tapstate.core.common.TapstateException unreadableClaim() {
        return new io.tapstate.core.common.TapstateException(io.tapstate.spi.store.IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "workload", "field", "claim"), null);
    }

    private static WorkloadClaim decode(Document document) {
        return new WorkloadClaim(
                new WorkloadClaimKey(
                        document.getString("clusterId"),
                        WorkloadClaimType.valueOf(document.getString("resourceType")),
                        document.getString("resourceId")),
                new WorkloadOwner(document.getString("ownerNodeId"), document.getString("ownerBootId")),
                number(document, "claimGeneration"),
                number(document, "executionGeneration"),
                number(document, "topologyRevision"),
                date(document, "leaseUntil").toInstant(),
                numberOrZero(document, "contextExecutionGeneration"),
                numberOrZero(document, "executionClaimGeneration"),
                Set.copyOf(document.getList("executionNodeIds", String.class, List.of())),
                numberOrZero(document, "failureClaimGeneration"),
                Boolean.TRUE.equals(document.getBoolean("failureAfterMemberLoss")));
    }

    static WorkloadClaimReading observedReading(Document document) {
        if (!(document.get(LEASE_REMAINING) instanceof Long)) throw unreadableClaim();
        return timedOrProcessReading(decodeStrict(document), number(document, LEASE_REMAINING));
    }

    static WorkloadClaimReading observedPipelineReading(Document document,Document observedNode) {
        var original=observedReading(document);
        if(!nodeBacked(document))return original;
        var fence=WorkloadClaimFence.from(original.claim());
        if(!canUseNodeLease(fence)||!(document.get(NODE_LEASE_GENERATION) instanceof Long generation)||generation<1)throw unreadableClaim();
        if(observedNode!=null){
            var node=observedReading(observedNode);
            var key=new WorkloadClaimKey(fence.key().clusterId(),WorkloadClaimType.NODE_SESSION,fence.owner().nodeId());
            if(node.leased()&&node.claim().key().equals(key)&&node.claim().owner().equals(fence.owner())&&node.claim().claimGeneration()==generation)
                return new WorkloadClaimReading(withLease(original.claim(),parentDeadline(observedNode, node)),node.leaseRemaining());
        }
        return new WorkloadClaimReading(original.claim(),Duration.ZERO);
    }

    WorkloadClaimReading reading(Document document) {
        return reading(document, this::readWithRemainingLease);
    }

    private WorkloadClaimReading reading(Document document, java.util.function.Function<WorkloadClaimKey, Document> readParent) {
        if (document == null) throw unreadableClaim();
        if (strict && !(document.get(LEASE_REMAINING) instanceof Long)) throw unreadableClaim();
        if (nodeBacked(document)) {
            var claim = read(document);
            return liveParent(document, readParent).map(parent -> parent.forChild(claim))
                    .orElseGet(() -> new WorkloadClaimReading(claim, Duration.ZERO));
        }
        return timedOrProcessReading(read(document), number(document, LEASE_REMAINING));
    }

    private static WorkloadClaimReading timedOrProcessReading(WorkloadClaim claim, long remainingMillis) {
        if (ProcessNodeSession.isProcessIdentity(claim))
            return new WorkloadClaimReading(claim, ProcessNodeSession.proofWindow(claim));
        return new WorkloadClaimReading(claim, Duration.ofMillis(remainingMillis));
    }

    static WorkloadClaimReading nodeSessionReading(Document document) {
        if (document == null) throw unreadableClaim();
        var claim = decodeStrict(document);
        if (claim.key().type() != WorkloadClaimType.NODE_SESSION || nodeBacked(document)
                || !(document.get(LEASE_REMAINING) instanceof Long remaining)) throw unreadableClaim();
        return timedOrProcessReading(claim, remaining);
    }

    private static long number(Document document, String field) {
        Number value = document.get(field, Number.class);
        if (value == null) {
            throw new IllegalStateException("workload claim has no " + field);
        }
        return value.longValue();
    }

    private static long numberOrZero(Document document, String field) {
        Number value = document.get(field, Number.class);
        return value == null ? 0 : value.longValue();
    }

    private static Date date(Document document, String field) {
        Date value = document.getDate(field);
        if (value == null) {
            throw new IllegalStateException("workload claim has no " + field);
        }
        return value;
    }

    private static void validate(
            WorkloadClaimKey key, WorkloadOwner owner, long topologyRevision, Duration ttl) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(owner, "owner");
        if (topologyRevision < 0) {
            throw new IllegalArgumentException("topologyRevision must not be negative");
        }
        positive(ttl);
    }

    private static void positive(Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("ttl must be positive");
        }
    }

    private static boolean duplicateKey(MongoException failure) {
        return failure.getCode() == DUPLICATE_KEY
                || failure instanceof MongoWriteException write && write.getError().getCode() == DUPLICATE_KEY;
    }
}
