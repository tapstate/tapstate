package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.WriteModel;
import java.util.ArrayList;
import io.tapstate.spi.store.LeasedStateStore;
import io.tapstate.spi.store.NestReleaseStore;
import io.tapstate.spi.store.OperatorPlacement;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.OrderedStateStore;
import org.bson.Document;
import org.bson.types.Binary;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Opaque operator bytes, split by resource type and fenced by the original Pipeline execution.
 *
 * <p>By default the store validates once per lease. A lease is proved by one transaction that runs the
 * full validation (admission, state and target structure, inventory and placement, nest shape, prepared
 * claim) plus the liveness of the original claim, and that registers the placement before the first
 * write. A leased write checks that the inventory has not gone behind the proved revision and stores the
 * payload in the same transaction as its fence. Process-owned NEST uses the placement fence. Other writes
 * use the live claim as their fence. Reads leave transactions. A lease ends when the claim's own lease,
 * as the store counted it at the proof, or the configured maximum has run out. It also ends when the
 * member's claim reading is lost ({@link #dropLease()}) and after
 * any failed operation, so the next operation proves again and a lost claim fails closed for reads and
 * writes alike. A structure change made underneath a running lease is seen at the next proof.
 *
 * <p>Reads within a lease are not fenced: a member that has lost its claim may still read until its next
 * proof, and can never write.
 */
final class MongoCacheOperatorStateStore implements NestReleaseStore, LeasedStateStore, OrderedStateStore {
    private static final String STATE_FIELD = "state";
    private static final String FORMAT_VERSION_FIELD = "formatVersion";
    private static final String ID_PLACEMENT = "_id.placement";
    private static final String ID_KEY = "_id.key";
    private static final int BATCH_KEYS = 256;
    private static final int BATCH_BYTES = 4 * 1024 * 1024;
    private final MongoCachePipelineAccess access;
    private final com.mongodb.client.MongoDatabase target;
    private final OperatorPlacement placement;
    private final SystemCollections table;
    private final Document address;
    private final String mapName;
    private final String joinKind;
    private final long addressBytes;
    private final Validation validation;
    private final AtomicReference<Lease> lease = new AtomicReference<>();
    private final Object proving = new Object();
    private final MongoCachePipelineAccess.LeasedClock committed = new MongoCachePipelineAccess.LeasedClock();

    /**
     * Selects how often this store validates. {@code transaction} restores per-transaction validation for one
     * release, as the rollback switch; any other value, and no value, selects the lease.
     */
    static final String VALIDATION_PROPERTY = "tapstate.state.validation";
    /** The longest one lease stands before the next operation proves again, in milliseconds. */
    static final String LEASE_PROPERTY = "tapstate.state.lease.max-millis";
    static final long DEFAULT_LEASE_MILLIS = 10_000L;
    /** Lease proofs and lost leases across every store in this process, for measurement only. */
    static final AtomicLong LEASE_OPENS = new AtomicLong();
    static final AtomicLong LEASE_LOSSES = new AtomicLong();

    enum Validation {
        TRANSACTION, LEASE, EXECUTION;

        static Validation selected() {
            return "transaction".equals(System.getProperty(VALIDATION_PROPERTY)) ? TRANSACTION : LEASE;
        }
    }

    /**
     * One proved lease: until when it stands on this process's monotonic clock, whether it registered the
     * placement and proved the claim for writes, and the inventory it was proved under.
     */
    private record Lease(long deadlineNanos, boolean writes, String preparationId, long inventoryRevision,
                         WorkloadClaimFence localNode) {}

    MongoCacheOperatorStateStore(MongoCachePipelineAccess access, OperatorPlacement placement) {
        this(access, placement, false);
    }

    MongoCacheOperatorStateStore(MongoCachePipelineAccess access, OperatorPlacement placement, boolean executionBoundNest) {
        this.access = Objects.requireNonNull(access, "access"); this.placement = Objects.requireNonNull(placement, "placement");
        if (!access.scope.equals(placement.scope())) throw MongoCachePipelineAccess.fenced();
        target = access.operatorDatabase(placement.database(), placement.resource());
        joinKind = MongoJoinStateDocument.kind(placement.resource());
        table = table(placement.resource()); mapName = placement.mapName();
        address = new Document("scope", MongoPipelinePreparationFacts.scope(placement.scope()))
                .append("database", placement.database()).append("resource", placement.resource().name())
                .append("stepId", OperatorStateText.encode(placement.stepId())).append("pathId", OperatorStateText.encode(placement.pathId())).append("namespace", OperatorStateText.encode(placement.namespace()));
        addressBytes = 1024L + 3L * address.toJson().length();
        var selected = Validation.selected();
        validation = executionBoundNest && selected == Validation.LEASE ? Validation.EXECUTION : selected;
    }

    static SystemCollections table(OperatorPlacement.Resource resource) {
        return switch (resource) {
            case NEST_STATE -> SystemCollections.CACHE_NEST_STATE;
            case JOIN_FACTS -> SystemCollections.CACHE_JOIN_FACTS;
            case JOIN_DIMENSIONS -> SystemCollections.CACHE_JOIN_DIMENSIONS;
            case JOIN_INDEXES -> SystemCollections.CACHE_JOIN_INDEXES;
            case JOIN_WRITERS -> SystemCollections.CACHE_JOIN_WRITERS;
            case AGGREGATE_STATE -> SystemCollections.CACHE_AGGREGATE_STATE;
        };
    }

    @Override public Optional<byte[]> load(String namespace, String key) {
        requireNamespace(namespace); Document id = id(key);
        return read(session -> Optional.ofNullable(
                rows().find(session, new Document("_id", id)).first()).map(row -> decode(row, id)));
    }

    @Override public Map<String, byte[]> loadAll(String namespace, Collection<String> keys) {
        requireNamespace(namespace); var captured = List.copyOf(keys);
        if (captured.isEmpty()) return Map.of();
        return read(session -> {
            Map<String, byte[]> out = new LinkedHashMap<>(); var batch = new LinkedHashMap<Document, String>(); long size = 0;
            for (String key : captured) {
                Document id = id(key); long bytes = addressBytes + 3L * key.length();
                if (!batch.isEmpty() && (batch.size() == BATCH_KEYS || size + bytes > BATCH_BYTES)) {
                    readBatch(session, batch, out); batch.clear(); size = 0;
                }
                batch.put(id, key); size += bytes;
            }
            readBatch(session, batch, out); return out;
        });
    }

    private void readBatch(ClientSession session, Map<Document, String> ids, Map<String, byte[]> out) {
        if (ids.isEmpty()) return;
        for (Document row : rows().find(session, new Document("_id", new Document("$in", List.copyOf(ids.keySet()))))) {
            Object stored = row.get("_id");
            if (!(stored instanceof Document id) || !ids.containsKey(id)) throw access.unreadable("operator-identity");
            out.put(ids.get(id), decode(row, id));
        }
    }

    @Override public void save(String namespace, String key, byte[] state) {
        saveWithRelease(namespace, key, state, null);
    }

    @Override public void saveAll(String namespace, Map<String, byte[]> states) {
        requireNamespace(namespace);
        List<WriteModel<Document>> batch = new ArrayList<>();
        long bytes = 0;
        for (var entry : states.entrySet()) {
            Document id = id(entry.getKey());
            byte[] captured = Objects.requireNonNull(entry.getValue(), STATE_FIELD).clone();
            var replacement = row(id, captured);
            long payloadBytes = joinKind == null ? stateBytes(replacement)
                    : replacement.get(STATE_FIELD, Document.class).get("payload", org.bson.RawBsonDocument.class).getByteLength() + 128L;
            long weight = 2 * (addressBytes + 3L * entry.getKey().length()) + payloadBytes;
            if (!batch.isEmpty() && (batch.size() == BATCH_KEYS || bytes + weight > BATCH_BYTES)) {
                writeBatch(batch);
                batch.clear();
                bytes = 0;
            }
            batch.add(new ReplaceOneModel<>(new Document("_id", id), replacement, new ReplaceOptions().upsert(true)));
            bytes += weight;
        }
        writeBatch(batch);
    }

    private void writeBatch(List<WriteModel<Document>> batch) {
        if (batch.isEmpty()) return;
        write(session -> {
            table.on(target).bulkWrite(session, batch, new BulkWriteOptions().ordered(true));
            return null;
        });
    }

    @Override public void saveWithRelease(String namespace, String key, byte[] state, byte[] routingKey) {
        requireNamespace(namespace); Document id = id(key);
        byte[] captured = Objects.requireNonNull(state, STATE_FIELD).clone();
        byte[] fixedKey = routingKey == null ? null : routingKey.clone();
        if (fixedKey != null && table != SystemCollections.CACHE_NEST_STATE) throw MongoCachePipelineAccess.fenced();
        write(session -> {
            var value = releaseRow(id, captured, fixedKey);
            table.on(target).replaceOne(session, new Document("_id", id), value, new ReplaceOptions().upsert(true)); return null;
        });
    }

    @Override public boolean supportsReleaseBatches() {
        return table == SystemCollections.CACHE_NEST_STATE;
    }

    @Override public void saveAllWithRelease(String namespace, Map<String, ReleaseWrite> writes) {
        requireNamespace(namespace);
        if (!supportsReleaseBatches()) throw MongoCachePipelineAccess.fenced();
        if (writes.size() > MAX_WRITE_KEYS) throw new IllegalArgumentException("too many resolver state keys");
        List<WriteModel<Document>> batch = new ArrayList<>(writes.size());
        long bytes = 0;
        for (var entry : writes.entrySet()) {
            var id = id(entry.getKey());
            var state = entry.getValue().state();
            var route = entry.getValue().routingKey();
            var replacement = releaseRow(id, state, route);
            long weight = 2 * (addressBytes + 3L * entry.getKey().length()) + stateBytes(replacement)
                    + (route == null ? 0 : route.length + 64L);
            if (!batch.isEmpty() && bytes + weight > BATCH_BYTES) {
                writeBatch(batch);
                batch.clear();
                bytes = 0;
            }
            batch.add(new ReplaceOneModel<>(new Document("_id", id), replacement,
                    new ReplaceOptions().upsert(true)));
            bytes += weight;
        }
        writeBatch(batch);
    }

    private Document releaseRow(Document id, byte[] state, byte[] route) {
        var value = row(id, state);
        if (route != null) value.append("pendingRelease", true).append("releaseKey", new Binary(route));
        return value;
    }

    private void requireStoppedPlacement(ClientSession session, Document inventory) {
        if (table != SystemCollections.CACHE_NEST_STATE || !MongoOperatorInventory.knowsPlacement(inventory, placement)) {
            throw MongoCachePipelineAccess.fenced();
        }
        if (!target.getName().equals(access.database.getName())) {
            String owner = MongoCacheOperatorDatabases.requireOwner(session, target, access.operatorDatabases);
            MongoOperatorInventory.requireDatabase(inventory, target.getName(), owner, access.scope);
        }
        new MongoCacheNestShapeStore(access, placement.database()).requirePath(session, placement);
    }

    void replaceStoppedRoots(ClientSession session, Document inventory, long count,
            java.util.function.Consumer<java.util.function.BiConsumer<String, byte[]>> replay) {
        requireStoppedPlacement(session, inventory);
        if (table.on(target).countDocuments(session, nestPayloadFilter()) != count) {
            throw MongoCachePipelineAccess.claimFenced();
        }
        class Batch implements java.util.function.BiConsumer<String, byte[]> {
            final java.util.ArrayList<ReplaceOneModel<Document>> rows = new java.util.ArrayList<>();
            long matched;
            long bytes;

            public void accept(String key, byte[] value) {
                var identity = id(key);
                var replacement = row(identity, value);
                long weight = stateBytes(replacement) + 2L * key.length();
                if (!rows.isEmpty() && (rows.size() == BATCH_KEYS || bytes + weight > BATCH_BYTES)) flush();
                var filter = new Document("_id", identity).append("pendingRelease", new Document("$exists", false))
                        .append("releaseKey", new Document("$exists", false));
                rows.add(new ReplaceOneModel<>(filter, replacement));
                bytes += weight;
            }

            void flush() {
                if (rows.isEmpty()) return;
                var result = table.on(target).bulkWrite(session, rows);
                if (result.getMatchedCount() != rows.size()) throw MongoCachePipelineAccess.claimFenced();
                matched += rows.size();
                rows.clear();
                bytes = 0;
            }
        }
        var batch = new Batch();
        replay.accept(batch);
        batch.flush();
        if (batch.matched != count) throw MongoCachePipelineAccess.claimFenced();
    }

    private Document nestPayloadFilter() {
        return new Document(ID_PLACEMENT, address).append(ID_KEY, new Document("$not",
                java.util.regex.Pattern.compile("^" + OperatorStateText.encode(
                        io.tapstate.core.common.NestDeleteReceiptKey.PREFIX))));
    }

    long inspectStopped(ClientSession session, Document inventory, Runnable check, PipelineStoreViews.NestVisitor visitor) {
        requireStoppedPlacement(session, inventory);
        long count = 0;
        try (var cursor = table.on(target).find(session, nestPayloadFilter())
                .hintString("operator_placement").batchSize(BATCH_KEYS).iterator()) {
            while (cursor.hasNext()) {
                if (count % BATCH_KEYS == 0) check.run();
                var row = cursor.next();
                if (!(row.get("_id") instanceof Document stored)
                        || !List.copyOf(stored.keySet()).equals(List.of("placement", "key"))
                        || !(stored.get("key") instanceof String encoded)) throw access.unreadable("operator-identity");
                String key;
                try { key = OperatorStateText.decode(encoded); }
                catch (IllegalArgumentException invalid) { throw access.unreadable("operator-identity"); }
                visitor.accept(placement, key, decode(row, id(key)), row.containsKey("pendingRelease"));
                count++;
            }
        }
        return count;
    }

    @Override public List<PendingKey> pendingReleases(String namespace, String afterKey) {
        requireNamespace(namespace);
        if (table != SystemCollections.CACHE_NEST_STATE) throw MongoCachePipelineAccess.fenced();
        return transaction(false, session -> {
            access.verifyOriginalClaim(session);
            var filter = new Document(ID_PLACEMENT, address).append("pendingRelease", true);
            if (afterKey != null) filter.append(ID_KEY, new Document("$gt", OperatorStateText.encode(afterKey)));
            var found = new java.util.ArrayList<PendingKey>(); long bytes = 0;
            try (var cursor = table.on(target).find(session, filter)
                    .hintString(SystemCollections.CACHE_NEST_STATE.indexes().get(1).indexName())
                    .sort(new Document(ID_KEY, 1)).projection(new Document("_id", 1).append("releaseKey", 1).append(FORMAT_VERSION_FIELD, 1))
                    .limit(MAX_PAGE_KEYS).batchSize(1).iterator()) {
                while (cursor.hasNext()) {
                    var value = cursor.next();
                    if (!Integer.valueOf(MongoNestStateDocument.FORMAT).equals(value.get(FORMAT_VERSION_FIELD))) {
                        Document old = rows().find(session, new Document("_id", value.get("_id"))).first();
                        if (old == null) throw access.unreadable("operator-release-key");
                        MongoNestStateDocument.read(access, old);
                        throw access.unreadable("operator-release-key");
                    }
                    if (!(value.get("_id") instanceof Document id) || !id.keySet().equals(java.util.Set.of("placement","key"))
                            || !address.equals(id.get("placement"))
                            || !(id.get("key") instanceof String encoded) || !(value.get("releaseKey") instanceof Binary key)
                            || key.getType() != 0) throw access.unreadable("operator-release-key");
                    long held = addressBytes + 2L * encoded.length() + key.getData().length;
                    if (!found.isEmpty() && bytes + held > BATCH_BYTES) break;
                    String decoded;
                    try { decoded = OperatorStateText.decode(encoded); }
                    catch (IllegalArgumentException invalid) { throw access.unreadable("operator-release-key"); }
                    found.add(new PendingKey(decoded, key.getData())); bytes += held;
                }
            }
            return List.copyOf(found);
        });
    }

    @Override public Optional<byte[]> saveIfAbsent(String namespace, String key, byte[] state) {
        requireNamespace(namespace); Document id = id(key);
        byte[] captured = Objects.requireNonNull(state, STATE_FIELD).clone();
        return write(session -> {
            Document before = table.on(target).find(session, new Document("_id", id)).first();
            if (before != null) return Optional.of(decode(before, id));
            table.on(target).insertOne(session, row(id, captured)); return Optional.empty();
        });
    }

    @Override public void delete(String namespace, String key) {
        requireNamespace(namespace); Document id = id(key);
        write(session -> { table.on(target).deleteOne(session, new Document("_id", id)); return null; });
    }

    /** Physical reclamation requires the separate exact retirement path, never an active MapStore. */
    @Override public void dropNamespace(String namespace) { requireNamespace(namespace); throw MongoCachePipelineAccess.claimFenced(); }

    @Override public long count(String namespace) {
        requireNamespace(namespace);
        return transaction(false, session -> table.on(target).countDocuments(session, new Document(ID_PLACEMENT, address)));
    }

    @Override public void dropLease() { lease.set(ended()); }

    /**
     * A fresh, already expired marker that every way of ending a lease installs, never {@code null}: a proof in
     * flight publishes only over the exact lease it started from, so any end at any point of that proof wins,
     * and no two ends can ever look like the same lease.
     */
    private static Lease ended() { return new Lease(System.nanoTime(), false, null, 0L, null); }

    /**
     * Proves a lease now, as an explicit open: for a store holding a claim this registers its placement and
     * proves the claim for writes, so none of that bookkeeping is left to the first write. Per-transaction
     * mode validates every call instead, and opening is then a no-op.
     */
    void openLease() {
        if (validation != Validation.TRANSACTION) prove(access.originalClaim() != null);
    }

    private <T> T read(Function<ClientSession, T> action) {
        if (validation == Validation.TRANSACTION) return transaction(false, action);
        return leased(false, proved -> access.leasedRead(committed, target, action));
    }

    private <T> T write(Function<ClientSession, T> action) {
        if (validation == Validation.TRANSACTION) return transaction(true, action);
        return leased(true, proved -> access.leasedWrite(committed, target, proved.localNode(), session -> {
            requireProvedInventory(session, proved);
            return action.apply(session);
        }));
    }

    /** Reads under a lease see only majority-committed state, because they are not inside a snapshot transaction. */
    private com.mongodb.client.MongoCollection<Document> rows() {
        var rows = table.on(target);
        return validation == Validation.TRANSACTION ? rows : rows.withReadConcern(com.mongodb.ReadConcern.MAJORITY);
    }

    /**
     * Runs one operation under a standing lease, proving one first when none stands, it has run out, or a
     * write meets a lease proved only for reads. Whatever the operation throws ends the lease.
     */
    private <T> T leased(boolean writes, Function<Lease, T> operation) {
        Lease current = lease.get();
        if (!stands(current) || (writes && !current.writes())) current = prove(writes || validation == Validation.EXECUTION);
        try {
            return operation.apply(current);
        } catch (RuntimeException failure) {
            if (lease.compareAndSet(current, ended())) LEASE_LOSSES.incrementAndGet();
            throw failure;
        }
    }

    private boolean stands(Lease proof) {
        return proof != null && proof.preparationId() != null
                && (validation == Validation.EXECUTION || System.nanoTime() - proof.deadlineNanos() < 0);
    }

    /**
     * The lease proof: today's full validation in one transaction, and for writes the original claim's
     * liveness, which also registers the placement and bounds the lease by what remains of the claim. Reads
     * prove identity and structure only, as they always did: a member that no longer holds the claim may
     * still read the state it wrote, and only its writes are refused.
     */
    private Lease prove(boolean writes) {
        synchronized (proving) {
            Lease standing = lease.get();
            if (stands(standing) && (standing.writes() || !writes)) return standing;
            long startedAt = System.nanoTime();
            long maximum = TimeUnit.MILLISECONDS.toNanos(Math.max(1L, Long.getLong(LEASE_PROPERTY, DEFAULT_LEASE_MILLIS)));
            boolean claimed = access.originalClaim() != null;
            Lease before = lease.get();
            Lease proved;
            try {
                proved = validated(writes, (session, inventory) -> {
                    long held = claimed && writes ? Math.min(maximum, TimeUnit.MILLISECONDS.toNanos(access.proveLease(session))) : maximum;
                    var local = claimed && writes && validation == Validation.EXECUTION ? access.originalLocalNode(session) : null;
                    if (local != null) {
                        new MongoCacheMetadataStructure(access.database, MongoRateHistoryStore.DEFAULT_RETENTION)
                                .verifyFacet(SystemCollections.CACHE_NEST_WRITE_FENCES);
                        MongoLocalNestWrites.publish(session, access.database, address,
                                inventory.getString("preparationId"), access.originalClaim());
                    }
                    return new Lease(startedAt + held, writes, inventory.getString("preparationId"), inventory.getLong("revision"), local);
                });
            } catch (RuntimeException failure) {
                // A failed proof also ends a standing read lease, which an upgrade to a write would otherwise leave behind.
                lease.set(ended());
                throw failure;
            }
            LEASE_OPENS.incrementAndGet();
            // Published only over the exact lease this proof started from. A proof that ran out while validating,
            // or whose starting lease a drop replaced meanwhile, serves only the operation it was proved for and
            // is never visible to another one, which proves again.
            if (stands(proved)) lease.compareAndSet(before, proved);
            return proved;
        }
    }

    /**
     * The inventory a write may still rely on: the same preparation, not retired, not behind the revision the
     * lease proved, and still listing this placement. Inventories only grow while a preparation lives, so an
     * older legal copy restored underneath the lease is the one way to fall behind; a sibling registering
     * its own placement moves the revision forward and is no reason to refuse.
     */
    private void requireProvedInventory(ClientSession session, Lease proved) {
        var filter = new Document("_id", MongoPipelinePreparationFacts.scope(placement.scope()))
                .append("preparationId", proved.preparationId()).append("revision", new Document("$gte", proved.inventoryRevision()))
                .append("placements", MongoOperatorInventory.location(placement)).append("retirement", new Document("$exists", false));
        boolean prepared = SystemCollections.CACHE_OPERATOR_CLEANUP.on(access.database).find(session, filter)
                .projection(new Document("_id", 1)).first() != null;
        if (proved.localNode() != null) {
            if (!prepared || !MongoLocalNestWrites.fence(session, access.database, address,
                    proved.preparationId(), access.originalClaim())) throw MongoCachePipelineAccess.claimFenced();
        } else if (!prepared) {
            throw access.unreadable("operator-inventory");
        }
    }

    /** A fully validated call; what it finds wrong also ends the lease, so the next leased call proves again. */
    private <T> T transaction(boolean mutation, Function<ClientSession, T> action) {
        try {
            return validated(mutation, (session, inventory) -> action.apply(session));
        } catch (RuntimeException failure) {
            lease.set(ended());
            throw failure;
        }
    }

    /** One fully validated transaction; the action also sees the inventory root as this transaction left it. */
    private <T> T validated(boolean mutation, java.util.function.BiFunction<ClientSession, Document, T> action) {
        return access.metadataTransaction(table, target, mutation, session -> {
            Document inventory = MongoOperatorInventory.require(session, access.database, placement.scope());
            if (!MongoOperatorInventory.knowsPlacement(inventory, placement)) {
                if (table.on(target).find(session, new Document(ID_PLACEMENT, address)).projection(new Document("_id", 1)).first() != null)
                    throw access.unreadable("operator-inventory");
                if (mutation) {
                    MongoOperatorInventory.rememberPlacement(session, access.database, inventory, placement);
                    inventory = MongoOperatorInventory.require(session, access.database, placement.scope());
                }
            }
            if (placement.resource() == OperatorPlacement.Resource.NEST_STATE) {
                new MongoCacheNestShapeStore(access, placement.database()).requirePath(session, placement);
            }
            return action.apply(session, inventory);
        });
    }

    /** The keyed operations serve every resource but the ordered one, whose keys are stored in another form. */
    private void requireNamespace(String namespace) {
        if (!mapName.equals(namespace) || table == SystemCollections.CACHE_AGGREGATE_STATE) throw MongoCachePipelineAccess.fenced();
    }

    // ---- ordered entries: whole commits and the first key of a range, for the aggregate resource only ----

    /** What one commit may carry: the batch bound of every other write, with room left for ids and framing. */
    private static final OrderedStateStore.Limit ORDERED_COMMIT = new OrderedStateStore.Limit(BATCH_KEYS, BATCH_BYTES / 2);

    @Override public OrderedStateStore.Limit commitLimit() { return ORDERED_COMMIT; }

    @Override public List<byte[]> loadAll(List<byte[]> keys) {
        requireOrdered();
        List<Document> ids = new ArrayList<>(keys.size());
        for (byte[] key : keys) ids.add(orderedId(key));
        if (ids.isEmpty()) return List.of();
        return read(session -> {
            Map<Document, byte[]> found = new java.util.HashMap<>();
            for (int from = 0; from < ids.size(); from += BATCH_KEYS) {
                List<Document> batch = ids.subList(from, Math.min(ids.size(), from + BATCH_KEYS));
                for (Document row : rows().find(session, new Document("_id", new Document("$in", batch)))) {
                    if (!(row.get("_id") instanceof Document id)) throw access.unreadable("operator-identity");
                    found.put(id, orderedState(row));
                }
            }
            List<byte[]> states = new ArrayList<>(ids.size());
            for (Document id : ids) states.add(found.get(id));
            return java.util.Collections.unmodifiableList(states);
        });
    }

    @Override public void commit(List<OrderedStateStore.Entry> saves, List<byte[]> deletes) {
        requireOrdered();
        List<WriteModel<Document>> batch = new ArrayList<>(saves.size() + deletes.size());
        java.util.Set<String> named = new java.util.HashSet<>();
        long bytes = 0;
        for (OrderedStateStore.Entry save : saves) {
            Document id = orderedId(save.key());
            if (!named.add(id.getString("key"))) throw new IllegalArgumentException("a key appears twice in one commit");
            bytes += save.key().length + save.state().length;
            batch.add(new ReplaceOneModel<>(new Document("_id", id), new Document("_id", id).append(FORMAT_VERSION_FIELD, 1)
                    .append(STATE_FIELD, new Binary(save.state().clone())), new ReplaceOptions().upsert(true)));
        }
        for (byte[] delete : deletes) {
            Document id = orderedId(delete);
            if (!named.add(id.getString("key"))) throw new IllegalArgumentException("a key appears twice in one commit");
            bytes += delete.length;
            batch.add(new com.mongodb.client.model.DeleteOneModel<>(new Document("_id", id)));
        }
        if (batch.size() > ORDERED_COMMIT.operations() || bytes > ORDERED_COMMIT.bytes())
            throw new IllegalArgumentException("a commit of " + batch.size() + " operations and " + bytes + " bytes is beyond " + ORDERED_COMMIT);
        if (batch.isEmpty()) return;
        // One transaction: the compare-and-set on the live claim, the inventory check, and every save and delete.
        write(session -> { table.on(target).bulkWrite(session, batch, new BulkWriteOptions().ordered(true)); return null; });
    }

    @Override public Optional<OrderedStateStore.Entry> first(byte[] from, byte[] to, OrderedStateStore.End end) {
        requireOrdered();
        Document range = new Document("$gte", orderedId(from)).append("$lt", orderedId(to));
        return read(session -> {
            Document row = rows().find(session, new Document("_id", range))
                    .sort(new Document("_id", end == OrderedStateStore.End.LOWEST ? 1 : -1)).limit(1).first();
            return row == null ? Optional.empty() : Optional.of(orderedEntry(row));
        });
    }

    @Override public List<OrderedStateStore.Entry> scan(byte[] from, byte[] to, byte[] after, int limit) {
        requireOrdered();
        if (limit < 1 || limit > MAX_PAGE_KEYS) throw new IllegalArgumentException("a page holds 1 to " + MAX_PAGE_KEYS + " entries");
        Document range = (after == null ? new Document("$gte", orderedId(from)) : new Document("$gt", orderedId(after))).append("$lt", orderedId(to));
        return read(session -> {
            List<OrderedStateStore.Entry> page = new ArrayList<>();
            for (Document row : rows().find(session, new Document("_id", range)).sort(new Document("_id", 1)).limit(limit)) page.add(orderedEntry(row));
            return List.copyOf(page);
        });
    }

    private void requireOrdered() { if (table != SystemCollections.CACHE_AGGREGATE_STATE) throw MongoCachePipelineAccess.fenced(); }

    /**
     * An id whose key is the lowercase hexadecimal of the caller's bytes. Ids of one placement then compare
     * as their keys do, byte by byte, so a range of keys is a range of the id index and needs no other.
     */
    private Document orderedId(byte[] key) {
        return new Document("placement", address).append("key", java.util.HexFormat.of().formatHex(Objects.requireNonNull(key, "key")));
    }

    private byte[] orderedState(Document row) {
        if (!Integer.valueOf(1).equals(row.get(FORMAT_VERSION_FIELD)) || !(row.get(STATE_FIELD) instanceof Binary binary)
                || binary.getType() != 0) throw access.unreadable("operator-state");
        return binary.getData().clone();
    }

    private OrderedStateStore.Entry orderedEntry(Document row) {
        if (!(row.get("_id") instanceof Document id) || !id.keySet().equals(java.util.Set.of("placement", "key"))
                || !address.equals(id.get("placement")) || !(id.get("key") instanceof String hex)) throw access.unreadable("operator-identity");
        byte[] key;
        try { key = java.util.HexFormat.of().parseHex(hex); }
        catch (IllegalArgumentException invalid) { throw access.unreadable("operator-identity"); }
        if (!java.util.HexFormat.of().formatHex(key).equals(hex)) throw access.unreadable("operator-identity");
        return new OrderedStateStore.Entry(key, orderedState(row));
    }
    private Document id(String key) { return new Document("placement", address).append("key", OperatorStateText.encode(Objects.requireNonNull(key, "key"))); }

    private boolean deleteReceipt(Document id) {
        return table == SystemCollections.CACHE_NEST_STATE && id.getString("key").startsWith(
                OperatorStateText.encode(io.tapstate.core.common.NestDeleteReceiptKey.PREFIX));
    }

    private Document row(Document id, byte[] value) {
        if (joinKind != null) return MongoJoinStateDocument.write(access, id, joinKind, value);
        // Target receipts keep their original binary representation in this reserved key range.
        if (deleteReceipt(id)) return new Document("_id", id).append(FORMAT_VERSION_FIELD, 2)
                .append(STATE_FIELD, new Binary(value));
        return table == SystemCollections.CACHE_NEST_STATE
                ? MongoNestStateDocument.write(access, id, value)
                : new Document("_id", id).append(FORMAT_VERSION_FIELD, 1).append(STATE_FIELD, new Binary(value));
    }

    private static int stateBytes(Document row) {
        return switch (row.get(STATE_FIELD)) {
            case org.bson.RawBsonDocument document -> document.getByteLength();
            case Binary binary -> binary.getData().length;
            default -> throw new IllegalStateException("missing state payload");
        };
    }

    // A placement can mix rows of several ages. Resolve schema only for mirrors
    // with unmarked numbers or a container that could hide one. The caller checks
    // only key fields in those candidates through the regular Join row decoder.
    void checkJoinKeys(java.util.function.Function<OperatorPlacement, List<String>> resolve,
            java.util.function.BiConsumer<List<String>, byte[]> check) {
        var containers = new Document("$in", List.of("map", "array", "set"));
        var field = new Document("$or", List.of(
                new Document("1.type", "converted").append("1.value.2", "TapNumberValue")
                        .append("1.value.0", new Document("$type", "double")),
                new Document("1.type", containers), new Document("1", new Document("$type", "array")),
                new Document("1.value.0.type", containers), new Document("1.value.0.type", "converted"),
                new Document("1.value.0", new Document("$type", "array"))));
        // Check versions in the same pass, even for rows without a numeric key.
        var filter = new Document(ID_PLACEMENT, address).append("$or", List.of(
                incompatibleJoinVersion(), new Document("state.payload.fields", new Document("$elemMatch", field))));
        var committedRows = rows().withReadConcern(com.mongodb.ReadConcern.MAJORITY);
        var candidate = access.pointRead(() -> committedRows.find(filter).hintString("operator_placement")
                .projection(new Document(FORMAT_VERSION_FIELD, 1)).first());
        if (candidate == null) return;
        if (!Integer.valueOf(MongoJoinStateDocument.FORMAT).equals(candidate.get(FORMAT_VERSION_FIELD)))
            checkJoinVersions();
        var columns = resolve.apply(placement);
        if (columns.isEmpty()) throw new io.tapstate.core.common.TapstateException(
                io.tapstate.spi.store.IoError.JOIN_STATE_REBUILD_REQUIRED, Map.of("pipeline", access.scope.pipelineId()), null);
        field.append("0", new Document("$in", columns));
        access.pointRead(() -> {
            try (var cursor = committedRows.find(filter).hintString("operator_placement").batchSize(BATCH_KEYS).iterator()) {
                while (cursor.hasNext()) {
                    check.accept(columns, MongoJoinStateDocument.read(access, joinKind, cursor.next()));
                }
            }
            return null;
        });
    }

    private static Document incompatibleJoinVersion() {
        // Query equality accepts other numeric BSON types and arrays containing the version.
        return new Document("$or", List.of(
                new Document(FORMAT_VERSION_FIELD, new Document("$ne", MongoJoinStateDocument.FORMAT)),
                new Document("$expr", new Document("$ne", List.of(
                        new Document("$type", "$" + FORMAT_VERSION_FIELD), "int")))));
    }

    // The first header cannot vouch for a placement that contains rows of different ages.
    void checkJoinVersions() {
        var filter = incompatibleJoinVersion().append(ID_PLACEMENT, address);
        var row = access.pointRead(() -> rows().withReadConcern(com.mongodb.ReadConcern.MAJORITY)
                .find(filter).hintString("operator_placement").first());
        if (row != null) MongoJoinStateDocument.read(access, joinKind, row);
    }

    void requireCompatibleJoin(ClientSession session) {
        // A generation has one writer format. Probe one indexed header per registered placement.
        // Each actual load, including a batched one, still validates its full payload.
        var first = rows().find(session, new Document("_id.placement", address)).hintString("operator_placement")
                .projection(new Document(FORMAT_VERSION_FIELD, 1).append("state.kind", 1)
                        .append("state.payloadVersion", 1).append("payloadType", new Document("$type", "$state.payload")))
                .first();
        if (first == null) return;
        if (Integer.valueOf(MongoJoinStateDocument.FORMAT).equals(first.get(FORMAT_VERSION_FIELD))) {
            if (!(first.get(STATE_FIELD) instanceof Document state) || !joinKind.equals(state.get("kind"))
                    || !Integer.valueOf(1).equals(state.get("payloadVersion")) || !"object".equals(first.get("payloadType"))) {
                throw access.unreadable("join-state-version");
            }
            return;
        }
        var id = first.get("_id", Document.class);
        var row = rows().find(session, new Document("_id", id)).first();
        if (row == null) throw access.unreadable("join-state");
        decode(row, id);
    }

    void requireCompatibleNest(ClientSession session) {
        // Validate the header even when every row carries the current outer version.
        var first = rows().find(session, nestPayloadFilter())
                .hintString("operator_placement")
                .projection(new Document(FORMAT_VERSION_FIELD, 1)
                        .append("state.kind", 1).append("state.payloadVersion", 1)
                        .append("payloadType", new Document("$type", "$state.payload")))
                .first();
        if (first == null) return;
        var id = idFromPlacement(first);
        if (Integer.valueOf(MongoNestStateDocument.FORMAT).equals(first.get(FORMAT_VERSION_FIELD))) {
            if (!(first.get(STATE_FIELD) instanceof Document state)) throw access.unreadable("operator-state");
            MongoNestStateDocument.requireHeader(access, state.get("kind"), state.get("payloadVersion"), first.get("payloadType"));
            // A current row cannot vouch for other keys in a partially upgraded placement.
            var incompatible = rows().find(session, nestPayloadFilter()
                            .append(FORMAT_VERSION_FIELD, new Document("$ne", MongoNestStateDocument.FORMAT)))
                    .hintString("operator_placement").first();
            if (incompatible != null) decode(incompatible, idFromPlacement(incompatible));
            return;
        }
        var row = rows().find(session, new Document("_id", id)).first();
        if (row == null) throw access.unreadable("operator-state");
        decode(row, id);
    }

    private Document idFromPlacement(Document row) {
        if (!(row.get("_id") instanceof Document id) || !address.equals(id.get("placement"))
                || !(id.get("key") instanceof String encoded)) throw access.unreadable("operator-identity");
        try {
            return id(OperatorStateText.decode(encoded));
        } catch (IllegalArgumentException invalid) {
            throw access.unreadable("operator-identity");
        }
    }

    private byte[] decode(Document row, Document id) {
        if (!id.equals(row.get("_id"))) throw access.unreadable("operator-identity");
        if (joinKind != null) {
            if (row.containsKey("pendingRelease") || row.containsKey("releaseKey")) throw access.unreadable("join-state");
            return MongoJoinStateDocument.read(access, joinKind, row);
        }
        if (row.containsKey("pendingRelease") || row.containsKey("releaseKey")) {
            if (table != SystemCollections.CACHE_NEST_STATE || !Boolean.TRUE.equals(row.get("pendingRelease"))
                    || !(row.get("releaseKey") instanceof Binary key) || key.getType() != 0)
                throw access.unreadable("operator-release-key");
        }
        if (table == SystemCollections.CACHE_NEST_STATE && !deleteReceipt(id)) return MongoNestStateDocument.read(access, row);
        if (!Integer.valueOf(table == SystemCollections.CACHE_NEST_STATE ? 2 : 1).equals(row.get(FORMAT_VERSION_FIELD))
                || !(row.get(STATE_FIELD) instanceof Binary binary) || binary.getType() != 0)
            throw access.unreadable("operator-state");
        return binary.getData().clone();
    }
}
