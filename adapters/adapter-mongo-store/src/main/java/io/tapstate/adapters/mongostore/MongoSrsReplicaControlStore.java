package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SrsLogBounds;
import io.tapstate.spi.store.SrsModelKey;
import io.tapstate.spi.store.SrsReplicaControl;
import io.tapstate.spi.store.SrsReplicaControlStore;
import io.tapstate.spi.store.SrsReplicaId;
import io.tapstate.spi.store.SrsReplicaLookup;
import io.tapstate.spi.store.SrsReplicaScan;
import io.tapstate.spi.store.SrsTableCheckpoint;
import org.bson.Document;
import org.bson.RawBsonDocument;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/** The mapping and write authority compete on the same original table record. */
final class MongoSrsReplicaControlStore implements SrsReplicaControlStore, SrsReplicaLookup.Bounded, SrsReplicaScan {
    private static final String ID = "_id";
    private static final String COLLECTION = "collection";
    private static final String REVISION = "revision";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final Set<String> FIELDS = Set.of(ID, "formatVersion", COLLECTION, REVISION, "generation",
            "keyVersion", "phase", "writer", "write", "replayAnchor", "catchUpThrough", "acknowledgedThrough");
    private static final Set<String> TOPOLOGY_FIELDS = java.util.stream.Stream.concat(
            FIELDS.stream(), java.util.stream.Stream.of("homeJob", "activeJob")).collect(java.util.stream.Collectors.toUnmodifiableSet());
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    private final Runnable requireActive;
    private final MongoCollection<Document> controls;

    MongoSrsReplicaControlStore(MongoClient client, MongoDatabase database, CacheBusinessScope scope,
            Runnable requireActive) {
        this.client = Objects.requireNonNull(client, "client");
        this.database = Objects.requireNonNull(database, "database");
        this.scope = Objects.requireNonNull(scope, "scope");
        this.requireActive = Objects.requireNonNull(requireActive, "requireActive");
        controls = SystemCollections.SRS_REPLICA_CONTROL.on(database);
    }

    @Override
    public Optional<SrsReplicaControl> load(SrsReplicaId id) {
        return StoreIo.call(() -> transact(id, false, session -> Optional.ofNullable(load(session, id))));
    }

    @Override public Map<SrsReplicaId, SrsReplicaControl> loadAll(List<SrsReplicaId> ids) {
        if (ids.isEmpty()) return Map.of();
        var keys = new java.util.HashMap<Document, SrsReplicaId>();
        for (var replica : ids) {
            if (!scope.equals(replica.scope())) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            keys.put(id(replica), replica);
        }
        return StoreIo.call(() -> transact(ids.getFirst(), false, session -> {
            var result = new java.util.HashMap<SrsReplicaId, SrsReplicaControl>();
            for (var row : controls.find(session, new Document(ID, new Document("$in", keys.keySet())))) {
                var replica = keys.get(row.get(ID));
                result.put(replica, decode(replica, id(replica), row));
            }
            return Map.copyOf(result);
        }));
    }

    @Override
    public Optional<List<Map<String, Object>>> matching(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities) {
        return readMatches(id, generation, keyVersion, requiredSequence, indexFields, equalities,
                Document.class, find -> List.copyOf(find.map(SrsReplicaBson::row).into(new ArrayList<>())),
                List::isEmpty, List.of());
    }

    @Override
    public Optional<SrsReplicaLookup.Batch> matchingWithin(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities,
            int maxRows, long maxBsonBytes) {
        if (maxRows < 1 || maxRows == Integer.MAX_VALUE || maxBsonBytes < 1) {
            throw new IllegalArgumentException("invalid replica batch budget");
        }
        var codec = database.getCodecRegistry().get(Document.class);
        return readMatches(id, generation, keyVersion, requiredSequence, indexFields, equalities,
                RawBsonDocument.class, find -> {
                    var rows = new ArrayList<Map<String, Object>>();
                    long bytes = 0;
                    try (var cursor = find.limit(maxRows + 1).batchSize(Math.min(64, maxRows)).iterator()) {
                        while (cursor.hasNext()) {
                            var row = cursor.next();
                            bytes += row.getByteBuffer().remaining();
                            if (rows.size() == maxRows || bytes > maxBsonBytes) {
                                return new SrsReplicaLookup.Batch(List.of(), true);
                            }
                            rows.add(SrsReplicaBson.row(row.decode(codec)));
                        }
                    }
                    return new SrsReplicaLookup.Batch(rows, false);
                }, batch -> batch.rows().isEmpty() && !batch.budgetExceeded(),
                new SrsReplicaLookup.Batch(List.of(), false));
    }

    private <T, R> Optional<R> readMatches(SrsReplicaId id, long generation, long keyVersion,
            long requiredSequence, List<String> indexFields, List<Map<String, Object>> equalities,
            Class<T> rowType, Function<FindIterable<T>, R> read, Predicate<R> empty, R noPredicates) {
        List<String> fields = List.copyOf(indexFields);
        Set<String> fieldSet = Set.copyOf(fields);
        if (fields.isEmpty() || fields.size() != fieldSet.size()
                || fields.stream().anyMatch(field -> field.isBlank() || field.indexOf('$') >= 0)) {
            throw new IllegalArgumentException("replica lookup requires an exact index field list");
        }
        var filters = equalities.stream().map(values -> {
            if (!fieldSet.equals(values.keySet())) throw new IllegalArgumentException("replica lookup is not an index equality");
            var filter = new Document();
            for (String field : fields) {
                Object value = values.get(field);
                var test = new Document("$eq", SrsReplicaBson.queryValue(value));
                if (value == null) test.append("$exists", true);
                filter.append(field, test);
            }
            return filter;
        }).toList();
        return StoreIo.call(() -> transact(id, false, session -> {
            SrsReplicaControl held = load(session, id);
            if (held == null || held.pendingWrite() != null || !held.canRead(generation, keyVersion, requiredSequence)) return Optional.empty();
            if (filters.isEmpty()) return Optional.of(noPredicates);
            var index = new Document();
            fields.forEach(field -> index.append(field, 1));
            var query = filters.size() == 1 ? filters.getFirst() : new Document("$or", filters);
            // The hint prevents a missing lookup index from silently changing this into a collection scan.
            var table = SystemCollections.replicaRowsOn(database, held);
            var rows = read.apply(table.withDocumentClass(rowType).find(session, query).hint(index));
            if (empty.test(rows) && !MongoStructureInspection.replicaNamespaceExists(table)) return Optional.empty();
            return Optional.of(rows);
        }));
    }

    private static Document keys(Index index) {
        var keys = new Document();
        index.fields().forEach(field -> keys.append(field, 1));
        return keys.append(ID, 1);
    }

    @Override public boolean prepare(Index index) {
        return StoreIo.call(() -> {
            var table = index.table();
            var held = load(table.id()).orElse(null);
            if (!table.readable(held)) return false;
            var rows = SystemCollections.replicaRowsOn(database, held);
            if (!MongoStructureInspection.replicaNamespaceExists(rows)) return false;
            requireActive.run();
            var keys = keys(index);
            if (keys.size() > 1) rows.createIndex(keys);
            return table.readable(load(table.id()).orElse(null));
        });
    }

    @Override public boolean snapshot(Set<Index> indexes, Consumer<View> read) {
        var declared = Set.copyOf(indexes);
        var tables = declared.stream().map(Index::table).distinct().toList();
        var ids = tables.stream().map(Table::id).distinct().toList();
        if (ids.isEmpty()) throw new IllegalArgumentException("missing replica scan tables");
        for (var id : ids) {
            if (!scope.equals(id.scope())) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        }
        return StoreIo.call(() -> {
            requireActive.run();
            // Page callbacks can settle a destination batch. Use one read-only snapshot without
            // keeping a write transaction open across target IO when the server supports it.
            // Never let the driver replay the enumeration callback on a transaction retry.
            boolean snapshotRead = MongoReadBudget.supportsSnapshotReads(client);
            try (var session = snapshotRead
                    ? client.startSession(com.mongodb.ClientSessionOptions.builder().snapshot(true).build())
                    : client.startSession()) {
                if (!snapshotRead) session.startTransaction(TRANSACTION);
                new MongoCacheBusinessIdentity(database, scope).requireReady(session);
                var held = new java.util.HashMap<SrsReplicaId, SrsReplicaControl>();
                for (var table : tables) {
                    var control = held.computeIfAbsent(table.id(), id -> load(session, id));
                    if (!table.readable(control)) return false;
                    if (!MongoStructureInspection.replicaNamespaceExists(
                            SystemCollections.replicaRowsOn(database, control))) return false;
                }
                read.accept((index, equality, budget, pages) -> {
                    if (!declared.contains(index) || !Set.copyOf(index.fields()).equals(equality.keySet())) {
                        throw new IllegalArgumentException("undeclared replica scan");
                    }
                    scan(session, held.get(index.table().id()), index, equality, budget, pages);
                });
                if (!snapshotRead) session.commitTransaction();
            }
            // Later same-generation changes belong to the retained log, never to a second page.
            var after = loadAll(ids);
            return tables.stream().allMatch(table -> table.readable(after.get(table.id())));
        });
    }

    private void scan(ClientSession session, SrsReplicaControl held, Index index, Map<String, Object> equality,
            Budget budget, Consumer<Page> pages) {
        requireActive.run();
        var filter = new Document();
        for (String field : index.fields()) {
            var value = equality.get(field);
            var test = new Document("$eq", SrsReplicaBson.queryValue(value));
            if (value == null) test.append("$exists", true);
            filter.append(field, test);
        }
        var rows = SystemCollections.replicaRowsOn(database, held);
        var codec = database.getCodecRegistry().get(Document.class);
        // BSON size is unknown until delivery. Permit only one raw lookahead per open cursor.
        var query = rows.withDocumentClass(org.bson.RawBsonDocument.class).find(session, filter)
                .hint(keys(index)).sort(new Document(ID, 1)).batchSize(1);
        var page = new java.util.ArrayList<Map<String, Object>>();
        long bytes = 0;
        try (var cursor = query.iterator()) {
            while (cursor.hasNext()) {
                var raw = cursor.next();
                int size = raw.getByteBuffer().remaining();
                if (size > budget.bytes()) {
                    throw new TapstateException(IoError.DOCUMENT_TOO_LARGE, Map.of("id", held.collection()), null);
                }
                if (page.size() == budget.rows() || size > budget.bytes() - bytes) {
                    requireActive.run();
                    pages.accept(new Page(page, bytes));
                    page.clear();
                    bytes = 0;
                }
                page.add(SrsReplicaBson.row(raw.decode(codec)));
                bytes += size;
            }
            requireActive.run();
            if (!page.isEmpty()) pages.accept(new Page(page, bytes));
        }
    }

    @Override
    public List<Object> precedingKeys(SrsReplicaControl expected, List<Object> ids) {
        return precedingRows(expected, ids, true).stream().map(row -> row.get(ID)).toList();
    }

    @Override
    public List<Map<String, Object>> precedingRows(SrsReplicaControl expected, List<Object> ids) {
        return precedingRows(expected, ids, false);
    }

    private List<Map<String, Object>> precedingRows(SrsReplicaControl expected, List<Object> ids, boolean keysOnly) {
        if (ids.isEmpty()) return List.of();
        var id = expected.id();
        var keys = ids.stream().map(SrsReplicaBson::queryValue).toList();
        return StoreIo.call(() -> transact(id, false, session -> {
            var current = load(session, id);
            if (!expected.equals(current) || current.writer() == null || current.pendingWrite() != null
                    || current.phase() != SrsReplicaControl.Phase.READY
                            && current.phase() != SrsReplicaControl.Phase.CATCHING_UP) {
                throw unreadable(id, "replayPredecessor", null);
            }
            var rows = SystemCollections.replicaRowsOn(database, current)
                    .find(session, new Document(ID, new Document("$in", keys))).hint(new Document(ID, 1));
            if (keysOnly) rows.projection(new Document(ID, 1));
            return List.copyOf(rows.map(SrsReplicaBson::row).into(new java.util.ArrayList<>()));
        }));
    }

    void prepareLookupIndex(SrsReplicaControl expected, List<String> fields, long floor) {
        if (fields.isEmpty() || fields.stream().anyMatch(key -> key.isBlank() || key.contains("$"))) {
            throw new IllegalArgumentException("invalid replica index fields");
        }
        StoreIo.run(() -> {
            var id = expected.id();
            var held = load(id).orElseThrow(() -> unreadable(id, "replicaControl", null));
            if (!held.canRead(expected.generation(), expected.keyVersion(), floor)
                    || !held.collection().equals(expected.collection())) throw unreadable(id, "replicaControl", null);
            var table = SystemCollections.replicaRowsOn(database, held);
            if (!MongoStructureInspection.replicaNamespaceExists(table)) throw unreadable(id, "collection", null);
            var index = new Document();
            fields.forEach(field -> index.append(field, 1));
            requireActive.run();
            table.createIndex(index);
            requireActive.run();
        });
    }

    @Override
    public boolean targetExists(SrsReplicaControl expected) {
        var id = expected.id();
        return StoreIo.call(() -> transact(id, false, session -> {
            var current = load(session, id);
            if (!expected.equals(current)) throw unreadable(id, "replicaControl", null);
            return MongoStructureInspection.replicaNamespaceExists(SystemCollections.replicaRowsOn(database, current));
        }));
    }

    @Override
    public SrsReplicaControl reserveFirst(SrsReplicaId id, long keyVersion) {
        return StoreIo.call(() -> {
            for (int attempt = 0; attempt < Integer.MAX_VALUE; attempt++) {
                String candidate = id.shortName(attempt);
                try {
                    SrsReplicaControl result = transact(id, true, session -> {
                        SrsReplicaControl original = load(session, id);
                        if (original != null) return original;
                        if (controls.find(session, new Document(COLLECTION, candidate)).projection(new Document(ID, 1)).first() != null) {
                            return null;
                        }
                        // A namespace without its originating mapping grants no authority to write or clear.
                        if (!MongoCollectionMetadata.matching(database, List.of(candidate)).isEmpty()) {
                            throw unreadable(id, COLLECTION, null);
                        }
                        SrsReplicaControl allocated = SrsReplicaControl.reserved(id, candidate, keyVersion);
                        controls.insertOne(session, document(allocated));
                        return allocated;
                    });
                    if (result != null) return result;
                } catch (MongoException race) {
                    if (ErrorCategory.fromErrorCode(race.getCode()) != ErrorCategory.DUPLICATE_KEY) throw race;
                    // A concurrent first reservation either owns this identity or consumed this short name.
                    var original = transact(id, false, session -> load(session, id));
                    if (original != null) return original;
                }
            }
            throw unreadable(id, COLLECTION, null);
        });
    }

    @Override
    public boolean placeDrained(Map<SrsReplicaControl, SrsReplicaControl> placements) {
        if (placements.isEmpty()) return true;
        var source = placements.keySet().iterator().next().id();
        placements.forEach((original, placed) -> {
            if (!scope.equals(original.id().scope()) || !source.sourceId().equals(original.id().sourceId())
                    || !source.captureBinding().equals(original.id().captureBinding())
                    || original.placement() != null || placed.placement() == null
                    || !original.place(placed.placement()).equals(placed))
                throw new IllegalArgumentException("invalid initial placement cohort");
        });
        return StoreIo.call(() -> transact(source, true, session -> {
            var replacements = new java.util.ArrayList<com.mongodb.client.model.ReplaceOneModel<Document>>();
            for (var entry : placements.entrySet()) {
                var original = entry.getKey();
                var placed = entry.getValue();
                var current = load(session, original.id());
                if (placed.equals(current)) continue;
                if (!original.equals(current)) return false;
                replacements.add(new com.mongodb.client.model.ReplaceOneModel<>(
                        new Document(ID, id(original.id())).append(REVISION, original.revision()), document(placed)));
            }
            if (!replacements.isEmpty() && controls.bulkWrite(session, replacements).getMatchedCount() != replacements.size())
                throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
            return true;
        }));
    }

    @Override
    public boolean replace(SrsReplicaControl original, SrsReplicaControl replacement) {
        return replace(original, replacement, false, List.of());
    }

    @Override
    public Optional<SrsReplicaControl> beginInitialBuild(SrsReplicaControl original, String writer,
            long keyVersion, String miningChain) {
        if (original.phase() != SrsReplicaControl.Phase.RESERVED) {
            throw new IllegalArgumentException("initial replica build requires a reserved mapping");
        }
        return StoreIo.call(() -> transact(original.id(), true, session -> {
            var held = load(session, original.id());
            if (held != null && held.replayAnchor() != null
                    && miningChain.equals(held.replayAnchor().model().miningChainId())
                    && original.startBuild(writer, keyVersion, held.replayAnchor()).equals(held)) {
                return Optional.of(held);
            }
            if (!original.equals(held)) return Optional.empty();

            var chains = new MongoSrsChainStore(client, database, scope);
            var root = reserveAnchorRoot(session, chains, original.id(), miningChain);
            var chain = chains.state(session, root, true);
            var checkpoint = chain.checkpoint();
            if (!chain.servingTables().contains(original.id().table()) || checkpoint == null
                    || checkpoint.position().order().epoch() != chain.epoch()) {
                throw new InitialBuildDeferred();
            }
            var anchor = checkpoint.tables().get(original.id().table());
            if (anchor == null) throw new InitialBuildDeferred();
            if (!scope.cacheIncarnation().equals(anchor.model().cacheIncarnation())
                    || !miningChain.equals(anchor.model().miningChainId())
                    || !original.id().table().equals(anchor.model().table())) {
                throw unreadable(original.id(), "replayAnchor", null);
            }
            var bounds = anchorBounds(session, anchor);
            if (anchor.sequence() > bounds.largestSequence()) throw unreadable(original.id(), "replayAnchor", null);
            if (anchor.sequence() < bounds.trimmedThrough()) throw new InitialBuildDeferred();

            var replacement = original.startBuild(writer, keyVersion, anchor);
            return install(session, original, replacement) ? Optional.of(replacement) : Optional.empty();
        }));
    }

    @Override
    public boolean beginBuild(SrsReplicaControl original, SrsReplicaControl replacement) {
        if (replacement.generation() != original.generation() + 1 || replacement.replayAnchor() == null) {
            throw new IllegalArgumentException("replica build must install its next generation and replay anchor");
        }
        return replace(original, replacement, true, List.of());
    }

    @Override
    public boolean confirmUpdates(SrsReplicaControl pending, List<Object> physicalKeys) {
        if (physicalKeys.isEmpty() || pending.pendingWrite() == null || pending.pendingWrite().through() < 0) {
            throw new IllegalArgumentException("update confirmation requires a pending replay and physical identities");
        }
        var confirmed = pending.confirmWrite(pending.writer(), pending.pendingWrite());
        return replace(pending, confirmed, false, physicalKeys.stream().map(SrsReplicaBson::queryValue).toList());
    }

    private boolean replace(SrsReplicaControl original, SrsReplicaControl replacement, boolean protectAnchor,
            List<Object> updatedKeys) {
        if (!original.id().equals(replacement.id()) || !original.collection().equals(replacement.collection())
                || replacement.revision() != original.revision() + 1
                || original.placement() != null && (replacement.placement() == null
                        || !original.placement().homeJob().equals(replacement.placement().homeJob()))
                || original.placement() == null && replacement.placement() != null
                        && (original.writer() != null || original.pendingWrite() != null)) {
            throw new IllegalArgumentException("replica replacement must be the next revision of the same mapping");
        }
        return StoreIo.call(() -> transact(original.id(), true, session -> {
            SrsReplicaControl held = load(session, original.id());
            if (replacement.equals(held)) return true;
            if (!original.equals(held)) return false;
            if (protectAnchor) protectAnchor(session, replacement);
            if (!updatedKeys.isEmpty()) {
                var filter = new Document(ID, new Document("$in", updatedKeys));
                var options = new com.mongodb.client.model.CountOptions().hint(new Document(ID, 1));
                var rows = SystemCollections.replicaRowsOn(database, original);
                if (rows.countDocuments(session, filter, options) != updatedKeys.size()) {
                    throw unreadable(original.id(), "replicaUpdateMatch", null);
                }
            }
            return install(session, original, replacement);
        }));
    }

    private boolean install(ClientSession session, SrsReplicaControl original, SrsReplicaControl replacement) {
        return controls.replaceOne(session, new Document(ID, id(original.id())).append(REVISION, original.revision()),
                document(replacement)).getModifiedCount() == 1;
    }

    private void protectAnchor(ClientSession session, SrsReplicaControl replica) {
        var anchor = replica.replayAnchor();
        var chains = new MongoSrsChainStore(client, database, scope);
        reserveAnchorRoot(session, chains, replica.id(), anchor.model().miningChainId());
        var bounds = anchorBounds(session, anchor);
        if (anchor.sequence() < bounds.trimmedThrough() || anchor.sequence() > bounds.largestSequence()) {
            throw unreadable(replica.id(), "replayAnchor", null);
        }
    }

    private static Document reserveAnchorRoot(ClientSession session, MongoSrsChainStore chains, SrsReplicaId replica,
            String miningChain) {
        var root = chains.reserveSnapshotPin(session, miningChain);
        if (root == null || !replica.captureBinding().equals(root.getString("captureId"))) {
            throw unreadable(replica, "captureBinding", null);
        }
        MongoSrsRecoveryControls.requireOrdinary(root);
        return root;
    }

    private SrsLogBounds anchorBounds(ClientSession session, SrsTableCheckpoint anchor) {
        var model = new MongoSrsModelStore(client, database, scope).requireSnapshotReference(session, anchor.model());
        var bounds = SystemCollections.SRS_LOG_BOUNDS.on(database)
                .find(session, new Document(ID, MongoSrsLogStore.boundsId(model.ringName()))).first();
        return bounds == null ? new SrsLogBounds(-1, -1) : MongoSrsLogStore.decodeSplitBounds(bounds);
    }

    boolean hasControlForCapture(String capture) {
        return StoreIo.call(() -> transact(false, session -> hasControlForCapture(session, database, scope, capture)));
    }

    static boolean hasControlForCapture(ClientSession session, MongoDatabase database, CacheBusinessScope scope,
            String capture) {
        var binding = new Document("_id.cacheIncarnation", scope.cacheIncarnation()).append("_id.captureBinding", capture);
        return SystemCollections.SRS_REPLICA_CONTROL.on(database).find(session, binding).limit(1).first() != null;
    }

    static long limitOrdinaryTrim(ClientSession session, MongoDatabase database, CacheBusinessScope scope,
            SrsModelKey table, long requested) {
        var query = anchors(scope, table.miningChainId()).append("replayAnchor.table", table.table());
        long safe = requested;
        try (var rows = SystemCollections.SRS_REPLICA_CONTROL.on(database).find(session, query)
                .projection(new Document("replayAnchor.sequence", 1).append("acknowledgedThrough", 1)).iterator()) {
            while (rows.hasNext() && safe >= 0) {
                var row = rows.next();
                long replayFrom = row.get("replayAnchor", Document.class).getLong("sequence");
                safe = Math.min(safe, Math.max(replayFrom, row.getLong("acknowledgedThrough")));
            }
        }
        return safe;
    }

    static Set<SrsModelKey> buildingModels(ClientSession session, MongoDatabase database, CacheBusinessScope scope,
            String chain) {
        var protectedKeys = new java.util.HashSet<SrsModelKey>();
        try (var rows = SystemCollections.SRS_REPLICA_CONTROL.on(database)
                .find(session, anchors(scope, chain).append("phase", new Document("$ne", "READY")))
                .projection(new Document("replayAnchor", 1)).iterator()) {
            while (rows.hasNext()) protectedKeys.add(checkpoint(rows.next().get("replayAnchor", Document.class)).model());
        }
        return protectedKeys;
    }

    private static Document anchors(CacheBusinessScope scope, String chain) {
        return new Document("_id.cacheIncarnation", scope.cacheIncarnation()).append("replayAnchor.chain", chain);
    }

    private <T> T transact(SrsReplicaId replica, boolean mutate, Function<ClientSession, T> action) {
        if (!scope.equals(replica.scope())) throw new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        return transact(mutate, action);
    }

    private <T> T transact(boolean mutate, Function<ClientSession, T> action) {
        requireActive.run();
        try (var session = client.startSession()) {
            T result = session.withTransaction(() -> {
                requireActive.run();
                var identity = new MongoCacheBusinessIdentity(database, scope);
                // A replica authorization must serialize with CACHE retirement, not merely observe READY.
                if (mutate) identity.admitMetadataWrite(session);
                else identity.requireReady(session);
                return action.apply(session);
            }, TRANSACTION);
            requireActive.run();
            return result;
        }
    }

    private SrsReplicaControl load(ClientSession session, SrsReplicaId replica) {
        Document key = id(replica);
        Document row = controls.find(session, new Document(ID, key)).first();
        return row == null ? null : decode(replica, key, row);
    }

    private static SrsReplicaControl decode(SrsReplicaId replica, Document key, Document row) {
        try {
            boolean assigned = Integer.valueOf(2).equals(row.get("formatVersion"));
            if (!row.keySet().equals(assigned ? TOPOLOGY_FIELDS : FIELDS)
                    || !assigned && !Integer.valueOf(1).equals(row.get("formatVersion"))
                    || !key.equals(row.get(ID))) throw unreadable(replica, "control", null);
            var write = row.get("write", Document.class);
            var anchor = row.get("replayAnchor", Document.class);
            return new SrsReplicaControl(replica, row.getString(COLLECTION), row.getLong(REVISION),
                    row.getLong("generation"), row.getLong("keyVersion"),
                    SrsReplicaControl.Phase.valueOf(row.getString("phase")), row.getString("writer"),
                    write == null ? null : new SrsReplicaControl.Write(write.getString("operation"), write.getLong("through")),
                    anchor == null ? null : checkpoint(anchor), row.getLong("catchUpThrough"),
                    row.getLong("acknowledgedThrough"),
                    assigned ? new SrsReplicaControl.Placement(row.getString("homeJob"), row.getString("activeJob")) : null);
        } catch (IllegalArgumentException | ClassCastException | NullPointerException bad) {
            throw unreadable(replica, "control", bad);
        }
    }

    private static Document document(SrsReplicaControl value) {
        var pending = value.pendingWrite();
        var anchor = value.replayAnchor();
        var topology = value.placement();
        var row = new Document(ID, id(value.id())).append("formatVersion", topology == null ? 1 : 2)
                .append(COLLECTION, value.collection()).append(REVISION, value.revision())
                .append("generation", value.generation()).append("keyVersion", value.keyVersion())
                .append("phase", value.phase().name()).append("writer", value.writer())
                .append("write", pending == null ? null : new Document("operation", pending.operation())
                        .append("through", pending.through()))
                .append("replayAnchor", anchor == null ? null : checkpoint(anchor))
                .append("catchUpThrough", value.catchUpThrough()).append("acknowledgedThrough", value.acknowledgedThrough());
        if (topology != null) row.append("homeJob", topology.homeJob()).append("activeJob", topology.activeJob());
        return row;
    }

    private static Document id(SrsReplicaId replica) {
        return new Document("clusterId", replica.scope().clusterId())
                .append("cacheIncarnation", replica.scope().cacheIncarnation())
                .append("sourceId", replica.sourceId()).append("database", replica.database())
                .append("schema", replica.schema()).append("table", replica.table())
                .append("captureBinding", replica.captureBinding());
    }

    private static Document checkpoint(SrsTableCheckpoint checkpoint) {
        SrsModelKey model = checkpoint.model();
        return new Document("chain", model.miningChainId()).append("table", model.table())
                .append("cacheIncarnation", model.cacheIncarnation()).append("epoch", model.captureEpoch())
                .append("modelVersion", model.modelVersion()).append("sequence", checkpoint.sequence());
    }

    private static SrsTableCheckpoint checkpoint(Document row) {
        return new SrsTableCheckpoint(new SrsModelKey(row.getString("chain"), row.getString("table"),
                row.getString("cacheIncarnation"), row.getLong("epoch"), row.getLong("modelVersion")),
                row.getLong("sequence"));
    }

    private static TapstateException unreadable(SrsReplicaId replica, String field, Throwable cause) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", replica.sourceId() + "/" + replica.table(), "field", field), cause);
    }
}
