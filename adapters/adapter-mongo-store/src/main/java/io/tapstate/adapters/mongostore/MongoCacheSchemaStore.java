package io.tapstate.adapters.mongostore;

import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.FindOneAndReplaceOptions;
import com.mongodb.client.model.ReturnDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.DiscoveredSourceModel;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.SchemaStore;
import io.tapstate.spi.store.SourceTable;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** The existing discovery writer/generation protocol, bound to one original CACHE domain. */
final class MongoCacheSchemaStore implements SchemaStore {
    private static final String REQUIRED_KEYS = "requiredUniqueKeys";
    private static final String WRITERS = "_writers";
    private static final String REVISION = "_revision";
    private static final String GENERATION = MongoSchemaStore.GENERATION;
    private static final String ORDER = "order";
    private static final String EVIDENCE_VERSION = "evidenceVersion";
    private static final String CONNECTION_ID = "connectionId";
    private static final long WRITE_LEASE_MILLIS = 300_000L;
    private static final int ATTEMPTS = 8;
    private static final int MAX_LOOKUP_TABLES = 8192;
    private static final int INSERT_BATCH = 64;
    private static final Set<String> PENDING = Set.of("_id", "cacheScope", WRITERS, REVISION);
    private static final Set<String> PUBLISHED = Set.of("_id", "cacheScope", WRITERS, REVISION, "modelVersion", "connectorId", "discoveredAt", GENERATION, "tableCount");
    private final MongoCacheMetadataAccess access;
    private final MongoCollection<Document> rows;
    private final boolean startPlanning;

    MongoCacheSchemaStore(MongoCacheMetadataAccess access) {
        this(access, false);
    }

    private final ModelWatchTiming watchTiming;

    MongoCacheSchemaStore(MongoCacheMetadataAccess access, boolean startPlanning) {
        this(access, startPlanning, ModelWatchTiming.DEFAULT);
    }

    MongoCacheSchemaStore(MongoCacheMetadataAccess access, boolean startPlanning, ModelWatchTiming watchTiming) {
        this.watchTiming = watchTiming;
        this.access = Objects.requireNonNull(access, "access");
        this.rows = access.collection.withWriteConcern(WriteConcern.MAJORITY.withJournal(true));
        this.startPlanning = startPlanning;
    }

    @Override public PublicationFeed watchPublications() {
        return new MongoSchemaPublicationFeed(rows, access, watchTiming);
    }

    @Override public void save(DiscoveredSourceModel discovered) {
        save(discovered, null);
    }

    @Override public void save(DiscoveredSourceModel discovered, Provenance provenance) {
        save(discovered, provenance, Map.of());
    }

    @Override public void save(DiscoveredSourceModel discovered, Provenance provenance, Map<String,String> validationModels) {
        Objects.requireNonNull(discovered, "discovered");
        String id = discovered.connectionId(); ownedKeys(id);
        String generation = UUID.randomUUID().toString();
        var tables = new ArrayList<Document>();
        for (int order = 0; order < discovered.model().tables().size(); order++) {
            var table = MongoSchemaStore.tableDocument(discovered.model().tables().get(order));
            String key = tableKey(id, generation, order);
            // Old Native readers round-trip the exact table body. Keep the optional evidence
            // outside their source-id range, published by the very same generation switch.
            Object evidence = table.remove(REQUIRED_KEYS);
            if (evidence != null) {
                tables.add(access.stamp(new Document("_id", "." + key).append(GENERATION, generation)
                        .append(ORDER, order).append(EVIDENCE_VERSION, 1)
                        .append("name", table.getString("name")).append(REQUIRED_KEYS, evidence)));
            }
            tables.add(access.stamp(table.append("_id", key).append(GENERATION, generation).append(ORDER, order)));
        }
        reserve(id, generation);
        try {
            // A schema may exceed one document or transaction budget. These rows remain unreachable.
            for (int at = 0; at < tables.size(); at += INSERT_BATCH) {
                List<Document> batch = List.copyOf(tables.subList(at, Math.min(at + INSERT_BATCH, tables.size())));
                access.writeBatch(id, () -> rows.insertMany(batch));
            }
            publish(discovered, generation, provenance, validationModels);
        } catch (RuntimeException failure) {
            try { release(id, generation); }
            catch (RuntimeException releaseFailure) { failure.addSuppressed(releaseFailure); }
            throw failure;
        }
        reclaim(id);
    }

    private void reserve(String id, String generation) {
        access.write(session -> {
            Document current = rows.find(session, new Document("_id", id)).first();
            if (current == null) {
                rows.insertOne(session, access.stamp(new Document("_id", id).append(WRITERS, new Document()).append(REVISION, 1L)));
            } else if (!access.inScope(current, id)) {
                // Explicit discovery rebuilds this derived envelope; old generation rows retain their scope.
                if (rows.replaceOne(session, new Document("_id", id).append("cacheScope", current.get("cacheScope")),
                        access.stamp(new Document("_id", id).append(WRITERS, new Document()).append(REVISION, 1L))).getMatchedCount() != 1) throw contention(id);
            } else { validate(current, id); }
            Document reserved = rows.find(session, new Document("_id", id)).first(); validate(reserved, id); incrementable(reserved, id);
            if (rows.updateOne(session, fence(reserved), new Document("$currentDate", new Document(WRITERS + "." + generation, true))
                    .append("$inc", new Document(REVISION, 1L))).getMatchedCount() != 1) throw contention(id);
            return null;
        });
    }

    private void publish(DiscoveredSourceModel discovered, String generation, Provenance provenance, Map<String,String> validationModels) {
        var versions = new Document();
        String id = discovered.connectionId();
        var tables = discovered.model().tables();
        var directory = new Document();
        boolean publishDirectory = provenance != null && tables.size() <= MAX_LOOKUP_TABLES;
        if (publishDirectory) {
            for (int order = 0; order < tables.size(); order++) {
                var name = tables.get(order).name();
                var hash = CanonicalHash.ofText(name);
                directory.merge(hash, order, (first, duplicate) -> -1);
                var version = validationModels.get(name);
                if (version != null && version.matches("[a-z0-9-]{1,128}:[0-9a-f]{64}")) versions.put(hash, version);
            }
        }
        access.write(session -> {
            Document current = current(session, id); if (current == null) throw contention(id);
            Document writers = new Document(current.get(WRITERS, Document.class));
            if (!writers.containsKey(generation)) throw contention(id);
            writers.remove(generation); incrementable(current, id);
            Document replacement = access.stamp(MongoSchemaStore.envelope(discovered, generation)
                    .append("tableCount", discovered.model().tables().size()).append(WRITERS, writers).append(REVISION, revision(current) + 1));
            Document displaced = rows.findOneAndReplace(session, fence(current), replacement,
                    new FindOneAndReplaceOptions().returnDocument(ReturnDocument.BEFORE));
            if (displaced == null) throw contention(id);
            // Configuration-scoped reads require provenance even when the optional ordinal index is too large.
            if (provenance != null) {
                var key = provenanceKey(id);
                var witness = access.stamp(new Document("_id", key).append(GENERATION, generation)
                        .append("configurationHash", provenance.configurationHash()).append("artifactHash", provenance.artifactHash())
                        .append("ordinals", directory));
                if (!versions.isEmpty()) witness.append("validationModels", versions);
                rows.replaceOne(session, new Document("_id", key), witness, new com.mongodb.client.model.ReplaceOptions().upsert(true));
            }
            return null;
        });
    }

    // An object key is outside every legacy string range and publication feed.
    private static Document provenanceKey(String id) {
        return new Document("discoverySource", id);
    }

    @Override public Optional<TableObservation> observedTable(String id, String name, Provenance expected,
                                                              java.time.Duration timeout) {
        ownedKeys(id);
        return access.read(timeout, session -> {
            var envelope = current(session, id);
            if (envelope == null || !envelope.containsKey(GENERATION)) return Optional.empty();
            var generation = envelope.getString(GENERATION);
            var witness = scoped(new Document("_id", provenanceKey(id)).append(GENERATION, generation)
                    .append("configurationHash", expected.configurationHash()).append("artifactHash", expected.artifactHash()));
            var hash = CanonicalHash.ofText(name);
            var projected = rows.find(session, witness).projection(new Document("_id", 0).append("ordinals." + hash, 1).append("validationModels." + hash, 1)).first();
            if (projected == null || !(projected.get("ordinals") instanceof Document ordinals)
                    || !ordinals.containsKey(hash)) return Optional.empty();
            var order = ordinals.getInteger(hash);
            if (order == -1) return Optional.empty();
            if (order < 0 || order >= envelope.getInteger("tableCount")) throw unreadable(id);
            String key = tableKey(id, generation, order);
            // Read the exact pair in one snapshot and keep the original aggregate response bound.
            var filter = scoped(new Document("_id", new Document("$in", List.of(key, "." + key))));
            var captured = rows.aggregate(session, List.of(new Document("$match", filter),
                    new Document("$project", capturedRow().append("bytes", new Document("$bsonSize", "$$ROOT"))),
                    new Document("$group", new Document("_id", null).append("bytes", new Document("$sum", "$bytes"))
                            .append("tables", new Document("$push", "$value"))),
                    new Document("$project", new Document("tables", new Document("$cond", List.of(
                            new Document("$lte", List.of("$bytes", 64 * 1024)), "$tables", List.of())))))).first();
            if (captured == null) throw unreadable(id);
            var tables = captured.getList("tables", Document.class);
            if (tables.isEmpty()) return Optional.empty();
            sortGenerationRows(id, tables);
            var pair = tables.iterator();
            var row = tableRow(id, generation, order, pair);
            if (pair.hasNext() || !name.equals(row.get("name"))) throw unreadable(id);
            var decoded = decodeTable(id, row);
            var version = projected.get("validationModels") instanceof Document versions ? versions.getString(hash) : null;
            return Optional.of(new TableObservation(decoded, generation, expected, version));
        });
    }

    private void release(String id, String generation) {
        access.write(session -> {
            Document current = current(session, id);
            if (current != null && current.get(WRITERS, Document.class).containsKey(generation)) {
                incrementable(current, id);
                if (rows.updateOne(session, fence(current), new Document("$unset", new Document(WRITERS + "." + generation, ""))
                        .append("$inc", new Document(REVISION, 1L))).getMatchedCount() != 1) throw contention(id);
            }
            return null;
        });
    }

    @Override public Optional<DiscoveredSourceModel> get(String id) {
        return access.read(session -> getInTransaction(session, id));
    }

    Optional<DiscoveredSourceModel> getInTransaction(ClientSession session, String id) {
        return readDiscovery(session, id, null);
    }

    @Override public Optional<DiscoveredSourceModel> getForConfiguration(String id, String configurationHash) {
        Objects.requireNonNull(configurationHash);
        return access.read(session -> readDiscovery(session, id, configurationHash));
    }

    private Optional<DiscoveredSourceModel> readDiscovery(ClientSession session, String id, String configurationHash) {
        Objects.requireNonNull(id, CONNECTION_ID);
        ownedKeys(id);
        // Read the envelope and its complete generation from the caller's CACHE snapshot.
        Document captured = startPlanning ? startRows(session, id) : null;
        Document envelope = captured == null ? current(session, id) : captured.get("envelope", Document.class);
        if (captured != null && envelope != null) {
            if (!access.inScope(envelope, id)) return Optional.empty();
            validate(envelope, id);
        }
        if (envelope == null || !envelope.containsKey(GENERATION)) return Optional.empty();
        String generation = envelope.getString(GENERATION);
        if (configurationHash != null) {
            var witness = scoped(new Document("_id", provenanceKey(id)).append(GENERATION, generation)
                    .append("configurationHash", configurationHash));
            if (rows.find(session, witness).projection(new Document("_id", 1)).first() == null)
                return Optional.empty();
        }
        if (captured != null) return decodeDiscovered(id, envelope, captured.getList("tables", Document.class).iterator());
        try (var cursor = rows.find(session, scoped(generationRows(id).append(GENERATION, generation)))
                .sort(generationOrder()).iterator()) {
            return decodeDiscovered(id, envelope, cursor);
        }
    }

    @Override public Map<String, DiscoveredSourceModel> getAll(Set<String> connectionIds) {
        Objects.requireNonNull(connectionIds, "connectionIds");
        if (connectionIds.isEmpty()) return Map.of();
        var ids = List.copyOf(connectionIds);
        if (ids.size() == 1) {
            String only = ids.getFirst();
            return get(only).map(model -> Map.of(only, model)).orElseGet(Map::of);
        }
        for (String id : ids) {
            Objects.requireNonNull(id, CONNECTION_ID);
            ownedKeys(id);
        }
        return access.read(session -> {
            var fallbackIds = new LinkedHashSet<String>();
            var envelopes = readBatchEnvelopes(session, ids, fallbackIds);
            var result = new LinkedHashMap<String, DiscoveredSourceModel>(ids.size());
            if (!envelopes.isEmpty()) {
                var rowsById = readBatchTableRows(session, envelopes, fallbackIds);
                for (var entry : envelopes.entrySet()) {
                    String id = entry.getKey();
                    if (fallbackIds.contains(id)) continue;
                    var tableRows = rowsById.getOrDefault(id, List.of());
                    decodeDiscovered(id, entry.getValue(), tableRows.iterator())
                            .ifPresent(model -> result.put(id, model));
                }
            }
            for (String fallbackId : fallbackIds) {
                if (!result.containsKey(fallbackId)) {
                    readPointInSession(session, fallbackId).ifPresent(model -> result.put(fallbackId, model));
                }
            }
            return Map.copyOf(result);
        });
    }

    private Optional<DiscoveredSourceModel> readPointInSession(ClientSession session, String id) {
        Document envelope = current(session, id);
        if (envelope == null || !envelope.containsKey(GENERATION)) return Optional.empty();
        String generation = envelope.getString(GENERATION);
        try (var cursor = rows.find(session, scoped(generationRows(id).append(GENERATION, generation)))
                .sort(generationOrder()).iterator()) {
            return decodeDiscovered(id, envelope, cursor);
        }
    }

    private Map<String, Document> readBatchEnvelopes(ClientSession session, List<String> ids, Set<String> fallbackIds) {
        var envelopes = new LinkedHashMap<String, Document>();
        for (int at = 0; at < ids.size(); at += INSERT_BATCH) {
            var slice = ids.subList(at, Math.min(at + INSERT_BATCH, ids.size()));
            // Ask the collection's own collation which requested IDs matched each envelope;
            // oversized or collation-aliased envelopes defer to point reads in the same snapshot.
            var projection = capturedRow().append("matched", new Document("$filter",
                    new Document("input", new Document("$literal", slice))
                            .append("as", "req")
                            .append("cond", new Document("$eq", List.of("$_id", "$$req")))));
            var pipeline = List.of(
                    new Document("$match", new Document("_id", new Document("$in", slice))),
                    new Document("$project", projection));
            try (var cursor = rows.aggregate(session, pipeline).iterator()) {
                while (cursor.hasNext()) {
                    collectBatchEnvelope(cursor.next(), envelopes, fallbackIds);
                }
            }
        }
        return envelopes;
    }

    private void collectBatchEnvelope(Document wrapped, Map<String, Document> envelopes, Set<String> fallbackIds) {
        boolean large = Boolean.TRUE.equals(wrapped.get("large"));
        Document row = large ? null : wrapped.get("value", Document.class);
        String id = row != null && row.get("_id") instanceof String key ? key : null;
        boolean exactMatch = classifyBatchMatches(wrapped.get("matched"), id, large, fallbackIds);
        if (!exactMatch || row == null || id == null || !access.inScope(row, id)) {
            return;
        }
        validate(row, id);
        if (row.containsKey(GENERATION)) {
            envelopes.put(id, row);
        }
    }

    private static boolean classifyBatchMatches(Object matchedRaw, String id, boolean large, Set<String> fallbackIds) {
        if (!(matchedRaw instanceof List<?> matched)) return false;
        boolean exactMatch = false;
        for (Object entry : matched) {
            if (!(entry instanceof String reqId)) continue;
            if (!large && reqId.equals(id)) {
                exactMatch = true;
            } else {
                fallbackIds.add(reqId);
            }
        }
        return exactMatch;
    }

    private Map<String, List<Document>> readBatchTableRows(ClientSession session, Map<String, Document> envelopes,
            Set<String> fallbackIds) {
        var rowsById = new LinkedHashMap<String, List<Document>>(envelopes.size());
        var entries = List.copyOf(envelopes.entrySet());
        for (int at = 0; at < entries.size(); at += 32) {
            readBatchTableSlice(session, entries.subList(at, Math.min(at + 32, entries.size())), rowsById, fallbackIds);
        }
        rowsById.forEach(MongoCacheSchemaStore::sortGenerationRows);
        return rowsById;
    }

    private void readBatchTableSlice(ClientSession session, List<Map.Entry<String, Document>> slice,
            Map<String, List<Document>> rowsById, Set<String> fallbackIds) {
        var branches = new ArrayList<Document>(slice.size() * 2);
        var sliceGenById = new LinkedHashMap<String, String>(slice.size());
        for (var entry : slice) {
            String id = entry.getKey();
            String generation = entry.getValue().getString(GENERATION);
            sliceGenById.put(id, generation);
            branches.add(new Document("_id", ownedKeys(id)).append(GENERATION, generation));
            branches.add(new Document("_id", keyRange("." + id)).append(GENERATION, generation));
        }
        try (var cursor = rows.find(session, scoped(new Document("$or", branches))).iterator()) {
            while (cursor.hasNext()) {
                Document row = cursor.next();
                String owner = ownerIdOfTableRow(row);
                String expectedGen = owner == null ? null : sliceGenById.get(owner);
                if (expectedGen == null || !expectedGen.equals(row.get(GENERATION))) {
                    sliceGenById.keySet().forEach(rowsById::remove);
                    fallbackIds.addAll(sliceGenById.keySet());
                    return;
                }
                rowsById.computeIfAbsent(owner, ignored -> new ArrayList<>()).add(row);
            }
        }
    }

    private static void sortGenerationRows(String id, List<Document> tableRows) {
        for (Document row : tableRows) {
            if (!(row.get(ORDER) instanceof Integer)) throw unreadable(id);
            Object evidence = row.get(EVIDENCE_VERSION);
            if (evidence != null && !(evidence instanceof Integer)) throw unreadable(id);
        }
        tableRows.sort(java.util.Comparator.<Document>comparingInt(row -> row.getInteger(ORDER))
                .thenComparing(row -> row.getInteger(EVIDENCE_VERSION),
                        java.util.Comparator.nullsLast(java.util.Comparator.reverseOrder())));
    }

    private static String ownerIdOfTableRow(Document row) {
        if (!(row.get("_id") instanceof String key) || key.isEmpty()) return null;
        int start = key.charAt(0) == '.' ? 1 : 0;
        int dot = key.indexOf('.', start);
        return dot > start ? key.substring(start, dot) : null;
    }

    private Document startRows(ClientSession session, String id) {
        var filter = scoped(generationRows(id))
                .append("$expr", new Document("$eq", List.of("$" + GENERATION, "$$generation")));
        var envelopeProjection = capturedRow();
        envelopeProjection.remove("_id");
        var captured = rows.aggregate(session, List.of(new Document("$match", new Document("_id", id)),
                new Document("$limit", 1),
                new Document("$project", new Document("envelope", envelopeProjection)),
                new Document("$lookup", new Document("from", rows.getNamespace().getCollectionName())
                        .append("let", new Document("generation", "$envelope.value." + GENERATION))
                        .append("pipeline", List.of(new Document("$match", filter), new Document("$sort", generationOrder()),
                                new Document("$limit", 129), new Document("$project", capturedRow())))
                        .append("as", "tables")))).first();
        if (captured == null) return new Document("envelope", null).append("tables", List.of());
        var envelope = captured.get("envelope", Document.class);
        var tables = captured.getList("tables", Document.class);
        if (Boolean.TRUE.equals(envelope.get("large")) || tables.size() > 128
                || tables.stream().anyMatch(row -> Boolean.TRUE.equals(row.get("large")))) return null;
        return new Document("envelope", envelope.get("value", Document.class))
                .append("tables", tables.stream().map(row -> row.get("value", Document.class)).toList());
    }

    private static Document capturedRow() {
        var size = new Document("$bsonSize", "$$ROOT");
        return new Document("_id", 0).append("large", new Document("$gt", List.of(size, 64 * 1024)))
                .append("value", new Document("$cond", java.util.Arrays.asList(
                        new Document("$lte", List.of(size, 64 * 1024)), "$$ROOT", null)));
    }

    Optional<DiscoveredSourceModel> decodeDiscovered(String id, Document envelope, java.util.Iterator<Document> rows) {
        if (!access.inScope(envelope, id)) return Optional.empty();
        validate(envelope, id);
        if (!envelope.containsKey(GENERATION)) return Optional.empty();
        String generation = envelope.getString(GENERATION);
        var tables = new ArrayList<Document>();
        while (rows.hasNext()) {
            var row = tableRow(id, generation, tables.size(), rows);
            decodeTable(id, row);
            tables.add(row);
        }
        if (tables.size() != envelope.getInteger("tableCount")) throw unreadable(id);
        try { return Optional.of(MongoSchemaStore.toDiscovered(envelope, tables)); }
        catch (TapstateException | IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(id); }
    }

    private Document tableRow(String id, String generation, int order, java.util.Iterator<Document> rows) {
        Document row = rows.next();
        String key = tableKey(id, generation, order);
        if (("." + key).equals(row.get("_id"))) {
            Document evidence = row;
            if (!access.inScope(evidence, id) || !generation.equals(evidence.get(GENERATION))
                    || !Integer.valueOf(order).equals(evidence.get(ORDER))
                    || !Integer.valueOf(1).equals(evidence.get(EVIDENCE_VERSION))
                    || !evidence.keySet().equals(Set.of("_id", GENERATION, ORDER, EVIDENCE_VERSION,
                            "name", REQUIRED_KEYS, "cacheScope")) || !rows.hasNext()) throw unreadable(id);
            row = rows.next();
            if (!Objects.equals(evidence.get("name"), row.get("name"))) throw unreadable(id);
            if (row.containsKey(REQUIRED_KEYS)) throw unreadable(id);
            row = new Document(row).append(REQUIRED_KEYS, evidence.get(REQUIRED_KEYS));
        } else if (row.containsKey(REQUIRED_KEYS)) throw unreadable(id);
        if (!access.inScope(row, id) || !Integer.valueOf(order).equals(row.get(ORDER))
                || !generation.equals(row.get(GENERATION)) || !key.equals(row.get("_id"))) throw unreadable(id);
        return row;
    }

    private SourceTable decodeTable(String id, Document row) {
        Document payload = access.payload(row);
        payload.remove("_id"); payload.remove(GENERATION); payload.remove(ORDER);
        try {
            var table = MongoSchemaStore.toTable(payload, id);
            if (!payload.equals(MongoSchemaStore.tableDocument(table))) throw unreadable(id);
            return table;
        } catch (TapstateException | IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw unreadable(id);
        }
    }

    private void reclaim(String id) {
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            Document observed = access.read(session -> {
                Document found = rows.aggregate(session, List.of(new Document("$match", new Document("_id", id)),
                        new Document("$set", new Document("_reclaimBefore", new Document("$subtract", List.of("$$NOW", WRITE_LEASE_MILLIS)))))).first();
                if (found == null || !access.inScope(found, id)) return null;
                Document clean = new Document(found); clean.remove("_reclaimBefore"); validate(clean, id); return found;
            });
            if (observed == null) return;
            Document original = new Document(observed); original.remove("_reclaimBefore");
            Date cutoff = observed.getDate("_reclaimBefore");
            var active = new Document(observed.get(WRITERS, Document.class));
            active.entrySet().removeIf(e -> ((Date) e.getValue()).compareTo(cutoff) <= 0);
            Set<String> protectedGenerations = new HashSet<>(active.keySet());
            if (observed.containsKey(GENERATION)) protectedGenerations.add(observed.getString(GENERATION));
            Set<String> garbage = access.read(session -> {
                var found = new HashSet<String>();
                try (var cursor = rows.find(session, scoped(generationRows(id)))
                        .projection(new Document(GENERATION, 1).append("cacheScope", 1)).iterator()) {
                    while (cursor.hasNext()) {
                        Document row = cursor.next();
                        if (!access.inScope(row, id)) throw unreadable(id);
                        Object value = row.get(GENERATION);
                        if (!(value instanceof String candidate) || !canonicalUuid(candidate)) throw unreadable(id);
                        if (!protectedGenerations.contains(candidate)) found.add(candidate);
                    }
                }
                return found;
            });
            boolean revoked = access.write(session -> {
                Document current = current(session, id);
                if (current == null || !current.equals(original)) return false;
                incrementable(current, id);
                return rows.updateOne(session, fence(current), new Document("$set", new Document(WRITERS, active))
                        .append("$inc", new Document(REVISION, 1L))).getMatchedCount() == 1;
            });
            if (revoked) {
                if (!garbage.isEmpty()) {
                    Document exact = scoped(generationRows(id).append(GENERATION, new Document("$in", List.copyOf(garbage))));
                    // Revocation won before deletion; a late writer cannot publish these exact UUIDs.
                    access.writeBatch(id, () -> rows.deleteMany(exact));
                }
                return;
            }
        }
    }

    private Document current(ClientSession session, String id) {
        Document row = rows.find(session, new Document("_id", id)).first();
        if (row == null || !access.inScope(row, id)) return null;
        validate(row, id); return row;
    }
    private Document scoped(Document filter) {
        Document scope = access.stamp(new Document()).get("cacheScope", Document.class);
        return new Document(filter).append("cacheScope.clusterId", scope.getString("clusterId"))
                .append("cacheScope.bindingVersion", scope.getLong("bindingVersion")).append("cacheScope.cacheIncarnation", scope.getString("cacheIncarnation"));
    }
    private static Document fence(Document current) { return new Document(current); }
    private static long revision(Document current) { return current.getLong(REVISION); }
    private static void incrementable(Document current, String id) { if (revision(current) >= Long.MAX_VALUE - 1) throw unreadable(id); }
    private static void validate(Document row, String id) {
        try {
            if (row == null || !id.equals(row.get("_id")) || !(row.get(REVISION) instanceof Long revision) || revision < 1 || revision == Long.MAX_VALUE
                    || !(row.get(WRITERS) instanceof Document writers)) throw unreadable(id);
            for (var writer : writers.entrySet()) if (!canonicalUuid(writer.getKey()) || !(writer.getValue() instanceof Date)) throw unreadable(id);
            if (!row.containsKey(GENERATION)) { if (!row.keySet().equals(PENDING)) throw unreadable(id); return; }
            if (!row.keySet().equals(PUBLISHED) || !Integer.valueOf(MongoSchemaStore.RESOLVED_TYPES).equals(row.get("modelVersion"))
                    || !(row.get("connectorId") instanceof String) || !(row.get("discoveredAt") instanceof Long)
                    || !(row.get("tableCount") instanceof Integer count) || count < 0 || !(row.get(GENERATION) instanceof String generation)
                    || !canonicalUuid(generation)) throw unreadable(id);
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(id); }
    }
    private static boolean canonicalUuid(String value) { try { return UUID.fromString(value).toString().equals(value); }
        catch (IllegalArgumentException invalid) { return false; } }
    private static Document generationRows(String id) {
        return new Document("$or", List.of(new Document("_id", ownedKeys(id)),
                new Document("_id", keyRange("." + id))));
    }

    private static Document generationOrder() {
        return new Document(ORDER, 1).append(EVIDENCE_VERSION, -1);
    }

    static Document ownedKeys(String id) {
        if (id.isEmpty() || id.indexOf('.') >= 0) throw new IllegalArgumentException("connectionId must be nonempty and must not contain '.'");
        return keyRange(id);
    }

    private static Document keyRange(String id) {
        return new Document("$gte", id + '.').append("$lt", id + '/');
    }
    private static String tableKey(String id, String generation, int order) { return id + '.' + generation + '.' + order; }
    private static TapstateException unreadable(String id) { return MongoCacheMetadataAccess.unreadable(id, "schema"); }
    private static TapstateException contention(String id) { return new TapstateException(IoError.SCHEMA_WRITE_CONTENTION, Map.of(CONNECTION_ID, id), null); }
}
