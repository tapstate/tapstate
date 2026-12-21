package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import org.bson.Document;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import com.mongodb.client.cursor.TimeoutMode;

/** Explicit metadata schema DDL, separate from ordinary facet opening and business READY publication. */
final class MongoCacheMetadataStructure {
    private static final List<SystemCollections> TABLES = List.of(SystemCollections.CACHE_SOURCE_SCHEMAS,
            SystemCollections.CACHE_CONNECTOR_CATALOG, SystemCollections.CACHE_CONNECTOR_SPECS,
            SystemCollections.CACHE_CONNECTION_TEST_RESULTS,
            SystemCollections.CACHE_DERIVED_SCHEMAS, SystemCollections.CACHE_PIPELINE_RATE_HISTORY);
    static final List<SystemCollections> BUSINESS_TABLES = java.util.stream.Stream.concat(TABLES.stream(), java.util.stream.Stream.of(
            SystemCollections.CACHE_WORKLOAD_CLAIMS, SystemCollections.CACHE_PIPELINE_STATE, SystemCollections.CACHE_PIPELINE_OBSERVATION,
            SystemCollections.SRS_EVENTS, SystemCollections.SRS_LOG_BOUNDS, SystemCollections.SRS_CHAINS, SystemCollections.SRS_MODELS,
            SystemCollections.SRS_MODEL_CONTEXTS, SystemCollections.SRS_CONSUMERS, SystemCollections.CACHE_SRS_CONSUMER_OFFSETS,
            SystemCollections.DIRECT_CHANNEL_OFFSETS, SystemCollections.DIRECT_BATCHES,
            SystemCollections.CACHE_CLUSTER_MEMBERSHIP, SystemCollections.CACHE_NEST_STATE, SystemCollections.CACHE_JOIN_FACTS,
            SystemCollections.CACHE_JOIN_DIMENSIONS, SystemCollections.CACHE_JOIN_INDEXES, SystemCollections.CACHE_JOIN_WRITERS,
            SystemCollections.CACHE_AGGREGATE_STATE, SystemCollections.CACHE_NEST_SHAPES, SystemCollections.CACHE_OPERATOR_CLEANUP,SystemCollections.CACHE_SINK_PREPARATIONS,
            SystemCollections.CACHE_SNAPSHOT_ORDERS,SystemCollections.CACHE_SNAPSHOT_COUNTS,
            SystemCollections.CACHE_NEST_WRITE_FENCES)).toList();
    private static final List<SystemCollections> NODE_METRICS_TABLES = List.of(
            SystemCollections.CACHE_PIPELINE_NODE_MINUTES, SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS);
    private static final List<SystemCollections> RETAINED_OPERATOR_TABLES = List.of(
            SystemCollections.CACHE_AGGREGATE_STATE, SystemCollections.CACHE_NEST_WRITE_FENCES);
    static final List<SystemCollections> JOIN_RESULTS = List.of(SystemCollections.CACHE_JOIN_RESULTS,
            SystemCollections.CACHE_JOIN_PROGRESS, SystemCollections.CACHE_JOIN_REPLAY,
            SystemCollections.CACHE_JOIN_TARGET_OWNERS);
    static final List<SystemCollections> NEST_LOAD_TABLES = List.of(
            SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS, SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY);
    static final List<SystemCollections> SRS_LOG_MANAGEMENT_TABLES = List.of(
            SystemCollections.SRS_LOG_DAILY, SystemCollections.SRS_LOG_GAPS, SystemCollections.SRS_BATCH_CHECKPOINTS);
    private static final SystemCollections.IndexSpec FILE_NAMES = new SystemCollections.IndexSpec(
            List.of("filename", "uploadDate"), false, "filename_1_uploadDate_1");
    private static final SystemCollections.IndexSpec CHUNK_ORDER = new SystemCollections.IndexSpec(
            List.of("files_id", "n"), true, "files_id_1_n_1");
    private final MongoDatabase database;
    private final Duration retention;

    MongoCacheMetadataStructure(MongoDatabase database, Duration retention) {
        this.database = Objects.requireNonNull(database, "database"); this.retention = requireRetention(retention);
    }

    static Duration requireRetention(Duration retention) {
        if (retention == null || retention.isNegative() || retention.isZero() || retention.getNano() != 0)
            throw new TapstateException(StoreError.INVALID_HISTORY_RETENTION, Map.of(), null);
        return retention;
    }

    /**
     * Called only by controlled business preparation in its original LOCAL-read DDL transaction.
     * The caller owns authorization, same-client session, commit and READY publication. Existing complete
     * structures are only verified; a partial set is unknown and is never repaired by this helper.
     */
    void prepareInTransaction(ClientSession session, Runnable requireActive) {
        prepareInTransaction(session, requireActive, java.util.stream.Stream.concat(TABLES.stream(),
                java.util.stream.Stream.of(SystemCollections.CACHE_CONNECTOR_ARTIFACTS)).toList());
    }

    void prepareBusinessInTransaction(ClientSession session, Runnable requireActive) {
        var tables = new java.util.ArrayList<>(BUSINESS_TABLES);
        tables.add(SystemCollections.CACHE_PIPELINE_RUN_PROGRESS);
        tables.add(SystemCollections.SRS_REPLICA_CONTROL);
        tables.addAll(JOIN_RESULTS);
        tables.addAll(SRS_LOG_MANAGEMENT_TABLES);
        tables.addAll(NEST_LOAD_TABLES);
        tables.add(SystemCollections.SRS_CDC_CAPABILITIES);
        prepareInTransaction(session, requireActive, tables);
    }

    void prepareJoinResults(ClientSession session, Runnable active) {
        prepareInTransaction(session, active, JOIN_RESULTS);
    }

    boolean hasJoinResults() {
        var found = collections(names(JOIN_RESULTS));
        if (!found.isEmpty() && found.size() != JOIN_RESULTS.size()) throw unreadable("join-results");
        return !found.isEmpty();
    }

    boolean hasNestLoadTables() {
        var found = collections(names(NEST_LOAD_TABLES));
        if (!found.isEmpty() && found.size() != NEST_LOAD_TABLES.size()) throw unreadable("nest-full-load");
        return !found.isEmpty();
    }

    void prepareNestLoadsInTransaction(ClientSession session, Runnable active) {
        prepareInTransaction(session, active, NEST_LOAD_TABLES);
    }

    boolean hasSrsReplicaControls() {
        return !collections(Set.of(SystemCollections.SRS_REPLICA_CONTROL.collectionName())).isEmpty();
    }

    void prepareSrsReplicaControlsInTransaction(ClientSession session, Runnable requireActive) {
        var control = SystemCollections.SRS_REPLICA_CONTROL;
        prepareInTransaction(session, requireActive, List.of(control));
    }

    boolean hasSrsLogManagement() {
        var required = names(SRS_LOG_MANAGEMENT_TABLES);
        return collections(required).keySet().equals(required);
    }

    void prepareSrsLogManagementInTransaction(ClientSession session, Runnable requireActive) {
        var existing = collections(names(SRS_LOG_MANAGEMENT_TABLES));
        var missing = SRS_LOG_MANAGEMENT_TABLES.stream()
                .filter(table -> !existing.containsKey(table.collectionName())).toList();
        if (!missing.isEmpty()) prepareInTransaction(session, requireActive, missing);
    }

    void prepareSrsCapabilityStorage(com.mongodb.client.MongoClient client,
            io.tapstate.spi.store.CacheBusinessScope scope, Runnable active) {
        var table = SystemCollections.SRS_CDC_CAPABILITIES;
        var namespaces = MongoStructureInspection.namespaces(List.of(table), List.of(table), retention);
        var budget = new MongoReadBudget(Duration.ofSeconds(20));
        var observed = StoreIo.call(() -> MongoCollectionMetadata.matching(
                budget.database(database), List.of(table.collectionName()), true));
        var differences = MongoStructureInspection.inspect(database, namespaces, budget, observed);
        if (differences.isEmpty()) return;
        var difference = differences.getFirst();
        boolean create = difference.problem() == MongoStructureInspection.Problem.COLLECTION_MISSING;
        if (differences.size() != 1 || !(create || missingSrsRangeIndex(difference))) throw unreadable(table.collectionName());
        StoreIo.run(() -> {
            try (var session = client.startSession()) {
                session.withTransaction(() -> {
                    active.run();
                    new MongoCacheBusinessIdentity(database, scope).admitMetadataWrite(session);
                    if (create) {
                        table.prepareCollectionOn(database, session);
                        IndexEnsure.createInTransaction(session, table.indexTargetOn(database), table.indexes().getFirst());
                    }
                    active.run();
                    return null;
                }, com.mongodb.TransactionOptions.builder().readConcern(com.mongodb.ReadConcern.LOCAL)
                        .writeConcern(com.mongodb.WriteConcern.MAJORITY.withJournal(true)).build());
                if (!create) {
                    active.run();
                    restoreSrsRangeIndex(session, table, observed.getFirst());
                }
            }
        });
    }

    static boolean missingSrsRangeIndex(MongoStructureInspection.Difference difference) {
        var table = SystemCollections.SRS_CDC_CAPABILITIES;
        return table.collectionName().equals(difference.collection())
                && difference.problem() == MongoStructureInspection.Problem.INDEX_MISSING
                && table.indexes().getFirst().indexName().equals(difference.index()) && !difference.requiresSupport();
    }

    private void restoreSrsRangeIndex(ClientSession session, SystemCollections table, Document observed) {
        // MongoDB builds indexes on retained collections outside transactions. Pin this command to
        // the inspected collection so a concurrent drop or replacement cannot redirect the DDL.
        var info = observed.toBsonDocument(Document.class, database.getCodecRegistry()).getDocument("info");
        var uuid = info.getBinary("uuid", null);
        if (uuid == null) throw unreadable(table.collectionName());
        var index = table.indexes().getFirst();
        var command = new Document("createIndexes", table.collectionName()).append("collectionUUID", uuid)
                .append("indexes", List.of(new Document("key", index.keyDocument()).append("name", index.indexName())))
                .append("writeConcern", com.mongodb.WriteConcern.MAJORITY.withJournal(true).asDocument());
        if (database.runCommand(session, command).containsKey("writeConcernError"))
            throw new com.mongodb.MongoException(64, "evidence index build was not acknowledged by a majority");
    }

    void prepareClusterHistoryInTransaction(ClientSession session, Runnable requireActive) {
        if (!collections(names(MongoCacheClusterHistory.TABLES)).isEmpty()) throw unreadable("cluster-history");
        prepareInTransaction(session, requireActive, MongoCacheClusterHistory.TABLES);
    }

    void verifyClusterHistory() { verify(MongoCacheClusterHistory.TABLES); }

    boolean hasPipelineRunProgress() {
        return !collections(Set.of(SystemCollections.CACHE_PIPELINE_RUN_PROGRESS.collectionName())).isEmpty();
    }

    void preparePipelineRunProgressInTransaction(ClientSession session, Runnable requireActive) {
        prepareInTransaction(session, requireActive, List.of(SystemCollections.CACHE_PIPELINE_RUN_PROGRESS));
    }

    boolean hasNodeMetrics() {
        return !collections(names(NODE_METRICS_TABLES)).isEmpty();
    }

    void prepareNodeMetricsInTransaction(ClientSession session, Runnable requireActive) {
        prepareInTransaction(session, requireActive, NODE_METRICS_TABLES);
    }

    void verifyNodeMetrics(LongSupplier remainingMillis) {
        verify(NODE_METRICS_TABLES, remainingMillis);
    }

    /** The reset inventory already established which of the four history namespaces survived. */
    void prepareMissingHistoryInTransaction(ClientSession session, Set<String> retained, Runnable active) {
        var missing = MongoCacheClusterHistory.TABLES.stream()
                .filter(table -> !retained.contains(table.collectionName())).toList();
        prepareInTransaction(session, active, missing);
    }

    private void prepareInTransaction(ClientSession session, Runnable requireActive, List<SystemCollections> tables) {
        Objects.requireNonNull(session, "session"); Objects.requireNonNull(requireActive, "requireActive");
        if (!session.hasActiveTransaction()) throw new IllegalStateException("metadata preparation requires its owner's transaction");
        requireActive.run();
        var existing = collections(names(tables));
        if (!existing.isEmpty()) { verify(tables); requireActive.run(); return; }
        for (var table : tables) {
            requireActive.run();
            if (table == SystemCollections.CACHE_CONNECTOR_ARTIFACTS) {
                table.prepareGridFsCollectionsOn(database, session);
                IndexEnsure.createInTransaction(session, table.indexTargetOn(database), FILE_NAMES);
                IndexEnsure.createInTransaction(session, table.chunksOn(database), CHUNK_ORDER);
            } else table.prepareCollectionOn(database, session);
            for (var index : indexes(table)) IndexEnsure.createInTransaction(session, table.indexTargetOn(database), index);
        }
        requireActive.run();
    }

    boolean hasRetainedOperatorStructures() {
        var names = names(RETAINED_OPERATOR_TABLES);
        return collections(names).keySet().equals(names);
    }

    void prepareRetainedOperatorStructuresInTransaction(ClientSession session,
            io.tapstate.spi.store.CacheBusinessScope scope, Runnable requireActive) {
        var existing = collections(names(RETAINED_OPERATOR_TABLES));
        var missing = RETAINED_OPERATOR_TABLES.stream()
                .filter(table -> !existing.containsKey(table.collectionName())).toList();
        if (missing.isEmpty()) return;
        verify(BUSINESS_TABLES.stream().filter(table -> !missing.contains(table)).toList());
        if (missing.contains(SystemCollections.CACHE_AGGREGATE_STATE)) {
            var referenced = new Document("_id.clusterId", scope.clusterId()).append("_id.bindingVersion", scope.bindingVersion())
                    .append("_id.cacheIncarnation", scope.cacheIncarnation())
                    .append("placements.resource", io.tapstate.spi.store.OperatorPlacement.Resource.AGGREGATE_STATE.name());
            if (SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session, referenced)
                    .projection(new Document("_id", 1)).first() != null) throw unreadable("collections");
        }
        prepareInTransaction(session, requireActive, missing);
    }

    void prepareLegacyConnectorArtifactsInTransaction(ClientSession session, Runnable requireActive) {
        prepareInTransaction(session, requireActive, List.of(SystemCollections.CACHE_CONNECTOR_ARTIFACTS));
    }

    /** Load-only validation: neither missing collections nor missing or changed indexes cause DDL. */
    void verify() { verify(TABLES); }

    void verifyBusiness() { verify(BUSINESS_TABLES); }

    void verifyRetainedBusiness() { verify(BUSINESS_TABLES, null, true); }

    void verifyLegacyBusiness() {
        var nestFences = SystemCollections.CACHE_NEST_WRITE_FENCES;
        if (collections(Set.of(nestFences.collectionName())).isEmpty())
            verify(BUSINESS_TABLES.stream().filter(table -> table != nestFences).toList());
        else verifyBusiness();
    }

    void verifyFacet(SystemCollections table) { verifyFacet(table, null); }

    void verifyFacet(SystemCollections table, LongSupplier remainingMillis) {
        if (Objects.requireNonNull(table, "table").database() != SystemCollections.Database.CACHE) throw new IllegalArgumentException("not a CACHE resource");
        verify(List.of(table), remainingMillis);
    }

    static final List<SystemCollections> SRS_TABLES = List.of(
            SystemCollections.CACHE_WORKLOAD_CLAIMS, SystemCollections.SRS_CHAINS,
            SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS, SystemCollections.SRS_EVENTS,
            SystemCollections.SRS_LOG_BOUNDS, SystemCollections.SRS_CONSUMERS, SystemCollections.CACHE_SRS_CONSUMER_OFFSETS);

    static final List<SystemCollections> DIRECT_TABLES = List.of(
            SystemCollections.CACHE_WORKLOAD_CLAIMS, SystemCollections.DIRECT_CHANNEL_OFFSETS,
            SystemCollections.DIRECT_BATCHES);

    void verifySrs() { verify(SRS_TABLES); }

    /** Verifies each distinct CACHE collection once outside any open transaction. */
    void verifyAll(java.util.Collection<SystemCollections> tables) {
        verify(List.copyOf(new LinkedHashSet<>(tables)));
    }

    private static void requireNamespaces(Set<String> required, Map<String, Document> existing) {
        if (!existing.keySet().equals(required)) throw unreadable("collections");
        for (var description : existing.values()) {
            if (!"collection".equals(description.get("type"))) throw unreadable("collection-type");
            Document options = description.get("options", Document.class);
            if (options != null && (Boolean.TRUE.equals(options.get("capped")) || options.containsKey("timeseries")))
                throw unreadable("collection-options");
        }
    }

    static boolean simpleCollations(MongoDatabase database, List<SystemCollections> tables) {
        var names = tables.stream().map(SystemCollections::collectionName).toList();
        var found = MongoCollectionMetadata.matching(database, names);
        // An absent optional collection has no collation and contributes no rows.
        return found.stream().allMatch(row -> {
            var options = row.get("options", Document.class);
            return options == null || !options.containsKey("collation")
                    || "simple".equals(options.get("collation", Document.class).get("locale"));
        });
    }

    void verifyObservation() {
        verify(List.of(SystemCollections.CACHE_SNAPSHOT_COUNTS, SystemCollections.CACHE_PIPELINE_OBSERVATION, SystemCollections.CACHE_SOURCE_SCHEMAS));
    }

    void verifyDirect() {
        verify(List.of(SystemCollections.CACHE_WORKLOAD_CLAIMS,SystemCollections.DIRECT_CHANNEL_OFFSETS,SystemCollections.DIRECT_BATCHES));
    }

    private void verify(List<SystemCollections> tables) { verify(tables, null); }

    private void verify(List<SystemCollections> tables, LongSupplier remainingMillis) {
        verify(tables, remainingMillis, false);
    }

    private void verify(List<SystemCollections> tables, LongSupplier remainingMillis, boolean retainedStartup) {
        StoreIo.run(() -> {
            var required = names(tables);
            var existing = collections(required, remainingMillis);
            requireNamespaces(required, existing);
            for (var table : tables) {
                var rows = readIndexes(table.indexTargetOn(metadataDatabase(remainingMillis)), remainingMillis != null);
                verifyId(rows);
                var declaredIndexes = indexes(table);
                for (var index : declaredIndexes) {
                    boolean deferRetention = retainedStartup && table == SystemCollections.CACHE_PIPELINE_RATE_HISTORY
                            && index.keys().equals(List.of("observedAt"));
                    verifyIndex(rows, index, deferRetention);
                }
                var declaredTtl = declaredIndexes.stream().filter(index -> index.expireAfterSeconds() != null)
                        .map(SystemCollections.IndexSpec::indexName).toList();
                if (rows.stream().anyMatch(row -> row.containsKey("expireAfterSeconds")
                        && !declaredTtl.contains(row.get("name")))) throw unreadable("ttl-index");
                if (table == SystemCollections.CACHE_CONNECTOR_ARTIFACTS) {
                    verifyIndex(rows, FILE_NAMES, false);
                    var chunks = readIndexes(table.chunksOn(metadataDatabase(remainingMillis)), remainingMillis != null);
                    verifyId(chunks); verifyIndex(chunks, CHUNK_ORDER, false);
                    if (chunks.stream().anyMatch(row -> row.containsKey("expireAfterSeconds"))) throw unreadable("ttl-index");
                }
            }
        });
    }

    private Map<String, Document> collections() { return collections(names()); }

    private MongoDatabase metadataDatabase(LongSupplier remainingMillis) {
        return remainingMillis == null ? database : database.withTimeout(remainingMillis.getAsLong(), TimeUnit.MILLISECONDS);
    }

    private static List<Document> readIndexes(MongoCollection<Document> collection, boolean bounded) {
        var indexes = collection.listIndexes();
        if (bounded) indexes.timeoutMode(TimeoutMode.CURSOR_LIFETIME);
        return indexes.into(new ArrayList<>());
    }

    private Map<String, Document> collections(Set<String> required) { return collections(required, null); }

    private Map<String, Document> collections(Set<String> required, LongSupplier remainingMillis) {
        var result = new java.util.LinkedHashMap<String, Document>();
        for (Document row : MongoCollectionMetadata.matching(metadataDatabase(remainingMillis), required, remainingMillis != null)) {
            String name = row.getString("name");
            if (result.put(name, row) != null) throw unreadable("collections");
        }
        return result;
    }
    private static Set<String> names() { return names(TABLES); }
    private static Set<String> names(List<SystemCollections> tables) {
        var names = new LinkedHashSet<String>(); tables.forEach(table -> names.addAll(table.physicalNames())); return names;
    }
    private List<SystemCollections.IndexSpec> indexes(SystemCollections table) {
        if (table == SystemCollections.CACHE_PIPELINE_RATE_HISTORY) return List.of(
                new SystemCollections.IndexSpec(List.of("observedAt"), false, retention.toSeconds()), table.indexes().get(1));
        return table.indexes();
    }
    private static void verifyId(List<Document> rows) {
        Document id = rows.stream().filter(row -> "_id_".equals(row.get("name"))).findFirst().orElseThrow(() -> unreadable("id-index"));
        if (!new Document("_id", 1).equals(id.get("key")) || Boolean.TRUE.equals(id.get("hidden")) || Boolean.TRUE.equals(id.get("sparse"))
                || id.containsKey("partialFilterExpression") || id.containsKey("expireAfterSeconds")) throw unreadable("id-index");
    }
    private static void verifyIndex(List<Document> rows, SystemCollections.IndexSpec index, boolean deferRetention) {
        Document found = rows.stream().filter(row -> index.indexName().equals(row.get("name"))).findFirst().orElseThrow(() -> unreadable("index"));
        var keys = new Document(); index.keys().forEach(key -> keys.append(key, 1));
        Object ttl = found.get("expireAfterSeconds");
        if (!keys.equals(found.get("key")) || Boolean.TRUE.equals(found.get("unique")) != index.unique()
                || Boolean.TRUE.equals(found.get("hidden")) || Boolean.TRUE.equals(found.get("sparse"))
                || !java.util.Objects.equals(found.get("partialFilterExpression"),
                        index.partialFilterJson() == null ? null : Document.parse(index.partialFilterJson()))) throw unreadable("index");
        if (index.expireAfterSeconds() == null) { if (ttl != null) throw unreadable("index"); }
        else {
            if (!(ttl instanceof Long || ttl instanceof Integer)) throw unreadable("index");
            long seconds = ((Number) ttl).longValue();
            if (deferRetention && seconds > 0) return;
            if (seconds != index.expireAfterSeconds()) throw new TapstateException(StoreError.HISTORY_RETENTION_MISMATCH,
                    Map.of("configuredSeconds", index.expireAfterSeconds(), "storedSeconds", seconds), null);
        }
    }
    private static TapstateException unreadable(String field) { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cache-metadata", "field", field), null); }
}
