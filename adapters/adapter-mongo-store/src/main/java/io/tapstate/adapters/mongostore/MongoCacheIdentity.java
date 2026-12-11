package io.tapstate.adapters.mongostore;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoException;
import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.IoError;
import org.bson.Document;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Consumer;

/** Cache identity and schema facts only; no configuration key, user, membership or business state is opened. */
final class MongoCacheIdentity {
    static final int AUTH_VERSION = 1;
    static final String PREPARING = "PREPARING";
    static final String READY = "READY";
    private static final String AUTH_PHASE = "authPhase";
    private static final String AUTH_PREPARATION_ID = "authPreparationId";
    private static final String AUTH_WRITE_FENCE = "authWriteFence";
    private static final String CLUSTER_ID = "cluster";
    private static final String OPERATION_ID = "operationId";
    private static final String EPOCH_FIELD = "epoch";
    private static final String IDENTITY_FIELD = "identity";
    private static final String SCHEMA_FIELD = "schema";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder()
            .readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final TransactionOptions PREPARATION = TransactionOptions.builder()
            .readConcern(ReadConcern.LOCAL).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoCollection<Document> identity;
    private final MongoCollection<Document> schemas;
    private final CacheAuthScope expected;

    MongoCacheIdentity(MongoClient client, MongoDatabase database, CacheAuthScope expected) {
        this.client = Objects.requireNonNull(client, "client");
        this.database = Objects.requireNonNull(database, "database");
        this.identity = SystemCollections.CACHE_IDENTITY.on(database);
        this.schemas = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database);
        this.expected = Objects.requireNonNull(expected, "expected");
    }

    CacheAuthScope scope() { return expected; }

    void verifyValidationMaintenance(io.tapstate.spi.store.CacheBusinessScope business, String operation, boolean configurationComplete) {
        transaction(session -> {
            requireReady(session); new MongoCacheBusinessIdentity(database, business).requireValidationPreparation(session, operation);
            var row = schemas.find(session, new Document("_id", "business")).first();
            if (row.containsKey("validation")) {
                var marker = requireValidationOperation(row, business, operation);
                if (configurationComplete && READY.equals(marker.get("phase"))) return null;
            } else {
                MongoValidationSchema.requireAbsent(database, MongoValidationSchema.CACHE);
                if (SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session, new Document("_id.clusterId", business.clusterId())
                        .append("_id.resourceType", io.tapstate.spi.store.WorkloadClaimType.VALIDATION.name()))
                        .projection(new Document("_id", 0).append("found", new Document("$literal", true))).limit(1).first() != null) throw refused();
            }
            requireStoppedClaims(session, business); return null;
        });
    }

    void verifyStoppedValidationMaintenance(io.tapstate.spi.store.CacheBusinessScope business, String originalOperation) {
        transaction(session -> {
            requireReady(session); new MongoCacheBusinessIdentity(database, business).requireValidationPreparation(session, originalOperation);
            requireValidationOperation(schemas.find(session, new Document("_id", "business")).first(), business, originalOperation);
            requireStoppedClaims(session, business); return null;
        });
    }

    void verifyStoppedBusiness(io.tapstate.spi.store.CacheBusinessScope business) {
        transaction(session -> {
            requireReady(session);
            new MongoCacheBusinessIdentity(database, business).requireReady(session);
            requireStoppedClaims(session, business);
            return null;
        });
    }

    void requireStoppedClaims(ClientSession session, io.tapstate.spi.store.CacheBusinessScope business) {
        var unsafe = new Document("_id.clusterId", business.clusterId()).append("$or", java.util.List.of(
                new Document("leaseUntil", java.util.Date.from(io.tapstate.spi.store.ProcessNodeSession.PROCESS_OWNED)),
                new Document("leaseUntil", new Document("$not", new Document("$type", "date"))),
                new Document("$expr", new Document("$gt", java.util.List.of("$leaseUntil", "$$NOW")))));
        if (SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session, unsafe)
                .projection(new Document("_id", 0).append("unsafe", new Document("$literal", true))).limit(1).first() != null) throw refused();
    }

    /** Offline business-schema preparation retains the original authentication and CACHE identities. */
    void prepareValidationSchema(io.tapstate.spi.store.CacheBusinessScope business, String operation, Runnable active) {
        beginValidationSchema(business, operation, active);
        StoreIo.run(() -> {
            try (var session = client.startSession()) {
                session.withTransaction(() -> {
                    active.run(); requireReady(session);
                    var row = schemas.find(session, new Document("_id", "business")).first();
                    var marker = requireValidationOperation(row, business, operation);
                    if (READY.equals(marker.get("phase"))) return null;
                    requireStoppedClaims(session, business);
                    fence(session);
                    MongoValidationSchema.requireAbsent(database, MongoValidationSchema.CACHE);
                    MongoValidationSchema.create(session, database, MongoValidationSchema.CACHE);
                    if (schemas.updateOne(session, new Document("_id", "business").append("installedVersion", row.get("installedVersion")).append("validation", marker),
                            new Document("$set", new Document("validation", MongoValidationSchema.marker(operation, READY, 0, business)))).getMatchedCount() != 1)
                        throw refused();
                    active.run(); return null;
                }, PREPARATION);
            }
        });
        MongoValidationSchema.requireReady(database, false);
        MongoValidationSchema.verify(database, MongoValidationSchema.CACHE);
    }

    /** The retained first transaction is also the continuation boundary after an interrupted upgrade. */
    void beginValidationSchema(io.tapstate.spi.store.CacheBusinessScope business, String operation, Runnable active) {
        var currentScope = new io.tapstate.spi.store.CacheBusinessScope(expected.clusterId(), expected.bindingVersion(), expected.cacheIncarnation());
        if (!currentScope.equals(business)) throw refused();
        transaction(session -> {
            active.run(); requireReady(session);
            var row = schemas.find(session, new Document("_id", "business")).first();
            if (row != null && (Integer.valueOf(1).equals(row.get("installedVersion"))
                    || MongoCacheClusterRecoveryPreparation.published(row)) && !row.containsKey("validation")) {
                new MongoCacheBusinessIdentity(database, business).requireAdmissionState(session);
                fence(session);
                requireStoppedClaims(session, business);
                MongoValidationSchema.requireAbsent(database, MongoValidationSchema.CACHE);
                if (SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session, new Document("_id.clusterId", business.clusterId())
                        .append("_id.resourceType", io.tapstate.spi.store.WorkloadClaimType.VALIDATION.name())).limit(1).first() != null) throw refused();
                int version = MongoCacheClusterRecoveryPreparation.published(row) ? MongoCacheClusterRecoveryPreparation.VERSION : 2;
                if (schemas.updateOne(session, row, new Document("$set", new Document("installedVersion", version)
                        .append("validation", MongoValidationSchema.marker(operation, PREPARING, 0, business)))).getMatchedCount() != 1) throw refused();
            } else requireValidationOperation(row, business, operation);
            active.run(); return null;
        });
    }

    private static Document requireValidationOperation(Document row, io.tapstate.spi.store.CacheBusinessScope scope, String operation) {
        var marker = MongoValidationSchema.cacheMarker(row);
        if (!operation.equals(marker.get(OPERATION_ID)) || !scope.equals(MongoValidationSchema.scope(marker)) || marker.getLong("initializedPipelines") != 0)
            throw refused();
        return marker;
    }
    <T> T transaction(Function<ClientSession, T> operation) {
        return MongoStructureFailureScope.call(client, null, () -> StoreIo.call(() -> rawTransaction(operation)));
    }

    <T> T transaction(MongoReadBudget budget, Function<ClientSession, T> operation) {
        return budget.transaction(client, operation);
    }

    private <T> T rawTransaction(Function<ClientSession, T> operation) {
        try (var session = client.startSession()) {
            return session.withTransaction(() -> {
                MongoStructureFailureScope.beginCallback();
                return operation.apply(session);
            }, TRANSACTION);
        }
    }

    void requireReady(ClientSession session) {
        Document row = requireIdentity(session);
        if (!READY.equals(row.get(AUTH_PHASE))) throw fenced();
        requireSchema(session, READY, AUTH_VERSION, row.getString(AUTH_PREPARATION_ID));
    }

    void requireRequestReady(MongoReadBudget budget) {
        if (MongoValidationClaimObservation.lacksSnapshotRead(client)) {
            transaction(budget, session -> { requireReady(session); return null; });
            return;
        }
        StoreIo.run(() -> {
            budget.requireRemaining();
            var selected = budget.database(database).withReadConcern(ReadConcern.SNAPSHOT);
            var row = SystemCollections.CACHE_IDENTITY.on(selected).aggregate(java.util.List.of(
                    new Document("$match", new Document("_id", CLUSTER_ID)),
                    new Document("$project", new Document(IDENTITY_FIELD, "$$ROOT")),
                    new Document("$lookup", new Document("from", schemas.getNamespace().getCollectionName())
                            .append("pipeline", java.util.List.of(new Document("$match", new Document("_id", "auth")),
                                    new Document("$limit", 2)))
                            .append("as", SCHEMA_FIELD)))).first();
            if (row != null) {
                var records = row.getList(SCHEMA_FIELD, Document.class);
                if (!CLUSTER_ID.equals(row.get(IDENTITY_FIELD, Document.class).get("_id"))
                        || records.size() > 1 || (!records.isEmpty() && !"auth".equals(records.getFirst().get("_id")))) {
                    transaction(budget, session -> { requireReady(session); return null; });
                    return;
                }
            }
            var markers = row == null ? java.util.List.<Document>of() : row.getList(SCHEMA_FIELD, Document.class);
            requireRequestReady(row == null ? null : row.get(IDENTITY_FIELD, Document.class),
                    markers.isEmpty() ? null : markers.getFirst());
            budget.requireRemaining();
        });
    }

    /** Validates pre-loaded identity and auth schema documents inside a read-only request snapshot. */
    void requireRequestReady(Document identityRow, Document schemaRow) {
        Document admitted = checkedIdentity(identityRow);
        if (!READY.equals(admitted.get(AUTH_PHASE))) throw fenced();
        requireSchema(schemaRow, READY, AUTH_VERSION, admitted.getString(AUTH_PREPARATION_ID));
    }

    /** Every security-changing request competes with generation publication on this same cache document. */
    void fence(ClientSession session) {
        Document row = requireIdentity(session);
        if (!READY.equals(row.get(AUTH_PHASE))) throw fenced();
        requireSchema(session, READY, AUTH_VERSION, row.getString(AUTH_PREPARATION_ID));
        long counter = row.getLong(AUTH_WRITE_FENCE);
        if (identity.updateOne(session, scopeFilter(expected).append(AUTH_PHASE, READY).append(AUTH_WRITE_FENCE, counter),
                new Document("$inc", new Document(AUTH_WRITE_FENCE, 1L))).getMatchedCount() != 1) {
            throw new IllegalStateException("cache authentication identity changed within its transaction snapshot");
        }
    }

    /** Only an explicitly authorized first preparation may create missing facts; ordinary loads never call this. */
    void beginPreparation(String operationId, boolean emptyTarget, Runnable requireActive) {
        beginPreparation(operationId, emptyTarget, requireActive, false);
    }

    void beginFirstPreparation(String operationId, boolean emptyTarget, Runnable requireActive) {
        beginPreparation(operationId, emptyTarget, requireActive, true);
    }

    private void beginPreparation(String operationId, boolean emptyTarget, Runnable requireActive, boolean businessBirth) {
        requireText(operationId);
        StoreIo.run(() -> {
            for (int attempt = 0; ; attempt++) {
                try {
                    rawTransaction(session -> {
                        requireActive.run();
                        Document row = identity.find(session, new Document("_id", CLUSTER_ID)).first();
                        if (row != null) {
                            row = requireIdentity(session);
                            if (!operationId.equals(row.get(AUTH_PREPARATION_ID))) throw refused();
                            String phase = row.getString(AUTH_PHASE);
                            requireSchema(session, phase, READY.equals(phase) ? AUTH_VERSION : 0, operationId);
                            if (businessBirth && (!PREPARING.equals(row.get("businessPhase")) || !operationId.equals(row.get("businessPreparationId")))) throw refused();
                        } else {
                            if (!emptyTarget || schemas.find(session).limit(1).first() != null) throw refused();
                            Document initial = scopeFilter(expected).append("layoutId", MongoConfigurationDomain.LAYOUT)
                                    .append(AUTH_PHASE, PREPARING).append(AUTH_PREPARATION_ID, operationId)
                                    .append(AUTH_WRITE_FENCE, 0L).append("businessPhase", businessBirth ? PREPARING : "ABSENT");
                            if (businessBirth) initial.append("businessPreparationId", operationId);
                            identity.insertOne(session, initial);
                            schemas.insertOne(session, new Document("_id", "auth").append("installedVersion", 0)
                                    .append(EPOCH_FIELD, 1L).append(OPERATION_ID, operationId).append("phase", PREPARING));
                        }
                        requireActive.run();
                        return null;
                    });
                    return;
                } catch (MongoException concurrent) {
                    if (attempt >= 2 || ErrorCategory.fromErrorCode(concurrent.getCode()) != ErrorCategory.DUPLICATE_KEY) throw concurrent;
                }
            }
        });
    }

    /** Empty authentication structures and their readiness commit together in the original cache transaction. */
    void prepareStructure(String operationId, Runnable requireActive, Consumer<ClientSession> prepare) {
        StoreIo.run(() -> {
            try (var session = client.startSession()) {
                session.withTransaction(() -> {
                    requireActive.run();
                    Document row = requireIdentity(session);
                    if (!operationId.equals(row.get(AUTH_PREPARATION_ID))) throw refused();
                    if (READY.equals(row.get(AUTH_PHASE))) {
                        requireSchema(session, READY, AUTH_VERSION, operationId);
                        requireActive.run();
                        return null;
                    }
                    requireSchema(session, PREPARING, 0, operationId);
                    if (identity.updateOne(session, scopeFilter(expected).append(AUTH_PHASE, PREPARING)
                                    .append(AUTH_PREPARATION_ID, operationId).append(AUTH_WRITE_FENCE, row.getLong(AUTH_WRITE_FENCE)),
                            new Document("$inc", new Document(AUTH_WRITE_FENCE, 1L))).getMatchedCount() != 1) throw refused();
                    prepare.accept(session);
                    if (identity.updateOne(session, scopeFilter(expected).append(AUTH_PHASE, PREPARING)
                                    .append(AUTH_PREPARATION_ID, operationId), new Document("$set", new Document(AUTH_PHASE, READY)))
                            .getMatchedCount() != 1) throw refused();
                    if (schemas.updateOne(session, new Document("_id", "auth").append("installedVersion", 0).append(EPOCH_FIELD, 1L)
                                    .append(OPERATION_ID, operationId).append("phase", PREPARING),
                            new Document("$set", new Document("installedVersion", AUTH_VERSION).append("phase", READY)))
                            .getMatchedCount() != 1) throw refused();
                    requireActive.run();
                    return null;
                }, PREPARATION);
            }
        });
    }

    /** Publish an independently authorized authentication reset while preserving the cache business incarnation. */
    CacheAuthScope advanceAuth(long nextGeneration, String operationId, Runnable requireActive) {
        requireText(operationId);
        if (nextGeneration != expected.authGeneration() + 1 || nextGeneration == Long.MAX_VALUE) throw refused();
        var next = new CacheAuthScope(expected.clusterId(), expected.bindingVersion(), expected.mode(), expected.cacheIncarnation(), nextGeneration);
        return transaction(session -> {
            requireActive.run();
            Document stored = identity.find(session, new Document("_id", CLUSTER_ID)).first();
            if (matches(stored, next)) {
                new MongoCacheIdentity(client, identityDatabase(), next).requireReady(session);
                if (!operationId.equals(stored.get(AUTH_PREPARATION_ID))) throw refused();
                requireActive.run();
                return next;
            }
            Document original = requireIdentity(session);
            if (!READY.equals(original.get(AUTH_PHASE))) throw fenced();
            requireSchema(session, READY, AUTH_VERSION, original.getString(AUTH_PREPARATION_ID));
            if (identity.updateOne(session, scopeFilter(expected).append(AUTH_PHASE, READY)
                            .append(AUTH_WRITE_FENCE, original.getLong(AUTH_WRITE_FENCE)),
                    new Document("$set", new Document("authGeneration", nextGeneration).append(AUTH_PREPARATION_ID, operationId))
                            .append("$inc", new Document(AUTH_WRITE_FENCE, 1L))).getMatchedCount() != 1) throw refused();
            if (schemas.updateOne(session, new Document("_id", "auth").append("installedVersion", AUTH_VERSION).append("phase", READY)
                            .append(OPERATION_ID, original.get(AUTH_PREPARATION_ID)).append(EPOCH_FIELD, 1L),
                    new Document("$set", new Document(OPERATION_ID, operationId))).getMatchedCount() != 1) throw refused();
            requireActive.run();
            return next;
        });
    }

    private MongoDatabase identityDatabase() {
        return client.getDatabase(identity.getNamespace().getDatabaseName());
    }

    /** A verified CONFIG recovery intent competes on an existing formal authentication identity. */
    void beginConfirmedBusiness(String operationId, Runnable active, Runnable requireOnlyAuth) {
        transaction(session -> {
            active.run(); fence(session);
            Document row = requireIdentity(session);
            if (PREPARING.equals(row.get("businessPhase")) || READY.equals(row.get("businessPhase"))) {
                if (!operationId.equals(row.get("businessPreparationId"))) throw refused();
            } else {
                if (!"ABSENT".equals(row.get("businessPhase")) || row.containsKey("businessPreparationId")
                        || row.containsKey("claimAdmissionFence") || row.containsKey("businessRetirementId")) throw refused();
                requireOnlyAuth.run();
                if (schemas.find(session, new Document("_id", "business")).first() != null) throw refused();
                if (identity.updateOne(session, scopeFilter(expected).append("businessPhase", "ABSENT")
                                .append("businessPreparationId", new Document("$exists", false)),
                        new Document("$set", new Document("businessPhase", PREPARING).append("businessPreparationId", operationId)))
                        .getMatchedCount() != 1) throw refused();
            }
            active.run(); return null;
        });
    }

    private Document requireIdentity(ClientSession session) {
        Document row = identity.find(session, new Document("_id", CLUSTER_ID)).first();
        return checkedIdentity(row);
    }
    private Document checkedIdentity(Document row) {
        if (row == null || !matches(row, expected)) throw fenced();
        if (!MongoConfigurationDomain.LAYOUT.equals(row.get("layoutId"))
                || !(row.get(AUTH_WRITE_FENCE) instanceof Long counter) || counter < 0 || counter == Long.MAX_VALUE
                || !(row.get(AUTH_PREPARATION_ID) instanceof String operation) || operation.isBlank()
                || !(row.get(AUTH_PHASE) instanceof String phase) || !Set.of(PREPARING, READY).contains(phase)
                || !(row.get("businessPhase") instanceof String business) || !Set.of("ABSENT", PREPARING, READY, "RETIRED").contains(business)) {
            throw unreadable();
        }
        return row;
    }
    private void requireSchema(ClientSession session, String phase, int installed, String operationId) {
        Document row = schemas.find(session, new Document("_id", "auth")).first();
        requireSchema(row, phase, installed, operationId);
    }
    private void requireSchema(Document row, String phase, int installed, String operationId) {
        if (row == null || !(row.get("installedVersion") instanceof Integer version)) throw unreadable();
        if (version > AUTH_VERSION) throw new TapstateException(MigrationError.DATA_NEWER_THAN_BINARY,
                Map.of("installed", String.valueOf(version), "supported", String.valueOf(AUTH_VERSION)), null);
        if (version != installed || !phase.equals(row.get("phase")) || !Long.valueOf(1).equals(row.get(EPOCH_FIELD))
                || !operationId.equals(row.get(OPERATION_ID))) throw unreadable();
    }
    private static boolean matches(Document row, CacheAuthScope scope) {
        return row != null && scope.clusterId().equals(row.get("clusterId")) && Long.valueOf(scope.bindingVersion()).equals(row.get("bindingVersion"))
                && scope.mode().name().equals(row.get("mode")) && scope.cacheIncarnation().equals(row.get("cacheIncarnation"))
                && Long.valueOf(scope.authGeneration()).equals(row.get("authGeneration"));
    }
    private static Document scopeFilter(CacheAuthScope scope) {
        return new Document("_id", CLUSTER_ID).append("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                .append("mode", scope.mode().name()).append("cacheIncarnation", scope.cacheIncarnation()).append("authGeneration", scope.authGeneration());
    }
    private static void requireText(String value) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException("cache preparation operation must not be blank");
    }
    static TapstateException fenced() { return new TapstateException(IoError.CACHE_AUTH_FENCED, Map.of(), null); }
    private static TapstateException refused() { return new TapstateException(StoreError.INITIALIZATION_REFUSED, Map.of(), null); }
    private static TapstateException unreadable() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cache-auth", "field", IDENTITY_FIELD), null);
    }
}
