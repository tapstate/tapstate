package io.tapstate.adapters.mongostore;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.IoError;
import org.bson.Document;
import java.util.Map;
import java.util.List;

/** Business readiness is independent from authentication-only generation changes. */
final class MongoCacheBusinessIdentity {
    private static final String CLUSTER_ROW_ID = "cluster";
    private static final String CLUSTER_ID = "clusterId";
    private static final String BINDING_VERSION = "bindingVersion";
    private static final String CACHE_INCARNATION = "cacheIncarnation";
    private static final String BUSINESS_PREPARATION_ID = "businessPreparationId";
    private static final String BUSINESS_PHASE = "businessPhase";
    private static final String CLAIM_ADMISSION_FENCE = "claimAdmissionFence";
    private static final String LAYOUT_ID = "layoutId";
    static final String CLAIM_NAMESPACE_PROOF_VERSION = "claimNamespaceProofVersion";
    static final int CLAIM_NAMESPACE_PROOF_V1 = 1;
    private static final String SCHEMA = "schema";
    private static final String CAPTURE = "capture";

    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    MongoCacheBusinessIdentity(MongoDatabase database, CacheBusinessScope scope) { this.database = database; this.scope = scope; }
    void requireReady(ClientSession session) { readyIdentity(session); }

    /** Keeps the original readiness predicates within the caller's transaction snapshot. */
    void requireReadyCombined(ClientSession session) {
        var result = SystemCollections.CACHE_IDENTITY.on(database).aggregate(session, List.of(
                MongoPipelineObservationRead.match(new Document("_id", CLUSTER_ROW_ID)),
                MongoPipelineObservationRead.boundedRow(), MongoPipelineObservationRead.originalRow(),
                MongoPipelineObservationRead.one(SystemCollections.CACHE_SCHEMA_MIGRATIONS, SCHEMA, "business"))).first();
        if (result != null && !MongoPipelineObservationRead.overflow(result, SCHEMA, 1)) {
            var identity = result.get("body", Document.class);
            if (identity.containsKey("_id")) {
                requireObservedReady(identity, MongoPipelineObservationRead.single(result, SCHEMA), scope);
                return;
            }
        }
        requireReady(session);
    }

    private Document readyIdentity(ClientSession session) { return readyIdentity(session, null); }

    void requireValidationPreparation(ClientSession session, String operation) { readyIdentity(session, java.util.Objects.requireNonNull(operation)); }

    private Document readyIdentity(ClientSession session, String maintenance) {
        // Keep both facts in the original transaction snapshot without a second round trip.
        var row = SystemCollections.CACHE_IDENTITY.on(database).aggregate(session, List.of(
                new Document("$match", new Document("_id", CLUSTER_ROW_ID)),
                new Document("$project", new Document("identity", "$$ROOT")),
                new Document("$lookup", new Document("from", SystemCollections.CACHE_SCHEMA_MIGRATIONS.collectionName())
                        .append("pipeline", List.of(new Document("$match", new Document("_id", "business"))))
                        .append("as", SCHEMA)))).first();
        Document identity = row == null ? null : row.get("identity", Document.class);
        requireReadyIdentity(identity, scope);
        var schemas = row.getList(SCHEMA, Document.class);
        Document schema = schemas.isEmpty() ? null : schemas.getFirst();
        requireReadySchema(identity, schema, scope, maintenance);
        return identity;
    }

    Document readReadyIdentity(ClientSession session) {
        Document identity = SystemCollections.CACHE_IDENTITY.on(database).find(session, new Document("_id", CLUSTER_ROW_ID)).first();
        requireReadyIdentity(identity, scope);
        return identity;
    }

    Document requireAdmissionState(ClientSession session, Document identity) {
        var schema = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "business")).first();
        requireObservedAdmission(identity, schema, scope);
        return schema;
    }

    static void requireObservedAdmission(Document identity, Document schema, CacheBusinessScope scope) {
        requireObservedReady(identity, schema, scope);
        admissionRevision(identity);
    }

    static void requireObservedReady(Document identity, Document schema, CacheBusinessScope scope) {
        requireReadyIdentity(identity, scope);
        requireReadySchema(identity, schema, scope, null);
    }

    private static void requireReadyIdentity(Document identity, CacheBusinessScope scope) {
        if (identity == null || !scope.clusterId().equals(identity.get(CLUSTER_ID)) || !Long.valueOf(scope.bindingVersion()).equals(identity.get(BINDING_VERSION))
                || !scope.cacheIncarnation().equals(identity.get(CACHE_INCARNATION)) || !MongoConfigurationDomain.LAYOUT.equals(identity.get(LAYOUT_ID))
                || !MongoCacheIdentity.READY.equals(identity.get(BUSINESS_PHASE))) throw businessFenced();
    }

    private static void requireReadySchema(Document identity, Document schema, CacheBusinessScope scope, String maintenance) {
        if (schema == null || !(schema.get("installedVersion") instanceof Integer version)) throw unreadable();
        if (version > MongoCacheClusterRecoveryPreparation.VERSION) throw new TapstateException(MigrationError.DATA_NEWER_THAN_BINARY,
                Map.of("installed", String.valueOf(version), "supported", String.valueOf(MongoCacheClusterRecoveryPreparation.VERSION)), null);
        if (version < 1 || !MongoCacheIdentity.READY.equals(schema.get("phase"))) throw businessFenced();
        if (MongoCacheClusterRecoveryPreparation.published(schema)) {
            var marker = MongoCacheClusterRecoveryPreparation.requireMarker(schema, scope, MongoCacheIdentity.READY);
            if ("HISTORY_RESET".equals(marker.get("origin")))
                MongoCacheHistoryReset.requireBusinessReceipt(identity, scope, marker.getString("operationId"));
        } else if (schema.containsKey(MongoCacheClusterRecoveryPreparation.MARKER)) throw unreadable();
        if (version == MongoValidationSchema.VERSION || schema.containsKey("validation")) {
            if (!(schema.get("validation") instanceof Document value)) throw unreadable();
            var marker = MongoValidationSchema.validateMarker(value);
            if (!scope.equals(MongoValidationSchema.scope(marker)) || !"READY".equals(marker.get("phase"))
                    && (maintenance == null || !maintenance.equals(marker.get("operationId")))) throw businessFenced();
        }
        if (!(identity.get(BUSINESS_PREPARATION_ID) instanceof String operation) || operation.isBlank()
                || !operation.equals(schema.get("operationId")) || !(schema.get("epoch") instanceof Long epoch) || epoch < 1) throw unreadable();
    }

    /** Claim admission is infrequent; protected event writes continue to contend on their own claim. */
    void admitClaim(ClientSession session) {
        admitClaim(session, readyIdentity(session));
    }

    void admitUpsertingClaim(ClientSession session) {
        var row = readyIdentity(session);
        if (row.containsKey(CLAIM_NAMESPACE_PROOF_VERSION)
                && (!Integer.valueOf(CLAIM_NAMESPACE_PROOF_V1).equals(row.get(CLAIM_NAMESPACE_PROOF_VERSION))
                || SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                        .find(session, claimNamespaceRecord(scope, row.getString(BUSINESS_PREPARATION_ID))).first() == null)) {
            throw unreadableClaimNamespace();
        }
        admitClaim(session, row);
    }

    static Document claimNamespaceRecord(CacheBusinessScope scope, String preparationId) {
        return new Document("_id", "business-preparation").append(CLUSTER_ID, scope.clusterId())
                .append(BINDING_VERSION, scope.bindingVersion()).append(CACHE_INCARNATION, scope.cacheIncarnation())
                .append(BUSINESS_PREPARATION_ID, preparationId);
    }

    static TapstateException unreadableClaimNamespace() {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE,
                Map.of("id", "cache-business", "field", "workload-claims"), null);
    }

    /** A Capture claim and CACHE admission share the same original transaction snapshot. */
    Document admitRetainedCapture(ClientSession session, io.tapstate.spi.store.WorkloadClaimKey key) {
        var id = MongoWorkloadClaimStore.id(key);
        var captured = SystemCollections.CACHE_IDENTITY.on(database).aggregate(session, List.of(
                new Document("$match", new Document("_id", CLUSTER_ROW_ID)),
                new Document("$project", new Document("identity", "$$ROOT")),
                MongoCaptureStartupRows.lookup(SystemCollections.CACHE_SCHEMA_MIGRATIONS, SCHEMA, "business"),
                MongoCaptureStartupRows.lookup(SystemCollections.CACHE_WORKLOAD_CLAIMS, CAPTURE, id,
                        List.of(MongoWorkloadClaimStore.leaseRemaining(true))))).first();
        var identity = captured == null ? null : captured.get("identity", Document.class);
        if (identity != null && CLUSTER_ROW_ID.equals(identity.get("_id"))
                && !MongoCaptureStartupRows.ambiguous(captured, SCHEMA, "business")
                && !MongoCaptureStartupRows.ambiguous(captured, CAPTURE, id)) {
            var schema = MongoCaptureStartupRows.get(captured, SCHEMA);
            var claim = MongoCaptureStartupRows.get(captured, CAPTURE);
            if (schema != null && claim != null) {
                requireObservedReady(identity, schema, scope);
                admitClaim(session, identity);
                return claim;
            }
        }
        admitClaim(session);
        return new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                .inStrictSession(session).readWithRemainingLease(key);
    }

    /**
     * Claims the shared cache identity document before reads can age the snapshot behind concurrent
     * authentication writes. Returns the pre-update identity document, or {@code null} when the
     * business scope is not currently READY with headroom on {@code claimAdmissionFence}.
     */
    Document reserveClaimAdmission(ClientSession session) {
        var filter = identityFilter()
                .append(LAYOUT_ID, MongoConfigurationDomain.LAYOUT)
                .append(BUSINESS_PHASE, MongoCacheIdentity.READY)
                .append(CLAIM_ADMISSION_FENCE, new Document("$type", "long").append("$gte", 0L).append("$lt", Long.MAX_VALUE - 1));
        return SystemCollections.CACHE_IDENTITY.on(database).findOneAndUpdate(session, filter,
                new Document("$inc", new Document(CLAIM_ADMISSION_FENCE, 1L)),
                new FindOneAndUpdateOptions().returnDocument(ReturnDocument.BEFORE));
    }

    /** Validates a reserved identity pre-image inside the same transaction so refusals roll back cleanly. */
    Document admitReservedClaim(ClientSession session, Document reserved) {
        if (reserved == null) {
            admissionRevision(readyIdentity(session));
            throw businessFenced();
        }
        return requireAdmissionState(session, reserved);
    }

    void admitClaim(ClientSession session, Document row) {
        long revision = admissionRevision(row);
        if (revision == Long.MAX_VALUE - 1) throw businessFenced();
        if (SystemCollections.CACHE_IDENTITY.on(database).updateOne(session,
                identityFilter().append(BUSINESS_PHASE, MongoCacheIdentity.READY).append(CLAIM_ADMISSION_FENCE, revision),
                new Document("$inc", new Document(CLAIM_ADMISSION_FENCE, 1L))).getMatchedCount() != 1) {
            throw new IllegalStateException("cache claim admission changed within its transaction snapshot");
        }
    }

    /** Explicit, low-volume metadata mutations share the root write that serializes retirement. */
    void admitMetadataWrite(ClientSession session) { admitClaim(session); }

    void requireAdmissionState(ClientSession session) { admissionRevision(readyIdentity(session)); }

    /** Publish retirement and expire the original domain's claims in this same cache transaction. */
    void retire(ClientSession session, String operationId) {
        Document row = SystemCollections.CACHE_IDENTITY.on(database).find(session, identityFilter()).first();
        if (row == null || !MongoConfigurationDomain.LAYOUT.equals(row.get(LAYOUT_ID))) throw businessFenced();
        if ("RETIRED".equals(row.get(BUSINESS_PHASE))) {
            if (!operationId.equals(row.get("businessRetirementId"))) throw businessFenced();
            admissionRevision(row);
            return;
        }
        row = readyIdentity(session);
        long revision = admissionRevision(row);
        if (SystemCollections.CACHE_IDENTITY.on(database).updateOne(session,
                identityFilter().append(BUSINESS_PHASE, MongoCacheIdentity.READY).append(CLAIM_ADMISSION_FENCE, revision),
                new Document("$set", new Document(BUSINESS_PHASE, "RETIRED").append("businessRetirementId", operationId)))
                .getMatchedCount() != 1) {
            throw new IllegalStateException("cache retirement changed within its transaction snapshot");
        }
        new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).inStrictSession(session)
                .revokeCacheLeases(scope.clusterId());
        MongoSrsAppendFences.revokeScope(session, database, scope.clusterId());
        MongoLocalNestWrites.revoke(session, database, scope);
    }

    private Document identityFilter() {
        return new Document("_id", CLUSTER_ROW_ID).append(CLUSTER_ID, scope.clusterId())
                .append(BINDING_VERSION, scope.bindingVersion()).append(CACHE_INCARNATION, scope.cacheIncarnation());
    }
    private static long admissionRevision(Document row) {
        if (!(row.get(CLAIM_ADMISSION_FENCE) instanceof Long revision) || revision < 0 || revision == Long.MAX_VALUE) throw unreadable();
        return revision;
    }
    static TapstateException businessFenced() { return new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null); }
    private static TapstateException unreadable() { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cache-business", "field", "identity"), null); }
}
