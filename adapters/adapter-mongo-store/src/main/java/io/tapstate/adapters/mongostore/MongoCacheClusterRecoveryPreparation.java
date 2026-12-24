package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterMembership;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/** Forward-only CACHE preparation; CONFIG snapshots are acquired outside CACHE transactions. */
final class MongoCacheClusterRecoveryPreparation {
    static final int VERSION = 3;
    static final int BATCH_SIZE = 100;
    static final String MARKER = "clusterRecoveryPreparation";
    private static final String PREPARING = "PREPARING";
    private static final String READY = "READY";
    private static final String PHASE = "phase";
    private static final String VERSION_FIELD = "installedVersion";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.LOCAL)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final Set<String> MARKER_FIELDS = Set.of(
            "operationId", "scope", "sourceVersion", "configurationRevision", PHASE, "cursor", "preparedCount");
    private static final Set<String> RESET_FIELDS = Set.of(
            "operationId", "scope", "origin", "configurationRevision", PHASE, "cursor", "preparedCount");

    record Page(long revision, List<PipelinePreparation> pipelines, boolean lifecyclePending) { }

    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope scope;
    private final MongoCacheMetadataStructure structure;
    private final MongoCacheClusterHistory roots;
    private final MongoCacheIdentity identity;
    private final MongoCollection<Document> schemas;
    private final Runnable active;

    MongoCacheClusterRecoveryPreparation(MongoClient client, MongoDatabase database, CachePreparation original,
            Duration retention, Runnable active) {
        this.client = client;
        this.database = database;
        this.scope = original.businessScope();
        this.active = active;
        this.structure = new MongoCacheMetadataStructure(database, retention);
        this.roots = new MongoCacheClusterHistory(database);
        this.identity = new MongoCacheIdentity(client, database, original.authScope());
        this.schemas = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database);
    }

    void prepare(Function<String, Page> configuration) {
        prepare(configuration, false);
    }

    void prepare(Function<String, Page> configuration, boolean retainedStartup) {
        for (;;) {
            active.run();
            Document before = schema();
            if (Integer.valueOf(VERSION).equals(before.get(VERSION_FIELD))) {
                verifyRetained(before, configuration, retainedStartup);
                return;
            }
            retainedStartup = false;
            if (!before.containsKey(MARKER)) {
                long revision = verifyPipelines(configuration, null, Check.SOURCE).revision();
                begin(before, revision);
                continue;
            }
            Document marker = requireMarker(before, scope, PREPARING);
            String cursor = marker.getString("cursor");
            Page page = configuration.apply(cursor);
            requireRevision(marker, page);
            if (page.pipelines().isEmpty()) {
                long prepared = verifyPipelines(configuration, marker.getLong("configurationRevision"), Check.STAGED).prepared();
                if (!Long.valueOf(prepared).equals(marker.get("preparedCount"))) throw unreadable("preparedCount");
                requireRevision(marker, configuration.apply(cursor));
                publish(before, marker);
            } else {
                advance(before, marker, page);
            }
        }
    }

    private void begin(Document expected, long revision) {
        structure.verifyBusiness();
        String operation = UUID.randomUUID().toString();
        transaction(session -> {
            if (!expected.equals(schema(session))) return null;
            String businessPreparation = verifyOriginal(session, expected, false);
            identity.requireStoppedClaims(session, scope);
            new MongoCacheBusinessIdentity(database, scope).admitMetadataWrite(session);
            structure.prepareClusterHistoryInTransaction(session, active);
            roots.seedCluster(session, scope, businessPreparation);
            var marker = new Document("operationId", operation)
                    .append("scope", MongoValidationControlStore.scope(scope))
                    .append("sourceVersion", expected.getInteger(VERSION_FIELD))
                    .append("configurationRevision", revision)
                    .append(PHASE, PREPARING).append("cursor", null).append("preparedCount", 0L);
            replace(session, expected, new Document(expected).append(PHASE, PREPARING).append(MARKER, marker));
            return null;
        });
    }

    private void advance(Document expected, Document marker, Page page) {
        transaction(session -> {
            if (!expected.equals(schema(session))) return null;
            verifyOriginal(session, expected, true);
            identity.requireStoppedClaims(session, scope);
            var membership = new MongoCacheClusterMembershipStore(client, database, scope, null, active).read(session);
            long count = marker.getLong("preparedCount");
            for (var pipeline : page.pipelines()) {
                var original = readPrepared(session, database, scope, pipeline);
                if (original != null) {
                    roots.seedPipeline(session, pipeline.scope(), pipeline.preparationId(), original.legacyPausedExecution(membership));
                    count = Math.incrementExact(count);
                }
            }
            var next = new Document(marker).append("cursor", page.pipelines().getLast().pipelineId())
                    .append("preparedCount", count);
            replace(session, expected, new Document(expected).append(MARKER, next));
            return null;
        });
    }

    private void publish(Document expected, Document marker) {
        structure.verifyClusterHistory();
        transaction(session -> {
            if (!expected.equals(schema(session))) return null;
            String businessPreparation = verifyOriginal(session, expected, true);
            identity.requireStoppedClaims(session, scope);
            roots.requireCluster(session, scope, businessPreparation);
            replace(session, expected, new Document(expected).append(VERSION_FIELD, VERSION).append(PHASE, READY)
                    .append(MARKER, new Document(marker).append(PHASE, READY)));
            return null;
        });
    }

    private void verifyRetained(Document retained, Function<String, Page> configuration, boolean retainedStartup) {
        requireMarker(retained, scope, READY);
        if (retainedStartup) structure.verifyRetainedBusiness();
        else structure.verifyBusiness();
        structure.verifyClusterHistory();
        transaction(session -> {
            String businessPreparation = verifyOriginal(session, schema(session), false);
            roots.requireCluster(session, scope, businessPreparation);
            return null;
        });
        verifyPipelines(configuration, null, Check.READY);
    }

    private record Verified(long revision, long prepared) { }
    private enum Check { SOURCE, STAGED, READY }

    private Verified verifyPipelines(Function<String, Page> configuration, Long expectedRevision, Check check) {
        String cursor = null;
        long checked = 0;
        for (;;) {
            Page page = configuration.apply(cursor);
            if (expectedRevision == null) expectedRevision = page.revision();
            if (page.revision() != expectedRevision) throw unreadable("configurationRevision");
            if (check != Check.READY && page.lifecyclePending()) throw unreadable("pipelinePreparation");
            if (page.pipelines().isEmpty()) return new Verified(expectedRevision, checked);
            checked = Math.addExact(checked, transaction(session -> {
                long count = 0;
                for (var pipeline : page.pipelines()) {
                    if (prepared(session, database, scope, pipeline)) {
                        if (check != Check.SOURCE) roots.requirePipeline(session, pipeline.scope(), pipeline.preparationId());
                        count++;
                    }
                }
                return count;
            }));
            cursor = page.pipelines().getLast().pipelineId();
        }
    }

    private record PreparedPipeline(WorkloadClaim claim, PipelineState actual) {
        private MongoCacheClusterHistory.LegacyPausedExecution legacyPausedExecution(ClusterMembership membership) {
            if (actual != PipelineState.PAUSED || membership == null || membership.activeNodeIds().size() < 2
                    || claim.executionGeneration() < 1 || claim.contextExecutionGeneration() != claim.executionGeneration()
                    || claim.executionClaimGeneration() < 1 || claim.executionClaimGeneration() > claim.claimGeneration()
                    || claim.executionNodeIds().isEmpty() || !membership.activeNodeIds().containsAll(claim.executionNodeIds())) return null;
            return new MongoCacheClusterHistory.LegacyPausedExecution(
                    claim.executionGeneration(), claim.executionClaimGeneration(), membership.revision());
        }
    }

    static boolean prepared(ClientSession session, MongoDatabase database, CacheBusinessScope scope, PipelinePreparation pipeline) {
        return readPrepared(session, database, scope, pipeline) != null;
    }

    private static PreparedPipeline readPrepared(ClientSession session, MongoDatabase database, CacheBusinessScope scope,
            PipelinePreparation pipeline) {
        if (pipeline.phase() == PipelinePreparation.Phase.UNASSIGNED) return null;
        if (!scope.clusterId().equals(pipeline.scope().clusterId())
                || scope.bindingVersion() != pipeline.scope().bindingVersion()
                || !scope.cacheIncarnation().equals(pipeline.scope().cacheIncarnation())) {
            throw unreadable("pipelineScope");
        }
        var coordinates = MongoPipelinePreparationFacts.scope(pipeline.scope());
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, pipeline.pipelineId());
        var stored = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                .find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
        var checkpoint = SystemCollections.CACHE_PIPELINE_STATE.on(database)
                .find(session, new Document("_id", pipeline.pipelineId())).first();
        if (pipeline.phase() == PipelinePreparation.Phase.ISSUED && checkpoint == null
                && (stored == null || MongoCachePipelinePreparations.marker(pipeline.preparationId(),
                    io.tapstate.spi.store.PipelineCachePreparations.Phase.RESERVED).equals(stored.get("pipelinePreparation"))
                    && coordinates.equals(stored.get("pipelineScope")))) return null;
        if (stored == null || checkpoint == null || !coordinates.equals(stored.get("pipelineScope"))
                || !coordinates.equals(checkpoint.get("scope"))
                || !MongoCachePipelinePreparations.marker(pipeline.preparationId(),
                    io.tapstate.spi.store.PipelineCachePreparations.Phase.PREPARED).equals(stored.get("pipelinePreparation"))
                || !(checkpoint.get("epoch") instanceof Long epoch) || epoch < 0
                || !(checkpoint.get("touchMillis") instanceof Long)
                || !(checkpoint.get("stateJson") instanceof String actual)) throw unreadable("pipelinePreparation");
        var claim = MongoWorkloadClaimStore.decodeStrict(stored);
        try {
            return new PreparedPipeline(claim, StateJson.parse(actual));
        } catch (IllegalArgumentException invalid) {
            throw unreadable("stateJson");
        }
    }

    private String verifyOriginal(ClientSession session, Document schema, boolean preparing) {
        identity.requireReady(session);
        var row = new MongoCacheBusinessIdentity(database, scope).readReadyIdentity(session);
        if (preparing) {
            requireMarker(schema, scope, PREPARING);
            var source = new Document(schema).append(PHASE, READY);
            source.remove(MARKER);
            MongoCacheBusinessIdentity.requireObservedAdmission(row, source, scope);
        } else {
            MongoCacheBusinessIdentity.requireObservedAdmission(row, schema, scope);
        }
        return row.getString("businessPreparationId");
    }

    private void replace(ClientSession session, Document expected, Document next) {
        if (schemas.replaceOne(session, expected, next).getMatchedCount() != 1) throw unreadable(MARKER);
    }

    private Document schema() {
        return StoreIo.call(() -> requireSchema(schemas.find(new Document("_id", "business")).first()));
    }

    private Document schema(ClientSession session) {
        return requireSchema(schemas.find(session, new Document("_id", "business")).first());
    }

    private static Document requireSchema(Document row) {
        if (row == null || !(row.get(VERSION_FIELD) instanceof Integer)) throw unreadable(VERSION_FIELD);
        return row;
    }

    static boolean published(Document schema) { return schema != null && Integer.valueOf(VERSION).equals(schema.get(VERSION_FIELD)); }

    static boolean hasUpgradeJournal(Document schema, CacheBusinessScope scope) {
        if (schema == null || !schema.containsKey(MARKER)) return false;
        if (!(schema.get(MARKER) instanceof Document marker)) throw unreadable(MARKER);
        CacheBusinessScope recorded;
        try {
            recorded = MongoValidationSchema.scope(marker);
        } catch (TapstateException malformed) {
            var failure = unreadable(MARKER);
            failure.addSuppressed(malformed);
            throw failure;
        }
        var validated = requireMarker(schema, recorded, published(schema) ? READY : PREPARING);
        return scope.equals(recorded) && validated.containsKey("sourceVersion");
    }

    static boolean hasPublishedLegacyOrigin(ClientSession session, MongoDatabase database, CacheBusinessScope scope) {
        var schema = SystemCollections.CACHE_SCHEMA_MIGRATIONS.on(database).find(session, new Document("_id", "business")).first();
        return published(schema) && requireMarker(schema, scope, READY).containsKey("sourceVersion");
    }

    static Document resetMarker(CacheBusinessScope scope, String operation, long revision) {
        return new Document("operationId", operation).append("scope", MongoValidationControlStore.scope(scope))
                .append("origin", "HISTORY_RESET").append("configurationRevision", revision)
                .append(PHASE, READY).append("cursor", null).append("preparedCount", 0L);
    }

    static Document requireMarker(Document schema, CacheBusinessScope scope, String phase) {
        if (!(schema.get(MARKER) instanceof Document marker)
                || !phase.equals(marker.get(PHASE)) || !phase.equals(schema.get(PHASE))
                || !MongoValidationControlStore.scope(scope).equals(marker.get("scope"))
                || !(marker.get("operationId") instanceof String operation) || operation.isBlank()
                || !(marker.get("configurationRevision") instanceof Long revision) || revision < 0
                || !(marker.get("preparedCount") instanceof Long count) || count < 0
                || marker.get("cursor") != null && !(marker.get("cursor") instanceof String))
            throw unreadable(MARKER);
        if (marker.containsKey("origin")) {
            if (!RESET_FIELDS.equals(marker.keySet()) || !READY.equals(phase) || !published(schema)
                    || !resetMarker(scope, operation, revision).equals(marker)) throw unreadable(MARKER);
        } else if (!MARKER_FIELDS.equals(marker.keySet())
                || !(marker.get("sourceVersion") instanceof Integer source) || source < 1 || source > 2
                || (PREPARING.equals(phase) ? !source.equals(schema.get(VERSION_FIELD)) : !published(schema))) {
            throw unreadable(MARKER);
        }
        return marker;
    }

    private static void requireRevision(Document marker, Page page) {
        if (!Long.valueOf(page.revision()).equals(marker.get("configurationRevision"))) throw unreadable("configurationRevision");
        if (page.lifecyclePending()) throw unreadable("pipelinePreparation");
    }

    private <T> T transaction(Function<ClientSession, T> work) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    active.run();
                    var result = work.apply(session);
                    active.run();
                    return result;
                }, TRANSACTION);
            }
        });
    }

    static TapstateException unreadable(String field) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "cluster-recovery-preparation", "field", field), null);
    }
}
