package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.spi.store.*;
import org.bson.Document;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Existing-history replacement on the original CACHE client, separate from CONFIG publication. */
final class MongoCachePipelineRebuilds implements PipelineCacheRebuilds {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(MongoCachePipelineRebuilds.class);
    private static final String PIPELINE_PREPARATION = "pipelinePreparation";
    private static final String PREPARATION_ID = "preparationId";
    private static final String PREVIOUS_PREPARATION_ID = "previousPreparationId";
    private static final String EPOCH = "epoch";
    private static final String CHECKPOINT_EPOCH = "checkpointEpoch";
    private static final String RUNTIME_WRITE_FENCE = "runtimeWriteFence";
    private static final String PIPELINE_REBUILD = "pipelineRebuild";
    private static final String PIPELINE_RETIREMENT = "pipelineRetirement";
    private static final String FORMAT_VERSION = "formatVersion";
    private static final String OPERATION_ID = "operationId";
    private static final String CONFIRMATION_HASH = "confirmationHash";
    private static final String ORIGINAL_SCOPE = "originalScope";
    private static final String TARGET_SCOPE = "targetScope";
    private static final String ISSUER_NODE = "issuerNode";
    private static final String CLAIM = "claim";
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final List<SystemCollections> COLD = List.of(SystemCollections.CACHE_NEST_STATE, SystemCollections.CACHE_JOIN_FACTS,
            SystemCollections.CACHE_JOIN_DIMENSIONS, SystemCollections.CACHE_JOIN_INDEXES, SystemCollections.CACHE_JOIN_WRITERS,
            SystemCollections.CACHE_AGGREGATE_STATE);
    private static final List<SystemCollections> METADATA_FACETS = List.of(
            SystemCollections.CACHE_NEST_SHAPES, SystemCollections.CACHE_OPERATOR_CLEANUP,
            SystemCollections.CACHE_NEST_FULL_LOAD_PROGRESS, SystemCollections.CACHE_NEST_FULL_LOAD_REPLAY,
            SystemCollections.CACHE_DERIVED_SCHEMAS, SystemCollections.CACHE_PIPELINE_RATE_HISTORY,
            SystemCollections.CACHE_SINK_PREPARATIONS, SystemCollections.CACHE_SNAPSHOT_ORDERS,
            SystemCollections.CACHE_SNAPSHOT_COUNTS);
    private static final List<SystemCollections> PREPARE_STRUCTURES = buildPrepareStructures();

    private static List<SystemCollections> buildPrepareStructures() {
        var tables = new java.util.LinkedHashSet<SystemCollections>();
        tables.add(SystemCollections.CACHE_PIPELINE_STATE);
        tables.add(SystemCollections.CACHE_PIPELINE_OBSERVATION);
        tables.addAll(MongoCacheMetadataStructure.DIRECT_TABLES);
        tables.addAll(MongoCacheMetadataStructure.SRS_TABLES);
        tables.addAll(COLD);
        tables.addAll(METADATA_FACETS);
        return List.copyOf(tables);
    }
    private static final String PIPELINE_SCOPE = "pipelineScope";
    private static final String SCOPE = "scope";
    private static final String ID_SCOPE = "_id.scope";
    private static final String OWNER_NODE_ID = "ownerNodeId";
    private static final String OWNER_BOOT_ID = "ownerBootId";
    private static final String CLAIM_GENERATION = "claimGeneration";
    private static final String EXECUTION_GENERATION = "executionGeneration";
    private static final String STATE_JSON = "stateJson";
    private static final List<String> LEASE_EXPECTATION_FIELDS = List.of(
            OWNER_NODE_ID, OWNER_BOOT_ID, CLAIM_GENERATION, EXECUTION_GENERATION, "topologyRevision");
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope business;
    private final Runnable requireActive;
    private final Duration retention;
    private final OperatorDatabaseBinding operatorDatabases;

    MongoCachePipelineRebuilds(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active, Duration retention) {
        this(client,database,business,active,retention,null);
    }
    MongoCachePipelineRebuilds(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active, Duration retention,
                              OperatorDatabaseBinding operatorDatabases) {
        this(client, database, business, active, retention, operatorDatabases, null);
    }
    private final java.util.function.Function<String, java.security.PublicKey> joinTrust;

    MongoCachePipelineRebuilds(MongoClient client, MongoDatabase database, CacheBusinessScope business,
            Runnable active, Duration retention, OperatorDatabaseBinding operatorDatabases,
            java.util.function.Function<String, java.security.PublicKey> joinTrust) {
        this.joinTrust = joinTrust;
        this.operatorDatabases=operatorDatabases;
        this.client = Objects.requireNonNull(client, "client"); this.database = Objects.requireNonNull(database, "database");
        this.business = Objects.requireNonNull(business, "business"); this.requireActive = Objects.requireNonNull(active, "requireActive");
        this.retention = MongoCacheMetadataStructure.requireRetention(retention);
    }

    @Override public long reclaim(PipelineRebuildReceipt candidate) {
        requireVerifiedReceipt(candidate);return reclaim(candidate,candidate.issuerNode());
    }
    @Override public long reclaim(PipelineRebuildReceipt candidate,WorkloadClaimFence currentNode) {
        requireVerifiedReceipt(candidate);Objects.requireNonNull(currentNode,"currentNode"); var receipt=(Receipt)candidate;
        if (receipt.owner.client!=client || !receipt.owner.database.getName().equals(database.getName())
                || !receipt.owner.business.equals(business)) throw fenced();
        var original=receipt.preparation();
        var handle = StoreIo.call(() -> {
            active(original);
            new MongoCacheMetadataStructure(database, retention).verifyFacet(SystemCollections.CACHE_OPERATOR_CLEANUP);
            try (var session = client.startSession()) {
                return session.withTransaction(() -> {
                    active(original);
                    var inventory = MongoOperatorInventory.requireRetired(session, database, original, false);
                    return MongoOperatorInventory.frozen(session, database, original.request().originalScope(), inventory);
                }, TRANSACTION);
            }
        });
        return new MongoRetiredPipelinePayloads(client,database,business,() -> active(original),operatorDatabases).reclaim(handle,currentNode);
    }

    @Override public Set<String> originalDirectSources(PipelineRebuildPreparation original,WorkloadClaimFence currentNode) {
        MongoPipelineStateRebuilds.requireOriginalPending(original);
        var old=original.request().originalScope();
        if(!business.equals(new CacheBusinessScope(old.clusterId(),old.bindingVersion(),old.cacheIncarnation())))throw fenced();
        var result=StoreIo.call(() -> {
            active(original);
            new MongoCacheMetadataStructure(database,retention).verifyAll(PREPARE_STRUCTURES);
            try(var session=client.startSession()) {
                return session.withTransaction(() -> {
                    active(original);new MongoCacheBusinessIdentity(database,business).requireAdmissionState(session);
                    var expected=originalDirectChannels(session,original);
                    var observed=new java.util.HashSet<DirectChannelContext>();var sources=new java.util.HashSet<String>();
                    for(var value:SystemCollections.DIRECT_CHANNEL_OFFSETS.on(database).find(session,
                            new Document(ID_SCOPE,MongoPipelinePreparationFacts.scope(old)))) {
                        var context=MongoDirectChannelRecords.progress(value).context();
                        if(!context.scope().equals(old) || !observed.add(context) || !sources.add(context.sourceId()))throw rebuild(old);
                    }
                    if(expected!=null && !expected.equals(observed))throw rebuild(old);
                    MongoCachePipelinePreparations.proveNode(session,database,business,currentNode);
                    active(original);return Set.copyOf(sources);
                },TRANSACTION);
            }
        });
        MongoPipelineStateRebuilds.requireOriginalPending(original);return result;
    }

    private Set<DirectChannelContext> originalDirectChannels(ClientSession session,PipelineRebuildPreparation original) {
        var request=original.request();var old=request.originalScope();var claims=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var row=claims.find(session,new Document("_id",MongoWorkloadClaimStore.id(request.originalClaim().key()))).first();
        if(row==null)throw rebuild(old);
        var claim=new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(row);var scope=storedScope(row,old);
        if(scope.equals(request.targetScope())) {retained(session,original,row,claim);return null;}
        if(!scope.equals(old) || !request.originalClaim().equals(WorkloadClaimFence.from(claim)))throw fenced();
        if(MongoCachePipelinePreparations.phase(row,old)!=PipelineCachePreparations.Phase.PREPARED
                || !original.previousPreparationId().equals(row.get(PIPELINE_PREPARATION,Document.class).getString(PREPARATION_ID)))throw rebuild(old);
        var state=new MongoCachePipelineAccess(client,database,old,null,() -> active(original),retention).state(session, true);
        requireOriginalPriorMarker(original, row, state);
        if(state.getLong(EPOCH)!=request.originalStateEpoch())throw rebuild(old);
        return java.util.stream.Stream.concat(MongoPipelineSourcePreparations.retained(session,database,old).directChannels().stream(),
                        MongoSrsRouteHandoffs.archived(row,old).values().stream())
                .map(DirectChannelPreparation::context).collect(java.util.stream.Collectors.toSet());
    }

    private record PrepareContext(ClientSession session, PipelineRebuildPreparation original,
            WorkloadClaimFence currentNode, Duration ttl, Instant touchTime) {}

    private record PrepareStores(MongoCacheBusinessIdentity identity, MongoCachePipelineAccess access,
            MongoWorkloadClaimStore claimWriter) {}

    private record OriginalSnapshot(Document filter, Document row, WorkloadClaim claim, Document state, Document schema) {}

    @Override public PipelineRebuildReceipt prepare(PipelineRebuildPreparation original, WorkloadClaimFence currentNode, Duration ttl, Instant touchTime) {
        // Verify the adapter-issued original before calling any accessor supplied across the boundary.
        MongoPipelineStateRebuilds.requireOriginalPending(original);
        var old = original.request().originalScope();
        if (!business.equals(new CacheBusinessScope(old.clusterId(), old.bindingVersion(), old.cacheIncarnation()))) throw MongoCacheBusinessIdentity.businessFenced();
        Objects.requireNonNull(currentNode, "currentNode");
        Objects.requireNonNull(ttl, "ttl");
        Objects.requireNonNull(touchTime, "touchTime");
        if (ttl.isZero() || ttl.isNegative() || ttl.toMillis() < 1) throw new IllegalArgumentException("rebuild ttl must be at least one millisecond");
        var result = MongoCachePipelineStateStore.writeTransaction(client, old.pipelineId(), () -> StoreIo.call(() -> {
            try {
                active(original);
                new MongoCacheMetadataStructure(database, retention).verifyAll(PREPARE_STRUCTURES);
                var existing = existingPrepared(original, currentNode);
                if (existing != null) return existing;
                Receipt committed;
                try (var session = client.startSession()) {
                    var ctx = new PrepareContext(session, original, currentNode, ttl, touchTime);
                    committed = session.withTransaction(() -> prepareInTransaction(ctx), TRANSACTION);
                }
                if (committed != null) return committed;
                var replayed = existingPrepared(original, currentNode);
                if (replayed == null) throw fenced();
                return replayed;
            } catch (RuntimeException failure) {
                active(original);
                throw failure;
            }
        }));
        MongoCachePipelineObservationStore.reap(database, MongoCachePipelineObservationStore.scopeFilter(old));
        return result;
    }

    private Receipt existingPrepared(PipelineRebuildPreparation original, WorkloadClaimFence currentNode) {
        var request = original.request();
        var old = request.originalScope();
        var target = request.targetScope();
        try (var session = client.startSession()) {
            return session.withTransaction(() -> {
                active(original);
                new MongoCacheBusinessIdentity(database, business).requireAdmissionState(session);
                var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
                var row = claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(request.originalClaim().key()))).first();
                if (row == null) return null;
                var scope = storedScope(row, old);
                if (!scope.equals(target)) return null;
                var claim = new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(row);
                return replayRetainedReceipt(session, original, currentNode, row, claim);
            }, TRANSACTION);
        }
    }

    private Receipt prepareInTransaction(PrepareContext ctx) {
        var original = ctx.original();
        var request = original.request();
        var old = request.originalScope();
        var target = request.targetScope();
        active(original);
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var stores = new PrepareStores(
                new MongoCacheBusinessIdentity(database, business),
                new MongoCachePipelineAccess(client, database, old, null, () -> active(original), retention),
                new MongoWorkloadClaimStore(claims).inStrictSession(ctx.session()));
        // Claim the shared cache identity before reads can age the snapshot behind concurrent writes.
        var reserved = stores.identity().reserveClaimAdmission(ctx.session());
        var schema = stores.identity().admitReservedClaim(ctx.session(), reserved);
        var filter = new Document("_id", MongoWorkloadClaimStore.id(request.originalClaim().key()));
        Document row = claims.find(ctx.session(), filter).first();
        if (row == null) throw rebuild(old);
        WorkloadClaim claim = stores.claimWriter().decodeStored(row);
        var scope = storedScope(row, old);
        if (scope.equals(target)) {
            // Another worker completed prepare after our replay check. Discard the provisional fence advance.
            ctx.session().abortTransaction();
            return null;
        }
        var state = loadValidatedOriginalState(ctx, stores, row, claim, scope);
        return commitPreparedGeneration(ctx, stores, new OriginalSnapshot(filter, row, claim, state, schema));
    }

    private Receipt replayRetainedReceipt(ClientSession session, PipelineRebuildPreparation original,
            WorkloadClaimFence currentNode, Document row, WorkloadClaim claim) {
        var receipt = retained(session, original, row, claim);
        MongoCachePipelinePreparations.proveNode(session, database, business, currentNode);
        active(original);
        return receipt;
    }

    private Document loadValidatedOriginalState(PrepareContext ctx, PrepareStores stores,
            Document row, WorkloadClaim claim, PipelineIntentScope scope) {
        var original = ctx.original();
        var request = original.request();
        var old = request.originalScope();
        if (!scope.equals(old) || !request.originalClaim().equals(WorkloadClaimFence.from(claim))) throw fenced();
        if (MongoCachePipelinePreparations.phase(row, old) != PipelineCachePreparations.Phase.PREPARED
                || !original.previousPreparationId().equals(row.get(PIPELINE_PREPARATION, Document.class).getString(PREPARATION_ID))) {
            throw rebuild(old);
        }
        var state = stores.access().state(ctx.session(), row);
        requireOriginalPriorMarker(original, row, state);
        requireAdvanceableCounters(request, state, claim);
        MongoPipelineSourcePreparations.retained(row, old);
        var consumers = new MongoSrsConsumerStore(client, database, business, () -> active(original), () -> {});
        consumers.requireDetachedPipeline(ctx.session(), old, true);
        requireTargetEmpty(ctx.session(), request.targetScope());
        return state;
    }

    private static void requireAdvanceableCounters(PipelineRebuildRequest request, Document state, WorkloadClaim claim) {
        if (state.getLong(EPOCH) != request.originalStateEpoch()
                || state.getLong(EPOCH) >= Long.MAX_VALUE - 1
                || state.getLong(RUNTIME_WRITE_FENCE) >= Long.MAX_VALUE - 1
                || claim.claimGeneration() >= Long.MAX_VALUE - 1
                || claim.executionGeneration() >= Long.MAX_VALUE - 1
                || claim.topologyRevision() >= Long.MAX_VALUE - 1) {
            throw rebuild(request.originalScope());
        }
    }

    private Receipt commitPreparedGeneration(PrepareContext ctx, PrepareStores stores, OriginalSnapshot snapshot) {
        var session = ctx.session();
        var original = ctx.original();
        var request = original.request();
        var old = request.originalScope();
        var target = request.targetScope();
        var claim = snapshot.claim();
        var state = snapshot.state();
        var now = MongoCachePipelinePreparations.proveNode(session, database, business, ctx.currentNode());
        var nextClaim = new WorkloadClaimFence(claim.key(), ctx.currentNode().owner(), claim.claimGeneration() + 1,
                claim.executionGeneration(), claim.topologyRevision());
        long epoch = state.getLong(EPOCH) + 1;
        long writeFence = state.getLong(RUNTIME_WRITE_FENCE) + 1;
        var receipt = new Receipt(this, original, ctx.currentNode(), nextClaim, epoch, writeFence);
        new MongoCacheDerivedSchemaStore(stores.access()).retireInTransaction(session, false);
        MongoJoinResultStore.retirement(session, database, old, joinTrust, true,
                request.intent().desired().purgeState());
        MongoOperatorInventory.retire(session, database, original, snapshot.row());
        Document expected = new Document(snapshot.filter()).append(PIPELINE_SCOPE, MongoPipelinePreparationFacts.scope(old))
                .append(PIPELINE_PREPARATION, snapshot.row().get(PIPELINE_PREPARATION));
        for (String field : LEASE_EXPECTATION_FIELDS) expected.append(field, snapshot.row().get(field));
        var values = new Document(OWNER_NODE_ID, nextClaim.owner().nodeId())
                .append(OWNER_BOOT_ID, nextClaim.owner().bootId())
                .append(CLAIM_GENERATION, nextClaim.claimGeneration())
                .append(PIPELINE_SCOPE, MongoPipelinePreparationFacts.scope(target))
                .append(PIPELINE_PREPARATION, MongoCachePipelinePreparations.marker(original.preparationId(), PipelineCachePreparations.Phase.PREPARED))
                .append("pipelineSources", MongoPipelineSourcePreparations.encode(request.inputs()))
                .append("sinkPreparations", new MongoSinkPreparationStore(stores.access())
                        .resetInitial(session, snapshot.row(), original.preparationId()))
                .append(PIPELINE_REBUILD, marker(receipt));
        if (!stores.claimWriter().issuePipelineLease(expected, values, now, ctx.ttl())) throw fenced();
        var checkpoint = new Document(SCOPE, MongoPipelinePreparationFacts.scope(target))
                .append(STATE_JSON, StateJson.of(PipelineState.STOPPED)).append(EPOCH, epoch)
                .append(RUNTIME_WRITE_FENCE, writeFence).append("touchMillis", ctx.touchTime().toEpochMilli());
        if (MongoTerminalFailure.replicaLoss(state)) checkpoint.put(MongoTerminalFailure.FIELD, null);
        if (!MongoCachePipelineStateStore.update(database, session, state, new Document("$set", checkpoint))) throw fenced();
        if (MongoCacheClusterRecoveryPreparation.published(snapshot.schema())) {
            new MongoCacheClusterHistory(database).seedPipeline(session, target, original.preparationId());
        }
        MongoOperatorInventory.insertInitial(session, database, target, original.preparationId());
        MongoPipelineSourcePreparations.insertInitial(session, database, target, request.inputs());
        MongoSnapshotStateStore.insertInitial(session, database, target);
        MongoCachePipelineObservationStore.carryLastIncrementalEventOnRebuild(
                session, database, old, target, epoch, nextClaim, ctx.touchTime());
        active(original);
        return receipt;
    }

    private Receipt retained(ClientSession session, PipelineRebuildPreparation original, Document row, WorkloadClaim claim) {
        var target = original.request().targetScope();
        try {
            var receipt = decodeRetainedReceipt(original, row, claim, target);
            verifyRetainedPreparation(session, original, row, target, receipt);
            verifyRetainedDependencies(session, original, target);
            return receipt;
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) {
            throw rebuild(target);
        }
    }

    private Receipt decodeRetainedReceipt(PipelineRebuildPreparation original, Document row, WorkloadClaim claim,
            PipelineIntentScope target) {
        var marker = row.get(PIPELINE_REBUILD, Document.class);
        if (marker == null || !(marker.get(CHECKPOINT_EPOCH) instanceof Long epoch)
                || !(marker.get(RUNTIME_WRITE_FENCE) instanceof Long writeFence)) throw rebuild(target);
        var issuer = WorkloadClaimDocuments.readNode(marker.get(ISSUER_NODE, Document.class));
        var next = WorkloadClaimDocuments.readPipeline(marker.get(CLAIM, Document.class));
        var receipt = new Receipt(this, original, issuer, next, epoch, writeFence);
        var priorClaim = original.request().originalClaim();
        if (!marker(receipt).equals(marker) || !next.equals(WorkloadClaimFence.from(claim))
                || next.claimGeneration() != priorClaim.claimGeneration() + 1
                || next.executionGeneration() != priorClaim.executionGeneration()
                || next.topologyRevision() != priorClaim.topologyRevision()
                || epoch != original.request().originalStateEpoch() + 1
                || !next.owner().equals(issuer.owner())
                || !business.clusterId().equals(issuer.key().clusterId())) throw rebuild(target);
        return receipt;
    }

    private void verifyRetainedPreparation(ClientSession session, PipelineRebuildPreparation original, Document row,
            PipelineIntentScope target, Receipt receipt) {
        if (MongoCachePipelinePreparations.phase(row, target) != PipelineCachePreparations.Phase.PREPARED
                || !original.preparationId().equals(row.get(PIPELINE_PREPARATION, Document.class).getString(PREPARATION_ID))
                || !original.request().inputs().equals(MongoPipelineSourcePreparations.retained(session, database, target))) {
            throw rebuild(target);
        }
        MongoSinkPreparationStore.requireResetInitial(row, original.preparationId(), target);
        var state = new MongoCachePipelineAccess(client, database, target, null, () -> active(original), retention).state(session, true);
        if (state.getLong(EPOCH).longValue() != receipt.checkpointEpoch()
                || state.getLong(RUNTIME_WRITE_FENCE).longValue() != receipt.runtimeWriteFence()
                || !StateJson.of(PipelineState.STOPPED).equals(state.get(STATE_JSON))) throw rebuild(target);
    }

    private void verifyRetainedDependencies(ClientSession session, PipelineRebuildPreparation original,
            PipelineIntentScope target) {
        requireEmptyPayloads(session, target);
        new MongoCacheDerivedSchemaStore(new MongoCachePipelineAccess(client, database, target, null,
                () -> active(original), retention)).requireAbsentInTransaction(session);
        new MongoSrsConsumerStore(client, database, business, () -> active(original), () -> {})
                .requireDetachedPipeline(session, original.request().originalScope());
        MongoOperatorInventory.requireInitial(session, database, target, original.preparationId(), false);
        MongoOperatorInventory.requireRetired(session, database, original, false);
        MongoPipelineSourcePreparations.verifyInitial(session, database, target, original.request().inputs());
        MongoSnapshotStateStore.verifyInitial(session, database, target);
        var history = new MongoCacheClusterHistory(database);
        if (history.published(session)) history.requirePipeline(session, target, original.preparationId());
    }

    private void requireTargetEmpty(ClientSession session, PipelineIntentScope target) {
        var encoded = MongoPipelinePreparationFacts.scope(target);
        var checks = new java.util.LinkedHashMap<String, Document>();
        for (var table : COLD) checks.put(table.collectionName(), new Document("_id.placement.scope", encoded));
        for (var table : MongoCacheMetadataStructure.NEST_LOAD_TABLES) {
            checks.put(table.collectionName(), new Document(ID_SCOPE, encoded));
        }
        checks.put(SystemCollections.CACHE_SINK_PREPARATIONS.collectionName(), MongoSinkPreparationStore.scopeFilter(target));
        checks.put(SystemCollections.CACHE_NEST_SHAPES.collectionName(), new Document(ID_SCOPE, encoded));
        checks.put(SystemCollections.CACHE_DERIVED_SCHEMAS.collectionName(), new Document(SCOPE, encoded));
        checks.put(SystemCollections.CACHE_PIPELINE_RATE_HISTORY.collectionName(), new Document(SCOPE, encoded));
        checks.put(SystemCollections.CACHE_OPERATOR_CLEANUP.collectionName(), new Document("_id", encoded));
        checks.put(SystemCollections.DIRECT_CHANNEL_OFFSETS.collectionName(), new Document(ID_SCOPE, encoded));
        checks.put(SystemCollections.DIRECT_BATCHES.collectionName(), new Document("_id.channel.scope", encoded));
        checks.put(SystemCollections.CACHE_SNAPSHOT_ORDERS.collectionName(), new Document("_id", encoded));
        checks.put(SystemCollections.CACHE_SNAPSHOT_COUNTS.collectionName(), new Document(ID_SCOPE, encoded));
        var stages = new java.util.ArrayList<Document>();
        stages.add(new Document("$match", new Document("_id", "cluster")));
        stages.add(new Document("$project", new Document("_id", 1)));
        checks.forEach((collection, filter) -> stages.add(new Document("$lookup", new Document("from", collection)
                .append("pipeline", List.of(new Document("$match", filter), new Document("$limit", 1),
                        new Document("$project", new Document("_id", 1))))
                .append("as", collection))));
        Document row = SystemCollections.CACHE_IDENTITY.on(database).aggregate(session, stages).first();
        if (row == null) throw fenced();
        for (String collection : checks.keySet()) {
            var found = row.getList(collection, Document.class);
            if (found != null && !found.isEmpty()) throw rebuild(target);
        }
    }
    private void requireEmptyPayloads(ClientSession session, PipelineIntentScope target) {
        var encoded = MongoPipelinePreparationFacts.scope(target);
        for (var table : COLD) absent(session, table, new Document("_id.placement.scope", encoded), target);
        for (var table : MongoCacheMetadataStructure.NEST_LOAD_TABLES) {
            absent(session, table, new Document(ID_SCOPE, encoded), target);
        }
        MongoSinkPreparationStore.requireEmpty(session, database, target);
        absent(session, SystemCollections.CACHE_NEST_SHAPES, new Document(ID_SCOPE, encoded), target);
        absent(session, SystemCollections.CACHE_DERIVED_SCHEMAS, new Document(SCOPE, encoded), target);
        absent(session, SystemCollections.CACHE_PIPELINE_RATE_HISTORY, new Document(SCOPE, encoded), target);
    }
    private void absent(ClientSession session, SystemCollections table, Document filter, PipelineIntentScope target) {
        if (table.on(database).find(session, filter).projection(new Document("_id", 1)).first() != null) throw rebuild(target);
    }
    private static PipelineIntentScope storedScope(Document row, PipelineIntentScope expected) {
        try { return MongoPipelinePreparationFacts.scope(row.get(PIPELINE_SCOPE, Document.class)); }
        catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw rebuild(expected); }
    }
    /** Checks historical birth facts without requiring the birth owner's lease or adopting another generation. */
    static void requireCompletedTarget(ClientSession session, MongoDatabase database, PipelineIntentScope target,
                                       CompletedPipelineFull full, Document row, Document state) {
        var original = MongoPipelineStateRebuilds.originalFullCoordinates(full);
        requireRebuildCoordinates(session, database, target, original, row, state);
        if (!MongoPipelineSourcePreparations.retained(session, database, target)
                .equals(MongoPipelineStateRebuilds.originalFullInputs(full))) throw fenced();
    }

    static void requireRebuildCoordinates(ClientSession session, MongoDatabase database, PipelineIntentScope target,
            MongoPipelineStateRebuilds.FullCoordinates original, Document row, Document state) {
        if (row == null || state == null || !target.equals(original.targetScope()) || !row.containsKey(PIPELINE_REBUILD)
                || !target.equals(MongoPipelinePreparationFacts.scope(row.get(PIPELINE_SCOPE, Document.class)))
                || !target.equals(MongoPipelinePreparationFacts.scope(state.get(SCOPE, Document.class)))
                || MongoCachePipelinePreparations.phase(row, target) != PipelineCachePreparations.Phase.PREPARED
                || !original.preparationId().equals(row.get(PIPELINE_PREPARATION, Document.class).get(PREPARATION_ID))) throw fenced();
        if (!requirePriorMarker(row, target, original.preparationId(), state)) throw fenced();
        var marker = row.get(PIPELINE_REBUILD, Document.class);
        var claim = WorkloadClaimDocuments.readPipeline(marker.get(CLAIM, Document.class));
        var current = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                .inStrictSession(session).decodeStored(row);
        if (!original.operationId().equals(marker.get(OPERATION_ID)) || !original.confirmationHash().equals(marker.get(CONFIRMATION_HASH))
                || !original.originalScope().equals(MongoPipelinePreparationFacts.scope(marker.get(ORIGINAL_SCOPE, Document.class)))
                || !original.previousPreparationId().equals(marker.get(PREVIOUS_PREPARATION_ID))
                || !original.issuerNode().equals(WorkloadClaimDocuments.readNode(marker.get(ISSUER_NODE, Document.class)))
                || original.checkpointEpoch() != marker.getLong(CHECKPOINT_EPOCH)
                || claim.claimGeneration() != original.originalClaim().claimGeneration() + 1
                || claim.executionGeneration() != original.originalClaim().executionGeneration()
                || claim.topologyRevision() != original.originalClaim().topologyRevision()
                || claim.topologyRevision() > current.topologyRevision()) throw fenced();
    }

    private static void requireOriginalPriorMarker(PipelineRebuildPreparation original, Document row, Document state) {
        var request = original.request();
        var old = request.originalScope();
        if (request.intent().desired().purgeState()) {
            requirePriorMarkerForClearing(row, old, original.previousPreparationId(), state);
        } else {
            requirePriorMarker(row, old, original.previousPreparationId(), state);
        }
    }

    /** Returns whether the marker proves the current scope, with verified pre-retirement history ignored. */
    static boolean requirePriorMarker(Document row, PipelineIntentScope scope, String preparationId, Document state) {
        return validatePriorMarker(row, scope, preparationId, state, false);
    }

    /** A confirmed clearing replacement may disregard stale history that it can overwrite. */
    static void requirePriorMarkerForClearing(Document row, PipelineIntentScope scope, String preparationId, Document state) {
        validatePriorMarker(row, scope, preparationId, state, true);
    }

    private static boolean validatePriorMarker(Document row, PipelineIntentScope scope, String preparationId,
            Document state, boolean clearing) {
        if (!row.containsKey(PIPELINE_REBUILD)) return false;
        try {
            var marker = row.get(PIPELINE_REBUILD, Document.class);
            if (marker == null || !marker.keySet().equals(Set.of(FORMAT_VERSION, OPERATION_ID, CONFIRMATION_HASH, ORIGINAL_SCOPE, TARGET_SCOPE,
                    PREPARATION_ID, PREVIOUS_PREPARATION_ID, ISSUER_NODE, CLAIM, CHECKPOINT_EPOCH, RUNTIME_WRITE_FENCE))
                    || !Integer.valueOf(1).equals(marker.get(FORMAT_VERSION))
                    || !(marker.get(OPERATION_ID) instanceof String operation) || operation.isBlank()
                    || !(marker.get(CONFIRMATION_HASH) instanceof String hash) || !hash.matches("[0-9a-f]{64}")
                    || !(marker.get(CHECKPOINT_EPOCH) instanceof Long epoch) || epoch < 1 || epoch > state.getLong(EPOCH)
                    || !(marker.get(RUNTIME_WRITE_FENCE) instanceof Long writeFence) || writeFence < 2 || writeFence > state.getLong(RUNTIME_WRITE_FENCE))
                throw unreadable(scope);
            requireCanonicalPreparationIds(marker, scope, clearing);
            var prior = MongoPipelinePreparationFacts.scope(marker.get(ORIGINAL_SCOPE, Document.class));
            var target = MongoPipelinePreparationFacts.scope(marker.get(TARGET_SCOPE, Document.class));
            if (!prior.pipelineId().equals(target.pipelineId()) || prior.stateGeneration() + 1 != target.stateGeneration()
                    || !new CacheBusinessScope(prior.clusterId(), prior.bindingVersion(), prior.cacheIncarnation())
                            .equals(new CacheBusinessScope(target.clusterId(), target.bindingVersion(), target.cacheIncarnation()))) throw unreadable(scope);
            var issuer = WorkloadClaimDocuments.readNode(marker.get(ISSUER_NODE, Document.class));
            var claim = WorkloadClaimDocuments.readPipeline(marker.get(CLAIM, Document.class));
            if (!issuer.key().clusterId().equals(scope.clusterId()) || !claim.key().clusterId().equals(scope.clusterId())
                    || !claim.key().resourceId().equals(scope.pipelineId()) || !claim.owner().equals(issuer.owner()) || claim.claimGeneration() < 2
                    || claim.claimGeneration() > row.getLong(CLAIM_GENERATION) || claim.executionGeneration() > row.getLong(EXECUTION_GENERATION)) throw unreadable(scope);
            if (target.equals(scope)) {
                if (!preparationId.equals(marker.get(PREPARATION_ID))) throw unreadable(scope);
                return true;
            }
            var historical = new PriorMarker(marker, target, epoch, writeFence, claim);
            if (row.containsKey(PIPELINE_RETIREMENT)) {
                if (isPreRetirementRebuildMarker(row, scope, state, historical)) return false;
            } else if (clearing && isStalePriorGenerationMarker(row, scope, state, historical)) {
                warnStaleHistory(scope, preparationId, historical);
                return false;
            }
            throw unreadable(scope);
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(scope); }
    }
    private static void requireCanonicalPreparationIds(Document marker, PipelineIntentScope scope, boolean clearing) {
        for (String field : List.of(PREPARATION_ID, PREVIOUS_PREPARATION_ID)) {
            if (!(marker.get(field) instanceof String id)
                    || !id.matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")) {
                if (clearing) {
                    throw unreadable(scope, new IllegalArgumentException("Invalid UUID in rebuild marker field " + field));
                }
                throw unreadable(scope);
            }
        }
    }

    private record PriorMarker(Document marker, PipelineIntentScope target, long epoch, long writeFence,
            WorkloadClaimFence claim) {}

    private static void warnStaleHistory(PipelineIntentScope scope, String preparationId, PriorMarker prior) {
        String pipeline = scope.pipelineId();
        long currentGeneration = scope.stateGeneration();
        long markerGeneration = prior.target().stateGeneration();
        Object operation = prior.marker().get(OPERATION_ID);
        Object markerPreparation = prior.marker().get(PREPARATION_ID);
        LOG.warn("Ignoring a pipeline rebuild marker from an earlier generation "
                        + "(pipeline={}, generation={}, markerGeneration={}, operation={}, markerPreparation={}, currentPreparation={})",
                pipeline, currentGeneration, markerGeneration, operation, markerPreparation, preparationId);
    }

    /**
     * Tolerates a pre-retirement marker carried into a recreated generation from an earlier
     * release. Allowing any generation strictly above the retired predecessor supports deleting an
     * unprepared intermediate generation (which preserves the prior physical retirement), while
     * bounding the marker and retirement counters below the live checkpoint and claim rejects
     * corrupted or mismatched records.
     */
    private static boolean isPreRetirementRebuildMarker(Document row, PipelineIntentScope scope, Document state,
            PriorMarker prior) {
        if (!(row.get(PIPELINE_RETIREMENT) instanceof Document retiredDoc)) return false;
        var retired = MongoPipelineRetirementFacts.cache(retiredDoc);
        if (!MongoPipelineRetirementFacts.sameBusiness(scope, retired.scope())
                || !scope.pipelineId().equals(retired.scope().pipelineId())
                || scope.stateGeneration() <= retired.scope().stateGeneration()) return false;
        var target = prior.target();
        if (!MongoPipelineRetirementFacts.sameBusiness(scope, target)
                || !scope.pipelineId().equals(target.pipelineId())
                || target.stateGeneration() > retired.scope().stateGeneration()) return false;
        if (target.equals(retired.scope()) && !retired.preparationId().equals(prior.marker().get(PREPARATION_ID))) return false;
        return prior.epoch() < retired.epoch() && retired.epoch() < state.getLong(EPOCH)
                && prior.writeFence() < retired.writeFence() && retired.writeFence() < state.getLong(RUNTIME_WRITE_FENCE)
                && prior.claim().claimGeneration() < retired.claim().claimGeneration()
                && retired.claim().claimGeneration() < row.getLong(CLAIM_GENERATION)
                && prior.claim().executionGeneration() <= retired.claim().executionGeneration()
                && retired.claim().executionGeneration() <= row.getLong(EXECUTION_GENERATION);
    }

    /**
     * Tolerates a structurally valid marker left by an earlier generation of the same pipeline when
     * no retirement record is present, bounded strictly below live checkpoint and claim counters.
     * It never authorizes current state and is overwritten by the next clearing replacement.
     */
    private static boolean isStalePriorGenerationMarker(Document row, PipelineIntentScope scope, Document state,
            PriorMarker prior) {
        var target = prior.target();
        return MongoPipelineRetirementFacts.sameBusiness(scope, target)
                && scope.pipelineId().equals(target.pipelineId())
                && target.stateGeneration() < scope.stateGeneration()
                && prior.epoch() < state.getLong(EPOCH)
                && prior.writeFence() < state.getLong(RUNTIME_WRITE_FENCE)
                && prior.claim().claimGeneration() < row.getLong(CLAIM_GENERATION)
                && prior.claim().executionGeneration() <= row.getLong(EXECUTION_GENERATION);
    }
    private static TapstateException unreadable(PipelineIntentScope scope) {
        return unreadable(scope, null);
    }
    private static TapstateException unreadable(PipelineIntentScope scope, Throwable cause) {
        return new TapstateException(IoError.DOCUMENT_UNREADABLE, java.util.Map.of("id", scope.pipelineId(), "field", "pipeline-rebuild"), cause);
    }
    private static Document marker(Receipt receipt) {
        var original = receipt.preparation();
        return new Document(FORMAT_VERSION, 1).append(OPERATION_ID, original.request().operationId()).append(CONFIRMATION_HASH, original.confirmationHash())
                .append(ORIGINAL_SCOPE, MongoPipelinePreparationFacts.scope(original.request().originalScope()))
                .append(TARGET_SCOPE, MongoPipelinePreparationFacts.scope(original.request().targetScope())).append(PREPARATION_ID, original.preparationId())
                .append(PREVIOUS_PREPARATION_ID, original.previousPreparationId()).append(ISSUER_NODE, WorkloadClaimDocuments.stored(receipt.issuerNode()))
                .append(CLAIM, WorkloadClaimDocuments.stored(receipt.claim())).append(CHECKPOINT_EPOCH, receipt.checkpointEpoch()).append(RUNTIME_WRITE_FENCE, receipt.runtimeWriteFence());
    }
    private record Receipt(MongoCachePipelineRebuilds owner, PipelineRebuildPreparation preparation, WorkloadClaimFence issuerNode, WorkloadClaimFence claim,
            long checkpointEpoch, long runtimeWriteFence) implements PipelineRebuildReceipt {}
    static void requireVerifiedReceipt(PipelineRebuildReceipt receipt) {
        if (!(receipt instanceof Receipt)) throw fenced();
    }
    /** Cross-domain callers perform this CACHE read before entering their CONFIG transaction. */
    static void requireCurrentReceipt(PipelineRebuildReceipt candidate) {
        requireVerifiedReceipt(candidate);
        var receipt = (Receipt) candidate;
        var owner = receipt.owner();
        StoreIo.run(() -> {
            owner.active(receipt.preparation());
            new MongoCacheMetadataStructure(owner.database, owner.retention).verifyAll(PREPARE_STRUCTURES);
            try (var session = owner.client.startSession()) {
                session.withTransaction(() -> {
                    owner.active(receipt.preparation());
                    new MongoCacheBusinessIdentity(owner.database, owner.business).requireAdmissionState(session);
                    var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(owner.database);
                    var row = claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(receipt.claim().key()))).first();
                    if (row == null) throw rebuild(receipt.preparation().request().targetScope());
                    var current = new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(row);
                    var verified = owner.retained(session, receipt.preparation(), row, current);
                    if (!marker(receipt).equals(marker(verified))) throw fenced();
                    owner.active(receipt.preparation());
                    return null;
                }, TRANSACTION);
            }
        });
    }

    private void active(PipelineRebuildPreparation original) { requireActive.run(); MongoPipelineStateRebuilds.requireOriginalActive(original); }
    private static TapstateException fenced() { return MongoCachePipelineAccess.claimFenced(); }
    private static TapstateException rebuild(PipelineIntentScope scope) { return MongoCachePipelinePreparations.rebuild(scope); }
}
