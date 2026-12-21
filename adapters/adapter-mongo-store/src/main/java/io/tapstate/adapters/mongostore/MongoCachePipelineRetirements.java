package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.spi.store.*;
import org.bson.Document;
import java.time.Duration;
import java.util.*;
import java.util.function.Function;

/** Existing-only retirement; a known claim and its counters are never deleted or recreated. */
final class MongoCachePipelineRetirements implements PipelineCacheRetirements {
    private static final String PIPELINE_PREPARATION = "pipelinePreparation";
    private static final String PIPELINE_RETIREMENT = "pipelineRetirement";
    private static final String PIPELINE_SCOPE = "pipelineScope";
    private static final String EPOCH = "epoch";
    private static final String RUNTIME_WRITE_FENCE = "runtimeWriteFence";
    private static final TransactionOptions TRANSACTION=TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final List<SystemCollections> COMPLETED_STRUCTURES = List.of(
            SystemCollections.CACHE_WORKLOAD_CLAIMS, SystemCollections.CACHE_PIPELINE_STATE,
            SystemCollections.CACHE_OPERATOR_CLEANUP, SystemCollections.CACHE_DERIVED_SCHEMAS);
    private static final List<SystemCollections> RETIRE_STRUCTURES = buildRetireStructures();

    private static List<SystemCollections> buildRetireStructures() {
        var tables = new LinkedHashSet<SystemCollections>();
        tables.addAll(MongoCacheMetadataStructure.DIRECT_TABLES);
        tables.addAll(MongoCacheMetadataStructure.SRS_TABLES);
        tables.add(SystemCollections.CACHE_OPERATOR_CLEANUP);
        tables.add(SystemCollections.CACHE_PIPELINE_STATE);
        tables.add(SystemCollections.CACHE_DERIVED_SCHEMAS);
        tables.add(SystemCollections.CACHE_PIPELINE_OBSERVATION);
        return List.copyOf(tables);
    }
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope business;
    private final Runnable active;
    private final MongoStructureProof structures;
    private final java.util.function.Function<String, java.security.PublicKey> joinTrust;

    MongoCachePipelineRetirements(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active) {
        this(client, database, business, active, null, null);
    }

    MongoCachePipelineRetirements(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active,
            MongoStructureProof structures) {
        this(client, database, business, active, structures, null);
    }

    MongoCachePipelineRetirements(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable active,
            MongoStructureProof structures, java.util.function.Function<String, java.security.PublicKey> joinTrust) {
        this.joinTrust = joinTrust;
        this.client = Objects.requireNonNull(client);
        this.database = Objects.requireNonNull(database);
        this.business = Objects.requireNonNull(business);
        this.active = Objects.requireNonNull(active);
        this.structures = structures;
    }

    @Override public PipelineRetirementReceipt retire(PipelineRetirementPreparation original, WorkloadClaimFence currentNode) {
        MongoPipelineRetirements.requireOriginalPending(original);
        return retire(original, currentNode, original.request().cache());
    }

    @Override public PipelineRetirementReceipt retire(PipelineRetirementPreparation original, WorkloadClaimFence currentNode,
            Optional<PipelineRetirementRequest.CacheOriginal> isolated) {
        MongoPipelineRetirements.requireOriginalPending(original);
        Objects.requireNonNull(isolated);
        requireScope(original.request().scope());
        Objects.requireNonNull(currentNode);
        var receipt = checkpointTransaction(original, session -> retireInTransaction(session, original, currentNode, isolated));
        if (original.request().cache().isPresent()) {
            MongoCachePipelineObservationStore.reap(database, MongoCachePipelineObservationStore.scopeFilter(original.request().scope()));
        }
        return receipt;
    }

    private Receipt retireInTransaction(ClientSession session, PipelineRetirementPreparation original,
            WorkloadClaimFence currentNode, Optional<PipelineRetirementRequest.CacheOriginal> isolated) {
        MongoCachePipelinePreparations.proveNode(session, database, business, currentNode);
        if (original.request().cache().isEmpty()) {
            return retireUnprepared(session, original);
        }
        var scope = original.request().scope();
        var declared = original.request().cache().orElseThrow();
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var row = claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(declared.claim().key()))).first();
        if (row == null) throw rebuild(scope);
        var replayed = replayAlreadyRetired(session, original, scope, row);
        if (replayed != null) return replayed;
        var request = isolated.orElseThrow(MongoCachePipelineRetirements::fenced);
        var claimWriter = new MongoWorkloadClaimStore(claims).inStrictSession(session);
        var claim = validateRetireCandidate(original, scope, declared, request, claimWriter, row);
        return commitRetirement(session, original, currentNode, new RetireTarget(scope, request, claimWriter, row, claim));
    }

    private record RetireTarget(PipelineIntentScope scope, PipelineRetirementRequest.CacheOriginal request,
            MongoWorkloadClaimStore claimWriter, Document row, WorkloadClaim claim) {}

    private Receipt retireUnprepared(ClientSession session, PipelineRetirementPreparation original) {
        if (original.previousPreparation().phase() != PipelinePreparation.Phase.UNASSIGNED) throw fenced();
        if (original.predecessor().isPresent()) verifyRetired(session, original.predecessor().orElseThrow());
        else requireAbsent(session, original.request().scope());
        models(original.request().scope()).retireInTransaction(session, true);
        return new Receipt(this, original, original.predecessor());
    }

    private Receipt replayAlreadyRetired(ClientSession session, PipelineRetirementPreparation original,
            PipelineIntentScope scope, Document row) {
        if (!(row.get(PIPELINE_RETIREMENT) instanceof Document saved)) return null;
        var retired = MongoPipelineRetirementFacts.cache(saved);
        if (!retired.scope().equals(scope) || !retired.operationId().equals(original.request().operationId())) return null;
        verifyRetired(session, retired);
        models(scope).retireInTransaction(session, false);
        return new Receipt(this, original, Optional.of(retired));
    }

    private WorkloadClaim validateRetireCandidate(PipelineRetirementPreparation original, PipelineIntentScope scope,
            PipelineRetirementRequest.CacheOriginal declared, PipelineRetirementRequest.CacheOriginal request,
            MongoWorkloadClaimStore claimWriter, Document row) {
        if (!request.claim().key().equals(declared.claim().key())
                || request.claim().claimGeneration() < declared.claim().claimGeneration()
                || request.claim().executionGeneration() < declared.claim().executionGeneration()
                || request.epoch() < declared.epoch()) throw fenced();
        var claim = claimWriter.decodeStored(row);
        if (!request.claim().equals(WorkloadClaimFence.from(claim))
                || !MongoPipelinePreparationFacts.scope(scope).equals(row.get(PIPELINE_SCOPE))
                || MongoCachePipelinePreparations.phase(row, scope) != PipelineCachePreparations.Phase.PREPARED
                || !original.previousPreparation().preparationId().equals(row.get(PIPELINE_PREPARATION, Document.class).get("preparationId"))) {
            throw fenced();
        }
        return claim;
    }

    private Receipt commitRetirement(ClientSession session, PipelineRetirementPreparation original,
            WorkloadClaimFence currentNode, RetireTarget target) {
        var scope = target.scope();
        var request = target.request();
        var claim = target.claim();
        var access = new MongoCachePipelineAccess(client, database, scope, null, () -> check(original));
        var state = access.state(session, target.row());
        if (state.getLong(EPOCH) != request.epoch() || request.epoch() >= Long.MAX_VALUE - 2
                || state.getLong(RUNTIME_WRITE_FENCE) >= Long.MAX_VALUE - 2
                || claim.claimGeneration() >= Long.MAX_VALUE - 2) throw rebuild(scope);
        new MongoSrsConsumerStore(client, database, business, () -> check(original), () -> {}).requireDetachedPipeline(session, scope, true);
        MongoPipelineSourcePreparations.retained(target.row(), scope);
        var retiredClaim = new WorkloadClaimFence(claim.key(), currentNode.owner(), claim.claimGeneration() + 1,
                claim.executionGeneration(), claim.topologyRevision());
        long epoch = state.getLong(EPOCH) + 1;
        long write = state.getLong(RUNTIME_WRITE_FENCE) + 1;
        MongoJoinResultStore.retirement(session, database, scope, joinTrust, true);
        String hash = MongoOperatorInventory.retireDeletion(session, database, original, retiredClaim, epoch, write, target.row());
        var retired = new PipelineRetiredState(scope, original.request().operationId(), retiredClaim, epoch, write,
                original.previousPreparation().preparationId(), hash);
        var expected = WorkloadClaimDocuments.live(request.claim());
        expected.remove("$expr");
        expected.append(PIPELINE_SCOPE, MongoPipelinePreparationFacts.scope(scope))
                .append(PIPELINE_PREPARATION, target.row().get(PIPELINE_PREPARATION));
        var values = new Document("ownerNodeId", retiredClaim.owner().nodeId())
                .append("ownerBootId", retiredClaim.owner().bootId())
                .append("claimGeneration", retiredClaim.claimGeneration())
                .append(PIPELINE_PREPARATION, MongoCachePipelinePreparations.marker(retired.preparationId(), PipelineCachePreparations.Phase.RETIRED))
                .append(PIPELINE_RETIREMENT, MongoPipelineRetirementFacts.cache(retired));
        if (!target.claimWriter().retirePipelineLease(expected, values)) throw fenced();
        var checkpoint = new Document("stateJson", StateJson.of(PipelineState.STOPPED))
                .append(EPOCH, epoch).append(RUNTIME_WRITE_FENCE, write);
        if (!MongoCachePipelineStateStore.update(database, session, state, new Document("$set", checkpoint))) throw fenced();
        MongoCachePipelineRunProgressStore.deleteOriginal(database, session, scope);
        models(scope).retireInTransaction(session, false);
        return new Receipt(this, original, Optional.of(retired));
    }
    @Override public Optional<PipelineRetirementReceipt> completed(PipelineRetirementPreparation original, WorkloadClaimFence node) {
        MongoPipelineRetirements.requireOriginalPending(original); requireScope(original.request().scope()); Objects.requireNonNull(node);
        return readTransaction(original, COMPLETED_STRUCTURES, true, session -> {
            MongoCachePipelinePreparations.proveNode(session, database, business, node);
            if (original.request().cache().isEmpty()) return Optional.empty();
            var scope = original.request().scope(); var key = original.request().cache().orElseThrow().claim().key();
            var row = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
            if (row == null) throw rebuild(scope);
            if (!(row.get(PIPELINE_RETIREMENT) instanceof Document saved)) return Optional.empty();
            var retired = MongoPipelineRetirementFacts.cache(saved);
            if (!retired.scope().equals(scope) || !retired.operationId().equals(original.request().operationId())) return Optional.empty();
            verifyRetired(session, retired); models(scope).requireAbsentInTransaction(session);
            return Optional.of(new Receipt(this, original, Optional.of(retired)));
        });
    }
    void verifyRetired(ClientSession session,PipelineRetiredState retired) {
        requireScope(retired.scope());var claims=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var row=claims.find(session,new Document("_id",MongoWorkloadClaimStore.id(retired.claim().key()))).first();if(row==null)throw rebuild(retired.scope());
        var claim=new MongoWorkloadClaimStore(claims).inStrictSession(session).decodeStored(row);
        if(!retired.claim().equals(WorkloadClaimFence.from(claim)) || !MongoPipelinePreparationFacts.scope(retired.scope()).equals(row.get(PIPELINE_SCOPE))
                || !MongoPipelineRetirementFacts.cache(retired).equals(row.get(PIPELINE_RETIREMENT))
                || !MongoCachePipelinePreparations.marker(retired.preparationId(),PipelineCachePreparations.Phase.RETIRED).equals(row.get(PIPELINE_PREPARATION)))throw fenced();
        var state=SystemCollections.CACHE_PIPELINE_STATE.on(database).find(session,new Document("_id",retired.scope().pipelineId())).first();
        if(state==null || !MongoPipelinePreparationFacts.scope(retired.scope()).equals(state.get("scope")) || !Long.valueOf(retired.epoch()).equals(state.get(EPOCH))
                || !Long.valueOf(retired.writeFence()).equals(state.get(RUNTIME_WRITE_FENCE)) || !StateJson.of(PipelineState.STOPPED).equals(state.get("stateJson")))throw rebuild(retired.scope());
        MongoOperatorInventory.requireDeleted(session,database,retired);
    }
    private void requireAbsent(ClientSession session, PipelineIntentScope scope) {
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, scope.pipelineId());
        var checks = new LinkedHashMap<String, Document>();
        checks.put(SystemCollections.CACHE_WORKLOAD_CLAIMS.collectionName(), new Document("_id", MongoWorkloadClaimStore.id(key)));
        checks.put(SystemCollections.CACHE_PIPELINE_STATE.collectionName(), new Document("_id", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_OPERATOR_CLEANUP.collectionName(), new Document("_id.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.SRS_CONSUMERS.collectionName(), new Document("pipelineId", scope.pipelineId()));
        for (var table : List.of(SystemCollections.CACHE_NEST_STATE, SystemCollections.CACHE_JOIN_FACTS,
                SystemCollections.CACHE_JOIN_DIMENSIONS, SystemCollections.CACHE_JOIN_INDEXES,
                SystemCollections.CACHE_JOIN_WRITERS, SystemCollections.CACHE_AGGREGATE_STATE)) {
            checks.put(table.collectionName(), new Document("_id.placement.scope.pipelineId", scope.pipelineId()));
        }
        checks.put(SystemCollections.DIRECT_CHANNEL_OFFSETS.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.DIRECT_BATCHES.collectionName(), new Document("_id.channel.scope.pipelineId", scope.pipelineId()));
        for (var table : MongoCacheMetadataStructure.NEST_LOAD_TABLES) {
            checks.put(table.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        }
        checks.put(SystemCollections.CACHE_NEST_SHAPES.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_SINK_PREPARATIONS.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_SNAPSHOT_ORDERS.collectionName(), new Document("_id.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_SNAPSHOT_COUNTS.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_PIPELINE_RATE_HISTORY.collectionName(), new Document("scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_PIPELINE_NODE_MINUTES.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_PIPELINE_EXECUTION_GRAPHS.collectionName(), new Document("_id.scope.pipelineId", scope.pipelineId()));
        checks.put(SystemCollections.CACHE_PIPELINE_OBSERVATION.collectionName(), MongoCachePipelineObservationStore.scopeFilter(scope));
        var stages = new ArrayList<Document>(checks.size() + 2);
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
            if (found != null && !found.isEmpty()) throw rebuild(scope);
        }
    }

    void requireUnpreparedAbsent(PipelineIntentScope scope, Duration rateRetention) {
        requireScope(scope);
        StoreIo.run(() -> {
            active.run();
            verifyStructures(RETIRE_STRUCTURES, rateRetention);
            try (var session = client.startSession()) {
                session.withTransaction(() -> {
                    active.run();
                    new MongoCacheBusinessIdentity(database, business).requireReady(session);
                    requireAbsent(session, scope);
                    active.run();
                    return null;
                }, TRANSACTION);
            }
        });
    }
    private MongoCacheDerivedSchemaStore models(PipelineIntentScope scope) {
        return new MongoCacheDerivedSchemaStore(new MongoCachePipelineAccess(client, database, scope, null, active));
    }
    private record Receipt(MongoCachePipelineRetirements owner,PipelineRetirementPreparation preparation,Optional<PipelineRetiredState> retiredState) implements PipelineRetirementReceipt {}
    static void requireNativeReceipt(PipelineRetirementReceipt receipt) {
        if(!(receipt instanceof Receipt))throw fenced();MongoPipelineRetirements.requireOriginalActive(receipt.preparation());
    }
    static void requireCurrentReceipt(PipelineRetirementReceipt candidate) {
        requireCurrentReceipt(candidate, null);
    }
    static void requireCurrentReceipt(PipelineRetirementReceipt candidate, WorkloadClaimFence node) {
        requireNativeReceipt(candidate);
        var receipt = (Receipt) candidate;
        boolean present = receipt.retiredState().isPresent();
        var required = present ? COMPLETED_STRUCTURES : RETIRE_STRUCTURES;
        var kind = present ? MongoStructureProof.Kind.PIPELINE_RETIREMENT_COMPLETED : MongoStructureProof.Kind.PIPELINE_RETIREMENT_WRITE;
        receipt.owner.readTransaction(receipt.preparation(), required, kind, session -> {
            if (node != null) MongoCachePipelinePreparations.proveNode(session, receipt.owner.database, receipt.owner.business, node);
            if (present) receipt.owner.verifyRetired(session, receipt.retiredState().orElseThrow());
            else receipt.owner.requireAbsent(session, receipt.preparation().request().scope());
            receipt.owner.models(receipt.preparation().request().scope()).requireAbsentInTransaction(session);
            return null;
        });
    }
    private <T> T checkpointTransaction(PipelineRetirementPreparation original, Function<ClientSession, T> action) {
        return MongoCachePipelineStateStore.writeTransaction(client, original.request().scope().pipelineId(),
                () -> writeTransaction(original, action));
    }
    private <T> T writeTransaction(PipelineRetirementPreparation original, Function<ClientSession, T> action) {
        return executeTransaction(original,
                () -> verifyCachedStructures(RETIRE_STRUCTURES, MongoStructureProof.Kind.PIPELINE_RETIREMENT_WRITE),
                true, action);
    }
    private <T> T readTransaction(PipelineRetirementPreparation original, List<SystemCollections> required,
            boolean reusableProof, Function<ClientSession, T> action) {
        var kind = reusableProof ? MongoStructureProof.Kind.PIPELINE_RETIREMENT_COMPLETED : null;
        return readTransaction(original, required, kind, action);
    }

    private <T> T readTransaction(PipelineRetirementPreparation original, List<SystemCollections> required,
            MongoStructureProof.Kind proofKind, Function<ClientSession, T> action) {
        return executeTransaction(original, () -> verifyCachedStructures(required, proofKind), false, action);
    }

    private <T> T executeTransaction(PipelineRetirementPreparation original, Runnable verifyStructure,
            boolean reserveAdmission, Function<ClientSession, T> action) {
        return StoreIo.call(() -> {
            try {
                check(original);
                verifyStructure.run();
                try (var session = client.startSession()) {
                    return session.withTransaction(() -> {
                        check(original);
                        var identity = new MongoCacheBusinessIdentity(database, business);
                        if (reserveAdmission) {
                            var reserved = identity.reserveClaimAdmission(session);
                            identity.admitReservedClaim(session, reserved);
                        } else {
                            identity.requireAdmissionState(session);
                        }
                        T result = action.apply(session);
                        check(original);
                        return result;
                    }, TRANSACTION);
                }
            } catch (RuntimeException failure) {
                if (structures != null) structures.clear();
                throw failure;
            }
        });
    }

    private void verifyCachedStructures(List<SystemCollections> required, MongoStructureProof.Kind proofKind) {
        if (proofKind == MongoStructureProof.Kind.PIPELINE_RETIREMENT_COMPLETED
                && structures != null && structures.remaining(MongoStructureProof.Kind.PIPELINE_RETIREMENT_WRITE) > 0) {
            return;
        }
        if (proofKind != null && structures != null) {
            structures.require(proofKind, () -> verifyStructures(required, MongoRateHistoryStore.DEFAULT_RETENTION));
            return;
        }
        verifyStructures(required, MongoRateHistoryStore.DEFAULT_RETENTION);
    }

    private void verifyStructures(List<SystemCollections> required, Duration retention) {
        new MongoCacheMetadataStructure(database, retention).verifyAll(required);
    }
    private void check(PipelineRetirementPreparation original){active.run();MongoPipelineRetirements.requireOriginalActive(original);}
    private void requireScope(PipelineIntentScope scope){if(!business.equals(new CacheBusinessScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation())))throw MongoCacheBusinessIdentity.businessFenced();}
    private static TapstateException fenced(){return MongoPipelineRetirementFacts.fenced();}
    private static TapstateException rebuild(PipelineIntentScope scope){return MongoCachePipelinePreparations.rebuild(scope);}
}
