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
import io.tapstate.core.model.ReadMode;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.FirstPipelineCreation;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineCachePreparations;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelinePreparationInputs;
import io.tapstate.spi.store.PipelinePreparationReceipt;
import io.tapstate.spi.store.PipelineStatePreparations;
import io.tapstate.spi.store.WorkloadClaim;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimReading;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

/** Insert-once first preparation and existing-only continuation on one original CACHE client. */
final class MongoCachePipelinePreparations implements PipelineCachePreparations {
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final CacheBusinessScope business;
    private final Runnable requireActive;
    private final MongoCollection<Document> claims;
    private final MongoCollection<Document> states;

    private final boolean admitted;

    MongoCachePipelinePreparations(MongoClient client, MongoDatabase database, CacheBusinessScope business, Runnable requireActive) {
        this(client, database, business, requireActive, false);
    }

    MongoCachePipelinePreparations(MongoClient client, MongoDatabase database, CacheBusinessScope business,
            Runnable requireActive, boolean admitted) {
        this.admitted = admitted;
        this.client = Objects.requireNonNull(client, "client"); this.database = Objects.requireNonNull(database, "database");
        this.business = Objects.requireNonNull(business, "business"); this.requireActive = Objects.requireNonNull(requireActive, "requireActive");
        this.claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        this.states = SystemCollections.CACHE_PIPELINE_STATE.on(database);
    }

    @Override public Reservation reserveFirst(FirstPipelineCreation invocation, Duration ttl) {
        // Consumption precedes every metadata callback, guard, validation and IO in this logical call.
        FirstPipelineCreation original = MongoPipelineStatePreparations.consumeFirst(invocation);
        PipelinePreparation preparation = original.preparation();
        var inputs = Objects.requireNonNull(original.inputs(),"inputs");
        for (var channel : inputs.directChannels()) if (!channel.context().scope().equals(preparation.scope())) throw rebuild(preparation.scope());
        requireIssued(preparation); positive(ttl); requireScope(preparation.scope());
        var retirement=MongoPipelineStatePreparations.retirement(original);
        var recovery=MongoPipelineStatePreparations.cacheRecovery(original);
        return transaction(preparation.scope(), true, original::requireActive, session -> {
            WorkloadClaimFence node = MongoPipelineStatePreparations.reservationNode(original);
            Date serverNow = proveNode(session, node);
            if (recovery.isPresent()) {
                if (!recovery.orElseThrow().targetScope().equals(preparation.scope())) throw rebuild(preparation.scope());
            } else if(retirement.isPresent()) {
                var result=retirement.orElseThrow();
                if(result.scope().stateGeneration()+1!=preparation.scope().stateGeneration() || !result.scope().pipelineId().equals(preparation.pipelineId()))throw rebuild(preparation.scope());
                if(MongoPipelineRetirementFacts.sameBusiness(result.scope(),preparation.scope()) && result.cache().isPresent())
                    return reserveRetired(session,preparation,inputs,result.cache().orElseThrow(),node,serverNow,ttl);
            } else if(preparation.scope().stateGeneration()!=1)throw rebuild(preparation.scope());
            if (admitted) requireVacant(session, preparation.scope(), true);
            else {
                if (claimRow(session, preparation.scope()) != null || stateRow(session, preparation.scope()) != null || inventoryExists(session, preparation.scope())) throw rebuild(preparation.scope());
                MongoPipelineSourcePreparations.requireEmpty(session,database,preparation.scope());
                MongoSinkPreparationStore.requireEmpty(session,database,preparation.scope());
            }
            var key = pipelineKey(preparation.scope());
            Document fields = new Document("_id", MongoWorkloadClaimStore.id(key)).append("clusterId", key.clusterId())
                    .append("resourceType", key.type().name()).append("resourceId", key.resourceId())
                    .append("ownerNodeId", node.owner().nodeId()).append("ownerBootId", node.owner().bootId())
                    .append("claimGeneration", 1L).append("executionGeneration", 0L).append("topologyRevision", node.topologyRevision())
                    .append("pipelineScope", MongoPipelinePreparationFacts.scope(preparation.scope()))
                    .append("pipelinePreparation", marker(preparation.preparationId(), Phase.RESERVED))
                    .append("pipelineSources",MongoPipelineSourcePreparations.encode(inputs))
                    .append("sinkPreparations",MongoSinkPreparationStore.initial(preparation.preparationId()));
            Document row = raw(session).insertPipelineReservation(fields, serverNow, ttl);
            return new Reservation(preparation.scope(), preparation.preparationId(), Phase.RESERVED,
                    WorkloadClaimFence.from(admitted ? raw(session).decodeStored(row) : raw(session).read(key).orElseThrow().claim()));
        });
    }

    @Override public Reservation resume(PipelinePreparation original, WorkloadClaimFence currentNode, Duration ttl) {
        requireIssued(original); requireScope(original.scope()); positive(ttl); requireNode(currentNode);
        return transaction(original.scope(), false, () -> {}, session -> {
            Document row = requireOriginal(session, original.scope(), original.preparationId());
            var inputs = MongoPipelineSourcePreparations.retained(session,database,original.scope());
            Phase phase = phase(row, original.scope());
            WorkloadClaimReading retained = raw(session).read(pipelineKey(original.scope())).orElseThrow();
            if (phase == Phase.PREPARED) {
                verifyInitial(session, original.scope(), retained.claim());
                return new Reservation(original.scope(), original.preparationId(), phase, WorkloadClaimFence.from(retained.claim()));
            }
            requireUnseeded(session,original.scope(),row);
            MongoSinkPreparationStore.requireEmpty(session,database,original.scope());
            MongoPipelineSourcePreparations.requireEmpty(session,database,original.scope());
            new MongoCacheBusinessIdentity(database, business).admitClaim(session);
            proveNode(session, currentNode);
            WorkloadClaim claim = retained.claim();
            requireInitialClaim(session,claim, original.scope());
            if (claim.claimGeneration() >= Long.MAX_VALUE - 1) throw rebuild(original.scope());
            // This helper cannot create a missing key. A concurrent delete aborts or yields no match.
            var acquired = raw(session).acquireExisting(claim.key(), currentNode.owner(), currentNode.topologyRevision(), ttl);
            if (!acquired.acquired()) throw claimFenced();
            requireInitialClaim(session,acquired.claim(), original.scope());
            return new Reservation(original.scope(), original.preparationId(), Phase.RESERVED, WorkloadClaimFence.from(acquired.claim()));
        });
    }

    @Override public PipelinePreparationReceipt seed(Reservation original, PipelineStatePreparations configuration, Instant touchTime) {
        return seed(original, () -> configuration.requireIssued(original.scope(), original.preparationId()), touchTime);
    }

    @Override public PipelinePreparationReceipt seedDeferred(Reservation original, PipelineStatePreparations configuration,
            io.tapstate.spi.store.PipelineIntentStore.PendingStart pending, Instant touchTime) {
        if (!original.scope().equals(pending.intent().scope())) throw rebuild(original.scope());
        return seed(original, () -> configuration.requireIssuedDeferred(pending, original.preparationId()), touchTime);
    }

    private PipelinePreparationReceipt seed(Reservation original, Runnable requireIssued, Instant touchTime) {
        Objects.requireNonNull(original, "original");
        Objects.requireNonNull(touchTime, "touchTime"); requireScope(original.scope());
        requireActive.run();
        // Cross-domain validation is deliberately outside the CACHE transaction and its retry callback.
        requireIssued.run();
        checkpointTransaction(original.scope(), false, () -> {}, session -> {
            var birth = admitted ? readBirthFacts(session, original.scope(), false) : null;
            Document row = requireOriginal(session, original.scope(), original.preparationId(),
                    birth == null || birth.original() == null ? claimRow(session, original.scope()) : birth.original());
            var inputs = admitted ? MongoPipelineSourcePreparations.retained(row, original.scope())
                    : MongoPipelineSourcePreparations.retained(session,database,original.scope());
            WorkloadClaim claim = admitted ? raw(session).decodeStored(row)
                    : raw(session).read(pipelineKey(original.scope())).orElseThrow().claim();
            if (phase(row, original.scope()) == Phase.PREPARED) {
                if (!original.claim().equals(WorkloadClaimFence.from(claim))) throw claimFenced();
                verifyInitial(session, original.scope(), claim);
                return null;
            }
            requireInitialClaim(claim, original.scope(), admitted ? row : claimRow(session, original.scope()));
            boolean vacant = birth != null && birth.original() != null && retiredBirth(row, original.scope()).isEmpty();
            if (vacant) requireVacant(session, original.scope(), birth.probes(), false);
            else {
                requireUnseeded(session,original.scope(),row);
                MongoSinkPreparationStore.requireEmpty(session,database,original.scope());
            }
            Document filter = WorkloadClaimDocuments.live(original.claim())
                    .append("pipelineScope", MongoPipelinePreparationFacts.scope(original.scope()))
                    .append("pipelinePreparation", marker(original.preparationId(), Phase.RESERVED));
            if (claims.updateOne(session, filter, new Document("$set", new Document("pipelinePreparation", marker(original.preparationId(), Phase.PREPARED))))
                    .getMatchedCount() != 1) throw claimFenced();
            var prior=retiredBirth(row,original.scope());
            var initial=new Document("_id",original.scope().pipelineId()).append("scope",MongoPipelinePreparationFacts.scope(original.scope()))
                    .append("stateJson",StateJson.of(PipelineState.NEW)).append("epoch",prior.map(value -> value.epoch()+1).orElse(0L))
                    .append("touchMillis",touchTime.toEpochMilli()).append("runtimeWriteFence",prior.map(value -> value.writeFence()+1).orElse(1L));
            var retired = prior.map(old -> new Document("_id", original.scope().pipelineId())
                    .append("scope", MongoPipelinePreparationFacts.scope(old.scope()))
                    .append("epoch", old.epoch()).append("runtimeWriteFence", old.writeFence())).orElse(null);
            if (!MongoCachePipelineStateStore.seed(database, session, initial, retired)) throw rebuild(original.scope());
            var history = new MongoCacheClusterHistory(database);
            if (history.published(session)) history.seedPipeline(session, original.scope(), original.preparationId());
            if (admitted) MongoOperatorInventory.insertInitial(session, database, original.scope(), original.preparationId());
            else MongoOperatorInventory.prepareInitial(session, database, original.scope(), original.preparationId());
            if (!vacant || !inputs.directChannels().isEmpty())
                MongoPipelineSourcePreparations.seedInitial(session,database,original.scope(),inputs);
            MongoSnapshotStateStore.seedInitial(session,database,original.scope());
            return null;
        });
        requireActive.run();
        return new Receipt(original.scope(), original.preparationId());
    }

    @Override public void verifySources(PipelineIntentScope scope, PipelinePreparationInputs expected) {
        verifySources(scope, expected, null);
    }

    @Override public void verifySources(PipelineIntentScope scope, PipelinePreparationInputs expected, ReadMode expectedMode) {
        Objects.requireNonNull(expected, "expected");
        requireScope(scope);
        var access = new MongoCachePipelineAccess(client, database, scope, null, requireActive);
        access.metadataTransaction(SystemCollections.DIRECT_CHANNEL_OFFSETS, false, session -> {
            verifyRetainedSources(session, scope, expected, MongoPipelineSourcePreparations.claim(session, database, scope), expectedMode);
            return null;
        });
    }

    @Override public RetainedSinks verifySourcesAndInspectSinks(PipelineIntentScope scope,
            PipelinePreparationInputs expected, WorkloadClaimFence original, Runnable requireSinkActive) {
        return verifySourcesAndInspectSinks(scope, expected, null, original, requireSinkActive);
    }

    @Override public RetainedSinks verifySourcesAndInspectSinks(PipelineIntentScope scope,
            PipelinePreparationInputs expected, ReadMode expectedMode, WorkloadClaimFence original, Runnable requireSinkActive) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(requireSinkActive, "requireSinkActive");
        requireScope(scope);
        var access = new MongoCachePipelineAccess(client, database, scope, Objects.requireNonNull(original, "original"),
                requireActive);
        var sinks = new MongoSinkPreparationStore(access);
        boolean[] checkingSink = {false};
        RetainedSinks prepared;
        try {
            prepared = access.retainedStartRead((session, claim) -> {
                checkingSink[0] = false;
                verifyRetainedSources(session, scope, expected, claim, expectedMode);
                checkingSink[0] = true;
                requireSinkActive.run();
                var present = sinks.retainedSinks(session, claim);
                requireSinkActive.run();
                return present;
            });
        } catch (RuntimeException failure) {
            if (checkingSink[0]) requireSinkActive.run();
            throw failure;
        }
        requireSinkActive.run();
        return prepared;
    }

    private void verifyRetainedSources(ClientSession session, PipelineIntentScope scope, PipelinePreparationInputs expected,
            Document claim, ReadMode expectedMode) {
        var original = MongoPipelineSourcePreparations.retained(claim, scope);
        verifyTableSelection(scope, expected, original, expectedMode, false);
        MongoPipelineSourcePreparations.verifyAll(session, client, database, scope, original, claim, requireActive);
        verifyCaptureOrder(scope, expected, original, expectedMode,
                MongoSnapshotStateStore.order(session, database, scope));
    }

    static boolean changesCaptureOrder(PipelinePreparationInputs expected, PipelinePreparationInputs original,
            ReadMode expectedMode) {
        return (expectedMode != null && expectedMode != ReadMode.SNAPSHOT_ONLY)
                || !expected.selectedTables().equals(original.selectedTables());
    }

    static void verifyCaptureOrder(PipelineIntentScope scope, PipelinePreparationInputs expected,
            PipelinePreparationInputs original, ReadMode expectedMode, Document order) {
        if (MongoSnapshotStateStore.hasCaptures(order) && changesCaptureOrder(expected, original, expectedMode)) {
            throw MongoPipelineSourcePreparations.identityUnproven(scope);
        }
    }

    static void verifyTableSelection(PipelineIntentScope scope, PipelinePreparationInputs expected,
            PipelinePreparationInputs original) {
        verifyTableSelection(scope, expected, original, null, false);
    }

    static void verifyTableSelection(PipelineIntentScope scope, PipelinePreparationInputs expected,
            PipelinePreparationInputs original, ReadMode expectedMode, boolean requireUnchangedSources) {
        if (!requireUnchangedSources && !MongoPipelineSourcePreparations.modeChanges(original, expected).isEmpty()) return;
        if (!original.sameRecovery(expected)) {
            for (var channel : original.directChannels()) {
                String binding = channel.context().sourceId();
                String requested = original.sourceHashes().get(binding);
                String latest = expected.sourceHashes().get(binding);
                if (latest != null && !requested.equals(latest) && !expected.directChannels().contains(channel)) {
                    throw new PipelineCachePreparations.BoundSourceRevisionChanged(scope.pipelineId(), requested, latest);
                }
            }
            throw MongoPipelineSourcePreparations.identityUnproven(scope);
        }
        if (!expected.sourceHashes().keySet().containsAll(original.sourceHashes().keySet())) {
            throw MongoPipelineSourcePreparations.identityUnproven(scope);
        }
        for (var entry : original.selectedTables().entrySet()) {
            if (!entry.getValue().isEmpty()
                    && expected.selectedTables().getOrDefault(entry.getKey(), Set.of()).isEmpty()) {
                throw MongoPipelineSourcePreparations.identityUnproven(scope);
            }
        }
        var added = new java.util.TreeSet<String>();
        expected.selectedTables().forEach((source, tables) -> tables.forEach(table -> {
            if (!original.selectedTables().getOrDefault(source, java.util.Set.of()).contains(table))
                added.add(source + "." + table);
        }));
        if (!added.isEmpty()) throw new TapstateException(IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED,
                Map.of("pipeline", scope.pipelineId(), "tables", String.join(", ", added)), null);
        if (expectedMode == ReadMode.SNAPSHOT_ONLY && !expected.selectedTables().equals(original.selectedTables())) {
            throw MongoPipelineSourcePreparations.identityUnproven(scope);
        }
        if (requireUnchangedSources && !expected.sourceHashes().equals(original.sourceHashes())) {
            throw MongoPipelineSourcePreparations.identityUnproven(scope);
        }
    }

    /** Only the verification path above can construct a production completion receipt. */
    private record Receipt(PipelineIntentScope scope, String preparationId) implements PipelinePreparationReceipt {}
    static void requireVerifiedReceipt(PipelinePreparationReceipt receipt) {
        if (!(receipt instanceof Receipt)) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }

    private Document requireOriginal(ClientSession session, PipelineIntentScope scope, String preparationId) {
        return requireOriginal(session, scope, preparationId, claimRow(session, scope));
    }

    private Document requireOriginal(ClientSession session, PipelineIntentScope scope, String preparationId, Document row) {
        if (row == null) throw rebuild(scope);
        if (admitted) raw(session).decodeStored(row);
        else if (raw(session).read(pipelineKey(scope)).isEmpty()) throw new java.util.NoSuchElementException("No value present");
        try {
            if (!(row.get("pipelineScope") instanceof Document stored) || !scope.equals(MongoPipelinePreparationFacts.scope(stored))) throw rebuild(scope);
            phase(row, scope);
            MongoSinkPreparationStore.requireInitial(row,preparationId,scope);
            if (!preparationId.equals(row.get("pipelinePreparation", Document.class).getString("preparationId"))) throw rebuild(scope);
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw rebuild(scope); }
        return row;
    }

    static Phase phase(Document row, PipelineIntentScope scope) {
        try {
            if (!(row.get("pipelinePreparation") instanceof Document marker)
                    || !marker.keySet().equals(Set.of("preparationId", "phase"))) throw rebuild(scope);
            String id = marker.getString("preparationId");
            if (!UUID.fromString(id).toString().equals(id)) throw rebuild(scope);
            return Phase.valueOf(marker.getString("phase"));
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw rebuild(scope); }
    }

    private void verifyInitial(ClientSession session, PipelineIntentScope scope, WorkloadClaim claim) {
        requireInitialClaim(session,claim, scope);
        Document row = stateRow(session, scope);
        var prior=retiredBirth(claimRow(session,scope),scope);
        if (row == null || !MongoPipelinePreparationFacts.scope(scope).equals(row.get("scope"))
                || !prior.map(value -> value.epoch()+1).orElse(0L).equals(row.get("epoch"))
                || !prior.map(value -> value.writeFence()+1).orElse(1L).equals(row.get("runtimeWriteFence"))
                || !StateJson.of(PipelineState.NEW).equals(row.get("stateJson")) || !(row.get("touchMillis") instanceof Long)) throw rebuild(scope);
        MongoSinkPreparationStore.requireEmpty(session,database,scope);
        var inputs = MongoPipelineSourcePreparations.retained(session,database,scope);
        MongoPipelineSourcePreparations.verifyInitial(session,database,scope,inputs);
        MongoSnapshotStateStore.verifyInitial(session,database,scope);
        var preparationId = claimRow(session, scope).get("pipelinePreparation", Document.class).getString("preparationId");
        try { MongoOperatorInventory.requireInitial(session, database, scope, preparationId); }
        catch (TapstateException invalid) { throw rebuild(scope); }
        var history = new MongoCacheClusterHistory(database);
        if (history.published(session)) history.requirePipeline(session, scope, preparationId);
    }
    private void requireInitialClaim(ClientSession session,WorkloadClaim claim, PipelineIntentScope scope) {
        // Reuse preserves the complete execution history; the captured terminal predecessor proves it.
        requireInitialClaim(claim, scope, claimRow(session, scope));
    }
    private void requireInitialClaim(WorkloadClaim claim, PipelineIntentScope scope, Document row) {
        var prior=retiredBirth(row,scope);
            if(prior.isPresent()) {
                var old=prior.orElseThrow();
                if(claim.claimGeneration()<=old.claim().claimGeneration() || claim.claimGeneration()>=Long.MAX_VALUE-1
                        || claim.executionGeneration()!=old.claim().executionGeneration())throw rebuild(scope);
                return;
            }
        if (claim.executionGeneration() != 0 || claim.contextExecutionGeneration() != 0 || claim.executionClaimGeneration() != 0
                || !claim.executionNodeIds().isEmpty() || claim.failureClaimGeneration() != 0 || claim.failureAfterMemberLoss()
                || claim.claimGeneration() >= Long.MAX_VALUE - 1 || claim.topologyRevision() == Long.MAX_VALUE) throw rebuild(scope);
    }

    private Reservation reserveRetired(ClientSession session,PipelinePreparation preparation,PipelinePreparationInputs inputs,
            io.tapstate.spi.store.PipelineRetiredState previous,WorkloadClaimFence node,Date now,Duration ttl) {
        var scope=preparation.scope();new MongoCachePipelineRetirements(client,database,business,requireActive).verifyRetired(session,previous);
        if(previous.claim().claimGeneration()>=Long.MAX_VALUE-2 || previous.epoch()>=Long.MAX_VALUE-2 || previous.writeFence()>=Long.MAX_VALUE-2
                || previous.scope().stateGeneration()>=scope.stateGeneration() || inventoryExists(session,scope))throw rebuild(scope);
        MongoPipelineSourcePreparations.requireEmpty(session,database,scope);MongoSinkPreparationStore.requireEmpty(session,database,scope);
        var expected=WorkloadClaimDocuments.live(previous.claim());expected.remove("$expr");
        expected.append("pipelineScope",MongoPipelinePreparationFacts.scope(previous.scope())).append("pipelineRetirement",MongoPipelineRetirementFacts.cache(previous))
                .append("pipelinePreparation",marker(previous.preparationId(),Phase.RETIRED));
        var values=new Document("ownerNodeId",node.owner().nodeId()).append("ownerBootId",node.owner().bootId())
                .append("claimGeneration",previous.claim().claimGeneration()+1)
                .append("pipelineScope",MongoPipelinePreparationFacts.scope(scope)).append("pipelinePreparation",marker(preparation.preparationId(),Phase.RESERVED))
                .append("pipelineSources",MongoPipelineSourcePreparations.encode(inputs)).append("sinkPreparations",MongoSinkPreparationStore.initial(preparation.preparationId()));
        if (!raw(session).issuePipelineLease(expected, values, Set.of("pipelineRebuild"), now, ttl)) throw claimFenced();
        return new Reservation(scope,preparation.preparationId(),Phase.RESERVED,WorkloadClaimFence.from(raw(session).read(pipelineKey(scope)).orElseThrow().claim()));
    }
    private java.util.Optional<io.tapstate.spi.store.PipelineRetiredState> retiredBirth(Document row,PipelineIntentScope scope) {
        if(row==null || row.get("pipelineRetirement")==null)return java.util.Optional.empty();
        var retired=MongoPipelineRetirementFacts.cache(row.get("pipelineRetirement",Document.class));
        if(!MongoPipelineRetirementFacts.sameBusiness(scope,retired.scope()) || !scope.pipelineId().equals(retired.scope().pipelineId())
                || scope.stateGeneration()<=retired.scope().stateGeneration())throw rebuild(scope);
        return java.util.Optional.of(retired);
    }
    private void requireUnseeded(ClientSession session,PipelineIntentScope scope,Document claim) {
        if(inventoryExists(session,scope))throw rebuild(scope);
        var previous=retiredBirth(claim,scope);var state=stateRow(session,scope);
        if(previous.isEmpty()){if(state!=null)throw rebuild(scope);return;}
        var old=previous.orElseThrow();MongoOperatorInventory.requireDeleted(session,database,old);
        if(state==null || !MongoPipelinePreparationFacts.scope(old.scope()).equals(state.get("scope"))
                || !Long.valueOf(old.epoch()).equals(state.get("epoch")) || !Long.valueOf(old.writeFence()).equals(state.get("runtimeWriteFence"))
                || !StateJson.of(PipelineState.STOPPED).equals(state.get("stateJson")))throw rebuild(scope);
    }

    /** Strict original node proof and an actual write serialize preparation with node revocation. */
    private Date proveNode(ClientSession session, WorkloadClaimFence node) {
        return proveNode(session, database, business, node);
    }
    static VerifiedNode proveNodeForClaim(ClientSession session, MongoDatabase database, CacheBusinessScope business, WorkloadClaimFence node) {
        if (io.tapstate.spi.store.ProcessNodeSession.owns(node)) {
            return fenceProcessNode(session, database, business, node);
        }
        Objects.requireNonNull(node, "node");
        if (node.key().type() != WorkloadClaimType.NODE_SESSION || !business.clusterId().equals(node.key().clusterId())
                || !node.key().resourceId().equals(node.owner().nodeId())) throw claimFenced();
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var row = new MongoWorkloadClaimStore(claims).inStrictSession(session).readWithRemainingLease(node.key());
        if (row == null) throw claimFenced();
        var reading = MongoWorkloadClaimStore.nodeSessionReading(row);
        if (!node.equals(WorkloadClaimFence.from(reading.claim())) || !reading.leased()
                || node.claimGeneration() >= Long.MAX_VALUE - 1 || node.executionGeneration() == Long.MAX_VALUE
                || node.topologyRevision() == Long.MAX_VALUE) throw claimFenced();
        if (claims.updateOne(session, WorkloadClaimDocuments.live(node),
                new Document("$inc", new Document("fencedPreparationWrites", 1L))).getMatchedCount() != 1) throw claimFenced();
        return new VerifiedNode(reading.claim(), MongoWorkloadClaimStore.sampledAt(row));
    }

    /** The node and server time fenced in this transaction callback. */
    record VerifiedNode(WorkloadClaim claim, java.time.Instant serverTime) {}

    private static VerifiedNode fenceProcessNode(ClientSession session, MongoDatabase database, CacheBusinessScope business,
            WorkloadClaimFence node) {
        if (node.key().type() != WorkloadClaimType.NODE_SESSION || !business.clusterId().equals(node.key().clusterId())
                || !node.key().resourceId().equals(node.owner().nodeId()) || node.claimGeneration() >= Long.MAX_VALUE - 1
                || node.executionGeneration() == Long.MAX_VALUE || node.topologyRevision() == Long.MAX_VALUE) throw claimFenced();
        var original = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).findOneAndUpdate(session,
                WorkloadClaimDocuments.live(node), new Document("$inc", new Document("fencedPreparationWrites", 1L)),
                new com.mongodb.client.model.FindOneAndUpdateOptions().projection(
                        new Document("_id", 0).append("original", "$$ROOT").append("serverNow", "$$NOW")));
        if (original == null || !(original.get("serverNow") instanceof Date now)) throw claimFenced();
        var claim = MongoWorkloadClaimStore.decodeStrict(original.get("original", Document.class));
        if (!node.equals(WorkloadClaimFence.from(claim)) || !io.tapstate.spi.store.ProcessNodeSession.owns(node)) throw claimFenced();
        return new VerifiedNode(claim, now.toInstant());
    }

    static Date proveNode(ClientSession session, MongoDatabase database, CacheBusinessScope business, WorkloadClaimFence node) {
        if (io.tapstate.spi.store.ProcessNodeSession.owns(node)) return Date.from(fenceProcessNode(session, database, business, node).serverTime());
        proveNodeForClaim(session, database, business, node);
        var claims = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        // This query's $$NOW is server time from the same CACHE client/session, never client wall time.
        Document time = claims.aggregate(session, List.of(new Document("$match", new Document("_id", MongoWorkloadClaimStore.id(node.key()))),
                new Document("$project", new Document("_id", 0).append("serverNow", "$$NOW")))).first();
        if (time == null || !(time.get("serverNow") instanceof Date now)) throw claimFenced();
        return now;
    }
    private void requireNode(WorkloadClaimFence node) {
        Objects.requireNonNull(node, "node");
        if (node.key().type() != WorkloadClaimType.NODE_SESSION || !business.clusterId().equals(node.key().clusterId())
                || !node.key().resourceId().equals(node.owner().nodeId())) throw claimFenced();
    }
    private void requireScope(PipelineIntentScope scope) {
        if (!business.equals(new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation()))) throw MongoCacheBusinessIdentity.businessFenced();
    }
    private static void requireIssued(PipelinePreparation original) {
        Objects.requireNonNull(original, "original");
        if (original.phase() != PipelinePreparation.Phase.ISSUED) throw new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
    }
    private record BirthFacts(Document original, Document probes) {}

    /** Presence is captured in the original write transaction; each lookup returns at most one boolean. */
    private void requireVacant(ClientSession session, PipelineIntentScope scope, boolean includeClaim) {
        requireVacant(session, scope, readBirthFacts(session, scope, includeClaim).probes(), includeClaim);
    }

    private void requireVacant(ClientSession session, PipelineIntentScope scope, Document captured, boolean includeClaim) {
        if (captured == null) throw rebuild(scope);
        // A populated namespace retains its own query collation at the original collection boundary.
        for (var entry : vacancyFilters(scope, includeClaim).entrySet()) {
            if (!captured.getList(entry.getKey().collectionName(), Document.class).isEmpty()
                    && (entry.getKey() == SystemCollections.CACHE_WORKLOAD_CLAIMS
                    || entry.getKey().on(database).find(session, entry.getValue()).first() != null)) throw rebuild(scope);
        }
    }

    private java.util.Map<SystemCollections, Document> vacancyFilters(PipelineIntentScope scope, boolean includeClaim) {
        var filters = new java.util.LinkedHashMap<SystemCollections, Document>();
        if (includeClaim) filters.put(SystemCollections.CACHE_WORKLOAD_CLAIMS,
                new Document("_id", MongoWorkloadClaimStore.id(pipelineKey(scope))));
        filters.put(SystemCollections.CACHE_PIPELINE_STATE, new Document("_id", scope.pipelineId()));
        filters.put(SystemCollections.CACHE_OPERATOR_CLEANUP, new Document("_id", MongoPipelinePreparationFacts.scope(scope)));
        filters.put(SystemCollections.DIRECT_CHANNEL_OFFSETS, new Document("_id.scope", MongoPipelinePreparationFacts.scope(scope)));
        filters.put(SystemCollections.DIRECT_BATCHES, new Document("_id.channel.scope", MongoPipelinePreparationFacts.scope(scope)));
        filters.put(SystemCollections.CACHE_SINK_PREPARATIONS, MongoSinkPreparationStore.scopeFilter(scope));
        return filters;
    }

    private BirthFacts readBirthFacts(ClientSession session, PipelineIntentScope scope, boolean includeClaim) {
        var filters = vacancyFilters(scope, includeClaim);
        var stages = new java.util.ArrayList<Document>();
        if (includeClaim) stages.add(new Document("$limit", 1));
        else stages.add(new Document("$match", new Document("_id", MongoWorkloadClaimStore.id(pipelineKey(scope)))));
        stages.add(new Document("$project", new Document("_id", 0).append("original", new Document("$cond", List.of(
                new Document("$lte", List.of(new Document("$bsonSize", "$$ROOT"), 64 * 1024)), "$$ROOT", false)))));
        filters.forEach((table, filter) -> {
            var probe = new java.util.ArrayList<Document>();
            if (table == SystemCollections.CACHE_WORKLOAD_CLAIMS) probe.add(new Document("$match", filter));
            probe.add(new Document("$limit", 1));
            probe.add(new Document("$project", new Document("_id", 0).append("present", new Document("$literal", true))));
            stages.add(new Document("$lookup", new Document("from", table.collectionName())
                    .append("as", table.collectionName()).append("pipeline", probe)));
        });
        var captured = claims.aggregate(session, stages).first();
        return new BirthFacts(captured != null && captured.get("original") instanceof Document original ? original : null, captured);
    }

    private boolean inventoryExists(ClientSession session, PipelineIntentScope scope) {
        return SystemCollections.CACHE_OPERATOR_CLEANUP.on(database).find(session, new Document("_id", MongoPipelinePreparationFacts.scope(scope))).first() != null;
    }
    private Document claimRow(ClientSession session, PipelineIntentScope scope) { return claims.find(session, new Document("_id", MongoWorkloadClaimStore.id(pipelineKey(scope)))).first(); }
    private Document stateRow(ClientSession session, PipelineIntentScope scope) { return states.find(session, new Document("_id", scope.pipelineId())).first(); }
    private MongoWorkloadClaimStore raw(ClientSession session) { return new MongoWorkloadClaimStore(claims).inStrictSession(session); }
    private static WorkloadClaimKey pipelineKey(PipelineIntentScope scope) { return new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, scope.pipelineId()); }
    static Document marker(String preparationId, Phase phase) { return new Document("preparationId", preparationId).append("phase", phase.name()); }
    private static void positive(Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isNegative() || ttl.isZero() || ttl.toMillis() < 1) throw new IllegalArgumentException("preparation ttl must be at least one millisecond");
    }
    static TapstateException rebuild(PipelineIntentScope scope) { return new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED, Map.of("pipeline", scope.pipelineId()), null); }
    private static TapstateException claimFenced() { return MongoCachePipelineAccess.claimFenced(); }

    private <T> T checkpointTransaction(PipelineIntentScope scope, boolean admission, Runnable originalActive,
            Function<ClientSession, T> action) {
        return MongoCachePipelineStateStore.writeTransaction(client, scope.pipelineId(), () -> transaction(scope, admission, originalActive, action));
    }

    private <T> T transaction(PipelineIntentScope scope, boolean admission, Runnable originalActive, Function<ClientSession, T> action) {
        java.util.function.Supplier<T> work = () -> StoreIo.call(() -> {
            try {
                requireActive.run(); originalActive.run();
                var owner = admission ? MongoCacheAdmissionQueue.operations(client) : null;
                T result = MongoCacheAdmissionQueue.driverTransaction(client, owner, TRANSACTION, session -> {
                        requireActive.run(); originalActive.run();
                        var identity = new MongoCacheBusinessIdentity(database, business);
                        if (admission) identity.admitClaim(session); else identity.requireAdmissionState(session);
                        if (!admitted) {
                            MongoCacheWorkloadClaimStore.requireCollection(database);
                            new MongoCachePipelineAccess(client, database, scope, null, requireActive).verifyStateStructure();
                            new MongoCacheMetadataStructure(database, MongoRateHistoryStore.DEFAULT_RETENTION).verifyFacet(SystemCollections.CACHE_OPERATOR_CLEANUP);
                            new MongoCacheMetadataStructure(database, MongoRateHistoryStore.DEFAULT_RETENTION).verifyDirect();
                            new MongoCacheMetadataStructure(database, MongoRateHistoryStore.DEFAULT_RETENTION).verifyFacet(SystemCollections.CACHE_SINK_PREPARATIONS);
                        }
                        T value = action.apply(session);
                        requireActive.run(); originalActive.run();
                        return value;

                });
                requireActive.run(); originalActive.run();
                return result;
            } catch (RuntimeException failure) { requireActive.run(); originalActive.run(); throw failure; }
        });
        return admission ? MongoCacheAdmissionQueue.first(client, database.getName(), business,
                () -> { requireActive.run(); originalActive.run(); }, work) : work.get();
    }
}
