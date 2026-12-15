package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import org.bson.Document;
import java.util.*;
import java.util.function.Function;

/** One original CONFIG deletion and its compact completed result, separate from CACHE and external IO. */
final class MongoPipelineRetirements implements PipelineRetirements {
    private static final String PHASE = "phase";
    private static final String RETIRING = "RETIRING";
    private static final String RETIREMENT = "retirement";
    private static final String NOTE_WRITE_FENCE = "noteWriteFence";
    private static final TransactionOptions TRANSACTION=TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;private final MongoDatabase database;private final String cluster;
    private final MongoStorageBindingStore bindings;private final MongoConfigurationArtifactStore artifacts;
    private final MongoRequiredNoteStore notes;private final Runnable active;
    MongoPipelineRetirements(MongoClient client,MongoDatabase database,String cluster,MongoStorageBindingStore bindings,
            MongoConfigurationArtifactStore artifacts,MongoRequiredNoteStore notes,Runnable active) {
        this.client=Objects.requireNonNull(client);this.database=Objects.requireNonNull(database);this.cluster=Objects.requireNonNull(cluster);
        this.bindings=Objects.requireNonNull(bindings);this.artifacts=Objects.requireNonNull(artifacts);this.notes=Objects.requireNonNull(notes);this.active=Objects.requireNonNull(active);
        if(!bindings.belongsTo(client,database.getName()) || !artifacts.belongsTo(client,database.getName()) || !notes.belongsTo(client,database.getName()))throw new IllegalArgumentException("retirement requires one CONFIG transaction domain");
    }
    @Override public PipelineRetirements guardedBy(Runnable guard) {
        Objects.requireNonNull(guard);return new MongoPipelineRetirements(client,database,cluster,bindings,artifacts,notes,() -> {active.run();guard.run();});
    }
    @Override public PipelineRetirementPreparation begin(PipelineRetirementRequest original) {
        return begin(original, null);
    }
    @Override public PipelineRetirementPreparation begin(PipelineRetirementRequest original, PipelineIntentSnapshot expectedIntent) {
        return begin(original, expectedIntent, null);
    }

    @Override public PipelineRetirementPreparation beginAfterFirstClear(PipelineRetirementRequest original,
            PipelineIntentSnapshot expectedIntent, PipelineIntentSnapshot clearingStop) {
        Objects.requireNonNull(expectedIntent);
        if (!MongoPipelineIntentStore.clearingStop(clearingStop) || !original.scope().equals(clearingStop.scope())) throw fenced();
        return begin(original, expectedIntent, clearingStop);
    }

    private PipelineRetirementPreparation begin(PipelineRetirementRequest original, PipelineIntentSnapshot expectedIntent,
            PipelineIntentSnapshot clearingStop) {
        Objects.requireNonNull(original);
        if (expectedIntent != null && !admissibleExpectedIntent(original, expectedIntent, clearingStop != null)) throw fenced();
        var replay = transaction(session -> existingRetiring(session, original));
        if (replay != null) return replay;
        return register(original, expectedIntent, clearingStop, UUID.randomUUID());
    }

    private static boolean admissibleExpectedIntent(PipelineRetirementRequest original,
            PipelineIntentSnapshot expectedIntent, boolean clearing) {
        if (!original.scope().equals(expectedIntent.scope()) || expectedIntent.deleted()
                || expectedIntent.desired().purgeState()) {
            return false;
        }
        var desired = expectedIntent.desired();
        if (desired.targetState() == io.tapstate.core.lifecycle.PipelineState.STOPPED) {
            return true;
        }
        if (clearing || desired.targetState() != io.tapstate.core.lifecycle.PipelineState.RUNNING
                || original.cache().isEmpty()) {
            return false;
        }
        var completed = new io.tapstate.core.lifecycle.CheckpointDoc(
                original.scope().pipelineId(),
                io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                original.cache().orElseThrow().epoch(),
                java.time.Instant.EPOCH);
        return desired.targetStateAt(completed) == io.tapstate.core.lifecycle.PipelineState.COMPLETED;
    }

    private Pending register(PipelineRetirementRequest original, PipelineIntentSnapshot expectedIntent,
            PipelineIntentSnapshot clearingStop, UUID validationClosing) {
        return transaction(session -> {
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            // Claim the shared ordering document before reads can age the snapshot behind concurrent writes.
            var reserved = ConfigurationVersion.reserveRevision(session, versions, Long.MAX_VALUE - 2);
            var checkedCache = requireBusiness(session, original.scope());
            var row = mapping(session, original.scope().pipelineId());
            var state = MongoPipelineStateMappings.decode(original.scope().pipelineId(), row);
            if (state.phase() == PipelineStateMapping.Phase.RETIRING) {
                // Another begin won after the replay check. Discard our provisional increment.
                var winner = retained(session, original, row);
                session.abortTransaction();
                return winner;
            }
            var preparation = requireRetirable(session, original, expectedIntent, clearingStop, row, state, checkedCache);
            var predecessor = predecessorState(original, row, preparation);
            requireWritableBegin(session, versions, reserved, original.scope().stateGeneration(), row.getLong(NOTE_WRITE_FENCE));
            var tokens = notes.retirementScopes(session, original.scope(), original.operationId());
            var fact = new MongoPipelineRetirementFacts.Fact(
                    original, MongoPipelineRetirementFacts.notesHash(tokens), tokens.size(), RETIRING, predecessor, Optional.empty());
            MongoValidationPreparations.beginRetirement(session, database, cluster, original, validationClosing, row);
            var filter = new Document("_id", state.pipelineId()).append(PHASE, "ACTIVE").append("stateGeneration", state.stateGeneration())
                    .append(NOTE_WRITE_FENCE, row.get(NOTE_WRITE_FENCE)).append("cachePreparation", row.get("cachePreparation"));
            if (SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session, filter,
                    new Document("$set", new Document(PHASE, RETIRING)
                            .append("operationId", original.operationId()).append(RETIREMENT, MongoPipelineRetirementFacts.encode(fact)))
                            .append("$inc", new Document(NOTE_WRITE_FENCE, 1L))).getMatchedCount() != 1) throw fenced();
            return new Pending(this, fact, preparation);
        });
    }

    private PipelinePreparation requireRetirable(ClientSession session, PipelineRetirementRequest original,
            PipelineIntentSnapshot expectedIntent, PipelineIntentSnapshot clearingStop,
            Document row, PipelineStateMapping state, CachePreparation checkedCache) {
        if (state.phase() != PipelineStateMapping.Phase.ACTIVE
                || state.stateGeneration() != original.scope().stateGeneration()) throw fenced();
        MongoPipelineSharedRecoveryFacts.requireReady(session, database, row, original.scope());
        if (row.containsKey(RETIREMENT)
                && MongoPipelineRetirementFacts.read(row).request().operationId().equals(original.operationId())) throw fenced();
        new MongoPipelineIntentStore(client, database, cluster, bindings)
                .requirePermitFreeIntent(session, original.scope().pipelineId(), expectedIntent, checkedCache);
        requireDefinition(session, original);
        var preparation = MongoPipelinePreparationFacts.decode(state.pipelineId(), row, cluster);
        if (clearingStop != null && (preparation.phase() != PipelinePreparation.Phase.UNASSIGNED
                || !MongoFirstClearingStopSchema.enabled(session, database, cluster)
                || MongoPipelineIntentStore.firstClear(row, expectedIntent, clearingStop.intentRevision()).orElse(null)
                        != io.tapstate.spi.store.PipelineIntentStore.FirstClearResult.CLEARED)) throw fenced();
        return preparation;
    }

    private static Optional<PipelineRetiredState> predecessorState(PipelineRetirementRequest original, Document row,
            PipelinePreparation preparation) {
        if (preparation.phase() == PipelinePreparation.Phase.COMPLETE) {
            if (!original.scope().equals(preparation.scope()) || original.cache().isEmpty()) throw fenced();
            return Optional.empty();
        }
        if (preparation.phase() != PipelinePreparation.Phase.UNASSIGNED || original.cache().isPresent()) throw fenced();
        if (!row.containsKey(RETIREMENT)) return Optional.empty();
        var prior = MongoPipelineRetirementFacts.read(row).completed();
        if (prior.operationId().equals(original.operationId())
                || prior.scope().stateGeneration() >= original.scope().stateGeneration()) throw fenced();
        return MongoPipelineRetirementFacts.sameBusiness(original.scope(), prior.scope()) ? prior.cache() : Optional.empty();
    }

    private void requireWritableBegin(ClientSession session, MongoCollection<Document> versions,
            Document reserved, long stateGeneration, long fence) {
        if (stateGeneration >= Long.MAX_VALUE - 2 || fence >= Long.MAX_VALUE - 2) throw fenced();
        if (reserved == null) {
            ConfigurationVersion.read(session, versions); // Preserve the diagnostic for a malformed revision.
            throw fenced();
        }
        ConfigurationVersion.requireWritable(session, versions, client);
    }

    private Pending existingRetiring(ClientSession session, PipelineRetirementRequest original) {
        var retiring = SystemCollections.OPERATOR_GENERATIONS.on(database)
                .find(session, new Document("_id", original.scope().pipelineId()).append(PHASE, RETIRING))
                .projection(new Document("_id", 1)).first();
        if (retiring == null) return null;
        requireBusiness(session, original.scope());
        return retained(session, original, mapping(session, original.scope().pipelineId()));
    }
    @Override public Optional<PipelineRetirementPreparation> pending(PipelineIntentScope scope,String operationId) {
        Objects.requireNonNull(scope);Objects.requireNonNull(operationId);
        return transaction(session -> {
            requireBusiness(session,scope);var row=mapping(session,scope.pipelineId());if(row==null)return Optional.empty();
            var state=MongoPipelineStateMappings.decode(scope.pipelineId(),row);
            if(state.phase()!=PipelineStateMapping.Phase.RETIRING)return Optional.empty();
            var fact=MongoPipelineRetirementFacts.read(row);
            if(!fact.request().scope().equals(scope) || !fact.request().operationId().equals(operationId))throw fenced();
            return Optional.of(retained(session,fact.request(),row));
        });
    }
    @Override public void requirePending(PipelineRetirementPreparation original) {
        var pending=requireHandle(original);pending.owner.active.run();
        transaction(session -> {
            requireBusiness(session,pending.request().scope());
            var current=retained(session,pending.request(),mapping(session,pending.request().scope().pipelineId()));
            if(!pending.fact.equals(current.fact) || !pending.previous.equals(current.previous))throw fenced();return null;
        });
    }
    @Override public PipelineRetirementResult complete(PipelineRetirementReceipt receipt) {
        MongoCachePipelineRetirements.requireNativeReceipt(receipt);
        var pending = requireHandle(receipt.preparation());
        var done = completed(pending.request().scope().pipelineId(), pending.request().operationId());
        if (done.isPresent()) return sameResult(pending, done.orElseThrow());
        MongoCachePipelineRetirements.requireCurrentReceipt(receipt);
        return finishRetirement(pending, receipt);
    }

    private PipelineRetirementResult finishRetirement(Pending pending, PipelineRetirementReceipt receipt) {
        return transaction(session -> {
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            // Claim the shared ordering document before reads can age the snapshot behind concurrent writes.
            var reserved = ConfigurationVersion.reserveRevision(session, versions, Long.MAX_VALUE - 1);
            var replay = completed(session, pending.request().scope().pipelineId(), pending.request().operationId());
            if (replay.isPresent()) {
                // Another complete won after the replay check. Discard our provisional increment.
                var winner = sameResult(pending, replay.orElseThrow());
                session.abortTransaction();
                return winner;
            }
            var checkedCache = requireBusiness(session, pending.request().scope());
            var row = mapping(session, pending.request().scope().pipelineId());
            var held = retainedWithTokens(session, pending.request(), row);
            if (!held.pending().fact.equals(pending.fact)) throw fenced();
            notes.requireRetiredScopes(session, pending, held.tokens(), row);
            var complete = new MongoPipelineRetirementFacts.Fact(pending.request(), pending.privateScopesHash(),
                    pending.privateScopesCount(), "COMPLETE", pending.predecessor(), receipt.retiredState());
            long fence = row.getLong(NOTE_WRITE_FENCE);
            requireWritableComplete(session, versions, reserved, fence);
            MongoValidationPreparations.requireRetired(session, database, cluster, pending.request().scope().pipelineId(), row);
            artifacts.deleteRetiredPipeline(session, pending.request().scope().pipelineId(), pending.request().definitionHash());
            new MongoPipelineIntentStore(client, database, cluster, bindings).retire(session, pending.request().scope(), checkedCache);
            MongoRequiredDeadLetterStore.deleteRetiringGeneration(session, database, pending.request().scope());
            if (SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session,
                    new Document("_id", pending.request().scope().pipelineId())
                            .append("stateGeneration", pending.request().scope().stateGeneration()).append(PHASE, RETIRING)
                            .append("operationId", pending.request().operationId())
                            .append(RETIREMENT, MongoPipelineRetirementFacts.encode(pending.fact)).append(NOTE_WRITE_FENCE, fence),
                    new Document("$set", new Document(PHASE, "RETIRED")
                            .append(RETIREMENT, MongoPipelineRetirementFacts.encode(complete)))
                            .append("$inc", new Document(NOTE_WRITE_FENCE, 1L))).getMatchedCount() != 1) throw fenced();
            return complete.completed();
        });
    }

    private void requireWritableComplete(ClientSession session, MongoCollection<Document> versions,
            Document reserved, long fence) {
        if (fence >= Long.MAX_VALUE - 1) throw fenced();
        if (reserved == null) {
            ConfigurationVersion.read(session, versions);
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", ConfigurationVersion.ID, "field", "revision"), null);
        }
        ConfigurationVersion.requireWritable(session, versions, client);
    }
    @Override public Optional<PipelineRetirementResult> completed(String pipelineId,String operationId) {
        Objects.requireNonNull(pipelineId);Objects.requireNonNull(operationId);return transaction(session -> completed(session,pipelineId,operationId));
    }
    private Optional<PipelineRetirementResult> completed(ClientSession session,String pipelineId,String operationId) {
        var row=mapping(session,pipelineId);if(row==null || !row.containsKey(RETIREMENT))return Optional.empty();
        var fact=MongoPipelineRetirementFacts.read(row);
        if(!cluster.equals(fact.request().scope().clusterId()))throw fenced();
        if(!fact.phase().equals("COMPLETE") || !fact.request().operationId().equals(operationId))return Optional.empty();
        return Optional.of(fact.completed());
    }
    private PipelineRetirementResult sameResult(Pending original,PipelineRetirementResult result) {
        if(!original.request().scope().equals(result.scope()) || !original.request().definitionHash().equals(result.definitionHash())
                || !original.privateScopesHash().equals(result.privateScopesHash()) || original.privateScopesCount()!=result.privateScopesCount())throw fenced();
        return result;
    }
    private Pending retained(ClientSession session,PipelineRetirementRequest original,Document row) {
        return retainedWithTokens(session, original, row).pending();
    }
    private RetainedWithTokens retainedWithTokens(ClientSession session,PipelineRetirementRequest original,Document row) {
        var state=MongoPipelineStateMappings.decode(original.scope().pipelineId(),row);var fact=MongoPipelineRetirementFacts.read(row);
        MongoPipelineSharedRecoveryFacts.requireReady(session,database,row,original.scope());
        if(state.phase()!=PipelineStateMapping.Phase.RETIRING || state.stateGeneration()!=original.scope().stateGeneration()
                || !original.operationId().equals(state.operationId()) || !original.equals(fact.request()) || !fact.phase().equals(RETIRING))throw fenced();
        requireDefinition(session,original);var tokens=notes.retirementScopes(session,original.scope(),original.operationId());
        if(tokens.size()!=fact.notesCount() || !MongoPipelineRetirementFacts.notesHash(tokens).equals(fact.notesHash()))throw MongoPipelineRetirementFacts.unreadable();
        return new RetainedWithTokens(new Pending(this,fact,MongoPipelinePreparationFacts.decode(original.scope().pipelineId(),row,cluster)), tokens);
    }
    private record RetainedWithTokens(Pending pending, List<RequiredNoteScope> tokens) {}
    private void requireDefinition(ClientSession session,PipelineRetirementRequest original) {
        var resource=artifacts.getPipelineInTransaction(session,original.scope().pipelineId()).orElseThrow(MongoPipelineRetirements::fenced);
        if(!(resource instanceof PipelineResource) || !CanonicalHash.of(resource).equals(original.definitionHash()))throw fenced();
    }
    private CachePreparation requireBusiness(ClientSession session, PipelineIntentScope scope) {
        var preparation = bindings.admittedCachePreparation(session).orElseThrow(MongoPipelineRetirements::fenced);
        var business = preparation.businessScope();
        if (!cluster.equals(scope.clusterId())
                || !business.equals(new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation()))) throw fenced();
        return preparation;
    }
    private Document mapping(ClientSession session,String id){return SystemCollections.OPERATOR_GENERATIONS.on(database).find(session,new Document("_id",id)).first();}
    private Pending requireHandle(PipelineRetirementPreparation original) {
        if (!belongsTo(original, client, database, cluster)) throw fenced();
        return (Pending) original;
    }
    static boolean belongsTo(PipelineRetirementPreparation original, MongoClient client, MongoDatabase database, String cluster) {
        return original instanceof Pending pending
                && pending.owner.client == client
                && pending.owner.database.getName().equals(database.getName())
                && pending.owner.cluster.equals(cluster);
    }
    static void requireOriginalPending(PipelineRetirementPreparation original) {
        if(!(original instanceof Pending pending))throw fenced();pending.owner.requirePending(pending);
    }
    static Document requireOriginalPendingInTransaction(ClientSession session, PipelineRetirementPreparation original) {
        if (!(original instanceof Pending pending)) throw fenced();
        return pending.owner.requirePendingInTransaction(session, pending);
    }
    private Document requirePendingInTransaction(ClientSession session, Pending pending) {
        active.run();
        requireBusiness(session, pending.request().scope());
        var row = mapping(session, pending.request().scope().pipelineId());
        if (row == null) throw fenced();
        if (!retained(session, pending.request(), row).fact.equals(pending.fact)) throw fenced();
        return row;
    }
    static void requireOriginalActive(PipelineRetirementPreparation original) {
        if(!(original instanceof Pending pending))throw fenced();pending.owner.active.run();
    }
    private record Pending(MongoPipelineRetirements owner,MongoPipelineRetirementFacts.Fact fact,PipelinePreparation previous) implements PipelineRetirementPreparation {
        public PipelineRetirementRequest request(){return fact.request();}public String privateScopesHash(){return fact.notesHash();}
        public int privateScopesCount(){return fact.notesCount();}public PipelinePreparation previousPreparation(){return previous;}
        public Optional<PipelineRetiredState> predecessor(){return fact.predecessor();}
    }
    private <T>T transaction(Function<ClientSession,T> action) {
        return StoreIo.call(() -> {active.run();try(var session=client.startSession()) {
            return session.withTransaction(() -> {active.run();T result=action.apply(session);active.run();return result;},TRANSACTION);
        }});
    }
    private static TapstateException fenced(){return MongoPipelineRetirementFacts.fenced();}
}
