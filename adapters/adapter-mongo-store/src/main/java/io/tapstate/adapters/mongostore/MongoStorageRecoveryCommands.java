package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.ReferenceGraph;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.Resource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.CacheAuthScope;
import io.tapstate.spi.store.CachePreparation;
import io.tapstate.spi.store.ClusterHistoryResetInventory;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.StorageRecoveryCommands;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import org.bson.Document;

import io.tapstate.adapters.mongostore.MongoClusterHistoryResetControl.State;
import io.tapstate.adapters.mongostore.MongoClusterHistoryResetControl.Step;

/** A current recovery summary on the existing Cluster recovery authority, using CONFIG write competition. */
final class MongoStorageRecoveryCommands implements StorageRecoveryCommands,io.tapstate.spi.store.SharedSrsRecoveryPreparations {
    private static final TransactionOptions TX = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoStorageBindingStore bindings;
    private final MongoConfigurationArtifactStore artifacts;
    private final Runnable active;
    MongoStorageRecoveryCommands(MongoClient client, MongoDatabase database, MongoStorageBindingStore bindings,
            MongoConfigurationArtifactStore artifacts, Runnable active) {
        this.client = client; this.database = database; this.bindings = bindings; this.artifacts = artifacts; this.active = active;
    }
    @Override public MongoStorageRecoveryCommands guardedBy(Runnable guard) {
        Objects.requireNonNull(guard, "guard");
        return new MongoStorageRecoveryCommands(client, database, bindings, artifacts, () -> { active.run(); guard.run(); });
    }
    @Override public Plan plan(CacheAuthScope current, Manifest verified, String operationId, String previousOperationId) {
        Objects.requireNonNull(current, "current"); Objects.requireNonNull(verified, "verified");
        String id = UUID.randomUUID().toString();
        return transaction(session -> {
            Document root = root(session, current);
            if (verified.selection().extent() == Extent.CLUSTER_HISTORY_RESET)
                return planHistoryReset(session, root, current, verified, operationId, previousOperationId, id);
            MongoClusterHistoryResetControl.requireOrdinaryMutation(root);
            Plan previous = ordinaryPredecessor(root).orElse(null);
            boolean replaceStaleInitial = previous != null && !previous.originalScope().equals(current)
                    && operationId == null && previous.operationId().equals(previousOperationId)
                    && previous.originalScope().authGeneration() < current.authGeneration()
                    && MongoInitialCloudRecovery.shape(previous.manifest()) && MongoInitialCloudRecovery.shape(verified);
            boolean replaceEmptyInitialOp = previous != null && previous.originalScope().equals(current)
                    && current.mode() == io.tapstate.spi.store.StorageBinding.Mode.OP && current.authGeneration() == 1
                    && operationId == null && previous.operationId().equals(previousOperationId)
                    && previous.phase() != Phase.COMPLETE && MongoInitialOpRecovery.shape(previous.manifest()) && MongoInitialOpRecovery.shape(verified);
            boolean replaceStaleCluster = !replaceStaleInitial && previous != null && operationId == null && previous.operationId().equals(previousOperationId)
                    && previous.originalScope().clusterId().equals(current.clusterId()) && previous.originalScope().bindingVersion()==current.bindingVersion()
                    && previous.originalScope().mode()==current.mode() && previous.originalScope().authGeneration()<current.authGeneration()
                    && !previous.originalScope().cacheIncarnation().equals(current.cacheIncarnation()) && verified.selection().extent()==Extent.CLUSTER;
            if(replaceStaleCluster) {
                var changes=new MongoCacheRecoveryStore(client,database,bindings,artifacts,current.clusterId(),active).inspect(session,current);
                if(!verified.dependencyHash().equals(io.tapstate.spi.store.CacheRecoveryStore.clusterDependencyHash(current,changes)))
                    replaceStaleCluster=false;
            }
            if(!replaceStaleCluster && previous!=null && previous.manifest().selection().extent()==Extent.SHARED_SRS
                    && (previous.phase()==Phase.PLANNED || previous.phase()==Phase.CONFIRMED)
                    && captureOwner(previous).hasSharedRecoveryReservation(session,previous.operationId())) {
                if(previous.originalScope().equals(current) && previous.operationId().equals(operationId)
                        && previousOperationId==null && previous.manifest().equals(verified))return previous;
                throw refused();
            }
            if (replaceEmptyInitialOp) MongoInitialOpRecovery.requireManifest(client, session, database, bindings, artifacts, current, verified, false);
            if (replaceStaleInitial) MongoInitialCloudRecovery.requireManifest(session, database, bindings, artifacts, current, verified);
            if (previous != null && !previous.originalScope().equals(current)
                    && !replaceStaleInitial && !replaceStaleCluster
                    && (operationId != null || previous.phase() != Phase.COMPLETE || !previous.operationId().equals(previousOperationId))) throw refused();
            long revision = revision(session);
            if (operationId != null) {
                if (previousOperationId != null || previous == null || !operationId.equals(previous.operationId())) throw refused();
                if (previous.phase() == Phase.RUNNING || previous.phase() == Phase.COMPLETE) {
                    if (!previous.manifest().selection().equals(verified.selection())) throw refused();
                    return previous;
                }
                if (sameClosure(previous.manifest(), verified) && previous.controlRevision()+previous.phase().ordinal() == revision) return previous;
            } else if (previous != null) {
                // A retried initial request returns its original operation, even after completion.
                // A new operation explicitly names the completed predecessor; it cannot be inferred from a missing response.
                if (previous.originalScope().equals(current) && Objects.equals(previous.previousOperationId(), previousOperationId)
                        && previous.manifest().selection().equals(verified.selection())) return previous;
                if (!replaceStaleInitial && !replaceStaleCluster && !replaceEmptyInitialOp && (previous.phase() != Phase.COMPLETE || !previous.operationId().equals(previousOperationId))) throw refused();
            } else if (previousOperationId != null) throw refused();
            requireInitialOpManifest(session, current, verified);
            requireManifest(session, verified);
            if (verified.configurationRevision() != revision) throw refused();
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            long next = revision + 1;
            String originalId = operationId != null ? previous.operationId() : id;
            String predecessor = operationId != null ? previous.previousOperationId() : previousOperationId;
            Plan prepared = new Plan(originalId, predecessor, current, verified, hash(verified), next, Phase.PLANNED);
            save(session, root, prepared);
            return prepared;
        });
    }
    @Override public Optional<Plan> current(CacheAuthScope current) {
        return transaction(session -> visible(root(session, current)));
    }
    @Override public Optional<Plan> currentForCompletion(CachePreparation current) {
        var rows = StoreIo.call(() -> {
            active.run();
            var observed = SystemCollections.STORAGE_RECOVERY.on(database)
                    .withReadPreference(ReadPreference.primary()).withReadConcern(ReadConcern.MAJORITY)
                    .find().limit(2).into(new ArrayList<>());
            active.run();
            return observed;
        });
        return rows.size() == 1 && MongoStorageRecoveryStore.idleCompletionRecord(rows.getFirst(), current)
                ? Optional.empty() : current(current.authScope());
    }

    @Override public Optional<Plan> find(CacheAuthScope current, String originalId) {
        Objects.requireNonNull(originalId, "originalId");
        return transaction(session -> {
            var root = root(session, current);
            return MongoClusterHistoryResetControl.read(root).map(State::plan).filter(plan -> plan.operationId().equals(originalId))
                    .or(() -> pending(root).filter(plan -> plan.operationId().equals(originalId)));
        });
    }
    @Override public Plan confirm(Plan original) {
        if (original.manifest().selection().extent() == Extent.CLUSTER_HISTORY_RESET) return confirmHistoryReset(original);
        return transition(original, Phase.PLANNED, Phase.CONFIRMED, true);
    }
    @Override public Plan start(Plan confirmed) { return transition(confirmed, Phase.CONFIRMED, Phase.RUNNING, true); }
    @Override public Plan complete(Plan running) { return transition(running, Phase.RUNNING, Phase.COMPLETE, false); }

    Optional<State> historyReset(CacheAuthScope current) {
        return transaction(session -> MongoClusterHistoryResetControl.read(root(session, current)));
    }

    Optional<State> historyReset(CacheAuthScope current, String operationId) {
        Objects.requireNonNull(operationId, "operationId");
        return historyReset(current).filter(state -> state.plan().operationId().equals(operationId));
    }

    State recordHistoryResetRetired(State expected, long retiredRevision) {
        return advanceHistoryReset(expected, Step.CONFIRMED, Step.RETIRED, retiredRevision, null, null);
    }

    State recordHistoryResetSeal(State expected, long sealedRevision) {
        return advanceHistoryReset(expected, Step.RETIRED, Step.PAYLOAD_SEALED, expected.retiredRevision(), sealedRevision, null);
    }

    State allocateHistoryResetAuth(State expected) {
        var source = expected.original().authScope();
        if (source.authGeneration() >= Long.MAX_VALUE - 1) throw refused();
        var target = new CachePreparation(expected.plan().operationId(), new CacheAuthScope(source.clusterId(),
                source.bindingVersion(), source.mode(), UUID.randomUUID().toString(), source.authGeneration() + 1));
        return advanceHistoryReset(expected, Step.PAYLOAD_SEALED, Step.AUTH_ALLOCATED, expected.retiredRevision(),
                expected.sealedRevision(), target);
    }

    State completeHistoryReset(State expected, CachePreparation replacement) {
        if (!Objects.equals(expected.target(), replacement) || replacement == null) throw refused();
        return advanceHistoryReset(expected, Step.AUTH_ALLOCATED, Step.COMPLETE, expected.retiredRevision(),
                expected.sealedRevision(), replacement);
    }

    private Plan planHistoryReset(ClientSession session, Document root, CacheAuthScope current, Manifest verified,
            String operationId, String previousOperationId, String freshId) {
        requireCompleteSetup(session);
        var retained = MongoClusterHistoryResetControl.read(root).orElse(null);
        if (pending(root).filter(plan -> plan.phase() != Phase.COMPLETE).isPresent()
                || MongoStorageRecoveryStore.AUTH_PREPARING.equals(root.get("phase"))) throw refused();
        var previous = visible(root).orElse(null);
        long version = revision(session);
        String predecessor;
        if (operationId != null) {
            if (previousOperationId != null || retained == null || previous == null || !previous.operationId().equals(operationId)
                    || !retained.plan().operationId().equals(operationId)
                    || !retained.plan().originalScope().equals(current)) throw refused();
            if (retained.step() != Step.PLANNED || retained.plan().controlRevision() == version
                    && sameClosure(retained.plan().manifest(), verified)) return retained.plan();
            predecessor = retained.plan().previousOperationId();
        } else {
            if (retained != null && retained.plan().equals(previous) && retained.plan().originalScope().equals(current)
                    && Objects.equals(retained.plan().previousOperationId(), previousOperationId)) return retained.plan();
            if (previous != null && (previous.phase() != Phase.COMPLETE || !previous.operationId().equals(previousOperationId))
                    || previous == null && previousOperationId != null) throw refused();
            predecessor = previousOperationId;
        }
        if (version != verified.configurationRevision()) throw refused();
        requireManifest(session, verified);
        var plan = new Plan(operationId == null ? freshId : operationId, predecessor, current, verified, hash(verified),
                version + 1, Phase.PLANNED);
        var state = new State(plan, Step.PLANNED, new CachePreparation(root.getString("recoveryId"), current), null, null, null,
                root.getLong("revision") + 1);
        writeHistoryReset(session, root, state);
        return plan;
    }

    private Plan confirmHistoryReset(Plan original) {
        return transaction(session -> {
            var root = root(session, original.originalScope());
            requireCompleteSetup(session);
            var state = MongoClusterHistoryResetControl.read(root).orElseThrow(MongoStorageRecoveryCommands::refused);
            if (!sameOriginal(state.plan(), original) || state.plan().controlRevision() != original.controlRevision()) throw refused();
            if (state.step() != Step.PLANNED) return state.plan();
            if (original.phase() != Phase.PLANNED || revision(session) != original.controlRevision()
                    || pending(root).filter(plan -> plan.phase() != Phase.COMPLETE).isPresent()) throw refused();
            requireManifest(session, original.manifest());
            var next = state.advance(Step.CONFIRMED, null, null, null);
            writeHistoryReset(session, root, next);
            return next.plan();
        });
    }

    private State advanceHistoryReset(State expected, Step from, Step to, Long retiredRevision, Long sealedRevision,
            CachePreparation target) {
        if (expected.step() != from) throw refused();
        return transaction(session -> {
            var facts = bindings.readForStorageLifecycle(session);
            if (facts.setup() == null || !"COMPLETE".equals(facts.setup().get("phase"))) throw refused();
            var root = facts.loaded().orElseThrow(MongoStorageRecoveryCommands::refused).recovery().row();
            var current = MongoClusterHistoryResetControl.read(root).orElseThrow(MongoStorageRecoveryCommands::refused);
            if (!sameOriginal(current.plan(), expected.plan()) || current.plan().controlRevision() != expected.plan().controlRevision()
                    || !current.original().equals(expected.original())) throw refused();
            if (current.step().ordinal() >= to.ordinal()) {
                if (!Objects.equals(current.retiredRevision(), retiredRevision)
                        || sealedRevision != null && !Objects.equals(current.sealedRevision(), sealedRevision)
                        || to == Step.COMPLETE && !current.target().equals(target)) throw refused();
                return current;
            }
            if (!current.equals(expected)) throw refused();
            requireManifest(session, expected.plan().manifest());
            var next = current.advance(to, retiredRevision, sealedRevision, target);
            writeHistoryReset(session, root, next);
            return next;
        });
    }

    private void requireCompleteSetup(ClientSession session) {
        var setup = SystemCollections.STORAGE_SETUP.on(database).find(session, new Document("_id", "cluster")).first();
        if (setup == null || !"COMPLETE".equals(setup.get("phase"))) throw refused();
    }

    private void writeHistoryReset(ClientSession session, Document root, State state) {
        ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
        MongoClusterHistoryResetControl.save(session, database, root, state);
    }
    @Override public io.tapstate.spi.store.SharedSrsRecoveryPreparation reserve(Plan confirmed) {
        Objects.requireNonNull(confirmed,"confirmed");
        if(confirmed.manifest().selection().extent()!=Extent.SHARED_SRS || confirmed.phase()!=Phase.CONFIRMED && confirmed.phase()!=Phase.RUNNING)throw refused();
        var result=transaction(session -> {
            var row=root(session,confirmed.originalScope());var current=pending(row).orElseThrow(MongoStorageRecoveryCommands::refused);
            if(!sameOriginal(current,confirmed))throw refused();
            if(current.phase()==Phase.RUNNING)return sharedPending(session,current);
            if(current.phase()!=Phase.CONFIRMED || confirmed.phase()!=Phase.CONFIRMED
                    || revision(session)!=current.controlRevision()+current.phase().ordinal())throw refused();
            requireManifest(session,current.manifest());
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            captureOwner(current).reserveSharedRecovery(session,current);
            var mappings=new MongoPipelineStateMappings(client,database);
            var intents=new MongoPipelineIntentStore(client,database,current.originalScope().clusterId(),bindings);
            for(var pipeline:current.manifest().sharedSrs().pipelines().values()) {
                mappings.reserveSharedRecovery(session,pipeline.scope(),current.operationId());
                intents.stopForSharedRecovery(session,pipeline.scope(),current.manifest().definitionHashes().get(pipeline.scope().pipelineId()));
            }
            var running=new Plan(current.operationId(),current.previousOperationId(),current.originalScope(),current.manifest(),current.planHash(),current.controlRevision(),Phase.RUNNING);
            save(session,row,running);return sharedPending(session,running);
        });
        active.run();return result;
    }
    @Override public Optional<io.tapstate.spi.store.SharedSrsRecoveryPreparation> pending(CacheAuthScope original,String operationId) {
        Objects.requireNonNull(original,"original");Objects.requireNonNull(operationId,"operationId");
        return transaction(session -> {
            var current=pending(root(session,original));
            if(current.isEmpty() || !current.orElseThrow().originalScope().equals(original) || !current.orElseThrow().operationId().equals(operationId)
                    || current.orElseThrow().phase()!=Phase.RUNNING || current.orElseThrow().manifest().selection().extent()!=Extent.SHARED_SRS)return Optional.empty();
            return Optional.of(sharedPending(session,current.orElseThrow()));
        });
    }
    @Override public Plan complete(io.tapstate.spi.store.SharedSrsRecoveryReceipt applied) {
        var admitted=MongoCaptureCachePreparations.requireAppliedSharedOriginal(applied);
        if(!(admitted.preparation() instanceof SharedPending original) || original.owner.client!=client
                || !original.owner.database.getName().equals(database.getName()))throw refused();
        var already=transaction(session -> {
            var current=requireSharedOperation(session,original.plan);
            if(current.phase()==Phase.COMPLETE)return Optional.of(current);
            if(current.phase()!=Phase.RUNNING)throw refused();
            return Optional.<Plan>empty();
        });
        if(already.isPresent())return already.orElseThrow();
        // CACHE verification must stay outside the CONFIG transaction and its retry callback.
        applied.requireCurrent();
        var result=transaction(session -> {
            var row=root(session,original.plan.originalScope());
            var current=requireSharedOperation(row,original.plan);
            if(current.phase()==Phase.COMPLETE)return current;
            if(current.phase()!=Phase.RUNNING)throw refused();
            var retained=sharedPending(session,current);
            if(!retained.replacement.equals(original.replacement) || !retained.targetFingerprint.equals(original.targetFingerprint))throw refused();
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            captureOwner(current).publishSharedRecovery(session,current);
            var completed=new Plan(current.operationId(),current.previousOperationId(),current.originalScope(),current.manifest(),
                    current.planHash(),current.controlRevision(),Phase.COMPLETE);
            save(session,row,completed);return completed;
        });
        active.run();return result;
    }
    @Override public Plan replan(io.tapstate.spi.store.SharedSrsRecoveryReceipt cancelled,Manifest verified) {
        var original=MongoCaptureCachePreparations.requireCancelledSharedAuthority(cancelled);requireIssuer(original);
        Objects.requireNonNull(verified,"verified");
        if(verified.selection().extent()!=Extent.SHARED_SRS || !verified.selection().equals(original.plan().manifest().selection())
                || !verified.sharedSrs().previous().equals(original.plan().manifest().sharedSrs().previous()))throw refused();
        var replay=transaction(session -> {
            var current=pending(root(session,original.plan().originalScope())).orElseThrow(MongoStorageRecoveryCommands::refused);
            if(current.operationId().equals(original.plan().operationId()) && current.originalScope().equals(original.plan().originalScope())
                    && Objects.equals(current.previousOperationId(),original.plan().previousOperationId()) && current.manifest().equals(verified)
                    && (current.phase()==Phase.PLANNED || current.phase()==Phase.CONFIRMED)) {
                var retry=sharedReconfirmation(session,current);
                if(!retry.reservation.planHash().equals(original.cancellationPlanHash()) || !retry.replacement().equals(original.replacement()))throw refused();
                return Optional.of(current);
            }
            requireSharedAuthority(session,original);return Optional.<Plan>empty();
        });
        if(replay.isPresent())return replay.orElseThrow();
        if(!MongoCaptureCachePreparations.currentCancelledSnapshot(cancelled).equals(verified.sharedSrs()))throw refused();
        var result=transaction(session -> {
            var current=requireSharedAuthority(session,original);var row=root(session,current.originalScope());
            requireManifest(session,verified);long revision=revision(session);
            if(verified.configurationRevision()!=revision)throw refused();
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            var next=new Plan(current.operationId(),current.previousOperationId(),current.originalScope(),verified,hash(verified),revision+1,Phase.PLANNED);
            save(session,row,next);return next;
        });
        active.run();return result;
    }
    @Override public Optional<io.tapstate.spi.store.SharedSrsRecoveryPreparation> reconfirmation(CacheAuthScope original,String operationId) {
        Objects.requireNonNull(original,"original");Objects.requireNonNull(operationId,"operationId");
        return transaction(session -> {
            var current=pending(root(session,original));
            if(current.isEmpty() || !current.orElseThrow().operationId().equals(operationId)
                    || !current.orElseThrow().originalScope().equals(original) || current.orElseThrow().manifest().selection().extent()!=Extent.SHARED_SRS
                    || current.orElseThrow().phase()!=Phase.PLANNED && current.orElseThrow().phase()!=Phase.CONFIRMED)return Optional.empty();
            return Optional.of(sharedReconfirmation(session,current.orElseThrow()));
        });
    }
    @Override public io.tapstate.spi.store.SharedSrsRecoveryPreparation reserve(Plan confirmed,io.tapstate.spi.store.SharedSrsRecoveryReceipt cancelled) {
        var authority=MongoCaptureCachePreparations.requireCancelledSharedAuthority(cancelled);requireIssuer(authority);
        if(!(authority instanceof SharedReconfirmation original) || confirmed==null || confirmed.manifest().selection().extent()!=Extent.SHARED_SRS
                || confirmed.phase()!=Phase.CONFIRMED || !sameOriginal(original.plan(),confirmed)
                || original.plan().controlRevision()!=confirmed.controlRevision())throw refused();
        var replay=transaction(session -> {
            var current=requireSharedOperation(session,confirmed);
            if(current.phase()==Phase.RUNNING)return Optional.of(sharedPending(session,current));
            if(current.phase()!=Phase.CONFIRMED)throw refused();
            requireSharedAuthority(session,original);return Optional.<SharedPending>empty();
        });
        if(replay.isPresent())return replay.orElseThrow();
        if(!MongoCaptureCachePreparations.currentCancelledSnapshot(cancelled).equals(confirmed.manifest().sharedSrs()))throw refused();
        var result=transaction(session -> {
            var current=requireSharedAuthority(session,original);var row=root(session,current.originalScope());
            if(current.phase()!=Phase.CONFIRMED || !sameOriginal(current,confirmed) || current.controlRevision()!=confirmed.controlRevision()
                    || revision(session)!=current.controlRevision()+current.phase().ordinal())throw refused();
            requireManifest(session,current.manifest());
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            captureOwner(current).rebindSharedRecovery(session,current,original.reservation());
            var mappings=new MongoPipelineStateMappings(client,database);
            var intents=new MongoPipelineIntentStore(client,database,current.originalScope().clusterId(),bindings);
            for(var pipeline:current.manifest().sharedSrs().pipelines().values()) {
                mappings.reserveSharedRecovery(session,pipeline.scope(),current.operationId());
                intents.stopForSharedRecovery(session,pipeline.scope(),current.manifest().definitionHashes().get(pipeline.scope().pipelineId()));
            }
            var running=new Plan(current.operationId(),current.previousOperationId(),current.originalScope(),current.manifest(),current.planHash(),current.controlRevision(),Phase.RUNNING);
            save(session,row,running);return sharedPending(session,running);
        });
        active.run();return result;
    }
    private void requireIssuer(SharedAuthority original) {
        MongoStorageRecoveryCommands owner;
        if(original.preparation() instanceof SharedPending pending)owner=pending.owner;
        else if(original.preparation() instanceof Reconfirmation retry)owner=retry.owner;
        else throw refused();
        if(owner.client!=client || !owner.database.getName().equals(database.getName()))throw refused();
    }
    private Plan requireSharedAuthority(ClientSession session,SharedAuthority original) {
        var current=requireSharedOperation(session,original.plan());
        if(current.phase()!=original.plan().phase())throw refused();
        if(original instanceof SharedOriginal) {
            var retained=sharedPending(session,current);
            if(!retained.replacement.equals(original.replacement())
                    || !retained.targetFingerprint.equals(((SharedPending)original.preparation()).targetFingerprint))throw refused();
        } else if(original instanceof SharedReconfirmation retry) {
            var retained=sharedReconfirmation(session,current);
            if(!retained.reservation.equals(retry.reservation())
                    || !retained.targetFingerprint.equals(((Reconfirmation)original.preparation()).targetFingerprint))throw refused();
        } else throw refused();
        return current;
    }
    private Reconfirmation sharedReconfirmation(ClientSession session,Plan plan) {
        if(plan.manifest().selection().extent()!=Extent.SHARED_SRS || plan.phase()!=Phase.PLANNED && plan.phase()!=Phase.CONFIRMED)throw refused();
        var reservation=captureOwner(plan).requireSharedReconfirmation(session,plan);
        if(reservation.planHash().equals(plan.planHash()))throw refused();
        var mappings=new MongoPipelineStateMappings(client,database);
        var intents=new MongoPipelineIntentStore(client,database,plan.originalScope().clusterId(),bindings);
        for(var scope:mappings.sharedReservations(session,reservation.previous().scope(),plan.operationId()))intents.requireSharedStopped(session,scope);
        String target=MongoStorageBindingStore.targetFingerprint(bindings.loadForTransaction(session).orElseThrow(MongoStorageRecoveryCommands::refused).cache());
        return new Reconfirmation(this,plan,reservation,target);
    }
    private void requireReconfirmation(Reconfirmation original) {
        transaction(session -> {
            var current=requireSharedOperation(session,original.plan);
            if(current.phase()!=original.plan.phase())throw refused();
            var retained=sharedReconfirmation(session,current);
            if(!retained.reservation.equals(original.reservation) || !retained.targetFingerprint.equals(original.targetFingerprint))throw refused();
            return null;
        });
    }
    private Plan requireSharedOperation(ClientSession session,Plan original) {
        return requireSharedOperation(root(session,original.originalScope()),original);
    }
    private static Plan requireSharedOperation(Document row,Plan original) {
        var current=pending(row).orElseThrow(MongoStorageRecoveryCommands::refused);
        if(current.manifest().selection().extent()!=Extent.SHARED_SRS || !sameOriginal(current,original)
                || current.controlRevision()!=original.controlRevision())throw refused();
        return current;
    }
    private MongoCaptureStatePreparations captureOwner(Plan plan) {
        return new MongoCaptureStatePreparations(client,database,plan.originalScope().clusterId(),bindings,artifacts,active);
    }
    private SharedPending sharedPending(ClientSession session,Plan running) {
        if(running.phase()!=Phase.RUNNING || running.manifest().selection().extent()!=Extent.SHARED_SRS)throw refused();
        var reservation=captureOwner(running).requireSharedReservation(session,running);
        var mappings=new MongoPipelineStateMappings(client,database);
        var intents=new MongoPipelineIntentStore(client,database,running.originalScope().clusterId(),bindings);
        for(var pipeline:running.manifest().sharedSrs().pipelines().values()) {
            mappings.requireSharedReservation(session,pipeline.scope(),running.operationId());intents.requireSharedStopped(session,pipeline.scope());
        }
        String target=MongoStorageBindingStore.targetFingerprint(bindings.loadForTransaction(session).orElseThrow(MongoStorageRecoveryCommands::refused).cache());
        return new SharedPending(this,running,reservation.replacement(),target);
    }
    private void requireSharedPending(SharedPending original) {
        transaction(session -> {
            var current=pending(root(session,original.plan.originalScope())).orElseThrow(MongoStorageRecoveryCommands::refused);
            if(current.phase()!=Phase.RUNNING || !sameOriginal(current,original.plan))throw refused();
            var retained=sharedPending(session,current);
            if(!retained.replacement.equals(original.replacement) || !retained.targetFingerprint.equals(original.targetFingerprint))throw refused();
            return null;
        });
    }
    private static final class SharedPending implements io.tapstate.spi.store.SharedSrsRecoveryPreparation {
        private final MongoStorageRecoveryCommands owner;private final Plan plan;private final io.tapstate.spi.store.CapturePreparation replacement;private final String targetFingerprint;
        private SharedPending(MongoStorageRecoveryCommands owner,Plan plan,io.tapstate.spi.store.CapturePreparation replacement,String targetFingerprint) {
            this.owner=owner;this.plan=plan;this.replacement=replacement;this.targetFingerprint=targetFingerprint;
        }
        @Override public Plan plan(){return plan;}
        @Override public io.tapstate.spi.store.CapturePreparation replacement(){return replacement;}
        @Override public void requireCurrent(){owner.active.run();owner.requireSharedPending(this);owner.active.run();}
    }
    sealed interface SharedAuthority permits SharedOriginal,SharedReconfirmation {
        io.tapstate.spi.store.SharedSrsRecoveryPreparation preparation();Plan plan();
        io.tapstate.spi.store.CapturePreparation replacement();Runnable requireCurrent();String cancellationPlanHash();
    }
    record SharedOriginal(io.tapstate.spi.store.SharedSrsRecoveryPreparation preparation,Plan plan,
            io.tapstate.spi.store.CapturePreparation replacement,Runnable requireCurrent) implements SharedAuthority {
        @Override public String cancellationPlanHash(){return plan.planHash();}
    }
    record SharedReconfirmation(io.tapstate.spi.store.SharedSrsRecoveryPreparation preparation,Plan plan,
            MongoCapturePreparationFacts.Recovery reservation,Runnable requireCurrent) implements SharedAuthority {
        @Override public io.tapstate.spi.store.CapturePreparation replacement(){return reservation.replacement();}
        @Override public String cancellationPlanHash(){return reservation.planHash();}
    }
    private static final class Reconfirmation implements io.tapstate.spi.store.SharedSrsRecoveryPreparation {
        private final MongoStorageRecoveryCommands owner;private final Plan plan;private final MongoCapturePreparationFacts.Recovery reservation;private final String targetFingerprint;
        private Reconfirmation(MongoStorageRecoveryCommands owner,Plan plan,MongoCapturePreparationFacts.Recovery reservation,String targetFingerprint) {
            this.owner=owner;this.plan=plan;this.reservation=reservation;this.targetFingerprint=targetFingerprint;
        }
        @Override public Plan plan(){return plan;}
        @Override public io.tapstate.spi.store.CapturePreparation replacement(){return reservation.replacement();}
        @Override public void requireCurrent(){owner.active.run();owner.requireReconfirmation(this);owner.active.run();}
    }
    static SharedOriginal requireSharedOriginal(io.tapstate.spi.store.SharedSrsRecoveryPreparation original,String targetFingerprint) {
        if(!(original instanceof SharedPending retained) || !retained.targetFingerprint.equals(targetFingerprint))throw refused();
        retained.requireCurrent();return new SharedOriginal(retained,retained.plan,retained.replacement,retained::requireCurrent);
    }
    static SharedAuthority requireSharedCancellationAuthority(io.tapstate.spi.store.SharedSrsRecoveryPreparation original,String targetFingerprint) {
        if(original instanceof SharedPending retained) {
            if(!retained.targetFingerprint.equals(targetFingerprint))throw refused();
            return new SharedOriginal(retained,retained.plan,retained.replacement,retained::requireCurrent);
        }
        if(!(original instanceof Reconfirmation retry) || !retry.targetFingerprint.equals(targetFingerprint))throw refused();
        return new SharedReconfirmation(retry,retry.plan,retry.reservation,retry::requireCurrent);
    }

    record Transition(Plan plan, boolean won) {}
    Transition startInitialOp(Plan confirmed) {
        if (confirmed.originalScope().mode() != io.tapstate.spi.store.StorageBinding.Mode.OP || confirmed.originalScope().authGeneration() != 1
                || !MongoInitialOpRecovery.shape(confirmed.manifest())) throw refused();
        return transitionResult(confirmed, Phase.CONFIRMED, Phase.RUNNING, true);
    }

    private Plan transition(Plan original, Phase from, Phase to, boolean requireRevision) {
        return transitionResult(original, from, to, requireRevision).plan();
    }
    Plan startStoppedCluster(Plan confirmed, MongoCacheRecoveryStore scopes) {
        return transitionResult(confirmed, Phase.CONFIRMED, Phase.RUNNING, true, scopes).plan();
    }
    private Transition transitionResult(Plan original, Phase from, Phase to, boolean requireRevision) {
        return transitionResult(original, from, to, requireRevision, null);
    }
    private Transition transitionResult(Plan original, Phase from, Phase to, boolean requireRevision, MongoCacheRecoveryStore stoppedScopes) {
        Objects.requireNonNull(original, "original");
        boolean validationReplacement = to == Phase.COMPLETE && original.manifest().selection().extent() == Extent.CLUSTER
                && original.originalScope().authGeneration() > 1;
        var validationGenerations = new java.util.HashMap<String, UUID>();
        if (validationReplacement)
            original.manifest().affectedPipelineIds().forEach(id -> validationGenerations.put(id, UUID.randomUUID()));
        if(original.manifest().selection().extent()==Extent.SHARED_SRS && to!=Phase.CONFIRMED)throw refused();
        return transaction(session -> {
            Document root = root(session, original.originalScope());
            Plan current = pending(root).orElseThrow(MongoStorageRecoveryCommands::refused);
            if (!sameOriginal(current, original)) throw refused();
            if (current.phase().ordinal() >= to.ordinal()) return new Transition(current, false);
            if (current.phase() != from || original.phase() != from) throw refused();
            if (requireRevision && revision(session) != current.controlRevision()+current.phase().ordinal()) throw refused();
            requireInitialOpManifest(session, original.originalScope(), original.manifest());
            requireManifest(session, original.manifest());
            ConfigurationVersion.advance(session, SystemCollections.CONFIGURATION_VERSION.on(database), client);
            Plan result = new Plan(current.operationId(), current.previousOperationId(), current.originalScope(), current.manifest(), current.planHash(), current.controlRevision(), to);
            if (stoppedScopes != null) stoppedScopes.publishInTransaction(session, result);
            if (validationReplacement)
                MongoValidationPreparations.completeCacheReplacement(session, database, current.originalScope().clusterId(), current, validationGenerations);
            save(session, root, result);
            return new Transition(result, true);
        });
    }
    private Document root(ClientSession session, CacheAuthScope expected) {
        return root(session, expected, bindings.readForStorageLifecycle(session));
    }
    Optional<Plan> current(ClientSession session, CacheAuthScope expected, MongoStorageBindingStore.TransactionFacts facts) {
        return visible(root(session, expected, facts));
    }
    private Document root(ClientSession session, CacheAuthScope expected, MongoStorageBindingStore.TransactionFacts facts) {
        var loaded = facts.loaded().orElseThrow(MongoStorageRecoveryCommands::refused);
        var preparation = loaded.cachePreparation();
        if (!preparation.authScope().equals(expected)) throw refused();
        Document setup = facts.setup();
        if (setup != null && "STORAGE_BOUND".equals(setup.get("phase"))
                && expected.mode() == io.tapstate.spi.store.StorageBinding.Mode.OP && expected.authGeneration() == 1) {
            MongoInitialOpRecovery.require(client, session, database, bindings, artifacts, expected, false);
        } else if (setup == null || !("COMPLETE".equals(setup.get("phase"))
                || expected.mode() == io.tapstate.spi.store.StorageBinding.Mode.CLOUD && expected.authGeneration() > 1
                && "STORAGE_BOUND".equals(setup.get("phase")))) throw refused();
        Document root = loaded.recovery().row();
        if (root == null) throw unreadable();
        return root;
    }
    private void requireInitialOpManifest(ClientSession session, CacheAuthScope scope, Manifest manifest) {
        var setup = SystemCollections.STORAGE_SETUP.on(database).find(session, new Document("_id", "cluster")).first();
        if (scope.mode() == io.tapstate.spi.store.StorageBinding.Mode.OP && scope.authGeneration() == 1
                && setup != null && "STORAGE_BOUND".equals(setup.get("phase")))
            MongoInitialOpRecovery.requireManifest(client, session, database, bindings, artifacts, scope, manifest, false);
    }
    void requireManifest(ClientSession session, Manifest manifest) {
        var found = new TreeMap<String,Resource>();
        for (var entry : manifest.definitionHashes().entrySet()) {
            Resource resource = artifacts.getInTransaction(session, entry.getKey()).orElseThrow(MongoStorageRecoveryCommands::refused);
            if (!entry.getValue().equals(CanonicalHash.of(resource))) throw refused();
            found.put(entry.getKey(), resource);
        }
        for (String pipeline : manifest.affectedPipelineIds()) if (!(found.get(pipeline) instanceof PipelineResource)) throw refused();
        for (Resource resource : found.values()) for (var edge : ReferenceGraph.declaredReferences(resource)) {
            var dependency = found.get(edge.id());
            if (dependency == null || !dependency.kind().equals(edge.kind())) throw refused();
        }
        if (manifest.selection().extent() == Extent.CLUSTER || manifest.selection().extent() == Extent.CLUSTER_HISTORY_RESET) {
            var actual = new TreeSet<String>();
            try (var cursor = SystemCollections.PIPELINES.on(database).find(session).iterator()) {
                while (cursor.hasNext()) {
                    Object id = cursor.next().get("_id");
                    if (!(id instanceof String value) || value.isBlank()) throw unreadable();
                    actual.add(value);
                }
            }
            if (!actual.equals(manifest.affectedPipelineIds())) throw refused();
        }
    }
    private void save(ClientSession session, Document root, Plan value) {
        MongoClusterHistoryResetControl.requireOrdinaryMutation(root);
        Document filter = new Document("_id", "cluster").append("clusterId", root.get("clusterId"))
                .append("bindingVersion", root.get("bindingVersion")).append("revision", root.get("revision"))
                .append("pendingRecovery", root.containsKey("pendingRecovery") ? root.get("pendingRecovery") : new Document("$exists", false));
        if (SystemCollections.STORAGE_RECOVERY.on(database).updateOne(session, filter,
                new Document("$set", new Document("pendingRecovery", encode(value)))).getMatchedCount() != 1) throw refused();
    }
    private long revision(ClientSession session) {
        Document row = SystemCollections.CONFIGURATION_VERSION.on(database).find(session, new Document("_id", ConfigurationVersion.ID)).first();
        if (row == null || !(row.get("revision") instanceof Long value) || value < 0 || value >= Long.MAX_VALUE-4) throw unreadable();
        return value;
    }
    static Optional<Plan> pending(Document root) {
        if (!root.containsKey("pendingRecovery")) return Optional.empty();
        return Optional.of(decodePlan(root, root.get("pendingRecovery"), null));
    }

    private static Optional<Plan> visible(Document root) {
        var ordinary = pending(root);
        var reset = MongoClusterHistoryResetControl.read(root).map(State::plan);
        return latest(ordinary, reset);
    }

    private static Optional<Plan> ordinaryPredecessor(Document root) {
        return latest(pending(root), MongoClusterHistoryResetControl.read(root)
                .filter(state -> state.step() == Step.COMPLETE).map(State::plan));
    }

    private static Optional<Plan> latest(Optional<Plan> ordinary, Optional<Plan> reset) {
        return reset.filter(plan -> ordinary.isEmpty() || plan.controlRevision() > ordinary.orElseThrow().controlRevision())
                .or(() -> ordinary);
    }

    static Plan decodePlan(Document root, Object encoded, ClusterHistoryResetInventory inventory) {
        try {
            if (!(encoded instanceof Document row))throw unreadable();
            boolean shared=Integer.valueOf(2).equals(row.get("formatVersion"));
            var fields=new java.util.HashSet<>(Set.of("formatVersion", "operationId", "previousOperationId", "scope", "selection",
                    "affectedPipelineIds", "definitionHashes", "dependencyHash", "configurationRevision", "planHash", "controlRevision", "phase"));
            if(shared)fields.add("sharedSrs");
            if(!row.keySet().equals(fields) || !shared && !Integer.valueOf(1).equals(row.get("formatVersion")))throw unreadable();
            if(shared)MongoSharedSrsRecoveryFacts.requireSize(row);
            Document scope = row.get("scope", Document.class);
            if (scope == null || !scope.keySet().equals(Set.of("clusterId", "bindingVersion", "mode", "cacheIncarnation", "authGeneration"))) throw unreadable();
            var auth = new CacheAuthScope(scope.getString("clusterId"), scope.getLong("bindingVersion"),
                    io.tapstate.spi.store.StorageBinding.Mode.valueOf(scope.getString("mode")), scope.getString("cacheIncarnation"), scope.getLong("authGeneration"));
            if (!auth.clusterId().equals(root.get("clusterId")) || !Long.valueOf(auth.bindingVersion()).equals(root.get("bindingVersion"))) throw unreadable();
            Document selected = row.get("selection", Document.class);
            if (selected == null || !selected.keySet().equals(shared?Set.of("extent","pipelineIds","canonicalChain","physicalChain"):Set.of("extent", "pipelineIds"))) throw unreadable();
            var extent=Extent.valueOf(selected.getString("extent"));
            if(shared!=(extent==Extent.SHARED_SRS) || (inventory != null) != (extent == Extent.CLUSTER_HISTORY_RESET))throw unreadable();
            var selection = new Selection(extent, strings(selected.get("pipelineIds")),shared?selected.getString("canonicalChain"):null,shared?selected.getString("physicalChain"):null);
            Document hashes = row.get("definitionHashes", Document.class);
            if (hashes == null || hashes.values().stream().anyMatch(hash -> !(hash instanceof String))) throw unreadable();
            var definitions = new TreeMap<String,String>(); hashes.forEach((key, hash) -> definitions.put(key, (String) hash));
            var manifest = new Manifest(selection, strings(row.get("affectedPipelineIds")), definitions, row.getString("dependencyHash"), row.getLong("configurationRevision"),
                    shared?MongoSharedSrsRecoveryFacts.decode(row.get("sharedSrs",Document.class)):null, inventory);
            var result = new Plan(row.getString("operationId"), row.getString("previousOperationId"), auth, manifest, row.getString("planHash"), row.getLong("controlRevision"), Phase.valueOf(row.getString("phase")));
            if (!result.planHash().equals(hash(manifest))) throw unreadable();
            if((shared || inventory != null) && !encode(result).equals(row))throw unreadable();
            return result;
        } catch (IllegalArgumentException | ClassCastException | NullPointerException invalid) { throw unreadable(); }
    }
    private static Set<String> strings(Object values) {
        if (!(values instanceof List<?> list) || list.stream().anyMatch(value -> !(value instanceof String))) throw unreadable();
        var result = new TreeSet<String>(); list.forEach(value -> result.add((String) value));
        if (result.size() != list.size()) throw unreadable(); return result;
    }
    static Document encode(Plan plan) {
        var scope = plan.originalScope(); var manifest = plan.manifest();
        boolean shared=manifest.selection().extent()==Extent.SHARED_SRS;
        var selection=new Document("extent", manifest.selection().extent().name()).append("pipelineIds", new ArrayList<>(manifest.selection().pipelineIds()));
        if(shared)selection.append("canonicalChain",manifest.selection().canonicalChain()).append("physicalChain",manifest.selection().physicalChain());
        var result=new Document("formatVersion", shared?2:1).append("operationId", plan.operationId()).append("previousOperationId", plan.previousOperationId())
                .append("scope", new Document("clusterId", scope.clusterId()).append("bindingVersion", scope.bindingVersion())
                        .append("mode", scope.mode().name()).append("cacheIncarnation", scope.cacheIncarnation()).append("authGeneration", scope.authGeneration()))
                .append("selection", selection)
                .append("affectedPipelineIds", new ArrayList<>(manifest.affectedPipelineIds())).append("definitionHashes", new Document(manifest.definitionHashes()))
                .append("dependencyHash", manifest.dependencyHash()).append("configurationRevision", manifest.configurationRevision())
                .append("planHash", plan.planHash()).append("controlRevision", plan.controlRevision()).append("phase", plan.phase().name());
        if(shared) {
            result.append("sharedSrs",MongoSharedSrsRecoveryFacts.encode(manifest.sharedSrs()));
            MongoSharedSrsRecoveryFacts.requireSize(result);
        }
        return result;
    }
    private static String hash(Manifest manifest) {
        if(manifest.selection().extent()==Extent.SHARED_SRS)return MongoSharedSrsRecoveryFacts.hash(manifest);
        if (manifest.selection().extent() == Extent.CLUSTER_HISTORY_RESET)
            return CanonicalHash.ofText(JsonWriter.write(List.of(manifest.selection().extent().name(),
                    new ArrayList<>(manifest.affectedPipelineIds()), manifest.definitionHashes(), manifest.dependencyHash(),
                    manifest.configurationRevision(), MongoClusterHistoryResetControl.encodeInventory(manifest.historyReset()))));
        return CanonicalHash.ofText(JsonWriter.write(List.of(manifest.selection().extent().name(), new ArrayList<>(manifest.selection().pipelineIds()),
                new ArrayList<>(manifest.affectedPipelineIds()), manifest.definitionHashes(), manifest.dependencyHash(), manifest.configurationRevision())));
    }
    private static boolean sameClosure(Manifest a, Manifest b) {
        return a.selection().equals(b.selection()) && a.affectedPipelineIds().equals(b.affectedPipelineIds())
                && a.definitionHashes().equals(b.definitionHashes()) && a.dependencyHash().equals(b.dependencyHash())
                && Objects.equals(a.sharedSrs(),b.sharedSrs()) && Objects.equals(a.historyReset(), b.historyReset());
    }
    private static boolean sameOriginal(Plan a, Plan b) {
        return a.operationId().equals(b.operationId()) && Objects.equals(a.previousOperationId(), b.previousOperationId()) && a.originalScope().equals(b.originalScope())
                && a.manifest().equals(b.manifest()) && a.planHash().equals(b.planHash());
    }
    private <T> T transaction(Function<ClientSession,T> body) {
        return StoreIo.call(() -> {
            try (var session = client.startSession()) {
                return session.withTransaction(() -> { active.run(); T result = body.apply(session); active.run(); return result; }, TX);
            }
        });
    }
    private static TapstateException refused() { return new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null); }
    private static TapstateException unreadable() { return new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "storage-recovery", "field", "pending-operation"), null); }
}
