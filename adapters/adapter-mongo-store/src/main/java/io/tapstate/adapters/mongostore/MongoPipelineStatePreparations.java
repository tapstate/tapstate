package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.FirstPipelineCreation;
import io.tapstate.spi.store.PipelinePreparationInputs;
import io.tapstate.core.model.*;
import io.tapstate.spi.store.FirstPipelineCreationResult;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelinePreparation;
import io.tapstate.spi.store.PipelinePreparationReceipt;
import io.tapstate.spi.store.PipelineStateMapping;
import io.tapstate.spi.store.PipelineStatePreparations;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimType;
import org.bson.Document;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

/** One-time CONFIG issuance; its callback never opens a CACHE client or publishes a grant before commit. */
final class MongoPipelineStatePreparations implements PipelineStatePreparations {
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;
    private final MongoDatabase database;
    private final MongoCollection<Document> mappings;
    private final MongoCollection<Document> pipelines;
    private final String clusterId;
    private final MongoConfigurationArtifactStore artifacts;
    private final MongoStorageBindingStore bindings;
    private final Runnable requireActive;

    MongoPipelineStatePreparations(MongoClient client, MongoDatabase database, String clusterId,
            MongoStorageBindingStore bindings, MongoConfigurationArtifactStore artifacts, Runnable requireActive) {
        this.database = Objects.requireNonNull(database, "database");
        this.client = Objects.requireNonNull(client, "client"); this.clusterId = Objects.requireNonNull(clusterId, "clusterId");
        this.artifacts = Objects.requireNonNull(artifacts,"artifacts");
        if (!artifacts.belongsTo(client,database.getName())) throw new IllegalArgumentException("preparation resources must share the original CONFIG client");
        this.bindings = Objects.requireNonNull(bindings, "bindings"); this.requireActive = Objects.requireNonNull(requireActive, "requireActive");
        if (!bindings.belongsTo(client, database.getName())) throw new IllegalArgumentException("preparation and binding must share one CONFIG client");
        this.mappings = SystemCollections.OPERATOR_GENERATIONS.on(database);
        this.pipelines = SystemCollections.PIPELINES.on(database);
    }

    @Override public PipelineStatePreparations guardedBy(Runnable additional) {
        Objects.requireNonNull(additional, "requireActive");
        return new MongoPipelineStatePreparations(client, client.getDatabase(mappings.getNamespace().getDatabaseName()),
                clusterId, bindings, artifacts, () -> { requireActive.run(); additional.run(); });
    }

    @Override public Optional<PipelinePreparation> read(String pipelineId) {
        requireId(pipelineId);
        return transaction(session -> {
            Document mapping = mappings.find(session, new Document("_id", pipelineId)).first();
            Document pipeline = pipelines.find(session, new Document("_id", pipelineId)).first();
            if (mapping == null && pipeline == null) return Optional.empty();
            var identity = MongoPipelineStateMappings.decode(pipelineId, mapping);
            if ((identity.phase() == PipelineStateMapping.Phase.RETIRED) != (pipeline == null)) {
                throw MongoPipelinePreparationFacts.unreadable(pipelineId);
            }
            return Optional.of(MongoPipelinePreparationFacts.decode(pipelineId, mapping, clusterId));
        });
    }

    @Override public FirstPipelineCreationResult issueFirstCreate(PipelineIntentScope scope, WorkloadClaimFence originalNode) {
        return issue(scope,originalNode,null,null,() -> {},null,null);
    }
    @Override public FirstPipelineCreationResult issueFirstCreate(PipelineIntentScope scope, WorkloadClaimFence originalNode,PipelinePreparationInputs inputs) {
        return issue(scope,originalNode,Objects.requireNonNull(inputs,"inputs"),null,() -> {},null,null);
    }

    @Override public FirstPipelineCreationResult issueFirstCreate(PipelineIntentScope scope, WorkloadClaimFence originalNode,
            PipelinePreparationInputs inputs, long expectedIntentRevision) {
        if (expectedIntentRevision < 0) throw new IllegalArgumentException("invalid intent revision");
        return issue(scope, originalNode, inputs, null, () -> {}, null, expectedIntentRevision);
    }
    @Override public FirstPipelineCreationResult issueRecoveredFirstCreate(PipelineIntentScope scope,WorkloadClaimFence originalNode,
            PipelinePreparationInputs inputs,io.tapstate.spi.store.CacheRecoveryStore.FullPreparation confirmation,Runnable verifyPredecessor) {
        if (!(confirmation instanceof MongoCacheRecoveryStore.Permission permission) || !scope.equals(permission.recovery().targetScope())) throw fenced();
        return issue(scope, originalNode, Objects.requireNonNull(inputs,"inputs"), permission, Objects.requireNonNull(verifyPredecessor,"verifyPredecessor"), null, null);
    }
    @Override public FirstPipelineCreationResult issueDeferred(io.tapstate.spi.store.PipelineIntentStore.PendingStart pending,
            WorkloadClaimFence node) {
        return issue(pending.intent().scope(), node, pending.inputs(), null, () -> {}, pending, null);
    }

    private FirstPipelineCreationResult issue(PipelineIntentScope scope,WorkloadClaimFence originalNode,PipelinePreparationInputs requested,
            MongoCacheRecoveryStore.Permission recovery,Runnable verifyPredecessor,
            io.tapstate.spi.store.PipelineIntentStore.PendingStart pending, Long expectedIntentRevision) {
        Objects.requireNonNull(scope, "scope"); Objects.requireNonNull(originalNode, "originalNode");
        if (originalNode.key().type() != WorkloadClaimType.NODE_SESSION || !clusterId.equals(originalNode.key().clusterId())
                || !originalNode.key().resourceId().equals(originalNode.owner().nodeId())) throw fenced();
        String preparationId = UUID.randomUUID().toString();
        Issuance result = transaction(session -> {
            Document row = requireCurrent(session, scope, pending != null, pending == null, pending);
            if (recovery != null) recovery.require(session,client,database);
            PipelinePreparation previous = MongoPipelinePreparationFacts.decode(scope.pipelineId(), row, clusterId);
            if (previous.phase() != PipelinePreparation.Phase.UNASSIGNED) {
                if (!scope.equals(previous.scope())) throw fenced();
                if (pending != null && previous.phase() == PipelinePreparation.Phase.ISSUED
                        && MongoPipelineSourcePreparations.encode(requested).equals(row.get("deferredPreparationInputs"))) {
                    return new Issuance(previous, true, verifyInputs(session, scope, requested), Optional.empty(), Optional.empty());
                }
                if (pending != null) verifyInputs(session, scope, requested);
                return new Issuance(previous, false, null,Optional.empty(),Optional.empty());
            }
            if (pending == null && recovery == null) {
                var current = new MongoPipelineIntentStore(client, database, clusterId, bindings)
                        .loadInTransaction(session, scope.pipelineId()).orElse(null);
                if (expectedIntentRevision != null && (current == null ? expectedIntentRevision != 0
                        : current.intentRevision() != expectedIntentRevision || !scope.equals(current.scope()))) throw fenced();
                if (MongoPipelineIntentStore.clearingStop(current) && scope.stateGeneration() == 1
                        && MongoFirstClearingStopSchema.enabled(session, database, clusterId)) throw fenced();
            }
            var summary = MongoCacheRecoveryFacts.read(row);
            if (summary.isPresent() && recovery == null) throw new TapstateException(IoError.PIPELINE_STATE_REBUILD_REQUIRED,Map.of("pipeline",scope.pipelineId()),null);
            if (recovery != null && !summary.filter(recovery.recovery()::equals).isPresent()) throw fenced();
            if (recovery != null) recovery.fence(session, client, database);
            var fixed = verifyInputs(session,scope,requested);
            var issued = new PipelinePreparation(scope.pipelineId(), scope.stateGeneration(), PipelinePreparation.Phase.ISSUED,
                    scope, preparationId, originalNode);
            Optional<io.tapstate.spi.store.PipelineRetirementResult> retired=Optional.empty();
            if (recovery != null) {
                if (!scope.equals(recovery.recovery().targetScope())) throw fenced();
            } else if(row.containsKey("retirement")) {
                var completedRetirement=MongoPipelineRetirementFacts.read(row).completed();
                if(completedRetirement.scope().stateGeneration()+1!=scope.stateGeneration())throw fenced();retired=Optional.of(completedRetirement);
            } else if(scope.stateGeneration()!=1)throw fenced();
            if (pending != null) MongoPipelineIntentStore.admitDeferredEffects(session, database, pending);
            replaceAnnex(session, scope, row, issued, pending == null || retired.isPresent() ? null : fixed);
            return new Issuance(issued, true, fixed,retired,summary);
        });
        // The grant is constructed only after withTransaction has confirmed its commit.
        requireActive.run();
        if (result.won() && recovery != null) {
            // Only the committed winner checks/releases original resources, outside every database transaction.
            // Losing this invocation before CACHE preparation retains ISSUED and never reconstructs a grant.
            verifyPredecessor.run(); requireActive.run(); recovery.requireActive();
        }
        return result.won() ? new FirstPipelineCreationResult.Issued(new Creation(result.preparation(), result.inputs(), result.retirement(),result.recovery(),originalNode,requireActive))
                : new FirstPipelineCreationResult.AlreadyIssued(result.preparation());
    }

    @Override public void validateSources(PipelineIntentScope scope,PipelinePreparationInputs inputs) {
        Objects.requireNonNull(inputs,"inputs");
        transaction(session -> { requireCurrent(session,scope); verifyInputs(session,scope,inputs); return null; });
    }
    Optional<io.tapstate.spi.store.PipelineRetirementResult> authoringPredecessor(PipelineIntentScope scope) {
        return transaction(session -> authoringPredecessor(scope, requireCurrent(session, scope)));
    }

    record AuthoringFacts(Optional<io.tapstate.spi.store.PipelineRetirementResult> predecessor,
            Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery) {}

    AuthoringFacts authoringFacts(PipelineIntentScope scope) {
        return transaction(session -> {
            Document row = requireCurrent(session, scope);
            var recovery = MongoCacheRecoveryFacts.read(row);
            if (recovery.isPresent() && !recovery.orElseThrow().targetScope().equals(scope)) throw fenced();
            return new AuthoringFacts(authoringPredecessor(scope, row), recovery);
        });
    }

    private Optional<io.tapstate.spi.store.PipelineRetirementResult> authoringPredecessor(PipelineIntentScope scope, Document row) {
            if (MongoPipelinePreparationFacts.decode(scope.pipelineId(), row, clusterId).phase() != PipelinePreparation.Phase.UNASSIGNED) throw fenced();
            if (MongoCacheRecoveryFacts.read(row).filter(value -> value.targetScope().equals(scope)).isPresent()) return Optional.empty();
            if (!row.containsKey("retirement")) {
                if (scope.stateGeneration() != 1) throw fenced();
                return Optional.empty();
            }
            var original = MongoPipelineRetirementFacts.read(row).completed();
            if (original.scope().stateGeneration() + 1 != scope.stateGeneration()
                    || !original.scope().pipelineId().equals(scope.pipelineId()) || !original.scope().clusterId().equals(scope.clusterId())
                    || original.scope().bindingVersion() != scope.bindingVersion()) throw fenced();
            return Optional.of(original);
    }
    void requireRetiredPredecessor(PipelineIntentScope scope, PipelineIntentScope earlier) {
        transaction(session -> {
            var business=bindings.cachePreparationForTransaction(session).orElseThrow(MongoPipelineStatePreparations::fenced).businessScope();
            if (!MongoPipelineRetirementFacts.sameBusiness(scope,earlier) || !scope.pipelineId().equals(earlier.pipelineId())
                    || earlier.stateGeneration()>=scope.stateGeneration() || !business.clusterId().equals(scope.clusterId())
                    || business.bindingVersion()!=scope.bindingVersion() || !business.cacheIncarnation().equals(scope.cacheIncarnation())) throw fenced();
            var row=mappings.find(session,new Document("_id",scope.pipelineId())).first();
            var current=MongoPipelineStateMappings.decode(scope.pipelineId(),row);
            if (current.stateGeneration()!=scope.stateGeneration()
                    || current.phase()!=PipelineStateMapping.Phase.ACTIVE && current.phase()!=PipelineStateMapping.Phase.RETIRING) throw fenced();
            if (current.phase()==PipelineStateMapping.Phase.RETIRING) {
                var deleting=MongoPipelineRetirementFacts.read(row);
                if (!deleting.request().scope().equals(scope) || !deleting.request().operationId().equals(current.operationId())) throw fenced();
            }
            if (row.containsKey("stateRebuild")) {
                var prepared=MongoPipelinePreparationFacts.decode(scope.pipelineId(),row,clusterId);
                var annex=row.get("stateRebuild",Document.class);
                // Deletion changes the current operation while the completed rebuild publication remains fixed.
                var published=new Document(row).append("operationId",annex==null?null:annex.get("operationId"));
                MongoPipelineStateRebuilds.requireCompletedPrior(published,prepared);
                var previous=MongoPipelinePreparationFacts.scope(annex.get("originalScope",Document.class));
                if (!prepared.scope().equals(scope) || !MongoPipelineRetirementFacts.sameBusiness(scope,previous)
                        || !scope.pipelineId().equals(previous.pipelineId()) || earlier.stateGeneration()>previous.stateGeneration()) throw fenced();
                return null;
            }
            if (!row.containsKey("retirement")) throw fenced();
            var fact=MongoPipelineRetirementFacts.read(row);
            if (current.phase()==PipelineStateMapping.Phase.ACTIVE) {
                var previous=fact.completed();
                if (!MongoPipelineRetirementFacts.sameBusiness(scope,previous.scope()) || !scope.pipelineId().equals(previous.scope().pipelineId())
                        || previous.scope().stateGeneration()+1!=scope.stateGeneration() || earlier.stateGeneration()>previous.scope().stateGeneration()) throw fenced();
            } else if (current.phase()==PipelineStateMapping.Phase.RETIRING) {
                if (!fact.request().scope().equals(scope) || !fact.request().operationId().equals(current.operationId())) throw fenced();
                var prepared=MongoPipelinePreparationFacts.decode(scope.pipelineId(),row,clusterId);
                // A pending deletion retains the native allocation of this later generation.
                // Unprepared reuse additionally retains the exact preceding CACHE retirement.
                if (prepared.phase()==PipelinePreparation.Phase.UNASSIGNED) {
                    var previous=fact.predecessor().orElseThrow(MongoPipelineStatePreparations::fenced);
                    if (!MongoPipelineRetirementFacts.sameBusiness(scope,previous.scope()) || !scope.pipelineId().equals(previous.scope().pipelineId())
                            || earlier.stateGeneration()>previous.scope().stateGeneration()) throw fenced();
                } else if (prepared.phase()!=PipelinePreparation.Phase.COMPLETE || !scope.equals(prepared.scope())) throw fenced();
            } else throw fenced();
            return null;
        });
    }
    PipelinePreparationInputs verifyInputs(ClientSession session,PipelineIntentScope scope,PipelinePreparationInputs requested) {
        return verifiedInputs(session, scope, requested).inputs();
    }

    record VerifiedInputs(PipelinePreparationInputs inputs, PipelineResource pipeline, Map<String, SourceResource> sources,
            boolean replicaSnapshotOnly) {}

    VerifiedInputs verifiedInputs(ClientSession session,PipelineIntentScope scope,PipelinePreparationInputs requested) {
        return verifiedInputs(session, scope, requested, Set.of());
    }

    VerifiedInputs verifiedInputs(ClientSession session, PipelineIntentScope scope, PipelinePreparationInputs requested,
            Set<String> authorizedDirect) {
        var ids = new java.util.LinkedHashSet<String>();
        ids.add(scope.pipelineId());
        if (requested != null) ids.addAll(requested.sourceHashes().keySet());
        var captured = artifacts.startupDefinitions(session, scope.pipelineId());
        if (captured.isEmpty()) captured = artifacts.preparationInputsInTransaction(session, ids);
        return verifiedInputs(scope, requested, captured,
                id -> artifacts.getInTransaction(session, id).orElseThrow(MongoPipelineStatePreparations::fenced), authorizedDirect);
    }

    static VerifiedInputs verifiedInputs(PipelineIntentScope scope, PipelinePreparationInputs requested,
            Map<String, io.tapstate.core.model.Resource> captured,
            Function<String, io.tapstate.core.model.Resource> uncaptured) {
        return verifiedInputs(scope, requested, captured, uncaptured, Set.of());
    }

    static VerifiedInputs verifiedInputs(PipelineIntentScope scope, PipelinePreparationInputs requested,
            Map<String, io.tapstate.core.model.Resource> captured,
            Function<String, io.tapstate.core.model.Resource> uncaptured, Set<String> authorizedDirect) {
        if (!(captured.get(scope.pipelineId()) instanceof PipelineResource pipeline)) throw fenced();
        if (requested != null && !new java.util.HashSet<>(pipeline.sourceBindings()).equals(requested.sourceHashes().keySet()))
            throw fenced();
        var sources = new java.util.HashMap<String,SourceResource>();
        for (var id : new java.util.LinkedHashSet<>(pipeline.sourceIds())) {
            var source = captured.get(id);
            if (source == null) source = uncaptured.apply(id);
            if (!(source instanceof SourceResource actual)) throw fenced();
            sources.put(id, actual);
        }
        var overrides = requested == null ? Set.<String>of() : requested.directChannels().stream()
                .map(channel -> channel.context().sourceId()).filter(authorizedDirect::contains)
                .filter(node -> pipeline.sourceReference(node) instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs()))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        var effective = PipelinePreparationInputs.withDirectRoutes(pipeline, overrides);
        boolean replicaSnapshotOnly = effective.replicaSnapshotOnly(id ->
                captured.containsKey(id) ? captured.get(id) : uncaptured.apply(id));
        requireSharedSources(effective, sources::get, Set.of(), replicaSnapshotOnly);
        var selected = new java.util.HashMap<String,java.util.Set<String>>();
        if (requested == null) {
            var settings = pipeline.settings(); ReadMode mode = settings == null || settings.readMode() == null ? ReadMode.SNAPSHOT_AND_CDC : settings.readMode();
            if (mode != ReadMode.SNAPSHOT_ONLY && pipeline.sources().stream().anyMatch(ref -> ref instanceof SourceRef.Spec spec && !spec.srs()))
                throw MongoPipelineSourcePreparations.identityUnproven(scope);
            pipeline.sourceBindings().forEach(id -> selected.put(id,java.util.Set.of()));
        } else selected.putAll(requested.selectedTables());
        for (var entry : selected.entrySet()) {
            var source = sources.get(pipeline.sourceReference(entry.getKey()).id()); if (source == null) throw fenced();
            if (source.tables() != null) for (String table : entry.getValue()) {
                boolean accepted;
                try {
                    accepted = source.tables().stream().anyMatch(selector -> switch (selector) {
                        case TableRef.Literal literal -> literal.name().equals(table);
                        case TableRef.Spec spec -> spec.name().equals(table);
                        case TableRef.Regex regex -> java.util.regex.Pattern.matches(regex.pattern(),table);
                    });
                } catch (IllegalArgumentException invalid) { throw fenced(); }
                if (!accepted) throw fenced();
            }
        }
        PipelinePreparationInputs actual;
        try {
            actual = PipelinePreparationInputs.of(scope,effective,sources,selected);
            if (!overrides.isEmpty()) actual = new PipelinePreparationInputs(
                    io.tapstate.core.model.canonical.CanonicalHash.of(pipeline), actual.sourceHashes(), selected, actual.directChannels());
        }
        catch (IllegalArgumentException invalid) { throw fenced(); }
        if (requested != null && !actual.equals(requested)) throw fenced();
        return new VerifiedInputs(actual, effective, sources, replicaSnapshotOnly);
    }

    static void requireSharedSources(PipelineResource pipeline, Function<String, SourceResource> sources,
            Set<String> allowDirect, boolean replicaSnapshotOnly) {
        if (pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.SNAPSHOT_ONLY && !replicaSnapshotOnly) return;
        for (var node : pipeline.sources()) {
            if (!(node instanceof SourceRef.Spec spec) || !Boolean.TRUE.equals(spec.srs()) || allowDirect.contains(node.binding())) continue;
            var source = sources.apply(node.id());
            if (source == null || !source.srsEnabled() || source.mode() == io.tapstate.core.model.SourceMode.SNAPSHOT)
                throw new TapstateException(IoError.SRS_SOURCE_LOG_DISABLED,
                        Map.of("pipeline", pipeline.id(), "source", node.id()), null);
        }
    }

    @Override public void requireIssued(PipelineIntentScope scope, String preparationId) {
        requireIssued(scope, preparationId, null);
    }

    @Override public void requireIssuedDeferred(io.tapstate.spi.store.PipelineIntentStore.PendingStart pending, String preparationId) {
        requireIssued(pending.intent().scope(), preparationId, pending);
    }

    private void requireIssued(PipelineIntentScope scope, String preparationId,
            io.tapstate.spi.store.PipelineIntentStore.PendingStart pending) {
        Objects.requireNonNull(scope, "scope"); Objects.requireNonNull(preparationId, "preparationId");
        Function<ClientSession, Void> check = session -> {
            var current = MongoPipelinePreparationFacts.decode(scope.pipelineId(),
                    requireCurrent(session, scope, pending != null, true, pending), clusterId);
            if (current.phase() != PipelinePreparation.Phase.ISSUED || !scope.equals(current.scope())
                    || !preparationId.equals(current.preparationId())) throw fenced();
            return null;
        };
        if (pending != null && MongoReadBudget.supportsSnapshotReads(client))
            MongoCaptureStartupRows.readSnapshot(client, requireActive, check);
        else transaction(check);
    }

    @Override public PipelinePreparation complete(PipelinePreparationReceipt receipt) {
        return complete(receipt, null);
    }

    @Override public PipelinePreparation completeDeferred(io.tapstate.spi.store.PipelineIntentStore.PendingStart pending,
            PipelinePreparationReceipt receipt) {
        if (!pending.intent().scope().equals(receipt.scope())) throw fenced();
        return complete(receipt, pending);
    }

    private PipelinePreparation complete(PipelinePreparationReceipt receipt,
            io.tapstate.spi.store.PipelineIntentStore.PendingStart pending) {
        MongoCachePipelinePreparations.requireVerifiedReceipt(Objects.requireNonNull(receipt, "receipt"));
        PipelineIntentScope scope = Objects.requireNonNull(receipt.scope(), "scope");
        String preparationId = Objects.requireNonNull(receipt.preparationId(), "preparationId");
        return transaction(session -> {
            Document row = requireCurrent(session, scope, pending != null, true, pending);
            var current = MongoPipelinePreparationFacts.decode(scope.pipelineId(), row, clusterId);
            if (current.phase() == PipelinePreparation.Phase.UNASSIGNED || !scope.equals(current.scope())
                    || !preparationId.equals(current.preparationId())) throw fenced();
            if (current.phase() == PipelinePreparation.Phase.COMPLETE) return current;
            var completed = new PipelinePreparation(current.pipelineId(), current.stateGeneration(), PipelinePreparation.Phase.COMPLETE,
                    current.scope(), current.preparationId(), current.issuerNode());
            replaceAnnex(session, scope, row, completed);
            return completed;
        });
    }

    private Document requireCurrent(ClientSession session, PipelineIntentScope scope) {
        return requireCurrent(session, scope, false, true);
    }

    private Document requireCurrent(ClientSession session, PipelineIntentScope scope, boolean admitted, boolean requirePipeline) {
        return requireCurrent(session, scope, admitted, requirePipeline, null);
    }

    private Document requireCurrent(ClientSession session, PipelineIntentScope scope, boolean admitted, boolean requirePipeline,
            io.tapstate.spi.store.PipelineIntentStore.PendingStart pending) {
        Document captured = pending == null ? null : deferredCurrent(session, pending);
        if (pending != null && captured == null) MongoPipelineIntentStore.requirePending(session, database, pending);
        var cache = (captured != null ? bindings.admittedObservationFacts(
                MongoStartConfigRead.boundedRow(captured, "identity", "cluster"),
                MongoStartConfigRead.boundedRow(captured, "setup", "cluster"),
                MongoStartConfigRead.boundedRow(captured, "binding", "cluster"), null,
                MongoStartConfigRead.boundedRow(captured, "recovery", "cluster")).preparation()
                : admitted ? bindings.admittedCachePreparation(session) : bindings.cachePreparationForTransaction(session))
                .orElseThrow(MongoPipelineStatePreparations::fenced).businessScope();
        if (!clusterId.equals(scope.clusterId()) || !cache.clusterId().equals(scope.clusterId())
                || cache.bindingVersion() != scope.bindingVersion() || !cache.cacheIncarnation().equals(scope.cacheIncarnation())) throw fenced();
        Document row = captured == null ? mappings.find(session, new Document("_id", scope.pipelineId())).first()
                : MongoStartConfigRead.boundedRow(captured, "mapping", scope.pipelineId());
        PipelineStateMapping mapping = MongoPipelineStateMappings.decode(scope.pipelineId(), row);
        if (mapping.phase() != PipelineStateMapping.Phase.ACTIVE || mapping.stateGeneration() != scope.stateGeneration()
                || requirePipeline && (captured == null ? pipelines.find(session, new Document("_id", scope.pipelineId())).first()
                        : MongoStartConfigRead.boundedRow(captured, "pipeline", scope.pipelineId())) == null) throw fenced();
        return row;
    }

    /** Only positive exact rows replace point proofs in this transaction callback. */
    private Document deferredCurrent(ClientSession session, io.tapstate.spi.store.PipelineIntentStore.PendingStart pending) {
        if (!MongoBindingReadFacts.supported(client)) return null;
        String pipelineId = pending.intent().scope().pipelineId();
        var stages = new java.util.ArrayList<Document>();
        stages.add(new Document("$match", MongoPipelineIntentStore.pendingFilter(pending)));
        stages.add(new Document("$limit", 1));
        stages.add(new Document("$project", new Document("_id", 1)));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.CONFIG_CLUSTER_IDENTITY, "identity", "cluster"));
        MongoStorageBindingStore.appendAdmittedPreparation(stages);
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.OPERATOR_GENERATIONS, "mapping", pipelineId));
        stages.add(MongoStartConfigRead.boundedLookup(SystemCollections.PIPELINES, "pipeline", pipelineId));
        var captured = SystemCollections.PIPELINE_INTENTS.on(database).aggregate(session, stages).first();
        if (captured == null || !pipelineId.equals(captured.get("_id"))) return null;
        for (String slot : java.util.List.of("identity", "binding", "setup", "recovery", "mapping", "pipeline")) {
            Object id = slot.equals("mapping") || slot.equals("pipeline") ? pipelineId : "cluster";
            if (MongoStartConfigRead.boundedRow(captured, slot, id) == null) return null;
        }
        return captured;
    }

    private void replaceAnnex(ClientSession session, PipelineIntentScope scope, Document original, PipelinePreparation next) {
        replaceAnnex(session, scope, original, next, null);
    }

    private void replaceAnnex(ClientSession session, PipelineIntentScope scope, Document original, PipelinePreparation next,
            PipelinePreparationInputs replayable) {
        Document filter = new Document("_id", scope.pipelineId()).append("stateGeneration", scope.stateGeneration())
                .append("phase", PipelineStateMapping.Phase.ACTIVE.name()).append("cachePreparation", original.get("cachePreparation"));
        var values = new Document("cachePreparation", MongoPipelinePreparationFacts.encode(next));
        if (replayable != null) values.append("deferredPreparationInputs", MongoPipelineSourcePreparations.encode(replayable));
        var update = new Document("$set", values);
        if (next.phase() == PipelinePreparation.Phase.ISSUED) {
            long fence = original.getLong("noteWriteFence");
            if (fence >= Long.MAX_VALUE - 1) throw fenced();
            filter.append("noteWriteFence", fence);
            update.append("$inc", new Document("noteWriteFence", 1L));
        }
        if (next.phase() == PipelinePreparation.Phase.COMPLETE && original.containsKey("deferredPreparationInputs"))
            update.append("$unset", new Document("deferredPreparationInputs", ""));
        if (mappings.updateOne(session, filter, update)
                .getMatchedCount() != 1) throw new IllegalStateException("preparation changed within one CONFIG transaction snapshot");
    }

    private <T> T transaction(Function<ClientSession, T> action) {
        return StoreIo.call(() -> {
            try {
                requireActive.run();
                try (ClientSession session = client.startSession()) {
                    return session.withTransaction(() -> {
                        requireActive.run(); T result = action.apply(session); requireActive.run(); return result;
                    }, TRANSACTION);
                }
            } catch (RuntimeException failure) { requireActive.run(); throw failure; }
        });
    }

    /** Only this adapter's committed winner is an insert capability; arbitrary port implementations are not. */
    static FirstPipelineCreation consumeFirst(FirstPipelineCreation invocation) {
        if (!(invocation instanceof Creation)) throw fenced();
        invocation.consume();
        return invocation;
    }

    static WorkloadClaimFence reservationNode(FirstPipelineCreation original) {
        if (!(original instanceof Creation creation)) throw fenced();
        return creation.reservationNode;
    }

    static Optional<io.tapstate.spi.store.PipelineRetirementResult> retirement(FirstPipelineCreation original) {
        if(!(original instanceof Creation creation))throw fenced();return creation.retirement;
    }
    static Optional<io.tapstate.spi.store.PipelineCacheRecovery> cacheRecovery(FirstPipelineCreation original) {
        if (!(original instanceof Creation creation)) throw fenced(); return creation.recovery;
    }

    private record Issuance(PipelinePreparation preparation,boolean won,PipelinePreparationInputs inputs,Optional<io.tapstate.spi.store.PipelineRetirementResult> retirement,
            Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery) {}

    /** The implementation is neither a persistent DTO nor serializable. */
    private static final class Creation implements FirstPipelineCreation {
        private final PipelinePreparation preparation;
        private final Runnable originalActive;
        private final PipelinePreparationInputs inputs;
        private final Optional<io.tapstate.spi.store.PipelineRetirementResult> retirement;
        private final Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery;
        private final WorkloadClaimFence reservationNode;
        private final AtomicBoolean consumed = new AtomicBoolean();
        private Creation(PipelinePreparation preparation,PipelinePreparationInputs inputs,Optional<io.tapstate.spi.store.PipelineRetirementResult> retirement,
                Optional<io.tapstate.spi.store.PipelineCacheRecovery> recovery,WorkloadClaimFence reservationNode,Runnable originalActive) {
            this.reservationNode = reservationNode;
            this.retirement=retirement;
            this.recovery=recovery;
            this.preparation = preparation; this.inputs = Objects.requireNonNull(inputs,"inputs"); this.originalActive = originalActive;
        }
        @Override public PipelinePreparation preparation() { return preparation; }
        @Override public PipelinePreparationInputs inputs() { return inputs; }
        @Override public void consume() {
            if (!consumed.compareAndSet(false, true)) throw fenced();
            originalActive.run();
        }
        @Override public void requireActive() { originalActive.run(); }
    }

    private static void requireId(String pipelineId) {
        if (pipelineId == null || pipelineId.isBlank()) throw new IllegalArgumentException("Pipeline id must not be blank");
    }
    private static TapstateException fenced() { return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null); }
}
