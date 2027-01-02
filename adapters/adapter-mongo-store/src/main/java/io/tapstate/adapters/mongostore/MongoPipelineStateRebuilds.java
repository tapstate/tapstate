package io.tapstate.adapters.mongostore;

import com.mongodb.ReadConcern;
import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import io.tapstate.core.common.JsonWriter;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.Settings;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import org.bson.Document;

import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;

import static io.tapstate.adapters.mongostore.MongoPipelineRebuildFacts.annexVersion;
import static io.tapstate.adapters.mongostore.MongoPipelineRebuildFacts.checkedId;
import static io.tapstate.adapters.mongostore.MongoPipelineRebuildFacts.pendingClaim;
import static io.tapstate.adapters.mongostore.MongoPipelineRebuildFacts.pendingEpoch;
import static io.tapstate.adapters.mongostore.MongoPipelineRebuildFacts.unreadable;

/** One fixed CONFIG confirmation; no CACHE client, lease IO or initial-creation capability is used. */
final class MongoPipelineStateRebuilds implements PipelineStateRebuilds {
    private static final TransactionOptions TRANSACTION = TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private static final String COMPLETE_PHASE = "COMPLETE";
    private static final String RESULT_FIELD = "result";
    private static final String CHECKPOINT_EPOCH = "checkpointEpoch";
    private static final String INTENT_REVISION = "intentRevision";
    private static final String SHARED_RECOVERY = "sharedRecovery";
    private static final String CONNECTOR_BINDINGS = "connectorBindings";
    static final String SHARED_CDC_START = "sharedCdcStartV1";
    private final MongoClient client;
    private final MongoDatabase database;
    private final String clusterId;
    private final MongoStorageBindingStore bindings;
    private final MongoConfigurationArtifactStore artifacts;
    private final MongoPipelineIntentStore intents;
    private final MongoPipelineStatePreparations preparations;
    private final Runnable requireActive;

    MongoPipelineStateRebuilds(MongoClient client, MongoDatabase database, String clusterId, MongoStorageBindingStore bindings,
            MongoConfigurationArtifactStore artifacts, Runnable requireActive) {
        this.client = Objects.requireNonNull(client, "client"); this.database = Objects.requireNonNull(database, "database");
        this.clusterId = Objects.requireNonNull(clusterId, "clusterId"); this.bindings = Objects.requireNonNull(bindings, "bindings");
        this.artifacts = Objects.requireNonNull(artifacts, "artifacts"); this.requireActive = Objects.requireNonNull(requireActive, "requireActive");
        if (!bindings.belongsTo(client, database.getName()) || !artifacts.belongsTo(client, database.getName()))
            throw new IllegalArgumentException("rebuild stores require one original CONFIG client and database");
        intents = new MongoPipelineIntentStore(client, database, clusterId, bindings);
        preparations = new MongoPipelineStatePreparations(client, database, clusterId, bindings, artifacts, requireActive);
    }
    @Override public PipelineStateRebuilds guardedBy(Runnable additional) {
        Objects.requireNonNull(additional, "requireActive");
        return new MongoPipelineStateRebuilds(client, database, clusterId, bindings, artifacts, () -> { requireActive.run(); additional.run(); });
    }
    @Override public PipelineRebuildPreparation begin(PipelineRebuildRequest original) {
        Objects.requireNonNull(original, "original");
        String hash = confirmationHash(original), id = UUID.randomUUID().toString();
        var replay = transaction(session -> existingRegistration(session, original, hash));
        if (replay != null) return replay;
        return register(original, hash, id);
    }

    private Pending existingRegistration(ClientSession session, PipelineRebuildRequest original, String hash) {
        var filter = MongoPipelineRebuildFacts.rebuildingMappingFilter(original.originalScope().pipelineId());
        var rebuilding = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, filter)
                .projection(new Document("_id", 1)).first();
        return rebuilding == null ? null : retained(original, hash, requireOriginal(session, original));
    }

    private Pending register(PipelineRebuildRequest original, String hash, String id) {
        return transaction(session -> {
            var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
            // Claim the shared document before dependency reads can age the snapshot behind alert writes.
            var reserved = ConfigurationVersion.reserveRevision(session, versions, Long.MAX_VALUE - 2);
            Document mapping = requireOriginal(session, original);
            var state = MongoPipelineStateMappings.decode(original.originalScope().pipelineId(), mapping);
            if (state.phase() == PipelineStateMapping.Phase.REBUILDING) {
                // Another begin won after the replay check. Discard our provisional increment.
                var winner = retained(original, hash, mapping);
                session.abortTransaction();
                return winner;
            }
            if (state.phase() != PipelineStateMapping.Phase.ACTIVE) throw fenced();
            intents.requirePermitFreeIntent(session, state.pipelineId(), null);
            var previous = MongoPipelinePreparationFacts.decode(state.pipelineId(), mapping, clusterId);
            if (previous.phase() != PipelinePreparation.Phase.COMPLETE || !original.originalScope().equals(previous.scope())) throw fenced();
            requireCompletedPrior(mapping, previous);
            int version = original.intent().desired().purgeState() ? 2 : 1;
            var pending = new Pending(this, original, id, previous.preparationId(), hash, version,
                    version == 2 ? inputClosureHash(original.inputs(), original.dependencyHashes()) : null);
            long fence = mapping.getLong("noteWriteFence");
            requireWritableRegistration(session, versions, reserved, fence);
            if (SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session,
                    new Document("_id", state.pipelineId()).append("stateGeneration", state.stateGeneration()).append("phase", "ACTIVE")
                            .append("noteWriteFence", fence).append("cachePreparation", mapping.get("cachePreparation")),
                    new Document("$set", new Document("phase", "REBUILDING").append("operationId", original.operationId())
                            .append("stateRebuild", encode(pending))).append("$inc", new Document("noteWriteFence", 1L))).getMatchedCount() != 1)
                throw new IllegalStateException("Pipeline mapping changed inside one CONFIG snapshot");
            return pending;
        });
    }

    private void requireWritableRegistration(ClientSession session, MongoCollection<Document> versions,
            Document reserved, long fence) {
        if (fence >= Long.MAX_VALUE - 2) throw fenced();
        if (reserved == null) {
            ConfigurationVersion.read(session, versions); // Preserve the diagnostic for a malformed revision.
            throw fenced();
        }
        ConfigurationVersion.requireWritable(session, versions, client);
    }

    private void requireWritableCompletion(ClientSession session, MongoCollection<Document> versions,
            Document reserved, long fence) {
        if (fence >= Long.MAX_VALUE - 1) throw fenced();
        if (reserved == null) {
            ConfigurationVersion.read(session, versions);
            throw new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", ConfigurationVersion.ID, "field", "revision"), null);
        }
        ConfigurationVersion.requireWritable(session, versions, client);
    }

    @Override public java.util.Optional<PipelineRebuildPreparation> pending(String pipelineId,PipelinePreparationInputs inputs,Map<String,String> dependencyHashes) {
        Objects.requireNonNull(pipelineId,"pipelineId");Objects.requireNonNull(inputs,"inputs");var captured=Map.copyOf(dependencyHashes);
        return transaction(session -> {
            var mapping=SystemCollections.OPERATOR_GENERATIONS.on(database).find(session,new Document("_id",pipelineId)).first();
            if(mapping==null)return java.util.Optional.empty();var state=MongoPipelineStateMappings.decode(pipelineId,mapping);
            if(state.phase()!=PipelineStateMapping.Phase.REBUILDING)return java.util.Optional.empty();
            try {
                var annex=mapping.get("stateRebuild",Document.class);annexVersion(annex,false);
                var original=intents.loadInTransaction(session,pipelineId).orElseThrow(MongoPipelineStateRebuilds::fenced);
                var request=new PipelineRebuildRequest(annex.getString("operationId"),original,pendingClaim(annex),
                        pendingEpoch(annex),inputs,captured);
                var retained=retained(request,confirmationHash(request),requireOriginal(session,request));
                return java.util.Optional.of(retained);
            }catch(IllegalArgumentException|NullPointerException|ClassCastException invalid){throw unreadable();}
        });
    }

    @Override public void requirePending(PipelineRebuildPreparation original) {
        if (!(original instanceof Pending pending) || pending.owner.client != client
                || !pending.owner.database.getName().equals(database.getName()) || !pending.owner.clusterId.equals(clusterId)) throw fenced();
        pending.owner.requireActive.run();
        transaction(session -> {
            var retained = retained(pending.request, pending.hash, requireOriginal(session, pending.request));
            if (!encode(retained).equals(encode(pending))) throw fenced();
            return null;
        });
    }

    @Override public PipelinePreparation complete(PipelineRebuildReceipt receipt) {
        MongoCachePipelineRebuilds.requireVerifiedReceipt(receipt);
        if (!(receipt.preparation() instanceof Pending pending)) throw fenced();
        requireHandle(pending);
        var already = completed(pending.request);
        if (already.isPresent()) return already.orElseThrow();
        // No CACHE IO belongs in the CONFIG transaction or its retry callback.
        MongoCachePipelineRebuilds.requireCurrentReceipt(receipt);
        return transaction(session -> completeInTransaction(session, pending, receipt));
    }

    private PipelinePreparation completeInTransaction(ClientSession session, Pending pending, PipelineRebuildReceipt receipt) {
        var versions = SystemCollections.CONFIGURATION_VERSION.on(database);
        // Claim the shared ordering document before reads can age the snapshot behind concurrent alert writes.
        var reserved = ConfigurationVersion.reserveRevision(session, versions, Long.MAX_VALUE - 1);
        var replay = completedInTransaction(session, pending.request);
        if (replay.isPresent()) {
            // Another complete won after the replay check. Discard our provisional increment.
            session.abortTransaction();
            return replay.orElseThrow();
        }
        var mapping = requireOriginal(session, pending.request);
        var held = retained(pending.request, pending.hash, mapping);
        if (!encode(pending).equals(encode(held))) throw fenced();
        var target = pending.request.targetScope();
        var result = new PipelinePreparation(target.pipelineId(), target.stateGeneration(), PipelinePreparation.Phase.COMPLETE,
                target, pending.id, receipt.issuerNode());
        long writeFence = mapping.getLong("noteWriteFence");
        requireWritableCompletion(session, versions, reserved, writeFence);
        long intentRevision = intents.completeRebuild(session, pending.request.intent(), target);
        publishCompletionMapping(session, pending, receipt, mapping, result, intentRevision, writeFence);
        return result;
    }

    private void publishCompletionMapping(ClientSession session, Pending pending, PipelineRebuildReceipt receipt,
            Document mapping, PipelinePreparation result, long intentRevision, long writeFence) {
        var target = pending.request.targetScope();
        var annex = encode(pending).append(RESULT_FIELD, new Document("phase", COMPLETE_PHASE)
                .append(CHECKPOINT_EPOCH, receipt.checkpointEpoch()).append(INTENT_REVISION, intentRevision));
        var removed = new Document("cacheRecovery", "").append(SHARED_RECOVERY, "");
        var updated = new Document("stateGeneration", target.stateGeneration()).append("phase", "ACTIVE")
                .append("cachePreparation", MongoPipelinePreparationFacts.encode(result)).append("stateRebuild", annex);
        var desired = pending.request.intent().desired();
        if (pending.formatVersion == 2 && desired.targetState() == PipelineState.STOPPED
                && artifacts.getInTransaction(session, target.pipelineId()).orElseThrow(MongoPipelineStateRebuilds::fenced)
                        instanceof PipelineResource pipeline && sharedCdc(pipeline)) {
            updated.append(SHARED_CDC_START, startDigest(annex, pipeline, pending.request.inputs(), pending.request.dependencyHashes()));
        } else {
            removed.append(SHARED_CDC_START, "");
        }
        var tracking = MongoPipelineRunAttempt.attach(mapping, pending.request.intent()).runAttempt();
        if (tracking != null) {
            updated.append(MongoPipelineRunAttempt.FIELD,
                    MongoPipelineRunAttempt.mapping(tracking, target.stateGeneration(), intentRevision));
        }
        applyCompletionBindings(pending.request.intent().desired(), target, intentRevision, mapping, updated, removed);
        var sharedRecovery = mapping.containsKey(SHARED_RECOVERY)
                ? mapping.get(SHARED_RECOVERY) : new Document("$exists", false);
        var filter = new Document("_id", target.pipelineId())
                .append("stateGeneration", pending.request.originalScope().stateGeneration())
                .append("phase", "REBUILDING")
                .append("operationId", pending.request.operationId())
                .append("stateRebuild", encode(pending))
                .append(SHARED_RECOVERY, sharedRecovery)
                .append("noteWriteFence", writeFence);
        if (SystemCollections.OPERATOR_GENERATIONS.on(database).updateOne(session, filter,
                new Document("$set", updated).append("$unset", removed).append("$inc", new Document("noteWriteFence", 1L)))
                .getMatchedCount() != 1) {
            throw new IllegalStateException("original rebuild changed within one CONFIG snapshot");
        }
    }

    private static void applyCompletionBindings(io.tapstate.core.lifecycle.DesiredState desired, PipelineIntentScope target,
            long intentRevision, Document mapping, Document updated, Document removed) {
        if (!desired.purgeState()) {
            if (mapping.containsKey(CONNECTOR_BINDINGS)) throw fenced();
            return;
        }
        if (desired.targetState() == io.tapstate.core.lifecycle.PipelineState.RUNNING) {
            var binding = new io.tapstate.spi.store.ConnectorRunBindings(target, 0L, java.util.List.of(),
                    new io.tapstate.spi.store.ConnectorRunBindings.Handoff(intentRevision,
                            io.tapstate.spi.store.ConnectorRunBindings.Phase.REQUESTED, java.util.List.of(), java.util.List.of()));
            updated.append(CONNECTOR_BINDINGS, MongoPipelineStateMappings.connectorBindings(binding));
        } else {
            removed.append(CONNECTOR_BINDINGS, "");
        }
    }

    @Override public java.util.Optional<PipelinePreparation> completed(PipelineRebuildRequest original) {
        Objects.requireNonNull(original, "original");
        return transaction(session -> completedInTransaction(session, original));
    }

    @Override public boolean isUnstartedClearSuccessor(PipelineIntentSnapshot start) {
        Objects.requireNonNull(start, "start");
        var desired = start.desired();
        if (desired == null || desired.targetState() != PipelineState.RUNNING || desired.purgeState()
                || desired.reassemble() || desired.rebuiltAtStateEpoch() != null) return false;
        var scope = start.scope();
        return transaction(session -> {
            if (intents.loadInTransaction(session, scope.pipelineId()).filter(start::equals).isEmpty()) return false;
            var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database)
                    .find(session, new Document("_id", scope.pipelineId())).first();
            if (mapping == null || !mapping.containsKey("stateRebuild")) return false;
            var state = MongoPipelineStateMappings.decode(scope.pipelineId(), mapping);
            if (state.phase() != PipelineStateMapping.Phase.ACTIVE || state.stateGeneration() != scope.stateGeneration()) return false;
            var prepared = MongoPipelinePreparationFacts.decode(scope.pipelineId(), mapping, clusterId);
            requireCompletedPrior(mapping, prepared);
            var annex = mapping.get("stateRebuild", Document.class);
            if (!scope.equals(prepared.scope()) || annexVersion(annex, true) != 2
                    || annex.get("result", Document.class).getLong("intentRevision") != start.intentRevision()) return false;
            return MongoPipelineStateMappings.connectorBindings(mapping)
                    .filter(value -> value.scope().equals(scope) && value.effectiveIntentRevision() == 0)
                    .map(ConnectorRunBindings::handoff)
                    .filter(handoff -> handoff.phase() == ConnectorRunBindings.Phase.REQUESTED
                            && handoff.intentRevision() == start.intentRevision())
                    .isPresent();
        });
    }

    void requireCompletedStopPurge(PipelineIntentSnapshot purge, String operation, WorkloadClaimFence node) {
        transaction(session -> {
            var id = purge.scope().pipelineId();
            var row = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", id)).first();
            var state = MongoPipelineStateMappings.decode(id, row);
            if (state.phase() != PipelineStateMapping.Phase.ACTIVE || !operation.equals(state.operationId())
                    || state.stateGeneration() != purge.scope().stateGeneration() + 1 || !row.containsKey("stateRebuild")) throw fenced();
            var prepared = MongoPipelinePreparationFacts.decode(id, row, clusterId);
            requireCompletedPrior(row, prepared);
            var annex = row.get("stateRebuild", Document.class);
            var claim = annex.get("originalClaim", Document.class);
            if (!purge.scope().equals(MongoPipelinePreparationFacts.scope(annex.get("originalScope", Document.class)))
                    || !Long.valueOf(purge.intentRevision()).equals(annex.get("intentRevision"))
                    || !node.equals(prepared.issuerNode()) || claim == null
                    || !node.owner().nodeId().equals(claim.get("nodeId")) || !node.owner().bootId().equals(claim.get("bootId"))) throw fenced();
            return null;
        });
    }

    @Override public java.util.Optional<CompletedPipelineFull> completedFull(PipelineIntentScope target,
            PipelinePreparationInputs inputs, Map<String, String> dependencyHashes) {
        Objects.requireNonNull(target, "target"); Objects.requireNonNull(inputs, "inputs");
        var dependencies = Map.copyOf(dependencyHashes);
        return transaction(session -> completedFullInTransaction(session, target, inputs, dependencies)
                .map(value -> (CompletedPipelineFull) value));
    }

    private java.util.Optional<Completed> completedFullInTransaction(ClientSession session, PipelineIntentScope target,
            PipelinePreparationInputs inputs, Map<String, String> dependencies) {
        var business = bindings.cachePreparationForTransaction(session).orElseThrow(MongoPipelineStateRebuilds::fenced).businessScope();
        if (!clusterId.equals(target.clusterId()) || !business.equals(new CacheBusinessScope(target.clusterId(),
                target.bindingVersion(), target.cacheIncarnation()))) throw fenced();
        var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", target.pipelineId())).first();
        if (mapping == null) return java.util.Optional.empty();
        var state = MongoPipelineStateMappings.decode(target.pipelineId(), mapping);
        if(MongoPipelineSharedRecoveryFacts.read(mapping).isPresent())return java.util.Optional.empty();
        if (state.phase() != PipelineStateMapping.Phase.ACTIVE || state.stateGeneration() != target.stateGeneration()
                || !mapping.containsKey("stateRebuild")) return java.util.Optional.empty();
        var prepared = MongoPipelinePreparationFacts.decode(target.pipelineId(), mapping, clusterId);
        requireCompletedPrior(mapping, prepared);
        if (!target.equals(prepared.scope())) throw fenced();
        var annex = mapping.get("stateRebuild", Document.class);
        if (annexVersion(annex, true) == 1) return java.util.Optional.empty();
        if (inputs.sourceHashes().isEmpty() || !inputClosureHash(inputs, dependencies).equals(annex.get("inputClosureHash"))) throw fenced();
        var intent = intents.loadInTransaction(session, target.pipelineId()).orElseThrow(MongoPipelineStateRebuilds::fenced);
        if (intent.deleted() || !target.equals(intent.scope()) || !inputs.pipelineHash().equals(intent.desired().revision())) throw fenced();
        preparations.verifyInputs(session, target, inputs);
        verifyDependencies(session, target.pipelineId(), inputs, dependencies);
        return java.util.Optional.of(new Completed(this, target, prepared, annex, intent, inputs, dependencies));
    }

    /** Only this original adapter can issue a full handle; this accessor performs no CONFIG IO. */
    static PipelinePreparationInputs originalFullInputs(CompletedPipelineFull original) {
        if (!(original instanceof Completed completed)) throw fenced();
        return completed.inputs;
    }

    record FullCoordinates(PipelineIntentScope originalScope, PipelineIntentScope targetScope, String operationId,
                           String preparationId, String previousPreparationId, String confirmationHash,
                           WorkloadClaimFence originalClaim, WorkloadClaimFence issuerNode, long checkpointEpoch) {}

    /** Immutable original coordinates for CACHE comparison; this accessor performs no CONFIG IO. */
    static FullCoordinates originalFullCoordinates(CompletedPipelineFull original) {
        if (!(original instanceof Completed completed)) throw fenced();
        return coordinates(completed.prepared, completed.annex);
    }

    private static FullCoordinates coordinates(PipelinePreparation prepared, Document annex) {
        try {
            var old = MongoPipelinePreparationFacts.scope(annex.get("originalScope", Document.class));
            var raw = annex.get("originalClaim", Document.class);
            var claim = new WorkloadClaimFence(new WorkloadClaimKey(old.clusterId(), WorkloadClaimType.PIPELINE_ACTUATION, old.pipelineId()),
                    new WorkloadOwner(raw.getString("nodeId"), raw.getString("bootId")), raw.getLong("claimGeneration"),
                    raw.getLong("executionGeneration"), raw.getLong("topologyRevision"));
            return new FullCoordinates(old, prepared.scope(), annex.getString("operationId"), prepared.preparationId(),
                    annex.getString("previousPreparationId"), annex.getString("confirmationHash"), claim, prepared.issuerNode(),
                    annex.get("result", Document.class).getLong("checkpointEpoch"));
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }

    /** Call before and after CACHE work, never from its transaction callback. */
    static void requireOriginalCompletedFull(CompletedPipelineFull original) {
        if (!(original instanceof Completed completed)) throw fenced();
        completed.requireCurrent();
    }

    /** Uses original CONFIG ports outside CACHE work; a source/chain DTO alone grants no publication. */
    static CapturePreparation originalFullCapture(CompletedPipelineFull original, String sourceId, String chain) {
        if (!(original instanceof Completed completed)) throw fenced();
        completed.requireCurrent();
        String expectedHash = completed.inputs.sourceHashes().get(sourceId);
        if (expectedHash == null) throw fenced();
        var owner = completed.owner;
        var pipeline = owner.artifacts.get(completed.targetScope.pipelineId()).filter(io.tapstate.core.model.PipelineResource.class::isInstance)
                .map(io.tapstate.core.model.PipelineResource.class::cast).orElseThrow(MongoPipelineStateRebuilds::fenced);
        if (!pipeline.sourceBindings().contains(sourceId)) throw fenced();
        var ref = pipeline.sourceReference(sourceId);
        var source = owner.artifacts.get(ref.id()).filter(io.tapstate.core.model.SourceResource.class::isInstance)
                .map(io.tapstate.core.model.SourceResource.class::cast).orElseThrow(MongoPipelineStateRebuilds::fenced);
        if (!expectedHash.equals(CanonicalHash.of(source))
                || pipeline.settings() != null && pipeline.settings().readMode() == io.tapstate.core.model.ReadMode.SNAPSHOT_ONLY
                || !(ref instanceof io.tapstate.core.model.SourceRef.Spec spec && spec.srs())) throw fenced();
        String current = io.tapstate.core.model.PipelineSourceConfig.chain(ref, source);
        String legacy = io.tapstate.core.model.PipelineSourceConfig.directCoordinate(ref, source);
        var target = completed.targetScope;
        var captures = new MongoCaptureStatePreparations(owner.client, owner.database, owner.clusterId, owner.bindings, owner.artifacts, owner.requireActive);
        var scope = new CacheBusinessScope(target.clusterId(), target.bindingVersion(), target.cacheIncarnation());
        var prepared = matchingFullCapture(captures, scope, current, chain)
                .or(() -> matchingFullCapture(captures, scope, legacy, chain))
                .or(() -> matchingFullCapture(captures, scope, io.tapstate.core.model.PipelineSourceConfig.authoredChain(ref, source), chain))
                .orElseThrow(MongoPipelineStateRebuilds::fenced);
        captures.inspectSharedHistory(prepared, sourceId, expectedHash, pipeline.id(), CanonicalHash.of(pipeline));
        completed.requireCurrent();
        return prepared;
    }

    private static java.util.Optional<CapturePreparation> matchingFullCapture(
            MongoCaptureStatePreparations captures, CacheBusinessScope scope, String canonical, String physical) {
        return captures.read(scope, io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(canonical))
                .filter(value -> value.canonicalChainId().equals(canonical) && value.chainId().equals(physical));
    }

    private void requireCompleted(Completed original) {
        transaction(session -> {
            var current = completedFullInTransaction(session, original.targetScope, original.inputs, original.dependencies)
                    .orElseThrow(MongoPipelineStateRebuilds::fenced);
            if (!current.annex.equals(original.annex) || !current.intent.equals(original.intent)
                    || !current.prepared.equals(original.prepared)) throw fenced();
            return null;
        });
    }

    private record Completed(MongoPipelineStateRebuilds owner, PipelineIntentScope targetScope, PipelinePreparation prepared,
                             Document annex, PipelineIntentSnapshot intent, PipelinePreparationInputs inputs,
                             Map<String, String> dependencies) implements CompletedPipelineFull {
        @Override public String operationId() { return annex.getString("operationId"); }
        @Override public String preparationId() { return prepared.preparationId(); }
        @Override public String confirmationHash() { return annex.getString("confirmationHash"); }
        @Override public Map<String, String> sourceHashes() { return inputs.sourceHashes(); }
        @Override public void requireCurrent() { owner.requireCompleted(this); }
    }

    private java.util.Optional<PipelinePreparation> completedInTransaction(ClientSession session, PipelineRebuildRequest original) {
        var business = bindings.cachePreparationForTransaction(session).orElseThrow(MongoPipelineStateRebuilds::fenced).businessScope();
        var scope = original.originalScope();
        if (!business.equals(new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation())) || !clusterId.equals(scope.clusterId())) throw fenced();
        var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", scope.pipelineId())).first();
        var state = MongoPipelineStateMappings.decode(scope.pipelineId(), mapping);
        if (state.phase() != PipelineStateMapping.Phase.ACTIVE || state.stateGeneration() != original.targetScope().stateGeneration()
                || !original.operationId().equals(state.operationId())) return java.util.Optional.empty();
        var prepared = MongoPipelinePreparationFacts.decode(scope.pipelineId(), mapping, clusterId);
        if (!mapping.containsKey("stateRebuild")) throw unreadable();
        requireCompletedPrior(mapping, prepared);
        var annex = mapping.get("stateRebuild", Document.class);
        int version = annexVersion(annex, true);
        var pending = new Pending(this, original, checkedId(annex.getString("preparationId")), checkedId(annex.getString("previousPreparationId")),
                confirmationHash(original), version, version == 2 ? inputClosureHash(original.inputs(), original.dependencyHashes()) : null);
        var result = new Document("phase", "COMPLETE").append("checkpointEpoch", original.originalStateEpoch() + 1).append("intentRevision", original.intent().intentRevision() + 1);
        if (!encode(pending).append("result", result).equals(annex)) throw fenced();
        return java.util.Optional.of(prepared);
    }

    private void requireHandle(Pending pending) {
        if (pending.owner.client != client || !pending.owner.database.getName().equals(database.getName()) || !pending.owner.clusterId.equals(clusterId)) throw fenced();
        pending.owner.requireActive.run();
    }

    static void requireCompletedPrior(Document mapping, PipelinePreparation prepared) {
        if (!mapping.containsKey("stateRebuild")) return;
        try {
            var annex = mapping.get("stateRebuild", Document.class); annexVersion(annex, true);
            if (!prepared.preparationId().equals(checkedId(annex.getString("preparationId")))
                    || !prepared.scope().equals(MongoPipelinePreparationFacts.scope(annex.get("targetScope", Document.class)))
                    || !mapping.getString("operationId").equals(annex.getString("operationId"))
                    || !(annex.get("confirmationHash") instanceof String hash) || !hash.matches("[0-9a-f]{64}")
                    || !(annex.get("intentRevision") instanceof Long revision) || revision < 1 || revision >= Long.MAX_VALUE - 1
                    || !(annex.get("originalStateEpoch") instanceof Long epoch) || epoch < 0 || epoch >= Long.MAX_VALUE - 1) throw unreadable();
            checkedId(annex.getString("previousPreparationId"));
            var old = MongoPipelinePreparationFacts.scope(annex.get("originalScope", Document.class)); var target = prepared.scope();
            if (!new CacheBusinessScope(old.clusterId(), old.bindingVersion(), old.cacheIncarnation()).equals(new CacheBusinessScope(target.clusterId(), target.bindingVersion(), target.cacheIncarnation()))
                    || !old.pipelineId().equals(target.pipelineId()) || old.stateGeneration() + 1 != target.stateGeneration()) throw unreadable();
            var prior = annex.get("originalClaim", Document.class);
            if (prior == null || !prior.keySet().equals(Set.of("clusterId", "pipelineId", "nodeId", "bootId", "claimGeneration", "executionGeneration", "topologyRevision"))
                    || !old.clusterId().equals(prior.get("clusterId")) || !old.pipelineId().equals(prior.get("pipelineId"))
                    || !(prior.get("claimGeneration") instanceof Long claim) || claim < 1
                    || !(prior.get("executionGeneration") instanceof Long execution) || execution < 0
                    || !(prior.get("topologyRevision") instanceof Long topology) || topology < 0) throw unreadable();
            new WorkloadOwner(prior.getString("nodeId"), prior.getString("bootId"));
            var result = new Document("phase", "COMPLETE").append("checkpointEpoch", epoch + 1).append("intentRevision", revision + 1);
            if (!result.equals(annex.get("result")) || prepared.phase() != PipelinePreparation.Phase.COMPLETE) throw unreadable();
        } catch (IllegalArgumentException | NullPointerException | ClassCastException invalid) { throw unreadable(); }
    }

    /** Later CACHE transitions call back through this original adapter, never an arbitrary port implementation. */
    static void requireOriginalPending(PipelineRebuildPreparation original) {
        if (!(original instanceof Pending pending)) throw fenced();
        pending.owner.requirePending(pending);
    }

    static void requireOriginalActive(PipelineRebuildPreparation original) {
        if (!(original instanceof Pending pending)) throw fenced();
        pending.owner.requireActive.run();
    }

    private Document requireOriginal(ClientSession session, PipelineRebuildRequest original) {
        var scope = original.originalScope();
        var preparation = bindings.cachePreparationForTransaction(session).orElseThrow(MongoPipelineStateRebuilds::fenced);
        var business = preparation.businessScope();
        if (!clusterId.equals(scope.clusterId()) || !business.clusterId().equals(scope.clusterId())
                || business.bindingVersion() != scope.bindingVersion() || !business.cacheIncarnation().equals(scope.cacheIncarnation())) throw fenced();
        var current = intents.loadInTransaction(session, scope.pipelineId()).orElseThrow(MongoPipelineStateRebuilds::fenced);
        if (!original.intent().equals(current) || !original.intent().desired().revision().equals(original.inputs().pipelineHash())) throw fenced();
        if (original.intent().intentRevision() >= Long.MAX_VALUE - 1 || original.originalClaim().claimGeneration() >= Long.MAX_VALUE - 1
                || original.originalClaim().executionGeneration() >= Long.MAX_VALUE - 1
                || original.originalClaim().topologyRevision() >= Long.MAX_VALUE - 1) throw fenced();
        preparations.verifyInputs(session, original.targetScope(), original.inputs());
        verifyDependencies(session, original);
        var mapping = SystemCollections.OPERATOR_GENERATIONS.on(database).find(session, new Document("_id", scope.pipelineId())).first();
        var state = MongoPipelineStateMappings.decode(scope.pipelineId(), mapping);
        if (state.stateGeneration() != scope.stateGeneration()) throw fenced();
        if(MongoPipelineSharedRecoveryFacts.read(mapping).isPresent() && !original.intent().desired().purgeState())
            throw MongoPipelineSharedRecoveryFacts.required(scope.pipelineId());
        MongoPipelineSharedRecoveryFacts.requireReady(session,database,mapping,scope);
        return mapping;
    }
    private void verifyDependencies(ClientSession session, PipelineRebuildRequest original) {
        verifyDependencies(session, original.originalScope().pipelineId(), original.inputs(), original.dependencyHashes());
    }
    private void verifyDependencies(ClientSession session, String pipelineId, PipelinePreparationInputs inputs, Map<String, String> dependencies) {
        var root = artifacts.getInTransaction(session, pipelineId).orElseThrow(MongoPipelineStateRebuilds::fenced);
        if (!(root instanceof PipelineResource pipeline)
                || !dependencyHashes(session, pipeline, inputs, dependencies.keySet()).equals(dependencies)) throw fenced();
    }

    private Map<String, String> dependencyHashes(ClientSession session, PipelineResource pipeline,
            PipelinePreparationInputs inputs, Set<String> explicitDependencies) {
        var captureArtifacts = inputs.sourceArtifactHashes(pipeline);
        var known = new java.util.HashMap<String, io.tapstate.core.model.Resource>(); known.put(pipeline.id(), pipeline);
        var queue = new java.util.ArrayDeque<io.tapstate.core.model.Resource>(); queue.add(pipeline);
        var visited = new java.util.HashSet<String>(); var dependencies = new java.util.HashMap<String,String>();
        while (!queue.isEmpty()) {
            var resource = queue.remove(); if (!visited.add(resource.id())) continue;
            for (var edge : io.tapstate.core.dsl.ReferenceGraph.declaredReferences(resource)) {
                var target = known.get(edge.id());
                if (target == null) {
                    target = artifacts.getInTransaction(session, edge.id()).orElseThrow(MongoPipelineStateRebuilds::fenced);
                    known.put(target.id(), target); queue.add(target);
                }
                if (!edge.kind().equals(target.kind())) throw fenced();
                String actual = CanonicalHash.of(target);
                String capture = captureArtifacts.get(edge.id());
                if (capture != null && !actual.equals(capture)) throw fenced();
                if (capture == null || explicitDependencies.contains(edge.id())) dependencies.put(edge.id(), actual);
            }
        }
        return Map.copyOf(dependencies);
    }

    private static boolean sharedCdc(PipelineResource pipeline) {
        return pipeline.settings() != null && pipeline.settings().readMode() == ReadMode.CDC_ONLY
                && pipeline.sources().stream().anyMatch(ref -> ref instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs()));
    }

    // The original full closure still authenticates the CACHE inputs. This projection is only for comparing start edits.
    private static String startDigest(Document annex, PipelineResource pipeline, PipelinePreparationInputs inputs,
            Map<String, String> dependencies) {
        var settings = pipeline.settings();
        var refs = pipeline.sources().stream().map(ref -> ref instanceof SourceRef.Spec spec && Boolean.TRUE.equals(spec.srs())
                ? SourceRef.of(ref.id(), true, ref.nodeConfig(), ref.alias(), null) : ref).toList();
        boolean directInherits = refs.stream().anyMatch(ref -> ref instanceof SourceRef.Spec spec
                && Boolean.FALSE.equals(spec.srs()) && ref.startFrom() == null);
        var projected = new PipelineResource(pipeline.id(), pipeline.metadata(), refs, pipeline.transforms(),
                pipeline.view(), pipeline.serve(), directInherits ? settings : new Settings(settings.errorPolicy(),
                        settings.batchSize(), settings.parallelism(), settings.schedule(), settings.readMode(), null),
                pipeline.experimental());
        var fixed = new PipelinePreparationInputs(CanonicalHash.of(projected), inputs.sourceHashes(),
                inputs.selectedTables(), inputs.directChannels());
        return CanonicalHash.ofText(JsonWriter.write(new Document(SHARED_CDC_START, annex)
                .append("inputs", inputClosureHash(fixed, dependencies))));
    }

    record ClearedStart(FullCoordinates coordinates, String originalClosure, Map<String, String> dependencies) {
        boolean matches(PipelinePreparationInputs retained) {
            return originalClosure.equals(inputClosureHash(retained, dependencies));
        }
    }

    static final class StartProofMismatch extends TapstateException {
        StartProofMismatch(PipelineIntentScope scope) {
            super(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN, Map.of("pipeline", scope.pipelineId()), null);
        }
    }

    ClearedStart verifyClearedStart(ClientSession session, Document mapping, CapturePreparationRequest request,
            PipelineResource pipeline, String captureId, boolean retainedInputsMatch) {
        var scope = request.pipeline();
        if (!mapping.containsKey("stateRebuild") || !sharedCdc(pipeline)) return null;
        if (mapping.containsKey("cacheRecovery") || mapping.containsKey(SHARED_RECOVERY))
            return requireRetainedInputs(scope, retainedInputsMatch);
        var prepared = MongoPipelinePreparationFacts.decode(scope.pipelineId(), mapping, clusterId);
        requireCompletedPrior(mapping, prepared);
        var annex = mapping.get("stateRebuild", Document.class);
        if (!scope.equals(prepared.scope()) || annexVersion(annex, true) != 2)
            return requireRetainedInputs(scope, retainedInputsMatch);
        var bindings = MongoPipelineStateMappings.connectorBindings(mapping).orElse(null);
        var inputs = request.inputs();
        var dependencies = dependencyHashes(session, pipeline, inputs, Set.of());
        String closure = annex.getString("inputClosureHash");
        if (closure.equals(inputClosureHash(inputs, dependencies))) return null;
        // A cleared reader can already have a seeded sink binding before its first capture.
        if (bindings == null || !scope.equals(bindings.scope()) || bindings.handoff() == null
                || bindings.find(request.sourceId(), io.tapstate.core.model.PipelineNode.Purpose.CAPTURE).isPresent())
            return requireRetainedInputs(scope, retainedInputsMatch);
        var start = bindings.handoff();
        if (start.phase() != ConnectorRunBindings.Phase.PREPARED
                || start.intentRevision() != annex.get(RESULT_FIELD, Document.class).getLong(INTENT_REVISION) + 1)
            return requireRetainedInputs(scope, retainedInputsMatch);
        var intent = intents.loadInTransaction(session, scope.pipelineId()).orElseThrow(MongoPipelineStateRebuilds::fenced);
        if (!scope.equals(intent.scope()) || intent.intentRevision() != start.intentRevision() || intent.deleted()
                || intent.desired().targetState() != PipelineState.RUNNING || intent.desired().purgeState()
                || !inputs.pipelineHash().equals(intent.desired().revision())
                || start.candidates().stream().noneMatch(candidate -> request.sourceId().equals(candidate.nodeId())
                        && captureId.equals(candidate.captureId()))) throw fenced();
        var original = coordinates(prepared, annex);
        if (request.originalPipeline().executionGeneration() != original.originalClaim().executionGeneration() + 1)
            throw MongoPipelineSourcePreparations.identityUnproven(scope);
        // The clearing digest cannot prove the artifact hash of a versioned shared chain.
        if (request.sharedArtifact() != null
                || !startDigest(annex, pipeline, inputs, dependencies).equals(mapping.get(SHARED_CDC_START)))
            return requireRetainedInputs(scope, retainedInputsMatch);
        return new ClearedStart(original, closure, dependencies);
    }

    // Without a start override, prove exact CACHE inputs before CONFIG reserves the chain.
    // A dependency-only edit can change the closure while leaving those inputs intact.
    private static ClearedStart requireRetainedInputs(PipelineIntentScope scope, boolean retainedInputsMatch) {
        if (!retainedInputsMatch) throw new StartProofMismatch(scope);
        return null;
    }

    private Pending retained(PipelineRebuildRequest original, String hash, Document mapping) {
        var state = MongoPipelineStateMappings.decode(original.originalScope().pipelineId(), mapping);
        if (state.phase() != PipelineStateMapping.Phase.REBUILDING || !original.operationId().equals(state.operationId())) throw fenced();
        try {
            if (!(mapping.get("stateRebuild") instanceof Document annex)) throw unreadable();
            int version = annexVersion(annex, false);
            if (!(annex.get("intentRevision") instanceof Long) || !(annex.get("originalStateEpoch") instanceof Long)) throw unreadable();
            var pending = new Pending(this, original, checkedId(annex.getString("preparationId")), checkedId(annex.getString("previousPreparationId")),
                    hash, version, version == 2 ? inputClosureHash(original.inputs(), original.dependencyHashes()) : null);
            if (!encode(pending).equals(annex)) throw fenced();
            var old = MongoPipelinePreparationFacts.decode(state.pipelineId(), mapping, clusterId);
            if (old.phase() != PipelinePreparation.Phase.COMPLETE || !old.scope().equals(original.originalScope())
                    || !old.preparationId().equals(pending.previous)) throw unreadable();
            return pending;
        } catch (NullPointerException | IllegalArgumentException | ClassCastException invalid) { throw unreadable(); }
    }
    private static Document encode(Pending value) {
        var request = value.request;
        var encoded = new Document("formatVersion", value.formatVersion).append("operationId", request.operationId())
                .append("originalScope", MongoPipelinePreparationFacts.scope(request.originalScope()))
                .append("targetScope", MongoPipelinePreparationFacts.scope(request.targetScope())).append("preparationId", value.id)
                .append("previousPreparationId", value.previous).append("intentRevision", request.intent().intentRevision())
                .append("originalClaim", claim(request.originalClaim())).append("originalStateEpoch", request.originalStateEpoch())
                .append("confirmationHash", value.hash);
        if (value.formatVersion == 2) encoded.append("inputClosureHash", value.inputClosureHash);
        return encoded;
    }
    private static String inputClosureHash(PipelinePreparationInputs inputs, Map<String, String> dependencies) {
        return CanonicalHash.ofText(JsonWriter.write(new Document("targetInputs", MongoPipelineSourcePreparations.encode(inputs))
                .append("dependencyHashes", new java.util.TreeMap<>(dependencies))));
    }
    private static Document claim(WorkloadClaimFence claim) {
        return new Document("clusterId", claim.key().clusterId()).append("pipelineId", claim.key().resourceId())
                .append("nodeId", claim.owner().nodeId()).append("bootId", claim.owner().bootId())
                .append("claimGeneration", claim.claimGeneration()).append("executionGeneration", claim.executionGeneration())
                .append("topologyRevision", claim.topologyRevision());
    }
    private static String confirmationHash(PipelineRebuildRequest request) {
        var desired = request.intent().desired();
        return CanonicalHash.ofText(JsonWriter.write(new Document("operationId", request.operationId())
                .append("scope", MongoPipelinePreparationFacts.scope(request.originalScope())).append("intentRevision", request.intent().intentRevision())
                .append("desired", new Document("targetState", desired.targetState().name()).append("revision", desired.revision())
                        .append("purgeState", desired.purgeState()).append("assemblyRevision", desired.assemblyRevision())
                        .append("reassemble", desired.reassemble()).append("rebuiltAtStateEpoch", desired.rebuiltAtStateEpoch()))
                .append("originalClaim", claim(request.originalClaim())).append("originalStateEpoch", request.originalStateEpoch())
                .append("dependencyHashes", new java.util.TreeMap<>(request.dependencyHashes()))
                .append("targetInputs", MongoPipelineSourcePreparations.encode(request.inputs()))));
    }
    private record Pending(MongoPipelineStateRebuilds owner, PipelineRebuildRequest request, String id, String previous, String hash,
                           int formatVersion, String inputClosureHash)
            implements PipelineRebuildPreparation {
        @Override public String preparationId() { return id; }
        @Override public String previousPreparationId() { return previous; }
        @Override public String confirmationHash() { return hash; }
    }
    private <T> T transaction(Function<ClientSession, T> action) {
        return StoreIo.call(() -> {
            requireActive.run();
            try (var session = client.startSession()) {
                return session.withTransaction(() -> { requireActive.run(); T result = action.apply(session); requireActive.run(); return result; }, TRANSACTION);
            }
        });
    }
    private static TapstateException fenced() { return new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null); }
}
