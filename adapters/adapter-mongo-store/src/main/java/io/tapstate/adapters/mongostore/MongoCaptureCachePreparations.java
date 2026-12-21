package io.tapstate.adapters.mongostore;

import com.mongodb.*;
import com.mongodb.client.*;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.util.*;
import java.util.function.Function;
import org.bson.Document;
import io.tapstate.adapters.mongostore.MongoCaptureCancellation.Pending;
import static io.tapstate.adapters.mongostore.MongoCapturePreparationFacts.fenced;

/** First canonical CAPTURE history and its optional SRS birth commit together under the original CACHE authority. */
final class MongoCaptureCachePreparations implements CaptureCachePreparations,SharedSrsCacheRecoveries {
    private static final TransactionOptions TRANSACTION=TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT).writeConcern(WriteConcern.MAJORITY.withJournal(true)).build();
    private final MongoClient client;private final MongoDatabase database;private final CacheBusinessScope scope;private final String targetFingerprint;private final Runnable active;private final Duration retention;
    MongoCaptureCachePreparations(MongoClient client,MongoDatabase database,CacheBusinessScope scope,String targetFingerprint,Runnable active,Duration retention){this.client=Objects.requireNonNull(client,"client");this.database=Objects.requireNonNull(database,"database");this.scope=Objects.requireNonNull(scope,"scope");this.targetFingerprint=Objects.requireNonNull(targetFingerprint,"targetFingerprint");this.active=Objects.requireNonNull(active,"active");this.retention=retention;}
    @Override public SharedSrsRecoveryReceipt replace(SharedSrsRecoveryPreparation original,WorkloadClaimFence currentNode) {
        var admitted=MongoStorageRecoveryCommands.requireSharedOriginal(original,targetFingerprint);requireScope(admitted.replacement());
        requireSharedNode(currentNode);
        var result=recoveryTransaction(session -> {
            var structure=new MongoCacheMetadataStructure(database,retention);structure.verifySrs();
            new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            var consumers=new MongoSrsConsumerStore(client,database,scope,active,structure::verifySrs);
            var roots=SystemCollections.SRS_CHAINS.on(database);
            var previous=admitted.plan().manifest().sharedSrs().previous();
            var root=roots.find(session,new Document("_id",previous.chainId())).first();
            if(root==null)throw history(previous);
            var isolation=MongoSrsRecoveryControls.read(root);
            if(isolation.filter(control -> control.phase()==MongoSrsRecoveryControls.Phase.RETIRED).isPresent()) {
                verifyApplied(session,admitted,consumers);return new SharedReceipt(this,admitted,SharedSrsRecoveryReceipt.Outcome.RETIRED);
            }
            var observed=isolation.isEmpty()?consumers.sharedRecoveryView(session,previous)
                    :consumers.cancelledSharedRecoveryView(session,previous,admitted.plan().operationId(),isolation.orElseThrow().planHash(),admitted.replacement().chainId());
            if(!observed.snapshot().equals(admitted.plan().manifest().sharedSrs()))throw history(previous);
            requireEmptySharedNamespace(session,admitted.replacement());
            new MongoCacheBusinessIdentity(database,scope).admitMetadataWrite(session);
            Date now=MongoCachePipelinePreparations.proveNode(session,database,scope,currentNode);
            for(var row:observed.claims())requireEnded(session,row,now);
            var claims=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
            var originalCapture=observed.claims().getFirst();var before=observed.snapshot().captureFence();
            if(before.claimGeneration()>=Long.MAX_VALUE-2)throw history(previous);
            var next=new WorkloadClaimFence(before.key(),currentNode.owner(),before.claimGeneration()+1,before.executionGeneration(),
                    Math.max(before.topologyRevision(),currentNode.topologyRevision()));
            var replacement=new Document(originalCapture).append("ownerNodeId",next.owner().nodeId()).append("ownerBootId",next.owner().bootId())
                    .append("claimGeneration",next.claimGeneration()).append("topologyRevision",next.topologyRevision()).append("leaseUntil",new Date(0))
                    .append("capturePreparation",MongoCapturePreparationFacts.row(admitted.replacement()))
                    .append("fencedChainWrites",originalCapture.getLong("fencedChainWrites")+1);
            if(claims.replaceOne(session,originalCapture,replacement).getMatchedCount()!=1)throw history(previous);
            if (MongoWorkloadClaimStore.nodeBacked(originalCapture))
                MongoSrsAppendFences.revoke(session, database, previous.chainId(), before);
            var claimWriter = new MongoWorkloadClaimStore(claims).inStrictSession(session);
            for(int i=1;i<observed.claims().size();i++) {
                var row=observed.claims().get(i);
                if(!(row.get("fencedConsumerWrites") instanceof Long writes) || writes<1 || writes>=Long.MAX_VALUE-1)throw history(previous);
                if (!claimWriter.revokeSharedConsumerLease(row)) throw history(previous);
                var key=claimWriter.decodeStored(row).key();
                MongoLocalNestWrites.revoke(session, database, MongoCacheWorkloadClaimStore.preparedScope(row, key, scope));
            }
            consumers.retireSharedRecovery(session,observed,admitted.plan(),admitted.replacement().chainId());
            roots.insertOne(session,MongoSrsChainStore.initialRow(scope,admitted.replacement().chainId(),observed.root().getString("retention"),next));
            verifyApplied(session,admitted,consumers);
            return new SharedReceipt(this,admitted,SharedSrsRecoveryReceipt.Outcome.RETIRED);
        });
        admitted.requireCurrent().run();return result;
    }
    @Override public Optional<SharedSrsRecoveryReceipt> applied(SharedSrsRecoveryPreparation original) {
        var admitted=MongoStorageRecoveryCommands.requireSharedOriginal(original,targetFingerprint);requireScope(admitted.replacement());
        var result=recoveryTransaction(session -> {
            var structure=new MongoCacheMetadataStructure(database,retention);structure.verifySrs();
            new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            var consumers=new MongoSrsConsumerStore(client,database,scope,active,structure::verifySrs);
            var previous=admitted.plan().manifest().sharedSrs().previous();
            var root=SystemCollections.SRS_CHAINS.on(database).find(session,new Document("_id",previous.chainId())).first();
            if(root==null)throw history(previous);
            var control=MongoSrsRecoveryControls.read(root);
            if(control.filter(value -> value.phase()==MongoSrsRecoveryControls.Phase.RETIRED).isPresent()) {
                verifyApplied(session,admitted,consumers);
                return Optional.<SharedSrsRecoveryReceipt>of(new SharedReceipt(this,admitted,SharedSrsRecoveryReceipt.Outcome.RETIRED));
            }
            if(control.isEmpty())consumers.sharedRecoveryView(session,previous);
            else consumers.cancelledSharedRecoveryView(session,previous,admitted.plan().operationId(),control.orElseThrow().planHash(),admitted.replacement().chainId());
            requireEmptySharedNamespace(session,admitted.replacement());return Optional.<SharedSrsRecoveryReceipt>empty();
        });
        admitted.requireCurrent().run();return result;
    }
    @Override public SharedSrsRecoveryReceipt cancel(SharedSrsRecoveryPreparation original,WorkloadClaimFence currentNode) {
        var admitted=MongoStorageRecoveryCommands.requireSharedCancellationAuthority(original,targetFingerprint);requireScope(admitted.replacement());requireSharedNode(currentNode);
        // Fix the CACHE attempt before CONFIG admission; a delayed old admission cannot undo a later cancellation.
        var boundary=recoveryTransaction(session -> {
            var structure=new MongoCacheMetadataStructure(database,retention);structure.verifySrs();
            new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            var previous=admitted.plan().manifest().sharedSrs().previous();
            var root=SystemCollections.SRS_CHAINS.on(database).find(session,new Document("_id",previous.chainId())).first();
            if(root==null)throw history(previous);
            MongoSrsChainStore.controlState(root,scope,new MongoSrsModelContexts(database,scope));
            return new Document(root);
        });
        admitted.requireCurrent().run();
        var result=recoveryTransaction(session -> {
            var structure=new MongoCacheMetadataStructure(database,retention);structure.verifySrs();
            new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            var consumers=new MongoSrsConsumerStore(client,database,scope,active,structure::verifySrs);
            var previous=admitted.plan().manifest().sharedSrs().previous();
            var root=SystemCollections.SRS_CHAINS.on(database).find(session,new Document("_id",previous.chainId())).first();
            if(root==null)throw history(previous);
            var control=MongoSrsRecoveryControls.read(root);
            if(control.isPresent()) {
                if(control.orElseThrow().phase()==MongoSrsRecoveryControls.Phase.RETIRED) {
                    if(!(admitted instanceof MongoStorageRecoveryCommands.SharedOriginal running))throw history(previous);
                    verifyApplied(session,running,consumers);return new SharedReceipt(this,running,SharedSrsRecoveryReceipt.Outcome.RETIRED);
                }
                var observed=consumers.cancelledSharedRecoveryView(session,previous,admitted.plan().operationId(),control.orElseThrow().planHash(),admitted.replacement().chainId());
                requireEmptySharedNamespace(session,admitted.replacement());
                if(control.orElseThrow().planHash().equals(admitted.cancellationPlanHash()))
                    return new SharedReceipt(this,admitted,SharedSrsRecoveryReceipt.Outcome.CANCELLED);
                if(!(admitted instanceof MongoStorageRecoveryCommands.SharedOriginal) || !root.equals(boundary))throw history(previous);
                new MongoCacheBusinessIdentity(database,scope).admitMetadataWrite(session);
                MongoCachePipelinePreparations.proveNode(session,database,scope,currentNode);
                consumers.cancelSharedRecovery(session,observed,admitted.plan(),admitted.replacement().chainId());
                verifyCancelled(session,admitted,consumers);return new SharedReceipt(this,admitted,SharedSrsRecoveryReceipt.Outcome.CANCELLED);
            }
            if(!(admitted instanceof MongoStorageRecoveryCommands.SharedOriginal) || !root.equals(boundary))throw history(previous);
            // Cancel the current typed controls, even when they no longer match the old preview.
            var current=consumers.sharedRecoveryView(session,previous);
            requireEmptySharedNamespace(session,admitted.replacement());
            new MongoCacheBusinessIdentity(database,scope).admitMetadataWrite(session);
            MongoCachePipelinePreparations.proveNode(session,database,scope,currentNode);
            consumers.cancelSharedRecovery(session,current,admitted.plan(),admitted.replacement().chainId());
            verifyCancelled(session,admitted,consumers);
            return new SharedReceipt(this,admitted,SharedSrsRecoveryReceipt.Outcome.CANCELLED);
        });
        admitted.requireCurrent().run();return result;
    }

    private void requireSharedNode(WorkloadClaimFence node) {
        if(node==null || node.key().type()!=WorkloadClaimType.NODE_SESSION || !scope.clusterId().equals(node.key().clusterId())
                || !node.key().resourceId().equals(node.owner().nodeId()))throw MongoCapturePreparationFacts.fenced();
    }
    private void requireEmptySharedNamespace(ClientSession session,CapturePreparation replacement) {
        if(SystemCollections.SRS_CHAINS.on(database).find(session,new Document("_id",replacement.chainId())).first()!=null)throw history(replacement);
        requireEmptySharedPayloads(session,replacement);
    }
    private void requireEmptySharedPayloads(ClientSession session,CapturePreparation replacement) {
        for(var table:List.of(SystemCollections.SRS_MODELS,SystemCollections.SRS_MODEL_CONTEXTS,SystemCollections.SRS_CONSUMERS,SystemCollections.CACHE_SRS_CONSUMER_OFFSETS))
            if(table.on(database).find(session,new Document("_id.chain",replacement.chainId())).projection(new Document("_id",1)).first()!=null)throw history(replacement);
        MongoSrsLogStore.requireEmptyPhysicalNamespace(session,database,replacement.chainId());
    }
    private void requireEnded(ClientSession session, Document row, Date now) {
        if (MongoWorkloadClaimStore.nodeBacked(row) && new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                .inStrictSession(session).nodeLease(row).isPresent()) throw MongoCapturePreparationFacts.fenced();
        if(!(row.get("leaseUntil") instanceof Date lease) || lease.after(now))throw MongoCapturePreparationFacts.fenced();
    }
    private void verifyApplied(ClientSession session,MongoStorageRecoveryCommands.SharedOriginal original,MongoSrsConsumerStore consumers) {
        var plan=original.plan();var before=plan.manifest().sharedSrs();var replacement=original.replacement();
        var retired=consumers.requireRetiredSharedRecovery(session,plan,replacement.chainId());
        var claims=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database);
        var reader=new MongoWorkloadClaimStore(claims).inStrictSession(session);
        var row=claims.find(session,new Document("_id",MongoWorkloadClaimStore.id(before.captureFence().key()))).first();
        if(row==null || !replacement.equals(requirePreparation(row,before.captureFence().key(),scope))
                || !(row.get("fencedChainWrites") instanceof Long writes) || writes<2 || writes==Long.MAX_VALUE)throw history(replacement);
        var current=WorkloadClaimFence.from(reader.decodeStored(row));
        var fresh=SystemCollections.SRS_CHAINS.on(database).find(session,new Document("_id",replacement.chainId())).first();
        if(fresh==null)throw history(replacement);
        MongoSrsChainStore.decode(fresh,scope,new MongoSrsModelContexts(database,scope));
        var birth=WorkloadClaimDocuments.readCapture(fresh.get("captureFence",Document.class));
        if(!birth.key().equals(before.captureFence().key()) || birth.claimGeneration()!=before.captureFence().claimGeneration()+1
                || birth.executionGeneration()!=before.captureFence().executionGeneration() || birth.topologyRevision()<before.captureFence().topologyRevision()
                || !MongoPositionFences.retained(birth,current)
                || !MongoSrsChainStore.initialRow(scope,replacement.chainId(),retired.getString("retention"),birth).equals(fresh))throw history(replacement);
        requireEmptySharedPayloads(session,replacement);
        if(current.claimGeneration()==birth.claimGeneration() && (!birth.equals(current) || row.getDate("leaseUntil").getTime()!=0))throw history(replacement);
        for(var pipeline:before.pipelines().values()) {
            var held=claims.find(session,new Document("_id",MongoWorkloadClaimStore.id(pipeline.claim().key()))).first();
            if(held==null || !pipeline.scope().equals(MongoCacheWorkloadClaimStore.preparedScope(held,pipeline.claim().key(),scope)))throw history(replacement);
            var fence=WorkloadClaimFence.from(reader.decodeStored(held));
            if(!MongoPositionFences.retained(pipeline.claim(),fence) || !(held.get("fencedConsumerWrites") instanceof Long consumerWrites)
                    || consumerWrites<2 || consumerWrites==Long.MAX_VALUE)throw history(replacement);
            if(fence.claimGeneration()==pipeline.claim().claimGeneration() && (!fence.equals(pipeline.claim()) || held.getDate("leaseUntil").getTime()!=0))throw history(replacement);
        }
    }
    private void requireSharedReceipt(SharedReceipt receipt) {
        receipt.original.requireCurrent().run();
        recoveryTransaction(session -> {
            var structure=new MongoCacheMetadataStructure(database,retention);structure.verifySrs();
            new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            var consumers=new MongoSrsConsumerStore(client,database,scope,active,structure::verifySrs);
            if(receipt.outcome==SharedSrsRecoveryReceipt.Outcome.RETIRED) {
                if(!(receipt.original instanceof MongoStorageRecoveryCommands.SharedOriginal running))throw MongoCapturePreparationFacts.fenced();
                verifyApplied(session,running,consumers);
            }
            else verifyCancelled(session,receipt.original,consumers);
            return null;
        });
        receipt.original.requireCurrent().run();
    }
    private MongoSrsConsumerStore.SharedView verifyCancelled(ClientSession session,MongoStorageRecoveryCommands.SharedAuthority original,MongoSrsConsumerStore consumers) {
        requireEmptySharedNamespace(session,original.replacement());
        var plan=original.plan();
        return consumers.cancelledSharedRecoveryView(session,plan.manifest().sharedSrs().previous(),plan.operationId(),original.cancellationPlanHash(),original.replacement().chainId());
    }
    private SharedSrsRecoverySnapshot cancelledSnapshot(SharedReceipt receipt) {
        if(receipt.outcome!=SharedSrsRecoveryReceipt.Outcome.CANCELLED)throw MongoCapturePreparationFacts.fenced();
        receipt.original.requireCurrent().run();
        var result=recoveryTransaction(session -> {
            var structure=new MongoCacheMetadataStructure(database,retention);structure.verifySrs();
            new MongoCacheBusinessIdentity(database,scope).requireReady(session);
            return verifyCancelled(session,receipt.original,new MongoSrsConsumerStore(client,database,scope,active,structure::verifySrs)).snapshot();
        });
        receipt.original.requireCurrent().run();return result;
    }
    private static final class SharedReceipt implements SharedSrsRecoveryReceipt {
        private final MongoCaptureCachePreparations owner;private final MongoStorageRecoveryCommands.SharedAuthority original;private final Outcome outcome;
        private SharedReceipt(MongoCaptureCachePreparations owner,MongoStorageRecoveryCommands.SharedAuthority original,Outcome outcome) {
            this.owner=owner;this.original=original;this.outcome=outcome;
        }
        @Override public SharedSrsRecoveryPreparation preparation(){return original.preparation();}
        @Override public Outcome outcome(){return outcome;}
        @Override public void requireCurrent(){owner.requireSharedReceipt(this);}
        @Override public SharedSrsRecoverySnapshot cancelledSnapshot(){return owner.cancelledSnapshot(this);}
    }
    static MongoStorageRecoveryCommands.SharedOriginal requireAppliedSharedOriginal(SharedSrsRecoveryReceipt receipt) {
        if(!(receipt instanceof SharedReceipt retained) || retained.outcome!=SharedSrsRecoveryReceipt.Outcome.RETIRED
                || !(retained.original instanceof MongoStorageRecoveryCommands.SharedOriginal original))
            throw MongoCapturePreparationFacts.fenced();
        return original;
    }
    static MongoStorageRecoveryCommands.SharedAuthority requireCancelledSharedAuthority(SharedSrsRecoveryReceipt receipt) {
        if(!(receipt instanceof SharedReceipt retained) || retained.outcome!=SharedSrsRecoveryReceipt.Outcome.CANCELLED)throw MongoCapturePreparationFacts.fenced();
        return retained.original;
    }
    static SharedSrsRecoverySnapshot currentCancelledSnapshot(SharedSrsRecoveryReceipt receipt) {
        requireCancelledSharedAuthority(receipt);
        var retained=(SharedReceipt)receipt;return retained.owner.cancelledSnapshot(retained);
    }
    private static final List<SystemCollections> SHARED_HISTORY = List.of(SystemCollections.SRS_CHAINS,
            SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS, SystemCollections.SRS_CONSUMERS,
            SystemCollections.CACHE_SRS_CONSUMER_OFFSETS, SystemCollections.SRS_EVENTS);

    String matchingTarget(CapturePreparationRequest request) {
        var pipeline = request.pipeline();
        if (!scope.equals(new CacheBusinessScope(pipeline.clusterId(), pipeline.bindingVersion(), pipeline.cacheIncarnation())))
            throw MongoCapturePreparationFacts.fenced();
        var access = new MongoCachePipelineAccess(client, database, pipeline, request.originalPipeline(), active);
        return access.retainedStartRead((session, claim) -> {
            if (!request.originalPipeline().equals(WorkloadClaimFence.from(MongoWorkloadClaimStore.decodeStrict(claim))))
                throw MongoCapturePreparationFacts.fenced();
            if (!request.inputs().equals(MongoPipelineSourcePreparations.retained(claim, pipeline)))
                throw MongoPipelineSourcePreparations.identityUnproven(pipeline);
            return targetFingerprint;
        });
    }

    @Override public CaptureCacheState createFirst(FirstCaptureCreation invocation) {
        var original=MongoCaptureStatePreparations.consumeFirst(invocation,targetFingerprint);
        if (original.sourceOwned()) return createFirstForSource(original);
        var preparation=original.preparation();var request=original.request();requireScope(preparation);
        if(preparation.replacement())throw history(preparation);
        return checkpointTransaction(request.pipeline(), original::requireActive,session -> {
            var pipeline=new MongoCachePipelineAccess(client,database,request.pipeline(),request.originalPipeline(),() -> {active.run();original.requireActive();});
            var shared = preparation.mode() == CapturePreparation.Mode.SHARED_SRS;
            var birth = MongoBindingReadFacts.supported(client) ? MongoPipelineProofFacts.captureBirth(session, database,
                    request.pipeline(), request.originalPipeline().key(), shared ? SHARED_HISTORY : List.of()) : null;
            var captured = birth == null ? null : birth.authority();
            var identity = new MongoCacheBusinessIdentity(database, scope);
            Document state;
            if (captured == null) {
                identity.requireAdmissionState(session);
                state = pipeline.state(session, true);
            } else {
                MongoCacheBusinessIdentity.requireObservedAdmission(captured.identity(), captured.schema(), scope);
                state = captured.checkpoint();
                pipeline.validateState(state);
                pipeline.requirePreparedClaim(captured.claim());
            }
            pipeline.proveClaim(session,true);
            pipeline.updateState(session,state,new Document(),false);
            var retained = captured == null ? MongoPipelineSourcePreparations.retained(session, database, request.pipeline())
                    : MongoPipelineSourcePreparations.retained(captured.claim(), request.pipeline());
            var cleared = original.clearedStart();
            if (cleared != null) {
                if (!cleared.matches(retained)) throw MongoPipelineSourcePreparations.identityUnproven(request.pipeline());
                var row = captured == null ? SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                        .find(session, new Document("_id", MongoWorkloadClaimStore.id(request.originalPipeline().key()))).first()
                        : captured.claim();
                MongoCachePipelineRebuilds.requireRebuildCoordinates(session, database, request.pipeline(), cleared.coordinates(), row, state);
            } else if (!retained.equals(request.inputs()) && !(MongoPipelineSourcePreparations.retainedStart(state)
                    && MongoPipelineSourcePreparations.modeChanges(retained, request.inputs()).contains(request.sourceId()))) {
                throw MongoPipelineSourcePreparations.identityUnproven(request.pipeline());
            }
            if (captured == null) identity.admitClaim(session); else identity.admitClaim(session, captured.identity());
            Date now=MongoCachePipelinePreparations.proveNode(session,database,scope,request.originalNode());
            var key=new WorkloadClaimKey(scope.clusterId(),WorkloadClaimType.CAPTURE,preparation.captureId());
            if(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,new Document("_id",MongoWorkloadClaimStore.id(key))).first()!=null) {
                var artifact = request.sharedArtifact();
                if (artifact != null && artifact.handoffIntentRevision() != null)
                    return loadInSession(session, preparation);
                throw history(preparation);
            }
            requireNoPriorFacts(session, preparation, birth == null || !shared ? Set.copyOf(SHARED_HISTORY) : birth.populated());
            return insertBirth(session, original, now, birth == null || birth.hasReceipts());
        });
    }

    void checkUnopened(Pending pending) {
        requireScope(pending.birth());
        if (!targetFingerprint.equals(pending.target())) throw fenced();
        recoveryTransaction(session -> {
            pending.requirePrevious(SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS.on(database)
                    .find(session, new Document("_id", pending.key())).first());
            unopened(session, pending);
            return null;
        });
        MongoCaptureCancellation.prepare(database, SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS);
    }

    void removeUnopened(Pending pending) {
        requireScope(pending.birth());
        if (!targetFingerprint.equals(pending.target())) throw fenced();
        recoveryTransaction(session -> {
            new MongoCacheBusinessIdentity(database, scope).admitMetadataWrite(session);
            var receipts = SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS.on(database);
            var receipt = receipts.find(session, new Document("_id", pending.key())).first();
            if (pending.receipt().equals(receipt)) {
                if (claimRow(session, pending) != null) throw fenced();
            } else {
                pending.requirePrevious(receipt);
                var original = unopened(session, pending);
                for (var entry : original.entrySet()) {
                    if (entry.getKey().on(database).deleteOne(session, new Document("_id", entry.getValue().get("_id")))
                            .getDeletedCount() != 1) throw fenced();
                }
                if (receipt == null) receipts.insertOne(session, pending.receipt());
                else if (receipts.replaceOne(session, receipt, pending.receipt()).getMatchedCount() != 1) throw fenced();
            }
            requireNoPriorFacts(session, pending.birth(), Set.copyOf(SHARED_HISTORY));
            MongoSrsLogStore.requireEmptyPhysicalNamespace(session, database, pending.birth().chainId());
            return null;
        });
    }

    private Document claimRow(ClientSession session, Pending pending) {
        return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                .find(session, new Document("_id", MongoWorkloadClaimStore.id(pending.fence().key()))).first();
    }

    private Map<SystemCollections, Document> unopened(ClientSession session, Pending pending) {
        var row = claimRow(session, pending);
        var birth = pending.birth();
        if (!pending.fence().equals(captureFence(session, birth, row))) throw fenced();
        var claims = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).inStrictSession(session);
        if (claims.read(pending.fence().key()).orElseThrow(MongoCapturePreparationFacts::fenced).leased()) throw fenced();
        var root = SystemCollections.SRS_CHAINS.on(database).find(session, new Document("_id", birth.chainId())).first();
        if (root == null || !pending.rootHash().equals(MongoCaptureCancellation.hash(root))) throw fenced();
        var records = new MongoSrsConsumerRecords(scope);
        var members = SystemCollections.SRS_CONSUMERS.on(database).find(session, records.chain(birth.chainId()))
                .limit(2).into(new ArrayList<>());
        if (members.size() != 1 || !pending.memberHash().equals(MongoCaptureCancellation.hash(members.getFirst()))) throw fenced();
        var member = records.membership(members.getFirst());
        var expected = records.cursor(member, records.initial(member.context().key(), member.tables()), 0);
        var offset = SystemCollections.CACHE_SRS_CONSUMER_OFFSETS.on(database)
                .find(session, new Document("_id", expected.get("_id"))).first();
        if (!expected.equals(offset)) throw fenced();
        MongoSrsLogStore.requireEmptyPhysicalNamespace(session, database, birth.chainId());
        requireNoPriorFacts(session, birth, Set.of(SystemCollections.SRS_MODELS, SystemCollections.SRS_MODEL_CONTEXTS,
                SystemCollections.SRS_EVENTS));
        return Map.of(SystemCollections.CACHE_WORKLOAD_CLAIMS, row, SystemCollections.SRS_CHAINS, root,
                SystemCollections.SRS_CONSUMERS, members.getFirst(), SystemCollections.CACHE_SRS_CONSUMER_OFFSETS, offset);
    }

    @Override public Map<String, DirectChannelProgress> directRouteStarts(PipelineIntentScope pipeline,
            PipelinePreparationInputs requested, WorkloadClaimFence execution, Map<String, CaptureCacheState> captures,
            boolean snapshot) {
        if (requested.directChannels().isEmpty()) return Map.of();
        return transaction(active, false, session -> {
            var claim = MongoPipelineSourcePreparations.claim(session, database, pipeline);
            var before = MongoPipelineSourcePreparations.retained(claim, pipeline);
            var changed = MongoPipelineSourcePreparations.modeChanges(before, requested);
            return new MongoSrsRouteHandoffs(client, database, scope, active)
                    .directStarts(session, pipeline, requested, execution, captures, snapshot, claim, changed);
        });
    }

    @Override public Set<String> commitRoutes(PipelineIntentScope pipeline, PipelinePreparationInputs requested,
            WorkloadClaimFence execution, Map<String, CaptureCacheState> captures, boolean snapshot,
            Map<String, DirectChannelProgress> provenDirectStarts) {
        return checkpointTransaction(pipeline, active, session -> {
            var claim = MongoPipelineSourcePreparations.claim(session, database, pipeline);
            var before = MongoPipelineSourcePreparations.retained(claim, pipeline);
            if (before.sameRecovery(requested) && provenDirectStarts.isEmpty()) return Set.of();
            var changed = MongoPipelineSourcePreparations.modeChanges(before, requested);
            var access = new MongoCachePipelineAccess(client, database, pipeline, execution, active);
            var state = access.state(session, true);
            if (changed.isEmpty() || !MongoPipelineSourcePreparations.retainedStart(state))
                throw MongoPipelineSourcePreparations.identityUnproven(pipeline);
            access.proveClaim(session, true);
            access.updateState(session, state, new Document(), false);
            var handoffs = new MongoSrsRouteHandoffs(client, database, scope, active);
            if (snapshot && provenDirectStarts.isEmpty()
                    && handoffs.installClearedSharedRoutes(session, pipeline, before, requested, execution, captures, claim, state, changed))
                return Set.of();
            handoffs.commit(session, pipeline, requested, execution, captures, snapshot, claim, before, changed, provenDirectStarts);
            return changed;
        });
    }

    private CaptureCacheState createFirstForSource(MongoCaptureStatePreparations.Creation original) {
        var preparation = original.preparation();
        requireScope(preparation);
        if (preparation.replacement() || preparation.mode() != CapturePreparation.Mode.SHARED_SRS) throw history(preparation);
        return transaction(original::requireActive, session -> {
            var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CAPTURE, preparation.captureId());
            var row = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)
                    .find(session, new Document("_id", MongoWorkloadClaimStore.id(key))).first();
            if (row != null) return loadInSession(session, preparation);
            requireNoPriorFacts(session, preparation, Set.copyOf(SHARED_HISTORY));
            MongoSrsLogStore.requireEmptyPhysicalNamespace(session, database, preparation.chainId());
            new MongoCacheBusinessIdentity(database, scope).admitClaim(session);
            Date now = MongoCachePipelinePreparations.proveNode(session, database, scope, original.originalNode());
            return insertBirth(session, original, now, true);
        });
    }

    private CaptureCacheState insertBirth(ClientSession session, MongoCaptureStatePreparations.Creation original,
            Date now, boolean checkReceipts) {
        var preparation = original.preparation();
        var node = original.originalNode();
        if (preparation.mode() == CapturePreparation.Mode.SHARED_SRS && (checkReceipts || original.previousReceipt() != null)) {
            var id = MongoCaptureCancellation.id(scope.bindingVersion(), preparation.captureId());
            var receipt = SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS.on(database)
                    .find(session, new Document("_id", id)).first();
            if (!Objects.equals(receipt, original.previousReceipt())) throw history(preparation);
        }
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CAPTURE, preparation.captureId());
        var first = new WorkloadClaimFence(key, node.owner(), original.generation() * 2 - 1, 0, node.topologyRevision());
        var row = new Document("_id", MongoWorkloadClaimStore.id(key)).append("clusterId", key.clusterId())
                .append("resourceType", key.type().name()).append("resourceId", key.resourceId())
                .append("ownerNodeId", first.owner().nodeId()).append("ownerBootId", first.owner().bootId())
                .append("claimGeneration", first.claimGeneration()).append("executionGeneration", 0L).append("topologyRevision", first.topologyRevision())
                .append("leaseUntil", now).append("capturePreparation", MongoCapturePreparationFacts.row(preparation));
        if (preparation.mode() == CapturePreparation.Mode.SHARED_SRS) row.append("fencedChainWrites", 1L);
        SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).insertOne(session, row);
        var claim = captureFence(session, preparation, row);
        if (preparation.mode() != CapturePreparation.Mode.SHARED_SRS) return new CaptureCacheState(preparation, claim, Optional.empty());
        var root = MongoSrsChainStore.initialRow(scope, preparation.chainId(), original.retention(), first);
        SystemCollections.SRS_CHAINS.on(database).insertOne(session, root);
        return new CaptureCacheState(preparation, claim, Optional.of(chainState(session, preparation, root)));
    }
    @Override public Control control(CapturePreparation original,String table){
        Objects.requireNonNull(original);requireScope(original);
        if(table==null||table.isBlank()||table.length()>512)throw history(original);
        return transaction(()->{},session->{
            var key=new WorkloadClaimKey(scope.clusterId(),WorkloadClaimType.CAPTURE,original.captureId());var projection=MongoValidationMetadata.claimProjection("capturePreparation");
            var row=MongoValidationMetadata.read(session,SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database),new Document("_id",MongoWorkloadClaimStore.id(key)),projection,64*1024);
            if(row==null||!original.equals(requirePreparation(row,key,scope)))throw history(original);
            var claim=WorkloadClaimFence.from(new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database)).inStrictSession(session).decodeStored(row));
            if(original.mode()!=CapturePreparation.Mode.SHARED_SRS)return new Control(original,claim,0,false);
            var header=new Document("formatVersion",1).append("cacheIncarnation",1).append("captureId",1).append("captureFence",1).append("epoch",1).append("recoveryControl",1)
                    .append("tablesType",new Document("$type","$servingTables"))
                    .append("serves",new Document("$in",List.of(new Document("$literal",table),new Document("$ifNull",List.of("$servingTables",List.of())))));
            var chain=MongoValidationMetadata.read(session,SystemCollections.SRS_CHAINS.on(database),new Document("_id",original.chainId()),header,64*1024);
            if(chain==null||!Integer.valueOf(1).equals(chain.get("formatVersion"))||!scope.cacheIncarnation().equals(chain.get("cacheIncarnation"))
                    ||!original.captureId().equals(chain.get("captureId"))||chain.containsKey("recoveryControl")||!"array".equals(chain.get("tablesType"))
                    ||!(chain.get("epoch") instanceof Long epoch)||epoch<0||epoch==Long.MAX_VALUE||!(chain.get("serves") instanceof Boolean serves)
                    ||!claim.equals(WorkloadClaimDocuments.readCapture(chain.get("captureFence",Document.class))))throw history(original);
            return new Control(original,claim,epoch,serves);
        });
    }
    @Override public CaptureCacheState load(CapturePreparation original) {
        Objects.requireNonNull(original, "original"); requireScope(original);
        if (original.mode() != CapturePreparation.Mode.SHARED_SRS || original.replacement())
            return transaction(() -> {}, session -> loadInSession(session, original));
        if (MongoCaptureStartupRows.supportsReadSnapshot(client, database))
            return MongoCaptureStartupRows.readSnapshot(client, active, session -> loadStartup(session, original));
        return transaction(() -> {}, false, session -> loadStartup(session, original));
    }

    private CaptureCacheState loadStartup(ClientSession session, CapturePreparation original) {
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CAPTURE, original.captureId());
        var id = MongoWorkloadClaimStore.id(key);
        var joined = SystemCollections.CACHE_IDENTITY.on(database).aggregate(session, List.of(
                new Document("$match", new Document("_id", "cluster")),
                new Document("$project", new Document("identity", "$$ROOT")),
                MongoCaptureStartupRows.lookup(SystemCollections.CACHE_SCHEMA_MIGRATIONS, "schema", "business"),
                MongoCaptureStartupRows.lookup(SystemCollections.CACHE_WORKLOAD_CLAIMS, "claim", id),
                MongoCaptureStartupRows.lookup(SystemCollections.SRS_CHAINS, "chain", original.chainId()))).first();
        if (joined != null && (!"cluster".equals(joined.get("identity", Document.class).get("_id"))
                || MongoCaptureStartupRows.ambiguous(joined, "schema", "business")
                || MongoCaptureStartupRows.ambiguous(joined, "claim", id)
                || MongoCaptureStartupRows.ambiguous(joined, "chain", original.chainId()))) {
            new MongoCacheBusinessIdentity(database, scope).requireAdmissionState(session);
            return loadInSession(session, original);
        }
        MongoCacheBusinessIdentity.requireObservedAdmission(joined == null ? null : joined.get("identity", Document.class),
                MongoCaptureStartupRows.get(joined, "schema"), scope);
        var claim = captureFence(session, original, MongoCaptureStartupRows.get(joined, "claim"));
        var root = MongoCaptureStartupRows.get(joined, "chain");
        if (root == null || !original.captureId().equals(root.get("captureId"))) throw history(original);
        var chain = new MongoSrsChainStore(client, database, scope).startupState(session, root, true);
        return new CaptureCacheState(original, claim, Optional.of(chain));
    }
    private CaptureCacheState loadInSession(ClientSession session,CapturePreparation original) {
        var key=new WorkloadClaimKey(scope.clusterId(),WorkloadClaimType.CAPTURE,original.captureId());
        var row=SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,new Document("_id",MongoWorkloadClaimStore.id(key))).first();
        var claim = captureFence(session, original, row);
        Optional<SrsChainState> chain=Optional.empty();
        if(original.mode()==CapturePreparation.Mode.SHARED_SRS) {
            var root=SystemCollections.SRS_CHAINS.on(database).find(session,new Document("_id",original.chainId())).first();
            chain=Optional.of(chainState(session, original, root));
        }
        return new CaptureCacheState(original, claim, chain);
    }

    private WorkloadClaimFence captureFence(ClientSession session, CapturePreparation original, Document row) {
        var key = new WorkloadClaimKey(scope.clusterId(), WorkloadClaimType.CAPTURE, original.captureId());
        if (row == null || !original.equals(requirePreparation(row, key, scope))) throw history(original);
        var claim = new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                .inStrictSession(session).decodeStored(row);
        return WorkloadClaimFence.from(claim);
    }

    private SrsChainState chainState(ClientSession session, CapturePreparation original, Document root) {
        if (root == null || !original.captureId().equals(root.get("captureId"))) throw history(original);
        return new MongoSrsChainStore(client, database, scope).state(session, root);
    }
    static CapturePreparation requirePreparation(Document row,WorkloadClaimKey key,CacheBusinessScope scope) {
        if(!(row.get("capturePreparation")instanceof Document marker))throw MongoCapturePreparationFacts.unreadable();
        var preparation=MongoCapturePreparationFacts.annex(marker);
        if(!preparation.scope().equals(scope) || !preparation.captureId().equals(key.resourceId()) || !key.clusterId().equals(scope.clusterId()) || key.type()!=WorkloadClaimType.CAPTURE)throw MongoCapturePreparationFacts.fenced();return preparation;
    }
    private void requireNoPriorFacts(ClientSession session, CapturePreparation original, Set<SystemCollections> populated) {
        var byCapture = new Document("captureId", original.captureId());
        boolean shared = original.mode() == CapturePreparation.Mode.SHARED_SRS;
        if (populated.contains(SystemCollections.SRS_CHAINS)) {
            var filter = shared ? new Document("$or", List.of(byCapture, new Document("_id", original.chainId()))) : byCapture;
            if (SystemCollections.SRS_CHAINS.on(database).find(session, filter).projection(new Document("_id", 1)).first() != null)
                throw history(original);
        }
        if (shared) {
            for (var table : populated) {
                if (table == SystemCollections.SRS_CHAINS) continue;
                var filter = table == SystemCollections.SRS_EVENTS ? new Document("captureFence.resourceId", original.captureId())
                        : new Document("_id.chain", original.chainId());
                if (table.on(database).find(session, filter).projection(new Document("_id", 1)).first() != null) throw history(original);
            }
        }
        if(original.mode()==CapturePreparation.Mode.DIRECT) {
            try(var rows=SystemCollections.DIRECT_CHANNEL_OFFSETS.on(database).find(session,new Document("_id.captureId",original.captureId())).iterator()) {
                while(rows.hasNext()){var row=rows.next();if(row.get("current")!=null || row.get("retained")!=null)throw history(original);}
            }
        }
    }
    private void requireScope(CapturePreparation original){if(!scope.equals(original.scope()))throw MongoCapturePreparationFacts.fenced();}
    private <T>T recoveryTransaction(Function<ClientSession,T> body) {
        return transaction(() -> {}, session -> {
            MongoCacheWorkloadClaimStore.requireCollection(database);
            return body.apply(session);
        });
    }

    private <T> T checkpointTransaction(io.tapstate.spi.store.PipelineIntentScope pipeline, Runnable originalActive, Function<ClientSession, T> body) {
        return MongoCachePipelineStateStore.writeTransaction(client, pipeline.pipelineId(), () -> transaction(originalActive, false, body));
    }
    private <T>T transaction(Runnable originalActive,Function<ClientSession,T> body) {
        return transaction(originalActive, true, body);
    }
    private <T>T transaction(Runnable originalActive, boolean checkAdmission, Function<ClientSession,T> body) {
        return MongoStructureFailureScope.inspectOnFailure(client, () -> StoreIo.call(() -> {
            try {
                active.run();originalActive.run();
                try(var session=client.startSession()) {
                    var result=session.withTransaction(() -> {MongoStructureFailureScope.beginCallback();active.run();originalActive.run();if(checkAdmission)new MongoCacheBusinessIdentity(database,scope).requireAdmissionState(session);var value=body.apply(session);active.run();originalActive.run();return value;},TRANSACTION);
                    active.run();originalActive.run();return result;
                }
            }catch(RuntimeException failure){active.run();originalActive.run();throw failure;}
        }));
    }
    private static io.tapstate.core.common.TapstateException history(CapturePreparation preparation){return MongoCapturePreparationFacts.history(preparation.captureId());}
}
