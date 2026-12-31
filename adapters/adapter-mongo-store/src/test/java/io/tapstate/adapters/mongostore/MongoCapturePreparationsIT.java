package io.tapstate.adapters.mongostore;

import com.mongodb.*;
import com.mongodb.client.*;
import com.mongodb.event.*;
import io.tapstate.core.common.TapstateErrorCode;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.core.model.canonical.SourceCaptureIdentity;
import io.tapstate.spi.store.*;
import io.tapstate.testsupport.RequiresDocker;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;
import static org.assertj.core.api.Assertions.*;

/** Actual CONFIG grants and CACHE creation on independent servers, from the real initial domain and Pipeline paths. */
@RequiresDocker
class MongoCapturePreparationsIT {
    @Container private static final MongoDBContainer CONFIG=new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    @Container private static final MongoDBContainer CACHE=new MongoDBContainer(DockerImageName.parse("mongo:7.0"));
    private static final Runnable ACTIVE=() -> {};
    private static final WorkloadOwner OWNER=new WorkloadOwner("node-a","boot-a");
    private static final Duration TTL=Duration.ofMinutes(2);
    private static final Instant AT=Instant.parse("2026-10-19T16:00:00Z");
    @ParameterizedTest @ValueSource(strings={"claim","header"})
    void validationCaptureControlRejectsOversizedProjectedFactsBeforeDecode(String changed){
        withFixture(CapturePreparation.Mode.SHARED_SRS,f->{
            var first=f.preparations().createFirst(f.issue(f.request));
            if(changed.equals("claim"))SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache).updateOne(new Document("_id",MongoWorkloadClaimStore.id(first.claim().key())),new Document("$set",new Document("capturePreparation.padding","x".repeat(128*1024))));
            else SystemCollections.SRS_CHAINS.on(f.cache).updateOne(new Document("_id",first.preparation().chainId()),new Document("$set",new Document("captureFence.padding","x".repeat(128*1024))));
            var before=f.snapshot();
            assertThatThrownBy(()->f.preparations().control(first.preparation(),"orders")).isInstanceOf(TapstateException.class).hasMessageContaining("validation.controlMetadata");
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    @Test void validationControlProjectsIdentityWithoutCheckpointOrModelMaterialization(){
        withFixture(CapturePreparation.Mode.SHARED_SRS,f->{
            var first=f.preparations().createFirst(f.issue(f.request));var original=first.preparation();
            var root=SystemCollections.SRS_CHAINS.on(f.cache);
            root.updateOne(new Document("_id",original.chainId()),new Document("$set",new Document("epoch",1L)
                    .append("servingTables",List.of("orders")).append("checkpoint",new Document("unreadable-payload","x".repeat(2*1024*1024)))));
            var before=f.snapshot();var control=f.preparations().control(original,"orders");
            assertThat(control.preparation()).isEqualTo(original);assertThat(control.claim()).isEqualTo(first.claim());
            assertThat(control.epoch()).isOne();assertThat(control.servesTable()).isTrue();
            assertThat(f.preparations().control(original,"missing").servesTable()).isFalse();
            assertThatThrownBy(()->f.preparations().load(original)).isInstanceOf(TapstateException.class);
            assertThat(f.snapshot()).isEqualTo(before);
            root.updateOne(new Document("_id",original.chainId()),new Document("$set",new Document("recoveryControl",new Document("phase","CANCELLED"))));
            assertThatThrownBy(()->f.preparations().control(original,"orders")).isInstanceOf(TapstateException.class);
        });
    }

    @Test void aReservedPhysicalReplacementBlocksOrdinaryLookupAndReadyPreservesCanonicalNotesWithoutRecreatingCache() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var issued=f.issue(f.request);var birth=issued.preparation();
            // The fixture creates the original domain before seeding only the approved CONFIG variants.
            // It does not claim to execute the joint recovery protocol or grant its CACHE authority.
            f.preparations().createFirst(issued);
            var first=f.configuration.capturePreparations().read(f.scope,birth.captureId()).orElseThrow();
            assertThat(first).isEqualTo(birth);
            var before=f.snapshot();var notes=SystemCollections.PDK_NOTE_SCOPES.on(f.config).find().into(new ArrayList<>());
            String operation=UUID.randomUUID().toString();
            var replacement=replacement(birth,operation);
            var reserved=new MongoCapturePreparationFacts.Recovery(birth,replacement,"a".repeat(64),MongoCapturePreparationFacts.RecoveryPhase.RESERVED);
            var original=MongoCapturePreparationFacts.row(birth);var pending=MongoCapturePreparationFacts.configurationRow(reserved);
            assertThat(f.controls().replaceOne(original,pending).getMatchedCount()).isEqualTo(1);
            assertCode(() -> f.configuration.capturePreparations().read(f.scope,birth.captureId()),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(f.request),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            assertCode(() -> f.configuration.capturePreparations().inspectSharedOrigin(f.scope,source.id(),CanonicalHash.of(source)),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertThat(f.snapshot()).isEqualTo(before);
            var ready=MongoCapturePreparationFacts.configurationRow(new MongoCapturePreparationFacts.Recovery(birth,replacement,
                    reserved.planHash(),MongoCapturePreparationFacts.RecoveryPhase.READY));
            assertThat(f.controls().replaceOne(pending,ready).getMatchedCount()).isEqualTo(1);
            try(var reopened=MongoConfigurationDomain.open(f.settings,"cluster-a")) {
                var preparations=reopened.capturePreparations();
                assertThat(preparations.read(f.scope,birth.captureId())).contains(replacement);
                assertThat(preparations.issueFirstCreate(f.request)).isEqualTo(new CaptureCreationResult.AlreadyIssued(replacement));
                assertThat(preparations.inspectSharedHistory(replacement,source.id(),CanonicalHash.of(source)))
                        .isEqualTo(new CaptureSharedHistory(replacement,true));
            }
            assertCode(() -> f.preparations().load(replacement),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).find().into(new ArrayList<>())).isEqualTo(notes);
            assertThat(f.controls().find().into(new ArrayList<>())).containsExactly(ready);
        });
    }

    @ParameterizedTest @ValueSource(strings={"phase","predecessor","physical","hash","extra"})
    void malformedPhysicalReplacementMappingsRefuseWithoutRepairingEitherDomain(String damage) {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var birth=f.issue(f.request).preparation();var next=replacement(birth,UUID.randomUUID().toString());
            var row=MongoCapturePreparationFacts.configurationRow(new MongoCapturePreparationFacts.Recovery(birth,next,
                    "a".repeat(64),MongoCapturePreparationFacts.RecoveryPhase.READY));
            var mapping=row.get("currentRecovery",Document.class);
            switch(damage) {
                case "phase" -> mapping.put("phase","UNKNOWN");
                case "predecessor" -> mapping.put("previousPreparationId",next.preparationId());
                case "physical" -> mapping.put("physicalChain",birth.chainId());
                case "hash" -> mapping.put("planHash","unknown");
                case "extra" -> mapping.put("extra",true);
                default -> throw new AssertionError(damage);
            }
            assertThat(f.controls().replaceOne(MongoCapturePreparationFacts.row(birth),row).getMatchedCount()).isEqualTo(1);
            var before=f.snapshot();
            assertCode(() -> f.configuration.capturePreparations().read(f.scope,birth.captureId()),IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(f.request),IoError.DOCUMENT_UNREADABLE);
            assertThat(f.controls().find().into(new ArrayList<>())).containsExactly(row);assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    private static CapturePreparation replacement(CapturePreparation birth,String operation) {
        return MongoCapturePreparationFacts.decode(new Document("formatVersion",2).append("original",MongoCapturePreparationFacts.row(birth))
                .append("physicalChain",MongoCapturePreparationFacts.replacementChain(birth,operation)).append("preparationId",operation));
    }

    @Test void aPreviousIncarnationCannotHideTheCurrentReservedMappingFromOrdinaryOriginInspection() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var birth=f.issue(f.request).preparation();var original=MongoCapturePreparationFacts.row(birth);
            var previous=new CapturePreparation(new CacheBusinessScope(f.scope.clusterId(),f.scope.bindingVersion(),"previous-cache"),
                    birth.mode(),birth.chainId(),birth.captureId(),birth.sourceIdentityHash(),UUID.randomUUID().toString());
            assertThat(f.controls().deleteOne(original).getDeletedCount()).isEqualTo(1);
            f.controls().insertOne(MongoCapturePreparationFacts.row(previous));
            var reserved=MongoCapturePreparationFacts.configurationRow(new MongoCapturePreparationFacts.Recovery(birth,
                    replacement(birth,UUID.randomUUID().toString()),"b".repeat(64),MongoCapturePreparationFacts.RecoveryPhase.RESERVED));
            f.controls().insertOne(reserved);
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            var before=f.snapshot();var rows=f.controls().find().into(new ArrayList<>());
            assertCode(() -> f.configuration.capturePreparations().inspectSharedOrigin(f.scope,source.id(),CanonicalHash.of(source)),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertThat(f.controls().find().into(new ArrayList<>())).isEqualTo(rows);assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void sharedPreflightChecksTheExactCaptureAcrossIncarnationsWithoutReservingIt() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var captures = f.configuration.capturePreparations();
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var pipeline = new PipelineResource("flow", null, List.of(SourceRef.spec("input", true)),
                    null, null, null, new Settings(null, null, null, null, ReadMode.CDC_ONLY, AT.toString()), null);
            var chain = PipelineSourceConfig.chain(pipeline, source);
            var capture = SourceCaptureIdentity.sharedCapture(chain);
            assertThat(captures.isNewSharedCapture(f.request, capture)).isFalse();
            f.configuration.artifacts().save(pipeline);
            var request = new CapturePreparationRequest(f.request.pipeline(), f.request.originalPipeline(), f.node,
                    "input", f.inputs(Set.of("orders")));
            var before = f.snapshot();
            assertThat(captures.isNewSharedCapture(request, capture)).isTrue();
            assertThat(captures.isNewSharedCapture(request, SourceCaptureIdentity.sharedCapture("other"))).isFalse();
            String hash = "a".repeat(64);
            var versioned = new CapturePreparationRequest(request.pipeline(), request.originalPipeline(), f.node,
                    "input", request.inputs(), new CapturePreparationRequest.SharedArtifact(hash, null));
            var versionedId = SourceCaptureIdentity.sharedCapture(SourceCaptureIdentity.versionedSharedChain(chain, hash, null));
            assertThat(captures.isNewSharedCapture(versioned, capture)).isFalse();
            assertThat(captures.isNewSharedCapture(versioned, versionedId)).isTrue();
            var handoff = new CapturePreparationRequest(request.pipeline(), request.originalPipeline(), f.node,
                    "input", request.inputs(), new CapturePreparationRequest.SharedArtifact(hash, 1L));
            assertThat(captures.isNewSharedCapture(handoff, versionedId)).isFalse();
            var unprepared = SourceCaptureIdentity.versionedSharedChain(chain, hash, "flow:1:1");
            assertThat(captures.isNewSharedCapture(handoff, SourceCaptureIdentity.sharedCapture(unprepared))).isFalse();
            assertCode(() -> captures.isNewSharedCapture(f.request, capture), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.controls().countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).countDocuments(new Document("ownerKind", "CHAIN"))).isZero();
            var previous = new CapturePreparation(new CacheBusinessScope(f.scope.clusterId(), f.scope.bindingVersion(), "old"),
                    CapturePreparation.Mode.SHARED_SRS, chain, capture, PipelineSourceConfig.physical(pipeline, source),
                    UUID.randomUUID().toString());
            f.controls().insertOne(MongoCapturePreparationFacts.row(previous));
            assertThat(captures.read(f.scope, capture)).isEmpty();
            assertThat(captures.isNewSharedCapture(request, capture)).isFalse();
            assertThat(f.snapshot()).isEqualTo(before);
            assertCode(() -> captures.issueFirstCreate(request), IoError.NOTE_SCOPE_UNAVAILABLE);
        });
    }

    @Test void firstSharedStartAfterReopenAcceptsOnlyTheStartOverride() {
        checkClearingProof("restart");
    }

    @Test void aSharedStartCannotChangeTheDefaultInheritedByADirectReader() {
        checkClearingProof("direct");
    }

    @Test void aChangedViewCanReuseExactCaptureInputsAfterClearing() {
        checkClearingProof("view");
    }

    @Test void aChangedViewAndStartAreRejectedBeforeReservation() {
        checkClearingProof("viewAndStart");
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "corrupt", "laterExecution", "cacheMarker", "cacheInputs",
            "requested", "requestedExact", "requestedView"})
    void onlyTheFirstSharedStartCanUseAnExactClearingProof(String variant) {
        checkClearingProof(variant);
    }

    private static void checkClearingProof(String variant) {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var scope = f.request.pipeline();
            var successor = new PipelineIntentScope(scope.clusterId(), scope.bindingVersion(), scope.cacheIncarnation(), "flow", 2);
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var settings = new Settings(null, null, null, null, ReadMode.CDC_ONLY, AT.toString());
            boolean direct = variant.equals("direct");
            var shared = SourceRef.spec("input", true);
            List<SourceRef> refs = direct ? List.of(SourceRef.of("input", false, Map.of(), "private"), shared) : List.of(shared);
            boolean changeView = Set.of("view", "viewAndStart", "requestedView").contains(variant);
            var view = new ViewResource("order_view", null, "id", null, null);
            var use = changeView ? new ViewBlock.Use("materialized", view.id(), FromRef.literal("orders")) : null;
            if (changeView) f.configuration.artifacts().create(view);
            var before = new PipelineResource("flow", null, refs, null, use, null, settings, null);
            f.configuration.artifacts().save(before);
            var intents = f.configuration.intents();
            assertThat(intents.compareAndSet(scope, intents.load("flow").orElseThrow().intentRevision(),
                    new DesiredState("flow", PipelineState.STOPPED, CanonicalHash.of(before), true))).isTrue();
            // No selected private tables: a changed channel would otherwise independently invalidate the proof.
            var prior = direct ? PipelinePreparationInputs.of(scope, before, Map.of("input", source),
                    Map.of("input", Set.of("orders"), "private", Set.of())) : f.inputs(Set.of("orders"));
            var clear = new PipelineRebuildRequest("clear-shared", intents.load("flow").orElseThrow(),
                    f.request.originalPipeline(), 0, prior, changeView ? Map.of(view.id(), CanonicalHash.of(view)) : Map.of());
            var pending = f.configuration.rebuilds().begin(clear);
            var receipt = f.domain.pipelineRebuilds(f.scope, ACTIVE).prepare(pending, f.node, TTL, AT);
            f.configuration.rebuilds().complete(receipt);
            var mappings = SystemCollections.OPERATOR_GENERATIONS.on(f.config);
            var id = new Document("_id", "flow");
            var proof = MongoPipelineStateRebuilds.SHARED_CDC_START;
            assertThat(mappings.find(id).first().getString(proof)).matches("[0-9a-f]{64}");
            if (variant.equals("missing")) {
                mappings.updateOne(id, new Document("$unset", new Document(proof, "")));
                f.configuration.rebuilds().complete(receipt);
                assertThat(mappings.find(id).first()).doesNotContainKey(proof);
            }
            if (variant.equals("corrupt")) mappings.updateOne(id, new Document("$set", new Document(proof, "0".repeat(64))));
            if (changeView) {
                var edited = new ViewResource(view.id(), null, "order_id", null, null);
                assertThat(f.configuration.artifacts().replace(view.id(), CanonicalHash.of(view), edited))
                        .isEqualTo(ArtifactMutation.REPLACED);
            }
            var after = switch (variant) {
                case "view", "requestedExact", "requestedView" -> before;
                case "direct" -> new PipelineResource("flow", null, refs, null, null, null,
                        new Settings(null, null, null, null, ReadMode.CDC_ONLY, "latest"), null);
                default -> new PipelineResource("flow", null, List.of(SourceRef.of("input", true, Map.of(), null, "latest")),
                        null, use, null, settings, null);
            };
            f.configuration.artifacts().save(after);
            var inputs = PipelinePreparationInputs.of(successor, after, Map.of("input", source), prior.selectedTables());
            var claims = f.claims();
            var claim = claims.advanceExecution(claims.readPipeline(successor).orElseThrow().claim(), 1, Set.of(OWNER.nodeId())).orElseThrow();
            if (variant.equals("laterExecution")) claim = claims.advanceExecution(claim, 1, Set.of(OWNER.nodeId())).orElseThrow();
            var request = new CapturePreparationRequest(successor, WorkloadClaimFence.from(claim), f.node, "input", inputs);
            try (var reopened = MongoConfigurationDomain.open(f.settings, scope.clusterId())) {
                var controller = reopened.intents();
                var stopped = controller.load("flow").orElseThrow();
                assertThat(controller.compareAndSetExplicitStart(successor, stopped.intentRevision(),
                        new DesiredState("flow", PipelineState.RUNNING, inputs.pipelineHash(), false))).isTrue();
                String chain = PipelineSourceConfig.chain(after, source);
                var owner = new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain, RequiredNoteOwner.Kind.CHAIN, chain, 0);
                var binding = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, source.connector(), "1",
                        "a".repeat(64), new RequiredNoteScope(owner, 1), SourceCaptureIdentity.sharedCapture(chain), chain, chain);
                if (!variant.startsWith("requested"))
                    controller.connectorBindings().prepare(controller.load("flow").orElseThrow(), List.of(binding));
                var captures = reopened.capturePreparations();
                if (variant.equals("viewAndStart") || variant.equals("requested")) {
                    var snapshot = f.snapshot();
                    assertCode(() -> MongoCacheDomain.issueSharedCapture(captures, f.preparations(), request, chain),
                            IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
                    assertThat(f.controls().countDocuments()).isZero();
                    assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).countDocuments(new Document("ownerKind", "CHAIN"))).isZero();
                    assertThat(f.snapshot()).isEqualTo(snapshot);
                    return;
                }
                if (Set.of("missing", "corrupt", "laterExecution", "direct").contains(variant)) {
                    assertCode(() -> captures.issueFirstCreate(request), IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
                    assertThat(f.controls().countDocuments()).isZero();
                    return;
                }
                var preparations = f.preparations();
                var issued = changeView ? MongoCacheDomain.issueSharedCapture(captures, preparations, request, chain)
                        : captures.issueFirstCreate(request);
                var grant = ((CaptureCreationResult.Issued) issued).creation();
                var row = new Document("_id", MongoWorkloadClaimStore.id(claim.key()));
                var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache);
                if (variant.equals("restart") || after.equals(before)) {
                    assertThat(preparations.createFirst(grant).chain()).isPresent();
                    assertThat(f.controls().countDocuments()).isOne();
                    assertThat(table.find(row).first()).containsEntry("pipelineSources", MongoPipelineSourcePreparations.encode(prior));
                } else {
                    var change = variant.equals("cacheMarker") ? new Document("pipelineRebuild.confirmationHash", "a".repeat(64))
                            : new Document("pipelineSources", MongoPipelineSourcePreparations.encode(inputs));
                    table.updateOne(row, new Document("$set", change));
                    var snapshot = f.snapshot();
                    assertThatThrownBy(() -> preparations.createFirst(grant)).isInstanceOf(TapstateException.class);
                    assertThat(f.snapshot()).isEqualTo(snapshot);
                }
                assertCode(() -> f.preparations().createFirst(grant), IoError.PIPELINE_INTENT_FENCED);
            }
        });
    }

    @Test void sharedHistoryInspectionExcludesTheExactCurrentIncarnationAndNeverReissuesCreation() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var original = f.issue(f.request).preparation();
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var history = f.configuration.capturePreparations();
            var before = f.snapshot();
            assertThat(history.inspectSharedHistory(original, source.id(), CanonicalHash.of(source)))
                    .isEqualTo(new CaptureSharedHistory(original, false));
            var priorScope = new CacheBusinessScope(f.scope.clusterId(), f.scope.bindingVersion(), "previous-cache");
            var prior = new CapturePreparation(priorScope, original.mode(), original.chainId(), original.captureId(),
                    original.sourceIdentityHash(), UUID.randomUUID().toString());
            f.controls().insertOne(MongoCapturePreparationFacts.row(prior));
            try (var independent = MongoConfigurationDomain.open(f.settings, "cluster-a")) {
                assertThat(independent.capturePreparations().inspectSharedHistory(original, source.id(), CanonicalHash.of(source)))
                        .isEqualTo(new CaptureSharedHistory(original, true));
            }
            assertThat(f.snapshot()).isEqualTo(before);
            assertThat(f.controls().countDocuments()).isEqualTo(2);
            assertThat(history.issueFirstCreate(f.request)).isEqualTo(new CaptureCreationResult.AlreadyIssued(original));
        });
    }

    @Test
    void resumesOnlyAnExistingPreparedHandoffOnTheAuthoredBase() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var artifacts = f.configuration.artifacts();
            var saved = (SourceResource) artifacts.get("input").orElseThrow();
            var config = new java.util.LinkedHashMap<>(saved.config());
            config.put("preImage", true);
            var source = new SourceResource(saved.id(), saved.metadata(), saved.connector(), config,
                    saved.mode(), saved.tables(), saved.srs(), saved.experimental());
            artifacts.save(source);
            var initial = f.pipeline("repeat", CapturePreparation.Mode.SHARED_SRS, Set.of("orders"), Map.of("preImage", true));
            var scope = initial.pipeline();
            var pipeline = (PipelineResource) artifacts.get("repeat").orElseThrow();
            var ref = pipeline.sourceReference("input");
            String base = PipelineSourceConfig.authoredChain(ref, source);
            assertThat(base).isNotEqualTo(PipelineSourceConfig.chain(ref, source));
            var store = f.configuration.intents();
            var start = store.load(scope.pipelineId()).orElseThrow();
            var bindings = store.connectorBindings();
            var oldOwner = new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + base,
                    RequiredNoteOwner.Kind.CHAIN, base, 0);
            var previous = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, "mysql", "1.0",
                    "a".repeat(64), new RequiredNoteScope(oldOwner, 1), SourceCaptureIdentity.sharedCapture(base), base, base);
            bindings.seed(start, List.of(previous));
            assertThat(store.compareAndSetExplicitStart(scope, start.intentRevision(), start.desired())).isTrue();
            var restart = store.load(scope.pipelineId()).orElseThrow();
            String hash = "b".repeat(64);
            String chain = SourceCaptureIdentity.versionedSharedChain(base, hash,
                    scope.pipelineId() + ":" + scope.stateGeneration() + ":" + restart.intentRevision());
            String id = SourceCaptureIdentity.sharedCapture(chain);
            var owner = new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain,
                    RequiredNoteOwner.Kind.CHAIN, chain, 0);
            var candidate = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, "mysql", "2.0",
                    hash, new RequiredNoteScope(owner, 1), id, chain, base);
            bindings.prepare(restart, List.of(candidate));
            var request = new CapturePreparationRequest(scope, initial.originalPipeline(), initial.originalNode(),
                    initial.sourceId(), initial.inputs(), new CapturePreparationRequest.SharedArtifact(hash, restart.intentRevision()));
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(request), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.controls().countDocuments()).isZero();

            var retained = new CapturePreparation(f.scope, CapturePreparation.Mode.SHARED_SRS, chain, id,
                    SourceCaptureIdentity.physical(source.connector(), source.config()), UUID.randomUUID().toString());
            f.controls().insertOne(MongoCapturePreparationFacts.withArtifact(MongoCapturePreparationFacts.row(retained), hash));
            assertThat(f.issue(request).preparation()).isEqualTo(retained);
            assertThat(bindings.load(scope).orElseThrow().effective()).containsExactly(previous);
            assertThat(f.controls().countDocuments()).isOne();
        });
    }

    @Test
    void aVersionedCaptureGrantRequiresTheExactPreparedRevisionAndRetainsItsArtifact() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var original = f.issue(f.request).preparation();
            var scope = f.request.pipeline();
            var store = f.configuration.intents();
            var start = store.load(scope.pipelineId()).orElseThrow();
            assertThat(store.compareAndSetExplicitStart(scope, start.intentRevision(), start.desired())).isTrue();
            var restart = store.load(scope.pipelineId()).orElseThrow();
            String hash = "b".repeat(64);
            String chain = io.tapstate.core.model.canonical.SourceCaptureIdentity.versionedSharedChain(
                    original.canonicalChainId(), hash,
                    scope.pipelineId() + ":" + scope.stateGeneration() + ":" + restart.intentRevision());
            String captureId = io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain);
            var owner = new RequiredNoteOwner(scope.bindingVersion(), "pdk.chain." + chain,
                    RequiredNoteOwner.Kind.CHAIN, chain, 0);
            var candidate = new ConnectorRunBindings.Binding("input", PipelineNode.Purpose.CAPTURE, "mysql", "2.0",
                    hash, new RequiredNoteScope(owner, 1), captureId, chain, original.canonicalChainId());

            var request = new CapturePreparationRequest(scope, f.request.originalPipeline(), f.request.originalNode(),
                    f.request.sourceId(), f.request.inputs(),
                    new CapturePreparationRequest.SharedArtifact(hash, restart.intentRevision()));
            var captures = f.configuration.capturePreparations();
            assertCode(() -> captures.issueFirstCreate(request), IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.controls().countDocuments()).isEqualTo(1);
            assertThat(captures.read(f.scope, captureId)).isEmpty();

            var bindings = store.connectorBindings();
            bindings.prepare(restart, List.of(candidate));
            var versioned = f.issue(request).preparation();
            assertThat(versioned.canonicalChainId()).isEqualTo(chain);
            assertThat(versioned.captureId()).isEqualTo(captureId);
            assertThat(f.controls().find(new Document("artifactHash", hash)).first()).isNotNull();
            assertThat(captures.read(f.scope, original.captureId())).contains(original);
            assertThat(f.issue(request).preparation()).isEqualTo(versioned);
            assertThat(f.controls().countDocuments()).isEqualTo(2);

            assertCode(() -> bindings.publish(restart), IoError.NOTE_SCOPE_UNAVAILABLE);
            var notes = f.configuration.requiredNotes();
            var required = new RequiredNoteOrigin("mysql", hash, new byte[]{3});
            assertThat(notes.prepareOrigin(candidate.notes(), required)).isEqualTo(required);
            notes.markLocalArtifactReady(candidate.notes(), required);
            bindings.publish(restart);
            bindings.complete(scope, restart.intentRevision());
            assertThat(captures.issueFirstCreate(request)).isEqualTo(new CaptureCreationResult.AlreadyIssued(versioned));

            var inputs = request.inputs();
            String sourceHash = inputs.sourceHashes().get("input");
            assertThat(captures.inspectSharedHistory(versioned, "input", sourceHash, scope.pipelineId(), inputs.pipelineHash()))
                    .isEqualTo(new CaptureSharedHistory(versioned, false));
            var previousCache = new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(), "previous-cache");
            var previous = new CapturePreparation(previousCache, versioned.mode(), versioned.chainId(),
                    versioned.captureId(), versioned.sourceIdentityHash(), UUID.randomUUID().toString());
            var historyRow = MongoCapturePreparationFacts.withArtifact(MongoCapturePreparationFacts.row(previous), hash);
            f.controls().insertOne(historyRow);
            assertThat(captures.inspectSharedHistory(versioned, "input", sourceHash, scope.pipelineId(), inputs.pipelineHash()))
                    .isEqualTo(new CaptureSharedHistory(versioned, true));
            var historyKey = new Document("_id", historyRow.get("_id"));
            f.controls().updateOne(historyKey, new Document("$set", new Document("artifactHash", "c".repeat(64))));
            assertCode(() -> captures.inspectSharedHistory(versioned, "input", sourceHash,
                    scope.pipelineId(), inputs.pipelineHash()), IoError.PIPELINE_INTENT_FENCED);

            try (var reopened = MongoConfigurationDomain.open(f.settings, scope.clusterId())) {
                assertThat(reopened.capturePreparations().read(f.scope, captureId)).contains(versioned);
                assertThat(reopened.intents().connectorBindings().load(scope).orElseThrow().effective())
                        .containsExactly(candidate);
            }
        });
    }

    @Test
    void sharedNoteLookupsRespectPipelineNodeSettingsAndTheCurrentArtifactHash() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var inherited = f.issue(f.request).preparation();
            var request = f.pipeline("overridden", CapturePreparation.Mode.SHARED_SRS, Set.of("orders"),
                    Map.of("preImage", false));
            var isolated = f.issue(request).preparation();
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var pipeline = (PipelineResource) f.configuration.artifacts().get("overridden").orElseThrow();
            String sourceHash = CanonicalHash.of(source);
            String pipelineHash = CanonicalHash.of(pipeline);
            assertThat(isolated.canonicalChainId()).isNotEqualTo(inherited.canonicalChainId());

            var notes = f.configuration.requiredNotes();
            var owner = new RequiredNoteOwner(f.scope.bindingVersion(), "pdk.chain." + isolated.chainId(),
                    RequiredNoteOwner.Kind.CHAIN, isolated.chainId(), 0);
            var origin = new RequiredNoteOrigin(source.connector(), sourceHash, new byte[]{3});
            notes.prepareOrigin(notes.open(owner), origin);
            var captures = f.configuration.capturePreparations();
            assertThat(captures.inspectSharedOrigin(f.scope, source.id(), sourceHash)).isEmpty();
            assertThat(captures.inspectSharedOrigin(f.scope, source.id(), sourceHash, pipeline.id(), pipelineHash))
                    .contains(origin);
            assertThat(captures.inspectSharedHistory(isolated, source.id(), sourceHash, pipeline.id(), pipelineHash))
                    .isEqualTo(new CaptureSharedHistory(isolated, false));
            assertCode(() -> captures.inspectSharedHistory(isolated, source.id(), sourceHash),
                    IoError.PIPELINE_INTENT_FENCED);
            String stale = "f".repeat(64);
            assertCode(() -> captures.inspectSharedOrigin(f.scope, source.id(), sourceHash, pipeline.id(), stale),
                    IoError.PIPELINE_INTENT_FENCED);
            assertCode(() -> captures.inspectSharedOrigin(f.scope, source.id(), sourceHash, null, pipelineHash),
                    IoError.PIPELINE_INTENT_FENCED);
            assertThat(f.controls().countDocuments()).isEqualTo(2);
        });
    }

    @Test
    void legacyRoutingRequiresTheNamedMembershipAndRejectsOrphanedProgress() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var created = f.preparations().createFirst(f.issue(f.request));
            var original = f.request.pipeline();
            var key = new SrsConsumerKey(created.preparation().chainId(), original.pipelineId(), f.request.sourceId());
            var context = new SrsConsumerContext(key, original.stateGeneration());
            var consumers = f.domain.runtimeSrs(f.scope, ACTIVE).consumers();

            assertThat(consumers.findMembership(key)).isEmpty();
            var member = consumers.attach(context, 0, Set.of("orders"), f.request.originalPipeline()).orElseThrow();
            assertThat(consumers.findMembership(key)).contains(member);
            assertThat(consumers.findMembership(new SrsConsumerKey(key.miningChainId(), "newcomer", key.sourceId()))).isEmpty();

            var rows = SystemCollections.SRS_CONSUMERS.on(f.cache);
            assertThat(rows.deleteOne(new Document("_id.consumer", key.consumerId())).getDeletedCount()).isOne();
            assertCode(() -> consumers.findMembership(key), IoError.SRS_CONSUMER_UNAVAILABLE);
        });
    }

    @Test
    void sharedHistoryInspectionRejectsAConflictingPriorPhysicalIdentity() {
        sharedHistoryInspectionRefusesConflictingOrIncompleteFactsWithoutRepair("physical");
    }

    @Test
    void sharedHistoryInspectionRejectsMissingNoteScope() {
        sharedHistoryInspectionRefusesConflictingOrIncompleteFactsWithoutRepair("missing-notes");
    }

    @ParameterizedTest @ValueSource(strings = {"source", "preparation", "missing-current"})
    void sharedHistoryInspectionRefusesConflictingOrIncompleteFactsWithoutRepair(String damage) {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var original = f.issue(f.request).preparation();
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var inspected = original;
            String sourceHash = CanonicalHash.of(source);
            switch (damage) {
                case "source" -> sourceHash = "f".repeat(64);
                case "preparation" -> inspected = new CapturePreparation(original.scope(), original.mode(), original.chainId(),
                        original.captureId(), original.sourceIdentityHash(), UUID.randomUUID().toString());
                case "physical" -> f.controls().insertOne(MongoCapturePreparationFacts.row(new CapturePreparation(
                        new CacheBusinessScope(f.scope.clusterId(), f.scope.bindingVersion(), "previous-cache"),
                        original.mode(), original.chainId(), original.captureId(), "mc-" + "f".repeat(64), UUID.randomUUID().toString())));
                case "missing-current" -> f.controls().deleteOne(new Document("_id", MongoCapturePreparationFacts.id(original.scope(), original.captureId())));
                case "missing-notes" -> SystemCollections.PDK_NOTE_SCOPES.on(f.config).deleteOne(new Document("ownerKind", "CHAIN"));
                default -> throw new AssertionError(damage);
            }
            var fixed = inspected; var hash = sourceHash;
            var rows = f.controls().find().into(new ArrayList<>()); var before = f.snapshot();
            assertThatThrownBy(() -> f.configuration.capturePreparations().inspectSharedHistory(fixed, source.id(), hash))
                    .isInstanceOf(TapstateException.class);
            assertThat(f.controls().find().into(new ArrayList<>())).isEqualTo(rows);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void losingAllCaptureRowsCannotRelabelRetainedSharedNotesAsAFreshCreation() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            f.issue(f.request);
            var notes = SystemCollections.PDK_NOTE_SCOPES.on(f.config).find(new Document("ownerKind", "CHAIN")).first();
            assertThat(notes).isNotNull(); f.controls().deleteMany(new Document());
            var before = f.snapshot();
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(f.request), IoError.NOTE_SCOPE_UNAVAILABLE);
            assertThat(f.controls().countDocuments()).isZero();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).find(new Document("ownerKind", "CHAIN")).first()).isEqualTo(notes);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @ParameterizedTest @EnumSource(CapturePreparation.Mode.class)
    void firstCreationBindsModeAndOriginalScopeWhileSnapshotAndDirectCreateNoSrsRoot(CapturePreparation.Mode mode) {
        withFixture(mode,f -> {
            var grant=f.issue(f.request);var original=grant.preparation();assertThat(original.mode()).isEqualTo(mode);
            assertThat(f.configuration.capturePreparations().read(f.scope,original.captureId())).contains(original);
            var state=f.preparations().createFirst(grant);assertThat(state.preparation()).isEqualTo(original);assertThat(state.claim().claimGeneration()).isEqualTo(1);
            assertThat(state.chain().isPresent()).isEqualTo(mode==CapturePreparation.Mode.SHARED_SRS);
            assertThat(f.claims().read(new WorkloadClaimKey(f.scope.clusterId(),WorkloadClaimType.CAPTURE,original.captureId())).orElseThrow().leased()).isFalse();
            var acquired=f.claims().acquire(state.claim().key(),OWNER,1,TTL);assertThat(acquired.acquired()).isTrue();assertThat(acquired.claim().claimGeneration()).isEqualTo(2);
            var renewed=f.claims().renew(acquired.claim(),TTL).orElseThrow();assertThat(renewed.claimGeneration()).isEqualTo(2);
            assertThat(f.preparations().load(original).claim()).isEqualTo(WorkloadClaimFence.from(renewed));
            assertThat(SystemCollections.SRS_CHAINS.on(f.cache).countDocuments()).isEqualTo(mode==CapturePreparation.Mode.SHARED_SRS?1:0);
            assertThat(SystemCollections.SRS_MODELS.on(f.cache).countDocuments()).isZero();assertThat(SystemCollections.SRS_EVENTS.on(f.cache).countDocuments()).isZero();
            assertCode(() -> f.preparations().createFirst(grant),IoError.PIPELINE_INTENT_FENCED);
        });
    }
    @ParameterizedTest @EnumSource(CapturePreparation.Mode.class)
    void knownIssuedGrantCannotBeReissuedAfterCompleteClaimHistoryLoss(CapturePreparation.Mode mode) {
        withFixture(mode,f -> {
            var grant=f.issue(f.request);var original=grant.preparation();var state=f.preparations().createFirst(grant);
            var claim=f.claims().acquire(state.claim().key(),OWNER,1,TTL).claim();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache).deleteOne(new Document("_id",MongoWorkloadClaimStore.id(claim.key())));
            var before=f.snapshot();assertThat(f.configuration.capturePreparations().issueFirstCreate(f.request)).isEqualTo(new CaptureCreationResult.AlreadyIssued(original));
            assertCode(() -> f.claims().acquire(claim.key(),OWNER,1,TTL),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> f.preparations().load(original),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    private record Unopened(MongoCaptureStatePreparations.Creation grant, WorkloadClaim old, RequiredNoteScope notes) {}

    private static Unopened reserveUnopened(Fixture f, String id) {
        var request = f.pipeline(id, CapturePreparation.Mode.SHARED_SRS, Set.of("orders"), Map.of(), AT.toString());
        var grant = (MongoCaptureStatePreparations.Creation) f.issue(request);
        var first = f.preparations().createFirst(grant);
        var owner = f.claims().acquire(first.claim().key(), OWNER, 1, TTL).claim();
        var context = new SrsConsumerContext(new SrsConsumerKey(first.preparation().chainId(), id, "input"), 1);
        var consumers = f.domain.srs(f.scope, ACTIVE).consumers();
        assertThat(consumers.attach(context, 0, Set.of("orders"), request.originalPipeline())).isPresent();
        var token = f.configuration.requiredNotes().open(MongoCaptureCancellation.owner(first.preparation()));
        assertThat(f.claims().release(owner)).isTrue();
        return new Unopened(grant, owner, token);
    }

    @ParameterizedTest @ValueSource(strings={"before-cache", "lost-reply", "missing-receipt", "wrong-receipt"})
    void lateWindowCancellationResumesOnlyFromExactFacts(String mode) {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var original = reserveUnopened(f, "late");
            var pending = original.grant().cancellation(WorkloadClaimFence.from(original.old()));
            var cache = (MongoCaptureCachePreparations) f.preparations();
            cache.checkUnopened(pending);
            ((MongoCaptureStatePreparations) f.configuration.capturePreparations()).beginCancellation(pending);
            if (!mode.equals("before-cache")) cache.removeUnopened(pending);
            var receipts = SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS.on(f.cache);
            try (var reopened = MongoConfigurationDomain.open(f.settings, "cluster-a");
                    var restarted = MongoCacheDomain.connect(f.connection, Duration.ofSeconds(5), "resume-cancellation")) {
                var startup = restarted.capturePreparations(f.scope, ACTIVE);
                assertThatThrownBy(() -> reopened.requiredNotes().prepareSharedOrigin(original.notes(),
                        new RequiredNoteOrigin("mysql", "a".repeat(64), new byte[]{1}))).isInstanceOf(TapstateException.class);
                if (mode.endsWith("receipt")) {
                    if (mode.equals("missing-receipt")) assertThat(receipts.deleteOne(pending.receipt()).getDeletedCount()).isOne();
                    else assertThat(receipts.updateOne(pending.receipt(), new Document("$set", new Document("digest", "a".repeat(64)))).getModifiedCount()).isOne();
                    assertThatThrownBy(() -> MongoCaptureCancellation.readForStartup(reopened.capturePreparations(), startup, f.scope, pending.birth().captureId())).isInstanceOf(TapstateException.class);
                    assertThat(f.controls().countDocuments()).isOne();
                    return;
                }
                assertThat(MongoCaptureCancellation.readForStartup(reopened.capturePreparations(), startup, f.scope, pending.birth().captureId())).isEmpty();
                assertThat(receipts.find().first()).isEqualTo(pending.receipt());
                assertThat(f.captureRows()).isEmpty();
                assertThat(f.controls().countDocuments()).isZero();
                assertCode(() -> f.preparations().createFirst(original.grant()), IoError.PIPELINE_INTENT_FENCED);
            }
        });
    }

    @Test void delayedCancellationRetriesPreserveTheNextReservation() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var first = reserveUnopened(f, "late");
            var pending = first.grant().cancellation(WorkloadClaimFence.from(first.old()));
            var config = (MongoCaptureStatePreparations) f.configuration.capturePreparations();
            var cache = (MongoCaptureCachePreparations) f.preparations();
            cache.checkUnopened(pending);
            config.beginCancellation(pending);
            cache.removeUnopened(pending);

            // Startup completes the interrupted cancellation before the original caller retries.
            var capture = pending.birth().captureId();
            assertThat(MongoCaptureCancellation.readForStartup(config, cache, f.scope, capture)).isEmpty();
            var next = reserveUnopened(f, "next");
            var before = f.snapshot();
            assertCode(() -> cache.removeUnopened(pending), IoError.WORKLOAD_CLAIM_FENCED);
            config.completeCancellation(pending);
            assertThat(MongoCaptureCancellation.readForStartup(config, cache, f.scope, capture))
                    .contains(next.grant().preparation());
            assertThat(f.configuration.requiredNotes().open(next.notes().owner())).isEqualTo(next.notes());
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @ParameterizedTest @ValueSource(strings={"owner", "member", "origin", "progress"})
    void cancellationCannotEraseChangedAuthorityOrProgress(String change) {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var original = reserveUnopened(f, "late");
            var pending = original.grant().cancellation(WorkloadClaimFence.from(original.old()));
            var cache = (MongoCaptureCachePreparations) f.preparations();
            cache.checkUnopened(pending);
            var config = (MongoCaptureStatePreparations) f.configuration.capturePreparations();
            if (change.equals("origin")) {
                var origin = new RequiredNoteOrigin("mysql", "a".repeat(64), new byte[]{1});
                var notes = f.configuration.requiredNotes();
                notes.prepareSharedOrigin(original.notes(), origin);
                assertCode(() -> config.beginCancellation(pending), IoError.NOTE_SCOPE_UNAVAILABLE);
                assertThat(notes.origin(original.notes())).isEqualTo(origin);
            } else {
                config.beginCancellation(pending);
                if (change.equals("owner")) {
                    assertThat(f.claims().acquire(original.old().key(), OWNER, 1, TTL).acquired()).isTrue();
                } else if (change.equals("member")) {
                    var peer = f.pipeline("peer", CapturePreparation.Mode.SHARED_SRS, Set.of("customers"));
                    var context = new SrsConsumerContext(new SrsConsumerKey(pending.birth().chainId(), "peer", "input"), 1);
                    assertThat(f.domain.srs(f.scope, ACTIVE).consumers()
                            .attach(context, 0, Set.of("customers"), peer.originalPipeline())).isPresent();
                } else {
                    var request = original.grant().request();
                    var context = new SrsConsumerContext(new SrsConsumerKey(pending.birth().chainId(), "late", "input"), 1);
                    assertThat(f.domain.srs(f.scope, ACTIVE).consumers().startReadingAfter(
                            context, 1, 0, Map.of("orders", -1L), request.originalPipeline())).isTrue();
                }
                var before = f.snapshot();
                assertCode(() -> cache.removeUnopened(pending), IoError.WORKLOAD_CLAIM_FENCED);
                assertThat(f.snapshot()).isEqualTo(before);
            }
            assertThat(f.controls().countDocuments()).isOne();
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).countDocuments(new Document("ownerKind", "CHAIN"))).isOne();
            assertThat(SystemCollections.CACHE_CAPTURE_CANCELLATION_RECEIPTS.on(f.cache).countDocuments()).isZero();
            assertThat(f.captureRows()).hasSize(1);
        });
    }

    @Test void cancelledWritersCannotReleaseOrChangeTheNextReadersCapture() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var first = reserveUnopened(f, "late");
            var stale = WorkloadClaimFence.from(first.old());
            MongoCaptureCancellation.cancel(f.configuration.capturePreparations(), f.preparations(), first.grant(), stale);
            var next = reserveUnopened(f, "lateAgain");
            assertThat(next.notes().generation()).isGreaterThan(first.notes().generation());
            MongoCaptureCancellation.cancel(f.configuration.capturePreparations(), f.preparations(),
                    next.grant(), WorkloadClaimFence.from(next.old()));
            var peer = f.pipeline("peer", CapturePreparation.Mode.SHARED_SRS, Set.of("customers"));
            var second = f.preparations().createFirst(f.issue(peer));
            assertThat(second.preparation().preparationId()).isNotEqualTo(first.grant().preparation().preparationId());
            assertThat(second.claim().key()).isEqualTo(stale.key());
            var current = f.claims().acquire(stale.key(), OWNER, 1, TTL).claim();
            assertThat(current.claimGeneration()).isGreaterThan(next.old().claimGeneration());
            var notes = f.configuration.requiredNotes();
            var token = notes.open(first.notes().owner());
            assertThat(token.generation()).isGreaterThan(next.notes().generation());
            var origin = new RequiredNoteOrigin("mysql", "a".repeat(64), new byte[]{1});
            assertCode(() -> notes.prepareSharedOrigin(first.notes(), origin), IoError.NOTE_SCOPE_UNAVAILABLE);
            assertThat(notes.originIfPresent(token)).isEmpty();
            var chains = f.domain.runtimeSrs(f.scope, ACTIVE).chains();
            String chain = second.preparation().chainId();
            assertThatThrownBy(() -> chains.requestTables(chain, Set.of("orders"), stale)).isInstanceOf(TapstateException.class);
            assertThat(chains.load(chain).orElseThrow().requestedTables()).isEmpty();
            assertThat(f.claims().release(first.old())).isFalse();
            assertThat(f.claims().read(stale.key()).orElseThrow().leased()).isTrue();
            assertThat(notes.prepareSharedOrigin(token, origin)).isEqualTo(origin);
        });
    }

    @Test void twoIndependentConfigClientsIssueOneGrantForTheSameSharedCapture() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            try(var second=MongoConfigurationDomain.open(f.settings,"cluster-a");var pool=Executors.newFixedThreadPool(2)) {
                var start=new CountDownLatch(1);var one=pool.submit(() -> {start.await();return f.configuration.capturePreparations().issueFirstCreate(f.request);});
                var two=pool.submit(() -> {start.await();return second.capturePreparations().issueFirstCreate(f.request);});start.countDown();
                var results=List.of(one.get(20,TimeUnit.SECONDS),two.get(20,TimeUnit.SECONDS));
                assertThat(results).filteredOn(CaptureCreationResult.Issued.class::isInstance).hasSize(1);assertThat(results).filteredOn(CaptureCreationResult.AlreadyIssued.class::isInstance).hasSize(1);
                assertThat(f.controls().countDocuments()).isEqualTo(1);
                var issued=(CaptureCreationResult.Issued)results.stream().filter(CaptureCreationResult.Issued.class::isInstance).findFirst().orElseThrow();
                assertThat(f.preparations().createFirst(issued.creation()).chain()).isPresent();
            }
        });
    }
    @Test void anotherPipelineUsesTheSameSharedGrantButDirectContractsRemainPrivate() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var first=f.issue(f.request);var b=f.pipeline("independent",CapturePreparation.Mode.SHARED_SRS,Set.of("customers"));
            assertThat(f.configuration.capturePreparations().issueFirstCreate(b)).isEqualTo(new CaptureCreationResult.AlreadyIssued(first.preparation()));
            f.preparations().createFirst(first);assertThat(f.preparations().load(first.preparation()).chain()).isPresent();
            assertThat(f.controls().countDocuments()).isEqualTo(1);
        });
        withFixture(CapturePreparation.Mode.DIRECT,f -> {
            var first=f.issue(f.request);var b=f.issue(f.pipeline("independent",CapturePreparation.Mode.DIRECT,Set.of("orders")));
            assertThat(first.preparation().captureId()).isNotEqualTo(b.preparation().captureId());
            f.preparations().createFirst(first);f.preparations().createFirst(b);assertThat(f.controls().countDocuments()).isEqualTo(2);
        });
    }
    @Test void configCommitWithoutDeliveredGrantLeavesStrictUnknownHistory() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var guard=f.configuration.capturePreparations().guardedBy(() -> {if(f.controls().countDocuments()>0)throw fenced();});
            assertCode(() -> guard.issueFirstCreate(f.request),IoError.WORKLOAD_CLAIM_FENCED);
            var raw=f.controls().find().first();assertThat(raw).isNotNull();var original=MongoCapturePreparationFacts.decode(raw);
            assertThat(f.configuration.capturePreparations().issueFirstCreate(f.request)).isEqualTo(new CaptureCreationResult.AlreadyIssued(original));
            assertCode(() -> f.preparations().load(original),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertThat(f.captureRows()).isEmpty();
        });
    }
    @Test void losingOriginalGuardConsumesTheInvocationAndDoesNotCreateCacheHistory() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var active=new AtomicBoolean(true);var issuer=f.configuration.capturePreparations().guardedBy(() -> {if(!active.get())throw fenced();});
            var grant=((CaptureCreationResult.Issued)issuer.issueFirstCreate(f.request)).creation();active.set(false);
            assertCode(() -> f.preparations().createFirst(grant),IoError.WORKLOAD_CLAIM_FENCED);active.set(true);
            assertCode(() -> f.preparations().createFirst(grant),IoError.PIPELINE_INTENT_FENCED);assertThat(f.captureRows()).isEmpty();
        });
    }
    @Test void wrongCacheTargetConsumesTheGrantBeforeAnyCacheIo() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var grant=f.issue(f.request);String name="wrong_capture_"+UUID.randomUUID().toString().replace("-","");
            var connection=new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,CACHE.getReplicaSetUrl(name),name,null);
            try(var other=MongoCacheDomain.connect(connection,Duration.ofSeconds(5),"wrong-target")) {
                assertCode(() -> other.capturePreparations(f.scope,ACTIVE).createFirst(grant),IoError.PIPELINE_INTENT_FENCED);
                assertCode(() -> f.preparations().createFirst(grant),IoError.PIPELINE_INTENT_FENCED);
                assertThat(f.cacheAdmin.getDatabase(name).listCollectionNames().into(new ArrayList<>())).isEmpty();
            }finally{f.cacheAdmin.getDatabase(name).drop();}
            assertThat(f.captureRows()).isEmpty();
        });
    }
    @Test void aFabricatedDtoNeverCallsAnyGrantAccessor() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var called=new AtomicInteger();FirstCaptureCreation fake=new FirstCaptureCreation(){
                public CapturePreparation preparation(){called.incrementAndGet();return null;}public CapturePreparationRequest request(){called.incrementAndGet();return null;}public String retention(){called.incrementAndGet();return null;}
                public void consume(){called.incrementAndGet();}public void requireActive(){called.incrementAndGet();}
            };
            assertCode(() -> f.preparations().createFirst(fake),IoError.PIPELINE_INTENT_FENCED);assertThat(called).hasValue(0);assertThat(f.captureRows()).isEmpty();
        });
    }
    @Test void aConfirmedCacheInsertFollowedByGuardLossRollsBackClaimChainAndOriginalProofs() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var grant=f.issue(f.request);var before=f.snapshot();
            try(var witness=new MongoCommandWitness(CACHE.getReplicaSetUrl(),f.cache.getName(),"insert","workload_claims")) {
                var store=new MongoCaptureCachePreparations(witness.client,witness.database,f.scope,MongoStorageBindingStore.targetFingerprint(f.connection),witness::refuseAfterCommand,MongoRateHistoryStore.DEFAULT_RETENTION);
                assertCode(() -> store.createFirst(grant),IoError.CACHE_BUSINESS_FENCED);witness.requireCommand();
            }
            assertThat(f.snapshot()).isEqualTo(before);assertCode(() -> f.preparations().load(grant.preparation()),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
        });
    }
    @Test void losingSrsRootCannotUseTheRetainedClaimToRecreateTheRoot() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var grant=f.issue(f.request);var original=grant.preparation();var first=f.preparations().createFirst(grant);var claim=f.claims().acquire(first.claim().key(),OWNER,1,TTL).claim();
            SystemCollections.SRS_CHAINS.on(f.cache).deleteMany(new Document());var before=f.snapshot();
            assertCode(() -> f.preparations().load(original),IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertCode(() -> f.domain.srs(f.scope,ACTIVE).chains().prepare(original.chainId(),null,WorkloadClaimFence.from(claim)),IoError.SRS_CHECKPOINT_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }

    @Test void firstCaptureRejectsAnOrphanedSrsModelBeforeCreatingClaimOrChain() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var grant = f.issue(f.request);
            var original = grant.preparation();
            SystemCollections.SRS_MODELS.on(f.cache).insertOne(
                    new Document("_id", new Document("chain", original.chainId()).append("fixture", "orphan")));
            var before = f.snapshot();
            assertCode(() -> f.preparations().createFirst(grant), IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            assertThat(f.captureRows()).isEmpty();
            assertThat(SystemCollections.SRS_CHAINS.on(f.cache).countDocuments()).isZero();
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    @ParameterizedTest @ValueSource(strings={"formatVersion","mode","preparationId","unknown"})
    void malformedConfigFactsAreNotDefaultedOrReissued(String field) {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var grant=f.issue(f.request);var prep=grant.preparation();Object value=field.equals("formatVersion")?1L:"damaged";
            f.controls().updateOne(new Document(),new Document("$set",new Document(field,value)));var before=f.controls().find().first();
            assertCode(() -> f.configuration.capturePreparations().read(f.scope,prep.captureId()),IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(f.request),IoError.DOCUMENT_UNREADABLE);assertThat(f.controls().find().first()).isEqualTo(before);
        });
    }
    @Test void configurationIssuanceUsesRetainedFactsWithoutAuditingCatalog() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var historyIndex = SystemCollections.CAPTURE_PREPARATIONS.indexes().getFirst();
            f.controls().dropIndex(historyIndex.indexName());
            var sourceIndex = SystemCollections.SOURCES.indexes().getFirst();
            SystemCollections.SOURCES.on(f.config).dropIndex(sourceIndex.indexName());
            var indexes = f.controls().listIndexes().into(new ArrayList<>());
            FirstCaptureCreation grant;
            try (var measurement = MongoHttpDiagnosticsScope.open()) {
                grant = f.issue(f.request);
                var snapshot = measurement.snapshot();
                assertThat(snapshot).containsEntry("complete", true);
                var groups = (List<?>) snapshot.get("mongo_groups");
                assertThat(groups).noneSatisfy(group ->
                        assertThat(((Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
                assertThat(groups).anySatisfy(group ->
                        assertThat(((Map<?, ?>) group).get("command")).isEqualTo("commitTransaction"));
            }
            assertThat(f.configuration.capturePreparations().issueFirstCreate(f.request))
                    .isEqualTo(new CaptureCreationResult.AlreadyIssued(grant.preparation()));
            assertThat(f.controls().listIndexes().into(new ArrayList<>())).isEqualTo(indexes);
            assertThat(MongoStructureInspection.inspect(f.config,
                    MongoStructureInspection.namespaces(List.of(SystemCollections.CAPTURE_PREPARATIONS),
                            List.of(SystemCollections.CAPTURE_PREPARATIONS), Duration.ofDays(15)),
                    new MongoReadBudget(Duration.ofSeconds(5)))).anySatisfy(difference -> {
                        assertThat(difference.problem()).isEqualTo(MongoStructureInspection.Problem.INDEX_MISSING);
                        assertThat(difference.index()).isEqualTo(historyIndex.indexName());
                    });
        });
    }

    @Test void ordinaryIssuanceWithMissingHistoryUsesMongoWriteSemantics() {
        withFixture(CapturePreparation.Mode.DIRECT, f -> {
            var previous = f.issue(f.request).preparation();
            f.controls().drop();
            var issued = f.issue(f.request).preparation();
            assertThat(issued.captureId()).isEqualTo(previous.captureId());
            assertThat(issued.preparationId()).isNotEqualTo(previous.preparationId());
            assertThat(f.controls().countDocuments()).isEqualTo(1);
        });
    }

    @Test void cacheFirstCreationRechecksOnlyTheNamespaceThatFailed() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var grant = f.issue(f.request);
            var chain = SystemCollections.SRS_CHAINS.collectionName();
            SystemCollections.SRS_CHAINS.on(f.cache).drop();
            f.cache.createView(chain, "unrelated_fixture", List.of());
            try (var measurement = MongoHttpDiagnosticsScope.open()) {
                assertThatThrownBy(() -> f.preparations().createFirst(grant))
                        .isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.STORE_UNAVAILABLE);
                            assertThat(error.args().get("detail").toString())
                                    .contains(f.cache.getName() + "." + chain, "COLLECTION_TYPE");
                        });
                var groups = (List<?>) measurement.snapshot().get("mongo_groups");
                assertThat(groups.stream().map(row -> (String) ((Map<?, ?>) row).get("command"))
                        .filter(command -> command.startsWith("list") || command.equals("abortTransaction")))
                        .containsExactly("abortTransaction", "listCollections");
                assertThat(groups).anySatisfy(group -> {
                    var command = (Map<?, ?>) group;
                    assertThat(command.get("command")).isEqualTo("listCollections");
                    assertThat(command.get("started")).isEqualTo(1L);
                });
            }
            assertThat(f.captureRows()).isEmpty();
        });
    }

    @Test void ordinaryIssuanceDoesNotAdoptAChangedSource() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().save(new SourceResource(source.id(),source.metadata(),source.connector(),Map.of("host","new-server"),source.mode(),source.tables(),source.srs(),source.experimental()));
            assertThatThrownBy(() -> f.configuration.capturePreparations().issueFirstCreate(f.request)).isInstanceOf(TapstateException.class);assertThat(f.controls().countDocuments()).isZero();
        });
    }
    @ParameterizedTest @EnumSource(value=CapturePreparation.Mode.class,names={"DIRECT","SNAPSHOT_ONLY"})
    void ordinarySrsPrepareCannotCreateARootForNonSharedCapture(CapturePreparation.Mode mode) {
        withFixture(mode,f -> {
            var first=f.preparations().createFirst(f.issue(f.request));
            var live=WorkloadClaimFence.from(f.claims().acquire(first.claim().key(),OWNER,1,TTL).claim());
            var before=f.snapshot();
            assertCode(() -> f.domain.srs(f.scope,ACTIVE).chains().prepare("unrelated-chain",null,live),IoError.SRS_CHECKPOINT_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    @Test void ordinarySrsPrepareCannotCreateAnotherRootWithTheSameSharedClaim() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var first=f.preparations().createFirst(f.issue(f.request));
            var live=WorkloadClaimFence.from(f.claims().acquire(first.claim().key(),OWNER,1,TTL).claim());
            assertCode(() -> f.domain.srs(f.scope,ACTIVE).chains().prepare("unrelated-chain",null,live),IoError.SRS_CHECKPOINT_UNPROVEN);
        });
    }
    @ParameterizedTest @ValueSource(strings={"mode","chain","sourceIdentityHash"})
    void issuedConfigIdentityMustMatchTheFreshlyVerifiedCapture(String field) {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            f.issue(f.request);
            Object value=switch(field){case "mode" -> "DIRECT";case "chain" -> OperatorStateText.encode("different-chain");default -> "mc-"+"a".repeat(64);};
            f.controls().updateOne(new Document(),new Document("$set",new Document(field,value)));
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(f.request),IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
            assertThat(f.controls().countDocuments()).isEqualTo(1);
        });
    }
    @ParameterizedTest @ValueSource(booleans = {false, true})
    void normalizedSharedKeyConflictRequiresAValidReservation(boolean previousCache) {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var other = new SourceResource(source.id(), null, source.connector(), Map.of("host", "server-b", "preImage", true),
                    source.mode(), source.tables(), new Srs("asserted-key", null, null, null, true), null);
            f.configuration.artifacts().save(other);
            var request = f.pipeline("right", CapturePreparation.Mode.SHARED_SRS, Set.of("orders"), Map.of("preImage", true));
            var pipeline = (PipelineResource) f.configuration.artifacts().get("right").orElseThrow();
            var chain = PipelineSourceConfig.chain(pipeline, other);
            var scope = previousCache ? new CacheBusinessScope(f.scope.clusterId(), f.scope.bindingVersion(), "previous") : f.scope;
            var original = new CapturePreparation(scope, CapturePreparation.Mode.SHARED_SRS, chain,
                    SourceCaptureIdentity.sharedCapture(chain), SourceCaptureIdentity.physical(source.connector(), source.config()),
                    UUID.randomUUID().toString());
            var row = MongoCapturePreparationFacts.row(original);
            f.controls().insertOne(row);
            var captures = f.configuration.capturePreparations();
            Runnable inspect = () -> captures.inspectSharedOrigin(f.scope, other.id(), CanonicalHash.of(other),
                    pipeline.id(), CanonicalHash.of(pipeline));
            assertCode(() -> captures.inspectSharedOrigin(f.scope, other.id(), CanonicalHash.of(other)), IoError.PIPELINE_INTENT_FENCED);
            assertCode(inspect, IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
            assertThatThrownBy(() -> captures.issueFirstCreate(request)).isInstanceOfSatisfying(TapstateException.class, error -> {
                assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                assertThat(error.args()).containsExactlyInAnyOrderEntriesOf(Map.of(
                        "source", other.id(), "capture", original.captureId(), "pipelines", pipeline.id()));
                assertThat(error.getCause()).isNull();
            });
            assertThat(f.controls().countDocuments()).isOne();
            assertThat(f.controls().find().first()).isEqualTo(row);
            assertCode(() -> captures.issueForStartup(request, chain), IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
            assertThat(f.controls().find().first()).isEqualTo(row);
            f.controls().updateOne(new Document(), new Document("$set", new Document("sourceIdentityHash", "invalid")));
            assertCode(inspect, IoError.DOCUMENT_UNREADABLE);
            var damaged = f.controls().find().first();
            assertCode(() -> captures.issueFirstCreate(request), IoError.DOCUMENT_UNREADABLE);
            assertCode(() -> captures.issueForStartup(request, chain), IoError.DOCUMENT_UNREADABLE);
            assertThat(f.controls().countDocuments()).isOne();
            assertThat(f.controls().find().first()).isEqualTo(damaged);
        });
    }

    @Test void concurrentNormalizedSubscriptionsRejectOnlyTheOtherPhysicalSource() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var key = new Srs("asserted-key", null, null, null, true);
            var requests = new ArrayList<CapturePreparationRequest>();
            for (String id : List.of("west", "east")) {
                f.configuration.artifacts().create(new SourceResource(id, null, "mysql",
                        Map.of("host", id, "preImage", true), SourceMode.CDC, List.of(TableRef.literal("orders")), key, null));
                requests.add(f.pipeline("reader_" + id, CapturePreparation.Mode.SHARED_SRS, Set.of("orders"),
                        Map.of("preImage", true), null, id));
            }
            try (var second = MongoConfigurationDomain.open(f.settings, "cluster-a"); var pool = Executors.newFixedThreadPool(2)) {
                var start = new CyclicBarrier(2);
                var results = new ArrayList<Future<CaptureCreationResult>>();
                for (var request : requests) {
                    var store = results.isEmpty() ? f.configuration.capturePreparations() : second.capturePreparations();
                    results.add(pool.submit(() -> {
                        start.await(20, TimeUnit.SECONDS);
                        return store.issueFirstCreate(request);
                    }));
                }
                int grants = 0;
                for (int i = 0; i < results.size(); i++) {
                    var request = requests.get(i);
                    try {
                        assertThat(results.get(i).get(30, TimeUnit.SECONDS)).isInstanceOf(CaptureCreationResult.Issued.class);
                        grants++;
                    } catch (ExecutionException failure) {
                        assertThat(failure.getCause()).isInstanceOfSatisfying(TapstateException.class, error -> {
                            assertThat(error.code()).isEqualTo(IoError.SHARED_CAPTURE_SETTINGS_CONFLICT);
                            assertThat(error.args()).containsEntry("source", request.sourceId())
                                    .containsEntry("pipelines", request.pipeline().pipelineId());
                        });
                    }
                }
                assertThat(grants).isOne();
                assertThat(f.controls().countDocuments()).isOne();
            }
        });
    }

    @Test void twoPhysicalSourcesCannotShareTheSameExplicitCaptureKey() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            f.configuration.artifacts().save(new SourceResource(source.id(),source.metadata(),source.connector(),source.config(),source.mode(),source.tables(),new Srs("asserted-key",null,null,null,true),null));
            var left=f.pipeline("left",CapturePreparation.Mode.SHARED_SRS,Set.of("orders"));var original=f.issue(left).preparation();
            f.changeSource();var right=f.pipeline("right",CapturePreparation.Mode.SHARED_SRS,Set.of("orders"));
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(right),IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
            assertCode(() -> f.configuration.capturePreparations().issueForStartup(right, original.canonicalChainId()),
                    IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
            assertThat(f.configuration.capturePreparations().read(f.scope,original.captureId())).contains(original);
            assertThat(f.controls().countDocuments()).isEqualTo(1);
        });
    }
    @ParameterizedTest @EnumSource(value=CapturePreparation.Mode.class,names={"SHARED_SRS","SNAPSHOT_ONLY"})
    void firstCacheCreationMustUseTheOriginalPipelineSelection(CapturePreparation.Mode mode) {
        withFixture(mode,f -> {
            var input=f.inputs(Set.of("customers"));
            var alternate=new CapturePreparationRequest(f.request.pipeline(),f.request.originalPipeline(),f.node,"input",input);
            var grant=f.issue(alternate);var before=f.snapshot();
            assertCode(() -> f.preparations().createFirst(grant),IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
            assertCode(() -> f.preparations().createFirst(grant),IoError.PIPELINE_INTENT_FENCED);
        });
    }
    @ParameterizedTest @EnumSource(value=CapturePreparation.Mode.class,names={"SHARED_SRS","SNAPSHOT_ONLY"})
    void firstCacheCreationMustUseTheOriginalPipelineSourceHash(CapturePreparation.Mode mode) {
        withFixture(mode,f -> {
            f.changeSource();
            var alternate=new CapturePreparationRequest(f.request.pipeline(),f.request.originalPipeline(),f.node,"input",f.inputs(Set.of("orders")));
            var grant=f.issue(alternate);var before=f.snapshot();
            assertCode(() -> f.preparations().createFirst(grant),IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN);
            assertThat(f.snapshot()).isEqualTo(before);
        });
    }
    @ParameterizedTest @ValueSource(strings={"source","mapping"})
    void aConfigChangeAfterSnapshotValidationCannotCommitAStaleFirstGrant(String change) {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var applied=new AtomicBoolean();var failure=new AtomicReference<Throwable>();var pending=ConcurrentHashMap.<Integer>newKeySet();
            var witness=new CommandListener(){
                public void commandStarted(CommandStartedEvent event){
                    if (!event.getDatabaseName().equals(f.config.getName())) return;
                    var command = event.getCommand();
                    boolean sourceRead = event.getCommandName().equals("find") && command.getString("find").getValue().equals("sources");
                    boolean joinedSourceRead = event.getCommandName().equals("aggregate") && command.getArray("pipeline").stream()
                            .map(org.bson.BsonValue::asDocument).filter(stage -> stage.containsKey("$lookup"))
                            .anyMatch(stage -> stage.getDocument("$lookup").getString("as").getValue().equals("sources"));
                    if (sourceRead || joinedSourceRead) pending.add(event.getRequestId());
                }
                public void commandSucceeded(CommandSucceededEvent event){
                    if(!pending.remove(event.getRequestId()) || event.getResponse().getDocument("cursor").getArray("firstBatch").isEmpty() || !applied.compareAndSet(false,true))return;
                    try {
                        if(change.equals("source"))f.changeSource();
                        else {
                            var intent=f.configuration.intents().load("flow").orElseThrow();
                            f.configuration.rebuilds().begin(new PipelineRebuildRequest("confirmed-rebuild",intent,f.request.originalPipeline(),0,f.request.inputs()));
                        }
                    }catch(Throwable thrown){failure.set(thrown);}
                }
            };
            try(var client=MongoClients.create(MongoClientSettings.builder().applyConnectionString(new ConnectionString(CONFIG.getReplicaSetUrl())).addCommandListener(witness).build())) {
                var database=client.getDatabase(f.config.getName());
                var material=SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getString("material");
                var cipher=SourceConfigCipherProvider.fixed(new SourceConfigCipher(Base64.getUrlDecoder().decode(material)));
                var bindings=new MongoStorageBindingStore(client,database,cipher);
                var store=new MongoCaptureStatePreparations(client,database,"cluster-a",bindings,new MongoConfigurationArtifactStore(client,database,cipher),ACTIVE);
                assertCode(() -> store.issueFirstCreate(f.request),IoError.PIPELINE_INTENT_FENCED);
                assertThat(failure.get()).isNull();assertThat(applied).isTrue();assertThat(f.controls().countDocuments()).isZero();
            }
        });
    }
    @ParameterizedTest @EnumSource(CapturePreparation.Mode.class)
    void onlyTheWinningSharedCaptureReservesNecessaryChainNotes(CapturePreparation.Mode mode) {
        withFixture(mode,f -> {
            var first=f.issue(f.request);var owner=new RequiredNoteOwner(f.scope.bindingVersion(),"pdk.chain."+first.preparation().chainId(),RequiredNoteOwner.Kind.CHAIN,first.preparation().chainId(),0);
            var filter=new Document("ownerKind","CHAIN").append("ownerId",owner.ownerId());
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).countDocuments(filter)).isEqualTo(mode==CapturePreparation.Mode.SHARED_SRS?1:0);
            if(mode==CapturePreparation.Mode.SHARED_SRS) {
                var token=f.configuration.requiredNotes().open(owner);
                assertThat(f.configuration.capturePreparations().issueFirstCreate(f.request)).isInstanceOf(CaptureCreationResult.AlreadyIssued.class);
                assertThat(f.configuration.requiredNotes().open(owner)).isEqualTo(token);
                SystemCollections.PDK_NOTE_SCOPES.on(f.config).deleteOne(filter);
                assertThat(f.configuration.capturePreparations().issueFirstCreate(f.request)).isInstanceOf(CaptureCreationResult.AlreadyIssued.class);
                assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).countDocuments(filter)).isZero();
                assertCode(() -> f.configuration.requiredNotes().open(owner),IoError.NOTE_SCOPE_UNAVAILABLE);
            }
        });
    }
    @Test void knownCaptureInAnotherCacheIncarnationCannotRecreateLostNecessaryNotes() {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var source=(SourceResource)f.configuration.artifacts().get("input").orElseThrow();
            String chain=io.tapstate.core.model.canonical.SourceCaptureIdentity.pipelineShared(source.connector(), source.config(), null, Map.of());
            String capture=io.tapstate.core.model.canonical.SourceCaptureIdentity.sharedCapture(chain);
            var previous=new CapturePreparation(new CacheBusinessScope(f.scope.clusterId(),f.scope.bindingVersion(),UUID.randomUUID().toString()),CapturePreparation.Mode.SHARED_SRS,
                    chain,capture,io.tapstate.core.model.canonical.SourceCaptureIdentity.physical(source.connector(),source.config()),UUID.randomUUID().toString());
            f.controls().insertOne(MongoCapturePreparationFacts.row(previous));
            assertCode(() -> f.configuration.capturePreparations().issueFirstCreate(f.request),IoError.NOTE_SCOPE_UNAVAILABLE);
            assertThat(f.controls().countDocuments()).isEqualTo(1);
            assertThat(SystemCollections.PDK_NOTE_SCOPES.on(f.config).countDocuments(new Document("ownerKind","CHAIN"))).isZero();
        });
    }
    @ParameterizedTest @ValueSource(strings={"missing","keys","unique"})
    void ordinaryPreparationNeverRepairsTheDeclaredHistoryIndex(String damage) {
        withFixture(CapturePreparation.Mode.SHARED_SRS,f -> {
            var expected=SystemCollections.CAPTURE_PREPARATIONS.indexes().getFirst();
            f.controls().dropIndex(expected.indexName());
            if(!damage.equals("missing")) {
                var keys=new Document();for(String key:expected.keys())keys.append(key,1);
                if(damage.equals("keys"))keys=new Document("unrelated",1);
                f.controls().createIndex(keys,new com.mongodb.client.model.IndexOptions().name(expected.indexName()).unique(damage.equals("unique")));
            }
            var indexes=f.controls().listIndexes().into(new ArrayList<>());
            f.issue(f.request);
            assertThat(f.controls().listIndexes().into(new ArrayList<>())).isEqualTo(indexes);
            assertThat(f.controls().countDocuments()).isEqualTo(1);
        });
    }
    @Test void sharedFirstCreationAndLookupUseRetainedFactsWithoutAuditingCatalog() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var grant = f.issue(f.request);
            var commands = new ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var client = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(CACHE.getReplicaSetUrl()))
                    .addCommandListener(listener).build())) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                commands.clear();
                var preparation = new MongoCaptureCachePreparations(client, client.getDatabase(f.cache.getName()),
                        f.scope, MongoStorageBindingStore.targetFingerprint(f.connection), ACTIVE, f.domain.rateRetention());
                var created = preparation.createFirst(grant);
                assertThat(commands).hasSize(11).doesNotContain("listCollections", "listIndexes", "abortTransaction");
                assertThat(commands.getLast()).isEqualTo("commitTransaction");
                commands.clear();
                assertThat(preparation.load(created.preparation())).isEqualTo(created);
                assertThat(commands).doesNotContain("listCollections", "listIndexes", "abortTransaction");
                commands.clear();
                assertThat(preparation.control(created.preparation(), "orders").preparation()).isEqualTo(created.preparation());
                assertThat(commands).doesNotContain("listCollections", "listIndexes", "abortTransaction");
                assertThat(f.captureRows()).hasSize(1);
                assertCode(() -> preparation.createFirst(grant), IoError.PIPELINE_INTENT_FENCED);
            }
        });
    }

    @Test void retainedSharedStartupSequenceCompletesWithinTwentyTwoMongoCommands() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var original = f.request;
            var first = f.preparations().createFirst(f.issue(original));
            var notes = f.configuration.requiredNotes();
            var noteOwner = new RequiredNoteOwner(f.scope.bindingVersion(), "pdk.chain." + first.preparation().canonicalChainId(),
                    RequiredNoteOwner.Kind.CHAIN, first.preparation().canonicalChainId(), 0);
            notes.prepareOrigin(notes.open(noteOwner), new RequiredNoteOrigin("mysql", "a".repeat(64), new byte[]{1}));
            var claims = f.claims();
            var owned = claims.acquire(first.claim().key(), OWNER, 1, TTL).claim();
            var captureFence = WorkloadClaimFence.from(owned);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var chain = first.preparation().chainId();
            var tables = Set.of("orders");
            stores.chains().requestTables(chain, tables, captureFence);
            stores.chains().openEpoch(chain, 0, captureFence).orElseThrow();
            var model = new SrsModelKey(chain, "orders", f.scope.cacheIncarnation(), 1, 0);
            stores.models().publish(new SrsModel(model, "srs." + chain + ".orders", new SourceTable("orders",
                    List.of(new SourceField("id", "integer")), List.of("id"), List.of()), 0), captureFence);
            assertThat(stores.chains().publishServingTables(chain, 1, tables, captureFence)).isTrue();
            var checkpoint = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                    new io.tapstate.core.event.SourceOrder(1, 0), "retained-position"), Map.of("orders", new SrsTableCheckpoint(model, -1)));
            stores.chains().checkpoint(chain, 0, checkpoint, captureFence).orElseThrow();
            var consumer = new SrsConsumerContext(new SrsConsumerKey(chain, original.pipeline().pipelineId(),
                    original.sourceId()), original.pipeline().stateGeneration());
            var oldMember = stores.consumers().attach(consumer, 0, tables, original.originalPipeline()).orElseThrow();
            var before = stores.consumers().progress(consumer).orElseThrow();
            var next = claims.advanceExecution(claims.readPipeline(original.pipeline()).orElseThrow().claim(),
                    1, Set.of(OWNER.nodeId())).orElseThrow();
            var nextFence = WorkloadClaimFence.from(next);
            var startup = new CapturePreparationRequest(original.pipeline(), nextFence, original.originalNode(),
                    original.sourceId(), original.inputs());
            assertThat(claims.release(owned)).isTrue();

            var commands = new ArrayList<String>();
            var boundaries = new ArrayList<Integer>();
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> commands.add(name + ":" + collection));
            try {
                var config = f.configuration.capturePreparations();
                var issued = config.issueForStartup(startup, first.preparation().canonicalChainId());
                assertThat(issued).isEqualTo(new CaptureCreationResult.AlreadyIssued(first.preparation()));
                boundaries.add(commands.size());
                assertThat(f.preparations().load(first.preparation()).chain()).hasValueSatisfying(state ->
                        assertThat(state.checkpoint()).isEqualTo(checkpoint));
                boundaries.add(commands.size());
                assertThat(f.configuration.retainedCaptureSourceBinding(startup.sourceId())).hasValueSatisfying(identity ->
                        assertThat(identity.contentHash()).isEqualTo(startup.inputs().sourceHashes().get(startup.sourceId())));
                boundaries.add(commands.size());
                assertThat(claims.acquire(first.claim().key(), OWNER, 1, TTL).acquired()).isTrue();
                boundaries.add(commands.size());
                assertThat(config.inspectSharedHistory(first.preparation(), startup.sourceId(),
                        startup.inputs().sourceHashes().get(startup.sourceId())).preparation()).isEqualTo(first.preparation());
                boundaries.add(commands.size());
                var member = stores.consumers().attachForStartup(consumer, tables, nextFence).orElseThrow();
                assertThat(member.commandFence()).isEqualTo(nextFence);
                assertThat(member.revision()).isEqualTo(oldMember.revision() + 1);
                boundaries.add(commands.size());
                assertThat(f.domain.snapshotStates(startup.pipeline(), nextFence, ACTIVE).startupOrder()).isZero();
                boundaries.add(commands.size());
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
            assertThat(stores.consumers().progress(consumer).orElseThrow().cursor()).isEqualTo(before.cursor());
            var counts = new ArrayList<Integer>();
            int previous = 0;
            for (int boundary : boundaries) {
                counts.add(boundary - previous);
                previous = boundary;
            }
            System.out.println("RETAINED_STARTUP_SEQUENCE commands=" + commands.size() + " counts=" + counts + " trace=" + commands);
            assertThat(commands.size()).isLessThanOrEqualTo(22);
        });
    }

    @Test void retainedCaptureStartupMeasuresAllThreeStagesAndPreservesSnapshotResume() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var prepared = f.preparations().createFirst(f.issue(f.request)).preparation();
            var claims = f.claims();
            var captureKey = new WorkloadClaimKey(f.scope.clusterId(), WorkloadClaimType.CAPTURE, prepared.captureId());
            var firstOwner = claims.acquire(captureKey, OWNER, 1, TTL).claim();
            var firstFence = WorkloadClaimFence.from(firstOwner);
            var stores = f.domain.runtimeSrs(f.scope, ACTIVE);
            var registry = f.domain.connectors(f.scope, ACTIVE);
            var registration = registry.register("mysql", "1", RegistrationSource.SEED, new byte[]{1,2,3}).registration();
            var notes = f.configuration.requiredNotes();
            var owner = new RequiredNoteOwner(f.scope.bindingVersion(), "pdk.chain." + prepared.canonicalChainId(),
                    RequiredNoteOwner.Kind.CHAIN, prepared.canonicalChainId(), 0);
            var global = new RequiredNoteOwner(f.scope.bindingVersion(), "pdk.global-state",
                    RequiredNoteOwner.Kind.GLOBAL, f.scope.clusterId(), 0);
            var origin = new RequiredNoteOrigin("mysql", registration.contentHash(), new byte[]{1});
            notes.prepareOrigin(notes.open(owner), origin);
            var chain = prepared.chainId();
            var tables = Set.of("orders");
            var ring = "srs." + chain + ".orders";
            var schema = new SourceTable("orders", List.of(new SourceField("id", "integer")), List.of("id"), List.of());
            stores.chains().openServingEpoch(chain, 0, tables, firstFence).orElseThrow();
            var oldModel = new SrsModelKey(chain, "orders", f.scope.cacheIncarnation(), 1, 0);
            stores.models().publish(new SrsModel(oldModel, ring, schema, 0), firstFence);
            var checkpoint = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                    io.tapstate.core.event.SourceOrder.snapshotRow(1), "retained-position"),
                    Map.of("orders", new SrsTableCheckpoint(oldModel, -1)), true);
            stores.chains().checkpoint(chain, 0, checkpoint, firstFence).orElseThrow();
            var consumer = new SrsConsumerContext(new SrsConsumerKey(chain, f.request.pipeline().pipelineId(),
                    f.request.sourceId()), f.request.pipeline().stateGeneration());
            var retained = stores.consumers().attach(consumer, 0, tables, f.request.originalPipeline()).orElseThrow();
            var pin = new SrsSnapshotPin(1, "retained-position", Map.of("orders", oldModel));
            assertThat(stores.consumers().pinSnapshot(consumer, retained.revision(), 0, pin, f.request.originalPipeline())).isTrue();
            var retainedProgress = stores.consumers().progress(consumer).orElseThrow();
            var next = claims.advanceExecution(claims.readPipeline(f.request.pipeline()).orElseThrow().claim(),
                    1, Set.of(OWNER.nodeId())).orElseThrow();
            var nextFence = WorkloadClaimFence.from(next);
            var request = new CapturePreparationRequest(f.request.pipeline(), nextFence, f.request.originalNode(),
                    f.request.sourceId(), f.request.inputs());
            assertThat(claims.release(firstOwner)).isTrue();

            var commands = new ArrayList<String>();
            var counts = new ArrayList<Integer>();
            var newModel = new SrsModelKey(chain, "orders", f.scope.cacheIncarnation(), 2, 0);
            WorkloadClaimFence fence;
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> commands.add(name + ":" + collection));
            try {
                var config = f.configuration.capturePreparations();
                assertThat(config.issueForStartup(request, prepared.canonicalChainId()))
                        .isEqualTo(new CaptureCreationResult.AlreadyIssued(prepared));
                assertThat(f.preparations().load(prepared).chain()).hasValueSatisfying(state ->
                        assertThat(state.checkpoint()).isEqualTo(checkpoint));
                var sourceHash = request.inputs().sourceHashes().get(request.sourceId());
                assertThat(f.configuration.retainedCaptureSourceBinding(request.sourceId())).hasValueSatisfying(identity ->
                        assertThat(identity.contentHash()).isEqualTo(sourceHash));
                var acquired = claims.acquire(captureKey, OWNER, 1, TTL);
                assertThat(acquired.acquired()).isTrue();
                fence = WorkloadClaimFence.from(acquired.claim());
                assertThat(config.inspectSharedHistory(prepared, request.sourceId(), sourceHash).preparation()).isEqualTo(prepared);
                var attachment = stores.consumers().attachAndPrepareForStartup(consumer, tables, nextFence).orElseThrow();
                var member = attachment.member();
                assertThat(member.commandFence()).isEqualTo(nextFence);
                assertThat(member.revision()).isEqualTo(retained.revision() + 1);
                assertThat(f.domain.snapshotStates(request.pipeline(), nextFence, ACTIVE).startupOrder()).isZero();
                counts.add(commands.size());

                var before = attachment.preparation().orElseThrow();
                assertThat(before.topology().consumers()).containsExactly(member);
                assertThat(before.snapshot().progress().cursor()).isEqualTo(retainedProgress.cursor());
                assertThat(before.snapshot().progress().snapshot()).isEqualTo(pin);
                counts.add(commands.size());
                assertThat(f.configuration.cacheRecoveries().readForCaptureStartup(f.request.pipeline().pipelineId())).isEmpty();
                var scopes = notes.openCaptureScopes(owner, global);
                assertThat(registry.findAllForCaptureStartup("mysql")).containsExactly(registration);
                assertThat(notes.prepareSharedOrigin(scopes.primary(), origin)).isEqualTo(origin);
                counts.add(commands.size());
                var opened = stores.chains().openServingEpochForStartup(chain, before.snapshot().chain().epoch(),
                        before.snapshot().chain().consumerRevision(), tables, fence).orElseThrow();
                assertThat(opened.epoch()).isEqualTo(2);
                counts.add(commands.size());
                assertThat(registry.findAllForCaptureStartup("mysql")).containsExactly(registration);
                assertThat(notes.sharedStartup(scopes.primary()).origin()).isEqualTo(origin);
                counts.add(commands.size());
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
            // These writes represent the physical tail publishing the new epoch before the startup reader resumes.
            stores.models().publish(new SrsModel(newModel, ring, schema, 0), fence);
            var current = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                    io.tapstate.core.event.SourceOrder.snapshotRow(2), "current-position"),
                    Map.of("orders", new SrsTableCheckpoint(newModel, -1)), true);
            stores.chains().checkpoint(chain, 1, current, fence).orElseThrow();
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> commands.add(name + ":" + collection));
            try {
                var after = stores.consumers().startupSnapshot(consumer, Map.of("orders", ring)).orElseThrow();
                assertThat(after.chain().epoch()).isEqualTo(2);
                assertThat(after.published().orElseThrow().get("orders").key()).isEqualTo(newModel);
                assertThat(after.progress().snapshot()).isEqualTo(pin);
                counts.add(commands.size());
                // The runtime receives this exact retained progress and uses its revision for the pin.
                assertThat(after.progress().cursor()).isEqualTo(retainedProgress.cursor());
                assertThat(after.progress().membershipRevision()).isEqualTo(retained.revision() + 1);
                counts.add(commands.size());
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
            int previous = 0;
            for (int index = 0; index < counts.size(); index++) {
                int boundary = counts.get(index);
                counts.set(index, boundary - previous);
                previous = boundary;
            }
            int admission = counts.getFirst();
            int resume = counts.getLast();
            int source = commands.size() - admission - resume;
            var legacy = new ArrayList<String>();
            MongoCommandObservation.COLLECTIONS.set((name, collection) -> legacy.add(name + ":" + collection));
            try {
                assertThat(stores.consumers().progress(consumer).orElseThrow().snapshot()).isEqualTo(pin);
            } finally { MongoCommandObservation.COLLECTIONS.remove(); }
            System.out.println("CAPTURE_STORAGE_SEQUENCE total=" + commands.size() + " stages=" + List.of(admission, source, resume)
                    + " counts=" + counts + " trace=" + commands + " legacyResume=" + legacy);
            assertThat(admission).isLessThanOrEqualTo(19);
            assertThat(source).isLessThanOrEqualTo(17);
            assertThat(resume).isZero();
            assertCode(() -> stores.consumers().snapshotResumeProgress(
                    new SrsConsumerContext(consumer.key(), consumer.stateGeneration() + 1)), IoError.SRS_CONSUMER_UNAVAILABLE);
            SystemCollections.SRS_MODELS.on(f.cache).deleteOne(new Document("_id", MongoSrsModelStore.key(oldModel)));
            assertThatThrownBy(() -> stores.consumers().snapshotResumeProgress(consumer)).isInstanceOf(TapstateException.class);
        });
    }

    @Test void preparedCaptureAdmissionUsesFourCommandsAndKeepsOwnershipAndHistoryFences() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var first = f.preparations().createFirst(f.issue(f.request));
            var key = first.claim().key();
            var claims = f.claims();
            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                assertThat(claims.acquire(key, OWNER, 1, TTL).acquired()).isTrue();
            } finally { MongoCommandObservation.CURRENT.remove(); }
            assertThat(commands).containsExactly("aggregate", "update", "findAndModify", "commitTransaction");
            assertThat(claims.acquire(key, new WorkloadOwner("node-b", "boot-b"), 1, TTL).acquired()).isFalse();
            SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache).updateOne(new Document("_id", MongoWorkloadClaimStore.id(key)),
                    new Document("$unset", new Document("capturePreparation", "")));
            var root = SystemCollections.CACHE_IDENTITY.on(f.cache).find(new Document("_id", "cluster")).first();
            assertThatThrownBy(() -> claims.acquire(key, OWNER, 1, TTL)).isInstanceOf(TapstateException.class);
            assertThat(SystemCollections.CACHE_IDENTITY.on(f.cache).find(new Document("_id", "cluster")).first()).isEqualTo(root);
            System.out.println("CAPTURE_ADMISSION commands=" + commands);
        });
    }

    @Test void wideRetainedCaptureAdmissionReadsTheOriginalClaimInTheOrdinaryTransaction() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var first = f.preparations().createFirst(f.issue(f.request));
            var key = first.claim().key();
            var claims = f.claims();
            var before = claims.acquire(key, OWNER, 1, TTL).claim();
            var table = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache);
            assertThat(table.updateOne(new Document("_id", MongoWorkloadClaimStore.id(key)),
                    new Document("$set", new Document("padding", "x".repeat(70 * 1024))))
                    .getModifiedCount()).isOne();
            var commands = new ArrayList<String>();
            MongoCommandObservation.CURRENT.set(commands::add);
            try {
                var acquired = claims.acquire(key, OWNER, 1, TTL);
                assertThat(acquired.acquired()).isTrue();
                assertThat(acquired.claim().claimGeneration()).isEqualTo(before.claimGeneration());
                assertThat(acquired.claim().executionGeneration()).isEqualTo(before.executionGeneration());
            } finally { MongoCommandObservation.CURRENT.remove(); }
            assertThat(commands).containsExactly("aggregate", "aggregate", "update", "aggregate",
                    "findAndModify", "commitTransaction");
            assertThat(claims.acquire(key, new WorkloadOwner("node-b", "boot-b"), 1, TTL).acquired()).isFalse();
        });
    }

    @ParameterizedTest @ValueSource(longs = {-1, 0})
    void retainedSharedCaptureLoadBatchesOriginalCheckpointProof(long sequence) {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var first = f.preparations().createFirst(f.issue(f.request));
            var owned = f.claims().acquire(first.claim().key(), OWNER, 1, TTL).claim();
            var fence = WorkloadClaimFence.from(owned);
            var stores = f.domain.srs(f.scope, ACTIVE);
            var chain = first.preparation().chainId();
            stores.chains().requestTables(chain, Set.of("orders"), fence);
            stores.chains().openEpoch(chain, 0, fence).orElseThrow();
            var key = new SrsModelKey(chain, "orders", f.scope.cacheIncarnation(), 1, 0);
            String ring = "srs." + chain + ".orders";
            stores.models().publish(new SrsModel(key, ring, new SourceTable("orders",
                    List.of(new SourceField("id", "integer")), List.of("id"), List.of()), 0), fence);
            assertThat(stores.chains().publishServingTables(chain, 1, Set.of("orders"), fence)).isTrue();
            stores.log().store(ring, 0, new SrsLogRecord("position-0", io.tapstate.core.event.Op.INSERT, 1,
                    null, Map.of("id", 1), 0, fence, 1));
            var checkpoint = new SrsCaptureCheckpoint(new io.tapstate.core.event.ChainPosition(
                    new io.tapstate.core.event.SourceOrder(1, 0), "position-0"), Map.of("orders", new SrsTableCheckpoint(key, sequence)));
            stores.chains().checkpoint(chain, 0, checkpoint, fence).orElseThrow();
            var expected = f.preparations().load(first.preparation());
            var commands = new ArrayList<String>();
            var targets = new ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) {
                    commands.add(event.getCommandName());
                    var target = event.getCommand().get(event.getCommandName());
                    targets.add(event.getCommandName() + " " + (target != null && target.isString() ? target.asString().getValue() : "-"));
                }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(CACHE.getReplicaSetUrl())).addCommandListener(listener).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                commands.clear(); targets.clear();
                var store = new MongoCaptureCachePreparations(observed, observed.getDatabase(f.cache.getName()),
                        f.scope, MongoStorageBindingStore.targetFingerprint(f.connection), ACTIVE, f.domain.rateRetention());
                assertThat(store.load(first.preparation())).isEqualTo(expected);
                int optimizedCount = commands.size();
                System.out.println("CAPTURE_RETAINED_LOAD sequence=" + sequence + " commands=" + optimizedCount + " targets=" + targets);
                commands.clear(); targets.clear();
                try (var session = observed.startSession()) {
                    session.withTransaction(() -> {
                        var database = observed.getDatabase(f.cache.getName());
                        new MongoCacheBusinessIdentity(database, f.scope).requireAdmissionState(session);
                        var rawClaim = SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database).find(session,
                                new Document("_id", MongoWorkloadClaimStore.id(first.claim().key()))).first();
                        assertThat(MongoCaptureCachePreparations.requirePreparation(rawClaim, first.claim().key(), f.scope))
                                .isEqualTo(first.preparation());
                        var retainedFence = WorkloadClaimFence.from(new MongoWorkloadClaimStore(SystemCollections.CACHE_WORKLOAD_CLAIMS.on(database))
                                .inStrictSession(session).decodeStored(rawClaim));
                        var root = SystemCollections.SRS_CHAINS.on(database).find(session, new Document("_id", chain)).first();
                        var retainedChain = new MongoSrsChainStore(observed, database, f.scope).state(session, root);
                        assertThat(new CaptureCacheState(first.preparation(), retainedFence, Optional.of(retainedChain))).isEqualTo(expected);
                        return null;
                    }, TransactionOptions.builder().readConcern(ReadConcern.SNAPSHOT)
                            .writeConcern(WriteConcern.MAJORITY.withJournal(true)).build());
                }
                System.out.println("CAPTURE_RETAINED_LOAD sequence=" + sequence + " baseline=" + commands.size() + " targets=" + targets);
                assertThat(optimizedCount).isEqualTo(sequence == -1 ? 2 : 3);
                assertThat(commands).hasSize(sequence == -1 ? 10 : 12);
                for (var dependency : List.of(SystemCollections.SRS_MODELS, SystemCollections.SRS_LOG_BOUNDS)) {
                    var record = dependency.on(f.cache).findOneAndDelete(new Document());
                    try {
                        assertThatThrownBy(() -> store.load(first.preparation())).isInstanceOf(TapstateException.class);
                    } finally {
                        dependency.on(f.cache).insertOne(record);
                    }
                    assertThat(store.load(first.preparation())).isEqualTo(expected);
                }
                SystemCollections.SRS_EVENTS.on(f.cache).deleteMany(new Document());
                if (sequence == 0) assertThatThrownBy(() -> store.load(first.preparation())).isInstanceOf(TapstateException.class);
                else assertThat(store.load(first.preparation())).isEqualTo(expected);
            }
        });
    }

    @Test void retainedSharedCaptureLoadReadsAdmissionClaimAndRootTogether() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var first = f.preparations().createFirst(f.issue(f.request));
            var commands = new ArrayList<String>();
            var listener = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var observed = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(CACHE.getReplicaSetUrl())).addCommandListener(listener).build())) {
                observed.getDatabase("admin").runCommand(new Document("ping", 1));
                commands.clear();
                var store = new MongoCaptureCachePreparations(observed, observed.getDatabase(f.cache.getName()),
                        f.scope, MongoStorageBindingStore.targetFingerprint(f.connection), ACTIVE, f.domain.rateRetention());
                assertThat(store.load(first.preparation())).isEqualTo(first);
                assertThat(commands).containsExactly("aggregate");
                var root = SystemCollections.SRS_CHAINS.on(f.cache);
                root.updateOne(new Document("_id", first.preparation().chainId()),
                        new Document("$set", new Document("checkpoint", new Document("invalid", true))));
                assertThatThrownBy(() -> store.load(first.preparation())).isInstanceOf(TapstateException.class);
                SystemCollections.CACHE_WORKLOAD_CLAIMS.on(f.cache).deleteOne(new Document("_id", MongoWorkloadClaimStore.id(first.claim().key())));
                assertCode(() -> store.load(first.preparation()), IoError.CAPTURE_STATE_REBUILD_REQUIRED);
            }
        });
    }

    private static TransformResource sharedNest() {
        var child = new Embed("orders", Map.of("customer", "id"), EmbedAs.ARRAY, "orders",
                List.of("id"), null, null, true, List.of());
        var root = new NestRoot("customers", List.of("id"), null, false, List.of(child));
        return new TransformResource("shared_nest", null, new TransformBody.Nest(null, null, null, null, root), null);
    }

    private static PipelineResource finiteNest() {
        var from = FromClause.list(FromRef.literal("customers"), FromRef.literal("orders"));
        return new PipelineResource("finite", null, List.of(SourceRef.of("input", true, Map.of())),
                List.of(Step.use("assemble", "shared_nest", from)), null, null,
                new Settings(null, null, null, null, ReadMode.SNAPSHOT_ONLY, null), null);
    }

    @Test void finiteReferencedNestRequiresAnEnabledSharedSource() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "finite", 1);
        var source = new SourceResource("input", null, "mysql", Map.of("host", "server-a"), SourceMode.CDC,
                null, new Srs(null, null, null, null, false), null);
        var definitions = Map.<String, Resource>of("finite", finiteNest(), "input", source, "shared_nest", sharedNest());
        assertThatThrownBy(() -> MongoPipelineStatePreparations.verifiedInputs(scope, null, definitions,
                id -> { throw new AssertionError("Unexpected additional read of " + id); }))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.SRS_SOURCE_LOG_DISABLED);
                    assertThat(failure.args()).containsOnlyKeys("pipeline", "source")
                            .containsEntry("pipeline", "finite").containsEntry("source", "input");
                });
    }

    @Test void retainedCaptureConfigUsesOneSnapshotPerReadWithFreshSourceValidation() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var retained = f.issue(f.request).preparation();
            f.configuration.artifacts().create(sharedNest());
            var finite = f.pipeline(finiteNest(), Set.of("customers", "orders"));
            var source = (SourceResource) f.configuration.artifacts().get("input").orElseThrow();
            var owner = new RequiredNoteOwner(f.scope.bindingVersion(), "pdk.chain." + retained.canonicalChainId(),
                    RequiredNoteOwner.Kind.CHAIN, retained.canonicalChainId(), 0);
            var notes = f.configuration.requiredNotes();
            notes.prepareOrigin(notes.open(owner), new RequiredNoteOrigin(source.connector(), "a".repeat(64), new byte[]{1}));
            var commands = new ArrayList<String>();
            var witness = new CommandListener() {
                @Override public void commandStarted(CommandStartedEvent event) { commands.add(event.getCommandName()); }
            };
            try (var client = MongoClients.create(MongoClientSettings.builder()
                    .applyConnectionString(new ConnectionString(CONFIG.getReplicaSetUrl())).addCommandListener(witness).build())) {
                client.getDatabase("admin").runCommand(new Document("ping", 1));
                var database = client.getDatabase(f.config.getName());
                var cipher = SourceConfigCipherProvider.fixed(new SourceConfigCipher(Base64.getUrlDecoder()
                        .decode(SystemCollections.CLUSTER_KEYS.on(f.config).find().first().getString("material"))));
                var bindings = new MongoStorageBindingStore(client, database, cipher);
                var artifacts = new MongoConfigurationArtifactStore(client, database, cipher);
                var store = new MongoCaptureStatePreparations(client, database, "cluster-a", bindings, artifacts, ACTIVE);
                var unrelated = SystemCollections.CAPTURE_PREPARATIONS.on(f.config);
                var original = unrelated.find(new Document("_id", MongoCapturePreparationFacts.id(f.scope, retained.captureId()))).first();
                for (int i = 0; i < 24; i++) {
                    var other = new Document(original);
                    other.put("_id", MongoCapturePreparationFacts.id(f.scope, "unrelated-capture-" + i));
                    unrelated.insertOne(other);
                }
                commands.clear();
                assertThat(store.issueForStartup(f.request, retained.canonicalChainId())).isEqualTo(new CaptureCreationResult.AlreadyIssued(retained));
                assertThat(commands).containsExactly("aggregate");
                commands.clear();
                assertThat(store.issueForStartup(finite, retained.canonicalChainId()))
                        .isEqualTo(new CaptureCreationResult.AlreadyIssued(retained));
                assertThat(commands).contains("aggregate").doesNotContain("commitTransaction");
                commands.clear();
                assertThat(artifacts.retainedCaptureSourceBinding(source.id())).get()
                        .satisfies(binding -> assertThat(binding.contentHash()).isEqualTo(CanonicalHash.of(source)));
                assertThat(commands).containsExactly("aggregate");
                commands.clear();
                assertThat(store.inspectSharedHistory(retained, source.id(), CanonicalHash.of(source)))
                        .isEqualTo(new CaptureSharedHistory(retained, false));
                assertThat(commands).containsExactly("aggregate");
                System.out.println("CAPTURE_CONFIG_BATCH issuance=1 sourceIdentity=1 history=1 fixedKey=true");
                var noteScope = SystemCollections.PDK_NOTE_SCOPES.on(f.config);
                var noteFilter = new Document("_id.bindingVersion", owner.bindingVersion())
                        .append("_id.namespace", owner.namespace());
                var before = noteScope.find(noteFilter).first();
                noteScope.updateOne(noteFilter, new Document("$inc", new Document("outgoingCarries", 1L)));
                assertCode(() -> store.inspectSharedHistory(retained, source.id(), CanonicalHash.of(source)), IoError.DOCUMENT_UNREADABLE);
                noteScope.replaceOne(noteFilter, before);
                f.changeSource();
                assertCode(() -> store.inspectSharedHistory(retained, source.id(), CanonicalHash.of(source)), IoError.PIPELINE_INTENT_FENCED);
                assertCode(() -> store.issueForStartup(f.request, retained.canonicalChainId()), IoError.PIPELINE_INTENT_FENCED);
            }
        });
    }

    @Test void specReadsAndWritesLeaveCatalogInspectionToTheScheduledWorker() {
        withFixture(CapturePreparation.Mode.SHARED_SRS, f -> {
            var bytes = "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            var hash = ContentHash.of(bytes);
            f.domain.connectorSpecs(f.scope, ACTIVE).put(hash, bytes);
            f.domain.verifyBusinessReady(f.scope);
            try (var strict = MongoCacheDomain.connect(f.connection, Duration.ofSeconds(5), "inspect-strict-control");
                 var measurement = MongoHttpDiagnosticsScope.open()) {
                assertThat(strict.connectorSpecs(f.scope, ACTIVE).get(hash)).contains(bytes);
                assertThat(((Map<?, ?>) measurement.snapshot().get("mongo")).get("started")).isEqualTo(3L);
            }
            try (var measurement = MongoHttpDiagnosticsScope.open()) {
                assertThat(f.domain.connectorSpecs(f.scope, ACTIVE).get(hash)).contains(bytes);
                assertThat(measurement.snapshot()).containsEntry("complete", true);
                var commandSummary = (Map<?, ?>) measurement.snapshot().get("mongo");
                assertThat(commandSummary.get("started")).isEqualTo(3L);
                assertThat((List<?>) measurement.snapshot().get("mongo_groups")).noneSatisfy(group ->
                        assertThat(((Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
            }

            SystemCollections.CACHE_CONNECTOR_SPECS.on(f.cache).drop();
            assertThat(f.domain.connectorSpecs(f.scope, ACTIVE).get(hash)).isEmpty();
            try (var measurement = MongoHttpDiagnosticsScope.open()) {
                f.domain.connectorSpecs(f.scope, ACTIVE).put(hash, bytes);
                var groups = (List<?>) measurement.snapshot().get("mongo_groups");
                assertThat(groups).noneSatisfy(group ->
                        assertThat(((Map<?, ?>) group).get("command")).isIn("listCollections", "listIndexes"));
            }
            assertThat(f.domain.connectorSpecs(f.scope, ACTIVE).get(hash)).contains(bytes);
        });
    }

    private static void assertCode(Runnable action,TapstateErrorCode expected){assertThatThrownBy(action::run).isInstanceOfSatisfying(TapstateException.class,e -> assertThat(e.code()).isEqualTo(expected));}
    private static TapstateException fenced(){return new TapstateException(IoError.WORKLOAD_CLAIM_FENCED,Map.of(),null);}
    private static void withFixture(CapturePreparation.Mode mode,Scenario scenario) {
        String suffix=UUID.randomUUID().toString().replace("-","");String configName="capture_cfg_"+suffix,cacheName="capture_cache_"+suffix;
        try(var configAdmin=MongoClients.create(CONFIG.getReplicaSetUrl());var cacheAdmin=MongoClients.create(CACHE.getReplicaSetUrl())) {
            var config=configAdmin.getDatabase(configName);var cache=cacheAdmin.getDatabase(cacheName);
            var settings=new MongoConnectionSettings(CONFIG.getReplicaSetUrl(configName),null,Duration.ofSeconds(5));
            var connection=new StorageBinding.Connection(StorageBinding.Connection.Kind.MONGODB,CACHE.getReplicaSetUrl(cacheName),cacheName,null);
            try(var configuration=MongoConfigurationBootstrap.prepare(settings,"cluster-a","install-a","setup-a",1);var domain=MongoCacheDomain.connect(connection,Duration.ofSeconds(5),"capture-preparations-test")) {
                var master=new SourceResource("views",null,"mongodb",Map.of("uri","mongodb://master.invalid/master"),null,null,null,null);
                var binding=configuration.bindings().commitWithFirstCache(new StorageSetupScope("cluster-a","install-a","setup-a",1),StorageBinding.Mode.OP,connection,master);
                domain.prepareFirstAuth(binding.firstCreation().orElseThrow());var scope=domain.prepareInitialBusiness(binding.preparation(),ACTIVE);
                var node=WorkloadClaimFence.from(domain.workloadClaims(scope).acquire(new WorkloadClaimKey("cluster-a",WorkloadClaimType.NODE_SESSION,OWNER.nodeId()),OWNER,0,TTL).claim());
                var source=new SourceResource("input",null,"mysql",Map.of("host","server-a","password","secret-sentinel"),SourceMode.CDC,List.of(TableRef.literal("orders"),TableRef.literal("customers")),null,null);
                configuration.artifacts().create(source);
                var fixture=new Fixture(configuration,config,cacheAdmin,cache,domain,settings,connection,scope,node,null);
                var request=fixture.pipeline("flow",mode,Set.of("orders"));scenario.run(new Fixture(configuration,config,cacheAdmin,cache,domain,settings,connection,scope,node,request));
            }finally{config.drop();cache.drop();}
        }catch(RuntimeException|Error failure){throw failure;}catch(Exception failure){throw new AssertionError(failure);}
    }
    private record Fixture(MongoConfigurationDomain configuration,MongoDatabase config,MongoClient cacheAdmin,MongoDatabase cache,MongoCacheDomain domain,MongoConnectionSettings settings,
            StorageBinding.Connection connection,CacheBusinessScope scope,WorkloadClaimFence node,CapturePreparationRequest request) {
        CapturePreparationRequest pipeline(String id,CapturePreparation.Mode mode,Set<String> tables) {
            return pipeline(id, mode, tables, Map.of());
        }
        CapturePreparationRequest pipeline(String id,CapturePreparation.Mode mode,Set<String> tables,
                Map<String, Object> nodeConfig) {
            return pipeline(id, mode, tables, nodeConfig, null);
        }
        CapturePreparationRequest pipeline(String id, CapturePreparation.Mode mode, Set<String> tables,
                Map<String, Object> nodeConfig, String start) {
            return pipeline(id, mode, tables, nodeConfig, start, "input");
        }
        CapturePreparationRequest pipeline(String id, CapturePreparation.Mode mode, Set<String> tables,
                Map<String, Object> nodeConfig, String start, String sourceId) {
            ReadMode readMode = start != null ? ReadMode.CDC_ONLY : mode == CapturePreparation.Mode.SNAPSHOT_ONLY
                    ? ReadMode.SNAPSHOT_ONLY : ReadMode.SNAPSHOT_AND_CDC;
            var pipeline = new PipelineResource(id, null,
                    List.of(SourceRef.of(sourceId, mode != CapturePreparation.Mode.DIRECT, nodeConfig)),
                    null, null, null, new Settings(null, null, null, null, readMode, start), null);
            return pipeline(pipeline, tables);
        }
        CapturePreparationRequest pipeline(PipelineResource pipeline, Set<String> tables) {
            String sourceId = pipeline.sources().getFirst().id();
            String id = pipeline.id();
            configuration.artifacts().create(pipeline);var original=new PipelineIntentScope(scope.clusterId(),scope.bindingVersion(),scope.cacheIncarnation(),id,1);
            configuration.intents().compareAndSet(original,0,new DesiredState(id,PipelineState.RUNNING,CanonicalHash.of(pipeline),false));
            var source=(SourceResource)configuration.artifacts().get(sourceId).orElseThrow();var inputs=PipelinePreparationInputs.of(original,pipeline,Map.of(sourceId,source),Map.of(sourceId,tables));
            var creation=((FirstPipelineCreationResult.Issued)configuration.preparations().issueFirstCreate(original,node,inputs)).creation();
            var preparer=domain.pipelinePreparations(scope,ACTIVE);var reserved=preparer.reserveFirst(creation,TTL);configuration.preparations().complete(preparer.seed(reserved,configuration.preparations(),AT));
            var owner=claims().acquirePipeline(original,OWNER,1,TTL).claim();var running=claims().advanceExecution(owner,1,Set.of(OWNER.nodeId())).orElseThrow();
            return new CapturePreparationRequest(original,WorkloadClaimFence.from(running),node,sourceId,inputs);
        }
        PipelinePreparationInputs inputs(Set<String> tables) {
            var pipeline=(PipelineResource)configuration.artifacts().get("flow").orElseThrow();
            var source=(SourceResource)configuration.artifacts().get("input").orElseThrow();
            return PipelinePreparationInputs.of(request.pipeline(),pipeline,Map.of("input",source),Map.of("input",tables));
        }
        void changeSource() {
            var source=(SourceResource)configuration.artifacts().get("input").orElseThrow();
            configuration.artifacts().save(new SourceResource(source.id(),source.metadata(),source.connector(),Map.of("host","different-server"),source.mode(),source.tables(),source.srs(),source.experimental()));
        }
        FirstCaptureCreation issue(CapturePreparationRequest original){return((CaptureCreationResult.Issued)configuration.capturePreparations().issueFirstCreate(original)).creation();}
        CaptureCachePreparations preparations(){return domain.capturePreparations(scope,ACTIVE);}WorkloadClaimStore claims(){return domain.workloadClaims(scope);}
        MongoCollection<Document> controls(){return SystemCollections.CAPTURE_PREPARATIONS.on(config);}
        List<Document> captureRows(){return SystemCollections.CACHE_WORKLOAD_CLAIMS.on(cache).find(new Document("resourceType","CAPTURE")).into(new ArrayList<>());}
        Map<String,List<Document>> snapshot(){var result=new TreeMap<String,List<Document>>();for(var table:List.of(SystemCollections.CACHE_IDENTITY,SystemCollections.CACHE_WORKLOAD_CLAIMS,SystemCollections.CACHE_PIPELINE_STATE,SystemCollections.SRS_CHAINS))result.put(table.collectionName(),table.on(cache).find().sort(new Document("_id",1)).into(new ArrayList<>()));return result;}
    }
    @FunctionalInterface private interface Scenario{void run(Fixture fixture)throws Exception;}
}
