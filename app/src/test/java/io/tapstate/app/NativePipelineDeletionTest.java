package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativePipelineDeletionTest {
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void aWaitingDeleteRecognizesTheOriginalSameGenerationResult(boolean unproven) {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        var hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var mapping = new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null);
        var pending = new PipelineIntentSnapshot(scope, 7, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash, true));
        var cleared = new PipelineIntentSnapshot(scope, 8, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(mapping));
        when(configuration.pipelineState(eq("pipeline"), any())).thenReturn(Optional.of(mapping));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(pending), Optional.of(cleared));
        var result = unproven ? PipelineIntentStore.FirstClearResult.UNPROVEN : PipelineIntentStore.FirstClearResult.CLEARED;
        when(configuration.intents().firstClearResult(eq(pending), any(Duration.class))).thenReturn(Optional.empty(), Optional.of(result));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(
                new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        var node = mock(WorkloadClaimFence.class);
        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                mock(PipelineActuationOwnership.class), () -> node, () -> {}, mock(Engine.class),
                mock(EngineLifecycleActuator.class), mock(HazelcastOperatorReadiness.class),
                mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));
        if (unproven) assertThatThrownBy(() -> deletion.prepare(original, hash)).isInstanceOfSatisfying(
                TapstateException.class, failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_CLEAR_UNPROVEN));
        else assertThat(deletion.prepare(original, hash)).isNotNull();
        verify(configuration).pipelineState(eq("pipeline"), any());
        verify(configuration, never()).requireCompletedStopPurge(any(), any(), any());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"none", "operation", "owner", "intent", "mongo-proof", "interrupted"})
    void onlyTheConfirmedPurgeSuccessorCanBeSelectedForDeletion(String change) {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        var hash = CanonicalHash.of(original);
        var old = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var purge = new PipelineIntentSnapshot(old, 7, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash, true, hash, false, null));
        var target = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var stopped = new PipelineIntentSnapshot(target, change.equals("intent") ? 9 : 8,
                new io.tapstate.core.lifecycle.DesiredState("pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash));
        var originalNode = mock(WorkloadClaimFence.class);
        @SuppressWarnings("unchecked")
        java.util.function.Supplier<WorkloadClaimFence> owner = mock(java.util.function.Supplier.class);
        when(owner.get()).thenReturn(originalNode, change.equals("owner") ? mock(WorkloadClaimFence.class) : originalNode);
        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(
                new PipelinePreparation("pipeline", 2, PipelinePreparation.Phase.UNASSIGNED, null, null, null)));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(purge), Optional.of(stopped));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, PipelineRebuildCoordinator.operationId(purge))));
        when(configuration.pipelineState(eq("pipeline"),any(java.time.Duration.class))).thenAnswer(call -> {
            assertThat(call.<java.time.Duration>getArgument(1)).isPositive().isLessThanOrEqualTo(java.time.Duration.ofSeconds(12));
            if (change.equals("interrupted")) Thread.currentThread().interrupt();
            return Optional.of(new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE,
                    change.equals("operation") ? "another-operation" : PipelineRebuildCoordinator.operationId(purge)));
        });
        if (change.equals("mongo-proof")) doThrow(ThreeLayerStorePort.refused()).when(configuration)
                .requireCompletedStopPurge(purge,PipelineRebuildCoordinator.operationId(purge),originalNode);
        var ownership = mock(PipelineActuationOwnership.class);
        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, owner, () -> {}, mock(Engine.class), mock(EngineLifecycleActuator.class),
                mock(HazelcastOperatorReadiness.class), mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));
        try {
            if (change.equals("none")) assertThat(deletion.prepare(original, hash)).isNotNull();
            else assertThatThrownBy(() -> deletion.prepare(original, hash)).isInstanceOf(TapstateException.class);
            if (Set.of("none","intent","owner","mongo-proof").contains(change)) verify(configuration)
                    .requireCompletedStopPurge(purge,PipelineRebuildCoordinator.operationId(purge),originalNode);
            verifyNoInteractions(ownership);
        } finally {
            if (change.equals("interrupted")) Thread.interrupted();
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void anUnpreparedDeletionDoesNotProbeForACacheReceiptThatCannotExist(boolean resume) {
        var configuration=mock(MongoConfigurationDomain.class); var cache=mock(MongoCacheDomain.class);
        var artifacts=mock(ArtifactStore.class); var mappings=mock(PipelineStateMappings.class);
        var preparations=mock(PipelineStatePreparations.class); var lifecycle=mock(PipelineRetirements.class);
        var retirement=mock(PipelineCacheRetirements.class); var sources=mock(SrsStores.class);
        var consumers=mock(SrsConsumerStore.class); var notes=mock(RequiredNoteStore.class);
        var ownership=mock(PipelineActuationOwnership.class); var control=mock(PipelineActuationOwnership.Control.class);
        var operators=mock(HazelcastOperatorReadiness.class);
        var original=new PipelineResource("pipeline",null,List.of(),null,null,null,null,null);
        var scope=new PipelineIntentScope("cluster",1,"cache","pipeline",1);
        var held=new java.util.concurrent.atomic.AtomicReference<PipelineRetirementPreparation>();
        var receipt=mock(PipelineRetirementReceipt.class);
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(configuration.artifacts()).thenReturn(artifacts); when(artifacts.get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates()).thenReturn(mappings); when(configuration.preparations()).thenReturn(preparations);
        when(mappings.read("pipeline")).thenAnswer(call -> Optional.of(new PipelineStateMapping("pipeline",1,
                held.get()==null?PipelineStateMapping.Phase.ACTIVE:PipelineStateMapping.Phase.RETIRING,
                held.get()==null?null:held.get().request().operationId())));
        when(preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation("pipeline",1,PipelinePreparation.Phase.UNASSIGNED,null,null,null)));
        when(configuration.intents()).thenReturn(mock(PipelineIntentStore.class)); when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(notes); when(configuration.rebuilds()).thenReturn(mock(PipelineStateRebuilds.class));
        when(configuration.retireValidation(any(),same(cache),any(),any())).thenAnswer(call -> { ((Runnable)call.getArgument(3)).run(); return true; });
        when(cache.pipelineRetirements(any(),any())).thenReturn(retirement); when(cache.srs(any(),any())).thenReturn(sources);
        when(sources.consumers()).thenReturn(consumers); when(ownership.controlAfterPass(scope,true,java.time.Duration.ofSeconds(5))).thenReturn(control);
        when(lifecycle.begin(any())).thenAnswer(call -> {
            var preparation=mock(PipelineRetirementPreparation.class);
            when(preparation.request()).thenReturn(call.getArgument(0)); held.set(preparation); return preparation;
        });
        when(lifecycle.pending(eq(scope),anyString())).thenAnswer(call -> Optional.ofNullable(held.get()));
        when(retirement.completed(any(),any())).thenThrow(new AssertionError("no durable receipt can exist for an empty original cache"));
        when(retirement.retire(any(),any(),eq(Optional.empty()))).thenReturn(receipt);
        when(consumers.guardedBy(any())).thenAnswer(call -> { ((Runnable)call.getArgument(0)).run(); return consumers; });
        when(notes.guardedBy(any())).thenAnswer(call -> { ((Runnable)call.getArgument(0)).run(); return notes; });
        var node=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),new WorkloadOwner("node","boot"),1,0,1);
        var deletion=new NativePipelineDeletion(configuration,cache,new CacheBusinessScope("cluster",1,"cache"),ownership,() -> node,() -> {},
                mock(Engine.class),mock(EngineLifecycleActuator.class),operators,mock(HazelcastExecutionPlans.class),mock(ConnectorProvisioner.class));
        if (resume) {
            var retained=mock(PipelineRetirementPreparation.class);
            when(retained.request()).thenReturn(new PipelineRetirementRequest("original-delete",scope,CanonicalHash.of(original),Optional.empty()));
            held.set(retained);
        }

        deletion.prepare(original,CanonicalHash.of(original)).run();

        verify(retirement).retire(held.get(),node,Optional.empty());
        verify(lifecycle).complete(receipt);
        verify(configuration).retireValidation(eq(held.get()),same(cache),eq(node),any());
        verify(lifecycle,times(resume?0:1)).begin(any());
        verify(operators,atLeastOnce()).requireRetired(eq(scope),isNull(),any());
        verify(control,atLeastOnce()).requireActive();
        verify(control).close();
        verify(ownership).controlAfterPass(scope,true,java.time.Duration.ofSeconds(5));
    }

    @Test void aCommandDelayedByAuditCannotAdoptARecreatedSameHashPipeline() {
        var configuration=mock(MongoConfigurationDomain.class); var cache=mock(MongoCacheDomain.class);
        var artifacts=mock(ArtifactStore.class); var mappings=mock(PipelineStateMappings.class); var preparations=mock(PipelineStatePreparations.class);
        var lifecycle=mock(PipelineRetirements.class); var retirement=mock(PipelineCacheRetirements.class);
        var sources=mock(SrsStores.class); var ownership=mock(PipelineActuationOwnership.class);
        var original=new PipelineResource("pipeline",null,List.of(),null,null,null,null,null);
        var generation=new AtomicLong(1); var control=mock(PipelineActuationOwnership.Control.class);
        when(configuration.artifacts()).thenReturn(artifacts); when(artifacts.get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates()).thenReturn(mappings); when(configuration.preparations()).thenReturn(preparations);
        when(mappings.read("pipeline")).thenAnswer(call -> Optional.of(new PipelineStateMapping("pipeline",generation.get(),PipelineStateMapping.Phase.ACTIVE,null)));
        when(preparations.read("pipeline")).thenAnswer(call -> Optional.of(new PipelinePreparation("pipeline",generation.get(),PipelinePreparation.Phase.UNASSIGNED,null,null,null)));
        when(configuration.intents()).thenReturn(mock(PipelineIntentStore.class)); when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(mock(RequiredNoteStore.class)); when(configuration.rebuilds()).thenReturn(mock(PipelineStateRebuilds.class));
        when(cache.pipelineRetirements(any(),any())).thenReturn(retirement); when(cache.srs(any(),any())).thenReturn(sources);
        when(sources.consumers()).thenReturn(mock(SrsConsumerStore.class)); when(ownership.controlAfterPass(any(),anyBoolean(),any())).thenReturn(control);
        doThrow(new TapstateException(IoError.PIPELINE_INTENT_FENCED,Map.of(),null)).when(lifecycle).begin(any());
        var node=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),new WorkloadOwner("node","boot"),1,0,1);
        var deletion=new NativePipelineDeletion(configuration,cache,new CacheBusinessScope("cluster",1,"cache"),ownership,() -> node,() -> {},
                mock(Engine.class),mock(EngineLifecycleActuator.class),mock(HazelcastOperatorReadiness.class),mock(HazelcastExecutionPlans.class),mock(ConnectorProvisioner.class));
        var command=deletion.prepare(original,CanonicalHash.of(original));
        generation.set(2);
        assertThatThrownBy(command::run).isInstanceOf(TapstateException.class);
        verify(lifecycle,never()).begin(any());
        verify(ownership,never()).controlAfterPass(any(),anyBoolean(),any());
    }
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void deletionSelectsTheHandoffFromThePostAuditIntent(boolean nowStopped) {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var ownership = mock(PipelineActuationOwnership.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        var hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var mapping = new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null);
        var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var preparation = new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.COMPLETE,
                scope, UUID.randomUUID().toString(), node);
        var stopped = Optional.of(new PipelineIntentSnapshot(scope, 1, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash)));
        when(configuration.pipelineDeletionSnapshot("pipeline", false)).thenReturn(
                new MongoConfigurationDomain.PipelineDeletionSnapshot(mapping, preparation,
                        nowStopped ? Optional.empty() : stopped, Optional.empty()));
        when(configuration.pipelineDeletionSnapshot("pipeline", true)).thenReturn(
                new MongoConfigurationDomain.PipelineDeletionSnapshot(mapping, preparation,
                        nowStopped ? stopped : Optional.empty(), Optional.of(original)));
        when(cache.pipelineStates(scope).read("pipeline")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", "STOPPED", 1L, java.time.Instant.EPOCH)));
        var refusal = ThreeLayerStorePort.refused();
        when(nowStopped ? ownership.controlForStoppedDelete(scope, Duration.ofSeconds(5))
                : ownership.controlAfterPass(scope, false, Duration.ofSeconds(5))).thenThrow(refusal);
        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, mock(Engine.class), mock(EngineLifecycleActuator.class),
                mock(HazelcastOperatorReadiness.class), mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        var command = deletion.prepare(original, hash);
        assertThatThrownBy(command::run).isSameAs(refusal);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "generation,false", "definition,false", "preparation,false", "running-intent,false",
            "generation,true", "definition,true", "preparation,true", "running-intent,true"})
    void aWaitingDeletionRevalidatesItsOriginalAuthorityBeforeRetirement(String changed, boolean stopped) {
        var configuration=mock(MongoConfigurationDomain.class); var cache=mock(MongoCacheDomain.class);
        var artifacts=mock(ArtifactStore.class); var mappings=mock(PipelineStateMappings.class);
        var preparations=mock(PipelineStatePreparations.class); var intents=mock(PipelineIntentStore.class);
        var lifecycle=mock(PipelineRetirements.class); var retirement=mock(PipelineCacheRetirements.class);
        var ownership=mock(PipelineActuationOwnership.class); var control=mock(PipelineActuationOwnership.Control.class);
        var original=new PipelineResource("pipeline",null,List.of(),null,null,null,null,null);
        var scope=new PipelineIntentScope("cluster",1,"cache","pipeline",1);
        var generation=new AtomicLong(1);
        var definition=new java.util.concurrent.atomic.AtomicReference<>(original);
        var preparation=new java.util.concurrent.atomic.AtomicReference<>(new PipelinePreparation(
                "pipeline",1,PipelinePreparation.Phase.UNASSIGNED,null,null,null));
        var intent=new java.util.concurrent.atomic.AtomicReference<PipelineIntentSnapshot>();
        when(configuration.artifacts()).thenReturn(artifacts);
        when(artifacts.get("pipeline")).thenAnswer(call -> Optional.of(definition.get()));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenAnswer(call -> Optional.of(new PipelineStateMapping(
                "pipeline",generation.get(),PipelineStateMapping.Phase.ACTIVE,null)));
        when(configuration.preparations()).thenReturn(preparations);
        when(preparations.read("pipeline")).thenAnswer(call -> Optional.of(preparation.get()));
        when(configuration.intents()).thenReturn(intents);
        when(intents.load("pipeline")).thenAnswer(call -> Optional.ofNullable(intent.get()));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(mock(RequiredNoteStore.class));
        when(configuration.rebuilds()).thenReturn(mock(PipelineStateRebuilds.class));
        when(cache.pipelineRetirements(any(),any())).thenReturn(retirement);
        var srs=mock(SrsStores.class); when(cache.srs(any(),any())).thenReturn(srs);
        when(srs.consumers()).thenReturn(mock(SrsConsumerStore.class));
        if (stopped) {
            var nodeFence = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                    new WorkloadOwner("node", "boot"), 1, 0, 1);
            preparation.set(new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope,
                    UUID.randomUUID().toString(), nodeFence));
            intent.set(new PipelineIntentSnapshot(scope, 1, new io.tapstate.core.lifecycle.DesiredState(
                    "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, CanonicalHash.of(original))));
            var state = mock(StateStore.class);
            when(cache.pipelineStates(scope)).thenReturn(state);
            when(state.read("pipeline")).thenReturn(Optional.of(new io.tapstate.core.lifecycle.CheckpointDoc(
                    "pipeline", "STOPPED", 1L, java.time.Instant.EPOCH)));
        }
        when(stopped ? ownership.controlForStoppedDelete(scope, Duration.ofSeconds(5))
                : ownership.controlAfterPass(scope, true, Duration.ofSeconds(5))).thenAnswer(call -> {
            switch (changed) {
                case "generation" -> generation.set(2);
                case "definition" -> definition.set(new PipelineResource("pipeline",null,List.of(io.tapstate.core.model.SourceRef.bare("another_source")),null,null,null,null,null));
                case "preparation" -> preparation.set(new PipelinePreparation("pipeline",2,PipelinePreparation.Phase.UNASSIGNED,null,null,null));
                case "running-intent" -> intent.set(new PipelineIntentSnapshot(scope,1,
                        new io.tapstate.core.lifecycle.DesiredState("pipeline",io.tapstate.core.lifecycle.PipelineState.RUNNING,CanonicalHash.of(original))));
                default -> throw new AssertionError(changed);
            }
            return control;
        });
        var node=new WorkloadClaimFence(new WorkloadClaimKey("cluster",WorkloadClaimType.NODE_SESSION,"node"),new WorkloadOwner("node","boot"),1,0,1);
        var deletion=new NativePipelineDeletion(configuration,cache,new CacheBusinessScope("cluster",1,"cache"),ownership,() -> node,() -> {},
                mock(Engine.class),mock(EngineLifecycleActuator.class),mock(HazelcastOperatorReadiness.class),
                mock(HazelcastExecutionPlans.class),mock(ConnectorProvisioner.class));
        var command=deletion.prepare(original,CanonicalHash.of(original));
        assertThatThrownBy(command::run).isInstanceOf(TapstateException.class);
        verify(lifecycle,never()).begin(any());
        verify(lifecycle,never()).begin(any(), any());
        verify(retirement,never()).retire(any(),any(),any());
        verify(control).close();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void retiringProofFallsBackToCompletedCacheReceiptWhenLocalLeaseIsLost(boolean cacheReceiptCompleted) {
        var configuration = mock(MongoConfigurationDomain.class);
        var cache = mock(MongoCacheDomain.class);
        var artifacts = mock(ArtifactStore.class);
        var mappings = mock(PipelineStateMappings.class);
        var preparations = mock(PipelineStatePreparations.class);
        var intents = mock(PipelineIntentStore.class);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var sources = mock(SrsStores.class);
        var consumers = mock(SrsConsumerStore.class);
        var notes = mock(RequiredNoteStore.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var stateStore = mock(StateStore.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        var hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var cacheOriginal = Optional.of(new PipelineRetirementRequest.CacheOriginal(claim, 2L));
        var request = new PipelineRetirementRequest("resume-op", scope, hash, cacheOriginal);
        var prep = new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope,
                UUID.randomUUID().toString(), node);
        var held = mock(PipelineRetirementPreparation.class);
        var receipt = mock(PipelineRetirementReceipt.class);
        when(held.request()).thenReturn(request);
        when(held.previousPreparation()).thenReturn(prep);
        when(receipt.preparation()).thenReturn(held);
        when(configuration.artifacts()).thenReturn(artifacts);
        when(artifacts.get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.RETIRING, "resume-op")));
        when(configuration.preparations()).thenReturn(preparations);
        when(preparations.read("pipeline")).thenReturn(Optional.of(prep));
        when(configuration.intents()).thenReturn(intents);
        when(intents.load("pipeline")).thenReturn(Optional.empty());
        when(configuration.retirements()).thenReturn(lifecycle);
        when(lifecycle.pending(scope, "resume-op")).thenReturn(Optional.of(held));
        when(lifecycle.completed("pipeline", "resume-op")).thenReturn(Optional.empty());
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(configuration.requiredNotes()).thenReturn(notes);
        when(configuration.rebuilds()).thenReturn(mock(PipelineStateRebuilds.class));
        when(configuration.retireValidation(any(), same(cache), any(), any())).thenReturn(true);
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(cache.srs(any(), any())).thenReturn(sources);
        when(cache.pipelineStates(scope)).thenReturn(stateStore);
        when(stateStore.read("pipeline")).thenReturn(Optional.of(
                new io.tapstate.core.lifecycle.CheckpointDoc("pipeline", io.tapstate.core.lifecycle.StateJson.of(
                        io.tapstate.core.lifecycle.PipelineState.STOPPED), 2L, java.time.Instant.now())));
        when(sources.consumers()).thenReturn(consumers);
        when(consumers.guardedBy(any())).thenReturn(consumers);
        when(consumers.forPipeline(scope)).thenReturn(List.of());
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.retirements(scope, "resume-op")).thenReturn(List.of());
        when(ownership.controlAfterPass(scope, false, Duration.ofSeconds(5))).thenReturn(control);
        when(control.claim()).thenReturn(claim);
        var leaseLost = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        doThrow(leaseLost).when(control).requireActive();
        // First completed() call during loadDeletionContext returns empty (not alreadyRetired);
        // subsequent fallback probe inside verifyRetiringProof sees either completed receipt or empty.
        when(retirement.completed(held, node)).thenReturn(Optional.empty(),
                cacheReceiptCompleted ? Optional.of(receipt) : Optional.empty());
        when(retirement.retire(held, node, cacheOriginal)).thenReturn(receipt);

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, mock(Engine.class), mock(EngineLifecycleActuator.class),
                mock(HazelcastOperatorReadiness.class), mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));
        var command = deletion.prepare(original, hash);
        if (cacheReceiptCompleted) {
            command.run();
            verify(lifecycle).complete(receipt);
        } else {
            assertThatThrownBy(command::run).isSameAs(leaseLost);
            verify(lifecycle, never()).complete(any());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(value = io.tapstate.core.lifecycle.PipelineState.class,
            names = {"COMPLETED", "FAILED"})
    void terminalPipelineWithConsumedRunningIntentDeletesWithoutStopping(
            io.tapstate.core.lifecycle.PipelineState terminalState) {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var consumers = mock(SrsConsumerStore.class);
        var notes = mock(RequiredNoteStore.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var terminal = new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", io.tapstate.core.lifecycle.StateJson.of(terminalState),
                2L, java.time.Instant.EPOCH);
        var consumedRunning = new PipelineIntentSnapshot(scope, 1L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.RUNNING, hash));
        var preparation = new PipelinePreparation(
                "pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);
        var receipt = mock(PipelineRetirementReceipt.class);
        var held = new java.util.concurrent.atomic.AtomicReference<PipelineRetirementPreparation>();

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(preparation));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(consumedRunning));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(configuration.retireValidation(any(), same(cache), any(), any())).thenAnswer(call -> {
            ((Runnable) call.getArgument(3)).run();
            return true;
        });
        when(cache.pipelineStates(scope).read("pipeline")).thenReturn(Optional.of(terminal));
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(cache.srs(any(), any()).consumers()).thenReturn(consumers);
        when(ownership.controlAfterPass(scope, false, Duration.ofSeconds(5))).thenReturn(control);
        when(control.claim()).thenReturn(claim);
        when(lifecycle.begin(any(), eq(consumedRunning))).thenAnswer(call -> {
            var prep = mock(PipelineRetirementPreparation.class);
            when(prep.request()).thenReturn(call.getArgument(0));
            held.set(prep);
            return prep;
        });
        when(receipt.preparation()).thenAnswer(call -> held.get());
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(retirement.retire(any(), any(), any())).thenReturn(receipt);
        when(consumers.guardedBy(any())).thenAnswer(call -> { ((Runnable) call.getArgument(0)).run(); return consumers; });
        when(notes.guardedBy(any())).thenAnswer(call -> { ((Runnable) call.getArgument(0)).run(); return notes; });

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, mock(Engine.class), mock(EngineLifecycleActuator.class),
                operators, mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        deletion.prepare(original, hash).run();

        verify(lifecycle).begin(any(), eq(consumedRunning));
        verify(lifecycle, never()).begin(any());
        verify(lifecycle).complete(receipt);
        verify(control).close();
    }

    @Test void completedPipelineDeletionFencesConsumedRunningIntentAgainstConcurrentStart() {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var completed = new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                2L, java.time.Instant.EPOCH);
        var consumedRunning = new PipelineIntentSnapshot(scope, 1L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.RUNNING, hash));
        var preparation = new PipelinePreparation(
                "pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(preparation));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(consumedRunning));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(cache.pipelineStates(scope).read("pipeline")).thenReturn(Optional.of(completed));
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(ownership.controlAfterPass(scope, false, Duration.ofSeconds(5))).thenReturn(control);
        when(control.claim()).thenReturn(claim);
        when(lifecycle.begin(any(), eq(consumedRunning)))
                .thenThrow(new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null));

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, mock(Engine.class), mock(EngineLifecycleActuator.class),
                operators, mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        assertThatThrownBy(() -> deletion.prepare(original, hash).run())
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));

        verify(lifecycle).begin(any(), eq(consumedRunning));
        verify(lifecycle, never()).begin(any());
        verify(retirement, never()).retire(any(), any(), any());
        verify(lifecycle, never()).complete(any());
        verify(control).close();
    }

    @Test void completedPipelineWithPendingRestartIntentIsStillRefused() {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var completed = new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                2L, java.time.Instant.EPOCH);
        var pendingRestart = new PipelineIntentSnapshot(scope, 2L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.RUNNING, hash, false, "asm-1", true, 2L));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(
                new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node)));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(pendingRestart));
        when(cache.pipelineStates(scope).read("pipeline")).thenReturn(Optional.of(completed));

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                mock(PipelineActuationOwnership.class), () -> node, () -> {}, mock(Engine.class),
                mock(EngineLifecycleActuator.class), mock(HazelcastOperatorReadiness.class),
                mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        assertThatThrownBy(() -> deletion.prepare(original, hash))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(io.tapstate.control.core.ArtifactError.PIPELINE_NOT_STOPPED);
                    assertThat(failure.args())
                            .containsEntry("actual", "COMPLETED")
                            .containsEntry("desired", "RUNNING");
                });
    }

    @Test void completedPipelineWithRetainedTerminalRunReleasesHotStateBeforeDeleting() {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var consumers = mock(SrsConsumerStore.class);
        var notes = mock(RequiredNoteStore.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var engine = mock(Engine.class);
        var plans = mock(HazelcastExecutionPlans.class, RETURNS_DEEP_STUBS);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var execution = new ExecutionFence(scope, claim);
        var manifest = new io.tapstate.runtime.engine.OperatorRunManifest("pipeline", execution, List.of());
        var run = mock(Engine.Run.class);
        when(run.jobId()).thenReturn(42L);
        when(run.operatorManifest()).thenReturn(manifest);
        when(run.isCarryingAJob()).thenReturn(false);
        when(run.awaitTerminal(Duration.ofSeconds(30))).thenReturn(true);
        when(engine.captureRun("pipeline")).thenReturn(Optional.of(run));

        var completed = new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                2L, java.time.Instant.EPOCH);
        var consumedRunning = new PipelineIntentSnapshot(scope, 1L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.RUNNING, hash));
        var preparation = new PipelinePreparation(
                "pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);
        var receipt = mock(PipelineRetirementReceipt.class);
        var held = new java.util.concurrent.atomic.AtomicReference<PipelineRetirementPreparation>();

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(preparation));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(consumedRunning));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(configuration.retireValidation(any(), same(cache), any(), any())).thenAnswer(call -> {
            ((Runnable) call.getArgument(3)).run();
            return true;
        });
        when(cache.pipelineStates(scope).read("pipeline")).thenReturn(Optional.of(completed));
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(cache.srs(any(), any()).consumers()).thenReturn(consumers);
        when(ownership.controlAfterPass(scope, false, Duration.ofSeconds(5))).thenReturn(control);
        when(control.claim()).thenReturn(claim);
        when(operators.isolate(eq(scope), eq(claim), any())).thenReturn(List.of(manifest));
        when(lifecycle.begin(any(), eq(consumedRunning))).thenAnswer(call -> {
            var prep = mock(PipelineRetirementPreparation.class);
            when(prep.request()).thenReturn(call.getArgument(0));
            held.set(prep);
            return prep;
        });
        when(receipt.preparation()).thenAnswer(call -> held.get());
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(retirement.retire(any(), any(), any())).thenReturn(receipt);
        when(consumers.guardedBy(any())).thenAnswer(call -> { ((Runnable) call.getArgument(0)).run(); return consumers; });
        when(notes.guardedBy(any())).thenAnswer(call -> { ((Runnable) call.getArgument(0)).run(); return notes; });

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, engine, mock(EngineLifecycleActuator.class),
                operators, plans, mock(ConnectorProvisioner.class));

        deletion.prepare(original, hash).run();

        verify(run).cancel();
        verify(operators).releaseHot(manifest);
        verify(plans.forRun(eq(execution), any())).forget("pipeline");
        verify(lifecycle).complete(receipt);
    }

    @Test void resumingAlreadyRetiredDeletionReleasesRetiredHotStateAndTranslatesHashDrift() {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var consumers = mock(SrsConsumerStore.class);
        var notes = mock(RequiredNoteStore.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var engine = mock(Engine.class);
        var plans = mock(HazelcastExecutionPlans.class, RETURNS_DEEP_STUBS);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var priorScope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var priorManifest = new io.tapstate.runtime.engine.OperatorRunManifest("pipeline", new ExecutionFence(priorScope, claim), List.of());
        var priorRun = mock(Engine.Run.class);
        when(priorRun.operatorManifest()).thenReturn(priorManifest);
        when(priorRun.isCarryingAJob()).thenReturn(false);
        when(engine.captureRun("pipeline")).thenReturn(Optional.of(priorRun));

        var currentManifest = new io.tapstate.runtime.engine.OperatorRunManifest("pipeline", new ExecutionFence(scope, claim), List.of());
        var request = new PipelineRetirementRequest("op-resume", scope, hash,
                Optional.of(new PipelineRetirementRequest.CacheOriginal(claim, 2L)));
        var pending = mock(PipelineRetirementPreparation.class);
        when(pending.request()).thenReturn(request);
        var receipt = mock(PipelineRetirementReceipt.class);
        when(receipt.preparation()).thenReturn(pending);
        var preparation = new PipelinePreparation(
                "pipeline", 2, PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.RETIRING, "op-resume")));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(preparation));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(configuration.retireValidation(any(), same(cache), any(), any())).thenReturn(true);
        when(lifecycle.pending(scope, "op-resume")).thenReturn(Optional.of(pending));
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(cache.srs(any(), any()).consumers()).thenReturn(consumers);
        when(retirement.completed(pending, node)).thenReturn(Optional.of(receipt));
        when(retirement.retire(any(), any(), any())).thenReturn(receipt);
        when(ownership.controlAfterPass(scope, true, Duration.ofSeconds(5))).thenReturn(control);
        when(operators.isolate(eq(scope), eq(claim), any())).thenReturn(List.of(currentManifest));
        when(consumers.guardedBy(any())).thenReturn(consumers);
        when(notes.guardedBy(any())).thenReturn(notes);

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, engine, mock(EngineLifecycleActuator.class),
                operators, plans, mock(ConnectorProvisioner.class));

        deletion.prepare(original, hash).run();

        verify(configuration).requireRetiredPipelinePredecessor(scope, priorScope);
        verify(operators).releaseRetiredHot(currentManifest);
        verify(lifecycle).complete(receipt);

        // Concurrent artifact edit during deletion translates a fenced failure into VERSION_CONFLICT.
        var modified = new PipelineResource("pipeline", null,
                List.of(io.tapstate.core.model.SourceRef.bare("another_source")), null, null, null, null, null);
        when(lifecycle.complete(receipt)).thenThrow(new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null));
        when(configuration.artifacts().get("pipeline"))
                .thenReturn(Optional.of(original), Optional.of(original), Optional.of(modified));
        var retry = deletion.prepare(original, hash);
        assertThatThrownBy(retry::run)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(io.tapstate.control.core.ArtifactError.VERSION_CONFLICT));
    }

    @Test void capturedRunCancellationTimeoutThrowsJobStillEnding() {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var engine = mock(Engine.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var execution = new ExecutionFence(scope, claim);
        var manifest = new io.tapstate.runtime.engine.OperatorRunManifest("pipeline", execution, List.of());
        var run = mock(Engine.Run.class);
        when(run.operatorManifest()).thenReturn(manifest);
        when(run.awaitTerminal(Duration.ofSeconds(30))).thenReturn(false);
        when(engine.captureRun("pipeline")).thenReturn(Optional.of(run));

        var completed = new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.COMPLETED),
                2L, java.time.Instant.EPOCH);
        var consumedRunning = new PipelineIntentSnapshot(scope, 1L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.RUNNING, hash));
        var preparation = new PipelinePreparation(
                "pipeline", 1, PipelinePreparation.Phase.COMPLETE, scope, UUID.randomUUID().toString(), node);

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(preparation));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(consumedRunning));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(cache.pipelineStates(scope).read("pipeline")).thenReturn(Optional.of(completed));
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(ownership.controlAfterPass(scope, false, Duration.ofSeconds(5))).thenReturn(control);
        when(control.claim()).thenReturn(claim);

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, engine, mock(EngineLifecycleActuator.class),
                operators, mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        var command = deletion.prepare(original, hash);
        assertThatThrownBy(command::run)
                .isInstanceOfSatisfying(TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(io.tapstate.runtime.engine.EngineError.JOB_STILL_ENDING));
        verify(run).cancel();
        verify(lifecycle, never()).begin(any(), any());
    }

    @Test void firstClearPurgeHandoffDeletesThroughFirstClearPath() {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var consumers = mock(SrsConsumerStore.class);
        var notes = mock(RequiredNoteStore.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var purgeIntent = new PipelineIntentSnapshot(scope, 1L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash, true));
        var successorIntent = new PipelineIntentSnapshot(scope, 2L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash, false));
        var unassigned = new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.UNASSIGNED, null, null, null);
        var held = new java.util.concurrent.atomic.AtomicReference<PipelineRetirementPreparation>();
        var receipt = mock(PipelineRetirementReceipt.class);

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.preparations().read("pipeline")).thenReturn(Optional.of(unassigned));
        when(configuration.intents().load("pipeline")).thenReturn(Optional.of(purgeIntent), Optional.of(successorIntent));
        when(configuration.intents().firstClearResult(eq(purgeIntent), any()))
                .thenReturn(Optional.of(PipelineIntentStore.FirstClearResult.CLEARED));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(configuration.retireValidation(any(), same(cache), any(), any())).thenReturn(true);
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(cache.srs(any(), any()).consumers()).thenReturn(consumers);
        when(ownership.controlAfterPass(scope, true, Duration.ofSeconds(5))).thenReturn(control);
        when(lifecycle.beginAfterFirstClear(any(), eq(successorIntent), eq(purgeIntent))).thenAnswer(call -> {
            var prep = mock(PipelineRetirementPreparation.class);
            when(prep.request()).thenReturn(call.getArgument(0));
            held.set(prep);
            return prep;
        });
        when(receipt.preparation()).thenAnswer(call -> held.get());
        when(retirement.retire(any(), any(), any())).thenReturn(receipt);
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(consumers.guardedBy(any())).thenReturn(consumers);
        when(notes.guardedBy(any())).thenReturn(notes);

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, mock(Engine.class), mock(EngineLifecycleActuator.class),
                operators, mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        deletion.prepare(original, hash).run();

        verify(lifecycle).beginAfterFirstClear(any(), eq(successorIntent), eq(purgeIntent));
        verify(lifecycle).complete(receipt);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {
            "complete", "operation-drift", "preparation-unassigned",
            "preparation-wrong-scope", "phase-rebuilding", "unexpected-run"})
    void rebuiltPurgeHandoffDeletesThroughSuccessorAndRejectsPostPrepareDrift(String scenario) {
        var configuration = mock(MongoConfigurationDomain.class, RETURNS_DEEP_STUBS);
        var cache = mock(MongoCacheDomain.class, RETURNS_DEEP_STUBS);
        var lifecycle = mock(PipelineRetirements.class);
        var retirement = mock(PipelineCacheRetirements.class);
        var consumers = mock(SrsConsumerStore.class);
        var notes = mock(RequiredNoteStore.class);
        var ownership = mock(PipelineActuationOwnership.class);
        var control = mock(PipelineActuationOwnership.Control.class);
        var operators = mock(HazelcastOperatorReadiness.class);
        var engine = mock(Engine.class);
        var original = new PipelineResource("pipeline", null, List.of(), null, null, null, null, null);
        String hash = CanonicalHash.of(original);
        var gen1Scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var gen2Scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var node = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node"),
                new WorkloadOwner("node", "boot"), 1, 0, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "pipeline"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var purge = new PipelineIntentSnapshot(gen1Scope, 7L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash, true, hash, false, null));
        String rebuildOp = PipelineRebuildCoordinator.operationId(purge);
        var successor = new PipelineIntentSnapshot(gen2Scope, 8L, new io.tapstate.core.lifecycle.DesiredState(
                "pipeline", io.tapstate.core.lifecycle.PipelineState.STOPPED, hash));
        var stopped = new io.tapstate.core.lifecycle.CheckpointDoc(
                "pipeline", io.tapstate.core.lifecycle.StateJson.of(io.tapstate.core.lifecycle.PipelineState.STOPPED),
                1L, java.time.Instant.EPOCH);
        var mappingRef = new java.util.concurrent.atomic.AtomicReference<>(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.REBUILDING, rebuildOp));
        var prepRef = new java.util.concurrent.atomic.AtomicReference<>(
                new PipelinePreparation("pipeline", 2, PipelinePreparation.Phase.COMPLETE, gen2Scope, UUID.randomUUID().toString(), node));
        var intentRef = new java.util.concurrent.atomic.AtomicReference<>(purge);
        var observedRun = new java.util.concurrent.atomic.AtomicReference<Engine.Run>();
        var held = new java.util.concurrent.atomic.AtomicReference<PipelineRetirementPreparation>();
        var receipt = mock(PipelineRetirementReceipt.class);

        when(configuration.artifacts().get("pipeline")).thenReturn(Optional.of(original));
        when(configuration.pipelineStates().read("pipeline")).thenAnswer(call -> Optional.of(mappingRef.get()));
        when(configuration.pipelineState(eq("pipeline"), any())).thenAnswer(call -> {
            var rebuilt = new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, rebuildOp);
            mappingRef.set(rebuilt);
            intentRef.set(successor);
            return Optional.of(rebuilt);
        });
        when(configuration.preparations().read("pipeline")).thenAnswer(call -> Optional.of(prepRef.get()));
        when(configuration.intents().load("pipeline")).thenAnswer(call -> Optional.of(intentRef.get()));
        when(configuration.retirements()).thenReturn(lifecycle);
        when(configuration.requiredNotes()).thenReturn(notes);
        when(configuration.retireValidation(any(), same(cache), any(), any())).thenReturn(true);
        when(cache.pipelineStates(gen2Scope).read("pipeline")).thenReturn(Optional.of(stopped));
        when(cache.pipelineRetirements(any(), any())).thenReturn(retirement);
        when(cache.srs(any(), any()).consumers()).thenReturn(consumers);
        when(ownership.controlForStoppedDelete(gen2Scope, Duration.ofSeconds(5))).thenReturn(control);
        when(control.claim()).thenReturn(claim);
        when(engine.captureRun("pipeline")).thenAnswer(call -> Optional.ofNullable(observedRun.get()));
        when(operators.isolate(eq(gen2Scope), eq(claim), any())).thenAnswer(call -> {
            if ("phase-rebuilding".equals(scenario)) {
                mappingRef.set(new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.REBUILDING, "other"));
            } else if ("unexpected-run".equals(scenario)) {
                observedRun.set(mock(Engine.Run.class));
            }
            return List.of();
        });
        when(lifecycle.begin(any(), eq(successor))).thenAnswer(call -> {
            var prep = mock(PipelineRetirementPreparation.class);
            when(prep.request()).thenReturn(call.getArgument(0));
            held.set(prep);
            return prep;
        });
        when(receipt.preparation()).thenAnswer(call -> held.get());
        when(retirement.retire(any(), any(), any())).thenReturn(receipt);
        when(lifecycle.complete(receipt)).thenReturn(mock(PipelineRetirementResult.class));
        when(consumers.guardedBy(any())).thenReturn(consumers);
        when(notes.guardedBy(any())).thenReturn(notes);

        var deletion = new NativePipelineDeletion(configuration, cache, new CacheBusinessScope("cluster", 1, "cache"),
                ownership, () -> node, () -> {}, engine, mock(EngineLifecycleActuator.class),
                operators, mock(HazelcastExecutionPlans.class), mock(ConnectorProvisioner.class));

        var command = deletion.prepare(original, hash);
        switch (scenario) {
            case "operation-drift" -> mappingRef.set(
                    new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, "other-op"));
            case "preparation-unassigned" -> prepRef.set(
                    new PipelinePreparation("pipeline", 2, PipelinePreparation.Phase.UNASSIGNED, null, null, null));
            case "preparation-wrong-scope" -> prepRef.set(
                    new PipelinePreparation("pipeline", 1, PipelinePreparation.Phase.COMPLETE, gen1Scope, UUID.randomUUID().toString(), node));
            default -> { }
        }

        if ("complete".equals(scenario)) {
            command.run();
            verify(lifecycle).begin(any(), eq(successor));
            verify(lifecycle).complete(receipt);
        } else {
            assertThatThrownBy(command::run).isInstanceOfSatisfying(TapstateException.class,
                    failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
            verify(lifecycle, never()).begin(any(), any());
            verify(lifecycle, never()).complete(any());
        }
    }

}
