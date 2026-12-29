package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.adapters.pdk.ConnectorProvisioner;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.dsl.DslParser;
import io.tapstate.core.model.OnFullLoad;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.SourceResource;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.*;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** A later edit must be checked from the captured start even when ordinary admission already succeeded. */
class NativeRetainedSelectionGuardTest {
    @Test
    void restoringASavedEditUsesTheOldLayoutAndProvesTheWholePipelineHash() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
        var parser = new DslParser();
        String definition = """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [{id: input, srs: false}]
                serve:
                  from: [orders, returns]
                  sync:
                    - id: copy
                      source: dest
                      rename: { prefix: live_ }
                      %s
                    - {id: archive, source: other}
                """;
        var legacy = (PipelineResource) parser.parse(definition.formatted(""));
        var previous = (PipelineResource) parser.parse(definition.formatted(
                "match_fields: [id]\n      match_fields_by_table: { live_returns: [ref], live_orders: [tenant, number] }"));
        var edited = (PipelineResource) parser.parse(definition.formatted("match_fields: [number, tenant]"));
        var changedRoute = (PipelineResource) parser.parse(definition.replace("live_", "new_").formatted(""));
        var owner = new WorkloadClaimFence(new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        var operation = java.util.UUID.randomUUID().toString();
        var receipts = List.of("live_orders", "live_returns").stream().map(table -> {
            var key = new SinkPreparationStore.Key(scope, PipelineNode.Purpose.SYNC, "copy", table);
            var fields = table.equals("live_orders") ? List.of("tenant", "number") : List.of("ref");
            var input = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.APPEND, true, fields, "b".repeat(64));
            return new SinkPreparationStore.Snapshot(input, operation, 2, SinkPreparationStore.Phase.READY, owner,
                    new SinkPreparationStore.Result(false));
        }).toList();
        var authoring = new PipelinePreparationInputs(io.tapstate.core.model.canonical.CanonicalHash.of(previous),
                Map.of(), Map.of(), List.of());
        var layout = SinkPreparationStore.MatchLayout.of(previous.serve());
        var batch = new SinkPreparationStore.StoppedBatch(authoring, receipts, java.util.Set.of(), layout);
        assertThat(StoreBackedDagSource.retainedMatchDefinition(edited, batch)).isEqualTo(previous);
        assertThat(StoreBackedDagSource.retainedMatchDefinition(legacy, batch)).isEqualTo(previous);
        assertThat(StoreBackedDagSource.retainedMatchDefinitionOrNull(changedRoute, batch)).isNull();
        assertThatThrownBy(() -> StoreBackedDagSource.retainedMatchDefinition(changedRoute, batch))
                .isInstanceOf(TapstateException.class);
        var missing = new SinkPreparationStore.StoppedBatch(authoring, List.of(receipts.getFirst()), java.util.Set.of(), layout);
        assertThatThrownBy(() -> StoreBackedDagSource.retainedMatchDefinition(edited, missing))
                .isInstanceOf(TapstateException.class);
        var lostLayout = new SinkPreparationStore.StoppedBatch(authoring, receipts, java.util.Set.of(), List.of());
        assertThatThrownBy(() -> StoreBackedDagSource.retainedMatchDefinition(edited, lostLayout))
                .isInstanceOf(TapstateException.class);
    }

    @Test
    void normalStartUsesTheCombinedCheckBeforePlanningItsModels() {
        var f = new Fixture();
        when(f.captures.retainedPlanningModels(eq(f.pass), eq(f.snapshot), eq(f.models), any()))
                .thenAnswer(call -> {
                    call.<PipelineCaptureCoordinator.RetainedStartCheck>getArgument(3).hasPreparedModels(() -> {});
                    return f.models;
                });
        doThrow(f.denied).when(f.preparer).verifyRetainedSourcesAndInspectSinks(eq(f.scope), eq(f.inputs),
                eq(ReadMode.SNAPSHOT_AND_CDC), eq(f.fence), any());
        assertThatThrownBy(f::inspect).isSameAs(f.denied);
        verify(f.summaries).readForCaptureStartup("flow");
        verify(f.preparer, never()).verifyRetainedSources(any(), any(), any());
        verify(f.preparer, never()).verifyRetainedSources(any(), any());
        verify(f.configuration, never()).requiredNotes();
        verify(f.configuration, never()).keyMoveWindows();

        doReturn(new PipelineCachePreparations.RetainedSinks(true, List.of())).when(f.preparer).verifyRetainedSourcesAndInspectSinks(eq(f.scope), eq(f.inputs),
                eq(ReadMode.SNAPSHOT_AND_CDC), eq(f.fence), any());
        var inspection = f.inspect();
        assertThat(inspection.models()).isSameAs(f.models);
        assertThat(inspection.connectorHashes()).isEmpty();
    }

    @Test
    void onlyTheEffectiveOrderedSelectionForEachFinalTableCanReuseTheOldCapture() {
        var scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
        var key = new SinkPreparationStore.Key(scope, PipelineNode.Purpose.SYNC, "sync_1", "live_orders");
        var inferred = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.APPEND, true);
        var selected = new SinkPreparationStore.Input(key, inferred.modelHash(), inferred.policy(), true,
                List.of("tenant", "number"), "c".repeat(64));
        var parser = new DslParser();
        String template = """
                version: tapstate/v1
                kind: pipeline
                id: flow
                source: [{id: input, srs: false}]
                serve:
                  from: [orders]
                  sync:
                    - source: dest
                      rename: { prefix: live_ }
                      %s
                """;
        var legacy = (PipelineResource) parser.parse(template.formatted(""));
        var override = (PipelineResource) parser.parse(template.formatted(
                "match_fields: [id]\n      match_fields_by_table: { live_orders: [tenant, number] }"));
        var reordered = (PipelineResource) parser.parse(template.formatted("match_fields: [number, tenant]"));
        NativePipelineRecovery.requireOriginalMatchFields(legacy, List.of(inferred));
        NativePipelineRecovery.requireOriginalMatchFields(override, List.of(selected));
        for (var changed : List.of(legacy, reordered, override)) {
            var old = changed == override ? inferred : selected;
            assertThatThrownBy(() -> NativePipelineRecovery.requireOriginalMatchFields(changed, List.of(old)))
                    .isInstanceOfSatisfying(TapstateException.class, failure ->
                            assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
        }
    }

    @Test
    void sourceRefusalStillWinsWhenTheRecoveryLookupFails() {
        var f = new Fixture();
        var unavailable = StorageRuntime.unavailable();
        doThrow(unavailable).when(f.summaries).readForCaptureStartup("flow");
        doThrow(f.denied).when(f.preparer).verifyRetainedSources(f.scope, f.inputs, ReadMode.SNAPSHOT_AND_CDC);
        assertThatThrownBy(f::inspect).isSameAs(f.denied);
        doNothing().when(f.preparer).verifyRetainedSources(f.scope, f.inputs, ReadMode.SNAPSHOT_AND_CDC);
        assertThatThrownBy(f::inspect).isSameAs(unavailable);
        verify(f.preparer, times(2)).verifyRetainedSources(f.scope, f.inputs, ReadMode.SNAPSHOT_AND_CDC);
        verifyNoInteractions(f.captures);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void completedRecoveryRestartsWithItsAuthoredOrigin(boolean explicit) {
        var f = new Fixture(true, explicit);
        var summary = new PipelineCacheRecovery(java.util.UUID.randomUUID().toString(), null, f.scope);
        when(f.summaries.readForCaptureStartup("flow")).thenReturn(Optional.of(summary));
        var notes = mock(RequiredNoteStore.class);
        when(f.configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.open(any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0), 1));
        String hash = "a".repeat(64);
        var artifact = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "unused", "1.0", null, null, hash, false);
        when(notes.origin(any())).thenReturn(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), artifact, f.source.config(), explicit ? Map.of("preImage", true) : Map.of()));
        when(f.configuration.recoveryCommands()).thenReturn(mock(StorageRecoveryCommands.class));
        doReturn(new PipelineCachePreparations.RetainedSinks(false, List.of())).when(f.preparer)
                .verifyRetainedSourcesAndInspectSinks(eq(f.scope), eq(f.inputs), eq(ReadMode.SNAPSHOT_AND_CDC), eq(f.fence), any());
        assertThat(f.inspect().connectorHashes()).containsExactlyEntriesOf(Map.of(f.source.connector(), hash));
        var inherited = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "unused", "1.0", null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", hash, false);
        when(f.connectors.resolveRetained(eq(notes), any(), any())).thenReturn(inherited);
        when(notes.origin(any())).thenReturn(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), inherited, f.source.config(), explicit ? Map.of() : Map.of("preImage", true)));
        assertThat(f.inspect().connectorHashes()).containsExactlyEntriesOf(Map.of(f.source.connector(), hash));
        when(notes.origin(any())).thenReturn(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), artifact, f.source.config(), explicit ? Map.of() : Map.of("preImage", true)));
        assertThatThrownBy(f::inspect).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        when(notes.origin(any())).thenReturn(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), inherited, f.source.config(), Map.of("preImage", false)));
        assertThatThrownBy(f::inspect).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
    }

    @Test
    void recoveryStillValidatesSourcesAndUsesThePinnedArtifact() {
        var f = new Fixture();
        var summary = new PipelineCacheRecovery(java.util.UUID.randomUUID().toString(), null, f.scope);
        when(f.summaries.readForCaptureStartup("flow")).thenReturn(Optional.of(summary));
        var notes = mock(RequiredNoteStore.class);
        when(f.configuration.requiredNotes()).thenReturn(notes);
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.open(any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0), 1));
        String hash = "a".repeat(64);
        when(notes.origin(any())).thenReturn(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture(
                f.source.connector(), hash, f.source.config()));
        when(f.configuration.recoveryCommands()).thenReturn(mock(StorageRecoveryCommands.class));
        var key = new SinkPreparationStore.Key(f.scope, PipelineNode.Purpose.SYNC, "dest", "orders");
        var previous = new SinkPreparationStore.Input(key, hash, OnFullLoad.APPEND, true, List.of("number"), "c".repeat(64));
        doThrow(f.denied)
                .doReturn(new PipelineCachePreparations.RetainedSinks(true, List.of(previous)))
                .doReturn(new PipelineCachePreparations.RetainedSinks(false, List.of()))
                .when(f.preparer).verifyRetainedSourcesAndInspectSinks(eq(f.scope), eq(f.inputs), eq(ReadMode.SNAPSHOT_AND_CDC), eq(f.fence), any());
        assertThatThrownBy(f::inspect).isSameAs(f.denied);
        assertThatThrownBy(f::inspect).isInstanceOfSatisfying(TapstateException.class, failure ->
                assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
        verify(f.configuration, never()).requiredNotes();
        assertThat(f.inspect().connectorHashes()).containsExactlyEntriesOf(Map.of(f.source.connector(), hash));
        verifyNoInteractions(f.captures);
    }

    @Test
    void generationSwitchAllowsCleanClearGenerationAndBlocksFullReplacementOrAppend() {
        var f = new Fixture();
        var preparations = mock(SinkPreparationStore.class);
        when(f.pass.sinkPreparations(f.fence)).thenReturn(preparations);
        var gen1 = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
        var gen2 = new PipelineIntentScope("cluster", 1, "cache", "flow", 2);
        var key = new SinkPreparationStore.Key(gen2, PipelineNode.Purpose.SYNC, "copy", "orders");
        var clearFull = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.CLEAR, true, List.of("id"), "b".repeat(64));
        var appendFull = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.APPEND, true, List.of("id"), "b".repeat(64));
        var clearCdcOnly = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.CLEAR, false, List.of("id"), "b".repeat(64));

        assertThat(NativePipelineRecovery.canSwitchGeneration(f.pass, gen1, List.of(appendFull))).isTrue();
        when(preparations.requiresFullReplacement()).thenReturn(false);
        assertThat(NativePipelineRecovery.canSwitchGeneration(f.pass, gen2, List.of(clearFull))).isTrue();
        assertThat(NativePipelineRecovery.canSwitchGeneration(f.pass, gen2, List.of(appendFull))).isFalse();
        assertThat(NativePipelineRecovery.canSwitchGeneration(f.pass, gen2, List.of(clearCdcOnly))).isFalse();
        assertThat(NativePipelineRecovery.canSwitchGeneration(f.pass, gen2, List.of())).isFalse();
        when(preparations.requiresFullReplacement()).thenReturn(true);
        assertThat(NativePipelineRecovery.canSwitchGeneration(f.pass, gen2, List.of(clearFull))).isFalse();
    }

    @Test
    void selectedMongoConnectorsAndReplayableRowOutputAreConsistent() {
        assertThat(StoreBackedDagSource.SELECTED_MONGO_CONNECTORS)
                .containsExactlyInAnyOrder("mongodb", "mongodb-atlas", "aliyun-db-mongodb", "tencent-db-mongodb");
        assertThat(StoreBackedDagSource.replayableRowOutput(new io.tapstate.core.model.TransformBody.Filter("after.active == true"))).isTrue();
        assertThat(StoreBackedDagSource.replayableRowOutput(new io.tapstate.core.model.TransformBody.Filter("op == 'd' ? before.active : after.active"))).isTrue();
        assertThat(StoreBackedDagSource.replayableRowOutput(new io.tapstate.core.model.TransformBody.Filter("op == 'c' && after.active"))).isFalse();
        assertThat(StoreBackedDagSource.replayableRowOutput(new io.tapstate.core.model.TransformBody.Filter("ts > 0 && after.active"))).isFalse();
        assertThat(StoreBackedDagSource.replayableRowOutput(new io.tapstate.core.model.TransformBody.MapProjection(
                Map.of("k", io.tapstate.core.model.FieldRule.computed("ts"))))).isFalse();
        assertThat(StoreBackedDagSource.replayableRowOutput(new io.tapstate.core.model.TransformBody.MapProjection(
                Map.of("k", io.tapstate.core.model.FieldRule.computed("after.code"))))).isTrue();
    }

    @Test
    void matchFieldSwitchWithChangedSourcePreparationThrowsCodedRefusalInsteadOfIllegalArgument() {
        var f = new Fixture();
        var key = new SinkPreparationStore.Key(f.scope, PipelineNode.Purpose.SYNC, "copy", "orders");
        var originalTarget = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.APPEND, true,
                List.of("id"), "b".repeat(64));
        var candidateTarget = new SinkPreparationStore.Input(key, "a".repeat(64), OnFullLoad.APPEND, true,
                List.of("order_no"), "c".repeat(64));
        var receipt = new SinkPreparationStore.Snapshot(originalTarget, java.util.UUID.randomUUID().toString(),
                2L, SinkPreparationStore.Phase.READY, f.fence, new SinkPreparationStore.Result(false));
        var channel = io.tapstate.spi.store.DirectChannelPreparation.of(f.scope, f.source,
                io.tapstate.core.model.ReadMode.SNAPSHOT_AND_CDC, null, List.of("orders", "items"));
        var reducedChannel = io.tapstate.spi.store.DirectChannelPreparation.of(f.scope, f.source,
                io.tapstate.core.model.ReadMode.SNAPSHOT_AND_CDC, null, List.of("orders"));
        var otherChannel = io.tapstate.spi.store.DirectChannelPreparation.of(f.scope, f.source,
                io.tapstate.core.model.ReadMode.CDC_ONLY, null, List.of("orders", "items"));
        var baselineAuthoring = new PipelinePreparationInputs("1".repeat(64), Map.of("input", "2".repeat(64)),
                Map.of("input", java.util.Set.of("orders", "items")), List.of(channel));
        var baseline = new SinkPreparationStore.StoppedBatch(baselineAuthoring, List.of(receipt),
                java.util.Set.of(key), List.of());

        var validCandidate = new PipelinePreparationInputs("9".repeat(64), Map.of("input", "2".repeat(64)),
                Map.of("input", java.util.Set.of("orders", "items")), List.of(channel));
        var accepted = NativeBusinessContext.verifiedMatchFieldChange("flow", key, baseline, validCandidate,
                List.of(candidateTarget), List.of());
        assertThat(accepted.targets()).containsExactly(candidateTarget);

        var emptyBaseline = new SinkPreparationStore.StoppedBatch(baselineAuthoring, List.of(),
                java.util.Set.of(), List.of());
        assertThatThrownBy(() -> NativeBusinessContext.verifiedMatchFieldChange("flow", key, emptyBaseline, validCandidate,
                List.of(), List.of()))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));

        var rejectedCandidates = List.of(
                baselineAuthoring,
                new PipelinePreparationInputs("9".repeat(64), Map.of("input", "3".repeat(64)),
                        Map.of("input", java.util.Set.of("orders", "items")), List.of(channel)),
                new PipelinePreparationInputs("9".repeat(64), Map.of("input", "2".repeat(64)),
                        Map.of("input", java.util.Set.of("orders")), List.of(reducedChannel)),
                new PipelinePreparationInputs("9".repeat(64), Map.of("input", "2".repeat(64)),
                        Map.of("input", java.util.Set.of("orders", "items")), List.of(otherChannel)));
        for (var mismatch : rejectedCandidates) {
            assertThatThrownBy(() -> NativeBusinessContext.verifiedMatchFieldChange("flow", key, baseline, mismatch,
                    List.of(candidateTarget), List.of()))
                    .isInstanceOfSatisfying(TapstateException.class, failure -> {
                        assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED);
                        assertThat(failure.args())
                                .containsEntry("pipeline", "flow")
                                .containsEntry("node", "copy")
                                .containsEntry("table", "orders");
                    });
        }

        assertThatThrownBy(() -> NativeBusinessContext.verifiedMatchFieldChange("flow", key, baseline, validCandidate,
                List.of(), List.of()))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(IoError.SYNC_MATCH_CHANGE_UNVERIFIED));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void completedRecoveryCanSwitchToDirectWithAProvenEquivalentSharedReader(boolean explicit) {
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var f = new Fixture(true, explicit, cache);
        var notes = mock(RequiredNoteStore.class);
        when(f.configuration.requiredNotes()).thenReturn(notes);
        when(f.configuration.recoveryCommands()).thenReturn(mock(StorageRecoveryCommands.class));
        when(f.summaries.readForCaptureStartup("flow")).thenReturn(Optional.of(new PipelineCacheRecovery(
                java.util.UUID.randomUUID().toString(), null, f.scope)));
        when(notes.guardedBy(any())).thenReturn(notes);
        when(notes.open(any())).thenAnswer(call -> new RequiredNoteScope(call.getArgument(0), 1));
        var artifact = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "unused", "1.0", null,
                "{\"configOptions\":{\"node\":{\"properties\":{\"preImage\":{\"type\":\"boolean\"}}}}}", "a".repeat(64), false);
        when(f.connectors.resolveRetained(eq(notes), any(), any())).thenReturn(artifact);
        when(notes.origin(any())).thenReturn(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), artifact, f.source.config(), explicit ? Map.of() : Map.of("preImage", true)));
        when(cache.retainedSourceRoutes(eq(f.scope), any())).thenReturn(f.inputs);
        doReturn(new PipelineCachePreparations.RetainedSinks(false, List.of())).when(f.preparer)
                .verifyRetainedSourcesAndInspectSinks(eq(f.scope), any(), eq(ReadMode.SNAPSHOT_AND_CDC), eq(f.fence), any());
        assertThat(f.inspect().connectorHashes()).containsEntry(f.source.connector(), artifact.contentHash());
        var shared = StoredArtifacts.requirePipeline(f.snapshot, "flow");
        var direct = new PipelineResource("flow", null, List.of(new io.tapstate.core.model.SourceRef.Spec(
                "input", false, shared.sourceReference("input").nodeConfig())), null, null, null, shared.settings(), null);
        var artifacts = mock(ArtifactStore.class);
        when(artifacts.list()).thenReturn(List.of(f.source, direct));
        var snapshot = ReadOnlyArtifactSnapshot.capture(artifacts);
        var consumers = mock(SrsConsumerStore.class);
        when(cache.srs(eq(PipelineConnectorExecutions.business(f.scope)), any())).thenReturn(
                new SrsStores(mock(SrsChainStore.class), mock(SrsModelStore.class), mock(SrsLogStore.class), consumers));
        assertThatThrownBy(() -> f.recovery.inspectCaptured(f.pass, snapshot, f.models))
                .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        String chain = io.tapstate.core.model.PipelineSourceConfig.chain(shared, f.source);
        var context = new SrsConsumerContext(new SrsConsumerKey(chain, "flow", "input"), 1);
        when(consumers.forPipeline(f.scope)).thenReturn(List.of(new SrsConsumerMembership(context, 1, false,
                f.inputs.selectedTables().get("input"), f.fence)));
        var sharedOrigin = io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), artifact, f.source.config(), Map.of());
        when(notes.originIfPresent(any())).thenReturn(Optional.of(sharedOrigin));
        assertThat(f.recovery.inspectCaptured(f.pass, snapshot, f.models).connectorHashes())
                .containsEntry(f.source.connector(), artifact.contentHash());
        var previous = new io.tapstate.adapters.pdk.ConnectorRef(List.of(), "unused", "1.0", null, null, artifact.contentHash(), false);
        when(notes.originIfPresent(any())).thenReturn(Optional.of(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capturePipeline(
                f.source.connector(), previous, f.source.config(), Map.of())));
        assertThatThrownBy(() -> f.recovery.inspectCaptured(f.pass, snapshot, f.models))
                .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
        when(notes.originIfPresent(any())).thenReturn(Optional.of(io.tapstate.adapters.pdk.ConnectorNoteOrigin.capture(
                f.source.connector(), "b".repeat(64), f.source.config())));
        assertThatThrownBy(() -> f.recovery.inspectCaptured(f.pass, snapshot, f.models))
                .isInstanceOfSatisfying(TapstateException.class, e -> assertThat(e.code()).isEqualTo(IoError.PIPELINE_INTENT_FENCED));
    }

    private static final class Fixture {
        final PipelineIntentScope scope = new PipelineIntentScope("cluster", 1, "cache", "flow", 1);
        final WorkloadClaimFence fence = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, "flow"),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        final CacheAuthScope auth = new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1);
        final MongoConfigurationDomain configuration = mock(MongoConfigurationDomain.class);
        final CacheRecoveryStore summaries = mock(CacheRecoveryStore.class);
        final PipelineFirstStatePreparer preparer = mock(PipelineFirstStatePreparer.class);
        final PipelineCaptureCoordinator captures = mock(PipelineCaptureCoordinator.class);
        final PipelineConvergencePass pass = mock(PipelineConvergencePass.class);
        final TapstateException denied = new TapstateException(IoError.PIPELINE_TABLE_SELECTION_REBUILD_REQUIRED,
                Map.of("pipeline", "flow", "tables", "input.customers"), null);
        final SourceResource source;
        final SourceModelSnapshot models;
        final ReadOnlyArtifactSnapshot snapshot;
        final PipelinePreparationInputs inputs;
        final ConnectorProvisioner connectors = mock(ConnectorProvisioner.class);
        final NativePipelineRecovery recovery;

        Fixture() { this(false); }

        Fixture(boolean repeat) { this(repeat, repeat); }

        Fixture(boolean repeat, boolean explicit) { this(repeat, explicit, mock(PipelineStoreViews.class)); }

        Fixture(boolean repeat, boolean explicit, PipelineStoreViews views) {
            var parser = new DslParser();
            source = (SourceResource) parser.parse("""
                    version: tapstate/v1
                    kind: source
                    id: input
                    connector: e2e_file
                    config: {uri: /fixture%s}
                    mode: cdc
                    tables: [orders, customers]
                    """.formatted(repeat ? ", preImage: true" : ""));
            var pipeline = (PipelineResource) parser.parse("""
                    version: tapstate/v1
                    kind: pipeline
                    id: flow
                    source: [{id: input, srs: true%s}]
                    settings: {read_mode: snapshot_and_cdc}
                    """.formatted(explicit ? ", nodeConfig: {preImage: true}" : ""));
            var artifacts = mock(ArtifactStore.class);
            when(artifacts.list()).thenReturn(List.of(source, pipeline));
            snapshot = ReadOnlyArtifactSnapshot.capture(artifacts);
            models = SourceModelSnapshot.capture("flow", List.of(source), mock(SchemaStore.class));
            inputs = models.preparationInputs(scope, pipeline, pipeline, Map.of(source.id(), source));
            when(configuration.keyMoveWindows()).thenReturn(mock(PipelineKeyMoveWindows.class));
            when(configuration.cacheRecoveries()).thenReturn(summaries);
            when(pass.scope()).thenReturn(scope);
            when(pass.claim()).thenReturn(fence);
            recovery = new NativePipelineRecovery(configuration, new CachePreparation("operation", auth), mock(StorePort.class), preparer,
                    connectors, mock(Engine.class), captures, mock(ExecutionAuthorization.class),
                    () -> {}, () -> true, views);
        }

        StoreBackedDagSource.CapturedStartGuard.Inspection inspect() {
            return recovery.inspectCaptured(pass, snapshot, models);
        }
    }
}
