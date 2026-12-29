package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.SourceMode;
import io.tapstate.core.model.SourceRef;
import io.tapstate.core.model.SourceResource;
import io.tapstate.core.model.TableRef;
import io.tapstate.core.model.canonical.CanonicalHash;
import io.tapstate.spi.store.*;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

class ThreeLayerClearingStartTest {
    @ParameterizedTest
    @CsvSource({"true,true,true,false", "false,true,true,true", "true,false,true,true", "true,true,false,true"})
    void onlyAStartCarryingAnExplicitPrecedingClearCanDeferRetainedSelectionPreparation(
            boolean previouslyClearing, boolean clears, boolean reassembles, boolean mustPrepare) {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.intents()).thenReturn(intents);
        when(intents.guardedBy(any())).thenReturn(intents);
        String hash = "a".repeat(64);
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 5,
                new DesiredState("pipeline", PipelineState.STOPPED, hash, previouslyClearing))));
        var next = new DesiredState("pipeline", PipelineState.RUNNING, hash, clears, null, reassembles, 9L);
        when(intents.compareAndSet(scope, 5, next)).thenReturn(true);
        var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        var inputs = new io.tapstate.spi.store.PipelinePreparationInputs(hash, Map.of(), Map.of(), java.util.List.of());
        var port = new ThreeLayerStorePort(configuration, bound, original -> { throw failure; }, (original, captured) -> {
            assertThat(original).isEqualTo(scope);
            assertThat(captured).isSameAs(inputs);
            throw failure;
        });
        var store = port.desired();
        var snapshot = store.readForStart("pipeline");
        var preparation = Optional.of(new io.tapstate.spi.store.DesiredStore.StartPreparation(scope, inputs));

        if (mustPrepare) {
            assertThatThrownBy(() -> store.save(next)).isSameAs(failure);
            assertThatThrownBy(() -> store.saveStart(next, snapshot, preparation)).isSameAs(failure);
            verify(intents, never()).compareAndSet(any(), anyLong(), any());
        } else {
            store.save(next);
            store.saveStart(next, snapshot, preparation);
            verify(intents, times(2)).compareAndSet(scope, 5, next);
        }
        verify(intents, times(2)).load("pipeline");
    }

    @org.junit.jupiter.api.Test
    void retainedTransitionDuringClearingStopRebuildReportsConflictInsteadOfFenced() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.REBUILDING, "full-pending")));
        when(configuration.intents()).thenReturn(intents);
        String hash = "b".repeat(64);
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 7,
                new DesiredState("pipeline", PipelineState.STOPPED, hash, true))));
        var port = new ThreeLayerStorePort(configuration, bound, original -> {});
        var store = port.desired();

        assertThatThrownBy(() -> store.readForRetainedTransition("pipeline"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "pipeline");
                });
        assertThatThrownBy(() -> store.readForStart("pipeline"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "pipeline");
                });
        assertThatThrownBy(() -> port.state().read("pipeline"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "pipeline");
                });
        assertThatThrownBy(() -> port.state().readForArtifactChange("pipeline", "source"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "source");
                });
    }

    @org.junit.jupiter.api.Test
    void staleRetainedCommitDuringClearingRebuildReportsConflictAndPreservesOtherFences() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(configuration.intents()).thenReturn(intents);
        when(intents.guardedBy(any())).thenReturn(intents);
        String hash = "b".repeat(64);
        var running = new DesiredState("pipeline", PipelineState.RUNNING, hash, false);
        var paused = new DesiredState("pipeline", PipelineState.PAUSED, hash, false);
        var keepingStop = new DesiredState("pipeline", PipelineState.STOPPED, hash, false);
        var clearingStop = new DesiredState("pipeline", PipelineState.STOPPED, hash, true);

        // Read while ACTIVE, then a concurrent clearing stop advances intent revision and enters REBUILDING.
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null)));
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 7, running)));
        var port = new ThreeLayerStorePort(configuration, bound, original -> {});
        var store = port.desired();
        var stale = store.readForRetainedTransition("pipeline");

        when(intents.compareAndSet(scope, 7L, paused)).thenReturn(false);
        when(intents.compareAndSet(scope, 7L, keepingStop)).thenReturn(false);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.REBUILDING, "full-pending")));
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 8, clearingStop)));

        assertThatThrownBy(() -> store.commitRetainedTransition(paused, stale))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "pipeline");
                });
        assertThatThrownBy(() -> store.commitRetainedTransition(keepingStop, stale))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "pipeline");
                });

        // Unrelated revision fence while ACTIVE or REBUILDING without a clearing intent stays WORKLOAD_CLAIM_FENCED.
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null)));
        assertFenced(() -> store.commitRetainedTransition(paused, stale));

        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.REBUILDING, "full-pending")));
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 8, keepingStop)));
        assertFenced(() -> store.commitRetainedTransition(paused, stale));

        // Different-generation clearing rebuild preserves WORKLOAD_CLAIM_FENCED instead of 409 conflict.
        var nextScope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 3);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 3, PipelineStateMapping.Phase.REBUILDING, "full-next")));
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(nextScope, 9, clearingStop)));
        assertFenced(() -> store.commitRetainedTransition(paused, stale));

        // Recheck failure preserves WORKLOAD_CLAIM_FENCED with the recheck error attached as suppressed.
        var configDown = new IllegalStateException("config unavailable");
        when(mappings.read("pipeline")).thenThrow(configDown);
        assertThatThrownBy(() -> store.commitRetainedTransition(paused, stale))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED);
                    assertThat(failure.getSuppressed()).containsExactly(configDown);
                });
    }

    @org.junit.jupiter.api.Test
    void stateReadFenceDuringClearingRebuildReportsConflictAndRethrowsOtherFailures() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var mappings = mock(PipelineStateMappings.class);
        var preparations = mock(PipelineStatePreparations.class);
        var intents = mock(PipelineIntentStore.class);
        var states = mock(StateStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var activeMapping = new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null);
        var rebuildingMapping = new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.REBUILDING, "full-pending");
        var clearingStop = new DesiredState("pipeline", PipelineState.STOPPED, "c".repeat(64), true);

        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(bound.cache()).thenReturn(cache);
        when(cache.pipelineStates(scope)).thenReturn(states);
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(configuration.preparations()).thenReturn(preparations);
        when(configuration.intents()).thenReturn(intents);
        var issuerNode = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.NODE_SESSION, "node-1"),
                new WorkloadOwner("node-1", "boot-1"), 1, 1, 1);
        when(preparations.read("pipeline")).thenReturn(Optional.of(new PipelinePreparation(
                "pipeline", 2L, PipelinePreparation.Phase.COMPLETE, scope,
                java.util.UUID.fromString("00000000-0000-0000-0000-000000000001").toString(), issuerNode)));
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 8, clearingStop)));

        var port = new ThreeLayerStorePort(configuration, bound, original -> {});
        var cacheFenced = new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
        var claimFenced = new TapstateException(IoError.WORKLOAD_CLAIM_FENCED, Map.of(), null);
        var unreadable = new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "pipeline", "field", "state"), null);

        // Scope resolved while ACTIVE, then CACHE read fences because a clearing rebuild committed.
        when(mappings.read("pipeline")).thenReturn(Optional.of(activeMapping), Optional.of(rebuildingMapping));
        doThrow(cacheFenced).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().read("pipeline"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "pipeline");
                });

        when(mappings.read("pipeline")).thenReturn(Optional.of(activeMapping), Optional.of(rebuildingMapping));
        doThrow(claimFenced).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().readForArtifactChange("pipeline", "source"))
                .isInstanceOfSatisfying(TapstateException.class, failure -> {
                    assertThat(failure.code()).isEqualTo(IoError.CLEARING_PIPELINE_INPUT_CONFLICT);
                    assertThat(failure.args()).containsEntry("pipeline", "pipeline").containsEntry("id", "source");
                });

        // No clearing rebuild active on recheck (ACTIVE or missing mapping) rethrows original fence unchanged.
        when(mappings.read("pipeline")).thenReturn(Optional.of(activeMapping), Optional.of(activeMapping));
        doThrow(cacheFenced).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().read("pipeline")).isSameAs(cacheFenced);

        when(mappings.read("pipeline")).thenReturn(Optional.of(activeMapping), Optional.empty());
        doThrow(cacheFenced).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().read("pipeline")).isSameAs(cacheFenced);

        // Different-generation clearing rebuild preserves original fence instead of reporting 409 conflict.
        var nextScope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 3);
        var nextRebuilding = new PipelineStateMapping("pipeline", 3, PipelineStateMapping.Phase.REBUILDING, "full-next");
        when(mappings.read("pipeline")).thenReturn(Optional.of(activeMapping), Optional.of(nextRebuilding));
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(nextScope, 9, clearingStop)));
        doThrow(cacheFenced).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().read("pipeline")).isSameAs(cacheFenced);

        // Recheck failure preserves original checkpoint fence with suppressed recheck context.
        var recheckFailed = new IllegalStateException("config unavailable");
        var freshCacheFenced = new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
        when(mappings.read("pipeline")).thenReturn(Optional.of(activeMapping)).thenThrow(recheckFailed);
        doThrow(freshCacheFenced).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().read("pipeline")).isSameAs(freshCacheFenced)
                .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(recheckFailed));

        // Non-fence failures pass through unchanged without rechecking REBUILDING.
        doReturn(Optional.of(activeMapping)).when(mappings).read("pipeline");
        doThrow(unreadable).when(states).read("pipeline");
        assertThatThrownBy(() -> port.state().read("pipeline")).isSameAs(unreadable);
    }

    @org.junit.jupiter.api.Test
    void rebuildingWithoutClearingIntentFallsThroughToFencedRefusal() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var otherScope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.REBUILDING, "full-pending")));
        when(configuration.intents()).thenReturn(intents);
        String hash = "c".repeat(64);
        var store = new ThreeLayerStorePort(configuration, bound, original -> {}).desired();

        // Deleted intent, non-clearing intent, and mismatched scope all fall through to WORKLOAD_CLAIM_FENCED.
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 1, null)));
        assertFenced(() -> store.readForStart("pipeline"));

        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(scope, 1,
                new DesiredState("pipeline", PipelineState.STOPPED, hash, false))));
        assertFenced(() -> store.readForStart("pipeline"));

        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(otherScope, 1,
                new DesiredState("pipeline", PipelineState.STOPPED, hash, true))));
        assertFenced(() -> store.readForStart("pipeline"));
    }

    @org.junit.jupiter.api.Test
    void retainedTransitionsAndExplicitStartsEnforceScopeAndAnalyticsContracts() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        var otherScope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 1, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.intents()).thenReturn(intents);
        when(intents.guardedBy(any())).thenReturn(intents);
        String hash = "d".repeat(64);
        var stopped = new DesiredState("pipeline", PipelineState.STOPPED, hash, false);
        var running = new DesiredState("pipeline", PipelineState.RUNNING, hash, false);
        var snapshot = new PipelineIntentSnapshot(scope, 3, stopped);
        when(intents.load("pipeline")).thenReturn(Optional.of(snapshot));
        when(intents.pipelineIds()).thenReturn(java.util.List.of("pipeline"));
        when(intents.compareAndSet(scope, 3L, stopped)).thenReturn(true);
        when(intents.compareAndSet(eq(scope), eq(3L), eq(running), any(PipelineIntentStore.RunAnalytics.class)))
                .thenReturn(true);
        when(intents.compareAndSet(eq(scope), eq(3L), eq(stopped), any(PipelineIntentStore.RunAnalytics.class)))
                .thenReturn(true);
        when(intents.compareAndSetExplicitStart(eq(scope), eq(3L), eq(running), any(PipelineIntentStore.RunAnalytics.class)))
                .thenReturn(true);

        var prepared = new java.util.concurrent.atomic.AtomicInteger();
        var port = new ThreeLayerStorePort(configuration, bound, (s, rev, in) -> prepared.incrementAndGet(), true);
        var store = port.desired();

        assertThat(store.read("pipeline")).contains(stopped);
        assertThat(store.pipelineIds()).containsExactly("pipeline");
        assertFenced(() -> store.delete("pipeline"));

        // Explicit start with analytics enabled runs prepareForStart(empty) and commits with analytics.
        store.saveExplicitStart(running);
        assertThat(prepared.get()).isEqualTo(1);

        // Retained transition validates pipelineId and commits with and without failure analytics.
        var startIntent = store.readForStart("pipeline");
        assertThat(store.commitRetainedTransition(stopped, startIntent)).isTrue();
        assertThat(store.commitRetainedTransition(stopped, startIntent, true)).isTrue();
        var otherPipeline = new DesiredState("other", PipelineState.STOPPED, hash, false);
        assertFenced(() -> store.commitRetainedTransition(otherPipeline, startIntent));

        // Explicit saveStart with captured inputs validates scope and hash before preparing and committing.
        var inputs = new PipelinePreparationInputs(hash, Map.of(), Map.of(), java.util.List.of());
        var validPrep = new DesiredStore.StartPreparation(scope, inputs);
        store.saveStart(running, startIntent, Optional.of(validPrep));
        assertThat(prepared.get()).isEqualTo(2);

        var wrongScopePrep = Optional.of(new DesiredStore.StartPreparation(otherScope, inputs));
        assertFenced(() -> store.saveStart(running, startIntent, wrongScopePrep));
        var wrongHashInputs = new PipelinePreparationInputs("e".repeat(64), Map.of(), Map.of(), java.util.List.of());
        var wrongHashPrep = Optional.of(new DesiredStore.StartPreparation(scope, wrongHashInputs));
        assertFenced(() -> store.saveStart(running, startIntent, wrongHashPrep));

        // Deferred start entry returns empty when deferFirstStart is disabled.
        var nonDeferring = new ThreeLayerStorePort(configuration, bound, original -> {}).desired();
        assertThat(nonDeferring.startEntry("pipeline")).isEmpty();
        assertThat(nonDeferring.commitRetainedStart(running, startIntent, validPrep)).isFalse();

        // Scope mismatch on load refuses readForStart and save.
        when(intents.load("pipeline")).thenReturn(Optional.of(new PipelineIntentSnapshot(otherScope, 4, stopped)));
        assertFenced(() -> store.readForStart("pipeline"));
        assertFenced(() -> store.save(running));
    }

    @org.junit.jupiter.api.Test
    void retainedStartAndClearingStopGuardDeferredTransitions() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var otherScope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 3);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.intents()).thenReturn(intents);
        when(configuration.keyMoveWindows()).thenReturn(mock(PipelineKeyMoveWindows.class));
        var preparations = mock(PipelineStatePreparations.class);
        when(configuration.preparations()).thenReturn(preparations);
        when(preparations.read("pipeline")).thenReturn(Optional.empty());
        when(intents.guardedBy(any())).thenReturn(intents);
        when(bound.cache()).thenReturn(mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class));
        String hash = "f".repeat(64);
        var running = new DesiredState("pipeline", PipelineState.RUNNING, hash, false);
        var clearingRunning = new DesiredState("pipeline", PipelineState.RUNNING, hash, true);
        var clearingStop = new DesiredState("pipeline", PipelineState.STOPPED, hash, true);
        var inputs = new PipelinePreparationInputs(hash, Map.of(), Map.of(), java.util.List.of());
        var prep = new DesiredStore.StartPreparation(scope, inputs);
        var zeroRev = new DesiredStore.StartIntent(Optional.empty(), Optional.of(scope), 0L);
        var retained = new DesiredStore.StartIntent(Optional.of(clearingStop), Optional.of(scope), 4L);

        var store = new ThreeLayerStorePort(configuration, bound, (s, rev, in) -> {}, true).desired();
        assertThat(store.commitRetainedStart(running, zeroRev, prep)).isFalse();
        assertThat(store.commitRetainedStart(clearingRunning, retained, prep)).isFalse();
        var otherScopePrep = new DesiredStore.StartPreparation(otherScope, inputs);
        assertFenced(() -> store.commitRetainedStart(running, retained, otherScopePrep));
        var wrongHashRetainedPrep = new DesiredStore.StartPreparation(scope,
                new PipelinePreparationInputs("0".repeat(64), Map.of(), Map.of(), java.util.List.of()));
        assertFenced(() -> store.commitRetainedStart(running, retained, wrongHashRetainedPrep));

        when(configuration.commitRetainedStart(eq(scope), eq(4L), eq(running), eq(inputs), any(), any(), any()))
                .thenReturn(MongoConfigurationDomain.RetainedStart.SAVED,
                        MongoConfigurationDomain.RetainedStart.FALLBACK,
                        MongoConfigurationDomain.RetainedStart.VERSION_CONFLICT);
        assertThat(store.commitRetainedStart(running, retained, prep)).isTrue();
        assertThat(store.commitRetainedStart(running, retained, prep)).isFalse();
        assertThatThrownBy(() -> store.commitRetainedStart(running, retained, prep))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.control.core.PipelineError.VERSION_CONFLICT));

        // Clearing stop outcomes: SAVED, VERSION_CONFLICT, FENCED.
        var clearingIntent = new DesiredStore.ClearingStopIntent(retained, true);
        when(intents.compareAndSetClearingStop(eq(scope), eq(4L), eq(clearingStop), any()))
                .thenReturn(PipelineIntentStore.ClearingStopWrite.SAVED,
                        PipelineIntentStore.ClearingStopWrite.VERSION_CONFLICT,
                        PipelineIntentStore.ClearingStopWrite.FENCED);
        assertThat(store.commitClearingStop(clearingStop, clearingIntent)).isTrue();
        assertThatThrownBy(() -> store.commitClearingStop(clearingStop, clearingIntent, true))
                .isInstanceOfSatisfying(TapstateException.class, failure ->
                        assertThat(failure.code()).isEqualTo(io.tapstate.control.core.PipelineError.VERSION_CONFLICT));
        assertFenced(() -> store.commitClearingStop(clearingStop, clearingIntent, true));
    }

    @org.junit.jupiter.api.Test
    void clearingStartAfterCompletedStopClearDefersPreparationAcrossRevisionEdits() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(
                new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null)));
        when(configuration.intents()).thenReturn(intents);
        when(intents.guardedBy(any())).thenReturn(intents);
        String oldHash = "a".repeat(64);
        String newHash = "b".repeat(64);
        var previous = new DesiredState("pipeline", PipelineState.STOPPED, oldHash, false);
        var rebuilt = new DesiredState("pipeline", PipelineState.RUNNING, newHash, true, null, true, 1L);
        var intent = new DesiredStore.StartIntent(Optional.of(previous), Optional.of(scope), 6L, true);
        when(intents.compareAndSet(scope, 6L, rebuilt)).thenReturn(true);
        var failure = new TapstateException(IoError.PIPELINE_INTENT_FENCED, Map.of(), null);
        var port = new ThreeLayerStorePort(configuration, bound, original -> { throw failure; },
                (original, captured) -> { throw failure; }, true);
        var store = port.desired();

        store.saveStart(rebuilt, intent, Optional.empty());
        verify(intents).compareAndSet(scope, 6L, rebuilt);
    }

    @ParameterizedTest
    @CsvSource({
            "STOPPED,true,true,true,true,true",
            "STOPPED,true,true,false,true,false",
            "STOPPED,true,true,true,false,false",
            "STOPPED,true,false,true,true,false",
            "RUNNING,true,true,true,true,false",
            "STOPPED,false,true,true,true,false"
    })
    void uncapturedRebuildDefersOnlyWhenCompletedClearMatchesTheCurrentIntent(
            PipelineState previousState, boolean purges, boolean reassembles, boolean completedClear,
            boolean sameIntent, boolean defers) {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var mappings = mock(PipelineStateMappings.class);
        var intents = mock(PipelineIntentStore.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var mapping = new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(configuration.pipelineStates()).thenReturn(mappings);
        when(mappings.read("pipeline")).thenReturn(Optional.of(mapping));
        when(configuration.intents()).thenReturn(intents);
        when(intents.guardedBy(any())).thenReturn(intents);
        var old = new DesiredState("pipeline", previousState, "a".repeat(64), false);
        var next = new DesiredState("pipeline", PipelineState.RUNNING, "b".repeat(64), purges, null, reassembles, 9L);
        var previous = new PipelineIntentSnapshot(scope, 5, old);
        when(intents.load("pipeline")).thenReturn(Optional.of(previous));
        var observed = sameIntent ? previous : new PipelineIntentSnapshot(scope, 4, old);
        when(configuration.startSnapshot("pipeline")).thenReturn(Optional.of(
                new MongoConfigurationDomain.StartSnapshot(null, mapping, null, Optional.of(observed), completedClear)));
        when(intents.compareAndSet(scope, 5, next)).thenReturn(true);
        var prepare = new java.util.concurrent.atomic.AtomicInteger();
        var store = new ThreeLayerStorePort(configuration, bound,
                (original, revision, inputs) -> prepare.incrementAndGet()).desired();

        store.save(next);

        verify(intents).compareAndSet(scope, 5, next);
        assertThat(prepare.get()).isEqualTo(defers ? 0 : 1);
    }

    @org.junit.jupiter.api.Test
    void startIntentUsesTheResolvedSnapshotAndFiltersTombstones() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var mapping = new PipelineStateMapping("pipeline", 2, PipelineStateMapping.Phase.ACTIVE, null);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        var stopped = new DesiredState("pipeline", PipelineState.STOPPED, "c".repeat(64), false);
        var intent = new PipelineIntentSnapshot(scope, 7, stopped);
        var tombstone = new PipelineIntentSnapshot(scope, 8, null);
        var stale = new PipelineIntentSnapshot(new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1), 7, stopped);
        when(configuration.startSnapshot("pipeline")).thenReturn(
                Optional.of(new MongoConfigurationDomain.StartSnapshot(null, mapping, null, Optional.of(intent), true)),
                Optional.of(new MongoConfigurationDomain.StartSnapshot(null, mapping, null, Optional.of(tombstone), false)),
                Optional.of(new MongoConfigurationDomain.StartSnapshot(null, mapping, null, Optional.empty(), false)),
                Optional.of(new MongoConfigurationDomain.StartSnapshot(null, mapping, null, Optional.of(stale), true)));
        var store = new ThreeLayerStorePort(configuration, bound, (original, revision, inputs) -> {}).desired();

        assertThat(store.readForStart("pipeline"))
                .isEqualTo(new DesiredStore.StartIntent(Optional.of(stopped), Optional.of(scope), 7, true));
        assertThat(store.readForStart("pipeline"))
                .isEqualTo(new DesiredStore.StartIntent(Optional.empty(), Optional.of(scope), 8, false));
        assertThat(store.readForStart("pipeline"))
                .isEqualTo(new DesiredStore.StartIntent(Optional.empty(), Optional.of(scope), 0, false));
        assertFenced(() -> store.readForStart("pipeline"));
    }

    @org.junit.jupiter.api.Test
    void startIntentReadRefusesWhenTheBusinessContextIsLostAfterTheSnapshot() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var store = new ThreeLayerStorePort(configuration, bound, (original, revision, inputs) -> {}).desired();
        var fence = new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null);
        when(configuration.startSnapshot("pipeline")).thenAnswer(ignored -> {
            doThrow(fence).when(bound).requireBusiness();
            return Optional.empty();
        });

        assertThatThrownBy(() -> store.readForStart("pipeline")).isSameAs(fence);
    }

    @org.junit.jupiter.api.Test
    void retainedStartFallbackStillChecksPreparedCacheBeforeReturning() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var preparations = mock(PipelineStatePreparations.class);
        when(configuration.preparations()).thenReturn(preparations);
        when(bound.cache()).thenReturn(cache);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 2);
        var prepared = mock(PipelinePreparation.class);
        when(prepared.phase()).thenReturn(PipelinePreparation.Phase.COMPLETE);
        when(prepared.scope()).thenReturn(scope);
        when(preparations.read("pipeline")).thenReturn(Optional.of(prepared));
        var hash = "e".repeat(64);
        var stopped = new DesiredState("pipeline", PipelineState.STOPPED, hash, false);
        var running = new DesiredState("pipeline", PipelineState.RUNNING, hash, false);
        var original = new DesiredStore.StartIntent(Optional.of(stopped), Optional.of(scope), 5);
        var inputs = new PipelinePreparationInputs(hash, Map.of(), Map.of(), java.util.List.of());
        var mode = io.tapstate.core.model.ReadMode.CDC_ONLY;
        var captured = new DesiredStore.StartPreparation(scope, inputs).withReadMode(mode);
        when(configuration.commitRetainedStart(eq(scope), eq(5L), eq(running), eq(inputs), any(), any(), any()))
                .thenReturn(MongoConfigurationDomain.RetainedStart.FALLBACK);
        var store = new ThreeLayerStorePort(configuration, bound, (s, rev, in) -> {}).desired();

        assertThat(store.commitRetainedStart(running, original, captured)).isFalse();
        verify(cache).verifyRetainedTableSelection(eq(scope), eq(inputs), eq(mode), eq(false), any());
        var refused = new TapstateException(IoError.PIPELINE_CAPTURE_IDENTITY_UNPROVEN, Map.of(), null);
        doThrow(refused).when(cache).verifyRetainedTableSelection(eq(scope), eq(inputs), eq(mode), eq(false), any());
        assertThatThrownBy(() -> store.commitRetainedStart(running, original, captured)).isSameAs(refused);
    }

    @org.junit.jupiter.api.Test
    void retainedResumeChecksTheCurrentSelectionBeforeTheFencedWrite() {
        var configuration = mock(MongoConfigurationDomain.class);
        var bound = mock(StorageRuntime.Bound.class);
        var cache = mock(io.tapstate.adapters.mongostore.MongoCacheDomain.class);
        var preparations = mock(PipelineStatePreparations.class);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "pipeline", 1);
        when(bound.preparation()).thenReturn(new CachePreparation("setup",
                new CacheAuthScope("cluster", 1, StorageBinding.Mode.OP, "cache", 1)));
        when(bound.cache()).thenReturn(cache);
        when(configuration.preparations()).thenReturn(preparations);
        var prepared = mock(PipelinePreparation.class);
        when(prepared.phase()).thenReturn(PipelinePreparation.Phase.COMPLETE);
        when(prepared.scope()).thenReturn(scope);
        when(preparations.read("pipeline")).thenReturn(Optional.of(prepared));
        var source = new SourceResource("input", null, "file", Map.of(), SourceMode.CDC,
                List.of(TableRef.literal("orders"), TableRef.literal("customers")), null, null);
        var pipeline = new PipelineResource("pipeline", null, List.of(SourceRef.of("input", true, null)),
                null, null, null, null, null);
        when(configuration.artifacts()).thenReturn(new ReadOnlyArtifactSnapshot(List.of(source, pipeline), Optional.empty()));
        var hash = CanonicalHash.of(pipeline);
        var paused = new DesiredState("pipeline", PipelineState.PAUSED, hash, false);
        var original = new DesiredStore.StartIntent(Optional.of(paused), Optional.of(scope), 7);
        var running = new DesiredState("pipeline", PipelineState.RUNNING, hash, false);
        var store = new ThreeLayerStorePort(configuration, bound, ignored -> {
            throw new AssertionError("A retained resume must not prepare a new generation");
        }).desired();
        var retained = PipelinePreparationInputs.of(scope, pipeline, Map.of("input", source), Map.of("input", Set.of("orders")));
        when(cache.resolveAndVerifyRetainedSelection(eq(scope), any(), eq(ReadMode.SNAPSHOT_AND_CDC), eq(false), eq(Map.of()), any()))
                .thenAnswer(call -> call.<io.tapstate.adapters.mongostore.MongoCacheDomain.RetainedSelection>getArgument(1)
                        .resolve(retained, id -> Optional.empty()));
        when(configuration.commitRetainedResume(eq(scope), eq(7L), eq(running), any(), eq(false),
                eq(PipelineIntentStore.RunAnalytics.NONE), any())).thenReturn(true);
        var stale = new DesiredState("pipeline", PipelineState.RUNNING, "e".repeat(64), false);
        assertFenced(() -> store.commitRetainedTransition(stale, original));
        verify(cache, never()).resolveAndVerifyRetainedSelection(any(), any(), any(), anyBoolean(), any(), any());
        verify(configuration, never()).commitRetainedResume(any(), anyLong(), any(), any(), anyBoolean(), any(), any());

        var reassembled = new DesiredState("pipeline", PipelineState.RUNNING, hash, false, null, true, null);
        when(configuration.commitRetainedResume(eq(scope), eq(7L), eq(reassembled), any(), eq(true),
                eq(PipelineIntentStore.RunAnalytics.NONE), any())).thenReturn(true);

        assertThat(store.commitRetainedTransition(running, original)).isTrue();
        assertThat(store.commitRetainedTransition(reassembled, original)).isTrue();
        var order = inOrder(cache, configuration);
        order.verify(cache).resolveAndVerifyRetainedSelection(eq(scope), any(), eq(ReadMode.SNAPSHOT_AND_CDC), eq(false), eq(Map.of()), any());
        order.verify(configuration).commitRetainedResume(eq(scope), eq(7L), eq(running),
                argThat(admitted -> admitted.inputs().selectedTables().equals(Map.of("input", Set.of("orders", "customers")))),
                eq(false), eq(PipelineIntentStore.RunAnalytics.NONE), any());
        order.verify(cache).resolveAndVerifyRetainedSelection(eq(scope), any(), eq(ReadMode.SNAPSHOT_AND_CDC), eq(false), eq(Map.of()), any());
        order.verify(configuration).commitRetainedResume(eq(scope), eq(7L), eq(reassembled), any(), eq(true),
                eq(PipelineIntentStore.RunAnalytics.NONE), any());

        assertThat(store.reassemblePausedSourceRoutes(pipeline, original)).isFalse();
        var disabled = new SourceResource(source.id(), null, source.connector(), source.config(), source.mode(), source.tables(),
                new io.tapstate.core.model.Srs(null, null, null, null, false), null);
        when(configuration.artifacts()).thenReturn(new ReadOnlyArtifactSnapshot(List.of(disabled, pipeline), Optional.empty()));
        assertThatThrownBy(() -> store.commitRetainedTransition(running, original))
                .isInstanceOfSatisfying(TapstateException.class, error ->
                        assertThat(error.code()).isEqualTo(io.tapstate.control.core.SourceError.VERSION_CONFLICT));
        verify(configuration, times(2)).commitRetainedResume(any(), anyLong(), any(), any(), anyBoolean(), any(), any());
    }

    private static void assertFenced(org.assertj.core.api.ThrowableAssert.ThrowingCallable action) {
        assertThatThrownBy(action).isInstanceOfSatisfying(TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(IoError.WORKLOAD_CLAIM_FENCED));
    }
}
