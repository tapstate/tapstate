package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.core.common.ConnectorErrorDefinitions;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.spi.store.ConnectorRunBindings;
import io.tapstate.spi.store.IoError;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineIntentSnapshot;
import io.tapstate.spi.store.PipelineIntentStore;
import io.tapstate.spi.store.PipelineRunAttempt;
import io.tapstate.spi.store.PipelineStoreViews;
import io.tapstate.spi.store.RequiredNoteOwner;
import io.tapstate.spi.store.RequiredNoteScope;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class PipelineOutcomeReceiptsTest {
    @Test void lateReceiptsAndRemovedPipelinesCannotReopenOtherOccurrences() {
        var clock = mock(Clock.class);
        var at = Instant.now();
        when(clock.instant()).thenReturn(at);
        var sender = mock(CloudProductOutcomes.class);
        var pending = new ArrayList<Consumer<CloudProductOutcomes.Delivery>>();
        doAnswer(call -> {
            pending.add(call.getArgument(5));
            return null;
        }).when(sender).pipeline(anyString(), any(), anyLong(), any(), any(), any());
        var receipts = new PipelineOutcomeReceipts(sender, clock);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        receipts.terminal(scope, "pipeline_run_failed", 2, at);
        receipts.terminal(scope, "pipeline_run_failed", 2, at);
        receipts.terminal(scope, "pipeline_run_completed", 4, at);
        assertThat(pending).hasSize(2);
        pending.get(1).accept(CloudProductOutcomes.Delivery.ACCEPTED);
        pending.get(0).accept(CloudProductOutcomes.Delivery.RETRYABLE);
        receipts.activate(scope, at);
        pending.get(2).accept(CloudProductOutcomes.Delivery.RETRYABLE);
        when(clock.instant()).thenReturn(at.plusSeconds(60));
        receipts.terminal(scope, "pipeline_run_completed", 4, at);
        receipts.terminal(scope, "pipeline_run_failed", 2, at);
        receipts.retain(java.util.Set.of());
        receipts.retain(java.util.Set.of("orders"));
        assertThat(pending).hasSize(3);

        var replacement = new PipelineIntentScope("cluster", 1, "cache", "orders", 2);
        receipts.activate(replacement, at.plusSeconds(60));
        receipts.activate(scope, at);
        assertThat(pending).hasSize(4);
        verify(sender).pipeline(eq("pipeline_activated"), eq(replacement), eq(0L), eq(at.plusSeconds(60)), any(), any());
    }

    @Test void rereadingMoreThan4096RetainedCheckpointsOnlyResendsTheUnconfirmedOccurrence() {
        var at = Instant.now();
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> now.get());
        var sender = mock(CloudProductOutcomes.class);
        var receipts = new PipelineOutcomeReceipts(sender, clock);
        var attempts = new HashMap<String, Integer>();
        doAnswer(call -> {
            PipelineIntentScope scope = call.getArgument(1);
            int count = attempts.merge(scope.pipelineId(), 1, Integer::sum);
            Consumer<CloudProductOutcomes.Delivery> callback = call.getArgument(5);
            callback.accept(scope.pipelineId().equals("p0") && count == 1
                    ? CloudProductOutcomes.Delivery.RETRYABLE : CloudProductOutcomes.Delivery.ACCEPTED);
            return null;
        }).when(sender).pipeline(anyString(), any(), anyLong(), eq(at), any(), any());

        var states = new InMemoryStateStore();
        var views = mock(PipelineStoreViews.class);
        when(views.pipelineStates(any())).thenReturn(states);
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var reads = new ArrayList<Runnable>();
        try (var publisher = new NativePipelineRunProgressPublisher(mock(), mock(), mock(), () -> {}, member, mock())
                .withOutcomes(receipts)) {
            for (int i = 0; i < 4097; i++) {
                var scope = new PipelineIntentScope("cluster", 1, "cache", "p" + i, 1);
                states.create(scope.pipelineId(), StateJson.of(i % 2 == 0 ? PipelineState.FAILED : PipelineState.COMPLETED), at);
                var store = new ScopedPipelineStateStore(scope, () -> null, views, () -> {});
                publisher.observeTransitions(scope, store);
                reads.add(() -> store.read(scope.pipelineId()).orElseThrow());
            }
            reads.forEach(Runnable::run);
            reads.forEach(Runnable::run);
            assertThat(attempts).hasSize(4097);
            assertThat(attempts.values()).containsOnly(1);
            now.set(at.plusSeconds(30));
            reads.forEach(Runnable::run);
            now.set(at.plusSeconds(600));
            reads.reversed().forEach(Runnable::run);
            assertThat(attempts.remove("p0")).isEqualTo(2);
            assertThat(attempts.values()).hasSize(4096).containsOnly(1);
        }
    }

    @Test void usesOnlyTheOriginalRunBindingsAndFreezesParametersAcrossDeliveryAttempts() {
        var at = Instant.now();
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> now.get());
        var source = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var intent = new PipelineIntentSnapshot(source, 4, new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)));
        var intents = mock(PipelineIntentStore.class);
        var bound = new ConnectorRunBindings(source, 4, List.of(
                connector(source, "documents", PipelineNode.Purpose.CAPTURE, "mongodb-atlas"),
                connector(source, "warehouse", PipelineNode.Purpose.SYNC, "oracle")), null);
        when(intents.executionBindings(source)).thenReturn(Optional.of(new PipelineIntentStore.ExecutionBindings(bound, 4)));
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var store = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<BiConsumer<CheckpointDoc, ObservationFailure>> checkpointWritten = ArgumentCaptor.captor();
        ArgumentCaptor<Consumer<CheckpointDoc>> checkpointRead = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> payload = ArgumentCaptor.captor();
        ArgumentCaptor<Consumer<CloudProductOutcomes.Delivery>> delivery = ArgumentCaptor.captor();

        try (var publisher = new NativePipelineRunProgressPublisher(mock(), mock(), intents, () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, clock))) {
            publisher.observeTransitions(intent, store);
            verify(store).observeCheckpoints(checkpointWritten.capture(), checkpointRead.capture());
            var terminal = new CheckpointDoc("orders", StateJson.of(PipelineState.COMPLETED), 8, at);
            checkpointWritten.getValue().accept(terminal, null);
            verify(sender).pipeline(eq("pipeline_run_completed"), eq(source), eq(8L), eq(at), payload.capture(), delivery.capture());
            var dimensions = payload.getValue().get();
            assertThat(dimensions).containsExactlyInAnyOrderEntriesOf(Map.of("source_type", "mongodb", "connector_type", "mongodb-atlas"));

            delivery.getValue().accept(CloudProductOutcomes.Delivery.RETRYABLE);
            now.set(at.plusSeconds(30));
            when(intents.executionBindings(source)).thenReturn(Optional.of(new PipelineIntentStore.ExecutionBindings(bound, 5)));
            checkpointRead.getValue().accept(terminal);
            verify(sender, times(2)).pipeline(eq("pipeline_run_completed"), eq(source), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).isEqualTo(dimensions);
            verify(intents).executionBindings(source);

            String timeout = ConnectorErrorDefinitions.READ_TIMEOUT.code();
            checkpointWritten.getValue().accept(new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 9, at),
                    new ObservationFailure(timeout, Map.of("connector", "private", "timeout", "3s")));
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(source), eq(9L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "error_code", timeout, "error_category", "timeout", "failure_stage", "source_read", "failure_phase", "unknown"));
        }
    }

    private static ConnectorRunBindings.Binding connector(PipelineIntentScope scope, String node,
            PipelineNode.Purpose purpose, String connectorId) {
        var owner = RequiredNoteOwner.forNode(scope.bindingVersion(), new PipelineNode(scope.pipelineId(), node),
                purpose, scope.stateGeneration());
        return new ConnectorRunBindings.Binding(node, purpose, connectorId, "1", "a".repeat(64),
                new RequiredNoteScope(owner, 1), null, null);
    }

    @Test void replayUsesTheScopedCheckpointEvidenceWithoutLookingUpThePipelineAgain() {
        var at = Instant.parse("2026-12-01T00:00:10Z");
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var attempt = PipelineRunAttempt.started(at.minusSeconds(2), null,
                new PipelineRunAttempt.Dimensions("mysql", "mysql", "view"));
        var intent = new PipelineIntentSnapshot(scope, 4, new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)), attempt);
        var checkpoint = new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 8, at);
        var state = mock(io.tapstate.spi.store.StateStore.class, withSettings().extraInterfaces(PipelineRunAttempt.TerminalSource.class));
        when(state.read("orders")).thenReturn(Optional.of(checkpoint));
        var proof = new MongoCacheDomain.PipelineTerminalAnalytics(attempt, null, "running", at.minusSeconds(1));
        when(((PipelineRunAttempt.TerminalSource) state).terminalFor(same(checkpoint))).thenReturn(proof);
        var views = mock(PipelineStoreViews.class);
        when(views.pipelineStates(scope)).thenReturn(state);
        var scoped = new ScopedPipelineStateStore(intent, () -> null, views, () -> {});
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var cache = mock(MongoCacheDomain.class);
        var intents = mock(PipelineIntentStore.class);
        var sender = mock(CloudProductOutcomes.class);
        try (var publisher = new NativePipelineRunProgressPublisher(cache, mock(), intents, () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, Clock.fixed(at, ZoneOffset.UTC)))) {
            publisher.observeTransitions(intent, scoped);
            assertThat(scoped.read("orders")).contains(checkpoint);
            assertThat(scoped.terminalFor(checkpoint)).isNull();
            verify(sender).task(eq("pipeline_start_success"), eq(attempt), eq(at.minusSeconds(1)), any(), any());
            ArgumentCaptor<Supplier<Map<String, Object>>> parameters = ArgumentCaptor.captor();
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(scope), eq(8L), eq(at), parameters.capture(), any());
            assertThat(parameters.getValue().get()).containsEntry("failure_phase", "running")
                    .containsEntry("attempt_id", attempt.attemptId().toString()).containsEntry("source_type", "mysql");
            verifyNoInteractions(cache, intents);
        }
    }

    @Test void replaysOnlyTheStoredFailureCodeForTheObservedCheckpoint() {
        var at = Instant.now();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var intent = new PipelineIntentSnapshot(scope, 5, new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)));
        var cache = mock(MongoCacheDomain.class);
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var store = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<Consumer<CheckpointDoc>> replay = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> payload = ArgumentCaptor.captor();
        var failed = new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 8, at);
        var laterFailure = new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 10, at.plusSeconds(1));
        String timeout = ConnectorErrorDefinitions.READ_TIMEOUT.code();
        var attempt = PipelineRunAttempt.started(at.minusSeconds(3), null);
        when(cache.pipelineTerminalAnalytics(eq(scope), eq(failed), any()))
                .thenReturn(Optional.of(new MongoCacheDomain.PipelineTerminalAnalytics(attempt, timeout)));
        when(cache.pipelineTerminalAnalytics(eq(scope), eq(laterFailure), any())).thenReturn(Optional.empty());

        try (var publisher = new NativePipelineRunProgressPublisher(cache, mock(), mock(), () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, Clock.fixed(at.plusSeconds(2), ZoneOffset.UTC)))) {
            publisher.observeTransitions(intent, store);
            verify(store).observeCheckpoints(any(), replay.capture());
            replay.getValue().accept(failed);
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(scope), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "error_code", timeout, "error_category", "timeout", "failure_stage", "source_read", "failure_phase", "unknown",
                    "operation_id", attempt.operationId().toString(), "attempt_id", attempt.attemptId().toString(),
                    "retry_count", 0, "duration_ms", 3000L));
            verify(sender).task(eq("pipeline_run_start"), eq(attempt), eq(attempt.startedAt()), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "operation_id", attempt.operationId().toString(), "attempt_id", attempt.attemptId().toString(),
                    "retry_count", 0));

            replay.getValue().accept(laterFailure);
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(scope), eq(10L), eq(at.plusSeconds(1)), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyEntriesOf(Map.of("failure_phase", "unknown"));
            assertThat(payload.getValue().get()).containsExactlyEntriesOf(Map.of("failure_phase", "unknown"));
            verify(cache).pipelineTerminalAnalytics(eq(scope), eq(laterFailure), any());

            var unreadable = new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 12, at.plusSeconds(2));
            when(cache.pipelineTerminalAnalytics(eq(scope), eq(unreadable), any()))
                    .thenThrow(new TapstateException(IoError.DOCUMENT_UNREADABLE, Map.of("id", "fixture"), null));
            replay.getValue().accept(unreadable);
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(scope), eq(12L), eq(at.plusSeconds(2)), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyEntriesOf(Map.of("failure_phase", "unknown"));
            assertThat(payload.getValue().get()).containsExactlyEntriesOf(Map.of("failure_phase", "unknown"));
            verify(cache).pipelineTerminalAnalytics(eq(scope), eq(unreadable), any());
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "false,starting", "true,starting", "false,running", "true,running",
            "false,unknown", "true,unknown", "false,completed", "true,completed", "true,skew", "false,skew"})
    void terminalAndRestartUseTheSameAttemptAndNeverInventStartup(boolean replay, String phase) {
        var at = Instant.parse("2026-12-01T00:00:10Z");
        boolean skew = phase.equals("skew");
        var runningAt = skew ? at.plusSeconds(2) : at.minusSeconds(2);
        String expectedPhase = skew ? "running" : phase;
        var attempt = PipelineRunAttempt.started(at.minusSeconds(8), null, PipelineRunAttempt.Dimensions.EMPTY,
                "67f123456789abcdef012345");
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var desired = new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64));
        var intent = new PipelineIntentSnapshot(scope, 4, desired, attempt);
        var completed = phase.equals("completed");
        var checkpoint = new CheckpointDoc("orders", StateJson.of(completed ? PipelineState.COMPLETED : PipelineState.FAILED), 8, at);
        var cache = mock(MongoCacheDomain.class);
        var persisted = new MongoCacheDomain.PipelineTerminalAnalytics(attempt, null, completed ? "running" : expectedPhase,
                expectedPhase.equals("running") ? runningAt : null);
        when(cache.pipelineTerminalAnalytics(eq(scope), eq(checkpoint), any())).thenReturn(Optional.of(persisted));
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var state = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<BiConsumer<CheckpointDoc, ObservationFailure>> written = ArgumentCaptor.captor();
        ArgumentCaptor<Consumer<CheckpointDoc>> read = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> emitted = ArgumentCaptor.captor();
        try (var publisher = new NativePipelineRunProgressPublisher(cache, mock(), mock(), () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, Clock.fixed(at, ZoneOffset.UTC)))) {
            publisher.observeTransitions(intent, state);
            verify(state).observeCheckpoints(written.capture(), read.capture());
            if (replay) read.getValue().accept(checkpoint);
            else written.getValue().accept(checkpoint, null);
            // A retry replaces the original state before the queued HTTP payload is evaluated.
            when(cache.pipelineTerminalAnalytics(eq(scope), eq(checkpoint), any())).thenReturn(Optional.empty());
            verify(sender).pipeline(eq(completed ? "pipeline_run_completed" : "pipeline_run_failed"),
                    eq(scope), eq(8L), eq(at), emitted.capture(), any());
            var fields = emitted.getValue().get();
            assertThat(fields).containsEntry("attempt_id", attempt.attemptId().toString());
            if (completed) assertThat(fields).doesNotContainKey("failure_phase");
            else assertThat(fields).containsEntry("failure_phase", expectedPhase);
            assertThat(fields).doesNotContainKey("analytics_actor_id");
            if (completed || expectedPhase.equals("running")) {
                verify(sender).task(eq("pipeline_start_success"), eq(attempt), eq(completed || skew ? at : runningAt), any(), any());
            } else {
                verify(sender, never()).task(eq("pipeline_start_success"), any(), any(), any(), any());
            }
        }
    }

    @Test void startupResultsUseOnlyTheMatchingExecutionBindingsWhenTheAttemptHasNoCategories() {
        var at = Instant.parse("2026-12-01T00:00:10Z");
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var desired = new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64));
        var attempt = PipelineRunAttempt.started(at.minusSeconds(5), null);
        var intent = new PipelineIntentSnapshot(scope, 4, desired, attempt);
        var intents = mock(PipelineIntentStore.class);
        var bound = new ConnectorRunBindings(scope, 4, List.of(
                connector(scope, "documents", PipelineNode.Purpose.CAPTURE, "mongodb-atlas")), null);
        when(intents.executionBindings(scope)).thenReturn(Optional.of(new PipelineIntentStore.ExecutionBindings(bound, 4)));
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var store = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<BiConsumer<CheckpointDoc, ObservationFailure>> written = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> payload = ArgumentCaptor.captor();
        try (var publisher = new NativePipelineRunProgressPublisher(mock(), mock(), intents, () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, Clock.fixed(at, ZoneOffset.UTC)))) {
            publisher.observeTransitions(intent, store);
            verify(store).observeCheckpoints(written.capture(), any());
            written.getValue().accept(new CheckpointDoc("orders", StateJson.of(PipelineState.COMPLETED), 8, at), null);
            verify(sender).pipeline(eq("pipeline_run_completed"), eq(scope), eq(8L), eq(at), payload.capture(), any());
            payload.getValue().get();
            verify(sender).task(eq("pipeline_start_success"), eq(attempt), eq(at), payload.capture(), any());
            var success = payload.getValue().get();
            var refused = PipelineRunAttempt.started(at, null);
            publisher.rejectedStart(new PipelineIntentSnapshot(scope, 4, desired, refused), "test.failure", at);
            verify(sender).task(eq("pipeline_start_failed"), eq(refused), eq(at), payload.capture(), any());
            // Delivery may be queued until after the rejected revision has been replaced.
            when(intents.executionBindings(scope)).thenReturn(Optional.empty());
            var rejected = payload.getValue().get();
            verify(sender).task(eq("pipeline_run_start"), eq(refused), eq(at), payload.capture(), any());
            assertThat(List.of(success, rejected, payload.getValue().get())).allSatisfy(result -> assertThat(result)
                    .containsEntry("connector_type", "mongodb-atlas").containsEntry("source_type", "mongodb")
                    .doesNotContainKey("analytics_actor_id"));
        }
    }

    @Test void completionBeforeTheProgressCallbackUsesTheCommittedStartupTimeOnce() {
        var at = Instant.parse("2026-12-01T00:00:10Z");
        var runningAt = at.minusSeconds(6);
        var attempt = PipelineRunAttempt.started(at.minusSeconds(8), null);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var intent = new PipelineIntentSnapshot(scope, 4,
                new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)), attempt);
        var completed = new CheckpointDoc("orders", StateJson.of(PipelineState.COMPLETED), 8, at);
        var cache = mock(MongoCacheDomain.class);
        when(cache.pipelineTerminalAnalytics(eq(scope), eq(completed), any())).thenReturn(Optional.of(
                new MongoCacheDomain.PipelineTerminalAnalytics(attempt, null, "running", runningAt)));
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var receipts = new PipelineOutcomeReceipts(sender, Clock.fixed(at, ZoneOffset.UTC));
        var store = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<BiConsumer<CheckpointDoc, ObservationFailure>> written = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> payload = ArgumentCaptor.captor();
        try (var publisher = new NativePipelineRunProgressPublisher(cache, mock(), mock(), () -> {}, member, mock())
                .withOutcomes(receipts)) {
            publisher.observeTransitions(intent, store);
            verify(store).observeCheckpoints(written.capture(), any());
            written.getValue().accept(completed, null);
            verify(sender).pipeline(eq("pipeline_run_completed"), eq(scope), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).containsEntry("attempt_id", attempt.attemptId().toString());
            receipts.startedRunning(scope, attempt, runningAt);
            verify(sender).task(eq("pipeline_start_success"), eq(attempt), eq(runningAt), payload.capture(), any());
            assertThat(payload.getValue().get()).containsEntry("duration_ms", 2000L);
            verify(sender).task(eq("pipeline_start_success"), eq(attempt), any(), any(), any());
        }
    }

    @Test void aFencedLiveFailureKeepsTheCapturedAttemptAndErrorWithUnknownPhase() {
        var at = Instant.parse("2026-12-01T00:00:10Z");
        var attempt = PipelineRunAttempt.started(at.minusSeconds(3), null);
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var intent = new PipelineIntentSnapshot(scope, 4,
                new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)), attempt);
        var failed = new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 8, at);
        var cache = mock(MongoCacheDomain.class);
        when(cache.pipelineTerminalAnalytics(eq(scope), eq(failed), any()))
                .thenThrow(new TapstateException(IoError.CACHE_BUSINESS_FENCED, Map.of(), null));
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var store = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<BiConsumer<CheckpointDoc, ObservationFailure>> written = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> payload = ArgumentCaptor.captor();
        try (var publisher = new NativePipelineRunProgressPublisher(cache, mock(), mock(), () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, Clock.fixed(at, ZoneOffset.UTC)))) {
            publisher.observeTransitions(intent, store);
            verify(store).observeCheckpoints(written.capture(), any());
            String timeout = ConnectorErrorDefinitions.READ_TIMEOUT.code();
            written.getValue().accept(failed, new ObservationFailure(timeout, Map.of()));
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(scope), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "error_code", timeout, "error_category", "timeout", "failure_stage", "source_read", "failure_phase", "unknown",
                    "operation_id", attempt.operationId().toString(), "attempt_id", attempt.attemptId().toString(),
                    "retry_count", 0, "duration_ms", 3000L));
            verify(sender, never()).task(any(), any(), any(), any(), any());
        }
    }

    @Test void aRetryWithAnEarlierClockStillReportsItsOwnStartAndCapturedCategories() {
        var at = Instant.now();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var sender = mock(CloudProductOutcomes.class);
        var receipts = new PipelineOutcomeReceipts(sender, Clock.fixed(at.plusSeconds(1), ZoneOffset.UTC));
        var first = PipelineRunAttempt.started(at, null);
        var retry = PipelineRunAttempt.started(at.minusSeconds(2), first,
                new PipelineRunAttempt.Dimensions("mongodb", "mongodb-atlas", "view"));
        receipts.start(scope, first, Map::of);
        receipts.start(scope, retry, () -> CloudProductOutcomes.taskAttempt(retry, Map.of(), null));
        receipts.start(scope, retry, Map::of);
        ArgumentCaptor<Supplier<Map<String, Object>>> parameters = ArgumentCaptor.captor();
        verify(sender).task(eq("pipeline_run_start"), eq(first), eq(first.startedAt()), any(), any());
        verify(sender).task(eq("pipeline_run_start"), eq(retry), eq(retry.startedAt()), parameters.capture(), any());
        assertThat(parameters.getValue().get()).containsAllEntriesOf(Map.of(
                "source_type", "mongodb", "connector_type", "mongodb-atlas", "pipeline_type", "view",
                "retry_count", 1, "operation_id", first.operationId().toString()));
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"true,false", "false,true", "false,false"})
    void aTemporaryLookupCanRecoverBeforeThePayloadIsFrozen(boolean replayed, boolean sustained) {
        var at = Instant.now();
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(ignored -> now.get());
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var attempt = PipelineRunAttempt.started(at.minusSeconds(3), null);
        var intent = new PipelineIntentSnapshot(scope, 5, new DesiredState("orders", PipelineState.RUNNING, "a".repeat(64)),
                replayed ? null : attempt);
        var failed = new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 8, at);
        var cache = mock(MongoCacheDomain.class);
        var unavailable = new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "fixture"), null);
        var lookup = when(cache.pipelineTerminalAnalytics(eq(scope), eq(failed), any())).thenThrow(unavailable);
        if (!sustained) lookup.thenReturn(Optional.of(new MongoCacheDomain.PipelineTerminalAnalytics(
                attempt, ConnectorErrorDefinitions.READ_TIMEOUT.code(), "starting", null)));
        var member = mock(HazelcastInstance.class);
        when(member.getUserContext()).thenReturn(new ConcurrentHashMap<>());
        var sender = mock(CloudProductOutcomes.class);
        var store = mock(ScopedPipelineStateStore.class);
        ArgumentCaptor<Consumer<CheckpointDoc>> replay = ArgumentCaptor.captor();
        ArgumentCaptor<Supplier<Map<String, Object>>> payload = ArgumentCaptor.captor();
        ArgumentCaptor<Consumer<CloudProductOutcomes.Delivery>> delivery = ArgumentCaptor.captor();
        try (var publisher = new NativePipelineRunProgressPublisher(cache, mock(), mock(), () -> {}, member, mock())
                .withOutcomes(new PipelineOutcomeReceipts(sender, clock))) {
            publisher.observeTransitions(intent, store);
            ArgumentCaptor<BiConsumer<CheckpointDoc, ObservationFailure>> written = ArgumentCaptor.captor();
            verify(store).observeCheckpoints(written.capture(), replay.capture());
            if (replayed) replay.getValue().accept(failed);
            else written.getValue().accept(failed, new ObservationFailure(ConnectorErrorDefinitions.READ_TIMEOUT.code(), Map.of()));
            verify(sender).pipeline(eq("pipeline_run_failed"), eq(scope), eq(8L), eq(at), payload.capture(), delivery.capture());
            if (!replayed) {
                assertThat(payload.getValue().get()).containsEntry("attempt_id", attempt.attemptId().toString())
                        .containsEntry("error_code", ConnectorErrorDefinitions.READ_TIMEOUT.code())
                        .containsEntry("failure_phase", sustained ? "unknown" : "starting");
                return;
            }
            assertThatThrownBy(() -> payload.getValue().get()).isSameAs(unavailable);
            delivery.getValue().accept(CloudProductOutcomes.Delivery.RETRYABLE);
            now.set(at.plusSeconds(30));
            replay.getValue().accept(failed);
            verify(sender, times(2)).pipeline(eq("pipeline_run_failed"), eq(scope), eq(8L), eq(at), payload.capture(), delivery.capture());
            var recovered = payload.getValue().get();
            assertThat(recovered).containsEntry("attempt_id", attempt.attemptId().toString())
                    .containsEntry("error_code", ConnectorErrorDefinitions.READ_TIMEOUT.code());
            delivery.getValue().accept(CloudProductOutcomes.Delivery.RETRYABLE);
            now.set(at.plusSeconds(60));
            replay.getValue().accept(failed);
            verify(sender, times(3)).pipeline(eq("pipeline_run_failed"), eq(scope), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).isEqualTo(recovered);
            verify(cache, times(2)).pipelineTerminalAnalytics(eq(scope), eq(failed), any());
        }
    }

    @Test void retainedTaskOccurrencesRetryAfterTheBusinessAttemptHasBeenReplaced() {
        var at = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS);
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(ignored -> now.get());
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var first = PipelineRunAttempt.started(at, null);
        var replacement = PipelineRunAttempt.started(at.plusSeconds(1), first);
        var sender = mock(CloudProductOutcomes.class);
        var delivered = new ArrayList<Map<String, Object>>();
        doAnswer(call -> {
            PipelineRunAttempt attempt = call.getArgument(1);
            Supplier<Map<String, Object>> parameters = call.getArgument(3);
            var frozen = parameters.get();
            Consumer<CloudProductOutcomes.Delivery> receipt = call.getArgument(4);
            if (attempt.equals(first) && now.get().equals(at)) receipt.accept(CloudProductOutcomes.Delivery.RETRYABLE);
            else {
                delivered.add(frozen);
                receipt.accept(CloudProductOutcomes.Delivery.ACCEPTED);
            }
            return null;
        }).when(sender).task(anyString(), any(), any(), any(), any());
        var receipts = new PipelineOutcomeReceipts(sender, clock);
        var fields = new HashMap<String, Object>(Map.of("attempt_id", first.attemptId().toString(), "retry_count", 0));
        receipts.start(scope, first, () -> Map.copyOf(fields));
        receipts.rejectedStart(scope, first, at, () -> Map.copyOf(fields));
        fields.put("retry_count", 999);
        receipts.start(scope, replacement, Map::of);
        now.set(at.plusSeconds(30));
        receipts.retain(java.util.Set.of("orders"));
        assertThat(delivered).filteredOn(value -> first.attemptId().toString().equals(value.get("attempt_id")))
                .hasSize(2).allSatisfy(value -> assertThat(value).containsEntry("retry_count", 0));
        verify(sender, times(2)).task(eq("pipeline_run_start"), eq(first), eq(at), any(), any());
        verify(sender, times(2)).task(eq("pipeline_start_failed"), eq(first), eq(at), any(), any());
        now.set(at.plusSeconds(60));
        receipts.retain(java.util.Set.of("orders"));
        verify(sender, times(2)).task(eq("pipeline_run_start"), eq(first), eq(at), any(), any());
        verify(sender, times(2)).task(eq("pipeline_start_failed"), eq(first), eq(at), any(), any());
    }

    @Test void aRetainedTerminalRetriesAfterANewerEpochHasBeenObserved() {
        var at = Instant.now();
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(ignored -> now.get());
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var sender = mock(CloudProductOutcomes.class);
        var observed = new ArrayList<Long>();
        doAnswer(call -> {
            long epoch = call.getArgument(2);
            observed.add(epoch);
            Consumer<CloudProductOutcomes.Delivery> receipt = call.getArgument(5);
            receipt.accept(epoch == 8 && now.get().equals(at)
                    ? CloudProductOutcomes.Delivery.RETRYABLE : CloudProductOutcomes.Delivery.ACCEPTED);
            return null;
        }).when(sender).pipeline(anyString(), any(), anyLong(), any(), any(), any());
        var receipts = new PipelineOutcomeReceipts(sender, clock);
        receipts.terminal(scope, "pipeline_run_failed", 8, at);
        receipts.terminal(scope, "pipeline_run_completed", 10, at.plusSeconds(1));
        now.set(at.plusSeconds(30));
        receipts.retain(java.util.Set.of("orders"));
        assertThat(observed).containsExactly(8L, 10L, 8L);
    }

    @Test void retainedRetriesStayBoundedAndRespectExpiryAndStateReplacement() {
        var at = Instant.now();
        var now = new AtomicReference<>(at);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(ignored -> now.get());
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var sender = mock(CloudProductOutcomes.class);
        doAnswer(call -> {
            Consumer<CloudProductOutcomes.Delivery> receipt = call.getArgument(4);
            receipt.accept(CloudProductOutcomes.Delivery.RETRYABLE);
            return null;
        }).when(sender).task(anyString(), any(), any(), any(), any());
        doAnswer(call -> {
            Consumer<CloudProductOutcomes.Delivery> receipt = call.getArgument(5);
            receipt.accept(CloudProductOutcomes.Delivery.RETRYABLE);
            return null;
        }).when(sender).pipeline(anyString(), any(), anyLong(), any(), any(), any());
        var receipts = new PipelineOutcomeReceipts(sender, clock);
        var attempts = new ArrayList<PipelineRunAttempt>();
        for (int index = 0; index < 10; index++) {
            var attempt = PipelineRunAttempt.started(at, null);
            attempts.add(attempt);
            receipts.rejectedStart(scope, attempt, at, Map::of);
            receipts.terminal(scope, "pipeline_run_failed", index + 1, at);
        }
        clearInvocations(sender);
        now.set(at.plusSeconds(30));
        receipts.retain(java.util.Set.of("orders"));
        ArgumentCaptor<PipelineRunAttempt> retried = ArgumentCaptor.captor();
        verify(sender, times(8)).task(eq("pipeline_start_failed"), retried.capture(), eq(at), any(), any());
        assertThat(retried.getAllValues()).containsExactlyElementsOf(attempts.subList(2, 10));
        ArgumentCaptor<Long> epochs = ArgumentCaptor.captor();
        verify(sender, times(8)).pipeline(eq("pipeline_run_failed"), eq(scope), epochs.capture(), eq(at), any(), any());
        assertThat(epochs.getAllValues()).containsExactly(3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        clearInvocations(sender);
        now.set(at.plusSeconds(60));
        var replacement = new PipelineIntentScope("cluster", 1, "cache", "orders", 2);
        receipts.activate(replacement, now.get());
        clearInvocations(sender);
        now.set(now.get().plusSeconds(30));
        receipts.retain(java.util.Set.of("orders"));
        verify(sender).pipeline(eq("pipeline_activated"), eq(replacement), eq(0L), any(), any(), any());
        receipts.rejectedStart(scope, attempts.getFirst(), at, Map::of);
        receipts.terminal(scope, "pipeline_run_failed", 11, at);
        verifyNoMoreInteractions(sender);
        clearInvocations(sender);
        now.set(at.plusSeconds(73 * 3600));
        receipts.retain(java.util.Set.of("orders"));
        verifyNoInteractions(sender);
    }

    @Test void classifiesOnlyKnownFailureStagesAndConfirmedTimeouts() {
        assertThat(CloudProductOutcomes.taskFailureDimensions(ConnectorErrorDefinitions.WRITE_FAILED.code()))
                .containsEntry("failure_stage", "destination_write").doesNotContainKey("error_category");
        assertThat(CloudProductOutcomes.taskFailureDimensions(ConnectorErrorDefinitions.CAPTURE_FAILED.code()))
                .containsEntry("failure_stage", "execution").doesNotContainKey("error_category");
        assertThat(CloudProductOutcomes.taskFailureDimensions("SQL or secret timeout text")).isEmpty();
    }

    @Test void activationCarriesNoPersistedIdentity() {
        var at = Instant.now();
        var scope = new PipelineIntentScope("cluster", 1, "cache", "orders", 1);
        var sender = mock(CloudProductOutcomes.class);
        var receipts = new PipelineOutcomeReceipts(sender, Clock.fixed(at, ZoneOffset.UTC));
        receipts.activate(scope, at);
        ArgumentCaptor<Supplier<Map<String, Object>>> parameters = ArgumentCaptor.captor();
        verify(sender).pipeline(eq("pipeline_activated"), eq(scope), eq(0L), eq(at), parameters.capture(), any());
        assertThat(parameters.getValue().get()).isEmpty();
    }
}
