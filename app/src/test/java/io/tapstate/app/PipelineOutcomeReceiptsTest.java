package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.core.common.ConnectorErrorDefinitions;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.core.lifecycle.DesiredState;
import io.tapstate.core.lifecycle.ObservationFailure;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.core.model.PipelineNode;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.spi.store.ConnectorRunBindings;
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
        receipts.terminal(scope, "task_run_failed", 2, at);
        receipts.terminal(scope, "task_run_failed", 2, at);
        receipts.terminal(scope, "task_run_success", 4, at);
        assertThat(pending).hasSize(2);
        pending.get(1).accept(CloudProductOutcomes.Delivery.ACCEPTED);
        pending.get(0).accept(CloudProductOutcomes.Delivery.RETRYABLE);
        receipts.activate(scope, at);
        pending.get(2).accept(CloudProductOutcomes.Delivery.RETRYABLE);
        when(clock.instant()).thenReturn(at.plusSeconds(60));
        receipts.terminal(scope, "task_run_success", 4, at);
        receipts.terminal(scope, "task_run_failed", 2, at);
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
            verify(sender).pipeline(eq("task_run_success"), eq(source), eq(8L), eq(at), payload.capture(), delivery.capture());
            var dimensions = payload.getValue().get();
            assertThat(dimensions).containsExactlyInAnyOrderEntriesOf(Map.of("source_type", "mongodb", "connector_type", "mongodb-atlas"));

            delivery.getValue().accept(CloudProductOutcomes.Delivery.RETRYABLE);
            now.set(at.plusSeconds(30));
            when(intents.executionBindings(source)).thenReturn(Optional.of(new PipelineIntentStore.ExecutionBindings(bound, 5)));
            checkpointRead.getValue().accept(terminal);
            verify(sender, times(2)).pipeline(eq("task_run_success"), eq(source), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).isEqualTo(dimensions);
            verify(intents).executionBindings(source);

            String timeout = ConnectorErrorDefinitions.READ_TIMEOUT.code();
            checkpointWritten.getValue().accept(new CheckpointDoc("orders", StateJson.of(PipelineState.FAILED), 9, at),
                    new ObservationFailure(timeout, Map.of("connector", "private", "timeout", "3s")));
            verify(sender).pipeline(eq("task_run_failed"), eq(source), eq(9L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "error_code", timeout, "error_category", "timeout", "failure_stage", "source_read"));
        }
    }

    private static ConnectorRunBindings.Binding connector(PipelineIntentScope scope, String node,
            PipelineNode.Purpose purpose, String connectorId) {
        var owner = RequiredNoteOwner.forNode(scope.bindingVersion(), new PipelineNode(scope.pipelineId(), node),
                purpose, scope.stateGeneration());
        return new ConnectorRunBindings.Binding(node, purpose, connectorId, "1", "a".repeat(64),
                new RequiredNoteScope(owner, 1), null, null);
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
            verify(sender).pipeline(eq("task_run_failed"), eq(scope), eq(8L), eq(at), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "error_code", timeout, "error_category", "timeout", "failure_stage", "source_read",
                    "operation_id", attempt.operationId().toString(), "attempt_id", attempt.attemptId().toString(),
                    "retry_count", 0, "duration_ms", 3000L));
            verify(sender).task(eq("task_run_start"), eq(attempt), eq(attempt.startedAt()), payload.capture(), any());
            assertThat(payload.getValue().get()).containsExactlyInAnyOrderEntriesOf(Map.of(
                    "operation_id", attempt.operationId().toString(), "attempt_id", attempt.attemptId().toString(),
                    "retry_count", 0));

            replay.getValue().accept(laterFailure);
            verify(sender).pipeline(eq("task_run_failed"), eq(scope), eq(10L), eq(at.plusSeconds(1)), payload.capture(), any());
            assertThat(payload.getValue().get()).isEmpty();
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
        verify(sender).task(eq("task_run_start"), eq(first), eq(first.startedAt()), any(), any());
        verify(sender).task(eq("task_run_start"), eq(retry), eq(retry.startedAt()), parameters.capture(), any());
        assertThat(parameters.getValue().get()).containsAllEntriesOf(Map.of(
                "source_type", "mongodb", "connector_type", "mongodb-atlas", "pipeline_type", "view",
                "retry_count", 1, "operation_id", first.operationId().toString()));
    }

    @Test void classifiesOnlyKnownFailureStagesAndConfirmedTimeouts() {
        assertThat(CloudProductOutcomes.taskFailureDimensions(ConnectorErrorDefinitions.WRITE_FAILED.code()))
                .containsEntry("failure_stage", "destination_write").doesNotContainKey("error_category");
        assertThat(CloudProductOutcomes.taskFailureDimensions(ConnectorErrorDefinitions.CAPTURE_FAILED.code()))
                .containsEntry("failure_stage", "execution").doesNotContainKey("error_category");
        assertThat(CloudProductOutcomes.taskFailureDimensions("SQL or secret timeout text")).isEmpty();
    }
}
