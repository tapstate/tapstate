package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import io.tapstate.core.lifecycle.PipelineState;
import io.tapstate.core.lifecycle.StateJson;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.PipelineStoreViews;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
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
            pending.add(call.getArgument(4));
            return null;
        }).when(sender).pipeline(anyString(), any(), anyLong(), any(), any());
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
        verify(sender).pipeline(eq("pipeline_activated"), eq(replacement), eq(0L), eq(at.plusSeconds(60)), any());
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
            Consumer<CloudProductOutcomes.Delivery> callback = call.getArgument(4);
            callback.accept(scope.pipelineId().equals("p0") && count == 1
                    ? CloudProductOutcomes.Delivery.RETRYABLE : CloudProductOutcomes.Delivery.ACCEPTED);
            return null;
        }).when(sender).pipeline(anyString(), any(), anyLong(), eq(at), any());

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
}
