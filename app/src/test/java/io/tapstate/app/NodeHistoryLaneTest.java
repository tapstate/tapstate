package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class NodeHistoryLaneTest {
    private static final Duration OFFER_LIMIT = Duration.ofSeconds(1);

    @Test
    void rejectsAnOfferWithoutWaitingWhenTheWorkerAndItsBoundedQueueAreFull() throws Exception {
        var cache = mock(MongoCacheDomain.class);
        var engine = mock(Engine.class);
        var captures = new AtomicInteger();
        when(engine.captureRun(anyString())).thenAnswer(call -> {
            captures.incrementAndGet();
            return Optional.empty();
        });
        var workerEntered = new CountDownLatch(1);
        var releaseWorker = new CountDownLatch(1);
        try (var lane = new NodeHistoryLane(cache, engine)) {
            var running = fixture("running");
            lane.offerTerminal(running.scope(), running.claim(), () -> {
                workerEntered.countDown();
                awaitRelease(releaseWorker);
            });
            assertThat(workerEntered.await(2, TimeUnit.SECONDS)).isTrue();

            for (int index = 0; index < 64; index++) {
                var queued = fixture("queued-" + index);
                lane.offerTerminal(queued.scope(), queued.claim(), () -> {});
            }

            var rejected = fixture("rejected");
            long started = System.nanoTime();
            lane.offerTerminal(rejected.scope(), rejected.claim(), () -> {});
            long elapsed = System.nanoTime() - started;

            assertThat(elapsed).isLessThan(OFFER_LIMIT.toNanos());
            releaseWorker.countDown();
            await().atMost(Duration.ofSeconds(5)).until(() -> captures.get() == 65);
            verify(engine, never()).captureRun("rejected");
        } finally {
            releaseWorker.countDown();
        }
    }

    @Test
    void aMongoAppendFailureDoesNotRetireTheWorkerBeforeTheNextPipeline() {
        var cache = mock(MongoCacheDomain.class);
        var engine = mock(Engine.class);
        var first = fixture("mongo-fails");
        var next = fixture("next-pipeline");
        var firstRun = runFor(first);
        var nextRun = runFor(next);
        when(engine.captureRun("mongo-fails")).thenReturn(Optional.of(firstRun));
        when(engine.captureRun("next-pipeline")).thenReturn(Optional.of(nextRun));
        var failedStore = mock(MongoCacheNodeMetricsStore.class);
        var workingStore = mock(MongoCacheNodeMetricsStore.class);
        when(cache.pipelineNodeMetrics(eq(first.scope()), eq(first.claim()), any())).thenReturn(failedStore);
        when(cache.pipelineNodeMetrics(eq(next.scope()), eq(next.claim()), any())).thenReturn(workingStore);
        doThrow(new IllegalStateException("simulated Mongo write failure"))
                .when(failedStore).append(any(), any(), anyList(), any());

        try (var lane = new NodeHistoryLane(cache, engine)) {
            lane.offerTerminal(first.scope(), first.claim(), () -> {});
            lane.offerTerminal(next.scope(), next.claim(), () -> {});

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(workingStore).append(
                    eq(sample().graph()), eq(sample().observedThrough()), anyList(), any()));
            verify(failedStore).append(any(), any(), anyList(), any());
            verify(cache).pipelineNodeMetrics(eq(next.scope()), eq(next.claim()), any());
        }
    }

    private static Engine.Run runFor(Fixture fixture) {
        var run = mock(Engine.Run.class);
        when(run.operatorManifest()).thenReturn(new OperatorRunManifest(
                fixture.scope().pipelineId(), fixture.identity(), List.of()));
        when(run.nodeMetrics()).thenReturn(Optional.of(sample()));
        return run;
    }

    private static Engine.CompletedNodeMetrics sample() {
        var execution = new PipelineNodeMetrics.Execution(41, 73);
        var definition = new PipelineNodeMetrics.Definition("revision",
                List.of(new PipelineNodeMetrics.Node("transform", PipelineNodeMetrics.NodeKind.TRANSFORM)),
                List.of(), 1, Map.of());
        var started = Instant.EPOCH;
        var graph = definition.forExecution(execution, started);
        var minute = new PipelineNodeMetrics.Minute(execution, "transform", "collector", started, started,
                started.plusSeconds(30), new PipelineNodeMetrics.Counts(1L, 1L, 1L, null, null), List.of());
        return new Engine.CompletedNodeMetrics(graph, started.plusSeconds(30), List.of(minute));
    }

    private static Fixture fixture(String pipeline) {
        var scope = new PipelineIntentScope("cluster", 1, "cache-incarnation", pipeline, 1);
        var claim = new WorkloadClaimFence(
                new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, pipeline),
                new WorkloadOwner("node", "boot"), 1, 1, 1);
        return new Fixture(scope, claim, new ExecutionFence(scope, claim));
    }

    private static void awaitRelease(CountDownLatch release) {
        try {
            if (!release.await(5, TimeUnit.SECONDS)) throw new AssertionError("worker release timed out");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    private record Fixture(PipelineIntentScope scope, WorkloadClaimFence claim, ExecutionFence identity) {}
}
