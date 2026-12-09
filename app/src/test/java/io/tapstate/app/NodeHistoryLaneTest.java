package io.tapstate.app;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
            lane.offerTerminal(rejected.scope(), rejected.claim(), () -> {});
            await().atMost(Duration.ofSeconds(5)).until(() -> captures.get() == 66);
            verify(engine).captureRun("rejected");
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

    @Test
    void drainsMoreThanOneAttemptOfCollectorsAndYieldsToAnotherPipeline() throws Exception {
        var cache = mock(MongoCacheDomain.class);
        var engine = mock(Engine.class);
        var original = fixture("many-collectors");
        var peer = fixture("peer");
        var originalStore = mock(MongoCacheNodeMetricsStore.class);
        var peerStore = mock(MongoCacheNodeMetricsStore.class);
        when(cache.pipelineNodeMetrics(eq(original.scope()), eq(original.claim()), any())).thenReturn(originalStore);
        when(cache.pipelineNodeMetrics(eq(peer.scope()), eq(peer.claim()), any())).thenReturn(peerStore);
        var originalRun = runFor(original, sample(256));
        when(engine.captureRun("many-collectors")).thenReturn(Optional.of(originalRun));
        var peerRun = runFor(peer);
        when(engine.captureRun("peer")).thenReturn(Optional.of(peerRun));
        var saved = ConcurrentHashMap.<String>newKeySet();
        var order = new CopyOnWriteArrayList<String>();
        var firstAppend = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(call -> {
            List<PipelineNodeMetrics.Minute> block = call.getArgument(2);
            assertThat(block).hasSizeLessThanOrEqualTo(MongoCacheNodeMetricsStore.MAX_APPEND);
            Duration allowance = call.getArgument(3);
            assertThat(allowance).isPositive().isLessThanOrEqualTo(Duration.ofSeconds(2));
            if (saved.isEmpty()) {
                firstAppend.countDown();
                awaitRelease(release);
            }
            block.forEach(minute -> saved.add(minute.collector()));
            order.add("original");
            return null;
        }).when(originalStore).append(any(), any(), anyList(), any());
        doAnswer(call -> { order.add("peer"); return null; })
                .when(peerStore).append(any(), any(), anyList(), any());
        try (var lane = new NodeHistoryLane(cache, engine)) {
            lane.offerTerminal(original.scope(), original.claim(), () -> {});
            assertThat(firstAppend.await(2, TimeUnit.SECONDS)).isTrue();
            lane.offerTerminal(peer.scope(), peer.claim(), () -> {});
            release.countDown();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(saved).hasSize(256);
                assertThat(order).hasSize(9);
            });
            assertThat(order.indexOf("peer")).isEqualTo(4);
            assertThat(order).hasSize(9);
        } finally {
            release.countDown();
        }
    }

    @Test
    void retriesTheUncertainBlockWithoutRepeatingTheAcknowledgedPrefix() {
        var cache = mock(MongoCacheDomain.class);
        var engine = mock(Engine.class);
        var fixture = fixture("uncertain");
        var store = mock(MongoCacheNodeMetricsStore.class);
        when(cache.pipelineNodeMetrics(eq(fixture.scope()), eq(fixture.claim()), any())).thenReturn(store);
        var run = runFor(fixture, sample(256));
        when(engine.captureRun("uncertain")).thenReturn(Optional.of(run));
        var persisted = ConcurrentHashMap.<String>newKeySet();
        var attempts = new ConcurrentHashMap<String, AtomicInteger>();
        var calls = new AtomicInteger();
        var uncertain = new CountDownLatch(1);
        doAnswer(call -> {
            List<PipelineNodeMetrics.Minute> block = call.getArgument(2);
            block.forEach(minute -> {
                persisted.add(minute.collector());
                attempts.computeIfAbsent(minute.collector(), ignored -> new AtomicInteger()).incrementAndGet();
            });
            if (calls.incrementAndGet() == 2) {
                uncertain.countDown();
                throw new IllegalStateException("simulated uncertain append after persistence");
            }
            return null;
        }).when(store).append(any(), any(), anyList(), any());
        try (var lane = new NodeHistoryLane(cache, engine)) {
            lane.offer(fixture.scope(), fixture.claim(), Instant.ofEpochSecond(60), () -> {});
            await().atMost(Duration.ofSeconds(5)).until(() -> uncertain.getCount() == 0);
            lane.offer(fixture.scope(), fixture.claim(), Instant.ofEpochSecond(120), () -> {});
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(persisted).hasSize(256));
            assertThat(attempts.get("collector-000").get()).isOne();
            assertThat(attempts.get("collector-032").get()).isEqualTo(2);
            assertThat(attempts.get("collector-255").get()).isOne();
        }
    }

    @Test
    void aContinuationRechecksItsOriginalClaimBeforeAppending() {
        var cache = mock(MongoCacheDomain.class);
        var engine = mock(Engine.class);
        var fixture = fixture("superseded");
        var store = mock(MongoCacheNodeMetricsStore.class);
        when(cache.pipelineNodeMetrics(eq(fixture.scope()), eq(fixture.claim()), any())).thenReturn(store);
        var run = runFor(fixture, sample(256));
        when(engine.captureRun("superseded")).thenReturn(Optional.of(run));
        var saved = new AtomicInteger();
        var valid = new AtomicBoolean(true);
        var refused = new AtomicInteger();
        doAnswer(call -> {
            List<PipelineNodeMetrics.Minute> block = call.getArgument(2);
            if (saved.addAndGet(block.size()) == 128) valid.set(false);
            return null;
        }).when(store).append(any(), any(), anyList(), any());
        try (var lane = new NodeHistoryLane(cache, engine)) {
            lane.offerTerminal(fixture.scope(), fixture.claim(), () -> {
                if (!valid.get()) {
                    refused.incrementAndGet();
                    throw new IllegalStateException("original claim was superseded");
                }
            });
            await().atMost(Duration.ofSeconds(5)).until(() -> refused.get() == 1);
            assertThat(saved.get()).isEqualTo(128);
        }
    }

    private static Engine.CompletedNodeMetrics sample(int collectors) {
        var template = sample();
        var minute = template.minutes().getFirst();
        var minutes = new ArrayList<PipelineNodeMetrics.Minute>();
        for (int index = 0; index < collectors; index++) {
            minutes.add(new PipelineNodeMetrics.Minute(minute.execution(), minute.node(),
                    "collector-%03d".formatted(index), minute.start(), minute.coveredFrom(), minute.coveredTo(),
                    minute.counts(), minute.timings()));
        }
        return new Engine.CompletedNodeMetrics(template.graph(), template.observedThrough(), minutes);
    }

    private static Engine.Run runFor(Fixture fixture) {
        return runFor(fixture, sample());
    }

    private static Engine.Run runFor(Fixture fixture, Engine.CompletedNodeMetrics sample) {
        var run = mock(Engine.Run.class);
        when(run.operatorManifest()).thenReturn(new OperatorRunManifest(
                fixture.scope().pipelineId(), fixture.identity(), List.of()));
        when(run.nodeMetrics()).thenReturn(Optional.of(sample));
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
