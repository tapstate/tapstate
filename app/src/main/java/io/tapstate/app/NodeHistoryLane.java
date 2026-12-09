package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.adapters.mongostore.MongoCacheNodeMetricsStore;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.spi.store.CacheBusinessScope;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Optional observation work with its own queue, deadline and sole in-flight writer. */
final class NodeHistoryLane implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(NodeHistoryLane.class);
    private static final int MAX_QUEUED = 64;
    private static final int MAX_RECENT_ATTEMPTS = 512;
    private static final int MAX_FACTS_PER_ATTEMPT = 128;
    private static final Duration WRITE_ALLOWANCE = Duration.ofSeconds(2);
    private final MongoCacheDomain cache;
    private final Engine engine;
    private final ThreadPoolExecutor worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(MAX_QUEUED), task -> ShutdownAwait.daemon(task, "pipeline-node-history"));
    private final LinkedHashMap<ExecutionFence, Long> attempted = new LinkedHashMap<>();
    private final LinkedHashSet<ExecutionFence> terminalAttempts = new LinkedHashSet<>();
    // Only the feature worker touches this. Preparation never runs in a lifecycle pass or observation barrier.
    private boolean prepared;

    NodeHistoryLane(MongoCacheDomain cache, Engine engine) {
        this.cache = cache;
        this.engine = engine;
    }

    synchronized void offer(PipelineIntentScope scope, WorkloadClaimFence claim, Instant observedAt, Runnable guard) {
        if (observedAt == null || worker.isShutdown()) return;
        var original = new ExecutionFence(scope, claim);
        long minute = Math.floorDiv(observedAt.getEpochSecond(), PipelineNodeMetrics.WINDOW.toSeconds());
        Long previous = attempted.get(original);
        if (previous != null && previous >= minute) return;
        attempted.remove(original);
        attempted.put(original, minute);
        if (attempted.size() > MAX_RECENT_ATTEMPTS) attempted.pollFirstEntry();
        try {
            worker.execute(() -> publish(scope, claim, original, guard));
        } catch (RejectedExecutionException unavailable) {
            LOG.debug("Node history queue is unavailable for pipeline {}", scope.pipelineId());
        }
    }

    synchronized void offerTerminal(PipelineIntentScope scope, WorkloadClaimFence claim, Runnable guard) {
        if (worker.isShutdown()) return;
        var original = new ExecutionFence(scope, claim);
        if (!terminalAttempts.add(original)) return;
        if (terminalAttempts.size() > MAX_RECENT_ATTEMPTS) terminalAttempts.remove(terminalAttempts.iterator().next());
        try {
            worker.execute(() -> publish(scope, claim, original, guard));
        } catch (RejectedExecutionException unavailable) {
            LOG.debug("Node history queue is unavailable for pipeline {}", scope.pipelineId());
        }
    }

    private void publish(PipelineIntentScope scope, WorkloadClaimFence claim, ExecutionFence original, Runnable guard) {
        try {
            guard.run();
            var sample = engine.captureRun(scope.pipelineId())
                    .filter(run -> original.equals(run.operatorManifest().executionIdentity()))
                    .flatMap(Engine.Run::nodeMetrics).orElse(null);
            if (sample == null) return;
            if (!prepared) {
                cache.prepareNodeMetrics(new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(),
                        scope.cacheIncarnation()), guard);
                prepared = true;
            }
            var store = cache.pipelineNodeMetrics(scope, claim, guard);
            var minutes = sample.minutes().stream()
                    .sorted(java.util.Comparator.comparing(PipelineNodeMetrics.Minute::start).reversed())
                    .limit(MAX_FACTS_PER_ATTEMPT).toList();
            long started = System.nanoTime();
            if (minutes.isEmpty()) {
                store.append(sample.graph(), sample.observedThrough(), minutes, WRITE_ALLOWANCE);
            }
            for (int offset = 0; offset < minutes.size();
                    offset += MongoCacheNodeMetricsStore.MAX_APPEND) {
                long remaining = WRITE_ALLOWANCE.toNanos() - (System.nanoTime() - started);
                if (remaining <= 0) return;
                int end = Math.min(offset + MongoCacheNodeMetricsStore.MAX_APPEND, minutes.size());
                store.append(sample.graph(), sample.observedThrough(), minutes.subList(offset, end), Duration.ofNanos(remaining));
            }
        } catch (RuntimeException unavailable) {
            LOG.debug("Node history was not available for pipeline {}", scope.pipelineId());
        }
    }

    @Override public synchronized void close() {
        worker.shutdownNow();
        attempted.clear();
        terminalAttempts.clear();
    }
}
