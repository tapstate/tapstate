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
import java.util.Comparator;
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
    private static final Comparator<PipelineNodeMetrics.Minute> FACT_ORDER =
            Comparator.comparing(PipelineNodeMetrics.Minute::start)
                    .thenComparing(PipelineNodeMetrics.Minute::node)
                    .thenComparing(PipelineNodeMetrics.Minute::collector);
    private static final Duration WRITE_ALLOWANCE = Duration.ofSeconds(2);
    private final MongoCacheDomain cache;
    private final Engine engine;
    private final ThreadPoolExecutor worker = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(MAX_QUEUED), task -> ShutdownAwait.daemon(task, "pipeline-node-history"));
    private final LinkedHashMap<ExecutionFence, Long> attempted = new LinkedHashMap<>();
    private final LinkedHashSet<ExecutionFence> terminalAttempts = new LinkedHashSet<>();
    private final LinkedHashSet<ExecutionFence> pending = new LinkedHashSet<>();
    private final LinkedHashSet<ExecutionFence> refreshRequested = new LinkedHashSet<>();
    // Only the feature worker touches these cursors. They contain no run or metric snapshots.
    private final LinkedHashMap<ExecutionFence, Progress> savedThrough = new LinkedHashMap<>();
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
        boolean alreadyPending = pending.contains(original);
        if (!enqueue(scope, claim, original, guard)) return;
        if (alreadyPending) refreshRequested.add(original);
        attempted.remove(original);
        attempted.put(original, minute);
        if (attempted.size() > MAX_RECENT_ATTEMPTS) attempted.pollFirstEntry();
    }

    synchronized void offerTerminal(PipelineIntentScope scope, WorkloadClaimFence claim, Runnable guard) {
        if (worker.isShutdown()) return;
        var original = new ExecutionFence(scope, claim);
        if (terminalAttempts.contains(original)) return;
        boolean alreadyPending = pending.contains(original);
        if (!enqueue(scope, claim, original, guard)) return;
        if (alreadyPending) refreshRequested.add(original);
        terminalAttempts.add(original);
        if (terminalAttempts.size() > MAX_RECENT_ATTEMPTS) terminalAttempts.remove(terminalAttempts.iterator().next());
    }

    private boolean enqueue(PipelineIntentScope scope, WorkloadClaimFence claim, ExecutionFence original, Runnable guard) {
        if (worker.isShutdown()) return false;
        if (!pending.add(original)) return true;
        try {
            worker.execute(() -> publish(scope, claim, original, guard));
            return true;
        } catch (RejectedExecutionException unavailable) {
            pending.remove(original);
            LOG.debug("Node history queue is unavailable for pipeline {}", scope.pipelineId());
            return false;
        }
    }

    private void publish(PipelineIntentScope scope, WorkloadClaimFence claim, ExecutionFence original, Runnable guard) {
        boolean more = false;
        try {
            guard.run();
            var sample = engine.captureRun(scope.pipelineId())
                    .filter(run -> original.equals(run.operatorManifest().executionIdentity()))
                    .flatMap(Engine.Run::nodeMetrics).orElse(null);
            if (sample == null) {
                savedThrough.remove(original);
                return;
            }
            var execution = sample.graph().execution();
            var progress = savedThrough.get(original);
            if (progress != null && !progress.execution().equals(execution)) {
                savedThrough.remove(original);
                progress = null;
            }
            if (!prepared) {
                cache.prepareNodeMetrics(new CacheBusinessScope(scope.clusterId(), scope.bindingVersion(),
                        scope.cacheIncarnation()), guard);
                prepared = true;
            }
            var store = cache.pipelineNodeMetrics(scope, claim, guard);
            var after = progress == null ? null : progress.fact();
            var available = sample.minutes().stream()
                    .filter(minute -> after == null || after.precedes(minute))
                    .sorted(FACT_ORDER)
                    .limit(MAX_FACTS_PER_ATTEMPT + 1L).toList();
            boolean omitted = available.size() > MAX_FACTS_PER_ATTEMPT;
            var minutes = omitted ? available.subList(0, MAX_FACTS_PER_ATTEMPT) : available;
            long started = System.nanoTime();
            if (minutes.isEmpty()) {
                guard.run();
                store.append(sample.graph(), sample.observedThrough(), minutes, WRITE_ALLOWANCE);
            }
            for (int offset = 0; offset < minutes.size();
                    offset += MongoCacheNodeMetricsStore.MAX_APPEND) {
                long remaining = WRITE_ALLOWANCE.toNanos() - (System.nanoTime() - started);
                if (remaining <= 0) {
                    more = offset > 0;
                    return;
                }
                int end = Math.min(offset + MongoCacheNodeMetricsStore.MAX_APPEND, minutes.size());
                guard.run();
                store.append(sample.graph(), sample.observedThrough(), minutes.subList(offset, end), Duration.ofNanos(remaining));
                // An uncertain append is retried with its original idempotent fact keys.
                savedThrough.remove(original);
                savedThrough.put(original, new Progress(execution, FactKey.of(minutes.get(end - 1))));
                if (savedThrough.size() > MAX_RECENT_ATTEMPTS) savedThrough.pollFirstEntry();
            }
            more = omitted;
            if (!more) savedThrough.remove(original);
        } catch (RuntimeException unavailable) {
            LOG.debug("Node history was not available for pipeline {}", scope.pipelineId());
        } finally {
            synchronized (this) {
                pending.remove(original);
                boolean refresh = refreshRequested.remove(original);
                if (more || refresh) enqueue(scope, claim, original, guard);
            }
        }
    }

    private record Progress(PipelineNodeMetrics.Execution execution, FactKey fact) {}

    private record FactKey(Instant minute, String node, String collector) {
        static FactKey of(PipelineNodeMetrics.Minute minute) {
            return new FactKey(minute.start(), minute.node(), minute.collector());
        }

        boolean precedes(PipelineNodeMetrics.Minute candidate) {
            int compared = minute.compareTo(candidate.start());
            if (compared != 0) return compared < 0;
            compared = node.compareTo(candidate.node());
            return compared != 0 ? compared < 0 : collector.compareTo(candidate.collector()) < 0;
        }
    }

    @Override public synchronized void close() {
        worker.shutdownNow();
        attempted.clear();
        terminalAttempts.clear();
        pending.clear();
        refreshRequested.clear();
    }
}
