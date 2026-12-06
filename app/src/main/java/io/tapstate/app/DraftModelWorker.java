package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.StorePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.TreeSet;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** Follows committed edits independently of Web clients. The inbox is bounded; Mongo holds the replayable source. */
final class DraftModelWorker implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(DraftModelWorker.class);
    private static final int CAPACITY = 128;
    private final StorePort store;
    private final Function<PipelineDraft, List<DraftModelRefresh.PlannedOutput>> planner;
    private final Clock clock;
    // A failing pipeline retains one deadline, never a slot in the bounded save inbox.
    private record Retry(String pipeline, Instant due) {}
    private final LinkedHashSet<String> inbox = new LinkedHashSet<>();
    private final Map<String, Retry> scheduled = new HashMap<>();
    private final TreeSet<Retry> retries = new TreeSet<>(Comparator.comparing(Retry::due).thenComparing(Retry::pipeline));
    private boolean lastWasRetry;
    private volatile boolean closed;
    private final DraftSourceDependencies sources = new DraftSourceDependencies();
    private Thread watcher;
    private Thread discoveries;
    private Thread definitions;
    private Thread worker;
    private Thread expiry;

    DraftModelWorker(StorePort store, Function<PipelineDraft, List<DraftModelRefresh.PlannedOutput>> planner, Clock clock) {
        this.store = store;
        this.planner = planner;
        this.clock = clock;
    }

    void start() {
        watcher = Thread.ofVirtual().name("draft-model-saves").start(() -> watch("draft revisions", this::followSaves));
        discoveries = Thread.ofVirtual().name("draft-source-discoveries").start(() ->
                watch("source discoveries", () -> followSources(store.schemas().watchPublications())));
        definitions = Thread.ofVirtual().name("draft-source-definitions").start(() ->
                watch("source definitions", () -> followSources(store.drafts().watchSourceDefinitions())));
        worker = Thread.ofVirtual().name("draft-model-derive").start(this::work);
        expiry = Thread.ofVirtual().name("draft-model-expiry").start(this::expire);
    }

    private void expire() {
        io.tapstate.spi.store.DraftModelStore.SweepCursor after = null;
        while (!closed) {
            try {
                long delay;
                try {
                    after = store.draftModels().sweepExpired(after);
                    delay = after == null ? java.time.Duration.ofDays(1).toMillis() : 250;
                } catch (UnsupportedOperationException unavailable) {
                    return;
                } catch (RuntimeException failure) {
                    if (closed) return;
                    LOG.warn("Draft snapshot cleanup will retry ({})", code(failure));
                    delay = 30_000;
                }
                Thread.sleep(delay);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    @FunctionalInterface
    private interface Subscription { void follow() throws InterruptedException; }

    private void followSaves() throws InterruptedException {
        try (var feed = store.drafts().watchRevisions()) {
            while (!closed) {
                for (var notice : feed.poll()) enqueue(notice.pipelineId());
            }
        }
    }

    private void followSources(io.tapstate.spi.store.SchemaStore.PublicationFeed feed) throws InterruptedException {
        try (feed) {
            // Subscribe first. Existing definitions cover a missed event, new drafts register before reading schemas.
            for (var id : sources.pipelines()) enqueue(id);
            while (!closed) {
                for (var id : sources.consumers(feed.poll())) enqueue(id);
            }
        }
    }

    private void enqueue(String id) throws InterruptedException {
        synchronized (inbox) {
            while (!closed && !inbox.contains(id) && inbox.size() >= CAPACITY) inbox.wait();
            if (!closed) {
                var retry = scheduled.remove(id);
                if (retry != null) retries.remove(retry);
                inbox.add(id);
                inbox.notifyAll();
            }
        }
    }

    private void watch(String name, Subscription subscription) {
        long retryMillis = 1000;
        while (!closed) {
            try {
                subscription.follow();
            } catch (UnsupportedOperationException unavailable) {
                LOG.info("Draft model feed unavailable for this store ({})", name);
                return;
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException failure) {
                if (closed) return;
                LOG.warn("Draft model feed {} will reconnect ({})", name, code(failure));
                try {
                    Thread.sleep(retryMillis);
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                    return;
                }
                retryMillis = Math.min(30_000, retryMillis * 2);
            }
        }
    }

    private void work() {
        var pruning = new java.util.LinkedHashSet<String>();
        try {
            while (!closed) {
                if (!pruning.isEmpty()) {
                    var pipeline = pruning.removeFirst();
                    try {
                        if (store.draftModels().pruneProgress(pipeline)) pruning.add(pipeline);
                    } catch (RuntimeException failure) {
                        if (closed) return;
                        LOG.warn("Draft model cleanup for {} will retry ({})", pipeline, code(failure));
                        schedule(pipeline, clock.instant().plusSeconds(30));
                    }
                }
                String id = take(!pruning.isEmpty());
                if (id == null) continue;
                Instant retry = null;
                try {
                    var draft = store.drafts().get(id);
                    sources.update(id, draft.orElse(null));
                    if (draft.isPresent()) {
                        retry = new DraftModelRefresh(store.draftModels(), planner, clock).refresh(draft.get());
                        pruning.add(id);
                    } else {
                        var deleted = store.drafts().deletedRevision(id);
                        if (deleted.isPresent()) {
                            if (store.draftModels().retire(id, deleted.get())) pruning.add(id);
                            else retry = clock.instant();
                        }
                    }
                } catch (RuntimeException failure) {
                    if (closed) return;
                    LOG.warn("Draft model refresh for {} will retry ({})", id, code(failure));
                    retry = clock.instant().plusSeconds(30);
                }
                if (retry != null) schedule(id, retry);
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private void schedule(String id, Instant retry) {
        synchronized (inbox) {
            if (inbox.contains(id)) return;
            var previous = scheduled.get(id);
            if (previous != null && !retry.isBefore(previous.due())) return;
            if (previous != null) retries.remove(previous);
            var next = new Retry(id, retry);
            scheduled.put(id, next);
            retries.add(next);
            inbox.notifyAll();
        }
    }

    private String take(boolean moreCleanup) throws InterruptedException {
        synchronized (inbox) {
            while (!closed) {
                var first = retries.isEmpty() ? null : retries.first();
                if (first != null && !first.due().isAfter(clock.instant()) && (inbox.isEmpty() || !lastWasRetry)) {
                    lastWasRetry = true;
                    retries.removeFirst();
                    scheduled.remove(first.pipeline());
                    return first.pipeline();
                }
                if (!inbox.isEmpty()) {
                    lastWasRetry = false;
                    String id = inbox.removeFirst();
                    inbox.notifyAll();
                    return id;
                }
                if (moreCleanup) return null;
                if (first == null) inbox.wait();
                else inbox.wait(Math.max(1, first.due().toEpochMilli() - clock.millis()));
            }
            return null;
        }
    }

    private static String code(RuntimeException failure) {
        return failure instanceof TapstateException coded ? coded.code().code() : failure.getClass().getSimpleName();
    }

    @Override public void close() {
        closed = true;
        if (watcher != null) watcher.interrupt();
        if (discoveries != null) discoveries.interrupt();
        if (definitions != null) definitions.interrupt();
        if (worker != null) worker.interrupt();
        if (expiry != null) expiry.interrupt();
        synchronized (inbox) { inbox.notifyAll(); }
    }
}
