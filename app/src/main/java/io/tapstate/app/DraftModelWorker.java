package io.tapstate.app;

import io.tapstate.control.core.DraftModelRefresh;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.PipelineDraft;
import io.tapstate.spi.store.StorePort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Instant;
import java.util.LinkedHashMap;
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
    private final Map<String, Instant> due = new LinkedHashMap<>();
    private volatile boolean closed;
    private final DraftSourceDependencies sources = new DraftSourceDependencies();
    private Thread watcher;
    private Thread discoveries;
    private Thread worker;

    DraftModelWorker(StorePort store, Function<PipelineDraft, List<DraftModelRefresh.PlannedOutput>> planner, Clock clock) {
        this.store = store;
        this.planner = planner;
        this.clock = clock;
    }

    void start() {
        watcher = Thread.ofVirtual().name("draft-model-saves").start(() -> watch("draft revisions", this::followSaves));
        discoveries = Thread.ofVirtual().name("draft-source-discoveries").start(() -> watch("source discoveries", this::followDiscoveries));
        worker = Thread.ofVirtual().name("draft-model-derive").start(this::work);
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

    private void followDiscoveries() throws InterruptedException {
        try (var feed = store.schemas().watchPublications()) {
            // Subscribe first. Existing definitions cover a missed event, new drafts register before reading schemas.
            for (var id : sources.pipelines()) enqueue(id);
            while (!closed) {
                for (var id : sources.consumers(feed.poll())) enqueue(id);
            }
        }
    }

    private void enqueue(String id) throws InterruptedException {
        synchronized (due) {
            while (!closed && !due.containsKey(id) && due.size() >= CAPACITY) due.wait();
            if (!closed) {
                due.put(id, Instant.MIN);
                due.notifyAll();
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
        try {
            while (!closed) {
                String id = take();
                if (id == null) return;
                Instant retry = null;
                try {
                    var draft = store.drafts().get(id);
                    sources.update(id, draft.orElse(null));
                    if (draft.isPresent()) retry = new DraftModelRefresh(store.draftModels(), planner, clock).refresh(draft.get());
                } catch (RuntimeException failure) {
                    if (closed) return;
                    LOG.warn("Draft model refresh for {} will retry ({})", id, code(failure));
                    retry = clock.instant().plusSeconds(30);
                }
                if (retry != null) {
                    synchronized (due) {
                        due.merge(id, retry, (earlier, later) -> earlier.isBefore(later) ? earlier : later);
                        due.notifyAll();
                    }
                }
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private String take() throws InterruptedException {
        synchronized (due) {
            while (!closed) {
                var first = due.entrySet().stream().min(Map.Entry.comparingByValue()).orElse(null);
                if (first == null) {
                    due.wait();
                } else if (!first.getValue().isAfter(clock.instant())) {
                    String id = first.getKey();
                    due.remove(id);
                    due.notifyAll();
                    return id;
                } else {
                    due.wait(Math.max(1, first.getValue().toEpochMilli() - clock.millis()));
                }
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
        if (worker != null) worker.interrupt();
        synchronized (due) { due.notifyAll(); }
    }
}
