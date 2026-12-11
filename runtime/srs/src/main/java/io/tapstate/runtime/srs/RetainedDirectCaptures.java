package io.tapstate.runtime.srs;

import io.tapstate.core.common.FailureFact;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.event.Envelope;
import io.tapstate.core.event.Op;
import io.tapstate.spi.capture.*;
import io.tapstate.spi.store.DirectChannelProgress;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Opens asynchronous private readers at a verified stopped cut before allocating successor windows.
 * The first positioned delivery stays on its original callback stack until every writer is attached.
 * One control thread owns open, await, activation and cleanup. Callbacks run on connector threads.
 */
public final class RetainedDirectCaptures implements AutoCloseable {
    private final Map<String, DirectChannelProgress> stopped;
    private final Map<String, Reader> readers = new LinkedHashMap<>();
    private boolean ready;
    private volatile boolean released;
    private final java.util.function.BiFunction<String, FailureFact, RuntimeException> openingFailure;
    private RuntimeException failure;

    public RetainedDirectCaptures(Map<String, DirectChannelProgress> stopped) {
        this(stopped, null);
    }

    /** These starts are established read-only and must match the durable opening on release. */
    public static RetainedDirectCaptures forVerifiedStarts(Map<String, DirectChannelProgress> starts,
            java.util.function.BiFunction<String, FailureFact, RuntimeException> failure) {
        return new RetainedDirectCaptures(starts, Objects.requireNonNull(failure));
    }

    private RetainedDirectCaptures(Map<String, DirectChannelProgress> stopped,
            java.util.function.BiFunction<String, FailureFact, RuntimeException> openingFailure) {
        this.stopped = new LinkedHashMap<>(stopped);
        this.openingFailure = openingFailure;
        if (stopped.isEmpty()) throw new IllegalArgumentException("a retained opening needs a private source");
        var scope = stopped.values().iterator().next().context().scope();
        stopped.forEach((source, state) -> {
            if (!source.equals(state.context().sourceId()) || !scope.equals(state.context().scope())
                    || state.current() == null || state.current().pendingCount() != 0
                    || openingFailure == null && (state.current().anchor() == null || state.retained() != null)
                    || state.resumeOverride() != null || state.pendingStartAt() != null
                    || state.resumeToken() == null) throw unproven(state);
        });
    }

    public void open(CaptureConfig config, CapturePort port) {
        var state = stopped.get(config.node().nodeId());
        if (state == null || !state.context().scope().pipelineId().equals(config.node().pipelineId())
                || config.sharedNotes() != null || !state.tables().equals(Set.copyOf(config.streams()))
                || state.tables().size() != config.streams().size()) throw new IllegalArgumentException("wrong private source");
        var reader = new Reader(config, port, state);
        synchronized (this) {
            requireOpen();
            if (readers.putIfAbsent(config.node().nodeId(), reader) != null) throw abort(state);
        }
        try {
            reader.subscription.set(Objects.requireNonNull(port.cdc(config, reader.start, reader)));
        } catch (RuntimeException | Error error) {
            abort(state);
            throw error;
        }
    }

    /** A returned subscription and an echoed onStart token alone do not establish log availability. */
    public synchronized void awaitReady(Duration timeout) {
        long remaining = timeout.toNanos();
        long deadline = System.nanoTime() + remaining;
        for (var entry : stopped.entrySet()) {
            requireOpen();
            var reader = readers.get(entry.getKey());
            if (reader == null) throw abort(entry.getValue());
            while (!reader.positioned) {
                if (remaining <= 0) {
                    var timeoutFailure = new TapstateException(CaptureError.RETAINED_READER_TIMEOUT,
                            Map.of("pipeline", reader.state.context().scope().pipelineId(), "source", entry.getKey(),
                                    "seconds", timeout.toSeconds()), null);
                    if (openingFailure == null) {
                        failure = timeoutFailure;
                        notifyAll();
                    } else {
                        failOpening(reader.state, new FailureFact(timeoutFailure));
                    }
                    throw failure;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(this, remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw abort(entry.getValue());
                }
                requireOpen();
                remaining = deadline - System.nanoTime();
            }
        }
        ready = true;
    }

    synchronized Subscription attach(DirectChannelProgress next, CapturePort port, CaptureConfig config,
            CaptureStart start, CaptureListener listener) {
        requireOpen();
        var reader = readers.get(next.context().sourceId());
        if (!ready || reader == null || reader.port != port || !reader.config.equals(config)
                || !reader.start.equals(start) || !matchesOpening(reader.state, next)
                || reader.target != null || !(listener instanceof CaptureStartedListener target)) throw abort(next);
        reader.target = target;
        return reader;
    }

    private boolean matchesOpening(DirectChannelProgress previous, DirectChannelProgress next) {
        if (openingFailure != null) return previous.equals(next);
        return previous.context().equals(next.context())
                && next.epoch() == previous.epoch() + 1 && next.revision() == previous.revision() + 1
                && previous.cursor().equals(next.cursor()) && next.retained() == null
                && next.resumeOverride() == null && next.pendingStartAt() == null && next.current().anchor() == null;
    }

    boolean released() { return released; }

    /** A retry episode can arrive before the adapter publishes any listener failure. */
    public synchronized void interruptOpening(String source, FailureFact fact) {
        var reader = readers.get(source);
        if (!released && reader != null) failOpening(reader.state, fact);
    }

    /** The caller has already committed the entire verified selection. */
    public void release() {
        release(() -> {});
    }

    /** Every writer must have accepted its exact opening before the control thread replaces any stored cursor. */
    public void release(Runnable publish) {
        synchronized (this) {
            requireOpen();
            for (var entry : stopped.entrySet()) {
                var reader = readers.get(entry.getKey());
                if (!ready || reader == null || reader.target == null) throw abort(entry.getValue());
            }
        }
        try { publish.run(); }
        catch (RuntimeException | Error error) {
            abort(stopped.values().iterator().next());
            throw error;
        }
        // A rejected anchor on the last channel must not let the first channel publish a batch.
        // The store and observer callbacks can block, so run them outside the delivery monitor.
        for (var reader : readers.values()) {
            synchronized (this) { requireOpen(); }
            try { reader.target.onStart(reader.start.position()); }
            catch (RuntimeException | Error error) {
                abort(reader.state);
                throw error;
            }
        }
        synchronized (this) {
            requireOpen();
            released = true;
            readers.clear();
            stopped.clear();
            notifyAll();
        }
    }

    private void requireOpen() {
        if (failure != null) throw failure;
        if (released) throw new IllegalStateException("capture readers already handed over");
    }

    private static TapstateException unproven(DirectChannelProgress state) {
        return new TapstateException(CaptureError.RECOVERY_PROGRESS_UNPROVEN,
                Map.of("pipeline", state.context().scope().pipelineId(), "source", state.context().sourceId()), null);
    }

    private synchronized void failOpening(DirectChannelProgress state, FailureFact fact) {
        if (openingFailure == null) {
            abort(state);
            return;
        }
        if (failure == null) failure = Objects.requireNonNull(openingFailure.apply(state.context().sourceId(), fact));
        notifyAll();
    }

    private synchronized RuntimeException abort(DirectChannelProgress state) {
        if (failure == null) failure = unproven(state);
        notifyAll();
        return failure;
    }

    /** Wake an opening that is waiting on a quiet source. Its control thread still owns cleanup. */
    public synchronized void cancel() {
        if (!released) abort(stopped.values().iterator().next());
    }

    @Override public void close() {
        synchronized (this) {
            if (released) return;
            abort(stopped.values().iterator().next());
        }
        RuntimeException first = null;
        for (var reader : readers.values()) {
            try { reader.close(); }
            catch (RuntimeException error) {
                if (first == null) first = error;
                else if (first != error) first.addSuppressed(error);
            }
        }
        if (first != null) throw first;
    }

    private final class Reader implements CaptureStartedListener, Subscription {
        final CaptureConfig config;
        final CapturePort port;
        final DirectChannelProgress state;
        final CaptureStart.Resume start;
        final AtomicReference<Subscription> subscription = new AtomicReference<>();
        CaptureStartedListener target;
        boolean anchored;
        boolean positioned;
        volatile boolean live;

        Reader(CaptureConfig config, CapturePort port, DirectChannelProgress state) {
            this.config = config;
            this.port = port;
            this.state = state;
            start = new CaptureStart.Resume(new SourcePosition(state.resumeToken()));
        }

        @Override public void onStart(SourcePosition anchor) {
            synchronized (RetainedDirectCaptures.this) {
                requireOpen();
                if (anchored || !start.position().equals(anchor)) throw abort(state);
                anchored = true;
            }
        }

        @Override public void onBatch(List<Envelope> events, Optional<SourcePosition> position) {
            if (!live) {
                synchronized (RetainedDirectCaptures.this) {
                    requireOpen();
                    if (!anchored || positioned || position.isEmpty() || position.get().token().isBlank()
                            || events.stream().anyMatch(row -> !state.tables().contains(row.src())
                                    || row.op() == Op.READ || row.op() == Op.DDL)) throw abort(state);
                    positioned = true;
                    RetainedDirectCaptures.this.notifyAll();
                    while (!released) {
                        requireOpen();
                        try { RetainedDirectCaptures.this.wait(); }
                        catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw abort(state);
                        }
                    }
                }
                live = true;
            }
            target.onBatch(events, position);
        }

        @Override public void onError(Throwable error, Map<String, Object> diagnostic) {
            synchronized (RetainedDirectCaptures.this) {
                if (!released) { failOpening(state, new FailureFact(error, diagnostic)); return; }
            }
            target.onError(error, diagnostic);
        }

        @Override public void onError(Throwable error) { onError(error, Map.of()); }
        @Override public void onFailure(FailureFact fact) {
            synchronized (RetainedDirectCaptures.this) {
                if (!released) { failOpening(state, fact); return; }
            }
            target.onFailure(fact);
        }
        @Override public void onAcknowledged(SourcePosition position) { target.onAcknowledged(position); }
        @Override public void onAcknowledgeFailed(Throwable error) { target.onAcknowledgeFailed(error); }
        @Override public void acknowledge(SourcePosition position) {
            var source = subscription.get();
            if (released && source != null) source.acknowledge(position);
        }

        @Override public synchronized void close() {
            synchronized (RetainedDirectCaptures.this) {
                if (!released) abort(state);
            }
            var source = subscription.get();
            if (source != null) {
                source.close();
                subscription.set(null);
            }
        }
    }
}
