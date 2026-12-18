package io.tapstate.app;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/** Adaptive idle backoff scheduler with immediate wake on newly committed work. */
final class AdaptiveIdleScheduler implements AutoCloseable {
    record Cadence(long activeMillis, long maxIdleMillis) {
        Cadence {
            if (activeMillis < 1 || maxIdleMillis < activeMillis) {
                throw new IllegalArgumentException("invalid cadence bounds");
            }
        }
    }

    static final Cadence DEFAULT = new Cadence(1_000L, 5_000L);

    private final Cadence cadence;
    private final BooleanSupplier tick;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Object scheduling = new Object();
    private final ScheduledThreadPoolExecutor timer;
    private ScheduledFuture<?> next;
    private long idleDelayMillis;
    private boolean scheduled;
    private boolean runningTick;
    private boolean wakeRequested;

    AdaptiveIdleScheduler(String threadName, Cadence cadence, BooleanSupplier tick) {
        this.cadence = cadence;
        this.tick = tick;
        this.idleDelayMillis = cadence.activeMillis();
        this.timer = new ScheduledThreadPoolExecutor(1, task -> ShutdownAwait.daemon(task, threadName));
        this.timer.setRemoveOnCancelPolicy(true);
    }

    void start() {
        synchronized (scheduling) {
            if (!closed.get() && !scheduled) {
                scheduled = true;
                idleDelayMillis = cadence.activeMillis();
                next = timer.schedule(this::scheduledTick, 0, TimeUnit.MILLISECONDS);
            }
        }
    }

    private void scheduledTick() {
        synchronized (scheduling) {
            if (closed.get()) {
                return;
            }
            next = null;
            runningTick = true;
            wakeRequested = false;
        }
        boolean idle = false;
        boolean completed = false;
        try {
            idle = tick.getAsBoolean();
            completed = true;
        } finally {
            scheduleNext(completed, idle);
        }
    }

    private void scheduleNext(boolean completed, boolean idle) {
        synchronized (scheduling) {
            runningTick = false;
            if (completed && !closed.get()) {
                long delay = nextDelayMillis(idle);
                next = timer.schedule(this::scheduledTick, delay, TimeUnit.MILLISECONDS);
            }
        }
    }

    private long nextDelayMillis(boolean idle) {
        if (wakeRequested) {
            wakeRequested = false;
            idleDelayMillis = cadence.activeMillis();
            return 0L;
        }
        if (idle) {
            long delay = idleDelayMillis;
            idleDelayMillis = idleDelayMillis <= cadence.maxIdleMillis() / 2
                    ? idleDelayMillis * 2
                    : cadence.maxIdleMillis();
            return delay;
        }
        idleDelayMillis = cadence.activeMillis();
        return cadence.activeMillis();
    }

    void wake() {
        synchronized (scheduling) {
            if (closed.get() || !scheduled) {
                return;
            }
            idleDelayMillis = cadence.activeMillis();
            if (runningTick) {
                wakeRequested = true;
                return;
            }
            if (next != null) {
                next.cancel(false);
            }
            next = timer.schedule(this::scheduledTick, 0, TimeUnit.MILLISECONDS);
        }
    }

    boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        synchronized (scheduling) {
            if (closed.compareAndSet(false, true)) {
                if (next != null) {
                    next.cancel(false);
                    next = null;
                }
                timer.shutdown();
            }
        }
    }

    void awaitStopped(long deadline) {
        ShutdownAwait.executor(timer, deadline);
    }
}
