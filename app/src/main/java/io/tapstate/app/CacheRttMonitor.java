package io.tapstate.app;

import io.tapstate.core.alerting.AlertInput;
import io.tapstate.core.alerting.CacheRtt;
import io.tapstate.core.lifecycle.MetricFact;
import io.tapstate.core.lifecycle.MetricPoint;
import io.tapstate.core.lifecycle.MetricType;
import io.tapstate.spi.metrics.MetricsExport;
import io.tapstate.spi.store.StorageConnectionProbe.Ping;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/** A single periodic measurement for one original CACHE binding and its selected member. */
final class CacheRttMonitor implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(CacheRttMonitor.class);

    private record Reading(Instant observedAt, String node, Ping ping, Instant lastValidAt) { }
    private record Publication(AlertInput.CacheLatency sample, Runnable guard) { }

    private final Clock clock;
    private final Supplier<WorkloadClaimFence> selected;
    private final Supplier<Ping> measure;
    private final Runnable closeProbe;
    private final String bindingId;
    private final MetricsExport export;
    private final BiFunction<AlertInput.CacheLatency, Runnable, Boolean> publish;
    private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1,
            task -> ShutdownAwait.daemon(task, "tapstate-cache-rtt"));
    private final AtomicReference<Reading> latest = new AtomicReference<>();
    private final AtomicReference<Object> epoch = new AtomicReference<>();

    private WorkloadClaimFence publisher;
    private Publication pending;
    private boolean publisherResetPending;
    private Instant nextRound = Instant.MIN;

    CacheRttMonitor(Clock clock, Supplier<WorkloadClaimFence> selected, Supplier<Ping> measure, Runnable closeProbe,
            String bindingId, MetricsExport export, BiFunction<AlertInput.CacheLatency, Runnable, Boolean> publish) {
        this.clock = clock;
        this.selected = selected;
        this.measure = measure;
        this.closeProbe = closeProbe;
        this.bindingId = bindingId;
        this.export = export;
        this.publish = publish;
    }

    void start() {
        // Check admission independently of the slow command cadence so a new publisher can sample promptly.
        timer.scheduleWithFixedDelay(this::runOnce, 0, 1, TimeUnit.SECONDS);
    }

    void runOnce() {
        if (timer.isShutdown()) return;
        var admitted = selected.get();
        if (admitted == null) {
            if (publisher != null) {
                epoch.set(null);
                closeProbe.run();
                publisher = null;
                pending = null;
                latest.set(null);
                export.offerCacheRtt(clock.instant(), List.of());
            }
            return;
        }
        boolean newPublisher = !admitted.equals(publisher);
        if (newPublisher) {
            publisherResetPending = true;
            pending = null;
            epoch.set(new Object());
            if (publisher != null) closeProbe.run();
        } else if (clock.instant().isBefore(nextRound)) {
            publishLatest();
            return;
        }
        var generation = epoch.get();
        publisher = admitted;
        var started = clock.instant();
        var ping = measure.get();
        var finished = clock.instant();
        nextRound = started.plus(CacheRtt.INTERVAL);
        if (!nextRound.isAfter(finished)) nextRound = finished.plus(CacheRtt.INTERVAL);
        if (!current(admitted)) return;
        var previous = latest.get();
        var lastValidAt = ping.medianNanos() != null ? finished : previous == null ? null : previous.lastValidAt();
        var reading = new Reading(finished, admitted.owner().nodeId(), ping, lastValidAt);
        latest.set(reading);
        export.offerCacheRtt(finished, ping.medianNanos() == null
                ? List.of(gauge("samples", "1", ping.samples(), finished))
                : List.of(gauge("samples", "1", ping.samples(), finished),
                        gauge("p50", "ns", ping.medianNanos(), finished)));
        if (previous == null || !status(previous, finished).equals(status(reading, finished))) {
            LOG.info("CACHE RTT [node={}, binding={}, status={}, samples={}, p50Millis={}]", reading.node(), bindingId,
                    status(reading, finished), ping.samples(), ping.medianNanos() == null ? null : CacheRttEvidence.milliseconds(ping.medianNanos()));
        }
        pending = new Publication(new AlertInput.CacheLatency(finished, reading.node(), ping.samples(), ping.medianNanos(), publisherResetPending), () -> {
            if (epoch.get() != generation || !current(admitted)) throw StorageRuntime.unavailable();
        });
        publishLatest();
    }

    private void publishLatest() {
        if (pending != null && publish.apply(pending.sample(), pending.guard())) {
            pending = null;
            publisherResetPending = false;
        }
    }

    private boolean current(WorkloadClaimFence admission) {
        return !timer.isShutdown() && admission.equals(selected.get());
    }

    Map<String, Object> diagnostics() {
        var reading = latest.get();
        if (reading == null || timer.isShutdown()) return Map.of("source", "BACKGROUND", "status", "UNAVAILABLE");
        var ping = reading.ping();
        return AlertHttpModel.map("source", "BACKGROUND", "status", status(reading, clock.instant()), "bindingId", bindingId,
                "nodeId", reading.node(), "observedAt", reading.observedAt().toString(), "lastValidAt", AlertHttpModel.instant(reading.lastValidAt()),
                "samples", ping.samples(), "target", ping.target(), "minimum", ping.minimum(),
                "p50Millis", ping.medianNanos() == null ? null : CacheRttEvidence.milliseconds(ping.medianNanos()));
    }

    private static String status(Reading reading, Instant now) {
        if (reading.observedAt().plus(CacheRtt.MAX_AGE).isBefore(now)) return "STALE";
        if (reading.ping().samples() == reading.ping().target()) return "COMPLETE";
        return reading.ping().samples() == 0 ? "UNAVAILABLE" : "PARTIAL";
    }

    private static MetricFact gauge(String name, String unit, long value, Instant at) {
        return MetricFact.single("tapstate.cache.rtt." + name, MetricType.GAUGE, unit, MetricPoint.reading(Map.of(), at, value));
    }

    @Override public void close() { timer.shutdownNow(); }

    void awaitStopped(long deadline) {
        ShutdownAwait.executor(timer, deadline);
        closeProbe.run();
        latest.set(null);
        export.offerCacheRtt(clock.instant(), List.of());
    }
}
