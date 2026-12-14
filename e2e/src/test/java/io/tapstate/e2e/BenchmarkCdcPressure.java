package io.tapstate.e2e;

import io.tapstate.e2e.benchmark.MongoWorkloadGenerator;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.IntConsumer;
import java.util.function.Supplier;

/** Measures the source history still outstanding at each table's target-confirmed frontier. */
final class BenchmarkCdcPressure implements MongoWorkloadGenerator.PressureObserver {
    private final Supplier<RelationalNestWindow.Frontiers> frontiers;
    private final int rate;
    private final int seconds;
    private final List<Map<String, Object>> windows = new ArrayList<>();
    private Map<String, Long> origin;
    private int seeded;
    private boolean seeding;
    private List<Map<String, Object>> samples;
    private IntConsumer release;
    private long releaseAt;
    private Executor frontierExecutor;
    private CompletableFuture<Void> frontierTask;
    private boolean throttled;
    private int restartSeconds;

    BenchmarkCdcPressure(BenchmarkRunIT.Evidence evidence, Supplier<RelationalNestWindow.Frontiers> frontiers,
            int rate, int seconds) {
        this.frontiers = frontiers;
        this.rate = rate;
        this.seconds = seconds;
        evidence.result.put("pressure_windows", windows);
    }

    void atTargetFrontier(IntConsumer release, boolean throttled, Executor executor) {
        this.release = release;
        releaseAt = TimeUnit.SECONDS.toNanos(seconds) / 3;
        this.throttled = throttled;
        frontierExecutor = executor;
    }

    void observeRestart(int warmupSeconds) {
        restartSeconds = warmupSeconds;
    }

    @Override
    public void begin(String phase) {
        samples = null;
        boolean restarting = phase.equals("warmup") && restartSeconds > 0;
        if (phase.equals("warmup") && !restarting) return;
        if (!phase.equals("catch-up")) {
            origin = frontiers.get().persistedByTable();
            seeded = 0;
        }
        seeding = phase.equals("backlog");
        if (seeding) return;
        samples = new ArrayList<>();
        windows.add(Map.of("rate", rate, "seconds", restarting ? restartSeconds : seconds,
                "phase", restarting ? "restart" : "measurement", "samples", samples));
        restartSeconds = 0;
    }

    @Override
    public void sample(long elapsed, Map<String, Integer> committed) {
        int total = committed.values().stream().mapToInt(Integer::intValue).sum();
        if (seeding) {
            seeded = total;
            return;
        }
        if (samples == null) return;
        if (release != null && elapsed >= releaseAt) {
            var mark = release;
            frontierTask = CompletableFuture.runAsync(() -> mark.accept(total), frontierExecutor);
            release = null;
        }
        record(elapsed, committed, total - seeded, frontiers.get());
    }

    void awaitTargetFrontier() {
        if (frontierTask != null) frontierTask.join();
    }

    void record(long elapsed, Map<String, ? extends Number> committed, long business,
            RelationalNestWindow.Frontiers progress) {
        var lag = new LinkedHashMap<String, Long>();
        var confirmed = new LinkedHashMap<String, Long>();
        committed.forEach((table, count) -> {
            long cursor = progress.confirmedByTable().getOrDefault(table, 0L);
            if (progress.confirmedByTable().containsKey(table)) confirmed.put(table, cursor);
            lag.put(table, origin.getOrDefault(table, 0L) + count.longValue() - cursor);
        });
        samples.add(Map.of("elapsed_ms", TimeUnit.NANOSECONDS.toMillis(elapsed),
                "business_committed", business, "lag", lag, "confirmed", confirmed,
                "source_persisted", progress.persistedByTable(), "source_read", progress.readByTable(),
                "scored", !throttled || frontierTask != null && frontierTask.isDone() && !frontierTask.isCompletedExceptionally()));
    }
}
