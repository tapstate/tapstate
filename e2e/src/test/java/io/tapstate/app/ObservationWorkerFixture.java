package io.tapstate.app;

import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.e2e.Await;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.WorkloadClaimFence;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.context.ConfigurableApplicationContext;

/** Stops the native workers in a test server that will serve a hand-published observation. */
public final class ObservationWorkerFixture {
    private ObservationWorkerFixture() {}

    public static void stopAndAwait(List<ConfigurableApplicationContext> contexts) {
        var lifecycle = onlyWorker(contexts, PipelineConvergences.class);
        var observations = onlyWorker(contexts, PeriodicObservations.class);
        lifecycle.close();
        observations.close();
        // Closing discards queued work, but a worker already in a store call can still finish it.
        Await.until("the observation writers to exit", Duration.ofSeconds(15),
                () -> lifecycle.health().activeWorkers() == 0 && observations.health().activeWorkers() == 0,
                () -> "lifecycle=" + lifecycle.health() + ", observations=" + observations.health());
    }

    public static void awaitIdle(List<ConfigurableApplicationContext> contexts) {
        var observations = onlyWorker(contexts, PeriodicObservations.class);
        var writes = onlyWorker(contexts, ProcessObservationWriter.class);
        Await.until("the observation and history work to drain", Duration.ofSeconds(15), () -> {
            var health = observations.health();
            var usage = writes.usage();
            return health.retainedPipelines() == 0 && health.activeWorkers() == 0
                    && usage.pending() == 0 && usage.inFlight() == 0;
        }, () -> "observations=" + observations.health() + ", writes=" + writes.usage());
    }

    public static void rejectInitialLoadSample(List<ConfigurableApplicationContext> contexts, PipelineIntentScope scope,
            WorkloadClaimFence claim, Runnable beforeRejection) {
        var sample = new RateSample(scope.pipelineId(), Instant.now(), Map.of(), Map.of(), null);
        onlyWorker(contexts, ProcessObservationWriter.class).offerInitialLoadHistory(scope, claim, () -> {
            beforeRejection.run();
            throw StorageRuntime.unavailable();
        }, sample);
    }

    public static void offerInitialLoadSample(List<ConfigurableApplicationContext> contexts, PipelineIntentScope scope,
            WorkloadClaimFence claim, RateSample sample) {
        onlyWorker(contexts, ProcessObservationWriter.class).offerInitialLoadHistory(scope, claim, () -> {}, sample);
    }

    public static void awaitStopIdle(List<ConfigurableApplicationContext> contexts, String pipeline) {
        var lifecycle = onlyWorker(contexts, PipelineConvergences.class);
        Await.until("the Stop worker to finish for " + pipeline, Duration.ofSeconds(15),
                () -> !lifecycle.stopping(pipeline), () -> "active Pipelines=" + lifecycle.pipelineIds());
    }

    public static void awaitAlertScanReady(List<ConfigurableApplicationContext> contexts) {
        var alerts = onlyWorker(contexts, PipelineAlertRuntime.class);
        var probe = new PipelineIntentScope("probe", 1, "probe", "__scan_ready_probe__", 1);
        Await.until("the alert runtime rule snapshot and stopped-alert scan to complete", Duration.ofSeconds(15),
                () -> !alerts.needsFreshTerminalMetrics(probe) && !alerts.hasPendingStoppedAlert(probe),
                () -> "alertHealth=" + alerts.health());
    }

    private static <T> T onlyWorker(List<ConfigurableApplicationContext> contexts, Class<T> type) {
        var workers = contexts.stream().flatMap(context -> context.getBeansOfType(type).values().stream()).toList();
        if (workers.size() != 1) throw new AssertionError("expected one " + type.getSimpleName() + ": " + workers.size());
        return workers.getFirst();
    }
}
