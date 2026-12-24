package io.tapstate.app;

import io.tapstate.core.model.FromClause;
import io.tapstate.core.model.PipelineResource;
import io.tapstate.core.model.FromRef;
import io.tapstate.control.core.ViewDeliveryHistory;
import io.tapstate.spi.store.ArtifactStore;
import io.tapstate.core.model.ReadMode;
import io.tapstate.core.model.ServeBlock;
import io.tapstate.core.validation.ValidationMethod;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationTaskSpec;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.PipelineDagBuilder;
import io.tapstate.spi.store.ValidationReports;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.LockSupport;

/** Optional pipeline evidence. No validation read depends on monitor availability. */
final class ValidationMonitor {
    private static final Duration BEFORE = Duration.ofSeconds(2);
    private static final Duration AFTER = Duration.ofSeconds(5);
    private static final Duration SCRAPE_TIMEOUT = Duration.ofSeconds(7);
    private final Engine engine;
    private final ValidationPipelineInitials initials;
    private final Clock clock;

    ValidationMonitor(Engine engine, ValidationPipelineInitials initials, Clock clock) {
        this.engine = engine;
        this.initials = initials;
        this.clock = clock;
    }

    /** Pin only three hashes from the same bounded artifact snapshot that built the job. */
    static String definition(String id, ArtifactStore snapshot) {
        if (!(snapshot.get(id).orElse(null) instanceof PipelineResource pipeline)) return null;
        if (pipeline.sources().size() != 1 || pipeline.view() != null
                || pipeline.transforms() != null && !pipeline.transforms().isEmpty()
                || ReadMode.effective(pipeline) != ReadMode.SNAPSHOT_AND_CDC
                || !(pipeline.serve() instanceof ServeBlock.Inline serve)
                || serve.sync() == null || serve.sync().size() != 1 || serve.push() != null && !serve.push().isEmpty()
                || !(serve.from() instanceof FromClause.Flow flow) || flow.refs().size() != 1
                || !(flow.refs().getFirst() instanceof FromRef.Literal)) return null;
        var source = snapshot.get(pipeline.sources().getFirst().id()).orElse(null);
        var target = snapshot.get(serve.sync().getFirst().source()).orElse(null);
        if (source == null || target == null) return null;
        return ViewDeliveryHistory.Selection.of(pipeline, source, target).definition();
    }

    /** Only the optional sample may outlive cancellation. It owns no validation reader or budget lease. */
    static final class Reads {
        private final Executor executor;
        private FutureTask<Sample> active;
        private boolean cancelled;

        Reads(Executor executor) { this.executor = executor; }

        synchronized void cancel() {
            cancelled = true;
            if (active != null) active.cancel(true);
        }

        Sample capture(java.util.function.Supplier<Sample> operation) {
            var task = new FutureTask<>(operation::get);
            synchronized (this) {
                if (cancelled || Thread.currentThread().isInterrupted()) return null;
                active = task;
            }
            try {
                executor.execute(task);
                return task.get(SCRAPE_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return null;
            } catch (CancellationException | TimeoutException | RejectedExecutionException unavailable) {
                return null;
            } catch (ExecutionException failed) {
                if (failed.getCause() instanceof Error fatal) throw fatal;
                return null;
            } finally {
                task.cancel(true);
                synchronized (this) { active = null; }
            }
        }
    }

    Observation open(NativeValidationOwnerReservations.Reservation original, Runnable guard, Reads reads) {
        var spec = original.spec();
        if (spec.mode() != ValidationMode.FULL || spec.method() != ValidationMethod.FULL_COLUMN
                || spec.task().mappings().size() != 1) return null;
        var mapping = spec.task().mappings().getFirst();
        if (mapping.operator() != null || mapping.outputKind() != ValidationTaskSpec.OutputKind.SYNC) return null;
        var pipeline = original.declarations.pipeline();
        var revision = definition(pipeline.id(), original.declarations.artifacts());
        if (revision == null) return null;
        var serve = (ServeBlock.Inline) pipeline.serve();
        String output = PipelineDagBuilder.serveVertex(serve.sync().getFirst(), 0);
        String pipelineId = pipeline.id();
        var first = reads.capture(() -> read(pipelineId, output, revision));
        if (first == null) return null;
        var observation = new Observation(pipeline.id(), output, revision, first, clock.instant(), reads);
        return observation.until(observation.from.plus(BEFORE), guard) == null ? null : observation;
    }

    record Counters(long job, long execution, Instant sourceStart, Instant targetStart,
                    long reads, long writes, long deliveries) {}
    record Sample(Counters counters, Instant at) {
        boolean unchanged(Sample next) {
            return next != null && !next.at().isBefore(at) && counters.equals(next.counters());
        }
    }

    private Sample read(String pipeline, String output, String revision) {
        try {
            var run = engine.captureRun(pipeline).orElse(null);
            if (run == null || !(run.operatorManifest().executionIdentity() instanceof ExecutionFence fence)
                    || initials.read(fence, Set.of(output)).state() != ValidationInitialLoadState.State.READY) return null;
            return sample(run.movement(revision).orElse(null), clock.instant());
        } catch (RuntimeException unavailable) {
            // A lost job or unavailable member cannot invalidate a separately admitted full scan.
            return null;
        }
    }

    static Sample sample(Engine.Movement reading, Instant now) {
        if (reading == null || reading.job() == 0 || reading.execution() == 0
                || reading.sampledThrough().isAfter(now) || reading.sampledThrough().isBefore(now.minus(SCRAPE_TIMEOUT))) return null;
        var source = reading.source();
        var target = reading.target();
        if (source.countingSince() == null || target.countingSince() == null || target.pendingCdcWrite() != null
                || target.cdcDelivery() == null || source.rowsByTableAndOp().size() != 1
                || target.rowsByTableAndOp().size() != 1) return null;
        long reads = total(source.rowsByTableAndOp());
        long writes = total(target.rowsByTableAndOp());
        if (reads < 0 || writes < 0) return null;
        return new Sample(new Counters(reading.job(), reading.execution(), source.countingSince(), target.countingSince(),
                reads, writes, target.cdcDelivery().count()), reading.sampledThrough());
    }

    private static long total(Map<String, Map<String, Long>> tables) {
        var operations = tables.values().iterator().next();
        if (operations.isEmpty()) return -1;
        long sum = 0;
        for (long count : operations.values()) {
            if (count < 0 || Long.MAX_VALUE - sum < count) return -1;
            sum += count;
        }
        return sum;
    }

    final class Observation {
        private final String pipeline;
        private final String output;
        private final String revision;
        private final Sample first;
        private final Instant from;
        private final Reads reads;

        Observation(String pipeline, String output, String revision, Sample first, Instant from, Reads reads) {
            this.pipeline = pipeline;
            this.output = output;
            this.revision = revision;
            this.first = first;
            this.from = from;
            this.reads = reads;
        }

        ValidationReports.MonitorWindow finish(long checked, Runnable guard) {
            Instant end = clock.instant();
            if (end.isBefore(from.plus(BEFORE)) || !first.unchanged(reads.capture(() -> read(pipeline, output, revision)))) return null;
            var last = until(end.plus(AFTER), guard);
            if (last == null) return null;
            var counts = first.counters();
            return new ValidationReports.MonitorWindow(from, last.at(), checked, counts.reads(), counts.writes(),
                    counts.job(), counts.execution());
        }

        // Runs only on the admitted blocking worker. Neither a timer nor an old cached scrape closes the window.
        private Sample until(Instant through, Runnable guard) {
            long deadline = System.nanoTime() + Duration.between(clock.instant(), through).plus(SCRAPE_TIMEOUT).toNanos();
            long nextCheck = System.nanoTime();
            while (System.nanoTime() < deadline && !Thread.currentThread().isInterrupted()) {
                guard.run();
                if (System.nanoTime() >= nextCheck && !clock.instant().isBefore(through)) {
                    var next = reads.capture(() -> read(pipeline, output, revision));
                    if (!first.unchanged(next)) return null;
                    if (!next.at().isBefore(through)) return next;
                    nextCheck = System.nanoTime() + 500_000_000L;
                }
                LockSupport.parkNanos(100_000_000L);
            }
            return null;
        }
    }
}
