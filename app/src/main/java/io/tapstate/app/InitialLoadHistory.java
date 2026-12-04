package io.tapstate.app;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.core.JobStatus;
import io.tapstate.adapters.mongostore.MongoCacheDomain;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.RateSample;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.JetLiveExecution;
import io.tapstate.runtime.scheduler.RateSampler;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.StateStore;
import java.time.Duration;
import java.time.Instant;

/** Publishes proven endpoints through the ordinary bounded history writer. */
final class InitialLoadHistory {
    private static final long SCRAPE_RETRY = Duration.ofMillis(250).toNanos();
    private static final long SCRAPE_BUDGET = Duration.ofSeconds(5).toNanos();

    private final HazelcastInstance member;
    private final Engine engine;
    private final MongoCacheDomain cache;
    private final ProcessObservationWriter writer;
    private final ExecutionAuthorization authorization;

    InitialLoadHistory(HazelcastInstance member, Engine engine, MongoCacheDomain cache,
            ProcessObservationWriter writer, ExecutionAuthorization authorization) {
        this.member = member;
        this.engine = engine;
        this.cache = cache;
        this.writer = writer;
        this.authorization = authorization;
    }

    /** Mutated only by the receipt worker for the owning Pipeline execution. */
    static final class Publication {
        boolean started;
        boolean finished;
        long retryAt;
        long deadline;
    }

    void publish(ExecutionFence fence, ValidationPipelineInitials.Attempt attempt, boolean bounded,
            Publication publication, ValidationInitialLoadState.OutputWindow window, Runnable current) {
        if (publication.finished) return;
        Instant zeroAt = Instant.ofEpochMilli(window.firstStart());
        Instant countingSince = Instant.ofEpochMilli(window.lastStart());
        var evidence = new RateSample.StartupEvidence(attempt.job(), attempt.execution(), zeroAt);
        Runnable guard = () -> {
            current.run();
            requireAttempt(fence, attempt, bounded);
            authorization.requireLocal(fence);
        };
        var floor = window.confirmed();
        if (!publication.started) {
            guard.run();
            if (hasCarriedCounters(fence)) {
                publication.finished = true;
                return;
            }
            var zero = RateSampler.outputBoundary(fence.pipelineId(), zeroAt, null, evidence, 0, 0, CdcDeliveryTotals.ZERO);
            publication.started = true;
            writer.offerInitialLoadHistory(fence.scope(), authorization.requireLocal(fence), guard, zero);
        }
        if (floor == null) return;

        RateSample completion;
        if (bounded) {
            completion = RateSampler.outputBoundary(fence.pipelineId(), Instant.ofEpochMilli(floor.atMillis()),
                    countingSince, evidence, floor.rows(), floor.bytes(), new CdcDeliveryTotals(floor.cdcCount(), floor.cdcMillis()));
        } else {
            // A writer whose table landed early can already have confirmed more CDC. Only the live,
            // Pipeline-wide reading can close that window in the same series as the regular sampler.
            long now = System.nanoTime();
            if (publication.deadline == 0) {
                publication.deadline = now + SCRAPE_BUDGET;
                publication.retryAt = now;
            }
            if (now - publication.deadline >= 0) {
                publication.finished = true;
                return;
            }
            if (now - publication.retryAt < 0) return;
            publication.retryAt = now + SCRAPE_RETRY;
            guard.run();
            completion = streamingEnd(fence.pipelineId(), window, evidence, countingSince);
            if (completion == null) return;
        }
        guard.run();
        publication.finished = true;
        writer.offerInitialLoadHistory(fence.scope(), authorization.requireLocal(fence), guard, completion);
    }

    private RateSample streamingEnd(String pipeline, ValidationInitialLoadState.OutputWindow window,
            RateSample.StartupEvidence evidence, Instant countingSince) {
        Instant at = Instant.now();
        var floor = window.confirmed();
        if (at.toEpochMilli() < floor.atMillis()) return null;
        var reading = engine.deliveryReading(pipeline);
        if (!evidence.sameExecution(reading.startupEvidence()) || !countingSince.equals(reading.countingSince())
                || reading.cdcDelivery() == null) return null;
        long rows = reading.rowsByTableAndOp().values().stream().flatMap(table -> table.values().stream())
                .mapToLong(Long::longValue).sum();
        long bytes = reading.bytesByTable().values().stream().mapToLong(Long::longValue).sum();
        var cdc = reading.cdcDelivery();
        if (rows < floor.rows() || bytes < floor.bytes() || cdc.count() < floor.cdcCount()
                || cdc.totalMillis() < floor.cdcMillis()) return null;
        return RateSampler.outputBoundary(pipeline, at, countingSince, evidence, rows, bytes, cdc);
    }

    private boolean hasCarriedCounters(ExecutionFence fence) {
        if (engine.hasOrdinaryResume(fence.pipelineId())) return true;
        return cache.pipelineStates(fence.scope()) instanceof StateStore.MetricReader metrics
                && metrics.readForMetrics(fence.pipelineId()).map(ResumeMetrics.Checkpoint::applied)
                        .filter(binding -> fence.equals(new ExecutionFence(fence.scope(), binding.fence()))).isPresent();
    }

    private void requireAttempt(ExecutionFence fence, ValidationPipelineInitials.Attempt attempt, boolean bounded) {
        var job = member.getJet().getJob(attempt.job());
        if (job == null || !fence.equals(job.getConfig().getArgument(Engine.RUN_IDENTITY_ARGUMENT))) {
            throw SnapshotLoadAcks.refused();
        }
        var live = JetLiveExecution.current(member, attempt.job());
        if (live.isPresent() ? live.getAsLong() != attempt.execution() : !bounded || job.getStatus() != JobStatus.COMPLETED) {
            throw SnapshotLoadAcks.refused();
        }
    }
}
