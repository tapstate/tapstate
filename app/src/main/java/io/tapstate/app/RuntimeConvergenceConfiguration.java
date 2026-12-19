package io.tapstate.app;

import io.tapstate.core.lifecycle.ExecutionPlans;
import org.springframework.beans.factory.ObjectProvider;
import java.util.List;
import io.tapstate.core.lifecycle.FrontierStallPressure;
import io.tapstate.core.lifecycle.NestColdLayerPressure;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.scheduler.FrontierStallWatch;
import io.tapstate.runtime.scheduler.LifecycleActuator;
import io.tapstate.runtime.scheduler.NestColdLayerWatch;
import io.tapstate.runtime.scheduler.ObservationPublisher;
import io.tapstate.runtime.scheduler.RateSampler;
import io.tapstate.runtime.scheduler.PipelineConverger;
import io.tapstate.runtime.scheduler.RebuildAdmission;
import io.tapstate.adapters.otel.OtelMetricsExport;
import io.tapstate.spi.metrics.MetricsExport;
import io.tapstate.core.lifecycle.CheckpointDoc;
import io.tapstate.runtime.scheduler.ScopedPipelineStateStore;
import io.tapstate.spi.store.PipelineIntentScope;
import io.tapstate.spi.store.StorePort;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Function;

/**
 * Wires the runtime convergence loop into the assembly root — the first runtime-ring module the server
 * runs. The framework-free {@link PipelineConverger} (runtime ring, no Spring) is constructed here over
 * the driver-free store port, and a scheduled {@link ConvergenceDriver} (this assembly layer, where the
 * scheduler lives — the framework is banned in the runtime ring) ticks it so actual state tracks desired
 * intent. Control writes desired intent; this side writes actual state; the two meet only at the store.
 *
 * <p>Gated, like the store it reads and writes, on {@code tapstate.store.mongo.enabled}: a run with no store
 * brings up neither the store nor the convergence loop.
 */
@Configuration
@EnableConfigurationProperties({MetricsHistoryProperties.class, MetricsExportProperties.class})
@ConditionalOnProperty(prefix = "tapstate.store.mongo", name = "enabled", matchIfMissing = true)
@EnableScheduling
class RuntimeConvergenceConfiguration {

    /**
     * The metrics export the convergence loop offers every published observation's facts to. Opt-in: with
     * no OTLP endpoint and no Prometheus port configured this is the port's no-op, and the SDK, its
     * listener and its push thread are never started. The read faces are the same either way; export is
     * a second projection of the facts, never a change to the first.
     */
    @Bean(destroyMethod = "close")
    MetricsExport metricsExport(MetricsExportProperties export) {
        return metricsExportFor(export);
    }

    static MetricsExport metricsExportFor(MetricsExportProperties export) {
        return export.settings().exportsAnything() ? OtelMetricsExport.start(export.settings()) : MetricsExport.none();
    }

    @Bean
    PipelineConverger pipelineConverger(
            StorePort storePort, LifecycleActuator lifecycleActuator, Clock clock,
            RebuildAdmission rebuildAdmission, ObservationPublisher observationPublisher) {
        return new PipelineConverger(
                storePort.desired(), storePort.state(), lifecycleActuator, clock, rebuildAdmission,
                observationPublisher::publish);
    }

    @Bean(name = "observationPublisher")
    ObservationPublisher plannedObservationPublisher(StorePort storePort, Engine engine,
            PipelineCaptureCoordinator captureCoordinator, ObjectProvider<ExecutionPlans> executionPlans) {
        return observationPublisher(storePort, engine, captureCoordinator,
                executionPlans.getIfAvailable(() -> ExecutionPlans.NONE));
    }

    ObservationPublisher observationPublisher(StorePort storePort, Engine engine,
            PipelineCaptureCoordinator captureCoordinator) {
        return observationPublisher(storePort, engine, captureCoordinator, ExecutionPlans.NONE);
    }

    ObservationPublisher observationPublisher(StorePort storePort, Engine engine,
            PipelineCaptureCoordinator captureCoordinator, ExecutionPlans executionPlans) {
        // The publisher's four run-statistic sources: recordCount and the per-chain frontier readings ride
        // from the engine's live Jet job, the per-table sink-acked positions from the store, and the
        // per-table initial load from the capture coordinator. All are ports, so the scheduler stays clear
        // of the engine, the store and the capture side that back them; a stopped pipeline, an unacked
        // table, an unloaded one or a chain with no reading reports absence, not zero.
        // The readings also go to a watch that reports a namespace which has stopped being served from
        // memory. Nothing else about such a pipeline moves -- per-key state fills no edge queue, so the
        // queues, the lag and the throughput all go on reading normal -- so without this it is not
        // observable at all except by someone who already suspected it and went looking at two ratios.
        return new ObservationPublisher(storePort.state(), storePort.observations(),
                jetReading(engine::recordCount), new StoreBackedSinkPositions(storePort),
                jetReading(captureCoordinator::snapshotProgress), jetReading(engine::frontierGaps),
                jetReading(engine::nestStateReadings),
                new NestColdLayerWatch(NestColdLayerPressure.DEFAULT, new LoggingNestColdLayerAlert()),
                jetReading(engine::frontierStalls),
                new FrontierStallWatch(FrontierStallPressure.DEFAULT, new LoggingFrontierStallAlert()),
                // The one number about a nest that nothing else can stand in for: a pipeline discarding
                // every row it reads and one discarding none produce the same documents and the same
                // statistics everywhere else, because the rows counted here were never going to appear in
                // any document. Without it on this face, "is anything being thrown away" is answerable
                // only by reading logs on whichever member happened to run the vertex.
                jetReading(engine::nestDeadLetters),
                // What a large rebuild is doing while it does it. A single dimension row edited can owe a
                // million rows of writing, and for as long as that takes the target holds half the old
                // value and half the new one while every other reading on this face says healthy: the job
                // runs, the queues drain, the error count is zero. Without these two an operator cannot
                // tell that from a pipeline that has finished, and so cannot tell whether to wait.
                jetReading(engine::joinRecomputeDone), jetReading(engine::joinRecomputeExpected),
                // How much reached the targets and how current the newest of it is. Composed here from
                // three readings the engine reports separately because none of them is readable alone: a
                // running total means nothing without what it counts from, and a count of rows says
                // nothing about whether they are current -- which is the question a pipeline quietly
                // falling behind answers with a perfectly healthy count.
                // The near end of the same crossing, read from the capture side rather than the engine:
                // rows counted where a source handed them over. On its own it says a pipeline is reading;
                // beside the far end it says whether what it reads is arriving, which neither answers.
                jetReading(captureCoordinator::capturedRows),
                jetReading(engine::deliveryReading),
                // Where the run spends its time, per stage of the graph, as the processors time their own
                // units of work; a run that has timed nothing yet reports nothing rather than a stage at zero.
                jetReading(engine::stageDurations),
                jetReading(captureCoordinator::runSnapshotProgress),
                jetReading(id -> captureCoordinator.initialLoad(id,
                        executionPlans.current(List.of(id)).get(id),
                        Instant.now())),
                (id, at) -> {
                    ConvergenceDriver.checkInterruptedPeriodicReading();
                    return captureCoordinator.measurements(id, executionPlans.current(List.of(id)).get(id), at);
                },
                Clock.systemUTC()).withAggregateReadings(jetReading(engine::aggregateReadings))
                .withCheckpointJobReadings(jetReading(engine::checkpointJobReadings))
                .withOrdinaryResumeSample((scope, state, checkpoint, at) ->
                        ordinaryResumeSample(engine, scope, state, checkpoint, at))
                .withResumeSample((scope, binding, at) -> {
                    ConvergenceDriver.checkInterruptedPeriodicReading();
                    var expected = new ExecutionFence(scope, binding.fence());
                    return engine.captureRun(scope.pipelineId())
                            .filter(run -> {
                                ConvergenceDriver.checkInterruptedPeriodicReading();
                                return run.jobId() != binding.baseline().jobId()
                                        && expected.equals(run.operatorManifest().executionIdentity());
                            })
                            .flatMap(run -> {
                                ConvergenceDriver.checkInterruptedPeriodicReading();
                                return run.metrics();
                            })
                            .map(sample -> ObservationPublisher.NativeSample.from(sample.jobId(), scope.pipelineId(), at,
                                    sample.captured(), sample.delivered(), sample.stages()));
                });
    }

    // An interrupted submitter can enqueue a local Jet lookup without starting a coordinator worker.
    // Recheck at each read because shutdown can revoke the sample between two measurements.
    private static <T> Function<String, T> jetReading(Function<String, T> read) {
        return id -> {
            ConvergenceDriver.checkInterruptedPeriodicReading();
            return read.apply(id);
        };
    }

    private static Optional<ObservationPublisher.OrdinarySample> ordinaryResumeSample(Engine engine,
            PipelineIntentScope scope, ScopedPipelineStateStore state, CheckpointDoc checkpoint, Instant at) {
        if (!engine.hasOrdinaryResume(scope.pipelineId())) return Optional.empty();
        ConvergenceDriver.checkInterruptedPeriodicReading();
        return engine.captureRun(scope.pipelineId()).map(run -> {
            ConvergenceDriver.checkInterruptedPeriodicReading();
            var resume = run.metricResume();
            if (resume == null || !state.matchesOrdinaryResume(checkpoint, resume.binding())) return null;
            ConvergenceDriver.checkInterruptedPeriodicReading();
            var reading = run.metrics().filter(value -> value.executionId() != 0
                    && !resume.isPausedExecution(value.executionId())).orElse(null);
            if (reading == null) return ObservationPublisher.OrdinarySample.AWAITING_SAMPLE;
            var sample = ObservationPublisher.NativeSample.from(reading.jobId(), scope.pipelineId(), at,
                    reading.captured(), reading.delivered(), reading.stages());
            ConvergenceDriver.checkInterruptedPeriodicReading();
            return switch (run.matchMetricResume(resume, reading.executionId())) {
                case AWAITING_ORDER -> ObservationPublisher.OrdinarySample.AWAITING_SAMPLE;
                case RAW -> new ObservationPublisher.OrdinarySample(sample, null, null, reading.delivered());
                case CARRY -> new ObservationPublisher.OrdinarySample(sample, resume.window(sample.jobId(), sample.starts()),
                        resume.binding().baseline(), null);
            };
        });
    }

    /**
     * Takes one sample per interval off what each pass publishes, into the history the store keeps for a
     * bounded time. Its own bean so the interval is bound once, here, and the driver only hands it what
     * was published.
     */
    @Bean
    RateSampler rateSampler(StorePort storePort, MetricsHistoryProperties history) {
        return new RateSampler(storePort.rateHistory(), history.getSampleInterval());
    }

    @Bean(destroyMethod = "close")
    ConvergenceDriver convergenceDriver(
            PipelineConverger pipelineConverger, StorePort storePort, ObservationPublisher observationPublisher,
            RateSampler rateSampler, MetricsExport metricsExport,
            ClusterMembershipGate membershipGate, PipelineActuationOwnership pipelineActuationOwnership,
            ClusterProperties cluster, NodeSessionLease nodeSession) {
        return new ConvergenceDriver(
                pipelineConverger, storePort.desired(), observationPublisher, rateSampler, metricsExport,
                // A stopped single member must still report its held engine failure while the original
                // node proof is live. New claims and execution generations retain the business gate.
                cluster.getProfile() == ClusterProperties.Profile.SINGLE
                        ? nodeSession::active : membershipGate::businessEligible, pipelineActuationOwnership);
    }
}
