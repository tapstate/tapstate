package io.tapstate.runtime.engine;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.jet.JetService;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.config.JobConfig;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricTags;
import io.tapstate.core.lifecycle.CdcDeliveryTotals;
import io.tapstate.core.lifecycle.HistogramBounds;
import io.tapstate.core.lifecycle.PipelineNodeMetrics;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EngineRunHandleTest {
    @Test void checkpointGaugesShareOneCollectionAndRefreshAcrossPublications() {
        var job = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var engine = new Fixture(job).engine;
        job.metrics = () -> {
            long value = job.metricReads.get();
            var fields = new java.util.HashMap<String, List<Measurement>>();
            for (var name : List.of("frontierGap.c", "frontierStalledMillis.c", "nestDeadLettered.n",
                    "joinRecompute.done.n/r1", "joinRecompute.done.n/r2", "joinRecompute.expected.n/r1",
                    "aggregateGroups.s")) {
                fields.put(name, List.of(Measurement.of(name, value, 0, Map.of())));
            }
            return JobMetrics.of(fields);
        };
        for (int round = 1; round <= 2; round++) {
            long value = round;
            var readings = engine.checkpointJobReadings("p");
            assertThat(job.metricReads.get()).isEqualTo(round);
            assertThat(readings.gaps()).containsEntry("c", value);
            assertThat(readings.stalls()).containsEntry("c", value);
            assertThat(readings.discarded()).containsEntry("n", value);
            assertThat(readings.rebuildDone()).containsEntry("n", value * 2);
            assertThat(readings.rebuildExpected()).containsEntry("n", value);
            assertThat(readings.aggregates()).containsEntry("aggregateGroups.s", value);
        }
        job.status.set(JobStatus.COMPLETED);
        assertThat(engine.checkpointJobReadings("p").gaps()).isEmpty();
        assertThat(job.metricReads.get()).isEqualTo(2);
    }

    @Test void terminalMetricRetentionIsExplicitAndRequiresAnObservedGraph() {
        var submitted = new FakeJob(3, "run-a", JobStatus.RUNNING);
        var fixture = new Fixture(null);
        fixture.onSubmit = () -> {
            var config = fixture.submitted.get();
            submitted.config.setArgument(Engine.RUN_IDENTITY_ARGUMENT, config.getArgument(Engine.RUN_IDENTITY_ARGUMENT));
            submitted.config.setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, config.getArgument(Engine.OPERATOR_MANIFEST_ARGUMENT));
            submitted.config.setArgument(Engine.NODE_METRICS_DEFINITION, config.getArgument(Engine.NODE_METRICS_DEFINITION));
            return submitted.job;
        };
        var manifest = new OperatorRunManifest("p", "run-a", List.of());
        var definition = new io.tapstate.core.lifecycle.PipelineNodeMetrics.Definition("revision",
                List.of(new io.tapstate.core.lifecycle.PipelineNodeMetrics.Node("map", io.tapstate.core.lifecycle.PipelineNodeMetrics.NodeKind.TRANSFORM),
                        new io.tapstate.core.lifecycle.PipelineNodeMetrics.Node("sink", io.tapstate.core.lifecycle.PipelineNodeMetrics.NodeKind.SINK)),
                List.of(new io.tapstate.core.lifecycle.PipelineNodeMetrics.Edge("map", "sink")), 1, Map.of());

        fixture.engine.submitRun("p", new DAG(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(),
                manifest, definition, true);

        assertThat(fixture.submitted.get().isStoreMetricsAfterJobCompletion()).isTrue();
    }

    @Test void submissionRefusesWhenExistingJobMetadataVanishes() {
        var first = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var fixture = new Fixture(first);
        first.onConfig = () -> { throw new com.hazelcast.jet.core.JobNotFoundException(1); };
        assertThatThrownBy(() -> fixture.engine.submitRun("p", new DAG(), Map.of(),
                io.tapstate.runtime.engine.nest.NestSettings.defaults(), "run-a"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThat(fixture.submits.get()).isZero();
    }

    @Test void submissionRefusesWhenSubmittedJobMetadataVanishes() {
        var submitted = new FakeJob(2, "run-a", JobStatus.RUNNING);
        var fixture = new Fixture(null);
        submitted.onConfig = () -> { throw new com.hazelcast.jet.core.JobNotFoundException(2); };
        fixture.onSubmit = () -> submitted.job;
        assertThatThrownBy(() -> fixture.engine.submitRun("p", new DAG(), Map.of(),
                io.tapstate.runtime.engine.nest.NestSettings.defaults(), "run-a"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThat(fixture.submits.get()).isOne();
        assertThat(submitted.cancels.get()).isZero();
    }
    @Test void aJobThatVanishesAfterNameLookupIsAbsentWithoutAdoptingItsReplacement() {
        var first = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var second = new FakeJob(2, "run-b", JobStatus.RUNNING);
        var fixture = new Fixture(first);
        first.onConfig = () -> { throw new com.hazelcast.jet.core.JobNotFoundException(1); };
        fixture.onJobLookup = () -> fixture.named.set(second);
        assertThat(fixture.engine.captureRun("p")).isEmpty();
        fixture.named.set(first);
        assertThat(fixture.engine.findRun("p", "run-a")).isEmpty();
        assertThat(second.configReads.get()).isZero();
        assertThat(first.cancels.get()).isZero(); assertThat(second.cancels.get()).isZero();
    }

    @Test void configurationFailuresOtherThanAJobVanishingRemainVisible() {
        var job = new FakeJob(1, "run-a", JobStatus.RUNNING); var fixture = new Fixture(job);
        var failure = new IllegalStateException("job metadata invariant failed");
        job.onConfig = () -> { throw failure; };
        assertThatThrownBy(() -> fixture.engine.captureRun("p")).isSameAs(failure);
        assertThatThrownBy(() -> fixture.engine.findRun("p", "run-a")).isSameAs(failure);
    }

    @Test void aVanishedCancellationProofCannotRetireAnotherJobsFailureSlot() {
        var first = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var fixture = new Fixture(first);
        var registry = JobFailureRegistry.of(fixture.member);
        registry.attach("p", 1, "run-a");
        var failure = new IllegalArgumentException("original failure");
        registry.existing("p", 1, "run-a").record(failure);
        var replacement = new FakeJob(2, "run-b", JobStatus.RUNNING);
        replacement.onConfig = () -> { throw new com.hazelcast.jet.core.JobNotFoundException(2); };
        fixture.named.set(replacement);
        assertThatCode(() -> registry.retireRun("p", 2, "run-b")).doesNotThrowAnyException();
        assertThat(registry.retainedRunFailure("p", "run-a").orElseThrow().cause()).isSameAs(failure);
        assertThat(registry.retainedRunFailure("p", "run-b")).isEmpty();
    }
    @Test void retainedFailureReadsNeedAnActuallyAttachedExactUnretiredJob() {
        var first = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var fixture = new Fixture(first);
        var registry = JobFailureRegistry.of(fixture.member);
        assertThat(registry.retainedRunFailure("p", "run-a")).isEmpty();
        registry.attach("p", 1, "run-a");
        fixture.onJobLookup = () -> { throw new AssertionError("the stopped member cannot be queried"); };
        assertThat(registry.retainedRunFailure("p", "run-a")).isPresent();
        assertThat(registry.retainedRunFailure("p", "run-b")).isEmpty();
        var cause = new IllegalArgumentException("original failure");
        registry.existing("p", 1, "run-a").record(cause);
        assertThat(registry.retainedRunFailure("p", "run-a").orElseThrow().cause()).isSameAs(cause);
        fixture.named.set(new FakeJob(2, "run-b", JobStatus.RUNNING));
        fixture.onJobLookup = () -> {};
        registry.attach("p", 2, "run-b");
        assertThat(registry.retainedRunFailure("p", "run-a")).isEmpty();
        registry.retireRun("p", 2, "run-b");
        assertThat(registry.retainedRunFailure("p", "run-b")).isEmpty();
        assertThat(registry.retainedRunFailure("unknown", "run-b")).isEmpty();
    }

    @Test void aCapturedHandleNeverControlsOrWaitsForTheReplacementUnderTheSameName() {
        var first = new FakeJob(1, "run-a", JobStatus.RUNNING); var second = new FakeJob(2, "run-b", JobStatus.RUNNING);
        var fixture = new Fixture(first);
        var run = fixture.engine.findRun("p", "run-a").orElseThrow();
        fixture.named.set(second);
        run.suspend(); run.resume(); run.cancel();
        assertThat(run.awaitTerminal(Duration.ZERO)).isTrue();
        assertThat(run.jobId()).isEqualTo(1);
        assertThat(first.suspends.get()).isOne(); assertThat(first.resumes.get()).isOne(); assertThat(first.cancels.get()).isOne();
        assertThat(second.suspends.get()).isZero(); assertThat(second.resumes.get()).isZero(); assertThat(second.cancels.get()).isZero();
        assertThat(second.futures.get()).isZero(); assertThat(second.status.get()).isEqualTo(JobStatus.RUNNING);
    }

    @Test void capturingOriginalPlacementsDoesNotControlTheJobThatLaterReusesItsName() {
        var first = new FakeJob(1, "run-a", JobStatus.RUNNING); var second = new FakeJob(2, "run-b", JobStatus.RUNNING);
        var manifest = new OperatorRunManifest("p", "run-a", java.util.List.of());
        first.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, manifest);
        var fixture = new Fixture(first);
        fixture.onJobLookup = () -> fixture.named.set(second);
        var captured = fixture.engine.captureRun("p").orElseThrow();
        assertThat(captured.operatorManifest()).isEqualTo(manifest);
        captured.cancel(); assertThat(captured.awaitTerminal(Duration.ZERO)).isTrue();
        assertThat(first.cancels.get()).isOne(); assertThat(second.cancels.get()).isZero();
        assertThat(second.futures.get()).isZero();
    }

    @Test void aRetainedJobIdRequiresTheOriginalNameAndExecutionIdentity() {
        var original = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var manifest = new OperatorRunManifest("p", "run-a", List.of());
        original.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, manifest);
        var fixture = new Fixture(original);

        assertThat(fixture.engine.captureRun("p", 1L, "run-a"))
                .hasValueSatisfying(run -> assertThat(run.operatorManifest()).isEqualTo(manifest));
        assertThat(fixture.engine.captureRun("p", 2L, "run-a")).isEmpty();
        assertThatThrownBy(() -> fixture.engine.captureRun("other", 1L, "run-a"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThatThrownBy(() -> fixture.engine.captureRun("p", 1L, "run-b"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThat(original.cancels.get()).isZero();

        original.onConfig = () -> { throw new com.hazelcast.jet.core.JobNotFoundException(1); };
        assertThat(fixture.engine.captureRun("p", 1L, "run-a")).isEmpty();
        fixture.named.set(null);
        assertThat(fixture.engine.captureRun("p", 1L, "run-a")).isEmpty();
    }

    @Test void cumulativeReadingsComeFromOneSampleOfTheCapturedJob() {
        var original = new FakeJob(1, "run-a", JobStatus.RUNNING);
        var manifest = new OperatorRunManifest("p", "run-a", List.of());
        original.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, manifest);
        var fixture = new Fixture(original);
        var run = fixture.engine.captureRun("p").orElseThrow();
        fixture.named.set(new FakeJob(2, "run-b", JobStatus.RUNNING));
        var values = new HashMap<String, List<Measurement>>();
        java.util.function.BiConsumer<String, Long> add = (name, value) ->
                values.put(name, List.of(Measurement.of(name, value, 0L, Map.of())));
        add.accept("outCountingSince", 1000L);
        add.accept(JetDeliveryGauge.CDC_COUNT, 0L);
        add.accept(JetDeliveryGauge.CDC_TOTAL_MILLIS, 0L);
        add.accept("recordsOut.insert.orders", 7L);
        add.accept("outDeliveryCount.orders", 1L);
        add.accept("outDeliverySumMillis.orders", 0L);
        for (int i = 0; i < HistogramBounds.RECORD_DELIVERY_DURATION.buckets(); i++)
            add.accept("outDeliveryBucket." + i + ".orders", i == 0 ? 1L : 0L);
        original.metrics = () -> JobMetrics.of(values);
        var sample = run.metrics().orElseThrow();
        assertThat(original.metricReads.get()).isOne();
        assertThat(sample.jobId()).isEqualTo(1L);
        assertThat(sample.manifest()).isEqualTo(manifest);
        assertThat(sample.delivered().countingSince()).isEqualTo(java.time.Instant.ofEpochMilli(1000));
        assertThat(sample.delivered().cdcDelivery()).isEqualTo(CdcDeliveryTotals.ZERO);
        assertThat(sample.delivered().rowsByTableAndOp()).containsEntry("orders", Map.of("insert", 7L));
        assertThat(sample.delivered().deliveryDurationByTable().get("orders").bucketCounts().getFirst()).isOne();
    }

    @Test void nodeHistoryWaitsForEveryParticipantToReportItsExecutionStart() {
        var job = new FakeJob(1, "run-a", JobStatus.RUNNING);
        job.config.setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, new OperatorRunManifest("p", "run-a", List.of()));
        job.config.setArgument(Engine.NODE_METRICS_DEFINITION, new PipelineNodeMetrics.Definition(
                "definition", List.of(new PipelineNodeMetrics.Node("map", PipelineNodeMetrics.NodeKind.TRANSFORM)),
                List.of(), 2, Map.of()));
        job.config.setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, new OperatorRunManifest("p", "run-a", List.of()));
        var run = new Fixture(job).engine.captureRun("p").orElseThrow();
        var metrics = new HashMap<String, List<Measurement>>();
        job.metrics = () -> JobMetrics.of(metrics);
        var start = com.hazelcast.jet.core.metrics.MetricNames.EXECUTION_START_TIME;
        var execution = com.hazelcast.jet.Util.idToString(10L);
        var first = Map.of(MetricTags.EXECUTION, execution, MetricTags.ADDRESS, "member-a");
        var second = Map.of(MetricTags.EXECUTION, execution, MetricTags.ADDRESS, "member-b");
        metrics.put(start, List.of(Measurement.of(start, 1000L, 0L, first), Measurement.of(start, -1L, 0L, second)));
        assertThat(run.nodeMetrics()).isEmpty();

        metrics.put(start, List.of(Measurement.of(start, 1000L, 0L, first), Measurement.of(start, 1200L, 0L, second)));
        assertThat(run.nodeMetrics().orElseThrow().graph().startedAt()).isEqualTo(java.time.Instant.ofEpochMilli(1000L));
    }

    @Test void aMixedExecutionScrapeCannotIdentifyAnOrdinaryResumeSample() {
        var named = new FakeJob(1, "run-a", JobStatus.RUNNING);
        named.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT,
                new OperatorRunManifest("p", "run-a", List.of()));
        var run = new Fixture(named).engine.captureRun("p").orElseThrow();
        var metrics = new HashMap<String, List<Measurement>>();
        named.metrics = () -> JobMetrics.of(metrics);
        String execution = com.hazelcast.jet.core.metrics.MetricTags.EXECUTION;
        String start = com.hazelcast.jet.core.metrics.MetricNames.EXECUTION_START_TIME;
        metrics.put(start, List.of(Measurement.of(start, 1000L, 0L, Map.of())));
        assertThat(run.metrics().orElseThrow().executionId()).isZero();

        var first = Map.of(execution, com.hazelcast.jet.Util.idToString(10));
        metrics.put(start, List.of(Measurement.of(start, 1000L, 0L, first)));
        assertThat(run.metrics().orElseThrow().executionId()).isEqualTo(10L);

        String delivered = "recordsOut.insert.orders";
        var differentExecution = Map.of(execution, com.hazelcast.jet.Util.idToString(11));
        metrics.put(delivered, List.of(Measurement.of(delivered, 1L, 0L, differentExecution)));
        assertThat(run.metrics().orElseThrow().executionId()).isZero();
    }

    @Test void capturedPlacementsCannotBeReplacedThroughTheSameMutableJobConfiguration() {
        var job = new FakeJob(1, "run-a", JobStatus.RUNNING); var fixture = new Fixture(job);
        var original = new OperatorRunManifest("p", "run-a", java.util.List.of());
        job.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, original);
        var captured = fixture.engine.captureRun("p").orElseThrow();
        var place = new io.tapstate.spi.store.OperatorPlacement(
                new io.tapstate.spi.store.PipelineIntentScope("cluster", 1, "cache", "p", 1), "cache",
                io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_FACTS, "join", "root", "facts");
        job.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, new OperatorRunManifest("p", "run-a",
                java.util.List.of(new OperatorMapBinding(place, "run-a", "1".repeat(64)))));
        assertThatThrownBy(captured::operatorManifest).isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThat(job.cancels.get()).isZero();
    }

    @Test void capturingAnUnmarkedOrMismatchedJobRefusesBeforeAnyJobOperation() {
        var job = new FakeJob(1, "run-a", JobStatus.RUNNING); var fixture = new Fixture(job);
        assertThatThrownBy(() -> fixture.engine.captureRun("p")).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        job.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, new OperatorRunManifest("p", "other", java.util.List.of()));
        assertThatThrownBy(() -> fixture.engine.captureRun("p")).isInstanceOf(io.tapstate.core.common.TapstateException.class);
        assertThat(job.cancels.get()).isZero(); assertThat(job.futures.get()).isZero();
    }

    @Test void aLateLookupDoesNotAdoptAnotherRunOrAnUnmarkedJob() {
        for (String identity : new String[]{"run-b", null}) {
            var replacement = new FakeJob(2, identity, JobStatus.RUNNING); var fixture = new Fixture(replacement);
            assertThat(fixture.engine.findRun("p", "run-a")).isEmpty();
            assertThat(replacement.cancels.get()).isZero();
        }
    }

    @Test void submissionRefusesAnActiveForeignRunWithoutSubmittingOrControllingIt() {
        var replacement = new FakeJob(2, "run-b", JobStatus.RUNNING); var fixture = new Fixture(replacement);
        assertThatThrownBy(() -> fixture.engine.submitRun("p", new DAG(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), "run-a"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThat(fixture.submits.get()).isZero(); assertThat(replacement.cancels.get()).isZero();
    }

    @Test void aRaceReturningAnotherActiveJobCannotBeReportedAsTheRequestedSubmission() {
        var replacement = new FakeJob(2, "run-b", JobStatus.RUNNING); var fixture = new Fixture(null);
        fixture.onSubmit = () -> { fixture.named.set(replacement); return replacement.job; };
        assertThatThrownBy(() -> fixture.engine.submitRun("p", new DAG(), Map.of(), io.tapstate.runtime.engine.nest.NestSettings.defaults(), "run-a"))
                .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                        failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
        assertThat(fixture.submits.get()).isOne(); assertThat(replacement.cancels.get()).isZero();
        assertThat((Object) fixture.submitted.get().getArgument(Engine.RUN_IDENTITY_ARGUMENT)).isEqualTo("run-a");
    }

    @Test void aSubmissionRaceWithTheSameIdentityStillRefusesMissingOrDifferentOriginalPlacements() {
        var place = new io.tapstate.spi.store.OperatorPlacement(new io.tapstate.spi.store.PipelineIntentScope("cluster",1,"cache","p",1),
                "cache",io.tapstate.spi.store.OperatorPlacement.Resource.JOIN_FACTS,"join","root","facts");
        var original = new OperatorRunManifest("p","run-a",java.util.List.of(new OperatorMapBinding(place,"run-a","1".repeat(64))));
        for (boolean missing : new boolean[]{true,false}) {
            var replacement = new FakeJob(2,"run-a",JobStatus.RUNNING); var fixture = new Fixture(null);
            if (!missing) replacement.job.getConfig().setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT,new OperatorRunManifest("p","run-a",java.util.List.of()));
            fixture.onSubmit = () -> { fixture.named.set(replacement); return replacement.job; };
            assertThatThrownBy(() -> fixture.engine.submitRun("p",new DAG(),Map.of(),io.tapstate.runtime.engine.nest.NestSettings.defaults(),original))
                    .isInstanceOfSatisfying(io.tapstate.core.common.TapstateException.class,
                            failure -> assertThat(failure.code()).isEqualTo(EngineError.EXECUTION_NOT_AUTHORIZED));
            assertThat(fixture.submits.get()).isOne(); assertThat(replacement.cancels.get()).isZero();
            assertThat((Object)fixture.submitted.get().getArgument(Engine.OPERATOR_MANIFEST_ARGUMENT)).isEqualTo(original);
        }
    }

    @Test void waitingForAnEndingJobUsesTheObjectReadBeforeItsNameWasReused() {
        var first = new FakeJob(1, "run-a", JobStatus.COMPLETING); var second = new FakeJob(2, "run-b", JobStatus.RUNNING);
        var fixture = new Fixture(first); first.future.complete(null); second.future.complete(null);
        first.onStatus = () -> fixture.named.set(second);
        fixture.engine.submit("p", new DAG());
        assertThat(first.futures.get()).isOne(); assertThat(second.futures.get()).isZero();
    }

    @Test void monitorRejectsAnUnboundJobOrAnUnavailableLiveExecutionBeforeCollectingMetrics() {
        var job = new FakeJob(1, "run-a", JobStatus.RUNNING);
        job.config.setArgument(Engine.OPERATOR_MANIFEST_ARGUMENT, new OperatorRunManifest("p", "run-a", List.of()));
        var run = new Fixture(job).engine.captureRun("p").orElseThrow();
        assertThat(run.movement(null)).isEmpty();
        assertThat(run.movement("current")).isEmpty();
        job.config.setArgument("tapstate.monitor-definition", "current");
        assertThat(run.movement("other")).isEmpty();
        job.status.set(JobStatus.SUSPENDED);
        assertThat(run.movement("current")).isEmpty();
        job.status.set(JobStatus.RUNNING);
        assertThat(run.movement("current")).isEmpty();
        assertThat(job.metricReads).hasValue(0);
    }

    static final class Fixture {
        final AtomicReference<FakeJob> named = new AtomicReference<>(); final AtomicInteger submits = new AtomicInteger();
        final AtomicReference<JobConfig> submitted = new AtomicReference<>(); java.util.function.Supplier<Job> onSubmit;
        final Engine engine;
        final HazelcastInstance member;
        Runnable onJobLookup = () -> {};
        Fixture(FakeJob initial) {
            named.set(initial);
            JetService jet = proxy(JetService.class, (method, args) -> switch (method) {
                case "getJob" -> {
                    var captured = named.get();
                    onJobLookup.run();
                    if (captured == null || args[0] instanceof Long id && captured.job.getId() != id) yield null;
                    yield captured.job;
                }
                case "newJobIfAbsent" -> { submits.incrementAndGet(); submitted.set((JobConfig) args[1]); yield onSubmit == null ? named.get().job : onSubmit.get(); }
                default -> throw new AssertionError("unexpected Jet operation: " + method);
            });
            var context = new ConcurrentHashMap<String, Object>(); var config = new Config();
            member = proxy(HazelcastInstance.class, (method, args) -> switch (method) {
                case "getJet" -> jet;
                case "getConfig" -> config;
                case "getCluster" -> null;
                case "getDistributedObjects" -> java.util.List.of();
                case "getUserContext" -> context;
                default -> throw new AssertionError("unexpected member operation: " + method);
            });
            engine = new Engine(member);
        }
    }
    static final class FakeJob {
        final AtomicReference<JobStatus> status; final CompletableFuture<Void> future = new CompletableFuture<>();
        final AtomicInteger suspends = new AtomicInteger(), resumes = new AtomicInteger(), cancels = new AtomicInteger(), futures = new AtomicInteger();
        final Job job; Runnable onStatus = () -> {}; Runnable onConfig = () -> {};
        java.util.function.Supplier<JobMetrics> metrics;
        final AtomicInteger metricReads = new AtomicInteger();
        final AtomicInteger configReads = new AtomicInteger();
        final JobConfig config;
        FakeJob(long id, String identity, JobStatus initial) {
            status = new AtomicReference<>(initial); config = new JobConfig().setName("p");
            if (identity != null) config.setArgument(Engine.RUN_IDENTITY_ARGUMENT, identity);
            job = proxy(Job.class, (method, args) -> switch (method) {
                case "getId" -> id;
                case "getMetrics" -> { metricReads.incrementAndGet(); yield metrics.get(); }
                case "getConfig" -> { configReads.incrementAndGet(); onConfig.run(); yield config; }
                case "getDistributedObjects" -> java.util.List.of();
                case "getName" -> "p";
                case "getStatus" -> { onStatus.run(); yield status.get(); }
                case "getFuture" -> { futures.incrementAndGet(); yield future; }
                case "suspend" -> { suspends.incrementAndGet(); status.set(JobStatus.SUSPENDED); yield null; }
                case "resume" -> { resumes.incrementAndGet(); status.set(JobStatus.RUNNING); yield null; }
                case "cancel" -> { cancels.incrementAndGet(); status.set(JobStatus.FAILED); future.completeExceptionally(new java.util.concurrent.CancellationException()); yield null; }
                default -> throw new AssertionError("unexpected job operation: " + method);
            });
        }
    }
    @SuppressWarnings("unchecked") private static <T> T proxy(Class<T> type, Call calls) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
            if (method.getName().equals("toString")) return type.getSimpleName();
            return calls.call(method.getName(), args);
        });
    }
    @FunctionalInterface private interface Call { Object call(String method, Object[] args); }
}
