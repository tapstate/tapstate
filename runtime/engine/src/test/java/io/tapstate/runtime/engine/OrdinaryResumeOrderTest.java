package io.tapstate.runtime.engine;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.jet.core.AbstractProcessor;
import com.hazelcast.jet.core.DAG;
import com.hazelcast.jet.core.JobStatus;
import com.hazelcast.jet.core.ProcessorMetaSupplier;
import com.hazelcast.jet.core.ProcessorSupplier;
import io.tapstate.runtime.engine.nest.NestSettings;
import io.tapstate.spi.store.ResumeMetrics;
import io.tapstate.spi.store.WorkloadClaimFence;
import io.tapstate.spi.store.WorkloadClaimKey;
import io.tapstate.spi.store.WorkloadClaimType;
import io.tapstate.spi.store.WorkloadOwner;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OrdinaryResumeOrderTest {
    private static final String PIPELINE = "orders";
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final ResumeMetrics.Producer OUT = ResumeMetrics.Producer.OUT;
    private static final WorkloadClaimFence CLAIM = new WorkloadClaimFence(
            new WorkloadClaimKey("cluster", WorkloadClaimType.PIPELINE_ACTUATION, PIPELINE),
            new WorkloadOwner("node", "boot"), 1, 1, 1);

    @Test
    void aNonCoordinatorCarriesOnlyTheDirectSuccessorOfTheSuspendedExecution() throws InterruptedException {
        String cluster = "ordinary-resume-" + UUID.randomUUID();
        var coordinator = Hazelcast.newHazelcastInstance(config(cluster, null));
        try {
            var engineMember = Hazelcast.newHazelcastInstance(config(cluster,
                    "127.0.0.1:" + coordinator.getCluster().getLocalMember().getAddress().getPort()));
            try {
                assertThat(engineMember.getCluster().getMembers()).hasSize(2);
                var engine = new Engine(engineMember);
                var dag = new DAG();
                var idle = ProcessorMetaSupplier.forceTotalParallelismOne(ProcessorSupplier.of(Idle::new));
                dag.newVertex("sink", WriterRunStart.of(idle, SinkAckFactory.NONE, Map.of()));
                var run = engine.submitRun(PIPELINE, dag, Map.of(), NestSettings.defaults(),
                        new OperatorRunManifest(PIPELINE, "identity", List.of()));
                var job = engineMember.getJet().getJob(run.jobId());
                long initial = awaitMetrics(run, 0);
                assertThat(engine.hasOrdinaryResume(PIPELINE)).isFalse();
                assertThat(run.prepareMetricResume(binding(2, run.jobId()))).isNull();
                run.rememberMetricPause(2, initial, Map.of(OUT, 100L));
                assertThat(run.prepareMetricResume(binding(2, run.jobId()))).isNull();
                run.suspend();
                await("the original Job to be suspended", () -> run.status() == JobStatus.SUSPENDED);
                assertThat(run.prepareMetricResume(binding(4, run.jobId()))).isNull();
                var first = run.prepareMetricResume(binding(2, run.jobId()));
                assertThat(first).isNotNull();
                run.activateMetricResume(first);
                assertThat(engine.hasOrdinaryResume(PIPELINE)).isTrue();
                assertThat(run.metricResume()).isSameAs(first);
                assertThat(first.isPausedExecution(initial)).isTrue();
                assertThat(run.matchMetricResume(first, initial)).isEqualTo(Engine.MetricResumeMatch.RAW);

                run.resume();
                long direct = awaitMetrics(run, initial);
                assertThat(JetLiveExecution.orderedExecution(coordinator, run.jobId()).current()).isEqualTo(direct);
                assertThat(run.matchMetricResume(first, direct)).isEqualTo(Engine.MetricResumeMatch.CARRY);
                assertThat(run.matchMetricResume(first, direct)).isEqualTo(Engine.MetricResumeMatch.CARRY);
                var current = Map.of(OUT, 200L);
                var expected = new ResumeMetrics.Window(3, run.jobId(), Map.of(OUT, new ResumeMetrics.Slot(200, true)));
                assertThat(run.metricPauseProjection(direct, current))
                        .isEqualTo(new ResumeMetrics.PauseProjection(first.binding().baseline(), expected));

                run.rememberMetricPause(4, direct, current);
                run.suspend();
                await("the original Job to be suspended", () -> run.status() == JobStatus.SUSPENDED);
                var second = run.prepareMetricResume(binding(4, run.jobId()));
                assertThat(second).isNotNull();
                run.activateMetricResume(second);
                run.resume();
                long next = awaitMetrics(run, direct);
                job.restart();
                long independent = awaitMetrics(run, next);
                assertThat(run.matchMetricResume(second, independent)).isEqualTo(Engine.MetricResumeMatch.RAW);
                assertThat(run.matchMetricResume(first, independent)).isEqualTo(Engine.MetricResumeMatch.RAW);
                assertThat(run.metricPauseProjection(independent, current)).isNull();

                run.cancel();
                await("the finished Job to release its continuation", () -> !engine.hasOrdinaryResume(PIPELINE));
            } finally {
                engineMember.shutdown();
            }
        } finally {
            coordinator.shutdown();
        }
    }

    private static long awaitMetrics(Engine.Run run, long previous) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            long execution = run.metrics().map(Engine.RunMetrics::executionId).orElse(0L);
            if (run.status() == JobStatus.RUNNING && execution != 0 && execution != previous) return execution;
            Thread.sleep(25);
        }
        throw new AssertionError("No new physical execution reported a metrics sample");
    }

    private static void await(String outcome, BooleanSupplier ready) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() >= deadline) throw new AssertionError("Timed out waiting for " + outcome);
            Thread.sleep(25);
        }
    }

    private static ResumeMetrics.Binding binding(long pause, long job) {
        return new ResumeMetrics.Binding(new ResumeMetrics.Baseline(pause, pause - 1, CLAIM, job, List.of(), false),
                pause + 1, CLAIM);
    }

    private static Config config(String cluster, String coordinatorAddress) {
        var config = new Config().setClusterName(cluster);
        config.getJetConfig().setEnabled(true).setCooperativeThreadCount(2);
        config.getMetricsConfig().setCollectionFrequencySeconds(1);
        config.setProperty("hazelcast.logging.type", "none");
        config.setProperty("hazelcast.phone.home.enabled", "false");
        var network = config.getNetworkConfig().setPort(0).setPortAutoIncrement(false);
        network.getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        var join = network.getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        var tcp = join.getTcpIpConfig().setEnabled(true);
        if (coordinatorAddress != null) tcp.addMember(coordinatorAddress);
        return config;
    }

    private static final class Idle extends AbstractProcessor {
        @Override public boolean complete() { return false; }
    }
}
