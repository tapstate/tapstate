package io.tapstate.app;

import com.hazelcast.core.HazelcastException;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.jet.JetService;
import com.hazelcast.jet.Job;
import com.hazelcast.jet.core.metrics.JobMetrics;
import com.hazelcast.jet.core.metrics.Measurement;
import com.hazelcast.jet.core.metrics.MetricNames;
import com.hazelcast.jet.core.metrics.MetricTags;
import com.hazelcast.spi.exception.TargetNotMemberException;
import io.tapstate.control.core.ClusterError;
import io.tapstate.control.core.LivePipelineProcessor;
import io.tapstate.control.core.LivePipelineRun;
import io.tapstate.core.common.TapstateException;
import io.tapstate.runtime.engine.FrontierMetricNames;
import io.tapstate.runtime.engine.SinkWaitingMetricNames;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the topology read says about where work runs when the engine will not say.
 *
 * <p>The engine lists its jobs by asking every member and the one coordinating the cluster. When a member
 * dies, the coordinating role moves, and a listing caught in the move can go unanswered until the engine's
 * own call timeout -- a minute, during which whoever asked who is left waits too. These pin the read to a
 * bounded wait that ends in the refusal the rest of the read already gives while the cluster is changing,
 * and to leaving nothing parked behind it.
 */
class HazelcastLivePipelineRunsTest {

    private static final Duration BOUND = Duration.ofMillis(200);

    /**
     * What a processor carries is read from the job's own statistics, under the processor that reported it: the
     * rows queued into it, which the engine reports for every processor, and a sink writer's frontier readings,
     * which the writer leaves under a name of its own for each chain. A reading of the vertex as a whole, with no
     * processor on it, is not taken for one of its processors.
     */
    @Test
    void aProcessorsQueuedRowsAndItsWritersFrontierReadingsAreReadUnderIt() {
        JobMetrics collected = JobMetrics.of(Map.of(
                MetricNames.QUEUES_SIZE, List.of(
                        processorReading(MetricNames.QUEUES_SIZE, 5, "serve.s", "0", "member-a"),
                        processorReading(MetricNames.QUEUES_SIZE, 9, "serve.s", "1", "member-b")),
                FrontierMetricNames.gapNameOf("shop"), List.of(
                        processorReading(FrontierMetricNames.gapNameOf("shop"), 40, "serve.s", "1", "member-b")),
                FrontierMetricNames.stallNameOf("shop"), List.of(
                        processorReading(FrontierMetricNames.stallNameOf("shop"), 1200, "serve.s", "1", "member-b")),
                SinkWaitingMetricNames.queuedNameOf("shop.orders"), List.of(
                        processorReading(SinkWaitingMetricNames.queuedNameOf("shop.orders"), 30, "serve.s", "1",
                                "member-b")),
                SinkWaitingMetricNames.queuedNameOf("shop.customers"), List.of(
                        processorReading(SinkWaitingMetricNames.queuedNameOf("shop.customers"), 0, "serve.s", "1",
                                "member-b")),
                SinkWaitingMetricNames.inFlightNameOf("orders"), List.of(
                        Measurement.of(SinkWaitingMetricNames.inFlightNameOf("orders"), 512, 2_000L,
                                Map.of(MetricTags.VERTEX, "serve.s", MetricTags.PROCESSOR, "1", MetricTags.MEMBER, "member-b",
                                        MetricTags.PROCESSOR_TYPE, "SinkProcessor", MetricTags.EXECUTION, "exec-1"))),
                MetricNames.EMITTED_COUNT, List.of(Measurement.of(MetricNames.EMITTED_COUNT, 77, 1_000L,
                        Map.of(MetricTags.VERTEX, "serve.s", MetricTags.MEMBER, "member-a")))));

        LivePipelineRun run = HazelcastLivePipelineRuns.runOf("orders", collected);

        assertThat(run.vertices()).singleElement().satisfies(vertex -> assertThat(vertex.processors())
                .containsExactlyInAnyOrder(
                        new LivePipelineProcessor(0, "member-a", true, 5L, Map.of(), Map.of(), Map.of(), Map.of(),
                                Instant.ofEpochMilli(1_000)),
                        new LivePipelineProcessor(1, "member-b", true, 9L, Map.of("shop", 40L),
                                Map.of("shop", 1200L),
                                // A stream that had rows waiting and has none now reads zero, and is left out.
                                Map.of("shop.orders", 30L), Map.of("orders", 512L), Instant.ofEpochMilli(2_000))));
    }

    @Test
    void theRunUsesTheNewestMeasurementEvenWhenAnOlderOneFollowsIt() {
        JobMetrics collected = JobMetrics.of(Map.of(MetricNames.EMITTED_COUNT, List.of(
                Measurement.of(MetricNames.EMITTED_COUNT, 1, 1_000L, Map.of()),
                Measurement.of(MetricNames.EMITTED_COUNT, 2, 2_000L, Map.of()),
                Measurement.of(MetricNames.EMITTED_COUNT, 3, 1_500L, Map.of()))));

        LivePipelineRun run = HazelcastLivePipelineRuns.runOf("orders", collected);

        assertThat(run.measuredAt())
                .describedAs("the newest reading replaces the first, and a later older reading cannot replace it")
                .isEqualTo(Instant.ofEpochMilli(2_000L));
    }

    private static Measurement processorReading(String metric, long value, String vertex, String processor,
            String member) {
        return Measurement.of(metric, value, 1_000L, Map.of(MetricTags.VERTEX, vertex, MetricTags.PROCESSOR, processor,
                MetricTags.MEMBER, member, MetricTags.PROCESSOR_TYPE, "SinkProcessor", MetricTags.EXECUTION, "exec-1"));
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void aListingTheEngineDoesNotAnswerIsRefusedWithinTheBoundAndLeftNothingParked() throws Exception {
        CountDownLatch listingEnded = new CountDownLatch(1);
        AtomicBoolean listingWasInterrupted = new AtomicBoolean();
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(() -> {
            try {
                // Answered by nobody: the engine dropped the call and nothing will ever complete it.
                new CountDownLatch(1).await();
                return List.of();
            } catch (InterruptedException interrupted) {
                listingWasInterrupted.set(true);
                throw interrupted;
            } finally {
                listingEnded.countDown();
            }
        }), BOUND);

        long started = System.nanoTime();
        assertThatThrownBy(runs::runs)
                .describedAs("a listing nobody answers is the cluster changing under the read, and is said "
                        + "with the code that means ask again")
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(ClusterError.MEMBERSHIP_UNREADABLE));
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .describedAs("and it is said once the bound has passed, not once the engine gives up")
                .isLessThan(Duration.ofSeconds(10));

        assertThat(listingEnded.await(10, TimeUnit.SECONDS))
                .describedAs("the listing given up on stops rather than staying parked on its thread")
                .isTrue();
        assertThat(listingWasInterrupted)
                .describedAs("and it stops because it was told to, which the engine's own waits honour")
                .isTrue();
    }

    @Test
    void aListingThatIsAnsweredIsTheAnswer() {
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(List::of), BOUND);

        assertThat(runs.runs())
                .describedAs("an engine running nothing says so, and the bound changes nothing about that")
                .isEmpty();
    }

    @Test
    void anEngineThatIsNotActiveIsRefusedWithTheSameCodeItAlwaysWas() {
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(() -> {
            throw new HazelcastInstanceNotActiveException();
        }), BOUND);

        assertThatThrownBy(runs::runs)
                .describedAs("the refusal made on the listing's own thread reaches the caller as it was made")
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(ClusterError.MEMBERSHIP_UNREADABLE));
    }

    /**
     * A listing aimed at an address that stopped being a member is the cluster changing, not a fault.
     *
     * <p>Measured on a three-member cluster as a partition healed: the listing went to the member that had
     * been coordinating, which was no longer one, and the read answered an uncoded page.
     */
    @Test
    void aListingSentToAnAddressThatIsNoLongerAMemberIsRefusedWithTheSameCode() {
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(() -> {
            throw new TargetNotMemberException("Not Member! target: [127.0.0.1]:33301, partitionId: -1");
        }), BOUND);

        assertThatThrownBy(runs::runs)
                .describedAs("the engine marks this as worth asking again, and so does the answer")
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(ClusterError.MEMBERSHIP_UNREADABLE));
    }

    @Test
    void aMemberThatLeftMidListingIsRefusedWithTheSameCodeEvenWhenHandedOnWrapped() {
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(() -> {
            throw new HazelcastException("listing failed", new MemberLeftException("the member left"));
        }), BOUND);

        assertThatThrownBy(runs::runs)
                .describedAs("a departure the engine wrapped is still a departure")
                .isInstanceOfSatisfying(TapstateException.class, refused ->
                        assertThat(refused.code()).isEqualTo(ClusterError.MEMBERSHIP_UNREADABLE));
    }

    @Test
    void jobMetadataWithAnUnknownMasterIsRefusedWithTheMembershipCode() {
        IllegalStateException unknownMaster = new IllegalStateException(
                "Master address unknown: instance is not yet initialized or is shut down");
        Job job = proxy(Job.class, (instance, method, arguments) -> {
            if ("getName".equals(method.getName())) {
                throw unknownMaster;
            }
            throw new UnsupportedOperationException(method.getName());
        });
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(() -> List.of(job)));

        assertThatThrownBy(runs::runs)
                .describedAs("job metadata cannot be read while Jet has no master during a cluster transition")
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ClusterError.MEMBERSHIP_UNREADABLE);
                    assertThat(refused.getCause()).isSameAs(unknownMaster);
                });
    }

    @Test
    void wrappedJobMetadataWithAnUnknownMasterIsRefusedWithTheSameCode() {
        IllegalStateException unknownMaster = new IllegalStateException(
                "Master address unknown: instance is not yet initialized or is shut down");
        HazelcastException wrapped = new HazelcastException("job metadata read failed", unknownMaster);
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberReadingJobMetadata(wrapped));

        assertThatThrownBy(runs::runs)
                .isInstanceOfSatisfying(TapstateException.class, refused -> {
                    assertThat(refused.code()).isEqualTo(ClusterError.MEMBERSHIP_UNREADABLE);
                    assertThat(refused.getCause()).isSameAs(wrapped);
                });
    }

    @Test
    void otherJobMetadataFailuresRemainUnclassified() {
        String unknownMaster = "Master address unknown: instance is not yet initialized or is shut down";
        List<RuntimeException> defects = List.of(
                new IllegalStateException("a defect, not the cluster being busy"),
                new IllegalStateException(),
                new IllegalStateException(unknownMaster + "."),
                new IllegalArgumentException(unknownMaster),
                new IllegalStateException(unknownMaster) {});

        for (RuntimeException defect : defects) {
            HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberReadingJobMetadata(defect));

            assertThatThrownBy(runs::runs)
                    .describedAs("only Jet's exact unknown-master type and message identify a transition")
                    .isSameAs(defect);
        }
    }

    private static HazelcastInstance memberReadingJobMetadata(RuntimeException failure) {
        Job job = proxy(Job.class, (instance, method, arguments) -> {
            if ("getName".equals(method.getName())) {
                throw failure;
            }
            throw new UnsupportedOperationException(method.getName());
        });
        return memberListing(() -> List.of(job));
    }

    @Test
    void anyOtherFailureComesOutAsItWent() {
        IllegalStateException defect = new IllegalStateException("a defect, not the cluster being busy");
        HazelcastLivePipelineRuns runs = new HazelcastLivePipelineRuns(memberListing(() -> {
            throw defect;
        }), BOUND);

        assertThatThrownBy(runs::runs)
                .describedAs("a failure filed under a code that says the cluster is busy is one nobody looks for")
                .isSameAs(defect);
    }

    /** A member whose engine answers a listing of its jobs by calling {@code listing}, and nothing else. */
    private static HazelcastInstance memberListing(Callable<List<?>> listing) {
        JetService jet = proxy(JetService.class, (instance, method, arguments) -> {
            if ("getJobs".equals(method.getName()) && (arguments == null || arguments.length == 0)) {
                return listing.call();
            }
            throw new UnsupportedOperationException(method.getName());
        });
        return proxy(HazelcastInstance.class, (instance, method, arguments) -> {
            if ("getJet".equals(method.getName())) {
                return jet;
            }
            throw new UnsupportedOperationException(method.getName());
        });
    }

    /**
     * Answers {@link Object}'s own methods rather than throwing on them, so a proxy that ends up in a log
     * line or a collection fails nothing for the wrong reason.
     */
    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(
                type.getClassLoader(), new Class<?>[] {type}, (instance, method, arguments) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "hashCode" -> System.identityHashCode(instance);
                            case "equals" -> instance == arguments[0];
                            default -> type.getSimpleName() + "@"
                                    + Integer.toHexString(System.identityHashCode(instance));
                        };
                    }
                    return handler.invoke(instance, method, arguments);
                }));
    }
}
