package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.e2e.RealDummyPipelineIT.FixedMetrics;
import io.tapstate.e2e.dummywitness.ObservedDummyConnector;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FixedDummyInputReleaseTest {
    @TempDir Path directory;

    @Test
    void acceptsAReleaseThatPrecedesTheWait() throws Exception {
        Path release = Files.createFile(directory.resolve("release"));
        ObservedDummyConnector.awaitFixedInputRelease(release, ObservedDummyConnector.FIXED_INPUT_TIMEOUT);
    }

    @Test
    void wakesWhenTheReleaseFileIsCreated() throws Exception {
        Path release = directory.resolve("release");
        var registered = new CountDownLatch(1);
        var result = new FutureTask<Void>(() -> {
            ObservedDummyConnector.awaitFixedInputRelease(release, ObservedDummyConnector.FIXED_INPUT_TIMEOUT, registered::countDown);
            return null;
        });
        Thread waiter = Thread.ofPlatform().daemon().start(result);
        try {
            assertThat(registered.await(15, TimeUnit.SECONDS)).as("release watcher registered").isTrue();
            Files.createFile(release);
            result.get(5, TimeUnit.SECONDS);
        } finally {
            waiter.interrupt();
        }
    }

    @Test
    void failsWithinABoundWhenTheConsumerNeverReleases() {
        Path release = directory.resolve("release");
        assertThatThrownBy(() -> ObservedDummyConnector.awaitFixedInputRelease(release, Duration.ofMillis(100)))
                .isInstanceOf(AssertionError.class).hasMessageContaining("was not released within PT0.1S");
    }

    @Test
    void cancelsTheCallbackAndPreservesInterruptionBeforeRelease() throws Exception {
        Path release = directory.resolve("release");
        var registered = new CountDownLatch(1);
        var result = new FutureTask<>(() -> {
            try {
                ObservedDummyConnector.awaitFixedInputRelease(release, ObservedDummyConnector.FIXED_INPUT_TIMEOUT, registered::countDown);
                return false;
            } catch (CancellationException stopped) {
                return stopped.getCause() instanceof InterruptedException && Thread.currentThread().isInterrupted();
            }
        });
        Thread waiter = Thread.ofPlatform().daemon().start(result);
        try {
            assertThat(registered.await(15, TimeUnit.SECONDS)).as("release watcher registered").isTrue();
            waiter.interrupt();
            assertThat(result.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(release).doesNotExist();
        } finally {
            waiter.interrupt();
        }
    }

    @Test
    void onlyTheCurrentExecutionAndMembershipCanReleaseTheInput() {
        var member = new Document("commandFence", new Document("executionGeneration", 7L))
                .append("stateGeneration", 3L).append("revision", 9L);
        var floor = new Document("table", "dummy_orders").append("sequence", -1L);
        var cursor = new Document("stateGeneration", 3L).append("membershipRevision", 9L)
                .append("ringDoneThrough", List.of(floor));
        assertThat(RealDummyPipelineIT.fixedInputArrival(member, cursor, 8L)).isEmpty();
        assertThat(RealDummyPipelineIT.fixedInputArrival(member,
                new Document(cursor).append("membershipRevision", 8L), 7L)).isEmpty();
        assertThat(RealDummyPipelineIT.fixedInputArrival(member,
                new Document(cursor).append("stateGeneration", 2L), 7L)).isEmpty();
        assertThat(RealDummyPipelineIT.fixedInputArrival(member,
                new Document(cursor).append("ringDoneThrough", List.of()), 7L)).isEmpty();
        assertThat(RealDummyPipelineIT.fixedInputArrival(member, cursor, 7L)).contains(floor);
    }

    @Test
    void incompleteMembershipAndCursorDoNotReleaseTheInput() {
        var member = new Document("commandFence", new Document("executionGeneration", 7L))
                .append("stateGeneration", 3L).append("revision", 9L);
        var cursor = new Document("stateGeneration", 3L).append("membershipRevision", 9L)
                .append("ringDoneThrough", List.of(new Document("table", "dummy_orders").append("sequence", -1L)));
        for (String field : List.of("stateGeneration", "revision")) {
            var incomplete = new Document(member);
            incomplete.remove(field);
            assertThat(RealDummyPipelineIT.fixedInputArrival(incomplete, cursor, 7L)).isEmpty();
        }
        for (String field : List.of("stateGeneration", "membershipRevision")) {
            var incomplete = new Document(cursor);
            incomplete.remove(field);
            assertThat(RealDummyPipelineIT.fixedInputArrival(member, incomplete, 7L)).isEmpty();
        }
    }

    @Test
    void aReplacementExecutionCannotCompleteTheReleasedCohort() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        RealDummyPipelineIT.assertFixedInputExecution(release, 7L);
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputExecution(release, 8L))
                .isInstanceOf(AssertionError.class).hasMessageContaining("pipeline execution");
    }

    private static Optional<FixedMetrics> sample(Instant outputAt, long errors) {
        String body = """
                {"metrics":{"errors.write":%d},"facts":[{"name":"tapstate.pipeline.records","points":[
                  {"attributes":{"direction":"in"},"observedAt":"%s"},
                  {"attributes":{"direction":"out"},"observedAt":"%s"}]}]}
                """.formatted(errors, Instant.now(), outputAt);
        return RealDummyPipelineIT.fixedInputMetrics(200, body, "fixed_inserts");
    }

    @Test
    void waitsForFreshOutputAfterAnAbsentReadingAndAStaleZero() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        var readings = List.<Supplier<Optional<FixedMetrics>>>of(
                Optional::empty, () -> sample(Instant.EPOCH, 0), () -> sample(Instant.now(), 0)).iterator();
        RealDummyPipelineIT.assertFixedInputMetrics(release, System.nanoTime() + Duration.ofSeconds(5).toNanos(),
                () -> 7L, () -> readings.next().get());
        assertThat(readings.hasNext()).isFalse();
    }

    @Test
    void aStaleZeroCannotMaskTheNextError() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        var readings = List.<Supplier<Optional<FixedMetrics>>>of(
                () -> sample(Instant.EPOCH, 0), () -> sample(Instant.now(), 1), () -> sample(Instant.now(), 0)).iterator();
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release, deadline,
                () -> 7L, () -> readings.next().get()))
                .isInstanceOf(AssertionError.class).hasMessageContaining("error count");
        assertThat(readings.hasNext()).isTrue();
    }

    @Test
    void failsOnMissingOrLateMetrics() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        long deadline = System.nanoTime() + Duration.ofMillis(100).toNanos();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release, deadline,
                () -> 7L, Optional::empty))
                .isInstanceOf(AssertionError.class).hasMessageContaining("nothing was ever answered");
        long late = System.nanoTime() + Duration.ofMillis(100).toNanos();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release, late,
                () -> 7L, () -> sample(Instant.MAX, 0)))
                .isInstanceOf(AssertionError.class).hasMessageContaining("deadline");
    }

    @Test
    void rejectsFreshOutputDeliveredAfterTheDeadline() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        long deadline = System.nanoTime() + Duration.ofMillis(200).toNanos();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release, deadline,
                () -> 7L, () -> {
                    var reading = new FixedMetrics(0, Optional.of(Instant.now()));
                    assertThat(deadline - System.nanoTime()).isPositive();
                    Await.until("the response deadline", Duration.ofSeconds(2),
                            () -> System.nanoTime() - deadline >= 0, () -> "response held");
                    return Optional.of(reading);
                }))
                .isInstanceOf(AssertionError.class).hasMessageContaining("metrics response before");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expiredDeadlineDoesNotPoll(boolean present) throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        long expired = System.nanoTime() - 1;
        var reads = new AtomicInteger();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release, expired,
                () -> 7L, () -> {
                    reads.incrementAndGet();
                    return present ? sample(Instant.now(), 0) : Optional.empty();
                }))
                .isInstanceOf(AssertionError.class).hasMessageContaining("deadline");
        assertThat(reads.get()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsReplacementDuringTheMetricsRead(boolean present) throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        var generations = List.of(7L, 8L).iterator();
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release, deadline,
                generations::next, () -> present ? sample(Instant.now(), 0) : Optional.empty()))
                .isInstanceOf(AssertionError.class).hasMessageContaining("pipeline execution");
    }
}
