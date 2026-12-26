package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tapstate.e2e.dummywitness.ObservedDummyConnector;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

    @Test
    void waitsForTheFirstPublishedCountAfterAcknowledgement() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        var readings = List.of(Optional.<Long>empty(), Optional.of(0L)).iterator();
        RealDummyPipelineIT.assertFixedInputMetrics(release, System.nanoTime() + Duration.ofSeconds(5).toNanos(),
                () -> 7L, readings::next);
        assertThat(readings.hasNext()).isFalse();
    }

    @Test
    void neverWaitsOutAPublishedError() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        var readings = List.of(Optional.of(1L), Optional.of(0L)).iterator();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release,
                System.nanoTime() + Duration.ofSeconds(5).toNanos(), () -> 7L, readings::next))
                .isInstanceOf(AssertionError.class).hasMessageContaining("error count");
        assertThat(readings.hasNext()).isTrue();
    }

    @Test
    void failsOnMissingOrLateMetrics() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release,
                System.nanoTime() + Duration.ofMillis(50).toNanos(), () -> 7L, Optional::empty))
                .isInstanceOf(AssertionError.class).hasMessageContaining("nothing was ever answered");
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release,
                System.nanoTime() - 1, () -> 7L, () -> Optional.of(0L)))
                .isInstanceOf(AssertionError.class).hasMessageContaining("deadline");
    }

    @Test
    void rejectsMetricsIfTheExecutionChangedDuringTheRead() throws Exception {
        Path release = Files.writeString(directory.resolve("release"), "7");
        var generations = List.of(7L, 8L).iterator();
        assertThatThrownBy(() -> RealDummyPipelineIT.assertFixedInputMetrics(release,
                System.nanoTime() + Duration.ofSeconds(5).toNanos(), generations::next, () -> Optional.of(0L)))
                .isInstanceOf(AssertionError.class).hasMessageContaining("pipeline execution");
    }
}
