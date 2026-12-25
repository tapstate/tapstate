package io.tapstate.e2e;

import static org.assertj.core.api.Assertions.assertThat;

import io.tapstate.e2e.dummywitness.ObservedDummyConnector;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FixedDummyInputReleaseTest {
    @TempDir Path directory;

    @Test
    void acceptsAReleaseThatPrecedesTheWait() throws Exception {
        Path release = Files.createFile(directory.resolve("release"));
        assertThat(ObservedDummyConnector.awaitFixedInputRelease(release)).isTrue();
    }

    @Test
    void wakesWhenTheReleaseFileIsCreated() throws Exception {
        Path release = directory.resolve("release");
        var result = new FutureTask<>(() -> ObservedDummyConnector.awaitFixedInputRelease(release));
        Thread waiter = Thread.ofPlatform().daemon().start(result);
        try {
            awaitWatcher(waiter);
            Files.createFile(release);
            assertThat(result.get(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            waiter.interrupt();
        }
    }

    @Test
    void preservesInterruptionWhenTheStreamStopsBeforeRelease() throws Exception {
        Path release = directory.resolve("release");
        var result = new FutureTask<>(() -> !ObservedDummyConnector.awaitFixedInputRelease(release)
                && Thread.currentThread().isInterrupted());
        Thread waiter = Thread.ofPlatform().daemon().start(result);
        try {
            awaitWatcher(waiter);
            waiter.interrupt();
            assertThat(result.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(release).doesNotExist();
        } finally {
            waiter.interrupt();
        }
    }

    private static void awaitWatcher(Thread waiter) {
        Await.until("the Dummy release watcher to wait", Duration.ofSeconds(5),
                () -> waiter.getState() == Thread.State.WAITING, () -> waiter.getState().toString());
    }
}
