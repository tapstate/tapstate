package io.tapstate.e2e;

import java.time.Duration;

/** Spaces test inputs at an offered rate using deadlines measured from the start of the sample. */
final class SourceTrafficPacing {
    private SourceTrafficPacing() {}

    static void waitUntil(long deadlineNanos) throws InterruptedException {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining > 0) Thread.sleep(Duration.ofNanos(remaining));
    }
}
