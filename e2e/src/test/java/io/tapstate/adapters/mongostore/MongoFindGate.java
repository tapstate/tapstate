package io.tapstate.adapters.mongostore;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** Holds the selected request at the driver's find command until release or timeout. */
public final class MongoFindGate implements Filter {
    private final String collection;
    private final Duration timeout;
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);
    private volatile boolean timedOut;

    public MongoFindGate(String collection, Duration timeout) {
        this.collection = collection;
        this.timeout = timeout;
    }

    public boolean awaitEntry(Duration bound) throws InterruptedException {
        return entered.await(bound.toMillis(), TimeUnit.MILLISECONDS);
    }

    public void release() {
        released.countDown();
    }

    public boolean timedOut() {
        return timedOut;
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        var previous = MongoCommandObservation.COLLECTIONS.get();
        MongoCommandObservation.COLLECTIONS.set((command, target) -> {
            if ("find".equals(command) && collection.equals(target)) {
                entered.countDown();
                try {
                    if (!released.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                        timedOut = true;
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(interrupted);
                }
            }
        });
        try {
            chain.doFilter(request, response);
        } finally {
            if (previous == null) {
                MongoCommandObservation.COLLECTIONS.remove();
            } else {
                MongoCommandObservation.COLLECTIONS.set(previous);
            }
        }
    }
}
