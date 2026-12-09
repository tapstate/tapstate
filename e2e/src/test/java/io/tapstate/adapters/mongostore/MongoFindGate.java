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

/** Holds the selected request at the driver's find command until the test releases it. */
public final class MongoFindGate implements Filter {
    private final String collection;
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch released = new CountDownLatch(1);

    public MongoFindGate(String collection) {
        this.collection = collection;
    }

    public boolean awaitEntry(Duration bound) throws InterruptedException {
        return entered.await(bound.toMillis(), TimeUnit.MILLISECONDS);
    }

    public void release() {
        released.countDown();
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        var previous = MongoCommandObservation.COLLECTIONS.get();
        MongoCommandObservation.COLLECTIONS.set((command, target) -> {
            if ("find".equals(command) && collection.equals(target)) {
                entered.countDown();
                try {
                    released.await();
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
