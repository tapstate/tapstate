package io.tapstate.app;

import io.tapstate.core.common.TapstateException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/** One bounded planner driver in the original business context, independent of convergence and delivery IO. */
final class AlertPlanningRuntime implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(AlertPlanningRuntime.class);
    private final AlertNotificationPlanner planner;
    private final AdaptiveIdleScheduler scheduler;
    record Failure(String code, Map<String, Object> parameters) { }
    private final AtomicReference<Failure> failure = new AtomicReference<>();

    AlertPlanningRuntime(AlertNotificationPlanner planner) {
        this(planner, AdaptiveIdleScheduler.DEFAULT);
    }

    AlertPlanningRuntime(AlertNotificationPlanner planner, AdaptiveIdleScheduler.Cadence cadence) {
        this.planner = planner;
        this.scheduler = new AdaptiveIdleScheduler("alert-planning", cadence, this::tickIdle);
    }

    void start() {
        scheduler.start();
    }

    void wake() {
        scheduler.wake();
    }

    void tick() {
        tickIdle();
    }

    private boolean tickIdle() {
        if (scheduler.isClosed()) {
            return false;
        }
        try {
            planner.tick();
            failure.set(null);
            return planner.lastTickIdle();
        } catch (TapstateException refused) {
            var previous = failure.get();
            var current = new Failure(refused.code().code(), Map.of("phase", "planning"));
            failure.set(current);
            if (previous == null || !previous.code().equals(current.code())) {
                LOG.warn("Alert planning is degraded [{}]", current.code());
            }
            return false;
        }
    }

    Failure failure() {
        return failure.get();
    }

    @Override
    public void close() {
        scheduler.close();
    }

    void awaitStopped(long deadline) {
        scheduler.awaitStopped(deadline);
    }
}
