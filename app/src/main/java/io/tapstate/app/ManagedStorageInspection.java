package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoReadBudget;
import io.tapstate.adapters.mongostore.MongoStructureInspection;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.TapstateException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/** Runs a read-only catalog inspection when first selected, then on the hour. */
final class ManagedStorageInspection implements AutoCloseable {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(ManagedStorageInspection.class);
    private static final Duration INTERVAL = Duration.ofHours(1);
    private static final Duration DOMAIN_BUDGET = Duration.ofSeconds(20);

    record Domain(SystemCollections.Database role,
            Function<MongoReadBudget, List<MongoStructureInspection.Difference>> read) {}

    record Observation(SystemCollections.Database domain, Instant observedAt,
            List<MongoStructureInspection.Difference> differences, boolean complete) {}

    private final Clock clock;
    private final BooleanSupplier selected;
    private final List<Domain> domains;
    private final java.util.function.Consumer<Observation> publish;
    private final ScheduledThreadPoolExecutor timer;

    private enum InspectionResult { COMPLETE, NOT_SELECTED, UNAVAILABLE }

    ManagedStorageInspection(Clock clock, BooleanSupplier selected, List<Domain> domains,
            java.util.function.Consumer<Observation> publish) {
        this(clock, selected, domains, publish, new ScheduledThreadPoolExecutor(1,
                task -> ShutdownAwait.daemon(task, "tapstate-storage-inspection")));
    }

    ManagedStorageInspection(Clock clock, BooleanSupplier selected, List<Domain> domains,
            java.util.function.Consumer<Observation> publish, ScheduledThreadPoolExecutor timer) {
        this.clock = clock;
        this.selected = selected;
        this.domains = List.copyOf(domains);
        this.publish = publish;
        this.timer = timer;
        timer.setRemoveOnCancelPolicy(true);
    }

    void start(Runnable prepareOptionalCache) {
        timer.execute(() -> prepareOnAttach(prepareOptionalCache));
        timer.execute(this::inspectInitially);
    }

    private void inspectInitially() {
        var result = runOnce();
        synchronized (this) {
            if (timer.isShutdown()) return;
            switch (result) {
                case COMPLETE -> scheduleHourly();
                case NOT_SELECTED -> timer.schedule(this::inspectInitially, 1, TimeUnit.SECONDS);
                case UNAVAILABLE -> timer.schedule(this::inspectInitially, 1, TimeUnit.MINUTES);
            }
        }
    }

    private void scheduleHourly() {
        long period = INTERVAL.toMillis();
        // A first inspection spanning an hour boundary already covers that occurrence.
        long delay = period - Math.floorMod(clock.millis(), period);
        timer.scheduleAtFixedRate(this::runOnce, delay, period, TimeUnit.MILLISECONDS);
    }

    private void prepareOnAttach(Runnable prepare) {
        if (timer.isShutdown()) return;
        try {
            prepare.run();
        } catch (TapstateException unavailable) {
            LOG.warn("Optional CDC evidence storage unavailable [code={}]", unavailable.code().code());
            if (!timer.isShutdown()) timer.schedule(() -> prepareOnAttach(prepare), 1, TimeUnit.MINUTES);
        }
    }

    InspectionResult runOnce() {
        if (timer.isShutdown() || !selected.getAsBoolean()) return InspectionResult.NOT_SELECTED;
        boolean allComplete = true;
        for (var domain : domains) {
            if (timer.isShutdown() || !selected.getAsBoolean()) return InspectionResult.NOT_SELECTED;
            List<MongoStructureInspection.Difference> differences;
            boolean complete = true;
            try {
                differences = domain.read().apply(new MongoReadBudget(DOMAIN_BUDGET));
            } catch (TapstateException unavailable) {
                LOG.warn("Storage inspection unavailable [domain={}, code={}]", domain.role(), unavailable.code().code());
                differences = List.of();
                complete = false;
                allComplete = false;
            }
            if (timer.isShutdown() || !selected.getAsBoolean()) return InspectionResult.NOT_SELECTED;
            if (!differences.isEmpty()) {
                LOG.warn("Storage structure differs [domain={}, differences={}, first={}]",
                        domain.role(), differences.size(), differences.getFirst().description());
            }
            try {
                publish.accept(new Observation(domain.role(), clock.instant(), differences, complete));
            } catch (TapstateException unavailable) {
                LOG.warn("Storage inspection report unavailable [domain={}, code={}]", domain.role(), unavailable.code().code());
            }
        }
        return allComplete ? InspectionResult.COMPLETE : InspectionResult.UNAVAILABLE;
    }

    @Override public synchronized void close() { timer.shutdownNow(); }

    void awaitStopped(long deadline) { ShutdownAwait.executor(timer, deadline); }
}
