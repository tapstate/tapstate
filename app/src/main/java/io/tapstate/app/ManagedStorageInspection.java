package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoReadBudget;
import io.tapstate.adapters.mongostore.MongoStructureInspection;
import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.TapstateException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.EnumMap;
import java.util.EnumSet;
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

    // All inspection state is owned by the single worker.
    private final EnumSet<SystemCollections.Database> pending = EnumSet.noneOf(SystemCollections.Database.class);
    private final EnumMap<SystemCollections.Database, Observation> pendingReports =
            new EnumMap<>(SystemCollections.Database.class);
    private long selectionDelaySeconds = 1;
    private long failureDelaySeconds = 5;
    private final EnumMap<SystemCollections.Database, Instant> initialHours =
            new EnumMap<>(SystemCollections.Database.class);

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
        this.domains.forEach(domain -> pending.add(domain.role()));
        this.publish = publish;
        this.timer = timer;
        timer.setRemoveOnCancelPolicy(true);
    }

    void start(Runnable prepareOptionalCache) {
        long period = INTERVAL.toMillis();
        long delay = period - Math.floorMod(clock.millis(), period);
        timer.scheduleAtFixedRate(this::runOnce, delay, period, TimeUnit.MILLISECONDS);
        timer.execute(() -> prepareOnAttach(prepareOptionalCache));
        timer.execute(this::inspectInitially);
    }

    private void inspectInitially() {
        if (timer.isShutdown() || pending.isEmpty()) return;
        if (isSelected()) {
            selectionDelaySeconds = 1;
            var scanned = EnumSet.noneOf(SystemCollections.Database.class);
            try {
                inspect(scanned);
            } finally {
                // A startup pass spanning the hour already covers that occurrence for the domains it scanned.
                var hour = clock.instant().truncatedTo(ChronoUnit.HOURS);
                scanned.forEach(role -> initialHours.put(role, hour));
                if (!timer.isShutdown() && !pending.isEmpty()) {
                    timer.schedule(this::inspectInitially, failureDelaySeconds, TimeUnit.SECONDS);
                    failureDelaySeconds = Math.min(60, failureDelaySeconds * 2);
                }
            }
        } else {
            long delay = selectionDelaySeconds;
            selectionDelaySeconds = Math.min(30, delay * 2);
            if (!timer.isShutdown()) timer.schedule(this::inspectInitially, delay, TimeUnit.SECONDS);
        }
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

    void runOnce() {
        inspect(null);
    }

    private boolean isSelected() {
        if (timer.isShutdown()) return false;
        try {
            if (selected.getAsBoolean()) return true;
        } catch (RuntimeException failure) {
            LOG.error("Storage inspection selection failed", failure);
        }
        pendingReports.clear();
        return false;
    }

    private void inspect(EnumSet<SystemCollections.Database> startupScans) {
        boolean initial = startupScans != null;
        for (var domain : domains) {
            var role = domain.role();
            if (initial && !pending.contains(role)) continue;
            if (!initial && clock.instant().truncatedTo(ChronoUnit.HOURS).equals(initialHours.get(role))) continue;
            if (!isSelected()) {
                if (initial) startupScans.clear();
                return;
            }
            try {
                var report = initial ? pendingReports.get(role) : null;
                if (report == null) {
                    if (!initial) pendingReports.remove(role);
                    report = scan(domain);
                    if (initial) startupScans.add(role);
                }
                if (!isSelected()) {
                    if (initial) startupScans.clear();
                    return;
                }
                if (report.complete() && pending.contains(role)) pendingReports.put(role, report);
                if (publishReport(report) && report.complete()) {
                    pending.remove(role);
                    pendingReports.remove(role);
                }
            } catch (RuntimeException failure) {
                LOG.error("Storage inspection failed [domain={}]", role, failure);
            }
        }
    }

    private Observation scan(Domain domain) {
        List<MongoStructureInspection.Difference> differences;
        try {
            differences = domain.read().apply(new MongoReadBudget(DOMAIN_BUDGET));
        } catch (TapstateException unavailable) {
            LOG.warn("Storage inspection unavailable [domain={}, code={}]", domain.role(), unavailable.code().code());
            return new Observation(domain.role(), clock.instant(), List.of(), false);
        }
        if (!differences.isEmpty()) {
            LOG.warn("Storage structure differs [domain={}, differences={}, first={}]",
                    domain.role(), differences.size(), differences.getFirst().description());
        }
        return new Observation(domain.role(), clock.instant(), differences, true);
    }

    private boolean publishReport(Observation report) {
        try {
            publish.accept(report);
            return true;
        } catch (TapstateException unavailable) {
            LOG.warn("Storage inspection report unavailable [domain={}, code={}]", report.domain(), unavailable.code().code());
            return false;
        }
    }

    @Override public synchronized void close() { timer.shutdownNow(); }

    void awaitStopped(long deadline) { ShutdownAwait.executor(timer, deadline); }
}
