package io.tapstate.app;

import io.tapstate.adapters.mongostore.SystemCollections;
import io.tapstate.core.common.TapstateException;
import io.tapstate.spi.store.IoError;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ManagedStorageInspectionTest {
    @Test void everyAttachedMemberPreparesOptionalStorageAwayFromTheCaller() throws Exception {
        var prepared = new CompletableFuture<Thread>();
        try (var worker = new ManagedStorageInspection(Clock.systemUTC(), () -> false, List.of(), observation -> {})) {
            worker.start(() -> prepared.complete(Thread.currentThread()));
            assertThat(prepared.get(5, TimeUnit.SECONDS)).isNotSameAs(Thread.currentThread());
        }
    }

    @Test void delayedSelectionStartsFirstInspectionAwayFromTheCaller() throws Exception {
        var selectionChecked = new CountDownLatch(1);
        var selected = new AtomicBoolean();
        var inspecting = new CompletableFuture<Thread>();
        var releaseInspection = new CountDownLatch(1);
        var published = new CompletableFuture<ManagedStorageInspection.Observation>();
        var clock = Clock.fixed(Instant.parse("2026-12-17T09:10:00Z"), ZoneOffset.UTC);
        try (var worker = new ManagedStorageInspection(clock, () -> {
            boolean eligible = selected.get();
            selectionChecked.countDown();
            return eligible;
        }, List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> {
            inspecting.complete(Thread.currentThread());
            try {
                assertThat(releaseInspection.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(interrupted);
            }
            return List.of();
        })), published::complete)) {
            worker.start(() -> {});
            try {
                assertThat(selectionChecked.await(5, TimeUnit.SECONDS))
                        .as("eligibility is checked before the next hour").isTrue();
                assertThat(inspecting).isNotDone();
                selected.set(true);
                assertThat(inspecting.get(5, TimeUnit.SECONDS)).isNotSameAs(Thread.currentThread());
                assertThat(published).isNotDone();
            } finally {
                releaseInspection.countDown();
            }
            assertThat(published.get(5, TimeUnit.SECONDS).complete()).isTrue();
        }
    }

    @Test void selectionSwitchDiscardsOldResultAndLetsNewMemberInspect() {
        var owner = new AtomicInteger(1);
        var firstTimer = mock(ScheduledThreadPoolExecutor.class);
        var secondTimer = mock(ScheduledThreadPoolExecutor.class);
        var firstReports = new ArrayList<ManagedStorageInspection.Observation>();
        var secondReports = new ArrayList<ManagedStorageInspection.Observation>();
        var cacheReadsOnFirst = new AtomicInteger();
        var now = Instant.parse("2026-12-17T09:10:00Z");
        var clock = Clock.fixed(now, ZoneOffset.UTC);
        try (var first = new ManagedStorageInspection(clock, () -> owner.get() == 1,
                List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CONFIG, budget -> {
                    owner.set(2);
                    return List.of();
                }), new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> {
                    cacheReadsOnFirst.incrementAndGet();
                    return List.of();
                })), firstReports::add, firstTimer);
             var second = new ManagedStorageInspection(clock, () -> owner.get() == 2,
                     List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CONFIG, budget -> List.of()),
                             new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> List.of())),
                     secondReports::add, secondTimer)) {
            startInitialTasks(second, secondTimer);
            var nextCheck = ArgumentCaptor.forClass(Runnable.class);
            verify(secondTimer).schedule(nextCheck.capture(), eq(1L), eq(TimeUnit.SECONDS));
            assertThat(secondReports).isEmpty();

            startInitialTasks(first, firstTimer);
            nextCheck.getValue().run();

            assertThat(firstReports).isEmpty();
            assertThat(cacheReadsOnFirst).hasValue(0);
            assertThat(secondReports).containsExactly(
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CONFIG, now, List.of(), true),
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CACHE, now, List.of(), true));
        }
    }

    @Test void firstInspectionCrossingTheHourSchedulesOnlyTheNextHour() {
        var timer = mock(ScheduledThreadPoolExecutor.class);
        var beforeHour = Instant.parse("2026-12-17T09:59:59Z");
        var afterHour = Instant.parse("2026-12-17T10:00:01Z");
        var now = new AtomicReference<>(beforeHour);
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(invocation -> now.get());
        when(clock.millis()).thenAnswer(invocation -> now.get().toEpochMilli());
        var reads = new AtomicInteger();
        try (var worker = new ManagedStorageInspection(clock, () -> true,
                List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CONFIG, budget -> {
                    reads.incrementAndGet();
                    return List.of();
                }), new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> {
                    if (reads.incrementAndGet() == 2) now.set(afterHour);
                    return List.of();
                })), observation -> {}, timer)) {
            worker.start(() -> {});
            runQueuedTasks(timer);

            var hourly = ArgumentCaptor.forClass(Runnable.class);
            verify(timer).scheduleAtFixedRate(hourly.capture(), eq(1_000L), eq(3_600_000L),
                    eq(TimeUnit.MILLISECONDS));
            assertThat(reads).hasValue(2);
            hourly.getValue().run();
            assertThat(reads).hasValue(2);
            now.set(Instant.parse("2026-12-17T11:00:00Z"));
            hourly.getValue().run();
            assertThat(reads).hasValue(4);
        }
    }

    @Test void unavailableDomainRetriesWithoutRereadingHealthyDomain() {
        var timer = mock(ScheduledThreadPoolExecutor.class);
        var attempts = new AtomicInteger();
        var configReads = new AtomicInteger();
        var recorded = new ArrayList<ManagedStorageInspection.Observation>();
        var now = Instant.parse("2026-12-17T09:10:00Z");
        try (var worker = new ManagedStorageInspection(Clock.fixed(now, ZoneOffset.UTC), () -> true,
                List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CONFIG, budget -> {
                    configReads.incrementAndGet();
                    return List.of();
                }), new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> {
                    if (attempts.getAndIncrement() == 0)
                        throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "inspection unavailable"), null);
                    return List.of();
                })), recorded::add, timer)) {
            startInitialTasks(worker, timer);
            var retry = ArgumentCaptor.forClass(Runnable.class);
            verify(timer).schedule(retry.capture(), eq(5L), eq(TimeUnit.SECONDS));
            verify(timer).scheduleAtFixedRate(any(Runnable.class), eq(3_000_000L), eq(3_600_000L),
                    eq(TimeUnit.MILLISECONDS));

            retry.getValue().run();

            assertThat(configReads).hasValue(1);
            assertThat(recorded).containsExactly(
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CONFIG, now, List.of(), true),
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CACHE, now, List.of(), false),
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CACHE, now, List.of(), true));
        }
    }

    @Test void reportUnavailabilityRetriesTheSameObservationWithoutRescanning() {
        var timer = mock(ScheduledThreadPoolExecutor.class);
        var reads = new AtomicInteger();
        var reports = new ArrayList<ManagedStorageInspection.Observation>();
        var clock = Clock.fixed(Instant.parse("2026-12-17T09:10:00Z"), ZoneOffset.UTC);
        try (var worker = new ManagedStorageInspection(clock, () -> true,
                List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> {
                    reads.incrementAndGet();
                    return List.of();
                })), report -> {
                    reports.add(report);
                    if (reports.size() == 1)
                        throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "report unavailable"), null);
                }, timer)) {
            startInitialTasks(worker, timer);
            var retry = ArgumentCaptor.forClass(Runnable.class);
            verify(timer).schedule(retry.capture(), eq(5L), eq(TimeUnit.SECONDS));
            retry.getValue().run();

            assertThat(reads).hasValue(1);
            assertThat(reports).hasSize(2);
            assertThat(reports.get(1)).isSameAs(reports.getFirst());
        }
    }

    @Test void anUnexpectedSelectionFailureKeepsHourlyAndStartupChecksScheduled() {
        var timer = mock(ScheduledThreadPoolExecutor.class);
        var selections = new AtomicInteger();
        var reads = new AtomicInteger();
        var clock = Clock.fixed(Instant.parse("2026-12-17T09:10:00Z"), ZoneOffset.UTC);
        try (var worker = new ManagedStorageInspection(clock, () -> {
            if (selections.getAndIncrement() == 0) throw new IllegalStateException("selection failed");
            return true;
        }, List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> {
            reads.incrementAndGet();
            return List.of();
        })), ignored -> {}, timer)) {
            startInitialTasks(worker, timer);
            verify(timer).scheduleAtFixedRate(any(Runnable.class), anyLong(), anyLong(), eq(TimeUnit.MILLISECONDS));
            var retry = ArgumentCaptor.forClass(Runnable.class);
            verify(timer).schedule(retry.capture(), eq(1L), eq(TimeUnit.SECONDS));
            retry.getValue().run();
            assertThat(reads).hasValue(1);
        }
    }

    private static void startInitialTasks(ManagedStorageInspection worker, ScheduledThreadPoolExecutor timer) {
        worker.start(() -> {});
        runQueuedTasks(timer);
    }

    private static void runQueuedTasks(ScheduledThreadPoolExecutor timer) {
        var tasks = ArgumentCaptor.forClass(Runnable.class);
        verify(timer, times(2)).execute(tasks.capture());
        tasks.getAllValues().forEach(Runnable::run);
    }

    @Test void unavailableDomainsDoNotReportHealthyAndOnlyTheSelectedMemberScans() {
        var selected = new AtomicBoolean(false);
        var recorded = new ArrayList<ManagedStorageInspection.Observation>();
        var now = Instant.parse("2026-11-18T09:00:00Z");
        try (var worker = new ManagedStorageInspection(Clock.fixed(now, ZoneOffset.UTC), selected::get,
                List.of(new ManagedStorageInspection.Domain(SystemCollections.Database.CONFIG, budget -> {
                            throw new TapstateException(IoError.STORE_UNAVAILABLE, Map.of("detail", "inspection unavailable"), null);
                        }),
                        new ManagedStorageInspection.Domain(SystemCollections.Database.CACHE, budget -> List.of())),
                recorded::add)) {
            worker.runOnce();
            assertThat(recorded).isEmpty();
            selected.set(true);
            worker.runOnce();
            assertThat(recorded).containsExactly(
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CONFIG, now, List.of(), false),
                    new ManagedStorageInspection.Observation(SystemCollections.Database.CACHE, now, List.of(), true));
        }
    }
}
