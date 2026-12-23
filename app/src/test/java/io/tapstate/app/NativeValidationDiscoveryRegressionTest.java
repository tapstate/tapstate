package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.validation.*;
import io.tapstate.runtime.probe.ValidationOperation;
import io.tapstate.spi.store.ValidationScheduleObservations;
import io.tapstate.spi.store.ValidationTaskStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class NativeValidationDiscoveryRegressionTest {
    @Test void aRegistryFailureCannotCertifyTheUnchangedRevision() throws Exception {
        var ids = new TreeMap<String, ValidationTaskStore.Snapshot>();
        ids.put("first", task("first", true));
        var starts = new AtomicInteger();
        try (var scheduler = scheduler(ids, () -> {
            if (starts.getAndIncrement() == 0) throw new IllegalStateException("transient registry setup");
        })) {
            assertThatThrownBy(() -> scan(scheduler)).isInstanceOf(IllegalStateException.class);
            scan(scheduler);
            scan(scheduler);
            assertThat(field(scheduler, "completedRevision")).isNull();
            for (int i = 0; i < 5; i++) scan(scheduler);
            assertThat(entryCount(scheduler)).isOne();
        }
    }

    @Test void aDeferredScheduleMustUseTheSlotFreedInTheSameRevision() throws Exception {
        var ids = new TreeMap<String, ValidationTaskStore.Snapshot>();
        for (int i = 0; i < 128; i++) {
            String id = "task-%03d".formatted(i);
            ids.put(id, task(id, true));
        }
        try (var scheduler = scheduler(ids, () -> {})) {
            for (int i = 0; i < 130; i++) scan(scheduler);
            assertThat(entryCount(scheduler)).isEqualTo(128);
            assertThat(field(scheduler, "completedRevision")).isEqualTo(1L);
            clearInvocations(configOf(scheduler));
            scan(scheduler);
            verify(configOf(scheduler), never()).pollingValidationTasks(any());
            var config = (MongoConfigurationDomain) field(scheduler, "configuration");
            when(config.configurationRevision()).thenReturn(2L);
            ids.put("first", task("first", true));
            ids.put("task-127", task("task-127", false));
            for (int i = 0; i < 262; i++) scan(scheduler);

            assertThat(entryCount(scheduler)).isEqualTo(128);
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {6, 31})
    @org.junit.jupiter.api.Timeout(20)
    void triggeredCountsKeepTheirDeadlineAndReleaseBothWorkers(int elapsed) throws Exception {
        var due = Instant.parse("2026-11-19T00:01:00Z");
        var now = new java.util.concurrent.atomic.AtomicReference<>(due.minusSeconds(1));
        var clock = mock(Clock.class);
        when(clock.instant()).thenAnswer(call -> now.get());
        var first = task("first", true);
        var second = task("second", true);
        var duplicate = task("duplicate", true);
        var busy = task("busy", true);
        var refused = task("refused", true);
        var discovery = mock(ValidationTaskStore.class);
        var current = mock(ValidationTaskStore.class);
        var config = mock(MongoConfigurationDomain.class);
        when(config.pollingValidationTasks(any())).thenReturn(discovery);
        when(config.validationTasks(any())).thenReturn(current);
        when(discovery.pipelines(null, 1)).thenReturn(List.of("flow"));
        String after = null;
        var saved = List.of(first, second, duplicate, busy, refused);
        for (var snapshot : saved) {
            var id = snapshot.task().taskId();
            when(discovery.taskIds("flow", after, 1)).thenReturn(List.of(id));
            when(discovery.read("flow", id)).thenReturn(Optional.of(snapshot));
            when(current.read("flow", id)).thenReturn(Optional.of(snapshot));
            after = id;
        }
        var failure = new io.tapstate.core.common.TapstateException(
                ValidationError.VALUE_LIMIT_EXCEEDED, Map.of("limit", "validation.metadataFrames"), null);
        when(current.read("flow", "refused")).thenThrow(failure);
        var coordinator = mock(NativeValidationStartCoordinator.class);
        var context = new ValidationOperation.Context("cluster", "node", "boot", UUID.randomUUID(), UUID.randomUUID());
        when(coordinator.context()).thenReturn(context);
        var expiredOwner = new ValidationOwner("cluster", "flow", "node", "old", 1, 1, 1);
        var liveOwner = new ValidationOwner("cluster", "flow", "node", "boot", 2, 2, 1);
        when(coordinator.scheduledOwnerLease(liveOwner)).thenReturn(ValidationOperation.OwnerLease.LIVE);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var attempts = new CopyOnWriteArrayList<String>();
        when(coordinator.startScheduled(any(), eq(due.plusSeconds(30)))).thenAnswer(call -> {
            ValidationOperation op = call.getArgument(0);
            attempts.add(op.task());
            var response = mock(ValidationOperation.Response.class);
            when(response.value()).thenReturn(new ValidationOperation.Status(op, null, ValidationOperation.Outcome.BUSY,
                    null, false, false, false, false, ValidationOperation.Drain.UNKNOWN, null, List.of()));
            return response;
        });
        var facts = new MemoryValidationSchedules();
        var view = facts.view(new ValidationScheduleObservations.Origin("node", "boot", context.member(), context.incarnation()));
        try (var process = new ValidationMemberResources();
                var member = process.bind("cluster", "node", "boot", 4, () -> {})) {
            try (var scheduler = new NativeValidationScheduler(config, member, process, () -> coordinator,
                    facts, clock, new ValidationScheduleCalculator(), () -> {})) {
                for (int i = 0; i < saved.size(); i++) scan(scheduler);
                // A peer acquired these permissions after discovery, before the trigger read.
                markBorn(first, due.minusSeconds(60), expiredOwner);
                markBorn(duplicate, due, liveOwner);
                markBorn(busy, due.minusSeconds(60), liveOwner);
                when(coordinator.scheduledOwnerLease(expiredOwner)).thenAnswer(call -> {
                    assertThat(member.snapshot().metadataFrames()).isLessThanOrEqualTo(1);
                    entered.countDown();
                    if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("owner read blocked");
                    return ValidationOperation.OwnerLease.NOT_LIVE;
                });
                now.set(due);
                org.springframework.test.util.ReflectionTestUtils.invokeMethod(scheduler, "sendDue");
                try {
                    assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                    // A refusal behind the queued count proves the trigger worker made progress.
                    awaitState(view, refused, ValidationScheduleObservations.State.FAILED);
                    assertThat(view.read(refused.task(), 1).orElseThrow().reason()).isEqualTo(failure.code().code());
                    verify(coordinator, never()).scheduledOwnerLease(liveOwner);
                    assertThat(attempts).isEmpty();
                    assertThat(view.read(duplicate.task(), 1).orElseThrow().lastDue()).isNull();
                    assertThat(member.snapshot().metadataFrames()).isZero();
                    assertThat(member.snapshot().processReserved().workers()).isEqualTo(2);
                } finally {
                    now.set(due.plusSeconds(elapsed));
                    release.countDown();
                }
                var expected = elapsed > 30 ? ValidationScheduleObservations.State.SKIPPED_LATE
                        : ValidationScheduleObservations.State.SKIPPED_BUSY;
                for (var triggered : List.of(first, second, busy)) {
                    awaitState(view, triggered, expected);
                    assertThat(view.read(triggered.task(), 1).orElseThrow().lastDue()).isEqualTo(due);
                }
                verify(coordinator, times(elapsed > 30 ? 0 : 1)).scheduledOwnerLease(liveOwner);
            } finally {
                release.countDown();
            }
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> member.snapshot().processReserved().isEmpty());
            assertThat(attempts).isEqualTo(elapsed > 30 ? List.of() : List.of("first", "second"));
        }
    }

    private static void markBorn(ValidationTaskStore.Snapshot saved, Instant previous, ValidationOwner owner) {
        var start = mock(ValidationReportAdmission.Start.class);
        var command = NativeValidationScheduler.command(saved.task(), 1, previous);
        var run = mock(ValidationRunIdentity.class);
        when(run.owner()).thenReturn(owner);
        var task = saved.task();
        when(start.task()).thenReturn(task);
        when(start.run()).thenReturn(run);
        when(start.sequence()).thenReturn(1L);
        when(start.commandId()).thenReturn(command.toString());
        var permission = new ValidationTaskStore.Permission(start, ValidationTaskStore.Phase.BORN);
        var watermark = new ValidationTaskStore.ScheduledAdmission(1, previous, command, 1L);
        var mode = new ValidationTaskStore.Mode(2, permission, watermark);
        when(saved.full()).thenReturn(mode);
    }

    private static void awaitState(ValidationScheduleObservations view, ValidationTaskStore.Snapshot saved,
                                   ValidationScheduleObservations.State expected) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(view.read(saved.task(), 1).orElseThrow().state()).isEqualTo(expected));
    }

    private static NativeValidationScheduler scheduler(TreeMap<String, ValidationTaskStore.Snapshot> ids, Runnable beforeStart) {
        var config = mock(MongoConfigurationDomain.class);
        var tasks = mock(ValidationTaskStore.class);
        when(config.configurationRevision()).thenReturn(1L);
        when(config.pollingValidationTasks(any())).thenReturn(tasks);
        when(tasks.pipelines(any(), eq(1))).thenAnswer(call -> call.getArgument(0) == null ? List.of("flow") : List.of());
        when(tasks.taskIds(eq("flow"), any(), eq(1))).thenAnswer(call -> {
            String after = call.getArgument(1);
            var next = after == null ? ids.firstKey() : ids.higherKey(after);
            return next == null ? List.of() : List.of(next);
        });
        when(tasks.read(eq("flow"), any())).thenAnswer(call -> Optional.ofNullable(ids.get(call.getArgument(1))));
        var resources = mock(ValidationMemberResources.Member.class);
        var reserved = mock(ValidationMemberResources.Unbound.class);
        when(resources.reserve(any(), eq(0))).thenReturn(reserved);
        var coordinator = mock(NativeValidationStartCoordinator.class);
        when(coordinator.context()).thenReturn(new ValidationOperation.Context("cluster", "node", "boot", UUID.randomUUID(), UUID.randomUUID()));
        Supplier<NativeValidationStartCoordinator> coordinators = () -> {
            beforeStart.run();
            return coordinator;
        };
        return new NativeValidationScheduler(config, resources, mock(ValidationMemberResources.class), coordinators,
                new MemoryValidationSchedules(), Clock.systemUTC(), new ValidationScheduleCalculator(), () -> {});
    }

    private static ValidationTaskStore.Snapshot task(String id, boolean enabled) {
        var saved = mock(ValidationTaskStore.Snapshot.class);
        when(saved.task()).thenReturn(new ValidationReportAdmission.Task("cluster", "flow", id, UUID.randomUUID()));
        when(saved.revision()).thenReturn(1L);
        var schedule = new ValidationSchedule.Interval(1, ValidationSchedule.Unit.MINUTES, Instant.parse("2026-11-19T00:00:00Z"), "UTC");
        var settings = new ValidationTaskStore.Settings(new ValidationTaskStore.Full(ValidationMethod.COUNT, 1, schedule, enabled, 10),
                new ValidationTaskStore.Incremental(0, 10));
        when(saved.settings()).thenReturn(settings);
        when(saved.full()).thenReturn(new ValidationTaskStore.Mode(1, null, new ValidationTaskStore.ScheduledAdmission(1, null, null, null)));
        return saved;
    }

    private static void scan(NativeValidationScheduler scheduler) throws Exception {
        var method = NativeValidationScheduler.class.getDeclaredMethod("discover");
        method.setAccessible(true);
        try { method.invoke(scheduler); }
        catch (java.lang.reflect.InvocationTargetException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw failure;
        }
    }

    private static MongoConfigurationDomain configOf(NativeValidationScheduler scheduler) throws Exception {
        return (MongoConfigurationDomain) field(scheduler, "configuration");
    }

    private static Object field(NativeValidationScheduler scheduler, String name) throws Exception {
        var field = NativeValidationScheduler.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(scheduler);
    }

    private static int entryCount(NativeValidationScheduler scheduler) throws Exception {
        return ((Map<?, ?>) field(scheduler, "entries")).size();
    }
}
