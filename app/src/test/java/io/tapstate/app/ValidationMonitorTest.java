package io.tapstate.app;

import io.tapstate.core.lifecycle.*;
import io.tapstate.core.model.*;
import io.tapstate.runtime.engine.Engine;
import io.tapstate.runtime.engine.OperatorRunManifest;
import io.tapstate.core.validation.*;
import io.tapstate.spi.store.ValidationReports;
import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.AfterEach;
import static org.assertj.core.api.Assertions.assertThat;

class ValidationMonitorTest {
    private final ValidationMemberResources resources = new ValidationMemberResources();

    @AfterEach void closeWorkers() {
        resources.close();
        resources.awaitStopped(System.nanoTime() + TimeUnit.SECONDS.toNanos(5));
    }

    private static final Instant NOW = Instant.parse("2026-01-01T10:00:00Z");

    @Test void unchangedTotalsAreSpecificToBothDirectionsAndOneExecution() {
        var first = sample(10, 3, 3, NOW.minusSeconds(5));
        assertThat(first.unchanged(sample(10, 3, 3, NOW))).isTrue();
        assertThat(first.unchanged(sample(10, 4, 3, NOW))).isFalse();
        assertThat(first.unchanged(sample(10, 3, 4, NOW))).isFalse();
        assertThat(first.unchanged(sample(11, 3, 3, NOW))).isFalse();
        assertThat(first.unchanged(sample(10, 3, 3, NOW.minusSeconds(6)))).isFalse();
        assertThat(sample(10, 3, 3, NOW.minusSeconds(20))).isNull();
        assertThat(first.unchanged(null)).isFalse();
        assertThat(ValidationMonitor.sample(new Engine.Movement(1, 10, NOW, CaptureReading.NONE, DeliveryReading.NONE), NOW)).isNull();
    }

    @Test void sameNameWithNewSourceOrTargetDoesNotDescribeTheSameExecution() {
        var original = definition("origin", "destination");
        assertThat(original).isNotNull().isEqualTo(definition("origin", "destination"));
        assertThat(definition("replacement", "destination")).isNotEqualTo(original);
        assertThat(definition("origin", "replacement")).isNotEqualTo(original);
    }

    private static String definition(String source, String target) {
        return ValidationMonitor.definition("copy", artifacts(source, target));
    }

    private static ReadOnlyArtifactSnapshot artifacts(String source, String target) {
        var pipeline = new PipelineResource("copy", null, List.of(SourceRef.spec("input", false)), null, null,
                new ServeBlock.Inline("serve", FromClause.list(FromRef.literal("input.orders")),
                        List.of(new SyncElement("out", "target", WriteMode.UPSERT, null, null)), null, null), null, null);
        return new ReadOnlyArtifactSnapshot(List.of(pipeline,
                new SourceResource("input", null, "mysql", Map.of("host", source), SourceMode.CDC,
                        List.of(TableRef.literal("orders")), null, null),
                new SourceResource("target", null, "mongodb-atlas", Map.of("host", target), null, null, null, null)),
                Optional.empty());
    }

    @Test void invalidOrIncomparableScrapesCannotEstablishSilence() {
        var source = new CaptureReading(Map.of("orders", Map.of("i", 4L)), Map.of(), NOW);
        var rows = source.rowsByTableAndOp();
        var sink = new DeliveryReading(rows, Map.of(), Map.of(), NOW, Map.of(), CdcDeliveryTotals.ZERO);
        assertThat(ValidationMonitor.sample(null, NOW)).isNull();
        assertThat(ValidationMonitor.sample(new Engine.Movement(0, 1, NOW, source, sink), NOW)).isNull();
        assertThat(sample(0, 1, 1, NOW)).isNull();
        assertThat(sample(1, 1, 1, NOW.plusMillis(1))).isNull();
        for (var incomplete : List.of(DeliveryReading.NONE,
                new DeliveryReading(rows, Map.of(), Map.of(), NOW, Map.of(), null),
                new DeliveryReading(rows, Map.of(), Map.of(), NOW, Map.of(), CdcDeliveryTotals.ZERO,
                        new PendingCdcWrite(10, NOW), null),
                new DeliveryReading(Map.of(), Map.of(), Map.of(), NOW, Map.of(), CdcDeliveryTotals.ZERO))) {
            assertThat(ValidationMonitor.sample(new Engine.Movement(1, 1, NOW, source, incomplete), NOW)).isNull();
        }
        for (Map<String,Long> ops : List.of(Map.<String,Long>of(), Map.of("i", -1L),
                Map.of("i", Long.MAX_VALUE, "u", 1L))) {
            var badSource = new CaptureReading(Map.of("orders", ops), Map.of(), NOW);
            var badSink = new DeliveryReading(Map.of("orders", ops), Map.of(), Map.of(), NOW, Map.of(), CdcDeliveryTotals.ZERO);
            assertThat(ValidationMonitor.sample(new Engine.Movement(1, 1, NOW, badSource, sink), NOW)).isNull();
            assertThat(ValidationMonitor.sample(new Engine.Movement(1, 1, NOW, source, badSink), NOW)).isNull();
        }
        var multi = new CaptureReading(Map.of("orders", Map.of("i", 1L), "users", Map.of("i", 2L)), Map.of(), NOW);
        assertThat(ValidationMonitor.sample(new Engine.Movement(1, 1, NOW, multi, sink), NOW)).isNull();
    }

    @Test void bothGuardsRequireFreshReadingsFromTheOriginalExecution() {
        var fixture = new MonitorFixture();
        var observation = fixture.open();
        assertThat(observation).isNotNull();
        var window = observation.finish(4, () -> fixture.at.set(NOW.plusSeconds(7)));
        assertThat(window).isEqualTo(new ValidationReports.MonitorWindow(NOW, NOW.plusSeconds(7), 4, 4, 4, 1, 2));
        fixture.at.set(NOW);
        var moved = fixture.open();
        assertThat(moved.finish(4, () -> {
            fixture.at.set(NOW.plusSeconds(7));
            fixture.writes = 5;
        })).isNull();
        fixture.at.set(NOW);
        var replaced = fixture.open();
        fixture.execution++;
        assertThat(replaced.finish(4, () -> { throw new AssertionError(); })).isNull();
    }

    @Test void missingJobOrIncompleteInitialLoadDoesNotBlockAFullComparison() {
        var fixture = new MonitorFixture();
        when(fixture.initials.read(any(), anySet())).thenReturn(new ValidationInitialLoadState.Status(
                ValidationInitialLoadState.State.WAITING, null));
        assertThat(fixture.open()).isNull();
        when(fixture.engine.captureRun("copy")).thenReturn(Optional.empty()).thenThrow(new IllegalStateException());
        assertThat(fixture.open()).isNull();
        assertThat(fixture.open()).isNull();
        verify(fixture.run, never()).movement(anyString());
    }

    @Test void unavailableDefinitionsAndIneligibleMethodsNeverRequestAnEngineReading() {
        var f = new MonitorFixture();
        var snapshot = artifacts("origin", "destination");
        for (String missing : List.of("input", "target", "copy")) {
            var incomplete = new ReadOnlyArtifactSnapshot(snapshot.list().stream()
                    .filter(resource -> !missing.equals(resource.id())).toList(), Optional.empty());
            when(f.reservation.declarations.artifacts()).thenReturn(incomplete);
            assertThat(f.open()).isNull();
        }
        when(f.reservation.declarations.artifacts()).thenReturn(snapshot);
        var spec = f.reservation.spec();
        var mapping = spec.task().mappings().getFirst();
        when(mapping.outputKind()).thenReturn(ValidationTaskSpec.OutputKind.VIEW);
        assertThat(f.open()).isNull();
        when(spec.task().mappings()).thenReturn(List.of(mapping, mapping));
        assertThat(f.open()).isNull();
        when(spec.method()).thenReturn(ValidationMethod.COUNT);
        assertThat(f.open()).isNull();
        when(spec.mode()).thenReturn(ValidationMode.INCREMENTAL);
        assertThat(f.open()).isNull();
        verifyNoInteractions(f.engine);
    }

    @Test void activityDuringTheFirstGuardAndClockRollbackWithholdTheWindow() {
        var f = new MonitorFixture();
        assertThat(f.monitor.open(f.reservation, () -> {
            f.writes = 5;
            f.at.set(NOW.plusSeconds(2));
        }, f.reads)).isNull();
        f.at.set(NOW);
        var observation = f.open();
        f.at.set(NOW.minusSeconds(1));
        assertThat(observation.finish(1, () -> { throw new AssertionError(); })).isNull();
    }

    @Test void cancellationReleasesBlockedMonitorCallsBeforeAndAfterTheScan() throws Exception {
        for (boolean finishing : List.of(false, true)) {
            var f = new MonitorFixture();
            var observation = finishing ? f.open() : null;
            var entered = new CountDownLatch(1);
            var released = new CountDownLatch(1);
            var stop = new java.util.concurrent.atomic.AtomicBoolean();
            when(f.engine.captureRun("copy")).thenAnswer(invocation -> {
                entered.countDown();
                awaitInvocation(released);
                return Optional.empty();
            });
            try (var pool = Executors.newSingleThreadExecutor()) {
                var check = pool.submit(() -> {
                    Runnable guard = () -> { if (stop.get()) throw new NativeValidationCancellation("node"); };
                    Object result = finishing ? observation.finish(4, guard) : f.monitor.open(f.reservation, guard, f.reads);
                    assertThat(Thread.currentThread().isInterrupted()).as("original check worker").isFalse();
                    return result;
                });
                try {
                    assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                    stop.set(true);
                    f.reads.cancel();
                    assertThat(check.get(2, TimeUnit.SECONDS)).isNull();
                    assertThat(pool.submit(() -> Thread.currentThread().isInterrupted()).get(2, TimeUnit.SECONDS)).isFalse();
                } finally {
                    released.countDown();
                }
            }
        }
    }

    @Test void stalledCallsHaveNoBacklogAndDoNotConsumeCheckOrCleanupWorkers() throws Exception {
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(4);
        try (var checks = Executors.newSingleThreadExecutor()) {
            try {
                for (int i = 0; i < 4; i++) {
                    var reads = new ValidationMonitor.Reads(resources::executeMonitor);
                    var entered = new CountDownLatch(1);
                    var result = checks.submit(() -> reads.capture(() -> {
                        entered.countDown();
                        awaitInvocation(release);
                        exited.countDown();
                        return null;
                    }));
                    assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                    reads.cancel();
                    assertThat(result.get(2, TimeUnit.SECONDS)).isNull();
                    assertThat(reads.capture(() -> { throw new AssertionError(); })).isNull();
                }
                var extra = new ValidationMonitor.Reads(resources::executeMonitor);
                var refused = checks.submit(() -> extra.capture(() -> { throw new AssertionError("unexpected extra read"); }));
                assertThat(refused.get(2, TimeUnit.SECONDS)).isNull();
                assertThat(exited.getCount()).isEqualTo(4);
                resources.cleanup(() -> {}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            } finally {
                release.countDown();
                assertThat(exited.await(3, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @Test void evenWithoutCancellationAnUnresponsiveInvocationCannotHoldTheCheck() throws Exception {
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        var reads = new ValidationMonitor.Reads(resources::executeMonitor);
        try (var checks = Executors.newSingleThreadExecutor()) {
            var result = checks.submit(() -> reads.capture(() -> {
                entered.countDown();
                awaitInvocation(release);
                return sample(1, 1, 1, NOW);
            }));
            try {
                assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(result.get(10, TimeUnit.SECONDS)).isNull();
            } finally {
                release.countDown();
            }
        }
    }

    // A member invocation restores interrupts only after the response arrives.
    private static void awaitInvocation(CountDownLatch released) {
        boolean interrupted = false;
        while (released.getCount() != 0) {
            try {
                released.await();
            } catch (InterruptedException ignored) {
                interrupted = true;
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    private final class MonitorFixture {
        final ValidationMonitor.Reads reads = new ValidationMonitor.Reads(resources::executeMonitor);
        final Engine engine = mock(Engine.class);
        final Engine.Run run = mock(Engine.Run.class);
        final ValidationPipelineInitials initials = mock(ValidationPipelineInitials.class);
        final AtomicReference<Instant> at = new AtomicReference<>(NOW);
        final NativeValidationOwnerReservations.Reservation reservation = mock(NativeValidationOwnerReservations.Reservation.class);
        final ValidationMonitor monitor;
        long execution = 2;
        long writes = 4;

        MonitorFixture() {
            var clock = mock(Clock.class);
            when(clock.instant()).thenAnswer(invocation -> at.get());
            monitor = new ValidationMonitor(engine, initials, clock);
            var snapshot = artifacts("origin", "destination");
            var declarations = mock(ValidationSavedDeclarations.class);
            reservation.declarations = declarations;
            var pipeline = (PipelineResource) snapshot.get("copy").orElseThrow();
            when(declarations.pipeline()).thenReturn(pipeline);
            when(declarations.artifacts()).thenReturn(snapshot);
            var spec = mock(ValidationRunSpec.class);
            var mapping = mock(ValidationTaskSpec.Mapping.class);
            var task = mock(ValidationTaskSpec.class);
            when(spec.mode()).thenReturn(ValidationMode.FULL);
            when(spec.method()).thenReturn(ValidationMethod.FULL_COLUMN);
            when(spec.task()).thenReturn(task);
            when(mapping.outputKind()).thenReturn(ValidationTaskSpec.OutputKind.SYNC);
            when(task.mappings()).thenReturn(List.of(mapping));
            when(reservation.spec()).thenReturn(spec);
            var manifest = mock(OperatorRunManifest.class);
            var fence = mock(ExecutionFence.class);
            when(engine.captureRun("copy")).thenReturn(Optional.of(run));
            when(run.operatorManifest()).thenReturn(manifest);
            when(manifest.executionIdentity()).thenReturn(fence);
            when(initials.read(eq(fence), anySet())).thenReturn(new ValidationInitialLoadState.Status(
                    ValidationInitialLoadState.State.READY, null));
            when(run.movement(ValidationMonitor.definition("copy", snapshot))).thenAnswer(invocation -> Optional.of(
                    new Engine.Movement(1, execution, at.get(),
                            new CaptureReading(Map.of("orders", Map.of("i", 4L)), Map.of(), Instant.EPOCH),
                            new DeliveryReading(Map.of("orders", Map.of("i", writes)), Map.of(), Map.of(),
                                    Instant.EPOCH, Map.of(), CdcDeliveryTotals.ZERO))));
        }

        ValidationMonitor.Observation open() {
            return monitor.open(reservation, () -> at.set(NOW.plusSeconds(2)), reads);
        }
    }

    private static ValidationMonitor.Sample sample(long execution, long reads, long writes, Instant at) {
        var input = new CaptureReading(Map.of("orders", Map.of("i", reads)), Map.of(), Instant.EPOCH);
        var output = new DeliveryReading(Map.of("orders", Map.of("i", writes)), Map.of(), Map.of(),
                Instant.EPOCH, Map.of(), CdcDeliveryTotals.ZERO);
        return ValidationMonitor.sample(new Engine.Movement(1, execution, at, input, output), NOW);
    }
}
