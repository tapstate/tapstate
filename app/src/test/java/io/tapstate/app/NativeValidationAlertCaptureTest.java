package io.tapstate.app;

import io.tapstate.adapters.mongostore.MongoConfigurationDomain;
import io.tapstate.core.common.TapstateException;
import io.tapstate.core.logging.SecretRedactor;
import io.tapstate.core.validation.ValidationError;
import io.tapstate.core.validation.ValidationMode;
import io.tapstate.core.validation.ValidationOwner;
import io.tapstate.core.validation.ValidationReportMetadata;
import io.tapstate.core.validation.ValidationRunIdentity;
import io.tapstate.core.validation.ValidationRunState;
import io.tapstate.spi.store.ValidationControlStore;
import io.tapstate.spi.store.ValidationReportAdmission;
import io.tapstate.spi.store.ValidationReports;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Captures local facts against controlled storage answers and a deterministic work queue. */
class NativeValidationAlertCaptureTest {
    private static final Instant AT = Instant.parse("2026-12-05T00:00:00Z");
    private static final String CODE = ValidationError.READ_FAILED.code();

    @Test void discoveryKeepsItsRevisionWhileCommandObservationsShareTheCommandIdentity() {
        try (var f = new Fixture()) {
            f.facts.schedule(f.task, 7, AT, null, CODE, null);
            assertThat(f.facts.snapshot().complete()).isFalse();
            f.runNext();
            var discovered = f.facts.snapshot().failures().getFirst();
            assertThat(discovered.occurrence()).isEqualTo(new NativeValidationAlertFacts.Occurrence(
                    f.task, ValidationMode.FULL, null, 7L, CODE));
            assertThat(discovered.firstLaterFullSequence()).isEqualTo(3);
            f.facts.schedule(f.task, 7, AT.plusSeconds(1), "command-a", CODE, null);
            f.runNext();
            assertThat(f.facts.snapshot().failures()).hasSize(2);
            assertThat(f.facts.snapshot().failures().getLast().occurrence())
                    .isEqualTo(NativeValidationAlertFacts.Occurrence.command(f.task, ValidationMode.FULL, "command-a"));
            assertThat(f.facts.snapshot().complete()).isTrue();
            verify(f.configuration, times(2)).validationFullRecoveryFloor(f.task, 7L, f.active);
        }
    }

    @Test void admissionRefusalPreservesItsOriginalPermissionAndDiagnosis() {
        try (var f = new Fixture()) {
            var original = f.start("command-a", ValidationMode.FULL, 2);
            var diagnosis = diagnosis();
            f.facts.admissionRefused(original, AT, diagnosis);
            f.runNext();
            assertThat(f.facts.snapshot().failures()).singleElement().satisfies(failure -> {
                assertThat(failure.original()).isEqualTo(original);
                assertThat(failure.runId()).isNull();
                assertThat(failure.localDiagnosis()).isEqualTo(diagnosis);
                assertThat(failure.errorCode()).isEqualTo(CODE);
                assertThat(failure.source()).isEqualTo(NativeValidationAlertFacts.Source.ORIGINAL_RUN);
            });
            verify(f.configuration).validationFullRecoveryFloor(f.task, null, f.active);
        }
    }

    @Test void anUncodedAdmissionRefusalUsesTheDeclaredFallback() {
        try (var f = new Fixture()) {
            f.facts.admissionRefused(f.start("uncoded", ValidationMode.FULL, 2), AT, null);
            f.runNext();
            assertThat(f.facts.snapshot().failures().getFirst().errorCode())
                    .isEqualTo(ValidationError.UNEXPECTED_FAILURE.code());
        }
    }

    @Test void onlyAConfirmedRetiredFailedRunBecomesATerminalFact() {
        try (var f = new Fixture()) {
            var run = f.run("terminal");
            f.facts.retired(null, null);
            f.facts.retired(new ValidationControlStore.Status(run, ValidationRunState.FAILED, false, AT), null);
            f.facts.retired(new ValidationControlStore.Status(run, ValidationRunState.COMPLETED, true, AT), null);
            f.facts.retired(new ValidationControlStore.Status(run, ValidationRunState.FAILED, true, null), null);
            assertThat(f.queued).isEmpty();
            f.facts.retired(new ValidationControlStore.Status(run, ValidationRunState.FAILED, true, AT), diagnosis());
            f.runNext();
            assertThat(f.facts.snapshot().failures()).singleElement().satisfies(failure -> {
                assertThat(failure.runId()).isEqualTo(run.identity().runId());
                assertThat(failure.original()).isEqualTo(run.admission());
                assertThat(failure.occurredAt()).isEqualTo(AT);
                assertThat(failure.localDiagnosis()).isEqualTo(diagnosis());
            });
        }
    }

    @Test void takeoverRetriesAnAbsentReceiptThenReadsTheOriginalReportDiagnosis() {
        try (var f = new Fixture()) {
            var run = f.run("takeover");
            var status = new ValidationControlStore.Status(run, ValidationRunState.FAILED, true, AT);
            var report = mock(ValidationReports.Snapshot.class);
            when(report.failure()).thenReturn(diagnosis());
            when(f.configuration.validationReports(f.active)).thenReturn(f.reports);
            when(f.reports.find(any())).thenReturn(Optional.of(report));
            @SuppressWarnings("unchecked")
            Supplier<Optional<ValidationControlStore.Status>> receipt = mock(Supplier.class);
            when(receipt.get()).thenReturn(Optional.empty(), Optional.of(status));
            f.facts.takeover(f.task, receipt);
            f.runNext();
            assertThat(f.facts.snapshot().complete()).isFalse();
            verify(f.worker).schedule(any(Runnable.class), eq(1L), eq(TimeUnit.SECONDS));
            f.runNext();
            assertThat(f.facts.snapshot().complete()).isTrue();
            assertThat(f.facts.snapshot().failures()).singleElement().satisfies(failure -> {
                assertThat(failure.source()).isEqualTo(NativeValidationAlertFacts.Source.SUCCESSOR);
                assertThat(failure.localDiagnosis()).isEqualTo(diagnosis());
                assertThat(failure.runId()).isEqualTo(run.identity().runId());
            });
            verify(f.reports).find(new ValidationReports.Reference("flow", "task", ValidationMode.FULL,
                    run.identity().runId(), f.task.generation(), run.admission().sequence()));
        }
    }

    @Test void aTerminalTakeoverWithoutAReportRetainsTheOriginalFailureIdentity() {
        try (var f = new Fixture()) {
            when(f.configuration.validationReports(f.active)).thenReturn(f.reports);
            when(f.reports.find(any())).thenReturn(Optional.empty());
            var run = f.run("missing-report");
            f.facts.takeover(f.task, () -> Optional.of(new ValidationControlStore.Status(run, ValidationRunState.FAILED, true, AT)));
            f.runNext();
            assertThat(f.facts.snapshot().failures()).singleElement().satisfies(failure -> {
                assertThat(failure.runId()).isEqualTo(run.identity().runId());
                assertThat(failure.errorCode()).isEqualTo(ValidationError.UNEXPECTED_FAILURE.code());
            });
        }
    }

    @Test void aKnownNonFailureTakeoverRequiresNoReportLookup() {
        try (var f = new Fixture()) {
            var status = new ValidationControlStore.Status(f.run("completed"), ValidationRunState.COMPLETED, true, AT);
            f.facts.takeover(f.task, () -> Optional.of(status));
            f.runNext();
            assertThat(f.facts.snapshot().complete()).isTrue();
            assertThat(f.facts.snapshot().failures()).isEmpty();
            verify(f.configuration, never()).validationReports(any());
        }
    }

    @Test void obsoleteTaskEvidenceIsDroppedWithoutMakingTheSnapshotIncomplete() {
        try (var f = new Fixture()) {
            when(f.configuration.validationFullRecoveryFloor(eq(f.task), any(), eq(f.active))).thenReturn(Optional.empty());
            f.facts.schedule(f.task, 1, AT, null, CODE, null);
            f.runNext();
            assertThat(f.facts.snapshot().complete()).isTrue();
            assertThat(f.facts.snapshot().failures()).isEmpty();
        }
    }

    @Test void transientStorageFailureRetriesTheSameFactAndKeepsTheBoundFromItsSuccessfulRead() {
        try (var f = new Fixture()) {
            when(f.configuration.validationFullRecoveryFloor(eq(f.task), any(), eq(f.active)))
                    .thenThrow(unavailable()).thenReturn(Optional.of(8L));
            f.facts.schedule(f.task, 1, AT, null, CODE, null);
            f.runNext();
            assertThat(f.facts.snapshot().complete()).isFalse();
            f.runNext();
            assertThat(f.facts.snapshot().complete()).isTrue();
            assertThat(f.facts.snapshot().failures().getFirst().firstLaterFullSequence()).isEqualTo(8);
        }
    }

    @Test void threeUnconfirmedReadsLeaveTheSnapshotIncompleteWithoutUnboundedRetries() {
        try (var f = new Fixture()) {
            when(f.configuration.validationFullRecoveryFloor(eq(f.task), any(), eq(f.active))).thenThrow(unavailable());
            f.facts.schedule(f.task, 1, AT, null, CODE, null);
            f.runNext();
            f.runNext();
            f.runNext();
            assertThat(f.queued).isEmpty();
            assertThat(f.facts.snapshot().complete()).isFalse();
            assertThat(f.facts.snapshot().failures()).isEmpty();
        }
    }

    @Test void programmerFailureLeavesAnIncompleteSnapshotAndEscapesTheWorker() {
        try (var f = new Fixture()) {
            var defect = new IllegalStateException("invalid producer");
            when(f.configuration.validationFullRecoveryFloor(eq(f.task), any(), eq(f.active))).thenThrow(defect);
            f.facts.schedule(f.task, 1, AT, null, CODE, null);
            assertThatThrownBy(f::runNext).isSameAs(defect);
            assertThat(f.facts.snapshot().complete()).isFalse();
            assertThat(f.queued).isEmpty();
        }
    }

    @Test void pendingCapacityRejectsAnotherCaptureAndRetainsTheUnknownCoverage() {
        try (var f = new Fixture()) {
            for (int index = 0; index < 129; index++) {
                f.facts.schedule(f.task, index, AT, null, CODE, null);
            }
            assertThat(f.queued).hasSize(128);
            f.drain();
            assertThat(f.facts.snapshot().failures()).hasSize(128);
            assertThat(f.facts.snapshot().complete()).isFalse();
        }
    }

    @Test void boundedFailureCapacityStillAllowsEnrichmentOfAnExistingOriginal() {
        try (var f = new Fixture()) {
            for (int index = 0; index < 513; index++) {
                f.facts.schedule(f.task, 1, AT, "command-" + index, CODE, null);
                f.runNext();
            }
            assertThat(f.facts.snapshot().failures()).hasSize(512);
            var definitive = f.start("command-0", ValidationMode.FULL, 2);
            f.facts.admissionRefused(definitive, AT.plusSeconds(1), diagnosis());
            f.runNext();
            assertThat(f.facts.snapshot().failures()).hasSize(512).first()
                    .satisfies(failure -> assertThat(failure.original()).isEqualTo(definitive));
            assertThat(f.facts.snapshot().complete()).isFalse();
        }
    }

    @Test void overflowDamagesOnlyTheTaskWhoseOriginalCouldNotBeRetained() {
        try (var f = new Fixture()) {
            var other = new ValidationReportAdmission.Task("cluster", "flow", "other", UUID.randomUUID());
            when(f.configuration.validationFullRecoveryFloor(eq(other), any(), eq(f.active))).thenReturn(Optional.of(4L));
            for (int index = 0; index < 512; index++) {
                f.facts.schedule(f.task, 1, AT, "command-" + index, CODE, null);
                f.runNext();
            }
            f.facts.schedule(other, 1, AT, "omitted", CODE, null);
            f.runNext();
            var snapshot = f.facts.snapshot();
            assertThat(snapshot.complete(f.task)).isTrue();
            assertThat(snapshot.complete(other)).isFalse();

            f.facts.acknowledge(snapshot.failures().getFirst());
            f.facts.schedule(f.task, 1, AT, "next", CODE, null);
            f.runNext();
            assertThat(f.facts.snapshot().failures()).anySatisfy(failure ->
                    assertThat(failure.occurrence().command()).isEqualTo("next"));
        }
    }

    @Test void acknowledgementOfAnEarlierCaptureDoesNotRemoveAConcurrentEnrichment() {
        try (var f = new Fixture()) {
            f.facts.schedule(f.task, 1, AT, "original", CODE, null);
            f.runNext();
            var earlier = f.facts.snapshot().failures().getFirst();
            var admission = f.start("original", ValidationMode.FULL, 2);
            f.facts.admissionRefused(admission, AT.plusSeconds(1), diagnosis());
            f.runNext();

            f.facts.acknowledge(earlier);
            assertThat(f.facts.snapshot().failures()).singleElement()
                    .satisfies(failure -> assertThat(failure.original()).isEqualTo(admission));
        }
    }

    @Test void onlyAuthoritativeTaskRetirementClearsAMissingEvidenceMarker() {
        try (var f = new Fixture()) {
            for (int index = 0; index < 129; index++) f.facts.schedule(f.task, 1, AT, "command-" + index, CODE, null);
            f.drain();
            assertThat(f.facts.snapshot().complete(f.task)).isFalse();

            f.facts.checkLostTaskGeneration();
            f.facts.checkLostTaskGeneration();
            assertThat(f.queued).hasSize(1);
            f.runNext();
            assertThat(f.facts.snapshot().complete(f.task)).isFalse();

            when(f.configuration.validationFullRecoveryFloor(f.task, null, f.active)).thenReturn(Optional.empty());
            f.facts.checkLostTaskGeneration();
            f.runNext();
            assertThat(f.facts.snapshot().complete(f.task)).isTrue();
            assertThat(f.facts.snapshot().failures()).isEmpty();
        }
    }

    @Test void closingDiscardsLocalFactsAndPreventsNewWork() {
        var f = new Fixture();
        f.facts.schedule(f.task, 1, AT, null, CODE, null);
        f.runNext();
        f.facts.close();
        f.facts.schedule(f.task, 2, AT, null, CODE, null);
        assertThat(f.queued).isEmpty();
        assertThat(f.facts.snapshot().failures()).isEmpty();
        assertThat(f.facts.snapshot().complete()).isFalse();
        verify(f.worker).shutdownNow();
    }

    @Test void closingDuringTheStorageReadCannotPublishTheLateFact() {
        try (var f = new Fixture()) {
            when(f.configuration.validationFullRecoveryFloor(eq(f.task), any(), eq(f.active))).thenAnswer(call -> {
                f.facts.close();
                return Optional.of(3L);
            });
            f.facts.schedule(f.task, 1, AT, null, CODE, null);
            f.runNext();
            assertThat(f.facts.snapshot().failures()).isEmpty();
            assertThat(f.facts.snapshot().complete()).isFalse();
        }
    }

    @Test void successReadsKeepTheirOriginalCursorLimitAndAuthorityGuard() {
        try (var f = new Fixture()) {
            var completion = new MongoConfigurationDomain.ValidationSuccessCompletion("original", f.start("success", ValidationMode.FULL, 2), AT);
            when(f.configuration.validationSuccessCompletions("cursor", 7)).thenReturn(List.of(completion));
            assertThat(f.facts.successes("cursor", 7)).containsExactly(completion);
            verify(f.active).run();
        }
    }

    @Test void aFatalCaptureDefectEscapesAndCannotBeRetriedAsAStorageFailure() {
        try (var f = new Fixture()) {
            var defect = new AssertionError("invalid capture invariant");
            when(f.configuration.validationFullRecoveryFloor(eq(f.task), any(), eq(f.active))).thenThrow(defect);
            f.facts.schedule(f.task, 1, AT, null, CODE, null);
            assertThatThrownBy(f::runNext).isSameAs(defect);
            assertThat(f.queued).isEmpty();
            assertThat(f.facts.snapshot().complete()).isFalse();
        }
    }

    @Test void closureDuringAnUnconfirmedTakeoverPreventsAnotherReadAttempt() {
        try (var f = new Fixture()) {
            f.facts.takeover(f.task, () -> {
                f.facts.close();
                return Optional.empty();
            });
            f.runNext();
            assertThat(f.queued).isEmpty();
            assertThat(f.facts.snapshot().complete()).isFalse();
            verify(f.worker, never()).schedule(any(Runnable.class), eq(1L), eq(TimeUnit.SECONDS));
        }
    }

    private static ValidationReportMetadata.Failure diagnosis() {
        return new ValidationReportMetadata.Failure(CODE, Map.of("table", "orders"), "failure", "read failed", "stack", false);
    }

    private static TapstateException unavailable() {
        return new TapstateException(ValidationError.READ_FAILED, Map.of("table", "orders"), null);
    }

    private static final class Fixture implements AutoCloseable {
        final MongoConfigurationDomain configuration = mock(MongoConfigurationDomain.class);
        final ValidationReports reports = mock(ValidationReports.class);
        final ScheduledThreadPoolExecutor worker = mock(ScheduledThreadPoolExecutor.class);
        final Runnable active = mock(Runnable.class);
        final ArrayDeque<Runnable> queued = new ArrayDeque<>();
        final ValidationReportAdmission.Task task = new ValidationReportAdmission.Task("cluster", "flow", "task", UUID.randomUUID());
        final ValidationOwner owner = new ValidationOwner("cluster", "flow", "node", "boot", 1, 1, 1);
        final NativeValidationAlertFacts facts = new NativeValidationAlertFacts(configuration, active, new SecretRedactor());

        Fixture() {
            ((ScheduledThreadPoolExecutor) ReflectionTestUtils.getField(facts, "worker")).shutdownNow();
            ReflectionTestUtils.setField(facts, "worker", worker);
            doAnswer(call -> { queued.add(call.getArgument(0)); return null; }).when(worker).execute(any(Runnable.class));
            doAnswer(call -> { queued.add(call.getArgument(0)); return mock(ScheduledFuture.class); })
                    .when(worker).schedule(any(Runnable.class), eq(1L), eq(TimeUnit.SECONDS));
            when(configuration.validationFullRecoveryFloor(eq(task), any(), eq(active))).thenReturn(Optional.of(3L));
            when(configuration.validationFailureRecoveryFloor(any(), anyBoolean(), eq(active))).thenAnswer(call -> {
                var original = call.getArgument(0, ValidationReportAdmission.Start.class);
                return configuration.validationFullRecoveryFloor(original.task(), null, active);
            });
        }

        ValidationReportAdmission.Start start(String command, ValidationMode mode, long sequence) {
            var identity = new ValidationRunIdentity(owner, task.taskId(), "run-" + command, mode, "spec", 1, "rules");
            return new ValidationReportAdmission.Start(task, 1, sequence, command, identity);
        }

        ValidationControlStore.Run run(String command) {
            var start = start(command, ValidationMode.FULL, 2);
            return new ValidationControlStore.Run(start.run(), 1, start);
        }

        void runNext() { queued.removeFirst().run(); }
        void drain() { while (!queued.isEmpty()) runNext(); }
        @Override public void close() { facts.close(); }
    }
}
